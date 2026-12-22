//! The metadata and guest server inside a task's container.
//!
//! It runs two listeners. The probe listener, on all interfaces, serves
//! `/healthz` and `/readyz`, the push endpoints when the runner awaits work,
//! and with `spec.debug` the guest gRPC services on the same port. The
//! metadata listener serves the task, its workspace and its goal on loopback
//! only, so only the container itself can read them.

use std::collections::HashMap;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use rax_api::v1alpha1::{ObjectMeta, Task, Workspace};
use rax_api::{Manifest, RUNNER_SETUP_PATH, RUNNER_TASK_PATH, from_json_lenient, to_yaml};
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tower::ServiceExt;

const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
/// Caps the size of a push body.
const MAX_PUSH_BYTES: usize = 4 << 20;

/// Work the server pushed to the runner.
#[derive(Debug, Clone)]
pub struct Push {
    /// The task to run, or `None` when the push only asks for a Workspace's
    /// setup to run.
    pub task: Option<Task>,
    /// The Workspace to set up, or the task's bound Workspace.
    pub workspace: Option<Workspace>,
}

/// Optional settings for the server.
#[derive(Debug, Clone, Default)]
pub struct ServerOptions {
    /// The working directory of guest processes and the root of guest file
    /// access.
    pub workspace_path: Option<String>,
    /// Where guest process output is spooled.
    pub log_dir: Option<PathBuf>,
    /// The loopback port for the metadata endpoints. Zero picks a free one.
    pub metadata_port: u16,
    /// Added to the environment of guest processes, along with
    /// `AX_METADATA_URL`.
    pub guest_env: HashMap<String, String>,
    /// Serves the push endpoints and delivers what they accept on
    /// [`Server::pushes`]. The first setup push and the first task push are
    /// accepted; repeating either is acknowledged again, and different work
    /// is refused.
    pub accept_pushes: bool,
}

#[derive(Default)]
struct Assignments {
    setup: Option<ObjectMeta>,
    task: Option<ObjectMeta>,
}

struct Shared {
    task: RwLock<Option<Task>>,
    workspace: RwLock<Option<Workspace>>,
    goal: RwLock<String>,
    workspace_ready: AtomicBool,
    workspace_check_ready: AtomicBool,
    setup_failure: RwLock<Option<String>>,
    assignments: Mutex<Assignments>,
    setup_result: watch::Sender<Option<Result<(), String>>>,
    task_result: watch::Sender<Option<Result<(), String>>>,
    pushes: mpsc::Sender<Push>,
    guest: Mutex<Option<(Router, Option<rax_guest::process::Tracker>)>>,
    guest_cfg: Mutex<rax_guest::Config>,
    metadata_addr: RwLock<Option<SocketAddr>>,
    assigned: AtomicBool,
}

impl std::fmt::Debug for Shared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shared").finish_non_exhaustive()
    }
}

/// A running metadata and guest server.
#[derive(Debug)]
pub struct Server {
    shared: Arc<Shared>,
    probe_addr: SocketAddr,
    metadata_addr: SocketAddr,
    shutdown: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
    pushes: Mutex<Option<mpsc::Receiver<Push>>>,
}

impl Server {
    /// Binds both listeners and starts serving. A zero `port` picks a free
    /// one; read it back with [`Server::probe_addr`].
    pub async fn start(
        port: u16,
        task: Option<Task>,
        workspace: Option<Workspace>,
        opts: ServerOptions,
    ) -> std::io::Result<Self> {
        let probe_lis = bind_all(port).await.map_err(|e| {
            std::io::Error::new(
                e.kind(),
                format!("probe and guest server listening on :{port}: {e}"),
            )
        })?;
        let metadata_lis = TcpListener::bind((Ipv4Addr::LOCALHOST, opts.metadata_port))
            .await
            .map_err(|e| {
                std::io::Error::new(
                    e.kind(),
                    format!(
                        "metadata server listening on 127.0.0.1:{}: {e}",
                        opts.metadata_port
                    ),
                )
            })?;
        Self::start_on(probe_lis, metadata_lis, task, workspace, opts)
    }

    pub(crate) fn start_on(
        probe_lis: TcpListener,
        metadata_lis: TcpListener,
        task: Option<Task>,
        workspace: Option<Workspace>,
        opts: ServerOptions,
    ) -> std::io::Result<Self> {
        let probe_addr = probe_lis.local_addr()?;
        let metadata_addr = metadata_lis.local_addr()?;
        if !metadata_addr.ip().is_loopback() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "metadata listener must be bound to loopback",
            ));
        }
        let (pushes, push_rx) = mpsc::channel(2);

        let mut guest_cfg = rax_guest::Config {
            log_dir: opts.log_dir.clone(),
            workspace: opts.workspace_path.as_ref().map(PathBuf::from),
            ..Default::default()
        };
        guest_cfg.env = guest_env(&opts.guest_env, metadata_addr);

        let shared = Arc::new(Shared {
            goal: RwLock::new(
                task.as_ref()
                    .and_then(|t| t.spec.as_ref())
                    .and_then(|s| s.goal.as_ref())
                    .map(|g| g.text.clone())
                    .unwrap_or_default(),
            ),
            task: RwLock::new(task.clone()),
            workspace: RwLock::new(workspace),
            workspace_ready: AtomicBool::new(false),
            // A runner that awaits a push reports ready for Substrate's
            // WakeupProbe while /readyz?check=workspace reports the work.
            workspace_check_ready: AtomicBool::new(!opts.accept_pushes),
            setup_failure: RwLock::new(None),
            assignments: Mutex::new(Assignments::default()),
            setup_result: watch::channel(None).0,
            task_result: watch::channel(None).0,
            pushes,
            guest: Mutex::new(None),
            guest_cfg: Mutex::new(guest_cfg),
            metadata_addr: RwLock::new(Some(metadata_addr)),
            assigned: AtomicBool::new(task.is_some()),
        });
        if opts.accept_pushes {
            shared.workspace_ready.store(true, Ordering::SeqCst);
        }
        // Guest services run processes and touch files in the container, so
        // they are served only when the task opts in with spec.debug.
        if task
            .as_ref()
            .and_then(|t| t.spec.as_ref())
            .is_some_and(|s| s.debug)
        {
            ensure_guest(&shared);
        } else {
            tracing::info!(
                "guest services disabled; set spec.debug: true on the Task to enable ax ssh"
            );
        }

        let mut probe = Router::new()
            .route("/healthz", get(|| async { "ok\n" }))
            .route("/readyz", get(readyz));
        if opts.accept_pushes {
            probe = probe
                .route(RUNNER_SETUP_PATH, post(setup_push))
                .route(RUNNER_TASK_PATH, post(task_push));
        }
        let agent_addr = std::env::var("AX_AGENT_ADDR").unwrap_or_default();
        let agent_addr = if agent_addr.is_empty() {
            "127.0.0.1:7777"
        } else {
            &agent_addr
        };
        let agent = tonic::transport::Endpoint::from_shared(format!("http://{agent_addr}"))
            .ok()
            .filter(|endpoint| {
                endpoint.uri().host().is_some_and(|host| {
                    host == "localhost"
                        || host
                            .trim_matches(['[', ']'])
                            .parse::<std::net::IpAddr>()
                            .is_ok_and(|ip| ip.is_loopback())
                })
            })
            .map(|endpoint| endpoint.connect_lazy());
        let fallback_shared = shared.clone();
        let probe = probe
            .fallback(move |req: Request| {
                let agent = agent.clone();
                let fallback_shared = fallback_shared.clone();
                async move {
                    if req.uri().path().starts_with("/ax.v1alpha1.AgentService/")
                        && req.version() == axum::http::Version::HTTP_2
                        && is_grpc(&req)
                    {
                        let Some(agent) = agent.as_ref() else {
                            return tonic::Status::failed_precondition("invalid AX_AGENT_ADDR")
                                .into_http::<axum::body::Body>();
                        };
                        return match agent.clone().oneshot(req.map(tonic::body::Body::new)).await {
                            Ok(response) => response.map(axum::body::Body::new),
                            Err(_) => tonic::Status::unavailable("session harness is unavailable")
                                .into_http::<axum::body::Body>(),
                        };
                    }
                    let grpc = fallback_shared
                        .guest
                        .lock()
                        .unwrap()
                        .as_ref()
                        .map(|(r, _)| r.clone());
                    match grpc {
                        Some(grpc) if is_grpc(&req) => grpc.oneshot(req).await.into_response(),
                        _ => not_found(),
                    }
                }
            })
            .with_state(shared.clone());
        let metadata = Router::new()
            .route("/metadata/v1alpha1/ax/task", get(task_yaml))
            .route("/metadata/v1alpha1/ax/workspace", get(workspace_yaml))
            .route("/metadata/v1alpha1/ax/goal", get(goal_text))
            .fallback(|| async { not_found() })
            .with_state(shared.clone());

        tracing::info!(addr = %probe_addr, "probe and guest server started");
        tracing::info!(addr = %metadata_addr, "metadata server started");

        let (shutdown, _) = watch::channel(false);
        let tasks = [
            (probe_lis, probe, "probe and guest"),
            (metadata_lis, metadata, "metadata"),
        ]
        .into_iter()
        .map(|(lis, router, name)| {
            let mut stop = shutdown.subscribe();
            tokio::spawn(async move {
                let serve = axum::serve(lis, router).with_graceful_shutdown(async move {
                    let _ = stop.wait_for(|s| *s).await;
                });
                if let Err(e) = serve.await {
                    tracing::error!(error = %e, "{name} server error");
                }
            })
        })
        .collect();
        Ok(Self {
            shared,
            probe_addr,
            metadata_addr,
            shutdown,
            tasks,
            pushes: Mutex::new(Some(push_rx)),
        })
    }

    /// Where the probe and guest listener is bound.
    pub fn probe_addr(&self) -> SocketAddr {
        self.probe_addr
    }

    /// The base URL of the metadata endpoints, as the task command gets it in
    /// `AX_METADATA_URL`.
    pub fn metadata_url(&self) -> String {
        format!("http://{}", self.metadata_addr)
    }

    /// Takes the receiver of work the push endpoints accept. It can be taken
    /// once.
    pub fn pushes(&self) -> Option<mpsc::Receiver<Push>> {
        self.pushes.lock().unwrap().take()
    }

    /// Adds environment variables to later guest processes.
    pub fn set_guest_env(&self, env: &[(String, String)]) {
        if let Ok(mut cfg) = self.shared.guest_cfg.lock() {
            cfg.env.extend(env.iter().cloned());
        }
    }

    /// Replaces the task and workspace the metadata endpoints serve.
    pub fn update_state(&self, task: Option<Task>, workspace: Option<Workspace>) {
        let goal = task
            .as_ref()
            .and_then(|t| t.spec.as_ref())
            .and_then(|s| s.goal.as_ref())
            .map(|g| g.text.clone())
            .unwrap_or_default();
        self.update_assignment(task, workspace, goal);
    }

    /// Updates the served task, workspace and goal text together.
    pub fn update_assignment(
        &self,
        task: Option<Task>,
        workspace: Option<Workspace>,
        goal: String,
    ) {
        let debug = task
            .as_ref()
            .and_then(|t| t.spec.as_ref())
            .is_some_and(|s| s.debug);
        let ws_path = task
            .as_ref()
            .and_then(|t| t.spec.as_ref())
            .and_then(|s| s.workspace.as_ref())
            .map(|w| w.path.clone())
            .filter(|p| !p.is_empty());
        if let Some(path) = ws_path
            && let Ok(mut cfg) = self.shared.guest_cfg.lock()
        {
            cfg.workspace = Some(PathBuf::from(path));
        }
        *self.shared.task.write().unwrap() = task;
        *self.shared.workspace.write().unwrap() = workspace;
        *self.shared.goal.write().unwrap() = goal;
        self.shared.assigned.store(true, Ordering::SeqCst);
        if debug {
            ensure_guest(&self.shared);
        }
    }

    /// Records whether first-run workspace setup has finished, which
    /// `/readyz` reports.
    pub fn set_workspace_ready(&self, ready: bool) {
        self.shared.workspace_ready.store(ready, Ordering::SeqCst);
    }

    pub fn is_workspace_ready(&self) -> bool {
        self.shared.workspace_ready.load(Ordering::SeqCst)
    }

    /// Sets whether `/readyz?check=workspace` reports ready.
    pub fn set_workspace_check_ready(&self, ready: bool) {
        self.shared
            .workspace_check_ready
            .store(ready, Ordering::SeqCst);
    }

    /// Makes `/readyz?check=workspace` report a setup failure.
    pub fn set_setup_failed(&self, err: &str) {
        *self.shared.setup_failure.write().unwrap() = Some(err.to_owned());
    }

    pub(crate) fn finish_setup_push(&self, result: Result<(), String>) {
        self.shared.setup_result.send_replace(Some(result));
    }

    pub(crate) fn finish_task_push(&self, result: Result<(), String>) {
        self.shared.task_result.send_if_modified(|current| {
            if current.is_some() {
                return false;
            }
            *current = Some(result);
            true
        });
    }

    /// Stops both listeners, letting open requests finish for a few seconds.
    pub async fn stop(self) {
        let _ = self.shutdown.send(true);
        for task in self.tasks {
            let abort = task.abort_handle();
            if tokio::time::timeout(SHUTDOWN_GRACE, task).await.is_err() {
                abort.abort();
            }
        }
    }
}

/// Enables the guest services once, with the current configuration.
fn ensure_guest(shared: &Arc<Shared>) {
    if shared.guest.lock().unwrap().is_some() {
        return;
    }
    let mut cfg = shared.guest_cfg.lock().unwrap().clone();
    if let Some(addr) = *shared.metadata_addr.read().unwrap() {
        cfg.env
            .insert("AX_METADATA_URL".into(), format!("http://{addr}"));
    }
    match rax_guest::routes(&cfg) {
        Ok((routes, tracker)) => {
            *shared.guest.lock().unwrap() = Some((routes.prepare().into_axum_router(), tracker));
            tracing::info!("guest services enabled (spec.debug is true)");
        }
        Err(e) => tracing::error!(error = %e, "failed to initialize guest gRPC server"),
    }
}

fn guest_env(
    extra: &HashMap<String, String>,
    metadata_addr: SocketAddr,
) -> HashMap<String, String> {
    let mut env = extra.clone();
    env.insert("AX_METADATA_URL".into(), format!("http://{metadata_addr}"));
    env
}

/// Listens on every interface, IPv6 and IPv4 when the host has IPv6.
async fn bind_all(port: u16) -> std::io::Result<TcpListener> {
    match TcpListener::bind((Ipv6Addr::UNSPECIFIED, port)).await {
        Ok(lis) => Ok(lis),
        Err(_) => TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)).await,
    }
}

fn is_grpc(req: &Request) -> bool {
    req.headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("application/grpc"))
}

/// A plain-text error the way Go's `http.Error` writes one.
fn text_error(status: StatusCode, msg: &str) -> Response {
    (
        status,
        [
            (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        format!("{msg}\n"),
    )
        .into_response()
}

fn not_found() -> Response {
    text_error(StatusCode::NOT_FOUND, "404 page not found")
}

async fn readyz(State(shared): State<Arc<Shared>>, req: Request) -> Response {
    let ready = shared.workspace_ready.load(Ordering::SeqCst);
    let check_ready = shared.workspace_check_ready.load(Ordering::SeqCst);
    let failure = shared.setup_failure.read().unwrap().clone();
    let check_workspace = req
        .uri()
        .query()
        .is_some_and(|q| q.split('&').any(|kv| kv == "check=workspace"));
    if check_workspace && let Some(failure) = failure {
        return text_error(StatusCode::INTERNAL_SERVER_ERROR, &failure);
    }
    if !ready || (check_workspace && !check_ready) {
        return text_error(StatusCode::SERVICE_UNAVAILABLE, "workspace initializing");
    }
    "ok\n".into_response()
}

fn yaml_response<T: Manifest>(resource: Option<&T>, missing: &str) -> Response {
    let Some(resource) = resource else {
        return text_error(StatusCode::NOT_FOUND, missing);
    };
    match to_yaml(resource) {
        Ok(body) => ([(header::CONTENT_TYPE, "application/yaml")], body).into_response(),
        Err(e) => text_error(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

async fn task_yaml(State(shared): State<Arc<Shared>>) -> Response {
    yaml_response(
        shared.task.read().unwrap().as_ref(),
        "task metadata not available",
    )
}

/// The bound workspace, or 404 when the task binds none.
async fn workspace_yaml(State(shared): State<Arc<Shared>>) -> Response {
    yaml_response(
        shared.workspace.read().unwrap().as_ref(),
        "workspace metadata not available",
    )
}

/// The task's natural-language goal, or 404 when it has none.
async fn goal_text(State(shared): State<Arc<Shared>>) -> Response {
    let goal = shared.goal.read().unwrap().clone();
    if goal.is_empty() {
        return text_error(StatusCode::NOT_FOUND, "goal metadata not available");
    }
    ([(header::CONTENT_TYPE, "text/plain; charset=utf-8")], goal).into_response()
}

/// Accepts a Workspace and waits for setup to finish.
async fn setup_push(State(shared): State<Arc<Shared>>, body: Bytes) -> Response {
    let ws: Workspace = match decode_push(&body, &[PushKind::Workspace]) {
        Ok(mut objs) => match objs.remove(0) {
            PushObject::Workspace(ws) => ws,
            _ => return text_error(StatusCode::BAD_REQUEST, "decoding push: expected workspace"),
        },
        Err(e) => return text_error(StatusCode::BAD_REQUEST, &e),
    };
    wait_for_push(
        &shared,
        Push {
            task: None,
            workspace: Some(ws),
        },
    )
    .await
}

/// Accepts a Task, optionally followed by its bound Workspace.
async fn task_push(State(shared): State<Arc<Shared>>, body: Bytes) -> Response {
    let mut objs = match decode_push(&body, &[PushKind::Task, PushKind::Workspace]) {
        Ok(objs) => objs,
        Err(e) => return text_error(StatusCode::BAD_REQUEST, &e),
    };
    let mut task = None;
    let mut workspace = None;
    for obj in objs.drain(..) {
        match obj {
            PushObject::Task(t) => task = Some(t),
            PushObject::Workspace(w) => workspace = Some(w),
        }
    }
    let task = match task {
        Some(task) => task,
        None => return text_error(StatusCode::BAD_REQUEST, "decoding push: expected task"),
    };
    wait_for_push(
        &shared,
        Push {
            task: Some(task),
            workspace,
        },
    )
    .await
}

async fn wait_for_push(shared: &Shared, push: Push) -> Response {
    let is_task = push.task.is_some();
    let meta = match (&push.task, &push.workspace) {
        (Some(task), _) => task.metadata.clone(),
        (None, Some(workspace)) => workspace.metadata.clone(),
        (None, None) => None,
    }
    .unwrap_or_default();
    let result = if is_task {
        &shared.task_result
    } else {
        &shared.setup_result
    };
    let mut result = result.subscribe();
    {
        let mut assignments = shared.assignments.lock().unwrap();
        let slot = if is_task {
            if assignments.setup.is_some() && shared.setup_result.borrow().is_none() {
                return text_error(StatusCode::CONFLICT, "runner is setting up a workspace");
            }
            &mut assignments.task
        } else {
            if assignments.task.is_some() {
                return text_error(StatusCode::CONFLICT, "runner is running a task");
            }
            &mut assignments.setup
        };
        if let Some(existing) = slot {
            if existing.atespace != meta.atespace
                || existing.name != meta.name
                || existing.uid != meta.uid
            {
                return text_error(StatusCode::CONFLICT, "runner already holds different work");
            }
        } else {
            // Register and enqueue together, before the handler can be canceled.
            if shared.pushes.try_send(push).is_err() {
                return text_error(StatusCode::SERVICE_UNAVAILABLE, "runner cannot accept work");
            }
            *slot = Some(meta);
        }
    }
    match result.wait_for(Option::is_some).await {
        Ok(value) => match value.as_ref().unwrap() {
            Ok(()) => StatusCode::OK.into_response(),
            Err(error) => text_error(StatusCode::INTERNAL_SERVER_ERROR, error),
        },
        Err(_) => text_error(StatusCode::SERVICE_UNAVAILABLE, "runner stopped"),
    }
}

enum PushKind {
    Task,
    Workspace,
}

enum PushObject {
    Task(Task),
    Workspace(Workspace),
}

/// Decodes the YAML documents of a push body in order, treating each index as
/// a task or workspace.
fn decode_push(body: &[u8], kinds: &[PushKind]) -> Result<Vec<PushObject>, String> {
    if body.len() > MAX_PUSH_BYTES {
        return Err("push body is too large".into());
    }
    let text = std::str::from_utf8(body).map_err(|e| format!("decoding push: {e}"))?;
    let mut out = Vec::new();
    for (i, doc) in serde_yaml_ng::Deserializer::from_str(text).enumerate() {
        if i >= kinds.len() {
            break;
        }
        let value: Value = Value::deserialize(doc).map_err(|e| format!("decoding push: {e}"))?;
        if value.is_null() {
            if i == 0 {
                return Err("decoding push: empty document".into());
            }
            break;
        }
        let obj = match kinds[i] {
            PushKind::Task => PushObject::Task(
                from_json_lenient(value).map_err(|e| format!("decoding push: {e}"))?,
            ),
            PushKind::Workspace => PushObject::Workspace(
                from_json_lenient(value).map_err(|e| format!("decoding push: {e}"))?,
            ),
        };
        out.push(obj);
    }
    if out.is_empty() {
        return Err("decoding push: empty document".into());
    }
    Ok(out)
}

use serde::Deserialize;
