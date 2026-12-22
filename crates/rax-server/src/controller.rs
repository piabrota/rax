//! Task and workspace management on Agent Substrate: the actor behind each
//! task, the shared ActorTemplate its profile maps to, the runner push that
//! starts it, and pre-warmed workspace snapshots.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rax_api::v1alpha1::{
    Condition, Gateway, ObjectRef, Profile, Task, TaskSpec, TaskStatus, Workspace, WorkspaceStatus,
};
use rax_api::{
    DEFAULT_ATESPACE, RUNNER_SETUP_PATH, RUNNER_TASK_PATH, condition, reason, to_yaml,
    validate_resources,
};
use rax_store::{Locker, ResourceStore, StoreError};
use rax_substrate::ateapi::{self, SnapshotStorageState};
use rax_substrate::probe::HttpProbe;
use rax_substrate::{Client, Error as SubstrateError, worker_ip};
use sha2::{Digest, Sha256};
use tonic::{Code, Status};
use tracing::{info, warn};

use crate::profile::{
    effective_profile, resolve_profile_template, setup_actor_prefix, workspace_tag_name,
};
use crate::tasks::now;
use crate::{Actor, ActorState, Actors, Reconciler};

/// How many bytes of the spec digest go into a per-task template name.
const TEMPLATE_DIGEST_BYTES: usize = 4;
/// How many times a temporary setup actor is tried on retryable failures.
const DEFAULT_MAX_SETUP_ATTEMPTS: u32 = 2;
const SETUP_RETRY_BACKOFF: Duration = Duration::from_millis(200);

const WORKSPACE_CHECK_PATH: &str = "/readyz?check=workspace";

const WORKSPACE_PREPARING: &str = "Preparing";
const WORKSPACE_READY: &str = "Ready";
const WORKSPACE_FAILED: &str = "Failed";
const WORKSPACE_CONDITION_SETUP_COMPLETE: &str = "SetupComplete";
const WORKSPACE_CONDITION_SNAPSHOT_READY: &str = "SnapshotReady";
const MAX_RUNNER_REPLY_BYTES: usize = 64 << 10;

/// Settings for [`TaskReconciler`].
#[derive(Debug, Clone)]
pub struct ControllerOptions {
    /// How long to wait for a freshly resumed actor's runner to accept the
    /// task, set up its workspace and start it.
    pub workspace_ready_timeout: Duration,
    pub workspace_ready_poll_interval: Duration,
    /// The base URL of the actor router, through which a runner is reached.
    /// Empty means no runner can be pushed to.
    pub router_url: String,
    pub probe: HttpProbe,
    /// A digest-pinned runner volume image that task templates mount read-only
    /// and run the runner from. Empty runs the runner baked into the image.
    pub runner_volume_image: String,
    /// How often deleting one of a task's templates is attempted.
    pub template_delete_attempts: u32,
    pub template_delete_interval: Duration,
}

impl Default for ControllerOptions {
    fn default() -> Self {
        Self {
            workspace_ready_timeout: Duration::from_secs(300),
            workspace_ready_poll_interval: Duration::from_millis(500),
            router_url: String::new(),
            probe: HttpProbe::default(),
            runner_volume_image: String::new(),
            template_delete_attempts: 5,
            template_delete_interval: Duration::from_millis(500),
        }
    }
}

/// Runs tasks as actors on Substrate: provisions, suspends, resumes and
/// deletes them.
pub struct TaskReconciler {
    client: Client,
    opts: ControllerOptions,
    workspaces: Option<Arc<WorkspaceManager>>,
    store: Option<Arc<dyn ResourceStore>>,
}

impl TaskReconciler {
    pub fn new(client: Client, opts: ControllerOptions) -> Self {
        Self {
            client,
            opts,
            workspaces: None,
            store: None,
        }
    }

    /// Attaches the workspace manager that resolves pre-warmed snapshots and
    /// the store that resolves a setup gateway.
    pub fn with_workspaces(
        mut self,
        workspaces: Arc<WorkspaceManager>,
        store: Arc<dyn ResourceStore>,
    ) -> Self {
        self.workspaces = Some(workspaces);
        self.store = Some(store);
        self
    }

    pub fn client(&self) -> &Client {
        &self.client
    }

    pub fn options(&self) -> &ControllerOptions {
        &self.opts
    }
}

fn set_condition(st: &mut TaskStatus, kind: &str, status: &str, reason: &str, message: String) {
    let cond = Condition {
        r#type: kind.into(),
        status: status.into(),
        update_time: Some(now()),
        reason: reason.into(),
        message,
    };
    match st.conditions.iter_mut().find(|c| c.r#type == kind) {
        Some(c) => *c = cond,
        None => st.conditions.push(cond),
    }
}

fn condition_true(st: &TaskStatus, kind: &str) -> bool {
    st.conditions
        .iter()
        .find(|c| c.r#type == kind)
        .is_some_and(|c| c.status == "True")
}

/// Derives the per-task template name from the task name and a digest of the
/// image and container environment, so a spec change gets a new template.
pub fn task_template_name(
    task: &str,
    image: &str,
    env: &std::collections::BTreeMap<String, String>,
) -> String {
    let mut h = Sha256::new();
    h.update(image.as_bytes());
    for (k, v) in env {
        h.update(format!("{k}={v};").as_bytes());
    }
    let digest = h.finalize();
    format!(
        "{task}-tmpl-{}",
        hex::encode(&digest[..TEMPLATE_DIGEST_BYTES])
    )
}

/// Reports whether `template` is one [`task_template_name`] can produce for
/// the task, for any spec.
pub fn is_task_template(task: &str, template: &str) -> bool {
    template
        .strip_prefix(task)
        .and_then(|rest| rest.strip_prefix("-tmpl-"))
        .is_some_and(|digest| {
            digest.len() == 2 * TEMPLATE_DIGEST_BYTES
                && digest
                    .bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
}

/// A gateway's egress rules as the Substrate client's type. AX's API and the
/// client each generate Substrate's messages, so they are converted by their
/// shared wire encoding.
fn egress_rules(gw: &Gateway) -> Vec<ateapi::EgressRule> {
    use prost::Message;
    gw.spec
        .as_ref()
        .map(|s| s.egress.as_slice())
        .unwrap_or_default()
        .iter()
        .map(|r| {
            ateapi::EgressRule::decode(r.encode_to_vec().as_slice())
                .expect("the same message decodes from its own encoding")
        })
        .collect()
}

fn workspace_profile(ws: Option<&Workspace>) -> Option<&Profile> {
    ws.and_then(|w| w.spec.as_ref())
        .and_then(|s| s.profile.as_ref())
}

fn atespace_and_name(task: &Task) -> (String, String) {
    let meta = task.metadata.as_ref();
    (
        meta.map(|m| m.atespace.clone()).unwrap_or_default(),
        meta.map(|m| m.name.clone()).unwrap_or_default(),
    )
}

/// Returns a Substrate failure as the status the caller sees. Failures are
/// returned, never recorded as Ready conditions: a condition would outlive
/// the attempt and hide the actor's live state.
fn fail(
    _task: &mut Task,
    err: &SubstrateError,
    outer: &str,
    _failed_reason: &str,
    _message: String,
) -> Status {
    err.clone().context(outer).to_status()
}

/// Sends one request to port 80 of a running actor through the router, with
/// the `ate-target-actor` header.
async fn actor_request(
    probe: &HttpProbe,
    router_url: &str,
    atespace: &str,
    actor: &str,
    method: http::Method,
    path: &str,
    body: &[u8],
) -> Result<(http::StatusCode, String), String> {
    if router_url.is_empty() {
        return Err("router URL is not set".into());
    }
    let url = format!("{}{}", router_url.trim_end_matches('/'), path);
    let target = format!("{atespace}/{actor}");
    probe
        .request(method, &url, &[("ate-target-actor", target.as_str())], body)
        .await
        .map(|(status, reply)| {
            let reply = reply.chars().take(MAX_RUNNER_REPLY_BYTES).collect();
            (status, reply)
        })
        .map_err(|e| e.to_string())
}

/// Posts work until the runner finishes it or the request budget expires.
#[allow(clippy::too_many_arguments)]
async fn push_to_runner(
    probe: &HttpProbe,
    router_url: &str,
    atespace: &str,
    actor: &str,
    path: &str,
    body: &[u8],
    interval: Duration,
    timeout: Duration,
) -> Result<(), String> {
    let push = async {
        loop {
            let err = match actor_request(
                probe,
                router_url,
                atespace,
                actor,
                http::Method::POST,
                path,
                body,
            )
            .await
            {
                // Older runners acknowledge immediately with 202.
                Ok((http::StatusCode::ACCEPTED, _)) => {
                    return wait_workspace_ready(
                        probe, router_url, atespace, actor, interval, timeout,
                    )
                    .await;
                }
                Ok((status, _)) if status.is_success() => return Ok(()),
                Ok((http::StatusCode::INTERNAL_SERVER_ERROR, reply)) => {
                    return Err(format!("workspace setup failed: {reply}"));
                }
                Ok((status, reply)) if status.is_client_error() => {
                    return Err(format!("runner rejected {path}: HTTP {status}: {reply}"));
                }
                Ok((status, reply)) => format!("HTTP {status}: {reply}"),
                Err(e) if e == "router URL is not set" => return Err(e),
                Err(e) => e,
            };
            if interval.is_zero() {
                return Err(err);
            }
            tokio::time::sleep(interval).await;
        }
    };
    tokio::time::timeout(timeout, push)
        .await
        .unwrap_or_else(|_| Err(format!("runner did not finish {path} within {timeout:?}")))
}

/// Polls the runner's workspace check until it reports ready or failed.
async fn wait_workspace_ready(
    probe: &HttpProbe,
    router_url: &str,
    atespace: &str,
    actor: &str,
    interval: Duration,
    timeout: Duration,
) -> Result<(), String> {
    let started = std::time::Instant::now();
    loop {
        match actor_request(
            probe,
            router_url,
            atespace,
            actor,
            http::Method::GET,
            WORKSPACE_CHECK_PATH,
            &[],
        )
        .await
        {
            Ok((status, _)) if status == http::StatusCode::OK => return Ok(()),
            Ok((status, reply)) if status == http::StatusCode::INTERNAL_SERVER_ERROR => {
                return Err(format!("workspace setup failed: {reply}"));
            }
            Ok(_) => {}
            Err(e) if e == "router URL is not set" => return Err(e),
            Err(_) => {}
        }
        if started.elapsed() >= timeout {
            return Err(format!(
                "runner did not report the workspace ready within {timeout:?}"
            ));
        }
        tokio::time::sleep(interval).await;
    }
}

/// Encodes what the runner task endpoint takes: the task as YAML, followed by
/// its bound workspace when it has one.
fn task_push_body(task: &Task, ws: Option<&Workspace>) -> Result<Vec<u8>, String> {
    let mut body = to_yaml(task).map_err(|e| format!("encoding task: {e}"))?;
    if let Some(ws) = ws {
        body.push_str("---\n");
        body.push_str(&to_yaml(ws).map_err(|e| format!("encoding workspace: {e}"))?);
    }
    Ok(body.into_bytes())
}

impl TaskReconciler {
    /// Resolves the effective profile and makes sure the task's atespace,
    /// ActorTemplate and actor exist on Substrate.
    async fn ensure_substrate_resources(
        &self,
        task: &mut Task,
        workspace: Option<&Workspace>,
    ) -> Result<(), Status> {
        let meta = task.metadata.get_or_insert_with(Default::default);
        if meta.atespace.is_empty() {
            meta.atespace = DEFAULT_ATESPACE.into();
        }
        let (atespace, name) = (meta.atespace.clone(), meta.name.clone());
        task.spec.get_or_insert_with(TaskSpec::default);
        task.status.get_or_insert_with(Default::default);
        let effective = effective_profile(
            workspace_profile(workspace),
            task.spec.as_ref().unwrap().profile.as_ref(),
        );

        if effective
            .ate_template
            .as_ref()
            .is_none_or(|t| t.name.is_empty())
            && let Err(e) = validate_resources(effective.resources.as_ref())
        {
            return Err(Status::invalid_argument(format!(
                "validating resources: {e}"
            )));
        }

        if let Err(e) = self.client.ensure_atespace(&atespace).await {
            let msg = e.to_string();
            return Err(fail(
                task,
                &e,
                "ensuring atespace",
                reason::ATESPACE_CREATION_FAILED,
                msg,
            ));
        }

        let (template_atespace, template) =
            match resolve_profile_template(&atespace, &effective, &self.opts.runner_volume_image) {
                Ok((tpl_atespace, tpl_name, Some(tmpl))) => {
                    info!(
                        name,
                        atespace,
                        template = tpl_name,
                        "ensuring ActorTemplate"
                    );
                    match self.client.ensure_template(tmpl).await {
                        Ok(t) => (
                            t.metadata
                                .as_ref()
                                .map(|m| m.atespace.clone())
                                .unwrap_or(tpl_atespace),
                            t.metadata.map(|m| m.name).unwrap_or(tpl_name),
                        ),
                        Err(e) => {
                            let msg = e.message().to_owned();
                            return Err(fail(
                                task,
                                &e,
                                "ensuring actor template",
                                reason::TEMPLATE_CREATION_FAILED,
                                msg,
                            ));
                        }
                    }
                }
                Ok((tpl_atespace, tpl_name, None)) => {
                    if let Err(e) = self
                        .client
                        .get_actor_template(&tpl_atespace, &tpl_name)
                        .await
                    {
                        let msg = e.message().to_owned();
                        return Err(fail(
                            task,
                            &e,
                            "getting actor template",
                            reason::TEMPLATE_CREATION_FAILED,
                            msg,
                        ));
                    }
                    (tpl_atespace, tpl_name)
                }
                Err(e) => {
                    return Err(Status::invalid_argument(format!(
                        "resolving profile template: {e}"
                    )));
                }
            };

        // A task at the default workspace path can start from the pre-warmed
        // snapshot; one at another path runs setup itself.
        let ws_path = task.spec.as_ref().unwrap().workspace_path();
        let default_path = ws_path.is_empty() || ws_path == rax_api::DEFAULT_WORKSPACE_PATH;
        let prewarm = self
            .workspaces
            .as_ref()
            .is_some_and(|w| w.prewarm_enabled());
        let mut source_tag = String::new();
        if default_path
            && prewarm
            && let (Some(ws), Some(workspaces)) = (workspace, self.workspaces.as_ref())
            && needs_prewarm_snapshot(ws.spec.as_ref())
        {
            let gw_name = ws
                .spec
                .as_ref()
                .and_then(|s| s.setup.as_ref())
                .and_then(|s| s.gateway.as_ref())
                .map(|g| g.name.clone())
                .filter(|g| !g.is_empty());
            let setup_gateway = match (gw_name, self.store.as_ref()) {
                (Some(gw), Some(store)) => store.get_gateway(&atespace, &gw).await.ok(),
                _ => None,
            };
            match workspaces
                .ensure_snapshot_tag(ws, &effective, setup_gateway.as_ref())
                .await
            {
                Ok(tag) => source_tag = tag,
                Err(e) => {
                    return Err(Status::failed_precondition(format!(
                        "resolving workspace snapshot tag: {e}"
                    )));
                }
            }
        }

        if let Err(e) = self
            .client
            .ensure_actor_from_tag(&atespace, &name, &template_atespace, &template, &source_tag)
            .await
        {
            let msg = e.to_string();
            return Err(fail(
                task,
                &e,
                "ensuring actor",
                reason::ACTOR_CREATION_FAILED,
                msg,
            ));
        }

        let commands = task.spec.as_ref().unwrap().commands.clone();
        let st = task.status.as_mut().unwrap();
        st.ate_template = Some(ObjectRef {
            name: template,
            atespace: template_atespace,
        });
        if !commands.is_empty() && st.resolved_argv.is_empty() {
            st.resolved_argv = commands;
        }
        if default_path && prewarm && !condition_true(st, condition::WORKSPACE_READY) {
            let message = if source_tag.is_empty() {
                "Workspace requires no setup".to_owned()
            } else {
                format!("Workspace seeded from snapshot tag {source_tag}")
            };
            set_condition(
                st,
                condition::WORKSPACE_READY,
                "True",
                reason::SETUP_COMPLETE,
                message,
            );
        }
        Ok(())
    }

    /// Makes sure the actor of a task bound to a Gateway has egress rules.
    async fn bind_gateway(&self, task: &mut Task, gateway: Option<&Gateway>) -> Result<(), Status> {
        let gw_name = task
            .spec
            .as_ref()
            .and_then(|s| s.gateway.as_ref())
            .map(|g| g.name.clone())
            .unwrap_or_default();
        if gw_name.is_empty() {
            return Ok(());
        }
        let (atespace, actor) = atespace_and_name(task);
        let err = match self.client.get_actor_egress_policy(&atespace, &actor).await {
            Ok(_) => return Ok(()),
            Err(e) if e.code() != Code::NotFound => e,
            Err(_) => match gateway {
                None => SubstrateError::new(
                    "",
                    Status::failed_precondition(format!("not available in atespace {atespace:?}")),
                ),
                Some(gw) => {
                    let rules = egress_rules(gw);
                    match self
                        .client
                        .ensure_actor_egress_policy(&atespace, &actor, &rules)
                        .await
                    {
                        Ok(()) => return Ok(()),
                        Err(e) => e,
                    }
                }
            },
        };
        let msg = format!("gateway {gw_name:?}: {}", err.message());
        Err(fail(
            task,
            &err,
            &format!("binding gateway {gw_name:?}"),
            reason::GATEWAY_BINDING_FAILED,
            msg,
        ))
    }
}

impl TaskReconciler {
    async fn delete_task_templates(
        &self,
        atespace: &str,
        task: &str,
    ) -> Result<(), SubstrateError> {
        let templates = self.client.list_actor_templates(atespace).await?;
        let mut first_err = None;
        for name in templates
            .iter()
            .filter_map(|t| t.metadata.as_ref())
            .map(|m| m.name.as_str())
            .filter(|n| is_task_template(task, n))
        {
            info!(
                atespace,
                task,
                template = name,
                "deleting Substrate actor template for task"
            );
            let mut result = Ok(());
            for attempt in 0..self.opts.template_delete_attempts.max(1) {
                if attempt > 0 {
                    tokio::time::sleep(self.opts.template_delete_interval).await;
                }
                result = self.client.delete_actor_template(atespace, name).await;
                if result.is_ok() {
                    break;
                }
            }
            if let Err(e) = result {
                first_err.get_or_insert(e);
            }
        }
        first_err.map_or(Ok(()), Err)
    }
}

fn existing_actor_error(error: SubstrateError) -> Status {
    if error.code() == Code::NotFound {
        Status::failed_precondition(
            "the task's actor no longer exists on Substrate; delete the task and create it again",
        )
    } else {
        error.to_status()
    }
}

#[async_trait]
impl Reconciler for TaskReconciler {
    async fn provision(
        &self,
        task: &mut Task,
        workspace: Option<Workspace>,
        gateway: Option<Gateway>,
    ) -> Result<(), Status> {
        let prev = task.status.clone();
        self.ensure_substrate_resources(task, workspace.as_ref())
            .await?;
        let (atespace, actor) = atespace_and_name(task);
        info!(actor, "suspending actor on Substrate");
        if let Err(e) = self.client.suspend_actor(&atespace, &actor).await {
            task.status = prev;
            return Err(e.context("suspending actor").to_status());
        }
        if let Err(e) = self.bind_gateway(task, gateway.as_ref()).await {
            task.status
                .get_or_insert_with(Default::default)
                .ate_template = prev.and_then(|p| p.ate_template);
            return Err(e);
        }
        info!(actor, "task suspended");
        Ok(())
    }

    async fn suspend(
        &self,
        task: &mut Task,
        _workspace: Option<Workspace>,
        _gateway: Option<Gateway>,
    ) -> Result<(), Status> {
        let (atespace, actor) = atespace_and_name(task);
        self.client
            .suspend_actor(&atespace, &actor)
            .await
            .map_err(existing_actor_error)
    }

    async fn resume(
        &self,
        task: &mut Task,
        workspace: Option<Workspace>,
        _gateway: Option<Gateway>,
    ) -> Result<(), Status> {
        let (atespace, actor) = atespace_and_name(task);
        let existing = self
            .client
            .get_actor(&atespace, &actor)
            .await
            .map_err(existing_actor_error)?;
        if existing
            .status
            .as_ref()
            .is_some_and(|status| status.state == ateapi::ActorState::Crashed as i32)
        {
            self.client
                .revert_actor(&atespace, &actor)
                .await
                .map_err(existing_actor_error)?;
        }
        info!(actor, "resuming actor on Substrate worker");
        let worker = match self.client.resume_actor(&atespace, &actor).await {
            Ok((_, ip)) => ip,
            Err(e) if e.code() == Code::NotFound => return Err(existing_actor_error(e)),
            Err(e) => {
                let msg = e.to_string();
                return Err(fail(
                    task,
                    &e,
                    "resuming actor",
                    reason::ACTOR_RESUME_FAILED,
                    msg,
                ));
            }
        };

        let already_ready = task
            .status
            .as_ref()
            .is_some_and(|st| condition_true(st, condition::WORKSPACE_READY));
        let mut not_ready = format!("Workspace is initializing at {worker}");
        let mut workspace_ready = already_ready;
        let mut setup_failed = false;

        let body = task_push_body(task, workspace.as_ref());
        let push = match body {
            Ok(body) => {
                push_to_runner(
                    &self.opts.probe,
                    &self.opts.router_url,
                    &atespace,
                    &actor,
                    RUNNER_TASK_PATH,
                    &body,
                    self.opts.workspace_ready_poll_interval,
                    self.opts.workspace_ready_timeout,
                )
                .await
            }
            Err(e) => Err(e),
        };
        match push {
            Ok(()) => workspace_ready = true,
            Err(e) if e == "router URL is not set" => {
                warn!(actor, "cannot push the task to the runner: {e}");
                not_ready = e;
            }
            Err(e) if e.starts_with("workspace setup failed") && !already_ready => {
                setup_failed = true;
                not_ready = e;
            }
            Err(e) => {
                return Err(Status::unavailable(format!(
                    "runner at {worker} did not complete the task push: {e}"
                )));
            }
        }

        let st = task.status.get_or_insert_with(Default::default);
        if already_ready {
        } else if workspace_ready {
            set_condition(
                st,
                condition::WORKSPACE_READY,
                "True",
                reason::SETUP_COMPLETE,
                format!("Workspace setup completed at {worker}"),
            );
        } else if setup_failed {
            set_condition(
                st,
                condition::WORKSPACE_READY,
                "False",
                reason::SETUP_FAILED,
                not_ready,
            );
        } else {
            set_condition(
                st,
                condition::WORKSPACE_READY,
                "False",
                reason::INITIALIZING,
                not_ready,
            );
        }
        info!(actor, worker, workspace_ready, "task resumed");
        Ok(())
    }

    async fn delete(&self, task: &Task) -> Result<(), Status> {
        let (atespace, name) = atespace_and_name(task);
        let atespace = if atespace.is_empty() {
            DEFAULT_ATESPACE
        } else {
            &atespace
        };
        let name = name.as_str();
        info!(atespace, task = name, "deleting Substrate actor for task");
        self.client
            .delete_actor(atespace, name)
            .await
            .map_err(|e| e.to_status())?;
        let template = task
            .status
            .as_ref()
            .and_then(|s| s.ate_template.as_ref())
            .map(|t| t.name.as_str())
            .unwrap_or("");
        let own_template = task
            .spec
            .as_ref()
            .and_then(|s| s.profile.as_ref())
            .and_then(|p| p.ate_template.as_ref())
            .is_some_and(|t| !t.name.is_empty())
            || (!template.is_empty() && !is_task_template(name, template));
        if own_template {
            return Ok(());
        }
        if let Err(e) = self.delete_task_templates(atespace, name).await {
            warn!(task = name, error = %e, "could not clean up actor templates for task");
        }
        Ok(())
    }
}

/// Reports whether a workspace declares setup steps or a profile worth
/// capturing in a snapshot.
pub fn needs_prewarm_snapshot(spec: Option<&rax_api::v1alpha1::WorkspaceSpec>) -> bool {
    let Some(spec) = spec else { return false };
    if spec.profile.as_ref().is_some_and(|p| {
        !p.image.is_empty()
            || p.ate_template.as_ref().is_some_and(|t| !t.name.is_empty())
            || p.resources.is_some()
    }) {
        return true;
    }
    let s = spec.setup.as_ref();
    s.is_some_and(|s| {
        !s.git.is_empty() || !s.files.is_empty() || s.skills.is_some() || !s.commands.is_empty()
    })
}

/// Runs a workspace's setup inside a temporary setup actor and waits for the
/// runner to report it finished.
#[async_trait]
pub trait SetupRunner: Send + Sync {
    async fn run_setup(&self, atespace: &str, actor: &str, ws: &Workspace) -> Result<(), String>;
}

/// Pushes a Workspace to the runner's setup endpoint through the router.
pub struct HttpSetupRunner {
    pub probe: HttpProbe,
    pub router_url: String,
    pub accept_timeout: Duration,
    pub poll_interval: Duration,
}

impl HttpSetupRunner {
    pub fn new(probe: HttpProbe, router_url: String) -> Self {
        Self {
            probe,
            router_url,
            accept_timeout: Duration::from_secs(120),
            poll_interval: Duration::from_millis(500),
        }
    }
}

#[async_trait]
impl SetupRunner for HttpSetupRunner {
    async fn run_setup(&self, atespace: &str, actor: &str, ws: &Workspace) -> Result<(), String> {
        let body = to_yaml(ws).map_err(|e| format!("encoding workspace: {e}"))?;
        push_to_runner(
            &self.probe,
            &self.router_url,
            atespace,
            actor,
            RUNNER_SETUP_PATH,
            body.as_bytes(),
            self.poll_interval,
            self.accept_timeout,
        )
        .await
    }
}

/// Executes Workspace snapshot pre-warming, lazy snapshot resolution and Tag
/// cleanup. Its methods are called inline by the API handlers.
pub struct WorkspaceManager {
    client: Client,
    locker: Arc<dyn Locker>,
    store: Option<Arc<dyn ResourceStore>>,
    setup: Option<Arc<dyn SetupRunner>>,
    runner_image: String,
    max_setup_attempts: u32,
}

impl WorkspaceManager {
    pub fn new(
        client: Client,
        locker: Arc<dyn Locker>,
        store: Option<Arc<dyn ResourceStore>>,
        setup: Option<Arc<dyn SetupRunner>>,
        runner_image: String,
    ) -> Self {
        Self {
            client,
            locker,
            store,
            setup,
            runner_image,
            max_setup_attempts: DEFAULT_MAX_SETUP_ATTEMPTS,
        }
    }

    pub fn prewarm_enabled(&self) -> bool {
        self.setup.is_some()
    }

    /// Builds a workspace's default snapshot and translates the outcome into
    /// the status the store keeps.
    pub async fn prepare(
        &self,
        ws: &Workspace,
        setup_gateway: Option<&Gateway>,
    ) -> (WorkspaceStatus, Result<(), String>) {
        let mut st = WorkspaceStatus {
            phase: WORKSPACE_PREPARING.into(),
            ..Default::default()
        };
        if !needs_prewarm_snapshot(ws.spec.as_ref()) {
            st.phase = WORKSPACE_READY.into();
            return (st, Ok(()));
        }
        match self
            .ensure_snapshot_tag_inner(ws, None, setup_gateway, false)
            .await
        {
            Ok(tag) => {
                st.phase = WORKSPACE_READY.into();
                set_workspace_condition(
                    &mut st,
                    WORKSPACE_CONDITION_SETUP_COMPLETE,
                    "True",
                    reason::SETUP_COMPLETE,
                    "Workspace setup completed",
                );
                set_workspace_condition(
                    &mut st,
                    WORKSPACE_CONDITION_SNAPSHOT_READY,
                    "True",
                    reason::SNAPSHOT_READY,
                    &format!("Snapshot tag {tag} ready"),
                );
                (st, Ok(()))
            }
            Err(e) => {
                st.phase = WORKSPACE_FAILED.into();
                st.last_setup_error = e.clone();
                set_workspace_condition(
                    &mut st,
                    WORKSPACE_CONDITION_SETUP_COMPLETE,
                    "False",
                    reason::SETUP_FAILED,
                    &e,
                );
                set_workspace_condition(
                    &mut st,
                    WORKSPACE_CONDITION_SNAPSHOT_READY,
                    "False",
                    reason::SNAPSHOT_TAG_FAILED,
                    &e,
                );
                (st, Err(e))
            }
        }
    }

    /// Resolves or builds the cached snapshot Tag for a (Workspace, Profile)
    /// pair on behalf of lazy task provisioning.
    pub async fn ensure_snapshot_tag(
        &self,
        ws: &Workspace,
        prof: &Profile,
        setup_gateway: Option<&Gateway>,
    ) -> Result<String, String> {
        self.ensure_snapshot_tag_inner(ws, Some(prof), setup_gateway, true)
            .await
    }

    async fn ensure_snapshot_tag_inner(
        &self,
        ws: &Workspace,
        prof: Option<&Profile>,
        setup_gateway: Option<&Gateway>,
        hold_workspace_rlock: bool,
    ) -> Result<String, String> {
        if !self.prewarm_enabled() {
            return Err("workspace snapshot pre-warming is not configured".into());
        }
        let atespace = ws
            .metadata
            .as_ref()
            .map(|m| m.atespace.clone())
            .filter(|a| !a.is_empty())
            .unwrap_or_else(|| DEFAULT_ATESPACE.into());
        let ws_name = ws
            .metadata
            .as_ref()
            .map(|m| m.name.clone())
            .unwrap_or_default();
        let ws_uid = ws
            .metadata
            .as_ref()
            .map(|m| m.uid.clone())
            .unwrap_or_default();
        if ws_uid.is_empty() {
            return Err(format!(
                "workspace {atespace}/{ws_name} is missing metadata.uid"
            ));
        }
        if let Err(e) = self.client.ensure_atespace(&atespace).await {
            return Err(format!("ensuring atespace {atespace:?}: {e}"));
        }
        let profile = prof.or_else(|| ws.spec.as_ref().and_then(|s| s.profile.as_ref()));
        let (_, template_name) = match profile {
            Some(p) => match resolve_profile_template(&atespace, p, &self.runner_image) {
                Ok((tpl_atespace, name, Some(tmpl))) => {
                    match self.client.ensure_template(tmpl).await {
                        Ok(t) => (
                            t.metadata
                                .as_ref()
                                .map(|m| m.atespace.clone())
                                .unwrap_or(tpl_atespace),
                            t.metadata.map(|m| m.name).unwrap_or(name),
                        ),
                        Err(e) => return Err(format!("ensuring actor template: {e}")),
                    }
                }
                Ok((_, name, None)) => (atespace.clone(), name),
                Err(e) => return Err(e.to_string()),
            },
            None => return Ok(String::new()),
        };

        let tag_name = workspace_tag_name(&ws_uid, &template_name, 1);
        match self.client.get_tag(&atespace, &tag_name).await {
            Ok(tag) if is_tag_completed(&tag) => return Ok(tag_name),
            Ok(_) => {}
            Err(e) if e.code() != Code::NotFound => {
                return Err(format!("checking tag {atespace}/{tag_name}: {e}"));
            }
            Err(_) => {}
        }

        if hold_workspace_rlock {
            let guard = self
                .locker
                .rlock("workspace", &atespace, &ws_name)
                .await
                .map_err(|e| {
                    format!("acquiring shared lock on workspace {atespace}/{ws_name}: {e}")
                })?;
            self.verify_live_workspace(&atespace, &ws_name, &ws_uid)
                .await?;
            let out = self
                .ensure_tag_locked(ws, &atespace, &tag_name, setup_gateway)
                .await;
            guard.release().await;
            return out;
        }
        self.ensure_tag_locked(ws, &atespace, &tag_name, setup_gateway)
            .await
    }

    async fn ensure_tag_locked(
        &self,
        ws: &Workspace,
        atespace: &str,
        tag_name: &str,
        setup_gateway: Option<&Gateway>,
    ) -> Result<String, String> {
        let guard = self
            .locker
            .lock("workspace-tag", atespace, tag_name)
            .await
            .map_err(|e| format!("locking workspace tag {atespace}/{tag_name}: {e}"))?;
        let out = async {
            match self.client.get_tag(atespace, tag_name).await {
                Ok(tag) if is_tag_completed(&tag) => return Ok(tag_name.to_owned()),
                Ok(_) => {
                    self.client
                        .delete_tag(atespace, tag_name)
                        .await
                        .map_err(|e| format!("deleting incomplete tag: {e}"))?;
                }
                Err(e) if e.code() != Code::NotFound => {
                    return Err(format!("checking tag {atespace}/{tag_name}: {e}"));
                }
                Err(_) => {}
            }
            let profile = ws
                .spec
                .as_ref()
                .and_then(|s| s.profile.as_ref())
                .cloned()
                .unwrap_or_default();
            let (_, template_name, _) =
                resolve_profile_template(atespace, &profile, &self.runner_image)
                    .map_err(|e| e.to_string())?;
            let mut last = String::new();
            for attempt in 1..=self.max_setup_attempts {
                match self
                    .build_snapshot_with_setup_actor(
                        ws,
                        atespace,
                        &template_name,
                        tag_name,
                        setup_gateway,
                    )
                    .await
                {
                    Ok(()) => return Ok(tag_name.to_owned()),
                    Err(e) => {
                        last = e;
                        if attempt == self.max_setup_attempts {
                            break;
                        }
                        tokio::time::sleep(SETUP_RETRY_BACKOFF).await;
                    }
                }
            }
            Err(last)
        }
        .await;
        guard.release().await;
        out
    }

    async fn verify_live_workspace(
        &self,
        atespace: &str,
        ws_name: &str,
        expected_uid: &str,
    ) -> Result<(), String> {
        let Some(store) = &self.store else {
            return Ok(());
        };
        let live = store
            .get_workspace(atespace, ws_name)
            .await
            .map_err(|e| match e {
                StoreError::NotFound => {
                    format!("workspace {ws_name:?} not found in atespace {atespace:?}")
                }
                e => format!("getting workspace {atespace}/{ws_name}: {e}"),
            })?;
        if live.metadata.as_ref().map(|m| m.uid.as_str()) != Some(expected_uid) {
            return Err(format!(
                "workspace {ws_name:?} in atespace {atespace:?} was recreated"
            ));
        }
        let phase = live
            .status
            .as_ref()
            .map(|s| s.phase.as_str())
            .unwrap_or_default();
        if phase != WORKSPACE_READY {
            return Err(format!(
                "workspace {ws_name:?} in atespace {atespace:?} is not Ready"
            ));
        }
        Ok(())
    }

    async fn build_snapshot_with_setup_actor(
        &self,
        ws: &Workspace,
        atespace: &str,
        template_name: &str,
        tag_name: &str,
        setup_gateway: Option<&Gateway>,
    ) -> Result<(), String> {
        let ws_uid = ws
            .metadata
            .as_ref()
            .map(|m| m.uid.clone())
            .unwrap_or_default();
        let prefix = setup_actor_prefix(&ws_uid);
        let nonce = format!("{:08x}", rand::random::<u32>());
        let actor = format!("{prefix}{nonce}");
        let setup = self
            .setup
            .as_ref()
            .ok_or_else(|| "no setup runner is configured".to_owned())?;

        let out = async {
            self.client
                .ensure_actor(atespace, &actor, atespace, template_name)
                .await
                .map_err(|e| format!("ensuring setup actor: {e}"))?;
            if let Some(gw) = setup_gateway {
                let rules = egress_rules(gw);
                self.client
                    .ensure_actor_egress_policy(atespace, &actor, &rules)
                    .await
                    .map_err(|e| format!("binding setup gateway: {e}"))?;
            }
            self.client
                .resume_actor(atespace, &actor)
                .await
                .map_err(|e| format!("resuming setup actor: {e}"))?;
            setup.run_setup(atespace, &actor, ws).await?;
            self.client
                .suspend_actor_and_wait_for_snapshot(atespace, &actor)
                .await
                .map_err(|e| format!("suspending setup actor: {e}"))?;
            match self.client.create_tag(atespace, tag_name, &actor).await {
                Ok(_) => Ok(()),
                Err(e) if e.code() == Code::AlreadyExists => {
                    self.client
                        .delete_tag(atespace, tag_name)
                        .await
                        .map_err(|e| format!("deleting incomplete tag: {e}"))?;
                    self.client
                        .create_tag(atespace, tag_name, &actor)
                        .await
                        .map(|_| ())
                        .map_err(|e| format!("creating snapshot tag: {e}"))
                }
                Err(e) => Err(format!("creating snapshot tag: {e}")),
            }
        }
        .await;

        let cleanup = tokio::time::timeout(
            Duration::from_secs(15),
            self.client.delete_actor(atespace, &actor),
        )
        .await;
        if !matches!(cleanup, Ok(Ok(()))) {
            warn!(atespace, actor, "could not clean up workspace setup actor");
        }
        out
    }

    /// Removes every snapshot Tag and stranded setup actor of a workspace.
    pub async fn delete(&self, atespace: &str, workspace_uid: &str) -> Result<(), String> {
        let atespace = if atespace.is_empty() {
            DEFAULT_ATESPACE
        } else {
            atespace
        };
        let mut errors = Vec::new();
        let prefix = crate::profile::workspace_tag_prefix(workspace_uid);
        match self.client.list_tags(atespace).await {
            Ok(tags) => {
                for name in tags
                    .iter()
                    .filter_map(|t| t.metadata.as_ref())
                    .map(|m| m.name.as_str())
                    .filter(|n| n.starts_with(&prefix))
                {
                    if let Err(e) = self.client.delete_tag(atespace, name).await {
                        errors.push(e.to_string());
                    }
                }
            }
            Err(e) => errors.push(e.to_string()),
        }
        let prefix = setup_actor_prefix(workspace_uid);
        match self.client.list_actors(atespace).await {
            Ok(actors) => {
                for name in actors
                    .iter()
                    .filter_map(|a| a.metadata.as_ref())
                    .map(|m| m.name.as_str())
                    .filter(|n| n.starts_with(&prefix))
                {
                    if let Err(e) = self.client.delete_actor(atespace, name).await {
                        errors.push(e.to_string());
                    }
                }
            }
            Err(e) => errors.push(e.to_string()),
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }
}

fn is_tag_completed(tag: &ateapi::Tag) -> bool {
    tag.status
        .as_ref()
        .and_then(|s| s.snapshot.as_ref())
        .and_then(|s| s.durable_snapshot.as_ref())
        .is_some_and(|d| d.state == SnapshotStorageState::Completed as i32)
}

fn set_workspace_condition(
    st: &mut WorkspaceStatus,
    cond_type: &str,
    status: &str,
    reason: &str,
    message: &str,
) {
    let cond = Condition {
        r#type: cond_type.into(),
        status: status.into(),
        update_time: Some(now()),
        reason: reason.into(),
        message: message.into(),
    };
    match st.conditions.iter_mut().find(|c| c.r#type == cond_type) {
        Some(c) => *c = cond,
        None => st.conditions.push(cond),
    }
}

/// Reads task actors from Substrate.
pub struct SubstrateActors {
    client: Client,
}

impl SubstrateActors {
    pub fn new(client: Client) -> Self {
        Self { client }
    }
}

fn actor_state(n: i32) -> ActorState {
    use ateapi::ActorState as S;
    match S::try_from(n) {
        Ok(S::Unspecified) => ActorState::Unspecified,
        Ok(S::Resuming) => ActorState::Resuming,
        Ok(S::Running) => ActorState::Running,
        Ok(S::Suspending) => ActorState::Suspending,
        Ok(S::Suspended) => ActorState::Suspended,
        Ok(S::Crashed) => ActorState::Crashed,
        Ok(S::Deleting) => ActorState::Deleting,
        Ok(S::Reverting) => ActorState::Reverting,
        Err(_) => ActorState::Other(n),
    }
}

fn to_actor(a: &ateapi::Actor) -> Actor {
    let status = a.status.as_ref();
    Actor {
        name: a
            .metadata
            .as_ref()
            .map(|m| m.name.clone())
            .unwrap_or_default(),
        uid: a
            .metadata
            .as_ref()
            .map(|m| m.uid.clone())
            .unwrap_or_default(),
        state: actor_state(status.map_or(0, |s| s.state)),
        worker_ip: worker_ip(a),
        crash_message: status
            .and_then(|s| s.crash.as_ref())
            .map(|c| c.message.clone())
            .unwrap_or_default(),
    }
}

#[async_trait]
impl Actors for SubstrateActors {
    async fn get_actor(&self, atespace: &str, name: &str) -> Result<Option<Actor>, Status> {
        match self.client.get_actor(atespace, name).await {
            Ok(a) => Ok(Some(to_actor(&a))),
            Err(e) if e.code() == Code::NotFound => Ok(None),
            Err(e) => Err(e.to_status()),
        }
    }

    async fn list_actors(&self, atespace: &str) -> Result<Vec<Actor>, Status> {
        let actors = self
            .client
            .list_actors(atespace)
            .await
            .map_err(|e| e.to_status())?;
        Ok(actors.iter().map(to_actor).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn template_names_follow_the_spec() {
        let env = std::collections::BTreeMap::from([("A".to_owned(), "1".to_owned())]);
        let a = task_template_name("t", "img", &env);
        assert!(is_task_template("t", &a), "{a}");
        assert_eq!(a, task_template_name("t", "img", &env));
        assert_ne!(a, task_template_name("t", "img2", &env));
        assert_ne!(
            a,
            task_template_name("t", "img", &std::collections::BTreeMap::new())
        );
        let mut h = Sha256::new();
        h.update(b"imgA=1;");
        assert_eq!(a, format!("t-tmpl-{}", hex::encode(&h.finalize()[..4])));
    }

    #[test]
    fn template_pattern() {
        assert!(is_task_template("t", "t-tmpl-0123abcd"));
        assert!(!is_task_template("t", "t-tmpl-0123ABCD"));
        assert!(!is_task_template("t", "t-tmpl-0123abc"));
        assert!(!is_task_template("t", "t-other-tmpl-0123abcd"));
        assert!(!is_task_template("t", "tt-tmpl-0123abcd"));
        assert!(!is_task_template("t.x", "tax-tmpl-0123abcd"));
    }
}
