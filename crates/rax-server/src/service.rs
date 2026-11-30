//! The `ax.v1alpha1.AX` gRPC service.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use rax_api::v1alpha1::{
    self as api, Gateway, ObjectMeta, Task, TaskSpec, TaskStatus, Workspace, WorkspaceStatus,
    ax_server::Ax,
};
use rax_store::{DEFAULT_ATESPACE, Locker, MemoryLocker, ResourceStore, Store, StoreError};
use serde::{Deserialize, Serialize};
use tonic::{Request, Response, Status};

use crate::controller::WorkspaceManager;
use crate::tasks::{Tasks, now};
use crate::{Actors, Reconciler, is_transient};

const DEFAULT_PAGE_SIZE: i64 = 50;
const MAX_PAGE_SIZE: i64 = 1000;
const WORKSPACE_STATUS_UPDATE_TIMEOUT: Duration = Duration::from_secs(10);

/// The constants a workspace's status reports.
const WORKSPACE_PREPARING: &str = "Preparing";
const WORKSPACE_FAILED: &str = "Failed";

#[derive(Default, Clone)]
pub struct ServerOptions {
    /// Serializes changes to a resource. It must be shared by every server
    /// replica; it defaults to an in-process [`MemoryLocker`].
    pub locker: Option<Arc<dyn Locker>>,
    /// Drives task actors on Substrate. Without it, tasks are only stored.
    pub reconciler: Option<Arc<dyn Reconciler>>,
    /// Reads the parts of a task's status owned by its actor, which the store
    /// never holds. Without it, tasks are returned as stored.
    pub actors: Option<Arc<dyn Actors>>,
    /// Pre-warms Workspace snapshots. Without it, workspaces are stored but
    /// never prepared.
    pub workspaces: Option<Arc<WorkspaceManager>>,
}

/// The AX API. Its methods can be called directly, or served over gRPC
/// through the [`Ax`] trait.
#[derive(Clone)]
pub struct AxService {
    tasks: Tasks,
    resources: Arc<dyn ResourceStore>,
    locker: Arc<dyn Locker>,
    reconciler: Option<Arc<dyn Reconciler>>,
    workspaces: Option<Arc<WorkspaceManager>>,
}

fn atespace_or_default(atespace: &str) -> String {
    if atespace.is_empty() {
        DEFAULT_ATESPACE.into()
    } else {
        atespace.into()
    }
}

fn not_found(kind: &str, name: &str, atespace: &str) -> Status {
    Status::not_found(format!(
        "{kind} {name:?} not found in atespace {atespace:?}"
    ))
}

fn read_error(kind: &str, name: &str, atespace: &str) -> impl FnOnce(StoreError) -> Status {
    move |e| match e {
        StoreError::NotFound => not_found(kind, name, atespace),
        e => Status::internal(format!("getting {kind}: {e}")),
    }
}

fn internal(context: &str) -> impl FnOnce(StoreError) -> Status + '_ {
    move |e| Status::internal(format!("{context}: {e}"))
}

/// A page token carries the offset its page starts at and the atespace it was
/// issued for.
#[derive(Serialize, Deserialize)]
struct PageToken {
    atespace: String,
    offset: i64,
}

/// Returns the offset and size of the page a List request asks for.
fn page_start(atespace: &str, page_size: i32, token: &str) -> Result<(i64, i64), Status> {
    if page_size < 0 {
        return Err(Status::invalid_argument("page_size must not be negative"));
    }
    let size = if page_size == 0 {
        DEFAULT_PAGE_SIZE
    } else {
        i64::from(page_size).min(MAX_PAGE_SIZE)
    };
    if token.is_empty() {
        return Ok((0, size));
    }
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(token)
        .map_err(|_| Status::invalid_argument("invalid page_token"))?;
    let t: PageToken = serde_json::from_slice(&decoded)
        .map_err(|_| Status::invalid_argument("invalid page_token"))?;
    if t.atespace != atespace || t.offset < 0 {
        return Err(Status::invalid_argument("invalid page_token"));
    }
    Ok((t.offset, size))
}

/// Returns the first `size` items and the token of the page after them.
fn page_of<T>(items: Vec<T>, atespace: &str, offset: i64, size: i64) -> (Vec<T>, String) {
    if items.len() as i64 <= size {
        return (items, String::new());
    }
    let token = PageToken {
        atespace: atespace.into(),
        offset: offset + size,
    };
    let data = serde_json::to_vec(&token).expect("a page token serializes");
    let next = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(data);
    (items.into_iter().take(size as usize).collect(), next)
}

impl AxService {
    pub fn new(store: Arc<dyn Store>, opts: ServerOptions) -> Self {
        Self {
            tasks: Tasks::new(store.clone(), opts.actors),
            resources: store,
            locker: opts.locker.unwrap_or_else(|| Arc::new(MemoryLocker::new())),
            reconciler: opts.reconciler,
            workspaces: opts.workspaces,
        }
    }

    /// Runs `f` holding the exclusive lock for one resource.
    async fn locked<T>(
        &self,
        kind: &str,
        atespace: &str,
        name: &str,
        f: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        let guard = self
            .locker
            .lock(kind, atespace, name)
            .await
            .map_err(|e| Status::aborted(format!("locking {kind} {atespace}/{name}: {e}")))?;
        let out = f.await;
        guard.release().await;
        out
    }

    // --- Tasks ---

    pub async fn get_task(&self, req: api::GetTaskRequest) -> Result<Task, Status> {
        let atespace = atespace_or_default(&req.atespace);
        self.tasks
            .get(&atespace, &req.name)
            .await
            .map_err(read_error("task", &req.name, &atespace))
    }

    pub async fn list_tasks(
        &self,
        req: api::ListTasksRequest,
    ) -> Result<api::ListTasksResponse, Status> {
        let (offset, size) = page_start(&req.atespace, req.page_size, &req.page_token)?;
        let tasks = self
            .tasks
            .list(&req.atespace, size + 1, offset)
            .await
            .map_err(internal("listing tasks"))?;
        let (tasks, next_page_token) = page_of(tasks, &req.atespace, offset, size);
        Ok(api::ListTasksResponse {
            tasks,
            next_page_token,
        })
    }

    pub async fn create_task(&self, req: api::CreateTaskRequest) -> Result<Task, Status> {
        let mut task = req
            .task
            .ok_or_else(|| Status::invalid_argument("task required"))?;
        rax_api::validate_task(&task).map_err(|e| Status::invalid_argument(e.to_string()))?;
        let meta = task.metadata.get_or_insert_with(Default::default);
        if meta.atespace.is_empty() {
            meta.atespace = DEFAULT_ATESPACE.into();
        }
        // metadata.uid, the timestamps and status are server-assigned.
        meta.uid.clear();
        meta.create_time = None;
        meta.delete_time = None;
        task.status = None;
        let (atespace, name) = (meta.atespace.clone(), meta.name.clone());
        self.locked(
            "task",
            &atespace,
            &name,
            self.create_task_locked(task, &atespace, &name),
        )
        .await
    }

    async fn create_task_locked(
        &self,
        mut task: Task,
        atespace: &str,
        name: &str,
    ) -> Result<Task, Status> {
        // A task is stored only once its actor exists, so a stored task is
        // never left over from a failed create.
        match self.tasks.get_stored(atespace, name).await {
            Ok(_) => {
                return Err(Status::failed_precondition(format!(
                    "task {atespace}/{name} already exists and is immutable"
                )));
            }
            Err(StoreError::NotFound) => {}
            Err(e) => return Err(Status::internal(format!("checking existing task: {e}"))),
        }

        let spec = task.spec.clone().unwrap_or_default();
        let workspace = self.required_workspace(atespace, &spec).await?;
        // A task without a profile runs its Workspace's; there is no default
        // image to fall back to.
        let task_sets_image = rax_api::profile_names_image(spec.profile.as_ref());
        let ws_sets_image = workspace
            .as_ref()
            .and_then(|w| w.spec.as_ref())
            .is_some_and(|s| rax_api::profile_names_image(s.profile.as_ref()));
        if !task_sets_image && !ws_sets_image {
            let ws_name = spec
                .workspace
                .as_ref()
                .map(|w| w.name.as_str())
                .unwrap_or("");
            return Err(Status::invalid_argument(format!(
                "spec.profile: image or ateTemplate.name is required because workspace {ws_name:?} sets no spec.profile"
            )));
        }
        let gateway = self.required_gateway(atespace, &spec).await?;

        let spec = task.spec.get_or_insert_with(TaskSpec::default);
        let st = task.status.get_or_insert_with(TaskStatus::default);
        if !spec.commands.is_empty() {
            st.resolved_argv = spec.commands.clone();
        }

        // New tasks start suspended: their actor is created and then
        // checkpointed, and Resume starts the task.
        if let Some(r) = &self.reconciler
            && let Err(e) = r
                .suspend(&mut task, workspace.clone(), gateway.clone())
                .await
        {
            self.delete_failed_create(&task).await;
            return Err(substrate_error("provisioning task on substrate", &e));
        }

        // The task is stored, and so created, only now that its actor exists.
        if task.api_version.is_empty() {
            task.api_version = rax_api::API_VERSION.into();
        }
        if task.kind.is_empty() {
            task.kind = rax_api::KIND_TASK.into();
        }
        let stamp = now();
        let meta = task.metadata.as_mut().expect("metadata was defaulted");
        meta.create_time = Some(stamp);
        meta.update_time = Some(stamp);
        meta.uid = new_uid();
        let uid = meta.uid.clone();
        let spec = task.spec.get_or_insert_with(TaskSpec::default);
        if spec.session_id.is_empty() {
            spec.session_id = uid;
        }
        self.tasks
            .save(&task)
            .await
            .map_err(internal("saving task"))?;

        // Report the actor as it is now, as GetTask would.
        self.tasks.apply_actor(&mut task).await;
        Ok(task)
    }

    async fn delete_failed_create(&self, task: &Task) {
        let Some(r) = &self.reconciler else { return };
        if let Err(e) = r.delete(task).await {
            tracing::warn!(
                task = %format!(
                    "{}/{}",
                    task.metadata.as_ref().map_or("", |m| &m.atespace),
                    task.metadata.as_ref().map_or("", |m| &m.name)
                ),
                error = %e.message(),
                "could not remove the actor of a failed create"
            );
        }
    }

    /// Loads the Workspace a task binds and checks it can start tasks.
    async fn required_workspace(
        &self,
        atespace: &str,
        spec: &TaskSpec,
    ) -> Result<Option<Workspace>, Status> {
        let Some(ws_name) = spec
            .workspace
            .as_ref()
            .map(|w| w.name.as_str())
            .filter(|n| !n.is_empty())
        else {
            return Ok(None);
        };
        let ws = match self.resources.get_workspace(atespace, ws_name).await {
            Ok(ws) => ws,
            Err(StoreError::NotFound) => {
                return Err(Status::failed_precondition(format!(
                    "workspace {ws_name:?} not found in atespace {atespace:?}"
                )));
            }
            Err(e) => {
                return Err(Status::internal(format!(
                    "getting workspace {ws_name:?}: {e}"
                )));
            }
        };
        match ws.status.as_ref().map(|s| s.phase.as_str()).unwrap_or("") {
            WORKSPACE_PREPARING => {
                return Err(Status::failed_precondition(format!(
                    "workspace {ws_name:?} in atespace {atespace:?} is still preparing"
                )));
            }
            WORKSPACE_FAILED => {
                return Err(Status::failed_precondition(format!(
                    "workspace {ws_name:?} in atespace {atespace:?} failed setup: {}",
                    ws.status
                        .as_ref()
                        .map_or("", |s| s.last_setup_error.as_str())
                )));
            }
            _ => {}
        }
        Ok(Some(ws))
    }

    /// Loads the Gateway a task binds, so its rules are checked before the
    /// task is stored.
    async fn required_gateway(
        &self,
        atespace: &str,
        spec: &TaskSpec,
    ) -> Result<Option<Gateway>, Status> {
        let Some(gw_name) = spec
            .gateway
            .as_ref()
            .map(|g| g.name.as_str())
            .filter(|n| !n.is_empty())
        else {
            return Ok(None);
        };
        match self.resources.get_gateway(atespace, gw_name).await {
            Ok(gw) => Ok(Some(gw)),
            Err(StoreError::NotFound) => Err(Status::failed_precondition(format!(
                "gateway {gw_name:?} not found in atespace {atespace:?}"
            ))),
            Err(e) => Err(Status::internal(format!(
                "getting gateway {gw_name:?}: {e}"
            ))),
        }
    }

    pub async fn delete_task(&self, req: api::DeleteTaskRequest) -> Result<(), Status> {
        let atespace = atespace_or_default(&req.atespace);
        let name = req.name;
        self.locked("task", &atespace, &name, async {
            let mut task = self
                .tasks
                .get_stored(&atespace, &name)
                .await
                .map_err(read_error("task", &name, &atespace))?;
            // Mark the task with a delete time while actor cleanup is in
            // progress, without changing its place in lists.
            let meta = task.metadata.get_or_insert_with(|| ObjectMeta {
                atespace: atespace.clone(),
                name: name.clone(),
                ..Default::default()
            });
            meta.delete_time = Some(now());
            self.tasks
                .save(&task)
                .await
                .map_err(internal("updating task delete_time"))?;
            self.tasks.delete(self.reconciler.as_deref(), &task).await
        })
        .await
    }

    pub async fn suspend_task(&self, req: api::SuspendTaskRequest) -> Result<Task, Status> {
        let atespace = atespace_or_default(&req.atespace);
        let name = req.name;
        self.locked("task", &atespace, &name, async {
            let mut task = self
                .tasks
                .get(&atespace, &name)
                .await
                .map_err(read_error("task", &name, &atespace))?;
            task.status.get_or_insert_with(Default::default);
            let ws = self.fetch_workspace(&atespace, &task).await?;
            let gw = self.fetch_gateway(&atespace, &task).await?;
            if let Some(r) = &self.reconciler {
                r.suspend(&mut task, ws, gw)
                    .await
                    .map_err(|e| substrate_error("suspending task on substrate", &e))?;
            }
            self.clear_stored_state(&mut task).await?;
            self.tasks.apply_actor(&mut task).await;
            Ok(task)
        })
        .await
    }

    pub async fn resume_task(&self, req: api::ResumeTaskRequest) -> Result<Task, Status> {
        let atespace = atespace_or_default(&req.atespace);
        let name = req.name;
        self.locked("task", &atespace, &name, async {
            let mut task = self
                .tasks
                .get(&atespace, &name)
                .await
                .map_err(read_error("task", &name, &atespace))?;
            task.status.get_or_insert_with(Default::default);
            let ws = self.fetch_workspace(&atespace, &task).await?;
            let gw = self.fetch_gateway(&atespace, &task).await?;
            if let Some(r) = &self.reconciler {
                r.resume(&mut task, ws, gw)
                    .await
                    .map_err(|e| substrate_error("resuming task on substrate", &e))?;
            }
            self.clear_stored_state(&mut task).await?;
            self.tasks.apply_actor(&mut task).await;
            Ok(task)
        })
        .await
    }

    /// Hands a task's state back to its actor after a suspend or resume
    /// succeeds: clears a deleteTime left by an earlier failed delete and the
    /// stored state and Ready condition, and stores the rest.
    async fn clear_stored_state(&self, task: &mut Task) -> Result<(), Status> {
        let meta = task.metadata.get_or_insert_with(Default::default);
        if meta.atespace.is_empty() {
            meta.atespace = DEFAULT_ATESPACE.into();
        }
        let (atespace, name) = (meta.atespace.clone(), meta.name.clone());
        let status = crate::tasks::stored_status(task.status.as_ref());
        task.status = Some(status.clone());
        if meta.delete_time.is_some() {
            meta.delete_time = None;
            self.tasks
                .save(task)
                .await
                .map_err(internal("clearing task delete_time"))?;
            return Ok(());
        }
        self.tasks
            .update(&atespace, &name, Some(&status))
            .await
            .map_err(internal("updating task status"))
    }

    async fn fetch_workspace(
        &self,
        atespace: &str,
        task: &Task,
    ) -> Result<Option<Workspace>, Status> {
        let name = task
            .spec
            .as_ref()
            .and_then(|s| s.workspace.as_ref())
            .map(|w| w.name.as_str())
            .unwrap_or("");
        if name.is_empty() {
            return Ok(None);
        }
        match self.resources.get_workspace(atespace, name).await {
            Ok(ws) => Ok(Some(ws)),
            Err(StoreError::NotFound) => Ok(None),
            Err(e) => Err(Status::internal(format!("getting workspace {name:?}: {e}"))),
        }
    }

    async fn fetch_gateway(&self, atespace: &str, task: &Task) -> Result<Option<Gateway>, Status> {
        let name = task
            .spec
            .as_ref()
            .and_then(|s| s.gateway.as_ref())
            .map(|g| g.name.as_str())
            .unwrap_or("");
        if name.is_empty() {
            return Ok(None);
        }
        match self.resources.get_gateway(atespace, name).await {
            Ok(gw) => Ok(Some(gw)),
            Err(StoreError::NotFound) => Ok(None),
            Err(e) => Err(Status::internal(format!("getting gateway {name:?}: {e}"))),
        }
    }

    // --- Workspaces ---

    pub async fn get_workspace(&self, req: api::GetWorkspaceRequest) -> Result<Workspace, Status> {
        let atespace = atespace_or_default(&req.atespace);
        self.resources
            .get_workspace(&atespace, &req.name)
            .await
            .map_err(read_error("workspace", &req.name, &atespace))
    }

    pub async fn list_workspaces(
        &self,
        req: api::ListWorkspacesRequest,
    ) -> Result<api::ListWorkspacesResponse, Status> {
        let (offset, size) = page_start(&req.atespace, req.page_size, &req.page_token)?;
        let workspaces = self
            .resources
            .list_workspaces(&req.atespace, size + 1, offset)
            .await
            .map_err(internal("listing workspaces"))?;
        let (workspaces, next_page_token) = page_of(workspaces, &req.atespace, offset, size);
        Ok(api::ListWorkspacesResponse {
            workspaces,
            next_page_token,
        })
    }

    /// Creates a workspace. Workspaces are immutable, and a newly created one
    /// is pre-warmed before the call returns.
    pub async fn create_workspace(
        &self,
        req: api::CreateWorkspaceRequest,
    ) -> Result<Workspace, Status> {
        let mut ws = req
            .workspace
            .ok_or_else(|| Status::invalid_argument("workspace required"))?;
        rax_api::validate_workspace(&ws).map_err(|e| Status::invalid_argument(e.to_string()))?;
        ws.status = None;
        ws.metadata = Some(default_metadata(ws.metadata.take(), None));
        let (atespace, name) = {
            let meta = ws.metadata.as_ref().expect("metadata was defaulted");
            (meta.atespace.clone(), meta.name.clone())
        };
        let prewarm = self
            .workspaces
            .as_ref()
            .is_some_and(|w| w.prewarm_enabled());
        self.locked("workspace", &atespace, &name, async {
            let (mut ws, setup_gateway) = self
                .save_or_load_workspace(ws, &atespace, &name, prewarm)
                .await?;
            if ws.status.as_ref().map(|s| s.phase.as_str()) != Some(WORKSPACE_PREPARING) {
                return Ok(ws);
            }
            self.prepare_workspace(&mut ws, setup_gateway).await
        })
        .await
    }

    async fn save_or_load_workspace(
        &self,
        mut ws: Workspace,
        atespace: &str,
        name: &str,
        prewarm: bool,
    ) -> Result<(Workspace, Option<Gateway>), Status> {
        let existing = match self.resources.get_workspace(atespace, name).await {
            Ok(existing) => Some(existing),
            Err(StoreError::NotFound) => None,
            Err(e) => {
                return Err(Status::internal(format!(
                    "checking existing workspace: {e}"
                )));
            }
        };
        if let Some(existing) = &existing {
            if existing.spec.clone().unwrap_or_default() != ws.spec.clone().unwrap_or_default() {
                return Err(Status::failed_precondition(format!(
                    "workspace {atespace}/{name} already exists and is immutable"
                )));
            }
            let phase = existing
                .status
                .as_ref()
                .map(|s| s.phase.as_str())
                .unwrap_or("");
            if phase == WORKSPACE_FAILED {
                return Err(Status::failed_precondition(format!(
                    "workspace {atespace}/{name} failed setup ({}); delete and recreate it",
                    existing
                        .status
                        .as_ref()
                        .map_or("", |s| s.last_setup_error.as_str())
                )));
            }
            if phase != WORKSPACE_PREPARING {
                return Ok((existing.clone(), None));
            }
        }
        let setup_gateway = self
            .lookup_setup_gateway(atespace, ws.spec.as_ref())
            .await?;
        if let Some(existing) = existing {
            return Ok((existing, setup_gateway));
        }
        if prewarm {
            ws.status = Some(WorkspaceStatus {
                phase: WORKSPACE_PREPARING.into(),
                ..Default::default()
            });
        }
        self.resources
            .save_workspace(&mut ws)
            .await
            .map_err(internal("saving workspace"))?;
        Ok((ws, setup_gateway))
    }

    async fn lookup_setup_gateway(
        &self,
        atespace: &str,
        spec: Option<&api::WorkspaceSpec>,
    ) -> Result<Option<Gateway>, Status> {
        let name = spec
            .and_then(|s| s.setup.as_ref())
            .and_then(|s| s.gateway.as_ref())
            .map(|g| g.name.as_str())
            .unwrap_or("");
        if name.is_empty() {
            return Ok(None);
        }
        match self.resources.get_gateway(atespace, name).await {
            Ok(gw) => Ok(Some(gw)),
            Err(StoreError::NotFound) => Err(Status::failed_precondition(format!(
                "gateway {name:?} not found in atespace {atespace:?}"
            ))),
            Err(e) => Err(Status::internal(format!("getting gateway {name:?}: {e}"))),
        }
    }

    async fn prepare_workspace(
        &self,
        ws: &mut Workspace,
        setup_gateway: Option<Gateway>,
    ) -> Result<Workspace, Status> {
        let (atespace, name) = {
            let meta = ws.metadata.as_ref().expect("metadata was defaulted");
            (meta.atespace.clone(), meta.name.clone())
        };
        let Some(workspaces) = &self.workspaces else {
            return Ok(ws.clone());
        };
        let (status, result) = workspaces.prepare(ws, setup_gateway.as_ref()).await;
        ws.status = Some(status);
        let stored = ws.status.clone().unwrap_or_default();
        // Use an independent timeout so a canceled client call still records
        // the status.
        let update = tokio::time::timeout(
            WORKSPACE_STATUS_UPDATE_TIMEOUT,
            self.resources
                .update_workspace_status(&atespace, &name, stored),
        )
        .await;
        match update {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                return Err(Status::internal(format!("updating workspace status: {e}")));
            }
            Err(_) => {
                return Err(Status::deadline_exceeded(
                    "updating workspace status timed out",
                ));
            }
        }
        match result {
            Ok(()) => Ok(ws.clone()),
            Err(e) if e == "preparing workspace canceled" => Err(Status::cancelled(format!(
                "preparing workspace {atespace}/{name}: {e}"
            ))),
            Err(e) => {
                let ws_status = ws.status.as_ref().cloned().unwrap_or_default();
                if is_transient_text(&e) {
                    return Err(Status::unavailable(format!(
                        "preparing workspace {atespace}/{name}: {e}"
                    )));
                }
                Err(Status::failed_precondition(format!(
                    "preparing workspace {atespace}/{name}: {}",
                    if ws_status.last_setup_error.is_empty() {
                        e
                    } else {
                        ws_status.last_setup_error
                    }
                )))
            }
        }
    }

    pub async fn delete_workspace(&self, req: api::DeleteWorkspaceRequest) -> Result<(), Status> {
        let atespace = atespace_or_default(&req.atespace);
        self.locked("workspace", &atespace, &req.name, async {
            let ws = match self.resources.get_workspace(&atespace, &req.name).await {
                Ok(ws) => ws,
                Err(StoreError::NotFound) => {
                    return Err(not_found("workspace", &req.name, &atespace));
                }
                Err(e) => return Err(Status::internal(format!("getting workspace: {e}"))),
            };
            let uid = ws
                .metadata
                .as_ref()
                .map(|m| m.uid.clone())
                .unwrap_or_default();
            if let Some(workspaces) = &self.workspaces
                && let Err(e) = workspaces.delete(&atespace, &uid).await
            {
                return Err(Status::internal(format!(
                    "deleting workspace resources on substrate: {e}"
                )));
            }
            self.resources
                .delete_workspace(&atespace, &req.name)
                .await
                .map_err(internal("deleting workspace"))
        })
        .await
    }

    // --- Gateways ---

    pub async fn get_gateway(&self, req: api::GetGatewayRequest) -> Result<Gateway, Status> {
        let atespace = atespace_or_default(&req.atespace);
        self.resources
            .get_gateway(&atespace, &req.name)
            .await
            .map_err(read_error("gateway", &req.name, &atespace))
    }

    pub async fn list_gateways(
        &self,
        req: api::ListGatewaysRequest,
    ) -> Result<api::ListGatewaysResponse, Status> {
        let (offset, size) = page_start(&req.atespace, req.page_size, &req.page_token)?;
        let gateways = self
            .resources
            .list_gateways(&req.atespace)
            .await
            .map_err(internal("listing gateways"))?;
        let gateways = gateways.into_iter().skip(offset.max(0) as usize).collect();
        let (gateways, next_page_token) = page_of(gateways, &req.atespace, offset, size);
        Ok(api::ListGatewaysResponse {
            gateways,
            next_page_token,
        })
    }

    pub async fn create_gateway(&self, req: api::CreateGatewayRequest) -> Result<Gateway, Status> {
        let gw = req
            .gateway
            .ok_or_else(|| Status::invalid_argument("gateway required"))?;
        self.save_gateway(gw, true).await
    }

    pub async fn update_gateway(&self, req: api::UpdateGatewayRequest) -> Result<Gateway, Status> {
        let gw = req
            .gateway
            .ok_or_else(|| Status::invalid_argument("gateway required"))?;
        self.save_gateway(gw, false).await
    }

    async fn save_gateway(&self, mut gw: Gateway, create: bool) -> Result<Gateway, Status> {
        rax_api::validate_gateway(&gw).map_err(|e| Status::invalid_argument(e.to_string()))?;
        let meta = gw.metadata.as_ref();
        let atespace = atespace_or_default(meta.map_or("", |m| m.atespace.as_str()));
        let name = meta.map(|m| m.name.clone()).unwrap_or_default();
        self.locked("gateway", &atespace, &name, async {
            let existing = match self.resources.get_gateway(&atespace, &name).await {
                Ok(g) => Some(g),
                Err(StoreError::NotFound) => None,
                Err(e) => return Err(Status::internal(format!("getting gateway: {e}"))),
            };
            match (create, &existing) {
                (true, Some(_)) => {
                    return Err(Status::already_exists(format!(
                        "gateway {name:?} already exists in atespace {atespace:?}"
                    )));
                }
                (false, None) => return Err(not_found("gateway", &name, &atespace)),
                _ => {}
            }
            let prev = existing.and_then(|g| g.metadata);
            gw.metadata = Some(default_metadata(gw.metadata.take(), prev));
            self.resources
                .save_gateway(&mut gw)
                .await
                .map_err(internal("saving gateway"))?;
            Ok(gw)
        })
        .await
    }

    pub async fn delete_gateway(&self, req: api::DeleteGatewayRequest) -> Result<(), Status> {
        let atespace = atespace_or_default(&req.atespace);
        self.locked("gateway", &atespace, &req.name, async {
            match self.resources.get_gateway(&atespace, &req.name).await {
                Ok(_) => {}
                Err(StoreError::NotFound) => {
                    return Err(not_found("gateway", &req.name, &atespace));
                }
                Err(e) => return Err(Status::internal(format!("getting gateway: {e}"))),
            }
            self.resources
                .delete_gateway(&atespace, &req.name)
                .await
                .map_err(internal("deleting gateway"))
        })
        .await
    }

    // --- Models ---

    pub async fn get_model(&self, req: api::GetModelRequest) -> Result<api::Model, Status> {
        let atespace = atespace_or_default(&req.atespace);
        self.resources
            .get_model(&atespace, &req.name)
            .await
            .map_err(read_error("model", &req.name, &atespace))
    }

    pub async fn list_models(
        &self,
        req: api::ListModelsRequest,
    ) -> Result<api::ListModelsResponse, Status> {
        let (offset, size) = page_start(&req.atespace, req.page_size, &req.page_token)?;
        let models = self
            .resources
            .list_models(&req.atespace)
            .await
            .map_err(internal("listing models"))?;
        let models = models.into_iter().skip(offset.max(0) as usize).collect();
        let (models, next_page_token) = page_of(models, &req.atespace, offset, size);
        Ok(api::ListModelsResponse {
            models,
            next_page_token,
        })
    }

    pub async fn update_model(&self, req: api::UpdateModelRequest) -> Result<api::Model, Status> {
        let mut model = req
            .model
            .ok_or_else(|| Status::invalid_argument("model required"))?;
        rax_api::validate_model(&model).map_err(|e| Status::invalid_argument(e.to_string()))?;
        let meta = model.metadata.as_ref();
        let atespace = atespace_or_default(meta.map_or("", |m| m.atespace.as_str()));
        let name = meta.map(|m| m.name.clone()).unwrap_or_default();
        let existing = match self.resources.get_model(&atespace, &name).await {
            Ok(m) => Some(m),
            Err(StoreError::NotFound) => None,
            Err(e) => return Err(Status::internal(format!("getting model: {e}"))),
        };
        model.metadata = Some(default_metadata(
            model.metadata.take(),
            existing.and_then(|m| m.metadata),
        ));
        // A model has no Substrate side effects to serialize.
        self.resources
            .save_model(&mut model)
            .await
            .map_err(internal("saving model"))?;
        Ok(model)
    }

    pub async fn delete_model(&self, req: api::DeleteModelRequest) -> Result<(), Status> {
        let atespace = atespace_or_default(&req.atespace);
        match self.resources.delete_model(&atespace, &req.name).await {
            Ok(()) => Ok(()),
            Err(StoreError::NotFound) => Err(not_found("model", &req.name, &atespace)),
            Err(e) => Err(Status::internal(format!("deleting model: {e}"))),
        }
    }
}

/// A random (version 4) UUID, as metadata.uid holds.
fn new_uid() -> String {
    let mut b: [u8; 16] = rand::random();
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h = hex::encode(b);
    format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..]
    )
}

/// Fills in the server-assigned fields of `meta` for a resource whose stored
/// metadata is `prev`.
fn default_metadata(mut meta: Option<ObjectMeta>, prev: Option<ObjectMeta>) -> ObjectMeta {
    let prev = prev.unwrap_or_default();
    let meta = meta.get_or_insert_with(Default::default);
    if meta.atespace.is_empty() {
        meta.atespace = DEFAULT_ATESPACE.into();
    }
    // metadata.uid and the timestamps are server-assigned: keep the stored
    // identity on an update and assign fresh values on a create.
    meta.uid = if prev.uid.is_empty() {
        new_uid()
    } else {
        prev.uid
    };
    meta.create_time = prev.create_time.or_else(|| Some(now()));
    meta.update_time = Some(now());
    meta.delete_time = None;
    meta.clone()
}

/// Maps a Substrate error to the status the caller sees: Unavailable when it
/// is worth retrying, Internal otherwise.
fn substrate_error(context: &str, e: &Status) -> Status {
    let msg = format!("{context}: {}", e.message());
    if is_transient(e) {
        Status::unavailable(msg)
    } else {
        Status::internal(msg)
    }
}

/// Reports whether a workspace preparation error looks transient.
fn is_transient_text(e: &str) -> bool {
    let lower = e.to_ascii_lowercase();
    lower.contains("unavailable")
        || lower.contains("deadline")
        || lower.contains("aborted")
        || lower.contains("canceled")
        || lower.contains("cancelled")
}

/// Serves one AX RPC in a server span, measuring it, as AX's otelgrpc stats
/// handler does for the methods it registers.
async fn rpc<Req, T>(
    method: &str,
    req: &Request<Req>,
    handler: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    rax_otelenv::rpc::server_call(&format!("ax.v1alpha1.AX/{method}"), req.metadata(), handler)
        .await
}

#[tonic::async_trait]
impl Ax for AxService {
    async fn get_task(&self, r: Request<api::GetTaskRequest>) -> Result<Response<Task>, Status> {
        rpc("GetTask", &r, self.get_task(r.get_ref().clone()))
            .await
            .map(Response::new)
    }
    async fn list_tasks(
        &self,
        r: Request<api::ListTasksRequest>,
    ) -> Result<Response<api::ListTasksResponse>, Status> {
        rpc("ListTasks", &r, self.list_tasks(r.get_ref().clone()))
            .await
            .map(Response::new)
    }
    async fn create_task(
        &self,
        r: Request<api::CreateTaskRequest>,
    ) -> Result<Response<Task>, Status> {
        rpc("CreateTask", &r, self.create_task(r.get_ref().clone()))
            .await
            .map(Response::new)
    }
    async fn delete_task(
        &self,
        r: Request<api::DeleteTaskRequest>,
    ) -> Result<Response<pbjson_types::Empty>, Status> {
        rpc("DeleteTask", &r, self.delete_task(r.get_ref().clone()))
            .await
            .map(|()| Response::new(pbjson_types::Empty {}))
    }
    async fn suspend_task(
        &self,
        r: Request<api::SuspendTaskRequest>,
    ) -> Result<Response<Task>, Status> {
        rpc("SuspendTask", &r, self.suspend_task(r.get_ref().clone()))
            .await
            .map(Response::new)
    }
    async fn resume_task(
        &self,
        r: Request<api::ResumeTaskRequest>,
    ) -> Result<Response<Task>, Status> {
        rpc("ResumeTask", &r, self.resume_task(r.get_ref().clone()))
            .await
            .map(Response::new)
    }
    async fn get_workspace(
        &self,
        r: Request<api::GetWorkspaceRequest>,
    ) -> Result<Response<Workspace>, Status> {
        rpc("GetWorkspace", &r, self.get_workspace(r.get_ref().clone()))
            .await
            .map(Response::new)
    }
    async fn list_workspaces(
        &self,
        r: Request<api::ListWorkspacesRequest>,
    ) -> Result<Response<api::ListWorkspacesResponse>, Status> {
        rpc(
            "ListWorkspaces",
            &r,
            self.list_workspaces(r.get_ref().clone()),
        )
        .await
        .map(Response::new)
    }
    async fn create_workspace(
        &self,
        r: Request<api::CreateWorkspaceRequest>,
    ) -> Result<Response<Workspace>, Status> {
        rpc(
            "CreateWorkspace",
            &r,
            self.create_workspace(r.get_ref().clone()),
        )
        .await
        .map(Response::new)
    }
    async fn delete_workspace(
        &self,
        r: Request<api::DeleteWorkspaceRequest>,
    ) -> Result<Response<pbjson_types::Empty>, Status> {
        rpc(
            "DeleteWorkspace",
            &r,
            self.delete_workspace(r.get_ref().clone()),
        )
        .await
        .map(|()| Response::new(pbjson_types::Empty {}))
    }
    async fn get_gateway(
        &self,
        r: Request<api::GetGatewayRequest>,
    ) -> Result<Response<Gateway>, Status> {
        rpc("GetGateway", &r, self.get_gateway(r.get_ref().clone()))
            .await
            .map(Response::new)
    }
    async fn list_gateways(
        &self,
        r: Request<api::ListGatewaysRequest>,
    ) -> Result<Response<api::ListGatewaysResponse>, Status> {
        rpc("ListGateways", &r, self.list_gateways(r.get_ref().clone()))
            .await
            .map(Response::new)
    }
    async fn create_gateway(
        &self,
        r: Request<api::CreateGatewayRequest>,
    ) -> Result<Response<Gateway>, Status> {
        rpc(
            "CreateGateway",
            &r,
            self.create_gateway(r.get_ref().clone()),
        )
        .await
        .map(Response::new)
    }
    async fn update_gateway(
        &self,
        r: Request<api::UpdateGatewayRequest>,
    ) -> Result<Response<Gateway>, Status> {
        rpc(
            "UpdateGateway",
            &r,
            self.update_gateway(r.get_ref().clone()),
        )
        .await
        .map(Response::new)
    }
    async fn delete_gateway(
        &self,
        r: Request<api::DeleteGatewayRequest>,
    ) -> Result<Response<pbjson_types::Empty>, Status> {
        rpc(
            "DeleteGateway",
            &r,
            self.delete_gateway(r.get_ref().clone()),
        )
        .await
        .map(|()| Response::new(pbjson_types::Empty {}))
    }
    async fn get_model(
        &self,
        r: Request<api::GetModelRequest>,
    ) -> Result<Response<api::Model>, Status> {
        rpc("GetModel", &r, self.get_model(r.get_ref().clone()))
            .await
            .map(Response::new)
    }
    async fn list_models(
        &self,
        r: Request<api::ListModelsRequest>,
    ) -> Result<Response<api::ListModelsResponse>, Status> {
        rpc("ListModels", &r, self.list_models(r.get_ref().clone()))
            .await
            .map(Response::new)
    }
    async fn update_model(
        &self,
        r: Request<api::UpdateModelRequest>,
    ) -> Result<Response<api::Model>, Status> {
        rpc("UpdateModel", &r, self.update_model(r.get_ref().clone()))
            .await
            .map(Response::new)
    }
    async fn delete_model(
        &self,
        r: Request<api::DeleteModelRequest>,
    ) -> Result<Response<pbjson_types::Empty>, Status> {
        rpc("DeleteModel", &r, self.delete_model(r.get_ref().clone()))
            .await
            .map(|()| Response::new(pbjson_types::Empty {}))
    }
}
