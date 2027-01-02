//! The AX service against an in-memory store, with Substrate stood in for by
//! fake reconcilers and actor readers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use rax_api::v1alpha1::{self as api, *};
use rax_api::{format_task_state, reason};
use rax_server::{Actor, ActorState, Actors, AxService, Reconciler, ServerOptions, router};
use rax_store::{MemoryStore, ResourceStore, StoreError, TaskStore};
use tonic::{Code, Status};

fn meta(name: &str) -> Option<ObjectMeta> {
    Some(ObjectMeta {
        name: name.into(),
        ..Default::default()
    })
}

fn new_task(name: &str, image: &str) -> api::CreateTaskRequest {
    api::CreateTaskRequest {
        task: Some(Task {
            metadata: meta(name),
            spec: Some(TaskSpec {
                profile: Some(Profile {
                    image: image.into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
    }
}

fn get(name: &str) -> api::GetTaskRequest {
    api::GetTaskRequest {
        atespace: String::new(),
        name: name.into(),
    }
}

fn service(store: Arc<MemoryStore>, opts: ServerOptions) -> AxService {
    AxService::new(store, opts)
}

/// A reconciler that records what it was asked and fails on demand. It also
/// reads back the actors it drove, as Substrate would.
#[derive(Default)]
struct FakeReconciler {
    state: Mutex<FakeState>,
}

#[derive(Default)]
struct FakeState {
    calls: usize,
    deletes: usize,
    err: Option<Status>,
    observed: Option<Task>,
    delete_err: Option<Status>,
    actors: HashMap<String, ActorState>,
    workspace: Option<Workspace>,
    gateway: Option<Gateway>,
}

impl FakeReconciler {
    fn with(f: impl FnOnce(&mut FakeState)) -> Arc<Self> {
        let r = Arc::new(Self::default());
        f(&mut r.state.lock().unwrap());
        r
    }

    fn set(&self, f: impl FnOnce(&mut FakeState)) {
        f(&mut self.state.lock().unwrap());
    }

    fn counts(&self) -> (usize, usize) {
        let s = self.state.lock().unwrap();
        (s.calls, s.deletes)
    }

    fn drive(&self, task: &mut Task, to: ActorState) -> Result<(), Status> {
        let mut s = self.state.lock().unwrap();
        s.calls += 1;
        s.observed = Some(task.clone());
        if let Some(err) = s.err.clone() {
            return Err(err);
        }
        let name = task.metadata.as_ref().unwrap().name.clone();
        s.actors.insert(name.clone(), to);
        let st = task.status.get_or_insert_with(Default::default);
        st.ate_template = Some(ObjectRef {
            name: "ax-tmpl".into(),
            atespace: "default".into(),
        });
        if to == ActorState::Suspended {
            st.conditions.push(Condition {
                r#type: "WorkspaceReady".into(),
                status: "True".into(),
                ..Default::default()
            });
        }
        Ok(())
    }

    fn actor(name: &str, state: ActorState) -> Actor {
        Actor {
            name: name.into(),
            uid: format!("uid-{name}"),
            state,
            worker_ip: if state == ActorState::Running {
                "10.244.1.42".into()
            } else {
                String::new()
            },
            crash_message: String::new(),
        }
    }
}

#[async_trait]
impl Reconciler for FakeReconciler {
    async fn suspend(
        &self,
        task: &mut Task,
        ws: Option<Workspace>,
        gw: Option<Gateway>,
    ) -> Result<(), Status> {
        {
            let mut s = self.state.lock().unwrap();
            (s.workspace, s.gateway) = (ws, gw);
        }
        self.drive(task, ActorState::Suspended)
    }

    async fn resume(
        &self,
        task: &mut Task,
        ws: Option<Workspace>,
        gw: Option<Gateway>,
    ) -> Result<(), Status> {
        {
            let mut s = self.state.lock().unwrap();
            (s.workspace, s.gateway) = (ws, gw);
        }
        self.drive(task, ActorState::Running)
    }

    async fn delete(&self, task: &Task) -> Result<(), Status> {
        let name = task.metadata.as_ref().map_or("", |m| m.name.as_str());
        let mut s = self.state.lock().unwrap();
        s.deletes += 1;
        if s.delete_err.is_none() {
            s.actors.remove(name);
        }
        s.delete_err.clone().map_or(Ok(()), Err)
    }
}

#[async_trait]
impl Actors for FakeReconciler {
    async fn get_actor(&self, atespace: &str, name: &str) -> Result<Option<Actor>, Status> {
        let s = self.state.lock().unwrap();
        Ok((atespace == "default")
            .then(|| s.actors.get(name).map(|st| Self::actor(name, *st)))
            .flatten())
    }

    async fn list_actors(&self, atespace: &str) -> Result<Vec<Actor>, Status> {
        let s = self.state.lock().unwrap();
        Ok(if atespace == "default" {
            s.actors.iter().map(|(n, st)| Self::actor(n, *st)).collect()
        } else {
            vec![]
        })
    }
}

fn on(rec: Arc<FakeReconciler>) -> ServerOptions {
    ServerOptions {
        reconciler: Some(rec.clone()),
        actors: Some(rec),
        ..Default::default()
    }
}

/// Every actor named in `names` exists in the default atespace, in `state`.
struct FakeActors {
    names: Vec<String>,
    state: Mutex<ActorState>,
    worker_ip: String,
}

impl FakeActors {
    fn actor(&self, name: &str) -> Actor {
        Actor {
            name: name.into(),
            uid: format!("uid-{name}"),
            state: *self.state.lock().unwrap(),
            worker_ip: self.worker_ip.clone(),
            crash_message: String::new(),
        }
    }
}

#[async_trait]
impl Actors for FakeActors {
    async fn get_actor(&self, atespace: &str, name: &str) -> Result<Option<Actor>, Status> {
        Ok(
            (atespace == "default" && self.names.iter().any(|n| n == name))
                .then(|| self.actor(name)),
        )
    }

    async fn list_actors(&self, atespace: &str) -> Result<Vec<Actor>, Status> {
        Ok(if atespace == "default" {
            self.names.iter().map(|n| self.actor(n)).collect()
        } else {
            vec![]
        })
    }
}

fn assert_no_actor_state(stored: &Task) {
    let st = stored.status.as_ref().unwrap();
    assert!(
        st.state() == TaskState::Unspecified && st.actor.is_empty() && st.actor_uid.is_empty(),
        "stored status {st:?}"
    );
    assert!(
        st.conditions.iter().all(|c| c.r#type != "Ready"),
        "stored status has a Ready condition: {st:?}"
    );
}

#[tokio::test]
async fn grpc_round_trip() {
    let svc = service(Arc::new(MemoryStore::new()), Default::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router(svc)).await.unwrap() });
    let mut c = api::ax_client::AxClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let created = c
        .create_task(new_task("round-trip", "img"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(created.metadata.as_ref().unwrap().name, "round-trip");
    assert_eq!(created.metadata.as_ref().unwrap().atespace, "default");
    assert!(!created.metadata.as_ref().unwrap().uid.is_empty());
    let got = c.get_task(get("round-trip")).await.unwrap().into_inner();
    assert_eq!(got, created);
    let disabled = c
        .stream_task_logs(api::StreamTaskLogsRequest {
            name: "round-trip".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(disabled.code(), Code::Unimplemented);
    let list = c
        .list_tasks(api::ListTasksRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(list.tasks.len(), 1);

    c.delete_task(api::DeleteTaskRequest {
        atespace: String::new(),
        name: "round-trip".into(),
    })
    .await
    .unwrap();
    assert_eq!(
        c.get_task(get("round-trip")).await.unwrap_err().code(),
        Code::NotFound
    );
}

#[tokio::test]
async fn lists_page_with_tokens() {
    let store = Arc::new(MemoryStore::new());
    for name in ["a", "b", "c", "d"] {
        store
            .save_task(&mut Task {
                metadata: meta(name),
                spec: Some(TaskSpec {
                    profile: Some(Profile {
                        image: "img".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap();
    }
    let svc = service(store, Default::default());
    let first = svc
        .list_tasks(api::ListTasksRequest {
            page_size: 2,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(first.tasks.len(), 2);
    assert!(!first.next_page_token.is_empty());
    let second = svc
        .list_tasks(api::ListTasksRequest {
            page_size: 2,
            page_token: first.next_page_token,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(second.tasks.len(), 2);
    assert!(second.next_page_token.is_empty());
    let err = svc
        .list_tasks(api::ListTasksRequest {
            page_token: "not a token".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let err = svc
        .list_tasks(api::ListTasksRequest {
            page_size: -1,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn rejects_invalid_names() {
    let svc = service(Arc::new(MemoryStore::new()), Default::default());
    for name in ["Bad", "-bad", "with space", ""] {
        let err = svc.create_task(new_task(name, "img")).await.unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "{name}: {err}");
    }
    let err = svc
        .create_task(new_task("ax-ws-setup-x", "img"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let err = svc
        .create_task(api::CreateTaskRequest { task: None })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn create_requires_a_profile_image_somewhere() {
    let store = Arc::new(MemoryStore::new());
    let mut ws = Workspace {
        metadata: meta("plain"),
        ..Default::default()
    };
    store.save_workspace(&mut ws).await.unwrap();
    let svc = service(store, Default::default());
    let mut req = new_task("t", "");
    req.task.as_mut().unwrap().spec.as_mut().unwrap().profile = None;
    req.task.as_mut().unwrap().spec.as_mut().unwrap().workspace = Some(WorkspaceRef {
        name: "plain".into(),
        ..Default::default()
    });
    let err = svc.create_task(req).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("sets no spec.profile"), "{err}");

    let mut req = new_task("t2", "img");
    req.task.as_mut().unwrap().spec.as_mut().unwrap().workspace = Some(WorkspaceRef {
        name: "missing".into(),
        ..Default::default()
    });
    let err = svc.create_task(req).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
}

#[tokio::test]
async fn create_checks_workspace_phase_and_profile() {
    let store = Arc::new(MemoryStore::new());
    let mut preparing = Workspace {
        metadata: meta("preparing"),
        status: Some(WorkspaceStatus {
            phase: "Preparing".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    store.save_workspace(&mut preparing).await.unwrap();
    let mut ready = Workspace {
        metadata: meta("ready"),
        spec: Some(WorkspaceSpec {
            profile: Some(Profile {
                image: "ws-img".into(),
                ..Default::default()
            }),
            ..Default::default()
        }),
        status: Some(WorkspaceStatus {
            phase: "Ready".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    store.save_workspace(&mut ready).await.unwrap();
    let svc = service(store, Default::default());

    let mut req = new_task("t", "img");
    req.task.as_mut().unwrap().spec.as_mut().unwrap().workspace = Some(WorkspaceRef {
        name: "preparing".into(),
        ..Default::default()
    });
    let err = svc.create_task(req).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    // No task profile: the Workspace's profile is enough.
    let mut req = new_task("from-ws", "");
    req.task.as_mut().unwrap().spec.as_mut().unwrap().profile = None;
    req.task.as_mut().unwrap().spec.as_mut().unwrap().workspace = Some(WorkspaceRef {
        name: "ready".into(),
        ..Default::default()
    });
    let task = svc.create_task(req).await.unwrap();
    assert_eq!(task.metadata.as_ref().unwrap().name, "from-ws");
}

#[tokio::test]
async fn tasks_are_stored_only_after_their_actor_exists() {
    let store = Arc::new(MemoryStore::new());
    let rec = FakeReconciler::with(|_| {});
    let svc = service(store.clone(), on(rec.clone()));
    let task = svc.create_task(new_task("t", "img")).await.unwrap();
    assert_eq!(task.status.as_ref().unwrap().state(), TaskState::Suspended);
    assert!(task.status.as_ref().unwrap().ate_template.is_some());
    assert_eq!(rec.counts().0, 1);
    assert!(store.get_task("default", "t").await.is_ok());
    assert_no_actor_state(&store.get_task("default", "t").await.unwrap());
}

#[tokio::test]
async fn failed_provisioning_stores_nothing_and_cleans_up() {
    let store = Arc::new(MemoryStore::new());
    let rec = FakeReconciler::with(|s| {
        s.err = Some(Status::unavailable("substrate down"));
    });
    let svc = service(store.clone(), on(rec.clone()));
    let err = svc.create_task(new_task("t", "img")).await.unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
    assert!(matches!(
        store.get_task("default", "t").await,
        Err(StoreError::NotFound)
    ));
    assert_eq!(rec.counts().1, 1);
}

#[tokio::test]
async fn duplicate_create_is_rejected() {
    let store = Arc::new(MemoryStore::new());
    let svc = service(store, Default::default());
    svc.create_task(new_task("t", "img")).await.unwrap();
    let err = svc.create_task(new_task("t", "img")).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
}

#[tokio::test]
async fn suspend_and_resume_drive_the_actor() {
    let store = Arc::new(MemoryStore::new());
    let rec = FakeReconciler::with(|_| {});
    let svc = service(store.clone(), on(rec.clone()));
    svc.create_task(new_task("t", "img")).await.unwrap();

    let resumed = svc
        .resume_task(api::ResumeTaskRequest {
            name: "t".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(resumed.status.as_ref().unwrap().state(), TaskState::Running);
    assert_eq!(resumed.status.as_ref().unwrap().actor, "t");
    assert_no_actor_state(&store.get_task("default", "t").await.unwrap());

    let suspended = svc
        .suspend_task(api::SuspendTaskRequest {
            name: "t".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        suspended.status.as_ref().unwrap().state(),
        TaskState::Suspended
    );
    assert_eq!(rec.counts().0, 3);
}

#[tokio::test]
async fn failed_resume_keeps_the_actor_state() {
    let store = Arc::new(MemoryStore::new());
    let rec = FakeReconciler::with(|_| {});
    let svc = service(store, on(rec.clone()));
    svc.create_task(new_task("t", "img")).await.unwrap();
    rec.set(|s| s.err = Some(Status::unavailable("down")));
    let err = svc
        .resume_task(api::ResumeTaskRequest {
            name: "t".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
}

#[tokio::test]
async fn delete_marks_terminating_then_removes() {
    let store = Arc::new(MemoryStore::new());
    let rec = FakeReconciler::with(|_| {});
    let svc = service(store.clone(), on(rec.clone()));
    svc.create_task(new_task("t", "img")).await.unwrap();
    svc.delete_task(api::DeleteTaskRequest {
        name: "t".into(),
        ..Default::default()
    })
    .await
    .unwrap();
    assert!(matches!(
        store.get_task("default", "t").await,
        Err(StoreError::NotFound)
    ));
    assert_eq!(rec.counts().1, 1);
}

#[tokio::test]
async fn failed_delete_keeps_the_task_terminating() {
    let store = Arc::new(MemoryStore::new());
    let rec = FakeReconciler::with(|s| s.delete_err = Some(Status::internal("stuck")));
    let svc = service(store.clone(), on(rec));
    svc.create_task(new_task("t", "img")).await.unwrap();
    let err = svc
        .delete_task(api::DeleteTaskRequest {
            name: "t".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Internal);
    let stored = store.get_task("default", "t").await.unwrap();
    assert_eq!(format_task_state(&stored), "Terminating");
    assert!(stored.metadata.unwrap().delete_time.is_some());
}

#[tokio::test]
async fn actor_state_is_live_and_not_stored() {
    let store = Arc::new(MemoryStore::new());
    let mut task = Task {
        metadata: meta("live"),
        spec: Some(TaskSpec {
            profile: Some(Profile {
                image: "img".into(),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    store.save_task(&mut task).await.unwrap();
    let actors = Arc::new(FakeActors {
        names: vec!["live".into()],
        state: Mutex::new(ActorState::Running),
        worker_ip: "10.0.0.1".into(),
    });
    let svc = service(
        store,
        ServerOptions {
            actors: Some(actors),
            ..Default::default()
        },
    );
    let got = svc.get_task(get("live")).await.unwrap();
    let st = got.status.as_ref().unwrap();
    assert_eq!(st.state(), TaskState::Running);
    assert_eq!(st.actor_uid, "uid-live");
    assert_eq!(
        st.conditions
            .iter()
            .find(|c| c.r#type == "Ready")
            .map(|c| c.reason.as_str()),
        Some(reason::WORKSPACE_INITIALIZING)
    );
}

#[tokio::test]
async fn gateway_creation_rejects_duplicates_and_ignores_client_identity() {
    let store = Arc::new(MemoryStore::new());
    let svc = service(store, Default::default());
    let mut gw = Gateway {
        metadata: Some(ObjectMeta {
            name: "g".into(),
            uid: "client-uid".into(),
            ..Default::default()
        }),
        spec: Some(GatewaySpec::default()),
        ..Default::default()
    };
    let saved = svc
        .create_gateway(api::CreateGatewayRequest {
            gateway: Some(gw.clone()),
        })
        .await
        .unwrap();
    gw.metadata.as_mut().unwrap().uid = "another-client-uid".into();
    let duplicate = svc
        .create_gateway(api::CreateGatewayRequest { gateway: Some(gw) })
        .await
        .unwrap_err();
    assert_eq!(duplicate.code(), Code::AlreadyExists);
    let stored = svc
        .get_gateway(api::GetGatewayRequest {
            name: "g".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        saved.metadata.as_ref().unwrap().uid,
        stored.metadata.as_ref().unwrap().uid
    );
    assert_ne!(stored.metadata.as_ref().unwrap().uid, "another-client-uid");
    assert!(stored.metadata.as_ref().unwrap().create_time.is_some());
}

#[tokio::test]
async fn workspaces_are_immutable_and_reported() {
    let store = Arc::new(MemoryStore::new());
    let svc = service(store, Default::default());
    let ws = Workspace {
        metadata: meta("ws"),
        spec: Some(WorkspaceSpec {
            setup: Some(WorkspaceSetup::default()),
            ..Default::default()
        }),
        ..Default::default()
    };
    svc.create_workspace(api::CreateWorkspaceRequest {
        workspace: Some(ws.clone()),
    })
    .await
    .unwrap();
    let again = svc
        .create_workspace(api::CreateWorkspaceRequest {
            workspace: Some(ws.clone()),
        })
        .await
        .unwrap_err();
    assert_eq!(again.code(), Code::AlreadyExists);
    let mut different = ws.clone();
    different.spec.as_mut().unwrap().mcp = Some(McpConfig::default());
    let err = svc
        .create_workspace(api::CreateWorkspaceRequest {
            workspace: Some(different),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
}

#[tokio::test]
async fn workspace_setup_steps_require_a_profile() {
    let store = Arc::new(MemoryStore::new());
    let svc = service(store, Default::default());
    let ws = Workspace {
        metadata: meta("ws"),
        spec: Some(WorkspaceSpec {
            setup: Some(WorkspaceSetup {
                files: vec![File {
                    path: "a".into(),
                    content: "x".into(),
                }],
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let err = svc
        .create_workspace(api::CreateWorkspaceRequest {
            workspace: Some(ws),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn models_and_gateways_report_not_found_on_delete() {
    let svc = service(Arc::new(MemoryStore::new()), Default::default());
    for (name, name_err) in [("model", "missing"), ("gateway", "missing")] {
        let err = match name {
            "model" => svc
                .delete_model(api::DeleteModelRequest {
                    name: name_err.into(),
                    ..Default::default()
                })
                .await
                .unwrap_err(),
            _ => svc
                .delete_gateway(api::DeleteGatewayRequest {
                    name: name_err.into(),
                    ..Default::default()
                })
                .await
                .unwrap_err(),
        };
        assert_eq!(err.code(), Code::NotFound, "{name}");
    }
}

#[tokio::test]
async fn concurrent_creates_are_serialized() {
    let store = Arc::new(MemoryStore::new());
    let svc = Arc::new(service(store, Default::default()));
    let mut handles = Vec::new();
    for _ in 0..8 {
        let svc = svc.clone();
        handles.push(tokio::spawn(async move {
            svc.create_task(new_task("same", "img")).await
        }));
    }
    let mut ok = 0;
    for h in handles {
        if h.await.unwrap().is_ok() {
            ok += 1;
        }
    }
    assert_eq!(ok, 1);
}

#[tokio::test]
async fn gateway_binding_is_checked_and_observed() {
    let store = Arc::new(MemoryStore::new());
    let mut gw = Gateway {
        metadata: meta("gw"),
        ..Default::default()
    };
    store.save_gateway(&mut gw).await.unwrap();
    let rec = FakeReconciler::with(|_| {});
    let svc = service(store, on(rec.clone()));
    let mut req = new_task("t", "img");
    req.task.as_mut().unwrap().spec.as_mut().unwrap().gateway =
        Some(GatewayRef { name: "gw".into() });
    svc.create_task(req).await.unwrap();
    assert_eq!(
        rec.state.lock().unwrap().gateway.as_ref().unwrap().metadata,
        gw.metadata
    );
    let mut missing = new_task("t2", "img");
    missing
        .task
        .as_mut()
        .unwrap()
        .spec
        .as_mut()
        .unwrap()
        .gateway = Some(GatewayRef {
        name: "missing".into(),
    });
    let err = svc.create_task(missing).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
}

#[tokio::test]
async fn lifecycle_rpc_reports_a_missing_task() {
    let svc = service(Arc::new(MemoryStore::new()), Default::default());
    for err in [
        svc.suspend_task(api::SuspendTaskRequest {
            name: "missing".into(),
            ..Default::default()
        })
        .await
        .unwrap_err(),
        svc.resume_task(api::ResumeTaskRequest {
            name: "missing".into(),
            ..Default::default()
        })
        .await
        .unwrap_err(),
    ] {
        assert_eq!(err.code(), Code::NotFound);
    }
    let _ = Duration::from_secs(0);
}
