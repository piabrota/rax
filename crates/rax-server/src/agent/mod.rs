//! Durable AgentService sessions run in individual sandbox Tasks.
mod rpc;
mod run;
use crate::{AxService, tasks::now};
use rax_api::{
    DEFAULT_ATESPACE,
    v1alpha1::{self as api, SessionState, event},
};
use rax_store::{LockGuard, Locker, SessionRecord, Store, StoreError};
use rax_substrate::{probe::HttpProbe, tls};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use tonic::{
    Request, Status,
    transport::{Channel, Endpoint},
};
const POLL: Duration = Duration::from_millis(200);
const STARTUP: Duration = Duration::from_secs(15);
#[derive(Clone)]
pub struct AgentService {
    store: Arc<dyn Store>,
    locker: Arc<dyn Locker>,
    tasks: AxService,
    image: String,
    channel: Channel,
}
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Cursor {
    model: String,
    seq: i64,
    compaction: bool,
    interrupted: bool,
    run: i64,
}
impl Cursor {
    fn read(record: &SessionRecord) -> Result<Self, Status> {
        if record.state.is_empty() {
            return Ok(Self {
                seq: record.session.last_seq,
                ..Default::default()
            });
        }
        serde_json::from_slice(&record.state).map_err(|e| Status::internal(e.to_string()))
    }
    fn encode(&self) -> Result<Vec<u8>, Status> {
        serde_json::to_vec(self).map_err(|e| Status::internal(e.to_string()))
    }
}
impl AgentService {
    pub fn new(
        store: Arc<dyn Store>,
        locker: Arc<dyn Locker>,
        tasks: AxService,
        image: String,
        router: &str,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let endpoint = Endpoint::from_shared(router.to_owned())?.connect_timeout(STARTUP);
        let connector = if router.starts_with("https://") {
            let probe = HttpProbe::default();
            let config = tls::client_config(&tls::TlsOptions {
                ca_file: probe.ca_file.is_file().then_some(probe.ca_file),
                identity_file: probe.identity_file.is_file().then_some(probe.identity_file),
                alpn: vec![b"h2".to_vec()],
                ..Default::default()
            })?;
            tls::Connector::tls(config, Some(probe.server_name))
        } else {
            tls::Connector::plaintext()
        };
        Ok(Self {
            store,
            locker,
            tasks,
            image,
            channel: endpoint.connect_with_connector_lazy(connector),
        })
    }
    async fn get(&self, space: &str, id: &str) -> Result<SessionRecord, Status> {
        self.store.get_session(space, id).await.map_err(store_error)
    }
    async fn lock(&self, space: &str, id: &str) -> Result<LockGuard, Status> {
        self.locker
            .lock("Session", space, id)
            .await
            .map_err(|e| Status::aborted(e.to_string()))
    }
    fn client(&self) -> api::agent_service_client::AgentServiceClient<Channel> {
        api::agent_service_client::AgentServiceClient::new(self.channel.clone())
    }
    async fn suspend(&self, space: &str, id: &str) {
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            self.tasks.suspend_task(api::SuspendTaskRequest {
                atespace: space.into(),
                name: task_name(id),
            }),
        )
        .await;
        if !matches!(result, Ok(Ok(_))) {
            tracing::warn!(%space,%id,?result,"suspending session task");
        }
    }
    pub async fn recover(&self) {
        let keys = match self.store.list_sessions().await {
            Ok(keys) => keys,
            Err(error) => {
                tracing::warn!(%error,"listing sessions for recovery");
                return;
            }
        };
        for (space, id) in keys {
            if let Err(error) = self.recover_one(&space, &id).await {
                tracing::warn!(%space,%id,%error,"recovering session");
            }
        }
    }
    async fn recover_one(&self, space: &str, id: &str) -> Result<(), Status> {
        let _guard = self.lock(space, id).await?;
        let record = self.get(space, id).await?;
        if record.session.state() == SessionState::Running {
            let cursor = Cursor::read(&record)?;
            self.watch(record, cursor, None);
        } else if record.session.state() == SessionState::Idle {
            let task = self
                .tasks
                .get_task(api::GetTaskRequest {
                    atespace: space.into(),
                    name: task_name(id),
                })
                .await?;
            if task
                .status
                .is_some_and(|s| s.state() == api::TaskState::Running)
            {
                self.suspend(space, id).await;
            }
        }
        Ok(())
    }
}
fn store_error(error: StoreError) -> Status {
    match error {
        StoreError::NotFound => Status::not_found("session not found"),
        StoreError::Conflict => Status::aborted("session changed concurrently"),
        e => Status::internal(e.to_string()),
    }
}
fn join_error(e: tokio::task::JoinError) -> Status {
    Status::internal(e.to_string())
}
fn space(input: &str) -> Result<&str, Status> {
    if input.is_empty() {
        return Ok(DEFAULT_ATESPACE);
    }
    rax_api::validate_name(input).map_err(|e| Status::invalid_argument(e.to_string()))?;
    Ok(input)
}
fn session_id(id: &str) -> Result<&str, Status> {
    let valid = id.len() == 36
        && id.bytes().enumerate().all(|(pos, b)| {
            if matches!(pos, 8 | 13 | 18 | 23) {
                b == b'-'
            } else {
                b.is_ascii_hexdigit()
            }
        });
    valid
        .then_some(id)
        .ok_or_else(|| Status::invalid_argument("session_id must be a UUID"))
}
fn task_name(id: &str) -> String {
    format!("session-{}", id.to_ascii_lowercase())
}
fn actor_request<T>(message: T, space: &str, id: &str) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        "ate-target-actor",
        format!("{space}/{}", task_name(id))
            .parse()
            .expect("validated actor name"),
    );
    request
}
fn event_state(event: &api::Event) -> Option<SessionState> {
    match event.r#type.as_ref() {
        Some(event::Type::State(state)) => Some(state.state()),
        _ => None,
    }
}
fn state_event(state: SessionState, compaction: bool, error: String) -> api::Event {
    api::Event {
        time: Some(now()),
        r#type: Some(event::Type::State(api::SessionStateEvent {
            state: state as i32,
            compaction,
            error,
            ..Default::default()
        })),
        ..Default::default()
    }
}
