use super::*;
use api::agent_service_server::AgentService as Rpc;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Response};

#[tonic::async_trait]
impl Rpc for AgentService {
    type StreamEventsStream = ReceiverStream<Result<api::Event, Status>>;

    async fn create_session(
        &self,
        req: Request<api::CreateSessionRequest>,
    ) -> Result<Response<api::Session>, Status> {
        if self.image.is_empty() {
            return Err(Status::failed_precondition(
                "uniharness image is not configured",
            ));
        }
        let req = req.into_inner();
        let space = space(&req.atespace)?.to_owned();
        if space != DEFAULT_ATESPACE {
            return Err(Status::invalid_argument(
                "only the default atespace is supported",
            ));
        }
        let id = if req.session_id.is_empty() {
            crate::service::new_uid()
        } else {
            session_id(&req.session_id)?.to_ascii_lowercase()
        };
        let agent = AgentProfile::resolve(&req.agent)?;
        if req.model.len() > 128
            || req.model.starts_with('-')
            || !req
                .model
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_.:/@[]".contains(&c))
        {
            return Err(Status::invalid_argument("invalid model"));
        }
        let service = self.clone();
        tokio::spawn(async move {
            let _guard = service.lock(&space, &id).await?;
            let stamp = now();
            let record = SessionRecord {
                session: api::Session {
                    id: id.clone(),
                    atespace: space.clone(),
                    state: SessionState::Idle as i32,
                    create_time: Some(stamp),
                    update_time: Some(stamp),
                    ..Default::default()
                },
                version: 1,
                state: Cursor {
                    model: req.model.clone(),
                    ..Default::default()
                }
                .encode()?,
            };
            service
                .store
                .create_session(&record)
                .await
                .map_err(|e| match e {
                    StoreError::Conflict => Status::already_exists("session already exists"),
                    e => store_error(e),
                })?;
            if let Err(e) = service.provision(req, agent, &space, &id).await {
                if let Err(cleanup) = service.store.delete_session(&space, &id).await {
                    tracing::warn!(%id, %cleanup, "cleaning up failed session create");
                }
                return Err(e);
            }
            Ok(Response::new(record.session))
        })
        .await
        .map_err(join_error)?
    }

    async fn send_events(
        &self,
        req: Request<api::SendEventsRequest>,
    ) -> Result<Response<api::Session>, Status> {
        let mut req = req.into_inner();
        let Some(api::send_events_request::Event::Input(input)) = req.event.as_ref() else {
            return Err(Status::invalid_argument("input is required"));
        };
        if input.text.trim().is_empty() || input.text.len() > 1 << 20 || input.text.contains('\0') {
            return Err(Status::invalid_argument(
                "input must be nonblank and at most 1 MiB without NUL",
            ));
        }
        let space = space(&req.atespace)?.to_owned();
        let id = session_id(&req.session_id)?.to_ascii_lowercase();
        req.atespace.clear();
        req.session_id = id.clone();
        let service = self.clone();
        tokio::spawn(async move {
            let (result, _) = service.run(&space, &id, run::Operation::Send(req)).await?;
            match result {
                run::Outcome::Send(session) => Ok(Response::new(session)),
                _ => unreachable!("send returns a session"),
            }
        })
        .await
        .map_err(join_error)?
    }

    async fn get_session(
        &self,
        req: Request<api::GetSessionRequest>,
    ) -> Result<Response<api::Session>, Status> {
        let req = req.into_inner();
        let space = space(&req.atespace)?;
        let id = session_id(&req.session_id)?.to_ascii_lowercase();
        let mut session = self.get(space, &id).await?.session;
        if session.state() == SessionState::Running {
            let request = actor_request(
                api::GetSessionRequest {
                    session_id: id.clone(),
                    ..Default::default()
                },
                space,
                &id,
            );
            if let Ok(Ok(live)) =
                tokio::time::timeout(Duration::from_secs(2), self.client().get_session(request))
                    .await
            {
                session.pending_permissions = live.into_inner().pending_permissions;
            }
        }
        Ok(Response::new(session))
    }

    async fn stream_events(
        &self,
        req: Request<api::StreamEventsRequest>,
    ) -> Result<Response<Self::StreamEventsStream>, Status> {
        let req = req.into_inner();
        let space = space(&req.atespace)?.to_owned();
        let id = session_id(&req.session_id)?.to_ascii_lowercase();
        if req.since_seq < 0 {
            return Err(Status::invalid_argument("since_seq must be nonnegative"));
        }
        self.get(&space, &id).await?;
        let (tx, rx) = mpsc::channel(32);
        let store = self.store.clone();
        tokio::spawn(async move {
            let mut since = req.since_seq;
            loop {
                let events = match store.session_events(&space, &id, since).await {
                    Ok(events) => events,
                    Err(e) => {
                        let _ = tx.send(Err(store_error(e))).await;
                        return;
                    }
                };
                if !events.is_empty() {
                    for event in events {
                        since = event.seq;
                        let closed = event_state(&event) == Some(SessionState::Closed);
                        if tx.send(Ok(event)).await.is_err() || closed {
                            return;
                        }
                    }
                    continue;
                }
                match store.get_session(&space, &id).await {
                    Ok(record) if record.session.last_seq > since => continue,
                    Ok(record) if record.session.state() == SessionState::Closed => return,
                    Ok(_) => {}
                    Err(StoreError::NotFound) => {
                        let mut event = state_event(SessionState::Closed, false, String::new());
                        event.seq = since.saturating_add(1);
                        let _ = tx.send(Ok(event)).await;
                        return;
                    }
                    Err(e) => {
                        let _ = tx.send(Err(store_error(e))).await;
                        return;
                    }
                }
                tokio::select! { _ = tx.closed() => return, _ = tokio::time::sleep(POLL) => {} }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn cancel_session(
        &self,
        req: Request<api::CancelSessionRequest>,
    ) -> Result<Response<pbjson_types::Empty>, Status> {
        let mut req = req.into_inner();
        let atespace = std::mem::take(&mut req.atespace);
        let space = space(&atespace)?;
        let id = session_id(&req.session_id)?.to_ascii_lowercase();
        req.session_id = id.clone();
        self.require_running(space, &id).await?;
        self.client()
            .cancel_session(actor_request(req, space, &id))
            .await
    }

    async fn answer_permission(
        &self,
        req: Request<api::AnswerPermissionRequest>,
    ) -> Result<Response<pbjson_types::Empty>, Status> {
        let mut req = req.into_inner();
        let atespace = std::mem::take(&mut req.atespace);
        let space = space(&atespace)?;
        let id = session_id(&req.session_id)?.to_ascii_lowercase();
        req.session_id = id.clone();
        self.require_running(space, &id).await?;
        self.client()
            .answer_permission(actor_request(req, space, &id))
            .await
    }

    async fn compact_session(
        &self,
        req: Request<api::CompactSessionRequest>,
    ) -> Result<Response<api::CompactionResponse>, Status> {
        let mut req = req.into_inner();
        let space = space(&req.atespace)?.to_owned();
        let id = session_id(&req.session_id)?.to_ascii_lowercase();
        req.atespace.clear();
        req.session_id = id.clone();
        let service = self.clone();
        tokio::spawn(async move {
            let (result, watcher) = service
                .run(&space, &id, run::Operation::Compact(req))
                .await?;
            watcher.await.map_err(join_error)?;
            match result {
                run::Outcome::Compact(result) => Ok(Response::new(result)),
                _ => unreachable!("compaction returns a compaction result"),
            }
        })
        .await
        .map_err(join_error)?
    }

    async fn delete_session(
        &self,
        req: Request<api::DeleteSessionRequest>,
    ) -> Result<Response<pbjson_types::Empty>, Status> {
        let req = req.into_inner();
        let space = space(&req.atespace)?.to_owned();
        let id = session_id(&req.session_id)?.to_ascii_lowercase();
        let service = self.clone();
        tokio::spawn(async move {
            let _guard = service.lock(&space, &id).await?;
            let mut record = service.get(&space, &id).await?;
            if record.session.state() == SessionState::Running {
                let request = actor_request(
                    api::DeleteSessionRequest {
                        session_id: id.clone(),
                        ..Default::default()
                    },
                    &space,
                    &id,
                );
                let _ = tokio::time::timeout(
                    Duration::from_secs(2),
                    service.client().delete_session(request),
                )
                .await;
            }
            // An event follower can be finishing a nonterminal update while
            // deletion holds the session lock. Close the latest version.
            while record.session.state() != SessionState::Closed {
                record.session.state = SessionState::Closed as i32;
                record.session.update_time = Some(now());
                match service
                    .store
                    .save_session(
                        &mut record,
                        Some(state_event(SessionState::Closed, false, String::new())),
                    )
                    .await
                {
                    Ok(()) => break,
                    Err(StoreError::Conflict) => record = service.get(&space, &id).await?,
                    Err(error) => return Err(store_error(error)),
                }
            }
            match service
                .tasks
                .delete_task(api::DeleteTaskRequest {
                    atespace: space.clone(),
                    name: task_name(&id),
                })
                .await
            {
                Ok(()) => {}
                Err(e) if e.code() == Code::NotFound => {}
                Err(e) => return Err(e),
            }
            service
                .store
                .delete_session(&space, &id)
                .await
                .map_err(store_error)?;
            Ok(Response::new(pbjson_types::Empty {}))
        })
        .await
        .map_err(join_error)?
    }
}

impl AgentService {
    async fn require_running(&self, space: &str, id: &str) -> Result<(), Status> {
        if self.get(space, id).await?.session.state() != SessionState::Running {
            return Err(Status::failed_precondition(
                "session is not processing an input",
            ));
        }
        Ok(())
    }

    async fn provision(
        &self,
        req: api::CreateSessionRequest,
        profile: AgentProfile,
        space: &str,
        id: &str,
    ) -> Result<(), Status> {
        let gateway = match req.gateway {
            Some(gateway) => gateway,
            None => self.default_gateway(space, &profile).await?,
        };
        let commands = [
            "/usr/local/bin/rax-uniharness",
            "--addr",
            "127.0.0.1:7777",
            "--agent",
            profile.name,
            "--config-dir",
            "/workspace/.uniharness",
            "--workdir",
            "/workspace",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        let mut limits = req.resources.and_then(|r| r.limits).unwrap_or_default();
        if limits.cpu.is_empty() {
            limits.cpu = "2".into();
        }
        if limits.memory.is_empty() {
            limits.memory = "4Gi".into();
        }
        self.tasks
            .create_task(api::CreateTaskRequest {
                task: Some(api::Task {
                    api_version: rax_api::API_VERSION.into(),
                    kind: rax_api::KIND_TASK.into(),
                    metadata: Some(meta(space, &task_name(id))),
                    spec: Some(api::TaskSpec {
                        profile: Some(api::Profile {
                            image: self.image.clone(),
                            resources: Some(api::ResourcesSpec {
                                limits: Some(limits),
                            }),
                            ..Default::default()
                        }),
                        commands,
                        gateway: Some(gateway),
                        session_id: id.into(),
                        env: vec![api::EnvVar {
                            name: profile.key.into(),
                            value: "placeholder".into(),
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            })
            .await?;
        Ok(())
    }

    async fn default_gateway(
        &self,
        space: &str,
        profile: &AgentProfile,
    ) -> Result<api::GatewayRef, Status> {
        use rax_api::substrate::ateapi::v1::{
            CredentialHeader, EgressRule, HttpRuleEffects, HttpsRule,
        };
        let name = profile.gateway;
        match self
            .tasks
            .get_gateway(api::GetGatewayRequest {
                atespace: space.into(),
                name: name.into(),
            })
            .await
        {
            Ok(_) => {}
            Err(e) if e.code() == Code::NotFound => {
                let credential_uri = format!(
                    "ate-secret://k8s.io/default/{space}/{}/{}",
                    profile.secret, profile.key
                );
                let gateway = api::Gateway {
                    api_version: rax_api::API_VERSION.into(),
                    kind: rax_api::KIND_GATEWAY.into(),
                    metadata: Some(meta(space, name)),
                    spec: Some(api::GatewaySpec {
                        egress: vec![EgressRule {
                            https: Some(HttpsRule {
                                hostnames: vec![profile.hostname.into()],
                                effects: Some(HttpRuleEffects {
                                    replace_headers: vec![CredentialHeader {
                                        header: profile.header.into(),
                                        prefix: profile.prefix.into(),
                                        credential_uri,
                                        ..Default::default()
                                    }],
                                }),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }],
                    }),
                };
                match self
                    .tasks
                    .create_gateway(api::CreateGatewayRequest {
                        gateway: Some(gateway),
                    })
                    .await
                {
                    Ok(_) => {}
                    Err(e) if e.code() == Code::AlreadyExists => {}
                    Err(e) => return Err(e),
                }
            }
            Err(e) => return Err(e),
        }
        Ok(api::GatewayRef { name: name.into() })
    }
}

fn meta(space: &str, name: &str) -> api::ObjectMeta {
    api::ObjectMeta {
        atespace: space.into(),
        name: name.into(),
        ..Default::default()
    }
}
struct AgentProfile {
    name: &'static str,
    key: &'static str,
    gateway: &'static str,
    hostname: &'static str,
    header: &'static str,
    prefix: &'static str,
    secret: &'static str,
}
impl AgentProfile {
    fn resolve(name: &str) -> Result<Self, Status> {
        Ok(match name {
            "" | "agy" => Self {
                name: "agy",
                key: "GEMINI_API_KEY",
                gateway: "uniharness-gemini",
                hostname: "generativelanguage.googleapis.com",
                header: "x-goog-api-key",
                prefix: "",
                secret: "gemini-api-secret",
            },
            "claude" => Self {
                name: "claude",
                key: "ANTHROPIC_API_KEY",
                gateway: "uniharness-anthropic",
                hostname: "api.anthropic.com",
                header: "x-api-key",
                prefix: "",
                secret: "anthropic-api-secret",
            },
            "codex" => Self {
                name: "codex",
                key: "OPENAI_API_KEY",
                gateway: "uniharness-openai",
                hostname: "api.openai.com",
                header: "Authorization",
                prefix: "Bearer ",
                secret: "openai-api-secret",
            },
            _ => {
                return Err(Status::invalid_argument(
                    "agent must be agy, claude, or codex",
                ));
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rax_store::{MemoryLocker, MemoryStore};

    #[tokio::test]
    async fn session_lifecycle_keeps_credentials_out_of_the_task() {
        let store = Arc::new(MemoryStore::new());
        let locker = Arc::new(MemoryLocker::new());
        let tasks = AxService::new(
            store.clone(),
            crate::ServerOptions {
                locker: Some(locker.clone()),
                ..Default::default()
            },
        );
        let service = AgentService::new(
            store,
            locker,
            tasks.clone(),
            "harness".into(),
            "http://127.0.0.1:1",
        )
        .unwrap();
        let create = api::CreateSessionRequest {
            session_id: "01234567-89ab-cdef-8000-000000000000".into(),
            agent: "claude".into(),
            ..Default::default()
        };
        let session = service
            .create_session(Request::new(create.clone()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(session.state(), SessionState::Idle);
        assert_eq!(
            service
                .create_session(Request::new(create))
                .await
                .unwrap_err()
                .code(),
            Code::AlreadyExists
        );
        let task = tasks
            .get_task(api::GetTaskRequest {
                name: task_name(&session.id),
                ..Default::default()
            })
            .await
            .unwrap()
            .spec
            .unwrap();
        assert_eq!(task.session_id, session.id);
        assert_eq!(task.commands[0], "/usr/local/bin/rax-uniharness");
        assert_eq!(task.env[0].value, "placeholder");
        assert_eq!(task.gateway.unwrap().name, "uniharness-anthropic");
        let mut stream = service
            .stream_events(Request::new(api::StreamEventsRequest {
                session_id: session.id.clone(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        service
            .delete_session(Request::new(api::DeleteSessionRequest {
                session_id: session.id.clone(),
                ..Default::default()
            }))
            .await
            .unwrap();
        let event = tokio::time::timeout(
            Duration::from_secs(2),
            tokio_stream::StreamExt::next(&mut stream),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        assert_eq!(event_state(&event), Some(SessionState::Closed));
        assert_eq!(
            tasks
                .get_task(api::GetTaskRequest {
                    name: task_name(&session.id),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
    }
}
