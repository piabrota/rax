use super::*;
use tokio::{sync::watch, task::JoinHandle};
use tonic::Code;

pub(super) enum Operation {
    Send(api::SendEventsRequest),
    Compact(api::CompactSessionRequest),
}
pub(super) enum Outcome {
    Send(api::Session),
    Compact(api::CompactionResponse),
}

impl AgentService {
    pub(super) async fn run(
        &self,
        space: &str,
        id: &str,
        operation: Operation,
    ) -> Result<(Outcome, JoinHandle<()>), Status> {
        let before = self.get(space, id).await?;
        if before.session.state() != SessionState::Idle {
            return Err(Status::failed_precondition("session is already running"));
        }
        let guard = self.lock(space, id).await?;
        let mut record = self.get(space, id).await?;
        if before.version != record.version {
            return Err(Status::failed_precondition(
                "session changed while starting",
            ));
        }
        let mut cursor = Cursor::read(&record)?;
        self.tasks
            .resume_task(api::ResumeTaskRequest {
                atespace: space.into(),
                name: task_name(id),
            })
            .await?;
        let remote = match self.remote_session(space, id, &cursor).await {
            Ok(remote) => remote,
            Err(error) => {
                self.suspend(space, id).await;
                return Err(error);
            }
        };
        if remote.state() == SessionState::Running {
            return Err(Status::failed_precondition(
                "harness session is already running",
            ));
        }
        cursor.seq = remote.last_seq;
        cursor.interrupted = false;
        cursor.run = record.version + 1;
        cursor.compaction = matches!(operation, Operation::Compact(_));
        record.state = cursor.encode()?;
        record.session.state = SessionState::Running as i32;
        record.session.update_time = Some(now());
        if let Err(error) = self.store.save_session(&mut record, None).await {
            self.suspend(space, id).await;
            return Err(store_error(error));
        }
        let (dispatched, pending) = watch::channel(false);
        let watcher = cursor
            .compaction
            .then(|| self.watch(record.clone(), cursor.clone(), Some(pending)));
        let result = match operation {
            Operation::Send(request) => self
                .client()
                .send_events(actor_request(request, space, id))
                .await
                .map(|r| {
                    let mut session = r.into_inner();
                    session.last_seq = record.session.last_seq;
                    session.atespace = space.into();
                    Outcome::Send(session)
                }),
            Operation::Compact(request) => self
                .client()
                .compact_session(actor_request(request, space, id))
                .await
                .map(|r| Outcome::Compact(r.into_inner())),
        };
        let _ = dispatched.send(true);
        if let Err(error) = &result
            && error.code() == Code::InvalidArgument
        {
            if let Some(watcher) = &watcher {
                watcher.abort();
            }
            self.suspend(space, id).await;
            record.session.state = SessionState::Idle as i32;
            record.session.update_time = Some(now());
            self.store
                .save_session(&mut record, None)
                .await
                .map_err(store_error)?;
            return Err(error.clone());
        }
        let watcher = watcher.unwrap_or_else(|| self.watch(record, cursor, None));
        guard.release().await;
        Ok((result?, watcher))
    }

    async fn remote_session(
        &self,
        space: &str,
        id: &str,
        cursor: &Cursor,
    ) -> Result<api::Session, Status> {
        tokio::time::timeout(STARTUP, async {
            let mut client = self.client();
            loop {
                let result = client
                    .create_session(actor_request(
                        api::CreateSessionRequest {
                            session_id: id.into(),
                            model: cursor.model.clone(),
                            ..Default::default()
                        },
                        space,
                        id,
                    ))
                    .await;
                let result = match result {
                    Err(error) if error.code() == Code::AlreadyExists => {
                        client
                            .get_session(actor_request(
                                api::GetSessionRequest {
                                    session_id: id.into(),
                                    ..Default::default()
                                },
                                space,
                                id,
                            ))
                            .await
                    }
                    result => result,
                };
                match result {
                    Ok(result) => {
                        let session = result.into_inner();
                        if !cursor.interrupted || session.state() != SessionState::Running {
                            return Ok(session);
                        }
                        let _ = client
                            .cancel_session(actor_request(
                                api::CancelSessionRequest {
                                    session_id: id.into(),
                                    ..Default::default()
                                },
                                space,
                                id,
                            ))
                            .await;
                    }
                    Err(error) if error.code() == Code::Unavailable => {}
                    Err(error) => return Err(error),
                }
                tokio::time::sleep(POLL).await;
            }
        })
        .await
        .map_err(|_| Status::deadline_exceeded("session harness did not start"))?
    }

    pub(super) fn watch(
        &self,
        start: SessionRecord,
        cursor: Cursor,
        pending: Option<watch::Receiver<bool>>,
    ) -> JoinHandle<()> {
        let service = self.clone();
        let space = start.session.atespace;
        let id = start.session.id;
        tokio::spawn(async move {
            let mut delay = POLL;
            loop {
                match service
                    .follow(&space, &id, cursor.run, pending.clone())
                    .await
                {
                    Ok(()) => return,
                    Err(error) if error.code() == Code::NotFound => return,
                    Err(error) => {
                        tracing::warn!(%space, %id, %error, "resuming session event stream")
                    }
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(5));
            }
        })
    }

    async fn follow(
        &self,
        space: &str,
        id: &str,
        run: i64,
        mut pending: Option<watch::Receiver<bool>>,
    ) -> Result<(), Status> {
        let mut record = self.get(space, id).await?;
        let mut cursor = Cursor::read(&record)?;
        if cursor.run != run || record.session.state() != SessionState::Running {
            return Ok(());
        }
        let task = self
            .tasks
            .get_task(api::GetTaskRequest {
                atespace: space.into(),
                name: task_name(id),
            })
            .await;
        let stopped = match task {
            Ok(task) => match task.status.map(|status| status.state()) {
                Some(api::TaskState::Running) => None,
                None | Some(api::TaskState::Unspecified | api::TaskState::Resuming) => {
                    return Err(Status::unavailable("session task is starting"));
                }
                Some(state) => Some(format!("session task stopped: {state:?}")),
            },
            Err(e) if e.code() == Code::NotFound => Some("session task was deleted".into()),
            Err(e) => return Err(e),
        };
        if let Some(message) = stopped {
            let event = state_event(SessionState::Idle, cursor.compaction, message);
            return self.finish(record, cursor, event, false).await;
        }

        let mut client = self.client();
        loop {
            let live = client
                .get_session(actor_request(
                    api::GetSessionRequest {
                        session_id: id.into(),
                        ..Default::default()
                    },
                    space,
                    id,
                ))
                .await;
            let missing = match live {
                Ok(live)
                    if live.get_ref().state() != SessionState::Idle
                        || live.get_ref().last_seq > cursor.seq =>
                {
                    break;
                }
                Ok(_) => {
                    if let Some(signal) = &mut pending
                        && !*signal.borrow()
                    {
                        let _ = tokio::time::timeout(POLL, signal.changed()).await;
                        continue;
                    }
                    "harness stopped without a terminal event"
                }
                Err(e) if e.code() == Code::NotFound => "harness session no longer exists",
                Err(e) => return Err(e),
            };
            let event = state_event(SessionState::Idle, cursor.compaction, missing.into());
            return self.finish(record, cursor, event, true).await;
        }
        let mut stream = client
            .stream_events(actor_request(
                api::StreamEventsRequest {
                    session_id: id.into(),
                    since_seq: cursor.seq,
                    ..Default::default()
                },
                space,
                id,
            ))
            .await?
            .into_inner();
        while let Some(event) = stream.message().await? {
            if event.seq <= cursor.seq {
                continue;
            }
            match event_state(&event) {
                Some(SessionState::Idle) => return self.finish(record, cursor, event, true).await,
                Some(SessionState::Closed) => {
                    return self.finish(record, cursor, event, false).await;
                }
                _ => self.persist(&mut record, &mut cursor, event).await?,
            }
        }
        Err(Status::unavailable(
            "harness event stream ended before the terminal event",
        ))
    }

    async fn finish(
        &self,
        mut record: SessionRecord,
        mut cursor: Cursor,
        event: api::Event,
        suspend: bool,
    ) -> Result<(), Status> {
        let space = record.session.atespace.clone();
        let id = record.session.id.clone();
        let _guard = self.lock(&space, &id).await?;
        if record.version != self.get(&space, &id).await?.version {
            return Err(Status::aborted("session changed while finishing"));
        }
        if suspend {
            self.suspend(&space, &id).await;
        }
        loop {
            match self.persist(&mut record, &mut cursor, event.clone()).await {
                Err(error) if error.code() == Code::Internal => {
                    tracing::warn!(%id, %error, "saving terminal session event");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                result => return result,
            }
        }
    }

    async fn persist(
        &self,
        record: &mut SessionRecord,
        cursor: &mut Cursor,
        event: api::Event,
    ) -> Result<(), Status> {
        let mut next = record.clone();
        let mut state = cursor.clone();
        if event.seq == 0 {
            state.interrupted = true;
        } else {
            state.seq = event.seq;
        }
        if let Some(new_state) = event_state(&event) {
            next.session.state = new_state as i32;
        }
        next.session.update_time = Some(now());
        next.state = state.encode()?;
        self.store
            .save_session(&mut next, Some(event))
            .await
            .map_err(store_error)?;
        *record = next;
        *cursor = state;
        Ok(())
    }
}
