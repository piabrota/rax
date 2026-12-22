use std::{
    collections::{HashMap, VecDeque},
    fs,
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures_util::Stream;
use pbjson_types::{Empty, Timestamp};
use rax_api::{
    DEFAULT_ATESPACE,
    v1alpha1::{agent_service_server::AgentService, event::Type, *},
};
use serde::{Deserialize, Serialize};
use tokio::sync::{oneshot, watch};
use tonic::{Request, Response, Status};

mod provider;

const MAX_EVENTS: usize = 4096;
type SharedSession = Arc<Mutex<LocalSession>>;
type EventStream = Pin<Box<dyn Stream<Item = Result<Event, Status>> + Send>>;

#[derive(Clone)]
pub struct Harness {
    sessions: Arc<Mutex<HashMap<String, SharedSession>>>,
    agent: provider::Agent,
    work_dir: PathBuf,
    store: Option<PathBuf>,
    timeout: Duration,
    idle_timeout: Duration,
}

#[derive(Serialize, Deserialize)]
struct Saved {
    session: Session,
    agent: provider::Agent,
    model: String,
    native_id: String,
    #[serde(default)]
    acp_accept_edits: bool,
    events: VecDeque<Event>,
}

struct IdleWorker {
    worker: provider::Worker,
    reap: tokio::task::AbortHandle,
    deadline: tokio::time::Instant,
}

struct LocalSession {
    saved: Saved,
    changed: watch::Sender<i64>,
    cancel: Option<oneshot::Sender<()>>,
    idle_worker: Option<IdleWorker>,
    permissions: HashMap<String, oneshot::Sender<(PermissionDecision, String)>>,
}

impl LocalSession {
    fn new(saved: Saved) -> Self {
        Self {
            changed: watch::channel(saved.session.last_seq).0,
            saved,
            cancel: None,
            idle_worker: None,
            permissions: HashMap::new(),
        }
    }

    fn take_worker(&mut self) -> Option<provider::Worker> {
        self.idle_worker.take().and_then(|idle| {
            idle.reap.abort();
            (tokio::time::Instant::now() < idle.deadline).then_some(idle.worker)
        })
    }

    fn park_worker(
        &mut self,
        session: &SharedSession,
        worker: provider::Worker,
        timeout: Duration,
    ) {
        let session = Arc::downgrade(session);
        let idle_seq = self.saved.session.last_seq;
        let sleep = tokio::time::sleep(timeout);
        let deadline = sleep.deadline();
        let reap = tokio::spawn(async move {
            sleep.await;
            if let Some(session) = session.upgrade() {
                let mut state = session.lock().unwrap();
                if state.saved.session.last_seq == idle_seq {
                    state.idle_worker.take();
                }
            }
        })
        .abort_handle();
        self.idle_worker = Some(IdleWorker {
            worker,
            reap,
            deadline,
        });
    }

    fn publish(&mut self, event: Type) {
        let time = now();
        let session = &mut self.saved.session;
        session.last_seq += 1;
        session.update_time = Some(time);
        self.saved.events.push_back(Event {
            seq: session.last_seq,
            time: Some(time),
            r#type: Some(event),
        });
        if self.saved.events.len() > MAX_EVENTS {
            self.saved.events.pop_front();
        }
        self.changed.send_replace(session.last_seq);
    }

    fn state(
        &mut self,
        state: SessionState,
        compaction: bool,
        error: String,
        usage: Option<Usage>,
    ) {
        self.saved.session.state = state as i32;
        self.publish(Type::State(SessionStateEvent {
            state: state as i32,
            compaction,
            error,
            usage,
        }));
    }
}

impl Drop for LocalSession {
    fn drop(&mut self) {
        if let Some(idle) = &self.idle_worker {
            idle.reap.abort();
        }
    }
}

fn now() -> Timestamp {
    let time = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    Timestamp {
        seconds: time.as_secs() as i64,
        nanos: time.subsec_nanos() as i32,
    }
}

fn valid_id(id: &str) -> bool {
    id.len() == 36
        && id.bytes().enumerate().all(|(i, c)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                c == b'-'
            } else {
                c.is_ascii_hexdigit()
            }
        })
}

fn new_id() -> String {
    let mut bytes = rand::random::<[u8; 16]>();
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let mut id = String::with_capacity(36);
    for (i, byte) in bytes.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            id.push('-');
        }
        use std::fmt::Write;
        write!(&mut id, "{byte:02x}").expect("writing to a String");
    }
    id
}

fn validate_space(space: &str) -> Result<(), Status> {
    if space.is_empty() || space == DEFAULT_ATESPACE {
        Ok(())
    } else {
        Err(Status::invalid_argument(
            "only the default atespace is supported",
        ))
    }
}

fn save(dir: &Path, saved: &Saved) -> Result<(), Box<dyn std::error::Error>> {
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    serde_json::to_writer(temp.as_file_mut(), saved)?;
    temp.as_file().sync_all()?;
    temp.persist(dir.join(format!("{}.json", saved.session.id)))?;
    clear_journal(dir, &saved.session.id)?;
    Ok(())
}

fn journal(dir: &Path, id: &str) -> PathBuf {
    dir.join(format!("{id}.jsonl"))
}

fn clear_journal(dir: &Path, id: &str) -> std::io::Result<()> {
    match fs::remove_file(journal(dir, id)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn recover_events(dir: &Path, saved: &mut Saved) {
    let file = match fs::File::open(journal(dir, &saved.session.id)) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
        Err(error) => {
            tracing::warn!(%error, "could not open session event journal");
            return;
        }
    };
    for line in BufReader::new(file).lines() {
        let Ok(line) = line else { break };
        let Ok(event) = serde_json::from_str::<Event>(&line) else {
            break;
        };
        if event.seq <= saved.session.last_seq {
            continue;
        }
        saved.session.last_seq = event.seq;
        saved.session.update_time = event.time;
        saved.events.push_back(event);
        if saved.events.len() > MAX_EVENTS {
            saved.events.pop_front();
        }
    }
}

impl Harness {
    pub fn new(
        agent: &str,
        work_dir: PathBuf,
        store: Option<PathBuf>,
        timeout: Duration,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let agent = agent.parse()?;
        let work_dir = work_dir.canonicalize()?;
        if !work_dir.is_dir() {
            return Err("workdir must be a directory".into());
        }
        let mut sessions = HashMap::new();
        if let Some(dir) = &store {
            fs::create_dir_all(dir)?;
            for entry in fs::read_dir(dir)? {
                let entry = entry?;
                let path = entry.path();
                if !entry.file_type()?.is_file()
                    || path.extension().and_then(|e| e.to_str()) != Some("json")
                {
                    continue;
                }
                let mut saved: Saved = match fs::File::open(&path)
                    .map_err(serde_json::Error::io)
                    .and_then(|file| serde_json::from_reader(std::io::BufReader::new(file)))
                {
                    Ok(saved) => saved,
                    Err(error) => {
                        tracing::warn!(?path, %error, "could not restore session");
                        continue;
                    }
                };
                if !valid_id(&saved.session.id)
                    || path.file_stem().and_then(|s| s.to_str()) != Some(&saved.session.id)
                {
                    continue;
                }
                recover_events(dir, &mut saved);
                saved.session.pending_permissions.clear();
                let mut session = LocalSession::new(saved);
                if session.saved.session.state() == SessionState::Running {
                    let compaction = session
                        .saved
                        .events
                        .iter()
                        .rev()
                        .find_map(|event| match &event.r#type {
                            Some(Type::State(state)) => Some(state.compaction),
                            _ => None,
                        })
                        .unwrap_or(false);
                    session.state(
                        SessionState::Idle,
                        compaction,
                        "harness restarted during the turn".into(),
                        None,
                    );
                    save(dir, &session.saved)?;
                }
                sessions.insert(
                    session.saved.session.id.clone(),
                    Arc::new(Mutex::new(session)),
                );
            }
        }
        Ok(Self {
            sessions: Arc::new(Mutex::new(sessions)),
            agent,
            work_dir,
            store,
            timeout,
            idle_timeout: Duration::from_secs(600),
        })
    }

    pub fn with_idle_timeout(mut self, timeout: Duration) -> Self {
        self.idle_timeout = timeout;
        self
    }

    fn session(&self, space: &str, id: &str) -> Result<SharedSession, Status> {
        validate_space(space)?;
        if !valid_id(id) {
            return Err(Status::invalid_argument("session_id must be a UUID"));
        }
        self.sessions
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or_else(|| Status::not_found("session not found"))
    }

    fn persist(&self, session: &LocalSession) {
        if let Some(dir) = &self.store
            && let Err(error) = save(dir, &session.saved)
        {
            tracing::error!(%error, "could not persist session");
        }
    }

    fn record_event(&self, state: &LocalSession) {
        let Some(dir) = &self.store else { return };
        let event = state
            .saved
            .events
            .back()
            .expect("an event was just published");
        let result = (|| -> Result<(), Box<dyn std::error::Error>> {
            let mut buffer = serde_json::to_vec(event)?;
            buffer.push(b'\n');
            let mut options = fs::OpenOptions::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options
                .create(true)
                .append(true)
                .open(journal(dir, &state.saved.session.id))?;
            file.write_all(&buffer)?;
            Ok(())
        })();
        if let Err(error) = result {
            tracing::error!(%error, "could not record session event");
        }
    }

    fn start(
        &self,
        session: SharedSession,
        input: Option<InputEvent>,
        mode: Option<PermissionMode>,
    ) -> Result<(Session, oneshot::Receiver<CompactionResponse>), Status> {
        let mut state = session.lock().unwrap();
        if state.saved.session.state() != SessionState::Idle {
            return Err(Status::failed_precondition("session is busy or closed"));
        }
        let compaction = input.is_none();
        if compaction && state.saved.native_id.is_empty() {
            return Err(Status::failed_precondition(
                "session has no conversation to compact",
            ));
        }
        let mut worker = state.take_worker();
        let mode = mode
            .or_else(|| {
                worker.as_mut().and_then(|worker| {
                    let mode = worker.mode();
                    worker.reusable(mode).then_some(mode)
                })
            })
            .unwrap_or(PermissionMode::Ask);
        let (cancel, canceled) = oneshot::channel();
        state.cancel = Some(cancel);
        let started = now();
        state.state(SessionState::Running, compaction, String::new(), None);
        let prompt = input.map(|input| {
            let text = input.text.clone();
            state.publish(Type::Input(input));
            text
        });
        self.persist(&state);
        let reply = state.saved.session.clone();
        let turn = provider::Turn {
            agent: state.saved.agent,
            native_id: state.saved.native_id.clone(),
            acp_accept_edits: state.saved.acp_accept_edits,
            model: state.saved.model.clone(),
            work_dir: self.work_dir.clone(),
            mode,
            prompt,
        };
        drop(state);

        let harness = self.clone();
        let (done, result) = oneshot::channel();
        tokio::spawn(async move {
            let cx = TurnContext {
                harness: &harness,
                session: &session,
                mode,
            };
            let run = async {
                if !worker.as_mut().is_some_and(|worker| worker.reusable(mode)) {
                    drop(worker.take());
                    worker = Some(provider::Worker::start(&turn)?);
                }
                worker.as_mut().unwrap().run(&turn, &cx).await
            };
            let outcome = tokio::select! {
                biased;
                _ = canceled => Err("turn canceled".into()),
                run = tokio::time::timeout(harness.timeout, run) => {
                    run.unwrap_or_else(|_| Err("turn timed out".into()))
                }
            };
            if outcome.is_err() {
                drop(worker.take());
            }
            let (error, usage) = match outcome {
                Ok(usage) => (String::new(), usage),
                Err(error) => (error.to_string(), None),
            };
            let mut state = session.lock().unwrap();
            let end_state = if state.saved.session.state() == SessionState::Closed {
                SessionState::Closed
            } else {
                for request in std::mem::take(&mut state.saved.session.pending_permissions) {
                    state.publish(Type::PermissionResponse(PermissionResponseEvent {
                        id: request.id,
                        tool: request.tool,
                        decision: PermissionDecision::Deny as i32,
                        message: "turn ended".into(),
                    }));
                }
                state.permissions.clear();
                state.cancel = None;
                if !error.is_empty() {
                    state.publish(Type::Error(ErrorEvent {
                        text: error.clone(),
                    }));
                }
                state.state(SessionState::Idle, compaction, error.clone(), usage);
                harness.persist(&state);
                if !harness.idle_timeout.is_zero()
                    && let Some(mut worker) = worker.take()
                    && worker.reusable(mode)
                {
                    state.park_worker(&session, worker, harness.idle_timeout);
                }
                SessionState::Idle
            };
            let _ = done.send(CompactionResponse {
                state: end_state as i32,
                error,
                usage,
                start_time: Some(started),
                finish_time: Some(now()),
            });
        });
        Ok((reply, result))
    }
}

struct TurnContext<'a> {
    harness: &'a Harness,
    session: &'a SharedSession,
    mode: PermissionMode,
}

impl TurnContext<'_> {
    fn emit(&self, event: Type) {
        let mut state = self.session.lock().unwrap();
        if state.saved.session.state() == SessionState::Running {
            state.publish(event);
            self.harness.record_event(&state);
        }
    }

    fn native_id(&self, id: &str) {
        let mut state = self.session.lock().unwrap();
        if state.saved.session.state() == SessionState::Running && state.saved.native_id != id {
            state.saved.native_id = id.into();
            self.harness.persist(&state);
        }
    }

    fn acp_accept_edits(&self, value: bool) -> std::io::Result<()> {
        let mut state = self.session.lock().unwrap();
        if state.saved.session.state() != SessionState::Running {
            return Err(std::io::Error::other("session closed"));
        }
        let previous = state.saved.acp_accept_edits;
        if previous != value {
            state.saved.acp_accept_edits = value;
            if let Some(dir) = &self.harness.store
                && let Err(error) = save(dir, &state.saved)
            {
                state.saved.acp_accept_edits = previous;
                return Err(std::io::Error::other(format!(
                    "saving ACP permission mode: {error}"
                )));
            }
        }
        Ok(())
    }

    async fn approve(
        &self,
        tool: &str,
        title: &str,
        input: &serde_json::Value,
    ) -> (PermissionDecision, String) {
        // A request raised even in no-prompt mode falls outside the
        // provider's automatic permissions. Never approve an escalation.
        if self.mode == PermissionMode::Bypass {
            return (
                PermissionDecision::Deny,
                "provider policy requires explicit approval".into(),
            );
        }
        let (send, recv) = oneshot::channel();
        let id = new_id();
        {
            let mut state = self.session.lock().unwrap();
            if state.saved.session.state() != SessionState::Running {
                return (PermissionDecision::Deny, "session closed".into());
            }
            let request = PermissionRequest {
                id: id.clone(),
                tool: tool.into(),
                title: title.into(),
                input: serde_json::from_value(input.clone()).ok(),
                create_time: Some(now()),
            };
            state.permissions.insert(id, send);
            state
                .saved
                .session
                .pending_permissions
                .push(request.clone());
            state.publish(Type::PermissionRequest(PermissionRequestEvent {
                request: Some(request),
            }));
            self.harness.record_event(&state);
        }
        recv.await
            .unwrap_or_else(|_| (PermissionDecision::Deny, "turn ended".into()))
    }
}

#[tonic::async_trait]
impl AgentService for Harness {
    async fn create_session(
        &self,
        req: Request<CreateSessionRequest>,
    ) -> Result<Response<Session>, Status> {
        let req = req.into_inner();
        validate_space(&req.atespace)?;
        let id = if req.session_id.is_empty() {
            new_id()
        } else {
            req.session_id
        };
        if !valid_id(&id) {
            return Err(Status::invalid_argument("session_id must be a UUID"));
        }
        let agent = if req.agent.is_empty() {
            self.agent
        } else {
            req.agent.parse().map_err(Status::invalid_argument)?
        };
        if req.model.len() > 128
            || req.model.starts_with('-')
            || !req
                .model
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_.:/@[]".contains(&c))
        {
            return Err(Status::invalid_argument("invalid model"));
        }
        let time = now();
        let session = Session {
            id: id.clone(),
            atespace: DEFAULT_ATESPACE.into(),
            state: SessionState::Idle as i32,
            create_time: Some(time),
            update_time: Some(time),
            ..Default::default()
        };
        let saved = Saved {
            session: session.clone(),
            agent,
            model: req.model,
            native_id: String::new(),
            acp_accept_edits: false,
            events: VecDeque::new(),
        };
        let mut sessions = self.sessions.lock().unwrap();
        if sessions.contains_key(&id) {
            return Err(Status::already_exists("session already exists"));
        }
        if let Some(dir) = &self.store {
            save(dir, &saved).map_err(|e| Status::internal(format!("saving session: {e}")))?;
        }
        sessions.insert(id, Arc::new(Mutex::new(LocalSession::new(saved))));
        Ok(Response::new(session))
    }

    async fn send_events(
        &self,
        req: Request<SendEventsRequest>,
    ) -> Result<Response<Session>, Status> {
        let req = req.into_inner();
        let session = self.session(&req.atespace, &req.session_id)?;
        let Some(send_events_request::Event::Input(input)) = req.event else {
            return Err(Status::invalid_argument("input is required"));
        };
        if input.text.trim().is_empty()
            || input.text.len() > 1024 * 1024
            || input.text.contains('\0')
        {
            return Err(Status::invalid_argument(
                "input must be nonblank, at most 1 MiB, and contain no NUL",
            ));
        }
        let mode = match PermissionMode::try_from(req.permission_mode) {
            Ok(PermissionMode::Unspecified | PermissionMode::Ask) => PermissionMode::Ask,
            Ok(mode @ (PermissionMode::AcceptEdits | PermissionMode::Bypass)) => mode,
            Err(_) => return Err(Status::invalid_argument("unknown permission mode")),
        };
        let (session, _) = self.start(session, Some(input), Some(mode))?;
        Ok(Response::new(session))
    }

    async fn get_session(
        &self,
        req: Request<GetSessionRequest>,
    ) -> Result<Response<Session>, Status> {
        let req = req.into_inner();
        let session = self.session(&req.atespace, &req.session_id)?;
        let state = session.lock().unwrap();
        if state.saved.session.state() == SessionState::Closed {
            return Err(Status::not_found("session not found"));
        }
        Ok(Response::new(state.saved.session.clone()))
    }

    type StreamEventsStream = EventStream;

    async fn stream_events(
        &self,
        req: Request<StreamEventsRequest>,
    ) -> Result<Response<EventStream>, Status> {
        let req = req.into_inner();
        let session = self.session(&req.atespace, &req.session_id)?;
        if req.since_seq < 0 {
            return Err(Status::invalid_argument("since_seq must be nonnegative"));
        }
        let receiver = session.lock().unwrap().changed.subscribe();
        let stream = futures_util::stream::unfold(
            (session, receiver, req.since_seq),
            |(session, mut changed, cursor)| async move {
                loop {
                    changed.borrow_and_update();
                    {
                        let state = session.lock().unwrap();
                        let events = &state.saved.events;
                        if let Some(first) = events.front()
                            && first.seq > cursor.saturating_add(1)
                            && cursor > 0
                        {
                            return Some((
                                Err(Status::resource_exhausted("requested events have expired")),
                                (session.clone(), changed, i64::MAX),
                            ));
                        }
                        let offset = events
                            .front()
                            .map_or(0, |first| cursor.saturating_sub(first.seq - 1).max(0));
                        if let Some(event) = events.get(offset as usize) {
                            return Some((
                                Ok(event.clone()),
                                (session.clone(), changed, event.seq),
                            ));
                        }
                        if state.saved.session.state() == SessionState::Closed || cursor == i64::MAX
                        {
                            return None;
                        }
                    }
                    if changed.changed().await.is_err() {
                        return None;
                    }
                }
            },
        );
        Ok(Response::new(Box::pin(stream)))
    }

    async fn cancel_session(
        &self,
        req: Request<CancelSessionRequest>,
    ) -> Result<Response<Empty>, Status> {
        let req = req.into_inner();
        let session = self.session(&req.atespace, &req.session_id)?;
        let cancel = session
            .lock()
            .unwrap()
            .cancel
            .take()
            .ok_or_else(|| Status::failed_precondition("no turn to cancel"))?;
        let _ = cancel.send(());
        Ok(Response::new(Empty {}))
    }

    async fn answer_permission(
        &self,
        req: Request<AnswerPermissionRequest>,
    ) -> Result<Response<Empty>, Status> {
        let req = req.into_inner();
        let session = self.session(&req.atespace, &req.session_id)?;
        let decision = match PermissionDecision::try_from(req.decision) {
            Ok(value @ (PermissionDecision::Allow | PermissionDecision::Deny)) => value,
            _ => return Err(Status::invalid_argument("decision must be ALLOW or DENY")),
        };
        if req.id.is_empty() || req.message.len() > 4096 {
            return Err(Status::invalid_argument("invalid permission id or message"));
        }
        let mut state = session.lock().unwrap();
        let send = state
            .permissions
            .remove(&req.id)
            .ok_or_else(|| Status::not_found("permission request not found"))?;
        let pending = &mut state.saved.session.pending_permissions;
        let index = pending
            .iter()
            .position(|p| p.id == req.id)
            .expect("permission was registered");
        let tool = pending.swap_remove(index).tool;
        state.publish(Type::PermissionResponse(PermissionResponseEvent {
            id: req.id,
            tool,
            decision: decision as i32,
            message: req.message.clone(),
        }));
        self.record_event(&state);
        let _ = send.send((decision, req.message));
        Ok(Response::new(Empty {}))
    }

    async fn compact_session(
        &self,
        req: Request<CompactSessionRequest>,
    ) -> Result<Response<CompactionResponse>, Status> {
        let req = req.into_inner();
        let session = self.session(&req.atespace, &req.session_id)?;
        let (_, result) = self.start(session, None, None)?;
        result
            .await
            .map(Response::new)
            .map_err(|_| Status::internal("turn worker stopped"))
    }

    async fn delete_session(
        &self,
        req: Request<DeleteSessionRequest>,
    ) -> Result<Response<Empty>, Status> {
        let req = req.into_inner();
        validate_space(&req.atespace)?;
        if !valid_id(&req.session_id) {
            return Err(Status::invalid_argument("session_id must be a UUID"));
        }
        let mut sessions = self.sessions.lock().unwrap();
        let session = sessions
            .get(&req.session_id)
            .ok_or_else(|| Status::not_found("session not found"))?
            .clone();
        let mut state = session.lock().unwrap();
        if let Some(dir) = &self.store {
            fs::remove_file(dir.join(format!("{}.json", req.session_id)))
                .map_err(|e| Status::internal(format!("deleting session: {e}")))?;
        }
        if let Some(dir) = &self.store
            && let Err(error) = clear_journal(dir, &req.session_id)
        {
            tracing::warn!(%error, "could not remove session event journal");
        }
        sessions.remove(&req.session_id);
        drop(state.take_worker());
        if let Some(cancel) = state.cancel.take() {
            let _ = cancel.send(());
        }
        for request in std::mem::take(&mut state.saved.session.pending_permissions) {
            state.publish(Type::PermissionResponse(PermissionResponseEvent {
                id: request.id,
                tool: request.tool,
                decision: PermissionDecision::Deny as i32,
                message: "session closed".into(),
            }));
        }
        state.permissions.clear();
        state.state(SessionState::Closed, false, String::new(), None);
        Ok(Response::new(Empty {}))
    }
}
