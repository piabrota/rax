//! Live output follows a single actor UID. No calls to the guest or runner.
use crate::log_source::{LogError, LogSource, Record, Target};
use opentelemetry::metrics::{Counter, UpDownCounter};
use opentelemetry::trace::{Span, Tracer};
use rax_api::v1alpha1::StreamTaskLogsResponse as Line;
use rax_substrate::ateapi::{Actor, ActorState};
use std::{sync::Arc, time::Duration};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Status};

// Count discarded lines even if the client cancels an active connection.
struct Discards<'a>(&'a Counter<u64>, i64);
impl Drop for Discards<'_> {
    fn drop(&mut self) {
        self.0.add(self.1 as u64, &[]);
    }
}

type Output = mpsc::Sender<Result<Line, Status>>;

#[async_trait::async_trait]
trait Lookup: Send + Sync {
    async fn actor(&self, space: &str, name: &str) -> Result<Actor, Status>;
}

#[async_trait::async_trait]
impl Lookup for rax_substrate::Client {
    async fn actor(&self, space: &str, name: &str) -> Result<Actor, Status> {
        self.get_actor(space, name).await.map_err(|e| e.to_status())
    }
}

pub struct TaskLogs {
    client: Arc<dyn Lookup>,
    source: Arc<dyn LogSource>,
    slots: Arc<Semaphore>,
    active: UpDownCounter<i64>,
    dropped: Counter<u64>,
    poll: Duration,
}

fn target(actor: &Actor) -> Option<Target> {
    let meta = actor.metadata.as_ref()?;
    let worker = actor.status.as_ref()?.worker_assignment.as_ref()?;
    if meta.uid.is_empty() || worker.worker_namespace.is_empty() || worker.worker_pod.is_empty() {
        return None;
    }
    Some(Target {
        atespace: meta.atespace.clone(),
        actor: meta.name.clone(),
        actor_uid: meta.uid.clone(),
        worker_namespace: worker.worker_namespace.clone(),
        worker_pod: worker.worker_pod.clone(),
        worker_pod_uid: worker.worker_pod_uid.clone(),
    })
}

fn running(actor: &Actor) -> bool {
    actor
        .status
        .as_ref()
        .is_some_and(|s| s.state() == ActorState::Running)
}

async fn send(out: &Output, r: Record) -> Result<(), Status> {
    out.send(Ok(Line {
        timestamp: Some(pbjson_types::Timestamp {
            seconds: r.timestamp.timestamp(),
            nanos: r.timestamp.timestamp_subsec_nanos() as i32,
        }),
        container: r.container,
        line: r.line,
    }))
    .await
    .map_err(|_| Status::cancelled("client disconnected"))
}

impl TaskLogs {
    pub fn new(client: rax_substrate::Client, source: Arc<dyn LogSource>, limit: usize) -> Self {
        Self::with_lookup(Arc::new(client), source, limit)
    }
    fn with_lookup(client: Arc<dyn Lookup>, source: Arc<dyn LogSource>, limit: usize) -> Self {
        let meter = opentelemetry::global::meter("rax-server");
        Self {
            client,
            source,
            slots: Arc::new(Semaphore::new(limit)),
            poll: Duration::from_secs(1),
            active: meter
                .i64_up_down_counter("ax.task.logs.active_streams")
                .with_unit("{stream}")
                .build(),
            dropped: meter
                .u64_counter("ax.task.logs.dropped_lines")
                .with_unit("{line}")
                .build(),
        }
    }
    pub(crate) fn acquire(&self) -> Result<OwnedSemaphorePermit, Status> {
        self.slots.clone().try_acquire_owned().map_err(|_| {
            Status::resource_exhausted("task log stream limit reached; try again later")
        })
    }
    async fn lookup(&self, space: &str, name: &str) -> Result<Option<Actor>, Status> {
        match self.client.actor(space, name).await {
            Ok(a) => Ok(Some(a)),
            Err(e) if e.code() == Code::NotFound => Ok(None),
            Err(e) => Err(crate::service::substrate_error(
                "reading the task's actor",
                &e,
            )),
        }
    }
    pub(crate) async fn start(
        self: Arc<Self>,
        space: String,
        name: String,
        permit: OwnedSemaphorePermit,
    ) -> Result<ReceiverStream<Result<Line, Status>>, Status> {
        let actor = self.lookup(&space, &name).await?.ok_or_else(|| {
            Status::failed_precondition(format!(
                "task {name:?} has no actor, so it has no output to follow"
            ))
        })?;
        if !running(&actor) {
            let state = actor.status.as_ref().map(|s| s.state()).unwrap_or_default();
            return Err(Status::failed_precondition(format!(
                "task {name:?} is {state:?}; logs are available only while it is running, and reading them does not resume it"
            )));
        }
        let initial = target(&actor).ok_or_else(|| {
            Status::failed_precondition(format!(
                "task {name:?} is running but Substrate reports no worker for it yet"
            ))
        })?;
        let (out, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            let _permit = permit;
            let mut span = opentelemetry::global::tracer("rax-server").start("AX/StreamTaskLogs");
            span.set_attributes([
                opentelemetry::KeyValue::new(crate::axattr::ATESPACE, space.clone()),
                opentelemetry::KeyValue::new(crate::axattr::TASK_NAME, name.clone()),
                opentelemetry::KeyValue::new(crate::axattr::ACTOR_UID, initial.actor_uid.clone()),
            ]);
            self.active.add(1, &[]);
            tokio::select! {
                _ = out.closed() => {},
                result = self.follow(&space, &name, initial, &out) => {
                    if let Err(e) = result {
                        span.set_status(opentelemetry::trace::Status::error(e.message().to_owned()));
                        let _ = out.send(Err(e)).await;
                    }
                },
            }
            self.active.add(-1, &[]);
        });
        Ok(ReceiverStream::new(rx))
    }

    async fn follow(
        &self,
        space: &str,
        name: &str,
        mut current: Target,
        out: &Output,
    ) -> Result<(), Status> {
        let mut resume = None;
        let mut failures = 0;
        let mut tick = tokio::time::interval(self.poll);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tick.tick().await;
        loop {
            let (tx, mut rx) = mpsc::channel(16);
            let mut dropped = Discards(&self.dropped, 0);
            let mut position = resume;
            // Dropping the read future cancels its HTTP connection before
            // draining already accepted records and switching workers.
            let mut ended = None;
            let mut change = None;
            {
                let read = self
                    .source
                    .follow(&current, resume, tx, &mut position, &mut dropped.1);
                tokio::pin!(read);
                loop {
                    tokio::select! {
                        result = &mut read => {
                            ended = Some(result);
                            break;
                        },
                        Some(record) = rx.recv() => {
                            send(out, record).await?;
                            failures = 0;
                        },
                        _ = tick.tick() => {
                            let next = self.next(space, name, &current.actor_uid).await?;
                            if next.as_ref().and_then(target).as_ref() != Some(&current) {
                                change = Some(next);
                                break;
                            }
                        }
                    }
                }
            }
            drop(dropped);
            while let Some(record) = rx.recv().await {
                send(out, record).await?;
                failures = 0;
            }
            match ended {
                Some(Err(LogError::NotPermitted)) => {
                    return Err(Status::failed_precondition(
                        "task logs are not available for the worker pool that runs this task",
                    ));
                }
                Some(Err(_)) => failures += 1,
                _ => {}
            }
            resume = position;
            loop {
                let next = match change.take() {
                    Some(next) => next,
                    None => {
                        tick.tick().await;
                        self.next(space, name, &current.actor_uid).await?
                    }
                };
                let Some(actor) = next else { return Ok(()) };
                let Some(worker) = target(&actor) else {
                    continue;
                };
                if worker != current {
                    current = worker;
                    resume = None;
                    failures = 0;
                }
                if failures >= 10 {
                    return Err(Status::unavailable(
                        "the connection to the task's worker logs keeps failing; try again later",
                    ));
                }
                break;
            }
        }
    }

    async fn next(&self, space: &str, name: &str, uid: &str) -> Result<Option<Actor>, Status> {
        let Some(actor) = self.lookup(space, name).await? else {
            return Ok(None);
        };
        if actor.metadata.as_ref().map(|m| m.uid.as_str()) != Some(uid) {
            return Err(Status::aborted(format!(
                "the actor of task {name:?} was replaced; start a new stream to follow the new one"
            )));
        }
        Ok(running(&actor).then_some(actor))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{DateTime, Utc};
    use rax_substrate::ateapi::{ActorStatus, ResourceMetadata, WorkerAssignment};
    use std::sync::Mutex;
    use tokio_stream::StreamExt;

    struct Actors(Mutex<Actor>);
    #[async_trait::async_trait]
    impl Lookup for Actors {
        async fn actor(&self, _: &str, _: &str) -> Result<Actor, Status> {
            Ok(self.0.lock().unwrap().clone())
        }
    }
    struct Worker;
    #[async_trait::async_trait]
    impl LogSource for Worker {
        async fn follow(
            &self,
            t: &Target,
            after: Option<DateTime<Utc>>,
            tx: mpsc::Sender<Record>,
            position: &mut Option<DateTime<Utc>>,
            _: &mut i64,
        ) -> Result<(), LogError> {
            if t.worker_namespace == "restricted" {
                return Err(LogError::NotPermitted);
            }
            let timestamp = DateTime::<Utc>::from(std::time::SystemTime::now());
            *position = Some(timestamp);
            tx.send(Record {
                timestamp,
                container: "task".into(),
                line: format!("{} {}", t.worker_pod, after.is_some()),
            })
            .await
            .unwrap();
            if after.is_none() {
                return Err(LogError::Other);
            }
            std::future::pending().await
        }
    }

    fn setup() -> (Arc<Actors>, Arc<TaskLogs>) {
        let actors = Arc::new(Actors(Mutex::new(Actor {
            metadata: Some(ResourceMetadata {
                uid: "a".into(),
                name: "task".into(),
                atespace: "default".into(),
                ..Default::default()
            }),
            status: Some(ActorStatus {
                state: ActorState::Running as i32,
                worker_assignment: Some(WorkerAssignment {
                    worker_pod: "one".into(),
                    worker_namespace: "workers".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        })));
        let mut logs = TaskLogs::with_lookup(actors.clone(), Arc::new(Worker), 1);
        logs.poll = Duration::from_millis(5);
        (actors, Arc::new(logs))
    }
    async fn open(logs: &Arc<TaskLogs>) -> Result<ReceiverStream<Result<Line, Status>>, Status> {
        logs.clone()
            .start("default".into(), "task".into(), logs.acquire()?)
            .await
    }

    #[tokio::test]
    async fn reconnect_move_and_stop() {
        tokio::time::timeout(Duration::from_secs(3), async {
            let (actors, logs) = setup();
            let mut stream = open(&logs).await.unwrap();
            assert_eq!(logs.acquire().unwrap_err().code(), Code::ResourceExhausted);
            for expected in ["one false", "one true"] {
                assert_eq!(stream.next().await.unwrap().unwrap().line, expected);
            }
            actors
                .0
                .lock()
                .unwrap()
                .status
                .as_mut()
                .unwrap()
                .worker_assignment
                .as_mut()
                .unwrap()
                .worker_pod = "two".into();
            assert_eq!(stream.next().await.unwrap().unwrap().line, "two false");
            actors.0.lock().unwrap().status.as_mut().unwrap().state = ActorState::Suspended as i32;
            assert!(stream.next().await.is_none());
            assert_eq!(
                open(&logs).await.unwrap_err().code(),
                Code::FailedPrecondition
            );
        })
        .await
        .unwrap();
    }
    #[tokio::test]
    async fn replacement_aborts_and_denied_namespace_fails_closed() {
        let (actors, logs) = setup();
        let mut stream = open(&logs).await.unwrap();
        stream.next().await.unwrap().unwrap();
        actors.0.lock().unwrap().metadata.as_mut().unwrap().uid = "b".into();
        let error = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let Err(e) = stream.next().await.unwrap() {
                    break e;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(error.code(), Code::Aborted);
        actors
            .0
            .lock()
            .unwrap()
            .status
            .as_mut()
            .unwrap()
            .worker_assignment
            .as_mut()
            .unwrap()
            .worker_namespace = "restricted".into();
        let mut denied = open(&logs).await.unwrap();
        assert_eq!(
            denied.next().await.unwrap().unwrap_err().code(),
            Code::FailedPrecondition
        );
    }
    #[tokio::test]
    async fn disconnect_releases_slot() {
        let (_, logs) = setup();
        drop(open(&logs).await.unwrap());
        let _slot = tokio::time::timeout(Duration::from_secs(2), logs.slots.acquire())
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn grpc_checks_store_before_streaming_and_never_resumes() {
        use rax_api::v1alpha1::{ObjectMeta, StreamTaskLogsRequest, Task, ax_client::AxClient};
        use rax_store::{MemoryStore, TaskStore};
        let (actors, logs) = setup();
        let store = Arc::new(MemoryStore::new());
        let service = crate::AxService::new(store.clone(), Default::default())
            .with_task_logs(Arc::into_inner(logs).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server =
            tokio::spawn(
                async move { axum::serve(listener, crate::router(service)).await.unwrap() },
            );
        let mut client = AxClient::connect(format!("http://{addr}")).await.unwrap();
        let request = StreamTaskLogsRequest {
            name: "task".into(),
            atespace: String::new(),
        };
        assert_eq!(
            client
                .stream_task_logs(request.clone())
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        store
            .save_task(&mut Task {
                metadata: Some(ObjectMeta {
                    name: "task".into(),
                    atespace: "default".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        let mut stream = client
            .stream_task_logs(request.clone())
            .await
            .unwrap()
            .into_inner();
        let first = stream.message().await.unwrap().unwrap();
        assert_eq!(first.line, "one false");
        assert_eq!(first.container, "task");
        assert!(first.timestamp.is_some());
        actors.0.lock().unwrap().status.as_mut().unwrap().state = ActorState::Suspended as i32;
        tokio::time::timeout(Duration::from_secs(3), async {
            while stream.message().await.unwrap().is_some() {}
        })
        .await
        .unwrap();
        assert_eq!(
            client.stream_task_logs(request).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        server.abort();
    }
}
