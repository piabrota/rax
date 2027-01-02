//! Follow a shared worker log, exposing only output labelled for the target actor.

use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, Utc};
use reqwest::{Client, StatusCode, Url};
use serde_json::value::{RawValue, to_raw_value};
use tokio::sync::mpsc;

const SERVICE_ACCOUNT: &str = "/var/run/secrets/kubernetes.io/serviceaccount";
const MAX_LINE: usize = 1 << 20;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Target {
    pub atespace: String,
    pub actor: String,
    pub actor_uid: String,
    pub worker_namespace: String,
    pub worker_pod: String,
    pub worker_pod_uid: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    pub timestamp: DateTime<Utc>,
    pub container: String,
    pub line: String,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, thiserror::Error)]
pub enum LogError {
    #[error("access to worker logs is not granted")]
    NotPermitted,
    #[error("worker not found")]
    WorkerGone,
    #[error("worker log stream unavailable")]
    Other,
}

#[async_trait]
pub trait LogSource: Send + Sync {
    /// Drop the future to disconnect. The cursor includes complete lines from
    /// other actors, so a quiet actor can resume on a busy worker.
    async fn follow(
        &self,
        target: &Target,
        after: Option<DateTime<Utc>>,
        sender: mpsc::Sender<Record>,
        position: &mut Option<DateTime<Utc>>,
        dropped: &mut i64,
    ) -> Result<(), LogError>;
}

#[derive(Clone, Debug)]
pub struct PodLogs {
    url: Url,
    client: Client,
    token_file: PathBuf,
    namespaces: Vec<String>,
}

impl PodLogs {
    pub fn in_cluster(namespaces: Vec<String>) -> io::Result<Option<Self>> {
        let Ok(host) = std::env::var("KUBERNETES_SERVICE_HOST") else {
            return Ok(None);
        };
        if host.is_empty() {
            return Ok(None);
        }
        let host = if host.contains(':') {
            format!("[{host}]")
        } else {
            host
        };
        let port = std::env::var("KUBERNETES_SERVICE_PORT_HTTPS")
            .ok()
            .filter(|p| !p.is_empty())
            .unwrap_or_else(|| "443".into());
        let url = Url::parse(&format!("https://{host}:{port}")).map_err(io::Error::other)?;
        let dir = PathBuf::from(SERVICE_ACCOUNT);
        let roots = reqwest::Certificate::from_pem_bundle(&std::fs::read(dir.join("ca.crt"))?)
            .map_err(io::Error::other)?;
        if roots.is_empty() {
            return Err(io::Error::other("empty Kubernetes CA bundle"));
        }
        // A quiet worker may send no response headers until its first line.
        let mut builder = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .tls_built_in_root_certs(false)
            .connect_timeout(Duration::from_secs(30))
            .http2_keep_alive_interval(Duration::from_secs(30))
            .http2_keep_alive_timeout(Duration::from_secs(15));
        for root in roots {
            builder = builder.add_root_certificate(root);
        }
        Ok(Some(Self {
            url,
            client: builder.build().map_err(io::Error::other)?,
            token_file: dir.join("token"),
            namespaces,
        }))
    }

    fn endpoint(&self, target: &Target, after: Option<DateTime<Utc>>) -> Result<Url, LogError> {
        let ns = &target.worker_namespace;
        let pod = &target.worker_pod;
        if target.actor_uid.is_empty()
            || [ns, pod]
                .iter()
                .any(|s| matches!(s.as_str(), "" | "." | ".."))
        {
            return Err(LogError::Other);
        }
        if !self.namespaces.is_empty() && !self.namespaces.contains(ns) {
            return Err(LogError::NotPermitted);
        }
        let mut url = self.url.clone();
        url.path_segments_mut()
            .map_err(|_| LogError::Other)?
            .extend(["api", "v1", "namespaces", ns, "pods", pod, "log"]);
        url.query_pairs_mut()
            .append_pair("container", "worker")
            .append_pair("follow", "true")
            .append_pair("timestamps", "true");
        match after {
            Some(at) => url
                .query_pairs_mut()
                .append_pair("sinceTime", &at.to_rfc3339_opts(SecondsFormat::Secs, true)),
            None => url.query_pairs_mut().append_pair("sinceSeconds", "1"),
        };
        Ok(url)
    }
}

#[async_trait]
impl LogSource for PodLogs {
    async fn follow(
        &self,
        target: &Target,
        after: Option<DateTime<Utc>>,
        sender: mpsc::Sender<Record>,
        position: &mut Option<DateTime<Utc>>,
        dropped: &mut i64,
    ) -> Result<(), LogError> {
        *position = after;
        let url = self.endpoint(target, after)?;
        // Projected service-account tokens rotate during the server's lifetime.
        let token = std::fs::read_to_string(&self.token_file).map_err(|_| LogError::Other)?;
        let mut response = self
            .client
            .get(url)
            .bearer_auth(token.trim())
            .send()
            .await
            .map_err(|_| LogError::Other)?;
        match response.status() {
            StatusCode::OK => (),
            StatusCode::FORBIDDEN => return Err(LogError::NotPermitted),
            StatusCode::NOT_FOUND => return Err(LogError::WorkerGone),
            _ => return Err(LogError::Other),
        }
        let mut decoder = Decoder::new(&target.actor_uid, after);
        while let Some(chunk) = response.chunk().await.map_err(|_| LogError::Other)? {
            for part in chunk.split_inclusive(|b| *b == b'\n') {
                if let Some(record) = decoder.push(part, position, dropped)
                    && sender.send(record).await.is_err()
                {
                    return Ok(());
                }
            }
        }
        // A live follow has no normal EOF. Count a closed connection toward
        // the retry budget until output arrives or the worker changes.
        Err(LogError::Other)
    }
}

struct Decoder<'a> {
    uid: &'a str,
    needle: String,
    replay: Option<DateTime<Utc>>,
    line: Vec<u8>,
    oversized: bool,
}

impl<'a> Decoder<'a> {
    fn new(uid: &'a str, replay: Option<DateTime<Utc>>) -> Self {
        Self {
            uid,
            needle: serde_json::to_string(uid).expect("string"),
            replay,
            line: Vec::new(),
            oversized: false,
        }
    }

    // Retain only the prefix of an oversized line. A disconnect in the
    // middle of any line leaves the cursor before that line.
    fn push(
        &mut self,
        part: &[u8],
        position: &mut Option<DateTime<Utc>>,
        dropped: &mut i64,
    ) -> Option<Record> {
        let keep = part.len().min(MAX_LINE - self.line.len());
        self.oversized |= keep < part.len();
        if self.line.len() + keep > self.line.capacity() && self.line.capacity() > MAX_LINE / 2 {
            self.line.reserve_exact(MAX_LINE - self.line.len());
        }
        self.line.extend_from_slice(&part[..keep]);
        if !part.ends_with(b"\n") {
            return None;
        }
        let record = self.decode(position, dropped);
        self.line.clear();
        self.oversized = false;
        record
    }

    fn decode(
        &mut self,
        position: &mut Option<DateTime<Utc>>,
        dropped: &mut i64,
    ) -> Option<Record> {
        let space = self.line.iter().take(40).position(|b| *b == b' ')?;
        let timestamp =
            DateTime::parse_from_rfc3339(std::str::from_utf8(&self.line[..space]).ok()?)
                .ok()?
                .to_utc();
        if self.replay.is_some_and(|after| timestamp <= after) {
            return None;
        }
        self.replay = None;
        *position = Some(timestamp);
        if self.oversized {
            *dropped += 1;
            return None;
        }
        let text = String::from_utf8_lossy(&self.line[space + 1..]);
        if !text.contains(&self.needle) {
            return None;
        }
        let (container, line) = parse_record(&text, self.uid)?;
        Some(Record {
            timestamp,
            container,
            line,
        })
    }
}

// Only worker labels establish identity. Both spellings must agree, even
// when a workload's message itself contains a matching UID.
fn parse_record(text: &str, uid: &str) -> Option<(String, String)> {
    type Fields = BTreeMap<String, Box<RawValue>>;
    let mut record: Fields = serde_json::from_str(text).ok()?;
    let mut found = false;
    let mut container = None;
    let mut workload = Fields::new();
    for key in ["labels", "logging.googleapis.com/labels"] {
        let Some(group) = record.remove(key) else {
            continue;
        };
        for (name, value) in serde_json::from_str::<Fields>(group.get()).ok()? {
            match name.as_str() {
                "ate.actor.uid" => {
                    if uid.is_empty() || serde_json::from_str::<String>(value.get()).ok()? != uid {
                        return None;
                    }
                    found = true;
                }
                "ate.actor.container.name" => {
                    let got = serde_json::from_str::<String>(value.get()).ok()?;
                    if container.as_ref().is_some_and(|old| old != &got) {
                        return None;
                    }
                    container = Some(got);
                }
                _ if name.starts_with("ate.") => (),
                _ => {
                    workload.entry(name).or_insert(value);
                }
            }
        }
    }
    let container = container?;
    if !found || container.is_empty() || container == "_sandbox" {
        return None;
    }
    record.retain(|key, _| !key.starts_with("ate.") && key != "log.iostream");
    if !workload.is_empty() {
        record.insert("labels".into(), to_raw_value(&workload).ok()?);
    }
    if record
        .keys()
        .all(|k| matches!(k.as_str(), "message" | "time"))
        && let Some(message) = record.get("message")
        && let Ok(line) = serde_json::from_str::<String>(message.get())
    {
        return Some((container, line));
    }
    Some((container, serde_json::to_string(&record).ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    const LABELS: &str = r#"{"ate.actor.uid":"mine","ate.actor.container.name":"main"}"#;
    const TIME: &str = "2026-01-01T10:00:00.000000001Z";

    #[test]
    fn normalize_text_and_structured_logs() {
        for group in ["labels", "logging.googleapis.com/labels"] {
            let text = format!(
                r#"{{"{group}":{LABELS},"time":"workload","log.iostream":"stderr","message":"hello"}} "#
            );
            assert_eq!(
                parse_record(&text, "mine"),
                Some(("main".into(), "hello".into()))
            );
        }
        let text = format!(
            r#"{{"labels":{LABELS},"logging.googleapis.com/labels":{{"x":"<ok>","ate.actor.name":"hidden"}},"ate.log.partial":true,"message":"hello","n":1.50}}"#
        );
        assert_eq!(
            parse_record(&text, "mine").unwrap().1,
            r#"{"labels":{"x":"<ok>"},"message":"hello","n":1.50}"#
        );
    }

    #[test]
    fn reject_ambiguous_identity_and_worker_diagnostics() {
        for conflicting in [
            r#"{"ate.actor.uid":"other"}"#,
            r#"{"ate.actor.container.name":"other"}"#,
            "42",
        ] {
            let text =
                format!(r#"{{"labels":{LABELS},"logging.googleapis.com/labels":{conflicting}}}"#);
            assert_eq!(parse_record(&text, "mine"), None);
        }
        for labels in [
            r#"{"ate.actor.uid":"mine"}"#,
            r#"{"ate.actor.uid":"mine","ate.actor.container.name":"_sandbox"}"#,
            r#"{"ate.actor.uid":"foreign","ate.actor.container.name":"main"}"#,
        ] {
            let text = format!(r#"{{"labels":{labels},"message":"mine","ate.actor.uid":"mine"}}"#);
            assert_eq!(parse_record(&text, "mine"), None);
        }
    }

    #[test]
    fn skip_replay_and_oversized_lines_then_resume_on_complete_foreign_line() {
        let mut position = Some(TIME.parse().unwrap());
        let mut dropped = 0;
        let mut decoder = Decoder::new("mine", position);
        let payload = format!(r#"{{"labels":{LABELS},"message":"hello"}}"#);
        let replay = format!("{TIME} {payload}\n");
        assert!(
            decoder
                .push(replay.as_bytes(), &mut position, &mut dropped)
                .is_none()
        );
        let mut long = format!("{TIME} ").into_bytes();
        long.resize(MAX_LINE + 50, b' ');
        decoder.push(&long, &mut position, &mut dropped);
        assert_eq!(decoder.line.len(), MAX_LINE);
        decoder.push(b"\n", &mut position, &mut dropped);
        assert_eq!(dropped, 0);
        let next = "2026-01-01T10:00:00.000000002Z";
        decoder.push(next.as_bytes(), &mut position, &mut dropped);
        decoder.push(b" ", &mut position, &mut dropped);
        decoder.push(&long, &mut position, &mut dropped);
        decoder.push(b"\n", &mut position, &mut dropped);
        assert_eq!(dropped, 1);
        decoder.push(format!("{next} ").as_bytes(), &mut position, &mut dropped);
        let record = decoder
            .push(
                format!("{payload}\r\n").as_bytes(),
                &mut position,
                &mut dropped,
            )
            .unwrap();
        assert_eq!(record.line, "hello");
        assert_eq!(record.timestamp, next.parse::<DateTime<Utc>>().unwrap());
        decoder.push(
            b"2026-01-01T10:00:01Z foreign\n",
            &mut position,
            &mut dropped,
        );
        decoder.push(
            b"2026-01-01T10:00:02Z truncated",
            &mut position,
            &mut dropped,
        );
        assert_eq!(position, Some("2026-01-01T10:00:01Z".parse().unwrap()));
    }

    #[tokio::test]
    async fn live_request_checks_scope_and_reloads_bearer_token() {
        use axum::{Router, http::HeaderMap, routing::get};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new().route(
            "/api/v1/namespaces/pool/pods/pod/log",
            get(|headers: HeaderMap| async move {
                match headers["authorization"].to_str().unwrap() {
                    "Bearer old" => (StatusCode::FORBIDDEN, String::new()),
                    "Bearer gone" => (StatusCode::NOT_FOUND, String::new()),
                    "Bearer new" => (
                        StatusCode::OK,
                        format!("{TIME} {{\"labels\":{LABELS},\"message\":\"hello\"}}\n"),
                    ),
                    _ => (StatusCode::INTERNAL_SERVER_ERROR, String::new()),
                }
            }),
        );
        let handle = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let logs = PodLogs {
            url: format!("http://{addr}").parse().unwrap(),
            client: Client::builder().no_proxy().build().unwrap(),
            token_file: std::env::temp_dir()
                .join(format!("rax-test-log-{}", rand::random::<u64>())),
            namespaces: vec!["pool".into()],
        };
        let mut target = Target {
            actor_uid: "mine".into(),
            worker_namespace: "other".into(),
            worker_pod: "pod".into(),
            ..Default::default()
        };
        assert_eq!(logs.endpoint(&target, None), Err(LogError::NotPermitted));
        target.worker_namespace = "pool".into();
        assert_eq!(
            logs.endpoint(&target, None).unwrap().query(),
            Some("container=worker&follow=true&timestamps=true&sinceSeconds=1")
        );
        let resume = logs.endpoint(&target, Some(TIME.parse().unwrap())).unwrap();
        assert_eq!(
            resume.query_pairs().last().unwrap(),
            ("sinceTime".into(), "2026-01-01T10:00:00Z".into())
        );
        let (tx, mut rx) = mpsc::channel(1);
        for (token, result) in [
            ("old", Err(LogError::NotPermitted)),
            ("gone", Err(LogError::WorkerGone)),
            ("new", Err(LogError::Other)),
        ] {
            std::fs::write(&logs.token_file, format!("{token}\n")).unwrap();
            assert_eq!(
                logs.follow(&target, None, tx.clone(), &mut None, &mut 0)
                    .await,
                result
            );
        }
        assert_eq!(rx.try_recv().unwrap().line, "hello");
        std::fs::remove_file(logs.token_file).unwrap();
        handle.abort();
    }
}
