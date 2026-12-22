//! Ports of AX's runner and metadata server tests, plus `ax ssh`-style
//! execs through the guest client against a running runner.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rax_api::v1alpha1::{
    EnvVar, ObjectMeta, Profile, Task, TaskSpec, Workspace, WorkspaceRef, WorkspaceSetup,
    WorkspaceSpec,
};
use rax_guest::{Client, ExecOptions};
use rax_task_runner::metadata::{Server, ServerOptions};
use rax_task_runner::runner::{self, CommandExit, Config};
use rax_task_runner::workspace::{INITIALIZED_MARKER_FILENAME, workspace_marker_path};
use tokio::sync::{mpsc, oneshot};

fn http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    request_body: &str,
) -> std::io::Result<(u16, String)> {
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
    s.set_read_timeout(Some(Duration::from_secs(5)))?;
    write!(
        s,
        "{method} {path} HTTP/1.0\r\nHost: test\r\nContent-Length: {}\r\n\r\n{request_body}",
        request_body.len()
    )?;
    let mut raw = String::new();
    s.read_to_string(&mut raw)?;
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let code = head
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    Ok((code, body.to_owned()))
}

async fn get_async(addr: SocketAddr, path: &'static str) -> std::io::Result<(u16, String)> {
    tokio::task::spawn_blocking(move || http(addr, "GET", path, ""))
        .await
        .unwrap()
}

fn free_port() -> u16 {
    // The runner binds after this function returns. Pick distinct ports below
    // Linux's default ephemeral range so HTTP clients don't take one first.
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let start = (std::process::id() % 20_000) * 3343;
    for _ in 0..20_000 {
        let port = 10_000 + ((start + NEXT.fetch_add(1, Ordering::Relaxed)) % 20_000) as u16;
        if TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
    panic!("no free ports for the runner tests");
}

fn local(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port))
}

fn task(name: &str, ws_path: &Path) -> Task {
    Task {
        metadata: Some(ObjectMeta {
            name: name.into(),
            atespace: "default".into(),
            ..Default::default()
        }),
        spec: Some(TaskSpec {
            workspace: Some(WorkspaceRef {
                name: "ws".into(),
                path: ws_path.display().to_string(),
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Runs the runner in the background with its state in a temp dir, free
/// ports, and the command's exit captured.
struct Harness {
    _dir: tempfile::TempDir,
    ax_dir: PathBuf,
    ws_path: PathBuf,
    port: u16,
    metadata_port: u16,
    task: Task,
    workspace: Option<Workspace>,
    ca_bundle: Option<PathBuf>,
    stop: Option<oneshot::Sender<()>>,
    finished: Option<tokio::task::JoinHandle<Result<(), String>>>,
    exited: Option<mpsc::Receiver<CommandExit>>,
}

impl Harness {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let ws_path = dir.path().join("workspace");
        Self {
            ax_dir: dir.path().join("ax"),
            task: task("lib-task", &ws_path),
            ws_path,
            _dir: dir,
            port: free_port(),
            metadata_port: free_port(),
            workspace: None,
            ca_bundle: None,
            stop: None,
            finished: None,
            exited: None,
        }
    }

    fn spec(&mut self) -> &mut TaskSpec {
        self.task.spec.as_mut().unwrap()
    }

    async fn start(&mut self) {
        // A restarted runner uses fresh listeners while retaining its workspace.
        self.port = free_port();
        self.metadata_port = free_port();
        let (exit_tx, exit_rx) = mpsc::channel(1);
        let (stop_tx, stop_rx) = oneshot::channel();
        let cfg = Config {
            port: self.port,
            metadata_port: self.metadata_port,
            task: Some(self.task.clone()),
            workspace: self.workspace.clone(),
            ax_dir: Some(self.ax_dir.clone()),
            run_dir: Some(self._dir.path().join("run")),
            ca_bundle: self.ca_bundle.clone(),
            on_command_exit: Some(Box::new(move |e| {
                let _ = exit_tx.try_send(e);
            })),
            ..Default::default()
        };
        self.finished = Some(tokio::spawn(runner::run(cfg, async {
            let _ = stop_rx.await;
        })));
        self.stop = Some(stop_tx);
        self.exited = Some(exit_rx);
        self.wait_healthy().await;
    }

    async fn wait_healthy(&self) {
        for _ in 0..250 {
            if get_async(local(self.port), "/healthz").await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("runner never became reachable");
    }

    async fn wait_exit(&mut self) -> CommandExit {
        tokio::time::timeout(
            Duration::from_secs(10),
            self.exited.as_mut().unwrap().recv(),
        )
        .await
        .expect("command did not exit in time")
        .unwrap()
    }

    async fn stop(&mut self) {
        let _ = self.stop.take().unwrap().send(());
        tokio::time::timeout(Duration::from_secs(15), self.finished.take().unwrap())
            .await
            .expect("run did not return in time")
            .unwrap()
            .unwrap();
    }

    fn is_running(&self) -> bool {
        !self.finished.as_ref().unwrap().is_finished()
    }
}

#[tokio::test]
async fn starts_command_with_injected_env() {
    let mut h = Harness::new();
    let out = h.ws_path.with_file_name("out.txt");
    h.spec().env = vec![EnvVar {
        name: "DEMO_ENV".into(),
        value: "from-task".into(),
    }];
    h.spec().commands = vec![
        "sh".into(),
        "-c".into(),
        format!(
            "echo \"$DEMO_ENV $AX_METADATA_URL $(pwd)\" > {}",
            out.display()
        ),
    ];
    h.start().await;
    let exit = h.wait_exit().await;
    assert_eq!((exit.exit_code, exit.error), (0, None));
    let content = std::fs::read_to_string(&out).unwrap();
    let fields: Vec<_> = content.split_whitespace().collect();
    assert_eq!(fields[0], "from-task");
    assert_eq!(fields[1], format!("http://127.0.0.1:{}", h.metadata_port));
    assert_eq!(
        std::fs::canonicalize(fields[2]).unwrap(),
        std::fs::canonicalize(&h.ws_path).unwrap()
    );
    h.stop().await;
}

#[tokio::test]
async fn reports_exit_code_and_keeps_serving() {
    let mut h = Harness::new();
    h.spec().commands = vec!["sh".into(), "-c".into(), "exit 3".into()];
    h.start().await;
    let exit = h.wait_exit().await;
    assert_eq!(exit.exit_code, 3);
    assert!(exit.error.is_some());
    // The command is gone but the runner and its server are not.
    assert_eq!(get_async(local(h.port), "/healthz").await.unwrap().0, 200);
    assert!(h.is_running());
    h.stop().await;
}

#[tokio::test]
async fn pushes_wait_for_setup_and_replay_the_result() {
    let h = Harness::new();
    let mut task = h.task.clone();
    task.spec.as_mut().unwrap().commands = vec!["true".into()];
    let workspace = Workspace {
        metadata: Some(ObjectMeta {
            name: "ws".into(),
            ..Default::default()
        }),
        spec: Some(WorkspaceSpec {
            setup: Some(WorkspaceSetup {
                commands: vec!["while [ ! -f continue-setup ]; do sleep 0.01; done".into()],
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let manifest = format!(
        "{}---\n{}",
        rax_api::to_yaml(&task).unwrap(),
        rax_api::to_yaml(&workspace).unwrap()
    );
    let (stop, stopped) = oneshot::channel();
    let run = tokio::spawn(runner::run(
        Config {
            port: h.port,
            metadata_port: h.metadata_port,
            ax_dir: Some(h.ax_dir.clone()),
            run_dir: Some(h._dir.path().join("run")),
            await_push: true,
            drop_privileges: Some(false),
            ..Default::default()
        },
        async {
            let _ = stopped.await;
        },
    ));
    h.wait_healthy().await;
    let addr = local(h.port);
    let first_manifest = manifest.clone();
    let first = tokio::task::spawn_blocking(move || {
        http(addr, "POST", rax_api::RUNNER_TASK_PATH, &first_manifest)
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while !h.ws_path.is_dir() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!first.is_finished());
    std::fs::write(h.ws_path.join("continue-setup"), "").unwrap();
    assert_eq!(first.await.unwrap().unwrap().0, 200);
    let second = tokio::task::spawn_blocking(move || {
        http(addr, "POST", rax_api::RUNNER_TASK_PATH, &manifest)
    });
    assert_eq!(second.await.unwrap().unwrap().0, 200);
    stop.send(()).unwrap();
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn workspace_setup_push_decodes_the_workspace_and_reports_completion() {
    let h = Harness::new();
    let ca_bundle = h.ax_dir.join("ca.pem");
    std::fs::create_dir_all(&h.ax_dir).unwrap();
    std::fs::write(&ca_bundle, "fixture CA bundle").unwrap();
    let workspace = Workspace {
        metadata: Some(ObjectMeta {
            name: "ws".into(),
            ..Default::default()
        }),
        spec: Some(WorkspaceSpec {
            setup: Some(WorkspaceSetup {
                commands: vec![
                    "printf '%s\\n' \"$CURL_CA_BUNDLE\" \"$GIT_ASKPASS\" \"$AX_WORKSPACE\" > setup-complete".into(),
                ],
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let manifest = rax_api::to_yaml(&workspace).unwrap();
    let (stop, stopped) = oneshot::channel();
    let run = tokio::spawn(runner::run(
        Config {
            port: h.port,
            metadata_port: h.metadata_port,
            ax_dir: Some(h.ax_dir.clone()),
            ca_bundle: Some(ca_bundle.clone()),
            await_push: true,
            setup_workspace_path: Some(h.ws_path.clone()),
            ..Default::default()
        },
        async {
            let _ = stopped.await;
        },
    ));
    h.wait_healthy().await;
    let addr = local(h.port);
    let request = tokio::task::spawn_blocking(move || {
        http(addr, "POST", rax_api::RUNNER_SETUP_PATH, &manifest)
    });
    let (code, body) = request.await.unwrap().unwrap();
    assert_eq!(code, 200, "{body}");
    let report = std::fs::read_to_string(h.ws_path.join("setup-complete")).unwrap();
    assert_eq!(
        report.lines().collect::<Vec<_>>(),
        [
            ca_bundle.to_str().unwrap(),
            h.ax_dir.join("git-askpass").to_str().unwrap(),
            h.ws_path.to_str().unwrap(),
        ]
    );
    stop.send(()).unwrap();
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn completed_commands_are_skipped_until_the_task_identity_changes() {
    let mut h = Harness::new();
    h.spec().commands = vec!["sh".into(), "-c".into(), "echo run >> attempts".into()];
    h.start().await;
    h.wait_exit().await;
    h.stop().await;
    assert!(h.ws_path.join(".ax/task-done").is_file());

    h.start().await;
    assert!(
        tokio::time::timeout(Duration::from_secs(5), h.exited.as_mut().unwrap().recv())
            .await
            .unwrap()
            .is_none()
    );
    h.stop().await;
    assert_eq!(
        std::fs::read_to_string(h.ws_path.join("attempts")).unwrap(),
        "run\n"
    );

    h.task.metadata.as_mut().unwrap().uid = "forked-task".into();
    h.start().await;
    h.wait_exit().await;
    h.stop().await;
    assert_eq!(
        std::fs::read_to_string(h.ws_path.join("attempts")).unwrap(),
        "run\nrun\n"
    );
}

#[tokio::test]
async fn failed_commands_are_retried() {
    let mut h = Harness::new();
    h.spec().commands = vec![
        "sh".into(),
        "-c".into(),
        "echo run >> attempts; exit 1".into(),
    ];
    for _ in 0..2 {
        h.start().await;
        h.wait_exit().await;
        h.stop().await;
        assert!(!h.ws_path.join(".ax/task-done").exists());
    }
    assert_eq!(
        std::fs::read_to_string(h.ws_path.join("attempts")).unwrap(),
        "run\nrun\n"
    );
}

#[tokio::test]
async fn stops_running_command_group_on_shutdown() {
    let mut h = Harness::new();
    h.spec().commands = vec!["sh".into(), "-c".into(), "sleep 30; sleep 30".into()];
    h.start().await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if get_async(local(h.port), "/readyz?check=workspace")
                .await
                .is_ok_and(|(code, _)| code == 200)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("command did not start");
    h.stop().await;
    let exit = h.wait_exit().await;
    assert!(exit.error.is_some(), "{exit:?}");
}

#[tokio::test]
async fn without_command_waits_for_shutdown() {
    let mut h = Harness::new();
    h.start().await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(h.is_running());
    h.stop().await;
}

#[tokio::test]
async fn sets_default_env() {
    let tmp = tempfile::tempdir().unwrap();
    let bundle = tmp.path().join("trust-bundle.pem");
    std::fs::write(&bundle, "").unwrap();
    let b = bundle.display().to_string();
    for (ca_bundle, env, want) in [
        (bundle.clone(), vec![], format!("{b}|{b}|0|git-askpass")),
        (
            bundle.with_extension("missing"),
            vec![],
            // Without the bundle the runner's own variables pass through.
            format!(
                "{}|{}|0|git-askpass",
                std::env::var("SSL_CERT_FILE").unwrap_or_default(),
                std::env::var("GIT_SSL_CAINFO").unwrap_or_default()
            ),
        ),
        (
            bundle.clone(),
            vec![
                ("SSL_CERT_FILE", "/task/ca.pem"),
                ("GIT_ASKPASS", "/bin/true"),
            ],
            format!("/task/ca.pem|{b}|0|true"),
        ),
    ] {
        let mut h = Harness::new();
        // A link left by an earlier run is replaced.
        std::fs::create_dir_all(&h.ax_dir).unwrap();
        std::os::unix::fs::symlink("/stale", h.ax_dir.join(runner::GIT_ASKPASS)).unwrap();
        let out = h.ws_path.with_file_name("out.txt");
        h.ca_bundle = Some(ca_bundle);
        h.spec().env = env
            .iter()
            .map(|(n, v)| EnvVar {
                name: n.to_string(),
                value: v.to_string(),
            })
            .collect();
        h.spec().commands = vec![
            "sh".into(),
            "-c".into(),
            format!(
                "echo \"$SSL_CERT_FILE|$GIT_SSL_CAINFO|$GIT_TERMINAL_PROMPT|$(basename \"$GIT_ASKPASS\")\" > {}",
                out.display()
            ),
        ];
        h.start().await;
        assert_eq!(h.wait_exit().await.error, None);
        assert_eq!(std::fs::read_to_string(&out).unwrap().trim(), want);
        if env.is_empty() {
            let link = std::fs::read_link(h.ax_dir.join(runner::GIT_ASKPASS)).unwrap();
            assert_ne!(link, Path::new("/stale"));
        }
        h.stop().await;
    }
}

/// Started as `git-askpass`, the runner answers git with the placeholder.
#[test]
fn answers_git_askpass() {
    let tmp = tempfile::tempdir().unwrap();
    let link = tmp.path().join(runner::GIT_ASKPASS);
    std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_rax-task-runner"), &link).unwrap();
    let out = std::process::Command::new(&link)
        .arg("Password for 'https://git.example': ")
        .output()
        .unwrap();
    assert!(out.status.success());
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        format!("{}\n", runner::GIT_ASKPASS_PLACEHOLDER)
    );
}

#[tokio::test]
async fn setup_failure_aborts_before_starting_command() {
    let mut h = Harness::new();
    let ran = h.ws_path.with_file_name("command-ran");
    h.workspace = Some(Workspace {
        metadata: Some(ObjectMeta {
            name: "ws".into(),
            ..Default::default()
        }),
        spec: Some(WorkspaceSpec {
            setup: Some(WorkspaceSetup {
                commands: vec!["echo setup-boom >&2 && exit 9".into()],
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    });
    h.spec().commands = vec!["sh".into(), "-c".into(), format!("touch {}", ran.display())];
    let cfg = Config {
        port: h.port,
        metadata_port: h.metadata_port,
        task: Some(h.task.clone()),
        workspace: h.workspace.clone(),
        ax_dir: Some(h.ax_dir.clone()),
        ..Default::default()
    };
    let err = runner::run(cfg, std::future::pending()).await.unwrap_err();
    assert!(err.contains("setup-boom"), "{err}");
    assert!(!ran.exists(), "the command started although setup failed");
}

#[tokio::test]
async fn sets_up_bound_workspace() {
    let mut h = Harness::new();
    let code = h.ws_path.with_file_name("code");
    let out = h.ws_path.with_file_name("pwd.txt");
    h.spec().workspace = Some(WorkspaceRef {
        name: "code".into(),
        path: code.display().to_string(),
    });
    h.workspace = Some(Workspace {
        metadata: Some(ObjectMeta {
            name: "code".into(),
            ..Default::default()
        }),
        spec: Some(WorkspaceSpec::default()),
        ..Default::default()
    });
    h.spec().commands = vec!["sh".into(), "-c".into(), format!("pwd > {}", out.display())];
    h.start().await;
    assert_eq!(h.wait_exit().await.exit_code, 0);
    assert!(code.is_dir());
    assert!(workspace_marker_path(&code).exists());
    assert_eq!(
        workspace_marker_path(&code),
        code.join(".ax").join(INITIALIZED_MARKER_FILENAME)
    );
    assert_eq!(
        std::fs::canonicalize(std::fs::read_to_string(&out).unwrap().trim()).unwrap(),
        std::fs::canonicalize(&code).unwrap()
    );
    assert_eq!(
        get_async(local(h.port), "/readyz").await.unwrap(),
        (200, "ok\n".into())
    );
    let (status, body) = get_async(local(h.metadata_port), "/metadata/v1alpha1/ax/workspace")
        .await
        .unwrap();
    assert_eq!(status, 200);
    assert!(body.contains("name: code"), "{body}");
    h.stop().await;
}

fn sample_task(debug: bool) -> Task {
    let mut t = task("task123", Path::new("/workspace"));
    let spec = t.spec.as_mut().unwrap();
    spec.workspace = None;
    spec.profile = Some(Profile {
        image: "ghcr.io/test/img".into(),
        ..Default::default()
    });
    spec.debug = debug;
    t
}

#[tokio::test]
async fn metadata_server() {
    let ws = Workspace {
        metadata: Some(ObjectMeta {
            name: "ws-default".into(),
            atespace: "default".into(),
            ..Default::default()
        }),
        spec: Some(WorkspaceSpec::default()),
        ..Default::default()
    };
    let srv = Server::start(
        0,
        Some(sample_task(true)),
        Some(ws),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    let probe = local(srv.probe_addr().port());
    assert_eq!(
        get_async(probe, "/healthz").await.unwrap(),
        (200, "ok\n".into())
    );
    assert_eq!(get_async(probe, "/readyz").await.unwrap().0, 503);
    srv.set_workspace_ready(true);
    assert_eq!(get_async(probe, "/readyz").await.unwrap().0, 200);

    let meta: SocketAddr = srv
        .metadata_url()
        .trim_start_matches("http://")
        .parse()
        .unwrap();
    assert_eq!(meta.ip().to_string(), "127.0.0.1");
    let (status, body) = get_async(meta, "/metadata/v1alpha1/ax/task").await.unwrap();
    assert_eq!(status, 200);
    let task: Task = rax_api::from_yaml(&body).unwrap();
    assert_eq!(task.metadata.unwrap().name, "task123");
    let (_, body) = get_async(meta, "/metadata/v1alpha1/ax/workspace")
        .await
        .unwrap();
    let ws: Workspace = rax_api::from_yaml(&body).unwrap();
    assert_eq!(ws.metadata.unwrap().name, "ws-default");
    // The metadata endpoints are not on the probe port.
    assert_eq!(
        get_async(probe, "/metadata/v1alpha1/ax/task")
            .await
            .unwrap()
            .0,
        404
    );

    // Guest services share the probe port.
    let client = Client::connect(&probe.to_string(), None, None).unwrap();
    let (out, captured) = capture();
    let code = client
        .exec(ExecOptions {
            command: vec![
                "sh".into(),
                "-c".into(),
                "echo hello-from-guest; echo $AX_METADATA_URL".into(),
            ],
            cwd: String::new(),
            env: Default::default(),
            stdin: None,
            stdout: out,
            stderr: Box::new(std::io::sink()),
            signals: None,
        })
        .await
        .unwrap();
    assert_eq!(code, 0);
    assert_eq!(
        String::from_utf8(captured.lock().unwrap().clone()).unwrap(),
        format!("hello-from-guest\n{}\n", srv.metadata_url())
    );
    srv.stop().await;
}

#[tokio::test]
async fn guest_services_require_debug() {
    let srv = Server::start(0, Some(sample_task(false)), None, ServerOptions::default())
        .await
        .unwrap();
    let meta: SocketAddr = srv
        .metadata_url()
        .trim_start_matches("http://")
        .parse()
        .unwrap();
    assert_eq!(
        get_async(meta, "/metadata/v1alpha1/ax/task")
            .await
            .unwrap()
            .0,
        200
    );
    assert_eq!(
        get_async(meta, "/metadata/v1alpha1/ax/workspace")
            .await
            .unwrap()
            .0,
        404
    );
    let probe = local(srv.probe_addr().port());
    let client = Client::connect(&probe.to_string(), None, None).unwrap();
    let res = client
        .exec(ExecOptions {
            command: vec!["echo".into(), "hi".into()],
            cwd: String::new(),
            env: Default::default(),
            stdin: None,
            stdout: Box::new(std::io::sink()),
            stderr: Box::new(std::io::sink()),
            signals: None,
        })
        .await;
    assert!(res.is_err(), "{res:?}");
    srv.stop().await;
}

type Captured = Arc<Mutex<Vec<u8>>>;

struct Capture(Captured);

impl Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn capture() -> (Box<dyn Write + Send>, Captured) {
    let c = Captured::default();
    (Box::new(Capture(c.clone())), c)
}

/// Ports of AX's guest client tests: stdin, exit codes and signals, end to
/// end through the runner's server.
#[tokio::test]
async fn guest_exec() {
    let srv = Server::start(0, Some(sample_task(true)), None, ServerOptions::default())
        .await
        .unwrap();
    let client = Client::connect(&local(srv.probe_addr().port()).to_string(), None, None).unwrap();
    let opts = |command: &[&str], stdin: Option<&'static [u8]>| {
        let (out, captured) = capture();
        (
            ExecOptions {
                command: command.iter().map(|s| s.to_string()).collect(),
                cwd: String::new(),
                env: Default::default(),
                stdin: stdin.map(|s| Box::new(s) as Box<dyn tokio::io::AsyncRead + Send + Unpin>),
                stdout: out,
                stderr: Box::new(std::io::sink()),
                signals: None,
            },
            captured,
        )
    };

    // Stdin is forwarded and closed at its end.
    let (o, out) = opts(&["cat"], Some(b"piped input\n"));
    assert_eq!(client.exec(o).await.unwrap(), 0);
    assert_eq!(&*out.lock().unwrap(), b"piped input\n");

    // Without stdin the command reads an empty one.
    let (o, out) = opts(&["sh", "-c", "cat; echo done"], None);
    assert_eq!(client.exec(o).await.unwrap(), 0);
    assert_eq!(&*out.lock().unwrap(), b"done\n");

    // Exit codes come back.
    let (o, _) = opts(&["sh", "-c", "exit 17"], None);
    assert_eq!(client.exec(o).await.unwrap(), 17);

    // Signals reach the process group.
    let (mut o, out) = opts(
        &[
            "sh",
            "-c",
            "trap 'echo got-int; exit 5' INT; echo ready; while :; do sleep 0.05; done",
        ],
        None,
    );
    let (sig_tx, sig_rx) = mpsc::channel(1);
    o.signals = Some(sig_rx);
    let exec = tokio::spawn({
        let client = client.clone();
        async move { client.exec(o).await }
    });
    for _ in 0..200 {
        if out.lock().unwrap().starts_with(b"ready") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    sig_tx.send(rax_guest::proto::Signal::Int).await.unwrap();
    assert_eq!(exec.await.unwrap().unwrap(), 5);
    assert!(String::from_utf8_lossy(&out.lock().unwrap()).contains("got-int"));
    srv.stop().await;
}
