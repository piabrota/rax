//! The lifecycle of a task container: start the metadata and guest server,
//! set up the workspace, then run and supervise the task's command.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::{Duration, SystemTime};

use rax_api::EGRESS_TRUST_BUNDLE_PATH;
use rax_api::v1alpha1::{McpConfig, Task, TaskSpec, Workspace};
use sha2::{Digest, Sha256};
use tokio::{
    net::TcpListener,
    process::{Child, Command},
};

use crate::metadata::{Server, ServerOptions};
use crate::workspace::{DEFAULT_AX_DIR, setup_workspace_with_env};

/// Where the probe and guest server listens by default: the port Agent
/// Substrate probes for readiness.
pub const DEFAULT_PORT: u16 = 80;
/// The loopback port for the metadata endpoints by default.
pub const DEFAULT_METADATA_PORT: u16 = 8099;

/// How long a running command gets to exit after SIGTERM on shutdown before
/// it is killed.
const STOP_GRACE_PERIOD: Duration = Duration::from_secs(10);
const TASK_UID: u32 = 1000;
const TASK_GID: u32 = 1000;

/// The variables through which common tools find their CA certificates.
pub const CA_BUNDLE_ENV: [&str; 5] = [
    "SSL_CERT_FILE",
    "CURL_CA_BUNDLE",
    "REQUESTS_CA_BUNDLE",
    "NODE_EXTRA_CA_CERTS",
    "GIT_SSL_CAINFO",
];

/// Names the workspace directory: the binding's path, or the default. Setup
/// and `ssh` sessions get it too.
pub const WORKSPACE_ENV: &str = "AX_WORKSPACE";

/// The launcher contract: a task without `spec.commands` hands its goal,
/// config and MCP servers to the image's launcher as files and its session
/// identifier as an environment variable.
pub const GOAL_FILE_ENV: &str = "AX_GOAL_FILE";
pub const CONFIG_FILE_ENV: &str = "AX_CONFIG_FILE";
pub const MCP_CONFIG_FILE_ENV: &str = "AX_MCP_CONFIG_FILE";
pub const SESSION_ID_ENV: &str = "AX_SESSION_ID";
pub const OUTPUT_FILE_ENV: &str = "AX_OUTPUT_FILE";

/// Where the runner looks for the image's launcher.
pub const DEFAULT_LAUNCHER_PATH: &str = "/usr/local/bin/ax-launcher";
/// The launcher path images built before the rename still use.
const DEPRECATED_LAUNCHER_PATH: &str = "/usr/local/bin/ax-harness";
/// Where the launcher's files are written. It is rewritten on every start.
pub const DEFAULT_RUN_DIR: &str = "/run/ax";
/// Records successful task completion in the durable workspace.
const TASK_DONE_FILE: &str = "task-done";

/// The name under which git starts this program to ask for the credentials
/// of an HTTPS remote. The program answers with a placeholder, which is
/// swapped for the real credentials outside the sandbox. git asks only after
/// a server demands credentials, so public repositories are unaffected.
pub const GIT_ASKPASS: &str = "git-askpass";
/// What the program answers when started as [`GIT_ASKPASS`].
pub const GIT_ASKPASS_PLACEHOLDER: &str = "ax-placeholder";

/// When the program was started as [`GIT_ASKPASS`], prints the placeholder
/// credential and exits. git reads the answer from standard output, so
/// `main` calls this before it can print or fail.
pub fn answer_git_askpass() {
    let argv0 = std::env::args_os().next().unwrap_or_default();
    if Path::new(&argv0).file_name() == Some(GIT_ASKPASS.as_ref()) {
        println!("{GIT_ASKPASS_PLACEHOLDER}");
        std::process::exit(0);
    }
}

/// Links `dir/git-askpass` to the running program and returns the link, or
/// `None` when it cannot be made.
pub fn link_git_askpass(dir: &Path) -> Option<PathBuf> {
    let link = dir.join(GIT_ASKPASS);
    let made = std::env::current_exe().and_then(|exe| {
        std::fs::create_dir_all(dir)?;
        let _ = std::fs::remove_file(&link);
        std::os::unix::fs::symlink(exe, &link)
    });
    match made {
        Ok(()) => Some(link),
        Err(e) => {
            tracing::warn!(path = %link.display(), error = %e, "failed to link git-askpass");
            None
        }
    }
}

/// The variables the runner gives every task, except those the task's
/// `spec.env` sets.
pub fn default_env(
    spec: &TaskSpec,
    ca_bundle: &Path,
    askpass: Option<&Path>,
) -> Vec<(String, String)> {
    let mut env = vec![("GIT_TERMINAL_PROMPT".to_owned(), "0".to_owned())];
    if let Some(a) = askpass {
        env.push(("GIT_ASKPASS".into(), a.to_string_lossy().into_owned()));
    }
    if ca_bundle.exists() {
        let bundle = ca_bundle.to_string_lossy().into_owned();
        env.extend(CA_BUNDLE_ENV.map(|n| (n.to_owned(), bundle.clone())));
    }
    env.retain(|(n, _)| !spec.env.iter().any(|e| &e.name == n));
    env
}

/// How the task command finished.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandExit {
    pub pid: i32,
    /// The exit status, or -1 when the command was killed by a signal.
    pub exit_code: i32,
    /// `None` when the command exited with status zero.
    pub error: Option<String>,
}

/// Rewrites a task before it runs, whether pushed or configured.
pub type PrepareTask = Box<dyn Fn(Task, Option<Workspace>) -> Result<Task, String> + Send + Sync>;

/// Controls one [`run`].
#[derive(Default)]
pub struct Config {
    /// Where the probe and guest server listens. Zero means [`DEFAULT_PORT`].
    pub port: u16,
    /// The loopback port for the metadata endpoints the command reads through
    /// `AX_METADATA_URL`. Zero means [`DEFAULT_METADATA_PORT`].
    pub metadata_port: u16,
    /// The task to run. `None` runs no command, with default settings.
    pub task: Option<Task>,
    /// The workspace the task binds. `None` sets up an empty directory.
    pub workspace: Option<Workspace>,
    /// Where AX keeps its state and logs. `None` means [`DEFAULT_AX_DIR`].
    pub ax_dir: Option<PathBuf>,
    /// A file of CA certificates to trust for outbound TLS.
    pub ca_bundle: Option<PathBuf>,
    /// Where the goal, config and MCP files are written. `None`
    /// means [`DEFAULT_RUN_DIR`].
    pub run_dir: Option<PathBuf>,
    /// The image's launcher. `None` means [`DEFAULT_LAUNCHER_PATH`].
    pub launcher_path: Option<PathBuf>,
    /// Ignore `task` and `workspace` and wait for the server to push them.
    pub await_push: bool,
    /// Root of a workspace-only setup push. Defaults to the workspace mount.
    pub setup_workspace_path: Option<PathBuf>,
    /// Rewrites the task before it runs, whether pushed or configured.
    pub prepare_task: Option<PrepareTask>,
    /// Overrides whether a pushed task runs as UID and GID 1000 when the
    /// runner runs as root.
    pub drop_privileges: Option<bool>,
    /// Called once the task command has exited.
    pub on_command_exit: Option<Box<dyn FnOnce(CommandExit) + Send + Sync>>,
}

/// Runs the task-runner lifecycle until `shutdown` completes.
pub async fn run(cfg: Config, shutdown: impl Future<Output = ()>) -> Result<(), String> {
    run_inner(cfg, None, shutdown).await
}

/// Runs on two listeners the caller has already bound, for embedding.
pub async fn run_on_listeners(
    cfg: Config,
    probe: TcpListener,
    metadata: TcpListener,
    shutdown: impl Future<Output = ()>,
) -> Result<(), String> {
    run_inner(cfg, Some((probe, metadata)), shutdown).await
}

async fn run_inner(
    mut cfg: Config,
    listeners: Option<(TcpListener, TcpListener)>,
    shutdown: impl Future<Output = ()>,
) -> Result<(), String> {
    let port = if cfg.port == 0 {
        DEFAULT_PORT
    } else {
        cfg.port
    };
    let metadata_port = if cfg.metadata_port == 0 {
        DEFAULT_METADATA_PORT
    } else {
        cfg.metadata_port
    };
    let ax_dir = cfg
        .ax_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from(DEFAULT_AX_DIR));
    let ca_bundle = cfg
        .ca_bundle
        .clone()
        .unwrap_or_else(|| PathBuf::from(EGRESS_TRUST_BUNDLE_PATH));
    let askpass = link_git_askpass(&ax_dir);
    if cfg.await_push {
        return run_pushed(cfg, port, metadata_port, ca_bundle, listeners, shutdown).await;
    }

    let mut task = cfg.task.clone();
    if let (Some(prepare), Some(t)) = (&cfg.prepare_task, task.as_ref()) {
        task = Some(prepare(t.clone(), cfg.workspace.clone())?);
    }
    let ws_path = task
        .as_ref()
        .map(task_workspace_path)
        .unwrap_or(rax_api::DEFAULT_WORKSPACE_PATH);
    let ws_name = task
        .as_ref()
        .and_then(|t| t.spec.as_ref())
        .and_then(|s| s.workspace.as_ref())
        .map(|w| w.name.clone())
        .unwrap_or_default();
    tracing::info!(port, workspace = %ws_name, ws_path, "initializing AX task runner");

    let spec = task
        .as_ref()
        .and_then(|t| t.spec.clone())
        .unwrap_or_default();
    let task_env = task_environment(&spec, &ca_bundle, askpass.as_deref(), ws_path);
    let setup_env = task_environment(
        &TaskSpec::default(),
        &ca_bundle,
        askpass.as_deref(),
        ws_path,
    );
    let guest_env: HashMap<String, String> = task_env.iter().cloned().collect();
    let server = start_server(
        listeners,
        port,
        task.clone(),
        cfg.workspace.clone(),
        ServerOptions {
            workspace_path: Some(ws_path.to_owned()),
            log_dir: None,
            metadata_port,
            guest_env,
            accept_pushes: false,
        },
    )
    .await
    .map_err(|e| format!("starting metadata server: {e}"))?;
    let metadata_url = server.metadata_url();

    let workspace = cfg.workspace.clone();
    let default_task = Task::default();
    let result = supervise(
        &server,
        &mut cfg,
        task.as_ref().unwrap_or(&default_task),
        workspace.as_ref(),
        ws_path,
        &ws_name,
        &metadata_url,
        &task_env,
        &setup_env,
        false,
        shutdown,
    )
    .await;
    tracing::info!("shutting down metadata server");
    server.stop().await;
    result
}

async fn start_server(
    listeners: Option<(TcpListener, TcpListener)>,
    port: u16,
    task: Option<Task>,
    workspace: Option<Workspace>,
    options: ServerOptions,
) -> std::io::Result<Server> {
    match listeners {
        Some((probe, metadata)) => Server::start_on(probe, metadata, task, workspace, options),
        None => Server::start(port, task, workspace, options).await,
    }
}

/// Serves the probe port until the server pushes a task. A pushed workspace
/// is set up first, so a snapshot of the actor holds the prepared workspace.
async fn run_pushed(
    mut cfg: Config,
    port: u16,
    metadata_port: u16,
    ca_bundle: PathBuf,
    listeners: Option<(TcpListener, TcpListener)>,
    shutdown: impl Future<Output = ()>,
) -> Result<(), String> {
    tracing::info!(
        port,
        "initializing AX task runner; waiting for work from ax-server"
    );
    let server = start_server(
        listeners,
        port,
        None,
        None,
        ServerOptions {
            workspace_path: Some(rax_api::DEFAULT_WORKSPACE_PATH.into()),
            log_dir: None,
            metadata_port,
            guest_env: HashMap::new(),
            accept_pushes: true,
        },
    )
    .await
    .map_err(|e| format!("starting metadata server: {e}"))?;
    let mut pushes = server
        .pushes()
        .ok_or_else(|| "the push receiver was already taken".to_owned())?;
    let drop = cfg.drop_privileges.unwrap_or(true) && unsafe { libc::geteuid() } == 0;
    let ax_dir = cfg
        .ax_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from(DEFAULT_AX_DIR));
    let askpass = link_git_askpass(&ax_dir);
    let mut shutdown = std::pin::pin!(shutdown);
    let result = loop {
        let push = tokio::select! {
            _ = &mut shutdown => break Ok(()),
            push = pushes.recv() => match push {
                Some(p) => p,
                None => break Ok(()),
            },
        };
        let Some(task) = push.task else {
            let ws = push.workspace.clone();
            tracing::info!(
                workspace = ws
                    .as_ref()
                    .and_then(|w| w.metadata.as_ref())
                    .map_or("", |m| m.name.as_str()),
                "setting up pushed workspace"
            );
            let setup_path = cfg
                .setup_workspace_path
                .as_deref()
                .unwrap_or_else(|| Path::new(rax_api::DEFAULT_WORKSPACE_PATH));
            let setup_path = setup_path
                .to_str()
                .ok_or("setup workspace path is not UTF-8")?;
            let setup_env = task_environment(
                &TaskSpec::default(),
                &ca_bundle,
                askpass.as_deref(),
                setup_path,
            );
            match setup_workspace_with_env(ws.as_ref(), setup_path, &ax_dir, &setup_env).await {
                Ok(setup) => {
                    if drop {
                        handoff_workspace(setup_path, setup.is_maiden_run);
                    }
                    server.set_workspace_check_ready(true);
                    server.finish_setup_push(Ok(()));
                }
                Err(e) => {
                    tracing::error!(error = %e, "workspace setup failed");
                    server.set_setup_failed(&e.to_string());
                    server.finish_setup_push(Err(e.to_string()));
                }
            }
            continue;
        };
        tracing::info!(
            task = task.metadata.as_ref().map_or("", |m| m.name.as_str()),
            "running pushed task"
        );
        let task = match &cfg.prepare_task {
            Some(prepare) => match prepare(task, push.workspace.clone()) {
                Ok(t) => t,
                Err(e) => {
                    let error = format!("preparing task: {e}");
                    server.set_setup_failed(&error);
                    server.finish_task_push(Err(error));
                    let _ = tokio::time::timeout(Duration::from_secs(300), &mut shutdown).await;
                    break Ok(());
                }
            },
            None => task,
        };
        let goal = task
            .spec
            .as_ref()
            .and_then(|s| s.goal.as_ref())
            .map(|g| g.text.clone())
            .unwrap_or_default();
        let ws_path = task_workspace_path(&task);
        let spec = task.spec.clone().unwrap_or_default();
        let task_env = task_environment(&spec, &ca_bundle, askpass.as_deref(), ws_path);
        let setup_env = task_environment(
            &TaskSpec::default(),
            &ca_bundle,
            askpass.as_deref(),
            ws_path,
        );
        server.set_guest_env(&task_env);
        server.update_assignment(Some(task.clone()), push.workspace.clone(), goal);
        let metadata_url = server.metadata_url();
        let pushed_ws = push.workspace.clone();
        let out = supervise(
            &server,
            &mut cfg,
            &task,
            pushed_ws.as_ref(),
            ws_path,
            &task
                .spec
                .as_ref()
                .and_then(|s| s.workspace.as_ref())
                .map(|w| w.name.clone())
                .unwrap_or_default(),
            &metadata_url,
            &task_env,
            &setup_env,
            drop,
            &mut shutdown,
        )
        .await;
        if let Err(e) = out {
            tracing::error!(error = %e, "task failed to start");
            server.set_setup_failed(&e);
            server.finish_task_push(Err(e));
            // Keep the failed sandbox up until the runner is stopped.
            let _ = (&mut shutdown).await;
        }
        break Ok(());
    };
    tracing::info!("shutting down metadata server");
    server.stop().await;
    result
}

fn task_environment(
    spec: &TaskSpec,
    ca_bundle: &Path,
    askpass: Option<&Path>,
    ws_path: &str,
) -> Vec<(String, String)> {
    let mut env = default_env(spec, ca_bundle, askpass);
    env.extend(spec.env.iter().map(|e| (e.name.clone(), e.value.clone())));
    env.push((WORKSPACE_ENV.into(), ws_path.to_owned()));
    env
}

/// The files written for a task's launcher, and the digest of their input.
struct LauncherFiles {
    env: Vec<(String, String)>,
    digest: String,
}

/// Writes the task's goal, config and the Workspace's MCP servers under
/// `run_dir`, and makes the output file's directory. The session identifier
/// is passed directly in the launcher's environment.
fn write_launcher_files(
    run_dir: Option<&Path>,
    ws_path: &str,
    task: &Task,
    ws: Option<&Workspace>,
) -> Result<LauncherFiles, String> {
    let spec = task.spec.as_ref().cloned().unwrap_or_default();
    let config = match spec.config.as_ref() {
        Some(c) => serde_json::to_value(c).map_err(|e| format!("encoding spec.config: {e}"))?,
        None => serde_json::json!({}),
    };
    let mcp = serde_json::json!({
        "mcpServers": mcp_servers(
            ws.and_then(|w| w.spec.as_ref()).and_then(|s| s.mcp.as_ref())
        ),
    });
    let files = [
        (
            GOAL_FILE_ENV,
            "goal.md",
            spec.goal
                .as_ref()
                .map(|g| g.text.clone())
                .unwrap_or_default(),
        ),
        (CONFIG_FILE_ENV, "config.json", config.to_string()),
        (MCP_CONFIG_FILE_ENV, "mcp.json", mcp.to_string()),
    ];
    let dir = ensure_run_dir(run_dir)?;
    let mut out = LauncherFiles {
        env: Vec::new(),
        digest: String::new(),
    };
    let mut h = Sha256::new();
    for (env, name, data) in files {
        let p = dir.join(name);
        std::fs::write(&p, &data).map_err(|e| format!("writing {}: {e}", p.display()))?;
        let _ = std::fs::set_permissions(&p, std::os::unix::fs::PermissionsExt::from_mode(0o644));
        out.env
            .push((env.to_owned(), p.to_string_lossy().into_owned()));
        h.update(format!("{name}={}:{data};", data.len()).as_bytes());
    }
    let (atespace, name, uid) = task.metadata.as_ref().map_or(("", "", ""), |meta| {
        (
            meta.atespace.as_str(),
            meta.name.as_str(),
            meta.uid.as_str(),
        )
    });
    h.update(
        format!(
            "task={}:{atespace}/{}:{name}/{}:{uid};",
            atespace.len(),
            name.len(),
            uid.len()
        )
        .as_bytes(),
    );
    out.env
        .push((SESSION_ID_ENV.into(), spec.session_id.clone()));
    h.update(format!("session-id={}:{};", spec.session_id.len(), spec.session_id).as_bytes());
    h.update(format!("commands={};", spec.commands.len()).as_bytes());
    for command in &spec.commands {
        h.update(format!("cmd={}:{command};", command.len()).as_bytes());
    }
    let output = Path::new(ws_path).join(".ax").join("output");
    ensure_marker_dir(ws_path).map_err(|e| format!("creating workspace .ax directory: {e}"))?;
    out.env.push((
        OUTPUT_FILE_ENV.to_owned(),
        output.to_string_lossy().into_owned(),
    ));
    out.digest = hex::encode(h.finalize());
    Ok(out)
}

fn ensure_run_dir(run_dir: Option<&Path>) -> Result<PathBuf, String> {
    if let Some(dir) = run_dir {
        std::fs::create_dir_all(dir).map_err(|e| format!("creating {}: {e}", dir.display()))?;
        return Ok(dir.to_owned());
    }
    let default = Path::new(DEFAULT_RUN_DIR);
    if std::fs::create_dir_all(default).is_ok() {
        return Ok(default.to_owned());
    }
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    let fallback = std::env::temp_dir().join(format!("rax-run-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&fallback).map_err(|e| format!("creating temp run dir: {e}"))?;
    Ok(fallback)
}

/// Converts a workspace's MCP servers, static and from registries, into the
/// common `mcpServers` object.
fn mcp_servers(mcp: Option<&McpConfig>) -> BTreeMap<String, serde_json::Value> {
    let mut all = Vec::new();
    if let Some(mcp) = mcp {
        all.extend(mcp.servers.iter().cloned());
        for registry in &mcp.registries {
            all.extend(registry.servers.iter().cloned());
        }
    }
    let mut servers = BTreeMap::new();
    for s in all {
        if s.name.is_empty() || servers.contains_key(&s.name) {
            tracing::warn!(
                name = s.name,
                "skipping MCP server with a missing or duplicate name"
            );
            continue;
        }
        if !s.endpoint.is_empty() {
            servers.insert(
                s.name.clone(),
                serde_json::json!({"type": "http", "url": s.endpoint}),
            );
        } else if !s.command.is_empty() {
            servers.insert(
                s.name.clone(),
                serde_json::json!({"type": "stdio", "command": s.command, "args": s.args}),
            );
        } else {
            tracing::warn!(
                name = s.name,
                "skipping MCP server with neither an endpoint nor a command"
            );
        }
    }
    servers
}

/// The launcher command for a task without `spec.commands`, or `None` when
/// nothing should run.
fn launcher_command(launcher: &Path, task: &Task) -> Option<Vec<String>> {
    if task
        .spec
        .as_ref()
        .and_then(|s| s.goal.as_ref())
        .is_none_or(|g| g.text.is_empty())
    {
        tracing::info!("no task command or goal; serving metadata until stopped");
        return None;
    }
    let mut launcher = launcher.to_owned();
    if !launcher.is_file() && launcher == Path::new(DEFAULT_LAUNCHER_PATH) {
        let deprecated = Path::new(DEPRECATED_LAUNCHER_PATH);
        if deprecated.is_file() {
            tracing::warn!(
                launcher = %deprecated.display(),
                "the image's launcher is at a deprecated path; move it"
            );
            launcher = deprecated.to_owned();
        }
    }
    if !launcher.is_file() {
        tracing::info!(launcher = %launcher.display(), "no task command and no launcher in the image; serving metadata until stopped");
        return None;
    }
    Some(vec![launcher.to_string_lossy().into_owned()])
}

const DIRECTORY_FLAGS: rustix::fs::OFlags = rustix::fs::OFlags::RDONLY
    .union(rustix::fs::OFlags::DIRECTORY)
    .union(rustix::fs::OFlags::NOFOLLOW)
    .union(rustix::fs::OFlags::CLOEXEC);

fn handoff_workspace(ws_path: &str, maiden: bool) {
    use rustix::fs::{Mode, open};
    let result = open(ws_path, DIRECTORY_FLAGS, Mode::empty())
        .and_then(|dir| handoff_if_needed(&dir, maiden, TASK_UID, TASK_GID, handoff_tree));
    if let Err(error) = result {
        tracing::warn!(path = ws_path, %error, "failed to hand workspace ownership to the task user");
    }
}

fn handoff_if_needed(
    dir: &std::os::fd::OwnedFd,
    maiden: bool,
    uid: u32,
    gid: u32,
    walk: impl FnOnce(&std::os::fd::OwnedFd) -> rustix::io::Result<()>,
) -> rustix::io::Result<()> {
    let stat = rustix::fs::fstat(dir)?;
    let owned = stat.st_uid == uid && stat.st_gid == gid;
    if owned && !maiden {
        return Ok(());
    }
    // Mark an already-owned root incomplete until the bottom-up walk
    // succeeds. A failed walk will then be retried on resume.
    if owned {
        rustix::fs::fchown(
            dir,
            Some(rustix::process::geteuid()),
            Some(rustix::process::getegid()),
        )?;
    }
    walk(dir)
}

fn handoff_tree(dir: &std::os::fd::OwnedFd) -> rustix::io::Result<()> {
    use rustix::fs::{AtFlags, Dir, FileType, Mode, chownat, fchown, openat};
    use rustix::process::{Gid, Uid};
    let uid = Some(Uid::from_raw(TASK_UID));
    let gid = Some(Gid::from_raw(TASK_GID));
    // Resolve every child against an open directory and leave symlink targets
    // untouched, even if a guest changes an entry during the walk.
    for entry in Dir::read_from(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if matches!(name.to_bytes(), b"." | b"..") || entry.file_type() == FileType::Symlink {
            continue;
        }
        match openat(dir, name, DIRECTORY_FLAGS, Mode::empty()) {
            Ok(child) => handoff_tree(&child)?,
            Err(rustix::io::Errno::NOTDIR | rustix::io::Errno::LOOP) => {
                chownat(dir, name, uid, gid, AtFlags::SYMLINK_NOFOLLOW)?;
            }
            Err(error) => return Err(error),
        }
    }
    fchown(dir, uid, gid)
}

fn marker_dir(ws_path: &str) -> rustix::io::Result<std::os::fd::OwnedFd> {
    use rustix::fs::{Mode, open, openat};
    let workspace = open(ws_path, DIRECTORY_FLAGS, Mode::empty())?;
    openat(&workspace, ".ax", DIRECTORY_FLAGS, Mode::empty())
}

fn ensure_marker_dir(ws_path: &str) -> std::io::Result<()> {
    use rustix::fs::{Mode, mkdirat, open, openat};
    let workspace = open(ws_path, DIRECTORY_FLAGS, Mode::empty())?;
    if matches!(
        openat(&workspace, ".ax", DIRECTORY_FLAGS, Mode::empty()),
        Err(rustix::io::Errno::NOENT)
    ) {
        as_dir_owner(&workspace, || {
            match mkdirat(&workspace, ".ax", Mode::from_raw_mode(0o755)) {
                Ok(()) | Err(rustix::io::Errno::EXIST) => Ok(()),
                Err(error) => Err(error.into()),
            }
        })?;
    }
    openat(&workspace, ".ax", DIRECTORY_FLAGS, Mode::empty())?;
    Ok(())
}

fn as_dir_owner(
    dir: &std::os::fd::OwnedFd,
    write: impl FnOnce() -> std::io::Result<()>,
) -> std::io::Result<()> {
    use rustix::fs::{fchown, fstat};
    use rustix::process::{Uid, geteuid};
    let owner = Uid::from_raw(fstat(dir)?.st_uid);
    let current = geteuid();
    // The runner may retain CAP_CHOWN without CAP_DAC_OVERRIDE after setup.
    let restore = current.is_root() && owner != current && fchown(dir, Some(current), None).is_ok();
    let result = write();
    if restore {
        fchown(dir, Some(owner), None)?;
    }
    result
}

fn task_done(ws_path: &str, digest: &str) -> bool {
    use rustix::fs::{Mode, OFlags, openat};
    use std::io::Read;
    let Ok(dir) = marker_dir(ws_path) else {
        return false;
    };
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let Ok(fd) = openat(&dir, TASK_DONE_FILE, flags, Mode::empty()) else {
        return false;
    };
    let mut value = Vec::new();
    std::fs::File::from(fd)
        .take(65)
        .read_to_end(&mut value)
        .is_ok()
        && value == digest.as_bytes()
}

fn write_done_marker(ws_path: &str, digest: &str) -> std::io::Result<()> {
    use rustix::fs::{AtFlags, Mode, OFlags, openat, unlinkat};
    use std::io::Write;
    let dir = marker_dir(ws_path)?;
    as_dir_owner(&dir, || {
        match unlinkat(&dir, TASK_DONE_FILE, AtFlags::empty()) {
            Ok(()) | Err(rustix::io::Errno::NOENT) => {}
            Err(error) => return Err(error.into()),
        }
        let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC;
        let file = openat(&dir, TASK_DONE_FILE, flags, Mode::from_raw_mode(0o644))?;
        std::fs::File::from(file).write_all(digest.as_bytes())
    })
}

fn task_workspace_path(task: &Task) -> &str {
    task.spec
        .as_ref()
        .map(|s| s.workspace_path())
        .unwrap_or(rax_api::DEFAULT_WORKSPACE_PATH)
}

#[allow(clippy::too_many_arguments)]
async fn supervise(
    server: &Server,
    cfg: &mut Config,
    task: &Task,
    workspace: Option<&Workspace>,
    ws_path: &str,
    ws_name: &str,
    metadata_url: &str,
    task_env: &[(String, String)],
    setup_env: &[(String, String)],
    drop: bool,
    shutdown: impl Future<Output = ()>,
) -> Result<(), String> {
    let default_spec = TaskSpec::default();
    let spec = task.spec.as_ref().unwrap_or(&default_spec);
    let ax_dir = cfg
        .ax_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from(DEFAULT_AX_DIR));
    let setup = setup_workspace_with_env(workspace, ws_path, &ax_dir, setup_env)
        .await
        .map_err(|e| format!("setting up workspace {ws_name:?}: {e}"))?;
    if drop {
        handoff_workspace(ws_path, setup.is_maiden_run);
    }
    server.set_workspace_ready(true);
    tracing::info!(path = ws_path, "workspace maiden run setup marked ready");

    let on_exit = cfg.on_command_exit.take();
    let mut command = spec.commands.clone();
    let launched = command.is_empty();
    let files = write_launcher_files(cfg.run_dir.as_deref(), ws_path, task, workspace);
    let mut file_env = Vec::new();
    match files {
        Err(e) if launched && !spec.goal.as_ref().is_none_or(|g| g.text.is_empty()) => {
            return Err(format!("writing the launcher's files: {e}"));
        }
        Err(e) => {
            tracing::warn!(error = %e, "failed to write the launcher contract files; the command runs without them")
        }
        Ok(files) => {
            if task_done(ws_path, &files.digest) {
                std::mem::drop(on_exit);
                tracing::info!("task already completed for this task and input");
                server.set_workspace_check_ready(true);
                server.finish_task_push(Ok(()));
                shutdown.await;
                return Ok(());
            }
            if launched {
                let launcher = cfg
                    .launcher_path
                    .clone()
                    .unwrap_or_else(|| PathBuf::from(DEFAULT_LAUNCHER_PATH));
                command = launcher_command(&launcher, task).unwrap_or_default();
                if !command.is_empty() {
                    file_env = files.env.clone();
                }
            } else {
                file_env = files.env.clone();
            }
            if command.is_empty() {
                server.set_workspace_check_ready(true);
                server.finish_task_push(Ok(()));
                shutdown.await;
                return Ok(());
            }
            return run_command(
                server,
                &command,
                ws_path,
                metadata_url,
                task_env,
                &file_env,
                drop,
                Some(files.digest),
                on_exit,
                shutdown,
            )
            .await
            .map(|_| ());
        }
    }
    if command.is_empty() {
        server.set_workspace_check_ready(true);
        server.finish_task_push(Ok(()));
        shutdown.await;
        return Ok(());
    }
    run_command(
        server,
        &command,
        ws_path,
        metadata_url,
        task_env,
        &file_env,
        drop,
        None,
        on_exit,
        shutdown,
    )
    .await
    .map(|_| ())
}

#[allow(clippy::too_many_arguments)]
async fn run_command(
    server: &Server,
    command: &[String],
    ws_path: &str,
    metadata_url: &str,
    task_env: &[(String, String)],
    file_env: &[(String, String)],
    drop: bool,
    completion_digest: Option<String>,
    on_exit: Option<Box<dyn FnOnce(CommandExit) + Send + Sync>>,
    shutdown: impl Future<Output = ()>,
) -> Result<ExitStatus, String> {
    let (program, args) = command
        .split_first()
        .ok_or_else(|| "empty command".to_owned())?;
    let mut cmd = Command::new(program);
    cmd.args(args)
        .current_dir(ws_path)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("AX_METADATA_URL", metadata_url)
        .envs(task_env.iter().cloned())
        .envs(file_env.iter().cloned())
        // Its own group, so shutdown signals the command and everything it
        // started.
        .process_group(0);
    if drop {
        use rustix::fs::fchown;
        use rustix::process::{Gid, Uid};
        // The launcher contract can create .ax after workspace setup.
        if let Ok(dir) = marker_dir(ws_path)
            && let Err(error) = fchown(
                &dir,
                Some(Uid::from_raw(TASK_UID)),
                Some(Gid::from_raw(TASK_GID)),
            )
        {
            tracing::warn!(path = ws_path, %error, "failed to hand .ax ownership to the task user");
        }
        cmd.uid(TASK_UID).gid(TASK_GID);
    }
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("starting task command {command:?}: {e}"))?;
    let pid = child.id().map_or(0, |p| p as i32);
    tracing::info!(pid, ?command, "started task command");
    server.set_workspace_check_ready(true);
    server.finish_task_push(Ok(()));

    let mut shutdown = std::pin::pin!(shutdown);
    let mut on_exit = on_exit;
    let status;
    tokio::select! {
        result = child.wait() => {
            status = result.map_err(|e| e.to_string())?;
            if status.success()
                && let Some(digest) = completion_digest
                && let Err(error) = write_done_marker(ws_path, &digest)
            {
                tracing::warn!(path = ws_path, %error, "failed to record task completion");
            }
            report_exit(pid, Ok(status), on_exit.take());
            shutdown.await;
        }
        _ = &mut shutdown => {
            let out = stop_command(&mut child, pid).await.map_err(|e| e.to_string())?;
            report_exit(pid, Ok(out), on_exit.take());
            status = out;
        }
    }
    Ok(status)
}

/// Sends SIGTERM to the command's group, then SIGKILL if it is still running
/// after the grace period.
async fn stop_command(child: &mut Child, pid: i32) -> std::io::Result<ExitStatus> {
    tracing::info!(pid, "stopping task command");
    // SAFETY: kill has no memory-safety preconditions.
    unsafe { libc::kill(-pid, libc::SIGTERM) };
    match tokio::time::timeout(STOP_GRACE_PERIOD, child.wait()).await {
        Ok(status) => status,
        Err(_) => {
            tracing::warn!(pid, grace_period = ?STOP_GRACE_PERIOD, "task command did not exit within grace period; killing");
            // SAFETY: as above.
            unsafe { libc::kill(-pid, libc::SIGKILL) };
            child.wait().await
        }
    }
}

fn report_exit(
    pid: i32,
    status: std::io::Result<ExitStatus>,
    on_exit: Option<Box<dyn FnOnce(CommandExit) + Send + Sync>>,
) {
    let exit = match status {
        Ok(s) => CommandExit {
            pid,
            exit_code: s.code().unwrap_or(-1),
            error: (!s.success()).then(|| match s.signal() {
                Some(sig) => format!("signal: {}", signal_name(sig)),
                None => format!("exit status {}", s.code().unwrap_or(-1)),
            }),
        },
        Err(e) => CommandExit {
            pid,
            exit_code: -1,
            error: Some(e.to_string()),
        },
    };
    match &exit.error {
        Some(e) => {
            tracing::error!(pid, exit_code = exit.exit_code, error = %e, "task command exited with error")
        }
        None => tracing::info!(pid, "task command completed successfully"),
    }
    if let Some(f) = on_exit {
        f(exit);
    }
}

fn signal_name(sig: i32) -> String {
    match sig {
        libc::SIGTERM => "terminated".into(),
        libc::SIGKILL => "killed".into(),
        libc::SIGINT => "interrupt".into(),
        other => format!("signal {other}"),
    }
}

#[cfg(test)]
mod ownership_tests {
    use super::*;
    use rustix::fs::{Mode, fstat, open};

    #[test]
    fn handoff_skips_only_owned_resumes() {
        let tmp = tempfile::tempdir().unwrap();
        let root = open(tmp.path(), DIRECTORY_FLAGS, Mode::empty()).unwrap();
        let stat = fstat(&root).unwrap();
        let (uid, gid) = (stat.st_uid, stat.st_gid);
        for (maiden, user, group, should_walk) in [
            (false, uid, gid, false),
            (true, uid, gid, true),
            (false, uid ^ 1, gid, true),
            (false, uid, gid ^ 1, true),
        ] {
            let mut walked = false;
            handoff_if_needed(&root, maiden, user, group, |_| {
                walked = true;
                Ok(())
            })
            .unwrap();
            assert_eq!(walked, should_walk);
        }
    }
}
