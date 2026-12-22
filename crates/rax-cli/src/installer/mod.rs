//! Kubernetes installation and local Kind lifecycle.
mod access;
mod images;
mod local;
mod substrate;
mod tools;

use std::io::Write;
use std::process::{Command, Stdio};

use serde_json::{Value, json};

use crate::{Error, args::GlobalArgs, tunnel};

const INSTALL_HELP: &str = "Usage: rax install [flags]\n\nInstall or upgrade RAX on an existing Kubernetes cluster with Agent Substrate.\n\nFlags:\n  --context <context>\n  -n, --namespace <namespace>\n  --server-image <image>\n  --runner-volume-image <image>\n  --uniharness-image <image>";
const UNINSTALL_HELP: &str = "Usage: rax uninstall [flags]\n\nRemove RAX workloads and revoke Substrate access. PostgreSQL data and its password are preserved.\n\nFlags:\n  --context <context>\n  -n, --namespace <namespace>";
const LOCAL_HELP: &str = "Usage: rax local <start|stop|status|delete> [flags]\n\nManage a local Kind cluster with RAX and Agent Substrate.\n\nFlags:\n  --name <name> (default: ax-local)\n  --workers <count> (default: 1)\n  --node-image <image>\n  --server-image <image>\n  --runner-volume-image <image>\n  --uniharness-image <image>\n  -n, --namespace <namespace>\n  -o, --output json (status only)";

pub(super) fn run(opts: &GlobalArgs) -> Result<(), Error> {
    let help = match opts.cmd.as_str() {
        "install" => INSTALL_HELP,
        "uninstall" => UNINSTALL_HELP,
        "local" => LOCAL_HELP,
        _ => unreachable!(),
    };
    if opts.args.iter().any(|arg| arg == "-h" || arg == "--help")
        || (opts.cmd == "local" && opts.args.first().is_none_or(|arg| arg == "help"))
    {
        println!("{help}");
        return Ok(());
    }
    let ns = opts.namespace.as_str();
    if !valid_label(ns) {
        return Err(format!("invalid Kubernetes namespace {ns:?}"));
    }
    if opts.cmd == "local" {
        return local::run(ns, &opts.args);
    }
    if opts.cmd == "uninstall" && !opts.args.is_empty() {
        return Err(format!("unexpected argument {:?}", opts.args[0]));
    }
    let flags = Flags::parse(&opts.args, false)?;
    let images = (opts.cmd == "install")
        .then(|| images::resolve(&flags))
        .transpose()?;
    let context = tunnel::current_context(&opts.kube_context)
        .or_else(|_| capture(tools::kubectl()?.args(["config", "current-context"]), None))?;
    let kube = Kube { context };
    if opts.cmd == "uninstall" {
        uninstall(&kube, ns)
    } else {
        install(&kube, ns, &images.unwrap())
    }
}

fn valid_label(label: &str) -> bool {
    let alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    (1..=63).contains(&label.len())
        && label.as_bytes().first().is_some_and(|&b| alnum(b))
        && label.as_bytes().last().is_some_and(|&b| alnum(b))
        && label.bytes().all(|b| alnum(b) || b == b'-')
}

struct Flags {
    server_image: String,
    runner_image: String,
    uniharness_image: String,
    name: String,
    workers: u32,
    node_image: String,
    output: String,
}

impl Flags {
    fn parse(args: &[String], local: bool) -> Result<Self, Error> {
        let mut flags = Self {
            server_image: String::new(),
            runner_image: String::new(),
            uniharness_image: String::new(),
            name: "ax-local".into(),
            workers: 1,
            node_image: std::env::var("AX_NODE_IMAGE").unwrap_or_default(),
            output: String::new(),
        };
        let mut args = args.iter();
        while let Some(arg) = args.next() {
            let (key, inline) = arg
                .split_once('=')
                .map_or((arg.as_str(), None), |(k, v)| (k, Some(v)));
            let value = inline
                .or_else(|| args.next().map(String::as_str))
                .ok_or_else(|| format!("expected a value for {key:?}"))?;
            match key {
                "--server-image" => flags.server_image = value.into(),
                "--runner-volume-image" => flags.runner_image = value.into(),
                "--uniharness-image" => flags.uniharness_image = value.into(),
                "--name" if local => flags.name = value.into(),
                "--workers" if local => {
                    flags.workers = value
                        .parse::<i32>()
                        .map_err(|_| "--workers requires an integer count".to_owned())?
                        .max(1) as u32;
                }
                "--node-image" if local => flags.node_image = value.into(),
                "-o" | "--output" if local => flags.output = value.into(),
                _ => return Err(format!("unexpected argument {key:?}")),
            }
        }
        Ok(flags)
    }
}

fn capture(cmd: &mut Command, input: Option<&str>) -> Result<String, Error> {
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    cmd.stdin(if input.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    });
    let program = cmd.get_program().to_string_lossy().into_owned();
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("starting {program}: {e}"))?;
    // A child may fail before reading stdin. Keep its diagnostic in that case.
    let (out, written) = std::thread::scope(|scope| {
        let writer = input.map(|input| {
            let mut stdin = child.stdin.take().unwrap();
            scope.spawn(move || stdin.write_all(input.as_bytes()))
        });
        (
            child.wait_with_output(),
            writer.map(|writer| writer.join().unwrap()),
        )
    });
    let out = out.map_err(|e| format!("waiting for {program}: {e}"))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(format!(
            "{program} failed ({}): {}",
            out.status,
            stderr.trim()
        ));
    }
    if let Some(Err(err)) = written {
        return Err(format!("writing to {program}: {err}"));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().into())
}

struct Kube {
    context: String,
}

impl Kube {
    fn run(&self, args: &[&str], input: Option<&str>) -> Result<String, Error> {
        let mut cmd = tools::kubectl()?;
        if !self.context.is_empty() {
            cmd.args(["--context", &self.context]);
        }
        capture(cmd.args(args), input)
    }

    fn apply(&self, manifest: &str) -> Result<(), Error> {
        self.run(&["apply", "-f", "-"], Some(manifest)).map(|_| ())
    }

    fn get(&self, ns: &str, kind: &str, name: &str) -> Result<Option<Value>, Error> {
        let out = self.run(
            &[
                "-n",
                ns,
                "get",
                kind,
                name,
                "-o",
                "json",
                "--ignore-not-found",
            ],
            None,
        )?;
        if out.is_empty() {
            return Ok(None);
        }
        serde_json::from_str(&out).map_err(|e| format!("reading {kind}/{name}: {e}"))
    }

    fn rollout(&self, ns: &str, target: &str) -> Result<(), Error> {
        println!("==> Waiting for {ns}/{target}...");
        self.run(
            &["-n", ns, "rollout", "status", target, "--timeout=180s"],
            None,
        )
        .map(|_| ())
        .map_err(|e| format!("waiting for {ns}/{target}: {e}"))
    }
}

fn start_postgres(kube: &Kube, ns: &str) -> Result<(), Error> {
    if kube.get(ns, "secret", "ax-postgres")?.is_none() {
        let password: String = rand::random::<[u8; 24]>()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let secret = json!({
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": "ax-postgres", "namespace": ns},
            "type": "Opaque",
            "stringData": {"password": password},
        });
        if let Err(e) = kube.run(&["create", "-f", "-"], Some(&secret.to_string()))
            && !e.contains("(AlreadyExists)")
        {
            return Err(format!("creating secret/ax-postgres: {e}"));
        }
    }
    kube.apply(&include_str!("postgres.yaml").replace("ax-system", ns))
}

fn install(kube: &Kube, ns: &str, images: &images::Images) -> Result<(), Error> {
    access::reconcile(kube, ns, true)?;
    println!("==> Deploying ax-postgres in namespace {ns:?}...");
    start_postgres(kube, ns)?;
    kube.rollout(ns, "statefulset/ax-postgres")?;

    println!("==> Deploying ax-server ({})...", images.server);
    let manifest = include_str!("server.yaml")
        .replace("ax-system", ns)
        .replace("${AX_SERVER_IMAGE}", &images.server)
        .replace("${AX_RUNNER_VOLUME_IMAGE}", &images.runner)
        .replace("${AX_UNIHARNESS_IMAGE}", &images.uniharness);
    kube.apply(&manifest)?;
    kube.rollout(ns, "deployment/ax-server")?;
    stop_tunnel(&kube.context, Some(ns));
    println!("==> RAX is ready in namespace {ns:?}.");
    Ok(())
}

fn uninstall(kube: &Kube, ns: &str) -> Result<(), Error> {
    stop_tunnel(&kube.context, Some(ns));
    println!("==> Removing RAX workloads in namespace {ns:?} (preserving PostgreSQL data)...");
    if let Some(db) = kube.get(ns, "statefulset", "ax-postgres")?
        && db
            .pointer("/spec/persistentVolumeClaimRetentionPolicy/whenDeleted")
            .and_then(Value::as_str)
            == Some("Delete")
    {
        let patch = json!({
            "metadata": {"resourceVersion": db["metadata"]["resourceVersion"]},
            "spec": {"persistentVolumeClaimRetentionPolicy": {"whenDeleted": "Retain"}},
        });
        kube.run(
            &[
                "-n",
                ns,
                "patch",
                "statefulset",
                "ax-postgres",
                "--type=merge",
                "-p",
                &patch.to_string(),
            ],
            None,
        )?;
    }
    kube.run(
        &[
            "-n",
            ns,
            "delete",
            "deployment/ax-server",
            "service/ax-server",
            "configmap/ax-otel-config",
            "networkpolicy/ax-server",
            "serviceaccount/ax-server",
            "statefulset/ax-postgres",
            "service/ax-postgres",
            "networkpolicy/ax-postgres",
            "--ignore-not-found",
        ],
        None,
    )?;
    access::reconcile(kube, ns, false)?;
    println!("==> Uninstalled RAX from namespace {ns:?}.");
    Ok(())
}

fn stop_tunnel(context: &str, ns: Option<&str>) {
    if let Ok(info) = tunnel::get_tunnel(context)
        && ns.is_none_or(|ns| {
            info.namespace == ns || (info.namespace.is_empty() && ns == "ax-system")
        })
    {
        tunnel::stop_tunnel(&info);
    }
}
