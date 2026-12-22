use std::process::Command;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::{
    Error, Flags, Kube, access, capture, images, install, start_postgres, stop_tunnel, tools,
    valid_label,
};

const NODE_IMAGE: &str =
    "kindest/node:v1.36.1@sha256:3489c7674813ba5d8b1a9977baea8a6e553784dab7b84759d1014dbd78f7ebd5";
const KIND_CONFIG: &str = r#"
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
- role: control-plane
featureGates:
  ClusterTrustBundle: true
  ClusterTrustBundleProjection: true
  PodCertificateRequest: true
runtimeConfig:
  certificates.k8s.io/v1beta1: "true"
networking:
  ipFamily: ipv4
kubeadmConfigPatches:
- |
  kind: KubeletConfiguration
  serializeImagePulls: false
  maxParallelImagePulls: 4
"#;

pub(super) fn run(ns: &str, args: &[String]) -> Result<(), Error> {
    let subcommand = args[0].as_str();
    if !matches!(subcommand, "start" | "stop" | "status" | "delete") {
        return Err(format!(
            "unknown local subcommand {subcommand:?}; expected start, stop, status, or delete"
        ));
    }
    let flags = Flags::parse(&args[1..], true)?;
    if !flags.output.is_empty() && (subcommand != "status" || flags.output != "json") {
        return Err("--output json is supported only by 'rax local status'".into());
    }
    if !valid_label(&flags.name) {
        return Err(format!("invalid Kind cluster name {:?}", flags.name));
    }

    let images = (subcommand == "start")
        .then(|| images::resolve(&flags))
        .transpose()?;
    let raw_context = format!("kind-{}", flags.name);
    let context = if flags.name == "ax-local" {
        flags.name.clone()
    } else {
        raw_context.clone()
    };
    let kube = Kube { context };

    let providers = Runtime::running();
    let Some((runtime, nodes)) = choose_runtime(&providers, &flags.name)? else {
        let err = "no running Docker or Podman engine found";
        if subcommand == "status" && flags.output == "json" {
            return status(None, err, &[], &flags, ns, &kube);
        }
        return Err(err.into());
    };
    match subcommand {
        "start" => start(
            runtime,
            nodes,
            &flags,
            ns,
            &kube,
            &raw_context,
            &images.unwrap(),
        ),
        "status" => status(Some(runtime), "", &nodes, &flags, ns, &kube),
        "stop" => {
            if nodes.is_empty() {
                return Err(format!("local cluster {:?} does not exist", flags.name));
            }
            for context in [&kube.context, &flags.name] {
                if context_owned(context, &raw_context)? {
                    stop_tunnel(context, None);
                }
            }
            stop_tunnel(&raw_context, None);
            for node in nodes {
                if runtime.node_running(&node)? {
                    runtime.run(&["stop", &node], None)?;
                }
            }
            println!("Local cluster {:?} stopped.", flags.name);
            Ok(())
        }
        "delete" => {
            ensure_context_available(&raw_context, &raw_context)?;
            let mut aliases = Vec::new();
            for context in [&kube.context, &flags.name] {
                if context != &raw_context
                    && !aliases.contains(&context)
                    && context_owned(context, &raw_context)?
                {
                    aliases.push(context);
                    stop_tunnel(context, None);
                }
            }
            stop_tunnel(&raw_context, None);
            runtime.kind(&["delete", "cluster", "--name", &flags.name], None)?;
            for alias in &aliases {
                if context_owned(alias, &raw_context)? {
                    kube.run(&["config", "delete-context", alias], None)?;
                }
            }
            let current = capture(tools::kubectl()?.args(["config", "current-context"]), None);
            if current.as_deref() == Ok(&raw_context)
                || aliases.iter().any(|alias| current.as_deref() == Ok(alias))
            {
                kube.run(&["config", "unset", "current-context"], None)?;
            }
            println!("Local cluster {:?} deleted.", flags.name);
            Ok(())
        }
        _ => unreachable!(),
    }
}

struct Runtime {
    binary: String,
    provider: &'static str,
}

impl Runtime {
    fn running() -> Vec<Self> {
        let selected = std::env::var("CONTAINER_CLI").unwrap_or_default();
        let binaries = if selected.is_empty() {
            vec!["docker", "podman"]
        } else {
            vec![selected.as_str()]
        };
        binaries
            .into_iter()
            .filter_map(|binary| {
                let provider = if std::path::Path::new(binary)
                    .file_name()
                    .is_some_and(|s| s == "podman")
                {
                    "podman"
                } else {
                    "docker"
                };
                let runtime = Self {
                    binary: binary.into(),
                    provider,
                };
                runtime.run(&["info"], None).ok().map(|_| runtime)
            })
            .collect()
    }

    fn run(&self, args: &[&str], input: Option<&str>) -> Result<String, Error> {
        capture(Command::new(&self.binary).args(args), input)
    }

    fn kind(&self, args: &[&str], input: Option<&str>) -> Result<String, Error> {
        capture(
            tools::kind()?
                .args(args)
                .env("KIND_EXPERIMENTAL_PROVIDER", self.provider),
            input,
        )
    }

    fn host_report(&self) -> Value {
        let format = if self.provider == "podman" {
            "{{.Host.Kernel}}|{{.Host.MemTotal}}|{{.Host.Security.Rootless}}"
        } else {
            "{{.KernelVersion}}|{{.MemTotal}}|{{.SecurityOptions}}"
        };
        let info = self
            .run(&["info", "--format", format], None)
            .unwrap_or_default();
        let mut fields = info.splitn(3, '|').map(str::trim);
        let kernel = fields.next().unwrap_or_default();
        let memory = fields
            .next()
            .and_then(|bytes| bytes.parse::<u64>().ok())
            .unwrap_or(0);
        let rootless = fields
            .next()
            .is_some_and(|sec| sec == "true" || sec.contains("name=rootless"));
        let minimum_kernel = kernel
            .split('.')
            .take(2)
            .map(str::parse::<u32>)
            .collect::<Result<Vec<_>, _>>();
        let gib = 1024 * 1024 * 1024;
        let error = if rootless {
            format!(
                "rootless {} cannot run Substrate; use a rootful container engine",
                self.provider
            )
        } else if minimum_kernel
            .is_ok_and(|parts| parts.len() == 2 && parts.as_slice() < [6, 8].as_slice())
        {
            format!(
                "container host Linux kernel {kernel:?} is older than 6.8, required by Agent Substrate"
            )
        } else if memory > 0 && memory < 4 * gib {
            "container host requires at least 4 GiB of RAM".into()
        } else {
            String::new()
        };
        let warning = if memory >= 4 * gib && memory < 6 * gib {
            "container host has less than the recommended 6 GiB of RAM"
        } else {
            ""
        };
        json!({"runtime": self.provider, "kernelVersion": kernel, "memTotalBytes": memory,
            "rootless": rootless, "error": error, "warning": warning})
    }

    fn node_running(&self, name: &str) -> Result<bool, Error> {
        self.run(&["inspect", "-f", "{{.State.Running}}", name], None)
            .map(|s| s == "true")
    }
}

fn choose_runtime<'a>(
    runtimes: &'a [Runtime],
    name: &str,
) -> Result<Option<(&'a Runtime, Vec<String>)>, Error> {
    for runtime in runtimes {
        let nodes = runtime.run(
            &[
                "ps",
                "-a",
                "--filter",
                &format!("label=io.x-k8s.kind.cluster={name}"),
                "--format",
                "{{.Names}}",
            ],
            None,
        )?;
        if !nodes.is_empty() {
            return Ok(Some((runtime, nodes.lines().map(str::to_owned).collect())));
        }
    }
    Ok(runtimes.first().map(|runtime| (runtime, vec![])))
}

fn context_cluster(name: &str) -> Result<Option<String>, Error> {
    let config = capture(
        tools::kubectl()?.args(["config", "view", "-o", "json"]),
        None,
    )?;
    let config: Value =
        serde_json::from_str(&config).map_err(|e| format!("reading kubeconfig contexts: {e}"))?;
    Ok(config["contexts"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|ctx| ctx["name"] == name)
        .map(|ctx| {
            ctx["context"]["cluster"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        }))
}

fn context_owned(name: &str, raw: &str) -> Result<bool, Error> {
    Ok(context_cluster(name)?.as_deref() == Some(raw))
}

fn ensure_context_available(name: &str, raw: &str) -> Result<(), Error> {
    if let Some(cluster) = context_cluster(name)?
        && cluster != raw
    {
        return Err(format!(
            "kubeconfig context {name:?} belongs to {cluster:?}; use a different --name"
        ));
    }
    Ok(())
}

fn start(
    runtime: &Runtime,
    mut nodes: Vec<String>,
    flags: &Flags,
    ns: &str,
    kube: &Kube,
    raw: &str,
    images: &images::Images,
) -> Result<(), Error> {
    let host = runtime.host_report();
    if let Some(error) = host["error"].as_str().filter(|error| !error.is_empty()) {
        return Err(error.into());
    }
    if let Some(warning) = host["warning"]
        .as_str()
        .filter(|warning| !warning.is_empty())
    {
        eprintln!("==> Warning: {warning}");
    }
    ensure_context_available(raw, raw)?;
    ensure_context_available(&kube.context, raw)?;
    let registries = [&images.server, &images.runner, &images.uniharness]
        .into_iter()
        .filter_map(|image| image.split_once('/').map(|(host, _)| host))
        .filter(|host| images::loopback_registry(host))
        .collect::<std::collections::BTreeSet<_>>();
    if !registries.is_empty() && !runtime.node_running("kind-registry").unwrap_or(false) {
        return Err("loopback image registries require a running Kind registry container named kind-registry".into());
    }
    if nodes.is_empty() {
        let node_image = if flags.node_image.is_empty() {
            NODE_IMAGE
        } else {
            &flags.node_image
        };
        println!("==> Creating Kind cluster {:?}...", flags.name);
        runtime.kind(
            &[
                "create",
                "cluster",
                "--name",
                &flags.name,
                "--image",
                node_image,
                "--config",
                "-",
                "--wait",
                "120s",
            ],
            Some(KIND_CONFIG),
        )?;
        nodes = runtime
            .kind(&["get", "nodes", "--name", &flags.name], None)?
            .lines()
            .map(str::to_owned)
            .collect();
    } else {
        for node in &nodes {
            if !runtime.node_running(node)? {
                runtime.run(&["start", node], None)?;
            }
        }
        runtime.kind(&["export", "kubeconfig", "--name", &flags.name], None)?;
    }
    if kube.context != raw {
        ensure_context_available(&kube.context, raw)?;
        kube.run(
            &[
                "config",
                "set-context",
                &kube.context,
                "--cluster",
                raw,
                "--user",
                raw,
            ],
            None,
        )?;
        kube.run(&["config", "delete-context", raw], None)?;
    }
    kube.run(&["config", "use-context", &kube.context], None)?;
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let ready = kube.run(
            &[
                "wait",
                "--for=condition=Ready",
                "nodes",
                "--all",
                "--timeout=10s",
                "--request-timeout=12s",
            ],
            None,
        );
        match ready {
            Ok(_) => break,
            Err(err) if Instant::now() >= deadline => {
                return Err(format!("waiting for Kind nodes: {err}"));
            }
            Err(_) => std::thread::sleep(Duration::from_secs(1)),
        }
    }
    for node in &nodes {
        runtime.run(
            &[
                "exec",
                node,
                "sysctl",
                "-w",
                "net.ipv4.conf.all.proxy_arp=1",
                "fs.inotify.max_user_instances=8192",
            ],
            None,
        )?;
        let _ = runtime.run(
            &[
                "exec",
                node,
                "sysctl",
                "-e",
                "-w",
                "net.ipv6.conf.all.proxy_ndp=1",
            ],
            None,
        );
    }
    if !registries.is_empty() {
        let networks = runtime.run(
            &[
                "inspect",
                "-f",
                "{{range $name, $network := .NetworkSettings.Networks}}{{println $name}}{{end}}",
                "kind-registry",
            ],
            None,
        )?;
        if !networks.lines().any(|network| network == "kind") {
            runtime.run(&["network", "connect", "kind", "kind-registry"], None)?;
        }
        for node in &nodes {
            for registry in &registries {
                runtime.run(&[
                    "exec", "-i", node, "sh", "-c", "mkdir -p \"$1\" && cat > \"$1/hosts.toml\"",
                    "sh", &format!("/etc/containerd/certs.d/{registry}"),
                ], Some("[host.\"http://kind-registry:5000\"]\n  capabilities = [\"pull\", \"resolve\"]\n"))?;
            }
        }
    }

    access::ensure_namespace(kube, ns)?;
    start_postgres(kube, ns)?;
    super::substrate::bootstrap(kube, ns)?;
    kube.apply(
        &include_str!("workerpool.yaml")
            .replace("${AX_WORKER_REPLICAS}", &flags.workers.to_string()),
    )?;
    let deadline = Instant::now() + Duration::from_secs(120);
    while kube
        .get("ate-workers", "deployment", "ax-workers")?
        .is_none()
    {
        if Instant::now() >= deadline {
            return Err(
                "waiting for Agent Substrate to create deployment/ax-workers timed out".into(),
            );
        }
        std::thread::sleep(Duration::from_secs(2));
    }
    kube.rollout("ate-workers", "deployment/ax-workers")?;
    install(kube, ns, images)?;
    println!(
        "Local environment {:?} is ready (active context: {}).",
        flags.name, kube.context
    );
    Ok(())
}

fn status(
    runtime: Option<&Runtime>,
    error: &str,
    nodes: &[String],
    flags: &Flags,
    ns: &str,
    kube: &Kube,
) -> Result<(), Error> {
    let (mut substrate, mut server) = ("N/A".to_owned(), "N/A".to_owned());
    let (name, context, state) = if let Some(runtime) = runtime.filter(|_| !nodes.is_empty()) {
        let running = nodes
            .iter()
            .all(|node| runtime.node_running(node).unwrap_or(false));
        if running {
            substrate = substrate_status(kube, runtime, &nodes[0]);
            server = deployment_status(kube, ns, "ax-server", &format!(" in {ns}"));
        }
        (
            flags.name.as_str(),
            kube.context.as_str(),
            if running { "Running" } else { "Stopped" },
        )
    } else {
        ("N/A", "N/A", "NotFound")
    };
    if flags.output == "json" {
        let host = runtime.map_or_else(
            || {
                json!({"runtime": "", "kernelVersion": "", "memTotalBytes": 0,
                "rootless": false, "error": error, "warning": ""})
            },
            Runtime::host_report,
        );
        let report = json!({
            "name": name, "backend": "kind", "state": state, "kubeContext": context, "nodes": nodes,
            "substrateStatus": substrate, "axStatus": server, "host": host,
        });
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else {
        let label = if nodes.is_empty() {
            "N/A".into()
        } else {
            format!("{name} (kind)")
        };
        println!(
            "Cluster:       {label}\nState:         {state}\nKube Context:  {context}\nSubstrate:     {substrate}\nAX Server:     {server}"
        );
    }
    Ok(())
}

fn substrate_status(kube: &Kube, runtime: &Runtime, node: &str) -> String {
    let api = match kube.get("ate-system", "deployment", "ate-api-server") {
        Ok(Some(api)) => api,
        Ok(None) => return "NotInstalled".into(),
        Err(e) => return format!("Unavailable ({e})"),
    };
    let (api_ready, api_wanted) = ready_replicas(&api);
    let overall = format!("ate-api-server ({api_ready}/{api_wanted} available)");
    let mut degraded = Vec::new();
    if api_ready < api_wanted {
        degraded.push(overall.clone());
    }
    if let Ok(raw) = kube.run(
        &[
            "get",
            "deployments,statefulsets,daemonsets",
            "-A",
            "-o",
            "json",
            "--request-timeout=5s",
        ],
        None,
    ) && let Ok(list) = serde_json::from_str::<Value>(&raw)
    {
        for workload in list["items"].as_array().into_iter().flatten() {
            let name = workload["metadata"]["name"].as_str().unwrap_or_default();
            let ns = workload["metadata"]["namespace"]
                .as_str()
                .unwrap_or_default();
            let managed = match ns {
                "ate-system" => matches!(
                    name,
                    "postgres"
                        | "ate-idp-server"
                        | "ate-controller"
                        | "atenet-router"
                        | "atenet-egress"
                        | "k8s-credential-provider"
                        | "rustfs"
                        | "atelet"
                ),
                "ate-workers" => name == "ax-workers",
                "podcertificate-controller-system" => name == "podcertificate-controller",
                _ => false,
            };
            if managed {
                let (ready, wanted) = ready_replicas(workload);
                if ready < wanted {
                    degraded.push(format!("{name} ({ready}/{wanted} available)"));
                }
            }
        }
    }
    if runtime
        .run(
            &["exec", node, "sysctl", "-n", "net.ipv4.conf.all.proxy_arp"],
            None,
        )
        .as_deref()
        == Ok("0")
    {
        degraded.push("node sysctls reset after restart; run 'rax local start' to restore".into());
    }
    if degraded.is_empty() {
        overall
    } else {
        format!("degraded: {}", degraded.join(", "))
    }
}

fn ready_replicas(workload: &Value) -> (u64, u64) {
    if workload["kind"] == "DaemonSet" {
        (
            workload["status"]["numberAvailable"].as_u64().unwrap_or(0),
            workload["status"]["desiredNumberScheduled"]
                .as_u64()
                .unwrap_or(0),
        )
    } else {
        (
            workload["status"]["availableReplicas"]
                .as_u64()
                .unwrap_or(0),
            workload["spec"]["replicas"].as_u64().unwrap_or(1),
        )
    }
}

fn deployment_status(kube: &Kube, ns: &str, name: &str, suffix: &str) -> String {
    match kube.get(ns, "deployment", name) {
        Ok(Some(dep)) => {
            let ready = dep["status"]["availableReplicas"].as_u64().unwrap_or(0);
            let total = dep["spec"]["replicas"].as_u64().unwrap_or(1);
            format!("{name} ({ready}/{total} available{suffix})")
        }
        Ok(None) => "NotInstalled".into(),
        Err(e) => format!("Unavailable ({e})"),
    }
}
