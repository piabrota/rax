//! `rax-server`: the RAX control plane binary.

use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use rax_server::controller::{
    ControllerOptions, HttpSetupRunner, SubstrateActors, TaskReconciler, WorkspaceManager,
};
use rax_server::pods::{KubeClient, PodOptions, PodRunner};
use rax_server::{AxService, ServerOptions, telemetry};
use rax_store::{
    Locker, MemoryLocker, MemoryStore, PostgresOptions, PostgresStore, Store, describe_url,
};
use rax_substrate::ClientOptions;

/// Serves the AX gRPC API and `/healthz` on one port.
#[derive(Parser, Debug)]
#[command(version, about)]
struct Args {
    /// Read live worker pod logs for trusted clients (experimental, requires RBAC).
    #[arg(long)]
    enable_task_logs: bool,
    #[arg(long, default_value_t = 64)]
    max_task_log_streams: usize,
    /// Comma-separated worker namespaces. Empty permits all allowed by RBAC.
    #[arg(long, default_value = "")]
    task_logs_namespaces: String,
    /// Listen address. Like Go, `:8080` listens on every interface.
    #[arg(long, env = "ADDR", default_value = "0.0.0.0:8080")]
    addr: String,

    /// Listen address for Prometheus `/metrics`; empty disables it.
    #[arg(long, default_value = ":9090")]
    metrics_addr: String,

    /// PostgreSQL connection URL. libpq variables such as PGPASSWORD fill in
    /// what it leaves out. `memory://` keeps everything in this process, for
    /// local runs and tests.
    #[arg(
        long,
        env = "AX_STORE",
        default_value = "postgres://ax@localhost:5432/ax?sslmode=disable"
    )]
    store: String,

    /// Agent Substrate control API endpoint.
    #[arg(long, default_value = rax_substrate::DEFAULT_TARGET)]
    substrate_endpoint: String,

    /// Authority and TLS server name for the Substrate endpoint.
    #[arg(long, default_value = "api.ate-system.svc")]
    substrate_authority: String,

    /// Bearer token file for Substrate. Defaults to SUBSTRATE_TOKEN_FILE or
    /// the mounted service account token.
    #[arg(long, default_value = "", hide_default_value = true)]
    substrate_token_file: String,

    /// CA PEM file for Substrate TLS. Defaults to SUBSTRATE_CA_FILE or the
    /// mounted trust bundle.
    #[arg(long, default_value = "", hide_default_value = true)]
    substrate_ca_file: String,

    /// Skip verifying Substrate's TLS certificate.
    #[arg(long)]
    substrate_insecure_tls: bool,

    /// Connect to Substrate over plaintext gRPC.
    #[arg(long)]
    substrate_plaintext: bool,

    /// Agent Substrate router (atenet-router) base URL, no trailing slash.
    #[arg(
        long,
        default_value = "https://atenet-router.ate-system.svc.cluster.local:443"
    )]
    router_url: String,

    /// Digest-pinned runner volume image to mount read-only into task
    /// containers and run the runner from. Required in Substrate mode.
    #[arg(long, env = "AX_RUNNER_VOLUME_IMAGE", default_value = "")]
    runner_volume_image: String,

    /// Digest-pinned image running the AgentService session harness.
    #[arg(long, env = "AX_UNIHARNESS_IMAGE", default_value = "")]
    uniharness_image: String,

    /// Where tasks run: `substrate` (AX's actors on Agent Substrate) or `pod`
    /// (one Kubernetes pod per run, in --pod-namespace, for clusters without
    /// Substrate).
    #[arg(long, env = "RAX_RUNNER", default_value = "substrate", value_parser = ["substrate", "pod"])]
    runner: String,

    /// The namespace task pods run in (`--runner=pod`).
    #[arg(long, default_value = "ax-tasks")]
    pod_namespace: String,

    /// A Secret in --pod-namespace whose keys become every task pod's
    /// environment. Repeat for more. Tasks cannot name Secrets themselves.
    #[arg(long = "pod-env-from-secret")]
    pod_env_from_secrets: Vec<String>,

    /// The task pods' service account. Empty mounts no token.
    #[arg(long, default_value = "")]
    pod_service_account: String,

    /// Limits for task pods that set none.
    #[arg(long, default_value = "500m")]
    pod_cpu_limit: String,
    #[arg(long, default_value = "256Mi")]
    pod_memory_limit: String,
}

#[tokio::main]
async fn main() {
    // JSON lines on stdout, as AX's ax-server writes them.
    tracing::subscriber::set_global_default(telemetry::subscriber(
        std::io::stdout,
        "info,tokio_postgres=warn,opentelemetry=warn,opentelemetry_sdk=warn,opentelemetry_otlp=warn",
    ))
    .expect("installing the log subscriber");
    let args = Args::parse();
    let tel = match telemetry::init("rax-server") {
        Ok(tel) => tel,
        Err(e) => {
            tracing::error!(error = %e, "initializing telemetry");
            std::process::exit(1);
        }
    };
    let res = run(args, &tel).await;
    // Flushing blocks while the exporters, which run on this runtime, send.
    let flushed = tokio::task::spawn_blocking(move || tel.shutdown(Duration::from_secs(5))).await;
    if let Ok(Err(e)) = flushed {
        tracing::warn!(error = %e, "flushing telemetry");
    }
    if let Err(e) = res {
        tracing::error!("{e}");
        std::process::exit(1);
    }
}

async fn run(args: Args, tel: &telemetry::Providers) -> Result<(), Box<dyn std::error::Error>> {
    if args.runner == "substrate" {
        validate_substrate_options(&args.runner_volume_image, &args.router_url)?;
        if !args.uniharness_image.is_empty() {
            validate_substrate_options(&args.uniharness_image, &args.router_url)
                .map_err(|e| e.replace("--runner-volume-image", "--uniharness-image"))?;
        }
    } else if !args.uniharness_image.is_empty() {
        return Err("--uniharness-image requires Substrate mode".into());
    }

    // Metrics get their own listener so the probe and API port stays as it is.
    if !args.metrics_addr.is_empty() {
        let listener = tokio::net::TcpListener::bind(listen_addr(&args.metrics_addr))
            .await
            .map_err(|e| format!("metrics server: {e}"))?;
        tracing::info!(addr = %listener.local_addr()?, "serving metrics");
        let router = tel.metrics_router();
        tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, router).await {
                tracing::error!(error = %e, "metrics server failed");
                std::process::exit(1);
            }
        });
    }
    let (store, locker): (Arc<dyn Store>, Arc<dyn Locker>) = if args.store == "memory://" {
        tracing::warn!(
            "using the in-memory store: state is lost on exit and not shared between replicas"
        );
        (Arc::new(MemoryStore::new()), Arc::new(MemoryLocker::new()))
    } else {
        tracing::info!(store = describe_url(&args.store), "opening store");
        let pg = tokio::time::timeout(
            Duration::from_secs(60),
            PostgresStore::open(&args.store, PostgresOptions::default()),
        )
        .await
        .map_err(|_| format!("opening store {}: timed out", describe_url(&args.store)))?
        .map_err(|e| format!("opening store {}: {e}", describe_url(&args.store)))?;
        let pg = Arc::new(pg);
        (pg.clone(), pg)
    };

    let mut opts = ServerOptions {
        locker: Some(locker.clone()),
        ..Default::default()
    };
    if args.runner == "pod" {
        tracing::info!(namespace = args.pod_namespace, "running tasks as pods");
        let runner = Arc::new(PodRunner::new(
            KubeClient::in_cluster().map_err(|e| format!("the Kubernetes API: {e}"))?,
            PodOptions {
                namespace: args.pod_namespace,
                default_task_image: String::new(),
                env_from_secrets: args.pod_env_from_secrets,
                service_account: args.pod_service_account,
                default_cpu_limit: args.pod_cpu_limit,
                default_memory_limit: args.pod_memory_limit,
            },
        ));
        opts.reconciler = Some(runner.clone());
        opts.actors = Some(runner);
        return serve(&args.addr, rax_server::router(AxService::new(store, opts))).await;
    }

    tracing::info!(
        substrate_endpoint = args.substrate_endpoint,
        router_url = args.router_url,
        runner_volume_image = args.runner_volume_image,
        "connecting to substrate"
    );
    let client = rax_substrate::Client::connect(ClientOptions {
        target: args.substrate_endpoint,
        authority: args.substrate_authority,
        token_file: args.substrate_token_file,
        ca_file: args.substrate_ca_file,
        insecure_tls: args.substrate_insecure_tls,
        plaintext: args.substrate_plaintext,
    });
    // As in AX, the server needs Substrate: without it no task could run.
    let client = client.map_err(|e| format!("initializing substrate client: {e}"))?;
    let reconciler = TaskReconciler::new(
        client.clone(),
        ControllerOptions {
            router_url: args.router_url.clone(),
            runner_volume_image: args.runner_volume_image.clone(),
            ..Default::default()
        },
    );
    let workspaces = Arc::new(WorkspaceManager::new(
        client.clone(),
        locker.clone(),
        Some(store.clone()),
        Some(Arc::new(HttpSetupRunner::new(
            rax_substrate::probe::HttpProbe::default(),
            args.router_url.clone(),
        ))),
        args.runner_volume_image.clone(),
    ));
    let reconciler = reconciler.with_workspaces(workspaces.clone(), store.clone());
    opts.reconciler = Some(Arc::new(reconciler));
    opts.actors = Some(Arc::new(SubstrateActors::new(client.clone())));
    opts.workspaces = Some(workspaces);
    let mut service = AxService::new(store.clone(), opts);
    if args.enable_task_logs {
        let limit = args.max_task_log_streams;
        if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&limit) {
            return Err("invalid --max-task-log-streams".into());
        }
        let namespaces = args
            .task_logs_namespaces
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect();
        if let Some(source) = rax_server::log_source::PodLogs::in_cluster(namespaces)? {
            service = service.with_task_logs(rax_server::task_logs::TaskLogs::new(
                client,
                Arc::new(source),
                limit,
            ));
        } else {
            tracing::warn!("task logs require an in-cluster server");
        }
    }
    let agent = rax_server::agent::AgentService::new(
        store,
        locker,
        service.clone(),
        args.uniharness_image,
        &args.router_url,
    )?;
    let recovery = agent.clone();
    tokio::spawn(async move {
        recovery.recover().await;
    });
    serve(
        &args.addr,
        rax_server::router_with_agent(service, Some(agent)),
    )
    .await
}

fn validate_substrate_options(image: &str, router_url: &str) -> Result<(), String> {
    if !image.rsplit_once("@sha256:").is_some_and(|(name, digest)| {
        !name.is_empty()
            && !name.contains(['@', ' '])
            && digest.len() == 64
            && digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }) {
        return Err("--runner-volume-image must be pinned by digest (name@sha256:...)".into());
    }
    let url = router_url.parse::<http::Uri>();
    if !url
        .is_ok_and(|url| matches!(url.scheme_str(), Some("http" | "https")) && url.host().is_some())
    {
        return Err("--router-url must be an HTTP(S) URL".into());
    }
    Ok(())
}

async fn serve(addr: &str, app: axum::Router) -> Result<(), Box<dyn std::error::Error>> {
    let listener = tokio::net::TcpListener::bind(listen_addr(addr)).await?;
    tracing::info!(addr = %listener.local_addr()?, "starting rax-server");
    let (stopping, started) = tokio::sync::oneshot::channel();
    let server = axum::serve(listener, app).with_graceful_shutdown(async {
        shutdown().await;
        let _ = stopping.send(());
    });
    let mut server = std::pin::pin!(std::future::IntoFuture::into_future(server));
    tokio::select! {
        result = &mut server => result?,
        _ = started => {
            // Event subscriptions can stay open for the lifetime of a session.
            if let Ok(result) = tokio::time::timeout(Duration::from_secs(5), server).await {
                result?;
            }
        }
    }
    tracing::info!("shut down rax-server");
    Ok(())
}

/// Accepts Go's host-less `:port` form, which AX's manifests pass as
/// `--addr=:8080`, as well as anything `TcpListener::bind` takes.
fn listen_addr(addr: &str) -> String {
    match addr.strip_prefix(':') {
        Some(port) => format!("0.0.0.0:{port}"),
        None => addr.to_string(),
    }
}

async fn shutdown() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("installing the SIGTERM handler");
        tokio::select! {
            _ = ctrl_c => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = ctrl_c.await;
}

#[cfg(test)]
mod tests {
    use super::listen_addr;

    #[test]
    fn listen_addr_accepts_go_port_form() {
        assert_eq!(listen_addr(":8080"), "0.0.0.0:8080");
        assert_eq!(listen_addr("127.0.0.1:8080"), "127.0.0.1:8080");
        assert_eq!(listen_addr("[::]:8080"), "[::]:8080");
    }
}
