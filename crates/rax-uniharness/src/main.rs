use std::{net::SocketAddr, path::PathBuf, time::Duration};

use clap::Parser;
use rax_api::v1alpha1::agent_service_server::AgentServiceServer;
use rax_uniharness::Harness;
use tonic::transport::Server;

mod tls;

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "127.0.0.1:7777")]
    addr: SocketAddr,
    #[arg(long, default_value = "agy")]
    agent: String,
    #[arg(long, default_value = ".")]
    workdir: PathBuf,
    /// Where session state is stored. Use "none" for in-memory sessions.
    #[arg(long)]
    config_dir: Option<PathBuf>,
    /// Maximum seconds per input or compaction.
    #[arg(long, default_value_t = 1800, value_parser = clap::value_parser!(u64).range(1..))]
    run_timeout: u64,
    /// Seconds to keep a provider process warm after a turn. Zero disables reuse.
    #[arg(long, default_value_t = 600)]
    agent_idle_timeout: u64,
    /// PEM certificate and any intermediates to serve over gRPC.
    #[arg(long, requires = "tls_key")]
    tls_cert: Option<PathBuf>,
    /// PEM private key for the server certificate.
    #[arg(long, requires = "tls_cert")]
    tls_key: Option<PathBuf>,
}

async fn shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = terminate.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    if !args.addr.ip().is_loopback() {
        return Err("AgentService requires a loopback address".into());
    }
    let config_dir = match args.config_dir {
        Some(dir) if dir == std::path::Path::new("none") => None,
        Some(dir) => Some(dir),
        None => Some(
            PathBuf::from(std::env::var_os("HOME").ok_or("set --config-dir when HOME is unset")?)
                .join(".uniharness"),
        ),
    };
    let harness = Harness::new(
        &args.agent,
        args.workdir,
        config_dir.map(|dir| dir.join("sessions")),
        Duration::from_secs(args.run_timeout),
    )?
    .with_idle_timeout(Duration::from_secs(args.agent_idle_timeout));
    let acceptor = match (&args.tls_cert, &args.tls_key) {
        (Some(cert), Some(key)) => Some(tls::acceptor(cert, key)?),
        _ => None,
    };
    let listener = tokio::net::TcpListener::bind(args.addr).await?;
    let (health, health_service) = tonic_health::server::health_reporter();
    health.set_serving::<AgentServiceServer<Harness>>().await;
    let router = Server::builder()
        .add_service(AgentServiceServer::new(harness))
        .add_service(health_service);
    tracing::info!(addr = %listener.local_addr()?, tls = acceptor.is_some(), "session harness listening");
    let serve = async {
        if let Some(acceptor) = acceptor {
            router
                .serve_with_incoming(tls::incoming(listener, acceptor))
                .await
        } else {
            router
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
        }
    };
    // The container has one harness process. Dropping the runtime drops all active child turns.
    tokio::select! {
        result = serve => result?,
        _ = shutdown() => {}
    }
    Ok(())
}
