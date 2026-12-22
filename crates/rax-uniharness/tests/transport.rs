use std::{net::TcpListener, path::Path, sync::Arc, time::Duration};

use hyper_util::rt::TokioIo;
use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};
use tokio::{net::TcpStream, process::Command};
use tokio_rustls::TlsConnector;
use tonic::transport::{Channel, Endpoint};
use tonic_health::pb::{
    HealthCheckRequest, health_check_response::ServingStatus, health_client::HealthClient,
};

fn process() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_rax-uniharness"));
    cmd.args(["--config-dir", "none"]).kill_on_drop(true);
    cmd
}

async fn check_health(channel: Channel) {
    let mut client = HealthClient::new(channel);
    for service in ["", "ax.v1alpha1.AgentService"] {
        let status = client
            .check(HealthCheckRequest {
                service: service.into(),
            })
            .await
            .unwrap()
            .into_inner()
            .status();
        assert_eq!(status, ServingStatus::Serving);
    }
}

#[tokio::test]
async fn standalone_health_uses_plaintext_or_tls() {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let cert_path = dir.path().join("cert.pem");
    let key_path = dir.path().join("key.pem");
    std::fs::write(&cert_path, cert.cert.pem()).unwrap();
    std::fs::write(&key_path, cert.key_pair.serialize_pem()).unwrap();
    for tls in [false, true] {
        let addr = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let mut cmd = process();
        cmd.args(["--addr", &addr.to_string()]);
        if tls {
            cmd.arg("--tls-cert")
                .arg(&cert_path)
                .arg("--tls-key")
                .arg(&key_path);
        }
        let _child = cmd.spawn().unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(cert.cert.der().clone()).unwrap();
        let mut config =
            ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
        config.alpn_protocols = vec![b"h2".to_vec()];
        let connector = TlsConnector::from(Arc::new(config));
        let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
        let channel = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let result = if tls {
                    let connector = connector.clone();
                    endpoint
                        .connect_with_connector(tower::service_fn(move |_| {
                            let connector = connector.clone();
                            async move {
                                let tcp = TcpStream::connect(addr).await?;
                                let stream = connector
                                    .connect(ServerName::try_from("localhost").unwrap(), tcp)
                                    .await?;
                                Ok::<_, std::io::Error>(TokioIo::new(stream))
                            }
                        }))
                        .await
                } else {
                    endpoint.connect().await
                };
                if let Ok(channel) = result {
                    break channel;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("transport starts");
        check_health(channel).await;
    }
}

#[tokio::test]
async fn tls_requires_both_certificate_and_key() {
    let output = process()
        .arg("--tls-cert")
        .arg(Path::new("unused.pem"))
        .output()
        .await
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("--tls-key"));
}
