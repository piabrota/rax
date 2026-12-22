//! Embedded Agent Substrate v1.1.0 manifests for a single-node Kind cluster.

use std::time::{Duration, Instant};

use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use rcgen::{
    BasicConstraints, CertificateParams, DnType, IsCa, KeyPair, KeyUsagePurpose,
    PKCS_ECDSA_P256_SHA256, PKCS_ED25519, SignatureAlgorithm,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{Error, Kube};

const SYSTEM: &str = "ate-system";
const PODCERT: &str = "podcertificate-controller-system";
const VERSION: &str = "v1.1.0";
const WORKLOADS: [&str; 7] = [
    "deployment/ate-api-server",
    "deployment/ate-idp-server",
    "deployment/ate-controller",
    "deployment/atenet-router",
    "deployment/atenet-egress",
    "deployment/k8s-credential-provider",
    "daemonset/atelet",
];

pub(super) fn bootstrap(kube: &Kube, ns: &str) -> Result<(), Error> {
    let installed = kube.get(SYSTEM, "namespace", SYSTEM)?;
    let phase = installed
        .as_ref()
        .and_then(|ns| ns.pointer("/metadata/annotations/ax.io~1substrate-version"))
        .and_then(Value::as_str);
    if phase == Some(VERSION) {
        wait_workloads(kube)?;
        return Ok(());
    }
    if phase.is_none() && kube.get(SYSTEM, "deployment", "ate-api-server")?.is_some() {
        // A local Kind cluster can already have an independently managed installation.
        return Ok(());
    }

    println!("==> Bootstrapping Agent Substrate {VERSION}...");
    for name in [PODCERT, SYSTEM, "ate-workers"] {
        let mut doc = object("Namespace", "", name);
        doc["metadata"].as_object_mut().unwrap().remove("namespace");
        if name == SYSTEM {
            doc["metadata"]["annotations"] = json!({"ax.io/substrate-version": "installing"});
        }
        kube.apply(&doc.to_string())?;
    }
    kube.run(
        &["apply", "--server-side", "--force-conflicts", "-f", "-"],
        Some(include_str!("01-crds.yaml")),
    )?;
    kube.run(
        &[
            "wait",
            "--for=condition=Established",
            "crd/sandboxconfigs.ate.dev",
            "crd/workerpools.ate.dev",
            "--timeout=60s",
        ],
        None,
    )?;

    for name in [
        "service-dns-ca-pool",
        "pod-identity-ca-pool",
        "postgres-ca-pool",
    ] {
        ensure_ca(kube, PODCERT, name, &PKCS_ED25519)?;
    }
    kube.apply(include_str!("02-podcert-controller.yaml"))?;
    kube.rollout(PODCERT, "deployment/podcertificate-controller")?;
    wait_bundles(kube)?;
    kube.apply(include_str!("03-sandboxconfig.yaml"))?;

    kube.apply(include_str!("04-postgres.yaml"))?;
    kube.rollout(SYSTEM, "statefulset/postgres")?;
    kube.run(
        &[
            "-n",
            SYSTEM,
            "exec",
            "-i",
            "postgres-0",
            "-c",
            "postgres",
            "--",
            "psql",
            "--no-psqlrc",
            "--set=ON_ERROR_STOP=1",
            "--username",
            "postgres",
            "--dbname",
            "atepg",
            "--set=substrate_schema=substrate",
            "--set=substrate_owner_role=substrate_owner",
            "--set=substrate_owner_user=substrate_owner_user",
            "--set=substrate_owner_password=",
            "--set=substrate_readwrite_role=substrate_readwrite",
            "--set=substrate_readwrite_user=substrate_readwrite_user",
            "--set=substrate_readwrite_password=",
        ],
        Some(concat!(
            "BEGIN;\n",
            include_str!("postgres-roles.sql"),
            "\nCOMMIT;\n"
        )),
    )?;

    for name in ["actor-id-ca-pool", "egress-mitm-ca-pool"] {
        ensure_ca(kube, SYSTEM, name, &PKCS_ECDSA_P256_SHA256)?;
    }
    if kube.get(SYSTEM, "secret", "actor-id-ca-certs")?.is_none() {
        let pool = kube
            .get(SYSTEM, "secret", "actor-id-ca-pool")?
            .ok_or("actor-id-ca-pool is missing")?;
        let cert = pool["data"]["tls.crt"]
            .as_str()
            .ok_or("actor-id-ca-pool has no tls.crt")?;
        let mut doc = object("Secret", SYSTEM, "actor-id-ca-certs");
        doc["type"] = json!("Opaque");
        doc["data"] = json!({"ca.crt": cert});
        create_once(kube, &doc)?;
    }
    ensure_jwt_pool(kube)?;
    let env_hash = configure_api(kube)?;
    super::access::seed_policy(kube, ns)?;
    kube.run(
        &[
            "-n",
            SYSTEM,
            "delete",
            "job/rustfs-bucket-init",
            "--ignore-not-found",
        ],
        None,
    )?;
    kube.apply(&render_bundle(
        include_str!("05-ate-system.yaml"),
        ns,
        &env_hash,
    )?)?;
    kube.apply(include_str!("06-credprovider.yaml"))?;
    kube.apply(&render_bundle(
        include_str!("07-atenet-egress.yaml"),
        ns,
        &env_hash,
    )?)?;
    wait_workloads(kube)?;
    kube.run(
        &[
            "annotate",
            "namespace",
            SYSTEM,
            &format!("ax.io/substrate-version={VERSION}"),
            "--overwrite",
        ],
        None,
    )?;
    Ok(())
}

fn wait_workloads(kube: &Kube) -> Result<(), Error> {
    for target in WORKLOADS {
        kube.rollout(SYSTEM, target)?;
    }
    Ok(())
}

fn wait_bundles(kube: &Kube) -> Result<(), Error> {
    for name in ["podidentity", "servicedns", "postgres"] {
        let name = format!("{name}.podcert.ate.dev:identity:primary-bundle");
        let deadline = Instant::now() + Duration::from_secs(90);
        while kube
            .get(SYSTEM, "clustertrustbundle.certificates.k8s.io", &name)?
            .is_none()
        {
            if Instant::now() >= deadline {
                return Err(format!("waiting for cluster trust bundle {name} timed out"));
            }
            std::thread::sleep(Duration::from_secs(1));
        }
    }
    Ok(())
}

fn object(kind: &str, ns: &str, name: &str) -> Value {
    json!({"apiVersion": "v1", "kind": kind, "metadata": {"name": name, "namespace": ns}})
}

fn create_once(kube: &Kube, doc: &Value) -> Result<(), Error> {
    match kube.run(&["create", "-f", "-"], Some(&doc.to_string())) {
        Ok(_) => Ok(()),
        Err(err) if err.contains("(AlreadyExists)") => Ok(()),
        Err(err) => Err(err),
    }
}

fn ensure_ca(
    kube: &Kube,
    ns: &str,
    name: &str,
    algorithm: &'static SignatureAlgorithm,
) -> Result<(), Error> {
    if kube.get(ns, "secret", name)?.is_some() {
        return Ok(());
    }
    let key = KeyPair::generate_for(algorithm)
        .map_err(|e| format!("generating CA key for {name}: {e}"))?;
    let mut params = CertificateParams::default();
    let now = time::OffsetDateTime::now_utc();
    params.not_before = now - time::Duration::minutes(5);
    params.not_after = now + time::Duration::days(365);
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyCertSign,
    ];
    params.distinguished_name.push(
        DnType::CommonName,
        format!("{:032x}", rand::random::<u128>()),
    );
    let cert = params
        .self_signed(&key)
        .map_err(|e| format!("creating CA certificate for {name}: {e}"))?;
    let mut doc = object("Secret", ns, name);
    doc["type"] = json!("kubernetes.io/tls");
    doc["stringData"] = json!({
        "tls.crt": cert.pem(),
        "tls.key": key.serialize_pem(),
        "pool": json!({
            "CAs": [{
                "ID": "1",
                "SigningKeyPKCS8": STANDARD.encode(key.serialize_der()),
                "RootCertificateDER": STANDARD.encode(cert.der()),
            }],
            "ActiveForSigning": "1",
        }).to_string(),
    });
    create_once(kube, &doc)
}

fn ensure_jwt_pool(kube: &Kube) -> Result<(), Error> {
    let name = "actor-id-jwt-pool";
    if kube.get(SYSTEM, "secret", name)?.is_some() {
        return Ok(());
    }
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)
        .map_err(|e| format!("generating actor JWT signing key: {e}"))?;
    let kid = URL_SAFE_NO_PAD.encode(Sha256::digest(key.public_key_der()));
    let (x, y) = match key.public_key_raw() {
        [4, xy @ ..] if xy.len() == 64 => xy.split_at(32),
        _ => return Err("generated P-256 key has no uncompressed public point".into()),
    };
    let mut doc = object("Secret", SYSTEM, name);
    doc["type"] = json!("Opaque");
    doc["stringData"] = json!({
        "pool": json!({
            "Authorities": [{"ID": kid, "Algorithm": "ES256", "SigningKeyPKCS8": STANDARD.encode(key.serialize_der())}],
            "ActiveForSigning": kid,
        }).to_string(),
        "jwks": json!({"keys": [{
            "kty": "EC", "kid": kid, "use": "sig", "alg": "ES256", "crv": "P-256",
            "x": URL_SAFE_NO_PAD.encode(x), "y": URL_SAFE_NO_PAD.encode(y),
        }]}).to_string(),
    });
    create_once(kube, &doc)
}

fn configure_api(kube: &Kube) -> Result<String, Error> {
    if kube.get(SYSTEM, "configmap", "ate-api-config")?.is_none() {
        let mut doc = object("ConfigMap", SYSTEM, "ate-api-config");
        doc["data"] = json!({"apiconfig.textproto": "logging: { level: \"info\" }\n"});
        create_once(kube, &doc)?;
    }
    if kube
        .get(SYSTEM, "configmap", "ate-api-authentication")?
        .is_none()
    {
        const SERVICE: &str = "https://kubernetes.default.svc";
        let discovery = kube.run(&["get", "--raw", "/.well-known/openid-configuration"], None)?;
        let discovery: Value = serde_json::from_str(&discovery)
            .map_err(|e| format!("reading Kubernetes OIDC issuer: {e}"))?;
        let issuer = discovery["issuer"]
            .as_str()
            .ok_or("Kubernetes has no OIDC issuer")?;
        let mut provider =
            json!({"name": "kubernetes", "issuer": issuer, "audiences": ["api.ate-system.svc"]});
        if issuer == SERVICE || issuer == "https://kubernetes.default.svc.cluster.local" {
            provider["certificateAuthorityFile"] =
                json!("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt");
            provider["discoveryTokenFile"] =
                json!("/var/run/secrets/kubernetes.io/serviceaccount/token");
        }
        let mut doc = object("ConfigMap", SYSTEM, "ate-api-authentication");
        doc["data"] =
            json!({"authentication.yaml": json!({"jwtProviders": [provider]}).to_string()});
        create_once(kube, &doc)?;
    }
    let mut vars = object("ConfigMap", SYSTEM, "ate-api-server-envvars");
    vars["data"] = json!({
        "ATE_API_ACTOR_JWT_ISSUER": "https://idp.ate-system.svc",
        "ATE_API_POSTGRES_OWNER_ROLE": "substrate_owner",
        "ATE_API_POSTGRES_READ_WRITE_ROLE": "substrate_readwrite",
        "ATE_API_SNAPSHOT_LOCATION": "gs://ate-snapshots/",
        "ATE_API_SNAPSHOT_TRANSFER_SERVICE_ACCOUNT": "",
    });
    kube.apply(&vars.to_string())?;

    fn dsn(user: &str) -> String {
        let bundle = format!("/run/postgres.podcert.ate.dev/{user}.pem");
        format!(
            "postgresql://{user}@postgres.ate-system.svc:5432/atepg?sslmode=verify-full&sslrootcert=/run/servicedns.podcert.ate.dev/trust-bundle.pem&sslcert={bundle}&sslkey={bundle}"
        )
    }
    let mut secret = object("Secret", SYSTEM, "ate-api-server-secret-envvars");
    secret["type"] = json!("Opaque");
    secret["stringData"] = json!({
        "ATE_API_POSTGRES_READ_WRITE_CONNECTION_STRING": dsn("substrate_readwrite_user"),
        "ATE_API_POSTGRES_OWNER_CONNECTION_STRING": dsn("substrate_owner_user"),
        "ATE_API_POSTGRES_SCHEMA": "substrate",
    });
    kube.apply(&secret.to_string())?;
    let hash = Sha256::digest(format!("{}\n{}", vars["data"], secret["stringData"]));
    Ok(format!("{hash:x}"))
}

fn render_bundle(raw: &str, ns: &str, env_hash: &str) -> Result<String, Error> {
    let mut docs = vec![];
    for document in serde_yaml_ng::Deserializer::from_str(raw) {
        let mut doc = Value::deserialize(document)
            .map_err(|e| format!("reading Substrate manifests: {e}"))?;
        if doc.is_null() {
            continue;
        }
        if doc["kind"] == "Deployment" {
            let name = doc["metadata"]["name"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            if matches!(name.as_str(), "ate-api-server" | "ate-idp-server") {
                doc["spec"]["replicas"] = json!(1);
            }
            if name == "ate-api-server" {
                doc["spec"]["template"]["metadata"]["annotations"]["ate.dev/env-hash"] =
                    json!(env_hash);
            }
            if matches!(
                name.as_str(),
                "ate-api-server" | "atenet-router" | "atenet-egress"
            ) {
                let containers = doc["spec"]["template"]["spec"]["containers"]
                    .as_array_mut()
                    .ok_or_else(|| {
                        format!("embedded Substrate deployment/{name} is missing containers")
                    })?;
                for container in containers {
                    let arg = match container["name"].as_str() {
                        Some("ate-api-server") => Some(format!(
                            "--authz-bootstrap-owners=system:serviceaccount:ate-system:ate-client,system:serviceaccount:{ns}:ax-server"
                        )),
                        Some("atenet-router") => Some(format!(
                            "--ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/{ns}/sa/ax-server"
                        )),
                        Some("envoy") if container.get("livenessProbe").is_none() => {
                            container["livenessProbe"] = json!({
                                "httpGet": {"path": "/ready", "port": "envoy-metrics"},
                                "initialDelaySeconds": 30, "periodSeconds": 10, "failureThreshold": 6,
                            });
                            None
                        }
                        _ => None,
                    };
                    if let Some(arg) = arg {
                        let args = container["args"].as_array_mut().ok_or_else(|| {
                            format!("embedded Substrate deployment/{name} is missing args")
                        })?;
                        args.push(json!(arg));
                    }
                }
            }
        }
        docs.push(doc);
    }
    Ok(json!({"apiVersion": "v1", "kind": "List", "items": docs}).to_string())
}
