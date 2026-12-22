use std::net::IpAddr;
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD};

use regex::Regex;
use reqwest::{Client, StatusCode, Url};
use serde_json::Value;

use super::{Error, Flags, capture};

pub(super) struct Images {
    pub(super) server: String,
    pub(super) runner: String,
    pub(super) uniharness: String,
}

pub(super) fn resolve(flags: &Flags) -> Result<Images, Error> {
    fn input(explicit: &str, env: &str) -> String {
        if explicit.trim().is_empty() {
            std::env::var(env).unwrap_or_default().trim().into()
        } else {
            explicit.trim().into()
        }
    }
    let server = input(&flags.server_image, "AX_SERVER_IMAGE");
    let runner = input(&flags.runner_image, "AX_RUNNER_VOLUME_IMAGE");
    let uniharness = input(&flags.uniharness_image, "AX_UNIHARNESS_IMAGE");
    for (value, flag, env) in [
        (&server, "--server-image", "AX_SERVER_IMAGE"),
        (&runner, "--runner-volume-image", "AX_RUNNER_VOLUME_IMAGE"),
    ] {
        if value.is_empty() {
            return Err(format!("{flag} (or ${env}) is required"));
        }
    }
    let client = Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|e| e.to_string())?;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?
        .block_on(async {
            Ok(Images {
                server: pin(&client, &server).await?,
                runner: pin(&client, &runner).await?,
                uniharness: if uniharness.is_empty() {
                    uniharness
                } else {
                    pin(&client, &uniharness).await?
                },
            })
        })
}

fn valid_digest(digest: &str) -> bool {
    digest.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    })
}

pub(super) fn loopback_registry(registry: &str) -> bool {
    Url::parse(&format!("http://{registry}"))
        .ok()
        .and_then(|url| url.host_str().map(str::to_owned))
        .is_some_and(|host| {
            host == "localhost"
                || host
                    .trim_matches(['[', ']'])
                    .parse::<IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        })
}

async fn pin(client: &Client, image: &str) -> Result<String, Error> {
    const ACCEPT: &str = "application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json";
    let bad = || {
        format!(
            "invalid image reference {image:?}; expected repository:tag or repository@sha256:digest"
        )
    };
    let (name, digest) = image
        .split_once('@')
        .map_or((image, None), |(name, digest)| (name, Some(digest)));
    let last = name.rsplit('/').next().unwrap_or_default();
    let (repo, tag) = if let Some((part, tag)) = last.split_once(':') {
        (
            &name[..name.len() - tag.len() - 1],
            if part.is_empty() { "" } else { tag },
        )
    } else {
        (name, "latest")
    };
    let valid = Regex::new(r"^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$").unwrap();
    if repo.is_empty()
        || !valid.is_match(tag)
        || !repo
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._/:[]".contains(&b))
        || repo.split('/').any(|part| matches!(part, "" | "." | ".."))
    {
        return Err(bad());
    }
    if let Some(digest) = digest {
        return valid_digest(digest)
            .then(|| image.to_owned())
            .ok_or_else(bad);
    }
    let (host, path) = match repo.split_once('/') {
        Some(("index.docker.io" | "docker.io", path)) => {
            let path = if path.contains('/') {
                path.to_owned()
            } else {
                format!("library/{path}")
            };
            ("registry-1.docker.io", path)
        }
        Some((host, path)) if host.contains(['.', ':']) || host == "localhost" => {
            (host, path.to_owned())
        }
        _ if repo.contains('/') => ("registry-1.docker.io", repo.into()),
        _ => ("registry-1.docker.io", format!("library/{repo}")),
    };
    let local = loopback_registry(host);
    let protocol = if local { "http" } else { "https" };
    let url = format!("{protocol}://{host}/v2/{path}/manifests/{tag}");
    let failure = |e: reqwest::Error| format!("resolving digest for {image}: {e}");
    let credentials = registry_credentials(host);
    let request = || client.head(&url).header("Accept", ACCEPT);
    let authenticated = if let Some((user, secret)) = &credentials {
        request().basic_auth(user, Some(secret))
    } else {
        request()
    };
    let mut res = authenticated.send().await.map_err(failure)?;
    if res.status() == StatusCode::UNAUTHORIZED {
        let challenge = res
            .headers()
            .get("www-authenticate")
            .and_then(|h| h.to_str().ok())
            .and_then(|h| {
                h.strip_prefix("Bearer ")
                    .or_else(|| h.strip_prefix("bearer "))
            })
            .ok_or_else(|| {
                format!("registry {host} did not offer Bearer authentication for {image}")
            })?;
        let params = Regex::new(r#"([a-z]+)="([^"]*)""#).unwrap();
        let param = |key| {
            params
                .captures_iter(challenge)
                .find(|p| &p[1] == key)
                .map(|p| p.get(2).unwrap().as_str())
        };
        let mut realm = param("realm")
            .and_then(|value| Url::parse(value).ok())
            .filter(|url| {
                url.scheme() == "https"
                    || (local
                        && Url::parse(&format!("http://{host}"))
                            .is_ok_and(|registry| url.host_str() == registry.host_str()))
            })
            .ok_or_else(|| format!("registry {host} returned an invalid authentication realm"))?;
        realm
            .query_pairs_mut()
            .append_pair("scope", &format!("repository:{path}:pull"));
        if let Some(service) = param("service") {
            realm.query_pairs_mut().append_pair("service", service);
        }
        let token_request = client.get(realm);
        let token_request = if let Some((user, secret)) = &credentials {
            token_request.basic_auth(user, Some(secret))
        } else {
            token_request
        };
        let body = token_request
            .send()
            .await
            .map_err(failure)?
            .error_for_status()
            .map_err(failure)?
            .text()
            .await
            .map_err(failure)?;
        let token: Value = serde_json::from_str(&body)
            .map_err(|_| format!("invalid token response from {host}"))?;
        let token = token["token"]
            .as_str()
            .or_else(|| token["access_token"].as_str())
            .ok_or_else(|| format!("registry {host} returned no pull token for {image}"))?;
        res = request().bearer_auth(token).send().await.map_err(failure)?;
    }
    let res = res.error_for_status().map_err(failure)?;
    let digest = res
        .headers()
        .get("docker-content-digest")
        .and_then(|h| h.to_str().ok())
        .filter(|digest| valid_digest(digest))
        .ok_or_else(|| format!("registry {host} did not return a SHA-256 digest for {image}"))?;
    Ok(format!("{image}@{digest}"))
}

fn registry_credentials(host: &str) -> Option<(String, String)> {
    let config_dir = std::env::var_os("DOCKER_CONFIG")
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".docker")))?;
    let raw = std::fs::read(config_dir.join("config.json")).ok()?;
    let cfg: Value = serde_json::from_slice(&raw).ok()?;
    let keys = if host == "registry-1.docker.io" || host == "docker.io" {
        vec![
            "https://index.docker.io/v1/".to_owned(),
            "docker.io".into(),
            host.into(),
        ]
    } else {
        vec![
            host.into(),
            format!("https://{host}"),
            format!("http://{host}"),
        ]
    };
    let helper = keys
        .iter()
        .find_map(|key| cfg["credHelpers"][key].as_str())
        .or_else(|| cfg["credsStore"].as_str())
        .filter(|name| {
            !name.is_empty()
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        });
    if let Some(helper) = helper {
        let mut command = Command::new(format!("docker-credential-{helper}"));
        command.arg("get");
        if let Ok(output) = capture(&mut command, Some(&keys[0]))
            && let Ok(credentials) = serde_json::from_str::<Value>(&output)
            && let (Some(user), Some(secret)) = (
                credentials["Username"].as_str(),
                credentials["Secret"].as_str(),
            )
        {
            return Some((user.into(), secret.into()));
        }
    }
    let encoded = keys
        .iter()
        .find_map(|key| cfg["auths"][key]["auth"].as_str())?;
    let decoded = String::from_utf8(STANDARD.decode(encoded).ok()?).ok()?;
    decoded
        .split_once(':')
        .map(|(user, secret)| (user.into(), secret.into()))
}
