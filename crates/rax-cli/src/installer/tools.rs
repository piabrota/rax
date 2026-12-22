//! Locate the Kubernetes tools or install pinned, verified binaries in the CLI cache.
use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
use std::time::Duration;

use sha2::{Digest, Sha256};

use super::Error;

static KUBECTL: OnceLock<Result<PathBuf, Error>> = OnceLock::new();
static KIND: OnceLock<Result<PathBuf, Error>> = OnceLock::new();

pub(super) fn kubectl() -> Result<Command, Error> {
    KUBECTL
        .get_or_init(|| locate(false))
        .as_ref()
        .map(Command::new)
        .map_err(Clone::clone)
}

pub(super) fn kind() -> Result<Command, Error> {
    KIND.get_or_init(|| locate(true))
        .as_ref()
        .map(Command::new)
        .map_err(Clone::clone)
}

fn executable(path: &Path) -> bool {
    path.metadata()
        .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
}

fn locate(kind: bool) -> Result<PathBuf, Error> {
    let name = if kind { "kind" } else { "kubectl" };
    if let Some(path) = std::env::var_os("PATH") {
        for path in std::env::split_paths(&path).map(|dir| dir.join(name)) {
            let compatible = || {
                Command::new(&path)
                    .arg("version")
                    .output()
                    .ok()
                    .is_some_and(|out| {
                        let version = String::from_utf8_lossy(&out.stdout);
                        let mut parts = version
                            .split_whitespace()
                            .nth(1)
                            .unwrap_or("")
                            .trim_start_matches('v')
                            .split('.');
                        matches!(
                            (
                                parts.next().and_then(|v| v.parse::<u32>().ok()),
                                parts.next().and_then(|v| v.parse::<u32>().ok())
                            ),
                            (Some(1..), _) | (Some(0), Some(32..))
                        )
                    })
            };
            if executable(&path) && (!kind || compatible()) {
                return Ok(path);
            }
        }
    }

    let os = match std::env::consts::OS {
        "linux" => "linux",
        "macos" => "darwin",
        other => return Err(format!("{name} must be installed on PATH for {other}")),
    };
    let arch = match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        other => return Err(format!("{name} must be installed on PATH for {other}")),
    };
    let checksum = match (kind, os, arch) {
        (true, "linux", "amd64") => {
            "50030de23cf40a18505f20426f6a8506bedf13c6e509244bd1fa9463721b0f54"
        }
        (true, "linux", _) => "b92cd615e97585de8ddade28ed5cd7feb4248d717c233eea5b03c37298900f5d",
        (true, "darwin", "amd64") => {
            "295ac6d0d634c9819c9907df45e3017d1f13166bd13c3404c45e79f7faa47498"
        }
        (true, _, _) => "dca67911095a110c2b5c36e26df6cac860c602033e456c0db47be498cdef1ebb",
        (false, "linux", "amd64") => {
            "123d8c8844f46b1244c547fffb3c17180c0c26dac9890589fe7e67763298748e"
        }
        (false, "linux", _) => "9f9d9c44a7b5264515ac9da5991584e2395bd50662e651132337e7b4d0c56f8f",
        (false, "darwin", "amd64") => {
            "06d7e9a3a26a326d43102c70b19f9d233db219d09890e558dbdc3647db732f06"
        }
        (false, _, _) => "4bcf268eacdc1d2df74e37d86f639f27ca7dea3ae185b7b452b73b9fb5ddc14e",
    };
    let cache = crate::tunnel::tunnel_dir()
        .map_err(|e| e.to_string())?
        .with_file_name("bin");
    fs::create_dir_all(&cache).map_err(|e| format!("creating {}: {e}", cache.display()))?;
    let dest = cache.join(name);
    if executable(&dest) && file_checksum(&dest).as_deref() == Ok(checksum) {
        return Ok(dest);
    }

    let url = if kind {
        format!("https://kind.sigs.k8s.io/dl/v0.32.0/kind-{os}-{arch}")
    } else {
        format!("https://dl.k8s.io/release/v1.36.0/bin/{os}/{arch}/kubectl")
    };
    eprintln!("==> Downloading {name} to {}...", dest.display());
    let bytes = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?
        .block_on(async {
            reqwest::Client::builder()
                .timeout(Duration::from_secs(120))
                .https_only(true)
                .build()?
                .get(url)
                .send()
                .await?
                .error_for_status()?
                .bytes()
                .await
        })
        .map_err(|e| format!("downloading {name}: {e}"))?;
    if format!("{:x}", Sha256::digest(&bytes)) != checksum {
        return Err(format!("downloaded {name} failed SHA-256 verification"));
    }
    let temporary = cache.join(format!(".{name}.{:016x}", rand::random::<u64>()));
    let mut file = fs::OpenOptions::new()
        .mode(0o700)
        .write(true)
        .create_new(true)
        .open(&temporary)
        .map_err(|e| format!("creating {}: {e}", temporary.display()))?;
    if let Err(e) = file
        .write_all(&bytes)
        .and_then(|_| fs::rename(&temporary, &dest))
    {
        let _ = fs::remove_file(temporary);
        return Err(format!("installing {name} to {}: {e}", dest.display()));
    }
    Ok(dest)
}

fn file_checksum(path: &Path) -> Result<String, Error> {
    let mut hasher = Sha256::new();
    let mut file = fs::File::open(path).map_err(|e| e.to_string())?;
    io::copy(&mut file, &mut hasher).map_err(|e| e.to_string())?;
    Ok(format!("{:x}", hasher.finalize()))
}
