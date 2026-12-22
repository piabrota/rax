//! Actor templates for task actors.

use std::collections::BTreeMap;

use rax_api::v1alpha1::ResourcesSpec;
use rax_api::{parse_cpu_millicores, parse_memory_bytes};

use crate::ateapi::{
    ActorTemplate, Capabilities, Container, DurableDirVolumeSource, EnvVar, HttpGetAction,
    ImageVolumeSource, ResourceMetadata, ResourceRequirements, Resources, SecurityContext,
    SnapshotConfig, SnapshotFidelity, SystemInfoDataSource, SystemInfoVolumeSource,
    TrustBundleDataSource, Volume, VolumeMount, WakeupProbe,
};

/// The trust bundles every task sandbox gets at
/// [`rax_api::EGRESS_TRUST_BUNDLE_PATH`]: the egress gateway's TLS
/// interceptor and Substrate's built-in public roots.
pub const EGRESS_TRUST_BUNDLES: [&str; 2] = ["egress-mitm.ate.dev", "system-roots.ate.dev"];

/// The command the guest container runs when a template names none.
pub const DEFAULT_GUEST_COMMAND: &str = "/usr/local/bin/ax-runner";

/// The name of the read-only image volume that carries the runner when a
/// template mounts one.
pub const RUNNER_VOLUME_NAME: &str = "ax-runner";
/// The CPU limit (1 core) for a task that sets none.
pub const DEFAULT_CPU_MILLICORES: i64 = 1000;
/// The memory limit (512 MiB) for a task that sets none.
pub const DEFAULT_MEMORY_BYTES: i64 = 512 << 20;

/// Translates a profile's resource limits into a template's resources.
/// Substrate sizes a sandbox by limits alone. Returns `None` when no limit is set, so the template gets
/// the default limits; a limit that does not parse keeps its default.
pub fn resource_limits(reqs: Option<&ResourcesSpec>) -> Option<ResourceRequirements> {
    let limits = reqs.and_then(|r| r.limits.as_ref())?;
    if limits.cpu.is_empty() && limits.memory.is_empty() {
        return None;
    }
    let mut out = Resources {
        cpu_millicores: DEFAULT_CPU_MILLICORES,
        memory_bytes: DEFAULT_MEMORY_BYTES,
    };
    if let Ok(cpu) = parse_cpu_millicores(&limits.cpu) {
        out.cpu_millicores = cpu;
    }
    if let Ok(mem) = parse_memory_bytes(&limits.memory) {
        out.memory_bytes = mem;
    }
    Some(ResourceRequirements { limits: Some(out) })
}

/// Builds the template every task actor runs from: one `guest` container
/// with a `/readyz` wakeup probe, a durable `/workspace` volume and the egress
/// trust bundle, snapshotted at volume fidelity. Empty arguments take their defaults, and
/// missing resource limits take [`DEFAULT_CPU_MILLICORES`] and
/// [`DEFAULT_MEMORY_BYTES`].
///
/// `snapshots_bucket` sets the template's own snapshot storage location.
/// Substrate rejects a non-empty one (`storage_location: Forbidden`) unless
/// the cluster enables the `PerTemplateSnapshotLocation` preview feature
/// gate; leaving it empty uses Substrate's cluster-wide snapshot location.
pub fn build_actor_template(
    atespace: &str,
    name: &str,
    image: &str,
    env: &BTreeMap<String, String>,
    command: &[String],
    snapshots_bucket: &str,
    resources: Option<&ResourceRequirements>,
) -> ActorTemplate {
    let atespace = if atespace.is_empty() {
        "default"
    } else {
        atespace
    };
    let command = if command.is_empty() {
        vec![DEFAULT_GUEST_COMMAND.to_owned()]
    } else {
        command.to_vec()
    };
    let limits = resources.and_then(|r| r.limits.as_ref());
    let cpu_millicores = limits
        .map(|l| l.cpu_millicores)
        .filter(|&c| c > 0)
        .unwrap_or(DEFAULT_CPU_MILLICORES);
    let memory_bytes = limits
        .map(|l| l.memory_bytes)
        .filter(|&m| m > 0)
        .unwrap_or(DEFAULT_MEMORY_BYTES);

    let (bundle_dir, bundle_file) = rax_api::EGRESS_TRUST_BUNDLE_PATH
        .rsplit_once('/')
        .expect("the trust bundle path is absolute");

    ActorTemplate {
        metadata: Some(ResourceMetadata {
            atespace: atespace.to_owned(),
            name: name.to_owned(),
            ..Default::default()
        }),
        containers: vec![Container {
            name: "guest".to_owned(),
            image: image.to_owned(),
            command,
            env: env
                .iter()
                .map(|(name, value)| EnvVar {
                    name: name.clone(),
                    value: value.clone(),
                })
                .collect(),
            wakeup_probe: Some(WakeupProbe {
                http_get: Some(HttpGetAction {
                    path: "/readyz".to_owned(),
                    port: 80,
                }),
                ..Default::default()
            }),
            security_context: Some(SecurityContext {
                capabilities: Some(Capabilities {
                    add: vec!["SETUID".into(), "SETGID".into(), "CHOWN".into()],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            volume_mounts: vec![
                VolumeMount {
                    name: "workspace".to_owned(),
                    mount_path: "/workspace".to_owned(),
                },
                VolumeMount {
                    name: "egress-trust-bundle".to_owned(),
                    mount_path: bundle_dir.to_owned(),
                },
            ],
            ..Default::default()
        }],
        volumes: vec![
            Volume {
                name: "workspace".to_owned(),
                durable_dir: Some(DurableDirVolumeSource {}),
                ..Default::default()
            },
            // Mounted for every task, with or without a gateway, so that TLS
            // verifies whether or not something on the way out intercepts it.
            Volume {
                name: "egress-trust-bundle".to_owned(),
                system_info: Some(SystemInfoVolumeSource {
                    data_sources: vec![SystemInfoDataSource {
                        trust_bundle: Some(TrustBundleDataSource {
                            names: EGRESS_TRUST_BUNDLES.map(String::from).to_vec(),
                            path: bundle_file.to_owned(),
                        }),
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            },
        ],
        snapshot_config: Some(SnapshotConfig {
            storage_location: snapshots_bucket.to_owned(),
            preferred_fidelity: SnapshotFidelity::Volumes as i32,
            ..Default::default()
        }),
        resources: Some(ResourceRequirements {
            limits: Some(Resources {
                cpu_millicores,
                memory_bytes,
            }),
        }),
        ..Default::default()
    }
}

/// Makes `tmpl`'s container run the runner from `image`, a digest-pinned
/// runner volume image, instead of the runner baked into the container image.
/// Substrate mounts the image read-only at [`rax_api::RUNNER_MOUNT_PATH`], so
/// the container image needs no RAX binaries. An empty image leaves the
/// template unchanged.
pub fn mount_runner_volume(tmpl: &mut ActorTemplate, image: &str) {
    if image.is_empty() {
        return;
    }
    tmpl.volumes.push(Volume {
        name: RUNNER_VOLUME_NAME.to_owned(),
        image: Some(ImageVolumeSource {
            reference: image.to_owned(),
        }),
        ..Default::default()
    });
    for c in &mut tmpl.containers {
        c.command = vec![format!("{}/rax-runner", rax_api::RUNNER_MOUNT_PATH)];
        c.volume_mounts.push(VolumeMount {
            name: RUNNER_VOLUME_NAME.to_owned(),
            mount_path: rax_api::RUNNER_MOUNT_PATH.to_owned(),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rax_api::v1alpha1::ResourceList;

    #[test]
    fn builds_the_task_template() {
        let env = BTreeMap::from([("FOO".to_owned(), "BAR".to_owned())]);
        let tmpl = build_actor_template("", "test-tmpl", "img", &env, &[], "", None);
        let meta = tmpl.metadata.as_ref().unwrap();
        assert_eq!(meta.atespace, "default");
        assert_eq!(meta.name, "test-tmpl");
        assert_eq!(tmpl.containers.len(), 1);
        let c = &tmpl.containers[0];
        assert_eq!(c.name, "guest");
        assert_eq!(c.image, "img");
        assert_eq!(c.command, [DEFAULT_GUEST_COMMAND]);
        assert_eq!(
            c.env,
            [EnvVar {
                name: "FOO".into(),
                value: "BAR".into()
            }]
        );
        let probe = c.wakeup_probe.as_ref().unwrap().http_get.as_ref().unwrap();
        assert_eq!((probe.path.as_str(), probe.port), ("/readyz", 80));
        assert_eq!(c.volume_mounts[0].mount_path, "/workspace");
        assert!(tmpl.volumes[0].durable_dir.is_some());
        // Every task trusts the egress gateway's interceptor and the public
        // roots, at the path the runner points its CA variables at.
        assert_eq!(c.volume_mounts[1].name, "egress-trust-bundle");
        assert_eq!(
            c.volume_mounts[1].mount_path,
            "/run/ate/egress-trust-bundle"
        );
        let bundle = tmpl.volumes[1].system_info.as_ref().unwrap().data_sources[0]
            .trust_bundle
            .as_ref()
            .unwrap();
        assert_eq!(
            bundle.names,
            ["egress-mitm.ate.dev", "system-roots.ate.dev"]
        );
        assert_eq!(bundle.path, "trust-bundle.pem");
        let snap = tmpl.snapshot_config.as_ref().unwrap();
        // Empty by default, so Substrate 1.0 uses its cluster-wide location.
        assert_eq!(snap.storage_location, "");
        assert_eq!(snap.preferred_fidelity, SnapshotFidelity::Volumes as i32);

        // An explicit bucket is the template's location.
        let tmpl = build_actor_template(
            "",
            "test-tmpl",
            "img",
            &BTreeMap::new(),
            &[],
            "gs://ate-snapshots/ax/",
            None,
        );
        assert_eq!(
            tmpl.snapshot_config.unwrap().storage_location,
            "gs://ate-snapshots/ax/"
        );
    }

    fn limits(cpu: i64, memory: i64) -> ResourceRequirements {
        ResourceRequirements {
            limits: Some(Resources {
                cpu_millicores: cpu,
                memory_bytes: memory,
            }),
        }
    }

    #[test]
    fn mounts_the_runner_volume() {
        let mut tmpl = build_actor_template("default", "t", "img", &BTreeMap::new(), &[], "", None);
        assert_eq!(tmpl.containers[0].command, [DEFAULT_GUEST_COMMAND]);
        mount_runner_volume(&mut tmpl, "runner@sha256:abc");
        assert_eq!(
            tmpl.volumes
                .last()
                .unwrap()
                .image
                .as_ref()
                .unwrap()
                .reference,
            "runner@sha256:abc"
        );
        assert_eq!(tmpl.containers[0].command, ["/opt/ax/rax-runner"]);
        assert!(
            tmpl.containers[0]
                .volume_mounts
                .iter()
                .any(|m| m.name == RUNNER_VOLUME_NAME && m.mount_path == "/opt/ax")
        );
        // An empty image leaves the template alone.
        let before = tmpl.clone();
        mount_runner_volume(&mut tmpl, "");
        assert_eq!(tmpl, before);
    }

    #[test]
    fn translates_resource_limits() {
        let spec = |cpu: &str, memory: &str| ResourcesSpec {
            limits: Some(ResourceList {
                cpu: cpu.into(),
                memory: memory.into(),
            }),
        };
        assert_eq!(resource_limits(None), None);
        assert_eq!(resource_limits(Some(&ResourcesSpec::default())), None);
        assert_eq!(resource_limits(Some(&spec("", ""))), None);
        assert_eq!(
            resource_limits(Some(&spec("2", ""))),
            Some(limits(2000, DEFAULT_MEMORY_BYTES))
        );
        assert_eq!(
            resource_limits(Some(&spec("", "4Gi"))),
            Some(limits(DEFAULT_CPU_MILLICORES, 4 << 30))
        );
        assert_eq!(
            resource_limits(Some(&spec("2", "4Gi"))),
            Some(limits(2000, 4 << 30))
        );
    }

    #[test]
    fn template_carries_limits_or_defaults() {
        let env = BTreeMap::new();
        let want = limits(2000, 4 << 30);
        let image = "ghcr.io/my-org/agent@sha256:abc";
        let tmpl = build_actor_template("default", "t", image, &env, &[], "", Some(&want));
        assert_eq!(tmpl.resources, Some(want));
        let tmpl = build_actor_template("default", "t", image, &env, &[], "", None);
        assert_eq!(
            tmpl.resources,
            Some(limits(DEFAULT_CPU_MILLICORES, DEFAULT_MEMORY_BYTES))
        );
    }
}
