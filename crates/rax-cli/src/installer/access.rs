use serde_json::{Value, json};
use serde_yaml_ng::Value as Yaml;

use super::{Error, Kube};

const SYSTEM: &str = "ate-system";
const POLICY: &str = "k8s-credential-provider-namespace-policy";
const PROVIDER: &str = "deployment/k8s-credential-provider";

pub(super) fn ensure_namespace(kube: &Kube, ns: &str) -> Result<(), Error> {
    kube.apply(
        &json!({
            "apiVersion": "v1",
            "kind": "Namespace",
            "metadata": {"name": ns, "labels": {"ate.dev/api-access": "true"}},
        })
        .to_string(),
    )
}

pub(super) fn seed_policy(kube: &Kube, ns: &str) -> Result<(), Error> {
    if kube.get(SYSTEM, "configmap", POLICY)?.is_some() {
        return Ok(());
    }
    let policy = update_policy("", ns, true)?.expect("adding a namespace to an empty policy");
    let doc = json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"namespace": SYSTEM, "name": POLICY},
        "data": {"namespace-policy.yaml": policy},
    });
    match kube.run(&["create", "-f", "-"], Some(&doc.to_string())) {
        Ok(_) => Ok(()),
        Err(err) if err.contains("(AlreadyExists)") => Ok(()),
        Err(err) => Err(err),
    }
}

pub(super) fn reconcile(kube: &Kube, ns: &str, add: bool) -> Result<(), Error> {
    if add {
        ensure_namespace(kube, ns)?;
    }

    for (name, flag, entry) in [
        (
            "ate-api-server",
            "--authz-bootstrap-owners=",
            format!("system:serviceaccount:{ns}:ax-server"),
        ),
        (
            "atenet-router",
            "--ingress-allowed-spiffe-ids=",
            format!("spiffe://cluster.local/ns/{ns}/sa/ax-server"),
        ),
    ] {
        let Some(dep) = kube.get(SYSTEM, "deployment", name)? else {
            if add {
                return Err(format!(
                    "deployment/{name} is missing from {SYSTEM}. Install Agent Substrate first."
                ));
            }
            continue;
        };
        let args = dep
            .pointer("/spec/template/spec/containers")
            .and_then(Value::as_array)
            .and_then(|containers| containers.iter().find(|c| c["name"] == name))
            .ok_or_else(|| format!("container {name} missing from deployment/{name}"))?;
        let orig = args["args"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>();
        if let Some(updated) = update_csv(&orig, flag, &entry, add) {
            let patch = json!({
                "metadata": {"resourceVersion": dep["metadata"]["resourceVersion"]},
                "spec": {"template": {"spec": {"containers": [{"name": name, "args": updated}]}}},
            });
            kube.run(
                &[
                    "-n",
                    SYSTEM,
                    "patch",
                    "deployment",
                    name,
                    "--type=strategic",
                    "-p",
                    &patch.to_string(),
                ],
                None,
            )?;
            kube.rollout(SYSTEM, &format!("deployment/{name}"))?;
        }
    }

    if let Some(cm) = kube.get(SYSTEM, "configmap", POLICY)? {
        let raw = cm["data"]["namespace-policy.yaml"].as_str().unwrap_or("");
        if let Some(updated) = update_policy(raw, ns, add)? {
            let patch = json!({
                "metadata": {"resourceVersion": cm["metadata"]["resourceVersion"]},
                "data": {"namespace-policy.yaml": updated},
            });
            kube.run(
                &[
                    "-n",
                    SYSTEM,
                    "patch",
                    "configmap",
                    POLICY,
                    "--type=merge",
                    "-p",
                    &patch.to_string(),
                ],
                None,
            )?;
            if kube
                .get(SYSTEM, "deployment", "k8s-credential-provider")?
                .is_some()
            {
                kube.run(&["-n", SYSTEM, "rollout", "restart", PROVIDER], None)?;
                kube.rollout(SYSTEM, PROVIDER)?;
            }
        }
    }

    if !add && kube.get(ns, "namespace", ns)?.is_some() {
        kube.run(&["label", "namespace", ns, "ate.dev/api-access-"], None)?;
    }
    Ok(())
}

fn update_csv(args: &[&str], prefix: &str, entry: &str, add: bool) -> Option<Vec<String>> {
    let mut values = Vec::new();
    for value in args
        .iter()
        .filter_map(|arg| arg.strip_prefix(prefix))
        .flat_map(|csv| csv.split(','))
        .map(str::trim)
        .filter(|item| !item.is_empty())
    {
        if !values.contains(&value) {
            values.push(value);
        }
    }
    if values.contains(&entry) == add {
        return None;
    }
    if add {
        values.push(entry);
    } else {
        values.retain(|value| *value != entry);
    }
    let mut result: Vec<_> = args
        .iter()
        .filter(|arg| !arg.starts_with(prefix))
        .map(|arg| (*arg).to_owned())
        .collect();
    if !values.is_empty() {
        result.push(format!("{prefix}{}", values.join(",")));
    }
    Some(result)
}

fn update_policy(raw: &str, ns: &str, add: bool) -> Result<Option<String>, Error> {
    let selector = serde_yaml_ng::to_value(json!({"matchLabels": {"ax.io/credential": "true"}}))
        .map_err(|e| e.to_string())?;
    let mut doc: Yaml = if raw.trim().is_empty() {
        serde_yaml_ng::to_value(json!({"policies": []})).map_err(|e| e.to_string())?
    } else {
        serde_yaml_ng::from_str(raw).map_err(|e| format!("reading namespace-policy.yaml: {e}"))?
    };
    let map = doc
        .as_mapping_mut()
        .ok_or("namespace-policy.yaml must be a mapping")?;
    let policies = map
        .entry(Yaml::String("policies".into()))
        .or_insert_with(|| Yaml::Sequence(vec![]))
        .as_sequence_mut()
        .ok_or("namespace-policy.yaml: expected a policies list")?;
    let target = policies
        .iter_mut()
        .find(|p| p["atespace"].as_str() == Some("default") && p["secretSelector"] == selector);
    let mut changed = false;
    if let Some(target) = target {
        let namespaces = target
            .as_mapping_mut()
            .unwrap()
            .entry(Yaml::String("allowedNamespaces".into()))
            .or_insert_with(|| Yaml::Sequence(vec![]))
            .as_sequence_mut()
            .ok_or("namespace-policy.yaml: expected an allowedNamespaces list")?;
        if add {
            for value in [ns, "default"] {
                if !namespaces.iter().any(|v| v.as_str() == Some(value)) {
                    namespaces.push(Yaml::String(value.into()));
                    changed = true;
                }
            }
        } else if ns != "default" {
            let old_len = namespaces.len();
            namespaces.retain(|v| v.as_str() != Some(ns));
            changed = namespaces.len() != old_len;
        }
    } else if add {
        let namespaces = if ns == "default" {
            vec![ns]
        } else {
            vec![ns, "default"]
        };
        policies.push(
            serde_yaml_ng::to_value(json!({
                "atespace": "default", "allowedNamespaces": namespaces, "secretSelector": selector,
            }))
            .map_err(|e| e.to_string())?,
        );
        changed = true;
    }
    changed
        .then(|| serde_yaml_ng::to_string(&doc).map_err(|e| e.to_string()))
        .transpose()
}
