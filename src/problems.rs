//! What counts as wrong in the cluster, shared by the alerts and `!problems`.

use k8s_openapi::api::core::v1::{ContainerStatus, Pod};
use kube::api::{DynamicObject, ListParams};

use crate::cluster::{self, Cluster, UNFINISHED_PODS};
use crate::commands::{cilium, kyverno};
use crate::config::Feature;
use crate::markdown::{MAX_LIST_BYTES, bullets};

/// Something wrong with an object, as `find` sees it.
pub struct Problem {
    /// Tells it apart from the object's other problems, e.g. the policy and rule.
    pub key: String,
    pub line: String,
}

/// Every problem in the cluster right now.
pub async fn current(cluster: &Cluster) -> anyhow::Result<Vec<Problem>> {
    let mut found = Vec::new();
    if cluster.enabled(Feature::Kyverno) {
        found.extend(cluster.find_in_policy_reports(policy_failures).await?);
    }
    if cluster.enabled(Feature::Cilium) {
        found.extend(cluster.find_in_network_policies(invalid_policies).await?);
    }
    if cluster.enabled(Feature::Pods) {
        let pods = ListParams::default().fields(UNFINISHED_PODS);
        let reasons = &cluster.pod_stuck_reasons;
        let stuck =
            cluster::find_in(&cluster.pods(), pods, |pod| stuck_containers(pod, reasons)).await?;
        found.extend(stuck);
    }
    Ok(found)
}

/// One message listing `lines` under `title`.
pub fn summary(title: &str, lines: &[String]) -> String {
    format!(
        "**{title}:** {}\n\n{}",
        lines.len(),
        bullets(lines, MAX_LIST_BYTES)
    )
}

/// The failing policies of a PolicyReport.
pub fn policy_failures(report: &DynamicObject) -> Vec<Problem> {
    kyverno::failures(report)
        .iter()
        .map(|failure| Problem {
            key: format!("{}/{}", failure.policy, failure.rule),
            line: format!("🛡️ **Kyverno:** {}", failure.line()),
        })
        .collect()
}

/// A network policy Cilium rejected, so it enforces nothing.
pub fn invalid_policies(policy: &DynamicObject) -> Vec<Problem> {
    cilium::invalid(policy)
        .iter()
        .map(|invalid| Problem {
            key: "Valid".to_owned(),
            line: format!("🧱 **Cilium:** {}", invalid.line()),
        })
        .collect()
}

/// The containers of a pod that were OOM-killed or wait for one of `reasons`.
pub fn stuck_containers(pod: &Pod, reasons: &[String]) -> Vec<Problem> {
    let Some(status) = &pod.status else {
        return Vec::new();
    };
    let namespace = pod.metadata.namespace.as_deref().unwrap_or_default();
    let name = pod.metadata.name.as_deref().unwrap_or_default();
    let containers = status.container_statuses.iter().flatten();
    let init_containers = status.init_container_statuses.iter().flatten();
    containers
        .chain(init_containers)
        .filter_map(|container| {
            let reason = stuck_reason(container, reasons)?;
            let limit = match reason {
                "OOMKilled" => memory_limit(pod, &container.name)
                    .map(|limit| format!(", memory limit `{limit}`"))
                    .unwrap_or_default(),
                _ => String::new(),
            };
            Some(Problem {
                key: format!("{}/{reason}", container.name),
                line: format!(
                    "💥 **Pod:** `{namespace}/{name}` container `{}`: {reason}{limit}",
                    container.name
                ),
            })
        })
        .collect()
}

/// An OOM kill wins: it's the cause of the crash loop that usually follows.
fn stuck_reason<'a>(container: &'a ContainerStatus, reasons: &[String]) -> Option<&'a str> {
    let oom_killed = [&container.state, &container.last_state]
        .iter()
        .filter_map(|state| state.as_ref()?.terminated.as_ref()?.reason.as_deref())
        .any(|reason| reason == "OOMKilled");
    if oom_killed {
        return Some("OOMKilled");
    }
    let waiting = container
        .state
        .as_ref()?
        .waiting
        .as_ref()?
        .reason
        .as_deref()?;
    reasons
        .iter()
        .any(|reason| reason == waiting)
        .then_some(waiting)
}

fn memory_limit<'a>(pod: &'a Pod, container: &str) -> Option<&'a str> {
    let spec = pod.spec.as_ref()?;
    let init_containers = spec.init_containers.iter().flatten();
    let found = spec
        .containers
        .iter()
        .chain(init_containers)
        .find(|spec| spec.name == container)?;
    let limits = found.resources.as_ref()?.limits.as_ref()?;
    Some(&limits.get("memory")?.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_stuck_containers() {
        let pod = |app: serde_json::Value, sidecar: serde_json::Value| -> Pod {
            serde_json::from_value(serde_json::json!({
                "metadata": { "name": "reports-1", "namespace": "kyverno", "uid": "p" },
                "spec": { "containers": [
                    { "name": "app", "resources": { "limits": { "memory": "128Mi" } } },
                    { "name": "sidecar" },
                ] },
                "status": { "containerStatuses": [
                    { "name": "app", "image": "", "imageID": "", "ready": false, "restartCount": 3, "lastState": app },
                    { "name": "sidecar", "image": "", "imageID": "", "ready": false, "restartCount": 0, "state": sidecar },
                ] },
            }))
            .unwrap()
        };
        let reasons = ["ImagePullBackOff".to_owned()];
        let lines = |pod: &Pod| -> Vec<String> {
            stuck_containers(pod, &reasons)
                .into_iter()
                .map(|problem| problem.line)
                .collect()
        };
        let oom = serde_json::json!({ "terminated": { "exitCode": 137, "reason": "OOMKilled" } });
        let waiting = |reason| serde_json::json!({ "waiting": { "reason": reason } });

        assert_eq!(
            lines(&pod(oom, waiting("ImagePullBackOff"))),
            [
                "💥 **Pod:** `kyverno/reports-1` container `app`: OOMKilled, memory limit `128Mi`",
                "💥 **Pod:** `kyverno/reports-1` container `sidecar`: ImagePullBackOff",
            ]
        );
        let healthy = serde_json::json!({ "terminated": { "exitCode": 0, "reason": "Completed" } });
        assert!(lines(&pod(healthy, waiting("ContainerCreating"))).is_empty());
    }

    #[test]
    fn finds_invalid_policies() {
        use crate::commands::cilium::test_policy;

        let rejected = test_policy(None, Some(("False", "no rules")));
        let problems = invalid_policies(&rejected);
        assert_eq!(problems.len(), 1);
        assert_eq!(
            problems[0].line,
            "🧱 **Cilium:** clusterwide policy `default-deny` isn't enforced: no rules"
        );
        let valid = test_policy(
            Some("kubbot"),
            Some(("True", "Policy validation succeeded")),
        );
        assert!(invalid_policies(&valid).is_empty());
    }
}
