//! What counts as wrong in the cluster, as kubbot's own checks see it.

use std::collections::BTreeMap;

use jiff::Timestamp;
use k8s_openapi::api::core::v1::{ContainerStatus, Pod};
use kube::api::DynamicObject;

use crate::commands::{cilium, kyverno};
use crate::firing::{Alert, DEBUG_ANNOTATION, Labels};
use crate::kubsage;
use crate::markdown::{MAX_LIST_BYTES, bullets};

/// Something wrong with an object, as `find` sees it.
pub struct Problem {
    /// Its identity: the check as `alertname`, and what it's about.
    pub labels: Labels,
    /// For people: the alert's text, under its `alertname` as rule alerts read.
    pub summary: String,
    /// For kubsage: the same problem as typed fields. `None` when kubsage can't diagnose it.
    pub details: Option<kubsage::Problem>,
}

impl Problem {
    /// It holds until the check no longer finds it. A warning, like the rules' that need a look
    /// but aren't an outage.
    pub fn alert(self, now: Timestamp) -> Alert {
        let mut labels = self.labels;
        labels.insert("severity".to_owned(), "warning".to_owned());
        let mut annotations = BTreeMap::from([("summary".to_owned(), self.summary)]);
        if let Some(details) = &self.details {
            let json = serde_json::to_string(details).expect("kubsage problems serialize");
            annotations.insert(DEBUG_ANNOTATION.to_owned(), json);
        }
        Alert {
            labels,
            annotations,
            starts_at: now,
        }
    }
}

/// `alertname` and the pairs with a value.
pub fn labels(alertname: &str, pairs: &[(&str, Option<&str>)]) -> Labels {
    let pairs = pairs
        .iter()
        .filter_map(|(name, value)| Some(((*name).to_owned(), (*value)?.to_owned())));
    [("alertname".to_owned(), alertname.to_owned())]
        .into_iter()
        .chain(pairs)
        .collect()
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
            labels: labels(
                "KyvernoPolicyFailure",
                &[
                    ("namespace", failure.namespace()),
                    ("policy", Some(failure.policy)),
                    ("rule", Some(failure.rule)),
                    ("resource", Some(&failure.resource())),
                ],
            ),
            summary: failure.line(),
            // kubsage reads the events of the report's namespace, so cluster reports can't be diagnosed.
            details: failure
                .namespace()
                .map(|namespace| kubsage::Problem::PolicyReport {
                    namespace: namespace.to_owned(),
                    policy: failure.policy.to_owned(),
                    rule: failure.rule.to_owned(),
                    resource: failure.resource(),
                    message: failure.message.to_owned(),
                }),
        })
        .collect()
}

/// A network policy Cilium rejected, so it enforces nothing.
pub fn invalid_policies(policy: &DynamicObject) -> Vec<Problem> {
    cilium::invalid(policy)
        .iter()
        .map(|invalid| Problem {
            labels: labels(
                "CiliumPolicyInvalid",
                &[
                    ("namespace", invalid.policy.metadata.namespace.as_deref()),
                    ("policy", invalid.policy.metadata.name.as_deref()),
                ],
            ),
            summary: invalid.line(),
            details: Some(kubsage::Problem::CiliumPolicy {
                namespace: invalid.policy.metadata.namespace.clone(),
                name: invalid.policy.metadata.name.clone().unwrap_or_default(),
                message: invalid.message.to_owned(),
            }),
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
                labels: labels(
                    "PodStuck",
                    &[
                        ("namespace", Some(namespace)),
                        ("pod", Some(name)),
                        ("container", Some(&container.name)),
                        ("reason", Some(reason)),
                    ],
                ),
                summary: format!(
                    "`{namespace}/{name}` container `{}`: {reason}{limit}",
                    container.name
                ),
                details: Some(kubsage::Problem::Container {
                    namespace: namespace.to_owned(),
                    pod: name.to_owned(),
                    container: container.name.clone(),
                    reason: reason.to_owned(),
                }),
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
                .map(|problem| problem.summary)
                .collect()
        };
        let oom = serde_json::json!({ "terminated": { "exitCode": 137, "reason": "OOMKilled" } });
        let waiting = |reason| serde_json::json!({ "waiting": { "reason": reason } });

        assert_eq!(
            lines(&pod(oom, waiting("ImagePullBackOff"))),
            [
                "`kyverno/reports-1` container `app`: OOMKilled, memory limit `128Mi`",
                "`kyverno/reports-1` container `sidecar`: ImagePullBackOff",
            ]
        );
        let stuck = stuck_containers(
            &pod(serde_json::json!({}), waiting("ImagePullBackOff")),
            &reasons,
        );
        assert_eq!(
            stuck[0].details,
            Some(kubsage::Problem::Container {
                namespace: "kyverno".to_owned(),
                pod: "reports-1".to_owned(),
                container: "sidecar".to_owned(),
                reason: "ImagePullBackOff".to_owned(),
            })
        );
        let healthy = serde_json::json!({ "terminated": { "exitCode": 0, "reason": "Completed" } });
        assert!(lines(&pod(healthy, waiting("ContainerCreating"))).is_empty());
    }

    #[test]
    fn diagnoses_only_namespaced_policy_failures() {
        use crate::commands::kyverno::test_report;

        let results = serde_json::json!([
            { "policy": "signed", "rule": "verify", "result": "fail", "message": "no signature" },
        ]);
        let mut report = test_report("a", &results);
        assert_eq!(
            policy_failures(&report)[0].details,
            Some(kubsage::Problem::PolicyReport {
                namespace: "piraeus".to_owned(),
                policy: "signed".to_owned(),
                rule: "verify".to_owned(),
                resource: "ReplicaSet piraeus/linstor-54997".to_owned(),
                message: "no signature".to_owned(),
            })
        );
        report.metadata.namespace = None;
        assert_eq!(policy_failures(&report)[0].details, None);
    }

    #[test]
    fn finds_invalid_policies() {
        use crate::commands::cilium::test_policy;

        let rejected = test_policy(None, Some(("False", "no rules")));
        let problems = invalid_policies(&rejected);
        assert_eq!(problems.len(), 1);
        assert_eq!(
            problems[0].summary,
            "clusterwide policy `default-deny` isn't enforced: no rules"
        );
        assert_eq!(
            problems[0].details,
            Some(kubsage::Problem::CiliumPolicy {
                namespace: None,
                name: "default-deny".to_owned(),
                message: "no rules".to_owned(),
            })
        );
        let valid = test_policy(
            Some("kubbot"),
            Some(("True", "Policy validation succeeded")),
        );
        assert!(invalid_policies(&valid).is_empty());
    }
}
