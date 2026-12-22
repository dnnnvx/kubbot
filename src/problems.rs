//! What counts as wrong in the cluster, as kubbot's own checks see it.

use std::collections::BTreeMap;

use jiff::Timestamp;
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

#[cfg(test)]
mod tests {
    use super::*;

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
