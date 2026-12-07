use kube::api::DynamicObject;

use super::{Command, Ctx, Reply, Run};
use crate::cluster::condition;
use crate::config::Feature;
use crate::markdown::{MAX_LIST_BYTES, bullets};

pub const COMMAND: Command = Command {
    name: "cilium",
    usage: "!cilium",
    summary: "network policies Cilium rejected, which enforce nothing",
    ops_only: true,
    feature: Some(Feature::Cilium),
    run: Run::Text(|ctx| Box::pin(run(ctx))),
};

async fn run(ctx: Ctx) -> Reply {
    Ok(render(&ctx.cluster.find_in_network_policies(lines).await?))
}

fn lines(policy: &DynamicObject) -> Vec<String> {
    invalid(policy).iter().map(Invalid::line).collect()
}

fn render(lines: &[String]) -> String {
    if lines.is_empty() {
        return "**Cilium:** every network policy is valid.".to_owned();
    }
    format!(
        "**Cilium:** {} invalid\n\n{}",
        lines.len(),
        bullets(lines, MAX_LIST_BYTES)
    )
}

/// A network policy whose `Valid` condition is `False`. Cilium skips it entirely, so it
/// enforces nothing, while kube-apiserver and Flux accept it without complaint.
pub struct Invalid<'a> {
    pub policy: &'a DynamicObject,
    pub message: &'a str,
}

impl Invalid<'_> {
    pub fn line(&self) -> String {
        let name = self.policy.metadata.name.as_deref().unwrap_or_default();
        // Listed items don't always carry their kind; only the namespaced kind has a namespace.
        let policy = match self.policy.metadata.namespace.as_deref() {
            Some(namespace) => format!("policy `{namespace}/{name}`"),
            None => format!("clusterwide policy `{name}`"),
        };
        format!("{policy} isn't enforced: {}", self.message)
    }
}

/// `None` while Cilium hasn't judged the policy yet (no status, or `Unknown`).
pub fn invalid(policy: &DynamicObject) -> Option<Invalid<'_>> {
    let valid = condition(policy, "Valid")?;
    (valid.status == "False").then_some(Invalid {
        policy,
        message: valid.message,
    })
}

#[cfg(test)]
pub fn test_policy(namespace: Option<&str>, valid: Option<(&str, &str)>) -> DynamicObject {
    let mut policy = serde_json::json!({
        "apiVersion": "cilium.io/v2",
        "metadata": { "name": "default-deny", "namespace": namespace, "uid": "u" },
        "spec": {},
    });
    if let Some((status, message)) = valid {
        policy["status"] = serde_json::json!({ "conditions": [
            { "type": "Valid", "status": status, "message": message },
        ] });
    }
    serde_json::from_value(policy).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    const REJECTED: &str =
        "rule must have at least one of Ingress, IngressDeny, Egress, EgressDeny";

    #[test]
    fn lists_rejected_policies_only() {
        let clusterwide = test_policy(None, Some(("False", REJECTED)));
        let namespaced = test_policy(Some("llama-cpp"), Some(("False", REJECTED)));
        assert_eq!(
            render(&[lines(&clusterwide), lines(&namespaced)].concat()),
            format!(
                "**Cilium:** 2 invalid\n\n\
                 - clusterwide policy `default-deny` isn't enforced: {REJECTED}\n\
                 - policy `llama-cpp/default-deny` isn't enforced: {REJECTED}"
            )
        );
    }

    #[test]
    fn valid_or_unjudged_policies_are_fine() {
        for valid in [
            Some(("True", "Policy validation succeeded")),
            Some(("Unknown", "")),
            None,
        ] {
            assert!(
                invalid(&test_policy(Some("kubbot"), valid)).is_none(),
                "{valid:?}"
            );
        }
        assert_eq!(render(&[]), "**Cilium:** every network policy is valid.");
    }
}
