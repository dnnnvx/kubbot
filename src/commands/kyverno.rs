use kube::api::DynamicObject;

use super::{Command, Ctx, Reply, Run};
use crate::config::Feature;
use crate::markdown::{MAX_LIST_BYTES, bullets};

pub const COMMAND: Command = Command {
    name: "kyverno",
    usage: "!kyverno",
    summary: "policies failing in Kyverno's reports",
    ops_only: true,
    feature: Some(Feature::Kyverno),
    run: Run::Text(|ctx| Box::pin(run(ctx))),
};

async fn run(ctx: Ctx) -> Reply {
    Ok(render(&ctx.cluster.find_in_policy_reports(lines).await?))
}

/// One line per failure in `report`.
fn lines(report: &DynamicObject) -> Vec<String> {
    failures(report).iter().map(Failure::line).collect()
}

fn render(lines: &[String]) -> String {
    if lines.is_empty() {
        return "**Kyverno:** no failing policies.".to_owned();
    }
    format!(
        "**Kyverno:** {} failing\n\n{}",
        lines.len(),
        bullets(lines, MAX_LIST_BYTES)
    )
}

/// A `fail` or `error` result of a PolicyReport, on the resource the report is about.
struct Failure<'a> {
    outcome: Outcome,
    policy: &'a str,
    rule: &'a str,
    message: &'a str,
    report: &'a DynamicObject,
}

/// The results that need a look, as the `KyvernoPolicyFailure` rule counts them. `error` means
/// Kyverno couldn't evaluate the policy on that resource, so it isn't enforced there either.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Fail,
    Error,
}

impl Outcome {
    /// `None` for `pass`, `warn` and `skip`.
    fn parse(result: &str) -> Option<Self> {
        match result {
            "fail" => Some(Self::Fail),
            "error" => Some(Self::Error),
            _ => None,
        }
    }

    fn verb(self) -> &'static str {
        match self {
            Self::Fail => "fails",
            Self::Error => "errors",
        }
    }
}

impl Failure<'_> {
    fn line(&self) -> String {
        let policy = if self.rule == self.policy {
            self.policy.to_owned()
        } else {
            format!("{}/{}", self.policy, self.rule)
        };
        format!(
            "`{policy}` {} on {} `{}`: {}",
            self.outcome.verb(),
            self.scope("kind"),
            self.scoped_name(),
            self.message
        )
    }

    /// `namespace/name`, or just `name` for a cluster-scoped resource.
    fn scoped_name(&self) -> String {
        match self.scope("namespace") {
            "" => self.scope("name").to_owned(),
            namespace => format!("{namespace}/{}", self.scope("name")),
        }
    }

    fn scope(&self, field: &str) -> &str {
        self.report.data["scope"][field]
            .as_str()
            .unwrap_or_default()
    }
}

fn failures(report: &DynamicObject) -> Vec<Failure<'_>> {
    let results = report.data["results"].as_array();
    results
        .into_iter()
        .flatten()
        .filter_map(|result| {
            let outcome = Outcome::parse(result["result"].as_str()?)?;
            Some((outcome, result))
        })
        .map(|(outcome, result)| Failure {
            outcome,
            policy: result["policy"].as_str().unwrap_or_default(),
            rule: result["rule"].as_str().unwrap_or_default(),
            message: result["message"].as_str().unwrap_or_default(),
            report,
        })
        .collect()
}

#[cfg(test)]
fn test_report(uid: &str, results: &serde_json::Value) -> DynamicObject {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "wgpolicyk8s.io/v1alpha2",
        "kind": "PolicyReport",
        "metadata": { "name": uid, "namespace": "piraeus", "uid": uid },
        "scope": { "kind": "ReplicaSet", "namespace": "piraeus", "name": "linstor-54997" },
        "results": results,
    }))
    .unwrap()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn lists_failures_and_errors_only() {
        let report = test_report(
            "a",
            &json!([
                { "policy": "signed", "rule": "signed", "result": "fail", "message": "no signatures" },
                { "policy": "labels", "rule": "team", "result": "error", "message": "variable not found" },
                { "policy": "limits", "rule": "limits", "result": "pass", "message": "ok" },
                { "policy": "tags", "rule": "tags", "result": "warn", "message": "latest" },
            ]),
        );
        assert_eq!(
            render(&lines(&report)),
            "**Kyverno:** 2 failing\n\n\
             - `signed` fails on ReplicaSet `piraeus/linstor-54997`: no signatures\n\
             - `labels/team` errors on ReplicaSet `piraeus/linstor-54997`: variable not found"
        );
        assert_eq!(
            render(&lines(&test_report("b", &json!([])))),
            "**Kyverno:** no failing policies."
        );
    }
}
