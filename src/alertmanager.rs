//! Alertmanager's API: where the bot's own checks send their alerts, and what `!problems` lists.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::Context;
use jiff::Timestamp;
use serde::Deserialize;
use tracing::warn;

use crate::firing::{DEBUG_ANNOTATION, Labels, Postable};
use crate::kubsage::Problem;

/// Always firing while the pipeline works: a heartbeat, never a problem.
pub const WATCHDOG: &str = "Watchdog";

#[derive(Clone)]
pub struct Alertmanager {
    http: reqwest::Client,
    url: String,
}

/// An alert as Alertmanager's API and webhook both give it.
#[derive(Debug, Deserialize)]
pub struct Alert {
    pub labels: Labels,
    #[serde(default)]
    pub annotations: BTreeMap<String, String>,
    #[serde(rename = "startsAt")]
    pub starts_at: Timestamp,
}

/// A group as `/api/v2/alerts/groups` gives it: its labels are the message's identity.
#[derive(Deserialize)]
struct Group {
    labels: Labels,
    alerts: Vec<Alert>,
}

impl Alertmanager {
    /// Fails only if the HTTP client can't be built, which is a startup bug.
    pub fn new(url: &str) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self {
            http,
            url: url.trim_end_matches('/').to_owned(),
        })
    }

    /// Alertmanager answers 200 once it has them; it groups, notifies and repeats them from there.
    pub async fn send(&self, alerts: &[Postable<'_>]) -> anyhow::Result<()> {
        if alerts.is_empty() {
            return Ok(());
        }
        let body = serde_json::to_vec(alerts).context("encoding alerts")?;
        self.http
            .post(format!("{}/api/v2/alerts", self.url))
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .context("sending alerts to Alertmanager")?;
        Ok(())
    }

    /// What Matrix was told about and nobody muted: silenced and inhibited alerts are left out,
    /// and so is the Watchdog.
    pub async fn firing(&self) -> anyhow::Result<Vec<Alert>> {
        let alerts: Vec<Alert> = self.get("alerts").await?;
        Ok(alerts
            .into_iter()
            .filter(|alert| alert.name() != WATCHDOG)
            .collect())
    }

    /// The alerts of the group labelled `group` that fire now and nobody muted, oldest first:
    /// `!debug <n>` counts in this order, so a later resolve shifts only the ones after it.
    /// Matched on the group's exact labels: a group without `namespace` is not every namespace's.
    pub async fn firing_in(&self, group: &Labels) -> anyhow::Result<Vec<Alert>> {
        Ok(of_group(self.get("alerts/groups").await?, group))
    }

    async fn get<T: serde::de::DeserializeOwned>(&self, path: &str) -> anyhow::Result<T> {
        let url = format!(
            "{}/api/v2/{path}?active=true&silenced=false&inhibited=false",
            self.url
        );
        let body = self
            .http
            .get(url)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .context("asking Alertmanager for its alerts")?
            .bytes()
            .await
            .context("reading Alertmanager's alerts")?;
        serde_json::from_slice(&body).context("parsing Alertmanager's alerts")
    }
}

/// One route can hold groups with the same labels (one per receiver): they are one message.
fn of_group(groups: Vec<Group>, group: &Labels) -> Vec<Alert> {
    let mut alerts: Vec<Alert> = groups
        .into_iter()
        .filter(|found| found.labels == *group)
        .flat_map(|found| found.alerts)
        .collect();
    alerts.sort_by(|a, b| (a.starts_at, &a.labels).cmp(&(b.starts_at, &b.labels)));
    alerts
}

impl Alert {
    pub fn name(&self) -> &str {
        self.labels.get("alertname").map_or("Alert", String::as_str)
    }

    /// The rule's `summary`, else its name.
    pub fn summary(&self) -> &str {
        self.annotations
            .get("summary")
            .map_or_else(|| self.name(), String::as_str)
    }

    /// What kubsage needs to diagnose it: the bot's own checks carry it whole in an annotation,
    /// a rule alert names its container in labels. Rules keep `reason` as an annotation when it
    /// changes for the same problem (ErrImagePull and ImagePullBackOff alternate): as a label it
    /// would make a new alert each time.
    pub fn problem(&self) -> Option<Problem> {
        if let Some(json) = self.annotations.get(DEBUG_ANNOTATION) {
            return serde_json::from_str(json)
                .inspect_err(|err| warn!("unreadable {DEBUG_ANNOTATION}: {err}"))
                .ok();
        }
        let label = |name| self.labels.get(name).cloned();
        let reason = label("reason").or_else(|| self.annotations.get("reason").cloned());
        Some(Problem::Container {
            namespace: label("namespace")?,
            pod: label("pod")?,
            container: label("container")?,
            reason: reason?,
        })
    }

    /// Its name and summary, e.g. `ContainerRestarting: `n/p` restarted 5 times`.
    pub fn line(&self) -> String {
        let name = self.name();
        match self.annotations.get("summary") {
            Some(summary) => format!("{name}: {summary}"),
            None => name.to_owned(),
        }
    }
}

/// The only emoji in an alert: its state, before the word. Firing is coloured by severity.
pub fn firing(labels: &Labels) -> String {
    let mark = match labels.get("severity").map(String::as_str) {
        Some("critical") => "🔴",
        Some("warning") => "🟠",
        _ => "🔵",
    };
    format!("{mark} **Firing:**")
}

pub const RESOLVED: &str = "🟢 **Resolved:**";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_groups_alerts_are_its_exact_labels_oldest_first() {
        let groups: Vec<Group> = serde_json::from_value(serde_json::json!([
            { "labels": { "alertname": "PodStuck", "namespace": "app" }, "alerts": [
                { "labels": { "alertname": "PodStuck", "namespace": "app", "pod": "new" }, "startsAt": "2026-12-21T12:05:00Z" },
                { "labels": { "alertname": "PodStuck", "namespace": "app", "pod": "old" }, "startsAt": "2026-12-21T12:00:00Z" },
            ]},
            // Without `namespace`: a different group, not every namespace's.
            { "labels": { "alertname": "PodStuck" }, "alerts": [
                { "labels": { "alertname": "PodStuck", "pod": "other" }, "startsAt": "2026-12-21T11:00:00Z" },
            ]},
        ]))
        .unwrap();
        let group: Labels = [("alertname", "PodStuck"), ("namespace", "app")]
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .into();
        let pods: Vec<String> = of_group(groups, &group)
            .into_iter()
            .map(|alert| alert.labels["pod"].clone())
            .collect();
        assert_eq!(pods, ["old", "new"]);
    }
}
