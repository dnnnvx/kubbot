//! Alertmanager's API: where the bot's own checks send their alerts, and what `!problems` lists.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::Context;
use serde::Deserialize;

use crate::firing::{Labels, Postable};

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
        let url = format!(
            "{}/api/v2/alerts?active=true&silenced=false&inhibited=false",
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
        let alerts: Vec<Alert> =
            serde_json::from_slice(&body).context("parsing Alertmanager's alerts")?;
        Ok(alerts
            .into_iter()
            .filter(|alert| alert.name() != WATCHDOG)
            .collect())
    }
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
