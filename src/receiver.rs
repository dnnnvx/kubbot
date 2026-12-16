//! vmalert's alerts, in Alertmanager's `POST /api/v2/alerts` format, served over plain HTTP on
//! `ALERTS_ADDR`. Only the network policy and the bearer token keep others out.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::header::AUTHORIZATION;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use jiff::Timestamp;
use serde::Deserialize;
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tracing::{error, info, warn};

use crate::alerts::Alerter;
use crate::kubsage;
use crate::store::{Alert, Labels};

/// vmalert sends `ends_at` 4 evaluations ahead (2 minutes at 30s): checked often enough that
/// a lost resolution, or the Watchdog's silence, shows within a minute of it.
const CHECK_EVERY: Duration = Duration::from_secs(30);

/// Binds now, so a taken port fails startup, and serves and checks in the background.
pub async fn serve(
    addr: SocketAddr,
    token: String,
    watchdog_after: Duration,
    alerter: Alerter,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("binding the alerts receiver to {addr}"))?;
    tokio::spawn(alerter.clone().check_every(CHECK_EVERY, watchdog_after));
    let app = router(token, alerter);
    info!(%addr, "alerts receiver listening");
    tokio::spawn(async move {
        if let Err(err) = axum::serve(listener, app).await {
            error!("alerts receiver stopped: {err:#}");
        }
    });
    Ok(())
}

#[derive(Clone)]
struct Receiver {
    alerter: Alerter,
    token: Arc<str>,
}

fn router(token: String, alerter: Alerter) -> Router {
    let token = token.into();
    Router::new()
        .route("/api/v2/alerts", post(receive))
        .with_state(Receiver { alerter, token })
}

/// An alert as vmalert sends it. `generatorURL` is dropped: it points at vmalert's UI, which
/// nobody reading Matrix can reach.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Postable {
    labels: Labels,
    #[serde(default)]
    annotations: BTreeMap<String, String>,
    starts_at: Option<Timestamp>,
    ends_at: Option<Timestamp>,
}

/// The body is read as bytes (axum caps it at 2 MB) and parsed only once the token matched,
/// so an unauthenticated client never reaches the parser.
async fn receive(State(receiver): State<Receiver>, headers: HeaderMap, body: Bytes) -> StatusCode {
    if !authorized(&headers, &receiver.token) {
        warn!("alerts with a missing or wrong token, rejected");
        return StatusCode::UNAUTHORIZED;
    }
    let posted: Vec<Postable> = match serde_json::from_slice(&body) {
        Ok(posted) => posted,
        Err(err) => {
            warn!("unreadable alerts, rejected: {err}");
            return StatusCode::BAD_REQUEST;
        }
    };
    // No labels, no identity: every such alert would be the same one.
    if posted.iter().any(|alert| alert.labels.is_empty()) {
        warn!("an alert without labels, rejected");
        return StatusCode::BAD_REQUEST;
    }
    let now = Timestamp::now();
    let alerts = posted
        .into_iter()
        .map(|alert| alert.into_alert(now))
        .collect();
    // The store changes before the answer, so two posts can't apply out of order. Matrix is
    // sent to after it: vmalert waits only `-notifier.timeout` for the answer.
    let actions = receiver.alerter.fire(alerts).await;
    tokio::spawn(receiver.alerter.send_all(actions));
    StatusCode::OK
}

/// Constant time: comparing byte by byte would tell, through timing, how much of a guess is right.
fn authorized(headers: &HeaderMap, token: &str) -> bool {
    let sent = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    sent.is_some_and(|sent| sent.as_bytes().ct_eq(token.as_bytes()).into())
}

impl Postable {
    /// The rule's `summary` under its name and a severity mark, as kubbot's own alerts read.
    fn into_alert(mut self, now: Timestamp) -> Alert {
        let mark = match self.labels.get("severity").map(String::as_str) {
            Some("critical") => "🔴",
            Some("warning") => "🟠",
            _ => "🔔",
        };
        let name = self.labels.get("alertname").map_or("Alert", String::as_str);
        let summary = match self.annotations.get("summary") {
            Some(summary) => format!("{mark} **{name}:** {summary}"),
            None => format!("{mark} **{name}**"),
        };
        self.annotations.insert("summary".to_owned(), summary);
        let details = container(&self.labels);
        Alert {
            labels: self.labels,
            annotations: self.annotations,
            starts_at: self.starts_at.unwrap_or(now),
            ends_at: self.ends_at,
            details,
        }
    }
}

/// kubsage can diagnose a rule alert about one container, as it does a stuck pod.
fn container(labels: &Labels) -> Option<kubsage::Problem> {
    let label = |name| labels.get(name).cloned();
    Some(kubsage::Problem::Container {
        namespace: label("namespace")?,
        pod: label("pod")?,
        container: label("container")?,
        reason: label("reason")?,
    })
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use http::Request;
    use matrix_sdk::Client;
    use tower::ServiceExt;

    use super::*;

    const TOKEN: &str = "0123456789abcdef0123456789abcdef";

    async fn alerter() -> Alerter {
        let client = Client::builder()
            .homeserver_url("http://localhost")
            .build()
            .await
            .unwrap();
        let room = "!ops:example.org".parse().unwrap();
        Alerter::load(client, room, Duration::from_secs(3600)).await
    }

    async fn send(alerter: &Alerter, token: Option<&str>, body: &str) -> StatusCode {
        let mut request =
            Request::post("/api/v2/alerts").header("content-type", "application/json");
        if let Some(token) = token {
            request = request.header(AUTHORIZATION, format!("Bearer {token}"));
        }
        let request = request.body(Body::from(body.to_owned())).unwrap();
        let app = router(TOKEN.to_owned(), alerter.clone());
        app.oneshot(request).await.unwrap().status()
    }

    fn alert(ends_at: &str) -> String {
        serde_json::json!([{
            "labels": {
                "alertname": "ContainerRestarting", "severity": "warning",
                "namespace": "kyverno", "pod": "reports-1", "container": "app", "reason": "OOMKilled",
            },
            "annotations": { "summary": "restarting", "description": "3 restarts in 10m" },
            "startsAt": "2026-12-16T10:00:00.123456789Z",
            "endsAt": ends_at,
            "generatorURL": "http://vmalert:8880/vmalert/alert?group_id=1",
        }])
        .to_string()
    }

    #[tokio::test]
    async fn rejects_a_wrong_token_before_reading_the_body() {
        let alerter = alerter().await;
        assert_eq!(send(&alerter, None, "[]").await, StatusCode::UNAUTHORIZED);
        let guess = &TOKEN[..31];
        assert_eq!(
            send(&alerter, Some(guess), "[]").await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            send(&alerter, Some(TOKEN), "not json").await,
            StatusCode::BAD_REQUEST
        );
        let unlabelled = r#"[{"labels": {}}]"#;
        assert_eq!(
            send(&alerter, Some(TOKEN), unlabelled).await,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(alerter.store.lock().await.active().count(), 0);
    }

    #[tokio::test]
    async fn fires_and_resolves_rule_alerts() {
        let alerter = alerter().await;
        let status = send(&alerter, Some(TOKEN), &alert("2999-01-01T00:00:00Z")).await;
        assert_eq!(status, StatusCode::OK);
        {
            let store = alerter.store.lock().await;
            let firing: Vec<&Alert> = store.active().collect();
            assert_eq!(firing.len(), 1);
            assert_eq!(
                firing[0].text(),
                "🟠 **ContainerRestarting:** restarting\n\n3 restarts in 10m"
            );
            assert_eq!(
                firing[0].details,
                Some(kubsage::Problem::Container {
                    namespace: "kyverno".to_owned(),
                    pod: "reports-1".to_owned(),
                    container: "app".to_owned(),
                    reason: "OOMKilled".to_owned(),
                })
            );
        }
        // vmalert's resolution: the same labels, `endsAt` in the past.
        let status = send(&alerter, Some(TOKEN), &alert("2026-12-16T10:05:00Z")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(alerter.store.lock().await.active().count(), 0);
    }
}
