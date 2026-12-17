//! Alertmanager's webhook, served over plain HTTP on `ALERTS_ADDR`: one Matrix message per alert
//! group, edited as alerts join or resolve. Only the network policy and the bearer token keep
//! others out.

use std::collections::HashMap;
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
use matrix_sdk::ruma::OwnedEventId;
use matrix_sdk::ruma::events::room::message::RoomMessageEventContent;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tracing::{debug, error, info, warn};

use crate::alertmanager::{self, Alert};
use crate::alerts::{self, Alerter};
use crate::kubsage;
use crate::store::Labels;

/// How often the Watchdog's silence (and the bot's own checks' expiry) is looked at.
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
    /// Each open group's message, to edit. Memory only: after a restart a group's next change is
    /// a new message instead of an edit, which loses nothing.
    groups: Arc<Mutex<HashMap<String, OwnedEventId>>>,
}

fn router(token: String, alerter: Alerter) -> Router {
    let receiver = Receiver {
        alerter,
        token: token.into(),
        groups: Arc::default(),
    };
    Router::new()
        .route("/webhook", post(notify))
        .route("/watchdog", post(watchdog))
        .with_state(receiver)
}

/// One notification for one group, as Alertmanager's webhook sends it (payload version 4).
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Notification {
    group_key: String,
    status: Status,
    #[serde(rename = "notification_reason", default)]
    reason: Reason,
    #[serde(default)]
    truncated_alerts: usize,
    #[serde(default)]
    common_labels: Labels,
    alerts: Vec<Notified>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Status {
    Firing,
    Resolved,
}

/// Why Alertmanager notifies: only a group's first notification and its reminders are new
/// messages, every other change edits the one already posted.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq)]
enum Reason {
    #[serde(rename = "first notification")]
    First,
    #[serde(rename = "repeat interval elapsed")]
    Repeat,
    #[serde(rename = "new alerts added")]
    NewAlerts,
    #[serde(rename = "some alerts resolved")]
    SomeResolved,
    #[serde(rename = "all alerts resolved")]
    AllResolved,
    /// Older Alertmanagers send none: edit when the group's message is known.
    #[default]
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
struct Notified {
    status: Status,
    #[serde(flatten)]
    alert: Alert,
}

/// Answers only after Matrix did, so a failed post gets 500 and Alertmanager retries it.
async fn notify(State(receiver): State<Receiver>, headers: HeaderMap, body: Bytes) -> StatusCode {
    let notification: Notification = match parse(&receiver, &headers, &body) {
        Ok(notification) => notification,
        Err(status) => return status,
    };
    debug!(
        group = notification.group_key,
        status = ?notification.status,
        reason = ?notification.reason,
        alerts = notification.alerts.len(),
        "notification"
    );
    // One at a time: a group's edit must see the event its first post just got.
    let mut groups = receiver.groups.lock().await;
    let known = groups.get(&notification.group_key).cloned();
    let (client, room) = (&receiver.alerter.client, &receiver.alerter.ops_room);
    let text = notification.text();
    let sent = match known.filter(|_| !notification.is_new_message()) {
        Some(event) => alerts::edit(client, room, event.clone(), text)
            .await
            .map(|_| event),
        None => {
            let content = RoomMessageEventContent::text_markdown(text);
            match notification.details() {
                Some(details) => alerts::post_debuggable(client, room, &content, &details).await,
                None => alerts::post(client, room, content).await,
            }
        }
    };
    let Some(event) = sent else {
        return StatusCode::INTERNAL_SERVER_ERROR;
    };
    // Alertmanager forgets a group once it resolved: so does the bot.
    if notification.status == Status::Resolved {
        groups.remove(&notification.group_key);
    } else {
        groups.insert(notification.group_key, event);
    }
    StatusCode::OK
}

/// The Watchdog's own route: never posted, only its last firing notification is kept.
async fn watchdog(State(receiver): State<Receiver>, headers: HeaderMap, body: Bytes) -> StatusCode {
    let notification: Notification = match parse(&receiver, &headers, &body) {
        Ok(notification) => notification,
        Err(status) => return status,
    };
    // Resolved means vmalert stopped evaluating it: only a firing one counts.
    if notification.status == Status::Firing {
        receiver.alerter.saw_watchdog().await;
    }
    StatusCode::OK
}

/// The body is read as bytes (axum caps it at 2 MB) and parsed only once the token matched,
/// so an unauthenticated client never reaches the parser.
fn parse<T: DeserializeOwned>(
    receiver: &Receiver,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<T, StatusCode> {
    if !authorized(headers, &receiver.token) {
        warn!("notification with a missing or wrong token, rejected");
        return Err(StatusCode::UNAUTHORIZED);
    }
    serde_json::from_slice(body).map_err(|err| {
        warn!("unreadable notification, rejected: {err}");
        StatusCode::BAD_REQUEST
    })
}

/// Constant time: comparing byte by byte would tell, through timing, how much of a guess is right.
fn authorized(headers: &HeaderMap, token: &str) -> bool {
    let sent = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    sent.is_some_and(|sent| sent.as_bytes().ct_eq(token.as_bytes()).into())
}

impl Notification {
    fn is_new_message(&self) -> bool {
        matches!(self.reason, Reason::First | Reason::Repeat)
    }

    /// A single alert reads as kubbot's own; a group lists its firing alerts, then the resolved.
    fn text(&self) -> String {
        let resolved = if self.status == Status::Resolved {
            "✅ **Resolved:** "
        } else {
            ""
        };
        if let [only] = self.alerts.as_slice()
            && self.truncated_alerts == 0
        {
            let mut text = format!("{resolved}{}", only.alert.headline());
            if let Some(description) = only.alert.annotations.get("description") {
                text.push_str("\n\n");
                text.push_str(description);
            }
            return text;
        }
        let name = self
            .common_labels
            .get("alertname")
            .map_or("Alerts", String::as_str);
        let mark = alertmanager::mark(&self.common_labels);
        let total = self.alerts.len() + self.truncated_alerts;
        let mut text = format!("{resolved}{mark} **{name}** ({total})");
        let (firing, ended): (Vec<_>, Vec<_>) = self
            .alerts
            .iter()
            .partition(|notified| notified.status == Status::Firing);
        for notified in firing {
            text.push_str(&format!("\n- {}", notified.alert.summary()));
        }
        for notified in ended {
            text.push_str(&format!("\n- ✅ {}", notified.alert.summary()));
        }
        if self.truncated_alerts > 0 {
            text.push_str(&format!("\n- …and {} more", self.truncated_alerts));
        }
        text
    }

    /// kubsage can diagnose an alert about one container, as it does a stuck pod.
    fn details(&self) -> Option<kubsage::Problem> {
        let [only] = self.alerts.as_slice() else {
            return None;
        };
        let label = |name| only.alert.labels.get(name).cloned();
        Some(kubsage::Problem::Container {
            namespace: label("namespace")?,
            pod: label("pod")?,
            container: label("container")?,
            reason: label("reason")?,
        })
    }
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

    async fn send(path: &str, token: Option<&str>, body: &str) -> StatusCode {
        let mut request = Request::post(path).header("content-type", "application/json");
        if let Some(token) = token {
            request = request.header(AUTHORIZATION, format!("Bearer {token}"));
        }
        let request = request.body(Body::from(body.to_owned())).unwrap();
        let app = router(TOKEN.to_owned(), alerter().await);
        app.oneshot(request).await.unwrap().status()
    }

    fn alert(status: &str, pod: &str) -> serde_json::Value {
        serde_json::json!({
            "status": status,
            "labels": {
                "alertname": "ContainerRestarting", "severity": "warning",
                "namespace": "kyverno", "pod": pod, "container": "app", "reason": "OOMKilled",
            },
            "annotations": { "summary": format!("`{pod}` restarting"), "description": "3 restarts in 10m" },
            "startsAt": "2026-12-16T10:00:00Z",
            "endsAt": "0001-01-01T00:00:00Z",
            "generatorURL": "http://vmalert:8880/vmalert/alert?group_id=1",
            "fingerprint": "c1d2e3",
        })
    }

    fn notification(status: &str, reason: &str, alerts: &[serde_json::Value]) -> Notification {
        let body = serde_json::json!({
            "version": "4",
            "groupKey": "{}:{alertname=\"ContainerRestarting\", namespace=\"kyverno\"}",
            "truncatedAlerts": 0,
            "status": status,
            "receiver": "kubbot",
            "groupLabels": { "alertname": "ContainerRestarting", "namespace": "kyverno" },
            "commonLabels": { "alertname": "ContainerRestarting", "severity": "warning", "namespace": "kyverno" },
            "commonAnnotations": {},
            "externalURL": "http://alertmanager:9093",
            "notification_reason": reason,
            "alerts": alerts,
        });
        serde_json::from_value(body).unwrap()
    }

    #[tokio::test]
    async fn rejects_a_wrong_token_before_reading_the_body() {
        for path in ["/webhook", "/watchdog"] {
            assert_eq!(send(path, None, "{}").await, StatusCode::UNAUTHORIZED);
            let guess = &TOKEN[..31];
            assert_eq!(
                send(path, Some(guess), "{}").await,
                StatusCode::UNAUTHORIZED
            );
            assert_eq!(
                send(path, Some(TOKEN), "not json").await,
                StatusCode::BAD_REQUEST
            );
        }
    }

    #[test]
    fn only_a_first_notification_or_a_reminder_is_a_new_message() {
        let firing = [alert("firing", "reports-1")];
        let new = ["first notification", "repeat interval elapsed"];
        let edits = [
            "new alerts added",
            "some alerts resolved",
            "all alerts resolved",
            "something newer",
        ];
        for reason in new {
            assert!(
                notification("firing", reason, &firing).is_new_message(),
                "{reason}"
            );
        }
        for reason in edits {
            assert!(
                !notification("firing", reason, &firing).is_new_message(),
                "{reason}"
            );
        }
    }

    #[test]
    fn a_single_alert_reads_as_the_bots_own_and_can_be_debugged() {
        let firing = notification(
            "firing",
            "first notification",
            &[alert("firing", "reports-1")],
        );
        assert_eq!(
            firing.text(),
            "🟠 **ContainerRestarting:** `reports-1` restarting\n\n3 restarts in 10m"
        );
        assert_eq!(
            firing.details(),
            Some(kubsage::Problem::Container {
                namespace: "kyverno".to_owned(),
                pod: "reports-1".to_owned(),
                container: "app".to_owned(),
                reason: "OOMKilled".to_owned(),
            })
        );
        let resolved = notification(
            "resolved",
            "all alerts resolved",
            &[alert("resolved", "reports-1")],
        );
        assert!(
            resolved
                .text()
                .starts_with("✅ **Resolved:** 🟠 **ContainerRestarting:**")
        );
    }

    #[test]
    fn a_group_lists_firing_then_resolved() {
        let alerts = [alert("resolved", "reports-1"), alert("firing", "reports-2")];
        let group = notification("firing", "some alerts resolved", &alerts);
        assert_eq!(
            group.text(),
            "🟠 **ContainerRestarting** (2)\n- `reports-2` restarting\n- ✅ `reports-1` restarting"
        );
        assert_eq!(group.details(), None);
    }

    /// The bug this receiver replaced: a post that never reached Matrix was counted as sent, so
    /// the alert stayed silent for a whole repost window. Here it fails the request instead.
    #[tokio::test]
    async fn a_post_that_fails_is_retried_by_alertmanager() {
        // The test client is in no room, so every post fails.
        let body = serde_json::json!({
            "groupKey": "{}:{alertname=\"JobFailed\"}",
            "status": "firing",
            "notification_reason": "first notification",
            "alerts": [alert("firing", "reports-1")],
        });
        assert_eq!(
            send("/webhook", Some(TOKEN), &body.to_string()).await,
            StatusCode::INTERNAL_SERVER_ERROR
        );
        // The Watchdog is never posted, so nothing can fail.
        assert_eq!(
            send("/watchdog", Some(TOKEN), &body.to_string()).await,
            StatusCode::OK
        );
    }
}
