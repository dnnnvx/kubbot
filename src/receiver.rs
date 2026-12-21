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
use jiff::{SignedDuration, Timestamp};
use matrix_sdk::Client;
use matrix_sdk::ruma::events::room::message::RoomMessageEventContent;
use matrix_sdk::ruma::{OwnedEventId, OwnedRoomId};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tracing::{debug, error, info, warn};

use crate::alertmanager::{self, Alert};
use crate::firing::{DEBUG_ANNOTATION, Labels};
use crate::{alerts, kubsage};

/// How often the Watchdog's silence is looked at.
const CHECK_EVERY: Duration = Duration::from_secs(30);

/// Binds now, so a taken port fails startup, and serves and checks in the background.
pub async fn serve(
    addr: SocketAddr,
    token: String,
    watchdog_after: Duration,
    client: Client,
    ops_room: OwnedRoomId,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("binding the alerts receiver to {addr}"))?;
    let receiver = Receiver::new(token, client, ops_room);
    tokio::spawn(check_watchdog(receiver.clone(), watchdog_after));
    let app = router(receiver);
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
    client: Client,
    ops_room: OwnedRoomId,
    token: Arc<str>,
    /// Each open group's message, to edit. Memory only: after a restart a group's next change is
    /// a new message instead of an edit, which loses nothing.
    groups: Arc<Mutex<HashMap<String, OwnedEventId>>>,
    watchdog: Arc<Mutex<Watchdog>>,
}

impl Receiver {
    fn new(token: String, client: Client, ops_room: OwnedRoomId) -> Self {
        Self {
            client,
            ops_room,
            token: token.into(),
            groups: Arc::default(),
            watchdog: Arc::new(Mutex::new(Watchdog::new(Timestamp::now()))),
        }
    }
}

fn router(receiver: Receiver) -> Router {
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
    let (client, room) = (&receiver.client, &receiver.ops_room);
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
        receiver.watchdog.lock().await.saw(Timestamp::now());
    }
    StatusCode::OK
}

/// The pipeline's heartbeat: vmalert's always-firing Watchdog, through Alertmanager. It can't
/// go through Alertmanager as an alert itself, which is what may be down. Memory only: a restart
/// starts the wait afresh.
struct Watchdog {
    seen: Timestamp,
    /// The "silent" post, to edit once the Watchdog is back.
    silent: Option<OwnedEventId>,
}

#[derive(Debug, PartialEq)]
enum Heartbeat {
    Silent,
    Back(OwnedEventId),
}

impl Watchdog {
    fn new(now: Timestamp) -> Self {
        Self {
            seen: now,
            silent: None,
        }
    }

    fn saw(&mut self, now: Timestamp) {
        self.seen = now;
    }

    /// Silent until its post went out (a failed one is tried again), then back once one came.
    fn check(&mut self, now: Timestamp, after: SignedDuration) -> Option<Heartbeat> {
        let quiet = now.duration_since(self.seen) >= after;
        match (self.silent.is_some(), quiet) {
            (false, true) => Some(Heartbeat::Silent),
            (true, false) => self.silent.take().map(Heartbeat::Back),
            _ => None,
        }
    }
}

/// Forever: posts when no Watchdog came for `after`, which covers vmalert, GreptimeDB,
/// Alertmanager and the network between them and the bot; edits it once one comes again.
async fn check_watchdog(receiver: Receiver, after: Duration) {
    let after = SignedDuration::try_from(after).unwrap_or(SignedDuration::MAX);
    let text = format!(
        "AlertingPipelineSilent: no Watchdog from vmalert for {} minutes, so no rule alert can arrive",
        after.as_mins()
    );
    let critical = Labels::from([("severity".to_owned(), "critical".to_owned())]);
    let firing = format!("{} {text}", alertmanager::firing(&critical));
    let (client, room) = (&receiver.client, &receiver.ops_room);
    let mut ticks = tokio::time::interval(CHECK_EVERY);
    loop {
        ticks.tick().await;
        let mut watchdog = receiver.watchdog.lock().await;
        match watchdog.check(Timestamp::now(), after) {
            None => {}
            Some(Heartbeat::Silent) => {
                let content = RoomMessageEventContent::text_markdown(firing.clone());
                watchdog.silent = alerts::post(client, room, content).await;
            }
            Some(Heartbeat::Back(event)) => {
                let resolved = format!("{} {text}", alertmanager::RESOLVED);
                alerts::edit(client, room, event, resolved).await;
            }
        }
    }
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

    /// A single alert is one line under its state; a group lists its firing alerts, then the
    /// resolved under a state of their own.
    fn text(&self) -> String {
        let state = match self.status {
            Status::Firing => alertmanager::firing(&self.common_labels),
            Status::Resolved => alertmanager::RESOLVED.to_owned(),
        };
        if let [only] = self.alerts.as_slice()
            && self.truncated_alerts == 0
        {
            let mut text = format!("{state} {}", only.alert.line());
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
        let (firing, ended): (Vec<_>, Vec<_>) = self
            .alerts
            .iter()
            .partition(|notified| notified.status == Status::Firing);
        // Alertmanager truncates what it lists, not what it counts: the cut ones are unknown either way.
        let total = match self.status {
            Status::Firing => firing.len() + self.truncated_alerts,
            Status::Resolved => self.alerts.len() + self.truncated_alerts,
        };
        let mut text = format!("{state} {name} ({total})");
        for notified in &firing {
            text.push_str(&format!("\n- {}", notified.alert.summary()));
        }
        let list_ended = |text: &mut String| {
            for notified in &ended {
                text.push_str(&format!("\n- {}", notified.alert.summary()));
            }
        };
        match self.status {
            Status::Resolved => list_ended(&mut text),
            Status::Firing if !ended.is_empty() => {
                text.push_str(&format!("\n\n{}", alertmanager::RESOLVED));
                list_ended(&mut text);
            }
            Status::Firing => {}
        }
        if self.truncated_alerts > 0 {
            text.push_str(&format!("\n- …and {} more", self.truncated_alerts));
        }
        text
    }

    /// What kubsage needs to diagnose a group of one: the bot's own checks carry it whole, a rule
    /// alert about one container has it in its labels.
    fn details(&self) -> Option<kubsage::Problem> {
        let [only] = self.alerts.as_slice() else {
            return None;
        };
        if let Some(json) = only.alert.annotations.get(DEBUG_ANNOTATION) {
            return serde_json::from_str(json)
                .inspect_err(|err| warn!("unreadable {DEBUG_ANNOTATION}: {err}"))
                .ok();
        }
        let label = |name| only.alert.labels.get(name).cloned();
        // Rules keep `reason` out of their labels when it changes for the same problem
        // (ErrImagePull and ImagePullBackOff alternate): it would make a new alert each time.
        let reason = label("reason").or_else(|| only.alert.annotations.get("reason").cloned());
        Some(kubsage::Problem::Container {
            namespace: label("namespace")?,
            pod: label("pod")?,
            container: label("container")?,
            reason: reason?,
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

    async fn receiver() -> Receiver {
        let client = Client::builder()
            .homeserver_url("http://localhost")
            .build()
            .await
            .unwrap();
        let room = "!ops:example.org".parse().unwrap();
        Receiver::new(TOKEN.to_owned(), client, room)
    }

    async fn send(path: &str, token: Option<&str>, body: &str) -> StatusCode {
        let mut request = Request::post(path).header("content-type", "application/json");
        if let Some(token) = token {
            request = request.header(AUTHORIZATION, format!("Bearer {token}"));
        }
        let request = request.body(Body::from(body.to_owned())).unwrap();
        let app = router(receiver().await);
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
    fn a_single_alert_reads_under_its_state_and_can_be_debugged() {
        let firing = notification(
            "firing",
            "first notification",
            &[alert("firing", "reports-1")],
        );
        assert_eq!(
            firing.text(),
            "🟠 **Firing:** ContainerRestarting: `reports-1` restarting\n\n3 restarts in 10m"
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
                .starts_with("🟢 **Resolved:** ContainerRestarting: `reports-1`")
        );
    }

    #[test]
    fn a_group_lists_firing_then_resolved() {
        let alerts = [alert("resolved", "reports-1"), alert("firing", "reports-2")];
        let group = notification("firing", "some alerts resolved", &alerts);
        assert_eq!(
            group.text(),
            "🟠 **Firing:** ContainerRestarting (1)\n- `reports-2` restarting\
             \n\n🟢 **Resolved:**\n- `reports-1` restarting"
        );
        assert_eq!(group.details(), None);

        let alerts = [
            alert("resolved", "reports-1"),
            alert("resolved", "reports-2"),
        ];
        let group = notification("resolved", "all alerts resolved", &alerts);
        assert_eq!(
            group.text(),
            "🟢 **Resolved:** ContainerRestarting (2)\n- `reports-1` restarting\n- `reports-2` restarting"
        );
    }

    #[test]
    fn the_watchdogs_silence_is_posted_once_and_resolved() {
        use crate::firing::at;

        let after = SignedDuration::from_mins(5);
        let mut watchdog = Watchdog::new(at(0));
        assert_eq!(
            watchdog.check(at(4), after),
            None,
            "a restart's grace period"
        );
        assert_eq!(watchdog.check(at(5), after), Some(Heartbeat::Silent));
        // Not posted (Matrix down): tried again.
        assert_eq!(watchdog.check(at(6), after), Some(Heartbeat::Silent));
        let event: OwnedEventId = "$silent:example.org".parse().unwrap();
        watchdog.silent = Some(event.clone());
        assert_eq!(watchdog.check(at(7), after), None, "posted once");
        watchdog.saw(at(8));
        assert_eq!(watchdog.check(at(8), after), Some(Heartbeat::Back(event)));
        assert_eq!(watchdog.check(at(9), after), None);
    }

    #[test]
    fn a_rules_reason_can_be_an_annotation() {
        let mut stuck = alert("firing", "reports-1");
        let reason = stuck["labels"]
            .as_object_mut()
            .unwrap()
            .remove("reason")
            .unwrap();
        stuck["annotations"]["reason"] = reason;
        let notification = notification("firing", "first notification", &[stuck]);
        assert!(matches!(
            notification.details(),
            Some(kubsage::Problem::Container { reason, .. }) if reason == "OOMKilled"
        ));
    }

    #[test]
    fn the_bots_own_alerts_carry_their_details() {
        let mut own = alert("firing", "reports-1");
        let details = kubsage::Problem::CiliumPolicy {
            namespace: None,
            name: "default-deny".to_owned(),
            message: "no rules".to_owned(),
        };
        own["annotations"][DEBUG_ANNOTATION] = serde_json::to_string(&details).unwrap().into();
        let notification = notification("firing", "first notification", &[own]);
        assert_eq!(notification.details(), Some(details));
    }

    /// A post that never reached Matrix fails the request, so Alertmanager retries it instead of
    /// counting it as sent.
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
