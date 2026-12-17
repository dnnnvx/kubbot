//! The bot's own checks' alerts, sent to Alertmanager the way vmalert sends rule alerts. They're
//! resent while they hold, each time with an end a few minutes ahead: if the bot dies, they end by
//! themselves instead of firing forever. Memory only: a restart re-lists every watch, and
//! Alertmanager's notification log keeps what's still firing from being posted again.

use std::collections::BTreeMap;

use jiff::Timestamp;
use serde::Serialize;

pub type Labels = BTreeMap<String, String>;

/// Where an alert carries what kubsage needs to diagnose it, as JSON. An annotation, not a label:
/// labels are the alert's identity, and the details can change for the same problem.
pub const DEBUG_ANNOTATION: &str = "kubbot_debug";

/// An alert's identity: its label set, as Alertmanager sees it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Key(String);

impl Key {
    pub fn of(labels: &Labels) -> Self {
        Self(serde_json::to_string(labels).expect("a map of strings serializes"))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Alert {
    pub labels: Labels,
    pub annotations: BTreeMap<String, String>,
    pub starts_at: Timestamp,
}

impl Alert {
    pub fn key(&self) -> Key {
        Key::of(&self.labels)
    }

    /// As Alertmanager's `POST /api/v2/alerts` takes it: firing until `ends_at`.
    pub fn postable(&self, ends_at: Timestamp) -> Postable<'_> {
        Postable {
            labels: &self.labels,
            annotations: &self.annotations,
            starts_at: self.starts_at,
            ends_at,
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Postable<'a> {
    labels: &'a Labels,
    annotations: &'a BTreeMap<String, String>,
    starts_at: Timestamp,
    ends_at: Timestamp,
}

/// What the checks find right now.
#[derive(Default)]
pub struct Firing(BTreeMap<Key, Alert>);

impl Firing {
    /// True when it wasn't firing yet, so it's sent now instead of at the next resend. The checks
    /// see the same problem at every update of the object: it started at the first.
    pub fn fire(&mut self, mut alert: Alert) -> bool {
        let key = alert.key();
        let new = match self.0.get(&key) {
            Some(firing) => {
                alert.starts_at = alert.starts_at.min(firing.starts_at);
                false
            }
            None => true,
        };
        self.0.insert(key, alert);
        new
    }

    pub fn resolve(&mut self, key: &Key) -> Option<Alert> {
        self.0.remove(key)
    }

    pub fn all(&self) -> impl Iterator<Item = &Alert> {
        self.0.values()
    }
}

#[cfg(test)]
pub fn at(minutes: i64) -> Timestamp {
    Timestamp::UNIX_EPOCH + jiff::SignedDuration::from_mins(minutes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn alert(pod: &str, minutes: i64) -> Alert {
        Alert {
            labels: [
                ("alertname".to_owned(), "PodStuck".to_owned()),
                ("pod".to_owned(), pod.to_owned()),
            ]
            .into(),
            annotations: [("summary".to_owned(), format!("`{pod}` stuck"))].into(),
            starts_at: at(minutes),
        }
    }

    #[test]
    fn fires_once_and_keeps_the_first_start() {
        let mut firing = Firing::default();
        assert!(firing.fire(alert("a", 0)));
        assert!(!firing.fire(alert("a", 5)), "seen again: not new");
        assert!(firing.fire(alert("b", 5)));
        let a = firing
            .all()
            .find(|alert| alert.labels["pod"] == "a")
            .unwrap();
        assert_eq!(a.starts_at, at(0));

        assert!(firing.resolve(&alert("a", 0).key()).is_some());
        assert!(firing.resolve(&alert("a", 0).key()).is_none());
        assert!(
            firing.fire(alert("a", 9)),
            "firing again after a resolve: new"
        );
    }

    #[test]
    fn posts_in_alertmanagers_format() {
        let alert = alert("a", 0);
        let json = serde_json::to_value(alert.postable(at(5))).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "labels": { "alertname": "PodStuck", "pod": "a" },
                "annotations": { "summary": "`a` stuck" },
                "startsAt": "1970-01-01T00:00:00Z",
                "endsAt": "1970-01-01T00:05:00Z",
            })
        );
    }
}
