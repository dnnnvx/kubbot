//! Every alert kubbot knows of, from rules (vmalert) and its own checks, in Alertmanager's shape.
//! The store decides what to post; callers do the posting and report the event back.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use matrix_sdk::ruma::OwnedEventId;
use serde::{Deserialize, Serialize};

use crate::kubsage;

/// vmalert's always-firing rule: proof that rules are evaluated and reach the bot. Never posted.
const WATCHDOG: &str = "Watchdog";

/// Sorted, so the same labels always make the same [`Key`].
pub type Labels = BTreeMap<String, String>;

/// One store for every source. A tokio mutex: saving to the bot's store happens under it, so
/// saves land in the order of the changes they carry.
pub type Shared = Arc<tokio::sync::Mutex<Store>>;

/// A condition that holds from `starts_at` until it's resolved or `ends_at` passes.
#[derive(Debug, Clone, PartialEq)]
pub struct Alert {
    /// What the alert is: two alerts with the same labels are the same alert.
    pub labels: Labels,
    /// What it says: `summary` in one line, `description` below it. Never part of the
    /// identity: a rule may template values into them.
    pub annotations: BTreeMap<String, String>,
    pub starts_at: Timestamp,
    /// When it expires unless sent again. `None` for kubbot's own checks, which resolve explicitly.
    pub ends_at: Option<Timestamp>,
    /// For `!debug`, when kubsage can diagnose it.
    pub details: Option<kubsage::Problem>,
}

/// An alert's identity, kept across restarts. The labels as JSON rather than joined `k=v` pairs:
/// `{a="1,b=2"}` and `{a="1",b="2"}` would join to the same text. Not a hash: `DefaultHasher`
/// isn't stable across Rust versions, and a readable key costs nothing at this size.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Key(String);

impl Key {
    pub fn of(labels: &Labels) -> Self {
        Self(serde_json::to_string(labels).expect("a map of strings serializes"))
    }
}

impl Alert {
    pub fn key(&self) -> Key {
        Key::of(&self.labels)
    }

    /// One line for lists such as `!problems`: the `summary`, else the `alertname`.
    pub fn summary(&self) -> &str {
        self.annotations
            .get("summary")
            .or_else(|| self.labels.get("alertname"))
            .map_or("", String::as_str)
    }

    /// The whole message: the summary, then the `description` if any.
    pub fn text(&self) -> String {
        match self.annotations.get("description") {
            Some(description) => format!("{}\n\n{description}", self.summary()),
            None => self.summary().to_owned(),
        }
    }
}

/// What the caller sends to Matrix.
#[derive(Debug, PartialEq)]
pub enum Action {
    /// A new message, which notifies. Report its event with [`Store::sent`].
    Post(Alert),
    /// Back from resolved within the repost window: edited back to firing, without notifying.
    Refire(Alert, OwnedEventId),
    /// Edit the alert's message into resolved.
    Resolve(Alert, OwnedEventId),
}

/// The last post of an alert. The only part that's saved: the active set rebuilds itself, as
/// vmalert resends every evaluation and kubbot's checks list again.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Posted {
    at: Timestamp,
    /// `None` until [`Store::sent`], or when sending failed.
    event: Option<OwnedEventId>,
    /// Its message says resolved, so a refire within the window must edit it back. Saved: after
    /// a restart, the store couldn't tell a ✅ message from a firing one.
    resolved: bool,
}

/// What [`Store::saved`] returns and [`Store::load`] takes back.
pub type Saved = HashMap<Key, Posted>;

pub struct Store {
    active: BTreeMap<Key, Alert>,
    posted: Saved,
    /// An alert is posted at most once per this: one that flaps stays quiet, one that stays is reminded.
    repost_after: SignedDuration,
    /// Nothing was saved before: what's already broken is summed up, not posted one by one.
    first_start: bool,
    /// Something to save since the last [`Store::saved`].
    changed: bool,
    /// When the Watchdog last came. Not saved: the first check starts it at "now", a grace period
    /// after a restart.
    watchdog_seen: Option<Timestamp>,
}

impl Store {
    pub fn load(saved: Option<Saved>, repost_after: Duration) -> Self {
        let first_start = saved.is_none();
        Self {
            active: BTreeMap::new(),
            posted: saved.unwrap_or_default(),
            repost_after: SignedDuration::try_from(repost_after).unwrap_or(SignedDuration::MAX),
            first_start,
            // Saved right away, so a restart before anything happens isn't a first start again.
            changed: first_start,
            watchdog_seen: None,
        }
    }

    pub fn first_start(&self) -> bool {
        self.first_start
    }

    /// An alert seen now, new or again. Posted when it was never posted or not within the window,
    /// which also reminds of one that never clears. An `ends_at` already past resolves it:
    /// that's how vmalert sends a resolution.
    pub fn fire(&mut self, mut alert: Alert, now: Timestamp) -> Option<Action> {
        if alert
            .labels
            .get("alertname")
            .is_some_and(|name| name == WATCHDOG)
        {
            // Resolved means vmalert stopped evaluating it: only a firing one counts.
            if alert.ends_at.is_none_or(|ends_at| ends_at > now) {
                self.watchdog_seen = Some(now);
            }
            return None;
        }
        let key = alert.key();
        if alert.ends_at.is_some_and(|ends_at| ends_at <= now) {
            return self.resolve(&key, now);
        }
        // kubbot's checks see the same alert at every update of the object: it started at the first.
        if let Some(active) = self.active.get(&key) {
            alert.starts_at = alert.starts_at.min(active.starts_at);
        }
        self.active.insert(key.clone(), alert.clone());
        if let Some(posted) = self.posted.get_mut(&key)
            && within(posted.at, now, self.repost_after)
        {
            if !posted.resolved {
                return None;
            }
            posted.resolved = false;
            self.changed = true;
            return Some(Action::Refire(alert, posted.event.clone()?));
        }
        // Recorded before sending, so a resend while the post is in flight stays quiet.
        let posted = Posted {
            at: now,
            event: None,
            resolved: false,
        };
        self.posted.insert(key, posted);
        self.changed = true;
        Some(Action::Post(alert))
    }

    /// The event a [`Action::Post`] was sent as, for the edit when it resolves.
    pub fn sent(&mut self, key: &Key, event: OwnedEventId) {
        if let Some(posted) = self.posted.get_mut(key) {
            posted.event = Some(event);
            self.changed = true;
        }
    }

    /// No longer firing. Its post is kept for the window, so a flap stays quiet.
    pub fn resolve(&mut self, key: &Key, now: Timestamp) -> Option<Action> {
        let alert = self.active.remove(key)?;
        let posted = self.posted.get_mut(key)?;
        posted.resolved = true;
        self.changed = true;
        // Forgotten with its post: a repost needs no edit, its message says firing anyway.
        let event = posted
            .event
            .clone()
            .filter(|_| within(posted.at, now, self.repost_after))?;
        Some(Action::Resolve(alert, event))
    }

    /// Resolves the alerts whose `ends_at` passed without a resend, e.g. after vmalert's
    /// resolution was lost.
    pub fn expire(&mut self, now: Timestamp) -> Vec<Action> {
        let expired: Vec<Key> = self
            .active
            .iter()
            .filter(|(_, alert)| alert.ends_at.is_some_and(|ends_at| ends_at <= now))
            .map(|(key, _)| key.clone())
            .collect();
        expired
            .iter()
            .filter_map(|key| self.resolve(key, now))
            .collect()
    }

    /// Drops the posts of inactive alerts older than the window, so the saved map stays small.
    pub fn forget(&mut self, now: Timestamp) {
        let before = self.posted.len();
        let (active, repost_after) = (&self.active, self.repost_after);
        self.posted
            .retain(|key, posted| active.contains_key(key) || within(posted.at, now, repost_after));
        self.changed |= self.posted.len() != before;
    }

    /// Fires "alerting pipeline silent" once no Watchdog came for `after`, which covers vmalert,
    /// GreptimeDB and the network between them and the bot; resolves it once one comes again.
    pub fn check_watchdog(&mut self, now: Timestamp, after: Duration) -> Option<Action> {
        let after = SignedDuration::try_from(after).unwrap_or(SignedDuration::MAX);
        let seen = *self.watchdog_seen.get_or_insert(now);
        let summary = format!(
            "🔴 **Alerting pipeline silent:** no Watchdog from vmalert for {} minutes, so no rule alert can arrive",
            after.as_mins()
        );
        let alert = Alert {
            labels: [("alertname".to_owned(), "AlertingPipelineSilent".to_owned())].into(),
            annotations: [("summary".to_owned(), summary)].into(),
            starts_at: now,
            ends_at: None,
            details: None,
        };
        match within(seen, now, after) {
            true => self.resolve(&alert.key(), now),
            false => self.fire(alert, now),
        }
    }

    /// Firing right now, in key order.
    pub fn active(&self) -> impl Iterator<Item = &Alert> {
        self.active.values()
    }

    /// What to save, when something changed since the last call.
    pub fn saved(&mut self) -> Option<&Saved> {
        std::mem::take(&mut self.changed).then_some(&self.posted)
    }
}

/// A clock set back makes `now` earlier than `at`: counted as within, as if just posted.
fn within(at: Timestamp, now: Timestamp, window: SignedDuration) -> bool {
    now.duration_since(at) < window
}

#[cfg(test)]
pub fn at(minutes: i64) -> Timestamp {
    Timestamp::UNIX_EPOCH + SignedDuration::from_mins(minutes)
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: Duration = Duration::from_secs(3600);

    fn alert(name: &str, ends_at: Option<Timestamp>) -> Alert {
        Alert {
            labels: Labels::from([("alertname".to_owned(), name.to_owned())]),
            annotations: BTreeMap::from([("summary".to_owned(), format!("{name} fired"))]),
            starts_at: at(0),
            ends_at,
            details: None,
        }
    }

    fn event() -> OwnedEventId {
        "$alert:example.org".parse().unwrap()
    }

    fn posted(store: &mut Store, alert: Alert) -> Key {
        let key = alert.key();
        assert!(matches!(store.fire(alert, at(0)), Some(Action::Post(_))));
        store.sent(&key, event());
        key
    }

    #[test]
    fn identity_is_the_label_set_only() {
        let mut a = alert("Watchdog", None);
        let mut b = a.clone();
        b.annotations
            .insert("summary".to_owned(), "other text".to_owned());
        b.starts_at = at(5);
        assert_eq!(a.key(), b.key());

        // Joined pairs would collide here.
        a.labels = Labels::from([("a".to_owned(), "1,b=2".to_owned())]);
        b.labels = Labels::from([
            ("a".to_owned(), "1".to_owned()),
            ("b".to_owned(), "2".to_owned()),
        ]);
        assert_ne!(a.key(), b.key());
    }

    #[test]
    fn posts_once_per_window_while_firing() {
        let mut store = Store::load(None, HOUR);
        let firing = |minutes: i64| alert("Disk", Some(at(minutes + 2)));
        posted(&mut store, firing(0));
        // vmalert resends every evaluation: quiet, until the window passes.
        assert_eq!(store.fire(firing(1), at(1)), None);
        assert_eq!(
            store.fire(firing(60), at(60)),
            Some(Action::Post(firing(60)))
        );
    }

    #[test]
    fn keeps_the_first_start() {
        let mut store = Store::load(None, HOUR);
        let mut pod = alert("PodStuck", None);
        posted(&mut store, pod.clone());
        pod.starts_at = at(5);
        store.fire(pod, at(5));
        assert_eq!(store.active().next().unwrap().starts_at, at(0));
    }

    #[test]
    fn resolves_by_resend_or_expiry_and_edits_the_post() {
        let mut store = Store::load(None, HOUR);
        let key = posted(&mut store, alert("Disk", Some(at(2))));

        // vmalert's resolution: `ends_at` in the past.
        let resolved = alert("Disk", Some(at(1)));
        assert_eq!(
            store.fire(resolved, at(1)),
            Some(Action::Resolve(alert("Disk", Some(at(2))), event()))
        );
        assert_eq!(store.active().count(), 0);

        // A flap within the window: edited back, no new post. Then the resend stops: expired.
        let flap = alert("Disk", Some(at(5)));
        assert_eq!(
            store.fire(flap.clone(), at(3)),
            Some(Action::Refire(flap, event()))
        );
        assert!(store.expire(at(4)).is_empty());
        assert!(matches!(store.expire(at(5))[..], [Action::Resolve(..)]));
        assert_eq!(store.resolve(&key, at(6)), None, "resolved once");
    }

    #[test]
    fn native_alerts_resolve_explicitly() {
        let mut store = Store::load(None, HOUR);
        let pod = alert("PodStuck", None);
        assert!(matches!(
            store.fire(pod.clone(), at(0)),
            Some(Action::Post(_))
        ));
        assert!(
            store.expire(at(10_000)).is_empty(),
            "no `ends_at`: never expires"
        );
        // Posting failed: resolved quietly, nothing to edit.
        assert_eq!(store.resolve(&pod.key(), at(1)), None);
        assert_eq!(store.active().count(), 0);
    }

    #[test]
    fn keeps_posts_across_restarts_and_forgets_old_ones() {
        let mut store = Store::load(None, HOUR);
        assert!(store.first_start());
        let pod = alert("PodStuck", None);
        let key = posted(&mut store, pod.clone());
        let saved = store.saved().cloned().unwrap();
        assert!(store.saved().is_none(), "saved once per change");

        // Restarted: still broken is quiet, and its resolution edits the old post.
        let saved = serde_json::from_value(serde_json::to_value(&saved).unwrap()).unwrap();
        let mut store = Store::load(Some(saved), HOUR);
        assert!(!store.first_start());
        assert_eq!(store.fire(pod.clone(), at(1)), None);
        assert_eq!(
            store.resolve(&key, at(2)),
            Some(Action::Resolve(pod, event()))
        );

        store.forget(at(59));
        assert!(store.posted.contains_key(&key));
        store.forget(at(60));
        assert!(store.posted.is_empty());
        assert!(store.saved().is_some());
    }

    #[test]
    fn watchdog_is_never_posted_and_its_silence_is() {
        let mut store = Store::load(None, HOUR);
        let watchdog = |ends_at| Alert {
            labels: Labels::from([("alertname".to_owned(), WATCHDOG.to_owned())]),
            ..alert("Watchdog", Some(ends_at))
        };
        let after = Duration::from_secs(5 * 60);

        // A restart starts the grace period: quiet until `after` passes without a Watchdog.
        assert_eq!(store.check_watchdog(at(0), after), None);
        assert_eq!(store.fire(watchdog(at(3)), at(1)), None);
        assert_eq!(store.active().count(), 0);
        assert_eq!(store.check_watchdog(at(5), after), None);
        // A resolved Watchdog doesn't count as seen.
        assert_eq!(store.fire(watchdog(at(2)), at(4)), None);
        let Some(Action::Post(silent)) = store.check_watchdog(at(6), after) else {
            panic!("silence not posted");
        };
        assert!(silent.summary().starts_with(
            "🔴 **Alerting pipeline silent:** no Watchdog from vmalert for 5 minutes"
        ));
        assert_eq!(
            store.check_watchdog(at(7), after),
            None,
            "posted once per window"
        );

        store.sent(&silent.key(), event());
        store.fire(watchdog(at(10)), at(8));
        assert!(matches!(
            store.check_watchdog(at(8), after),
            Some(Action::Resolve(..))
        ));
        assert_eq!(store.active().count(), 0);
    }

    #[test]
    fn a_clock_set_back_counts_as_within() {
        assert!(within(at(10), at(5), SignedDuration::from_mins(1)));
    }
}
