//! Posts CI runs to the ops room, and the alerts of the store: pending tofu plans, Kyverno policy
//! failures, invalid Cilium network policies and stuck pods.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::Debug;
use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::{future, mem};

use futures_util::{Stream, StreamExt};
use jiff::Timestamp;
use k8s_openapi::serde::de::DeserializeOwned;
use kube::api::DynamicObject;
use kube::runtime::{WatchStreamExt, watcher};
use kube::{Api, Resource};
use matrix_sdk::ruma::events::relation::Reply;
use matrix_sdk::ruma::events::room::message::{
    Relation, ReplacementMetadata, RoomMessageEventContent,
};
use matrix_sdk::ruma::{OwnedEventId, OwnedRoomId, RoomId};
use matrix_sdk::{Client, Room};
use serde::Serialize;
use tracing::{error, info, warn};

use crate::cluster::{Cluster, RunState, run_link, run_name, run_state};
use crate::commands::debug;
use crate::commands::tofu::Plan;
use crate::kubsage;
use crate::markdown::{code_block, tail};
use crate::problems::{self, Problem};
use crate::store::{Action, Alert, Key, Shared, Store};

/// Enough for the error, short enough to read in a chat. An event caps at 65 KB.
const MAX_LOG_BYTES: usize = 4_000;

/// Where the tracked runs are kept across restarts, in the bot's store.
const RUNNING_KEY: &str = "tekton.running";

/// Watches forever. The watcher re-lists and retries by itself after an error.
/// A run's start is posted, then edited into its result when it ends; a failure
/// also gets a reply with the logs.
pub async fn watch_ci(client: Client, cluster: Cluster, forget_after: Duration) {
    let mut events = pin!(events(cluster.pipeline_runs(), watcher::Config::default()));
    let mut running = Running::load(&client).await;
    while let Some(event) = events.next().await {
        running.forget_older_than(forget_after);
        match running.change(&event) {
            None => continue,
            Some(Change::Started(run)) => {
                let text = message(&cluster.dashboard_url, run, None);
                let sent = post(
                    &client,
                    &cluster.ops_room,
                    RoomMessageEventContent::text_markdown(text),
                )
                .await;
                running.track(run, sent);
            }
            Some(Change::Ended(run, started)) => post_end(&client, &cluster, run, started).await,
        }
        running.save(&client).await;
    }
}

/// Edits the start message into the run's result, and replies to it with the
/// logs of a failure.
async fn post_end(
    client: &Client,
    cluster: &Cluster,
    run: &DynamicObject,
    started: Option<OwnedEventId>,
) {
    let (url, room) = (&cluster.dashboard_url, &cluster.ops_room);
    let failure = match run_state(run) {
        RunState::Failed(_) => {
            let logs = cluster.failure_logs(run).await.inspect_err(|err| {
                warn!(run = run_name(run), "no failure logs: {err:#}");
            });
            Some(message(url, run, logs.ok().as_deref()))
        }
        _ => None,
    };
    let Some(started) = started else {
        // The start wasn't posted when sending failed: the result gets a message of its own.
        let text = failure.unwrap_or_else(|| message(url, run, None));
        post(client, room, RoomMessageEventContent::text_markdown(text)).await;
        return;
    };
    let edit = RoomMessageEventContent::text_markdown(message(url, run, None))
        .make_replacement(ReplacementMetadata::new(started.clone(), None));
    post(client, room, edit).await;
    // Clients usually don't notify on edits, but do on a new message.
    if let Some(failure) = failure {
        let mut reply = RoomMessageEventContent::text_markdown(failure);
        reply.relates_to = Some(Relation::Reply(Reply::with_event_id(started)));
        post(client, room, reply).await;
    }
}

/// A watch's events, forever. The watcher re-lists and retries by itself; errors are only logged.
fn events<K>(api: Api<K>, config: watcher::Config) -> impl Stream<Item = watcher::Event<K>>
where
    K: Resource + Clone + DeserializeOwned + Debug + Send + 'static,
{
    let url = api.resource_url().to_owned();
    watcher::watcher(api, config)
        .default_backoff()
        .filter_map(move |event| {
            future::ready(
                event
                    .inspect_err(|err| warn!("watching {url} failed: {err:#}"))
                    .ok(),
            )
        })
}

/// Where the last post of each alert is kept across restarts, in the bot's store.
const POSTED_KEY: &str = "alerts.posted";

/// Sends what the alert store decides to the ops room: every source of alerts goes through it.
#[derive(Clone)]
pub struct Alerter {
    pub client: Client,
    pub ops_room: OwnedRoomId,
    pub store: Shared,
}

impl Alerter {
    /// A problem is posted at most once per `repost_after`: one that flaps stays quiet, one that
    /// stays is reminded.
    pub async fn load(client: Client, ops_room: OwnedRoomId, repost_after: Duration) -> Self {
        let saved = load(&client, POSTED_KEY).await;
        let store = Arc::new(tokio::sync::Mutex::new(Store::load(saved, repost_after)));
        Self {
            client,
            ops_room,
            store,
        }
    }

    /// Changes the store and saves it before unlocking, so saves land in order. Sending happens
    /// after: the store isn't locked while Matrix is slow.
    async fn change<T>(&self, change: impl FnOnce(&mut Store, Timestamp) -> T) -> T {
        let mut store = self.store.lock().await;
        let now = Timestamp::now();
        let changed = change(&mut store, now);
        store.forget(now);
        if let Some(saved) = store.saved() {
            save(&self.client, POSTED_KEY, saved).await;
        }
        changed
    }

    /// Fires what a source sent, or resolves it when its `ends_at` passed, and returns what to send.
    pub async fn fire(&self, alerts: Vec<Alert>) -> Vec<Action> {
        self.change(|store, now| {
            alerts
                .into_iter()
                .filter_map(|alert| store.fire(alert, now))
                .collect()
        })
        .await
    }

    pub async fn send_all(self, actions: Vec<Action>) {
        for action in actions {
            self.send(action).await;
        }
    }

    /// Forever: resolves the alerts whose `ends_at` passed without a resend, and alerts when
    /// no Watchdog came for `watchdog_after`.
    pub async fn check_every(self, every: Duration, watchdog_after: Duration) {
        let mut ticks = tokio::time::interval(every);
        loop {
            ticks.tick().await;
            let actions = self
                .change(|store, now| {
                    let mut actions = store.expire(now);
                    actions.extend(store.check_watchdog(now, watchdog_after));
                    actions
                })
                .await;
            self.clone().send_all(actions).await;
        }
    }

    async fn send(&self, action: Action) {
        let (client, room) = (&self.client, &self.ops_room);
        match action {
            Action::Post(alert) => {
                let content = RoomMessageEventContent::text_markdown(alert.text());
                let sent = match &alert.details {
                    Some(details) => post_debuggable(client, room, &content, details).await,
                    None => post(client, room, content).await,
                };
                if let Some(event) = sent {
                    let key = alert.key();
                    self.change(|store, _| store.sent(&key, event)).await;
                }
            }
            Action::Refire(alert, event) => edit(client, room, event, alert.text()).await,
            Action::Resolve(alert, event) => {
                let text = format!("✅ **Resolved:** {}", alert.text());
                edit(client, room, event, text).await;
            }
        }
    }

    /// Watches forever, firing each problem `find` sees on an object and resolving it once the
    /// object no longer has it. `config` narrows the watch server-side, e.g. to unfinished pods.
    pub async fn watch_problems<K>(
        self,
        api: Api<K>,
        config: watcher::Config,
        find: impl Fn(&K) -> Vec<Problem>,
    ) where
        K: Resource + Clone + DeserializeOwned + Debug + Send + 'static,
    {
        let mut watched = Watched::new(self.store.lock().await.first_start());
        let mut events = pin!(events(api, config));
        while let Some(event) = events.next().await {
            let posts = self
                .change(|store, now| watched.change(&event, &find, store, now))
                .await;
            for change in posts {
                match change {
                    Post::Summary(text) => {
                        let content = RoomMessageEventContent::text_markdown(text);
                        post(&self.client, &self.ops_room, content).await;
                    }
                    Post::Send(action) => self.send(action).await,
                }
            }
        }
    }

    /// Checks forever, the first time right away. A pending plan fires once its text is stored,
    /// and resolves once it's applied.
    pub async fn poll_tofu(self, cluster: Cluster, every: Duration) {
        let (namespace, name) = (&cluster.tofu_namespace, &cluster.tofu_terraform);
        let labels = problems::labels(
            "TofuDrift",
            &[("namespace", Some(namespace)), ("terraform", Some(name))],
        );
        let key = Key::of(&labels);
        let mut ticks = tokio::time::interval(every);
        loop {
            ticks.tick().await;
            let plan = match Plan::fetch(&cluster).await {
                Ok(plan) => plan,
                Err(err) => {
                    warn!("checking the tofu plan failed: {err:#}");
                    continue;
                }
            };
            let description = match plan.stored_pending().map(|_| plan.render()) {
                None => None,
                Some(Ok(text)) => Some(text),
                Some(Err(err)) => {
                    error!("rendering the tofu plan failed: {err:#}");
                    continue;
                }
            };
            let action = self
                .change(|store, now| match description {
                    None => store.resolve(&key, now),
                    Some(description) => {
                        let summary =
                            format!("🟠 **Drift:** tofu `{namespace}/{name}` has a plan to apply");
                        let alert = Alert {
                            labels: labels.clone(),
                            annotations: [
                                ("summary".to_owned(), summary),
                                ("description".to_owned(), description),
                            ]
                            .into(),
                            starts_at: now,
                            ends_at: None,
                            details: None,
                        };
                        store.fire(alert, now)
                    }
                })
                .await;
            if let Some(action) = action {
                self.send(action).await;
            }
        }
    }
}

/// Edits the message of `event` into `text`, which clients don't notify of.
async fn edit(client: &Client, room_id: &RoomId, event: OwnedEventId, text: String) {
    let content = RoomMessageEventContent::text_markdown(text)
        .make_replacement(ReplacementMetadata::new(event, None));
    post(client, room_id, content).await;
}

/// Sends to the ops room. The event ID is what a later edit refers to.
async fn post(
    client: &Client,
    room_id: &RoomId,
    content: RoomMessageEventContent,
) -> Option<OwnedEventId> {
    let alert = first_line(&content);
    let room = ops_room(client, room_id, &alert)?;
    let sent = room.send(content).await.map(|sent| sent.response.event_id);
    log_sent(sent, room_id, &alert)
}

/// Like [`post`], with `problem` in the event for `!debug` (see `commands::debug`).
async fn post_debuggable(
    client: &Client,
    room_id: &RoomId,
    content: &RoomMessageEventContent,
    problem: &kubsage::Problem,
) -> Option<OwnedEventId> {
    let alert = first_line(content);
    let room = ops_room(client, room_id, &alert)?;
    let json = match debug::attach(content, problem) {
        Ok(json) => json,
        Err(err) => {
            error!(room = %room_id, alert, "encoding alert failed: {err:#}");
            return None;
        }
    };
    let sent = room
        .send_raw("m.room.message", json)
        .await
        .map(|sent| sent.response.event_id);
    log_sent(sent, room_id, &alert)
}

/// The first line says what the alert is, e.g. `🔴 **CI failed:** [run](…)`.
fn first_line(content: &RoomMessageEventContent) -> String {
    content.body().lines().next().unwrap_or_default().to_owned()
}

fn ops_room(client: &Client, room_id: &RoomId, alert: &str) -> Option<Room> {
    let room = client.get_room(room_id);
    if room.is_none() {
        warn!(room = %room_id, alert, "not in the ops room, dropping alert");
    }
    room
}

fn log_sent(
    sent: matrix_sdk::Result<OwnedEventId>,
    room_id: &RoomId,
    alert: &str,
) -> Option<OwnedEventId> {
    match sent {
        Ok(event_id) => {
            info!(room = %room_id, event = %event_id, alert, "alert sent");
            Some(event_id)
        }
        Err(err) => {
            error!(room = %room_id, alert, "sending alert failed: {err:#}");
            None
        }
    }
}

/// The runs whose start was posted and whose end wasn't yet, by UID. Kept
/// across restarts, so a run that outlives the bot, e.g. the bot's own
/// release, gets its start message edited instead of a second one.
/// shortcut: a run that starts and ends while the bot is down or disconnected is never posted.
#[derive(Default)]
struct Running(HashMap<String, Tracked>);

struct Tracked {
    /// `None` when posting the start failed.
    started: Option<OwnedEventId>,
    since: Instant,
}

enum Change<'a> {
    Started(&'a DynamicObject),
    /// With the start message to edit.
    Ended(&'a DynamicObject, Option<OwnedEventId>),
}

impl Running {
    async fn load(client: &Client) -> Self {
        let started: HashMap<String, OwnedEventId> =
            load(client, RUNNING_KEY).await.unwrap_or_default();
        // The age restarts: a run deleted while the bot was down is forgotten a full `forget_after` later.
        let since = Instant::now();
        let tracked = started.into_iter().map(|(uid, started)| {
            let started = Some(started);
            (uid, Tracked { started, since })
        });
        Self(tracked.collect())
    }

    /// Only runs with a start message: one whose start failed to post is posted again after a restart.
    async fn save(&self, client: &Client) {
        let started: HashMap<&str, &OwnedEventId> = self
            .0
            .iter()
            .filter_map(|(uid, tracked)| Some((uid.as_str(), tracked.started.as_ref()?)))
            .collect();
        save(client, RUNNING_KEY, &started).await;
    }

    fn change<'a>(&mut self, event: &'a watcher::Event<DynamicObject>) -> Option<Change<'a>> {
        let run = match event {
            watcher::Event::Init | watcher::Event::InitDone => return None,
            watcher::Event::Delete(run) => {
                self.0.remove(run.metadata.uid.as_deref()?);
                return None;
            }
            // Runs already active when the bot starts are posted as started too.
            watcher::Event::InitApply(run) | watcher::Event::Apply(run) => run,
        };
        let uid = run.metadata.uid.as_deref()?;
        if matches!(run_state(run), RunState::Running) {
            (!self.0.contains_key(uid)).then_some(Change::Started(run))
        } else {
            // An untracked finished run was posted already, or ended before the bot saw it start.
            let tracked = self.0.remove(uid)?;
            Some(Change::Ended(run, tracked.started))
        }
    }

    fn track(&mut self, run: &DynamicObject, started: Option<OwnedEventId>) {
        if let Some(uid) = run.metadata.uid.clone() {
            let since = Instant::now();
            self.0.insert(uid, Tracked { started, since });
        }
    }

    /// No run lasts this long: its end was missed, e.g. it was deleted while the watch was down.
    fn forget_older_than(&mut self, age: Duration) {
        self.0.retain(|_, tracked| tracked.since.elapsed() < age);
    }
}

/// A message for the ops room from [`Watched::change`].
#[expect(
    clippy::large_enum_variant,
    reason = "short-lived: a few per watch event"
)]
enum Post {
    /// What the first listing of a first start found, in one message. Never diagnosed: a restart
    /// would queue a diagnosis for every old problem at once.
    Summary(String),
    Send(Action),
}

/// What one watch knows of its objects, to resolve the alerts that went away. Only in memory: a
/// restart lists again, and what's still broken fires again, quiet within the repost window.
#[derive(Default)]
struct Watched {
    /// The keys of each object's alerts at its last event, by UID. Healthy objects get no entry,
    /// so their frequent updates cost nothing.
    alerts: HashMap<String, BTreeSet<Key>>,
    /// The UIDs the listing in progress has seen.
    listing: Option<HashSet<String>>,
    /// The first listing of a first start: what it finds is summed up, not posted one by one.
    summarizing: bool,
    found_first: Vec<String>,
}

impl Watched {
    fn new(first_start: bool) -> Self {
        Self {
            summarizing: first_start,
            ..Self::default()
        }
    }

    fn change<K: Resource>(
        &mut self,
        event: &watcher::Event<K>,
        find: impl Fn(&K) -> Vec<Problem>,
        store: &mut Store,
        now: Timestamp,
    ) -> Vec<Post> {
        let mut posts = Vec::new();
        match event {
            watcher::Event::Init => self.listing = Some(HashSet::new()),
            // A re-list, after a restart or a watch error, is checked too, catching what broke meanwhile.
            watcher::Event::InitApply(object) => {
                if let (Some(listing), Some(uid)) = (&mut self.listing, &object.meta().uid) {
                    listing.insert(uid.clone());
                }
                self.apply(object, find, store, now, &mut posts);
            }
            watcher::Event::Apply(object) => self.apply(object, find, store, now, &mut posts),
            watcher::Event::Delete(object) => {
                if let Some(uid) = &object.meta().uid {
                    self.clear(uid, store, now, &mut posts);
                }
            }
            watcher::Event::InitDone => {
                // Deleted while the watch was down: a re-list sends no `Delete` for them.
                if let Some(listed) = self.listing.take() {
                    let gone: Vec<String> = self
                        .alerts
                        .keys()
                        .filter(|uid| !listed.contains(*uid))
                        .cloned()
                        .collect();
                    for uid in gone {
                        self.clear(&uid, store, now, &mut posts);
                    }
                }
                let found = mem::take(&mut self.found_first);
                if mem::take(&mut self.summarizing) && !found.is_empty() {
                    let title = "Already broken when the bot started watching";
                    posts.push(Post::Summary(problems::summary(title, &found)));
                }
            }
        }
        posts
    }

    /// Fires the object's problems, and resolves those it had at its last event and lost.
    fn apply<K: Resource>(
        &mut self,
        object: &K,
        find: impl Fn(&K) -> Vec<Problem>,
        store: &mut Store,
        now: Timestamp,
        posts: &mut Vec<Post>,
    ) {
        let Some(uid) = object.meta().uid.clone() else {
            return;
        };
        let mut keys = BTreeSet::new();
        for problem in find(object) {
            let alert = problem.alert(now);
            keys.insert(alert.key());
            match store.fire(alert, now) {
                // The summary counts as their post, or each would follow it as an alert on the next update.
                Some(Action::Post(alert)) if self.summarizing => {
                    self.found_first.push(alert.summary().to_owned());
                }
                Some(action) => posts.push(Post::Send(action)),
                None => {}
            }
        }
        let had = self.alerts.remove(&uid).unwrap_or_default();
        for key in had.difference(&keys) {
            posts.extend(store.resolve(key, now).map(Post::Send));
        }
        if !keys.is_empty() {
            self.alerts.insert(uid, keys);
        }
    }

    fn clear(&mut self, uid: &str, store: &mut Store, now: Timestamp, posts: &mut Vec<Post>) {
        for key in self.alerts.remove(uid).unwrap_or_default() {
            posts.extend(store.resolve(&key, now).map(Post::Send));
        }
    }
}

/// A value kept in the bot's store across restarts. Missing or unreadable, e.g. from an older version, is `None`.
async fn load<T: DeserializeOwned>(client: &Client, key: &str) -> Option<T> {
    let loaded = async {
        let bytes = client
            .state_store()
            .get_custom_value(key.as_bytes())
            .await?;
        anyhow::Ok(
            bytes
                .map(|bytes| serde_json::from_slice(&bytes))
                .transpose()?,
        )
    };
    loaded.await.unwrap_or_else(|err| {
        warn!(key, "loading from the store failed: {err:#}");
        None
    })
}

async fn save<T: Serialize>(client: &Client, key: &str, value: &T) {
    let bytes = serde_json::to_vec(value).expect("maps with string keys serialize");
    let saved = client
        .state_store()
        .set_custom_value(key.as_bytes(), bytes)
        .await;
    if let Err(err) = saved {
        warn!(key, "saving to the store failed: {err:#}");
    }
}

fn message(dashboard_url: &str, run: &DynamicObject, logs: Option<&str>) -> String {
    let link = run_link(dashboard_url, run);
    let failed = match run_state(run) {
        RunState::Running => return format!("🟡 **CI running:** {link}"),
        RunState::Succeeded => return format!("✅ **CI succeeded:** {link}"),
        RunState::Cancelled(reason) => return format!("⏹️ **CI cancelled:** {link} (`{reason}`)"),
        RunState::Failed(failed) => failed,
    };
    let mut text = format!(
        "🔴 **CI failed:** {link} (`{}`) {}",
        failed.reason, failed.message
    );
    if let Some(logs) = logs {
        // The end of the logs is where the error is.
        text.push_str("\n\n");
        text.push_str(&code_block(tail(logs, MAX_LOG_BYTES).trim_end()));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::test_run;
    use crate::store::{Saved, at};

    fn event_id() -> OwnedEventId {
        "$start:example.org".parse().unwrap()
    }

    #[test]
    fn posts_the_start_then_the_end_once() {
        let mut running = Running::default();
        let started = || test_run("a", "Unknown", "Running");
        let done = || test_run("a", "True", "Succeeded");

        // Before the bot started: a finished run stays quiet, an active one is posted.
        let old = watcher::Event::InitApply(test_run("old", "False", "Failed"));
        assert!(running.change(&old).is_none());
        let event = watcher::Event::InitApply(started());
        let Some(Change::Started(run)) = running.change(&event) else {
            panic!("start not posted");
        };
        running.track(run, Some(event_id()));
        assert!(running.change(&watcher::Event::InitDone).is_none());

        assert!(running.change(&watcher::Event::Apply(started())).is_none());
        let event = watcher::Event::Apply(done());
        let Some(Change::Ended(_, Some(id))) = running.change(&event) else {
            panic!("end not posted as an edit");
        };
        assert_eq!(id, event_id());
        assert!(running.change(&watcher::Event::Apply(done())).is_none());
        assert!(running.0.is_empty(), "ended runs are forgotten");
    }

    #[tokio::test]
    async fn keeps_tracked_runs_across_restarts() {
        let client = Client::builder()
            .homeserver_url("http://localhost")
            .build()
            .await
            .unwrap();
        let mut running = Running::load(&client).await;
        running.track(&test_run("a", "Unknown", "Running"), Some(event_id()));
        running.track(&test_run("b", "Unknown", "Running"), None);
        running.save(&client).await;

        // After a restart: still running is quiet, the end edits the old start message.
        let mut running = Running::load(&client).await;
        let event = watcher::Event::InitApply(test_run("a", "Unknown", "Running"));
        assert!(running.change(&event).is_none());
        let event = watcher::Event::Apply(test_run("a", "True", "Succeeded"));
        let Some(Change::Ended(_, Some(id))) = running.change(&event) else {
            panic!("end not posted as an edit");
        };
        assert_eq!(id, event_id());
        assert!(running.0.is_empty(), "a run whose start failed isn't kept");
    }

    #[test]
    fn forgets_deleted_and_stale_runs() {
        let mut running = Running::default();
        let run = test_run("a", "Unknown", "Running");
        running.track(&run, None);
        assert!(
            running
                .change(&watcher::Event::Delete(run.clone()))
                .is_none()
        );
        assert!(running.0.is_empty());

        running.track(&run, None);
        running.forget_older_than(Duration::from_secs(3600));
        assert_eq!(running.0.len(), 1);
        running.forget_older_than(Duration::ZERO);
        assert!(running.0.is_empty());
    }

    const HOUR: Duration = Duration::from_secs(3600);

    impl Post {
        fn text(&self) -> String {
            match self {
                Self::Summary(text) => text.clone(),
                Self::Send(Action::Post(alert)) => alert.text(),
                Self::Send(action) => format!("{action:?}"),
            }
        }
    }

    fn fail(policy: &str) -> serde_json::Value {
        serde_json::json!({ "policy": policy, "rule": policy, "result": "fail", "message": "no" })
    }

    fn report(uid: &str, policies: &[&str]) -> DynamicObject {
        let results: Vec<_> = policies.iter().map(|policy| fail(policy)).collect();
        crate::commands::kyverno::test_report(uid, &serde_json::json!(results))
    }

    #[test]
    fn posts_each_policy_failure_once() {
        let mut store = Store::load(None, HOUR);
        let mut watched = Watched::new(store.first_start());
        let mut change = |event, minutes| {
            watched.change(&event, problems::policy_failures, &mut store, at(minutes))
        };

        // Failing at the first start: one summary once listed, not an alert each.
        assert!(change(watcher::Event::Init, 0).is_empty());
        assert!(change(watcher::Event::InitApply(report("a", &["signed"])), 0).is_empty());
        let summary = change(watcher::Event::InitDone, 0);
        assert_eq!(summary.len(), 1);
        assert!(
            summary[0]
                .text()
                .starts_with("**Already broken when the bot started watching:** 1\n\n- 🛡️")
        );

        // A background scan rewrites the same results: quiet, even right after the summary. A new failure: posted.
        assert!(change(watcher::Event::Apply(report("a", &["signed"])), 1).is_empty());
        let posted = change(watcher::Event::Apply(report("a", &["signed", "labels"])), 1);
        assert_eq!(posted.len(), 1);
        assert!(
            posted[0]
                .text()
                .starts_with("🛡️ **Kyverno:** `labels` on ReplicaSet")
        );

        // Flapping: quiet within the window, nothing to edit as neither post has an event.
        assert!(change(watcher::Event::Apply(report("a", &[])), 2).is_empty());
        assert!(change(watcher::Event::Apply(report("a", &["signed"])), 3).is_empty());

        // Still failing once the window passed: reminded, then quiet again.
        let still = || watcher::Event::Apply(report("a", &["signed", "labels"]));
        assert_eq!(change(still(), 61).len(), 2);
        assert!(change(still(), 62).is_empty());
    }

    fn step(
        watched: &mut Watched,
        store: &mut Store,
        event: &watcher::Event<DynamicObject>,
        minutes: i64,
    ) -> Vec<Post> {
        watched.change(event, problems::policy_failures, store, at(minutes))
    }

    #[test]
    fn resolves_what_went_away() {
        let mut store = Store::load(Some(Saved::new()), HOUR);
        let mut watched = Watched::new(store.first_start());
        let event: OwnedEventId = "$alert:example.org".parse().unwrap();
        for object in [report("a", &["signed", "labels"]), report("b", &["limits"])] {
            for post in step(&mut watched, &mut store, &watcher::Event::Apply(object), 0) {
                let Post::Send(Action::Post(alert)) = post else {
                    panic!("not posted");
                };
                store.sent(&alert.key(), event.clone());
            }
        }
        let mut resolved = |event| {
            let posts = step(&mut watched, &mut store, &event, 1);
            let resolved = |post: &Post| matches!(post, Post::Send(Action::Resolve(..)));
            posts.iter().filter(|post| resolved(post)).count()
        };

        // Fixed: resolved. Object deleted: resolved.
        assert_eq!(resolved(watcher::Event::Apply(report("a", &["signed"]))), 1);
        assert_eq!(
            resolved(watcher::Event::Delete(report("b", &["limits"]))),
            1
        );

        // Deleted while the watch was down: the re-list doesn't list it, so it's resolved at the end.
        assert_eq!(resolved(watcher::Event::Init), 0);
        assert_eq!(resolved(watcher::Event::InitApply(report("z", &[]))), 0);
        assert_eq!(resolved(watcher::Event::InitDone), 1);
        assert_eq!(store.active().count(), 0);
    }

    #[test]
    fn diffs_against_what_was_saved_before_a_restart() {
        let mut store = Store::load(Some(Saved::new()), HOUR);
        let mut watched = Watched::new(store.first_start());
        let posts = watched.change(
            &watcher::Event::Apply(report("a", &["signed"])),
            problems::policy_failures,
            &mut store,
            at(0),
        );
        assert_eq!(posts.len(), 1);
        let saved = store.saved().cloned().expect("a post is saved");
        watched.change(
            &watcher::Event::Apply(report("b", &[])),
            problems::policy_failures,
            &mut store,
            at(0),
        );
        assert!(store.saved().is_none(), "a healthy object isn't saved");

        // Restarted: still failing is quiet, broke while the bot was down is posted.
        let mut store = Store::load(Some(saved), HOUR);
        let mut watched = Watched::new(store.first_start());
        let mut change =
            |event| watched.change(&event, problems::policy_failures, &mut store, at(1));
        assert!(change(watcher::Event::Init).is_empty());
        assert!(change(watcher::Event::InitApply(report("a", &["signed"]))).is_empty());
        assert_eq!(
            change(watcher::Event::InitApply(report("c", &["labels"]))).len(),
            1
        );
        assert!(change(watcher::Event::InitDone).is_empty());
    }

    #[test]
    fn formats_each_state() {
        let link = |n: &str| format!("[{n}](https://t/#/namespaces/tekton-ci/pipelineruns/{n})");
        let text =
            |status, reason, logs| message("https://t", &test_run("b", status, reason), logs);
        assert_eq!(
            text("Unknown", "Running", None),
            format!("🟡 **CI running:** {}", link("b"))
        );
        assert_eq!(
            text("True", "Succeeded", None),
            format!("✅ **CI succeeded:** {}", link("b"))
        );
        assert_eq!(
            text("False", "Cancelled", None),
            format!("⏹️ **CI cancelled:** {} (`Cancelled`)", link("b"))
        );
        assert_eq!(
            text("False", "Failed", Some("compiling\nerror[E0308]\n")),
            format!(
                "🔴 **CI failed:** {} (`Failed`) Tasks Completed: 2 (Failed: 1, Cancelled 0), Skipped: 2\
                 \n\n```\ncompiling\nerror[E0308]\n```",
                link("b")
            )
        );
    }

    #[test]
    fn keeps_the_end_of_long_logs() {
        let logs = format!("{}the error", "é".repeat(MAX_LOG_BYTES));
        let text = message("https://t", &test_run("b", "False", "Failed"), Some(&logs));
        assert!(text.ends_with("the error\n```"));
        assert!(text.len() < MAX_LOG_BYTES + 500);
    }
}
