//! Posts CI runs to the ops room, and sends the bot's own checks to Alertmanager: pending tofu
//! plans, Kyverno policy failures, invalid Cilium network policies and stuck pods.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::Debug;
use std::future;
use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::{Stream, StreamExt};
use jiff::{SignedDuration, Timestamp};
use k8s_openapi::serde::de::DeserializeOwned;
use kube::api::DynamicObject;
use kube::runtime::{WatchStreamExt, watcher};
use kube::{Api, Resource};
use matrix_sdk::ruma::events::relation::Reply;
use matrix_sdk::ruma::events::room::message::{
    Relation, ReplacementMetadata, RoomMessageEventContent,
};
use matrix_sdk::ruma::{OwnedEventId, RoomId};
use matrix_sdk::{Client, Room};
use serde::Serialize;
use tracing::{error, info, warn};

use crate::alertmanager::Alertmanager;
use crate::cluster::{Cluster, RunState, run_link, run_name, run_state};
use crate::commands::debug;
use crate::commands::tofu::Plan;
use crate::firing::{Alert, Firing, Key, Labels};
use crate::markdown::{code_block, tail};
use crate::problems::{self, Problem};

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

/// How often the bot's own alerts are resent to Alertmanager while they hold.
const RESEND_EVERY: Duration = Duration::from_secs(60);

/// An alert not resent within this ends by itself in Alertmanager: it was fixed, or the bot or its
/// watch died. Several resends long, so a failed send or a restart resolves nothing, and a problem
/// that flaps back within it (a pull retry between `ErrImagePull` and `ImagePullBackOff`, a crash
/// loop's short runs) stays one alert: Alertmanager merges overlapping ones, keeping the first start.
const RESEND_LEEWAY: SignedDuration = SignedDuration::from_mins(5);

/// Sends the bot's own checks' alerts to Alertmanager, which groups, posts and repeats them like
/// the rules'.
#[derive(Clone)]
pub struct Alerter {
    alertmanager: Alertmanager,
    firing: Arc<tokio::sync::Mutex<Firing>>,
}

impl Alerter {
    pub fn new(alertmanager: Alertmanager) -> Self {
        Self {
            alertmanager,
            firing: Arc::default(),
        }
    }

    /// The new ones are sent now, the others with the next resend.
    async fn fire(&self, alerts: Vec<Alert>) {
        let new: Vec<Alert> = {
            let mut firing = self.firing.lock().await;
            alerts
                .into_iter()
                .filter(|alert| firing.fire(alert.clone()))
                .collect()
        };
        self.send(&new, Timestamp::now() + RESEND_LEEWAY).await;
    }

    /// No longer resent, so they end within `RESEND_LEEWAY`. Not sent ending now: a flap would
    /// post a resolve and a new alert each time.
    async fn resolve(&self, keys: &[Key]) {
        let mut firing = self.firing.lock().await;
        for key in keys {
            firing.resolve(key);
        }
    }

    /// A failure is only logged: the next resend carries what's still firing.
    async fn send(&self, alerts: &[Alert], ends_at: Timestamp) {
        let postable: Vec<_> = alerts.iter().map(|alert| alert.postable(ends_at)).collect();
        if let Err(err) = self.alertmanager.send(&postable).await {
            warn!(alerts = alerts.len(), "{err:#}");
        }
    }

    /// Forever: everything firing, so Alertmanager keeps it open and gets what a failed send lost.
    pub async fn resend(self) {
        let mut ticks = tokio::time::interval(RESEND_EVERY);
        loop {
            ticks.tick().await;
            let alerts: Vec<Alert> = self.firing.lock().await.all().cloned().collect();
            self.send(&alerts, Timestamp::now() + RESEND_LEEWAY).await;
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
        let mut watched = Watched::default();
        let mut events = pin!(events(api, config));
        while let Some(event) = events.next().await {
            let found = watched.change(&event, &find, Timestamp::now());
            self.resolve(&found.resolved).await;
            self.fire(found.fired).await;
        }
    }

    /// Checks forever, the first time right away. A pending plan fires once its text is stored,
    /// and resolves once it's applied.
    pub async fn poll_tofu(self, cluster: Cluster, every: Duration) {
        let (namespace, name) = (&cluster.tofu_namespace, &cluster.tofu_terraform);
        let drift = |now| {
            Problem {
                labels: problems::labels(
                    "TofuDrift",
                    &[("namespace", Some(namespace)), ("terraform", Some(name))],
                ),
                summary: format!("tofu `{namespace}/{name}` has a plan to apply"),
                details: None,
            }
            .alert(now)
        };
        let key = drift(Timestamp::now()).key();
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
            match plan.stored_pending().map(|_| plan.render()) {
                None => self.resolve(std::slice::from_ref(&key)).await,
                Some(Ok(description)) => {
                    let mut alert = drift(Timestamp::now());
                    alert
                        .annotations
                        .insert("description".to_owned(), description);
                    self.fire(vec![alert]).await;
                }
                Some(Err(err)) => error!("rendering the tofu plan failed: {err:#}"),
            }
        }
    }
}

/// Edits the message of `event` into `text`, which clients don't notify of.
pub async fn edit(
    client: &Client,
    room_id: &RoomId,
    event: OwnedEventId,
    text: String,
) -> Option<OwnedEventId> {
    let content = RoomMessageEventContent::text_markdown(text)
        .make_replacement(ReplacementMetadata::new(event, None));
    post(client, room_id, content).await
}

/// Sends to the ops room. The event ID is what a later edit refers to.
pub async fn post(
    client: &Client,
    room_id: &RoomId,
    content: RoomMessageEventContent,
) -> Option<OwnedEventId> {
    let alert = first_line(&content);
    let room = ops_room(client, room_id, &alert)?;
    let sent = room.send(content).await.map(|sent| sent.response.event_id);
    log_sent(sent, room_id, &alert)
}

/// Like [`post`], with the alert group's labels in the event for `!debug` (see `commands::debug`).
pub async fn post_group(
    client: &Client,
    room_id: &RoomId,
    content: &RoomMessageEventContent,
    group: &Labels,
) -> Option<OwnedEventId> {
    let alert = first_line(content);
    let room = ops_room(client, room_id, &alert)?;
    let json = match debug::attach(content, group) {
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

/// The first line says what the alert is, e.g. `🔴 **CI failed:** [run](…)`. Always a circle,
/// coloured by state.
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

/// What one watch fired, by object, to resolve the alerts that went away. Memory only: a restart
/// lists again, and what's still broken fires again, which Alertmanager knows it already posted.
#[derive(Default)]
struct Watched {
    /// The keys of each object's alerts at its last event, by UID. Healthy objects get no entry,
    /// so their frequent updates cost nothing.
    alerts: HashMap<String, BTreeSet<Key>>,
    /// The UIDs the listing in progress has seen.
    listing: Option<HashSet<String>>,
}

/// What one watch event found.
#[derive(Default)]
struct Found {
    /// Everything the changed object has wrong, new or not: [`Firing`] tells the new apart.
    fired: Vec<Alert>,
    resolved: Vec<Key>,
}

impl Watched {
    fn change<K: Resource>(
        &mut self,
        event: &watcher::Event<K>,
        find: impl Fn(&K) -> Vec<Problem>,
        now: Timestamp,
    ) -> Found {
        let mut found = Found::default();
        match event {
            watcher::Event::Init => self.listing = Some(HashSet::new()),
            // A re-list, after a restart or a watch error, is checked too, catching what broke meanwhile.
            watcher::Event::InitApply(object) => {
                if let (Some(listing), Some(uid)) = (&mut self.listing, &object.meta().uid) {
                    listing.insert(uid.clone());
                }
                self.apply(object, find, now, &mut found);
            }
            watcher::Event::Apply(object) => self.apply(object, find, now, &mut found),
            watcher::Event::Delete(object) => {
                if let Some(uid) = &object.meta().uid {
                    self.clear(uid, &mut found);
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
                        self.clear(&uid, &mut found);
                    }
                }
            }
        }
        found
    }

    /// Fires the object's problems, and resolves those it had at its last event and lost.
    fn apply<K: Resource>(
        &mut self,
        object: &K,
        find: impl Fn(&K) -> Vec<Problem>,
        now: Timestamp,
        found: &mut Found,
    ) {
        let Some(uid) = object.meta().uid.clone() else {
            return;
        };
        let alerts: Vec<Alert> = find(object)
            .into_iter()
            .map(|problem| problem.alert(now))
            .collect();
        let keys: BTreeSet<Key> = alerts.iter().map(Alert::key).collect();
        let had = self.alerts.remove(&uid).unwrap_or_default();
        found.resolved.extend(had.difference(&keys).cloned());
        if !keys.is_empty() {
            self.alerts.insert(uid, keys);
        }
        found.fired.extend(alerts);
    }

    fn clear(&mut self, uid: &str, found: &mut Found) {
        found
            .resolved
            .extend(self.alerts.remove(uid).unwrap_or_default());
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
        RunState::Succeeded => return format!("🟢 **CI succeeded:** {link}"),
        RunState::Cancelled(reason) => return format!("🟣 **CI cancelled:** {link} (`{reason}`)"),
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
    use crate::firing::{DEBUG_ANNOTATION, at};
    use crate::kubsage;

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

    fn fail(policy: &str) -> serde_json::Value {
        serde_json::json!({ "policy": policy, "rule": policy, "result": "fail", "message": "no" })
    }

    fn report(uid: &str, policies: &[&str]) -> DynamicObject {
        let results: Vec<_> = policies.iter().map(|policy| fail(policy)).collect();
        crate::commands::kyverno::test_report(uid, &serde_json::json!(results))
    }

    fn step(watched: &mut Watched, event: &watcher::Event<DynamicObject>) -> (usize, usize) {
        let found = watched.change(event, problems::policy_failures, at(0));
        (found.fired.len(), found.resolved.len())
    }

    #[test]
    fn fires_what_an_object_has_and_resolves_what_went_away() {
        let mut watched = Watched::default();
        let apply = |uid, policies| watcher::Event::Apply(report(uid, policies));

        assert_eq!(
            step(&mut watched, &apply("a", &["signed", "labels"])),
            (2, 0)
        );
        assert_eq!(step(&mut watched, &apply("b", &["limits"])), (1, 0));
        // A background scan rewriting the same results fires them again: Firing knows they aren't new.
        assert_eq!(
            step(&mut watched, &apply("a", &["signed", "labels"])),
            (2, 0)
        );
        // Fixed: resolved. Object deleted: resolved.
        assert_eq!(step(&mut watched, &apply("a", &["signed"])), (1, 1));
        let deleted = watcher::Event::Delete(report("b", &["limits"]));
        assert_eq!(step(&mut watched, &deleted), (0, 1));

        // Deleted while the watch was down: the re-list doesn't list it, so it's resolved at the end.
        assert_eq!(step(&mut watched, &watcher::Event::Init), (0, 0));
        let relisted = watcher::Event::InitApply(report("z", &[]));
        assert_eq!(step(&mut watched, &relisted), (0, 0));
        assert_eq!(step(&mut watched, &watcher::Event::InitDone), (0, 1));
        assert!(watched.alerts.is_empty());
    }

    #[test]
    fn a_problem_is_a_warning_kubsage_can_diagnose() {
        let mut watched = Watched::default();
        let event = watcher::Event::Apply(report("a", &["signed"]));
        let found = watched.change(&event, problems::policy_failures, at(0));
        let alert = &found.fired[0];
        assert_eq!(alert.labels["alertname"], "KyvernoPolicyFailure");
        assert_eq!(alert.labels["severity"], "warning");
        let details: kubsage::Problem =
            serde_json::from_str(&alert.annotations[DEBUG_ANNOTATION]).unwrap();
        assert!(matches!(details, kubsage::Problem::PolicyReport { .. }));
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
            format!("🟢 **CI succeeded:** {}", link("b"))
        );
        assert_eq!(
            text("False", "Cancelled", None),
            format!("🟣 **CI cancelled:** {} (`Cancelled`)", link("b"))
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
