//! `!command` registry and dispatch.
//!
//! Adding a command: create a module exposing a `COMMAND`, then list it in [`ALL`].
//! `!help` is generated from the registry.

mod ask;
mod ci;
pub mod cilium;
pub mod debug;
mod help;
pub mod kyverno;
mod ping;
mod problems;
pub mod tofu;

use std::future::Future;
use std::pin::Pin;

use futures_util::stream::BoxStream;
use matrix_sdk::Room;
use matrix_sdk::ruma::OwnedEventId;
use matrix_sdk::ruma::events::room::message::Relation;
use tracing::warn;

use crate::alertmanager::Alertmanager;
use crate::cluster::Cluster;
use crate::config::Feature;
use crate::kubsage::{Event, Kubsage};
use crate::store::Shared;

/// Every registered command, in `!help` order.
pub const ALL: &[Command] = &[
    help::COMMAND,
    ping::COMMAND,
    ci::COMMAND,
    tofu::COMMAND,
    kyverno::COMMAND,
    cilium::COMMAND,
    problems::COMMAND,
    ask::COMMAND,
    debug::COMMAND,
];

pub struct Command {
    pub name: &'static str,
    /// Shown in `!help`, e.g. `!deploy <app> [--dry-run]`.
    pub usage: &'static str,
    pub summary: &'static str,
    /// Cluster state can be sensitive, so these only run in the ops room.
    pub ops_only: bool,
    /// The area it belongs to; gone, from `!help` too, when that's disabled.
    pub feature: Option<Feature>,
    pub run: Run,
}

/// How a command answers.
pub enum Run {
    /// Once, as a reply.
    Text(fn(Ctx) -> BoxFuture<Reply>),
    /// With kubsage's answer, growing in one message.
    Answer(fn(Ctx) -> BoxFuture<Answer>),
}

impl Command {
    pub fn enabled(&self, cluster: &Cluster) -> bool {
        self.feature.is_none_or(|feature| cluster.enabled(feature))
    }
}

/// Markdown sent back as a reply. An error is reported to the sender and logged.
pub type Reply = anyhow::Result<String>;
/// kubsage's events, posted as one growing message. An error is reported like a [`Reply`]'s.
pub type Answer = anyhow::Result<BoxStream<'static, Event>>;

/// What the handler sends back for a command.
pub enum Output {
    /// Markdown, as a reply to the command.
    Text(String),
    /// kubsage's events, for `answer::post`.
    Answer(BoxStream<'static, Event>),
}
pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// What a command gets to work with.
pub struct Ctx {
    pub room: Room,
    /// Text after the command name, trimmed. Commands parse it however they need.
    pub args: String,
    pub cluster: Cluster,
    /// `None` when `KUBSAGE_URL` isn't set.
    pub kubsage: Option<Kubsage>,
    /// The bot's own checks firing right now.
    pub alerts: Shared,
    /// The rule alerts firing right now. `None` when `ALERTMANAGER_URL` isn't set.
    pub alertmanager: Option<Alertmanager>,
    /// The thread or message the command was sent in reply to, if any.
    pub anchor: Option<Anchor>,
}

/// Where a command came from and what it can use: everything in [`Ctx`] but the arguments.
pub struct Env {
    pub room: Room,
    pub cluster: Cluster,
    pub kubsage: Option<Kubsage>,
    pub alerts: Shared,
    pub alertmanager: Option<Alertmanager>,
    pub anchor: Option<Anchor>,
}

/// Where a message sits: in a thread, or as a plain reply. Clients without threads (Element X
/// on iOS) can only reply, so commands and answers accept both.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Anchor {
    /// In the thread of this root event.
    Thread(OwnedEventId),
    /// A reply to this event, outside any thread.
    Reply(OwnedEventId),
}

impl Anchor {
    /// The anchor of a message with `relation`. A reply inside a thread parses as a thread
    /// relation, so it counts as the thread: its `m.in_reply_to` is only the in-thread quote.
    pub fn of<C>(relation: Option<&Relation<C>>) -> Option<Self> {
        match relation? {
            Relation::Thread(thread) => Some(Self::Thread(thread.event_id.clone())),
            Relation::Reply(reply) => Some(Self::Reply(reply.in_reply_to.event_id.clone())),
            _ => None,
        }
    }

    /// The thread's root, or the event replied to.
    pub fn event_id(&self) -> &OwnedEventId {
        match self {
            Self::Thread(id) | Self::Reply(id) => id,
        }
    }
}

/// Runs the command in `body`. `None` when `body` isn't a command, so the bot stays quiet.
pub async fn dispatch(body: &str, env: Env) -> Option<Output> {
    let (name, args) = parse(body)?;
    let Some(command) = find(name).filter(|command| command.enabled(&env.cluster)) else {
        return Some(Output::Text(format!(
            "unknown command `{name}`, try `!help`"
        )));
    };
    let ctx = Ctx {
        room: env.room,
        args: args.to_owned(),
        cluster: env.cluster,
        kubsage: env.kubsage,
        alerts: env.alerts,
        alertmanager: env.alertmanager,
        anchor: env.anchor,
    };
    match run(command, ctx).await {
        Ok(output) => Some(output),
        Err(err) => {
            warn!(command = command.name, "failed: {err:#}");
            Some(Output::Text(format!("`!{}` failed: {err}", command.name)))
        }
    }
}

async fn run(command: &Command, ctx: Ctx) -> anyhow::Result<Output> {
    if command.ops_only {
        ctx.cluster.ensure_ops_room(ctx.room.room_id())?;
    }
    match command.run {
        Run::Text(run) => run(ctx).await.map(Output::Text),
        Run::Answer(run) => run(ctx).await.map(Output::Answer),
    }
}

/// Splits `!name args…` into `("name", "args…")`. Anything else isn't a command.
fn parse(body: &str) -> Option<(&str, &str)> {
    let rest = body.trim().strip_prefix('!')?;
    let (name, args) = rest.split_once(char::is_whitespace).unwrap_or((rest, ""));
    let valid = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    valid.then_some((name, args.trim()))
}

fn find(name: &str) -> Option<&'static Command> {
    ALL.iter()
        .find(|command| command.name.eq_ignore_ascii_case(name))
}

#[cfg(test)]
mod tests {
    use matrix_sdk::ruma::events::relation::{Reply, Thread};
    use matrix_sdk::ruma::events::room::message::RoomMessageEventContentWithoutRelation;

    use super::*;

    #[test]
    fn parses_commands() {
        assert_eq!(parse("!ping"), Some(("ping", "")));
        assert_eq!(
            parse("  !deploy  app  --dry-run "),
            Some(("deploy", "app  --dry-run"))
        );
        assert_eq!(parse("!help\nmore"), Some(("help", "more")));
    }

    #[test]
    fn ignores_non_commands() {
        for body in ["ping", "", "!", "! ping", "!!!", "wow!", "!?"] {
            assert_eq!(parse(body), None, "{body:?}");
        }
    }

    #[test]
    fn finds_case_insensitively() {
        assert_eq!(find("PING").map(|command| command.name), Some("ping"));
        assert!(find("nope").is_none());
    }

    #[test]
    fn registry_is_consistent() {
        for (i, command) in ALL.iter().enumerate() {
            assert!(
                parse(command.usage).is_some_and(|(name, _)| name == command.name),
                "usage of {} must start with its name",
                command.name
            );
            assert!(
                ALL[..i].iter().all(|other| other.name != command.name),
                "duplicate {}",
                command.name
            );
        }
    }

    fn id(id: &str) -> OwnedEventId {
        OwnedEventId::try_from(id).expect("a valid event ID")
    }

    type Rel = Relation<RoomMessageEventContentWithoutRelation>;

    #[test]
    fn anchors_a_reply_to_the_event_replied_to() {
        let relation: Rel = Relation::Reply(Reply::with_event_id(id("$alert:x")));
        assert_eq!(
            Anchor::of(Some(&relation)),
            Some(Anchor::Reply(id("$alert:x")))
        );
    }

    #[test]
    fn anchors_a_reply_in_a_thread_to_the_thread() {
        let relation: Rel = Relation::Thread(Thread::reply(id("$alert:x"), id("$other:x")));
        assert_eq!(
            Anchor::of(Some(&relation)),
            Some(Anchor::Thread(id("$alert:x")))
        );
    }

    #[test]
    fn leaves_a_plain_message_unanchored() {
        assert_eq!(
            Anchor::of::<RoomMessageEventContentWithoutRelation>(None),
            None
        );
    }
}
