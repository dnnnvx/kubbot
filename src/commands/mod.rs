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
use tracing::warn;

use crate::cluster::Cluster;
use crate::config::Feature;
use crate::kubsage::{Event, Kubsage};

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
    /// With kubsage's answer, growing in a thread.
    Answer(fn(Ctx) -> BoxFuture<Answer>),
}

impl Command {
    pub fn enabled(&self, cluster: &Cluster) -> bool {
        self.feature.is_none_or(|feature| cluster.enabled(feature))
    }
}

/// Markdown sent back as a reply. An error is reported to the sender and logged.
pub type Reply = anyhow::Result<String>;
/// kubsage's events, posted in a thread. An error is reported like a [`Reply`]'s.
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
    /// The thread the command was sent in, if any.
    pub thread_root: Option<OwnedEventId>,
}

/// Where a command came from and what it can use: everything in [`Ctx`] but the arguments.
pub struct Env {
    pub room: Room,
    pub cluster: Cluster,
    pub kubsage: Option<Kubsage>,
    pub thread_root: Option<OwnedEventId>,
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
        thread_root: env.thread_root,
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
}
