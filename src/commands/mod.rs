//! `!command` registry and dispatch.
//!
//! Adding a command: create a module exposing a `COMMAND`, then list it in [`ALL`].
//! `!help` is generated from the registry.

mod ci;
pub mod cilium;
mod help;
pub mod kyverno;
mod ping;
mod problems;
pub mod tofu;

use std::future::Future;
use std::pin::Pin;

use matrix_sdk::Room;
use tracing::warn;

use crate::cluster::Cluster;
use crate::config::Feature;

/// Every registered command, in `!help` order.
pub const ALL: &[Command] = &[
    help::COMMAND,
    ping::COMMAND,
    ci::COMMAND,
    tofu::COMMAND,
    kyverno::COMMAND,
    cilium::COMMAND,
    problems::COMMAND,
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
    pub run: fn(Ctx) -> BoxFuture<Reply>,
}

impl Command {
    pub fn enabled(&self, cluster: &Cluster) -> bool {
        self.feature.is_none_or(|feature| cluster.enabled(feature))
    }
}

/// Markdown sent back as a reply. An error is reported to the sender and logged.
pub type Reply = anyhow::Result<String>;
pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// What a command gets to work with.
pub struct Ctx {
    pub room: Room,
    /// Text after the command name, trimmed. Commands parse it however they need.
    pub args: String,
    pub cluster: Cluster,
}

/// Runs the command in `body`. `None` when `body` isn't a command, so the bot stays quiet.
pub async fn dispatch(body: &str, room: Room, cluster: Cluster) -> Option<String> {
    let (name, args) = parse(body)?;
    let Some(command) = find(name).filter(|command| command.enabled(&cluster)) else {
        return Some(format!("unknown command `{name}`, try `!help`"));
    };
    let ctx = Ctx {
        room,
        args: args.to_owned(),
        cluster,
    };
    match run(command, ctx).await {
        Ok(reply) => Some(reply),
        Err(err) => {
            warn!(command = command.name, "failed: {err:#}");
            Some(format!("`!{}` failed: {err}", command.name))
        }
    }
}

async fn run(command: &Command, ctx: Ctx) -> Reply {
    if command.ops_only {
        ctx.cluster.ensure_ops_room(ctx.room.room_id())?;
    }
    (command.run)(ctx).await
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
