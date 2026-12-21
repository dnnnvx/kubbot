//! `!debug [n]`, sent in an alert's thread or as a reply to it: kubsage explains the problem there.
//!
//! An alert message is one Alertmanager group, whose alerts come and go while the message is
//! edited. So the event carries only the group's labels, in an extra content key (end-to-end
//! encrypted like the text), and `!debug` asks Alertmanager which of its alerts fire now: no
//! state in the bot, and always the group as it is, whatever was edited since.

use anyhow::{Context, bail};
use futures_util::{StreamExt, stream};
use matrix_sdk::ruma::events::AnySyncTimelineEvent;
use matrix_sdk::ruma::events::room::message::RoomMessageEventContent;
use matrix_sdk::ruma::serde::Raw;
use matrix_sdk::ruma::{OwnedUserId, UserId};
use serde::Deserialize;

use super::{Anchor, Answer, Command, Ctx, Run};
use crate::alertmanager::Alert;
use crate::firing::Labels;
use crate::kubsage::Event;

pub const COMMAND: Command = Command {
    name: "debug",
    usage: "!debug [n]",
    summary: "In an alert's thread or as a reply to it: asks kubsage what's wrong (`n` picks one of a group's alerts)",
    ops_only: true,
    feature: None,
    run: Run::Answer(|ctx| Box::pin(run(ctx))),
};

/// The content key holding the group's labels. Namespaced, as the spec asks of custom keys.
const FIELD: &str = "net.casasulgorgo.alert-group";

async fn run(ctx: Ctx) -> Answer {
    let kubsage = ctx.kubsage.context("kubsage isn't set up (KUBSAGE_URL)")?;
    let alertmanager = ctx
        .alertmanager
        .context("Alertmanager isn't set up (ALERTMANAGER_URL)")?;
    let pick = pick(&ctx.args)?;
    let alert = ctx
        .anchor
        .as_ref()
        .map(Anchor::event_id)
        .context("send `!debug` in an alert's thread, or as a reply to it")?;
    let alert = ctx
        .room
        .event(alert, None)
        .await
        .context("fetching the alert")?;
    let client = ctx.room.client();
    let bot = client.user_id().context("the bot isn't logged in")?;
    let group = read(alert.raw(), bot)?;
    let firing = alertmanager.firing_in(&group).await?;
    let alert = match choose(&firing, pick)? {
        Choice::One(alert) => alert,
        Choice::List(text) => return Ok(stream::once(async { Event::Done { text } }).boxed()),
    };
    let problem = alert
        .problem()
        .with_context(|| format!("kubsage can't diagnose `{}`", alert.name()))?;
    // Named first, so a pick that a resolve shifted reads as the wrong alert at once.
    let line = alert.line();
    Ok(kubsage
        .diagnose(&problem)
        .map(move |event| match event {
            Event::Done { text } => Event::Done {
                text: format!("**{line}**\n\n{text}"),
            },
            other => other,
        })
        .boxed())
}

enum Choice<'a> {
    One(&'a Alert),
    List(String),
}

/// `!debug` alone diagnoses a group's only alert and lists several; `!debug <n>` picks the
/// n-th of that list, which numbers firing alerts only.
fn choose(firing: &[Alert], pick: Option<usize>) -> anyhow::Result<Choice<'_>> {
    match (firing, pick) {
        ([], _) => bail!("nothing in this group fires any more"),
        ([only], None) => Ok(Choice::One(only)),
        (_, None) => {
            let lines: Vec<String> = firing
                .iter()
                .enumerate()
                .map(|(i, alert)| format!("{}. {}", i + 1, alert.line()))
                .collect();
            Ok(Choice::List(format!(
                "{} alerts fire in this group: send `!debug <n>` for one.\n\n{}",
                firing.len(),
                lines.join("\n")
            )))
        }
        (_, Some(n)) => n
            .checked_sub(1)
            .and_then(|i| firing.get(i))
            .map(Choice::One)
            .with_context(|| format!("there's no alert {n} firing: send `!debug` for the list")),
    }
}

fn pick(args: &str) -> anyhow::Result<Option<usize>> {
    if args.is_empty() {
        return Ok(None);
    }
    args.parse()
        .map(Some)
        .ok()
        .context("`!debug` takes an alert's number from its list, e.g. `!debug 2`")
}

/// The alert's content with the group's labels added under [`FIELD`], ready for `Room::send_raw`.
pub fn attach(
    content: &RoomMessageEventContent,
    group: &Labels,
) -> serde_json::Result<serde_json::Value> {
    let mut json = serde_json::to_value(content)?;
    json[FIELD] = serde_json::to_value(group)?;
    Ok(json)
}

/// The group labels carried by `alert`. Only the bot's own events count: anyone in the room
/// could post a message with this key and point `!debug` at a group of their choosing.
fn read(alert: &Raw<AnySyncTimelineEvent>, bot: &UserId) -> anyhow::Result<Labels> {
    #[derive(Deserialize)]
    struct Alert {
        sender: OwnedUserId,
        content: Content,
    }
    #[derive(Deserialize)]
    struct Content {
        #[serde(rename = "net.casasulgorgo.alert-group")]
        group: Option<Labels>,
    }

    let alert: Alert =
        serde_json::from_str(alert.json().get()).context("the alert isn't readable")?;
    anyhow::ensure!(alert.sender == bot, "that isn't one of my alerts");
    alert
        .content
        .group
        .context("that message isn't an alert group: `!debug` needs one")
}

#[cfg(test)]
mod tests {
    use matrix_sdk::ruma::user_id;

    use super::*;

    fn group() -> Labels {
        [("alertname", "PodStuck"), ("namespace", "app")]
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .into()
    }

    fn alert(pod: &str, starts_at: &str) -> Alert {
        serde_json::from_value(serde_json::json!({
            "labels": { "alertname": "PodStuck", "namespace": "app", "pod": pod, "container": "app" },
            "annotations": { "summary": format!("`app/{pod}` is stuck"), "reason": "CrashLoopBackOff" },
            "startsAt": starts_at,
        }))
        .expect("a valid alert")
    }

    /// A timeline event as the homeserver returns it, around `content`.
    fn event(sender: &str, content: &serde_json::Value) -> Raw<AnySyncTimelineEvent> {
        let event = serde_json::json!({
            "type": "m.room.message",
            "event_id": "$alert",
            "sender": sender,
            "origin_server_ts": 0,
            "content": content,
        });
        Raw::from_json_string(event.to_string()).expect("the test event is valid JSON")
    }

    #[test]
    fn reads_back_the_group_the_alert_carries() {
        let content = RoomMessageEventContent::text_markdown("🟠 **Firing:** PodStuck (2)");
        let sent = attach(&content, &group()).expect("an alert always serializes");
        let read = read(
            &event("@kubbot:example.org", &sent),
            user_id!("@kubbot:example.org"),
        );
        assert_eq!(read.expect("the bot's own alert"), group());
    }

    #[test]
    fn ignores_groups_posted_by_others() {
        let content = RoomMessageEventContent::text_plain("fake alert");
        let sent = attach(&content, &group()).expect("an alert always serializes");
        let read = read(
            &event("@mallory:example.org", &sent),
            user_id!("@kubbot:example.org"),
        );
        assert!(read.is_err());
    }

    #[test]
    fn says_so_when_the_message_is_no_alert_group() {
        let plain = serde_json::to_value(RoomMessageEventContent::text_plain("🟢 CI succeeded"))
            .expect("content always serializes");
        let read = read(
            &event("@kubbot:example.org", &plain),
            user_id!("@kubbot:example.org"),
        );
        assert_eq!(
            read.expect_err("no field").to_string(),
            "that message isn't an alert group: `!debug` needs one"
        );
    }

    #[test]
    fn one_alert_is_diagnosed_several_are_listed_and_picked() {
        let one = [alert("a", "2026-12-21T12:00:00Z")];
        assert!(matches!(choose(&one, None), Ok(Choice::One(found)) if found.labels["pod"] == "a"));

        let two = [
            alert("a", "2026-12-21T12:00:00Z"),
            alert("b", "2026-12-21T12:05:00Z"),
        ];
        let Ok(Choice::List(list)) = choose(&two, None) else {
            panic!("several alerts are listed");
        };
        assert_eq!(
            list,
            "2 alerts fire in this group: send `!debug <n>` for one.\n\n\
             1. PodStuck: `app/a` is stuck\n2. PodStuck: `app/b` is stuck"
        );
        assert!(
            matches!(choose(&two, Some(2)), Ok(Choice::One(found)) if found.labels["pod"] == "b")
        );
        assert!(choose(&two, Some(0)).is_err());
        assert!(choose(&two, Some(3)).is_err());
        assert!(choose(&[], None).is_err());
    }

    #[test]
    fn takes_nothing_or_a_number() {
        assert_eq!(pick("").unwrap(), None);
        assert_eq!(pick("2").unwrap(), Some(2));
        assert!(pick("two").is_err());
    }
}
