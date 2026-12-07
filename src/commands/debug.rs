//! `!debug`, sent in the thread of an alert: kubsage explains the problem there.
//!
//! An alert event carries its problem as typed fields in an extra content key (end-to-end
//! encrypted like the text), so `!debug` needs no state: it reads the thread's root back.

use anyhow::Context;
use matrix_sdk::ruma::events::AnySyncTimelineEvent;
use matrix_sdk::ruma::events::room::message::RoomMessageEventContent;
use matrix_sdk::ruma::serde::Raw;
use matrix_sdk::ruma::{OwnedUserId, UserId};
use serde::Deserialize;

use super::{Answer, Command, Ctx, Run};
use crate::kubsage;

pub const COMMAND: Command = Command {
    name: "debug",
    usage: "!debug",
    summary: "In an alert's thread: asks kubsage what's wrong",
    ops_only: true,
    feature: None,
    run: Run::Answer(|ctx| Box::pin(run(ctx))),
};

/// The content key holding the problem. Namespaced, as the spec asks of custom keys.
const FIELD: &str = "net.casasulgorgo.kubsage";

async fn run(ctx: Ctx) -> Answer {
    let kubsage = ctx.kubsage.context("kubsage isn't set up (KUBSAGE_URL)")?;
    let root = ctx
        .thread_root
        .context("send `!debug` in the thread of an alert")?;
    let alert = ctx
        .room
        .event(&root, None)
        .await
        .context("fetching the alert")?;
    let client = ctx.room.client();
    let bot = client.user_id().context("the bot isn't logged in")?;
    let problem = read(alert.raw(), bot)?;
    Ok(kubsage.diagnose(&problem))
}

/// The alert's content with `problem` added under [`FIELD`], ready for `Room::send_raw`.
pub fn attach(
    content: &RoomMessageEventContent,
    problem: &kubsage::Problem,
) -> serde_json::Result<serde_json::Value> {
    let mut json = serde_json::to_value(content)?;
    json[FIELD] = serde_json::to_value(problem)?;
    Ok(json)
}

/// The problem carried by `alert`. Only the bot's own events count: anyone in the room could
/// post a message with this key, choosing the names kubsage then reads.
fn read(alert: &Raw<AnySyncTimelineEvent>, bot: &UserId) -> anyhow::Result<kubsage::Problem> {
    #[derive(Deserialize)]
    struct Alert {
        sender: OwnedUserId,
        content: Content,
    }
    #[derive(Deserialize)]
    struct Content {
        #[serde(rename = "net.casasulgorgo.kubsage")]
        problem: Option<kubsage::Problem>,
    }

    let alert: Alert =
        serde_json::from_str(alert.json().get()).context("the thread's root isn't readable")?;
    anyhow::ensure!(
        alert.sender == bot,
        "the thread's root isn't one of my alerts"
    );
    alert
        .content
        .problem
        .context("kubsage can't diagnose this alert")
}

#[cfg(test)]
mod tests {
    use matrix_sdk::ruma::user_id;

    use super::*;

    fn problem() -> kubsage::Problem {
        kubsage::Problem::Container {
            namespace: "app".to_owned(),
            pod: "app-1".to_owned(),
            container: "app".to_owned(),
            reason: "CrashLoopBackOff".to_owned(),
        }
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
    fn reads_back_what_the_alert_carries() {
        let content = RoomMessageEventContent::text_markdown("💥 **Pod:** …");
        let sent = attach(&content, &problem()).expect("an alert always serializes");
        let read = read(
            &event("@kubbot:example.org", &sent),
            user_id!("@kubbot:example.org"),
        );
        assert_eq!(read.expect("the bot's own alert"), problem());
    }

    #[test]
    fn ignores_problems_posted_by_others() {
        let content = RoomMessageEventContent::text_plain("fake alert");
        let sent = attach(&content, &problem()).expect("an alert always serializes");
        let read = read(
            &event("@mallory:example.org", &sent),
            user_id!("@kubbot:example.org"),
        );
        assert!(read.is_err());
    }

    #[test]
    fn says_so_when_the_alert_has_no_problem() {
        let plain = serde_json::to_value(RoomMessageEventContent::text_plain("✅ CI succeeded"))
            .expect("content always serializes");
        let read = read(
            &event("@kubbot:example.org", &plain),
            user_id!("@kubbot:example.org"),
        );
        assert_eq!(
            read.expect_err("no field").to_string(),
            "kubsage can't diagnose this alert"
        );
    }
}
