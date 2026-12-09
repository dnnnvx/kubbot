//! kubsage's answer as one Matrix message, in a thread or as a reply, edited with a new line
//! per event:
//!
//! ```text
//! queued, position 1
//! inspecting the pod and its events…
//! asking the model…
//! The container is killed for memory [1] …
//! ```
//!
//! The text is built by [`Transcript`], which is pure and tested; [`post`] only sends it.

use futures_util::StreamExt;
use futures_util::stream::BoxStream;
use matrix_sdk::Room;
use matrix_sdk::ruma::OwnedEventId;
use matrix_sdk::ruma::events::Mentions;
use matrix_sdk::ruma::events::relation::{Reply, Thread};
use matrix_sdk::ruma::events::room::message::{
    Relation, ReplacementMetadata, RoomMessageEventContent,
};
use tracing::warn;

use crate::commands::Anchor;
use crate::kubsage::{Event, Failure};
use crate::markdown;

/// An edit holds the text twice (the fallback body and the new content) in an event capped at
/// 65 KB. Real answers are a few KB, so only a broken one gets cut.
const MAX_ANSWER_BYTES: usize = 20_000;

/// Posts `events` as one message at `to`: the first event as a new message, every later one as
/// an edit of it. Sending errors are logged, never returned: the answer is a
/// courtesy on top of the alert or question, which is already in the room.
pub async fn post(room: &Room, to: Anchor, mut events: BoxStream<'static, Event>) {
    let mut transcript = Transcript::default();
    let mut reply: Option<OwnedEventId> = None;
    while let Some(event) = events.next().await {
        transcript.push(&event);
        let content = content(&transcript.text());
        match &reply {
            None => reply = send(room, anchored(content, to.clone())).await,
            Some(reply) => {
                let edit = ReplacementMetadata::new(reply.clone(), Some(Mentions::new()));
                send(room, content.make_replacement(edit)).await;
            }
        }
    }
}

/// Plain text with an explicit, empty mention list. The text comes from a model reading logs
/// and docs, so it may contain `@room` or a user ID; listing no mentions turns off the push
/// rules that would match those words in the body and ping people.
fn content(text: &str) -> RoomMessageEventContent {
    RoomMessageEventContent::text_plain(text).add_mentions(Mentions::new())
}

/// A thread relation carries a reply to the root, the fallback for clients without threads.
fn anchored(mut content: RoomMessageEventContent, to: Anchor) -> RoomMessageEventContent {
    content.relates_to = Some(match to {
        Anchor::Thread(root) => Relation::Thread(Thread::plain(root.clone(), root)),
        Anchor::Reply(event) => Relation::Reply(Reply::with_event_id(event)),
    });
    content
}

async fn send(room: &Room, content: RoomMessageEventContent) -> Option<OwnedEventId> {
    match room.send(content).await {
        Ok(sent) => Some(sent.response.event_id),
        Err(err) => {
            warn!(room = %room.room_id(), "sending a kubsage answer failed: {err:#}");
            None
        }
    }
}

/// The reply's text so far: one line per event.
#[derive(Default)]
struct Transcript {
    lines: Vec<String>,
}

impl Transcript {
    fn push(&mut self, event: &Event) {
        self.lines.push(line(event));
    }

    fn text(&self) -> String {
        self.lines.join("\n")
    }
}

fn line(event: &Event) -> String {
    match event {
        Event::Queued { position } => format!("queued, position {position}"),
        Event::Step { step } => format!("{step}…"),
        Event::Done { text } => {
            let answer = markdown::head(text, MAX_ANSWER_BYTES);
            if answer.len() < text.len() {
                format!("{answer}… (cut)")
            } else {
                answer.to_owned()
            }
        }
        Event::Failed { reason } => format!("no answer: {}", failure(*reason)),
    }
}

/// What a reader can do about it: no internals, those are in kubsage's and kubbot's logs.
fn failure(reason: Failure) -> &'static str {
    match reason {
        Failure::Timeout => "kubsage ran out of time",
        Failure::Unavailable => "kubsage couldn't reach the cluster, the model or its docs",
        Failure::Busy => "kubsage is busy, try again later",
        Failure::Rejected => "kubsage refused the request (a kubbot bug, see its log)",
        Failure::Unreachable => "kubsage is unreachable",
        Failure::CutOff => "the answer was cut off, kubsage may have restarted",
        Failure::Garbled => "kubsage sent something unreadable",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn transcript(events: &[Event]) -> String {
        let mut transcript = Transcript::default();
        for event in events {
            transcript.push(event);
        }
        transcript.text()
    }

    #[test]
    fn adds_a_line_per_event() {
        let text = transcript(&[
            Event::Queued { position: 1 },
            Event::Step {
                step: "reading the previous logs".to_owned(),
            },
            Event::Done {
                text: "OOMKilled [1]".to_owned(),
            },
        ]);
        assert_eq!(
            text,
            "queued, position 1\nreading the previous logs…\nOOMKilled [1]"
        );
    }

    #[test]
    fn explains_a_failure_without_internals() {
        let text = transcript(&[Event::Queued { position: 3 }, Failure::Busy.into()]);
        assert_eq!(
            text,
            "queued, position 3\nno answer: kubsage is busy, try again later"
        );
    }

    #[test]
    fn cuts_an_oversized_answer() {
        let text = transcript(&[Event::Done {
            text: "é".repeat(MAX_ANSWER_BYTES),
        }]);
        assert!(text.len() <= MAX_ANSWER_BYTES + "… (cut)".len());
        assert!(text.ends_with("… (cut)"));
    }

    #[test]
    fn sends_an_empty_mention_list() {
        let event = serde_json::to_value(content("@room look at this"))
            .expect("message content always serializes");
        assert_eq!(event["m.mentions"], serde_json::json!({}));
    }

    #[test]
    fn replies_in_the_thread_of_the_root() {
        let root = OwnedEventId::try_from("$alert:example.org").expect("a valid event ID");
        let content = anchored(content("x"), Anchor::Thread(root.clone()));
        let Some(Relation::Thread(thread)) = content.relates_to else {
            panic!("not a thread relation: {:?}", content.relates_to);
        };
        assert_eq!(thread.event_id, root);
    }

    #[test]
    fn replies_to_the_event() {
        let command = OwnedEventId::try_from("$ask:example.org").expect("a valid event ID");
        let content = anchored(content("x"), Anchor::Reply(command.clone()));
        let Some(Relation::Reply(reply)) = content.relates_to else {
            panic!("not a reply: {:?}", content.relates_to);
        };
        assert_eq!(reply.in_reply_to.event_id, command);
    }
}
