//! Matrix event handlers.

use matrix_sdk::event_handler::Ctx;
use matrix_sdk::ruma::OwnedEventId;
use matrix_sdk::ruma::events::room::member::StrippedRoomMemberEvent;
use matrix_sdk::ruma::events::room::message::{
    AddMentions, ForwardThread, MessageType, OriginalSyncRoomMessageEvent, Relation,
    RoomMessageEventContent,
};
use matrix_sdk::{Client, Room, RoomState};
use tracing::{error, info, warn};

use crate::answer;
use crate::cluster::Cluster;
use crate::commands::{self, Env, Output};
use crate::kubsage::Kubsage;

pub async fn on_invite(event: StrippedRoomMemberEvent, client: Client, room: Room) {
    if Some(event.state_key.as_ref()) != client.user_id() {
        return;
    }
    info!(room = %room.room_id(), inviter = %event.sender, "invited");
    if let Err(err) = room.join().await {
        warn!(room = %room.room_id(), "join failed: {err:#}");
    }
}

pub async fn on_message(
    event: OriginalSyncRoomMessageEvent,
    client: Client,
    room: Room,
    Ctx(cluster): Ctx<Cluster>,
    Ctx(kubsage): Ctx<Option<Kubsage>>,
) {
    if room.state() != RoomState::Joined || Some(event.sender.as_ref()) == client.user_id() {
        return;
    }
    let MessageType::Text(text) = &event.content.msgtype else {
        return;
    };
    let body = text.body.clone();
    let thread_root = thread_root(&event);

    // Commands run in their own task so a slow one doesn't stall the sync loop.
    tokio::spawn(async move {
        let env = Env {
            room: room.clone(),
            cluster,
            kubsage,
            thread_root: thread_root.clone(),
        };
        let reply = match commands::dispatch(&body, env).await {
            None => return,
            Some(Output::Text(reply)) => reply,
            Some(Output::Answer(events)) => {
                // In the command's thread, or a new one under the command.
                let root = thread_root.unwrap_or_else(|| event.event_id.clone());
                answer::post(&room, root, events).await;
                return;
            }
        };
        let content = RoomMessageEventContent::text_markdown(reply).make_reply_to(
            &event,
            ForwardThread::Yes,
            AddMentions::No,
        );
        let (room_id, sender) = (room.room_id(), &event.sender);
        let command = body.lines().next().unwrap_or_default();
        match room.send(content).await {
            Ok(sent) => {
                let event_id = sent.response.event_id;
                info!(room = %room_id, %sender, command, event = %event_id, "reply sent");
            }
            Err(err) => error!(room = %room_id, %sender, command, "sending reply failed: {err:#}"),
        }
    });
}

/// The root of the thread `event` was sent in.
fn thread_root(event: &OriginalSyncRoomMessageEvent) -> Option<OwnedEventId> {
    match &event.content.relates_to {
        Some(Relation::Thread(thread)) => Some(thread.event_id.clone()),
        _ => None,
    }
}
