//! Matrix event handlers.

use matrix_sdk::event_handler::Ctx;
use matrix_sdk::ruma::events::room::member::StrippedRoomMemberEvent;
use matrix_sdk::ruma::events::room::message::{
    AddMentions, ForwardThread, MessageType, OriginalSyncRoomMessageEvent, RoomMessageEventContent,
};
use matrix_sdk::{Client, Room, RoomState};
use tracing::{error, info, warn};

use crate::alertmanager::Alertmanager;
use crate::answer;
use crate::cluster::Cluster;
use crate::commands::{self, Anchor, Env, Output};
use crate::kubsage::Kubsage;
use crate::store::Shared;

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
    Ctx(alerts): Ctx<Shared>,
    Ctx(alertmanager): Ctx<Option<Alertmanager>>,
) {
    if room.state() != RoomState::Joined || Some(event.sender.as_ref()) == client.user_id() {
        return;
    }
    let MessageType::Text(text) = &event.content.msgtype else {
        return;
    };
    let body = text.body.clone();
    let anchor = Anchor::of(event.content.relates_to.as_ref());

    // Commands run in their own task so a slow one doesn't stall the sync loop.
    tokio::spawn(async move {
        let env = Env {
            room: room.clone(),
            cluster,
            kubsage,
            alerts,
            alertmanager,
            anchor: anchor.clone(),
        };
        let reply = match commands::dispatch(&body, env).await {
            None => return,
            Some(Output::Text(reply)) => reply,
            Some(Output::Answer(events)) => {
                // In the command's thread, else a plain reply: threads only when the sender
                // started one, since some clients can't open them.
                let to = match anchor {
                    Some(Anchor::Thread(root)) => Anchor::Thread(root),
                    _ => Anchor::Reply(event.event_id.clone()),
                };
                answer::post(&room, to, events).await;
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
