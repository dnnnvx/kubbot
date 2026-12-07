use super::{Command, Ctx, Reply, Run};

pub const COMMAND: Command = Command {
    name: "ping",
    usage: "!ping",
    summary: "check the bot is alive",
    ops_only: false,
    feature: None,
    run: Run::Text(|ctx| Box::pin(run(ctx))),
};

async fn run(_: Ctx) -> Reply {
    Ok("pong".to_owned())
}
