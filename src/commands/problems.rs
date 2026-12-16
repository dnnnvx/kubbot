use super::{Command, Ctx, Reply, Run};
use crate::problems;

pub const COMMAND: Command = Command {
    name: "problems",
    usage: "!problems",
    summary: "every alert firing right now, from the rules and the bot's own checks",
    ops_only: true,
    feature: None,
    run: Run::Text(|ctx| Box::pin(run(ctx))),
};

async fn run(ctx: Ctx) -> Reply {
    let lines: Vec<String> = ctx
        .alerts
        .lock()
        .await
        .active()
        .map(|alert| alert.summary().to_owned())
        .collect();
    if lines.is_empty() {
        return Ok("**Problems:** none.".to_owned());
    }
    Ok(problems::summary("Problems", &lines))
}
