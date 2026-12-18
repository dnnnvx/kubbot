use super::{Command, Ctx, Reply, Run};
use crate::{alertmanager, problems};

pub const COMMAND: Command = Command {
    name: "problems",
    usage: "!problems",
    summary: "every alert firing right now, from the rules and the bot's own checks",
    ops_only: true,
    feature: None,
    run: Run::Text(|ctx| Box::pin(run(ctx))),
};

/// Alertmanager has them all: the rules' and the bot's own checks'.
async fn run(ctx: Ctx) -> Reply {
    let Some(alertmanager) = &ctx.alertmanager else {
        return Ok(
            "**Problems:** unknown, Alertmanager isn't set up (`ALERTMANAGER_URL`).".to_owned(),
        );
    };
    let lines: Vec<String> = alertmanager
        .firing()
        .await?
        .iter()
        .map(|alert| format!("{} {}", alertmanager::firing(&alert.labels), alert.line()))
        .collect();
    if lines.is_empty() {
        return Ok("**Problems:** none.".to_owned());
    }
    Ok(problems::summary("Problems", &lines))
}
