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
    let mut lines: Vec<String> = Vec::new();
    // Unreachable is said, not hidden: an empty list must mean nothing is firing.
    if let Some(alertmanager) = &ctx.alertmanager {
        match alertmanager.firing().await {
            Ok(alerts) => lines.extend(alerts.iter().map(|alert| alert.headline())),
            Err(err) => lines.push(format!("⚠️ rule alerts unknown: {err:#}")),
        }
    }
    let own = ctx.alerts.lock().await;
    lines.extend(own.active().map(|alert| alert.summary().to_owned()));
    if lines.is_empty() {
        return Ok("**Problems:** none.".to_owned());
    }
    Ok(problems::summary("Problems", &lines))
}
