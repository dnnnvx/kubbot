//! `!ask`: kubsage answers from the infra docs, as a reply to the question or in its thread.

use anyhow::Context;

use super::{Answer, Command, Ctx, Run};

pub const COMMAND: Command = Command {
    name: "ask",
    usage: "!ask <question>",
    summary: "Answers a question from the infra docs (kubsage)",
    ops_only: true,
    feature: None,
    run: Run::Answer(|ctx| Box::pin(run(ctx))),
};

/// kubsage's own limit: checked here for a clear message instead of a refused request.
const MAX_QUESTION_CHARS: usize = 500;

async fn run(ctx: Ctx) -> Answer {
    let kubsage = ctx.kubsage.context("kubsage isn't set up (KUBSAGE_URL)")?;
    check(&ctx.args)?;
    Ok(kubsage.ask(&ctx.args))
}

fn check(question: &str) -> anyhow::Result<()> {
    anyhow::ensure!(!question.is_empty(), "usage: `!ask <question>`");
    let length = question.chars().count();
    anyhow::ensure!(
        length <= MAX_QUESTION_CHARS,
        "the question is {length} characters, kubsage takes at most {MAX_QUESTION_CHARS}"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checks_the_question() {
        assert!(check("how do I expose an app?").is_ok());
        assert!(check("").is_err());
        assert!(check(&"é".repeat(MAX_QUESTION_CHARS)).is_ok());
        assert!(check(&"é".repeat(MAX_QUESTION_CHARS + 1)).is_err());
    }
}
