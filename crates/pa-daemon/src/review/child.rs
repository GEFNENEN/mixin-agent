//! The reviewer-child runner: one ordinary review subagent per review run.
//!
//! A review run needs repository access — shell, git, HTTP, MCP, skills —
//! without putting the review itself into the parent conversation. This
//! runner spawns an [`RlmSpawnKind::Review`] child through the normal
//! subagent host, waits for its final answer, and leaves the child in the
//! roster and its durable session file intact. The child gets the same
//! worker, tool surface, permissions, model allowlist, and recursion depth
//! as every other subagent; only its prompt and `reviewChild` marker are
//! special.
//!
//! The runner does not read or write the review ledger. Applying the final
//! proposal belongs to the worker.

use std::sync::Arc;
use std::time::Instant;

use tokio_util::sync::CancellationToken;

use pa_core::session_engine::rlm_host::{RlmSpawnKind, RlmSpawnRequest, RlmSubagentHost};
use pa_types::daemon::ReviewOutputLanguage;

use super::limits::REVIEW_DEFAULT_FORMAT_RETRIES;
use crate::rlm_children::SupervisorChildSessions;

/// One review child's start request.
#[derive(Debug, Clone)]
pub struct ReviewChildRequest {
    /// The review prompt (instructions, output contract, and the rules the
    /// child must follow).
    pub prompt: String,
    /// Caller-supplied context (the changed files, diff, issue text, or a
    /// previous round's notes). Appended after the prompt and the
    /// output-language notice, separated by a blank line; empty context adds
    /// no transcript text.
    pub context: String,
    /// Model selector; the parent's model when absent.
    pub model: Option<String>,
    /// Thinking level; the parent's level when absent.
    pub thinking: Option<String>,
    /// Working directory; resolved like every other child spawn.
    pub cwd: Option<String>,
    /// Automatic format-repair attempts after a completed reply fails the
    /// proposal parser; `0` disables them.
    pub format_retries: u64,
    /// The language for human-readable review prose. Protocol tokens, keys,
    /// paths, and quoted evidence never follow it.
    pub output_language: ReviewOutputLanguage,
}

impl ReviewChildRequest {
    /// A request with the prompt and context and no overrides.
    #[must_use]
    pub fn new(prompt: impl Into<String>, context: impl Into<String>) -> Self {
        Self {
            prompt: prompt.into(),
            context: context.into(),
            model: None,
            thinking: None,
            cwd: None,
            format_retries: REVIEW_DEFAULT_FORMAT_RETRIES,
            output_language: ReviewOutputLanguage::Auto,
        }
    }

    /// The task text the child receives: the prompt, the output-language
    /// notice, then the context.
    fn task(&self) -> String {
        let language = output_language_notice(self.output_language);
        let mut task = format!(
            "{}\n\n<review_output_language>\n{language}\n</review_output_language>",
            self.prompt.trim_end()
        );
        let context = self.context.trim();
        if !context.is_empty() {
            task.push_str("\n\n");
            task.push_str(context);
        }
        task
    }
}

/// The per-run human-language instruction. Protocol tokens, paths, code,
/// and quoted evidence never follow this setting.
fn output_language_notice(language: ReviewOutputLanguage) -> String {
    let target = match language {
        ReviewOutputLanguage::Auto => {
            "the language of the most recent human user message in the \
             transcript window (not agent or tool text); if that message is mixed or unclear, \
             use English"
        }
        ReviewOutputLanguage::English => "English",
        ReviewOutputLanguage::SimplifiedChinese => "Simplified Chinese",
    };
    format!(
        "Write the human-readable values of the top-level summary, each finding's \
         summary and details, and missingEvidence in {target}. Keep JSON keys, \
         operation names, severity values, canonical keys, paths, line numbers, \
         and quoted evidence unchanged; do not translate code or quoted text."
    )
}

/// How one review child run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReviewChildStatus {
    /// The child finished its turn and produced an answer.
    Completed,
    /// The child ended with an error, or ended cleanly without an answer.
    Failed,
    /// The caller cancelled the run.
    Cancelled,
}

/// One review child's captured result.
#[derive(Debug, Clone)]
pub struct ReviewChildOutcome {
    pub status: ReviewChildStatus,
    /// The child's full final-assistant text (uncapped), when it produced
    /// one.
    pub answer: Option<String>,
    /// Why the run failed or was cancelled.
    pub error: Option<String>,
    /// Wall-clock duration from spawn to termination.
    pub duration_ms: u64,
}

/// Runs review children over the parent's supervisor-backed child host.
#[derive(Clone)]
pub struct ReviewChildRunner {
    children: Arc<SupervisorChildSessions>,
}

impl ReviewChildRunner {
    /// Build a runner over one parent session's child sessions.
    #[must_use]
    pub fn new(children: Arc<SupervisorChildSessions>) -> Self {
        Self { children }
    }

    /// Spawn one review child and wait for its final answer. The child stays
    /// visible in the subagent roster with its durable session file; normal
    /// cleanup owns removal.
    ///
    /// Cancellation is cooperative: dropping a spawned future leaves the
    /// child running, so the caller passes a token and the runner cancels the
    /// child's current run. Cancelling a run is not deleting the child.
    ///
    /// # Errors
    ///
    /// Returns an error when the child cannot be spawned or its state cannot
    /// be read. A review that fails or is cancelled is a
    /// [`ReviewChildOutcome`], not an error.
    pub async fn run(
        &self,
        request: ReviewChildRequest,
        cancel: CancellationToken,
    ) -> anyhow::Result<ReviewChildOutcome> {
        let started = Instant::now();
        if cancel.is_cancelled() {
            return Ok(outcome(
                ReviewChildStatus::Cancelled,
                None,
                Some("review child cancelled".to_string()),
                started,
            ));
        }
        let handle = self
            .children
            .spawn(RlmSpawnRequest {
                prompt: request.task(),
                name: None,
                model: request.model,
                thinking: request.thinking,
                kind: RlmSpawnKind::Review,
                cwd: request.cwd,
                spawned_by_request_id: None,
                factory: None,
                // No parent override: the model's configured budget applies.
                max_output_tokens: None,
            })
            .await?;
        let child_id = handle.rlm_child_id;
        if cancel.is_cancelled() {
            self.cancel(&child_id).await;
            return Ok(outcome(
                ReviewChildStatus::Cancelled,
                None,
                Some("review child cancelled".to_string()),
                started,
            ));
        }

        let collected = tokio::select! {
            biased;
            () = cancel.cancelled() => None,
            result = self.children.collect_until_settled(child_id.clone()) => Some(result),
        };

        let Some(collected) = collected else {
            self.cancel(&child_id).await;
            return Ok(outcome(
                ReviewChildStatus::Cancelled,
                None,
                Some("review child cancelled".to_string()),
                started,
            ));
        };
        let results = match collected {
            Ok(results) => results,
            Err(error) => {
                self.cancel(&child_id).await;
                return Err(error.context("wait for the review child"));
            }
        };
        let Some(result) = results.into_iter().next() else {
            anyhow::bail!("the review child was not reported by collect");
        };
        if !result.settled {
            return Ok(outcome(
                ReviewChildStatus::Failed,
                None,
                Some("review child ended without settling".to_string()),
                started,
            ));
        }

        let answer = self
            .children
            .full_child_answer(&child_id)
            .await
            .or(result.answer_text)
            .filter(|text| !text.trim().is_empty());
        let error = result.error.clone();
        let status = match result.status {
            "cancelled" => ReviewChildStatus::Cancelled,
            "error" => ReviewChildStatus::Failed,
            "done" if answer.is_some() => ReviewChildStatus::Completed,
            "done" => ReviewChildStatus::Failed,
            _ => ReviewChildStatus::Failed,
        };
        let error = match status {
            ReviewChildStatus::Completed => None,
            ReviewChildStatus::Failed if error.is_none() => {
                Some("the review child ended without a final answer".to_string())
            }
            ReviewChildStatus::Cancelled if error.is_none() => {
                Some("review child cancelled".to_string())
            }
            _ => error,
        };
        Ok(outcome(status, answer, error, started))
    }

    /// Cancel the child's current run without deleting it. The durable child
    /// session and roster entry stay.
    async fn cancel(&self, child_id: &str) {
        self.children.cancel_child_run(child_id).await;
    }
}

fn outcome(
    status: ReviewChildStatus,
    answer: Option<String>,
    error: Option<String>,
    started: Instant,
) -> ReviewChildOutcome {
    ReviewChildOutcome {
        status,
        answer,
        error,
        duration_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
    }
}
