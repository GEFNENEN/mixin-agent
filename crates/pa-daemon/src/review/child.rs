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
    /// The reviewer child id, once spawned.
    pub child_id: Option<String>,
    /// The frozen, complete, ordered final-assistant texts of this attempt.
    pub final_texts: Vec<String>,
    /// Why the run failed or was cancelled.
    pub error: Option<String>,
    /// Wall-clock duration from spawn (or repair request) to termination.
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
        on_child: Option<&(dyn Fn(&str) + Send + Sync)>,
    ) -> anyhow::Result<ReviewChildOutcome> {
        let started = Instant::now();
        if cancel.is_cancelled() {
            return Ok(outcome(
                ReviewChildStatus::Cancelled,
                None,
                Vec::new(),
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
                subagent_effort: None,
                kind: RlmSpawnKind::Review,
                cwd: request.cwd,
                spawned_by_request_id: None,
                factory: None,
                // No parent override: the model's configured budget applies.
                max_output_tokens: None,
            })
            .await?;
        let child_id = handle.rlm_child_id;
        if let Some(on_child) = on_child {
            on_child(&child_id);
        }
        if cancel.is_cancelled() {
            self.cancel(&child_id).await;
            return Ok(outcome(
                ReviewChildStatus::Cancelled,
                Some(child_id),
                Vec::new(),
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
            // The child may have settled with a valid proposal just before
            // the cancellation won the biased select. Capture that frozen
            // snapshot (or its durable-file fallback) so upstream can apply
            // it instead of silently discarding it.
            let final_texts = self
                .children
                .review_child_attempt_texts(&child_id, 0)
                .await
                .unwrap_or_default();
            return Ok(outcome(
                ReviewChildStatus::Cancelled,
                Some(child_id),
                final_texts,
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
                Some(child_id),
                Vec::new(),
                Some("review child ended without settling".to_string()),
                started,
            ));
        }

        let mut final_texts = self
            .children
            .review_child_attempt_texts(&child_id, 0)
            .await
            .unwrap_or_default();
        if final_texts.is_empty() {
            if let Some(text) = result.answer_text.filter(|text| !text.trim().is_empty()) {
                final_texts.push(text);
            }
        }
        let error = result.error.clone();
        let status = match result.status {
            "cancelled" => ReviewChildStatus::Cancelled,
            "done" if !final_texts.is_empty() => ReviewChildStatus::Completed,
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
        Ok(outcome(status, Some(child_id), final_texts, error, started))
    }

    /// Send one explicit `<format_repair>` message to the same reviewer child
    /// and wait for that attempt to settle. The attempt's own snapshot is
    /// frozen on the child record.
    ///
    /// # Errors
    ///
    /// Returns an error when the repair attempt cannot be launched or its
    /// outcome cannot be recorded.
    pub async fn repair(
        &self,
        child_id: &str,
        prompt: String,
        cancel: CancellationToken,
    ) -> anyhow::Result<ReviewChildOutcome> {
        let started = Instant::now();
        let run = self
            .children
            .review_repair_attempt(child_id, &prompt, &cancel)
            .await?;
        let status = if run.cancelled {
            ReviewChildStatus::Cancelled
        } else if let Some(error) = run.error {
            return Ok(outcome(
                ReviewChildStatus::Failed,
                Some(child_id.to_string()),
                run.final_texts,
                Some(error),
                started,
            ));
        } else if run.final_texts.is_empty() {
            return Ok(outcome(
                ReviewChildStatus::Failed,
                Some(child_id.to_string()),
                run.final_texts,
                Some("the review child ended without a final answer".to_string()),
                started,
            ));
        } else {
            ReviewChildStatus::Completed
        };
        let error = match status {
            ReviewChildStatus::Cancelled => Some("review child cancelled".to_string()),
            _ => None,
        };
        Ok(outcome(
            status,
            Some(child_id.to_string()),
            run.final_texts,
            error,
            started,
        ))
    }

    /// Cancel the child's current run without deleting it. The durable child
    /// session and roster entry stay.
    async fn cancel(&self, child_id: &str) {
        self.children.cancel_child_run(child_id).await;
    }
}

fn outcome(
    status: ReviewChildStatus,
    child_id: Option<String>,
    final_texts: Vec<String>,
    error: Option<String>,
    started: Instant,
) -> ReviewChildOutcome {
    ReviewChildOutcome {
        status,
        child_id,
        final_texts,
        error,
        duration_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
    }
}
