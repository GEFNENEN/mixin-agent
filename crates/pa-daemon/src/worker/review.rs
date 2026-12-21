//! Native review worker wiring: the ledger RPC handlers, the automatic
//! last-turn review, reviewer-session cleanup, and the observation probes.
//!
//! The ledger is the only review store. There is no run/chain scheduler, no
//! reviewer-advice delivery, no auto-continue, no Fix turn, and no
//! verification lane. A manual Audit and the automatic last-turn review both
//! recheck the whole ledger, inspect the last completed agent turn, and commit
//! one `ledger.apply` proposal. User stance edits and deletes are separate
//! direct commands.

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use pa_types::daemon::{DaemonReviewOverride, DaemonReviewStance};

use super::turn::TurnRunner;
use super::{emit_worker_event_with, response_failure, response_success, SessionCore, Worker};
use crate::protocol::DaemonResponse;
use crate::review::ledger::{
    audit_last_turn_selection, audit_turn_selection, bounded_audit_summary, build_context,
    parse_proposal, LedgerApplyProposal, LedgerAuditResult, LedgerAuditStatus, LedgerAuditTrigger,
    LedgerDelete, LedgerStanceUpdate, LedgerStore, REVIEW_PROMPT,
};
use crate::review::{
    current_workspace_fingerprint, read_connection_settings, ConnectionReviewSettings,
    ReviewChildRequest, ReviewChildRunner, ReviewChildStatus, ReviewObservation,
};
use crate::rlm_children::SupervisorChildSessions;

/// The custom row kind of a legacy batch-Fix host turn. New turns are never
/// created; the reserved kind is still refused from client-supplied rows.
pub(crate) const REVIEW_FIX_CUSTOM_TYPE: &str = "review_fix";

/// Whether durable custom rows claiming a review kind must be refused.
#[must_use]
pub(crate) fn is_reserved_review_custom_type(row: &Value) -> bool {
    matches!(
        row.get("customType").and_then(Value::as_str),
        Some(REVIEW_FIX_CUSTOM_TYPE)
    )
}

/// The refusal text for a client-supplied review custom row.
#[must_use]
pub(crate) fn review_message_intake_error() -> String {
    "Review rows are daemon-authored; custom rows cannot claim their kind.".to_string()
}

/// Parse one optional override field: absent or null keeps the stored value;
/// otherwise it must be `inherit`, `on`, or `off`.
fn parse_override_value(
    payload: &Value,
    field: &str,
) -> Result<Option<DaemonReviewOverride>, String> {
    match payload.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => serde_json::from_value(value.clone())
            .map(Some)
            .map_err(|_| format!("{field} must be inherit, on, or off")),
    }
}

/// What one whole audit run produced after all allowed format repairs.
#[derive(Debug)]
enum ReviewRunOutcome {
    Proposal {
        proposal: LedgerApplyProposal,
        attempts: u32,
        child_id: Option<String>,
    },
    InvalidProposal {
        error: String,
        attempts: u32,
        child_id: Option<String>,
    },
    Failed {
        error: String,
        last_rejection_reason: Option<String>,
        attempts: u32,
        child_id: Option<String>,
    },
    Cancelled {
        reason: String,
        last_rejection_reason: Option<String>,
        attempts: u32,
        child_id: Option<String>,
    },
}

/// Aborts the automatic-audit switch watcher when the audit run returns.
struct AutomaticSwitchWatch(tokio::task::JoinHandle<()>);

impl Drop for AutomaticSwitchWatch {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct ReviewAuditProgress {
    runtime: Arc<crate::review::ledger::LedgerRuntime>,
    core: Arc<Mutex<SessionCore>>,
    events: Arc<crate::worker::EventPump>,
    seq: u64,
    session_id: String,
    generation: u64,
    revision: u64,
    trigger: LedgerAuditTrigger,
}

impl ReviewAuditProgress {
    fn emit(&self) {
        emit_ledger_state_changed(
            &self.core,
            &self.events,
            &self.session_id,
            self.revision,
            self.generation,
        );
    }

    fn cancel_reason(&self, fallback: &str) -> String {
        self.runtime
            .cancel_reason(self.seq)
            .unwrap_or_else(|| fallback.to_string())
    }

    fn automatic_still_enabled(&self) -> bool {
        self.trigger != LedgerAuditTrigger::Automatic
            || self.runtime.automatic_review_effective_enabled()
    }
}

/// The last final-assistant text that parses as a valid `ledger.apply`
/// proposal wins. The error returned when none parses is the newest text's
/// parser error.
fn parse_last_valid_proposal(texts: &[String]) -> Result<LedgerApplyProposal, String> {
    let mut last_error: Option<String> = None;
    for text in texts.iter().rev() {
        match parse_proposal(text) {
            Ok(proposal) => return Ok(proposal),
            Err(error) => {
                if last_error.is_none() {
                    last_error = Some(error);
                }
            }
        }
    }
    Err(last_error.unwrap_or_else(|| "the review child returned no JSON proposal".to_string()))
}

fn format_repair_prompt(reason: &str) -> String {
    format!(
        "<format_repair>\nYour previous final answer was rejected: {reason}\n\
         Use your existing context; do not redo the full audit unless a fact is missing.\n\
         Reply with exactly one JSON object matching the output protocol; \
         no prose and no markdown fence.\n</format_repair>"
    )
}

/// Run one review child and continue the same child with `<format_repair>`
/// attempts while a completed attempt has no valid proposal and repairs
/// remain. A valid proposal wins over a racing cancellation.
async fn run_review_child(
    runner: &ReviewChildRunner,
    request: ReviewChildRequest,
    cancel: &CancellationToken,
    progress: &ReviewAuditProgress,
) -> anyhow::Result<ReviewRunOutcome> {
    let format_retries = u32::try_from(request.format_retries).unwrap_or(u32::MAX);
    // The connection default can change while an automatic audit runs; the
    // supervisor owns that update, so poll the session-effective switch here
    // and cancel the automatic audit (never a manual one) when it turns off.
    let _switch_watch = (progress.trigger == LedgerAuditTrigger::Automatic).then(|| {
        let runtime = Arc::clone(&progress.runtime);
        let seq = progress.seq;
        AutomaticSwitchWatch(tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                if !runtime.is_active_seq(seq) {
                    return;
                }
                if !runtime.automatic_review_effective_enabled() {
                    let _ = runtime.cancel_automatic_with_reason("automatic review is off");
                    return;
                }
            }
        }))
    });
    let on_child = |child_id: &str| progress.runtime.set_active_child(progress.seq, child_id);
    let mut outcome = match runner.run(request, cancel.clone(), Some(&on_child)).await {
        Ok(outcome) => outcome,
        Err(error) => {
            return Ok(ReviewRunOutcome::Failed {
                error: format!("the review child could not run: {error:#}"),
                last_rejection_reason: None,
                attempts: 0,
                child_id: None,
            });
        }
    };
    let child_id = outcome.child_id.clone();
    let mut attempts = u32::from(child_id.is_some());
    let mut last_rejection_reason: Option<String> = None;
    let mut repair_requests = 0u32;

    loop {
        match outcome.status {
            ReviewChildStatus::Cancelled => {
                if !outcome.final_texts.is_empty() {
                    if attempts == 0 {
                        attempts = 1;
                    }
                    if let Ok(proposal) = parse_last_valid_proposal(&outcome.final_texts) {
                        return Ok(ReviewRunOutcome::Proposal {
                            proposal,
                            attempts,
                            child_id,
                        });
                    }
                }
                let fallback = outcome
                    .error
                    .unwrap_or_else(|| "review child cancelled".to_string());
                let reason = progress.cancel_reason(&fallback);
                return Ok(ReviewRunOutcome::Cancelled {
                    reason,
                    last_rejection_reason,
                    attempts,
                    child_id,
                });
            }
            ReviewChildStatus::Failed => {
                if !outcome.final_texts.is_empty() {
                    if attempts == 0 {
                        attempts = 1;
                    }
                    if let Ok(proposal) = parse_last_valid_proposal(&outcome.final_texts) {
                        return Ok(ReviewRunOutcome::Proposal {
                            proposal,
                            attempts,
                            child_id,
                        });
                    }
                }
                return Ok(ReviewRunOutcome::Failed {
                    error: outcome
                        .error
                        .unwrap_or_else(|| "the review child failed".to_string()),
                    last_rejection_reason,
                    attempts,
                    child_id,
                });
            }
            ReviewChildStatus::Completed => {
                if outcome.final_texts.is_empty() {
                    return Ok(ReviewRunOutcome::Failed {
                        error: "the review child ended without a final answer".to_string(),
                        last_rejection_reason,
                        attempts,
                        child_id,
                    });
                }
                match parse_last_valid_proposal(&outcome.final_texts) {
                    Ok(proposal) => {
                        return Ok(ReviewRunOutcome::Proposal {
                            proposal,
                            attempts,
                            child_id,
                        });
                    }
                    Err(reason) => {
                        last_rejection_reason = Some(reason.clone());
                        if cancel.is_cancelled() {
                            let fallback = "review child cancelled";
                            return Ok(ReviewRunOutcome::Cancelled {
                                reason: progress.cancel_reason(fallback),
                                last_rejection_reason,
                                attempts,
                                child_id,
                            });
                        }
                        if !progress.automatic_still_enabled() {
                            return Ok(ReviewRunOutcome::Cancelled {
                                reason: "automatic review is off".to_string(),
                                last_rejection_reason,
                                attempts,
                                child_id,
                            });
                        }
                        if repair_requests >= format_retries {
                            return Ok(ReviewRunOutcome::InvalidProposal {
                                error: reason,
                                attempts,
                                child_id,
                            });
                        }
                        let Some(repair_child_id) = child_id.clone() else {
                            return Ok(ReviewRunOutcome::Failed {
                                error: "the review child id is unavailable for format repair"
                                    .to_string(),
                                last_rejection_reason,
                                attempts,
                                child_id,
                            });
                        };
                        repair_requests = repair_requests.saturating_add(1);
                        attempts = attempts.saturating_add(1);
                        progress.runtime.set_active_retrying(
                            progress.seq,
                            repair_requests,
                            format_retries,
                            attempts,
                            &reason,
                        );
                        progress.emit();
                        let prompt = format_repair_prompt(&reason);
                        outcome = match runner
                            .repair(&repair_child_id, prompt, cancel.clone())
                            .await
                        {
                            Ok(outcome) => outcome,
                            Err(error) => {
                                return Ok(ReviewRunOutcome::Failed {
                                    error: format!(
                                        "the review child could not run during format repair: {error:#}"
                                    ),
                                    last_rejection_reason,
                                    attempts,
                                    child_id,
                                });
                            }
                        };
                    }
                }
            }
        }
    }
}

/// Map the runner outcome to the terminal audit result and apply a valid
/// proposal atomically. Returns whether the finding ledger changed.
fn complete_audit_from_outcome(
    outcome: ReviewRunOutcome,
    trigger: LedgerAuditTrigger,
    store: &LedgerStore,
    fingerprint: &str,
    revision: &mut u64,
) -> (LedgerAuditResult, bool) {
    let mut result = LedgerAuditResult {
        trigger,
        status: LedgerAuditStatus::Failed,
        finished_at: 0,
        summary: None,
        error: None,
        operations: 0,
        attempts: None,
        child_id: None,
        last_rejection_reason: None,
    };
    match outcome {
        ReviewRunOutcome::Proposal {
            proposal,
            attempts,
            child_id,
        } => {
            result.attempts = Some(attempts);
            result.child_id = child_id;
            match store.apply(&proposal, fingerprint) {
                Ok(applied) => {
                    *revision = applied.revision;
                    result.status = LedgerAuditStatus::Done;
                    result.operations = applied.operations;
                    result.summary = bounded_audit_summary(applied.summary);
                    (result, applied.applied)
                }
                Err(error) => {
                    let reason = error.reason();
                    result.status = LedgerAuditStatus::InvalidProposal;
                    result.error = Some(reason.clone());
                    result.last_rejection_reason = Some(reason);
                    (result, false)
                }
            }
        }
        ReviewRunOutcome::InvalidProposal {
            error,
            attempts,
            child_id,
        } => {
            result.status = LedgerAuditStatus::InvalidProposal;
            result.error = Some(error.clone());
            result.last_rejection_reason = Some(error);
            result.attempts = Some(attempts);
            result.child_id = child_id;
            (result, false)
        }
        ReviewRunOutcome::Failed {
            error,
            last_rejection_reason,
            attempts,
            child_id,
        } => {
            result.status = LedgerAuditStatus::Failed;
            result.error = Some(error);
            result.last_rejection_reason = last_rejection_reason;
            result.attempts = (attempts > 0).then_some(attempts);
            result.child_id = child_id;
            (result, false)
        }
        ReviewRunOutcome::Cancelled {
            reason,
            last_rejection_reason,
            attempts,
            child_id,
        } => {
            result.status = LedgerAuditStatus::Cancelled;
            result.error = Some(reason);
            result.last_rejection_reason = last_rejection_reason;
            result.attempts = (attempts > 0).then_some(attempts);
            result.child_id = child_id;
            (result, false)
        }
    }
}

/// The outcome of one reviewer-session cleanup pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct CleanupReport {
    removed: u32,
    skipped_running: u32,
    skipped_recent: u32,
    hours: u64,
}

/// Remove this session's inactive reviewer children older than the configured
/// age (or the explicit manual override). Running children and normal
/// subagents are never touched; findings and the ledger are never touched.
async fn cleanup_review_sessions(
    children: &Arc<SupervisorChildSessions>,
    settings: &ConnectionReviewSettings,
    automatic: bool,
    hours_override: Option<u64>,
) -> CleanupReport {
    let hours = hours_override.unwrap_or(settings.cleanup_hours);
    let mut report = CleanupReport {
        hours,
        ..CleanupReport::default()
    };
    if automatic && !settings.cleanup_enabled {
        return report;
    }
    let result = children.cleanup_inactive_review_children(hours).await;
    report.removed = result.removed;
    report.skipped_running = result.skipped_running;
    report.skipped_recent = result.skipped_recent;
    report
}

impl Worker {
    /// Rebind the active-only ledger onto the current session after create
    /// or a session replacement. The ledger owns manual Audit and the
    /// automatic last-turn review.
    ///
    /// A session with no durable artifact directory stays unbound (the
    /// ledger is unavailable rather than writing somewhere else).
    pub(crate) fn bind_review(&self) {
        let binding = {
            let core = self
                .core
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let cwd = core.cwd.clone();
            let Some(store) = core.store.as_ref() else {
                self.ledger.unbind();
                return;
            };
            if store.path.as_os_str().is_empty() {
                self.ledger.unbind();
                return;
            }
            let Some(artifact_dir) =
                crate::scheduled_jobs::session_artifact_dir(&store.path, store.session_id())
            else {
                self.ledger.unbind();
                return;
            };
            let automatic_review_allowed = core.runtime_kind == "top-level";
            crate::review::ReviewBinding {
                cwd: PathBuf::from(&cwd),
                artifact_dir,
                session_id: store.session_id().to_string(),
                automatic_review_allowed,
            }
        };
        self.ledger.bind(&binding);
    }

    /// The probes the lifecycle reads: turn, queue, children, shells, and the
    /// armed goal continuation.
    pub(crate) fn review_observation(&self) -> ReviewObservation {
        let (active_turn, queued_user_input) = {
            let core = self
                .core
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                core.busy,
                !core.steering.is_empty() || !core.follow_up.is_empty(),
            )
        };
        observe_review(
            active_turn,
            queued_user_input,
            self.agent_engine.as_ref(),
            &self.user_bash,
        )
    }

    /// `review_get_state`: the ledger snapshot with read-time `stale`
    /// derivation. No revision is written by a read.
    pub(crate) async fn handle_review_get_state(&self) -> DaemonResponse {
        if let Err(response) = self.require_created("review_get_state") {
            return response;
        }
        let cwd = self
            .core
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .cwd
            .clone();
        let fingerprint = if cwd.is_empty() {
            String::new()
        } else {
            current_workspace_fingerprint(Path::new(&cwd)).await
        };
        let snapshot = self.ledger.snapshot(Path::new(&cwd), &fingerprint);
        response_success(None, "review_get_state", Some(json!({ "state": snapshot })))
    }

    /// `review_update_session`: persist this session's automatic-review
    /// override. An absent or null field keeps the stored value; a change
    /// bumps the ledger revision and notifies clients. The full snapshot
    /// comes back so the panel updates in one round trip.
    pub(crate) async fn handle_review_update_session(&self, payload: &Value) -> DaemonResponse {
        if let Err(response) = self.require_created("review_update_session") {
            return response;
        }
        let enable = match parse_override_value(payload, "enableOverride") {
            Ok(value) => value,
            Err(error) => return response_failure(None, "review_update_session", &error, None),
        };
        let changed = match self.ledger.update_session_overrides(enable) {
            Ok(changed) => changed,
            Err(error) => {
                return response_failure(None, "review_update_session", &error.reason(), None)
            }
        };
        if !self.ledger.automatic_review_effective_enabled() {
            let _ = self
                .ledger
                .cancel_automatic_with_reason("automatic review is off");
        }
        let cwd = self
            .core
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .cwd
            .clone();
        let fingerprint = if cwd.is_empty() {
            String::new()
        } else {
            current_workspace_fingerprint(Path::new(&cwd)).await
        };
        let snapshot = self.ledger.snapshot(Path::new(&cwd), &fingerprint);
        if changed {
            emit_ledger_state_changed(
                &self.core,
                &self.events,
                &snapshot.session_id,
                snapshot.revision,
                snapshot.generation,
            );
        }
        response_success(
            None,
            "review_update_session",
            Some(json!({ "state": snapshot })),
        )
    }

    /// `review_set_stance`: set one finding's user stance and comment.
    /// `stance` is `none`, `not_issue`, or `won't_fix`; the comment replaces
    /// the stored comment (empty clears it).
    pub(crate) fn handle_review_set_stance(&self, payload: &Value) -> DaemonResponse {
        if let Err(response) = self.require_created("review_set_stance") {
            return response;
        }
        let finding_id = payload
            .get("findingId")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim();
        if finding_id.is_empty() {
            return response_failure(
                None,
                "review_set_stance",
                "review_set_stance requires a findingId",
                None,
            );
        }
        let stance = match payload.get("stance") {
            Some(value) => match serde_json::from_value::<DaemonReviewStance>(value.clone()) {
                Ok(stance) => stance,
                Err(_) => {
                    return response_failure(
                        None,
                        "review_set_stance",
                        "review_set_stance stance must be none, not_issue, or wont_fix",
                        None,
                    )
                }
            },
            None => {
                return response_failure(
                    None,
                    "review_set_stance",
                    "review_set_stance requires a stance",
                    None,
                )
            }
        };
        let comment = payload.get("comment").and_then(Value::as_str).unwrap_or("");
        match self.ledger.set_stance(finding_id, stance, comment) {
            Ok(LedgerStanceUpdate::Updated(mutation)) => {
                emit_ledger_state_changed(
                    &self.core,
                    &self.events,
                    &mutation.session_id,
                    mutation.revision,
                    mutation.generation,
                );
                response_success(
                    None,
                    "review_set_stance",
                    Some(json!({ "status": "updated", "revision": mutation.revision })),
                )
            }
            Ok(LedgerStanceUpdate::NotFound) => response_success(
                None,
                "review_set_stance",
                Some(json!({ "status": "not_found" })),
            ),
            Err(error) => response_failure(None, "review_set_stance", &error.reason(), None),
        }
    }

    /// `review_delete`: remove one finding immediately. No reason, tombstone,
    /// archive, or undo is written.
    pub(crate) fn handle_review_delete(&self, payload: &Value) -> DaemonResponse {
        if let Err(response) = self.require_created("review_delete") {
            return response;
        }
        let finding_id = payload
            .get("findingId")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim();
        if finding_id.is_empty() {
            return response_failure(
                None,
                "review_delete",
                "review_delete requires a findingId",
                None,
            );
        }
        match self.ledger.delete_finding(finding_id) {
            Ok(LedgerDelete::Deleted(mutation)) => {
                emit_ledger_state_changed(
                    &self.core,
                    &self.events,
                    &mutation.session_id,
                    mutation.revision,
                    mutation.generation,
                );
                response_success(
                    None,
                    "review_delete",
                    Some(json!({ "status": "deleted", "revision": mutation.revision })),
                )
            }
            Ok(LedgerDelete::NotFound) => response_success(
                None,
                "review_delete",
                Some(json!({ "status": "not_found" })),
            ),
            Err(error) => response_failure(None, "review_delete", &error.reason(), None),
        }
    }

    /// `review_cleanup_sessions`: remove inactive reviewer subagent sessions
    /// older than the connection setting or the explicit `cleanup_hours`
    /// override. Running reviewers are skipped.
    pub(crate) async fn handle_review_cleanup_sessions(&self, payload: &Value) -> DaemonResponse {
        if let Err(response) = self.require_created("review_cleanup_sessions") {
            return response;
        }
        let cleanup_hours = match payload.get("cleanupHours") {
            None | Some(Value::Null) => None,
            Some(value) => {
                let Some(hours) = value.as_u64() else {
                    return response_failure(
                        None,
                        "review_cleanup_sessions",
                        "review_cleanup_sessions cleanupHours must be an integer",
                        None,
                    );
                };
                match crate::review::validate_cleanup_hours(hours) {
                    Ok(hours) => Some(hours),
                    Err(error) => {
                        return response_failure(None, "review_cleanup_sessions", &error, None)
                    }
                }
            }
        };
        let Some(children) = self
            .agent_engine
            .as_ref()
            .and_then(|engine| engine.children.clone())
        else {
            return response_failure(
                None,
                "review_cleanup_sessions",
                "the subagent registry is unavailable",
                None,
            );
        };
        let settings = match read_connection_settings(&self.config.agent_dir) {
            Ok(settings) => settings,
            Err(error) => {
                return response_failure(
                    None,
                    "review_cleanup_sessions",
                    &format!("review settings are unavailable: {error}"),
                    None,
                )
            }
        };
        let report = cleanup_review_sessions(&children, &settings, false, cleanup_hours).await;
        response_success(
            None,
            "review_cleanup_sessions",
            Some(json!({
                "removed": report.removed,
                "skippedRunning": report.skipped_running,
                "skippedRecent": report.skipped_recent,
                "hours": report.hours,
            })),
        )
    }

    /// `review_audit_now`: re-audit the whole ledger and the last completed
    /// agent turn. The daemon pins that turn from the current compacted
    /// transcript; there is no window, focus, or chunking argument. One
    /// ordinary reviewer subagent runs and its valid `ledger.apply` proposal
    /// commits atomically.
    pub(crate) async fn handle_review_audit_now(&self, _payload: &Value) -> DaemonResponse {
        if let Err(response) = self.require_created("review_audit_now") {
            return response;
        }
        // Manual Audit has priority: cancel an in-flight automatic last-turn
        // child and let its slot close before this run claims it.
        if self
            .ledger
            .cancel_automatic_with_reason("automatic review cancelled by manual audit")
        {
            let _ = self
                .ledger
                .wait_idle(std::time::Duration::from_secs(10))
                .await;
        }
        if let Some(reason) = self.ledger.unavailable_reason() {
            return response_failure(None, "review_audit_now", &reason, None);
        }
        if self.ledger.is_active() {
            return response_failure(
                None,
                "review_audit_now",
                "a review is already running",
                None,
            );
        }
        let observation = self.review_observation();
        let mut busy = Vec::new();
        if observation.active_turn {
            busy.push("a turn is running");
        }
        if observation.queued_user_input {
            busy.push("queued input is waiting");
        }
        if observation.running_children > 0 {
            busy.push("a subagent is running");
        }
        if observation.background_shells > 0 {
            busy.push("a shell is running");
        }
        if observation.goal_continuation_armed {
            busy.push("a goal continuation is armed");
        }
        if !busy.is_empty() {
            return response_failure(
                None,
                "review_audit_now",
                &format!("wait for the session to become idle: {}", busy.join(", ")),
                None,
            );
        }
        let (cwd, messages) = {
            let core = self
                .core
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let messages = core
                .store
                .as_ref()
                .map_or_else(Vec::default, crate::session_store::SessionFile::messages);
            (core.cwd.clone(), messages)
        };
        let Some(turn) = audit_last_turn_selection(&messages).turn else {
            self.ledger
                .mark_nothing_to_review(LedgerAuditTrigger::Manual);
            let snapshot = self.ledger.snapshot(Path::new(&cwd), "");
            emit_ledger_state_changed(
                &self.core,
                &self.events,
                &snapshot.session_id,
                snapshot.revision,
                snapshot.generation,
            );
            return response_success(
                None,
                "review_audit_now",
                Some(json!({ "status": "nothing_to_review" })),
            );
        };
        let Some(children) = self
            .agent_engine
            .as_ref()
            .and_then(|engine| engine.children.clone())
        else {
            return response_failure(
                None,
                "review_audit_now",
                "the reviewer-child runner is unavailable",
                None,
            );
        };
        // Best-effort cleanup before the new reviewer starts. It never
        // removes a running child, a normal subagent, or ledger data.
        if let Ok(settings) = read_connection_settings(&self.config.agent_dir) {
            let _ = cleanup_review_sessions(&children, &settings, true, None).await;
        }
        let fingerprint = current_workspace_fingerprint(Path::new(&cwd)).await;
        let start = match self.ledger.begin(fingerprint) {
            Ok(start) => start,
            Err(error) => {
                return response_failure(None, "review_audit_now", &error.reason(), None);
            }
        };
        let runtime = Arc::clone(&self.ledger);
        let core = Arc::clone(&self.core);
        let events = Arc::clone(&self.events);
        // Publish the claimed slot before the child starts. The roster summary
        // already flips `reviewing` at this point; without this event the
        // in-session chip and transcript scan stay stale until the child
        // finishes.
        emit_ledger_state_changed(
            &self.core,
            &self.events,
            start.store.session_id(),
            start.ledger.revision,
            start.ledger.generation,
        );
        tokio::spawn(async move {
            let runner = ReviewChildRunner::new(children);
            let session_id = start.store.session_id().to_string();
            let generation = start.ledger.generation;
            let mut revision = start.ledger.revision;
            let context = build_context(
                &start.ledger,
                Path::new(&cwd),
                &start.fingerprint,
                LedgerAuditTrigger::Manual,
                &turn,
            );
            let mut request = ReviewChildRequest::new(REVIEW_PROMPT, context);
            request.model = start.model_selector();
            request.thinking = start.thinking();
            request.cwd = Some(cwd);
            request.format_retries = start.settings.format_retries;
            request.output_language = start.settings.output_language;
            let progress = ReviewAuditProgress {
                runtime: Arc::clone(&runtime),
                core: Arc::clone(&core),
                events: Arc::clone(&events),
                seq: start.seq,
                session_id: session_id.clone(),
                generation,
                revision,
                trigger: LedgerAuditTrigger::Manual,
            };
            let result = match run_review_child(&runner, request, &start.cancel, &progress).await {
                Ok(outcome) => {
                    let (result, applied) = complete_audit_from_outcome(
                        outcome,
                        LedgerAuditTrigger::Manual,
                        &start.store,
                        &start.fingerprint,
                        &mut revision,
                    );
                    if applied {
                        emit_ledger_state_changed(
                            &core,
                            &events,
                            &session_id,
                            revision,
                            generation,
                        );
                    }
                    result
                }
                Err(error) => LedgerAuditResult {
                    trigger: LedgerAuditTrigger::Manual,
                    status: LedgerAuditStatus::Failed,
                    finished_at: 0,
                    summary: None,
                    error: Some(format!("the review child could not run: {error:#}")),
                    operations: 0,
                    attempts: None,
                    child_id: None,
                    last_rejection_reason: None,
                },
            };
            let mut result = result;
            result.finished_at = crate::review::now_ms();
            runtime.finish(start.seq, &result);
            emit_ledger_state_changed(&core, &events, &session_id, revision, generation);
        });
        response_success(
            None,
            "review_audit_now",
            Some(json!({ "status": "started" })),
        )
    }

    /// `review_cancel`: cancel the active ledger audit.
    pub(crate) fn handle_review_cancel(&self) -> DaemonResponse {
        if let Err(response) = self.require_created("review_cancel") {
            return response;
        }
        let cancelled = self.ledger.cancel_with_reason("Cancelled by user");
        response_success(
            None,
            "review_cancel",
            Some(json!({
                "status": if cancelled { "cancelled" } else { "idle" }
            })),
        )
    }
}

/// Publish one ledger revision so clients refetch instead of polling.
fn emit_ledger_state_changed(
    core: &Arc<Mutex<SessionCore>>,
    events: &Arc<crate::worker::EventPump>,
    session_id: &str,
    revision: u64,
    generation: u64,
) {
    emit_worker_event_with(
        core,
        events,
        json!({
            "type": "review_state_changed",
            "sessionId": session_id,
            "revision": revision,
            "generation": generation,
        }),
    );
}

impl TurnRunner {
    /// Start the best-effort automatic review of the turn that just settled.
    /// The settle path only spawns: the switch, the transcript, the cleanup,
    /// and the child all run off it. A queued next turn or a shutdown skips
    /// the run; there is no pending queue.
    pub(crate) fn start_automatic_review(&self, completed: bool, more_queued: bool, turn_id: &str) {
        if !completed || more_queued {
            return;
        }
        {
            let core = self
                .core
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // Automatic review belongs to top-level sessions only. A subagent's
            // last turn is usually its report to its parent; reviewing every
            // child turn would add nested reviewer runs without a user-facing
            // result. Manual Audit stays available on every session.
            if core.shutdown_requested || core.runtime_kind == "subagent" || core.review_child {
                return;
            }
        }
        let Some(agent_engine) = self
            .inbox_engine
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
        else {
            return;
        };
        let Some(children) = agent_engine.children.clone() else {
            return;
        };
        tokio::spawn(run_automatic_review(
            Arc::clone(&self.ledger),
            Arc::clone(&self.core),
            Arc::clone(&self.events),
            Arc::clone(&self.user_bash),
            agent_engine,
            children,
            self.passivation.agent_dir.clone(),
            turn_id.to_string(),
        ));
    }
}

/// The automatic last-turn review body: read the switch, pin the completed
/// turn by id, claim the one slot, run one reviewer child, and commit its
/// proposal. Every skip is silent: automatic review is best-effort and never
/// queues or retries.
// Every parameter is a distinct worker/runtime handle; grouping them would
// only add a one-use struct around the same values.
#[allow(clippy::too_many_arguments)]
async fn run_automatic_review(
    ledger: Arc<crate::review::ledger::LedgerRuntime>,
    core: Arc<Mutex<SessionCore>>,
    events: Arc<crate::worker::EventPump>,
    user_bash: Arc<crate::user_bash::UserBash>,
    agent_engine: Arc<crate::agent_engine::AgentSessionEngine>,
    children: Arc<SupervisorChildSessions>,
    agent_dir: PathBuf,
    turn_id: String,
) {
    if !ledger.automatic_review_ready() {
        return;
    }
    let (cwd, messages) = {
        let core = core
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let messages = core
            .store
            .as_ref()
            .map_or_else(Vec::default, crate::session_store::SessionFile::messages);
        (core.cwd.clone(), messages)
    };
    let selection = audit_turn_selection(&messages, &turn_id);
    let Some(turn) = selection.turn else {
        return;
    };
    // A delayed run must not review a turn that is no longer the last one:
    // the transcript has a newer completed turn, whose own settle triggers
    // the review. Best-effort review never works backwards.
    if turn.last_turn != turn.total_turns {
        return;
    }
    let observation = observe_from_core(&core, Some(&agent_engine), &user_bash);
    if !observation.auto_quiescent() {
        return;
    }
    if let Ok(settings) = read_connection_settings(&agent_dir) {
        let _ = cleanup_review_sessions(&children, &settings, true, None).await;
    }
    let fingerprint = current_workspace_fingerprint(Path::new(&cwd)).await;
    let Ok(start) = ledger.begin_automatic(fingerprint) else {
        return;
    };
    let session_id = start.store.session_id().to_string();
    let generation = start.ledger.generation;
    let mut revision = start.ledger.revision;
    // The automatic review starts from the turn-settled path, not a client
    // command, so it must publish the claimed slot itself.
    emit_ledger_state_changed(&core, &events, &session_id, revision, generation);
    let context = build_context(
        &start.ledger,
        Path::new(&cwd),
        &start.fingerprint,
        LedgerAuditTrigger::Automatic,
        &turn,
    );
    let mut request = ReviewChildRequest::new(REVIEW_PROMPT, context);
    request.model = start.model_selector();
    request.thinking = start.thinking();
    request.cwd = Some(cwd);
    request.format_retries = start.settings.format_retries;
    request.output_language = start.settings.output_language;
    let runner = ReviewChildRunner::new(children);
    let progress = ReviewAuditProgress {
        runtime: Arc::clone(&ledger),
        core: Arc::clone(&core),
        events: Arc::clone(&events),
        seq: start.seq,
        session_id: session_id.clone(),
        generation,
        revision,
        trigger: LedgerAuditTrigger::Automatic,
    };
    let result = match run_review_child(&runner, request, &start.cancel, &progress).await {
        Ok(outcome) => {
            let (result, applied) = complete_audit_from_outcome(
                outcome,
                LedgerAuditTrigger::Automatic,
                &start.store,
                &start.fingerprint,
                &mut revision,
            );
            if applied {
                emit_ledger_state_changed(&core, &events, &session_id, revision, generation);
            }
            result
        }
        Err(error) => LedgerAuditResult {
            trigger: LedgerAuditTrigger::Automatic,
            status: LedgerAuditStatus::Failed,
            finished_at: 0,
            summary: None,
            error: Some(format!(
                "the automatic review child could not run: {error:#}"
            )),
            operations: 0,
            attempts: None,
            child_id: None,
            last_rejection_reason: None,
        },
    };
    finish_automatic_review(
        &ledger,
        &core,
        &events,
        start.seq,
        &session_id,
        revision,
        generation,
        result,
    );
}

/// Record and publish the transient automatic result. The event lets the
/// client clear "reviewing" without polling.
// Forwards the same runtime handles plus the completed result.
#[allow(clippy::too_many_arguments)]
fn finish_automatic_review(
    ledger: &Arc<crate::review::ledger::LedgerRuntime>,
    core: &Arc<Mutex<SessionCore>>,
    events: &Arc<crate::worker::EventPump>,
    seq: u64,
    session_id: &str,
    revision: u64,
    generation: u64,
    mut result: LedgerAuditResult,
) {
    result.finished_at = crate::review::now_ms();
    ledger.finish(seq, &result);
    emit_ledger_state_changed(core, events, session_id, revision, generation);
}

/// The observation probe over the live core: the turn and queue flags come
/// from the caller, children/goal from the engine, shells from user-bash.
pub(crate) fn observe_from_core(
    core: &Arc<Mutex<SessionCore>>,
    agent_engine: Option<&Arc<crate::agent_engine::AgentSessionEngine>>,
    user_bash: &Arc<crate::user_bash::UserBash>,
) -> ReviewObservation {
    let (active_turn, queued_user_input) = {
        let core = core
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (
            core.busy,
            !core.steering.is_empty() || !core.follow_up.is_empty(),
        )
    };
    observe_review(active_turn, queued_user_input, agent_engine, user_bash)
}

/// The observation probe: children and the armed goal continuation come
/// from the live agent engine; shells from the user-bash slot.
pub(crate) fn observe_review(
    active_turn: bool,
    queued_user_input: bool,
    agent_engine: Option<&Arc<crate::agent_engine::AgentSessionEngine>>,
    user_bash: &Arc<crate::user_bash::UserBash>,
) -> ReviewObservation {
    let (running_children, goal_continuation_armed) = if let Some(engine) = agent_engine {
        // The review gate needs only "is any direct child running". Reading the
        // lock-free active count avoids `child_snapshots`, which locks every
        // child record: with dozens of children that walk can take seconds and
        // it sits on the turn-settle path before the next queued prompt starts.
        let running = engine.children.as_ref().map_or(0, |children| {
            u32::try_from(children.active_child_count()).unwrap_or(u32::MAX)
        });
        let armed = engine
            .goal_pending_handle()
            .is_some_and(|pending| pending.load(Ordering::SeqCst));
        (running, armed)
    } else {
        (0, false)
    };
    ReviewObservation {
        active_turn,
        queued_user_input,
        running_children,
        background_shells: u32::from(user_bash.is_running()),
        goal_continuation_armed,
        // The factory run registry is kernel-owned; a factory run never holds
        // review (see `ReviewObservation`), so it is observed as inactive.
        factory_active: false,
    }
}
