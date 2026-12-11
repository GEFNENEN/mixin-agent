//! Native review worker wiring: the ledger RPC handlers, the batch-Fix host
//! turn, the automatic last-turn review, and the observation probes.
//!
//! The ledger is the only review store. There is no old run/chain scheduler,
//! no reviewer-advice delivery, and no auto-continue. Each session stores its
//! automatic review and Fix-verification overrides in its ledger (#79). A
//! manual Audit and the automatic last-turn review both commit through the
//! ledger; a batch-Fix turn is an ordinary host turn whose marker row lists
//! its targets.

use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use pa_types::daemon::{DaemonReviewDecision, DaemonReviewOverride};

use super::turn::TurnRunner;
use super::{
    checkpoint_queue_recovery, emit_worker_event_with, response_failure, response_success,
    QueueCheckpoint, QueuePriority, QueuedItem, SessionCore, TurnPolicy, WorkNotify, Worker,
};
use crate::protocol::DaemonResponse;
use crate::review::ledger::{
    audit_selection, audit_turn_selection, build_context, build_fix_verification_context,
    combine_audit_summaries, fix_turn_message, parse_proposal, LedgerApplyPolicy,
    LedgerAuditResult, LedgerAuditStatus, LedgerAuditTrigger, LedgerDelete, LedgerFinding,
    AUTOMATIC_REVIEW_PROMPT, FIX_VERIFICATION_PROMPT, MANUAL_AUDIT_PROMPT,
};
use crate::review::{
    current_workspace_fingerprint, ReviewChildOutcome, ReviewChildRequest, ReviewChildRunner,
    ReviewChildStatus, ReviewObservation,
};

/// The custom row kind of a batch-Fix host turn. It marks the turn's targets;
/// it is not a continuation record and creates no scheduler state.
pub(crate) const REVIEW_FIX_CUSTOM_TYPE: &str = "review_fix";

/// The queue key of the one queued batch-Fix host turn.
pub(crate) const REVIEW_FIX_QUEUE_KEY: &str = "review_fix";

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

/// Run one review child, respawning it with a format-repair notice while a
/// completed answer fails proposal parsing and retries remain.
async fn run_review_child(
    runner: &ReviewChildRunner,
    mut request: ReviewChildRequest,
    cancel: &CancellationToken,
) -> anyhow::Result<ReviewChildOutcome> {
    let format_retries = request.format_retries;
    let mut repairs = 0u64;
    loop {
        let outcome = runner.run(request.clone(), cancel.clone()).await?;
        if outcome.status != ReviewChildStatus::Completed {
            return Ok(outcome);
        }
        let Some(answer) = outcome.answer.as_deref() else {
            return Ok(outcome);
        };
        let Err(reason) = parse_proposal(answer) else {
            return Ok(outcome);
        };
        if repairs >= format_retries {
            return Ok(outcome);
        }
        repairs += 1;
        request.context.push_str(&format!(
            "\n\n<format_repair>\nYour previous final answer was rejected: {reason}\n\
             Reply with exactly one JSON object matching the output protocol; \
             no prose and no markdown fence.\n</format_repair>"
        ));
    }
}

impl Worker {
    /// Rebind the active-only ledger onto the current session after create
    /// or a session replacement. The ledger owns manual Audit and the
    /// automatic last-turn review (#74).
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
            crate::review::ReviewBinding {
                cwd: std::path::PathBuf::from(&cwd),
                artifact_dir,
                session_id: store.session_id().to_string(),
            }
        };
        self.ledger.bind(&binding);
    }

    /// The probes the lifecycle reads: turn, queue, children, shells, and the
    /// armed goal continuation.
    pub(crate) async fn review_observation(&self) -> ReviewObservation {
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
        .await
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

    /// `review_update_session`: persist this session's automatic-review and
    /// Fix-verification overrides. An absent or null field keeps the stored
    /// value; a change bumps the ledger revision and notifies clients. The
    /// full snapshot comes back so the panel updates in one round trip.
    pub(crate) async fn handle_review_update_session(&self, payload: &Value) -> DaemonResponse {
        if let Err(response) = self.require_created("review_update_session") {
            return response;
        }
        let enable = match parse_override_value(payload, "enableOverride") {
            Ok(value) => value,
            Err(error) => {
                return response_failure(None, "review_update_session", &error, None)
            }
        };
        let verify = match parse_override_value(payload, "verifyOverride") {
            Ok(value) => value,
            Err(error) => {
                return response_failure(None, "review_update_session", &error, None)
            }
        };
        let changed = match self.ledger.update_session_overrides(enable, verify) {
            Ok(changed) => changed,
            Err(error) => {
                return response_failure(None, "review_update_session", &error.reason(), None)
            }
        };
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

    /// `review_audit_now`: audit a free non-negative window. `0` means the
    /// whole session, `N > 0` the last `N` turns, and a missing window uses
    /// the default. The selected turns are split into deterministic ranges;
    /// one hidden review child runs per chunk and each valid `ledger.apply`
    /// proposal commits atomically. A later chunk failure keeps earlier
    /// commits and reports a partial audit.
    pub(crate) async fn handle_review_audit_now(&self, payload: &Value) -> DaemonResponse {
        if let Err(response) = self.require_created("review_audit_now") {
            return response;
        }
        let window = match payload.get("window") {
            None | Some(Value::Null) => self.ledger.default_audit_window(),
            Some(Value::Number(number)) => {
                match number.as_u64().and_then(|value| u32::try_from(value).ok()) {
                    Some(window) => window,
                    None => {
                        return response_failure(
                            None,
                            "review_audit_now",
                            "review_audit_now window must be a non-negative integer",
                            None,
                        )
                    }
                }
            }
            Some(_) => {
                return response_failure(
                    None,
                    "review_audit_now",
                    "review_audit_now window must be a non-negative integer",
                    None,
                )
            }
        };
        // Manual Audit has priority: cancel an in-flight automatic last-turn
        // child and let its slot close before this run claims it. The
        // automatic result is transient and never blocks an explicit audit.
        if self.ledger.cancel_automatic() {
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
        let observation = self.review_observation().await;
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
        let selection = audit_selection(&messages, window);
        if selection.chunks.is_empty() {
            self.ledger
                .mark_nothing_to_review(LedgerAuditTrigger::Manual, window);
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
        }
        let Some(children) = self
            .agent_engine
            .as_ref()
            .and_then(|engine| engine.children.clone())
        else {
            return response_failure(
                None,
                "review_audit_now",
                "the hidden review-child runner is unavailable",
                None,
            );
        };
        let fingerprint = current_workspace_fingerprint(Path::new(&cwd)).await;
        let start = match self.ledger.begin(window, fingerprint) {
            Ok(start) => start,
            Err(error) => {
                return response_failure(None, "review_audit_now", &error.reason(), None);
            }
        };
        let chunks = selection.chunks;
        let chunks_total = u32::try_from(chunks.len()).unwrap_or(u32::MAX);
        let runtime = Arc::clone(&self.ledger);
        let core = Arc::clone(&self.core);
        let events = Arc::clone(&self.events);
        // Publish the claimed slot before the child starts. The roster summary
        // already flips `reviewing` at this point; without this event the
        // in-session chip and transcript scan stay stale until the first chunk
        // finishes.
        emit_ledger_state_changed(
            &self.core,
            &self.events,
            &start.store.session_id(),
            start.ledger.revision,
            start.ledger.generation,
        );
        tokio::spawn(async move {
            let runner = ReviewChildRunner::new(children);
            let session_id = start.store.session_id().to_string();
            let mut current = start.ledger.clone();
            let generation = current.generation;
            let mut revision = current.revision;
            let mut operations = 0usize;
            let mut chunks_completed = 0u32;
            let mut summaries: Vec<String> = Vec::new();
            let mut failure: Option<(LedgerAuditStatus, String)> = None;
            for chunk in chunks {
                let context = build_context(
                    &current,
                    Path::new(&cwd),
                    &start.fingerprint,
                    LedgerAuditTrigger::Manual,
                    window,
                    &chunk,
                );
                let mut request = ReviewChildRequest::new(MANUAL_AUDIT_PROMPT, context);
                request.model = start.model_selector();
                request.thinking = start.thinking();
                request.cwd = Some(cwd.clone());
                request.format_retries = start.settings.format_retries;
                request.output_language = start.settings.output_language;
                let outcome = match run_review_child(&runner, request, &start.cancel).await {
                    Ok(outcome) => outcome,
                    Err(error) => {
                        failure = Some((
                            LedgerAuditStatus::Failed,
                            format!(
                                "chunk {}/{} could not run: {error}",
                                chunk.index, chunks_total
                            ),
                        ));
                        break;
                    }
                };
                if outcome.status != ReviewChildStatus::Completed {
                    let status = match outcome.status {
                        ReviewChildStatus::Cancelled => LedgerAuditStatus::Cancelled,
                        ReviewChildStatus::Failed => LedgerAuditStatus::Failed,
                        ReviewChildStatus::Completed => {
                            unreachable!("completed children are handled above")
                        }
                    };
                    let error = outcome.error.unwrap_or_else(|| {
                        format!(
                            "chunk {}/{} ended without a reason",
                            chunk.index, chunks_total
                        )
                    });
                    failure = Some((
                        status,
                        format!("chunk {}/{}: {error}", chunk.index, chunks_total),
                    ));
                    break;
                }
                let Some(answer) = outcome.answer else {
                    failure = Some((
                        LedgerAuditStatus::Failed,
                        format!(
                            "chunk {}/{} ended without a final answer",
                            chunk.index, chunks_total
                        ),
                    ));
                    break;
                };
                let proposal = match parse_proposal(&answer) {
                    Ok(proposal) => proposal,
                    Err(error) => {
                        failure = Some((
                            LedgerAuditStatus::InvalidProposal,
                            format!("chunk {}/{}: {error}", chunk.index, chunks_total),
                        ));
                        break;
                    }
                };
                match start.store.apply(
                    &proposal,
                    LedgerApplyPolicy::ManualAudit,
                    None,
                    &start.fingerprint,
                ) {
                    Ok(applied) => {
                        revision = applied.revision;
                        operations += applied.operations;
                        if let Some(summary) = applied.summary {
                            summaries.push(summary);
                        }
                        chunks_completed = chunks_completed.saturating_add(1);
                        emit_ledger_state_changed(
                            &core,
                            &events,
                            &session_id,
                            revision,
                            generation,
                        );
                        match start.store.load() {
                            Ok(next) => current = next,
                            Err(error) => {
                                failure = Some((
                                    LedgerAuditStatus::Failed,
                                    format!(
                                        "chunk {}/{} applied but the ledger could not be reloaded: {}",
                                        chunk.index,
                                        chunks_total,
                                        error.reason()
                                    ),
                                ));
                                break;
                            }
                        }
                    }
                    Err(error) => {
                        failure = Some((
                            LedgerAuditStatus::InvalidProposal,
                            format!("chunk {}/{}: {}", chunk.index, chunks_total, error.reason()),
                        ));
                        break;
                    }
                }
            }
            let status = match &failure {
                None => LedgerAuditStatus::Done,
                Some((status, _))
                    if chunks_completed == 0 || *status == LedgerAuditStatus::Cancelled =>
                {
                    *status
                }
                Some(_) => LedgerAuditStatus::Partial,
            };
            let result = LedgerAuditResult {
                trigger: LedgerAuditTrigger::Manual,
                status,
                finished_at: crate::review::now_ms(),
                window,
                chunks_total,
                chunks_completed,
                summary: combine_audit_summaries(&summaries),
                error: failure.map(|(_, error)| error),
                operations,
            };
            runtime.finish(start.seq, result);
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
        let cancelled = self.ledger.cancel();
        response_success(
            None,
            "review_cancel",
            Some(json!({
                "status": if cancelled { "cancelled" } else { "idle" }
            })),
        )
    }

    /// `review_fix_in_new_turn { findingIds }`: one batch Fix host turn for
    /// the selected open findings. The turn is a normal host turn; the
    /// daemon records its settle and creates no continuation record.
    pub(crate) async fn handle_review_fix_in_new_turn(&self, payload: &Value) -> DaemonResponse {
        if let Err(response) = self.require_created("review_fix_in_new_turn") {
            return response;
        }
        let finding_ids = match payload.get("findingIds") {
            Some(Value::Array(values)) => {
                let mut ids = Vec::with_capacity(values.len());
                for value in values {
                    let Some(finding_id) = value.as_str() else {
                        return response_failure(
                            None,
                            "review_fix_in_new_turn",
                            "review_fix_in_new_turn findingIds must be strings",
                            None,
                        );
                    };
                    ids.push(finding_id.to_string());
                }
                ids
            }
            None | Some(Value::Null) => {
                return response_failure(
                    None,
                    "review_fix_in_new_turn",
                    "review_fix_in_new_turn requires findingIds",
                    None,
                )
            }
            Some(_) => {
                return response_failure(
                    None,
                    "review_fix_in_new_turn",
                    "review_fix_in_new_turn findingIds must be an array",
                    None,
                )
            }
        };
        if finding_ids.is_empty() {
            return response_failure(
                None,
                "review_fix_in_new_turn",
                "review_fix_in_new_turn requires at least one finding id",
                None,
            );
        }
        let observation = self.review_observation().await;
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
        if self.ledger.is_active() {
            busy.push("a review is running");
        }
        if !busy.is_empty() {
            return response_success(
                None,
                "review_fix_in_new_turn",
                Some(json!({
                    "outcome": "busy",
                    "skipped": [],
                    "detail": format!("wait for the session to become idle: {}", busy.join(", ")),
                })),
            );
        }
        match self.ledger.begin_fix(&finding_ids) {
            Ok(start) if start.findings.is_empty() => response_success(
                None,
                "review_fix_in_new_turn",
                Some(json!({
                    "outcome": "no_eligible_findings",
                    "skipped": start.skipped,
                })),
            ),
            Ok(start) => {
                let Some(mutation) = start.mutation else {
                    return response_success(
                        None,
                        "review_fix_in_new_turn",
                        Some(json!({
                            "outcome": "no_eligible_findings",
                            "skipped": start.skipped,
                        })),
                    );
                };
                admit_fix_turn(
                    &self.core,
                    &self.recovery,
                    &self.work_notify,
                    &fix_turn_message(&start.findings),
                    &start.findings,
                );
                emit_ledger_state_changed(
                    &self.core,
                    &self.events,
                    &mutation.session_id,
                    mutation.revision,
                    mutation.generation,
                );
                response_success(
                    None,
                    "review_fix_in_new_turn",
                    Some(json!({
                        "outcome": "started",
                        "skipped": start.skipped,
                    })),
                )
            }
            Err(error) => response_failure(None, "review_fix_in_new_turn", &error.reason(), None),
        }
    }

    /// `review_decide { findingId, kind }`: `Mark fixed` and `Won't fix`
    /// both delete the finding immediately. No decision, tombstone, archive,
    /// or undo is written.
    pub(crate) fn handle_review_decide(&self, payload: &Value) -> DaemonResponse {
        if let Err(response) = self.require_created("review_decide") {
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
                "review_decide",
                "review_decide requires a findingId",
                None,
            );
        }
        let Some(kind) = payload.get("kind") else {
            return response_failure(
                None,
                "review_decide",
                "review_decide kind must be mark_fixed or wont_fix",
                None,
            );
        };
        if serde_json::from_value::<DaemonReviewDecision>(kind.clone()).is_err() {
            return response_failure(
                None,
                "review_decide",
                "review_decide kind must be mark_fixed or wont_fix",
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
                    "review_decide",
                    Some(json!({ "status": "deleted", "revision": mutation.revision })),
                )
            }
            Ok(LedgerDelete::NotFound) => response_success(
                None,
                "review_decide",
                Some(json!({ "status": "not_found" })),
            ),
            Err(error) => response_failure(None, "review_decide", &error.reason(), None),
        }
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
    /// The finding ids of one queued batch-Fix host turn, or `None`.
    ///
    /// The marker row carries `details.findingIds`; a turn without them is
    /// an ordinary host turn.
    #[must_use]
    pub(crate) fn review_fix_targets(first: &QueuedItem) -> Option<Vec<String>> {
        let row = first.custom_message.as_ref()?;
        if row.get("customType").and_then(Value::as_str) != Some(REVIEW_FIX_CUSTOM_TYPE) {
            return None;
        }
        let ids = row
            .get("details")?
            .get("findingIds")?
            .as_array()?
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect::<Vec<_>>();
        (!ids.is_empty()).then_some(ids)
    }

    /// Settle the batch-Fix targets after their turn: a normal completion
    /// awaits verification, a failure or abort returns them to `open`.
    pub(crate) fn settle_review_fix(&self, targets: &[String], completed: bool) {
        match self.ledger.settle_fix(targets, completed) {
            Ok(Some(mutation)) => emit_ledger_state_changed(
                &self.core,
                &self.events,
                &mutation.session_id,
                mutation.revision,
                mutation.generation,
            ),
            Ok(None) => {}
            Err(error) => eprintln!("pa-daemon: review fix settle failed: {}", error.reason()),
        }
    }

    /// Start the best-effort automatic review of the turn that just settled
    /// (#74). The settle path only spawns: the switch, the transcript, and
    /// the child all run off it. A queued next turn or a shutdown skips the
    /// run; there is no pending queue. `fix_targets` are the batch-Fix target
    /// ids when the settled turn is a Fix turn; with the separate verification
    /// switch on, that review verifies those targets instead of reviewing the
    /// turn for new findings (#75).
    pub(crate) fn start_automatic_review(
        &self,
        completed: bool,
        more_queued: bool,
        turn_id: &str,
        fix_targets: Option<Vec<String>>,
    ) {
        if !completed || more_queued {
            return;
        }
        if self
            .core
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .shutdown_requested
        {
            return;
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
            turn_id.to_string(),
            fix_targets,
        ));
    }
}

/// The automatic last-turn review body: read the switch, pin the completed
/// turn by id, claim the one slot, run one hidden child, and commit its
/// proposal. A normal review may only create/update findings; a Fix turn with
/// the verification switch on may only delete or reopen that turn's targets.
/// Every skip is silent: automatic review is best-effort and never queues or
/// retries.
async fn run_automatic_review(
    ledger: Arc<crate::review::ledger::LedgerRuntime>,
    core: Arc<Mutex<SessionCore>>,
    events: Arc<crate::worker::EventPump>,
    user_bash: Arc<crate::user_bash::UserBash>,
    agent_engine: Arc<crate::agent_engine::AgentSessionEngine>,
    children: Arc<crate::rlm_children::SupervisorChildSessions>,
    turn_id: String,
    fix_targets: Option<Vec<String>>,
) {
    if !ledger.automatic_review_ready() {
        return;
    }
    let verification_targets = fix_targets
        .filter(|targets| !targets.is_empty())
        .filter(|_| ledger.fix_verification_ready());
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
    let Some(chunk) = selection.chunks.into_iter().next() else {
        return;
    };
    // A delayed run must not review a turn that is no longer the last one:
    // the transcript has a newer completed turn, whose own settle triggers
    // the review. Best-effort review never works backwards.
    if chunk.last_turn != chunk.total_turns {
        return;
    }
    let observation = observe_from_core(&core, Some(&agent_engine), &user_bash).await;
    if !observation.auto_quiescent() {
        return;
    }
    let fingerprint = current_workspace_fingerprint(Path::new(&cwd)).await;
    let start = match ledger.begin_automatic(1, fingerprint) {
        Ok(start) => start,
        Err(_) => return,
    };
    let session_id = start.store.session_id().to_string();
    let generation = start.ledger.generation;
    let mut revision = start.ledger.revision;
    // The automatic review starts from the turn-settled path, not a client
    // command, so it must publish the claimed slot itself. The roster summary
    // is already `reviewing`; this event keeps the in-session chip and scan
    // in step instead of waiting for the child's first commit.
    emit_ledger_state_changed(&core, &events, &session_id, revision, generation);
    let verification = verification_targets.as_deref();
    let (prompt, context) = match verification {
        Some(targets) => (
            FIX_VERIFICATION_PROMPT,
            build_fix_verification_context(
                &start.ledger,
                Path::new(&cwd),
                &start.fingerprint,
                &chunk,
                targets,
            ),
        ),
        None => (
            AUTOMATIC_REVIEW_PROMPT,
            build_context(
                &start.ledger,
                Path::new(&cwd),
                &start.fingerprint,
                LedgerAuditTrigger::Automatic,
                1,
                &chunk,
            ),
        ),
    };
    let mut request = ReviewChildRequest::new(prompt, context);
    request.model = start.model_selector();
    request.thinking = start.thinking();
    request.cwd = Some(cwd);
    request.format_retries = start.settings.format_retries;
    request.output_language = start.settings.output_language;
    let runner = ReviewChildRunner::new(children);
    let mut result = LedgerAuditResult {
        trigger: LedgerAuditTrigger::Automatic,
        status: LedgerAuditStatus::Failed,
        finished_at: 0,
        window: 1,
        chunks_total: 1,
        chunks_completed: 0,
        summary: None,
        error: None,
        operations: 0,
    };
    match run_review_child(&runner, request, &start.cancel).await {
        Err(error) => {
            result.error = Some(format!("the automatic review child could not run: {error}"));
        }
        Ok(outcome) => match outcome.status {
            ReviewChildStatus::Completed => {
                let Some(answer) = outcome.answer else {
                    result.error =
                        Some("the automatic review child ended without a final answer".to_string());
                    return finish_automatic_review(
                        &ledger,
                        &core,
                        &events,
                        start.seq,
                        &session_id,
                        revision,
                        generation,
                        result,
                    );
                };
                if start.cancel.is_cancelled() {
                    result.status = LedgerAuditStatus::Cancelled;
                    result.error = Some("review child cancelled".to_string());
                } else if verification.is_some() && !ledger.fix_verification_ready() {
                    // A switch turned off while the child ran must not delete
                    // or reopen anything; the targets stay awaiting.
                    result.status = LedgerAuditStatus::Cancelled;
                    result.error = Some("automatic fix verification was disabled".to_string());
                } else {
                    match parse_proposal(&answer) {
                        Ok(proposal) => {
                            let policy = if verification.is_some() {
                                LedgerApplyPolicy::FixVerification
                            } else {
                                LedgerApplyPolicy::AutomaticReview
                            };
                            match start.store.apply(
                                &proposal,
                                policy,
                                verification,
                                &start.fingerprint,
                            ) {
                                Ok(applied) => {
                                    revision = applied.revision;
                                    result.status = LedgerAuditStatus::Done;
                                    result.operations = applied.operations;
                                    result.chunks_completed = 1;
                                    let summaries =
                                        applied.summary.iter().cloned().collect::<Vec<_>>();
                                    result.summary = combine_audit_summaries(&summaries);
                                    if applied.applied {
                                        emit_ledger_state_changed(
                                            &core,
                                            &events,
                                            &session_id,
                                            revision,
                                            generation,
                                        );
                                    }
                                }
                                Err(error) => {
                                    result.status = LedgerAuditStatus::InvalidProposal;
                                    result.error = Some(error.reason());
                                }
                            }
                        }
                        Err(error) => {
                            result.status = LedgerAuditStatus::InvalidProposal;
                            result.error = Some(error);
                        }
                    }
                }
            }
            ReviewChildStatus::Cancelled => {
                result.status = LedgerAuditStatus::Cancelled;
                result.error = outcome.error;
            }
            ReviewChildStatus::Failed => {
                result.status = LedgerAuditStatus::Failed;
                result.error = outcome.error;
            }
        },
    }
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
    ledger.finish(seq, result);
    emit_ledger_state_changed(core, events, session_id, revision, generation);
}

/// Queue the one batch-Fix host turn: an injected custom row that lists the
/// target findings. No synthetic user message and no continuation record.
fn admit_fix_turn(
    core: &Arc<Mutex<SessionCore>>,
    recovery: &Arc<Mutex<Option<crate::journal::WorkerRecoveryJournal>>>,
    work_notify: &Arc<WorkNotify>,
    message: &str,
    findings: &[LedgerFinding],
) {
    let row = json!({
        "role": "custom",
        "customType": REVIEW_FIX_CUSTOM_TYPE,
        "content": message,
        "display": false,
        "details": {
            "kind": "fix",
            "findingIds": findings
                .iter()
                .map(|finding| finding.finding_id.clone())
                .collect::<Vec<_>>(),
            "findings": findings
                .iter()
                .map(|finding| json!({
                    "findingId": finding.finding_id,
                    "severity": finding.severity,
                    "summary": finding.summary,
                }))
                .collect::<Vec<_>>(),
        },
        "timestamp": crate::review::now_ms(),
    });
    {
        let mut core = core
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        core.follow_up.push_back(QueuedItem {
            priority: QueuePriority::Background,
            preview: None,
            message: message.to_string(),
            custom_message: Some(row),
            agent_message: None,
            queue_key: Some(REVIEW_FIX_QUEUE_KEY.to_string()),
            admission_id: None,
            images: Vec::new(),
            done: None,
            queue_visible: false,
            policy: TurnPolicy::Injected,
            forced_batch: false,
        });
    }
    checkpoint_queue_recovery(
        recovery,
        core,
        QueueCheckpoint::Admitted {
            operation: "review_fix",
        },
    );
    work_notify.notify_waiters();
}

/// The observation probe over the live core: the turn and queue flags come
/// from the caller, children/goal from the engine, shells from user-bash.
pub(crate) async fn observe_from_core(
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
    observe_review(active_turn, queued_user_input, agent_engine, user_bash).await
}

/// The async observation probe: children and the armed goal continuation come
/// from the live agent engine; shells from the user-bash slot.
pub(crate) async fn observe_review(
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
