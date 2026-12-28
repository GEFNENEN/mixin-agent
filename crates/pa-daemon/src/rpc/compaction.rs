//! The RPC mode's automatic threshold compaction: the daemon worker runs its
//! turn-boundary check through `AgentSessionEngine`; the in-process RPC engine
//! drives the agent directly, so this module owns the same check at the
//! points the RPC pump and prompt admission observe.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use pa_core::session_engine::compact_session::CompactOutcome;

use super::commands::{compaction_frame_with_reason, resume_pump, RpcState};
use super::session::RpcEngineHandle;
use super::COMPACT_FRAME_FLUSH_BUDGET;

/// Run one threshold compaction when the live context crossed the effective
/// limit. Returns whether a compaction attempt ran (success, skip, or
/// failure); the caller's turn boundary continues either way.
pub(crate) async fn auto_compact_if_due(state: &Arc<RpcState>, handle: &RpcEngineHandle) -> bool {
    // An aborted session is suspended until the next prompt/steer/follow-up
    // resumes it: the aborted turn never services its settled threshold
    // check (the daemon worker's aborted turn returns before the compaction
    // arm), so a still over-threshold context waits for that resume instead
    // of re-running the summarizer the abort just cancelled.
    if state.compacting.load(Ordering::SeqCst) > 0
        || state.pump_suspended.load(Ordering::SeqCst)
        || state.session.is_replacing()
        || state.session.shutdown_fired()
    {
        return false;
    }
    let model = handle.model_with_target_headers();
    if !handle.engine.session.auto_compaction_due(&model).await {
        return false;
    }
    // Serialize the context rebuild with `/compact` and refine. A manual
    // compaction already holding the lane wins; this check yields to it.
    let Ok(_ops) = state.session_ops.try_lock() else {
        return false;
    };
    // The context may have been compacted while the lane was contested.
    if !handle.engine.session.auto_compaction_due(&model).await {
        return false;
    }
    state.compacting.fetch_add(1, Ordering::SeqCst);
    state
        .session
        .write_connection_output(compaction_frame_with_reason(
            "compaction_start",
            "threshold",
            None,
            None,
        ))
        .await;
    // The summarizer's pre-request CPU span does not yield; flush the start
    // frame first so the client's loader appears at the boundary.
    state.writer.drain_within(COMPACT_FRAME_FLUSH_BUDGET).await;
    let outcome = handle
        .engine
        .session
        .compact(None, &model, handle.api_key.clone(), None)
        .await;
    match &outcome {
        Ok(CompactOutcome::Ran(run)) => {
            if let Some(telemetry) = handle.engine.telemetry.as_ref() {
                telemetry.note_compaction(Some(run.duration_ms));
            }
            // The post-compaction kernel notice rides between the start and
            // the settled end (the daemon's event order).
            if let Some(message) = &run.ipython_state {
                super::prompt_commands::write_command_row(state, message).await;
            }
            let result = crate::compaction::compaction_result_value(&run.result, &run.entry);
            state
                .session
                .write_connection_output(compaction_frame_with_reason(
                    "compaction_end",
                    "threshold",
                    None,
                    Some(&result),
                ))
                .await;
        }
        Ok(CompactOutcome::Skipped(skip)) => {
            eprintln!(
                "pa-daemon: RPC auto-compaction skipped: {}",
                skip.user_message()
            );
            state
                .session
                .write_connection_output(compaction_frame_with_reason(
                    "compaction_end",
                    "threshold",
                    None,
                    None,
                ))
                .await;
        }
        Err(error) => {
            eprintln!("pa-daemon: RPC auto-compaction failed: {error:#}");
            state
                .session
                .write_connection_output(compaction_frame_with_reason(
                    "compaction_end",
                    "threshold",
                    None,
                    None,
                ))
                .await;
        }
    }
    state.compacting.fetch_sub(1, Ordering::SeqCst);
    // A prompt/steer parked behind the compaction gate may deliver now.
    resume_pump(state);
    true
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::auto_compact_if_due;
    use crate::rpc::provider_headers_tests::{engine_with_target, rpc_state, test_dirs};

    /// Regression: an aborted turn suspends the RPC pump until the next
    /// prompt/steer/follow-up. The pump's settled-turn threshold check must
    /// not re-run the summarizer the abort just cancelled over a still
    /// over-threshold, unchanged context.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_suspended_session_skips_the_threshold_compaction() {
        let (_dir, cwd, agent_dir) = test_dirs();
        let handle = engine_with_target(&cwd, &agent_dir, "test-rpc-suspended", None).await;
        let (state, mut frames) = rpc_state(handle, cwd, agent_dir).await;
        state.pump_suspended.store(true, Ordering::SeqCst);
        let handle = state.session.handle().await;
        let ran = auto_compact_if_due(&state, &handle).await;
        assert!(!ran, "a suspended session runs no threshold compaction");
        assert_eq!(state.compacting.load(Ordering::SeqCst), 0);
        assert!(frames.try_recv().is_err(), "no compaction frame is emitted");
    }
}
