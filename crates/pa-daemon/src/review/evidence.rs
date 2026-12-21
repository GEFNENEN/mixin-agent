//! Bounded evidence helpers shared by the review ledger and its audit
//! context: character truncation and the workspace fingerprint.
//!
//! The fingerprint hashes the same hardened git worktree snapshot the
//! autonomous gates use. Nothing here writes, executes, or reads credentials.

use std::path::Path;

use pa_core::autonomous::{GateCommandRunner, GitWorktreeSnapshot, ShellGateRunner};

/// The truncation marker used inside a character budget.
const TRUNCATION_MARKER: &str = "\n...[truncated]";

/// Truncate to at most `max` characters, marking a cut when there was one.
///
/// The marker is included in the budget. When `max` is too small for the
/// marker, the first `max` characters are returned unmarked so the result
/// never exceeds the cap.
pub(crate) fn truncate_chars(text: &str, max: usize) -> (String, bool) {
    if text.chars().count() <= max {
        return (text.to_string(), false);
    }
    if max == 0 {
        return (String::new(), true);
    }
    let marker_chars = TRUNCATION_MARKER.chars().count();
    let keep = max.saturating_sub(marker_chars);
    if keep == 0 {
        return (text.chars().take(max).collect(), true);
    }
    let mut out: String = text.chars().take(keep).collect();
    out.push_str(TRUNCATION_MARKER);
    (out, true)
}

/// Capture the hardened git worktree snapshot the autonomous gates use.
pub(crate) async fn workspace_snapshot(cwd: &Path) -> Option<GitWorktreeSnapshot> {
    let runner = ShellGateRunner::new(cwd.to_path_buf());
    runner.capture_snapshot().await
}

/// The stable workspace fingerprint for one snapshot.
///
/// A missing snapshot (not a git repository, no git, or a failed probe) has
/// its own stable fingerprint, so a finding raised without a worktree can
/// still be compared later.
pub(crate) fn workspace_fingerprint(snapshot: Option<&GitWorktreeSnapshot>) -> String {
    let material = snapshot.map_or_else(
        || "native-review-fingerprint-v1\nsnapshot-unavailable".to_string(),
        |snapshot| {
            let status = &snapshot.status;
            let diff = &snapshot.diff;
            let untracked = &snapshot.untracked_hash;
            format!("native-review-fingerprint-v1\n{status}\n{diff}\n{untracked}")
        },
    );
    let digest = crate::paths::hash_key(&material, 64);
    format!("sha256:{digest}")
}

/// The current workspace fingerprint, for stale badges and audit context.
#[must_use]
pub async fn current_workspace_fingerprint(cwd: &Path) -> String {
    workspace_fingerprint(workspace_snapshot(cwd).await.as_ref())
}
