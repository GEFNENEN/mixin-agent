//! One session's filesystem identity for the review ledger.

use std::path::PathBuf;

/// The session identity every ledger read and write is bound to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReviewBinding {
    /// The session's working directory (stale badges and audit context).
    pub cwd: PathBuf,
    /// The session artifact directory (the ledger lives under it).
    pub artifact_dir: PathBuf,
    /// The durable session id the ledger enforces.
    pub session_id: String,
    /// Whether this session can run automatic last-turn review. Only a
    /// top-level session qualifies; subagent sessions keep manual Audit.
    pub automatic_review_allowed: bool,
}
