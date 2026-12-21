//! Shared review primitives: the severity vocabulary, one bounded evidence
//! reference, the state directory names, and epoch milliseconds.
//!
//! The active ledger's persisted schema lives in `ledger/schema.rs`. The
//! schema-1 file is read only by `legacy.rs` for the one-way migration.

use serde::{Deserialize, Serialize};

/// The state file's directory name under the session artifact directory.
pub const REVIEWS_DIR_NAME: &str = "reviews";

/// The state file's name inside [`REVIEWS_DIR_NAME`].
pub const REVIEW_STATE_FILE_NAME: &str = "state.json";

/// Current epoch milliseconds, the schema's only timestamp unit.
#[must_use]
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_millis()).ok())
        .unwrap_or(0)
}

/// One reviewer finding's severity. Ordering is `nit < concern < blocker`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewSeverity {
    Nit,
    Concern,
    Blocker,
}

impl ReviewSeverity {
    /// The total order used by "re-raising never softens": higher wins.
    #[must_use]
    pub fn rank(self) -> u8 {
        match self {
            Self::Nit => 0,
            Self::Concern => 1,
            Self::Blocker => 2,
        }
    }

    /// The stricter of the two severities.
    #[must_use]
    pub fn max(self, other: Self) -> Self {
        if other.rank() > self.rank() {
            other
        } else {
            self
        }
    }
}

/// One bounded evidence reference attached to a finding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewEvidence {
    pub kind: ReviewEvidenceKind,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub line_start: Option<u32>,
    #[serde(default)]
    pub line_end: Option<u32>,
    #[serde(default)]
    pub seq: Option<u64>,
    #[serde(default)]
    pub excerpt: String,
    #[serde(default)]
    pub truncated: bool,
}

/// Where a finding's evidence came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewEvidenceKind {
    Diff,
    File,
    Command,
    Test,
    Claim,
    Transcript,
}
