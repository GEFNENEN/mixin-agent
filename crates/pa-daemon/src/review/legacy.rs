//! The schema-1 review file, read once by the one-way ledger migration.
//!
//! Only the fields the migration needs survive here: open findings (identity,
//! text, evidence, timestamps), the workspace fingerprint, and the source
//! turn ids of old runs. Runs, chains, decisions, deliveries, and
//! continuations are never loaded into the active ledger.

use serde::Deserialize;

use super::schema::{ReviewEvidence, ReviewSeverity};

/// One schema-1 finding's reviewer-side status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LegacyFindingStatus {
    Open,
    Resolved,
    Withdrawn,
    Closed,
}

/// One schema-1 finding. Unknown fields stay ignored.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LegacyFinding {
    pub finding_id: String,
    #[serde(default)]
    pub chain_id: String,
    #[serde(default)]
    pub key: String,
    #[serde(default)]
    pub normalized: String,
    pub path: String,
    pub status: LegacyFindingStatus,
    pub severity: ReviewSeverity,
    pub summary: String,
    #[serde(default)]
    pub details: String,
    #[serde(default)]
    pub first_seen_at: i64,
    #[serde(default)]
    pub updated_at: i64,
    #[serde(default)]
    pub updated_revision: u64,
    #[serde(default)]
    pub evidence: Vec<ReviewEvidence>,
}

/// One schema-1 run change, kept only for the finding key it touched.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LegacyRunChange {
    #[serde(default)]
    pub key: String,
}

/// One schema-1 audit run. Only the source turn id and the changed keys are
/// read, to record each finding's last-seen turn.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LegacyRun {
    #[serde(default)]
    pub run_id: String,
    #[serde(default)]
    pub source_turn_id: Option<String>,
    #[serde(default)]
    pub started_at: i64,
    #[serde(default)]
    pub changes: Vec<LegacyRunChange>,
}

/// The schema-1 `reviews/state.json` document.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LegacyReviewState {
    #[serde(rename = "schemaVersion", alias = "version")]
    pub schema_version: u32,
    #[serde(default)]
    pub revision: u64,
    #[serde(default)]
    pub generation: u64,
    #[serde(default)]
    pub source_seq: u64,
    pub session_id: String,
    #[serde(default)]
    pub updated_at: i64,
    #[serde(default)]
    pub workspace_fingerprint: Option<String>,
    #[serde(default)]
    pub findings: Vec<LegacyFinding>,
    #[serde(default)]
    pub runs: Vec<LegacyRun>,
}
