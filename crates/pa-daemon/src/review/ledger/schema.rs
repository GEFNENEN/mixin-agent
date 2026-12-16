//! The schema-3 status-free review ledger.
//!
//! Findings are the whole persisted state. A finding's content is immutable
//! after creation; the collection changes only through `create` and `delete`.
//! The user's stance and comment are the only editable fields. `stale` is
//! derived at read time, never stored; evidence is current only and capped at
//! five entries. Schema-1 and schema-2 files are migrated in place once.

use std::collections::HashSet;

use pa_types::daemon::{DaemonReviewOverride, DaemonReviewStance};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::super::legacy::{LegacyFindingStatus, LegacyReviewState};
use super::super::limits::REVIEW_MAX_USER_COMMENT_CHARS;
use super::super::schema::{ReviewEvidence, ReviewEvidenceKind, ReviewSeverity};
use super::super::settings::{ConnectionReviewSettings, ReviewSettingsView};

/// The only ledger schema version this build reads and writes.
pub const REVIEW_LEDGER_SCHEMA_VERSION: u32 = 3;

/// The hard cap for one serialized ledger file (2 MiB).
pub const REVIEW_LEDGER_MAX_BYTES: usize = 2 * 1024 * 1024;

/// The current evidence cap per finding.
pub const REVIEW_LEDGER_EVIDENCE_CAP: usize = 5;

/// One current finding. `finding_id` is daemon-assigned and never reused;
/// `canonical_key` is derived from the normalized path plus claim.
///
/// The finding text, path, severity, evidence, and creation turn are
/// immutable after creation. `user_stance` and `user_comment` are the user's
/// opinion and may change without changing the claim.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerFinding {
    pub finding_id: String,
    pub canonical_key: String,
    pub path: String,
    pub severity: ReviewSeverity,
    pub summary: String,
    #[serde(default)]
    pub details: String,
    #[serde(default)]
    pub evidence: Vec<ReviewEvidence>,
    /// The workspace fingerprint recorded when this evidence was accepted.
    #[serde(default)]
    pub evidence_fingerprint: String,
    /// The turn that first saw this finding. Never rewritten.
    #[serde(default)]
    pub last_seen_turn_id: Option<String>,
    /// The user's opinion: `none`, `not_issue`, or `won't_fix`.
    #[serde(default)]
    pub user_stance: DaemonReviewStance,
    /// Optional user text with no revision history.
    #[serde(default)]
    pub user_comment: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub updated_revision: u64,
}

/// The whole schema-3 `reviews/state.json` document.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewLedger {
    #[serde(rename = "schemaVersion", alias = "version")]
    pub schema_version: u32,
    pub revision: u64,
    #[serde(default)]
    pub generation: u64,
    #[serde(default)]
    pub source_seq: u64,
    pub session_id: String,
    pub updated_at: i64,
    #[serde(default)]
    pub workspace_fingerprint: Option<String>,
    /// This session's automatic-review switch override. `inherit` follows
    /// the connection default live; `on` and `off` are fixed.
    #[serde(default)]
    pub enable_override: DaemonReviewOverride,
    #[serde(default)]
    pub findings: Vec<LedgerFinding>,
}

impl ReviewLedger {
    /// An empty, never-written ledger for `session_id`.
    #[must_use]
    pub fn empty(session_id: impl Into<String>) -> Self {
        Self {
            schema_version: REVIEW_LEDGER_SCHEMA_VERSION,
            revision: 0,
            generation: 0,
            source_seq: 0,
            session_id: session_id.into(),
            updated_at: 0,
            workspace_fingerprint: None,
            enable_override: DaemonReviewOverride::Inherit,
            findings: Vec::new(),
        }
    }

    /// Whether this session's stored switch would enable automatic review.
    /// An inherited switch reads the connection default at call time, so a
    /// later global change applies live; a fixed switch ignores it. Callers
    /// still gate automatic review on a top-level session binding.
    #[must_use]
    pub fn effective_review_enabled(&self, settings: &ConnectionReviewSettings) -> bool {
        match self.enable_override {
            DaemonReviewOverride::Inherit => settings.default_enabled,
            DaemonReviewOverride::On => true,
            DaemonReviewOverride::Off => false,
        }
    }

    /// The finding with `finding_id`, if it is still active.
    #[must_use]
    pub fn finding(&self, finding_id: &str) -> Option<&LedgerFinding> {
        self.findings
            .iter()
            .find(|finding| finding.finding_id == finding_id)
    }

    /// The finding whose canonical key is exactly `key`.
    #[must_use]
    pub fn finding_for_key(&self, key: &str) -> Option<&LedgerFinding> {
        self.findings
            .iter()
            .find(|finding| finding.canonical_key == key)
    }
}

/// One finding plus its derived read-time state.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerFindingView {
    #[serde(flatten)]
    pub finding: LedgerFinding,
    /// Derived from the current workspace, never persisted.
    pub stale: bool,
}

/// The manual/automatic review in flight. `state` is `running` or `retrying`;
/// `retrying` carries the repair attempt `n/m` and the last rejection reason.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerActiveAudit {
    pub trigger: String,
    pub state: String,
    pub started_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempts: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repair_attempt: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format_retries: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_rejection_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_id: Option<String>,
    /// Cancellation reason recorded when a cancel wins; persisted so a
    /// restart can finalize the interrupted active audit as `cancelled`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_reason: Option<String>,
}

/// The last audit's persisted terminal result. Never a run history.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerLastAudit {
    pub trigger: String,
    pub status: String,
    pub finished_at: i64,
    /// Wall-clock duration from audit claim to terminal result; 0 when unknown.
    #[serde(default)]
    pub duration_ms: u64,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub operations: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempts: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_rejection_reason: Option<String>,
}

/// The client projection of one session's ledger plus its live audit state.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerSnapshot {
    pub schema_version: u32,
    pub revision: u64,
    pub generation: u64,
    pub source_seq: u64,
    pub session_id: String,
    pub updated_at: i64,
    #[serde(default)]
    pub workspace_fingerprint: Option<String>,
    /// This session's automatic-review switch override.
    pub enable_override: DaemonReviewOverride,
    /// The resolved automatic-review switch: a fixed override, or the live
    /// connection default while inherited.
    pub effective_review_enabled: bool,
    pub findings: Vec<LedgerFindingView>,
    pub settings: ReviewSettingsView,
    #[serde(default)]
    pub audit: Option<LedgerActiveAudit>,
    #[serde(default)]
    pub last_audit: Option<LedgerLastAudit>,
    pub can_run_now: bool,
    pub can_run_now_reason: String,
    #[serde(default)]
    pub unavailable_reason: Option<String>,
}

impl LedgerSnapshot {
    /// A fail-closed projection: the ledger is unreadable or unbound, so the
    /// client shows the reason and hides Audit.
    #[must_use]
    pub fn unavailable(session_id: &str, settings: ReviewSettingsView, reason: String) -> Self {
        Self {
            schema_version: REVIEW_LEDGER_SCHEMA_VERSION,
            revision: 0,
            generation: 0,
            source_seq: 0,
            session_id: session_id.to_string(),
            updated_at: 0,
            workspace_fingerprint: None,
            enable_override: DaemonReviewOverride::Inherit,
            effective_review_enabled: false,
            findings: Vec::new(),
            settings,
            audit: None,
            last_audit: None,
            can_run_now: false,
            can_run_now_reason: "unavailable".to_string(),
            unavailable_reason: Some(reason),
        }
    }
}

/// Normalize one workspace path for canonical-key derivation.
#[must_use]
pub fn normalize_ledger_path(path: &str) -> String {
    let path = path.trim().replace('\\', "/");
    let mut normalized = String::with_capacity(path.len());
    for (index, segment) in path.split('/').enumerate() {
        if segment.is_empty() || segment == "." {
            continue;
        }
        if index > 0 && !normalized.is_empty() {
            normalized.push('/');
        }
        normalized.push_str(segment);
    }
    normalized
}

/// Normalize one finding claim for canonical-key derivation.
#[must_use]
pub fn normalize_ledger_claim(claim: &str) -> String {
    claim
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
        .trim_matches(|character: char| {
            character.is_whitespace() || matches!(character, '.' | ',' | ';' | ':')
        })
        .to_string()
}

/// The daemon-generated canonical key: normalized path plus claim.
#[must_use]
pub fn canonical_ledger_key(path: &str, claim: &str) -> String {
    format!(
        "{}::{}",
        normalize_ledger_path(path),
        normalize_ledger_claim(claim)
    )
}

fn evidence_key(evidence: &ReviewEvidence) -> String {
    format!(
        "{}|{}|{}|{}|{}",
        match evidence.kind {
            ReviewEvidenceKind::Diff => "diff",
            ReviewEvidenceKind::File => "file",
            ReviewEvidenceKind::Command => "command",
            ReviewEvidenceKind::Test => "test",
            ReviewEvidenceKind::Claim => "claim",
            ReviewEvidenceKind::Transcript => "transcript",
        },
        evidence.path.as_deref().unwrap_or_default(),
        evidence
            .line_start
            .map_or_else(String::new, |line| line.to_string()),
        evidence
            .line_end
            .map_or_else(String::new, |line| line.to_string()),
        evidence.excerpt.trim()
    )
}

/// Deduplicate evidence and keep the newest `REVIEW_LEDGER_EVIDENCE_CAP`
/// entries. Evidence is current only; callers never retain an older history.
#[must_use]
pub fn dedupe_evidence(evidence: Vec<ReviewEvidence>) -> Vec<ReviewEvidence> {
    let mut seen = HashSet::new();
    let mut kept: Vec<ReviewEvidence> = evidence
        .into_iter()
        .filter(|entry| seen.insert(evidence_key(entry)))
        .collect();
    if kept.len() > REVIEW_LEDGER_EVIDENCE_CAP {
        kept = kept.split_off(kept.len() - REVIEW_LEDGER_EVIDENCE_CAP);
    }
    kept
}

/// Derive the read-time stale badge for one finding.
#[must_use]
pub fn finding_is_stale(
    finding: &LedgerFinding,
    current_fingerprint: &str,
    cwd: &std::path::Path,
) -> bool {
    if finding.evidence.is_empty() {
        return true;
    }
    let missing = finding.evidence.iter().any(|evidence| {
        let Some(path) = evidence
            .path
            .as_deref()
            .map(str::trim)
            .filter(|path| !path.is_empty())
        else {
            return false;
        };
        !cwd.join(path).exists()
    });
    if missing {
        return true;
    }
    !finding.evidence_fingerprint.is_empty()
        && !current_fingerprint.is_empty()
        && finding.evidence_fingerprint != current_fingerprint
}

/// Migrate one schema-1 review state into the status-free ledger.
///
/// Only open findings survive. Each reuses the old chain id as an opaque
/// finding id when present (or gets a fresh id), carries at most five current
/// evidence entries, and records the latest turn that touched it.
#[must_use]
pub fn migrate_legacy_state(state: &LegacyReviewState, now: i64) -> ReviewLedger {
    let mut findings = Vec::new();
    let mut used_ids = HashSet::new();
    let mut used_keys = HashSet::new();
    for (index, finding) in state.findings.iter().enumerate() {
        if finding.status != LegacyFindingStatus::Open {
            continue;
        }
        let mut finding_id = finding.chain_id.trim().to_string();
        if finding_id.is_empty() || !used_ids.insert(finding_id.clone()) {
            finding_id = format!("f_migrated_{index:04}");
            if !used_ids.insert(finding_id.clone()) {
                finding_id = format!("f_migrated_{index:04}_{}", now);
                used_ids.insert(finding_id.clone());
            }
        }
        let claim = if finding.normalized.trim().is_empty() {
            finding.summary.as_str()
        } else {
            finding.normalized.as_str()
        };
        let canonical_key = canonical_ledger_key(&finding.path, claim);
        if !used_keys.insert(canonical_key.clone()) {
            continue;
        }
        let last_seen_turn_id = state
            .runs
            .iter()
            .filter(|run| {
                run.source_turn_id.is_some()
                    && run.changes.iter().any(|change| change.key == finding.key)
            })
            .max_by_key(|run| run.started_at)
            .and_then(|run| run.source_turn_id.clone());
        findings.push(LedgerFinding {
            finding_id,
            canonical_key,
            path: finding.path.clone(),
            severity: finding.severity,
            summary: finding.summary.clone(),
            details: finding.details.clone(),
            evidence: dedupe_evidence(finding.evidence.clone()),
            evidence_fingerprint: state.workspace_fingerprint.clone().unwrap_or_default(),
            last_seen_turn_id,
            user_stance: DaemonReviewStance::None,
            user_comment: String::new(),
            created_at: finding.first_seen_at,
            updated_at: finding.updated_at,
            updated_revision: finding.updated_revision.min(state.revision),
        });
    }
    ReviewLedger {
        schema_version: REVIEW_LEDGER_SCHEMA_VERSION,
        revision: state.revision,
        generation: state.generation,
        source_seq: state.source_seq,
        session_id: state.session_id.clone(),
        updated_at: now,
        workspace_fingerprint: state.workspace_fingerprint.clone(),
        enable_override: DaemonReviewOverride::Inherit,
        findings,
    }
}

/// Migrate one schema-2 ledger document into schema 3.
///
/// Every finding survives. Status, aliases, fix attempts, and the old
/// verification override are dropped. User stance starts at `none` and the
/// comment is empty.
///
/// # Errors
///
/// Returns a human-readable reason when the document is not a ledger object
/// or cannot be deserialized after the field transform.
pub fn migrate_v2_ledger(mut value: Value) -> Result<ReviewLedger, String> {
    let object = value
        .as_object_mut()
        .ok_or_else(|| "review ledger must be a JSON object".to_string())?;
    object.insert(
        "schemaVersion".to_string(),
        Value::from(REVIEW_LEDGER_SCHEMA_VERSION),
    );
    object.remove("verifyOverride");
    if let Some(findings) = object.get_mut("findings").and_then(Value::as_array_mut) {
        for finding in findings {
            let Some(finding) = finding.as_object_mut() else {
                return Err("review ledger finding must be a JSON object".to_string());
            };
            finding.remove("aliases");
            finding.remove("status");
            finding.remove("fixAttempts");
            if let Some(evidence) = finding.get_mut("evidence").and_then(Value::as_array_mut) {
                if evidence.len() > REVIEW_LEDGER_EVIDENCE_CAP {
                    let drop = evidence.len() - REVIEW_LEDGER_EVIDENCE_CAP;
                    evidence.drain(0..drop);
                }
            }
            finding
                .entry("userStance".to_string())
                .or_insert_with(|| json!("none"));
            finding
                .entry("userComment".to_string())
                .or_insert_with(|| json!(""));
        }
    }
    let mut ledger: ReviewLedger =
        serde_json::from_value(value).map_err(|error| error.to_string())?;
    let revision = ledger.revision;
    let mut keys = HashSet::new();
    let mut ids = HashSet::new();
    ledger.findings.retain(|finding| {
        !finding.finding_id.trim().is_empty()
            && !finding.canonical_key.trim().is_empty()
            && ids.insert(finding.finding_id.clone())
            && keys.insert(finding.canonical_key.clone())
    });
    for finding in &mut ledger.findings {
        finding.updated_revision = finding.updated_revision.min(revision);
    }
    Ok(ledger)
}

/// Validate the user comment cap at the store boundary.
#[must_use]
pub fn user_comment_is_valid(comment: &str) -> bool {
    comment.chars().count() <= REVIEW_MAX_USER_COMMENT_CHARS
}
