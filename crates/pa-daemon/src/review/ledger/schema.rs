//! The schema-2 active-only review ledger.
//!
//! Findings are the whole persisted state. `stale` is derived at read time,
//! never stored; evidence is current only and capped at five entries. The
//! migration from schema 1 keeps open findings and drops every run, chain,
//! decision, continuation, and delivery record.

use std::collections::HashSet;

use pa_types::daemon::DaemonReviewOverride;
use serde::{Deserialize, Serialize};

use super::super::legacy::{LegacyFindingStatus, LegacyReviewState};
use super::super::schema::{ReviewEvidence, ReviewEvidenceKind, ReviewSeverity};
use super::super::settings::{ConnectionReviewSettings, ReviewSettingsView};

/// The only ledger schema version this build reads and writes.
pub const REVIEW_LEDGER_SCHEMA_VERSION: u32 = 2;

/// The hard cap for one serialized ledger file (2 MiB).
pub const REVIEW_LEDGER_MAX_BYTES: usize = 2 * 1024 * 1024;

/// The current evidence cap per finding.
pub const REVIEW_LEDGER_EVIDENCE_CAP: usize = 5;

/// One finding's active lifecycle state. Only `open` may start a Fix and only
/// `awaiting_verification` may be reopened by a manual audit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LedgerFindingStatus {
    Open,
    Fixing,
    AwaitingVerification,
}

impl LedgerFindingStatus {
    /// Whether this finding may be merged.
    #[must_use]
    pub const fn is_open(self) -> bool {
        matches!(self, Self::Open)
    }

    /// Whether a fix is already in progress for this finding.
    #[must_use]
    pub const fn has_active_fix(self) -> bool {
        matches!(self, Self::Fixing | Self::AwaitingVerification)
    }
}

/// One current finding. `finding_id` is daemon-assigned and never reused;
/// `canonical_key` is derived from the normalized path plus claim and may
/// change while the finding stays active, in which case the old key becomes
/// an alias.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerFinding {
    pub finding_id: String,
    pub canonical_key: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    pub path: String,
    pub severity: ReviewSeverity,
    pub status: LedgerFindingStatus,
    pub summary: String,
    #[serde(default)]
    pub details: String,
    #[serde(default)]
    pub evidence: Vec<ReviewEvidence>,
    /// The workspace fingerprint recorded when this evidence was accepted.
    #[serde(default)]
    pub evidence_fingerprint: String,
    #[serde(default)]
    pub fix_attempts: u32,
    /// The last transcript turn that produced or updated this finding.
    #[serde(default)]
    pub last_seen_turn_id: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub updated_revision: u64,
}

/// The whole schema-2 `reviews/state.json` document.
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
    /// This session's automatic-review switch override (#79). `inherit`
    /// follows the connection default live; `on` and `off` are fixed.
    #[serde(default)]
    pub enable_override: DaemonReviewOverride,
    /// This session's automatic Fix-verification switch override (#79).
    #[serde(default)]
    pub verify_override: DaemonReviewOverride,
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
            verify_override: DaemonReviewOverride::Inherit,
            findings: Vec::new(),
        }
    }

    /// Whether automatic review is on for this session. An inherited switch
    /// reads the connection default at call time, so a later global change
    /// applies live; a fixed switch ignores it.
    #[must_use]
    pub fn effective_review_enabled(&self, settings: &ConnectionReviewSettings) -> bool {
        match self.enable_override {
            DaemonReviewOverride::Inherit => settings.default_enabled,
            DaemonReviewOverride::On => true,
            DaemonReviewOverride::Off => false,
        }
    }

    /// Whether automatic Fix verification is on for this session. It is inert
    /// whenever effective automatic review is off, even when the verify
    /// switch itself is fixed on.
    #[must_use]
    pub fn effective_verify_enabled(&self, settings: &ConnectionReviewSettings) -> bool {
        if !self.effective_review_enabled(settings) {
            return false;
        }
        match self.verify_override {
            DaemonReviewOverride::Inherit => settings.verify_fixes_enabled,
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

    /// The finding whose canonical key or alias is `key`, if exactly one
    /// matches. An ambiguous match is `None`: the caller then creates a new
    /// finding instead of guessing.
    #[must_use]
    pub fn finding_for_key(&self, key: &str) -> Option<&LedgerFinding> {
        let mut matches = self.findings.iter().filter(|finding| {
            finding.canonical_key == key || finding.aliases.iter().any(|alias| alias == key)
        });
        let first = matches.next()?;
        matches.next().is_none().then_some(first)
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

/// The active manual/automatic review in flight. Child identity is internal.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerActiveAudit {
    pub trigger: String,
    pub state: String,
    pub started_at: i64,
}

/// The transient result of the last audit. Not persisted and never history.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerLastAudit {
    pub trigger: String,
    pub status: String,
    pub finished_at: i64,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    pub operations: usize,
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
    /// This session's automatic Fix-verification switch override.
    pub verify_override: DaemonReviewOverride,
    /// The resolved automatic-review switch: a fixed override, or the live
    /// connection default while inherited.
    pub effective_review_enabled: bool,
    /// The resolved Fix-verification switch. Always false while effective
    /// automatic review is off.
    pub effective_verify_enabled: bool,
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
            verify_override: DaemonReviewOverride::Inherit,
            effective_review_enabled: false,
            effective_verify_enabled: false,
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

/// Migrate one schema-1 review state into the active-only ledger.
///
/// Only open findings survive. Each reuses the old chain id as an opaque
/// finding id when present (or gets a fresh id), gains aliases from its old
/// identities, carries at most five current evidence entries, and records the
/// latest turn that touched it.
#[must_use]
pub fn migrate_legacy_state(state: &LegacyReviewState, now: i64) -> ReviewLedger {
    let mut findings = Vec::new();
    let mut used_ids = HashSet::new();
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
        let mut aliases: Vec<String> = Vec::new();
        for alias in [
            finding.key.as_str(),
            finding.normalized.as_str(),
            finding.finding_id.as_str(),
        ] {
            let alias = alias.trim();
            if !alias.is_empty() && alias != canonical_key && alias != finding_id {
                aliases.push(alias.to_string());
            }
        }
        aliases.sort();
        aliases.dedup();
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
            aliases,
            path: finding.path.clone(),
            severity: finding.severity,
            status: LedgerFindingStatus::Open,
            summary: finding.summary.clone(),
            details: finding.details.clone(),
            evidence: dedupe_evidence(finding.evidence.clone()),
            evidence_fingerprint: state.workspace_fingerprint.clone().unwrap_or_default(),
            fix_attempts: 0,
            last_seen_turn_id,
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
        verify_override: DaemonReviewOverride::Inherit,
        findings,
    }
}
