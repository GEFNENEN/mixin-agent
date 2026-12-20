//! `ledger.apply`: the one validated, atomic ledger mutation path.
//!
//! The reviewer subagent never writes the ledger file. Its final answer is a
//! proposal with a base revision and an operation list; this module validates
//! fields, ids, canonical keys, and the create/delete-only contract, then the
//! store commits the whole proposal as one revision or rejects all of it.

use serde::{Deserialize, Serialize};

use super::super::evidence::truncate_chars;
use super::super::limits::{
    REVIEW_MAX_EVIDENCE_EXCERPT_CHARS, REVIEW_MAX_FINDING_DETAILS_CHARS,
    REVIEW_MAX_FINDING_SUMMARY_CHARS,
};
use super::super::schema::{ReviewEvidence, ReviewSeverity};
use super::schema::{
    canonical_ledger_key, dedupe_evidence, normalize_ledger_path, LedgerFinding, ReviewLedger,
    REVIEW_LEDGER_SCHEMA_VERSION,
};
use pa_types::daemon::DaemonReviewStance;

/// One `ledger.apply` proposal from the reviewer subagent.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerApplyProposal {
    /// Protocol discriminator; when present it must be `ledger.apply`.
    #[serde(default)]
    pub tool: Option<String>,
    pub base_revision: u64,
    #[serde(default)]
    pub operations: Vec<LedgerOperation>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub missing_evidence: Vec<String>,
}

/// One proposed operation. Findings are immutable, so review may only create
/// a new finding or delete one that current evidence proves gone.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", rename_all_fields = "camelCase")]
pub enum LedgerOperation {
    /// A new finding. The daemon derives the canonical key; a create whose
    /// key already exists is ignored.
    Create {
        path: String,
        severity: ReviewSeverity,
        summary: String,
        #[serde(default)]
        details: String,
        #[serde(default)]
        evidence: Vec<ReviewEvidence>,
        #[serde(default)]
        last_seen_turn_id: Option<String>,
    },
    /// Delete a finding proven gone. A delete must carry current evidence.
    Delete {
        finding_id: String,
        #[serde(default)]
        evidence: Vec<ReviewEvidence>,
    },
}

/// The committed effect of one proposal.
#[derive(Debug, Clone, PartialEq)]
pub struct ApplyOutcome {
    /// The ledger revision after the proposal; unchanged for a no-op.
    pub revision: u64,
    /// True when at least one operation changed the ledger.
    pub applied: bool,
    /// How many operations changed the ledger.
    pub operations: usize,
    pub summary: Option<String>,
}

struct ApplyContext<'a> {
    workspace_fingerprint: &'a str,
    now: i64,
    revision_after: u64,
    applied: usize,
}

fn bounded_text(text: &str, max: usize) -> String {
    truncate_chars(text, max).0
}

fn validate_evidence(evidence: Vec<ReviewEvidence>) -> Vec<ReviewEvidence> {
    let evidence = evidence
        .into_iter()
        .map(|mut entry| {
            entry.excerpt = bounded_text(&entry.excerpt, REVIEW_MAX_EVIDENCE_EXCERPT_CHARS);
            entry.path = entry
                .path
                .map(|path| normalize_ledger_path(&path))
                .filter(|path| !path.is_empty());
            entry
        })
        .collect();
    dedupe_evidence(evidence)
}

fn finding_index(ledger: &ReviewLedger, finding_id: &str) -> Result<usize, String> {
    ledger
        .findings
        .iter()
        .position(|finding| finding.finding_id == finding_id)
        .ok_or_else(|| format!("finding {finding_id} was not found in the current ledger"))
}

// Mirrors `LedgerOperation::Create` field for field; grouping them would only
// wrap the same values in a one-use struct.
#[allow(clippy::too_many_arguments)]
fn apply_create(
    ledger: &mut ReviewLedger,
    context: &mut ApplyContext<'_>,
    path: &str,
    severity: ReviewSeverity,
    summary: &str,
    details: &str,
    evidence: Vec<ReviewEvidence>,
    last_seen_turn_id: Option<String>,
) -> Result<(), String> {
    let path = normalize_ledger_path(path);
    if path.is_empty() {
        return Err("create requires a non-empty path".to_string());
    }
    let summary = bounded_text(summary.trim(), REVIEW_MAX_FINDING_SUMMARY_CHARS);
    if summary.is_empty() {
        return Err(format!("create for {path} has an empty summary"));
    }
    let details = bounded_text(details.trim(), REVIEW_MAX_FINDING_DETAILS_CHARS);
    let evidence = validate_evidence(evidence);
    let canonical_key = canonical_ledger_key(&path, &summary);
    // The canonical key is exact: an existing row means this is the same
    // claim. Ignore it instead of updating or duplicating.
    if ledger.finding_for_key(&canonical_key).is_some() {
        return Ok(());
    }
    ledger.findings.push(LedgerFinding {
        finding_id: format!("f_{}", uuid::Uuid::new_v4().simple()),
        canonical_key,
        path,
        severity,
        summary,
        details,
        evidence,
        evidence_fingerprint: context.workspace_fingerprint.to_string(),
        last_seen_turn_id,
        user_stance: DaemonReviewStance::None,
        user_comment: String::new(),
        created_at: context.now,
        updated_at: context.now,
        updated_revision: context.revision_after,
    });
    context.applied += 1;
    Ok(())
}

fn apply_delete(
    ledger: &mut ReviewLedger,
    context: &mut ApplyContext<'_>,
    finding_id: &str,
    evidence: Vec<ReviewEvidence>,
) -> Result<(), String> {
    let index = finding_index(ledger, finding_id)?;
    if validate_evidence(evidence).is_empty() {
        return Err(format!(
            "delete for {finding_id} requires current evidence that the finding is gone"
        ));
    }
    ledger.findings.remove(index);
    context.applied += 1;
    Ok(())
}

fn apply_operation(
    ledger: &mut ReviewLedger,
    context: &mut ApplyContext<'_>,
    operation: LedgerOperation,
) -> Result<(), String> {
    match operation {
        LedgerOperation::Create {
            path,
            severity,
            summary,
            details,
            evidence,
            last_seen_turn_id,
        } => apply_create(
            ledger,
            context,
            &path,
            severity,
            &summary,
            &details,
            evidence,
            last_seen_turn_id,
        ),
        LedgerOperation::Delete {
            finding_id,
            evidence,
        } => apply_delete(ledger, context, &finding_id, evidence),
    }
}

/// Validate and apply one proposal to a ledger clone.
///
/// # Errors
///
/// Returns a human-readable validation error. The caller must not commit the
/// ledger on an error: the proposal is all-or-nothing.
pub fn apply_proposal(
    ledger: &ReviewLedger,
    proposal: &LedgerApplyProposal,
    workspace_fingerprint: &str,
    now: i64,
) -> Result<(ReviewLedger, ApplyOutcome), String> {
    if ledger.schema_version != REVIEW_LEDGER_SCHEMA_VERSION {
        return Err(format!(
            "ledger schema {} is not supported",
            ledger.schema_version
        ));
    }
    if let Some(tool) = proposal.tool.as_deref() {
        if tool != "ledger.apply" {
            return Err(format!(
                "unknown proposal tool {tool:?}; expected ledger.apply"
            ));
        }
    }
    if proposal.base_revision != ledger.revision {
        return Err(format!(
            "stale base revision {}; the ledger is at {}",
            proposal.base_revision, ledger.revision
        ));
    }
    if proposal.operations.is_empty() {
        return Ok((
            ledger.clone(),
            ApplyOutcome {
                revision: ledger.revision,
                applied: false,
                operations: 0,
                summary: proposal.summary.clone(),
            },
        ));
    }
    let mut next = ledger.clone();
    let mut context = ApplyContext {
        workspace_fingerprint,
        now,
        revision_after: ledger.revision.saturating_add(1),
        applied: 0,
    };
    for operation in &proposal.operations {
        apply_operation(&mut next, &mut context, operation.clone())?;
    }
    if context.applied == 0 {
        return Ok((
            ledger.clone(),
            ApplyOutcome {
                revision: ledger.revision,
                applied: false,
                operations: 0,
                summary: proposal.summary.clone(),
            },
        ));
    }
    next.revision = context.revision_after;
    next.updated_at = now;
    if !workspace_fingerprint.is_empty() {
        next.workspace_fingerprint = Some(workspace_fingerprint.to_string());
    }
    let revision = next.revision;
    Ok((
        next,
        ApplyOutcome {
            revision,
            applied: true,
            operations: context.applied,
            summary: proposal.summary.clone(),
        },
    ))
}

/// The proposal validator for the parse boundary: reject an oversized answer
/// and unknown top-level shapes before any ledger read.
///
/// # Errors
///
/// Returns the protocol error when the proposal is structurally unusable.
pub fn validate_proposal_shape(proposal: &LedgerApplyProposal) -> Result<(), String> {
    if proposal.operations.len() > 512 {
        return Err(format!(
            "proposal has {} operations; the cap is 512",
            proposal.operations.len()
        ));
    }
    if proposal.missing_evidence.len() > 20 {
        return Err("proposal has more than 20 missing-evidence rows".to_string());
    }
    Ok(())
}
