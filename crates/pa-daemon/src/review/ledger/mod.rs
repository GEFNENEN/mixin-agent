//! The status-free session review ledger (schema version 3), the manual and
//! automatic last-turn review, and the direct user actions.
//!
//! The ledger holds current findings only: no runs, attempts, statuses,
//! decisions, deliveries, or continuations are persisted. The store is the
//! single source of truth and every write is one locked, atomic revision.
//! A review run spawns one ordinary reviewer subagent; the child's only
//! ledger write is a final `ledger.apply` proposal, which this module
//! validates and commits atomically. User stance edits and deletes are
//! separate direct commands.

mod actions;
mod apply;
mod audit;
mod schema;
mod store;

pub use actions::{
    delete_finding, set_stance, LedgerActionError, LedgerDelete, LedgerMutation, LedgerStanceUpdate,
};
pub use apply::{apply_proposal, ApplyOutcome, LedgerApplyProposal, LedgerOperation};
pub use audit::{
    audit_last_turn_selection, audit_turn_selection, bounded_audit_summary, build_context,
    parse_proposal, AuditSelection, AuditTurnContext, LedgerAuditError, LedgerAuditResult,
    LedgerAuditStart, LedgerAuditStatus, LedgerAuditTrigger, LedgerRuntime, REVIEW_PROMPT,
};
pub use schema::{
    canonical_ledger_key, dedupe_evidence, finding_is_stale, migrate_legacy_state,
    migrate_v2_ledger, user_comment_is_valid, LedgerActiveAudit, LedgerFinding, LedgerFindingView,
    LedgerLastAudit, LedgerSnapshot, ReviewLedger, REVIEW_LEDGER_EVIDENCE_CAP,
    REVIEW_LEDGER_MAX_BYTES, REVIEW_LEDGER_SCHEMA_VERSION,
};
pub use store::{LedgerStore, LedgerStoreError};
