//! The active-only session review ledger (schema version 2), the manual
//! audit runner (#71), the automatic last-turn review (#74), and the Fix
//! lifecycle (#72).
//!
//! The ledger holds current findings only: no runs, attempts, chains,
//! decisions, deliveries, or continuations are persisted. The store is the
//! single source of truth and every write is one locked, atomic revision.
//! A manual audit spawns one hidden review child through the #70 runner; the
//! child's only ledger write is a final `ledger.apply` proposal, which this
//! module validates and commits atomically.
//!
//! A batch Fix is one normal host turn: selected open findings move to
//! `fixing`, the turn settles them to `awaiting_verification`, and a failure
//! or abort returns them to `open`. `Mark fixed` and `Won't fix` delete the
//! row immediately with no decision, tombstone, archive, or undo. With the
//! separate automatic Fix-verification switch on, that Fix turn's automatic
//! review may delete a proven-fixed target or reopen a still-present one; an
//! inconclusive target stays `awaiting_verification` for manual Audit.

mod apply;
mod audit;
mod fix;
mod schema;
mod store;

pub use apply::{
    apply_proposal, ApplyOutcome, LedgerApplyPolicy, LedgerApplyProposal, LedgerClosureReason,
    LedgerOperation,
};
pub use audit::{
    audit_last_turn_selection, audit_turn_selection, bounded_audit_summary, build_context,
    build_fix_verification_context, parse_proposal, AuditSelection, AuditTurnContext,
    LedgerAuditError, LedgerAuditResult, LedgerAuditStart, LedgerAuditStatus, LedgerAuditTrigger,
    LedgerRuntime, AUTOMATIC_REVIEW_PROMPT, FIX_VERIFICATION_PROMPT, MANUAL_AUDIT_PROMPT,
};
pub use fix::{
    begin_fix, delete_finding, fix_turn_message, settle_fix, FixStart, LedgerActionError,
    LedgerDelete, LedgerMutation,
};
pub use schema::{
    canonical_ledger_key, dedupe_evidence, finding_is_stale, migrate_legacy_state,
    LedgerActiveAudit, LedgerFinding, LedgerFindingStatus, LedgerFindingView, LedgerLastAudit,
    LedgerSnapshot, ReviewLedger, REVIEW_LEDGER_EVIDENCE_CAP, REVIEW_LEDGER_MAX_BYTES,
    REVIEW_LEDGER_SCHEMA_VERSION,
};
pub use store::{LedgerStore, LedgerStoreError};
