//! Direct user actions on the status-free ledger: stance edits and delete.
//!
//! These are not `ledger.apply` operations. The reviewer's proposal can only
//! create or delete with evidence; a user may set an opinion, edit a comment,
//! or delete a finding immediately with no reason and no history.

use pa_types::daemon::DaemonReviewStance;

use super::super::limits::REVIEW_MAX_USER_COMMENT_CHARS;
use super::super::schema::now_ms;
use super::schema::ReviewLedger;
use super::store::{LedgerStore, LedgerStoreError};

/// One committed ledger revision produced by a user action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerMutation {
    pub revision: u64,
    pub generation: u64,
    pub session_id: String,
}

/// The result of one direct user delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LedgerDelete {
    Deleted(LedgerMutation),
    NotFound,
}

/// The result of one stance/comment edit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LedgerStanceUpdate {
    Updated(LedgerMutation),
    NotFound,
}

/// Why a user action cannot reach the ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LedgerActionError {
    /// The runtime has no session binding.
    NotBound,
    /// The ledger cannot be read or written.
    Unavailable(String),
    /// The comment exceeds the accepted length.
    Invalid(String),
}

impl LedgerActionError {
    /// The client-facing reason.
    #[must_use]
    pub fn reason(&self) -> String {
        match self {
            Self::NotBound => "the review ledger is not bound to a session".to_string(),
            Self::Unavailable(reason) | Self::Invalid(reason) => reason.clone(),
        }
    }
}

fn ledger_mutation(ledger: &ReviewLedger, revision: u64) -> LedgerMutation {
    LedgerMutation {
        revision,
        generation: ledger.generation,
        session_id: ledger.session_id.clone(),
    }
}

/// Delete one finding as a direct user action.
///
/// The finding is removed immediately in any stance. A deleted id is never
/// reused; a regression creates a new finding.
///
/// # Errors
///
/// Returns [`LedgerStoreError`] when the ledger cannot be read or saved.
pub fn delete_finding(
    store: &LedgerStore,
    finding_id: &str,
) -> Result<LedgerDelete, LedgerStoreError> {
    let finding_id = finding_id.trim().to_string();
    store.update(|ledger| {
        let Some(index) = ledger
            .findings
            .iter()
            .position(|finding| finding.finding_id == finding_id)
        else {
            return Ok(LedgerDelete::NotFound);
        };
        ledger.findings.remove(index);
        let now = now_ms();
        let revision = ledger.revision.saturating_add(1);
        ledger.revision = revision;
        ledger.updated_at = now;
        Ok(LedgerDelete::Deleted(ledger_mutation(ledger, revision)))
    })
}

/// Set one finding's user stance and comment.
///
/// # Errors
///
/// Returns [`LedgerStoreError`] when the ledger cannot be read or saved, or
/// [`LedgerStoreError::Invalid`] when the comment is over the cap.
pub fn set_stance(
    store: &LedgerStore,
    finding_id: &str,
    stance: DaemonReviewStance,
    comment: &str,
) -> Result<LedgerStanceUpdate, LedgerStoreError> {
    let comment = comment.trim();
    if comment.chars().count() > REVIEW_MAX_USER_COMMENT_CHARS {
        return Err(LedgerStoreError::Invalid(format!(
            "the user comment is longer than {REVIEW_MAX_USER_COMMENT_CHARS} characters"
        )));
    }
    let finding_id = finding_id.trim().to_string();
    let comment = comment.to_string();
    store.update(|ledger| {
        let Some(finding) = ledger
            .findings
            .iter_mut()
            .find(|finding| finding.finding_id == finding_id)
        else {
            return Ok(LedgerStanceUpdate::NotFound);
        };
        let now = now_ms();
        let revision = ledger.revision.saturating_add(1);
        finding.user_stance = stance;
        finding.user_comment = comment;
        finding.updated_at = now;
        finding.updated_revision = revision;
        ledger.revision = revision;
        ledger.updated_at = now;
        Ok(LedgerStanceUpdate::Updated(ledger_mutation(
            ledger, revision,
        )))
    })
}
