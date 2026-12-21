//! The atomic, locked schema-3 ledger file.
//!
//! The file path is the same `reviews/state.json` the schema-1 store used, so
//! migration is one-way and in place. Schema-1 and schema-2 files are read
//! once, converted to the status-free ledger, and atomically replaced; a
//! corrupt or unknown version fails closed and is never overwritten with
//! partial data.

use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;

use pa_core::platform::perms::create_dir_all_private;
use pa_core::platform::LockDir;

use super::super::fs::atomic_write_private;
use super::super::legacy::LegacyReviewState;
use super::super::schema::{now_ms, REVIEWS_DIR_NAME, REVIEW_STATE_FILE_NAME};
use super::apply::{apply_proposal, validate_proposal_shape, ApplyOutcome, LedgerApplyProposal};
use super::schema::{
    migrate_legacy_state, migrate_v2_ledger, user_comment_is_valid, ReviewLedger,
    REVIEW_LEDGER_EVIDENCE_CAP, REVIEW_LEDGER_MAX_BYTES, REVIEW_LEDGER_SCHEMA_VERSION,
};

const LOCK_STALE: Duration = Duration::from_secs(10);
const LOCK_ATTEMPTS: u32 = 50;
const LOCK_INTERVAL: Duration = Duration::from_millis(20);

/// The typed ledger-store failure. A corrupt or oversized file is never
/// treated as an empty ledger.
#[derive(Debug, thiserror::Error)]
pub enum LedgerStoreError {
    #[error("review ledger I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("review ledger is corrupt: {0}")]
    Corrupt(String),
    #[error("review ledger schema version {0} is not supported")]
    UnsupportedVersion(u64),
    #[error("review ledger belongs to session {found}, not {expected}")]
    SessionMismatch { expected: String, found: String },
    #[error("review ledger is {size} bytes, over the {limit}-byte cap")]
    TooLarge { size: usize, limit: usize },
    #[error("review ledger lock is unavailable: {0}")]
    Locked(String),
    #[error("review ledger is invalid: {0}")]
    Invalid(String),
    #[error("review ledger serialization failed: {0}")]
    Serialize(#[from] serde_json::Error),
}

impl LedgerStoreError {
    /// The client-facing availability reason.
    #[must_use]
    pub fn reason(&self) -> String {
        self.to_string()
    }
}

/// One session's schema-3 ledger store.
#[derive(Debug, Clone)]
pub struct LedgerStore {
    artifact_dir: PathBuf,
    session_id: String,
}

impl LedgerStore {
    /// Build the store for one session artifact directory.
    #[must_use]
    pub fn new(artifact_dir: impl Into<PathBuf>, session_id: impl Into<String>) -> Self {
        Self {
            artifact_dir: artifact_dir.into(),
            session_id: session_id.into(),
        }
    }

    /// `<artifact-dir>/reviews/state.json`.
    #[must_use]
    pub fn state_path(&self) -> PathBuf {
        self.artifact_dir
            .join(REVIEWS_DIR_NAME)
            .join(REVIEW_STATE_FILE_NAME)
    }

    /// The session id this store enforces.
    #[must_use]
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    /// Load the ledger, migrating a schema-1 or schema-2 file in place on
    /// first read.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerStoreError`] when the file cannot be read, is corrupt,
    /// belongs to another session, or has an unknown schema version.
    pub fn load(&self) -> Result<ReviewLedger, LedgerStoreError> {
        let path = self.state_path();
        let metadata = match std::fs::metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(ReviewLedger::empty(self.session_id.clone()));
            }
            Err(error) => return Err(LedgerStoreError::Io(error)),
        };
        let size = usize::try_from(metadata.len()).unwrap_or(usize::MAX);
        if size > REVIEW_LEDGER_MAX_BYTES {
            return Err(LedgerStoreError::TooLarge {
                size,
                limit: REVIEW_LEDGER_MAX_BYTES,
            });
        }
        let bytes = std::fs::read(&path)?;
        if bytes.len() > REVIEW_LEDGER_MAX_BYTES {
            return Err(LedgerStoreError::TooLarge {
                size: bytes.len(),
                limit: REVIEW_LEDGER_MAX_BYTES,
            });
        }
        let value: serde_json::Value = serde_json::from_slice(&bytes)
            .map_err(|error| LedgerStoreError::Corrupt(error.to_string()))?;
        let version = value
            .get("schemaVersion")
            .or_else(|| value.get("version"))
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| {
                LedgerStoreError::Corrupt("the schema version is missing".to_string())
            })?;
        match version {
            1 => {
                let legacy: LegacyReviewState = serde_json::from_value(value)
                    .map_err(|error| LedgerStoreError::Corrupt(error.to_string()))?;
                if legacy.session_id != self.session_id {
                    return Err(LedgerStoreError::SessionMismatch {
                        expected: self.session_id.clone(),
                        found: legacy.session_id,
                    });
                }
                let ledger = migrate_legacy_state(&legacy, now_ms());
                validate_ledger(&ledger)?;
                self.save(&ledger)?;
                Ok(ledger)
            }
            2 => {
                let found_session = value
                    .get("sessionId")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                if found_session != self.session_id {
                    return Err(LedgerStoreError::SessionMismatch {
                        expected: self.session_id.clone(),
                        found: found_session,
                    });
                }
                let ledger = migrate_v2_ledger(value).map_err(LedgerStoreError::Corrupt)?;
                validate_ledger(&ledger)?;
                self.save(&ledger)?;
                Ok(ledger)
            }
            version if version == u64::from(REVIEW_LEDGER_SCHEMA_VERSION) => {
                let ledger: ReviewLedger = serde_json::from_value(value)
                    .map_err(|error| LedgerStoreError::Corrupt(error.to_string()))?;
                if ledger.session_id != self.session_id {
                    return Err(LedgerStoreError::SessionMismatch {
                        expected: self.session_id.clone(),
                        found: ledger.session_id,
                    });
                }
                validate_ledger(&ledger)?;
                Ok(ledger)
            }
            other => Err(LedgerStoreError::UnsupportedVersion(other)),
        }
    }

    /// Lock, load, mutate, validate, and atomically save.
    ///
    /// # Errors
    ///
    /// Returns the closure's error, a lock failure, or a load/save failure.
    pub fn update<R>(
        &self,
        update: impl FnOnce(&mut ReviewLedger) -> Result<R, LedgerStoreError>,
    ) -> Result<R, LedgerStoreError> {
        let path = self.state_path();
        if let Some(parent) = path.parent() {
            create_dir_all_private(parent)?;
        }
        let lock = LockDir::acquire_owned_retrying(&path, LOCK_STALE, LOCK_ATTEMPTS, LOCK_INTERVAL)
            .map_err(|error| LedgerStoreError::Locked(error.to_string()))?;
        let mut ledger = self.load()?;
        let result = update(&mut ledger)?;
        validate_ledger(&ledger)?;
        lock.ensure_owned().map_err(LedgerStoreError::Io)?;
        self.save(&ledger)?;
        Ok(result)
    }

    /// Validate and commit one proposal atomically. A no-op proposal checks
    /// the base revision but writes nothing and does not advance it.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerStoreError::Invalid`] for every rejected proposal; the
    /// ledger is unchanged.
    pub fn apply(
        &self,
        proposal: &LedgerApplyProposal,
        workspace_fingerprint: &str,
    ) -> Result<ApplyOutcome, LedgerStoreError> {
        validate_proposal_shape(proposal).map_err(LedgerStoreError::Invalid)?;
        if proposal.operations.is_empty() {
            let ledger = self.load()?;
            if proposal.base_revision != ledger.revision {
                return Err(LedgerStoreError::Invalid(format!(
                    "stale base revision {}; the ledger is at {}",
                    proposal.base_revision, ledger.revision
                )));
            }
            return Ok(ApplyOutcome {
                revision: ledger.revision,
                applied: false,
                operations: 0,
                summary: proposal.summary.clone(),
            });
        }
        self.update(|ledger| {
            let (next, outcome) = apply_proposal(ledger, proposal, workspace_fingerprint, now_ms())
                .map_err(LedgerStoreError::Invalid)?;
            if outcome.applied {
                *ledger = next;
            }
            Ok(outcome)
        })
    }

    fn save(&self, ledger: &ReviewLedger) -> Result<(), LedgerStoreError> {
        let mut content = serde_json::to_string_pretty(ledger)?;
        content.push('\n');
        if content.len() > REVIEW_LEDGER_MAX_BYTES {
            return Err(LedgerStoreError::TooLarge {
                size: content.len(),
                limit: REVIEW_LEDGER_MAX_BYTES,
            });
        }
        atomic_write_private(&self.state_path(), &content)?;
        Ok(())
    }
}

fn validate_ledger(ledger: &ReviewLedger) -> Result<(), LedgerStoreError> {
    if ledger.schema_version != REVIEW_LEDGER_SCHEMA_VERSION {
        return Err(LedgerStoreError::UnsupportedVersion(u64::from(
            ledger.schema_version,
        )));
    }
    let mut ids = HashSet::new();
    let mut keys = HashSet::new();
    for finding in &ledger.findings {
        if !ids.insert(finding.finding_id.as_str()) {
            return Err(LedgerStoreError::Invalid(format!(
                "duplicate finding id {}",
                finding.finding_id
            )));
        }
        if finding.finding_id.trim().is_empty() || finding.canonical_key.trim().is_empty() {
            return Err(LedgerStoreError::Invalid(
                "a finding has an empty id or canonical key".to_string(),
            ));
        }
        if !keys.insert(finding.canonical_key.as_str()) {
            return Err(LedgerStoreError::Invalid(format!(
                "duplicate canonical key {}",
                finding.canonical_key
            )));
        }
        if !user_comment_is_valid(&finding.user_comment) {
            return Err(LedgerStoreError::Invalid(format!(
                "finding {} has a user comment over the cap",
                finding.finding_id
            )));
        }
        if finding.evidence.len() > REVIEW_LEDGER_EVIDENCE_CAP {
            return Err(LedgerStoreError::Invalid(format!(
                "finding {} has {} evidence entries; the cap is {REVIEW_LEDGER_EVIDENCE_CAP}",
                finding.finding_id,
                finding.evidence.len()
            )));
        }
        if finding.updated_revision > ledger.revision {
            return Err(LedgerStoreError::Invalid(format!(
                "finding {} is newer than the ledger revision",
                finding.finding_id
            )));
        }
    }
    Ok(())
}
