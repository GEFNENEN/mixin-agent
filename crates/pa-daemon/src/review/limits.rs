//! Native review execution limits shared by the audit context and the
//! connection settings.
//!
//! These constants are the single source of truth for bounded evidence and
//! automatic format repair. Review runs have no parent-imposed timeout and no
//! parent-imposed output cap: the model's own configuration applies.

/// The whole evidence pack cap, in characters.
pub const REVIEW_TOTAL_INPUT_CHAR_CAP: usize = 120_000;

/// Automatic format-repair attempts after a malformed reviewer reply.
pub const REVIEW_DEFAULT_FORMAT_RETRIES: u64 = 3;

/// The largest accepted automatic format-repair count.
pub const REVIEW_MAX_FORMAT_RETRIES: u64 = 5;

/// The run-summary cap, in characters.
pub const REVIEW_MAX_SUMMARY_CHARS: usize = 2_000;

/// One finding's summary cap, in characters.
pub const REVIEW_MAX_FINDING_SUMMARY_CHARS: usize = 500;

/// One finding's details cap, in characters.
pub const REVIEW_MAX_FINDING_DETAILS_CHARS: usize = 4_000;

/// One evidence excerpt cap, in characters.
pub const REVIEW_MAX_EVIDENCE_EXCERPT_CHARS: usize = 2_000;

/// The user comment cap, in characters.
pub const REVIEW_MAX_USER_COMMENT_CHARS: usize = 2_000;

/// Automatic reviewer-session cleanup defaults.
pub const REVIEW_CLEANUP_DEFAULT_HOURS: u64 = 6;

/// The smallest accepted cleanup age.
pub const REVIEW_CLEANUP_MIN_HOURS: u64 = 1;

/// The largest accepted cleanup age.
pub const REVIEW_CLEANUP_MAX_HOURS: u64 = 168;
