//! Native review: the per-session review ledger (#71-#75) and the primitives
//! shared by its migration, audit, and worker wiring.
//!
//! The ledger at `<artifact>/reviews/state.json` is the only review store.
//! The old run/chain scheduler, reviewer-advice delivery, auto-continue, Fix
//! lifecycle, and standalone per-session settings file are gone; the ledger
//! carries the one per-session automatic-review override. A schema-1 or
//! schema-2 file is read once and migrated one way; there is no dual read,
//! dual write, backup, or rollback.

mod binding;
mod child;
mod evidence;
mod fs;
pub mod ledger;
mod legacy;
mod limits;
mod observation;
mod schema;
mod settings;

pub use binding::ReviewBinding;
pub use child::{ReviewChildOutcome, ReviewChildRequest, ReviewChildRunner, ReviewChildStatus};
pub use evidence::current_workspace_fingerprint;
pub use observation::ReviewObservation;
pub use schema::{
    now_ms, ReviewEvidence, ReviewEvidenceKind, ReviewSeverity, REVIEWS_DIR_NAME,
    REVIEW_STATE_FILE_NAME,
};
pub use settings::{
    connection_settings_path, model_from_wire, read_connection_settings,
    update_connection_settings, validate_cleanup_hours, ConnectionReviewSettings,
    ReviewModelSetting, ReviewSettingsUpdate, ReviewSettingsView, REVIEW_SETTINGS_FILE_NAME,
    REVIEW_SETTINGS_SCHEMA_VERSION,
};
