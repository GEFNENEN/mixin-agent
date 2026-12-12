//! Native review settings: the connection-level reviewer model, reasoning,
//! format retries, output language, and the two automatic switches. Review
//! runs inherit the model's own output budget and have no parent-imposed
//! wall-clock timeout.
//!
//! Settings live daemon-side at `<agent-dir>/review-settings.json` and apply
//! to every session on that connection. The two automatic switches are the
//! defaults for sessions that inherit: each session can persist `inherit`,
//! `on`, or `off` in its own ledger (#79). There is no auto-continue opt-in.
//! The file is an owner-only atomic write under a directory lock, and a
//! corrupt or out-of-range file fails closed: review becomes unavailable,
//! never a silent default that could run a reviewer the user did not choose.

use std::path::{Path, PathBuf};

use pa_core::platform::LockDir;
use pa_types::ai::thinking_levels::thinking_level_from_str;
use pa_types::ai::ModelThinkingLevel;
use pa_types::daemon::{DaemonReviewModel, ReviewOutputLanguage};
use serde::{Deserialize, Serialize};

use super::limits::{REVIEW_DEFAULT_FORMAT_RETRIES, REVIEW_MAX_FORMAT_RETRIES};
use super::schema::now_ms;

/// The only connection-settings schema version this build reads.
pub const REVIEW_SETTINGS_SCHEMA_VERSION: u32 = 1;

/// The connection-level reviewer settings file under the agent dir.
pub const REVIEW_SETTINGS_FILE_NAME: &str = "review-settings.json";

fn default_format_retries() -> u64 {
    REVIEW_DEFAULT_FORMAT_RETRIES
}

const LOCK_STALE_MS: u64 = 10_000;
const LOCK_ATTEMPTS: u32 = 50;
const LOCK_INTERVAL_MS: u64 = 20;

/// The connection's explicit reviewer model (#52).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewModelSetting {
    pub provider: String,
    pub id: String,
    #[serde(default)]
    pub reasoning: Option<ModelThinkingLevel>,
}

impl ReviewModelSetting {
    /// The wire projection shared with the client.
    #[must_use]
    pub fn to_wire(&self) -> DaemonReviewModel {
        DaemonReviewModel {
            provider: self.provider.clone(),
            id: self.id.clone(),
            reasoning: self.reasoning.map(|level| level.wire_name().to_string()),
        }
    }
}

/// One connection's reviewer settings (#52).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionReviewSettings {
    pub schema_version: u32,
    #[serde(default)]
    pub model: Option<ReviewModelSetting>,
    /// Automatic format-repair attempts after a malformed reply; 0 disables.
    #[serde(default = "default_format_retries")]
    pub format_retries: u64,
    /// Language for human-readable review prose; protocol tokens, keys, and
    /// evidence stay unchanged.
    #[serde(default)]
    pub output_language: ReviewOutputLanguage,
    /// The default for whether every completed agent turn starts one
    /// automatic last-turn review child. Inherit sessions follow it live;
    /// fixed sessions ignore it. Off by default; manual Audit does not
    /// depend on it.
    pub default_enabled: bool,
    /// The default for whether that automatic review may verify a Fix turn's
    /// targets: delete a target it proves fixed, or reopen one that is still
    /// present. Inherit sessions follow it live, and it is inert while
    /// session-effective automatic review is off.
    #[serde(default)]
    pub verify_fixes_enabled: bool,
    #[serde(default)]
    pub updated_at: i64,
}

impl Default for ConnectionReviewSettings {
    fn default() -> Self {
        Self {
            schema_version: REVIEW_SETTINGS_SCHEMA_VERSION,
            model: None,
            format_retries: REVIEW_DEFAULT_FORMAT_RETRIES,
            output_language: ReviewOutputLanguage::Auto,
            default_enabled: false,
            verify_fixes_enabled: false,
            updated_at: 0,
        }
    }
}

impl ConnectionReviewSettings {
    /// The client/session projection. `configured` is false when no explicit
    /// reviewer model is selected: review is then unavailable, never a
    /// follow-primary run.
    #[must_use]
    pub fn view(&self) -> ReviewSettingsView {
        ReviewSettingsView {
            model: self.model.as_ref().map(ReviewModelSetting::to_wire),
            format_retries: self.format_retries,
            output_language: self.output_language,
            default_enabled: self.default_enabled,
            verify_fixes_enabled: self.verify_fixes_enabled,
            configured: self.model.is_some(),
            updated_at: self.updated_at,
        }
    }
}

/// The review-settings projection both the client and `review_get_state` read.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewSettingsView {
    pub model: Option<DaemonReviewModel>,
    pub format_retries: u64,
    pub output_language: ReviewOutputLanguage,
    /// The connection default that inherit sessions follow live.
    pub default_enabled: bool,
    /// The connection default for automatic Fix verification; inert while
    /// session-effective automatic review is off.
    pub verify_fixes_enabled: bool,
    pub configured: bool,
    pub updated_at: i64,
}

/// One settings update: `None` keeps the stored value, `Some(None)` clears the
/// model, `Some(Some(model))` replaces it.
#[derive(Debug, Clone, Default)]
pub struct ReviewSettingsUpdate {
    #[allow(clippy::option_option)] // absent keeps, null clears, an object replaces
    pub model: Option<Option<ReviewModelSetting>>,
    pub format_retries: Option<u64>,
    pub output_language: Option<ReviewOutputLanguage>,
    pub default_enabled: Option<bool>,
    pub verify_fixes_enabled: Option<bool>,
}

/// The connection-settings path (`<agent-dir>/review-settings.json`).
#[must_use]
pub fn connection_settings_path(agent_dir: &Path) -> PathBuf {
    agent_dir.join(REVIEW_SETTINGS_FILE_NAME)
}

/// Read the connection settings; a missing file is the all-default settings.
///
/// # Errors
///
/// Returns a human-readable reason when the file cannot be read or fails the
/// schema, format-retry-range, or model-shape checks.
pub fn read_connection_settings(agent_dir: &Path) -> Result<ConnectionReviewSettings, String> {
    let path = connection_settings_path(agent_dir);
    let Some(bytes) = read_optional(&path)? else {
        return Ok(ConnectionReviewSettings::default());
    };
    let settings: ConnectionReviewSettings = serde_json::from_slice(&bytes)
        .map_err(|error| format!("review settings {} are invalid: {error}", path.display()))?;
    if settings.schema_version != REVIEW_SETTINGS_SCHEMA_VERSION {
        return Err(format!(
            "review settings {} use unsupported schema version {}",
            path.display(),
            settings.schema_version
        ));
    }
    validate_format_retries(settings.format_retries)?;
    if let Some(model) = &settings.model {
        validate_model(model)?;
    }
    Ok(settings)
}

/// Apply one connection-settings update under the settings lock.
///
/// # Errors
///
/// Returns a human-readable reason when the file cannot be read, the update is
/// invalid, or the atomic write fails.
pub fn update_connection_settings(
    agent_dir: &Path,
    update: ReviewSettingsUpdate,
) -> Result<ConnectionReviewSettings, String> {
    let path = connection_settings_path(agent_dir);
    let _lock = lock_settings(&path)?;
    let mut settings = read_connection_settings(agent_dir)?;
    if let Some(model) = update.model {
        settings.model = model.map(|model| validate_model(&model)).transpose()?;
    }
    if let Some(format_retries) = update.format_retries {
        settings.format_retries = validate_format_retries(format_retries)?;
    }
    if let Some(output_language) = update.output_language {
        settings.output_language = output_language;
    }
    if let Some(default_enabled) = update.default_enabled {
        settings.default_enabled = default_enabled;
    }
    if let Some(verify_fixes_enabled) = update.verify_fixes_enabled {
        settings.verify_fixes_enabled = verify_fixes_enabled;
    }
    settings.schema_version = REVIEW_SETTINGS_SCHEMA_VERSION;
    settings.updated_at = now_ms();
    write_settings(&path, &settings)?;
    Ok(settings)
}

/// Normalize and validate an explicit reviewer model: trimmed provider/id and
/// a known reasoning level.
///
/// # Errors
///
/// Returns a human-readable reason when the provider or model id is empty or
/// the reasoning level is unknown.
pub fn validate_model(model: &ReviewModelSetting) -> Result<ReviewModelSetting, String> {
    let provider = model.provider.trim();
    let id = model.id.trim();
    if provider.is_empty() || id.is_empty() {
        return Err("review.model requires a provider and a model id".to_string());
    }
    Ok(ReviewModelSetting {
        provider: provider.to_string(),
        id: id.to_string(),
        reasoning: model.reasoning,
    })
}

/// Parse the wire `{provider, id, reasoning?}` shape into a typed setting.
///
/// # Errors
///
/// Returns a human-readable reason when the shape or a value is invalid.
pub fn model_from_wire(value: &serde_json::Value) -> Result<ReviewModelSetting, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "review.model must be an object or null".to_string())?;
    let provider = object
        .get("provider")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    let id = object
        .get("id")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    let reasoning = match object.get("reasoning") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(level)) => Some(
            thinking_level_from_str(level)
                .ok_or_else(|| format!("invalid review reasoning level \"{level}\""))?,
        ),
        Some(_) => return Err("review.model.reasoning must be a string or null".to_string()),
    };
    validate_model(&ReviewModelSetting {
        provider: provider.to_string(),
        id: id.to_string(),
        reasoning,
    })
}

/// The allowed automatic format-repair range (0–5; 0 disables retries).
///
/// # Errors
///
/// Returns a human-readable reason when the value is outside the range.
pub fn validate_format_retries(retries: u64) -> Result<u64, String> {
    if retries > REVIEW_MAX_FORMAT_RETRIES {
        return Err(format!(
            "review format retries must be between 0 and {REVIEW_MAX_FORMAT_RETRIES}"
        ));
    }
    Ok(retries)
}

fn read_optional(path: &Path) -> Result<Option<Vec<u8>>, String> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!(
            "review settings {} cannot be read: {error}",
            path.display()
        )),
    }
}

fn lock_settings(path: &Path) -> Result<LockDir, String> {
    if let Some(parent) = path.parent() {
        pa_core::platform::perms::create_dir_all_private(parent)
            .map_err(|error| format!("review settings directory cannot be created: {error}"))?;
    }
    LockDir::acquire_owned_retrying(
        path,
        std::time::Duration::from_millis(LOCK_STALE_MS),
        LOCK_ATTEMPTS,
        std::time::Duration::from_millis(LOCK_INTERVAL_MS),
    )
    .map_err(|error| format!("review settings lock is unavailable: {error}"))
}

fn write_settings<T: Serialize>(path: &Path, settings: &T) -> Result<(), String> {
    let mut content = serde_json::to_string_pretty(settings)
        .map_err(|error| format!("review settings cannot be serialized: {error}"))?;
    content.push('\n');
    super::fs::atomic_write_private(path, &content).map_err(|error| {
        format!(
            "review settings {} cannot be written: {error}",
            path.display()
        )
    })
}
