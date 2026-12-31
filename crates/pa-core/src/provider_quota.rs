//! Normalized provider quota shapes shared by the daemon's provider usage
//! adapters.
//!
//! The `get_provider_usage` wire shape is fixed: three fixed slots
//! (`rolling`, `weekly`, `monthly`) plus a per-window `status`/`percent`/
//! `resetsAt`. Each provider client normalizes its upstream payload into
//! these types; an absent slot stays `None` (serialized as `null`) instead of
//! being fabricated as zero.

use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;

/// One quota window's status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum UsageStatus {
    Ok,
    RateLimited,
}

/// One rolling/weekly/monthly window. `percent` is used percentage, 0..=100.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageWindow {
    pub status: UsageStatus,
    pub percent: f64,
    pub resets_at: String,
}

/// The fixed quota slots in one provider response.
///
/// A slot is `None` when the provider did not report a window for it; the
/// wire always carries all three keys and an absent slot serializes as `null`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageWindows {
    pub rolling: Option<UsageWindow>,
    pub weekly: Option<UsageWindow>,
    pub monthly: Option<UsageWindow>,
}

/// One provider's normalized quota state: the fixed windows it reported plus
/// whether the provider reports the account as rate limited even when no
/// window metadata is present.
#[derive(Debug, Clone, PartialEq)]
pub struct QuotaSnapshot {
    pub windows: UsageWindows,
    pub rate_limited: bool,
}

impl QuotaSnapshot {
    /// Whether the account is rate limited, either explicitly or through a
    /// rate-limited window.
    #[must_use]
    pub fn is_rate_limited(&self) -> bool {
        self.rate_limited
            || [
                self.windows.rolling.as_ref(),
                self.windows.weekly.as_ref(),
                self.windows.monthly.as_ref(),
            ]
            .into_iter()
            .flatten()
            .any(|window| window.status == UsageStatus::RateLimited)
    }
}

/// A fixed error category. The wire never carries an upstream body or a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuotaErrorKind {
    Unauthorized,
    Forbidden,
    RateLimited,
    Server,
    Network,
    Redirect,
    TooLarge,
    Parse,
    Other,
}

/// One fixed, safe quota failure: a category plus a short provider-specific
/// message that never contains a credential or an upstream body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuotaError {
    kind: QuotaErrorKind,
    message: &'static str,
}

impl QuotaError {
    #[must_use]
    pub const fn new(kind: QuotaErrorKind, message: &'static str) -> Self {
        Self { kind, message }
    }

    #[must_use]
    pub const fn kind(self) -> QuotaErrorKind {
        self.kind
    }

    #[must_use]
    pub const fn retryable(self) -> bool {
        matches!(
            self.kind,
            QuotaErrorKind::RateLimited | QuotaErrorKind::Server | QuotaErrorKind::Network
        )
    }

    /// A short fixed message safe for the wire. It never contains a key or
    /// an upstream body.
    #[must_use]
    pub const fn message(self) -> &'static str {
        self.message
    }
}

/// A strict RFC3339-shaped timestamp check (the DSH `Date.parse` contract,
/// without adding a date dependency). Accepts a date, `T`, seconds, optional
/// fractional seconds, and `Z` or a numeric offset.
#[must_use]
pub fn is_parseable_timestamp(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() < 20 {
        return false;
    }
    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes[10] != b'T'
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return false;
    }
    let digits = |start: usize, len: usize| -> Option<u32> {
        bytes
            .get(start..start + len)?
            .iter()
            .try_fold(0_u32, |acc, byte| {
                byte.is_ascii_digit()
                    .then_some(acc * 10 + u32::from(byte - b'0'))
            })
    };
    let (Some(year), Some(month), Some(day), Some(hour), Some(minute), Some(second)) = (
        digits(0, 4),
        digits(5, 2),
        digits(8, 2),
        digits(11, 2),
        digits(14, 2),
        digits(17, 2),
    ) else {
        return false;
    };
    if year == 0 || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return false;
    }
    if hour > 23 || minute > 59 || second > 60 {
        return false;
    }
    let mut index = 19;
    if bytes.get(index) == Some(&b'.') {
        index += 1;
        let start = index;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
        if index == start {
            return false;
        }
    }
    match bytes.get(index) {
        Some(&b'Z') => index + 1 == bytes.len(),
        Some(&b'+' | &b'-') => {
            let offset = &bytes[index + 1..];
            offset.len() == 5
                && offset[2] == b':'
                && offset[..2].iter().all(u8::is_ascii_digit)
                && offset[3..].iter().all(u8::is_ascii_digit)
        }
        None => true,
        _ => false,
    }
}

/// Format epoch milliseconds as an RFC3339 UTC timestamp.
#[must_use]
pub fn iso8601_utc(epoch_ms: u64) -> String {
    let total_seconds = epoch_ms / 1000;
    let days = (total_seconds / 86_400) as i64;
    let seconds_of_day = total_seconds % 86_400;
    let (year, month, day) = civil_from_days(days);
    let hour = seconds_of_day / 3_600;
    let minute = (seconds_of_day % 3_600) / 60;
    let second = seconds_of_day % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = if month_prime < 10 {
        month_prime + 3
    } else {
        month_prime - 9
    };
    if month <= 2 {
        year += 1;
    }
    (year, month as u32, day as u32)
}

/// Current time as the wire `fetchedAt` value.
#[must_use]
pub fn now_iso8601() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64);
    iso8601_utc(now)
}
