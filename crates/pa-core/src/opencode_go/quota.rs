//! `OpenCode Go` quota client.
//!
//! The key never leaves the daemon: the worker fetches `/usage` and returns
//! only percentages/status/reset timestamps. Parsing is deliberately strict —
//! a missing or malformed window is an error, never a fabricated zero.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;

/// The DSH-current usage base. The old `zen/go/v1` base also answered the same
/// payload during the 2026-12-05 probe; this constant can be overridden by
/// `PRIME_AGENT_OPENCODE_GO_USAGE_BASE_URL` for tests or future migrations.
pub const DEFAULT_USAGE_BASE: &str = "https://opencode.ai/inference/go/v1";
const USAGE_PATH: &str = "usage";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_BODY_BYTES: usize = 1024 * 1024;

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

/// The three fixed windows in one `/usage` payload.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageWindows {
    pub rolling: UsageWindow,
    pub weekly: UsageWindow,
    pub monthly: UsageWindow,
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

/// One fixed, safe quota failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuotaError {
    kind: QuotaErrorKind,
}

impl QuotaError {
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

    /// A short fixed message safe for the wire. It never contains the key or
    /// an upstream body.
    #[must_use]
    pub const fn message(self) -> &'static str {
        match self.kind {
            QuotaErrorKind::Unauthorized => "OpenCode Go quota rejected the API key",
            QuotaErrorKind::Forbidden => "OpenCode Go quota is not available for this key",
            QuotaErrorKind::RateLimited => "OpenCode Go quota request was rate limited",
            QuotaErrorKind::Server => "OpenCode Go quota service is unavailable",
            QuotaErrorKind::Network => "OpenCode Go quota request failed",
            QuotaErrorKind::Redirect => "OpenCode Go quota redirected to another host",
            QuotaErrorKind::TooLarge => "OpenCode Go quota response was too large",
            QuotaErrorKind::Parse => "OpenCode Go quota response was invalid",
            QuotaErrorKind::Other => "OpenCode Go quota request was rejected",
        }
    }
}

fn error(kind: QuotaErrorKind) -> QuotaError {
    QuotaError { kind }
}

/// The configured usage base, without a trailing slash.
#[must_use]
pub fn usage_base() -> String {
    let raw = std::env::var("PRIME_AGENT_OPENCODE_GO_USAGE_BASE_URL")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_USAGE_BASE.to_string());
    raw.trim().trim_end_matches('/').to_string()
}

/// Fetch and strictly parse `/usage`.
///
/// # Errors
///
/// Returns a fixed [`QuotaError`] for HTTP, transport, size, or shape failures.
pub async fn fetch_usage(base: &str, key: &str) -> Result<UsageWindows, QuotaError> {
    let base = base.trim().trim_end_matches('/');
    if !(base.starts_with("https://") || base.starts_with("http://")) {
        return Err(error(QuotaErrorKind::Other));
    }
    let url = format!("{base}/{USAGE_PATH}");
    let client = pa_ai::utils::tls::http_client_builder()
        .timeout(REQUEST_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| error(QuotaErrorKind::Network))?;
    let response = client
        .get(url)
        .bearer_auth(key)
        .header(reqwest::header::ACCEPT, "application/json")
        .send()
        .await
        .map_err(|_| error(QuotaErrorKind::Network))?;
    let status = response.status();
    if status.is_redirection() {
        return Err(error(QuotaErrorKind::Redirect));
    }
    if status == reqwest::StatusCode::UNAUTHORIZED {
        return Err(error(QuotaErrorKind::Unauthorized));
    }
    if status == reqwest::StatusCode::FORBIDDEN {
        return Err(error(QuotaErrorKind::Forbidden));
    }
    if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return Err(error(QuotaErrorKind::RateLimited));
    }
    if status == reqwest::StatusCode::REQUEST_TIMEOUT || status.is_server_error() {
        return Err(error(QuotaErrorKind::Server));
    }
    if !status.is_success() {
        return Err(error(QuotaErrorKind::Other));
    }
    if response
        .content_length()
        .is_some_and(|length| length > MAX_BODY_BYTES as u64)
    {
        return Err(error(QuotaErrorKind::TooLarge));
    }
    let body = response
        .bytes()
        .await
        .map_err(|_| error(QuotaErrorKind::Network))?;
    if body.len() > MAX_BODY_BYTES {
        return Err(error(QuotaErrorKind::TooLarge));
    }
    parse_usage_json(&body)
}

/// Strictly parse one `/usage` body. Public for the worker's loopback tests.
///
/// # Errors
///
/// Returns [`QuotaErrorKind::Parse`] for any missing, extra-typed, out-of-range,
/// or unparseable window field.
pub fn parse_usage_json(body: &[u8]) -> Result<UsageWindows, QuotaError> {
    let root: serde_json::Value =
        serde_json::from_slice(body).map_err(|_| error(QuotaErrorKind::Parse))?;
    let usage = root
        .get("usage")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| error(QuotaErrorKind::Parse))?;
    Ok(UsageWindows {
        rolling: parse_window(usage.get("rolling"))?,
        weekly: parse_window(usage.get("weekly"))?,
        monthly: parse_window(usage.get("monthly"))?,
    })
}

fn parse_window(value: Option<&serde_json::Value>) -> Result<UsageWindow, QuotaError> {
    let object = value
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| error(QuotaErrorKind::Parse))?;
    let status = match object.get("status").and_then(serde_json::Value::as_str) {
        Some("ok") => UsageStatus::Ok,
        Some("rate-limited") => UsageStatus::RateLimited,
        _ => return Err(error(QuotaErrorKind::Parse)),
    };
    let percent = object
        .get("percent")
        .and_then(serde_json::Value::as_f64)
        .ok_or_else(|| error(QuotaErrorKind::Parse))?;
    if !percent.is_finite() || !(0.0..=100.0).contains(&percent) {
        return Err(error(QuotaErrorKind::Parse));
    }
    let resets_at = object
        .get("resetsAt")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| error(QuotaErrorKind::Parse))?;
    if !is_parseable_timestamp(resets_at) {
        return Err(error(QuotaErrorKind::Parse));
    }
    Ok(UsageWindow {
        status,
        percent,
        resets_at: resets_at.to_string(),
    })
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

#[cfg(test)]
mod tests {
    use super::*;

    fn body(percent: f64) -> Vec<u8> {
        serde_json::json!({
            "usage": {
                "rolling": {"status": "ok", "percent": percent, "resetsAt": "2026-12-05T14:00:00Z"},
                "weekly": {"status": "ok", "percent": 30.1, "resetsAt": "2026-12-08T00:00:00Z"},
                "monthly": {"status": "rate-limited", "percent": 100, "resetsAt": "2027-01-01T00:00:00Z"}
            }
        })
        .to_string()
        .into_bytes()
    }

    #[test]
    fn parses_the_dsh_sample() {
        let usage = parse_usage_json(&body(12.4)).unwrap();
        assert_eq!(usage.rolling.percent, 12.4);
        assert_eq!(usage.weekly.percent, 30.1);
        assert_eq!(usage.monthly.status, UsageStatus::RateLimited);
        assert_eq!(usage.monthly.percent, 100.0);
    }

    #[test]
    fn rejects_out_of_range_missing_and_bad_time() {
        assert!(parse_usage_json(&body(100.1)).is_err());
        assert!(parse_usage_json(&body(-0.1)).is_err());
        assert!(parse_usage_json(br#"{"usage":{}}"#).is_err());
        assert!(parse_usage_json(
            br#"{"usage":{"rolling":{"status":"ok","percent":1,"resetsAt":"not-a-date"},"weekly":{"status":"ok","percent":1,"resetsAt":"2026-12-08T00:00:00Z"},"monthly":{"status":"ok","percent":1,"resetsAt":"2026-12-08T00:00:00Z"}}}"#
        )
        .is_err());
    }

    #[test]
    fn timestamp_check_accepts_offsets_and_fractions() {
        assert!(is_parseable_timestamp("2026-12-05T14:00:00Z"));
        assert!(is_parseable_timestamp("2026-12-05T14:00:00.123+08:00"));
        assert!(!is_parseable_timestamp("2026-13-05T14:00:00Z"));
        assert!(!is_parseable_timestamp("2026-12-05 14:00:00Z"));
    }

    #[test]
    fn iso_format_matches_known_utc() {
        assert_eq!(iso8601_utc(0), "1970-01-01T00:00:00Z");
        assert_eq!(iso8601_utc(1_764_940_800_000), "2025-12-05T13:20:00Z");
    }
    async fn serve_once(
        response: String,
        expected_path: &'static str,
        expected_authorization: &'static str,
    ) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0_u8; 1024];
            loop {
                let read = stream.read(&mut buffer).await.unwrap();
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..read]);
                if request.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            let request = String::from_utf8_lossy(&request).to_lowercase();
            assert!(
                request.starts_with(&format!("get {expected_path} ")),
                "{request}"
            );
            assert!(
                request.contains(&format!(
                    "authorization: {}",
                    expected_authorization.to_lowercase()
                )),
                "{request}"
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
        });
        format!("http://{address}")
    }

    #[tokio::test]
    async fn fetch_sends_bearer_to_usage_and_parses() {
        let body = serde_json::json!({
            "usage": {
                "rolling": {"status": "ok", "percent": 12.4, "resetsAt": "2026-12-05T14:00:00Z"},
                "weekly": {"status": "ok", "percent": 30.1, "resetsAt": "2026-12-08T00:00:00Z"},
                "monthly": {"status": "rate-limited", "percent": 100, "resetsAt": "2027-01-01T00:00:00Z"}
            }
        })
        .to_string();
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        let base = serve_once(response, "/usage", "bearer sk-test").await;
        let usage = fetch_usage(&base, "sk-test").await.unwrap();
        assert_eq!(usage.rolling.percent, 12.4);
    }

    #[tokio::test]
    async fn fetch_does_not_follow_redirects() {
        let response = "HTTP/1.1 302 Found\r\nlocation: https://evil.example/usage\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
        let base = serve_once(response.to_string(), "/usage", "bearer sk-test").await;
        let error = fetch_usage(&base, "sk-test").await.unwrap_err();
        assert_eq!(error.kind(), QuotaErrorKind::Redirect);
        assert!(!error.message().contains("sk-test"));
    }

    #[tokio::test]
    async fn fetch_marks_server_failures_retryable() {
        let response =
            "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
        let base = serve_once(response.to_string(), "/usage", "bearer sk-test").await;
        let error = fetch_usage(&base, "sk-test").await.unwrap_err();
        assert_eq!(error.kind(), QuotaErrorKind::Server);
        assert!(error.retryable());
    }
}
