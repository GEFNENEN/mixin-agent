//! `OpenAI Codex` subscription quota client (`GET /backend-api/wham/usage`).
//!
//! The endpoint is undocumented and was validated by the recorded UAT probe
//! (desktop issue #112): a plain HTTPS GET with the stored `openai-codex`
//! OAuth access token and its `chatgpt-account-id`. Like the `OpenCode Go`
//! client, the credential never leaves the daemon and parsing is strict:
//! missing, malformed, or out-of-range data is an error, never a fabricated
//! zero.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::provider_quota::{
    iso8601_utc, QuotaError, QuotaErrorKind, QuotaSnapshot, UsageStatus, UsageWindow, UsageWindows,
};

/// The Codex Subscription provider id (a wire identifier).
pub const PROVIDER: &str = "openai-codex";
/// The first-party usage base; the endpoint path is appended to it.
pub const DEFAULT_USAGE_BASE: &str = "https://chatgpt.com/backend-api";
/// The fixed message for every reauthentication state (expired, rejected, or
/// malformed stored credential). It never carries token material.
pub const REAUTH_MESSAGE: &str = "OpenAI Codex sign-in is required";
const USAGE_PATH: &str = "wham/usage";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_BODY_BYTES: usize = 1024 * 1024;
const USER_AGENT: &str = "codex-cli";
const ACCOUNT_HEADER: &str = "chatgpt-account-id";
const ROLLING_WINDOW_SECONDS: u64 = 18_000;
const WEEKLY_WINDOW_SECONDS: u64 = 604_800;
const MONTHLY_WINDOW_SECONDS: u64 = 2_592_000;

#[derive(Clone, Copy)]
enum WindowSlot {
    Rolling,
    Weekly,
    Monthly,
}

fn error(kind: QuotaErrorKind) -> QuotaError {
    let message = match kind {
        QuotaErrorKind::Unauthorized | QuotaErrorKind::Forbidden => REAUTH_MESSAGE,
        QuotaErrorKind::RateLimited => "OpenAI Codex usage request was rate limited",
        QuotaErrorKind::Server => "OpenAI Codex usage service is unavailable",
        QuotaErrorKind::Network => "OpenAI Codex usage request failed",
        QuotaErrorKind::Redirect => "OpenAI Codex usage redirected to another host",
        QuotaErrorKind::TooLarge => "OpenAI Codex usage response was too large",
        QuotaErrorKind::Parse => "OpenAI Codex usage response was invalid",
        QuotaErrorKind::Other => "OpenAI Codex usage request was rejected",
    };
    QuotaError::new(kind, message)
}

/// Fetch and strictly parse one `/wham/usage` response.
///
/// # Errors
///
/// Returns a fixed [`QuotaError`] for HTTP, transport, size, or shape failures.
pub async fn fetch_usage(
    base: &str,
    access_token: &str,
    account_id: &str,
) -> Result<QuotaSnapshot, QuotaError> {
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
        .bearer_auth(access_token)
        .header(ACCOUNT_HEADER, account_id)
        .header(reqwest::header::USER_AGENT, USER_AGENT)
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
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64);
    parse_usage_json(&body, now_ms)
}

/// Strictly parse one `/wham/usage` body.
///
/// The two upstream windows are classified by `limit_window_seconds` into the
/// fixed wire slots (`18000` = rolling, `604800` = weekly, `2592000` =
/// monthly). A window with an unknown duration is ignored rather than placed
/// in the wrong slot; an allowed account with no recognized window is a parse
/// error, never a fabricated zero. Two windows claiming the same slot are
/// ambiguous and also a parse error.
///
/// # Errors
///
/// Returns [`QuotaErrorKind::Parse`] for malformed JSON, a missing or
/// extra-typed `rate_limit` field, an out-of-range percentage, a window with
/// no usable reset time, or an allowed account with no recognized window.
pub fn parse_usage_json(body: &[u8], now_ms: u64) -> Result<QuotaSnapshot, QuotaError> {
    let root: serde_json::Value =
        serde_json::from_slice(body).map_err(|_| error(QuotaErrorKind::Parse))?;
    let rate_limit = root
        .get("rate_limit")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| error(QuotaErrorKind::Parse))?;
    let allowed = rate_limit
        .get("allowed")
        .and_then(serde_json::Value::as_bool)
        .ok_or_else(|| error(QuotaErrorKind::Parse))?;
    let limit_reached = rate_limit
        .get("limit_reached")
        .and_then(serde_json::Value::as_bool)
        .ok_or_else(|| error(QuotaErrorKind::Parse))?;
    let rate_limited = !allowed || limit_reached;
    let mut rolling = None;
    let mut weekly = None;
    let mut monthly = None;
    for field in ["primary_window", "secondary_window"] {
        let Some(value) = rate_limit.get(field) else {
            continue;
        };
        if value.is_null() {
            continue;
        }
        let object = value
            .as_object()
            .ok_or_else(|| error(QuotaErrorKind::Parse))?;
        let Some((slot, window)) = parse_window(object, now_ms, rate_limited)? else {
            continue;
        };
        let target = match slot {
            WindowSlot::Rolling => &mut rolling,
            WindowSlot::Weekly => &mut weekly,
            WindowSlot::Monthly => &mut monthly,
        };
        if target.replace(window).is_some() {
            return Err(error(QuotaErrorKind::Parse));
        }
    }
    let windows = UsageWindows {
        rolling,
        weekly,
        monthly,
    };
    let has_window =
        windows.rolling.is_some() || windows.weekly.is_some() || windows.monthly.is_some();
    if !rate_limited && !has_window {
        return Err(error(QuotaErrorKind::Parse));
    }
    Ok(QuotaSnapshot {
        windows,
        rate_limited,
    })
}

fn parse_window(
    object: &serde_json::Map<String, serde_json::Value>,
    now_ms: u64,
    rate_limited: bool,
) -> Result<Option<(WindowSlot, UsageWindow)>, QuotaError> {
    let seconds = object
        .get("limit_window_seconds")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| error(QuotaErrorKind::Parse))?;
    let slot = match seconds {
        ROLLING_WINDOW_SECONDS => WindowSlot::Rolling,
        WEEKLY_WINDOW_SECONDS => WindowSlot::Weekly,
        MONTHLY_WINDOW_SECONDS => WindowSlot::Monthly,
        // Unknown window lengths have no fixed slot; ignoring them avoids
        // mislabeling a window as a different period.
        _ => return Ok(None),
    };
    let percent = object
        .get("used_percent")
        .and_then(serde_json::Value::as_f64)
        .ok_or_else(|| error(QuotaErrorKind::Parse))?;
    if !percent.is_finite() || !(0.0..=100.0).contains(&percent) {
        return Err(error(QuotaErrorKind::Parse));
    }
    let resets_at_ms = match object.get("reset_at") {
        Some(value) if !value.is_null() => {
            let reset_at = value.as_u64().ok_or_else(|| error(QuotaErrorKind::Parse))?;
            reset_at
                .checked_mul(1000)
                .ok_or_else(|| error(QuotaErrorKind::Parse))?
        }
        _ => {
            let reset_after = object
                .get("reset_after_seconds")
                .and_then(serde_json::Value::as_u64)
                .ok_or_else(|| error(QuotaErrorKind::Parse))?;
            now_ms.saturating_add(
                reset_after
                    .checked_mul(1000)
                    .ok_or_else(|| error(QuotaErrorKind::Parse))?,
            )
        }
    };
    let status = if rate_limited {
        UsageStatus::RateLimited
    } else {
        UsageStatus::Ok
    };
    Ok(Some((
        slot,
        UsageWindow {
            status,
            percent,
            resets_at: iso8601_utc(resets_at_ms),
        },
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn uat_fixture() -> Vec<u8> {
        json!({
            "user_id": "redacted-user",
            "account_id": "redacted-account",
            "email": "redacted@example.invalid",
            "plan_type": "prolite",
            "rate_limit": {
                "allowed": true,
                "limit_reached": false,
                "primary_window": {
                    "used_percent": 1,
                    "limit_window_seconds": 604_800,
                    "reset_after_seconds": 602_555,
                    "reset_at": 1_799_312_810_u64
                },
                "secondary_window": null
            },
            "code_review_rate_limit": null,
            "additional_rate_limits": null,
            "model_usage": {"gpt-6-astra": {"available": true, "available_at": null, "credits_would_enable": false}},
            "credits": {
                "has_credits": false,
                "unlimited": false,
                "overage_limit_reached": false,
                "balance": "0",
                "approx_local_messages": [0, 0],
                "approx_cloud_messages": [0, 0]
            },
            "spend_control": {"reached": false, "individual_limit": null},
            "rate_limit_reached_type": null,
            "promo": null,
            "rate_limit_reset_credits": {"available_count": 0, "applicable_available_count": 0}
        })
        .to_string()
        .into_bytes()
    }

    fn body_with_windows(rate_limit: &Value) -> Vec<u8> {
        json!({ "plan_type": "prolite", "rate_limit": rate_limit })
            .to_string()
            .into_bytes()
    }

    #[test]
    fn uat_sample_maps_only_the_weekly_window() {
        let snapshot = parse_usage_json(&uat_fixture(), 1_799_000_000_000).unwrap();
        assert!(!snapshot.rate_limited);
        assert!(!snapshot.is_rate_limited());
        assert!(snapshot.windows.rolling.is_none());
        assert!(snapshot.windows.monthly.is_none());
        let weekly = snapshot.windows.weekly.expect("weekly window");
        assert_eq!(weekly.status, UsageStatus::Ok);
        assert_eq!(weekly.percent, 1.0);
        assert_eq!(weekly.resets_at, "2027-01-07T09:06:50Z");
    }

    #[test]
    fn secondary_five_hour_window_maps_to_rolling() {
        let body = body_with_windows(&json!({
            "allowed": true,
            "limit_reached": false,
            "primary_window": {
                "used_percent": 40,
                "limit_window_seconds": 604_800,
                "reset_after_seconds": 100,
                "reset_at": 1_799_312_810_u64
            },
            "secondary_window": {
                "used_percent": 12.5,
                "limit_window_seconds": 18_000,
                "reset_after_seconds": 200,
                "reset_at": 1_799_251_200_u64
            }
        }));
        let snapshot = parse_usage_json(&body, 0).unwrap();
        let rolling = snapshot.windows.rolling.expect("rolling window");
        assert_eq!(rolling.percent, 12.5);
        assert_eq!(rolling.resets_at, "2027-01-06T16:00:00Z");
        let weekly = snapshot.windows.weekly.expect("weekly window");
        assert_eq!(weekly.percent, 40.0);
        assert!(snapshot.windows.monthly.is_none());
    }

    #[test]
    fn monthly_window_maps_to_monthly() {
        let body = body_with_windows(&json!({
            "allowed": true,
            "limit_reached": false,
            "primary_window": {
                "used_percent": 55,
                "limit_window_seconds": 2_592_000,
                "reset_at": 1_799_312_810_u64
            },
            "secondary_window": null
        }));
        let snapshot = parse_usage_json(&body, 0).unwrap();
        assert!(snapshot.windows.rolling.is_none());
        assert!(snapshot.windows.weekly.is_none());
        assert_eq!(snapshot.windows.monthly.expect("monthly").percent, 55.0);
    }

    #[test]
    fn limit_reached_or_not_allowed_marks_rate_limited() {
        let limit_reached = parse_usage_json(
            &body_with_windows(&json!({
                "allowed": true,
                "limit_reached": true,
                "primary_window": {
                    "used_percent": 100,
                    "limit_window_seconds": 604_800,
                    "reset_at": 1_799_312_810_u64
                },
                "secondary_window": null
            })),
            0,
        )
        .unwrap();
        assert!(limit_reached.rate_limited);
        assert!(limit_reached.is_rate_limited());
        let weekly = limit_reached.windows.weekly.expect("weekly");
        assert_eq!(weekly.status, UsageStatus::RateLimited);
        assert_eq!(weekly.percent, 100.0);

        let not_allowed = parse_usage_json(
            &body_with_windows(&json!({
                "allowed": false,
                "limit_reached": false,
                "primary_window": null,
                "secondary_window": null
            })),
            0,
        )
        .unwrap();
        assert!(not_allowed.rate_limited);
        assert!(not_allowed.is_rate_limited());
        assert!(not_allowed.windows.weekly.is_none());
    }

    #[test]
    fn reset_at_falls_back_to_reset_after_seconds() {
        let now_ms = 1_799_000_000_000_u64;
        let body = body_with_windows(&json!({
            "allowed": true,
            "limit_reached": false,
            "primary_window": {
                "used_percent": 3,
                "limit_window_seconds": 604_800,
                "reset_after_seconds": 60
            },
            "secondary_window": null
        }));
        let snapshot = parse_usage_json(&body, now_ms).unwrap();
        assert_eq!(
            snapshot.windows.weekly.expect("weekly").resets_at,
            iso8601_utc(now_ms + 60_000)
        );
    }

    #[test]
    fn unknown_window_lengths_are_ignored_not_misplaced() {
        let with_unknown = parse_usage_json(
            &body_with_windows(&json!({
                "allowed": true,
                "limit_reached": false,
                "primary_window": {
                    "used_percent": 9,
                    "limit_window_seconds": 604_800,
                    "reset_at": 1_799_312_810_u64
                },
                "secondary_window": {
                    "used_percent": 77,
                    "limit_window_seconds": 3_600,
                    "reset_at": 1_799_312_810_u64
                }
            })),
            0,
        )
        .unwrap();
        assert!(with_unknown.windows.rolling.is_none());
        assert!(with_unknown.windows.monthly.is_none());
        assert_eq!(with_unknown.windows.weekly.expect("weekly").percent, 9.0);

        let only_unknown = parse_usage_json(
            &body_with_windows(&json!({
                "allowed": true,
                "limit_reached": false,
                "primary_window": {
                    "used_percent": 9,
                    "limit_window_seconds": 3_600,
                    "reset_at": 1_799_312_810_u64
                },
                "secondary_window": null
            })),
            0,
        );
        assert!(only_unknown.is_err());
    }

    #[test]
    fn rejects_malformed_and_ambiguous_payloads() {
        assert!(parse_usage_json(b"not json", 0).is_err());
        assert!(parse_usage_json(b"{}", 0).is_err());
        assert!(parse_usage_json(
            &body_with_windows(&json!({"allowed": true, "limit_reached": false})),
            0
        )
        .is_err());
        assert!(parse_usage_json(
            &body_with_windows(&json!({
                "allowed": "yes",
                "limit_reached": false,
                "primary_window": null,
                "secondary_window": null
            })),
            0
        )
        .is_err());
        assert!(parse_usage_json(
            &body_with_windows(&json!({
                "allowed": true,
                "limit_reached": false,
                "primary_window": {
                    "used_percent": 100.5,
                    "limit_window_seconds": 604_800,
                    "reset_at": 1_799_312_810_u64
                },
                "secondary_window": null
            })),
            0
        )
        .is_err());
        assert!(parse_usage_json(
            &body_with_windows(&json!({
                "allowed": true,
                "limit_reached": false,
                "primary_window": {
                    "used_percent": 5,
                    "limit_window_seconds": 604_800
                },
                "secondary_window": null
            })),
            0
        )
        .is_err());
        assert!(parse_usage_json(
            &body_with_windows(&json!({
                "allowed": true,
                "limit_reached": false,
                "primary_window": {
                    "used_percent": 5,
                    "limit_window_seconds": 604_800,
                    "reset_at": 1_799_312_810_u64
                },
                "secondary_window": {
                    "used_percent": 6,
                    "limit_window_seconds": 604_800,
                    "reset_at": 1_799_312_810_u64
                }
            })),
            0
        )
        .is_err());
    }

    async fn serve_once(response: String, expected_request: &'static str) -> String {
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
            assert!(request.starts_with(expected_request), "{request}");
            assert!(
                request.contains("chatgpt-account-id: acct-test"),
                "{request}"
            );
            assert!(request.contains("user-agent: codex-cli"), "{request}");
            assert!(request.contains("accept: application/json"), "{request}");
            assert!(
                request.contains("authorization: bearer tok-test"),
                "{request}"
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
        });
        format!("http://{address}/backend-api")
    }

    #[tokio::test]
    async fn fetch_sends_codex_headers_to_wham_usage_and_parses() {
        let body = String::from_utf8(uat_fixture()).unwrap();
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        let base = serve_once(response, "get /backend-api/wham/usage ").await;
        let snapshot = fetch_usage(&base, "tok-test", "acct-test").await.unwrap();
        assert_eq!(
            snapshot.windows.weekly.expect("weekly").resets_at,
            "2027-01-07T09:06:50Z"
        );
    }

    #[tokio::test]
    async fn fetch_maps_http_failures_to_safe_kinds() {
        for (status_line, kind) in [
            ("HTTP/1.1 401 Unauthorized", QuotaErrorKind::Unauthorized),
            ("HTTP/1.1 403 Forbidden", QuotaErrorKind::Forbidden),
            (
                "HTTP/1.1 429 Too Many Requests",
                QuotaErrorKind::RateLimited,
            ),
            ("HTTP/1.1 503 Service Unavailable", QuotaErrorKind::Server),
        ] {
            let response =
                format!("{status_line}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
            let base = serve_once(response, "get /backend-api/wham/usage ").await;
            let error = fetch_usage(&base, "tok-test", "acct-test")
                .await
                .unwrap_err();
            assert_eq!(error.kind(), kind, "{status_line}");
            assert!(!error.message().contains("tok-test"));
            assert!(!error.message().contains("acct-test"));
        }
    }

    #[tokio::test]
    async fn fetch_does_not_follow_redirects() {
        let response = "HTTP/1.1 302 Found\r\nlocation: https://evil.example/backend-api/wham/usage\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
        let base = serve_once(response.to_string(), "get /backend-api/wham/usage ").await;
        let error = fetch_usage(&base, "tok-test", "acct-test")
            .await
            .unwrap_err();
        assert_eq!(error.kind(), QuotaErrorKind::Redirect);
    }

    #[tokio::test]
    async fn fetch_rejects_oversized_and_non_json_bodies() {
        let oversized = "HTTP/1.1 200 OK\r\ncontent-length: 2097152\r\nconnection: close\r\n\r\n";
        let base = serve_once(oversized.to_string(), "get /backend-api/wham/usage ").await;
        let error = fetch_usage(&base, "tok-test", "acct-test")
            .await
            .unwrap_err();
        assert_eq!(error.kind(), QuotaErrorKind::TooLarge);

        let non_json = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 8\r\nconnection: close\r\n\r\nnot json";
        let base = serve_once(non_json.to_string(), "get /backend-api/wham/usage ").await;
        let error = fetch_usage(&base, "tok-test", "acct-test")
            .await
            .unwrap_err();
        assert_eq!(error.kind(), QuotaErrorKind::Parse);
    }

    #[tokio::test(start_paused = true)]
    async fn fetch_times_out_after_the_request_deadline() {
        use tokio::io::AsyncReadExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buffer = [0_u8; 1024];
            let _ = stream.read(&mut buffer).await;
            std::future::pending::<()>().await;
        });
        let error = fetch_usage(
            &format!("http://{address}/backend-api"),
            "tok-test",
            "acct-test",
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), QuotaErrorKind::Network);
        assert!(!error.message().contains("tok-test"));
    }
}
