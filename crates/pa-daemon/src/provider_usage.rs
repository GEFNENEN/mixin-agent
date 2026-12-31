//! Provider usage (`get_provider_usage`) shared cache and wire result shaping.
//!
//! One connection-scoped, daemon-global read serves the provider usage
//! panels. The provider adapters (`opencode_go`, `codex_usage`) own credential
//! handling, the upstream request, and the failure mapping; this module owns
//! the 30s success cache, failure backoff, single-flight coalescing, and the
//! shared `ProviderUsageState` quota wire shape.

use std::collections::HashMap;
use std::future::Future;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use pa_core::provider_quota::{iso8601_utc, QuotaError, QuotaSnapshot};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::opencode_go;
use crate::protocol::{response_failure, DaemonResponse};

pub(crate) const CACHE_TTL_MS: u64 = 30_000;
const PROVIDER_USAGE_ERROR_BACKOFF_MS: u64 = 30_000;

#[derive(Clone)]
struct ProviderCachedQuota {
    snapshot: QuotaSnapshot,
    fetched_at_ms: u64,
    completed_at: Instant,
}

/// The wire `quota.status` a failed read reports when no snapshot is shown.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuotaFailureStatus {
    Unavailable,
    RateLimited,
    ReauthRequired,
}

impl QuotaFailureStatus {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            QuotaFailureStatus::Unavailable => "unavailable",
            QuotaFailureStatus::RateLimited => "rate-limited",
            QuotaFailureStatus::ReauthRequired => "reauth-required",
        }
    }
}

/// How one provider failure maps onto the wire status.
#[derive(Clone, Copy)]
pub(crate) struct QuotaFetchError {
    pub(crate) status: QuotaFailureStatus,
    pub(crate) message: &'static str,
    /// Preserve the last successful snapshot as stale data instead of
    /// reporting the failure status alone (the `OpenCode Go` contract).
    pub(crate) preserve_previous: bool,
}

impl QuotaFetchError {
    pub(crate) fn from_opencode_go(error: QuotaError) -> Self {
        Self {
            status: QuotaFailureStatus::Unavailable,
            message: error.message(),
            preserve_previous: true,
        }
    }
}

#[derive(Clone, Copy)]
struct CachedQuotaFailure {
    failure: QuotaFetchError,
    failed_at: Instant,
}

#[derive(Default)]
pub(crate) struct ProviderUsageCache {
    successes: tokio::sync::Mutex<HashMap<String, ProviderCachedQuota>>,
    failures: tokio::sync::Mutex<HashMap<String, CachedQuotaFailure>>,
    flights: tokio::sync::Mutex<HashMap<String, std::sync::Arc<tokio::sync::Mutex<()>>>>,
}

#[derive(Clone)]
pub(crate) struct QuotaResult {
    pub(crate) snapshot: Option<QuotaSnapshot>,
    pub(crate) fetched_at_ms: Option<u64>,
    pub(crate) stale: bool,
    pub(crate) error: Option<String>,
    failure_status: Option<QuotaFailureStatus>,
}

impl QuotaResult {
    pub(crate) fn success(snapshot: QuotaSnapshot, fetched_at_ms: u64) -> Self {
        Self {
            snapshot: Some(snapshot),
            fetched_at_ms: Some(fetched_at_ms),
            stale: false,
            error: None,
            failure_status: None,
        }
    }

    pub(crate) fn failure(status: QuotaFailureStatus, message: &'static str) -> Self {
        Self {
            snapshot: None,
            fetched_at_ms: None,
            stale: false,
            error: Some(message.to_string()),
            failure_status: Some(status),
        }
    }
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64)
}

pub(crate) fn provider_usage_cache_key(base: &str, key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(base.as_bytes());
    hasher.update([0]);
    hasher.update(key.as_bytes());
    format!("{:?}", hasher.finalize())
}

pub(crate) fn quota_result_after_failure(
    previous: Option<(QuotaSnapshot, u64)>,
    failure: QuotaFetchError,
) -> QuotaResult {
    if failure.preserve_previous {
        if let Some((snapshot, fetched_at_ms)) = previous {
            return QuotaResult {
                snapshot: Some(snapshot),
                fetched_at_ms: Some(fetched_at_ms),
                stale: true,
                error: Some(failure.message.to_string()),
                failure_status: None,
            };
        }
    }
    QuotaResult::failure(failure.status, failure.message)
}

async fn provider_usage_cached_result(
    cache: &ProviderUsageCache,
    cache_key: &str,
    refresh: bool,
    request_started: Instant,
) -> Option<QuotaResult> {
    let active_failure = {
        let failures = cache.failures.lock().await;
        failures
            .get(cache_key)
            .filter(|failure| {
                failure.failed_at.elapsed() < Duration::from_millis(PROVIDER_USAGE_ERROR_BACKOFF_MS)
            })
            .copied()
    };
    // Explicit refresh bypasses successful snapshots, not an active error backoff.
    if let Some(failure) = active_failure {
        let previous = cache
            .successes
            .lock()
            .await
            .get(cache_key)
            .map(|previous| (previous.snapshot.clone(), previous.fetched_at_ms));
        return Some(quota_result_after_failure(previous, failure.failure));
    }

    let cached = cache.successes.lock().await.get(cache_key).cloned()?;
    let now = now_ms();
    let reusable = if refresh {
        cached.completed_at >= request_started
    } else {
        now.saturating_sub(cached.fetched_at_ms) < CACHE_TTL_MS
    };
    reusable.then_some(QuotaResult {
        snapshot: Some(cached.snapshot),
        fetched_at_ms: Some(cached.fetched_at_ms),
        stale: false,
        error: None,
        failure_status: None,
    })
}

pub(crate) async fn cached_provider_quota<F, Fut>(
    cache: &ProviderUsageCache,
    base: &str,
    key: &str,
    refresh: bool,
    fetch: F,
) -> QuotaResult
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<QuotaSnapshot, QuotaFetchError>>,
{
    let cache_key = provider_usage_cache_key(base, key);
    let request_started = Instant::now();
    if let Some(cached) =
        provider_usage_cached_result(cache, &cache_key, refresh, request_started).await
    {
        return cached;
    }

    let flight = {
        let mut flights = cache.flights.lock().await;
        flights
            .entry(cache_key.clone())
            .or_insert_with(|| std::sync::Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    };
    let _flight = flight.lock().await;
    if let Some(cached) =
        provider_usage_cached_result(cache, &cache_key, refresh, request_started).await
    {
        return cached;
    }

    match fetch().await {
        Ok(snapshot) => {
            let fetched_at_ms = now_ms();
            let completed_at = Instant::now();
            cache.successes.lock().await.insert(
                cache_key.clone(),
                ProviderCachedQuota {
                    snapshot: snapshot.clone(),
                    fetched_at_ms,
                    completed_at,
                },
            );
            cache.failures.lock().await.remove(&cache_key);
            QuotaResult {
                snapshot: Some(snapshot),
                fetched_at_ms: Some(fetched_at_ms),
                stale: false,
                error: None,
                failure_status: None,
            }
        }
        Err(failure) => {
            let previous = cache
                .successes
                .lock()
                .await
                .get(&cache_key)
                .map(|previous| (previous.snapshot.clone(), previous.fetched_at_ms));
            cache.failures.lock().await.insert(
                cache_key,
                CachedQuotaFailure {
                    failure,
                    failed_at: Instant::now(),
                },
            );
            quota_result_after_failure(previous, failure)
        }
    }
}

pub(crate) fn no_credential_quota_data() -> Value {
    json!({
        "accountId": Value::Null,
        "status": "no-credential",
        "rolling": Value::Null,
        "weekly": Value::Null,
        "monthly": Value::Null,
        "fetchedAt": Value::Null,
        "stale": false,
        "error": Value::Null,
    })
}

pub(crate) fn quota_result_data(account_id: Option<&str>, result: QuotaResult) -> Value {
    let Some(snapshot) = result.snapshot else {
        return json!({
            "accountId": account_id,
            "status": result
                .failure_status
                .unwrap_or(QuotaFailureStatus::Unavailable)
                .as_str(),
            "rolling": Value::Null,
            "weekly": Value::Null,
            "monthly": Value::Null,
            "fetchedAt": Value::Null,
            "stale": false,
            "error": result.error,
        });
    };
    let status = if snapshot.is_rate_limited() {
        "rate-limited"
    } else {
        "ok"
    };
    json!({
        "accountId": account_id,
        "status": status,
        "rolling": snapshot.windows.rolling,
        "weekly": snapshot.windows.weekly,
        "monthly": snapshot.windows.monthly,
        "fetchedAt": result.fetched_at_ms.map(iso8601_utc),
        "stale": result.stale,
        "error": result.error,
    })
}

/// Dispatch the control-plane `get_provider_usage` command by provider id.
pub(crate) async fn handle_get_provider_usage(
    agent_dir: &Path,
    cache: &ProviderUsageCache,
    command_id: &str,
    command_type: &str,
    provider: &str,
    refresh: bool,
) -> DaemonResponse {
    match provider {
        opencode_go::PROVIDER => {
            opencode_go::handle_get_provider_usage(
                agent_dir,
                cache,
                command_id,
                command_type,
                refresh,
            )
            .await
        }
        crate::codex_usage::PROVIDER => {
            crate::codex_usage::handle_get_provider_usage(
                agent_dir,
                cache,
                command_id,
                command_type,
                refresh,
            )
            .await
        }
        _ => response_failure(
            Some(command_id),
            command_type,
            "Provider usage is not available",
            None,
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unknown_provider_fails_without_touching_the_network() {
        let dir = tempfile::tempdir().unwrap();
        let response = handle_get_provider_usage(
            dir.path(),
            &ProviderUsageCache::default(),
            "c1",
            "get_provider_usage",
            "unknown-provider",
            /*refresh*/ false,
        )
        .await;
        assert!(!response.success);
        assert_eq!(
            response.error.as_deref(),
            Some("Provider usage is not available")
        );
    }

    #[tokio::test]
    async fn codex_provider_dispatches_to_its_adapter() {
        let dir = tempfile::tempdir().unwrap();
        let response = handle_get_provider_usage(
            dir.path(),
            &ProviderUsageCache::default(),
            "c1",
            "get_provider_usage",
            "openai-codex",
            /*refresh*/ false,
        )
        .await;
        assert!(response.success, "{response:?}");
        let data = response.data.expect("response data");
        assert_eq!(data["provider"], "openai-codex");
        assert_eq!(data["credentialSource"], "none");
        assert_eq!(data["quota"]["status"], "no-credential");
    }
}
