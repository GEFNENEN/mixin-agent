//! OpenCode Go account and quota command handlers.

use std::collections::HashMap;
use std::future::Future;
use std::path::Path;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use pa_core::auth::{AuthCredential, AuthStorage};
use pa_core::opencode_go::accounts::OpenCodeGoAccountStore;
use pa_core::opencode_go::quota::{
    fetch_usage, iso8601_utc, usage_base, QuotaError, UsageStatus, UsageWindows,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::protocol::{response_failure, response_success, DaemonResponse};
use crate::worker::Worker;

const PROVIDER: &str = "opencode-go";
const CACHE_TTL_MS: u64 = 30_000;
const PROVIDER_USAGE_ERROR_BACKOFF_MS: u64 = 30_000;
/// The quota panel reads every catalog account once on open. Cap the fan-out
/// so a batch cannot trade one slow upstream for an unbounded wall clock.
const ALL_QUOTA_CONCURRENCY: usize = 8;

#[derive(Clone)]
struct CachedQuota {
    windows: UsageWindows,
    fetched_at_ms: u64,
}

struct QuotaResult {
    windows: Option<UsageWindows>,
    fetched_at_ms: Option<u64>,
    stale: bool,
    error: Option<String>,
}

#[derive(Clone)]
struct ProviderCachedQuota {
    windows: UsageWindows,
    fetched_at_ms: u64,
    completed_at: Instant,
}

#[derive(Clone)]
struct CachedQuotaFailure {
    message: &'static str,
    failed_at: Instant,
}

#[derive(Default)]
pub(crate) struct ProviderUsageCache {
    successes: tokio::sync::Mutex<HashMap<String, ProviderCachedQuota>>,
    failures: tokio::sync::Mutex<HashMap<String, CachedQuotaFailure>>,
    flights: tokio::sync::Mutex<HashMap<String, std::sync::Arc<tokio::sync::Mutex<()>>>>,
}

static QUOTA_CACHE: OnceLock<Mutex<HashMap<String, CachedQuota>>> = OnceLock::new();

fn cache() -> &'static Mutex<HashMap<String, CachedQuota>> {
    QUOTA_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_millis() as u64)
        .unwrap_or_default()
}

fn stored_api_key(auth: &AuthStorage) -> Option<String> {
    auth.get_all()
        .credential(PROVIDER)
        .and_then(|credential| match credential {
            AuthCredential::ApiKey { key, .. } if !key.is_empty() => Some(key),
            _ => None,
        })
}

fn credential_source(auth: &mut AuthStorage) -> &'static str {
    if stored_api_key(auth).is_some() {
        return "stored";
    }
    if auth.get_api_key(PROVIDER).is_some() {
        return "environment";
    }
    "none"
}

fn account_id_for_key(store: &OpenCodeGoAccountStore, key: Option<&str>) -> Option<String> {
    key.and_then(|key| store.find_key(key))
        .map(|account| account.id.clone())
}

fn account_rows(store: &OpenCodeGoAccountStore, active: Option<&str>) -> Vec<Value> {
    store
        .accounts()
        .iter()
        .map(|account| {
            json!({
                "id": account.id,
                "name": account.name,
                "active": active == Some(account.id.as_str()),
            })
        })
        .collect()
}

fn summary_data(store: &OpenCodeGoAccountStore, auth: &mut AuthStorage) -> Value {
    let stored_key = stored_api_key(auth);
    let active = account_id_for_key(store, stored_key.as_deref());
    let accounts = account_rows(store, active.as_deref());
    json!({
        "provider": PROVIDER,
        "credentialSource": credential_source(auth),
        "activeAccountId": active,
        "accounts": accounts,
    })
}

async fn cached_quota(key: &str, refresh: bool) -> QuotaResult {
    let base = usage_base();
    let cache_key = provider_usage_cache_key(&base, key);
    let now = now_ms();
    if !refresh {
        if let Ok(guard) = cache().lock() {
            if let Some(entry) = guard.get(&cache_key) {
                if now.saturating_sub(entry.fetched_at_ms) < CACHE_TTL_MS {
                    return QuotaResult {
                        windows: Some(entry.windows.clone()),
                        fetched_at_ms: Some(entry.fetched_at_ms),
                        stale: false,
                        error: None,
                    };
                }
            }
        }
    }
    match fetch_usage(&base, key).await {
        Ok(windows) => {
            if let Ok(mut guard) = cache().lock() {
                guard.insert(
                    cache_key,
                    CachedQuota {
                        windows: windows.clone(),
                        fetched_at_ms: now,
                    },
                );
            }
            QuotaResult {
                windows: Some(windows),
                fetched_at_ms: Some(now),
                stale: false,
                error: None,
            }
        }
        Err(error) => {
            let previous = cache()
                .lock()
                .ok()
                .and_then(|guard| guard.get(&cache_key).cloned())
                .map(|previous| (previous.windows, previous.fetched_at_ms));
            quota_result_after_failure(previous, error.message())
        }
    }
}

fn provider_usage_cache_key(base: &str, key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(base.as_bytes());
    hasher.update([0]);
    hasher.update(key.as_bytes());
    format!("{:?}", hasher.finalize())
}

fn quota_result_after_failure(
    previous: Option<(UsageWindows, u64)>,
    message: &'static str,
) -> QuotaResult {
    match previous {
        Some((windows, fetched_at_ms)) => QuotaResult {
            windows: Some(windows),
            fetched_at_ms: Some(fetched_at_ms),
            stale: true,
            error: Some(message.to_string()),
        },
        None => QuotaResult {
            windows: None,
            fetched_at_ms: None,
            stale: false,
            error: Some(message.to_string()),
        },
    }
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
            .cloned()
    };
    // Explicit refresh bypasses successful snapshots, not an active error backoff.
    if let Some(failure) = active_failure {
        let previous = cache
            .successes
            .lock()
            .await
            .get(cache_key)
            .map(|previous| (previous.windows.clone(), previous.fetched_at_ms));
        return Some(quota_result_after_failure(previous, failure.message));
    }

    let cached = cache.successes.lock().await.get(cache_key).cloned()?;
    let now = now_ms();
    let reusable = if refresh {
        cached.completed_at >= request_started
    } else {
        now.saturating_sub(cached.fetched_at_ms) < CACHE_TTL_MS
    };
    reusable.then(|| QuotaResult {
        windows: Some(cached.windows),
        fetched_at_ms: Some(cached.fetched_at_ms),
        stale: false,
        error: None,
    })
}

async fn cached_provider_quota<F, Fut>(
    cache: &ProviderUsageCache,
    base: &str,
    key: &str,
    refresh: bool,
    fetch: F,
) -> QuotaResult
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<UsageWindows, QuotaError>>,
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
        Ok(windows) => {
            let fetched_at_ms = now_ms();
            let completed_at = Instant::now();
            cache.successes.lock().await.insert(
                cache_key.clone(),
                ProviderCachedQuota {
                    windows: windows.clone(),
                    fetched_at_ms,
                    completed_at,
                },
            );
            cache.failures.lock().await.remove(&cache_key);
            QuotaResult {
                windows: Some(windows),
                fetched_at_ms: Some(fetched_at_ms),
                stale: false,
                error: None,
            }
        }
        Err(error) => {
            let previous = cache
                .successes
                .lock()
                .await
                .get(&cache_key)
                .map(|previous| (previous.windows.clone(), previous.fetched_at_ms));
            cache.failures.lock().await.insert(
                cache_key,
                CachedQuotaFailure {
                    message: error.message(),
                    failed_at: Instant::now(),
                },
            );
            quota_result_after_failure(previous, error.message())
        }
    }
}

fn no_credential_quota_data() -> Value {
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

fn quota_result_data(account_id: Option<&str>, result: QuotaResult) -> Value {
    let Some(windows) = result.windows else {
        return json!({
            "accountId": account_id,
            "status": "unavailable",
            "rolling": Value::Null,
            "weekly": Value::Null,
            "monthly": Value::Null,
            "fetchedAt": Value::Null,
            "stale": false,
            "error": result.error,
        });
    };
    let status = if [&windows.rolling, &windows.weekly, &windows.monthly]
        .iter()
        .any(|window| window.status == UsageStatus::RateLimited)
    {
        "rate-limited"
    } else {
        "ok"
    };
    json!({
        "accountId": account_id,
        "status": status,
        "rolling": windows.rolling,
        "weekly": windows.weekly,
        "monthly": windows.monthly,
        "fetchedAt": result.fetched_at_ms.map(iso8601_utc),
        "stale": result.stale,
        "error": result.error,
    })
}

async fn quota_data(account_id: Option<String>, key: Option<String>, refresh: bool) -> Value {
    let Some(key) = key else {
        return no_credential_quota_data();
    };
    let result = cached_quota(&key, refresh).await;
    quota_result_data(account_id.as_deref(), result)
}

async fn build_state(worker: &Worker, refresh: bool, include_all_quotas: bool) -> Value {
    let store = OpenCodeGoAccountStore::open(&worker.config.agent_dir);
    let mut auth = AuthStorage::create(&worker.config.agent_dir);
    auth.reload();
    let stored_key = stored_api_key(&auth);
    let session_override = worker.engine.request_api_key_override(PROVIDER);
    let session_account_id = account_id_for_key(&store, session_override.as_deref());
    let active_account_id = account_id_for_key(&store, stored_key.as_deref());
    let session_key_unlisted = session_override
        .as_deref()
        .is_some_and(|key| store.find_key(key).is_none());
    let effective_account_id = if session_override.is_some() {
        session_account_id.clone()
    } else {
        active_account_id.clone()
    };
    let effective_key = session_override
        .clone()
        .or_else(|| stored_key.clone())
        .or_else(|| auth.get_api_key(PROVIDER));
    let account_list = store.accounts().to_vec();
    let mut account_quotas: HashMap<String, Value> = HashMap::new();
    if include_all_quotas {
        let fetched =
            futures::stream::iter(account_list.iter().cloned().map(|account| async move {
                let id = account.id.clone();
                let quota = quota_data(Some(account.id), Some(account.key), refresh).await;
                (id, quota)
            }))
            .buffer_unordered(ALL_QUOTA_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        account_quotas.extend(fetched);
    }
    let quota = if include_all_quotas {
        match effective_account_id
            .as_deref()
            .and_then(|id| account_quotas.get(id))
        {
            Some(quota) => quota.clone(),
            None => quota_data(effective_account_id.clone(), effective_key, refresh).await,
        }
    } else {
        quota_data(effective_account_id.clone(), effective_key, refresh).await
    };
    let account_quotas = if include_all_quotas {
        account_list
            .iter()
            .filter_map(|account| account_quotas.get(&account.id).cloned())
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    let accounts = account_rows(&store, active_account_id.as_deref());
    let mut data = json!({
        "provider": PROVIDER,
        "credentialSource": credential_source(&mut auth),
        "activeAccountId": active_account_id,
        "sessionAccountId": session_account_id,
        "sessionKeyUnlisted": session_key_unlisted,
        "effectiveAccountId": effective_account_id,
        "accounts": accounts,
        "quota": quota,
    });
    if include_all_quotas {
        if let Some(object) = data.as_object_mut() {
            object.insert("accountQuotas".to_string(), json!(account_quotas));
        }
    }
    data
}

async fn build_provider_usage_state_with<F, Fut>(
    agent_dir: &Path,
    cache: &ProviderUsageCache,
    base: &str,
    refresh: bool,
    fetch: F,
) -> Value
where
    F: FnOnce(String, String) -> Fut + Send,
    Fut: Future<Output = Result<UsageWindows, QuotaError>> + Send,
{
    let store = OpenCodeGoAccountStore::open(agent_dir);
    let mut auth = AuthStorage::create(agent_dir);
    auth.reload();
    let stored_key = stored_api_key(&auth);
    let active_account_id = account_id_for_key(&store, stored_key.as_deref());
    // This read reports subscription usage, not generic environment API-key usage.
    let key = stored_key.clone();
    let credential_source = if key.is_some() { "stored" } else { "none" };
    let accounts = account_rows(&store, active_account_id.as_deref());
    let quota = if let Some(key) = key {
        let fetch_base = base.to_string();
        let fetch_key = key.clone();
        let result = cached_provider_quota(cache, base, &key, refresh, move || {
            fetch(fetch_base, fetch_key)
        })
        .await;
        quota_result_data(active_account_id.as_deref(), result)
    } else {
        no_credential_quota_data()
    };
    json!({
        "provider": PROVIDER,
        "credentialSource": credential_source,
        "activeAccountId": active_account_id.clone(),
        "sessionAccountId": Value::Null,
        "sessionKeyUnlisted": false,
        "effectiveAccountId": active_account_id,
        "accounts": accounts,
        "quota": quota,
    })
}

pub(crate) async fn handle_get_provider_usage(
    agent_dir: &Path,
    cache: &ProviderUsageCache,
    command_id: &str,
    command_type: &str,
    provider: &str,
    refresh: bool,
) -> DaemonResponse {
    if provider != PROVIDER {
        return response_failure(
            Some(command_id),
            command_type,
            "Provider usage is not available",
            None,
        );
    }
    let base = usage_base();
    let state =
        build_provider_usage_state_with(agent_dir, cache, &base, refresh, |base, key| async move {
            fetch_usage(&base, &key).await
        })
        .await;
    response_success(Some(command_id), command_type, Some(state))
}

/// Handle the session-plane `get_opencode_go_state` command.
pub(crate) async fn handle_get_state(
    worker: &Worker,
    command_type: &str,
    payload: &Value,
) -> DaemonResponse {
    if let Err(response) = worker.require_created(command_type) {
        return response;
    }
    let refresh = payload
        .get("refresh")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let include_all_quotas = payload
        .get("includeAllQuotas")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let data = build_state(worker, refresh, include_all_quotas).await;
    response_success(None, command_type, Some(data))
}

/// Handle the session-plane `switch_opencode_go_account` command.
pub(crate) async fn handle_switch(
    worker: &Worker,
    command_type: &str,
    payload: &Value,
) -> DaemonResponse {
    if let Err(response) = worker.require_created(command_type) {
        return response;
    }
    let account_id = match payload.get("accountId") {
        None | Some(Value::Null) => None,
        Some(Value::String(id)) if !id.trim().is_empty() => Some(id.trim().to_string()),
        Some(_) => {
            return response_failure(None, command_type, "Invalid OpenCode Go account id", None)
        }
    };
    let store = OpenCodeGoAccountStore::open(&worker.config.agent_dir);
    let key = match account_id.as_deref() {
        Some(id) => match store.get(id) {
            Some(account) => Some(account.key.clone()),
            None => {
                return response_failure(
                    None,
                    command_type,
                    &format!("Unknown OpenCode Go account: {id}"),
                    None,
                )
            }
        },
        None => None,
    };
    if !worker.engine.set_request_api_key_override(PROVIDER, key) {
        return response_failure(
            None,
            command_type,
            "This session cannot switch OpenCode Go accounts",
            None,
        );
    }
    let effective = if let Some(id) = account_id {
        Some(id)
    } else {
        let auth = AuthStorage::create(&worker.config.agent_dir);
        account_id_for_key(&store, stored_api_key(&auth).as_deref())
    };
    response_success(
        None,
        command_type,
        Some(json!({"effectiveAccountId": effective, "scope": "session"})),
    )
}

/// Handle the control-plane `set_opencode_go_account` command.
pub(crate) fn handle_set(
    agent_dir: &Path,
    command_id: &str,
    command_type: &str,
    action: &str,
    name: Option<&str>,
    key: Option<&str>,
    account_id: Option<&str>,
) -> DaemonResponse {
    let mut store = OpenCodeGoAccountStore::open(agent_dir);
    let mut auth = AuthStorage::create(agent_dir);
    auth.reload();
    let stored = stored_api_key(&auth);
    let result = match action {
        "add" => {
            let Some(key) = key else {
                return response_failure(
                    Some(command_id),
                    command_type,
                    "API key is required",
                    None,
                );
            };
            let Some(name) = name else {
                return response_failure(
                    Some(command_id),
                    command_type,
                    "Account name is required",
                    None,
                );
            };
            store.add(name, key).and_then(|account| {
                if stored.is_none() {
                    auth.set(
                        PROVIDER,
                        AuthCredential::ApiKey {
                            key: account.key.clone(),
                            prime_team: None,
                        },
                    );
                    if stored_api_key(&auth).as_deref() != Some(account.key.as_str()) {
                        let _ = store.remove(&account.id);
                        anyhow::bail!("Could not update auth.json");
                    }
                }
                Ok(())
            })
        }
        "importCurrent" => {
            let Some(key) = stored else {
                return response_failure(
                    Some(command_id),
                    command_type,
                    "No stored OpenCode Go API key to import",
                    None,
                );
            };
            store.import_current(name, &key).map(|_| ())
        }
        "rename" => {
            let Some(id) = account_id else {
                return response_failure(
                    Some(command_id),
                    command_type,
                    "Account id is required",
                    None,
                );
            };
            let Some(name) = name else {
                return response_failure(
                    Some(command_id),
                    command_type,
                    "Account name is required",
                    None,
                );
            };
            store.rename(id, name).map(|_| ())
        }
        "remove" => {
            let Some(id) = account_id else {
                return response_failure(
                    Some(command_id),
                    command_type,
                    "Account id is required",
                    None,
                );
            };
            store.remove(id).and_then(|removed| {
                if stored.as_deref() == Some(removed.key.as_str()) {
                    match store.accounts().first() {
                        Some(next) => {
                            auth.set(
                                PROVIDER,
                                AuthCredential::ApiKey {
                                    key: next.key.clone(),
                                    prime_team: None,
                                },
                            );
                            if stored_api_key(&auth).as_deref() != Some(next.key.as_str()) {
                                anyhow::bail!("Could not update auth.json");
                            }
                        }
                        None => {
                            auth.remove(PROVIDER);
                            if stored_api_key(&auth).is_some() {
                                anyhow::bail!("Could not clear the OpenCode Go credential");
                            }
                        }
                    }
                }
                Ok(())
            })
        }
        "setDefault" => {
            let Some(id) = account_id else {
                return response_failure(
                    Some(command_id),
                    command_type,
                    "Account id is required",
                    None,
                );
            };
            let Some(account) = store.get(id).cloned() else {
                return response_failure(
                    Some(command_id),
                    command_type,
                    &format!("Unknown OpenCode Go account: {id}"),
                    None,
                );
            };
            let key = account.key;
            auth.set(
                PROVIDER,
                AuthCredential::ApiKey {
                    key: key.clone(),
                    prime_team: None,
                },
            );
            if stored_api_key(&auth).as_deref() != Some(key.as_str()) {
                Err(anyhow::anyhow!("Could not update auth.json"))
            } else {
                Ok(())
            }
        }
        other => {
            return response_failure(
                Some(command_id),
                command_type,
                &format!("Unknown OpenCode Go account action: {other}"),
                None,
            )
        }
    };
    match result {
        Ok(()) => {
            let data = summary_data(&store, &mut auth);
            response_success(Some(command_id), command_type, Some(data))
        }
        Err(error) => response_failure(Some(command_id), command_type, &error.to_string(), None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn write_auth(agent_dir: &Path, key: &str) {
        std::fs::write(
            agent_dir.join("auth.json"),
            json!({"opencode-go": {"type": "api_key", "key": key}}).to_string(),
        )
        .unwrap();
    }

    fn data(response: &DaemonResponse) -> &Value {
        response.data.as_ref().expect("response data")
    }

    fn test_usage_windows() -> UsageWindows {
        pa_core::opencode_go::quota::parse_usage_json(
            br#"{"usage":{"rolling":{"status":"ok","percent":20,"resetsAt":"2026-12-18T21:00:00Z"},"weekly":{"status":"ok","percent":33.5,"resetsAt":"2026-12-19T21:00:00Z"},"monthly":{"status":"rate-limited","percent":90,"resetsAt":"2026-12-25T21:00:00Z"}}}"#,
        )
        .expect("valid quota fixture")
    }

    #[tokio::test]
    async fn provider_usage_without_stored_key_does_not_fetch() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let calls = std::sync::Arc::new(AtomicUsize::new(0));
        let fetch_calls = std::sync::Arc::clone(&calls);
        let state = build_provider_usage_state_with(
            dir.path(),
            &ProviderUsageCache::default(),
            "https://usage.invalid",
            /*refresh*/ true,
            move |_base, _key| async move {
                fetch_calls.fetch_add(1, Ordering::SeqCst);
                Ok(test_usage_windows())
            },
        )
        .await;

        assert_eq!(
            state,
            json!({
                "provider": "opencode-go",
                "credentialSource": "none",
                "activeAccountId": Value::Null,
                "sessionAccountId": Value::Null,
                "sessionKeyUnlisted": false,
                "effectiveAccountId": Value::Null,
                "accounts": [],
                "quota": {
                    "accountId": Value::Null,
                    "status": "no-credential",
                    "rolling": Value::Null,
                    "weekly": Value::Null,
                    "monthly": Value::Null,
                    "fetchedAt": Value::Null,
                    "stale": false,
                    "error": Value::Null,
                },
            })
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn provider_usage_reads_global_key_and_never_returns_it() {
        let dir = tempfile::tempdir().unwrap();
        let agent_dir = dir.path();
        write_auth(agent_dir, "sk-global-secret");
        let imported = handle_set(
            agent_dir,
            "c1",
            "set_opencode_go_account",
            "importCurrent",
            None,
            None,
            None,
        );
        assert!(imported.success, "{imported:?}");
        let account_id = data(&imported)["activeAccountId"]
            .as_str()
            .unwrap()
            .to_string();
        let observed_key = std::sync::Arc::new(Mutex::new(None));
        let observed = std::sync::Arc::clone(&observed_key);
        let state = build_provider_usage_state_with(
            agent_dir,
            &ProviderUsageCache::default(),
            "https://usage.invalid",
            /*refresh*/ true,
            move |_base, key| {
                let observed = std::sync::Arc::clone(&observed);
                async move {
                    *observed.lock().unwrap() = Some(key);
                    Ok(test_usage_windows())
                }
            },
        )
        .await;

        let mut state_without_fetch_time = state.clone();
        state_without_fetch_time["quota"]
            .as_object_mut()
            .unwrap()
            .remove("fetchedAt");
        assert_eq!(
            state_without_fetch_time,
            json!({
                "provider": "opencode-go",
                "credentialSource": "stored",
                "activeAccountId": account_id.clone(),
                "sessionAccountId": Value::Null,
                "sessionKeyUnlisted": false,
                "effectiveAccountId": account_id.clone(),
                "accounts": [{"id": account_id.clone(), "name": "Current key", "active": true}],
                "quota": {
                    "accountId": account_id,
                    "status": "rate-limited",
                    "rolling": {"status": "ok", "percent": 20.0, "resetsAt": "2026-12-18T21:00:00Z"},
                    "weekly": {"status": "ok", "percent": 33.5, "resetsAt": "2026-12-19T21:00:00Z"},
                    "monthly": {"status": "rate-limited", "percent": 90.0, "resetsAt": "2026-12-25T21:00:00Z"},
                    "stale": false,
                    "error": Value::Null,
                },
            })
        );
        assert!(state["quota"]["fetchedAt"].as_str().is_some());
        assert_eq!(
            *observed_key.lock().unwrap(),
            Some("sk-global-secret".to_string())
        );
        assert!(!serde_json::to_string(&state)
            .unwrap()
            .contains("sk-global-secret"));
    }

    #[tokio::test]
    async fn provider_usage_cache_coalesces_refreshes_and_backs_off_failures() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let cache = std::sync::Arc::new(ProviderUsageCache::default());
        let base = "https://usage.invalid";
        let key = "sk-cache-secret";
        let calls = std::sync::Arc::new(AtomicUsize::new(0));
        let first_calls = std::sync::Arc::clone(&calls);
        let first_cache = std::sync::Arc::clone(&cache);
        let (fetch_started_tx, fetch_started_rx) = tokio::sync::oneshot::channel();
        let (release_fetch_tx, release_fetch_rx) = tokio::sync::oneshot::channel();
        let first = tokio::spawn(async move {
            cached_provider_quota(
                &first_cache,
                base,
                key,
                /*refresh*/ false,
                move || async move {
                    first_calls.fetch_add(1, Ordering::SeqCst);
                    let _ = fetch_started_tx.send(());
                    let _ = release_fetch_rx.await;
                    Ok(test_usage_windows())
                },
            )
            .await
        });
        fetch_started_rx.await.expect("first fetch started");
        let second_calls = std::sync::Arc::clone(&calls);
        let mut second = Box::pin(cached_provider_quota(
            &cache,
            base,
            key,
            /*refresh*/ false,
            move || async move {
                second_calls.fetch_add(1, Ordering::SeqCst);
                Ok(test_usage_windows())
            },
        ));
        tokio::select! {
            biased;
            _ = &mut second => panic!("coalesced request completed while the first fetch was held"),
            () = tokio::task::yield_now() => {}
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        release_fetch_tx.send(()).expect("release first fetch");
        let first = first.await.expect("first request completes");
        let second = second.await;
        assert!(first.windows.is_some());
        assert!(second.windows.is_some());
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let cached_calls = std::sync::Arc::clone(&calls);
        let cached = cached_provider_quota(
            &cache,
            base,
            key,
            /*refresh*/ false,
            move || async move {
                cached_calls.fetch_add(1, Ordering::SeqCst);
                Ok(test_usage_windows())
            },
        )
        .await;
        assert!(!cached.stale);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let refresh_calls = std::sync::Arc::clone(&calls);
        let refreshed = cached_provider_quota(
            &cache,
            base,
            key,
            /*refresh*/ true,
            move || async move {
                refresh_calls.fetch_add(1, Ordering::SeqCst);
                Ok(test_usage_windows())
            },
        )
        .await;
        assert!(refreshed.windows.is_some());
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        let failed = cached_provider_quota(&cache, base, key, /*refresh*/ true, || async {
            Err(pa_core::opencode_go::quota::parse_usage_json(b"{}").unwrap_err())
        })
        .await;
        assert!(failed.stale);
        assert_eq!(
            failed.error.as_deref(),
            Some("OpenCode Go quota response was invalid")
        );
        assert!(!failed.error.as_deref().unwrap().contains(key));

        let retry_calls = std::sync::Arc::new(AtomicUsize::new(0));
        let retry_calls_copy = std::sync::Arc::clone(&retry_calls);
        let retry = cached_provider_quota(
            &cache,
            base,
            key,
            /*refresh*/ true,
            move || async move {
                retry_calls_copy.fetch_add(1, Ordering::SeqCst);
                Err(pa_core::opencode_go::quota::parse_usage_json(b"{}").unwrap_err())
            },
        )
        .await;
        assert!(retry.stale);
        assert_eq!(retry_calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn import_add_set_default_remove_and_clear_auth() {
        let dir = tempfile::tempdir().unwrap();
        let agent_dir = dir.path();
        write_auth(agent_dir, "sk-current");
        let imported = handle_set(
            agent_dir,
            "c1",
            "set_opencode_go_account",
            "importCurrent",
            None,
            None,
            None,
        );
        assert!(imported.success, "{imported:?}");
        let imported_data = data(&imported);
        let first_id = imported_data["accounts"][0]["id"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(imported_data["accounts"][0]["name"], "Current key");
        assert_eq!(imported_data["activeAccountId"], first_id);

        let added = handle_set(
            agent_dir,
            "c2",
            "set_opencode_go_account",
            "add",
            Some("Work"),
            Some("sk-work"),
            None,
        );
        assert!(added.success, "{added:?}");
        let added_data = data(&added);
        assert_eq!(added_data["accounts"].as_array().unwrap().len(), 2);
        assert_eq!(added_data["activeAccountId"], first_id);
        let work_id = added_data["accounts"][1]["id"]
            .as_str()
            .unwrap()
            .to_string();

        let defaulted = handle_set(
            agent_dir,
            "c3",
            "set_opencode_go_account",
            "setDefault",
            None,
            None,
            Some(&work_id),
        );
        assert!(defaulted.success, "{defaulted:?}");
        assert_eq!(data(&defaulted)["activeAccountId"], work_id);
        let mut auth = AuthStorage::create(agent_dir);
        auth.reload();
        assert_eq!(stored_api_key(&auth).as_deref(), Some("sk-work"));

        let removed_first = handle_set(
            agent_dir,
            "c4",
            "set_opencode_go_account",
            "remove",
            None,
            None,
            Some(&first_id),
        );
        assert!(removed_first.success, "{removed_first:?}");
        assert_eq!(
            data(&removed_first)["accounts"].as_array().unwrap().len(),
            1
        );
        auth.reload();
        assert_eq!(stored_api_key(&auth).as_deref(), Some("sk-work"));

        let removed_last = handle_set(
            agent_dir,
            "c5",
            "set_opencode_go_account",
            "remove",
            None,
            None,
            Some(&work_id),
        );
        assert!(removed_last.success, "{removed_last:?}");
        assert!(data(&removed_last)["accounts"]
            .as_array()
            .unwrap()
            .is_empty());
        auth.reload();
        assert_eq!(stored_api_key(&auth), None);
    }

    #[test]
    fn first_add_without_stored_credential_becomes_default() {
        let dir = tempfile::tempdir().unwrap();
        let agent_dir = dir.path();
        let added = handle_set(
            agent_dir,
            "c1",
            "set_opencode_go_account",
            "add",
            Some("Personal"),
            Some("sk-personal"),
            None,
        );
        assert!(added.success, "{added:?}");
        let added_data = data(&added);
        assert_eq!(added_data["credentialSource"], "stored");
        assert_eq!(added_data["accounts"][0]["active"], true);
        let mut auth = AuthStorage::create(agent_dir);
        auth.reload();
        assert_eq!(stored_api_key(&auth).as_deref(), Some("sk-personal"));
    }

    #[test]
    fn import_without_stored_credential_fails() {
        let dir = tempfile::tempdir().unwrap();
        let response = handle_set(
            dir.path(),
            "c1",
            "set_opencode_go_account",
            "importCurrent",
            None,
            None,
            None,
        );
        assert!(!response.success);
        assert_eq!(
            response.error.as_deref(),
            Some("No stored OpenCode Go API key to import")
        );
    }
}
