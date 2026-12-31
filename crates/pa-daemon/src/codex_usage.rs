//! `OpenAI Codex` subscription quota adapter for `get_provider_usage`.
//!
//! Reads only the stored `openai-codex` OAuth credential from auth.json (never
//! the `openai` SIWC credential, never environment API keys). Passive reads
//! (`refresh = false`) never refresh or rewrite the credential: an expired
//! token returns the safe `reauth-required` state. Only an explicit Retry
//! (`refresh = true`) runs the existing single-flight OAuth refresh path.

use std::future::Future;
use std::path::Path;

use pa_core::auth::{AuthCredential, AuthStorage};
use pa_core::codex_quota;
use pa_core::provider_quota::{QuotaError, QuotaErrorKind, QuotaSnapshot};
use serde_json::{json, Value};

use crate::protocol::{response_success, DaemonResponse};
use crate::provider_usage::{
    cached_provider_quota, no_credential_quota_data, now_ms, quota_result_data, ProviderUsageCache,
    QuotaFailureStatus, QuotaFetchError, QuotaResult,
};

pub(crate) const PROVIDER: &str = "openai-codex";

fn is_expired(expires: i64, now: u64) -> bool {
    u64::try_from(expires).map_or(true, |expires| now >= expires)
}

fn state_json(credential_source: &str, quota: &Value) -> Value {
    json!({
        "provider": PROVIDER,
        "credentialSource": credential_source,
        "activeAccountId": Value::Null,
        "sessionAccountId": Value::Null,
        "sessionKeyUnlisted": false,
        "effectiveAccountId": Value::Null,
        "accounts": [],
        "quota": quota,
    })
}

fn reauth_state(account_id: Option<&str>) -> Value {
    state_json(
        "stored",
        &quota_result_data(
            account_id,
            QuotaResult::failure(
                QuotaFailureStatus::ReauthRequired,
                codex_quota::REAUTH_MESSAGE,
            ),
        ),
    )
}

async fn build_provider_usage_state_with<F, Fut>(
    mut auth: AuthStorage,
    cache: &ProviderUsageCache,
    base: &str,
    refresh: bool,
    fetch: F,
) -> Value
where
    F: FnOnce(String, String, String) -> Fut + Send,
    Fut: Future<Output = Result<QuotaSnapshot, QuotaError>> + Send,
{
    let Some(AuthCredential::Oauth {
        access,
        expires,
        account_id,
        ..
    }) = auth.get_all().credential(PROVIDER)
    else {
        return state_json("none", &no_credential_quota_data());
    };
    let now = now_ms();
    let (access, account_id) = if is_expired(expires, now) {
        let stored_account_id = account_id;
        if !refresh {
            return reauth_state(stored_account_id.as_deref());
        }
        // Explicit Retry only: reuse the auth store's single-flight refresh
        // path off the async runtime; it owns the cross-process lock and the
        // locked auth.json write.
        let refreshed = tokio::task::spawn_blocking(move || {
            auth.refresh_oauth_ahead(PROVIDER, i64::try_from(now).unwrap_or(i64::MAX))
        })
        .await
        .ok()
        .flatten();
        match refreshed {
            Some(AuthCredential::Oauth {
                access,
                expires,
                account_id,
                ..
            }) if !is_expired(expires, now) => (access, account_id),
            _ => return reauth_state(stored_account_id.as_deref()),
        }
    } else {
        (access, account_id)
    };
    let Some(account_id) = account_id
        .map(|id| id.trim().to_string())
        .filter(|id| !id.is_empty())
    else {
        return reauth_state(None);
    };
    if access.is_empty() {
        return reauth_state(Some(&account_id));
    }
    // The cache key binds the account id and the access token, so switching
    // accounts or signing in again never serves the previous credential's
    // snapshot.
    let cache_scope = format!("{PROVIDER}:{account_id}");
    let fetch_base = base.to_string();
    let fetch_access = access.clone();
    let fetch_account = account_id.clone();
    let result = cached_provider_quota(cache, &cache_scope, &access, refresh, move || async move {
        fetch(fetch_base, fetch_access, fetch_account)
            .await
            .map_err(|error| {
                let status = match error.kind() {
                    QuotaErrorKind::Unauthorized | QuotaErrorKind::Forbidden => {
                        QuotaFailureStatus::ReauthRequired
                    }
                    QuotaErrorKind::RateLimited => QuotaFailureStatus::RateLimited,
                    QuotaErrorKind::Server
                    | QuotaErrorKind::Network
                    | QuotaErrorKind::Redirect
                    | QuotaErrorKind::TooLarge
                    | QuotaErrorKind::Parse
                    | QuotaErrorKind::Other => QuotaFailureStatus::Unavailable,
                };
                QuotaFetchError {
                    status,
                    message: error.message(),
                    preserve_previous: false,
                }
            })
    })
    .await;
    let quota = quota_result_data(Some(&account_id), result);
    state_json("stored", &quota)
}

pub(crate) async fn handle_get_provider_usage(
    agent_dir: &Path,
    cache: &ProviderUsageCache,
    command_id: &str,
    command_type: &str,
    refresh: bool,
) -> DaemonResponse {
    let auth = AuthStorage::create(agent_dir);
    let state = build_provider_usage_state_with(
        auth,
        cache,
        codex_quota::DEFAULT_USAGE_BASE,
        refresh,
        |base, access_token, account_id| async move {
            codex_quota::fetch_usage(&base, &access_token, &account_id).await
        },
    )
    .await;
    response_success(Some(command_id), command_type, Some(state))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path as FsPath;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use pa_core::auth::{AuthStorageData, OAuthIntegration};

    struct FakeOAuth {
        calls: Arc<AtomicUsize>,
        result: Result<AuthCredential, String>,
    }

    impl OAuthIntegration for FakeOAuth {
        fn api_key_for(&self, _provider: &str, credential: &AuthCredential) -> Option<String> {
            match credential {
                AuthCredential::Oauth { access, .. } => Some(access.clone()),
                _ => None,
            }
        }

        fn refresh(
            &self,
            provider_id: &str,
            _credentials: &AuthStorageData,
        ) -> Result<AuthCredential, String> {
            assert_eq!(provider_id, PROVIDER);
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.result.clone()
        }
    }

    fn oauth_credential(
        access: &str,
        refresh: Option<&str>,
        expires: i64,
        account_id: Option<&str>,
    ) -> Value {
        let mut credential = json!({
            "type": "oauth",
            "access": access,
            "expires": expires,
        });
        if let Some(refresh) = refresh {
            credential["refresh"] = json!(refresh);
        }
        if let Some(account_id) = account_id {
            credential["accountId"] = json!(account_id);
        }
        credential
    }

    fn write_codex_auth(agent_dir: &FsPath, credential: &Value) {
        std::fs::write(
            agent_dir.join("auth.json"),
            json!({"openai-codex": credential}).to_string(),
        )
        .unwrap();
    }

    fn success_snapshot(percent: f64) -> QuotaSnapshot {
        QuotaSnapshot {
            windows: pa_core::provider_quota::UsageWindows {
                rolling: None,
                weekly: Some(pa_core::provider_quota::UsageWindow {
                    status: pa_core::provider_quota::UsageStatus::Ok,
                    percent,
                    resets_at: "2027-01-07T09:06:50Z".to_string(),
                }),
                monthly: None,
            },
            rate_limited: false,
        }
    }

    fn uat_snapshot() -> QuotaSnapshot {
        codex_quota::parse_usage_json(
            br#"{
                "plan_type": "prolite",
                "rate_limit": {
                    "allowed": true,
                    "limit_reached": false,
                    "primary_window": {
                        "used_percent": 1,
                        "limit_window_seconds": 604800,
                        "reset_after_seconds": 602555,
                        "reset_at": 1799312810
                    },
                    "secondary_window": null
                },
                "code_review_rate_limit": null,
                "additional_rate_limits": null,
                "credits": {"has_credits": false, "unlimited": false},
                "spend_control": {"reached": false, "individual_limit": null},
                "rate_limit_reached_type": null,
                "promo": null
            }"#,
            0,
        )
        .expect("valid UAT fixture")
    }

    fn no_credential_state() -> Value {
        json!({
            "provider": "openai-codex",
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
    }

    #[tokio::test]
    async fn missing_codex_credential_does_not_reuse_siwc_credential() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("auth.json"),
            json!({
                "openai": oauth_credential(
                    "siwc-access",
                    Some("siwc-refresh"),
                    4_000_000_000_000_i64,
                    None,
                )
            })
            .to_string(),
        )
        .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let fetch_calls = Arc::clone(&calls);
        let state = build_provider_usage_state_with(
            AuthStorage::create(dir.path()),
            &ProviderUsageCache::default(),
            "https://usage.invalid/backend-api",
            /*refresh*/ true,
            move |_base, _access, _account| {
                let fetch_calls = Arc::clone(&fetch_calls);
                async move {
                    fetch_calls.fetch_add(1, Ordering::SeqCst);
                    Ok(success_snapshot(10.0))
                }
            },
        )
        .await;
        assert_eq!(state, no_credential_state());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(!serde_json::to_string(&state)
            .unwrap()
            .contains("siwc-access"));
    }

    #[tokio::test]
    async fn uat_sample_returns_only_the_weekly_window() {
        let dir = tempfile::tempdir().unwrap();
        write_codex_auth(
            dir.path(),
            &oauth_credential(
                "tok-uat-access",
                Some("tok-uat-refresh"),
                4_000_000_000_000_i64,
                Some("acct-uat"),
            ),
        );
        let refresh_calls = Arc::new(AtomicUsize::new(0));
        let auth = AuthStorage::create_with_oauth(
            dir.path(),
            Arc::new(FakeOAuth {
                calls: Arc::clone(&refresh_calls),
                result: Err("must not refresh".to_string()),
            }),
        );
        let observed = Arc::new(std::sync::Mutex::new(None));
        let observed_fetch = Arc::clone(&observed);
        let state = build_provider_usage_state_with(
            auth,
            &ProviderUsageCache::default(),
            "https://usage.invalid/backend-api",
            /*refresh*/ false,
            move |base, access, account| {
                let observed_fetch = Arc::clone(&observed_fetch);
                async move {
                    *observed_fetch.lock().unwrap() = Some((base, access, account));
                    Ok(uat_snapshot())
                }
            },
        )
        .await;

        assert_eq!(refresh_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            *observed.lock().unwrap(),
            Some((
                "https://usage.invalid/backend-api".to_string(),
                "tok-uat-access".to_string(),
                "acct-uat".to_string(),
            ))
        );
        let mut without_fetched_at = state.clone();
        without_fetched_at["quota"]
            .as_object_mut()
            .unwrap()
            .remove("fetchedAt");
        assert_eq!(
            without_fetched_at,
            json!({
                "provider": "openai-codex",
                "credentialSource": "stored",
                "activeAccountId": Value::Null,
                "sessionAccountId": Value::Null,
                "sessionKeyUnlisted": false,
                "effectiveAccountId": Value::Null,
                "accounts": [],
                "quota": {
                    "accountId": "acct-uat",
                    "status": "ok",
                    "rolling": Value::Null,
                    "weekly": {
                        "status": "ok",
                        "percent": 1.0,
                        "resetsAt": "2027-01-07T09:06:50Z",
                    },
                    "monthly": Value::Null,
                    "stale": false,
                    "error": Value::Null,
                },
            })
        );
        assert!(state["quota"]["fetchedAt"].as_str().is_some());
        let serialized = serde_json::to_string(&state).unwrap();
        assert!(!serialized.contains("tok-uat-access"));
        assert!(!serialized.contains("tok-uat-refresh"));
    }

    #[tokio::test]
    async fn expired_credential_passive_read_does_not_refresh_or_fetch() {
        let dir = tempfile::tempdir().unwrap();
        write_codex_auth(
            dir.path(),
            &oauth_credential(
                "tok-expired-access",
                Some("tok-expired-refresh"),
                1_000_i64,
                Some("acct-expired"),
            ),
        );
        let auth_path = dir.path().join("auth.json");
        let before = std::fs::read(&auth_path).unwrap();
        let refresh_calls = Arc::new(AtomicUsize::new(0));
        let fetch_calls = Arc::new(AtomicUsize::new(0));
        let fetch_calls_copy = Arc::clone(&fetch_calls);
        let auth = AuthStorage::create_with_oauth(
            dir.path(),
            Arc::new(FakeOAuth {
                calls: Arc::clone(&refresh_calls),
                result: Ok(AuthCredential::Oauth {
                    access: "tok-should-not-use".to_string(),
                    refresh: Some("refresh-2".to_string()),
                    expires: 4_000_000_000_000_i64,
                    account_id: Some("acct-expired".to_string()),
                    enterprise_url: None,
                    endpoint: None,
                    token_endpoint: None,
                    client_id: None,
                    resource: None,
                    issuer: None,
                    audience_mode: None,
                }),
            }),
        );
        let state = build_provider_usage_state_with(
            auth,
            &ProviderUsageCache::default(),
            "https://usage.invalid/backend-api",
            /*refresh*/ false,
            move |_base, _access, _account| {
                let fetch_calls_copy = Arc::clone(&fetch_calls_copy);
                async move {
                    fetch_calls_copy.fetch_add(1, Ordering::SeqCst);
                    Ok(success_snapshot(10.0))
                }
            },
        )
        .await;

        assert_eq!(
            state["quota"],
            json!({
                "accountId": "acct-expired",
                "status": "reauth-required",
                "rolling": Value::Null,
                "weekly": Value::Null,
                "monthly": Value::Null,
                "fetchedAt": Value::Null,
                "stale": false,
                "error": "OpenAI Codex sign-in is required",
            })
        );
        assert_eq!(state["credentialSource"], "stored");
        assert_eq!(refresh_calls.load(Ordering::SeqCst), 0);
        assert_eq!(fetch_calls.load(Ordering::SeqCst), 0);
        assert_eq!(std::fs::read(&auth_path).unwrap(), before);
    }

    #[tokio::test]
    async fn explicit_retry_refreshes_expired_credential_and_uses_the_new_token() {
        let dir = tempfile::tempdir().unwrap();
        write_codex_auth(
            dir.path(),
            &oauth_credential(
                "tok-expired-access",
                Some("tok-expired-refresh"),
                1_000_i64,
                Some("acct-old"),
            ),
        );
        let refresh_calls = Arc::new(AtomicUsize::new(0));
        let auth = AuthStorage::create_with_oauth(
            dir.path(),
            Arc::new(FakeOAuth {
                calls: Arc::clone(&refresh_calls),
                result: Ok(AuthCredential::Oauth {
                    access: "tok-refreshed".to_string(),
                    refresh: Some("refresh-new".to_string()),
                    expires: 4_000_000_000_000_i64,
                    account_id: Some("acct-refreshed".to_string()),
                    enterprise_url: None,
                    endpoint: None,
                    token_endpoint: None,
                    client_id: None,
                    resource: None,
                    issuer: None,
                    audience_mode: None,
                }),
            }),
        );
        let observed = Arc::new(std::sync::Mutex::new(None));
        let observed_fetch = Arc::clone(&observed);
        let state = build_provider_usage_state_with(
            auth,
            &ProviderUsageCache::default(),
            "https://usage.invalid/backend-api",
            /*refresh*/ true,
            move |_base, access, account| {
                let observed_fetch = Arc::clone(&observed_fetch);
                async move {
                    *observed_fetch.lock().unwrap() = Some((access, account));
                    Ok(success_snapshot(42.0))
                }
            },
        )
        .await;

        assert_eq!(refresh_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            *observed.lock().unwrap(),
            Some(("tok-refreshed".to_string(), "acct-refreshed".to_string()))
        );
        assert_eq!(state["quota"]["status"], "ok");
        assert_eq!(state["quota"]["accountId"], "acct-refreshed");
        assert_eq!(state["quota"]["weekly"]["percent"], 42.0);
        let written = std::fs::read_to_string(dir.path().join("auth.json")).unwrap();
        assert!(written.contains("tok-refreshed"));
        assert!(written.contains("refresh-new"));
    }

    #[tokio::test]
    async fn failed_explicit_refresh_returns_reauth_required_without_fetching() {
        let dir = tempfile::tempdir().unwrap();
        write_codex_auth(
            dir.path(),
            &oauth_credential(
                "tok-expired-access",
                Some("tok-expired-refresh"),
                1_000_i64,
                Some("acct-expired"),
            ),
        );
        let auth_path = dir.path().join("auth.json");
        let before = std::fs::read(&auth_path).unwrap();
        let refresh_calls = Arc::new(AtomicUsize::new(0));
        let fetch_calls = Arc::new(AtomicUsize::new(0));
        let fetch_calls_copy = Arc::clone(&fetch_calls);
        let auth = AuthStorage::create_with_oauth(
            dir.path(),
            Arc::new(FakeOAuth {
                calls: Arc::clone(&refresh_calls),
                result: Err("token endpoint rejected".to_string()),
            }),
        );
        let state = build_provider_usage_state_with(
            auth,
            &ProviderUsageCache::default(),
            "https://usage.invalid/backend-api",
            /*refresh*/ true,
            move |_base, _access, _account| {
                let fetch_calls_copy = Arc::clone(&fetch_calls_copy);
                async move {
                    fetch_calls_copy.fetch_add(1, Ordering::SeqCst);
                    Ok(success_snapshot(10.0))
                }
            },
        )
        .await;

        assert_eq!(refresh_calls.load(Ordering::SeqCst), 1);
        assert_eq!(fetch_calls.load(Ordering::SeqCst), 0);
        assert_eq!(state["quota"]["status"], "reauth-required");
        assert_eq!(state["quota"]["error"], "OpenAI Codex sign-in is required");
        assert_eq!(std::fs::read(&auth_path).unwrap(), before);
    }

    #[tokio::test]
    async fn stored_credential_without_account_id_returns_reauth_required() {
        let dir = tempfile::tempdir().unwrap();
        write_codex_auth(
            dir.path(),
            &oauth_credential(
                "tok-no-account",
                Some("tok-refresh"),
                4_000_000_000_000_i64,
                None,
            ),
        );
        let fetch_calls = Arc::new(AtomicUsize::new(0));
        let fetch_calls_copy = Arc::clone(&fetch_calls);
        let state = build_provider_usage_state_with(
            AuthStorage::create(dir.path()),
            &ProviderUsageCache::default(),
            "https://usage.invalid/backend-api",
            /*refresh*/ false,
            move |_base, _access, _account| {
                let fetch_calls_copy = Arc::clone(&fetch_calls_copy);
                async move {
                    fetch_calls_copy.fetch_add(1, Ordering::SeqCst);
                    Ok(success_snapshot(10.0))
                }
            },
        )
        .await;
        assert_eq!(fetch_calls.load(Ordering::SeqCst), 0);
        assert_eq!(state["quota"]["status"], "reauth-required");
        assert_eq!(state["quota"]["accountId"], Value::Null);
        assert_eq!(state["credentialSource"], "stored");
    }

    #[tokio::test]
    async fn fetch_error_kinds_map_to_safe_wire_statuses() {
        let cases = [
            (QuotaErrorKind::Unauthorized, "reauth-required"),
            (QuotaErrorKind::Forbidden, "reauth-required"),
            (QuotaErrorKind::RateLimited, "rate-limited"),
            (QuotaErrorKind::Server, "unavailable"),
            (QuotaErrorKind::Network, "unavailable"),
            (QuotaErrorKind::Redirect, "unavailable"),
            (QuotaErrorKind::TooLarge, "unavailable"),
            (QuotaErrorKind::Parse, "unavailable"),
            (QuotaErrorKind::Other, "unavailable"),
        ];
        for (kind, expected_status) in cases {
            let dir = tempfile::tempdir().unwrap();
            write_codex_auth(
                dir.path(),
                &oauth_credential(
                    "tok-secret",
                    Some("tok-refresh"),
                    4_000_000_000_000_i64,
                    Some("acct-1"),
                ),
            );
            let state = build_provider_usage_state_with(
                AuthStorage::create(dir.path()),
                &ProviderUsageCache::default(),
                "https://usage.invalid/backend-api",
                /*refresh*/ false,
                move |_base, _access, _account| async move {
                    Err(QuotaError::new(kind, "OpenAI Codex fixed failure"))
                },
            )
            .await;
            assert_eq!(state["quota"]["status"], expected_status, "{kind:?}");
            assert_eq!(state["quota"]["error"], "OpenAI Codex fixed failure");
            assert_eq!(state["quota"]["weekly"], Value::Null);
            assert_eq!(state["quota"]["fetchedAt"], Value::Null);
            let serialized = serde_json::to_string(&state).unwrap();
            assert!(!serialized.contains("tok-secret"));
            assert!(!serialized.contains("tok-refresh"));
        }
    }

    #[tokio::test]
    async fn auth_failure_does_not_return_stale_success_windows() {
        let dir = tempfile::tempdir().unwrap();
        write_codex_auth(
            dir.path(),
            &oauth_credential(
                "tok-secret",
                Some("tok-refresh"),
                4_000_000_000_000_i64,
                Some("acct-1"),
            ),
        );
        let cache = ProviderUsageCache::default();
        let first = build_provider_usage_state_with(
            AuthStorage::create(dir.path()),
            &cache,
            "https://usage.invalid/backend-api",
            /*refresh*/ false,
            move |_base, _access, _account| async move { Ok(success_snapshot(10.0)) },
        )
        .await;
        assert_eq!(first["quota"]["status"], "ok");
        let second = build_provider_usage_state_with(
            AuthStorage::create(dir.path()),
            &cache,
            "https://usage.invalid/backend-api",
            /*refresh*/ true,
            move |_base, _access, _account| async move {
                Err(QuotaError::new(
                    QuotaErrorKind::Unauthorized,
                    codex_quota::REAUTH_MESSAGE,
                ))
            },
        )
        .await;
        assert_eq!(second["quota"]["status"], "reauth-required");
        assert_eq!(second["quota"]["weekly"], Value::Null);
        assert_eq!(second["quota"]["stale"], false);
        assert_eq!(second["quota"]["error"], codex_quota::REAUTH_MESSAGE);
    }

    async fn state_for(
        agent_dir: &FsPath,
        cache: &ProviderUsageCache,
        calls: &Arc<AtomicUsize>,
        credential: Value,
        percent: f64,
    ) -> Value {
        write_codex_auth(agent_dir, &credential);
        let calls = Arc::clone(calls);
        build_provider_usage_state_with(
            AuthStorage::create(agent_dir),
            cache,
            "https://usage.invalid/backend-api",
            /*refresh*/ false,
            move |_base, _access, _account| {
                let calls = Arc::clone(&calls);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(success_snapshot(percent))
                }
            },
        )
        .await
    }

    #[tokio::test]
    async fn cache_key_separates_accounts_and_relogins() {
        let dir = tempfile::tempdir().unwrap();
        let cache = ProviderUsageCache::default();
        let calls = Arc::new(AtomicUsize::new(0));

        let first = state_for(
            dir.path(),
            &cache,
            &calls,
            oauth_credential(
                "tok-shared",
                Some("r1"),
                4_000_000_000_000_i64,
                Some("acct-a"),
            ),
            10.0,
        )
        .await;
        assert_eq!(first["quota"]["weekly"]["percent"], 10.0);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let cached = state_for(
            dir.path(),
            &cache,
            &calls,
            oauth_credential(
                "tok-shared",
                Some("r1"),
                4_000_000_000_000_i64,
                Some("acct-a"),
            ),
            10.0,
        )
        .await;
        assert_eq!(cached["quota"]["weekly"]["percent"], 10.0);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let other_account = state_for(
            dir.path(),
            &cache,
            &calls,
            oauth_credential(
                "tok-shared",
                Some("r2"),
                4_000_000_000_000_i64,
                Some("acct-b"),
            ),
            20.0,
        )
        .await;
        assert_eq!(other_account["quota"]["weekly"]["percent"], 20.0);
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        let relogin = state_for(
            dir.path(),
            &cache,
            &calls,
            oauth_credential("tok-new", Some("r3"), 4_000_000_000_000_i64, Some("acct-a")),
            30.0,
        )
        .await;
        assert_eq!(relogin["quota"]["weekly"]["percent"], 30.0);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }
}
