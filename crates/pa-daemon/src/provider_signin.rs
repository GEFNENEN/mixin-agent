//! Daemon-owned provider sign-in attempts: an in-memory attempt registry and
//! the [`CodexLoginUi`] bridge over the `pa-ai` OAuth flows for `openai`
//! (`Sign in with ChatGPT`) and `openai-codex` (Codex Subscription).
//!
//! The daemon never opens a browser. The client receives the authorization
//! URL, submits one pasted redirect URL or code, and cancels explicitly; only
//! a successful completion writes credentials, through the shared
//! `pa_core::auth` persistence helpers. Attempts are process-memory only, so a
//! daemon restart loses them without touching `auth.json`.

use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use pa_ai::oauth::{
    login_openai_chatgpt, login_openai_codex, ChatGptCredentials, CodexLoginUi, OAuthCredentials,
    ReqwestCodexHttp, DEFAULT_ORIGINATOR, LOGIN_CANCELLED,
};
use pa_core::auth::{
    load_or_create_chatgpt_host_id, saved_chatgpt_client_id, store_openai_chatgpt_credential,
    store_openai_codex_credential, AuthCredential, AuthStorage,
};
use serde_json::{json, Value};
use tokio::sync::oneshot;

use crate::util::{iso_from_unix_ms, now_ms};

/// How long a pending attempt (and its terminal record) lives from start.
const ATTEMPT_TTL_MS: u64 = 10 * 60 * 1000;
/// Bounded wait for the OAuth flow to present its authorization URL.
const AUTH_READY_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SigninProvider {
    OpenAi,
    OpenAiCodex,
}

impl SigninProvider {
    fn parse(id: &str) -> Result<Self, String> {
        match id {
            "openai" => Ok(Self::OpenAi),
            "openai-codex" => Ok(Self::OpenAiCodex),
            other => Err(format!("Unsupported provider for sign-in: {other}")),
        }
    }

    fn id(self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::OpenAiCodex => "openai-codex",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttemptStatus {
    Pending,
    Complete,
    Failed,
    Cancelled,
    Expired,
}

impl AttemptStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Complete => "complete",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Expired => "expired",
        }
    }

    fn is_terminal(self) -> bool {
        !matches!(self, Self::Pending)
    }
}

struct AuthPresentation {
    url: String,
    instructions: String,
}

/// The login UI the daemon exposes to the `pa-ai` flow: it records the
/// authorization URL, hands the manual paste to the client through a oneshot
/// channel, and never launches a browser.
struct SigninBridge {
    cancelled: AtomicBool,
    auth_presented: AtomicBool,
    prompt_fallback: AtomicBool,
    auth_ready: Mutex<Option<oneshot::Sender<Result<AuthPresentation, String>>>>,
    paste_sender: Mutex<Option<oneshot::Sender<String>>>,
    paste_receiver: Mutex<Option<oneshot::Receiver<String>>>,
}

impl SigninBridge {
    fn new(auth_ready: oneshot::Sender<Result<AuthPresentation, String>>) -> Self {
        let (paste_sender, paste_receiver) = oneshot::channel();
        Self {
            cancelled: AtomicBool::new(false),
            auth_presented: AtomicBool::new(false),
            prompt_fallback: AtomicBool::new(false),
            auth_ready: Mutex::new(Some(auth_ready)),
            paste_sender: Mutex::new(Some(paste_sender)),
            paste_receiver: Mutex::new(Some(paste_receiver)),
        }
    }

    fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
        // Wake a waiting paste (drops the sender) and an unready start wait.
        let _ = lock(&self.paste_sender).take();
        let _ = lock(&self.auth_ready).take();
    }
}

impl CodexLoginUi for SigninBridge {
    fn on_auth(&self, url: &str, instructions: &str) {
        self.auth_presented.store(true, Ordering::SeqCst);
        if let Some(sender) = lock(&self.auth_ready).take() {
            let _ = sender.send(Ok(AuthPresentation {
                url: url.to_string(),
                instructions: instructions.to_string(),
            }));
        }
    }

    fn on_manual_code_input(&self) -> Option<Pin<Box<dyn Future<Output = Option<String>> + Send>>> {
        let receiver = lock(&self.paste_receiver).take();
        receiver.map(|receiver| {
            Box::pin(async move { receiver.await.ok() })
                as Pin<Box<dyn Future<Output = Option<String>> + Send>>
        })
    }

    fn on_prompt(&self, _message: &str) -> Pin<Box<dyn Future<Output = Option<String>> + Send>> {
        self.prompt_fallback.store(true, Ordering::SeqCst);
        Box::pin(async { None })
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

struct AttemptRecord {
    provider: SigninProvider,
    status: AttemptStatus,
    error: Option<String>,
    expires_at_ms: u64,
    bridge: Arc<SigninBridge>,
    abort: Option<tokio::task::AbortHandle>,
}

impl AttemptRecord {
    fn expire_if_due(&mut self, now: u64) -> bool {
        if self.status == AttemptStatus::Pending && now >= self.expires_at_ms {
            self.stop_flow(AttemptStatus::Expired, None);
            true
        } else {
            false
        }
    }

    fn should_prune(&self, now: u64) -> bool {
        self.status.is_terminal() && now >= self.expires_at_ms
    }

    fn stop_flow(&mut self, status: AttemptStatus, error: Option<String>) {
        debug_assert!(status.is_terminal());
        self.status = status;
        self.error = error;
        self.bridge.cancel();
        if let Some(abort) = self.abort.take() {
            abort.abort();
        }
    }
}

enum LoginOutcome {
    ChatGpt(Result<ChatGptCredentials, String>),
    Codex(Result<OAuthCredentials, String>),
}

struct ManagerInner {
    agent_dir: PathBuf,
    attempts: Mutex<HashMap<String, AttemptRecord>>,
    #[cfg(test)]
    terminal: tokio::sync::Notify,
}

impl Drop for ManagerInner {
    fn drop(&mut self) {
        let mut attempts = lock(&self.attempts);
        for record in attempts.values_mut() {
            record.stop_flow(AttemptStatus::Cancelled, None);
        }
    }
}

impl ManagerInner {
    fn finish_attempt(&self, attempt_id: &str, outcome: LoginOutcome) {
        let now = now_ms();
        let mut attempts = self.attempts();
        let Some(record) = attempts.get_mut(attempt_id) else {
            return;
        };
        if record.status != AttemptStatus::Pending {
            return;
        }
        if record.expire_if_due(now) {
            return;
        }
        if record.bridge.cancelled.load(Ordering::SeqCst) {
            record.status = AttemptStatus::Cancelled;
            record.error = None;
            record.abort = None;
            return;
        }
        let result = match outcome {
            LoginOutcome::ChatGpt(Ok(credentials)) => store_openai_chatgpt_credential(
                &self.agent_dir,
                &credentials.access,
                &credentials.refresh,
                credentials.expires,
                &credentials.client_id,
            )
            .map_err(|error| format!("Failed to save sign-in credentials: {error}")),
            LoginOutcome::Codex(Ok(credentials)) => store_openai_codex_credential(
                &self.agent_dir,
                &credentials.access,
                &credentials.refresh,
                credentials.expires,
                &credentials.account_id,
            )
            .map_err(|error| format!("Failed to save sign-in credentials: {error}")),
            LoginOutcome::ChatGpt(Err(message)) | LoginOutcome::Codex(Err(message)) => {
                if message == LOGIN_CANCELLED {
                    if record.bridge.prompt_fallback.load(Ordering::SeqCst) {
                        Err("Missing authorization code".to_string())
                    } else {
                        Err("Sign-in was cancelled before completion".to_string())
                    }
                } else {
                    Err(message)
                }
            }
        };
        record.abort = None;
        match result {
            Ok(()) => {
                record.status = AttemptStatus::Complete;
                record.error = None;
            }
            Err(error) => {
                record.status = AttemptStatus::Failed;
                record.error = Some(error);
            }
        }
        #[cfg(test)]
        self.terminal.notify_one();
    }

    fn attempts(&self) -> MutexGuard<'_, HashMap<String, AttemptRecord>> {
        lock(&self.attempts)
    }
}

/// The supervisor-owned in-memory sign-in attempt registry.
#[derive(Clone)]
pub(crate) struct ProviderSigninManager {
    inner: Arc<ManagerInner>,
}

impl ProviderSigninManager {
    pub(crate) fn new(agent_dir: PathBuf) -> Self {
        Self {
            inner: Arc::new(ManagerInner {
                agent_dir,
                attempts: Mutex::new(HashMap::new()),
                #[cfg(test)]
                terminal: tokio::sync::Notify::new(),
            }),
        }
    }

    /// Read credential metadata for the supported provider sign-ins without
    /// refreshing OAuth tokens or returning credential values.
    pub(crate) fn auth_state(&self) -> Value {
        let auth = AuthStorage::create(&self.inner.agent_dir);
        let stored = auth.get_all();
        let providers = ["openai", "openai-codex"].map(|provider| {
            let (credential, source, expires_at, account_id) = match stored.credential(provider) {
                Some(AuthCredential::Oauth {
                    expires,
                    account_id,
                    ..
                }) => (
                    Some("oauth"),
                    "stored",
                    Some(expires),
                    account_id.filter(|_| provider == "openai-codex"),
                ),
                Some(AuthCredential::ApiKey { .. }) => (Some("api_key"), "stored", None, None),
                Some(AuthCredential::McpStaticToken { .. }) | None => {
                    if pa_ai::env_api_keys::get_env_api_key(provider).is_some() {
                        (Some("api_key"), "environment", None, None)
                    } else {
                        (None, "none", None, None)
                    }
                }
            };
            json!({
                "provider": provider,
                "credential": credential,
                "source": source,
                "expiresAt": expires_at,
                "accountId": account_id,
            })
        });
        json!({"providers": providers})
    }

    /// Remove only a stored OAuth credential for the named provider.
    ///
    /// # Errors
    ///
    /// Returns an error for unsupported providers or when no stored OAuth
    /// credential exists. API keys and environment credentials are preserved.
    pub(crate) fn logout(&self, provider_id: &str) -> Result<(), String> {
        let provider = SigninProvider::parse(provider_id)?;
        let mut auth = AuthStorage::create(&self.inner.agent_dir);
        if !matches!(
            auth.get_all().credential(provider.id()),
            Some(AuthCredential::Oauth { .. })
        ) {
            return Err(format!(
                "No stored OAuth credential for provider {}",
                provider.id()
            ));
        }
        auth.logout(provider.id());
        match auth.drain_errors().pop() {
            Some(error) => Err(format!("Failed to log out {}: {error}", provider.id())),
            None => Ok(()),
        }
    }

    /// Start one attempt for `provider_id` and wait a bounded time for its
    /// authorization URL. A new start for the same provider supersedes
    /// (cancels) its pending attempt; different providers run concurrently. A
    /// pre-auth failure removes the attempt before the daemon error envelope
    /// is returned.
    ///
    /// # Errors
    ///
    /// Returns a user-readable error for an unsupported provider, a pre-auth
    /// flow failure, an expired attempt, or the authorization readiness bound.
    pub(crate) async fn start(&self, provider_id: &str) -> Result<Value, String> {
        let provider = SigninProvider::parse(provider_id)?;
        let attempt_id = uuid::Uuid::new_v4().to_string();
        let (ready_tx, ready_rx) = oneshot::channel();
        let bridge = Arc::new(SigninBridge::new(ready_tx));
        let now = now_ms();
        let expires_at_ms = now.saturating_add(ATTEMPT_TTL_MS);
        {
            let mut attempts = self.inner.attempts();
            for record in attempts.values_mut() {
                record.expire_if_due(now);
            }
            prune_expired(&mut attempts, now);
            for record in attempts.values_mut() {
                if record.provider == provider && record.status == AttemptStatus::Pending {
                    record.stop_flow(AttemptStatus::Cancelled, None);
                }
            }
            attempts.insert(
                attempt_id.clone(),
                AttemptRecord {
                    provider,
                    status: AttemptStatus::Pending,
                    error: None,
                    expires_at_ms,
                    bridge: Arc::clone(&bridge),
                    abort: None,
                },
            );
        }
        // Enforce the TTL on an idle daemon: cancel a still-pending login task
        // at `expiresAt` (leaving the expired status observable to the next
        // status read), and prune terminal records at their original expiry.
        {
            let prune_inner = Arc::downgrade(&self.inner);
            let prune_attempt_id = attempt_id.clone();
            let expires_in = Duration::from_millis(expires_at_ms.saturating_sub(now_ms()));
            tokio::spawn(async move {
                tokio::time::sleep(expires_in).await;
                let Some(inner) = Weak::upgrade(&prune_inner) else {
                    return;
                };
                let mut attempts = inner.attempts();
                let remove = match attempts.get_mut(&prune_attempt_id) {
                    None => return,
                    Some(record) if record.status == AttemptStatus::Pending => {
                        record.stop_flow(AttemptStatus::Expired, None);
                        false
                    }
                    Some(record) if record.status == AttemptStatus::Expired => false,
                    Some(_) => true,
                };
                if remove {
                    attempts.remove(&prune_attempt_id);
                }
            });
        }
        let inner = Arc::downgrade(&self.inner);
        let task_bridge = Arc::clone(&bridge);
        let task_attempt_id = attempt_id.clone();
        let agent_dir = self.inner.agent_dir.clone();
        let handle = tokio::spawn(async move {
            let http = ReqwestCodexHttp::new();
            let outcome = match provider {
                SigninProvider::OpenAi => {
                    let result = match load_or_create_chatgpt_host_id(&agent_dir) {
                        Ok(host_id) => {
                            let saved_client_id = saved_chatgpt_client_id(&agent_dir);
                            login_openai_chatgpt(
                                &http,
                                task_bridge.as_ref(),
                                &host_id,
                                saved_client_id.as_deref(),
                            )
                            .await
                        }
                        Err(message) => Err(message),
                    };
                    LoginOutcome::ChatGpt(result)
                }
                SigninProvider::OpenAiCodex => LoginOutcome::Codex(
                    login_openai_codex(&http, task_bridge.as_ref(), DEFAULT_ORIGINATOR).await,
                ),
            };
            if !task_bridge.auth_presented.load(Ordering::SeqCst) {
                let message = match &outcome {
                    LoginOutcome::ChatGpt(Err(error)) | LoginOutcome::Codex(Err(error)) => {
                        error.clone()
                    }
                    LoginOutcome::ChatGpt(Ok(_)) | LoginOutcome::Codex(Ok(_)) => {
                        "sign-in ended before authorization was ready".to_string()
                    }
                };
                if let Some(sender) = lock(&task_bridge.auth_ready).take() {
                    let _ = sender.send(Err(message));
                }
            }
            if let Some(inner) = Weak::upgrade(&inner) {
                inner.finish_attempt(&task_attempt_id, outcome);
            }
        });
        let abort = handle.abort_handle();
        {
            let mut attempts = self.inner.attempts();
            if let Some(record) = attempts.get_mut(&attempt_id) {
                if record.status == AttemptStatus::Pending {
                    record.abort = Some(abort);
                } else {
                    abort.abort();
                }
            } else {
                abort.abort();
            }
        }
        match tokio::time::timeout(AUTH_READY_TIMEOUT, ready_rx).await {
            Ok(Ok(Ok(auth))) => {
                let mut attempts = self.inner.attempts();
                let now = now_ms();
                let Some(record) = attempts.get_mut(&attempt_id) else {
                    return Err(format!(
                        "Failed to start {} sign-in: the attempt ended before authorization was ready",
                        provider.id()
                    ));
                };
                record.expire_if_due(now);
                if record.status != AttemptStatus::Pending {
                    let reason = match record.status {
                        AttemptStatus::Expired => "expired",
                        AttemptStatus::Cancelled => "was superseded or cancelled",
                        _ => "ended before authorization was ready",
                    };
                    return Err(format!(
                        "Failed to start {} sign-in: the attempt {reason}",
                        provider.id()
                    ));
                }
                let expires_at_ms = record.expires_at_ms;
                let payload = json!({
                    "attemptId": attempt_id,
                    "provider": provider.id(),
                    "authorization": {
                        "url": auth.url,
                        "instructions": auth.instructions,
                        "paste": true,
                    },
                    "expiresAt": iso_from_unix_ms(expires_at_ms),
                });
                prune_expired(&mut attempts, now);
                Ok(payload)
            }
            Ok(Ok(Err(message))) => {
                self.abandon_attempt(&attempt_id);
                Err(format!(
                    "Failed to start {} sign-in: {message}",
                    provider.id()
                ))
            }
            Ok(Err(_)) => {
                self.abandon_attempt(&attempt_id);
                Err(format!(
                    "Failed to start {} sign-in: the attempt ended before authorization was ready",
                    provider.id()
                ))
            }
            Err(_) => {
                self.abandon_attempt(&attempt_id);
                Err(format!(
                    "Timed out waiting for {} sign-in authorization",
                    provider.id()
                ))
            }
        }
    }

    fn abandon_attempt(&self, attempt_id: &str) {
        let mut attempts = self.inner.attempts();
        if let Some(mut record) = attempts.remove(attempt_id) {
            record.stop_flow(AttemptStatus::Cancelled, None);
        }
    }

    /// Read one attempt's status without creating or changing credentials.
    ///
    /// # Errors
    ///
    /// Returns an error for an unknown or already-pruned attempt.
    pub(crate) fn status(&self, attempt_id: &str) -> Result<Value, String> {
        let now = now_ms();
        let attempts = self.inner.attempts();
        let Some(record) = attempts.get(attempt_id) else {
            return Err(unknown_attempt(attempt_id));
        };
        let effective = if record.status == AttemptStatus::Pending {
            if now >= record.expires_at_ms {
                AttemptStatus::Expired
            } else {
                AttemptStatus::Pending
            }
        } else if record.status == AttemptStatus::Expired {
            AttemptStatus::Expired
        } else if record.should_prune(now) {
            return Err(unknown_attempt(attempt_id));
        } else {
            record.status
        };
        let mut payload = json!({
            "attemptId": attempt_id,
            "provider": record.provider.id(),
            "status": effective.as_str(),
        });
        if let Some(error) = &record.error {
            payload["error"] = json!(error);
        }
        Ok(payload)
    }

    /// Accept the single paste for a pending attempt.
    ///
    /// # Errors
    ///
    /// Returns an error for an unknown/terminal attempt, an expired attempt, or
    /// a second paste on the same attempt.
    pub(crate) fn submit_code(&self, attempt_id: &str, code: &str) -> Result<(), String> {
        let now = now_ms();
        let mut attempts = self.inner.attempts();
        let Some(record) = attempts.get_mut(attempt_id) else {
            return Err(unknown_attempt(attempt_id));
        };
        if record.should_prune(now) {
            attempts.remove(attempt_id);
            return Err(unknown_attempt(attempt_id));
        }
        if record.status.is_terminal() {
            return Err(format!(
                "Sign-in attempt is already {}",
                record.status.as_str()
            ));
        }
        if record.expire_if_due(now) {
            return Err("Sign-in attempt has expired".to_string());
        }
        let Some(sender) = lock(&record.bridge.paste_sender).take() else {
            return Err("A sign-in code was already submitted for this attempt".to_string());
        };
        match sender.send(code.to_string()) {
            Ok(()) => Ok(()),
            Err(_) => {
                // Stale paste: the flow already settled its paste race (for
                // example the callback won), so a spawned settlement fails the
                // attempt and stops its task without writing credentials.
                let inner = Arc::downgrade(&self.inner);
                let stale_attempt_id = attempt_id.to_string();
                tokio::spawn(async move {
                    let Some(inner) = Weak::upgrade(&inner) else {
                        return;
                    };
                    let mut attempts = inner.attempts();
                    if let Some(record) = attempts.get_mut(&stale_attempt_id) {
                        if record.status == AttemptStatus::Pending {
                            record.stop_flow(
                                AttemptStatus::Failed,
                                Some(
                                    "Stale sign-in code: the sign-in flow is no longer waiting for a paste"
                                        .to_string(),
                                ),
                            );
                        }
                    }
                    drop(attempts);
                    #[cfg(test)]
                    inner.terminal.notify_one();
                });
                Ok(())
            }
        }
    }

    /// Cancel one attempt. Idempotent on a terminal attempt.
    ///
    /// # Errors
    ///
    /// Returns an error for an unknown or already-pruned attempt.
    pub(crate) fn cancel(&self, attempt_id: &str) -> Result<(), String> {
        let now = now_ms();
        let mut attempts = self.inner.attempts();
        let Some(record) = attempts.get_mut(attempt_id) else {
            return Err(unknown_attempt(attempt_id));
        };
        if record.status == AttemptStatus::Expired {
            return Ok(());
        }
        if record.should_prune(now) {
            attempts.remove(attempt_id);
            return Err(unknown_attempt(attempt_id));
        }
        if record.status.is_terminal() {
            return Ok(());
        }
        if record.expire_if_due(now) {
            return Ok(());
        }
        record.stop_flow(AttemptStatus::Cancelled, None);
        Ok(())
    }
}

fn prune_expired(attempts: &mut HashMap<String, AttemptRecord>, now: u64) {
    attempts.retain(|_, record| !record.should_prune(now));
}

fn unknown_attempt(attempt_id: &str) -> String {
    format!("Unknown sign-in attempt: {attempt_id}")
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use pa_ai::oauth::{
        OPENAI_CHATGPT_AUTH_ISSUER, OPENAI_CHATGPT_RESOURCE, OPENAI_CHATGPT_TOKEN_URL,
    };

    fn insert_pending(
        manager: &ProviderSigninManager,
        provider: SigninProvider,
        expires_at_ms: u64,
    ) -> (String, Arc<SigninBridge>) {
        let attempt_id = uuid::Uuid::new_v4().to_string();
        let (ready_tx, _ready_rx) = oneshot::channel();
        let bridge = Arc::new(SigninBridge::new(ready_tx));
        manager.inner.attempts().insert(
            attempt_id.clone(),
            AttemptRecord {
                provider,
                status: AttemptStatus::Pending,
                error: None,
                expires_at_ms,
                bridge: Arc::clone(&bridge),
                abort: None,
            },
        );
        (attempt_id, bridge)
    }

    #[tokio::test]
    async fn status_cancel_and_unknown_attempt_errors() {
        let dir = tempfile::tempdir().expect("temp dir");
        let manager = ProviderSigninManager::new(dir.path().to_path_buf());
        let (attempt_id, _bridge) =
            insert_pending(&manager, SigninProvider::OpenAi, now_ms() + ATTEMPT_TTL_MS);
        assert_eq!(
            manager.status(&attempt_id).expect("pending status"),
            json!({"attemptId": &attempt_id, "provider": "openai", "status": "pending"})
        );

        manager.cancel(&attempt_id).expect("cancel pending");
        assert_eq!(
            manager.status(&attempt_id).unwrap(),
            json!({"attemptId": &attempt_id, "provider": "openai", "status": "cancelled"})
        );
        manager
            .cancel(&attempt_id)
            .expect("cancel terminal is idempotent");

        assert!(manager.status("missing").is_err());
        assert!(manager.cancel("missing").is_err());
        assert!(manager.submit_code("missing", "code").is_err());
    }

    #[tokio::test]
    async fn single_paste_is_accepted_and_a_second_is_rejected() {
        let dir = tempfile::tempdir().expect("temp dir");
        let manager = ProviderSigninManager::new(dir.path().to_path_buf());
        let (attempt_id, bridge) = insert_pending(
            &manager,
            SigninProvider::OpenAiCodex,
            now_ms() + ATTEMPT_TTL_MS,
        );
        let receiver = bridge
            .on_manual_code_input()
            .expect("the bridge offers the paste future");
        manager
            .submit_code(&attempt_id, "pasted-code")
            .expect("first paste");
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), receiver)
                .await
                .expect("the paste wakes")
                .expect("the future resolves"),
            "pasted-code".to_string()
        );
        let error = manager.submit_code(&attempt_id, "again").unwrap_err();
        assert!(error.contains("already submitted"), "{error}");
        assert_eq!(
            manager.status(&attempt_id).unwrap(),
            json!({"attemptId": &attempt_id, "provider": "openai-codex", "status": "pending"})
        );
    }

    #[tokio::test]
    async fn stale_paste_fails_the_attempt_and_drops_late_credentials() {
        let dir = tempfile::tempdir().expect("temp dir");
        let manager = ProviderSigninManager::new(dir.path().to_path_buf());
        let (attempt_id, bridge) =
            insert_pending(&manager, SigninProvider::OpenAi, now_ms() + ATTEMPT_TTL_MS);
        // Drop the paste receiver the way a callback win does.
        let _ = bridge.on_manual_code_input().expect("paste future");
        let terminal = manager.inner.terminal.notified();
        manager
            .submit_code(&attempt_id, "late-code")
            .expect("accepted");
        tokio::time::timeout(Duration::from_secs(2), terminal)
            .await
            .expect("the stale paste settles");
        assert_eq!(
            manager.status(&attempt_id).unwrap(),
            json!({
                "attemptId": &attempt_id,
                "provider": "openai",
                "status": "failed",
                "error": "Stale sign-in code: the sign-in flow is no longer waiting for a paste",
            })
        );
    }

    #[tokio::test]
    async fn expiry_serves_expired_while_retained_then_prunes_and_terminal_retention_holds() {
        let dir = tempfile::tempdir().expect("temp dir");
        let manager = ProviderSigninManager::new(dir.path().to_path_buf());
        let expired = now_ms().saturating_sub(1);
        let (pending_id, _bridge) = insert_pending(&manager, SigninProvider::OpenAi, expired);
        let expired_payload =
            json!({"attemptId": &pending_id, "provider": "openai", "status": "expired"});
        assert_eq!(manager.status(&pending_id).unwrap(), expired_payload);
        assert_eq!(
            manager.status(&pending_id).unwrap(),
            expired_payload,
            "status is a read-only view while the record is retained"
        );
        manager
            .cancel(&pending_id)
            .expect("cancel expired terminal record");
        assert!(manager.submit_code(&pending_id, "code").is_err());
        assert!(
            manager.status(&pending_id).is_err(),
            "pruned after retention"
        );

        let (complete_id, _bridge) =
            insert_pending(&manager, SigninProvider::OpenAiCodex, now_ms() + 60_000);
        manager
            .inner
            .attempts()
            .get_mut(&complete_id)
            .unwrap()
            .status = AttemptStatus::Complete;
        assert_eq!(
            manager.status(&complete_id).unwrap(),
            json!({"attemptId": &complete_id, "provider": "openai-codex", "status": "complete"})
        );
        manager
            .inner
            .attempts()
            .get_mut(&complete_id)
            .unwrap()
            .expires_at_ms = expired;
        assert!(
            manager.status(&complete_id).is_err(),
            "terminal pruned at expiresAt"
        );
    }

    #[test]
    fn success_persists_exact_credentials_but_cancel_and_failure_leave_auth_untouched() {
        let dir = tempfile::tempdir().expect("temp dir");
        let agent = dir.path().join("agent");
        std::fs::create_dir_all(&agent).expect("agent dir");
        let manager = ProviderSigninManager::new(agent.clone());
        let (attempt_id, _bridge) =
            insert_pending(&manager, SigninProvider::OpenAi, now_ms() + ATTEMPT_TTL_MS);
        manager.inner.finish_attempt(
            &attempt_id,
            LoginOutcome::ChatGpt(Ok(ChatGptCredentials {
                access: "access-1".to_string(),
                refresh: "refresh-1".to_string(),
                expires: 4_000_000_000_000,
                client_id: "client-1".to_string(),
            })),
        );
        assert_eq!(
            manager.status(&attempt_id).unwrap(),
            json!({"attemptId": &attempt_id, "provider": "openai", "status": "complete"})
        );
        let document: Value =
            serde_json::from_str(&std::fs::read_to_string(agent.join("auth.json")).unwrap())
                .unwrap();
        assert_eq!(
            document["openai"],
            json!({
                "type": "oauth",
                "access": "access-1",
                "refresh": "refresh-1",
                "expires": 4_000_000_000_000i64,
                "tokenEndpoint": OPENAI_CHATGPT_TOKEN_URL,
                "clientId": "client-1",
                "resource": OPENAI_CHATGPT_RESOURCE,
                "issuer": OPENAI_CHATGPT_AUTH_ISSUER,
            })
        );
        let before = std::fs::read_to_string(agent.join("auth.json")).unwrap();

        let (failed_id, _bridge) = insert_pending(
            &manager,
            SigninProvider::OpenAiCodex,
            now_ms() + ATTEMPT_TTL_MS,
        );
        manager.inner.finish_attempt(
            &failed_id,
            LoginOutcome::Codex(Err("exchange failed".to_string())),
        );
        assert_eq!(
            manager.status(&failed_id).unwrap(),
            json!({
                "attemptId": &failed_id,
                "provider": "openai-codex",
                "status": "failed",
                "error": "exchange failed",
            })
        );
        assert_eq!(
            std::fs::read_to_string(agent.join("auth.json")).unwrap(),
            before
        );
    }

    #[tokio::test]
    async fn start_supersedes_same_provider_and_allows_concurrent_other_provider() {
        let dir = tempfile::tempdir().expect("temp dir");
        let manager = ProviderSigninManager::new(dir.path().to_path_buf());
        let first = manager.start("openai").await.expect("first start");
        let first_id = first["attemptId"].as_str().unwrap().to_string();
        assert_eq!(first["provider"], json!("openai"));
        assert_eq!(first["authorization"]["paste"], json!(true));
        assert!(first["authorization"]["url"].as_str().is_some());
        assert!(first["authorization"]["instructions"].as_str().is_some());
        assert!(first["expiresAt"].as_str().is_some());

        let second = manager.start("openai").await.expect("superseding start");
        let second_id = second["attemptId"].as_str().unwrap().to_string();
        assert_ne!(first_id, second_id);
        assert_eq!(
            manager.status(&first_id).unwrap(),
            json!({"attemptId": &first_id, "provider": "openai", "status": "cancelled"})
        );
        assert_eq!(
            manager.status(&second_id).unwrap(),
            json!({"attemptId": &second_id, "provider": "openai", "status": "pending"})
        );

        let codex = manager.start("openai-codex").await.expect("other provider");
        let codex_id = codex["attemptId"].as_str().unwrap().to_string();
        assert_eq!(codex["provider"], json!("openai-codex"));
        assert_eq!(
            manager.status(&second_id).unwrap(),
            json!({"attemptId": &second_id, "provider": "openai", "status": "pending"})
        );
        assert_eq!(
            manager.status(&codex_id).unwrap(),
            json!({"attemptId": &codex_id, "provider": "openai-codex", "status": "pending"})
        );

        manager.cancel(&second_id).expect("cancel openai");
        manager.cancel(&codex_id).expect("cancel codex");
        manager.cancel(&second_id).expect("cancel is idempotent");
        assert_eq!(
            manager.status(&second_id).unwrap(),
            json!({"attemptId": &second_id, "provider": "openai", "status": "cancelled"})
        );
        assert_eq!(
            manager.status(&codex_id).unwrap(),
            json!({"attemptId": &codex_id, "provider": "openai-codex", "status": "cancelled"})
        );
    }

    #[tokio::test]
    async fn invalid_paste_fails_asynchronously_without_writing_credentials() {
        let dir = tempfile::tempdir().expect("temp dir");
        let agent = dir.path().join("agent");
        let manager = ProviderSigninManager::new(agent.clone());
        let started = manager.start("openai").await.expect("start");
        let attempt_id = started["attemptId"].as_str().unwrap().to_string();
        let terminal = manager.inner.terminal.notified();
        manager
            .submit_code(
                &attempt_id,
                "http://127.0.0.1/auth/callback?code=code&state=wrong-state",
            )
            .expect("paste accepted");
        tokio::time::timeout(Duration::from_secs(2), terminal)
            .await
            .expect("the login task settles");

        assert_eq!(
            manager.status(&attempt_id).unwrap(),
            json!({
                "attemptId": &attempt_id,
                "provider": "openai",
                "status": "failed",
                "error": "State mismatch",
            })
        );
        assert!(!agent.join("auth.json").exists());
        assert!(manager.submit_code(&attempt_id, "again").is_err());
    }

    #[tokio::test]
    async fn start_rejects_unsupported_provider_and_pre_auth_failure_leaves_no_attempt() {
        let dir = tempfile::tempdir().expect("temp dir");
        let manager = ProviderSigninManager::new(dir.path().to_path_buf());
        let error = manager.start("bogus").await.unwrap_err();
        assert!(error.contains("Unsupported provider"), "{error}");
        assert!(manager.inner.attempts().is_empty());

        // A file where the agent directory should be makes the host-id write
        // fail before authorization: the error surfaces and nothing remains.
        let blocking_file = dir.path().join("not-a-dir");
        std::fs::write(&blocking_file, b"x").expect("blocking file");
        let manager = ProviderSigninManager::new(blocking_file);
        let error = manager.start("openai").await.unwrap_err();
        assert!(error.contains("Failed to start openai sign-in"), "{error}");
        assert!(
            manager.inner.attempts().is_empty(),
            "pre-auth failure left an attempt behind"
        );
    }
}
