//! The `Sign in with ChatGPT` login (`ChatGPT` plan token sharing, the SIWC
//! flow `OpenCode` v2 uses): the browser authorization, the manual paste racing
//! the random-port loopback callback, the token exchange, and the credential
//! write under `openai`'s OAuth slot. The host id binds the dynamic client
//! registration to this install and persists beside `auth.json`.

use std::future::Future;
use std::path::Path;
use std::pin::Pin;

use pa_ai::oauth::{
    login_openai_chatgpt, CodexHttp, CodexLoginUi, LOGIN_CANCELLED, OPENAI_CHATGPT_AUTH_ISSUER,
    OPENAI_CHATGPT_RESOURCE, OPENAI_CHATGPT_TOKEN_URL,
};
use pa_core::auth::{AuthCredential, AuthStorage, OPENAI_PROVIDER_ID};
use pa_tui::auth_panel::{AuthPanelHandle, PastePromptTone, PasteStyle};
use pa_tui::provider_auth::ProviderAuthOutcome;

/// The file that carries the `urn:uuid:` host id the sign-in registration
/// binds to, shared by every `ChatGPT` sign-in on this install.
const CHATGPT_HOST_ID_FILE: &str = "chatgpt-agent-host-id";

pub(crate) struct PanelChatGptLoginUi {
    panel: AuthPanelHandle,
}

impl PanelChatGptLoginUi {
    pub(crate) fn new(panel: AuthPanelHandle) -> Self {
        PanelChatGptLoginUi { panel }
    }
}

impl CodexLoginUi for PanelChatGptLoginUi {
    fn on_auth(&self, url: &str, instructions: &str) {
        self.panel.auth_url(url, Some(instructions));
        pa_core::platform::browser::open_in_browser(url);
    }

    fn on_manual_code_input(&self) -> Option<Pin<Box<dyn Future<Output = Option<String>> + Send>>> {
        let panel = self.panel.clone();
        Some(Box::pin(async move {
            panel
                .paste_prompt(
                    "Paste redirect URL below, or complete login in browser:",
                    PastePromptTone::Muted,
                    PasteStyle::Visible,
                )
                .await
        }))
    }

    fn on_prompt(&self, message: &str) -> Pin<Box<dyn Future<Output = Option<String>> + Send>> {
        let panel = self.panel.clone();
        let message = message.to_string();
        Box::pin(async move {
            panel
                .paste_prompt(&message, PastePromptTone::Text, PasteStyle::Visible)
                .await
        })
    }

    fn is_cancelled(&self) -> bool {
        self.panel.cancelled()
    }
}

/// Run the flow, store the credential under `openai`, and report the status;
/// a cancelled surface stays silent.
pub(crate) async fn run_openai_chatgpt_login(
    agent_dir: &Path,
    provider_name: &str,
    http: &dyn CodexHttp,
    ui: &dyn CodexLoginUi,
) -> ProviderAuthOutcome {
    let host_id = match load_or_create_host_id(agent_dir) {
        Ok(host_id) => host_id,
        Err(message) => {
            return ProviderAuthOutcome::Error(format!(
                "Failed to login to {provider_name}: {message}"
            ));
        }
    };
    let saved_client_id = saved_client_id(agent_dir);
    let credentials =
        match login_openai_chatgpt(http, ui, &host_id, saved_client_id.as_deref()).await {
            Ok(credentials) => credentials,
            Err(message) if message == LOGIN_CANCELLED => {
                return ProviderAuthOutcome::Cancelled;
            }
            Err(message) => {
                return ProviderAuthOutcome::Error(format!(
                    "Failed to login to {provider_name}: {message}"
                ));
            }
        };
    // The pane exited while the login ran: no credential write lands.
    if ui.is_cancelled() {
        return ProviderAuthOutcome::Cancelled;
    }
    let mut auth = AuthStorage::create(agent_dir);
    auth.set(
        OPENAI_PROVIDER_ID,
        AuthCredential::Oauth {
            access: credentials.access,
            refresh: Some(credentials.refresh),
            expires: credentials.expires,
            account_id: None,
            enterprise_url: None,
            endpoint: None,
            token_endpoint: Some(OPENAI_CHATGPT_TOKEN_URL.to_string()),
            client_id: Some(credentials.client_id),
            resource: Some(OPENAI_CHATGPT_RESOURCE.to_string()),
            issuer: Some(OPENAI_CHATGPT_AUTH_ISSUER.to_string()),
            audience_mode: None,
        },
    );
    if let Some(error) = auth.drain_errors().pop() {
        return ProviderAuthOutcome::Error(format!(
            "Failed to login to {provider_name}: could not save the login: {error}"
        ));
    }
    ProviderAuthOutcome::Status(format!(
        "Logged in to {provider_name}. Credentials saved to {}",
        agent_dir.join("auth.json").display()
    ))
}

/// The persisted `urn:uuid:` host id; the first sign-in on an install mints
/// and writes one so later sign-ins reuse the same registration host.
fn load_or_create_host_id(agent_dir: &Path) -> Result<String, String> {
    let path = agent_dir.join(CHATGPT_HOST_ID_FILE);
    if let Ok(existing) = std::fs::read_to_string(&path) {
        let existing = existing.trim();
        if !existing.is_empty() {
            return Ok(existing.to_string());
        }
    }
    let host_id = format!("urn:uuid:{}", uuid::Uuid::new_v4());
    std::fs::create_dir_all(agent_dir)
        .map_err(|error| format!("could not create {}: {error}", agent_dir.display()))?;
    std::fs::write(&path, &host_id)
        .map_err(|error| format!("could not write {}: {error}", path.display()))?;
    Ok(host_id)
}

/// The stored connection's registered client id: reconnects reuse it. Read
/// straight from the file so a cancelled first login never creates `auth.json`.
fn saved_client_id(agent_dir: &Path) -> Option<String> {
    let content = std::fs::read_to_string(agent_dir.join("auth.json")).ok()?;
    let data = pa_core::auth::parse_storage_data(Some(&content)).ok()?;
    match data.credential(OPENAI_PROVIDER_ID) {
        Some(AuthCredential::Oauth {
            client_id: Some(client_id),
            ..
        }) if !client_id.is_empty() => Some(client_id),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use pa_ai::oauth::CodexHttpResponse;

    const ISSUED_CLIENT: &str = "client_issued";

    struct ScriptedHttp {
        nonce: Arc<Mutex<Option<String>>>,
        calls: Mutex<Vec<String>>,
    }

    impl CodexHttp for ScriptedHttp {
        fn post_form<'a>(
            &'a self,
            url: &'a str,
            body: &'a str,
            _timeout_ms: u64,
        ) -> Pin<Box<dyn Future<Output = Result<CodexHttpResponse, String>> + Send + 'a>> {
            self.calls.lock().unwrap().push(format!("{url} {body}"));
            let response = if url == OPENAI_CHATGPT_TOKEN_URL {
                let nonce = self.nonce.lock().unwrap().clone().unwrap_or_default();
                let payload = serde_json::json!({
                    "iss": OPENAI_CHATGPT_AUTH_ISSUER,
                    "aud": ISSUED_CLIENT,
                    "nonce": nonce,
                    "sub": "user-1",
                    "exp": 4_000_000_000i64,
                });
                let base64url = |value: &serde_json::Value| {
                    use base64::Engine as _;
                    base64::engine::general_purpose::URL_SAFE_NO_PAD
                        .encode(serde_json::to_string(value).unwrap().as_bytes())
                };
                let id_token = format!(
                    "{}.{}.not-a-signature",
                    base64url(&serde_json::json!({"alg": "RS256"})),
                    base64url(&payload)
                );
                CodexHttpResponse {
                    status: 200,
                    body: serde_json::json!({
                        "access_token": "chatgpt-access",
                        "refresh_token": "chatgpt-refresh",
                        "expires_in": 3600,
                        "scope": "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct",
                        "id_token": id_token,
                    })
                    .to_string(),
                }
            } else {
                CodexHttpResponse {
                    status: 404,
                    body: String::new(),
                }
            };
            Box::pin(async move { Ok(response) })
        }
    }

    struct ScriptedUi {
        nonce: Arc<Mutex<Option<String>>>,
        cancelled: Arc<AtomicBool>,
    }

    impl CodexLoginUi for ScriptedUi {
        fn on_auth(&self, url: &str, _instructions: &str) {
            let query = url.split_once('?').map_or("", |(_, query)| query);
            if let Some(nonce) = pa_ai::oauth::query_param(query, "nonce") {
                *self.nonce.lock().unwrap() = Some(nonce);
            }
        }

        fn on_manual_code_input(
            &self,
        ) -> Option<Pin<Box<dyn Future<Output = Option<String>> + Send>>> {
            Some(Box::pin(async {
                Some(format!(
                    "http://127.0.0.1:9/auth/callback?code=abc&client_id={ISSUED_CLIENT}"
                ))
            }))
        }

        fn on_prompt(
            &self,
            _message: &str,
        ) -> Pin<Box<dyn Future<Output = Option<String>> + Send>> {
            Box::pin(async { None })
        }

        fn is_cancelled(&self) -> bool {
            self.cancelled.load(Ordering::Relaxed)
        }
    }

    #[tokio::test]
    async fn the_login_stores_the_credential_and_writes_the_host_id() {
        let dir = tempfile::tempdir().expect("temp dir");
        let agent = dir.path().join("agent");
        std::fs::create_dir_all(&agent).expect("agent dir");
        let nonce = Arc::new(Mutex::new(None));
        let http = ScriptedHttp {
            nonce: Arc::clone(&nonce),
            calls: Mutex::new(Vec::new()),
        };
        let ui = ScriptedUi {
            nonce,
            cancelled: Arc::new(AtomicBool::new(false)),
        };
        let before_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(i64::MAX, |elapsed| elapsed.as_millis() as i64);
        match run_openai_chatgpt_login(&agent, "ChatGPT (Sign in with ChatGPT)", &http, &ui).await {
            ProviderAuthOutcome::Status(message) => assert_eq!(
                message,
                format!(
                    "Logged in to ChatGPT (Sign in with ChatGPT). Credentials saved to {}",
                    agent.join("auth.json").display()
                )
            ),
            other => panic!("expected the logged-in status, got {other:?}"),
        }
        let host_id =
            std::fs::read_to_string(agent.join(CHATGPT_HOST_ID_FILE)).expect("host id file");
        assert!(host_id.trim().starts_with("urn:uuid:"), "{host_id}");

        let calls = http.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let (url, body) = calls[0].split_once(' ').expect("url and body");
        assert_eq!(url, OPENAI_CHATGPT_TOKEN_URL);
        let param = |name: &str| pa_ai::oauth::query_param(body, name);
        assert_eq!(param("client_id").as_deref(), Some(ISSUED_CLIENT));
        assert_eq!(param("code").as_deref(), Some("abc"));

        let document: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(agent.join("auth.json")).unwrap())
                .unwrap();
        let stored = &document["openai"];
        assert_eq!(stored["type"], "oauth");
        assert_eq!(stored["access"], "chatgpt-access");
        assert_eq!(stored["refresh"], "chatgpt-refresh");
        assert_eq!(stored["clientId"], ISSUED_CLIENT);
        assert_eq!(stored["resource"], "https://api.openai.com/v1");
        assert_eq!(stored["issuer"], "https://auth.openai.com");
        assert_eq!(stored["tokenEndpoint"], OPENAI_CHATGPT_TOKEN_URL);
        let expires = stored["expires"].as_i64().expect("the expiry is numeric");
        assert!(
            expires >= before_ms + 3_600_000 && expires <= before_ms + 3_600_000 + 5_000,
            "the expiry lands one hour out: {expires} vs {before_ms}"
        );

        let mut auth = AuthStorage::create(&agent);
        assert_eq!(
            auth.get_api_key("openai"),
            Some("chatgpt-access".to_string())
        );
    }

    #[tokio::test]
    async fn a_cancelled_pane_writes_no_credential() {
        let dir = tempfile::tempdir().expect("temp dir");
        let agent = dir.path().join("agent");
        std::fs::create_dir_all(&agent).expect("agent dir");
        let nonce = Arc::new(Mutex::new(None));
        let http = ScriptedHttp {
            nonce: Arc::clone(&nonce),
            calls: Mutex::new(Vec::new()),
        };
        let ui = ScriptedUi {
            nonce,
            cancelled: Arc::new(AtomicBool::new(false)),
        };
        ui.cancelled.store(true, Ordering::Relaxed);
        assert_eq!(
            run_openai_chatgpt_login(&agent, "ChatGPT (Sign in with ChatGPT)", &http, &ui).await,
            ProviderAuthOutcome::Cancelled
        );
        assert!(
            !agent.join("auth.json").exists(),
            "the cancelled flow never wrote a credential"
        );
        assert!(http.calls.lock().unwrap().is_empty());
    }

    #[test]
    fn the_saved_client_id_and_host_id_are_reused() {
        let dir = tempfile::tempdir().expect("temp dir");
        let agent = dir.path().join("agent");
        std::fs::create_dir_all(&agent).expect("agent dir");
        std::fs::write(agent.join(CHATGPT_HOST_ID_FILE), "urn:uuid:existing\n")
            .expect("host id write");
        assert_eq!(load_or_create_host_id(&agent).unwrap(), "urn:uuid:existing");
        assert_eq!(saved_client_id(&agent), None);
        let mut auth = AuthStorage::create(&agent);
        auth.set(
            OPENAI_PROVIDER_ID,
            AuthCredential::Oauth {
                access: "stale".to_string(),
                refresh: Some("r-old".to_string()),
                expires: 1,
                account_id: None,
                enterprise_url: None,
                endpoint: None,
                token_endpoint: None,
                client_id: Some("client_saved".to_string()),
                resource: None,
                issuer: None,
                audience_mode: None,
            },
        );
        assert!(auth.drain_errors().is_empty());
        assert_eq!(saved_client_id(&agent).as_deref(), Some("client_saved"));
    }
}
