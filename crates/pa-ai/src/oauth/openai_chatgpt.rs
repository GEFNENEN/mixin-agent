//! The `Sign in with ChatGPT` OAuth flow (`ChatGPT` plan token sharing, the
//! SIWC client that `OpenCode` v2 uses). The flow registers a dynamic client on
//! first sign-in, binds the callback to a random loopback port, exchanges the
//! code for tokens scoped to `chatgpt.tokens.use.direct`, and calls
//! `api.openai.com/v1` directly. The Codex subscription flow (`openai-codex`)
//! stays in `openai_codex`.

use std::future::Future;
use std::time::Duration;

use base64::Engine as _;
use rand::RngExt;
use serde_json::Value;
use url::Url;

use super::callback::CodexCallbackServer;
use super::pkce::generate_pkce;
use super::{CodexHttp, CodexLoginUi, LOGIN_CANCELLED};

/// The issuer that serves the SIWC authorize, token, and JWKS endpoints.
pub const OPENAI_CHATGPT_AUTH_ISSUER: &str = "https://auth.openai.com";
/// The SIWC authorization endpoint (the Codex flow uses `/oauth/authorize`).
pub const OPENAI_CHATGPT_AUTHORIZE_URL: &str = "https://auth.openai.com/api/accounts/authorize";
/// The SIWC token endpoint (the Codex flow uses `/oauth/token`).
pub const OPENAI_CHATGPT_TOKEN_URL: &str = "https://auth.openai.com/api/accounts/oauth/token";
/// The resource the access token is minted for: the public Responses API.
pub const OPENAI_CHATGPT_RESOURCE: &str = "https://api.openai.com/v1";
/// The scope that lets the client call the API with the `ChatGPT` plan token.
pub const OPENAI_CHATGPT_TOKEN_SHARING_SCOPE: &str = "chatgpt.tokens.use.direct";

const SCOPE: &str = "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct";
/// The placeholder client id `OpenAI` exchanges for a registered client id on
/// the first sign-in (`agent_name_hint` names the app in the consent screen).
const REGISTRATION_CLIENT_ID: &str = "dynamic_agent_client";
const AGENT_NAME: &str = "Prime Agent";
const AUTH_INSTRUCTIONS: &str =
    "Complete authorization in your browser. This window will close automatically.";
const PROMPT_MESSAGE: &str = "Paste the authorization code (or full redirect URL):";
const CANCEL_POLL_INTERVAL: Duration = Duration::from_millis(250);
const LOGIN_TOKEN_TIMEOUT_MS: u64 = 30_000;
const REFRESH_TOKEN_TIMEOUT_MS: u64 = 8_000;
const DEFAULT_EXPIRES_IN: f64 = 3600.0;

/// The persisted SIWC credential: the token pair plus the registered client
/// id (the refresh grant must repeat it) and the expiry in epoch millis.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatGptCredentials {
    pub access: String,
    pub refresh: String,
    /// Wall-clock epoch milliseconds.
    pub expires: i64,
    /// The `OpenAI`-issued client id the tokens belong to.
    pub client_id: String,
}

/// Run the browser sign-in (with the manual paste as the always-available
/// fallback) and return the credentials to persist.
///
/// `saved_client_id` is the client id of an existing connection: reconnects
/// reuse it, and a first sign-in adopts the client id the callback names.
///
/// # Errors
///
/// Returns an error when the login is cancelled ([`LOGIN_CANCELLED`]), the
/// paste mismatches, the callback names an unexpected client, the exchange
/// fails, the tokens lack token sharing, or the ID token is invalid.
pub async fn login_openai_chatgpt(
    http: &dyn CodexHttp,
    ui: &dyn CodexLoginUi,
    host_id: &str,
    saved_client_id: Option<&str>,
) -> Result<ChatGptCredentials, String> {
    if ui.is_cancelled() {
        return Err(LOGIN_CANCELLED.to_string());
    }
    let saved = saved_client_id.filter(|id| !id.is_empty());
    let (verifier, challenge) = generate_pkce();
    let state = random_token();
    let nonce = random_token();
    let callback = CodexCallbackServer::bind("127.0.0.1", 0, &state).await?;
    let Some(port) = callback.port() else {
        callback.shutdown().await;
        return Err("the sign-in callback server did not report a port".to_string());
    };
    let redirect_uri = format!("http://127.0.0.1:{port}/auth/callback");
    let url = authorization_url(&redirect_uri, &challenge, &state, &nonce, saved, host_id);
    ui.on_auth(&url, AUTH_INSTRUCTIONS);

    let result = async {
        let received = wait_for_callback(&callback, ui, &state).await?;
        if ui.is_cancelled() {
            return Err(LOGIN_CANCELLED.to_string());
        }
        if let (Some(saved), Some(returned)) = (saved, received.client_id.as_deref()) {
            if saved != returned {
                return Err(
                    "ChatGPT returned a different client than this connection. Connect again."
                        .to_string(),
                );
            }
        }
        let client_id = saved
            .or(received.client_id.as_deref())
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                "ChatGPT sign-in did not return a client ID. Connect again.".to_string()
            })?
            .to_string();
        let body = form_encode(&[
            ("grant_type", "authorization_code"),
            ("client_id", &client_id),
            ("code", &received.code),
            ("code_verifier", &verifier),
            ("redirect_uri", &redirect_uri),
            ("resource", OPENAI_CHATGPT_RESOURCE),
        ]);
        let tokens = request_tokens(http, &body, "exchange", LOGIN_TOKEN_TIMEOUT_MS).await?;
        let shared = tokens.scope.as_deref().is_some_and(|scope| {
            scope
                .split_whitespace()
                .any(|item| item == OPENAI_CHATGPT_TOKEN_SHARING_SCOPE)
        });
        if !shared {
            return Err(
                "ChatGPT sign-in finished without token sharing. Sign in again and allow token sharing, or connect OpenAI with an API key."
                    .to_string(),
            );
        }
        let id_token = tokens
            .id_token
            .as_deref()
            .ok_or_else(|| "ChatGPT sign-in did not return an ID token.".to_string())?;
        verify_id_token(id_token, &client_id, &nonce)?;
        Ok(ChatGptCredentials {
            access: tokens.access,
            refresh: tokens.refresh,
            expires: tokens.expires,
            client_id,
        })
    }
    .await;
    callback.shutdown().await;
    result
}

/// Refresh an expired SIWC access token. `client_id` must be the registered
/// client id the credential was minted for.
///
/// # Errors
///
/// Returns an error when the token request fails, `OpenAI` answers
/// `invalid_grant` (the session expired or was revoked), or the response is
/// malformed.
pub async fn refresh_openai_chatgpt_token(
    http: &dyn CodexHttp,
    refresh_token: &str,
    client_id: &str,
) -> Result<ChatGptCredentials, String> {
    if client_id.is_empty() {
        return Err(
            "This ChatGPT connection has no registered client ID. Connect again.".to_string(),
        );
    }
    let body = form_encode(&[
        ("grant_type", "refresh_token"),
        ("client_id", client_id),
        ("refresh_token", refresh_token),
        ("resource", OPENAI_CHATGPT_RESOURCE),
    ]);
    let response = http
        .post_form(OPENAI_CHATGPT_TOKEN_URL, &body, REFRESH_TOKEN_TIMEOUT_MS)
        .await
        .map_err(|message| format!("ChatGPT token refresh error: {message}"))?;
    if !(200..300).contains(&response.status) {
        if is_invalid_grant(&response.body) {
            return Err(
                "This ChatGPT sign-in has expired or was revoked. Connect again.".to_string(),
            );
        }
        return Err(format!(
            "ChatGPT token refresh failed (HTTP {})",
            response.status
        ));
    }
    let tokens = parse_token_response(&response.body, "refresh")?;
    Ok(ChatGptCredentials {
        access: tokens.access,
        refresh: tokens.refresh,
        expires: tokens.expires,
        client_id: client_id.to_string(),
    })
}

fn authorization_url(
    redirect_uri: &str,
    challenge: &str,
    state: &str,
    nonce: &str,
    saved_client_id: Option<&str>,
    host_id: &str,
) -> String {
    let mut url =
        Url::parse(OPENAI_CHATGPT_AUTHORIZE_URL).expect("the authorize endpoint is a valid URL");
    {
        let mut query = url.query_pairs_mut();
        query.append_pair(
            "client_id",
            saved_client_id.unwrap_or(REGISTRATION_CLIENT_ID),
        );
        if saved_client_id.is_none() {
            query.append_pair("agent_name_hint", AGENT_NAME);
        }
        query.append_pair("ext_agent_host_id", host_id);
        query.append_pair("response_type", "code");
        query.append_pair("redirect_uri", redirect_uri);
        query.append_pair("scope", SCOPE);
        query.append_pair("resource", OPENAI_CHATGPT_RESOURCE);
        query.append_pair("state", state);
        query.append_pair("nonce", nonce);
        query.append_pair("code_challenge_method", "S256");
        query.append_pair("code_challenge", challenge);
    }
    url.to_string()
}

/// The code + client id from the callback or the manual paste.
struct SignInInput {
    code: String,
    client_id: Option<String>,
}

/// A parsed manual paste: `None` code means the input carried none (so the
/// flow falls back to the prompt).
#[derive(Debug, PartialEq, Eq)]
struct ParsedPaste {
    code: Option<String>,
    client_id: Option<String>,
}

async fn wait_for_callback(
    callback: &CodexCallbackServer,
    ui: &dyn CodexLoginUi,
    state: &str,
) -> Result<SignInInput, String> {
    let manual = ui.on_manual_code_input();
    let manual_available = manual.is_some();
    let manual_answer = async {
        match manual {
            Some(future) => future.await,
            None => std::future::pending::<Option<String>>().await,
        }
    };
    tokio::pin!(manual_answer);
    let wait = callback.wait_for_code();
    tokio::pin!(wait);
    let mut tick = tokio::time::interval(CANCEL_POLL_INTERVAL);
    let raced = loop {
        if ui.is_cancelled() {
            return Err(LOGIN_CANCELLED.to_string());
        }
        tokio::select! {
            _ = tick.tick() => {}
            code = &mut wait => break CallbackOutcome::Callback(code),
            answer = &mut manual_answer => break CallbackOutcome::Manual(answer),
        }
    };
    let pasted: Option<String> = match raced {
        CallbackOutcome::Callback(Some(received)) => {
            return Ok(SignInInput {
                code: received.code,
                client_id: received.client_id,
            });
        }
        // A settled-empty wait means the callback listener is gone.
        CallbackOutcome::Callback(None) => {
            if manual_available {
                match answer_or_cancelled(ui, manual_answer).await {
                    Ok(Some(input)) => Some(input),
                    Ok(None) | Err(_) => return Err(LOGIN_CANCELLED.to_string()),
                }
            } else {
                None
            }
        }
        CallbackOutcome::Manual(None) => return Err(LOGIN_CANCELLED.to_string()),
        CallbackOutcome::Manual(Some(input)) => Some(input),
    };
    if let Some(input) = pasted {
        let parsed = parse_paste(&input, state)?;
        if let Some(code) = parsed.code {
            return Ok(SignInInput {
                code,
                client_id: parsed.client_id,
            });
        }
    }
    let answer = answer_or_cancelled(ui, ui.on_prompt(PROMPT_MESSAGE)).await?;
    let input = answer.ok_or_else(|| LOGIN_CANCELLED.to_string())?;
    let parsed = parse_paste(&input, state)?;
    let code = parsed
        .code
        .ok_or_else(|| "Missing authorization code".to_string())?;
    Ok(SignInInput {
        code,
        client_id: parsed.client_id,
    })
}

enum CallbackOutcome {
    /// The callback result, or `None` on a settled-empty wait.
    Callback(Option<super::callback::CallbackCode>),
    /// The paste input, or `None` when cancelled.
    Manual(Option<String>),
}

/// Await one answer while re-checking the cancel flag: the surface may exit
/// without ever answering.
async fn answer_or_cancelled<T>(
    ui: &dyn CodexLoginUi,
    answer: impl Future<Output = T>,
) -> Result<T, String> {
    tokio::pin!(answer);
    let mut tick = tokio::time::interval(CANCEL_POLL_INTERVAL);
    loop {
        if ui.is_cancelled() {
            return Err(LOGIN_CANCELLED.to_string());
        }
        tokio::select! {
            _ = tick.tick() => {}
            output = &mut answer => return Ok(output),
        }
    }
}

fn parse_paste(input: &str, expected_state: &str) -> Result<ParsedPaste, String> {
    let parsed = parse_authorization_input(input);
    if let Some(error) = parsed.error {
        return Err(format!("ChatGPT sign-in was not completed: {error}"));
    }
    if let Some(echoed) = parsed.state.as_deref() {
        if echoed != expected_state {
            return Err("State mismatch".to_string());
        }
    }
    Ok(ParsedPaste {
        code: parsed.code,
        client_id: parsed.client_id,
    })
}

/// The URL query, a `code#state` fragment, or a bare code. The SIWC flow also
/// reads the `client_id` the dynamic registration returns.
struct RawInput {
    code: Option<String>,
    state: Option<String>,
    client_id: Option<String>,
    error: Option<String>,
}

fn parse_authorization_input(input: &str) -> RawInput {
    let value = input.trim();
    if value.is_empty() {
        return RawInput {
            code: None,
            state: None,
            client_id: None,
            error: None,
        };
    }
    let non_empty = |value: Option<String>| value.filter(|value| !value.is_empty());
    if let Ok(url) = Url::parse(value) {
        let get = |name: &str| {
            non_empty(
                url.query_pairs()
                    .find(|(key, _)| key == name)
                    .map(|(_, value)| value.to_string()),
            )
        };
        return RawInput {
            code: get("code"),
            state: get("state"),
            client_id: get("client_id"),
            error: get("error_description").or_else(|| get("error")),
        };
    }
    if value.contains('#') {
        let mut parts = value.splitn(2, '#');
        let code = parts.next().unwrap_or_default();
        let state = parts.next().unwrap_or_default();
        return RawInput {
            code: non_empty(Some(code.to_string())),
            state: non_empty(Some(state.to_string())),
            client_id: None,
            error: None,
        };
    }
    if value.contains("code=") {
        let get = |name: &str| {
            non_empty(
                url::form_urlencoded::parse(value.as_bytes())
                    .find(|(key, _)| key == name)
                    .map(|(_, value)| value.to_string()),
            )
        };
        return RawInput {
            code: get("code"),
            state: get("state"),
            client_id: get("client_id"),
            error: get("error_description").or_else(|| get("error")),
        };
    }
    RawInput {
        code: non_empty(Some(value.to_string())),
        state: None,
        client_id: None,
        error: None,
    }
}

fn form_encode(params: &[(&str, &str)]) -> String {
    url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(params.iter().copied())
        .finish()
}

struct TokenSuccess {
    access: String,
    refresh: String,
    expires: i64,
    id_token: Option<String>,
    scope: Option<String>,
}

async fn request_tokens(
    http: &dyn CodexHttp,
    body: &str,
    label: &str,
    timeout_ms: u64,
) -> Result<TokenSuccess, String> {
    let response = http
        .post_form(OPENAI_CHATGPT_TOKEN_URL, body, timeout_ms)
        .await
        .map_err(|message| format!("ChatGPT token {label} error: {message}"))?;
    if !(200..300).contains(&response.status) {
        return Err(format!(
            "ChatGPT token {label} failed (HTTP {})",
            response.status
        ));
    }
    parse_token_response(&response.body, label)
}

fn parse_token_response(body: &str, label: &str) -> Result<TokenSuccess, String> {
    let json: Value = serde_json::from_str(body)
        .map_err(|_| format!("ChatGPT token {label} response is not valid JSON"))?;
    // A malformed SUCCESS body can echo credentials back: the errors name the
    // missing field, never the response body.
    let required = |field: &str| -> Result<String, String> {
        json.get(field)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .ok_or_else(|| format!("ChatGPT token {label} response missing field: {field}"))
    };
    let access = required("access_token")?;
    let refresh = required("refresh_token")?;
    let expires_in = json
        .get("expires_in")
        .and_then(Value::as_f64)
        .unwrap_or(DEFAULT_EXPIRES_IN);
    if !expires_in.is_finite() {
        return Err(format!(
            "ChatGPT token {label} response missing field: expires_in"
        ));
    }
    #[allow(clippy::cast_possible_truncation)]
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(i64::MAX, |elapsed| elapsed.as_millis() as i64);
    // Saturating: an oversized `expires_in` cannot overflow the sum.
    #[allow(clippy::cast_possible_truncation)]
    let expires = now.saturating_add((expires_in * 1000.0) as i64);
    Ok(TokenSuccess {
        access,
        refresh,
        expires,
        id_token: json
            .get("id_token")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string),
        scope: json
            .get("scope")
            .and_then(Value::as_str)
            .map(str::to_string),
    })
}

fn is_invalid_grant(body: &str) -> bool {
    serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|json| {
            json.get("error")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .is_some_and(|error| error == "invalid_grant")
}

fn verify_id_token(token: &str, client_id: &str, nonce: &str) -> Result<(), String> {
    let invalid = || "ChatGPT sign-in returned an invalid ID token.".to_string();
    let payload = decode_jwt_payload(token).ok_or_else(invalid)?;
    if payload.get("iss").and_then(Value::as_str) != Some(OPENAI_CHATGPT_AUTH_ISSUER) {
        return Err(invalid());
    }
    let audience_ok = match payload.get("aud") {
        Some(Value::String(audience)) => audience == client_id,
        Some(Value::Array(audiences)) => audiences
            .iter()
            .any(|value| value.as_str() == Some(client_id)),
        _ => false,
    };
    if !audience_ok {
        return Err(invalid());
    }
    let subject_ok = payload
        .get("sub")
        .and_then(Value::as_str)
        .is_some_and(|subject| !subject.trim().is_empty());
    if !subject_ok {
        return Err(invalid());
    }
    if payload.get("nonce").and_then(Value::as_str) != Some(nonce) {
        return Err(invalid());
    }
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_secs_f64());
    let Some(expires_at) = payload.get("exp").and_then(Value::as_f64) else {
        return Err(invalid());
    };
    if expires_at <= now_secs {
        return Err(invalid());
    }
    Ok(())
}

/// Decode the ID token's claims without a signature check: the token arrives
/// straight from the token endpoint over TLS, and the flow verifies the
/// issuer, audience, nonce, subject, and expiry like the `OpenCode` client.
fn decode_jwt_payload(token: &str) -> Option<Value> {
    let mut segments = token.split('.');
    let _header = segments.next()?;
    let payload = segments.next()?;
    let _signature = segments.next()?;
    if segments.next().is_some() {
        return None;
    }
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload.as_bytes())
        .ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn random_token() -> String {
    let mut bytes = [0u8; 32];
    rand::rng().fill(&mut bytes[..]);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use serde_json::json;

    use super::super::CodexHttpResponse;

    const ISSUED_CLIENT: &str = "client_issued";

    fn base64url(bytes: &[u8]) -> String {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
    }

    fn first_param(body: &str, name: &str) -> String {
        url::form_urlencoded::parse(body.as_bytes())
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.to_string())
            .unwrap_or_default()
    }

    fn param(url: &str, name: &str) -> Option<String> {
        Url::parse(url)
            .ok()?
            .query_pairs()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.to_string())
    }

    struct ScriptedHttp {
        nonce: Arc<Mutex<Option<String>>>,
        audience: String,
        scope: Option<String>,
        bad_nonce: bool,
        static_response: Option<(u16, String)>,
        bodies: Mutex<Vec<String>>,
    }

    impl ScriptedHttp {
        fn login(nonce: Arc<Mutex<Option<String>>>) -> Self {
            ScriptedHttp {
                nonce,
                audience: ISSUED_CLIENT.to_string(),
                scope: Some(SCOPE.to_string()),
                bad_nonce: false,
                static_response: None,
                bodies: Mutex::new(Vec::new()),
            }
        }

        fn refresh(status: u16, body: &str) -> Self {
            ScriptedHttp {
                nonce: Arc::new(Mutex::new(None)),
                audience: String::new(),
                scope: None,
                bad_nonce: false,
                static_response: Some((status, body.to_string())),
                bodies: Mutex::new(Vec::new()),
            }
        }

        fn bodies(&self) -> Vec<String> {
            self.bodies.lock().unwrap().clone()
        }
    }

    impl CodexHttp for ScriptedHttp {
        fn post_form<'a>(
            &'a self,
            url: &'a str,
            body: &'a str,
            _timeout_ms: u64,
        ) -> Pin<Box<dyn Future<Output = Result<CodexHttpResponse, String>> + Send + 'a>> {
            self.bodies.lock().unwrap().push(body.to_string());
            if url != OPENAI_CHATGPT_TOKEN_URL {
                return Box::pin(async move { Err(format!("unexpected url {url}")) });
            }
            let response = if let Some((status, body)) = &self.static_response {
                CodexHttpResponse {
                    status: *status,
                    body: body.clone(),
                }
            } else {
                let mut nonce = self.nonce.lock().unwrap().clone().unwrap_or_default();
                if self.bad_nonce {
                    nonce = "not-the-nonce".to_string();
                }
                let payload = json!({
                    "iss": OPENAI_CHATGPT_AUTH_ISSUER,
                    "aud": self.audience,
                    "nonce": nonce,
                    "sub": "user-1",
                    "exp": 4_000_000_000i64,
                });
                let id_token = format!(
                    "{}.{}.not-a-signature",
                    base64url(br#"{"alg":"RS256"}"#),
                    base64url(payload.to_string().as_bytes()),
                );
                let mut response = json!({
                    "access_token": "chatgpt-access",
                    "refresh_token": "chatgpt-refresh",
                    "expires_in": 3600,
                    "id_token": id_token,
                });
                if let Some(scope) = &self.scope {
                    response["scope"] = json!(scope);
                }
                CodexHttpResponse {
                    status: 200,
                    body: response.to_string(),
                }
            };
            Box::pin(async move { Ok(response) })
        }
    }

    struct ScriptedUi {
        auth_url: Mutex<Option<String>>,
        nonce: Arc<Mutex<Option<String>>>,
        manual: Option<String>,
        cancelled: Arc<AtomicBool>,
        cancel_on_auth: bool,
    }

    impl ScriptedUi {
        fn manual(input: &str, nonce: Arc<Mutex<Option<String>>>) -> Self {
            ScriptedUi {
                auth_url: Mutex::new(None),
                nonce,
                manual: Some(input.to_string()),
                cancelled: Arc::new(AtomicBool::new(false)),
                cancel_on_auth: false,
            }
        }

        fn captured_url(&self) -> String {
            self.auth_url
                .lock()
                .unwrap()
                .clone()
                .expect("the flow presented its url")
        }
    }

    impl CodexLoginUi for ScriptedUi {
        fn on_auth(&self, url: &str, _instructions: &str) {
            *self.auth_url.lock().unwrap() = Some(url.to_string());
            if let Some(nonce) = param(url, "nonce") {
                *self.nonce.lock().unwrap() = Some(nonce);
            }
            if self.cancel_on_auth {
                self.cancelled.store(true, Ordering::Relaxed);
            }
        }

        fn on_manual_code_input(
            &self,
        ) -> Option<Pin<Box<dyn Future<Output = Option<String>> + Send>>> {
            self.manual.as_ref().map(|input| {
                let input = input.clone();
                Box::pin(async move { Some(input) })
                    as Pin<Box<dyn Future<Output = Option<String>> + Send>>
            })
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
    async fn the_sign_in_url_carries_the_token_sharing_parameters_and_exchanges_the_code() {
        let nonce = Arc::new(Mutex::new(None));
        let http = ScriptedHttp::login(Arc::clone(&nonce));
        let ui = ScriptedUi::manual(
            "http://127.0.0.1:9/auth/callback?code=the-code&client_id=client_issued",
            Arc::clone(&nonce),
        );
        let credentials = login_openai_chatgpt(&http, &ui, "urn:uuid:host-1", None)
            .await
            .unwrap();
        let url = ui.captured_url();
        assert_eq!(
            url.split('?').next(),
            Some(OPENAI_CHATGPT_AUTHORIZE_URL),
            "{url}"
        );
        assert_eq!(
            param(&url, "client_id").as_deref(),
            Some("dynamic_agent_client")
        );
        assert_eq!(
            param(&url, "agent_name_hint").as_deref(),
            Some("Prime Agent")
        );
        assert_eq!(
            param(&url, "ext_agent_host_id").as_deref(),
            Some("urn:uuid:host-1")
        );
        assert_eq!(param(&url, "response_type").as_deref(), Some("code"));
        let redirect = param(&url, "redirect_uri").unwrap();
        assert!(redirect.starts_with("http://127.0.0.1:"), "{redirect}");
        assert!(redirect.ends_with("/auth/callback"), "{redirect}");
        assert_eq!(
            param(&url, "scope").as_deref(),
            Some("openid profile email offline_access resource.invoke chatgpt.tokens.use.direct")
        );
        assert_eq!(
            param(&url, "resource").as_deref(),
            Some("https://api.openai.com/v1")
        );
        assert_eq!(
            param(&url, "code_challenge_method").as_deref(),
            Some("S256")
        );
        assert!(param(&url, "code_challenge").is_some_and(|value| !value.is_empty()));
        assert!(param(&url, "state").is_some_and(|value| !value.is_empty()));
        assert!(param(&url, "nonce").is_some_and(|value| !value.is_empty()));
        assert_eq!(param(&url, "login_hint"), None);
        assert_eq!(param(&url, "force_reconsent"), None);

        let bodies = http.bodies();
        assert_eq!(bodies.len(), 1);
        let body = &bodies[0];
        assert_eq!(first_param(body, "grant_type"), "authorization_code");
        assert_eq!(first_param(body, "client_id"), "client_issued");
        assert_eq!(first_param(body, "code"), "the-code");
        assert_eq!(first_param(body, "redirect_uri"), redirect);
        assert_eq!(first_param(body, "resource"), OPENAI_CHATGPT_RESOURCE);
        assert_eq!(first_param(body, "code_verifier").len(), 43);
        assert_eq!(credentials.access, "chatgpt-access");
        assert_eq!(credentials.refresh, "chatgpt-refresh");
        assert_eq!(credentials.client_id, "client_issued");
        assert!(credentials.expires > 0);
    }

    #[tokio::test]
    async fn a_saved_client_is_reused_without_the_registration_hint() {
        let nonce = Arc::new(Mutex::new(None));
        let mut http = ScriptedHttp::login(Arc::clone(&nonce));
        http.audience = "client_saved".to_string();
        let ui = ScriptedUi::manual(
            "http://127.0.0.1:9/auth/callback?code=the-code",
            Arc::clone(&nonce),
        );
        let credentials = login_openai_chatgpt(&http, &ui, "urn:uuid:host-1", Some("client_saved"))
            .await
            .unwrap();
        let url = ui.captured_url();
        assert_eq!(param(&url, "client_id").as_deref(), Some("client_saved"));
        assert_eq!(param(&url, "agent_name_hint"), None);
        assert_eq!(credentials.client_id, "client_saved");
        assert_eq!(first_param(&http.bodies()[0], "client_id"), "client_saved");
    }

    #[tokio::test]
    async fn a_different_returned_client_fails_before_the_exchange() {
        let nonce = Arc::new(Mutex::new(None));
        let http = ScriptedHttp::login(Arc::clone(&nonce));
        let ui = ScriptedUi::manual(
            "http://127.0.0.1:9/auth/callback?code=the-code&client_id=client_other",
            Arc::clone(&nonce),
        );
        let error = login_openai_chatgpt(&http, &ui, "urn:uuid:host-1", Some("client_saved"))
            .await
            .unwrap_err();
        assert_eq!(
            error,
            "ChatGPT returned a different client than this connection. Connect again."
        );
        assert!(http.bodies().is_empty());
    }

    #[tokio::test]
    async fn tokens_without_token_sharing_fail_the_sign_in() {
        let nonce = Arc::new(Mutex::new(None));
        let mut http = ScriptedHttp::login(Arc::clone(&nonce));
        http.scope = Some("openid profile email".to_string());
        let ui = ScriptedUi::manual(
            "http://127.0.0.1:9/auth/callback?code=the-code&client_id=client_issued",
            Arc::clone(&nonce),
        );
        let error = login_openai_chatgpt(&http, &ui, "urn:uuid:host-1", None)
            .await
            .unwrap_err();
        assert_eq!(
            error,
            "ChatGPT sign-in finished without token sharing. Sign in again and allow token sharing, or connect OpenAI with an API key."
        );
    }

    #[tokio::test]
    async fn an_id_token_with_the_wrong_nonce_fails_the_sign_in() {
        let nonce = Arc::new(Mutex::new(None));
        let mut http = ScriptedHttp::login(Arc::clone(&nonce));
        http.bad_nonce = true;
        let ui = ScriptedUi::manual(
            "http://127.0.0.1:9/auth/callback?code=the-code&client_id=client_issued",
            Arc::clone(&nonce),
        );
        let error = login_openai_chatgpt(&http, &ui, "urn:uuid:host-1", None)
            .await
            .unwrap_err();
        assert_eq!(error, "ChatGPT sign-in returned an invalid ID token.");
    }

    #[tokio::test]
    async fn the_refresh_body_matches_the_grant_and_keeps_the_client() {
        let http = ScriptedHttp::refresh(
            200,
            &json!({
                "access_token": "fresh-access",
                "refresh_token": "fresh-refresh",
                "expires_in": 7200,
            })
            .to_string(),
        );
        let credentials = refresh_openai_chatgpt_token(&http, "old-refresh", "client_saved")
            .await
            .unwrap();
        assert_eq!(credentials.access, "fresh-access");
        assert_eq!(credentials.refresh, "fresh-refresh");
        assert_eq!(credentials.client_id, "client_saved");
        assert!(credentials.expires > 0);
        let bodies = http.bodies();
        assert_eq!(bodies.len(), 1);
        let body = &bodies[0];
        assert_eq!(first_param(body, "grant_type"), "refresh_token");
        assert_eq!(first_param(body, "client_id"), "client_saved");
        assert_eq!(first_param(body, "refresh_token"), "old-refresh");
        assert_eq!(first_param(body, "resource"), OPENAI_CHATGPT_RESOURCE);
    }

    #[tokio::test]
    async fn an_invalid_grant_refresh_reports_the_reconnect_error() {
        let http = ScriptedHttp::refresh(400, r#"{"error":"invalid_grant"}"#);
        let error = refresh_openai_chatgpt_token(&http, "r-old", "client_saved")
            .await
            .unwrap_err();
        assert_eq!(
            error,
            "This ChatGPT sign-in has expired or was revoked. Connect again."
        );
        let other = ScriptedHttp::refresh(500, "");
        let error = refresh_openai_chatgpt_token(&other, "r-old", "client_saved")
            .await
            .unwrap_err();
        assert_eq!(error, "ChatGPT token refresh failed (HTTP 500)");
    }

    #[test]
    fn a_state_mismatch_and_authorization_errors_fail_the_paste() {
        assert_eq!(
            parse_paste(
                "http://127.0.0.1/auth/callback?code=abc&state=not-ours",
                "ours"
            )
            .unwrap_err(),
            "State mismatch"
        );
        assert_eq!(
            parse_paste(
                "http://127.0.0.1/auth/callback?error=access_denied&error_description=User+denied",
                "ours"
            )
            .unwrap_err(),
            "ChatGPT sign-in was not completed: User denied"
        );
        let parsed = parse_paste("code=abc&client_id=client_issued", "ours").unwrap();
        assert_eq!(parsed.code.as_deref(), Some("abc"));
        assert_eq!(parsed.client_id.as_deref(), Some("client_issued"));
        assert!(
            parse_paste("http://127.0.0.1/auth/callback?state=ours", "ours")
                .unwrap()
                .code
                .is_none()
        );
    }

    #[tokio::test]
    async fn a_cancelled_surface_ends_the_login_without_exchanging() {
        let nonce = Arc::new(Mutex::new(None));
        let http = ScriptedHttp::login(Arc::clone(&nonce));
        let mut ui = ScriptedUi::manual(
            "http://127.0.0.1:9/auth/callback?code=the-code&client_id=client_issued",
            Arc::clone(&nonce),
        );
        ui.cancel_on_auth = true;
        let error = login_openai_chatgpt(&http, &ui, "urn:uuid:host-1", None)
            .await
            .unwrap_err();
        assert_eq!(error, LOGIN_CANCELLED);
        assert!(http.bodies().is_empty());
    }
}
