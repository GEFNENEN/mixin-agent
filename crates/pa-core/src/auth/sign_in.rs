//! Shared persistence for the `ChatGPT` and Codex subscription sign-ins: the
//! host id the dynamic client registration binds to, the saved `client_id`
//! lookup, and the exact credential writes under `openai` and `openai-codex`.

use std::path::Path;

use pa_ai::oauth::{OPENAI_CHATGPT_AUTH_ISSUER, OPENAI_CHATGPT_RESOURCE, OPENAI_CHATGPT_TOKEN_URL};

use super::manager::AuthStorage;
use super::provider_oauth::{OPENAI_CODEX_PROVIDER_ID, OPENAI_PROVIDER_ID};
use super::storage::parse_storage_data;
use super::types::AuthCredential;

/// The file that carries the `urn:uuid:` host id the sign-in registration
/// binds to, shared by every `ChatGPT` sign-in on this install.
pub const CHATGPT_HOST_ID_FILE: &str = "chatgpt-agent-host-id";

/// The persisted `urn:uuid:` host id; the first sign-in on an install mints
/// and writes one so later sign-ins reuse the same registration host.
///
/// # Errors
///
/// Returns an error when the agent directory or the host id file cannot be
/// created or written.
pub fn load_or_create_chatgpt_host_id(agent_dir: &Path) -> Result<String, String> {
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
#[must_use]
pub fn saved_chatgpt_client_id(agent_dir: &Path) -> Option<String> {
    let content = std::fs::read_to_string(agent_dir.join("auth.json")).ok()?;
    let data = parse_storage_data(Some(&content)).ok()?;
    match data.credential(OPENAI_PROVIDER_ID) {
        Some(AuthCredential::Oauth {
            client_id: Some(client_id),
            ..
        }) if !client_id.is_empty() => Some(client_id),
        _ => None,
    }
}

/// Store the `Sign in with ChatGPT` OAuth credential under `openai`.
///
/// # Errors
///
/// Returns the auth storage error when the credential could not be saved.
pub fn store_openai_chatgpt_credential(
    agent_dir: &Path,
    access: &str,
    refresh: &str,
    expires: i64,
    client_id: &str,
) -> Result<(), String> {
    let mut auth = AuthStorage::create(agent_dir);
    auth.set(
        OPENAI_PROVIDER_ID,
        AuthCredential::Oauth {
            access: access.to_string(),
            refresh: Some(refresh.to_string()),
            expires,
            account_id: None,
            enterprise_url: None,
            endpoint: None,
            token_endpoint: Some(OPENAI_CHATGPT_TOKEN_URL.to_string()),
            client_id: Some(client_id.to_string()),
            resource: Some(OPENAI_CHATGPT_RESOURCE.to_string()),
            issuer: Some(OPENAI_CHATGPT_AUTH_ISSUER.to_string()),
            audience_mode: None,
        },
    );
    match auth.drain_errors().pop() {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// Store the Codex Subscription OAuth credential under `openai-codex`.
///
/// # Errors
///
/// Returns the auth storage error when the credential could not be saved.
pub fn store_openai_codex_credential(
    agent_dir: &Path,
    access: &str,
    refresh: &str,
    expires: i64,
    account_id: &str,
) -> Result<(), String> {
    let mut auth = AuthStorage::create(agent_dir);
    auth.set(
        OPENAI_CODEX_PROVIDER_ID,
        AuthCredential::Oauth {
            access: access.to_string(),
            refresh: Some(refresh.to_string()),
            expires,
            account_id: Some(account_id.to_string()),
            enterprise_url: None,
            endpoint: None,
            token_endpoint: None,
            client_id: None,
            resource: None,
            issuer: None,
            audience_mode: None,
        },
    );
    match auth.drain_errors().pop() {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_saved_client_id_and_host_id_are_reused() {
        let dir = tempfile::tempdir().expect("temp dir");
        let agent = dir.path().join("agent");
        std::fs::create_dir_all(&agent).expect("agent dir");
        std::fs::write(agent.join(CHATGPT_HOST_ID_FILE), "urn:uuid:existing\n")
            .expect("host id write");
        assert_eq!(
            load_or_create_chatgpt_host_id(&agent).unwrap(),
            "urn:uuid:existing"
        );
        assert_eq!(saved_chatgpt_client_id(&agent), None);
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
        assert_eq!(
            saved_chatgpt_client_id(&agent).as_deref(),
            Some("client_saved")
        );
    }

    #[test]
    fn the_first_sign_in_mints_a_host_id() {
        let dir = tempfile::tempdir().expect("temp dir");
        let agent = dir.path().join("agent");
        let host_id = load_or_create_chatgpt_host_id(&agent).unwrap();
        assert!(host_id.starts_with("urn:uuid:"), "{host_id}");
        let stored = std::fs::read_to_string(agent.join(CHATGPT_HOST_ID_FILE)).unwrap();
        assert_eq!(stored, host_id);
        assert_eq!(load_or_create_chatgpt_host_id(&agent).unwrap(), host_id);
    }
}
