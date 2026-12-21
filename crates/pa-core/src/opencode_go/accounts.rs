//! Durable `OpenCode Go` account catalog.
//!
//! `auth.json` stays the request credential. This file is the directory of
//! selectable keys at `<agent-dir>/opencode-go-accounts.json`. Every mutation
//! takes the same cross-process lock as the rest of the daemon's durable stores
//! and writes through a private atomic rename.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::platform::lock_dir::LockDir;
use crate::settings::storage::{atomic_write_with, AtomicWriteOptions};

const FILE_VERSION: u8 = 1;
pub const MAX_ACCOUNTS: usize = 20;
pub const MAX_NAME_CHARS: usize = 64;
pub const MAX_KEY_BYTES: usize = 8 * 1024;
const LOCK_STALE: Duration = Duration::from_secs(10);

/// One selectable `OpenCode Go` key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenCodeGoAccount {
    pub id: String,
    pub name: String,
    pub key: String,
    pub created_at: u64,
    pub updated_at: u64,
}

/// Durable account catalog. The in-memory list mirrors the last successful
/// read/write; every mutation re-reads the disk state under the lock first.
#[derive(Debug)]
pub struct OpenCodeGoAccountStore {
    path: PathBuf,
    accounts: Vec<OpenCodeGoAccount>,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_millis() as u64)
        .unwrap_or_default()
}

fn valid_id(id: &str) -> bool {
    id.len() == 8 && id.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn validate_name(name: &str) -> Result<String> {
    let name = name.trim();
    let chars = name.chars().count();
    if chars == 0 {
        bail!("Account name is empty");
    }
    if chars > MAX_NAME_CHARS {
        bail!("Account name is longer than {MAX_NAME_CHARS} characters");
    }
    if name.chars().any(char::is_control) {
        bail!("Account name contains a control character");
    }
    Ok(name.to_string())
}

fn validate_key(key: &str) -> Result<String> {
    let key = key.trim();
    if key.is_empty() {
        bail!("API key is empty");
    }
    if key.len() > MAX_KEY_BYTES {
        bail!("API key is longer than {MAX_KEY_BYTES} bytes");
    }
    if key
        .chars()
        .any(|character| character == '\r' || character == '\n')
    {
        bail!("API key contains a line break");
    }
    Ok(key.to_string())
}

fn account_valid(account: &OpenCodeGoAccount) -> bool {
    valid_id(&account.id)
        && validate_name(&account.name).is_ok()
        && validate_key(&account.key).is_ok()
        && account.created_at > 0
        && account.updated_at > 0
}

/// Read the catalog, dropping structurally invalid entries. A missing or
/// unreadable file is an empty catalog; a different version is also empty.
fn read_accounts(path: &Path) -> Vec<OpenCodeGoAccount> {
    let Ok(content) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    let Ok(root) = serde_json::from_str::<serde_json::Value>(&content) else {
        return Vec::new();
    };
    if root.get("version").and_then(serde_json::Value::as_u64) != Some(u64::from(FILE_VERSION)) {
        return Vec::new();
    }
    let Some(entries) = root.get("accounts").and_then(serde_json::Value::as_array) else {
        return Vec::new();
    };
    let mut ids = HashSet::new();
    let mut keys = HashSet::new();
    let mut accounts = Vec::new();
    for entry in entries {
        let Ok(account) = serde_json::from_value::<OpenCodeGoAccount>(entry.clone()) else {
            continue;
        };
        if !account_valid(&account) {
            continue;
        }
        if !ids.insert(account.id.clone()) || !keys.insert(account.key.clone()) {
            continue;
        }
        accounts.push(account);
        if accounts.len() >= MAX_ACCOUNTS {
            break;
        }
    }
    accounts
}

fn write_accounts(path: &Path, accounts: &[OpenCodeGoAccount]) -> Result<()> {
    let doc = serde_json::json!({
        "version": FILE_VERSION,
        "accounts": accounts,
    });
    atomic_write_with(
        path,
        &serde_json::to_string_pretty(&doc)?,
        AtomicWriteOptions { fsync: true },
    )
    .context("write OpenCode Go account catalog")
}

impl OpenCodeGoAccountStore {
    /// Open `<agent-dir>/opencode-go-accounts.json` and load the current state.
    pub fn open(agent_dir: impl AsRef<Path>) -> Self {
        let path = agent_dir.as_ref().join("opencode-go-accounts.json");
        Self {
            accounts: read_accounts(&path),
            path,
        }
    }

    /// In-memory store (tests and embedded hosts).
    #[must_use]
    pub fn in_memory() -> Self {
        Self {
            path: PathBuf::new(),
            accounts: Vec::new(),
        }
    }

    /// The catalog in display order.
    #[must_use]
    pub fn accounts(&self) -> &[OpenCodeGoAccount] {
        &self.accounts
    }

    /// Find an account by id.
    #[must_use]
    pub fn get(&self, id: &str) -> Option<&OpenCodeGoAccount> {
        self.accounts.iter().find(|account| account.id == id)
    }

    /// Find the account whose stored key is exactly `key`.
    #[must_use]
    pub fn find_key(&self, key: &str) -> Option<&OpenCodeGoAccount> {
        self.accounts.iter().find(|account| account.key == key)
    }

    /// Add one account. The caller decides whether its key also becomes the
    /// request default; this store only records the catalog entry.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid name/key, a duplicate name/key, or a
    /// catalog already at [`MAX_ACCOUNTS`].
    pub fn add(&mut self, name: &str, key: &str) -> Result<OpenCodeGoAccount> {
        let name = validate_name(name)?;
        let key = validate_key(key)?;
        self.with_disk_state(|accounts| {
            if accounts.len() >= MAX_ACCOUNTS {
                bail!("OpenCode Go account limit is {MAX_ACCOUNTS}");
            }
            if accounts.iter().any(|account| account.key == key) {
                bail!("This API key is already saved");
            }
            if accounts
                .iter()
                .any(|account| account.name.eq_ignore_ascii_case(&name))
            {
                bail!("An account named {name} already exists");
            }
            let account = OpenCodeGoAccount {
                id: new_id(accounts),
                name,
                key,
                created_at: now_ms(),
                updated_at: now_ms(),
            };
            accounts.push(account.clone());
            Ok(account)
        })
    }

    /// Import the current `auth.json` key as a catalog entry. An already-listed
    /// key returns its existing account unchanged.
    ///
    /// # Errors
    ///
    /// Returns an error when the name/key is invalid or the catalog is full.
    pub fn import_current(&mut self, name: Option<&str>, key: &str) -> Result<OpenCodeGoAccount> {
        if let Some(existing) = self.find_key(key) {
            return Ok(existing.clone());
        }
        self.add(name.unwrap_or("Current key"), key)
    }

    /// Rename one account.
    ///
    /// # Errors
    ///
    /// Returns an error for an unknown id, invalid/duplicate name.
    pub fn rename(&mut self, id: &str, name: &str) -> Result<OpenCodeGoAccount> {
        let name = validate_name(name)?;
        self.with_disk_state(|accounts| {
            if accounts
                .iter()
                .any(|account| account.id != id && account.name.eq_ignore_ascii_case(&name))
            {
                bail!("An account named {name} already exists");
            }
            let account = accounts
                .iter_mut()
                .find(|account| account.id == id)
                .with_context(|| format!("Unknown OpenCode Go account: {id}"))?;
            account.name = name;
            account.updated_at = now_ms();
            Ok(account.clone())
        })
    }

    /// Remove one account and return the removed record.
    ///
    /// # Errors
    ///
    /// Returns an error for an unknown id.
    pub fn remove(&mut self, id: &str) -> Result<OpenCodeGoAccount> {
        self.with_disk_state(|accounts| {
            let index = accounts
                .iter()
                .position(|account| account.id == id)
                .with_context(|| format!("Unknown OpenCode Go account: {id}"))?;
            Ok(accounts.remove(index))
        })
    }

    fn with_disk_state<T>(
        &mut self,
        change: impl FnOnce(&mut Vec<OpenCodeGoAccount>) -> Result<T>,
    ) -> Result<T> {
        if self.path.as_os_str().is_empty() {
            return change(&mut self.accounts);
        }
        let lock = LockDir::acquire(&self.path, LOCK_STALE)
            .map_err(|error| anyhow::anyhow!("OpenCode Go account catalog lock: {error}"))?;
        let mut accounts = read_accounts(&self.path);
        let result = change(&mut accounts)?;
        write_accounts(&self.path, &accounts)?;
        drop(lock);
        self.accounts = accounts;
        Ok(result)
    }
}

fn new_id(accounts: &[OpenCodeGoAccount]) -> String {
    for _ in 0..32 {
        let id = uuid::Uuid::new_v4().simple().to_string();
        let id = id[..8].to_string();
        if !accounts.iter().any(|account| account.id == id) {
            return id;
        }
    }
    // The id has 32 bits of entropy; a full catalog plus 32 collisions is
    // already astronomically unlikely. Keep the contract total rather than
    // panicking on a corrupt file.
    let fallback = now_ms().to_string();
    fallback[fallback.len().saturating_sub(8)..].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> (tempfile::TempDir, OpenCodeGoAccountStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = OpenCodeGoAccountStore::open(dir.path());
        (dir, store)
    }

    #[test]
    fn add_rename_remove_and_reload() {
        let (dir, mut store) = store();
        let account = store.add("Personal", "sk-personal").unwrap();
        assert_eq!(account.id.len(), 8);
        assert_eq!(store.accounts().len(), 1);
        assert_eq!(store.get(&account.id).unwrap().name, "Personal");

        store.rename(&account.id, "Work").unwrap();
        let reopened = OpenCodeGoAccountStore::open(dir.path());
        assert_eq!(reopened.accounts()[0].name, "Work");
        assert_eq!(reopened.accounts()[0].key, "sk-personal");

        let removed = store.remove(&account.id).unwrap();
        assert_eq!(removed.id, account.id);
        assert!(OpenCodeGoAccountStore::open(dir.path())
            .accounts()
            .is_empty());
    }

    #[test]
    fn duplicate_name_and_key_are_rejected() {
        let (_dir, mut store) = store();
        store.add("Personal", "sk-one").unwrap();
        assert!(store.add("personal", "sk-two").is_err());
        assert!(store.add("Other", "sk-one").is_err());
        assert_eq!(store.accounts().len(), 1);
    }

    #[test]
    fn import_current_is_idempotent() {
        let (_dir, mut store) = store();
        let first = store.import_current(None, "sk-current").unwrap();
        assert_eq!(first.name, "Current key");
        let second = store.import_current(Some("Renamed"), "sk-current").unwrap();
        assert_eq!(second.id, first.id);
        assert_eq!(store.accounts().len(), 1);
    }

    #[test]
    fn corrupt_entries_are_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("opencode-go-accounts.json");
        std::fs::write(
            &path,
            serde_json::json!({
                "version": 1,
                "accounts": [
                    {"id": "abcd1234", "name": "Good", "key": "sk-good", "createdAt": 1, "updatedAt": 1},
                    {"id": "bad", "name": "Bad", "key": "sk-bad", "createdAt": 1, "updatedAt": 1},
                    {"id": "abcd1235", "name": "", "key": "sk-empty", "createdAt": 1, "updatedAt": 1}
                ]
            })
            .to_string(),
        )
        .unwrap();
        let store = OpenCodeGoAccountStore::open(dir.path());
        assert_eq!(store.accounts().len(), 1);
        assert_eq!(store.accounts()[0].name, "Good");
    }

    #[test]
    fn invalid_name_and_key_are_rejected() {
        let (_dir, mut store) = store();
        assert!(store.add("", "sk-key").is_err());
        assert!(store
            .add("x".repeat(MAX_NAME_CHARS + 1).as_str(), "sk-key")
            .is_err());
        assert!(store.add("Name", "").is_err());
        assert!(store.add("Name", "sk-\nkey").is_err());
        assert!(store.add("Name", &"x".repeat(MAX_KEY_BYTES + 1)).is_err());
    }
}
