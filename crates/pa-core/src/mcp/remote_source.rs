//! The remote plugins-catalog snapshot source for resolution: the validated last-good
//! disk cache the fetch lane writes, else the packaged bundled snapshot, else nothing.
//! Read-only and fail-closed; the snapshot must belong to THIS catalog url and public
//! scope and serves at ANY age (last-good).

use std::path::Path;

use serde::Deserialize;

use super::catalog_schema::{parse_plugins_catalog, PluginsCatalog};
use pa_models::cache::PUBLIC_SCOPE;
use pa_models::fetch::MCP_SERVICE_CATALOG_URL;

/// The validated last-good disk cache the fetch lane writes; the plugins
/// side only reads it.
pub const PLUGINS_CACHE_FILE: &str = "mcp-service-catalog.v2.json";

/// The snapshot envelope the fetch lane writes atomically: `url`, `scope`, `fetchedAt`, and the
/// catalog document as `payload`.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SnapshotEnvelope {
    url: String,
    scope: String,
    fetched_at: f64,
    payload: serde_json::Value,
}

/// The validated catalog inside one snapshot file, when the file is a well-formed snapshot of THIS
/// catalog: the url and scope must match and the payload must parse.
fn snapshot_catalog(bytes: &[u8]) -> Option<PluginsCatalog> {
    let envelope: SnapshotEnvelope = serde_json::from_slice(bytes).ok()?;
    if envelope.url != MCP_SERVICE_CATALOG_URL
        || envelope.scope != PUBLIC_SCOPE
        || !envelope.fetched_at.is_finite()
    {
        return None;
    }
    let payload = serde_json::to_vec(&envelope.payload).ok()?;
    parse_plugins_catalog(&payload).ok()
}

/// Read the best available remote snapshot (the validated disk cache, then the bundled asset).
/// Every parse error yields `None`.
pub fn remote_plugins_snapshot(agent_dir: &Path) -> Option<PluginsCatalog> {
    cache_plugins_snapshot(agent_dir).or_else(bundled_plugins_snapshot)
}

/// The validated last-good disk cache: the fetch lane's write target inside the agent dir. The
/// packaged bundle is deliberately NOT part of this read. (The TS layout's parent-of-agent-dir
/// candidates would resolve to `$HOME` now that the agent dir is flat — `~/.mixin-agent` — so
/// nothing beside it is read.)
fn cache_plugins_snapshot(agent_dir: &Path) -> Option<PluginsCatalog> {
    let bytes = std::fs::read(agent_dir.join(PLUGINS_CACHE_FILE)).ok()?;
    snapshot_catalog(&bytes)
}

/// The packaged bundled snapshot (`PI_PACKAGE_DIR` override included): the build-time asset the
/// packer ships beside the executable, read through the fetch lane's asset reader.
pub fn bundled_plugins_snapshot() -> Option<PluginsCatalog> {
    let assets = pa_models::bundled::BundledAssets::at_package_root();
    let raw = assets.read_mcp_services()?;
    parse_plugins_catalog(raw.as_bytes()).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The real shipped catalog fixture (the same payload the fetch lane
    /// caches), wrapped in the fetch lane's snapshot envelope.
    fn snapshot_file(entries: &serde_json::Value) -> Vec<u8> {
        let snapshot = serde_json::json!({
            "url": MCP_SERVICE_CATALOG_URL,
            "scope": PUBLIC_SCOPE,
            "fetchedAt": 1_790_082_036_135_u64,
            "etag": "W/\"abc\"",
            "payload": {
                "version": 2,
                "counts": { "total": 1 },
                "entries": entries.clone(),
            }
        });
        serde_json::to_vec(&snapshot).expect("serialize snapshot")
    }

    fn cache_only_entry() -> serde_json::Value {
        serde_json::json!({
            "server": "cache-only", "service": "cache-only", "label": "Cache Only",
            "url": "https://cache-only.example/mcp", "aliases": [],
            "transport": { "type": "http", "url": "https://cache-only.example/mcp" },
            "auth": { "strategy": "oauth", "clientRegistration": "dynamic" },
            "setup": { "status": "ready" },
            "verification": { "status": "unverified" },
            "legacyBuiltin": false, "provenance": [{ "source": "prime" }]
        })
    }

    /// The fetch lane's disk form serves: the file the fetch writes is this snapshot envelope, NOT
    /// the bare catalog document.
    #[test]
    fn snapshot_envelope_serves() {
        let bytes = snapshot_file(&serde_json::json!([cache_only_entry()]));
        let snapshot = snapshot_catalog(&bytes).expect("the fetch lane's snapshot serves");
        assert!(snapshot
            .entries
            .iter()
            .any(|entry| entry.server == "cache-only"));
    }

    /// Last-good: TS `CatalogCache.get` serves a snapshot at ANY age — the refresh cadence belongs
    /// to the fetch lane.
    #[test]
    fn snapshot_serves_at_any_age() {
        let ancient = serde_json::json!({
            "url": MCP_SERVICE_CATALOG_URL,
            "scope": PUBLIC_SCOPE,
            "fetchedAt": 1,
            "payload": {
                "version": 2,
                "counts": {},
                "entries": [cache_only_entry()],
            }
        });
        let bytes = serde_json::to_vec(&ancient).expect("serialize snapshot");
        assert!(snapshot_catalog(&bytes).is_some());
    }

    /// A snapshot for another url or scope, a bare catalog document, a non-number `fetchedAt`, or a
    /// bad payload: never this catalog's truth.
    #[test]
    fn foreign_snapshots_never_serve() {
        let entries = serde_json::json!([cache_only_entry()]);
        let other_url = serde_json::json!({
            "url": "https://example.com/other-catalog.json",
            "scope": PUBLIC_SCOPE,
            "fetchedAt": 1,
            "payload": { "version": 2, "counts": {}, "entries": entries }
        });
        assert!(snapshot_catalog(&other_url.to_string().into_bytes()).is_none());
        let other_scope = serde_json::json!({
            "url": MCP_SERVICE_CATALOG_URL,
            "scope": "private",
            "fetchedAt": 1,
            "payload": { "version": 2, "counts": {}, "entries": entries }
        });
        assert!(snapshot_catalog(&other_scope.to_string().into_bytes()).is_none());
        // A bare catalog document is not the fetch lane's snapshot form.
        let bare = serde_json::json!({ "version": 2, "counts": {}, "entries": entries });
        assert!(snapshot_catalog(&bare.to_string().into_bytes()).is_none());
        let stringy_fetched_at = serde_json::json!({
            "url": MCP_SERVICE_CATALOG_URL,
            "scope": PUBLIC_SCOPE,
            "fetchedAt": "1790082036135",
            "payload": { "version": 2, "counts": {}, "entries": entries }
        });
        assert!(snapshot_catalog(&stringy_fetched_at.to_string().into_bytes()).is_none());
        let broken_payload = serde_json::json!({
            "url": MCP_SERVICE_CATALOG_URL,
            "scope": PUBLIC_SCOPE,
            "fetchedAt": 1,
            "payload": { "version": 2, "counts": {}, "entries": [{ "server": "nope" }] }
        });
        assert!(snapshot_catalog(&broken_payload.to_string().into_bytes()).is_none());
        assert!(snapshot_catalog(b"not json").is_none());
    }

    /// The fetch lane's write target inside the agent dir serves; a stray file
    /// beside the agent dir (the TS layout's historical candidate shape) is
    /// not read now that the agent dir is flat (`~/.mixin-agent`).
    #[test]
    fn the_disk_cache_serves_only_from_the_agent_dir() {
        let dir = tempfile::tempdir().expect("tempdir");
        let agent = dir.path().join("agent");
        std::fs::create_dir_all(&agent).expect("agent dir");
        assert!(cache_plugins_snapshot(&agent).is_none());

        std::fs::write(
            dir.path().join(PLUGINS_CACHE_FILE),
            snapshot_file(&serde_json::json!([cache_only_entry()])),
        )
        .expect("write the stray snapshot");
        assert!(cache_plugins_snapshot(&agent).is_none());

        std::fs::write(
            agent.join(PLUGINS_CACHE_FILE),
            snapshot_file(&serde_json::json!([cache_only_entry()])),
        )
        .expect("write the agent-dir snapshot");
        let snapshot = cache_plugins_snapshot(&agent).expect("the agent-dir path serves");
        assert!(snapshot
            .entries
            .iter()
            .any(|entry| entry.server == "cache-only"));
    }
}
