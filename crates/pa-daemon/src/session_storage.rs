//! Disk-usage accounting and age-based cleanup selection for top-level saved sessions.
//!
//! The scan is synchronous and runs from a blocking pool task: one top-level
//! session file plus its `session-artifacts/<stem>` tree, where direct `sub-*`
//! directories are subagent trees and everything else is shared artifacts.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use crate::lease::canonical_session_path;

#[derive(Default)]
struct TreeStats {
    bytes: u64,
    latest_ms: u64,
    subagent_dirs: u64,
}

pub(crate) struct CleanupCandidate {
    pub(crate) session_path: String,
    pub(crate) total_bytes: u64,
}

pub(crate) struct CleanupScan {
    pub(crate) candidates: Vec<CleanupCandidate>,
    pub(crate) skipped_active: u64,
    pub(crate) skipped_recent: u64,
}

fn mtime_ms(meta: &fs::Metadata) -> u64 {
    meta.modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn artifact_dir_for(session_path: &Path) -> Option<PathBuf> {
    let stem = session_path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .filter(|stem| !stem.is_empty())?;
    crate::scheduled_jobs::session_artifact_dir(session_path, stem)
}

fn scan_tree(root: &Path) -> TreeStats {
    let mut stats = TreeStats::default();
    if let Ok(meta) = fs::metadata(root) {
        stats.latest_ms = mtime_ms(&meta);
    }
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_symlink() {
                continue;
            }
            let path = entry.path();
            if file_type.is_dir() {
                if let Ok(meta) = entry.metadata() {
                    stats.latest_ms = stats.latest_ms.max(mtime_ms(&meta));
                }
                if entry.file_name().to_string_lossy().starts_with("sub-") {
                    stats.subagent_dirs += 1;
                }
                stack.push(path);
            } else if file_type.is_file() {
                if let Ok(meta) = entry.metadata() {
                    stats.bytes = stats.bytes.saturating_add(meta.len());
                    stats.latest_ms = stats.latest_ms.max(mtime_ms(&meta));
                }
            }
        }
    }
    stats
}

fn child_name(dir: &Path) -> String {
    let fallback = dir
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let meta_path = dir.join("rlm-subagent.json");
    let Ok(bytes) = fs::read(meta_path) else {
        return fallback;
    };
    if bytes.len() > 1024 * 1024 {
        return fallback;
    }
    let Ok(value) = serde_json::from_slice::<Value>(&bytes) else {
        return fallback;
    };
    let Some(name) = value
        .get("sessionName")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
    else {
        return fallback;
    };
    name.chars().take(120).collect()
}

/// One artifact root split into its own files (shared artifacts) and direct
/// `sub-*` children, each measured recursively.
fn scan_artifact_root(root: &Path) -> (u64, u64, u64, Vec<Value>) {
    let mut own_bytes = 0u64;
    let mut child_bytes = 0u64;
    let mut latest = fs::metadata(root).map(|meta| mtime_ms(&meta)).unwrap_or(0);
    let mut children = Vec::new();
    let Ok(entries) = fs::read_dir(root) else {
        return (0, 0, latest, children);
    };
    for entry in entries.flatten() {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if file_type.is_symlink() {
            continue;
        }
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if file_type.is_dir() && name.starts_with("sub-") {
            let stats = scan_tree(&path);
            child_bytes = child_bytes.saturating_add(stats.bytes);
            latest = latest.max(stats.latest_ms);
            children.push(json!({
                "id": name,
                "name": child_name(&path),
                "bytes": stats.bytes,
                "nestedCount": stats.subagent_dirs,
            }));
        } else if file_type.is_dir() {
            let stats = scan_tree(&path);
            own_bytes = own_bytes.saturating_add(stats.bytes);
            latest = latest.max(stats.latest_ms);
        } else if file_type.is_file() {
            if let Ok(meta) = entry.metadata() {
                own_bytes = own_bytes.saturating_add(meta.len());
                latest = latest.max(mtime_ms(&meta));
            }
        }
    }
    children.sort_by(|left, right| {
        right
            .get("bytes")
            .and_then(Value::as_u64)
            .cmp(&left.get("bytes").and_then(Value::as_u64))
    });
    (own_bytes, child_bytes, latest, children)
}

fn canonical_protected(paths: &[PathBuf], exclude: Option<&str>) -> Vec<PathBuf> {
    let mut canonical: Vec<PathBuf> = paths
        .iter()
        .map(|path| canonical_session_path(path))
        .collect();
    if let Some(exclude) = exclude.filter(|path| !path.is_empty()) {
        canonical.push(canonical_session_path(Path::new(exclude)));
    }
    canonical
}

fn is_protected(canonical: &Path, artifact_root: Option<&Path>, protected: &[PathBuf]) -> bool {
    protected
        .iter()
        .any(|path| path == canonical || artifact_root.is_some_and(|root| path.starts_with(root)))
}

pub(crate) fn session_path_is_protected(session_path: &Path, protected: &[PathBuf]) -> bool {
    let canonical = canonical_session_path(session_path);
    let artifact_root = artifact_dir_for(session_path).map(|dir| canonical_session_path(&dir));
    let protected: Vec<PathBuf> = protected
        .iter()
        .map(|path| canonical_session_path(path))
        .collect();
    is_protected(&canonical, artifact_root.as_deref(), &protected)
}

/// Scan top-level saved sessions and measure their logs, artifacts, and
/// recursive subagent trees. Rows are sorted by total bytes descending.
pub(crate) fn scan_session_storage(sessions_dir: &Path, live_paths: &[PathBuf]) -> Value {
    let protected = canonical_protected(live_paths, None);
    let mut rows = Vec::new();
    let mut total_bytes = 0u64;
    for info in crate::session_scan::list_sessions(sessions_dir) {
        if info.rlm_depth != 0 {
            continue;
        }
        let path = info.path.clone();
        let canonical = canonical_session_path(&path);
        let file_meta = fs::metadata(&path).ok();
        let log_bytes = file_meta.as_ref().map(fs::Metadata::len).unwrap_or(0);
        let mut last_active = file_meta.as_ref().map(mtime_ms).unwrap_or(0);
        if let Some(modified) = crate::util::iso_to_unix_ms(&info.modified) {
            last_active = last_active.max(modified);
        }
        let artifact_dir = artifact_dir_for(&path);
        let artifact_root = artifact_dir.as_deref().map(canonical_session_path);
        let (artifact_bytes, child_bytes, artifact_latest, children) =
            match artifact_dir.as_deref().filter(|dir| dir.is_dir()) {
                Some(dir) => scan_artifact_root(dir),
                None => (0, 0, 0, Vec::new()),
            };
        last_active = last_active.max(artifact_latest);
        let active = is_protected(&canonical, artifact_root.as_deref(), &protected);
        let total = log_bytes
            .saturating_add(artifact_bytes)
            .saturating_add(child_bytes);
        total_bytes = total_bytes.saturating_add(total);
        let title = info.first_message.chars().take(160).collect::<String>();
        rows.push(json!({
            "sessionPath": path.to_string_lossy(),
            "sessionId": info.id,
            "name": info.name,
            "title": if title.is_empty() { Value::Null } else { json!(title) },
            "cwd": info.cwd,
            "created": info.created,
            "modified": info.modified,
            "messageCount": info.message_count,
            "lastActiveAt": last_active,
            "active": active,
            "logBytes": log_bytes,
            "artifactBytes": artifact_bytes,
            "childBytes": child_bytes,
            "totalBytes": total,
            "childCount": children.len(),
            "children": children,
        }));
    }
    rows.sort_by(|left, right| {
        right
            .get("totalBytes")
            .and_then(Value::as_u64)
            .cmp(&left.get("totalBytes").and_then(Value::as_u64))
    });
    json!({
        "rows": rows,
        "sessionCount": rows_len(&rows),
        "totalBytes": total_bytes,
        "generatedAt": now_ms(),
    })
}

fn rows_len(rows: &[Value]) -> usize {
    rows.len()
}

/// Pick top-level sessions whose last activity is at or before `cutoff_ms`,
/// excluding live workers' sessions and the client's current session.
pub(crate) fn scan_cleanup_candidates(
    sessions_dir: &Path,
    live_paths: &[PathBuf],
    cutoff_ms: u64,
    exclude: Option<&str>,
) -> CleanupScan {
    let protected = canonical_protected(live_paths, exclude);
    let mut scan = CleanupScan {
        candidates: Vec::new(),
        skipped_active: 0,
        skipped_recent: 0,
    };
    for info in crate::session_scan::list_sessions(sessions_dir) {
        if info.rlm_depth != 0 {
            continue;
        }
        let path = info.path.clone();
        let canonical = canonical_session_path(&path);
        let artifact_dir = artifact_dir_for(&path);
        let artifact_root = artifact_dir.as_deref().map(canonical_session_path);
        if is_protected(&canonical, artifact_root.as_deref(), &protected) {
            scan.skipped_active += 1;
            continue;
        }
        let file_meta = fs::metadata(&path).ok();
        let log_bytes = file_meta.as_ref().map(fs::Metadata::len).unwrap_or(0);
        let mut last_active = file_meta.as_ref().map(mtime_ms).unwrap_or(0);
        if let Some(modified) = crate::util::iso_to_unix_ms(&info.modified) {
            last_active = last_active.max(modified);
        }
        let artifact_bytes = artifact_dir
            .as_deref()
            .filter(|dir| dir.is_dir())
            .map(|dir| {
                let stats = scan_tree(dir);
                last_active = last_active.max(stats.latest_ms);
                stats.bytes
            })
            .unwrap_or(0);
        if last_active == 0 || last_active > cutoff_ms {
            scan.skipped_recent += 1;
            continue;
        }
        scan.candidates.push(CleanupCandidate {
            session_path: path.to_string_lossy().into_owned(),
            total_bytes: log_bytes.saturating_add(artifact_bytes),
        });
    }
    scan.candidates
        .sort_by(|left, right| left.session_path.cmp(&right.session_path));
    scan
}
