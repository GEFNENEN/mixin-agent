//! Locations and lifecycle for the kernel's persisted user namespace, revived on session
//! resume. Snapshotting is best-effort and per-variable: a single unpicklable object is skipped and
//! reported, never aborting the whole snapshot. A reset deletes the saved namespace behind a
//! tombstone, so a failed deletion can never let an old namespace revive later.

use std::path::{Path, PathBuf};

/// Default ceiling on a snapshot payload. Over-cap variables are skipped + reported.
pub const DEFAULT_SNAPSHOT_MAX_BYTES: u64 = 256 * 1024 * 1024;
/// Default ceiling for one serialized variable.
pub const DEFAULT_SNAPSHOT_MAX_VARIABLE_BYTES: u64 = 16 * 1024 * 1024;

const KERNEL_STATE_BASENAME: &str = "kernel-state";

/// One name that could not be serialized, with a short reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotSkip {
    pub name: String,
    pub reason: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SnapshotResult {
    /// Top-level names successfully serialized into the payload.
    pub saved: Vec<String>,
    /// Names that could not be serialized, with a short reason.
    pub skipped: Vec<SnapshotSkip>,
    /// Oversized live variables removed by an explicit compaction snapshot.
    pub pruned: Option<Vec<String>>,
    /// Payload size on disk, in bytes.
    pub bytes: u64,
    pub path: PathBuf,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RestoreResult {
    /// Names successfully revived into the kernel namespace.
    pub restored: Vec<String>,
    /// Names present in the snapshot that failed to revive, with a short reason.
    pub failed: Vec<SnapshotSkip>,
    /// The host-side refusal or runtime load failure, when one happened.
    pub load_error: Option<String>,
    pub path: PathBuf,
}

/// Absolute path to the dill payload within a session's artifact directory.
pub fn snapshot_path_in(artifact_dir: impl AsRef<Path>) -> PathBuf {
    artifact_dir
        .as_ref()
        .join(format!("{KERNEL_STATE_BASENAME}.dill"))
}

/// Absolute path to the JSON manifest within a session's artifact directory.
pub fn manifest_path_in(artifact_dir: impl AsRef<Path>) -> PathBuf {
    artifact_dir
        .as_ref()
        .join(format!("{KERNEL_STATE_BASENAME}.json"))
}

/// Absolute path to the reset tombstone within a session's artifact directory.
pub fn discard_marker_path_in(artifact_dir: impl AsRef<Path>) -> PathBuf {
    artifact_dir
        .as_ref()
        .join(format!("{KERNEL_STATE_BASENAME}.discarded"))
}

/// Whether a complete saved namespace can be restored: the payload exists, is
/// non-empty, and no reset tombstone suppresses it.
#[must_use]
pub fn snapshot_available_in(artifact_dir: impl AsRef<Path>) -> bool {
    let dir = artifact_dir.as_ref();
    !discard_marker_path_in(dir).exists()
        && std::fs::metadata(snapshot_path_in(dir))
            .is_ok_and(|metadata| metadata.is_file() && metadata.len() > 0)
}

/// Whether `path` names a staged snapshot temp. The runtime writer stages
/// `<final name>.<random>.tmp` next to its target, so a killed writer leaves
/// these behind.
#[must_use]
pub fn is_snapshot_temp(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| {
            name.starts_with(&format!("{KERNEL_STATE_BASENAME}."))
                && Path::new(name)
                    .extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("tmp"))
        })
}

/// Remove every staged snapshot temp in `dir`. Best-effort, and never touches
/// the payload or manifest: returns the paths it removed.
#[must_use]
pub fn sweep_snapshot_temps(dir: impl AsRef<Path>) -> Vec<PathBuf> {
    let mut removed = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir.as_ref()) else {
        return removed;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if is_snapshot_temp(&path) && std::fs::remove_file(&path).is_ok() {
            removed.push(path);
        }
    }
    removed
}

/// The outcome of one reset's namespace discard.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiscardOutcome {
    /// Why the saved namespace may still be on disk. The tombstone suppresses
    /// it meanwhile, so a later restore cannot revive it.
    pub error: Option<String>,
}

/// Write the reset tombstone. Arming it before the kill closes the window where
/// a still-live writer could commit the namespace the reset discards.
///
/// # Errors
///
/// Returns the filesystem error when the marker cannot be written.
pub fn arm_discard_marker(artifact_dir: impl AsRef<Path>) -> std::io::Result<()> {
    std::fs::write(discard_marker_path_in(artifact_dir), b"")
}

/// Delete the payload, the manifest, and stale temps behind the tombstone. The
/// tombstone stays: only a boot can know no writer of the killed kernel is
/// alive to recreate the payload, so only the boot clears it.
#[must_use]
pub fn discard_saved_namespace(artifact_dir: impl AsRef<Path>) -> DiscardOutcome {
    let dir = artifact_dir.as_ref();
    if let Err(error) = arm_discard_marker(dir) {
        return DiscardOutcome {
            error: Some(format!("could not write the discard marker: {error}")),
        };
    }
    let _ = sweep_snapshot_temps(dir);
    let mut failures = Vec::new();
    for path in [snapshot_path_in(dir), manifest_path_in(dir)] {
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => failures.push(format!("{}: {error}", path.display())),
        }
    }
    DiscardOutcome {
        error: (!failures.is_empty()).then(|| failures.join("; ")),
    }
}

/// Finish a discard a reset left pending: retry the deletion and clear the
/// tombstone once the payload and manifest are actually gone. A failed retry
/// keeps the tombstone, so every boot keeps starting empty instead of reviving
/// the discarded namespace.
#[must_use]
pub fn complete_pending_discard(artifact_dir: impl AsRef<Path>) -> DiscardOutcome {
    let dir = artifact_dir.as_ref();
    if !discard_marker_path_in(dir).exists() {
        return DiscardOutcome::default();
    }
    let outcome = discard_saved_namespace(dir);
    if outcome.error.is_none() {
        let _ = std::fs::remove_file(discard_marker_path_in(dir));
    }
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_match_ts_layout() {
        assert_eq!(
            snapshot_path_in("/tmp/art"),
            PathBuf::from("/tmp/art/kernel-state.dill")
        );
        assert_eq!(
            manifest_path_in("/tmp/art"),
            PathBuf::from("/tmp/art/kernel-state.json")
        );
        assert_eq!(
            discard_marker_path_in("/tmp/art"),
            PathBuf::from("/tmp/art/kernel-state.discarded")
        );
    }

    #[test]
    fn availability_needs_a_non_empty_payload_and_no_tombstone() {
        let dir = tempfile::tempdir().unwrap();
        let artifacts = dir.path();
        assert!(!snapshot_available_in(artifacts), "no payload yet");
        std::fs::write(snapshot_path_in(artifacts), b"").unwrap();
        assert!(
            !snapshot_available_in(artifacts),
            "a 0-byte payload is no state"
        );
        std::fs::write(snapshot_path_in(artifacts), b"payload").unwrap();
        assert!(snapshot_available_in(artifacts));
        arm_discard_marker(artifacts).unwrap();
        assert!(
            !snapshot_available_in(artifacts),
            "the tombstone suppresses the payload"
        );
    }

    #[test]
    fn a_reset_leaves_its_tombstone_for_the_boot_to_clear() {
        let dir = tempfile::tempdir().unwrap();
        let artifacts = dir.path();
        std::fs::write(snapshot_path_in(artifacts), b"payload").unwrap();
        std::fs::write(manifest_path_in(artifacts), b"{}").unwrap();
        let outcome = discard_saved_namespace(artifacts);
        assert_eq!(outcome.error, None);
        assert!(!snapshot_available_in(artifacts));
        assert!(
            discard_marker_path_in(artifacts).exists(),
            "the tombstone waits for the boot where no writer is alive"
        );
        assert_eq!(complete_pending_discard(artifacts).error, None);
        assert!(!discard_marker_path_in(artifacts).exists());
    }

    #[test]
    fn a_failed_deletion_keeps_the_tombstone_across_boots() {
        let dir = tempfile::tempdir().unwrap();
        let artifacts = dir.path();
        // A directory at the payload path cannot be removed as a file on any
        // platform: the reset reports the failure and keeps its tombstone.
        std::fs::create_dir(snapshot_path_in(artifacts)).unwrap();
        let outcome = discard_saved_namespace(artifacts);
        assert!(outcome.error.is_some());
        assert!(discard_marker_path_in(artifacts).exists());
        assert!(!snapshot_available_in(artifacts));
        let retried = complete_pending_discard(artifacts);
        assert!(retried.error.is_some());
        assert!(
            discard_marker_path_in(artifacts).exists(),
            "every later boot keeps starting empty instead of reviving the namespace"
        );
    }

    #[test]
    fn stale_temps_are_swept_and_final_names_are_kept() {
        let dir = tempfile::tempdir().unwrap();
        let artifacts = dir.path();
        std::fs::write(artifacts.join("kernel-state.dill.1234.tmp"), b"x").unwrap();
        std::fs::write(artifacts.join("kernel-state.json.abcd.tmp"), b"x").unwrap();
        std::fs::write(artifacts.join("kernel-state-stderr.log"), b"x").unwrap();
        std::fs::write(snapshot_path_in(artifacts), b"payload").unwrap();
        let removed = sweep_snapshot_temps(artifacts);
        assert_eq!(removed.len(), 2);
        assert!(snapshot_path_in(artifacts).exists());
        assert!(artifacts.join("kernel-state-stderr.log").exists());
    }
}
