//! Disposable, generation-certified session window snapshots.
use super::window::{WindowReadStats, WindowStats};
#[cfg(windows)]
use crate::platform::file_identity;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::File;
#[cfg(unix)]
use std::fs::Metadata;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Generation {
    len: u64,
    dev: u64,
    ino: u64,
    mtime: i64,
    mtime_ns: i64,
    ctime: i64,
    ctime_ns: i64,
    /// Windows `FILE_ID_INFO`: volume serial plus the 128-bit file id.
    /// `None` on Unix and when Windows cannot supply a stable id.
    #[serde(default)]
    file_id: Option<[u8; 16]>,
}
impl Generation {
    #[cfg(unix)]
    fn of_meta(meta: &Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self {
            len: meta.len(),
            dev: meta.dev(),
            ino: meta.ino(),
            mtime: meta.mtime(),
            mtime_ns: meta.mtime_nsec(),
            ctime: meta.ctime(),
            ctime_ns: meta.ctime_nsec(),
            file_id: None,
        }
    }
    #[cfg(unix)]
    pub(super) fn of_file(file: &File) -> io::Result<Self> {
        Ok(Self::of_meta(&file.metadata()?))
    }
    #[cfg(unix)]
    fn of_path(path: &Path) -> io::Result<Self> {
        Ok(Self::of_meta(&std::fs::metadata(path)?))
    }
    #[cfg(windows)]
    pub(super) fn of_file(file: &File) -> io::Result<Self> {
        let meta = file.metadata()?;
        let (dev, file_id) = file_identity(file).map_or((0, None), |identity| {
            (identity.volume_serial_number, Some(identity.file_id))
        });
        let (mtime, mtime_ns) = meta
            .modified()
            .ok()
            .and_then(|modified| modified.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or((0, 0), |duration| {
                (
                    duration.as_secs() as i64,
                    i64::from(duration.subsec_nanos()),
                )
            });
        Ok(Self {
            len: meta.len(),
            dev,
            ino: 0,
            mtime,
            mtime_ns,
            ctime: 0,
            ctime_ns: 0,
            file_id,
        })
    }
    #[cfg(windows)]
    fn of_path(path: &Path) -> io::Result<Self> {
        let file = File::open(path)?;
        Self::of_file(&file)
    }
    #[cfg(not(any(unix, windows)))]
    pub(super) fn of_file(file: &File) -> io::Result<Self> {
        Ok(Self {
            len: file.metadata()?.len(),
            dev: 0,
            ino: 0,
            mtime: 0,
            mtime_ns: 0,
            ctime: 0,
            ctime_ns: 0,
            file_id: None,
        })
    }
    #[cfg(not(any(unix, windows)))]
    fn of_path(path: &Path) -> io::Result<Self> {
        Ok(Self {
            len: std::fs::metadata(path)?.len(),
            dev: 0,
            ino: 0,
            mtime: 0,
            mtime_ns: 0,
            ctime: 0,
            ctime_ns: 0,
            file_id: None,
        })
    }
    /// Whether this generation carries a strong file identity. Unix uses its
    /// inode metadata; Windows uses the `FILE_ID_INFO` pair. A platform (or a
    /// Windows filesystem) without one still gets the tail walk, never a cache.
    // unix certifies on its inode metadata alone (no `self` field gate).
    #[cfg_attr(unix, allow(clippy::unused_self))]
    pub(super) fn certifies(&self) -> bool {
        #[cfg(unix)]
        {
            true
        }
        #[cfg(windows)]
        {
            self.file_id.is_some()
        }
        #[cfg(not(any(unix, windows)))]
        {
            false
        }
    }
    pub(super) fn valid(&self, file: &File, path: &Path) -> io::Result<bool> {
        if !self.certifies() {
            return Ok(false);
        }
        if *self != Self::of_file(file)? {
            return Ok(false);
        }
        Ok(*self == Self::of_path(path)?)
    }
}

/// The snapshot format version: a sidecar serves only at exactly this
/// version (any other version is rebuilt by the full walk). A served
/// snapshot's `WindowStats` already folds the child usage attributions and
/// the older path's billed rows, and unread keys are ignored on load (no
/// `deny_unknown_fields`).
pub(super) const SNAPSHOT_VERSION: u32 = 10;
// `retained_whole_file` is `#[serde(default)]` false: older sidecars
// deserialize it as false and skip the full-history fast paths until the
// next walk rewrites the sidecar (a version bump would force a re-walk).

#[derive(Clone, Serialize, Deserialize)]
// The mirrored TS API shape is deliberate (the booleans are the
// product's own surface, not a refactor target).
#[allow(clippy::struct_excessive_bools)]
pub(super) struct Snapshot {
    pub version: u32,
    pub generation: Generation,
    pub header: String,
    pub start: u64,
    pub leaf: String,
    pub thinking: String,
    pub thinking_present: bool,
    pub tier: Option<pa_types::ai::ServiceTier>,
    pub tier_present: bool,
    pub model: Option<(String, String)>,
    pub boundary_model: Option<(String, String)>,
    /// The thinking level in effect at the retained-window boundary (the
    /// newest `thinking_level_change` in the discarded prefix), or `None`
    /// when no `thinking_level_change` precedes the retained window.
    #[serde(default)]
    pub boundary_thinking_level: Option<String>,
    pub metadata: Vec<String>,
    pub message_count: usize,
    pub compaction_count: usize,
    pub stats: WindowStats,
    pub first_user: Option<serde_json::Value>,
    pub goal: Option<crate::goals::GoalState>,
    /// Whether the active branch already carries an
    /// [`crate::session::ANTHROPIC_WARNING_SHOWN_CUSTOM_TYPE`] row: the
    /// subscription warning's once-per-session-lifecycle gate, hydrated
    /// from the walk like `goal`. Older sidecars deserialize this as
    /// `false` (the conservative default: the warning shows again rather
    /// than being suppressed by a cache that predates the flag).
    #[serde(default)]
    pub anthropic_warning_shown: bool,
    pub non_bootstrap: bool,
    /// The open's walk retained every file row (no compaction boundary): the
    /// window covers the whole session file. Older sidecars deserialize this
    /// as `false` (the conservative default).
    #[serde(default)]
    pub retained_whole_file: bool,
}
fn cache_path(path: &Path) -> PathBuf {
    path.with_extension("window-cache.json")
}

fn live_snapshots() -> &'static Mutex<HashMap<PathBuf, Snapshot>> {
    static SNAPSHOTS: OnceLock<Mutex<HashMap<PathBuf, Snapshot>>> = OnceLock::new();
    SNAPSHOTS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub(super) fn load(path: &Path, file: &File, stats: &mut WindowReadStats) -> Option<Snapshot> {
    // A snapshot without a certifying generation (an old sidecar, or a
    // filesystem that cannot supply a Windows file id) is rejected by
    // `Generation::valid` below instead of disabling every platform.
    // Clone out of the guard before the staleness check: the `if let`
    // scrutinee guard would live through the block and self-deadlock on
    // the eviction re-lock.
    let live = live_snapshots().lock().ok()?.get(path).cloned();
    if let Some(snapshot) = live {
        if snapshot.version == SNAPSHOT_VERSION && snapshot.generation.valid(file, path).ok()? {
            stats.cache_bytes += serde_json::to_vec(&snapshot).ok()?.len() as u64;
            return Some(snapshot);
        }
        live_snapshots().lock().ok()?.remove(path);
    }
    let data = std::fs::read(cache_path(path)).ok()?;
    stats.cache_bytes += data.len() as u64;
    let snapshot: Snapshot = serde_json::from_slice(&data).ok()?;
    if snapshot.version != SNAPSHOT_VERSION || !snapshot.generation.valid(file, path).ok()? {
        return None;
    }
    live_snapshots()
        .lock()
        .ok()?
        .insert(path.to_owned(), snapshot.clone());
    Some(snapshot)
}
/// Drop the in-process snapshot so a test exercises the on-disk sidecar.
#[cfg(test)]
pub(super) fn evict_live_snapshot(path: &Path) {
    if let Ok(mut snapshots) = live_snapshots().lock() {
        snapshots.remove(path);
    }
}

pub(super) fn save(path: &Path, snapshot: &Snapshot) -> io::Result<()> {
    if !snapshot.generation.certifies() {
        return Ok(());
    }
    let temp = path.with_extension(format!("window-cache-{}.tmp", uuid::Uuid::new_v4()));
    let result = (|| {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        crate::platform::perms::set_private_mode(&mut options);
        let mut file = options.open(&temp)?;
        serde_json::to_writer(&mut file, snapshot)?;
        file.flush()?;
        std::fs::rename(&temp, cache_path(path))
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(temp);
    } else if let Ok(mut snapshots) = live_snapshots().lock() {
        snapshots.insert(path.to_owned(), snapshot.clone());
    }
    result
}

/// Persist the live certified snapshot for `path` to the sidecar cache.
///
/// # Errors
///
/// Sidecar write error when saving fails; a path without a live snapshot
/// never touches the disk.
pub fn flush(path: &Path) -> io::Result<()> {
    let snapshot = live_snapshots()
        .lock()
        .ok()
        .and_then(|snapshots| snapshots.get(path).cloned());
    match snapshot {
        Some(snapshot) => save(path, &snapshot),
        None => Ok(()),
    }
}
/// Ownership required before extending a certified session snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppendOwnership {
    /// Caller retains the canonical session's exclusive runtime lease through
    /// this entire call. Noncooperative external writes are unsupported.
    SessionLeaseHeld,
    /// No runtime lease: append without publishing an incremental snapshot.
    Unleased,
}
/// Whether the file's last byte is a newline: the append boundary probe.
fn file_tail_is_newline(path: &Path) -> io::Result<bool> {
    use std::io::{Read, Seek};
    let mut probe = std::fs::File::open(path)?;
    let mut tail = [0u8; 1];
    probe.seek(std::io::SeekFrom::End(-1))?;
    probe.read_exact(&mut tail)?;
    Ok(tail[0] == b'\n')
}

/// Append authoritative JSONL bytes. Only a caller holding the existing session
/// lease may incrementally certify the cache. Rows must have fresh writer IDs.
/// Cache failures never fail a successful durable append.
///
/// # Errors
///
/// The durable append's I/O error; a failed incremental certification is dropped.
pub fn append_cached(path: &Path, bytes: &[u8], ownership: AppendOwnership) -> io::Result<()> {
    let mut file = std::fs::OpenOptions::new().append(true).open(path)?;
    // The torn-tail boundary (the append-only reopen's belt): an
    // unterminated final row - a crashed append the repair failed to
    // re-terminate, its errors swallowed - must not merge with the first
    // appended row: both would be lost to the index. One newline before
    // the payload keeps the torn row alone (the loaders skip it) and the
    // appended rows parseable. A no-op on a healthy file.
    if file.metadata()?.len() > 0 && !file_tail_is_newline(path)? {
        file.write_all(b"\n")?;
    }
    file.write_all(bytes)?;
    file.flush()?;
    crate::platform::fsync(&file)?;
    if ownership != AppendOwnership::SessionLeaseHeld || !bytes.ends_with(b"\n") {
        if let Ok(mut snapshots) = live_snapshots().lock() {
            snapshots.remove(path);
        }
        return Ok(());
    }
    let generation = Generation::of_file(&file)?;
    if !generation.certifies() {
        if let Ok(mut snapshots) = live_snapshots().lock() {
            snapshots.remove(path);
        }
        return Ok(());
    }
    let Ok(text) = std::str::from_utf8(bytes) else {
        return Ok(());
    };
    let Ok(mut snapshots) = live_snapshots().lock() else {
        return Ok(());
    };
    let Some(snapshot) = snapshots.get_mut(path) else {
        return Ok(());
    };
    for line in text.lines() {
        let Ok(entry) = serde_json::from_str::<pa_types::session::FileEntry>(line) else {
            snapshots.remove(path);
            return Ok(());
        };
        if entry.parent_id() != Some(snapshot.leaf.as_str())
            || matches!(
                entry,
                pa_types::session::FileEntry::Compaction { .. }
                    | pa_types::session::FileEntry::ChildUsageAttributed { .. }
            )
        {
            snapshots.remove(path);
            return Ok(());
        }
        let Some(id) = entry.id() else {
            snapshots.remove(path);
            return Ok(());
        };
        if id == snapshot.leaf {
            snapshots.remove(path);
            return Ok(());
        }
        id.clone_into(&mut snapshot.leaf);
        super::window::update_snapshot(snapshot, &entry);
    }
    snapshot.generation = generation;
    Ok(())
}

// JSON decimal parsing need not round-trip every IEEE value. The subtotal must
// retain its bits so continuing chronological additions matches the full reader.
pub(super) mod float_bits {
    use serde::{Deserialize, Deserializer, Serializer};
    // serde's `serialize_with` contract pins `&T` - the lint's by-value
    // form would not be callable as a serde attribute helper.
    #[allow(clippy::trivially_copy_pass_by_ref)]
    pub fn serialize<S: Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(value.to_bits())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
        u64::deserialize(deserializer).map(f64::from_bits)
    }
}
