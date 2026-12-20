//! Project identity and storage for the project-scoped continual harness.
//!
//! A project's harness store is keyed by a stable UUID, never by its path:
//! folders get renamed and moved, and a path-derived id would orphan the old
//! memory. Git projects keep the UUID in a marker inside the git common dir,
//! which survives a rename/move and is shared by linked worktrees. The marker
//! is deliberately untracked: a clone starts a new project unless the user
//! links it, and the repository's working tree stays clean.
//!
//! The agent-dir metadata for each project records every root path it has been
//! seen at, plus filesystem identity and git fallback evidence (remote and root
//! commit). When the marker is gone, the fallback can reattach a uniquely
//! identified repository; two candidates are never merged automatically.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::HARNESS_STATE_DIR_NAME;

/// Directory under `<agent dir>/harness` that holds per-project stores.
pub const PROJECTS_DIR_NAME: &str = "projects";
/// Marker file inside a git common dir; its content is the project UUID.
pub const PROJECT_MARKER_FILE_NAME: &str = "prime-agent-project-id";
/// Per-project metadata file.
pub const PROJECT_METADATA_FILE_NAME: &str = "project.json";

const GIT_TIMEOUT: Duration = Duration::from_secs(2);

/// The stable identity and storage location of one project.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectScope {
    /// Stable project UUID (the marker content).
    pub id: String,
    /// The project root: the git worktree root, or the canonical cwd outside git.
    pub root: PathBuf,
    /// `<agent dir>/harness/projects/<id>`.
    pub harness_dir: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProjectMetadata {
    schema: u64,
    id: String,
    roots: Vec<String>,
    #[serde(default)]
    identity: ProjectIdentity,
    created_at_ms: u64,
    last_seen_at_ms: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProjectIdentity {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    git_remote: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    root_commit: Option<String>,
    /// Filesystem identity of the root (inode or Windows file id). Survives a
    /// rename/move on one filesystem and differs for a copy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fs_identity: Option<String>,
}

#[derive(Debug, Clone)]
struct GitContext {
    root: PathBuf,
    common_dir: PathBuf,
    remote: Option<String>,
    root_commit: Option<String>,
}

/// Resolve the project scope for `cwd`.
///
/// Marker and metadata failures are best-effort: the scope still resolves from
/// the current root, so a read-only `.git` or agent dir never blocks a session.
pub async fn resolve_project_scope(agent_dir: &Path, cwd: &Path) -> ProjectScope {
    let cwd = crate::skills::loader::canonicalize_path(cwd);
    let git = resolve_git_context(&cwd).await;
    let root = git
        .as_ref()
        .map_or_else(|| cwd.clone(), |git| git.root.clone());
    let projects_dir = get_projects_dir(agent_dir);
    let metadata = if let Some(git) = git.as_ref() {
        let marker_path = git.common_dir.join(PROJECT_MARKER_FILE_NAME);
        if let Some(id) = ensure_marker(&marker_path) {
            let mut metadata = load_metadata(&metadata_path(&projects_dir, &id))
                .unwrap_or_else(|| ProjectMetadata::new(id.clone(), &root));
            update_metadata(&mut metadata, &root, Some(git));
            persist_metadata(&projects_dir, &metadata);
            metadata
        } else {
            let mut metadata = find_metadata(&projects_dir, &root, Some(git))
                .unwrap_or_else(|| ProjectMetadata::new(Uuid::new_v4().to_string(), &root));
            update_metadata(&mut metadata, &root, Some(git));
            persist_metadata(&projects_dir, &metadata);
            metadata
        }
    } else {
        let mut metadata = find_metadata(&projects_dir, &root, None)
            .unwrap_or_else(|| ProjectMetadata::new(Uuid::new_v4().to_string(), &root));
        update_metadata(&mut metadata, &root, None);
        persist_metadata(&projects_dir, &metadata);
        metadata
    };
    ProjectScope {
        harness_dir: project_harness_dir(agent_dir, &metadata.id),
        id: metadata.id,
        root,
    }
}

/// `<agent dir>/harness/projects`.
#[must_use]
pub fn get_projects_dir(agent_dir: &Path) -> PathBuf {
    agent_dir
        .join(HARNESS_STATE_DIR_NAME)
        .join(PROJECTS_DIR_NAME)
}

/// `<agent dir>/harness/projects/<id>`.
#[must_use]
pub fn project_harness_dir(agent_dir: &Path, project_id: &str) -> PathBuf {
    get_projects_dir(agent_dir).join(project_id)
}

fn metadata_path(projects_dir: &Path, project_id: &str) -> PathBuf {
    projects_dir
        .join(project_id)
        .join(PROJECT_METADATA_FILE_NAME)
}

impl ProjectMetadata {
    fn new(id: String, root: &Path) -> Self {
        let now = now_ms();
        Self {
            schema: 1,
            id,
            roots: vec![root_string(root)],
            identity: ProjectIdentity::default(),
            created_at_ms: now,
            last_seen_at_ms: now,
        }
    }
}

fn update_metadata(metadata: &mut ProjectMetadata, root: &Path, git: Option<&GitContext>) {
    if metadata.created_at_ms == 0 {
        metadata.created_at_ms = now_ms();
    }
    metadata.last_seen_at_ms = now_ms();
    let root = root_string(root);
    if !metadata.roots.iter().any(|seen| same_root(seen, &root)) {
        metadata.roots.push(root.clone());
    }
    if let Some(git) = git {
        // Keep previously recorded evidence when a probe cannot reproduce it
        // (for example a shallow checkout without a root commit).
        if git.remote.is_some() {
            metadata.identity.git_remote.clone_from(&git.remote);
        }
        if git.root_commit.is_some() {
            metadata.identity.root_commit.clone_from(&git.root_commit);
        }
    }
    if let Some(identity) = filesystem_identity(Path::new(&root)) {
        metadata.identity.fs_identity = Some(identity);
    }
}

fn find_metadata(
    projects_dir: &Path,
    root: &Path,
    git: Option<&GitContext>,
) -> Option<ProjectMetadata> {
    let candidates = read_metadata(projects_dir);
    let root = root_string(root);
    if let Some(metadata) = candidates
        .iter()
        .filter(|metadata| metadata.roots.iter().any(|seen| same_root(seen, &root)))
        .max_by_key(|metadata| metadata.last_seen_at_ms)
    {
        return Some(metadata.clone());
    }
    let fs_identity = filesystem_identity(Path::new(&root));
    if let Some(fs_identity) = fs_identity.as_deref() {
        let mut matches = candidates
            .iter()
            .filter(|metadata| metadata.identity.fs_identity.as_deref() == Some(fs_identity));
        match (matches.next(), matches.next()) {
            (Some(metadata), None) => return Some(metadata.clone()),
            (Some(_), Some(_)) => {
                tracing::warn!(
                    root = %root,
                    "multiple project stores match the same filesystem identity; using a new project"
                );
                return None;
            }
            (None, _) => {}
        }
    }
    let git = git?;
    let mut matches = candidates.into_iter().filter(|metadata| {
        identity_matches(&metadata.identity, git) && recorded_roots_are_gone(metadata)
    });
    let first = matches.next()?;
    if matches.next().is_some() {
        // Two projects share the fallback evidence (a fork or a clone). Guessing
        // would attach one project's memory to another; leave it for manual link.
        tracing::warn!(
            root = %git.root.display(),
            "multiple project stores match the same git evidence; using a new project"
        );
        return None;
    }
    Some(first)
}

/// A clone has the same remote and root commit as its origin, and the origin's
/// recorded root still exists. Only reattach git evidence when every recorded
/// root is gone: that is a rename/move or a lost marker, not a clone.
fn recorded_roots_are_gone(metadata: &ProjectMetadata) -> bool {
    metadata.roots.iter().all(|root| !Path::new(root).exists())
}

fn identity_matches(identity: &ProjectIdentity, git: &GitContext) -> bool {
    // A clone shares the remote and the root commit, so this is fallback
    // evidence only when the marker is gone. A new repository with no commit
    // has no stable evidence and starts a new project.
    let Some(recorded_commit) = identity.root_commit.as_deref() else {
        return false;
    };
    let Some(current_commit) = git.root_commit.as_deref() else {
        return false;
    };
    if recorded_commit != current_commit {
        return false;
    }
    match (
        identity
            .git_remote
            .as_deref()
            .filter(|value| !value.is_empty()),
        git.remote.as_deref().filter(|value| !value.is_empty()),
    ) {
        (Some(recorded), Some(current)) => recorded == current,
        (None, None) => true,
        _ => false,
    }
}

fn read_metadata(projects_dir: &Path) -> Vec<ProjectMetadata> {
    let Ok(entries) = std::fs::read_dir(projects_dir) else {
        return Vec::new();
    };
    entries
        .filter_map(std::result::Result::ok)
        .filter_map(|entry| {
            let path = entry.path().join(PROJECT_METADATA_FILE_NAME);
            load_metadata(&path)
        })
        .collect()
}

fn load_metadata(path: &Path) -> Option<ProjectMetadata> {
    let raw = std::fs::read_to_string(path).ok()?;
    let metadata = serde_json::from_str::<ProjectMetadata>(&raw).ok()?;
    (metadata.schema == 1 && !metadata.id.is_empty()).then_some(metadata)
}

fn persist_metadata(projects_dir: &Path, metadata: &ProjectMetadata) {
    let path = metadata_path(projects_dir, &metadata.id);
    let Some(parent) = path.parent() else {
        return;
    };
    if std::fs::create_dir_all(parent).is_err() {
        return;
    }
    let Ok(raw) = serde_json::to_vec_pretty(metadata) else {
        return;
    };
    let temp_id = Uuid::new_v4();
    let temp = parent.join(format!(".{PROJECT_METADATA_FILE_NAME}.{temp_id}.tmp"));
    let result = (|| -> std::io::Result<()> {
        use std::io::Write;
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        crate::platform::perms::set_private_mode(&mut options);
        let mut file = options.open(&temp)?;
        file.write_all(&raw)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        drop(file);
        crate::platform::rename_onto(&temp, &path)?;
        crate::platform::perms::restrict_file(&path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
}

fn ensure_marker(marker_path: &Path) -> Option<String> {
    if let Some(id) = read_marker(marker_path) {
        return Some(id);
    }
    let id = Uuid::new_v4().to_string();
    let result = (|| -> std::io::Result<()> {
        use std::io::Write;
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        crate::platform::perms::set_private_mode(&mut options);
        let mut file = options.open(marker_path)?;
        file.write_all(id.as_bytes())?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        drop(file);
        crate::platform::perms::restrict_file(marker_path)?;
        Ok(())
    })();
    match result {
        Ok(()) => Some(id),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => read_marker(marker_path),
        Err(_) => None,
    }
}

fn read_marker(marker_path: &Path) -> Option<String> {
    let raw = std::fs::read_to_string(marker_path).ok()?;
    let id = raw.trim();
    Uuid::parse_str(id).ok()?;
    Some(id.to_lowercase())
}

async fn resolve_git_context(cwd: &Path) -> Option<GitContext> {
    // The four queries are independent; run them together so a slow git
    // invocation costs at most one timeout, not four on the session path.
    let (root, common, remote, root_commit) = tokio::join!(
        git_output(cwd, &["rev-parse", "--show-toplevel"]),
        git_output(
            cwd,
            &["rev-parse", "--path-format=absolute", "--git-common-dir"],
        ),
        git_output(cwd, &["config", "--get", "remote.origin.url"]),
        git_output(cwd, &["rev-list", "--max-parents=0", "HEAD"]),
    );
    let root = crate::skills::loader::canonicalize_path(Path::new(root?.trim()));
    let common = PathBuf::from(common?.trim());
    let common = if common.is_absolute() {
        common
    } else {
        cwd.join(common)
    };
    let common = crate::skills::loader::canonicalize_path(&common);
    let root_commit = root_commit.and_then(|output| {
        output
            .lines()
            .next()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(str::to_string)
    });
    Some(GitContext {
        root,
        common_dir: common,
        remote,
        root_commit,
    })
}

async fn git_output(cwd: &Path, args: &[&str]) -> Option<String> {
    let mut command = tokio::process::Command::new("git");
    command
        .arg("-C")
        .arg(cwd)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    crate::platform::process::set_no_window(command.as_std_mut());
    let output = tokio::time::timeout(GIT_TIMEOUT, command.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout).trim().to_string();
    (!text.is_empty()).then_some(text)
}

fn filesystem_identity(path: &Path) -> Option<String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(path).ok()?;
        let (dev, ino) = (metadata.dev(), metadata.ino());
        Some(format!("unix:{dev}:{ino}"))
    }
    #[cfg(windows)]
    {
        use std::fmt::Write as _;
        use std::os::windows::fs::OpenOptionsExt;
        // FILE_FLAG_BACKUP_SEMANTICS opens a directory handle; Rust's plain
        // File::open does not, and the file id read needs a live handle.
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)
            .ok()?;
        let identity = crate::platform::file_identity(&file)?;
        let mut file_id = String::with_capacity(identity.file_id.len() * 2);
        for byte in &identity.file_id {
            let _ = write!(file_id, "{byte:02x}");
        }
        let volume = identity.volume_serial_number;
        Some(format!("windows:{volume}:{file_id}"))
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = path;
        None
    }
}

fn root_string(path: &Path) -> String {
    let text = path.to_string_lossy().into_owned();
    #[cfg(windows)]
    {
        text.to_lowercase()
    }
    #[cfg(not(windows))]
    {
        text
    }
}

fn same_root(left: &str, right: &str) -> bool {
    #[cfg(windows)]
    {
        left.eq_ignore_ascii_case(right)
    }
    #[cfg(not(windows))]
    {
        left == right
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn git_available() -> bool {
        std::process::Command::new("git")
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    }

    fn init_git_repo(path: &Path) {
        let status = std::process::Command::new("git")
            .arg("init")
            .arg(path)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(status.success());
    }

    #[tokio::test]
    async fn git_marker_survives_rename_and_move() {
        if !git_available() {
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let agent_dir = temp.path().join("agent");
        let project = temp.path().join("project");
        std::fs::create_dir_all(&project).unwrap();
        init_git_repo(&project);

        let first = resolve_project_scope(&agent_dir, &project).await;
        assert!(first.root.ends_with("project"));
        assert!(first.harness_dir.join("project.json").is_file());

        let renamed = temp.path().join("renamed");
        std::fs::rename(&project, &renamed).unwrap();
        let second = resolve_project_scope(&agent_dir, &renamed).await;
        assert_eq!(second.id, first.id);
        assert_eq!(
            second.root,
            crate::skills::loader::canonicalize_path(&renamed)
        );
        let metadata =
            load_metadata(&metadata_path(&get_projects_dir(&agent_dir), &first.id)).unwrap();
        assert_eq!(metadata.roots.len(), 2);
    }

    #[tokio::test]
    async fn a_clone_without_a_marker_starts_a_new_project() {
        if !git_available() {
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let agent_dir = temp.path().join("agent");
        let project = temp.path().join("project");
        std::fs::create_dir_all(&project).unwrap();
        let git = |args: &[&str]| {
            let status = std::process::Command::new("git")
                .arg("-C")
                .arg(&project)
                .args(args)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .unwrap();
            assert!(status.success(), "git {args:?}");
        };
        init_git_repo(&project);
        std::fs::write(project.join("README.md"), "seed\n").unwrap();
        git(&["add", "README.md"]);
        git(&[
            "-c",
            "user.name=Prime Agent Test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-m",
            "seed",
        ]);
        git(&["remote", "add", "origin", "https://example.com/repo.git"]);

        let first = resolve_project_scope(&agent_dir, &project).await;
        let clone = temp.path().join("clone");
        let status = std::process::Command::new("git")
            .args(["clone", project.to_str().unwrap(), clone.to_str().unwrap()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(status.success());
        let status = std::process::Command::new("git")
            .arg("-C")
            .arg(&clone)
            .args([
                "remote",
                "set-url",
                "origin",
                "https://example.com/repo.git",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(status.success());
        assert!(!clone.join(".git").join(PROJECT_MARKER_FILE_NAME).exists());

        let second = resolve_project_scope(&agent_dir, &clone).await;
        assert_ne!(second.id, first.id);
    }

    #[tokio::test]
    async fn a_non_git_rename_reattaches_by_filesystem_identity() {
        let temp = tempfile::tempdir().unwrap();
        let agent_dir = temp.path().join("agent");
        let project = temp.path().join("plain");
        std::fs::create_dir_all(&project).unwrap();

        let first = resolve_project_scope(&agent_dir, &project).await;
        let renamed = temp.path().join("renamed");
        std::fs::rename(&project, &renamed).unwrap();
        let second = resolve_project_scope(&agent_dir, &renamed).await;
        assert_eq!(second.id, first.id);
        assert_eq!(
            second.root,
            crate::skills::loader::canonicalize_path(&renamed)
        );
        let metadata =
            load_metadata(&metadata_path(&get_projects_dir(&agent_dir), &first.id)).unwrap();
        assert_eq!(metadata.roots.len(), 2);
    }
}
