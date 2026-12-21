//! Cold-start initialization for the Rust Hindsight bridge.
//!
//! The JavaScript extension ran `seedIfCold` at plugin load: configure the
//! bank, seed its knowledge-page taxonomy, ingest the Git log, and start a
//! codebase survey. The Rust hook process is short-lived, so that work runs
//! in a detached `prime-agent hindsight-hook seed` child instead of on the
//! user's turn. A per-bank file lock makes concurrent sessions and workers
//! share one initialization pass.
//!
//! This module deliberately stays in the same direct-HTTP boundary as the
//! two hooks. It never loads JavaScript, starts an external agent, or blocks
//! the prompt hook; every failure is logged and swallowed (fail-open).

use std::collections::BTreeSet;
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command as StdCommand, Stdio};
use std::time::{Duration, SystemTime};

use serde_json::{json, Value};
use tokio::process::Command as TokioCommand;

use super::bank;
use super::client::{Client, PageCreate, RetainItem, RetainRequest};
use super::config::{Config, GitIngest};

/// Bump this when existing sessions should run the cold-start pass again.
/// The prompt cache records the version only after the detached worker starts,
/// so a failed spawn retries on the next prompt instead of waiting for a bump.
pub(crate) const SEED_TRIGGER_VERSION: u32 = 1;

const HTTP_TIMEOUT: Duration = Duration::from_secs(15);
const TREE_TIMEOUT: Duration = Duration::from_secs(3);
const GIT_TIMEOUT: Duration = Duration::from_secs(10);
const LOCK_STALE: Duration = Duration::from_mins(30);
const DEEPEN_DIFF_TARGET: usize = 300;
const MAX_SURVEY_BYTES: usize = 64 * 1024;
const SURVEY_DOC_IDS: [&str; 4] = [
    "repository-component-map",
    "repository-core-concepts",
    "repository-conventions-and-patterns",
    "repository-tech-stack-and-features",
];

/// A page taxonomy entry copied from the JS plugin (the Rust bridge does not
/// load the JS extension, but the bank/page format is a shared wire surface).
struct PageDef {
    name: &'static str,
    query: &'static str,
    tag: &'static str,
}

const PAGES: [PageDef; 5] = [
    PageDef {
        name: "Component map",
        query: "From this project's commit history and past discussions, what are the main components/modules/subsystems, what is each responsible for, and how do they relate to or depend on one another? Describe the structure and responsibilities.",
        tag: "knowledge:component",
    },
    PageDef {
        name: "Core concepts",
        query: "What are the core concepts, domain abstractions, and key entities in this project — the vocabulary a developer must understand? For each, explain what it represents and its role, drawn from how they are introduced and discussed across the history and conversations.",
        tag: "knowledge:concept",
    },
    PageDef {
        name: "Conventions and patterns",
        query: "What conventions, idioms, and recurring patterns does this project follow — its approach to testing, error handling, naming, structure, and how changes are typically made? Describe how THIS project does things, as evidenced across its history and discussions.",
        tag: "knowledge:convention",
    },
    PageDef {
        name: "Key decisions and rationale",
        query: "What are the significant technical decisions made in this project and the rationale behind them — the durable 'why we do it this way' a developer should know? Summarize the decisions and their reasoning from the commit rationales and past conversations.",
        tag: "knowledge:decision",
    },
    PageDef {
        name: "Initiatives and enhancements",
        query: "Based on this repository's commit history, what are the major initiatives, features, and enhancements the project has worked on? Summarize the themes and notable changes over time. When a source memory's context carries a `[[page:<id>]]` link, repeat that link in the summary of what it describes, so each initiative links to its detailed page.",
        tag: "knowledge:feature-work",
    },
];

/// The JS `pageScopeRule` text: a page must not collect facts about tools the
/// repository merely uses.
fn page_scope(project: &str) -> String {
    format!(
        " Scope this page to {project} ITSELF: the bank also holds facts about external tools, libraries and services that {project} merely uses, configures, deploys or discusses, and those belong to somebody else's codebase. Include something only when its subject is {project}'s own code, configuration or process; when it is about a dependency, leave it out however well-evidenced it looks — including any commit SHA or identifier that belongs to that dependency's repository rather than this one."
    )
}

/// Run the detached worker for the current directory. Public only to the
/// hidden CLI entry; the prompt hook uses [`spawn`].
pub(crate) async fn run(cwd: &Path) {
    let config = Config::load();
    if config.disabled {
        return;
    }
    let Some(bank) = bank::resolve(&config, cwd).await else {
        return;
    };
    let (config, bank) = config.for_bank(&bank);
    if config.disabled || !config.auto_seed {
        return;
    }
    run_with(cwd, &super::state_root(), &config, &bank).await;
}

/// The testable worker body. It holds the lock for the whole pass, so a
/// second session sees the first pass and skips rather than duplicating it.
pub(crate) async fn run_with(cwd: &Path, state_root: &Path, config: &Config, bank: &str) {
    if config.disabled || !config.auto_seed || !has_git(cwd).await {
        return;
    }
    let Some(_lock) = SeedLock::acquire(state_root, bank) else {
        return;
    };
    let client = Client::new(config, bank);
    if config.manage_bank {
        if let Err(error) = client.import_bank(&bank_manifest(), HTTP_TIMEOUT).await {
            tracing::debug!(%error, "hindsight bank manifest unavailable; continuing");
        }
    }
    if let Err(error) = ensure_pages(&client, cwd, bank).await {
        tracing::debug!(%error, "hindsight knowledge pages unavailable; continuing");
    }
    let Some(cold) = seed_git(&client, config, cwd).await else {
        return;
    };
    if config.codebase_survey {
        if let Err(error) = ensure_survey(&client, config, cwd, cold).await {
            tracing::debug!(%error, "hindsight codebase survey failed");
        }
    }
}

/// Start the worker without waiting for it. Returns whether the child process
/// was started; the prompt hook records the trigger version only on `true`.
/// A missing executable is a quiet `false`: the prompt hook must still complete
/// if the binary was moved.
pub(crate) fn spawn(cwd: &Path) -> bool {
    let Ok(executable) = std::env::current_exe() else {
        return false;
    };
    let mut command = StdCommand::new(executable);
    command
        .arg("hindsight-hook")
        .arg("seed")
        .arg(cwd)
        .current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(windows)]
    crate::platform::process::set_new_process_group(&mut command);
    #[cfg(unix)]
    crate::platform::process::set_new_session(&mut command);
    command.spawn().is_ok()
}

/// A one-file lease beside the per-session state. Stale leases are reclaimed
/// after 30 minutes, matching the JS deepen lock's stale window.
pub(crate) struct SeedLock {
    path: PathBuf,
}

impl SeedLock {
    pub(crate) fn acquire(state_root: &Path, bank: &str) -> Option<SeedLock> {
        let root = state_root.join("seed");
        fs::create_dir_all(&root).ok()?;
        let path = root.join(format!("{}.lock", sanitize(bank)));
        if try_create(&path) {
            return Some(SeedLock { path });
        }
        let stale = fs::metadata(&path)
            .and_then(|metadata| metadata.modified())
            .ok()
            .and_then(|modified| SystemTime::now().duration_since(modified).ok())
            .is_some_and(|age| age > LOCK_STALE);
        if !stale {
            return None;
        }
        let _ = fs::remove_file(&path);
        try_create(&path).then_some(SeedLock { path })
    }
}

impl Drop for SeedLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

fn try_create(path: &Path) -> bool {
    let Ok(mut file) = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
    else {
        return false;
    };
    let _ = writeln!(
        file,
        "{} {}",
        std::process::id(),
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |duration| duration.as_secs())
    );
    true
}

fn sanitize(value: &str) -> String {
    let mut out = String::new();
    for ch in value.chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    out.trim_matches('.').chars().take(120).collect::<String>()
}

/// The coding-bank template, copied from the JS plugin's `CODING_BANK_TEMPLATE`
/// (the shared wire surface) so a new bank receives the same missions,
/// strategies, and entity labels. It is static data, not a runtime JS load.
const BANK_MANIFEST: &str = include_str!("bank_manifest.json");

fn bank_manifest() -> Value {
    serde_json::from_str(BANK_MANIFEST).unwrap_or_else(|_| json!({"version": "1", "bank": {}}))
}
async fn ensure_pages(client: &Client, cwd: &Path, bank: &str) -> anyhow::Result<()> {
    let existing = client
        .list_pages(TREE_TIMEOUT)
        .await?
        .into_iter()
        .map(|page| page.name.to_ascii_lowercase())
        .collect::<BTreeSet<_>>();
    let project = repo_name(cwd).await.unwrap_or_else(|| bank.to_string());
    for page in PAGES {
        if existing.contains(&page.name.to_ascii_lowercase()) {
            continue;
        }
        let body = json!({
            "name": page.name,
            "source_query": format!("{}{}", page.query, page_scope(&project)),
            "tags": [page.tag],
            "max_tokens": 4096,
            "trigger": page_trigger(),
        });
        match client.create_page(&body, HTTP_TIMEOUT).await? {
            PageCreate::Created | PageCreate::Exists => {}
            PageCreate::Unsupported => return Ok(()),
        }
    }
    Ok(())
}

fn page_trigger() -> Value {
    // The JS default is the hashed cron `H * * * *` expanded per page. A
    // fixed hourly cron is the same bounded refresh shape without making the
    // Rust bridge reproduce the JS hash scheduler.
    json!({
        "fact_types": ["world", "experience", "observation"],
        "tags_match": "all",
        "refresh_cron": "0 * * * *"
    })
}

/// Seed the Git-log document and, in `full` mode, recent per-commit diffs.
/// Returns `None` when the document list could not be read: without that
/// cold/hot answer, doing any write would risk duplicate initialization.
async fn seed_git(client: &Client, config: &Config, cwd: &Path) -> Option<bool> {
    if config.git_ingest == GitIngest::None {
        return Some(true);
    }
    let ids = client
        .list_document_ids("source:git", "all_strict", HTTP_TIMEOUT)
        .await
        .ok()?;
    let cold = ids.is_empty();
    let Some(head) = git_head(cwd).await else {
        return Some(cold);
    };
    let repo = repo_name(cwd)
        .await
        .unwrap_or_else(|| "repository".to_string());
    let gitlog_id = format!("gitlog:{repo}");
    let head_tag = format!("gitlog-head:{head}");
    let current = ids.contains(&gitlog_id)
        && client
            .list_document_ids(&head_tag, "all_strict", HTTP_TIMEOUT)
            .await
            .is_ok_and(|docs| docs.contains(&gitlog_id));
    if !current {
        if let Some(text) = git_log_text(cwd, config.seed_limit).await {
            let tags = vec![
                "source:git".to_string(),
                "source:git-log".to_string(),
                head_tag,
                format!("harness:{}", config.harness),
            ];
            let item = RetainItem {
                content: text,
                context: format!("git commit-message history for {repo}"),
                document_id: gitlog_id,
                tags,
                strategy: "gitlog".to_string(),
                observation_scopes: "shared".to_string(),
                timestamp: git_newest_date(cwd).await,
                update_mode: None,
                metadata: json!({
                    "source": "git",
                    "repo": repo,
                    "head": head,
                }),
            };
            if let Err(error) = retain_one(client, item).await {
                tracing::debug!(?error, "hindsight gitlog retain failed");
            }
        }
    }
    if config.git_ingest == GitIngest::Full {
        deepen_diffs(client, cwd, &repo, &ids, &config.harness).await;
    }
    Some(cold)
}

async fn deepen_diffs(
    client: &Client,
    cwd: &Path,
    repo: &str,
    known: &BTreeSet<String>,
    harness: &str,
) {
    let Some(shas) = git_recent_shas(cwd, DEEPEN_DIFF_TARGET).await else {
        return;
    };
    for sha in shas {
        if known.contains(&format!("git:{sha}")) {
            continue;
        }
        let Some(content) = git_commit_content(cwd, &sha, repo).await else {
            continue;
        };
        let item = RetainItem {
            content,
            context: format!("git commit in {repo}"),
            document_id: format!("git:{sha}"),
            tags: vec!["source:git".to_string(), format!("harness:{harness}")],
            strategy: "git".to_string(),
            observation_scopes: "shared".to_string(),
            timestamp: None,
            update_mode: None,
            metadata: json!({"source": "git", "repo": repo, "commit": sha}),
        };
        if let Err(error) = retain_one(client, item).await {
            tracing::debug!(?error, "hindsight git commit retain failed");
        }
    }
}

async fn retain_one(client: &Client, item: RetainItem) -> Result<(), super::client::RetainFailure> {
    client
        .retain(
            &RetainRequest {
                items: vec![item],
                asynchronous: true,
                operation_id: None,
            },
            HTTP_TIMEOUT,
        )
        .await
}

/// Run the bounded structural survey and record its baseline marker.
async fn ensure_survey(
    client: &Client,
    config: &Config,
    cwd: &Path,
    cold: bool,
) -> anyhow::Result<()> {
    let Some(head) = git_head(cwd).await else {
        return Ok(());
    };
    let uploads = client
        .list_document_ids("source:upload", "all_strict", HTTP_TIMEOUT)
        .await?;
    let findings_present = SURVEY_DOC_IDS.iter().all(|id| uploads.contains(*id));
    let markers = client
        .list_document_ids("source:survey-baseline", "all_strict", HTTP_TIMEOUT)
        .await?;
    let mut since_last: Option<usize> = None;
    for marker in &markers {
        let Some(sha) = marker.strip_prefix("survey-baseline:") else {
            continue;
        };
        if let Some(behind) = commits_since(cwd, sha).await {
            since_last = Some(since_last.map_or(behind, |current: usize| current.min(behind)));
        }
    }
    let due = cold
        || !findings_present
        || markers.is_empty()
        || (config.survey_refresh_commits > 0
            && since_last.is_some_and(|behind| {
                behind >= usize::try_from(config.survey_refresh_commits).unwrap_or(usize::MAX)
            }));
    if !due {
        return Ok(());
    }
    for doc in build_survey_docs(cwd) {
        let item = RetainItem {
            content: doc.body,
            context: doc.title,
            document_id: doc.id,
            tags: vec![
                "source:upload".to_string(),
                "source:survey".to_string(),
                format!("harness:{}", config.harness),
            ],
            strategy: "survey".to_string(),
            observation_scopes: "shared".to_string(),
            timestamp: None,
            update_mode: None,
            metadata: json!({"source": "survey"}),
        };
        if let Err(error) = retain_one(client, item).await {
            tracing::debug!(?error, "hindsight survey document retain failed");
        }
    }
    let marker = RetainItem {
        content: format!("Hindsight structural survey completed at commit {}. (Internal marker: no memories are extracted from this document.)", &head[..head.len().min(12)]),
        context: "hindsight codebase-survey baseline".to_string(),
        document_id: format!("survey-baseline:{head}"),
        tags: vec!["source:survey-baseline".to_string()],
        strategy: "survey".to_string(),
        observation_scopes: "shared".to_string(),
        timestamp: None,
        update_mode: None,
        metadata: json!({"source": "survey"}),
    };
    if let Err(error) = retain_one(client, marker).await {
        tracing::debug!(?error, "hindsight survey baseline retain failed");
    }
    Ok(())
}

struct SurveyDoc {
    id: String,
    title: String,
    body: String,
}

/// A deterministic, bounded structural survey. The JS survey delegates to a
/// coding agent; this bridge has no extension host or bundled MCP server, so
/// it records the facts it can establish from the checkout instead of
/// silently leaving the bank without a survey.
fn build_survey_docs(cwd: &Path) -> Vec<SurveyDoc> {
    let root = cwd.to_path_buf();
    let entries = read_entries(&root);
    let manifests = read_manifest_notes(&root);
    let readme = read_bounded(&root.join("README.md"));
    let readme_headings = readme
        .as_deref()
        .map(|text| {
            text.lines()
                .filter(|line| line.trim_start().starts_with('#'))
                .take(24)
                .map(|line| line.trim().to_string())
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default();
    let component_body = format!(
        "Repository checkout: {}\n\nTop-level entries:\n{}\n\nManifests and build files:\n{}",
        root.display(),
        entries,
        manifests
    );
    let concepts_body = format!(
        "README headings and vocabulary for this repository:\n{}\n\nREADME excerpt:\n{}",
        readme_headings,
        readme
            .as_deref()
            .map(|text| text.chars().take(4_000).collect::<String>())
            .unwrap_or_default()
    );
    let conventions_body = format!(
        "Repository conventions inferred from checkout files:\n- Top-level entries: {entries}\n- Build manifests: {manifests}\n\nThe survey intentionally excludes AGENTS.md, CLAUDE.md, and other agent-instruction files."
    );
    let stack_body = format!("Technology and feature inventory from the checkout:\n{manifests}");
    vec![
        SurveyDoc {
            id: "repository-component-map".to_string(),
            title: "Repository component map".to_string(),
            body: component_body,
        },
        SurveyDoc {
            id: "repository-core-concepts".to_string(),
            title: "Repository core concepts".to_string(),
            body: concepts_body,
        },
        SurveyDoc {
            id: "repository-conventions-and-patterns".to_string(),
            title: "Repository conventions and patterns".to_string(),
            body: conventions_body,
        },
        SurveyDoc {
            id: "repository-tech-stack-and-features".to_string(),
            title: "Repository tech stack and features".to_string(),
            body: stack_body,
        },
    ]
}

fn read_entries(root: &Path) -> String {
    let mut names = Vec::new();
    let Ok(entries) = fs::read_dir(root) else {
        return names.join(", ");
    };
    for entry in entries.flatten().take(120) {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name == ".git" || name == "target" || name == "node_modules" {
            continue;
        }
        names.push(format!(
            "{name}{}",
            if entry.path().is_dir() { "/" } else { "" }
        ));
    }
    names.sort();
    names.join(", ")
}

fn read_manifest_notes(root: &Path) -> String {
    let candidates = [
        "Cargo.toml",
        "Cargo.lock",
        "package.json",
        "pyproject.toml",
        "go.mod",
        "README.md",
        "rustfmt.toml",
    ];
    let mut notes = Vec::new();
    for name in candidates {
        let path = root.join(name);
        let Some(text) = read_bounded(&path) else {
            continue;
        };
        let excerpt = text
            .lines()
            .filter(|line| !line.trim().is_empty())
            .take(18)
            .collect::<Vec<_>>()
            .join("\n");
        if !excerpt.is_empty() {
            notes.push(format!("[{name}]\n{excerpt}"));
        }
    }
    notes.join("\n\n")
}

fn read_bounded(path: &Path) -> Option<String> {
    let bytes = fs::read(path).ok()?;
    let limit = bytes.len().min(MAX_SURVEY_BYTES);
    Some(String::from_utf8_lossy(&bytes[..limit]).into_owned())
}

async fn has_git(cwd: &Path) -> bool {
    git(cwd, &["rev-parse", "--is-inside-work-tree"])
        .await
        .is_some()
        && git(cwd, &["rev-parse", "--verify", "HEAD"]).await.is_some()
}

async fn git_head(cwd: &Path) -> Option<String> {
    git(cwd, &["rev-parse", "HEAD"]).await
}

async fn repo_name(cwd: &Path) -> Option<String> {
    // A linked worktree's `--show-toplevel` is the worktree, but the JS
    // `repoNameOf` uses the main project root; the common Git dir is the
    // stable source for the shared `gitlog:<repo>` document.
    if let Some(common) = git(
        cwd,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )
    .await
    {
        let common = PathBuf::from(common.trim());
        let root = if common.file_name().is_some_and(|name| name == ".git") {
            common.parent().unwrap_or(&common)
        } else {
            &common
        };
        if let Some(name) = root.file_name() {
            return Some(name.to_string_lossy().into_owned());
        }
    }
    if let Some(root) = git(cwd, &["rev-parse", "--show-toplevel"]).await {
        return Path::new(root.trim())
            .file_name()
            .map(|name| name.to_string_lossy().into_owned());
    }
    cwd.file_name()
        .map(|name| name.to_string_lossy().into_owned())
}

async fn git_log_text(cwd: &Path, limit: u64) -> Option<String> {
    let limit = limit.max(1).to_string();
    let format = "--format=%h\x1f%ad\x1f%an\x1f%s\x1f%b\x1e";
    let raw = git(
        cwd,
        &["log", "-n", &limit, "--no-merges", "--date=short", format],
    )
    .await?;
    let mut out = Vec::new();
    for record in raw.split('\x1e') {
        let record = record.trim();
        if record.is_empty() {
            continue;
        }
        let fields = record.split('\x1f').collect::<Vec<_>>();
        if fields.len() < 4 {
            continue;
        }
        let body = if fields.get(4).is_some_and(|body| !body.trim().is_empty()) {
            format!("\n\n{}", fields[4].trim())
        } else {
            String::new()
        };
        let msg = format!("{}{body}", fields[3]);
        out.push(format!("{} {} {} {}", fields[0], fields[1], fields[2], msg));
    }
    (!out.is_empty()).then(|| out.join("\n\n---\n\n"))
}

async fn git_newest_date(cwd: &Path) -> Option<String> {
    git(cwd, &["log", "-n", "1", "--no-merges", "--format=%aI"]).await
}

async fn git_recent_shas(cwd: &Path, limit: usize) -> Option<Vec<String>> {
    let limit = limit.to_string();
    let raw = git(cwd, &["rev-list", "-n", &limit, "HEAD"]).await?;
    Some(
        raw.lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(ToString::to_string)
            .collect(),
    )
}

async fn git_commit_content(cwd: &Path, sha: &str, repo: &str) -> Option<String> {
    let format = "--format=%H\x1f%an\x1f%aI\x1f%s\x1f%b";
    let show = git(cwd, &["show", "-s", format, sha]).await?;
    let mut fields = show.split('\x1f');
    let full = fields.next()?.trim();
    let author = fields.next().unwrap_or_default().trim();
    let date = fields.next().unwrap_or_default().trim();
    let subject = fields.next().unwrap_or_default().trim();
    let body = fields.next().unwrap_or_default().trim();
    let diff = git(cwd, &["show", "--format=", sha])
        .await
        .unwrap_or_default();
    Some(format!(
        "REF-ID: git:{} Git commit {} in the {repo} repository ({author}, {date}).\nMessage: {subject}{}\nDiff: {diff}",
        &full[..full.len().min(12)],
        &full[..full.len().min(12)],
        if body.is_empty() { String::new() } else { format!("\n\n{body}") },
    ))
}

async fn commits_since(cwd: &Path, sha: &str) -> Option<usize> {
    let range = format!("{sha}..HEAD");
    git(cwd, &["rev-list", "--count", &range])
        .await
        .and_then(|value| value.trim().parse().ok())
}

async fn git(cwd: &Path, args: &[&str]) -> Option<String> {
    let mut command = TokioCommand::new("git");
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
