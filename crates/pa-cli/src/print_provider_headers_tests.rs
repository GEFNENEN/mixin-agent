//! Regression coverage for the headless print direct-call provider headers:
//! the print seams that reach the provider themselves (`/compact`, `/refine`,
//! and the turn-boundary compaction arms) must hand the provider the live
//! provider target's auth headers on the model. A provider that routes on a
//! required header rejects a header-less call (`opencode-go`:
//! `400 MissingSessionID`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use pa_ai::registry::{register_api_provider, unregister_api_providers, Provider};
use pa_ai::types::{Context, SimpleStreamOptions, StreamOptions};
use pa_core::session::manager::SessionManager;
use pa_core::session_engine::engine::{create_session, SessionEngineConfig};
use pa_core::session_engine::provider_adapter::ProviderTarget;
use pa_types::ai::Model;
use serde_json::json;

use crate::print_runtime::ProviderTargetSlot;

const TARGET_HEADER: &str = "x-print-target";

fn target_headers() -> BTreeMap<String, String> {
    BTreeMap::from([(TARGET_HEADER.to_string(), "carried".to_string())])
}

/// A provider that records the headers of every direct call and answers with
/// an empty refinement plan (valid text for a compaction summary too). The
/// recorded map merges the model headers with the caller's stream-option
/// headers, the same union a real provider sends on the wire.
struct RecordingProvider {
    api: &'static str,
    calls: std::sync::Mutex<Vec<BTreeMap<String, String>>>,
}

impl RecordingProvider {
    fn new(api: &'static str) -> Arc<Self> {
        Arc::new(Self {
            api,
            calls: std::sync::Mutex::new(Vec::new()),
        })
    }

    fn reply(
        &self,
        model: &Model,
        option_headers: Option<std::collections::HashMap<String, String>>,
    ) -> pa_ai::AssistantMessageEventStream {
        let mut headers = BTreeMap::new();
        for (name, value) in model.headers.iter().flatten() {
            headers.insert(name.clone(), value.clone());
        }
        for (name, value) in option_headers.into_iter().flatten() {
            headers.insert(name, value);
        }
        self.calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(headers);
        let message = pa_ai::faux::faux_assistant_text_message(
            r#"{"summary":"no changes","edits":[]}"#,
            pa_ai::faux::FauxAssistantMessageOptions::default(),
        );
        let (writer, stream) = pa_ai::AssistantMessageEventStream::new();
        writer.push(pa_types::ai::AssistantMessageEvent::Done {
            reason: pa_types::ai::DoneStopReason::Stop,
            message: message.clone(),
        });
        writer.end(Some(message));
        stream
    }

    fn recorded(&self) -> Vec<BTreeMap<String, String>> {
        self.calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl Provider for RecordingProvider {
    fn api(&self) -> &str {
        self.api
    }

    fn stream(
        &self,
        model: &Model,
        _context: &Context,
        options: Option<&StreamOptions>,
    ) -> pa_ai::AssistantMessageEventStream {
        self.reply(model, options.and_then(|options| options.headers.clone()))
    }

    fn stream_simple(
        &self,
        model: &Model,
        _context: &Context,
        options: Option<&SimpleStreamOptions>,
    ) -> pa_ai::AssistantMessageEventStream {
        self.reply(
            model,
            options.and_then(|options| options.base.headers.clone()),
        )
    }
}

/// Removes the test provider from the global registry on every exit path.
struct RegisteredProvider(&'static str);

impl RegisteredProvider {
    fn install(provider: &Arc<RecordingProvider>) -> Self {
        let api = provider.api;
        let provider: Arc<RecordingProvider> = Arc::clone(provider);
        register_api_provider(provider, Some(api));
        Self(api)
    }
}

impl Drop for RegisteredProvider {
    fn drop(&mut self) {
        unregister_api_providers(self.0);
    }
}

fn test_dirs() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let dir = tempfile::tempdir().expect("tempdir");
    let cwd = dir.path().join("project");
    let agent_dir = dir.path().join("agent");
    std::fs::create_dir_all(&cwd).unwrap();
    std::fs::create_dir_all(&agent_dir).unwrap();
    (dir, cwd, agent_dir)
}

fn user_message(text: &str) -> pa_types::session::AgentMessage {
    pa_types::session::AgentMessage::User(pa_types::ai::UserMessage {
        content: pa_types::ai::UserContent::Text(text.to_string()),
        timestamp: 0,
        rest: serde_json::Map::default(),
    })
}

/// A seeded persisted session over the threshold: the latest assistant usage
/// anchors the context estimate (100k of a 128k window) and the trailing user
/// message keeps the compaction cut outside the recent turn.
fn seeded_manager(cwd: &Path) -> SessionManager {
    let mut manager = SessionManager::persisted(cwd, &cwd.join("sessions"));
    manager
        .append_message(user_message("old question"))
        .unwrap();
    manager
        .append_message(pa_types::session::AgentMessage::Assistant(
            pa_types::ai::AssistantMessage {
                content: vec![pa_types::ai::AssistantContentBlock::Text(
                    pa_types::ai::TextContent {
                        text: "old answer".to_string(),
                        text_signature: None,
                        rest: serde_json::Map::default(),
                    },
                )],
                api: "test".to_string(),
                provider: "test".to_string(),
                model: "print-header-test".to_string(),
                response_model: None,
                response_id: None,
                response_headers: None,
                diagnostics: None,
                usage: pa_types::ai::Usage {
                    input: 100_000,
                    output: 0,
                    cache_read: 0,
                    cache_write: 0,
                    total_tokens: 100_000,
                    cost: pa_types::ai::UsageCost::default(),
                },
                stop_reason: pa_types::ai::StopReason::Stop,
                stop_reason_raw: None,
                error_message: None,
                timestamp: 0,
                rest: serde_json::Map::default(),
            },
        ))
        .unwrap();
    manager
        .append_message(user_message("latest question"))
        .unwrap();
    manager
}

/// The bare print model the engine resolves (no headers of its own).
fn bare_model(api: &'static str) -> Model {
    Model {
        id: "print-header-test".into(),
        name: "Print header test".into(),
        api: api.to_string(),
        provider: "test".into(),
        base_url: "http://localhost".into(),
        reasoning: false,
        thinking_level_map: None,
        input: vec![pa_types::ai::ModelInput::Text],
        cost: pa_types::ai::ModelCost {
            input: pa_types::JsNumber::from(0.0),
            output: pa_types::JsNumber::from(0.0),
            cache_read: pa_types::JsNumber::from(0.0),
            cache_write: pa_types::JsNumber::from(0.0),
        },
        context_window: 128_000,
        max_tokens: 100,
        max_tokens_explicit: false,
        featured: None,
        serving: None,
        headers: None,
        compat: None,
    }
}

struct PrintFixture {
    engine: pa_core::session_engine::engine::SessionEngine,
    model: Model,
    provider_target: ProviderTargetSlot,
    cwd: PathBuf,
    agent_dir: PathBuf,
    _dir: tempfile::TempDir,
}

/// One print-root engine over a seeded session: turns ride a scripted stream
/// and direct calls reach the recording provider under `api`; the provider
/// target slot holds the given auth headers (or no target at all).
async fn print_fixture(
    api: &'static str,
    headers: Option<BTreeMap<String, String>>,
) -> PrintFixture {
    let (dir, cwd, agent_dir) = test_dirs();
    std::fs::write(
        agent_dir.join("settings.json"),
        json!({
            "compaction": { "thresholdPercent": 50, "reserveTokens": 200, "keepRecentTokens": 1 },
            "autoRefine": { "enabled": false },
        })
        .to_string(),
    )
    .unwrap();
    let model = bare_model(api);
    let agent_model = pa_agent::types::Model {
        id: model.id.clone(),
        name: model.name.clone(),
        api: model.api.clone(),
        provider: model.provider.clone(),
        base_url: model.base_url.clone(),
        reasoning: false,
        cost: pa_agent::types::UsageCost::default(),
        context_window: model.context_window,
        max_tokens: model.max_tokens,
        max_tokens_explicit: false,
    };
    let scripted = Arc::new(pa_agent::scripted::ScriptedProvider::new(
        agent_model.clone(),
    ));
    scripted.push_text_turn("done");
    let engine = create_session(SessionEngineConfig {
        cwd: cwd.clone(),
        agent_dir: agent_dir.clone(),
        model: Some(agent_model),
        stream_fn: Some(scripted.stream_fn()),
        session_manager: Some(seeded_manager(&cwd)),
        daemonless: true,
        model_info: Some(model.clone()),
        ..Default::default()
    })
    .await
    .expect("the engine builds");
    let provider_target: ProviderTargetSlot =
        Arc::new(std::sync::RwLock::new(headers.map(|headers| {
            ProviderTarget {
                api_key: Some("sk-print-header-test".to_string()),
                model: model.clone(),
                service_tier: None,
                headers: Some(headers),
            }
        })));
    PrintFixture {
        engine,
        model,
        provider_target,
        cwd,
        agent_dir,
        _dir: dir,
    }
}

fn run_options(cwd: &Path, agent_dir: &Path, messages: Vec<String>) -> crate::mode::RunOptions {
    crate::mode::RunOptions {
        app_mode: crate::mode::AppMode::Print,
        config: crate::mode::RuntimeConfig {
            cwd: cwd.to_path_buf(),
            agent_dir: agent_dir.to_path_buf(),
            ..Default::default()
        },
        session: crate::mode::SessionOptions::default(),
        messages,
        file_args: Vec::new(),
        daemon_socket: None,
        a2a: crate::args::A2aArgs::default(),
        list_models: None,
        initial_message: None,
        initial_images: Vec::new(),
        verbose: false,
        offline: true,
        agents_view_requested: false,
        attach_agent: None,
    }
}

/// Drive the production print root entry (`run_prompts_and_emit`) with the
/// fixture's model and provider target slot, as `print_mode_main` does.
async fn run_print_root(fixture: PrintFixture, messages: Vec<&str>) -> i32 {
    let options = run_options(
        &fixture.cwd,
        &fixture.agent_dir,
        messages.into_iter().map(str::to_string).collect(),
    );
    let root_node =
        crate::print_rlm::root_node(&options, &SessionManager::in_memory(&fixture.cwd), None);
    let engine = Arc::new(fixture.engine);
    crate::print_runtime::run_prompts_and_emit(
        &engine,
        &fixture.model,
        &fixture.provider_target,
        Some("sk-print-header-test".to_string()),
        &options,
        &root_node,
    )
    .await
    .expect("the print run completes")
}

fn assert_carried(calls: &[BTreeMap<String, String>]) {
    assert!(!calls.is_empty(), "the direct call reached the provider");
    for headers in calls {
        assert_eq!(
            headers.get(TARGET_HEADER).map(String::as_str),
            Some("carried"),
            "every direct provider call carries the target header: {calls:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_print_compact_command_carries_target_headers() {
    const API: &str = "test-print-headers-compact";
    let provider = RecordingProvider::new(API);
    let _registration = RegisteredProvider::install(&provider);
    let fixture = print_fixture(API, Some(target_headers())).await;
    let exit = run_print_root(fixture, vec!["/compact"]).await;
    assert_eq!(exit, 0);
    assert_carried(&provider.recorded());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_print_refine_command_carries_target_headers() {
    const API: &str = "test-print-headers-refine";
    let provider = RecordingProvider::new(API);
    let _registration = RegisteredProvider::install(&provider);
    let fixture = print_fixture(API, Some(target_headers())).await;
    let exit = run_print_root(fixture, vec!["/refine"]).await;
    assert_eq!(exit, 0);
    assert_carried(&provider.recorded());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_print_threshold_compaction_carries_target_headers() {
    const API: &str = "test-print-headers-threshold";
    let provider = RecordingProvider::new(API);
    let _registration = RegisteredProvider::install(&provider);
    let fixture = print_fixture(API, Some(target_headers())).await;
    let exit = run_print_root(fixture, vec!["hello"]).await;
    assert_eq!(exit, 0);
    assert_carried(&provider.recorded());
}

#[tokio::test(flavor = "multi_thread")]
async fn print_direct_calls_stay_headerless_without_target_headers() {
    const API: &str = "test-print-headers-none";
    let provider = RecordingProvider::new(API);
    let _registration = RegisteredProvider::install(&provider);
    let fixture = print_fixture(API, None).await;
    let exit = run_print_root(fixture, vec!["/compact"]).await;
    assert_eq!(exit, 0);
    let calls = provider.recorded();
    assert!(!calls.is_empty(), "the direct call reached the provider");
    for headers in &calls {
        assert!(
            !headers.contains_key(TARGET_HEADER),
            "no target keeps the request header-less: {calls:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_headless_engine_merges_target_headers_only_when_present() {
    const API: &str = "test-print-headers-helper";
    let fixture = print_fixture(API, None).await;
    let headless = crate::print_runtime::HeadlessEngine {
        engine: fixture.engine,
        model: fixture.model,
        api_key: Some("sk-print-header-test".to_string()),
        provider_target: fixture.provider_target,
        rpc_bash_wake: None,
        cron_store: None,
        cron_active_session_id: None,
    };
    let bare = headless.model_with_target_headers();
    assert!(bare.headers.is_none(), "no target keeps the model bare");
    *headless
        .provider_target
        .write()
        .expect("provider target lock") = Some(ProviderTarget {
        api_key: Some("sk-print-header-test".to_string()),
        model: headless.model.clone(),
        service_tier: None,
        headers: Some(target_headers()),
    });
    let merged = headless.model_with_target_headers();
    assert_eq!(
        merged
            .headers
            .as_ref()
            .and_then(|headers| headers.get(TARGET_HEADER))
            .map(String::as_str),
        Some("carried")
    );
    assert!(
        headless.model.headers.is_none(),
        "the engine's stored model stays bare"
    );
}
