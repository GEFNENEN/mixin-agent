//! Regression coverage for the RPC direct-call provider headers: the RPC
//! seams that reach the provider themselves (`compact`, `refine`, and both
//! automatic threshold-compaction paths) must hand the provider the live
//! target's auth headers on the model. A provider that routes on a required
//! header rejects a header-less call (`opencode-go`: `400 MissingSessionID`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{json, Value};
use tokio::sync::mpsc::UnboundedReceiver;

use pa_ai::registry::{register_api_provider, unregister_api_providers, Provider};
use pa_ai::types::{Context, SimpleStreamOptions, StreamOptions};
use pa_core::session::manager::SessionManager;
use pa_core::session_engine::engine::{create_session, SessionEngineConfig};
use pa_core::session_engine::provider_adapter::ProviderTarget;

use super::commands::{handle_command, kick_queue_pump, RpcState};
use super::protocol::RpcCommand;
use super::session::{RpcEngineHandle, RpcSession};
use super::LineWriter;

const TARGET_HEADER: &str = "x-rpc-target";

fn target_headers() -> BTreeMap<String, String> {
    BTreeMap::from([(TARGET_HEADER.to_string(), "carried".to_string())])
}

/// A provider that records the model headers of every direct call and answers
/// with an empty refinement plan (valid text for a compaction summary too).
struct RecordingProvider {
    api: &'static str,
    calls: std::sync::Mutex<Vec<Option<BTreeMap<String, String>>>>,
}

impl RecordingProvider {
    fn new(api: &'static str) -> Arc<Self> {
        Arc::new(Self {
            api,
            calls: std::sync::Mutex::new(Vec::new()),
        })
    }

    fn reply(&self, model: &pa_types::ai::Model) -> pa_ai::AssistantMessageEventStream {
        self.calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(model.headers.clone());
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

    fn recorded(&self) -> Vec<Option<BTreeMap<String, String>>> {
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
        model: &pa_types::ai::Model,
        _context: &Context,
        _options: Option<&StreamOptions>,
    ) -> pa_ai::AssistantMessageEventStream {
        self.reply(model)
    }

    fn stream_simple(
        &self,
        model: &pa_types::ai::Model,
        _context: &Context,
        _options: Option<&SimpleStreamOptions>,
    ) -> pa_ai::AssistantMessageEventStream {
        self.reply(model)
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

pub(super) fn test_dirs() -> (tempfile::TempDir, PathBuf, PathBuf) {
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

/// A seeded session over the threshold: the latest assistant usage anchors
/// the context estimate (100k of a 128k window) and the trailing user message
/// keeps the compaction cut outside the recent turn.
fn seeded_manager(cwd: &Path) -> SessionManager {
    let mut manager = SessionManager::in_memory(cwd);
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
                model: "rpc-header-test".to_string(),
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

pub(super) async fn engine_with_target(
    cwd: &Path,
    agent_dir: &Path,
    api: &'static str,
    headers: Option<BTreeMap<String, String>>,
) -> RpcEngineHandle {
    std::fs::write(
        agent_dir.join("settings.json"),
        r#"{"compaction":{"thresholdPercent":50,"reserveTokens":200,"keepRecentTokens":1}}"#,
    )
    .unwrap();
    let model = pa_agent::types::Model {
        id: "rpc-header-test".into(),
        name: "RPC header test".into(),
        api: "test".into(),
        provider: "test".into(),
        base_url: "http://localhost".into(),
        reasoning: false,
        cost: pa_agent::types::UsageCost::default(),
        context_window: 128_000,
        max_tokens: 100,
        max_tokens_explicit: false,
    };
    let scripted = Arc::new(pa_agent::scripted::ScriptedProvider::new(model.clone()));
    scripted.push_text_turn("done");
    let engine = create_session(SessionEngineConfig {
        cwd: cwd.to_path_buf(),
        agent_dir: agent_dir.to_path_buf(),
        model: Some(model.clone()),
        stream_fn: Some(scripted.stream_fn()),
        session_manager: Some(seeded_manager(cwd)),
        ..Default::default()
    })
    .await
    .expect("the engine builds");
    let handle_model = pa_types::ai::Model {
        id: model.id,
        name: model.name,
        api: api.to_string(),
        provider: model.provider,
        base_url: model.base_url,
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
    };
    let provider_target = Arc::new(std::sync::RwLock::new(headers.map(|headers| {
        ProviderTarget {
            api_key: Some("sk-rpc-header-test".to_string()),
            model: handle_model.clone(),
            service_tier: None,
            headers: Some(headers),
        }
    })));
    RpcEngineHandle {
        engine: Arc::new(engine),
        model: handle_model,
        api_key: Some("sk-rpc-header-test".to_string()),
        provider_target,
        bash_wake: Arc::default(),
        session_lease: None,
        cron_store: None,
        cron_active_session_id: None,
    }
}

pub(super) async fn rpc_state(
    handle: RpcEngineHandle,
    cwd: PathBuf,
    agent_dir: PathBuf,
) -> (Arc<RpcState>, UnboundedReceiver<Value>) {
    let last_goal = handle.engine.goal_state().await;
    let (tx, frames) = tokio::sync::mpsc::unbounded_channel();
    let writer = LineWriter {
        tx,
        pending: Arc::default(),
    };
    let state = Arc::new(RpcState {
        session: Arc::new(RpcSession::adopt(handle, None, writer.clone()).await),
        writer,
        cwd,
        agent_dir,
        compacting: Arc::default(),
        autonomous: Arc::new(tokio::sync::Mutex::new(
            pa_core::autonomous::create_autonomous_runtime_state(None, None),
        )),
        last_goal: Arc::new(tokio::sync::Mutex::new(last_goal)),
        queue_pump: Arc::default(),
        pump_suspended: Arc::default(),
        model_ops: Arc::default(),
        session_ops: Arc::default(),
        cron_scheduler: Arc::new(tokio::sync::Mutex::new(None)),
    });
    (state, frames)
}

fn command(name: &str, payload: Value) -> RpcCommand {
    RpcCommand {
        id: None,
        command: name.to_string(),
        payload,
    }
}

async fn wait_for_frame(frames: &mut UnboundedReceiver<Value>, wanted: &str) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let frame = tokio::time::timeout_at(deadline, frames.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for {wanted}"))
            .expect("the connection writer stays live");
        if frame.get("type").and_then(Value::as_str) == Some(wanted) {
            return frame;
        }
    }
}

fn assert_carried(calls: &[Option<BTreeMap<String, String>>]) {
    assert!(!calls.is_empty(), "the direct call reached the provider");
    for headers in calls {
        assert_eq!(
            headers
                .as_ref()
                .and_then(|headers| headers.get(TARGET_HEADER))
                .map(String::as_str),
            Some("carried"),
            "every direct provider call carries the target header: {calls:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_handle_model_merges_target_headers_only_when_present() {
    let (_dir, cwd, agent_dir) = test_dirs();
    let handle = engine_with_target(&cwd, &agent_dir, "test-rpc-headers-helper", None).await;
    let bare = handle.model_with_target_headers();
    assert!(bare.headers.is_none(), "no target keeps the model bare");
    *handle
        .provider_target
        .write()
        .expect("provider target lock") = Some(ProviderTarget {
        api_key: Some("sk-rpc-header-test".to_string()),
        model: handle.model.clone(),
        service_tier: None,
        headers: Some(target_headers()),
    });
    let merged = handle.model_with_target_headers();
    assert_eq!(
        merged
            .headers
            .as_ref()
            .and_then(|headers| headers.get(TARGET_HEADER))
            .map(String::as_str),
        Some("carried")
    );
    assert!(
        handle.model.headers.is_none(),
        "the handle's stored model stays bare"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_compact_command_carries_target_headers() {
    const API: &str = "test-rpc-headers-compact";
    let (_dir, cwd, agent_dir) = test_dirs();
    let provider = RecordingProvider::new(API);
    let _registration = RegisteredProvider::install(&provider);
    let handle = engine_with_target(&cwd, &agent_dir, API, Some(target_headers())).await;
    let (state, mut frames) = rpc_state(handle, cwd, agent_dir).await;
    let response = handle_command(&state, command("compact", json!({}))).await;
    assert_eq!(response["success"], true, "{response}");
    wait_for_frame(&mut frames, "compaction_end").await;
    assert_carried(&provider.recorded());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_refine_command_carries_target_headers() {
    const API: &str = "test-rpc-headers-refine";
    let (_dir, cwd, agent_dir) = test_dirs();
    let provider = RecordingProvider::new(API);
    let _registration = RegisteredProvider::install(&provider);
    let handle = engine_with_target(&cwd, &agent_dir, API, Some(target_headers())).await;
    let (state, _frames) = rpc_state(handle, cwd, agent_dir).await;
    let response = handle_command(&state, command("refine", json!({"global": true}))).await;
    assert_eq!(response["success"], true, "{response}");
    assert_carried(&provider.recorded());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_threshold_hook_carries_target_headers() {
    const API: &str = "test-rpc-headers-hook";
    let (_dir, cwd, agent_dir) = test_dirs();
    let provider = RecordingProvider::new(API);
    let _registration = RegisteredProvider::install(&provider);
    let handle = engine_with_target(&cwd, &agent_dir, API, Some(target_headers())).await;
    let (state, mut frames) = rpc_state(handle, cwd, agent_dir).await;
    let response =
        handle_command(&state, command("prompt", json!({"message": "new prompt"}))).await;
    assert_eq!(response["success"], true, "{response}");
    wait_for_frame(&mut frames, "compaction_end").await;
    assert_carried(&provider.recorded());
    state
        .session
        .handle()
        .await
        .engine
        .session
        .agent()
        .wait_for_idle()
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_queue_pump_carries_target_headers() {
    const API: &str = "test-rpc-headers-pump";
    let (_dir, cwd, agent_dir) = test_dirs();
    let provider = RecordingProvider::new(API);
    let _registration = RegisteredProvider::install(&provider);
    let handle = engine_with_target(&cwd, &agent_dir, API, Some(target_headers())).await;
    let engine = Arc::clone(&handle.engine);
    let (state, mut frames) = rpc_state(handle, cwd, agent_dir).await;
    kick_queue_pump(&state, &engine);
    wait_for_frame(&mut frames, "compaction_end").await;
    assert_carried(&provider.recorded());
}
