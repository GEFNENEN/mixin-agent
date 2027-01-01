//! ACP `session/list` and `session/load` over the daemon's saved-session
//! catalog. The ACP session id is the prime-agent session id, so the ids
//! `session/new`, `session/list` and `session/load` report round-trip.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use pa_types::daemon::{DaemonCommand, DaemonSessionLifecycle};
use serde_json::{json, Map, Value};
use tokio::sync::Mutex;

use super::daemon::{
    admit_session, attach_load_target, create_daemon_session, detach_daemon_session,
    reserve_session_slot, resolve_attached_daemon_session, resolve_session_mcp_servers,
    DaemonAcpOptions, DaemonAcpState, DaemonBinding,
};
use super::jsonrpc;
use super::producer::FrameSink;
use super::types::{self, AcpSessionUpdate, TextBlock};
use super::wire_events::{wire_updates, WireMappingState};
use crate::daemon_link::{DaemonLink, RequestTarget};
use crate::summary::summary_str;

/// The most session files one `session/list` page folds.
const LIST_PAGE_FILES: u64 = 100;

/// `session/list`: one page of the saved catalog as ACP `SessionInfo`
/// rows. The cursor is the catalog's own `nextCursor`.
pub(super) async fn handle_session_list(
    id: Value,
    params: Value,
    link: &Arc<DaemonLink>,
    state: &Arc<Mutex<DaemonAcpState>>,
    tx: FrameSink,
) {
    let cursor = params.get("cursor").and_then(Value::as_str);
    let page = match saved_sessions(link, state, Some(LIST_PAGE_FILES), cursor).await {
        Ok(page) => page,
        Err(error) => {
            let _ = tx.send(super::internal_error(&id, &error.to_string()));
            return;
        }
    };
    let cwd = params.get("cwd").and_then(Value::as_str);
    let sessions: Vec<Value> = page["sessions"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| {
            cwd.is_none_or(|cwd| {
                row["cwd"]
                    .as_str()
                    .is_some_and(|row_cwd| super::same_cwd(Path::new(cwd), Path::new(row_cwd)))
            })
        })
        .filter_map(session_info)
        .collect();
    let mut result = json!({ "sessions": sessions });
    if let Some(next_cursor) = page.get("nextCursor") {
        result["nextCursor"] = next_cursor.clone();
    }
    let _ = tx.send(jsonrpc::response(&id, &result));
}

/// One catalog row as an ACP `SessionInfo`; subagent sessions and sessions
/// without messages are not listed.
fn session_info(row: &Value) -> Option<Value> {
    if row["rlmDepth"].as_u64().unwrap_or(0) != 0 || row["messageCount"].as_u64().unwrap_or(0) == 0
    {
        return None;
    }
    let mut info = json!({ "sessionId": row["id"], "cwd": row["cwd"] });
    if let Some(title) = row["name"].as_str().or(row["firstMessage"].as_str()) {
        info["title"] = json!(title);
    }
    if let Some(modified) = row["modified"]
        .as_str()
        .filter(|modified| !modified.is_empty())
    {
        info["updatedAt"] = json!(modified);
    }
    Some(info)
}

/// The `list_saved_sessions` response data, addressed by the bound
/// session (its session dir).
async fn saved_sessions(
    link: &Arc<DaemonLink>,
    state: &Arc<Mutex<DaemonAcpState>>,
    limit: Option<u64>,
    cursor: Option<&str>,
) -> anyhow::Result<Value> {
    // Select and enqueue together: an already consumed move must not slip
    // between reading the active id and checking the reader's queue.
    let pending = {
        let guard = state.lock().await;
        link.dispatch_to(
            &DaemonCommand::ListSavedSessions {
                id: None,
                active_session_id: Some(guard.binding.active_session_id.clone()),
                cwd: None,
                session_dir: None,
                scope: Value::Null,
                limit,
                cursor: cursor.map(str::to_string),
                include_passive_children: None,
                root_session_file: None,
                rest: Map::default(),
            },
            RequestTarget::Binding,
        )?
    };
    let response = link.receive_response(pending).await?;
    if !response.success {
        anyhow::bail!(response
            .error
            .unwrap_or_else(|| "unknown error".to_string()));
    }
    Ok(response.data.unwrap_or(Value::Null))
}

/// `session/load`: open the saved session the id names, bind the
/// connection to it, and host it like `session/new`, replaying its
/// conversation before the response.
pub(super) async fn handle_session_load(
    id: Value,
    params: Value,
    link: &Arc<DaemonLink>,
    state: &Arc<Mutex<DaemonAcpState>>,
    options: &DaemonAcpOptions,
    tx: FrameSink,
) {
    let session_id = params
        .get("sessionId")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !reserve_session_slot(&id, state, &tx, Some(session_id)).await {
        return;
    }
    // Attach installs an event subscription on this socket only. Pin the
    // entire admission, including cleanup, so a restore of the previous
    // binding cannot turn an interrupted load into a silent success.
    let link = match link.pin_session() {
        Ok(link) => link,
        Err(error) => {
            let mut guard = state.lock().await;
            guard.load_events = None;
            guard.session_new_in_flight = false;
            let _ = tx.send(super::internal_error(&id, &error.to_string()));
            return;
        }
    };
    let params = types::NewSessionParams::parse(&params);
    match open_saved_session(&id, session_id, &params, &link, state, options).await {
        Ok((binding, history)) => {
            admit_session(id, params, binding, Some(history), &link, state, tx).await;
        }
        Err(error_response) => {
            let mut guard = state.lock().await;
            guard.pending_load = None;
            guard.load_events = None;
            guard.session_new_in_flight = false;
            drop(guard);
            let _ = tx.send(error_response);
        }
    }
}

/// Check the requested MCP servers against the saved session's cwd, open
/// the session through the daemon's create (which reuses the live worker
/// already serving the file), attach it, and read its stored conversation.
/// Returns the session's binding; `admit_session` rebinds the connection
/// once the admission succeeded. `Err` is the request's error response.
pub(super) async fn open_saved_session(
    id: &Value,
    session_id: &str,
    params: &types::NewSessionParams,
    link: &Arc<DaemonLink>,
    state: &Arc<Mutex<DaemonAcpState>>,
    options: &DaemonAcpOptions,
) -> Result<(DaemonBinding, Vec<Value>), Value> {
    let internal = |error: anyhow::Error| super::internal_error(id, &format!("{error:#}"));
    let catalog = saved_sessions(link, state, None, None)
        .await
        .map_err(internal)?;
    let Some(row) = catalog["sessions"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|row| row["id"].as_str() == Some(session_id))
    else {
        return Err(jsonrpc::invalid_params(
            id,
            &format!("Unknown session: {session_id}"),
        ));
    };
    let cwd = row["cwd"].as_str().unwrap_or_default();
    resolve_session_mcp_servers(id, &params.mcp_servers, Path::new(cwd))?;
    let mut create = options.create.clone();
    if let DaemonCommand::Create {
        session_path,
        no_session,
        lifecycle,
        config,
        ..
    } = &mut create
    {
        *session_path = row["path"].as_str().map(str::to_string);
        *no_session = None;
        *lifecycle = Some(DaemonSessionLifecycle::Resident);
        if let Some(config) = config.as_mut() {
            config["cwd"] = json!(cwd);
        }
    }
    let summary = create_daemon_session(link, create)
        .await
        .map_err(internal)?;
    let active_session_id = summary_str(&summary, "activeSessionId").to_string();
    if active_session_id.is_empty() || summary_str(&summary, "sessionId") != session_id {
        return Err(super::internal_error(
            id,
            "The daemon did not open the requested session",
        ));
    }
    let bound = state.lock().await.binding.clone();
    // Loading the session this connection already hosts keeps the binding.
    if active_session_id == bound.active_session_id && session_id == bound.session_id {
        let history = fetch_history(link, state, &active_session_id)
            .await
            .map_err(internal)?;
        return Ok((bound, history));
    }
    let loaded = DaemonBinding {
        active_session_id,
        session_id: session_id.to_string(),
        cwd: PathBuf::from(summary_str(&summary, "cwd")),
        client_owned: false,
        mcp_owner_id: bound.mcp_owner_id.clone(),
    };
    // `loaded` is the acknowledged subscription. Only `pending_load` follows
    // moves until admission verifies the latest target on this same socket.
    state.lock().await.pending_load = Some(loaded.clone());
    if let Err(error) = attach_load_target(link, &loaded.active_session_id, session_id).await {
        cleanup_failed_pending_load(link, state, &loaded.active_session_id, true).await;
        return Err(internal(error));
    }
    let live_loaded_id = state.lock().await.pending_load.as_ref().map_or_else(
        || loaded.active_session_id.clone(),
        |pending| pending.active_session_id.clone(),
    );
    match fetch_history(link, state, &live_loaded_id).await {
        Ok(history) => Ok((loaded, history)),
        Err(error) => {
            cleanup_failed_pending_load(link, state, &loaded.active_session_id, false).await;
            Err(internal(error))
        }
    }
}

/// Wait for any in-flight (including chained B -> C) re-host attaches for a
/// failed `session/load` while keeping `pending_load` tracked
/// so concurrent `session_binding` frames keep updating it, then clear the slot
/// and detach the settled worker unless it is the connection's live bound
/// worker (or, when `skip_if_unchanged`, the initial unattached worker).
pub(super) async fn cleanup_failed_pending_load(
    link: &Arc<DaemonLink>,
    state: &Arc<Mutex<DaemonAcpState>>,
    initial_active_session_id: &str,
    skip_if_unchanged: bool,
) {
    loop {
        let Some((detached, ())) = resolve_attached_daemon_session(state, |guard| {
            let current = guard.pending_load.as_ref().map_or_else(
                || initial_active_session_id.to_string(),
                |pending| pending.active_session_id.clone(),
            );
            if (skip_if_unchanged && current == initial_active_session_id)
                || current == guard.binding.active_session_id
            {
                guard.pending_load = None;
                return None;
            }
            // Keep `pending_load` tracked across `detach`
            // so any concurrent supersede (`B -> C`) while detaching is
            // observed on re-check rather than dropped.
            Some((current, ()))
        })
        .await
        else {
            return;
        };
        detach_daemon_session(link, &detached).await;
        let mut guard = state.lock().await;
        let unchanged = guard
            .pending_load
            .as_ref()
            .is_none_or(|pending| pending.active_session_id == detached);
        if unchanged {
            guard.pending_load = None;
            return;
        }
    }
}

/// The session's stored conversation (`get_messages`).
async fn fetch_history(
    link: &Arc<DaemonLink>,
    state: &Mutex<DaemonAcpState>,
    active_session_id: &str,
) -> anyhow::Result<Vec<Value>> {
    // Install the cut under the event consumer's lock. A delta can follow
    // the response on the wire before this task wakes to replay history.
    let pending = {
        let mut guard = state.lock().await;
        let pending = link.dispatch(&DaemonCommand::GetMessages {
            id: None,
            active_session_id: active_session_id.to_string(),
            page: None,
            capabilities: None,
            rest: Map::default(),
        })?;
        if let Some(load) = &mut guard.load_events {
            load.history_request = Some(pending.0.clone());
        }
        pending
    };
    let response = link.receive_response(pending).await?;
    if !response.success {
        anyhow::bail!(response
            .error
            .unwrap_or_else(|| "unknown error".to_string()));
    }
    Ok(response
        .data
        .and_then(|data| data.get("messages").and_then(Value::as_array).cloned())
        .unwrap_or_default())
}

/// The stored conversation as `session/update`s, in order. User text is
/// a `user_message_chunk`; assistant and tool-result messages go through
/// the live event mapping as the events their live turn streamed.
pub(super) fn history_updates(
    messages: &[Value],
    mapping: &mut WireMappingState,
) -> Vec<AcpSessionUpdate> {
    let mut updates = Vec::new();
    for message in messages {
        let events = match message["role"].as_str() {
            Some("user") => {
                let text =
                    serde_json::from_value::<pa_types::ai::UserContent>(message["content"].clone())
                        .map(|content| content.text())
                        .unwrap_or_default();
                if !text.is_empty() {
                    updates.push(AcpSessionUpdate::UserMessageChunk {
                        content: TextBlock::new(text),
                    });
                }
                continue;
            }
            Some("assistant") => assistant_events(message),
            Some("toolResult") => vec![json!({
                "type": "tool_execution_end",
                "toolCallId": message["toolCallId"],
                "result": { "content": message["content"], "details": message["details"] },
                "isError": message["isError"],
            })],
            _ => continue,
        };
        for event in &events {
            updates.extend(wire_updates(event, mapping));
        }
    }
    updates
}

/// The live events of one stored assistant message: its text and thinking
/// as deltas, then a tool start per tool call.
fn assistant_events(message: &Value) -> Vec<Value> {
    let role = json!({ "role": "assistant" });
    let blocks = message["content"].as_array().map_or(&[][..], Vec::as_slice);
    let mut events = vec![json!({ "type": "message_start", "message": role })];
    for block in blocks {
        let delta = match block["type"].as_str() {
            Some("text") => json!({ "type": "text_delta", "delta": block["text"] }),
            Some("thinking") => json!({ "type": "thinking_delta", "delta": block["thinking"] }),
            _ => continue,
        };
        events.push(json!({
            "type": "message_update",
            "message": role,
            "assistantMessageEvent": delta,
        }));
    }
    events.push(json!({ "type": "message_end", "message": role }));
    for block in blocks.iter().filter(|block| block["type"] == "toolCall") {
        events.push(json!({
            "type": "tool_execution_start",
            "toolCallId": block["id"],
            "toolName": block["name"],
            "args": block["arguments"],
        }));
    }
    events
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_replays_user_text_assistant_output_and_settled_tool_calls_in_order() {
        let messages = vec![
            json!({ "role": "user", "content": [{ "type": "text", "text": "Run it." }], "timestamp": 1 }),
            json!({
                "role": "assistant",
                "content": [
                    { "type": "thinking", "thinking": "plan" },
                    { "type": "text", "text": "Running." },
                    { "type": "toolCall", "id": "call-1", "name": "python_repl", "arguments": { "code": "1+1" } },
                ],
                "timestamp": 2,
            }),
            json!({
                "role": "toolResult",
                "toolCallId": "call-1",
                "toolName": "python_repl",
                "content": [{ "type": "text", "text": "2" }],
                "isError": false,
                "timestamp": 3,
            }),
            json!({ "role": "compactionSummary", "summary": "s", "tokensBefore": 1, "timestamp": 4 }),
        ];
        let updates: Vec<Value> = history_updates(&messages, &mut WireMappingState::default())
            .iter()
            .map(AcpSessionUpdate::to_bare_value)
            .collect();
        let kinds: Vec<&str> = updates
            .iter()
            .map(|update| update["sessionUpdate"].as_str().unwrap())
            .collect();
        assert_eq!(
            kinds,
            [
                "user_message_chunk",
                "agent_thought_chunk",
                "agent_message_chunk",
                "tool_call",
                "tool_call_update",
            ]
        );
        assert_eq!(updates[0]["content"]["text"], "Run it.");
        assert_eq!(updates[1]["messageId"], updates[2]["messageId"]);
        assert_eq!(updates[2]["content"]["text"], "Running.");
        assert_eq!(updates[3]["toolCallId"], "call-1");
        assert_eq!(updates[3]["rawInput"], json!({ "code": "1+1" }));
        assert_eq!(updates[4]["status"], "completed");
        assert_eq!(updates[4]["content"][0]["content"]["text"], "2");
    }
}
