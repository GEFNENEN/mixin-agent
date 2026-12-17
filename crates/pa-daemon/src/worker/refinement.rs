//! Refinement completion, fenced to the session that scheduled it.

use super::{
    emit_refinement_event_for_generation, emit_refinement_row_for_generation,
    refine_complete_event, EventPump, SessionCore, Worker,
};
use crate::protocol::{response_failure, response_success, DaemonResponse};
use pa_core::refinement::{
    get_global_harness_state_dir, get_local_harness_state_dir, load_harness_state,
    resolve_project_scope, HarnessScope,
};
use pa_core::session_engine::harness_digest::session_artifact_dir_for_log;
use pa_core::session_engine::refine::RefinementSource;
use serde_json::json;
use std::sync::{Arc, Mutex};

/// Emit one finished refinement: its durable rows and `refine_complete`, or
/// `refine_failed` naming who triggered it (print mode fails its run on a
/// `/refine` command's failure only).
pub(super) fn emit_refinement_outcome(
    core: &Arc<Mutex<SessionCore>>,
    events: &Arc<EventPump>,
    session_id: &str,
    generation: &str,
    source: RefinementSource,
    result: anyhow::Result<pa_core::session_engine::refine::CommittedRefinement>,
) {
    match result {
        Ok(committed) => {
            for row in committed.rows {
                if let Ok(value) =
                    serde_json::to_value(pa_types::session::AgentMessage::Custom(row))
                {
                    emit_refinement_row_for_generation(
                        core,
                        events,
                        session_id,
                        Some(generation),
                        &value,
                    );
                }
            }
            emit_refinement_event_for_generation(
                core,
                events,
                session_id,
                Some(generation),
                refine_complete_event(&committed.result),
            );
        }
        Err(error) => {
            emit_refinement_event_for_generation(
                core,
                events,
                session_id,
                Some(generation),
                json!({
                    "type": "refine_failed",
                    "error": format!("{error:#}"),
                    "source": source.as_str(),
                }),
            );
        }
    }
}

impl Worker {
    /// The continual-harness refinement history visible to the live session:
    /// the session-local, project, and global stores, merged newest first.
    pub(crate) async fn handle_harness_refinements(&self) -> DaemonResponse {
        const COMMAND: &str = "harness_refinements";
        if let Err(response) = self.require_created(COMMAND) {
            return response;
        }
        let (cwd, session_file) = {
            let core = self.core.lock().unwrap();
            (
                core.cwd.clone(),
                core.store.as_ref().map(|store| store.path.clone()),
            )
        };
        let local_dir = session_file
            .as_deref()
            .and_then(session_artifact_dir_for_log)
            .and_then(|dir| get_local_harness_state_dir(Some(dir.as_path())));
        let agent_dir = self.config.agent_dir.clone();
        let project = resolve_project_scope(&agent_dir, std::path::Path::new(cwd.as_str())).await;
        let dirs = vec![
            (HarnessScope::Local, local_dir),
            (HarnessScope::Project, Some(project.harness_dir)),
            (
                HarnessScope::Global,
                Some(get_global_harness_state_dir(&agent_dir)),
            ),
        ];
        let (rows, entries, entry_counts) = match tokio::task::spawn_blocking(move || {
            let mut rows: Vec<serde_json::Value> = Vec::new();
            let mut entries: Vec<serde_json::Value> = Vec::new();
            let mut entry_counts: serde_json::Map<String, serde_json::Value> =
                serde_json::Map::new();
            for (scope, dir) in dirs {
                let Some(dir) = dir else { continue };
                let state = load_harness_state(&dir, scope);
                let mut counts = serde_json::Map::new();
                for (kind, records) in &state.entries {
                    let Ok(kind_value) = serde_json::to_value(kind) else {
                        continue;
                    };
                    let Some(kind) = kind_value.as_str() else {
                        continue;
                    };
                    counts.insert(kind.to_string(), json!(records.len()));
                    for entry in records.values() {
                        entries.push(json!({
                            "scope": scope.as_str(),
                            "kind": kind,
                            "id": &entry.id,
                            "title": &entry.title,
                            "path": &entry.path,
                            "source": &entry.source,
                            "version": entry.version,
                            "updated_at": &entry.updated_at,
                        }));
                    }
                }
                entry_counts.insert(scope.as_str().to_string(), json!(counts));
                for event in state.refinements {
                    let Ok(mut row) = serde_json::to_value(event) else {
                        continue;
                    };
                    if let Some(object) = row.as_object_mut() {
                        object.insert("scope".to_string(), json!(scope.as_str()));
                    }
                    rows.push(row);
                }
            }
            rows.sort_by(|left, right| {
                let left = left
                    .get("created_at")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default();
                let right = right
                    .get("created_at")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default();
                right.cmp(left)
            });
            entries.sort_by(|left, right| {
                let left = left
                    .get("updated_at")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default();
                let right = right
                    .get("updated_at")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default();
                right.cmp(left)
            });
            (rows, entries, entry_counts)
        })
        .await
        {
            Ok(result) => result,
            Err(error) => {
                return response_failure(
                    None,
                    COMMAND,
                    &format!("Could not read harness refinements: {error}"),
                    None,
                );
            }
        };
        response_success(
            None,
            COMMAND,
            Some(json!({
                "refinements": rows,
                "entries": entries,
                "entry_counts": entry_counts,
            })),
        )
    }
}
