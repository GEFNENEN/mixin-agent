//! Lenient settings loading: wrong-typed fields load as `None` (TS
//! access-time typecheck semantics), never a load error.

use serde_json::Value;

use super::types::Settings;

/// Known settings keys (the TS Settings interface, camelCase wire form).
/// Wrong-typed values for these load as unset; unknown keys are preserved.
const KNOWN_FIELDS: &[&str] = &[
    "onboardingShown",
    "onboardingCompleted",
    "defaultProvider",
    "defaultModel",
    "subagentDefaultModel",
    "recentModels",
    "auxiliaryModel",
    "defaultThinkingLevel",
    "defaultSubagentEffort",
    "defaultServiceTier",
    "rlmMaxDepth",
    "idleEvictionMinutes",
    "transport",
    "steeringMode",
    "followUpMode",
    "theme",
    "compaction",
    "autoRefine",
    "harnessRefinements",
    "agentTraces",
    "factory",
    "telemetry",
    "branchSummary",
    "retry",
    "providerBackupModel",
    "imageModel",
    "decisionModel",
    "autonomous",
    "shellPath",
    "quietStartup",
    "shellCommandPrefix",
    "npmCommand",
    "mcpServers",
    "mcpCatalogSources",
    "packages",
    "skills",
    "prompts",
    "themes",
    "enableSkillCommands",
    "bundledSkills",
    "webSearchProvider",
    "enableBuiltinSkills",
    "terminal",
    "images",
    "allowedModels",
    "treeFilterMode",
    "chatDetail",
    "agentsViewDetail",
    "thinkingBudgets",
    "editorPaddingX",
    "autocompleteMaxVisible",
    "showHardwareCursor",
    "emojiShortcodes",
    "markdown",
    "warnings",
    "sessionDir",
    "requestTiming",
    "pythonCellTimeoutMs",
    "mcpCallTimeoutMs",
    "turnHook",
    "stopHook",
    "updateGuard",
];

/// Extract each known field independently; ignore fields whose JSON type does not match the Rust
/// schema (the TS getters do the same check at access time). Unknown keys land in `extra`.
pub fn from_value_lenient(value: &Value) -> Settings {
    if let Ok(settings) = serde_json::from_value::<Settings>(value.clone()) {
        return settings;
    }
    let Some(obj) = value.as_object() else {
        return Settings::default();
    };
    let mut map = serde_json::Map::new();
    for (key, field) in obj {
        // Re-parse per field: a bad-typed field drops out instead of failing the document.
        let mut single = serde_json::Map::new();
        single.insert(key.clone(), field.clone());
        let document = Value::Object(single);
        if let Ok(partial) = serde_json::from_value::<Settings>(document) {
            // A wrong-typed known field survives as a raw value in `extra` (serde flatten falls
            // back to the catch-all). Such a field must be dropped entirely: it behaves as unset.
            // Genuine unknown keys keep flowing through `extra`.
            if KNOWN_FIELDS.contains(&key.as_str()) && partial.extra.contains_key(key) {
                continue;
            }
            let merged = serde_json::to_value(partial).unwrap_or_default();
            if let Some(merged_obj) = merged.as_object() {
                for (k, v) in merged_obj {
                    // Partial serializations emit explicit nulls for every unset field; a null must
                    // not erase a value collected from an earlier partial.
                    if v.is_null() {
                        continue;
                    }
                    map.insert(k.clone(), v.clone());
                }
            }
        }
    }
    serde_json::from_value::<Settings>(Value::Object(map)).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wrong_typed_fields_load_as_none() {
        let value: Value = serde_json::json!({
            "defaultProvider": 42,
            "steeringMode": "all",
            "recentModels": "not-an-array",
            "unknownKey": { "kept": true }
        });
        let settings = from_value_lenient(&value);
        assert_eq!(settings.default_provider, None);
        assert_eq!(
            settings.steering_mode,
            Some(super::super::types::QueueModeSetting::All)
        );
        assert_eq!(settings.recent_models, None);
        assert_eq!(
            settings.extra.get("unknownKey"),
            Some(&serde_json::json!({ "kept": true }))
        );
    }

    #[test]
    fn wrong_typed_python_cell_timeout_loads_as_unset() {
        // A known field: a wrong-typed value must behave as unset (the
        // getter's default), not survive raw in `extra` where a save
        // would persist the bad key.
        let value: Value = serde_json::json!({
            "pythonCellTimeoutMs": "sixty seconds",
            "pythonCellTimeoutValid": 30_000
        });
        let settings = from_value_lenient(&value);
        assert_eq!(settings.python_cell_timeout_ms, None);
        assert!(
            !settings.extra.contains_key("pythonCellTimeoutMs"),
            "a wrong-typed known field never rides extra into a save"
        );
        assert_eq!(
            settings.extra.get("pythonCellTimeoutValid"),
            Some(&serde_json::json!(30_000)),
            "genuine unknown keys keep flowing through extra"
        );
    }

    #[test]
    fn default_subagent_effort_parses_and_wrong_types_load_as_none() {
        let value: Value = serde_json::json!({
            "defaultSubagentEffort": "high",
            "defaultThinkingLevel": "low"
        });
        let settings = from_value_lenient(&value);
        assert_eq!(
            settings.default_subagent_effort,
            Some(pa_types::ai::SubagentEffort::High)
        );
        let wrong_typed: Value = serde_json::json!({ "defaultSubagentEffort": 42 });
        let settings = from_value_lenient(&wrong_typed);
        assert_eq!(settings.default_subagent_effort, None);
        assert!(
            !settings.extra.contains_key("defaultSubagentEffort"),
            "a wrong-typed known field never rides extra into a save"
        );
    }

    #[test]
    fn clean_document_strict_parses() {
        let value: Value = serde_json::json!({ "theme": "prime", "rlmMaxDepth": 4 });
        let settings = from_value_lenient(&value);
        assert_eq!(settings.theme.as_deref(), Some("prime"));
        assert_eq!(settings.rlm_max_depth, Some(4));
    }

    #[test]
    fn mcp_call_timeout_parses_from_the_camel_case_key() {
        let settings = from_value_lenient(&serde_json::json!({ "mcpCallTimeoutMs": 660_000 }));
        assert_eq!(settings.mcp_call_timeout_ms, Some(660_000));
    }

    #[test]
    fn removed_extensions_key_loads_gracefully() {
        let value: Value = serde_json::json!({
            "extensions": ["~/my-ext/index.ts"],
            "skills": ["~/my-skill"]
        });
        let settings = from_value_lenient(&value);
        assert_eq!(settings.skills, Some(vec!["~/my-skill".to_string()]));
        assert_eq!(
            settings.extra.get("extensions"),
            Some(&serde_json::json!(["~/my-ext/index.ts"])),
            "the dead key is preserved untouched in extra, never parsed"
        );
    }

    /// A wrong-typed `requestTiming` behaves as unset (the known-field
    /// registry entry), never a surviving raw value.
    #[test]
    fn wrong_typed_request_timing_loads_as_none() {
        let value: Value = serde_json::json!({ "requestTiming": "yes" });
        let settings = from_value_lenient(&value);
        assert_eq!(settings.request_timing, None);
        assert!(
            settings.extra.get("requestTiming").is_none(),
            "the wrong-typed known field drops out entirely: {:?}",
            settings.extra
        );
        let settings = from_value_lenient(&serde_json::json!({ "requestTiming": true }));
        assert_eq!(settings.request_timing, Some(true));
    }

    /// The `turnHook` key parses into its typed shape and a wrong-typed
    /// value behaves as unset.
    #[test]
    fn turn_hook_loads_typed_and_wrong_typed_values_drop() {
        let settings = from_value_lenient(&serde_json::json!({
            "turnHook": { "command": "node hook.js", "timeoutMs": 5 }
        }));
        let hook = settings.turn_hook.expect("typed turnHook loads");
        assert_eq!(hook.command.as_deref(), Some("node hook.js"));
        assert_eq!(hook.timeout_ms, Some(5));

        let settings = from_value_lenient(&serde_json::json!({ "turnHook": "node hook.js" }));
        assert!(settings.turn_hook.is_none());
        assert!(
            settings.extra.get("turnHook").is_none(),
            "the wrong-typed known field drops out entirely: {:?}",
            settings.extra
        );
    }

    /// The `stopHook` key parses into its typed shape and a wrong-typed
    /// value behaves as unset.
    #[test]
    fn stop_hook_loads_typed_and_wrong_typed_values_drop() {
        let settings = from_value_lenient(&serde_json::json!({
            "stopHook": { "command": "node stop.js", "timeoutMs": 5 }
        }));
        let hook = settings.stop_hook.expect("typed stopHook loads");
        assert_eq!(hook.command.as_deref(), Some("node stop.js"));
        assert_eq!(hook.timeout_ms, Some(5));

        let settings = from_value_lenient(&serde_json::json!({ "stopHook": "node stop.js" }));
        assert!(settings.stop_hook.is_none());
        assert!(
            settings.extra.get("stopHook").is_none(),
            "the wrong-typed known field drops out entirely: {:?}",
            settings.extra
        );
    }

    /// The `updateGuard` key parses into its typed shape, a wrong-typed
    /// value behaves as unset, and the refusal logic follows the key.
    #[test]
    fn update_guard_loads_typed_and_refuses_until_released() {
        let settings = from_value_lenient(&serde_json::json!({
            "updateGuard": { "hold": true, "message": "local patches: do not update" }
        }));
        let guard = settings.update_guard.expect("typed updateGuard loads");
        assert_eq!(guard.hold, Some(true));
        assert_eq!(
            guard.refusal().as_deref(),
            Some("local patches: do not update")
        );

        let held = from_value_lenient(&serde_json::json!({ "updateGuard": {} }))
            .update_guard
            .expect("bare updateGuard loads");
        assert!(
            held.refusal()
                .is_some_and(|text| text.contains("updateGuard")),
            "an unset hold still holds and names the key"
        );

        let released = from_value_lenient(&serde_json::json!({ "updateGuard": { "hold": false } }))
            .update_guard
            .expect("released updateGuard loads");
        assert_eq!(released.refusal(), None);

        let blank = from_value_lenient(&serde_json::json!({ "updateGuard": { "message": "  " } }))
            .update_guard
            .expect("blank message updateGuard loads");
        assert!(
            blank.refusal().is_some_and(|text| !text.trim().is_empty()),
            "a blank message falls back to the built-in text"
        );

        let settings = from_value_lenient(&serde_json::json!({ "updateGuard": "on" }));
        assert!(settings.update_guard.is_none());
        assert!(
            settings.extra.get("updateGuard").is_none(),
            "the wrong-typed known field drops out entirely: {:?}",
            settings.extra
        );
    }
}
