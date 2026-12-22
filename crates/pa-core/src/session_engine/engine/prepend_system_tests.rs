//! Assert the prepended system prompt reaches the provider first.
use super::*;
use pa_agent::scripted::ScriptedProvider;

struct PrependCase {
    custom_system: bool,
    global: Option<&'static str>,
    project: Option<&'static str>,
    explicit: Vec<String>,
    expected: &'static str,
}

async fn assert_prepend_case(case: PrependCase) {
    // Both daemon workers and print sessions enter through create_session.
    for daemonless in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let cwd = tmp.path().join("project");
        let agent_dir = tmp.path().join("agent");
        std::fs::create_dir_all(cwd.join(".mixin-agent")).unwrap();
        std::fs::create_dir_all(&agent_dir).unwrap();
        if case.custom_system {
            std::fs::write(agent_dir.join("SYSTEM.md"), "CUSTOM_SYSTEM_SENTINEL").unwrap();
        }
        if let Some(content) = case.global {
            std::fs::write(agent_dir.join("PREPEND_SYSTEM.md"), content).unwrap();
        }
        if let Some(content) = case.project {
            std::fs::write(cwd.join(".mixin-agent").join("PREPEND_SYSTEM.md"), content).unwrap();
        }
        let model = Model {
            id: "m".into(),
            name: "m".into(),
            api: "test".into(),
            provider: "test".into(),
            base_url: "http://localhost".into(),
            reasoning: false,
            cost: pa_agent::types::UsageCost::default(),
            context_window: 100_000,
            max_tokens: 100,
            max_tokens_explicit: false,
        };
        let provider = Arc::new(ScriptedProvider::new(model.clone()));
        provider.push_text_turn("scripted response");
        let engine = create_session(SessionEngineConfig {
            cwd,
            agent_dir,
            model: Some(model),
            stream_fn: Some(provider.stream_fn()),
            prepend_system_prompt: case.explicit.clone(),
            daemonless,
            prewarm_ipython_kernel: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
        engine
            .prompt("hello", PromptOptions::default())
            .await
            .unwrap();
        engine.session.agent().wait_for_idle().await;
        let calls = provider.calls();
        assert_eq!(calls.len(), 1);
        let prompt = calls[0].system_prompt.as_deref().unwrap();
        assert_eq!(prompt, engine.system_prompt().await);
        let expected = case.expected;
        if expected.is_empty() {
            if case.custom_system {
                assert!(prompt.starts_with("CUSTOM_SYSTEM_SENTINEL"));
            } else {
                assert!(prompt.starts_with("# mixin-agent harness"));
            }
        } else {
            assert!(
                prompt.starts_with(expected),
                "daemonless={daemonless}: missing prepended {expected:?}"
            );
            assert_eq!(prompt.matches(expected).count(), 1);
        }
        for candidate in [case.global, case.project].into_iter().flatten() {
            if !candidate.is_empty() && candidate != expected {
                assert!(
                    !prompt.contains(candidate),
                    "overridden file leaked into prompt"
                );
            }
        }
    }
}

#[tokio::test]
async fn prepend_system_global_is_first() {
    assert_prepend_case(PrependCase {
        custom_system: false,
        global: Some("PREPEND_GLOBAL_SENTINEL"),
        project: None,
        explicit: vec![],
        expected: "PREPEND_GLOBAL_SENTINEL",
    })
    .await;
}

#[tokio::test]
async fn prepend_system_project_overrides_global() {
    assert_prepend_case(PrependCase {
        custom_system: false,
        global: Some("GLOBAL_PREPEND_SENTINEL"),
        project: Some("PROJECT_PREPEND_SENTINEL"),
        explicit: vec![],
        expected: "PROJECT_PREPEND_SENTINEL",
    })
    .await;
}

#[tokio::test]
async fn prepend_system_explicit_overrides_files_and_custom_system() {
    assert_prepend_case(PrependCase {
        custom_system: true,
        global: Some("GLOBAL_PREPEND_SENTINEL"),
        project: Some("PROJECT_PREPEND_SENTINEL"),
        explicit: vec!["EXPLICIT_ONE".into(), "EXPLICIT_TWO".into()],
        expected: "EXPLICIT_ONE\n\nEXPLICIT_TWO",
    })
    .await;
}

#[tokio::test]
async fn prepend_system_explicit_file_is_resolved() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("override.md");
    std::fs::write(&path, "EXPLICIT_FILE_PREPEND_SENTINEL").unwrap();
    assert_prepend_case(PrependCase {
        custom_system: true,
        global: Some("GLOBAL_PREPEND_SENTINEL"),
        project: Some("PROJECT_PREPEND_SENTINEL"),
        explicit: vec![path.display().to_string()],
        expected: "EXPLICIT_FILE_PREPEND_SENTINEL",
    })
    .await;
}

#[tokio::test]
async fn prepend_system_empty_project_suppresses_global() {
    assert_prepend_case(PrependCase {
        custom_system: true,
        global: Some("GLOBAL_PREPEND_SENTINEL"),
        project: Some(""),
        explicit: vec![],
        expected: "",
    })
    .await;
}

#[tokio::test]
async fn prepend_system_stays_first_with_a_custom_system_and_append() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().join("project");
    let agent_dir = tmp.path().join("agent");
    std::fs::create_dir_all(&cwd).unwrap();
    std::fs::create_dir_all(&agent_dir).unwrap();
    std::fs::write(agent_dir.join("SYSTEM.md"), "CUSTOM_SYSTEM_SENTINEL").unwrap();
    std::fs::write(agent_dir.join("PREPEND_SYSTEM.md"), "PREPEND_SENTINEL").unwrap();
    std::fs::write(agent_dir.join("APPEND_SYSTEM.md"), "APPEND_SENTINEL").unwrap();
    let model = Model {
        id: "m".into(),
        name: "m".into(),
        api: "test".into(),
        provider: "test".into(),
        base_url: "http://localhost".into(),
        reasoning: false,
        cost: pa_agent::types::UsageCost::default(),
        context_window: 100_000,
        max_tokens: 100,
        max_tokens_explicit: false,
    };
    let provider = Arc::new(ScriptedProvider::new(model.clone()));
    provider.push_text_turn("scripted response");
    let engine = create_session(SessionEngineConfig {
        cwd,
        agent_dir,
        model: Some(model),
        stream_fn: Some(provider.stream_fn()),
        daemonless: true,
        prewarm_ipython_kernel: Some(false),
        ..Default::default()
    })
    .await
    .unwrap();
    engine
        .prompt("hello", PromptOptions::default())
        .await
        .unwrap();
    engine.session.agent().wait_for_idle().await;
    let prompt = provider.calls()[0].system_prompt.clone().unwrap();
    assert!(prompt.starts_with("PREPEND_SENTINEL"));
    assert!(prompt.ends_with("APPEND_SENTINEL"));
    assert!(prompt.contains("CUSTOM_SYSTEM_SENTINEL"));
    assert_eq!(prompt.matches("PREPEND_SENTINEL").count(), 1);
}
