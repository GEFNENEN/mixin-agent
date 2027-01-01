use super::*;

fn wire_reply(command: &DaemonCommand) -> DaemonResponse {
    match command {
        DaemonCommand::ListSavedSessions { .. } => daemon_response(
            "list_saved_sessions",
            Some(json!({ "sessions": [{ "id": "B", "cwd": "/tmp", "path": "B.jsonl" }] })),
        ),
        DaemonCommand::Create { .. } => daemon_response(
            "create",
            Some(json!({ "activeSessionId": "worker-B", "sessionId": "B", "cwd": "/tmp" })),
        ),
        DaemonCommand::Attach { .. } => daemon_response("attach", None),
        DaemonCommand::GetMessages { .. } => {
            daemon_response("get_messages", Some(json!({ "messages": [] })))
        }
        DaemonCommand::GetConnectionState { .. } => daemon_response("get_connection_state", None),
        DaemonCommand::GetAvailableModels { .. } => {
            daemon_response("get_available_models", Some(json!({ "models": [] })))
        }
        DaemonCommand::GetRlmChildren { .. } => {
            daemon_response("get_rlm_children", Some(json!({ "children": [] })))
        }
        DaemonCommand::Detach { .. } => daemon_response("detach", None),
        DaemonCommand::PromptAndWait { .. } => daemon_response("prompt_and_wait", None),
        DaemonCommand::WaitForHeadlessCompletion { .. } => daemon_response(
            "wait_for_headless_completion",
            Some(json!(pa_core::autonomous::disabled_autonomous_status())),
        ),
        DaemonCommand::GetSessionStats { .. } => daemon_response("get_session_stats", None),
        DaemonCommand::GetSemanticEdges { .. } => daemon_response("get_semantic_edges", None),
        other => panic!("unexpected daemon command: {other:?}"),
    }
}

fn load_options() -> DaemonAcpOptions {
    DaemonAcpOptions {
        socket_path: PathBuf::new(),
        actual_cwd: PathBuf::from("/tmp"),
        product_version: String::new(),
        create: serde_json::from_value(json!({ "type": "create", "config": {} })).unwrap(),
    }
}

#[tokio::test]
async fn a_load_interrupted_during_model_discovery_never_loses_the_stream() {
    let mut fake = fake_link();
    let link = Arc::clone(&fake.link);
    let state = Arc::new(Mutex::new(DaemonAcpState {
        binding: reconnect_binding(),
        ..DaemonAcpState::default()
    }));
    let options = load_options();
    let (tx, mut frames) = mpsc::unbounded_channel();
    let mut subscribed = false;
    // Only the host may explicitly retry a rejected load. A successful load
    // must deliver the next turn on that socket without another client call.
    for id in 1..=3 {
        let mut load = std::pin::pin!(crate::acp::sessions::handle_session_load(
            json!(id),
            json!({ "sessionId": "B", "mcpServers": [] }),
            &link,
            &state,
            &options,
            tx.clone(),
        ));
        loop {
            let cmd = tokio::select! {
                () = &mut load => break,
                cmd = fake.expect(|cmd| {
                    if id == 1 && matches!(cmd, DaemonCommand::GetAvailableModels { .. }) {
                        return None;
                    }
                    Some(wire_reply(&cmd))
                }) => cmd,
            };
            match (id, cmd) {
                (
                    _,
                    DaemonCommand::Attach {
                        active_session_id, ..
                    },
                ) => {
                    assert_eq!(active_session_id, "worker-B");
                    subscribed = true;
                }
                (
                    _,
                    DaemonCommand::Detach {
                        active_session_id, ..
                    },
                ) if active_session_id.as_deref() == Some("worker-B") => subscribed = false,
                (1, DaemonCommand::GetAvailableModels { .. })
                | (2, DaemonCommand::GetRlmChildren { .. }) => {
                    // First lose the optional picker reply, then disconnect
                    // after the last successful round trip but before commit.
                    // In each case restore A before resuming the load.
                    assert!(subscribed);
                    subscribed = false;
                    fake.pending.lock().unwrap().clear();
                    fake.reconnect(id + 1);
                    let (restore, attach) = tokio::join!(
                        reattach_session_after_reconnect(&link, &state, id + 1),
                        fake.expect(|cmd| Some(wire_reply(&cmd))),
                    );
                    assert!(
                        matches!(attach, DaemonCommand::Attach { active_session_id, .. } if active_session_id == "daemon-old")
                    );
                    restore.unwrap();
                }
                _ => {}
            }
        }
        let reply = frames.try_recv().unwrap();
        assert_eq!(reply["id"], id);
        if reply.get("result").is_some() {
            break;
        }
        assert_eq!(reply["error"]["code"], -32603, "{reply}");
        assert_eq!(state.lock().await.binding.session_id, "acp-1");
        assert!(id < 3, "explicit load failed: {reply}");
    }

    assert!(subscribed, "a successful load must retain its subscription");
    assert_prompt_delivery(&mut fake, &state, tx, frames, "B", "worker-B").await;
}

async fn assert_prompt_delivery(
    fake: &mut crate::daemon_link::test_support::FakeLink,
    state: &Arc<Mutex<DaemonAcpState>>,
    tx: producer::FrameSink,
    frames: mpsc::UnboundedReceiver<Value>,
    session_id: &str,
    worker: &str,
) {
    let link = Arc::clone(&fake.link);
    let params = json!({ "sessionId": session_id, "prompt": [{ "type": "text", "text": "next" }] });
    let admission = admit_prompt(&params, state).await.unwrap();
    let turn = std::pin::pin!(handle_session_prompt(
        json!(4),
        params,
        admission,
        &link,
        state,
        tx
    ));
    finish_prompt_delivery(fake, state, turn, frames, session_id, worker).await;
}

async fn finish_prompt_delivery(
    fake: &mut crate::daemon_link::test_support::FakeLink,
    state: &Arc<Mutex<DaemonAcpState>>,
    mut turn: impl std::future::Future<Output = ()> + Unpin,
    mut frames: mpsc::UnboundedReceiver<Value>,
    session_id: &str,
    worker: &str,
) {
    let link = Arc::clone(&fake.link);
    let mut prompts = Vec::new();
    loop {
        let cmd = tokio::select! {
            () = &mut turn => break,
            cmd = fake.expect(|cmd| Some(wire_reply(&cmd))) => cmd,
        };
        if let DaemonCommand::PromptAndWait {
            active_session_id, ..
        } = cmd
        {
            prompts.push(active_session_id);
            handle_session_event_frame(&link, state, &live_chunk(worker, "answer")).await;
        }
    }
    assert_eq!(prompts, [worker]);
    let mut chunks = Vec::new();
    loop {
        let frame = frames.try_recv().unwrap();
        if frame["id"] == 4 {
            assert_eq!(frame["result"]["stopReason"], "end_turn", "{frame}");
            break;
        }
        if frame["params"]["update"]["sessionUpdate"] == "agent_message_chunk" {
            assert_eq!(frame["params"]["sessionId"], session_id);
            chunks.push(frame["params"]["update"]["content"]["text"].clone());
        }
    }
    assert_eq!(chunks, ["answer"]);
}

#[tokio::test]
async fn a_delayed_rehost_attach_cannot_subscribe_on_the_replacement_socket() {
    let mut fake = fake_link();
    let state = Arc::new(Mutex::new(DaemonAcpState {
        binding: reconnect_binding(),
        ..DaemonAcpState::default()
    }));
    assert!(
        handle_session_binding_frame(&fake.link, &state, &binding_frame("daemon-old", "rehost"))
            .await
    );
    // Swap connections before the spawned re-host task gets a chance to run.
    fake.pending.lock().unwrap().clear();
    fake.reconnect(2);
    fake.link.open_session_gate(2, || {});
    let binding = state.lock().await.binding.clone();
    tokio::select! {
        cmd = fake.commands.recv() => panic!("stale re-host command on new socket: {cmd:?}"),
        _ = live_attached_daemon_session_id(&state, &binding) => {}
    }
    assert!(fake.commands.try_recv().is_err());
}

#[tokio::test]
async fn rehost_before_the_restore_reply_is_consumed_keeps_the_gate_closed() {
    let mut fake = fake_link();
    let link = Arc::clone(&fake.link);
    let state = Arc::new(Mutex::new(DaemonAcpState {
        binding: reconnect_binding(),
        ..DaemonAcpState::default()
    }));
    fake.reconnect(2);
    let mut restore = std::pin::pin!(reattach_session_after_reconnect(&link, &state, 2));
    assert!(futures::poll!(&mut restore).is_pending());
    fake.expect(|_| Some(daemon_response("attach", None))).await;
    // The reader has already classified the move, but the consumer has
    // not yet applied it. The earlier response must not open the gate.
    fake.queue_binding(binding_frame("daemon-old", "rehost"))
        .await;
    assert!(
        futures::poll!(&mut restore).is_pending(),
        "restore outran the queued rehost"
    );
    let Some(LinkFrame::SessionBinding(frame)) = link.next_frame().await else {
        panic!("expected the queued rehost");
    };
    assert!(handle_session_binding_frame(&link, &state, &frame).await);
    drop(frame);
    assert!(restore.await.is_err());
    assert!(link.restoring(2));
    let mut next = std::pin::pin!(reattach_session_after_reconnect(&link, &state, 2));
    assert!(futures::poll!(&mut next).is_pending());
    let sent = fake.expect(|_| Some(daemon_response("attach", None))).await;
    assert!(
        matches!(sent, DaemonCommand::Attach { active_session_id, .. } if active_session_id == "rehost")
    );
    next.await.unwrap();
    assert_eq!(link.wait_session_ready().await.unwrap(), 2);
}

enum RehostOrder {
    BeforeRestoreCommit,
    AfterRestoreCommit,
}

#[tokio::test]
async fn durable_restore_rehosts_before_the_ack_is_consumed() {
    durable_restore_with_rehost(RehostOrder::BeforeRestoreCommit).await;
}

#[tokio::test]
async fn durable_restore_rehosts_after_the_ack_is_consumed() {
    durable_restore_with_rehost(RehostOrder::AfterRestoreCommit).await;
}

async fn durable_restore_with_rehost(order: RehostOrder) {
    let mut fake = fake_link();
    let link = Arc::clone(&fake.link);
    let (tx, mut frames) = mpsc::unbounded_channel();
    let mut hosted = hosted_session();
    hosted.daemon_active_session_id = "daemon-old".to_string();
    hosted.producer = UpdateProducer::new("acp-1", tx.clone());
    hosted.producer.commit_session_new_response().await;
    let state = Arc::new(Mutex::new(DaemonAcpState {
        binding: reconnect_binding(),
        session: Some(hosted),
        ..DaemonAcpState::default()
    }));
    fake.reconnect(2);
    let (fatal, _rx) = tokio::sync::watch::channel(None);
    spawn_session_reattach(
        Arc::clone(&link),
        Arc::clone(&state),
        fatal,
        2,
        tokio::time::Instant::now() + Duration::from_secs(5),
    );
    let first = fake
        .expect(|_| {
            Some(DaemonResponse {
                success: false,
                error: Some("Unknown active session: daemon-old".to_string()),
                ..daemon_response("attach", None)
            })
        })
        .await;
    assert!(
        matches!(first, DaemonCommand::Attach { active_session_id, .. } if active_session_id == "daemon-old")
    );
    let fallback = fake
        .expect(|_| {
            Some(daemon_response(
                "attach",
                Some(json!({ "activeSessionId": "revived" })),
            ))
        })
        .await;
    assert!(
        matches!(fallback, DaemonCommand::Attach { active_session_id, .. } if active_session_id == "acp-1")
    );
    // On this current-thread runtime the response has reached its waiter, but
    // it cannot run before we yield. Exercise both sides of the binding commit.
    match order {
        RehostOrder::BeforeRestoreCommit => {
            assert!(link.restoring(2));
            assert_eq!(state.lock().await.binding.active_session_id, "daemon-old");
        }
        RehostOrder::AfterRestoreCommit => {
            assert_eq!(link.wait_session_ready().await.unwrap(), 2);
            assert_eq!(state.lock().await.binding.active_session_id, "revived");
        }
    }
    let mut unrelated = binding_frame("revived", "foreign");
    unrelated["sessionId"] = json!("B");
    assert!(!handle_session_binding_frame(&link, &state, &unrelated).await);
    let mut frame = binding_frame("revived", "latest");
    frame["sessionId"] = json!("acp-1");
    handle_session_binding_frame(&link, &state, &frame).await;
    handle_session_binding_frame(&link, &state, &frame).await;
    tokio::select! {
        biased;
        ready = link.wait_session_ready() => panic!(
            "gate opened before Attach(latest): {ready:?}, binding={}",
            state.lock().await.binding.active_session_id,
        ),
        sent = fake.expect(|_| Some(daemon_response("attach", None))) => {
            assert!(matches!(sent, DaemonCommand::Attach { active_session_id, .. } if active_session_id == "latest"));
        }
    }
    assert_eq!(link.wait_session_ready().await.unwrap(), 2);
    let ((), list) = tokio::join!(
        crate::acp::sessions::handle_session_list(json!(3), json!({}), &link, &state, tx.clone()),
        fake.expect(|cmd| Some(wire_reply(&cmd))),
    );
    assert!(
        matches!(list, DaemonCommand::ListSavedSessions { active_session_id, .. } if active_session_id.as_deref() == Some("latest"))
    );
    assert!(frames.try_recv().unwrap()["result"]["sessions"].is_array());
    assert_prompt_delivery(&mut fake, &state, tx, frames, "acp-1", "latest").await;
    assert!(fake.commands.try_recv().is_err());
}

#[tokio::test]
async fn a_queued_move_on_a_ready_socket_fences_list_and_prompt() {
    let mut fake = fake_link();
    let link = Arc::clone(&fake.link);
    let (tx, mut frames) = mpsc::unbounded_channel();
    let mut hosted = hosted_session();
    hosted.producer = UpdateProducer::new("acp-1", tx.clone());
    hosted.producer.commit_session_new_response().await;
    let state = Arc::new(Mutex::new(DaemonAcpState {
        binding: reconnect_binding(),
        session: Some(hosted),
        ..DaemonAcpState::default()
    }));
    // A queued frame from the retired socket must not win even if its
    // predecessor matches the id returned by the new Attach.
    let mut retired_move = binding_frame("Y", "old-generation");
    retired_move["sessionId"] = json!("acp-1");
    fake.queue_binding(retired_move).await;
    fake.reconnect(2);
    let (restored, _) = tokio::join!(
        reattach_session_after_reconnect(&link, &state, 2),
        fake.expect(|_| Some(daemon_response(
            "attach",
            Some(json!({ "activeSessionId": "Y" }))
        ))),
    );
    restored.unwrap();
    assert_eq!(link.wait_session_ready().await.unwrap(), 2);
    // Park resolution *after* the prompt observes Ready(Y), so a check in
    // wait_session_ready alone cannot satisfy the enqueue invariant.
    let (release, waiting) = tokio::sync::watch::channel(false);
    state
        .lock()
        .await
        .pending_rehost_attach
        .insert("Y".to_string(), waiting);
    let params = json!({ "sessionId": "acp-1", "prompt": [{ "type": "text", "text": "next" }] });
    let admission = admit_prompt(&params, &state).await.unwrap();
    let mut turn = std::pin::pin!(handle_session_prompt(
        json!(4),
        params,
        admission,
        &link,
        &state,
        tx.clone()
    ));
    assert!(futures::poll!(&mut turn).is_pending());
    assert_eq!(release.receiver_count(), 2);
    let mut moved = binding_frame("Y", "Z");
    moved["sessionId"] = json!("acp-1");
    fake.queue_binding(moved).await;

    // Stop the consumer after the reader has accepted the move. Controls
    // fail fast; an unsent prompt must wait and resolve the new target.
    let mut list = std::pin::pin!(crate::acp::sessions::handle_session_list(
        json!(3),
        json!({}),
        &link,
        &state,
        tx.clone(),
    ));
    let listed = futures::poll!(&mut list);
    release.send(true).unwrap();
    assert!(futures::poll!(&mut turn).is_pending());
    let mut early = Vec::new();
    while let Ok(line) = fake.commands.try_recv() {
        let msg: Value = serde_json::from_str(&line).unwrap();
        early.push(msg["command"].clone());
    }
    assert!(early.is_empty(), "sent before processing Y -> Z: {early:?}");
    assert!(fake.pending.lock().unwrap().is_empty());
    assert!(listed.is_ready());
    assert_eq!(frames.try_recv().unwrap()["error"]["code"], -32603);
    let Some(LinkFrame::SessionBinding(frame)) = link.next_frame().await else {
        panic!("missing queued binding");
    };
    assert!(handle_session_binding_frame(&link, &state, &frame).await);
    drop(frame);
    let attach = fake.expect(|_| Some(daemon_response("attach", None))).await;
    assert!(
        matches!(attach, DaemonCommand::Attach { active_session_id, .. } if active_session_id == "Z")
    );
    finish_prompt_delivery(&mut fake, &state, turn, frames, "acp-1", "Z").await;
}

#[derive(Clone, Copy, Debug)]
enum LoadMove {
    CandidateOnly,
    Both,
    Refused,
    QueuedAtCommit,
}

#[tokio::test]
async fn a_rehosting_load_subscribes_to_the_latest_worker_or_keeps_the_previous_session() {
    for movement in [
        LoadMove::CandidateOnly,
        LoadMove::Both,
        LoadMove::Refused,
        LoadMove::QueuedAtCommit,
    ] {
        let move_bound = !matches!(movement, LoadMove::CandidateOnly);
        let mut fake = fake_link();
        let link = Arc::clone(&fake.link);
        let state = Arc::new(Mutex::new(DaemonAcpState {
            binding: reconnect_binding(),
            ..DaemonAcpState::default()
        }));
        fake.reconnect(2);
        let (restored, _) = tokio::join!(
            reattach_session_after_reconnect(&link, &state, 2),
            fake.expect(|cmd| Some(wire_reply(&cmd))),
        );
        restored.unwrap();
        let options = load_options();
        let (tx, mut frames) = mpsc::unbounded_channel();
        let mut load = std::pin::pin!(crate::acp::sessions::handle_session_load(
            json!(1),
            json!({ "sessionId": "B", "mcpServers": [] }),
            &link,
            &state,
            &options,
            tx.clone(),
        ));
        let mut subscriptions = Vec::new();
        let mut detached = Vec::new();
        loop {
            let cmd = tokio::select! {
                () = &mut load => break,
                cmd = fake.expect(|cmd| match cmd {
                    DaemonCommand::GetAvailableModels { .. } => None,
                    DaemonCommand::Attach { ref active_session_id, .. }
                        if active_session_id == "B2" && matches!(movement, LoadMove::Refused) => {
                            Some(DaemonResponse { success: false, error: Some("B2 unavailable".to_string()), ..wire_reply(&cmd) })
                        }
                    DaemonCommand::GetMessages { .. } => Some(daemon_response("get_messages", Some(json!({
                        "messages": [{"role":"user", "content":"history", "timestamp":1}]
                    })))),
                    _ => Some(wire_reply(&cmd)),
                }) => cmd,
            };
            match cmd {
                DaemonCommand::Attach {
                    active_session_id, ..
                } => subscriptions.push(active_session_id),
                DaemonCommand::Detach {
                    active_session_id: Some(id),
                    ..
                } => detached.push(id),
                DaemonCommand::GetRlmChildren {
                    active_session_id, ..
                } => {
                    assert_eq!(active_session_id, "B2");
                    if matches!(movement, LoadMove::QueuedAtCommit) {
                        // The final wire reply is in, but a newer move is already queued.
                        let mut next = binding_frame("B2", "B3");
                        next["sessionId"] = json!("B");
                        fake.queue_binding(next).await;
                    }
                }
                DaemonCommand::GetAvailableModels { .. } => {
                    let picker = fake.pending.lock().unwrap().drain().next().unwrap().1;
                    if move_bound {
                        let mut movement = binding_frame("daemon-old", "A2");
                        movement["sessionId"] = json!("acp-1");
                        assert!(handle_session_binding_frame(&link, &state, &movement).await);
                    }
                    let mut moved = binding_frame("worker-B", "B2");
                    moved["sessionId"] = json!("unrelated");
                    assert!(!handle_session_binding_frame(&link, &state, &moved).await);
                    moved["sessionId"] = json!("B");
                    assert!(handle_session_binding_frame(&link, &state, &moved).await);
                    if move_bound {
                        let attach = fake.expect(|cmd| Some(wire_reply(&cmd))).await;
                        assert!(
                            matches!(attach, DaemonCommand::Attach { active_session_id, .. } if active_session_id == "A2")
                        );
                        assert_eq!(link.wait_session_ready().await.unwrap(), 2);
                    }
                    picker.send(wire_reply(&cmd)).unwrap();
                }
                _ => {}
            }
        }
        assert_eq!(subscriptions, ["worker-B", "B2"], "{movement:?}");
        if matches!(movement, LoadMove::Refused | LoadMove::QueuedAtCommit) {
            let rejected = frames.try_recv().unwrap();
            assert_eq!(rejected["error"]["code"], -32603, "{rejected}");
            assert!(frames.try_recv().is_err(), "no B history on failure");
            assert_eq!(detached, ["B2"]);
            if matches!(movement, LoadMove::QueuedAtCommit) {
                let Some(LinkFrame::SessionBinding(frame)) = link.next_frame().await else {
                    panic!("missing queued load supersede");
                };
                assert!(!handle_session_binding_frame(&link, &state, &frame).await);
            }
            let mut reopen = std::pin::pin!(handle_session_new(
                json!(2),
                json!({}),
                &link,
                &state,
                tx.clone()
            ));
            loop {
                tokio::select! {
                    () = &mut reopen => break,
                    _ = fake.expect(|cmd| Some(wire_reply(&cmd))) => {}
                }
            }
            assert_eq!(frames.try_recv().unwrap()["result"]["sessionId"], "acp-1");
            assert_prompt_delivery(&mut fake, &state, tx, frames, "acp-1", "A2").await;
            continue;
        }
        assert_eq!(detached, [if move_bound { "A2" } else { "daemon-old" }]);
        let mut history = Vec::new();
        loop {
            let frame = frames.try_recv().unwrap();
            if frame["id"] == 1 {
                assert!(frame.get("result").is_some(), "{frame}");
                break;
            }
            if frame["params"]["update"]["sessionUpdate"] == "user_message_chunk" {
                history.push(frame["params"]["update"]["content"]["text"].clone());
            }
        }
        assert_eq!(history, ["history"]);
        assert_prompt_delivery(&mut fake, &state, tx, frames, "B", "B2").await;
    }
}

fn live_chunk(worker: &str, text: &str) -> Value {
    json!({
        "type": "session_event", "activeSessionId": worker,
        "event": { "type": "message_update", "message": { "role": "assistant" },
            "assistantMessageEvent": { "type": "text_delta", "delta": text } }
    })
}

#[tokio::test]
async fn a_successful_prompt_settles_past_queued_notifications_without_replay() {
    let mut fake = fake_link();
    let link = Arc::clone(&fake.link);
    let (tx, mut frames) = mpsc::unbounded_channel();
    let mut hosted = hosted_session();
    hosted.producer = UpdateProducer::new("acp-1", tx.clone());
    hosted.producer.commit_session_new_response().await;
    let state = Arc::new(Mutex::new(state(Some(hosted))));
    let params = json!({ "sessionId": "acp-1", "prompt": [{ "type": "text", "text": "hello" }] });
    let admission = admit_prompt(&params, &state).await.unwrap();
    let mut turn = std::pin::pin!(prompt_turn(json!(1), params, &admission, &link, &state));
    assert!(futures::poll!(&mut turn).is_pending());
    let sent = fake.expect(|_| None).await;
    assert!(
        matches!(&sent, DaemonCommand::PromptAndWait { active_session_id, .. } if active_session_id == "daemon-1")
    );
    handle_session_event_frame(&link, &state, &live_chunk("daemon-1", "answer")).await;
    let ack = fake.pending.lock().unwrap().drain().next().unwrap().1;
    ack.send(wire_reply(&sent)).unwrap();

    // Suspend the frame consumer once after the ACK and once before the
    // first roster read. Neither notification moves this turn's worker.
    for notification in [
        binding_frame("Y", "daemon-1"),
        binding_frame("other", "elsewhere"),
    ] {
        fake.queue_binding(notification).await;
        let result = futures::poll!(&mut turn);
        assert!(
            result.is_pending(),
            "settled before processing the binding: {result:?}"
        );
        assert!(fake.commands.try_recv().is_err());
        let Some(LinkFrame::SessionBinding(frame)) = link.next_frame().await else {
            panic!("expected queued binding");
        };
        assert!(!handle_session_binding_frame(&link, &state, &frame).await);
        drop(frame);
        assert!(futures::poll!(&mut turn).is_pending());
        let command = fake.expect(|cmd| Some(wire_reply(&cmd))).await;
        assert!(matches!(
            command,
            DaemonCommand::WaitForHeadlessCompletion { .. } | DaemonCommand::GetRlmChildren { .. }
        ));
    }
    let reply = loop {
        tokio::select! {
            reply = &mut turn => break reply,
            cmd = fake.expect(|cmd| Some(wire_reply(&cmd))) => assert!(!matches!(cmd, DaemonCommand::PromptAndWait { .. })),
        }
    };
    assert_eq!(reply["result"]["stopReason"], "end_turn", "{reply}");
    let mut chunks = Vec::new();
    while let Ok(frame) = frames.try_recv() {
        if let Some(text) = frame["params"]["update"]["content"]["text"].as_str() {
            chunks.push(text.to_string());
        }
    }
    assert_eq!(chunks, ["answer"]);
    release_turn_slot(&state, &admission).await;
    assert_prompt_delivery(&mut fake, &state, tx, frames, "acp-1", "daemon-1").await;
}

#[tokio::test]
async fn a_pending_turn_read_yields_to_cancellation_and_connection_loss() {
    enum Interrupt {
        Cancel,
        Disconnect,
    }
    for interrupt in [Interrupt::Cancel, Interrupt::Disconnect] {
        let mut fake = fake_link();
        let link = Arc::clone(&fake.link);
        let state = Arc::new(Mutex::new(state(Some(hosted_session()))));
        let params = json!({"sessionId":"acp-1", "prompt":[{"type":"text", "text":"one"}]});
        let admission = admit_prompt(&params, &state).await.unwrap();
        let mut turn = std::pin::pin!(prompt_turn(
            json!(2),
            params.clone(),
            &admission,
            &link,
            &state
        ));
        assert!(futures::poll!(&mut turn).is_pending());
        let sent = fake.expect(|cmd| Some(wire_reply(&cmd))).await;
        assert!(matches!(sent, DaemonCommand::PromptAndWait { .. }));
        assert!(futures::poll!(&mut turn).is_pending());
        let status = fake.expect(|cmd| Some(wire_reply(&cmd))).await;
        assert!(matches!(
            status,
            DaemonCommand::WaitForHeadlessCompletion { .. }
        ));
        fake.queue_binding(binding_frame("other", "new")).await;
        assert!(futures::poll!(&mut turn).is_pending());
        assert!(fake.commands.try_recv().is_err());

        // Neither path may require the blocked consumer to drain the frame.
        match interrupt {
            Interrupt::Cancel => assert!(matches!(
                cancel_order(&params, &state).await,
                CancelOrder::Armed(_)
            )),
            Interrupt::Disconnect => {
                fake.reconnect(2);
                link.open_session_gate(2, || {});
            }
        }
        let std::task::Poll::Ready(reply) = futures::poll!(&mut turn) else {
            panic!("old turn was still waiting for the binding");
        };
        match interrupt {
            Interrupt::Cancel => assert_eq!(reply, cancelled_response(&json!(2))),
            Interrupt::Disconnect => {
                assert_eq!(reply["error"]["data"]["kind"], "daemon_connection");
            }
        }
        assert!(fake.commands.try_recv().is_err());
    }
}

#[tokio::test]
async fn a_load_splices_live_events_after_history_only_on_commit() {
    #[derive(Clone, Copy)]
    enum Finish {
        Rejected,
        EarlyCancel,
        Cancelled,
        Moved,
        Overflow,
        Commit,
    }

    let mut fake = fake_link();
    let link = Arc::clone(&fake.link);
    let state = Arc::new(Mutex::new(DaemonAcpState {
        binding: reconnect_binding(),
        ..DaemonAcpState::default()
    }));
    let (tx, mut frames) = mpsc::unbounded_channel();
    let options = load_options();
    for (id, finish) in [
        Finish::Rejected,
        Finish::EarlyCancel,
        Finish::Cancelled,
        Finish::Moved,
        Finish::Overflow,
        Finish::Commit,
    ]
    .into_iter()
    .enumerate()
    {
        let mut load = std::pin::pin!(crate::acp::sessions::handle_session_load(
            json!(id),
            json!({ "sessionId": "B", "mcpServers": [] }),
            &link,
            &state,
            &options,
            tx.clone(),
        ));
        loop {
            let cmd = tokio::select! {
                () = &mut load => break,
                cmd = fake.expect(|cmd| match cmd {
                    DaemonCommand::GetMessages { .. } | DaemonCommand::GetAvailableModels { .. } | DaemonCommand::GetRlmChildren { .. } => None,
                    _ => Some(wire_reply(&cmd)),
                }) => cmd,
            };
            let text = match cmd {
                DaemonCommand::Attach { .. } if matches!(finish, Finish::EarlyCancel) => {
                    let _ = cancel_order(&json!({"sessionId":"B"}), &state).await;
                    continue;
                }
                DaemonCommand::GetMessages { .. } => {
                    // The link removes the waiter between the snapshot and the
                    // next event. The load task has not run again yet.
                    let key = fake.pending.lock().unwrap().keys().next().unwrap().clone();
                    assert!(link.response_pending(&key));
                    handle_session_event_frame(&link, &state, &live_chunk("worker-B", "history"))
                        .await;
                    let reply = fake.pending.lock().unwrap().remove(&key).unwrap();
                    reply
                        .send(daemon_response(
                            "get_messages",
                            Some(json!({
                                "messages": [{"role":"user", "content":"history", "timestamp":1}]
                            })),
                        ))
                        .unwrap();
                    assert!(!link.response_pending(&key));
                    handle_session_event_frame(&link, &state, &live_chunk("worker-B", "cut")).await;
                    continue;
                }
                DaemonCommand::GetAvailableModels { .. } => "first",
                DaemonCommand::GetRlmChildren { .. } => "second",
                _ => continue,
            };
            let held = fake.pending.lock().unwrap().drain().next().unwrap().1;
            handle_session_event_frame(&link, &state, &live_chunk("daemon-old", "foreign")).await;
            handle_session_event_frame(&link, &state, &live_chunk("worker-B", text)).await;
            let mut response = wire_reply(&cmd);
            if matches!(cmd, DaemonCommand::GetRlmChildren { .. }) {
                // Equal text deltas are distinct events, not duplicates.
                handle_session_event_frame(&link, &state, &live_chunk("worker-B", text)).await;
                match finish {
                    Finish::Rejected => response.success = false,
                    Finish::Cancelled => {
                        assert!(matches!(
                            cancel_order(&json!({"sessionId":"B"}), &state).await,
                            CancelOrder::None
                        ));
                    }
                    Finish::Moved => {
                        assert!(
                            handle_session_binding_frame(
                                &link,
                                &state,
                                &binding_frame("worker-B", "B3")
                            )
                            .await
                        );
                    }
                    Finish::Overflow => {
                        let event = json!({"activeSessionId": "worker-B", "event": {}});
                        for _ in 0..crate::backpressure::TARGETED_EVENT_QUEUE_CAPACITY {
                            handle_session_event_frame(&link, &state, &event).await;
                        }
                    }
                    Finish::EarlyCancel | Finish::Commit => {}
                }
            }
            assert!(frames.try_recv().is_err(), "published before committing B");
            held.send(response).unwrap();
        }
        if !matches!(finish, Finish::Commit) {
            assert_eq!(frames.try_recv().unwrap()["error"]["code"], -32603);
            assert!(frames.try_recv().is_err());
            assert_eq!(state.lock().await.binding.session_id, "acp-1");
            continue;
        }
        let mut chunks = Vec::new();
        loop {
            let frame = frames.try_recv().unwrap();
            if frame["id"] == id {
                assert!(frame.get("result").is_some(), "{frame}");
                break;
            }
            assert_eq!(frame["params"]["sessionId"], "B");
            chunks.push(frame["params"]["update"]["content"]["text"].clone());
        }
        assert_eq!(chunks, ["history", "cut", "first", "second", "second"]);
        assert!(frames.try_recv().is_err());
    }
}

#[tokio::test]
async fn only_an_enqueued_admission_needs_a_daemon_stop_after_disconnect() {
    let mut fake = fake_link();
    let link = Arc::clone(&fake.link);
    let state = Arc::new(Mutex::new(state(Some(hosted_session()))));
    let (tx, mut replies) = mpsc::unbounded_channel();
    fake.reconnect(2);
    let params =
        json!({ "sessionId": "acp-1", "prompt": [{ "type": "text", "text": "cancel me" }] });
    let admission = admit_prompt(&params, &state).await.unwrap();
    let mut queued = std::pin::pin!(handle_session_prompt(
        json!(1),
        params.clone(),
        admission,
        &link,
        &state,
        tx.clone(),
    ));
    assert!(futures::poll!(&mut queued).is_pending());
    assert!(matches!(
        cancel_order(&params, &state).await,
        CancelOrder::None
    ));
    assert!(futures::poll!(&mut queued).is_ready());
    assert_eq!(replies.try_recv().unwrap(), cancelled_response(&json!(1)));
    link.open_session_gate(2, || {});
    assert!(fake.commands.try_recv().is_err());

    let next = json!({ "sessionId": "acp-1", "prompt": [{ "type": "text", "text": "next" }] });
    let admission = admit_prompt(&next, &state).await.unwrap();
    let mut running = std::pin::pin!(handle_session_prompt(
        json!(2),
        next,
        admission,
        &link,
        &state,
        tx,
    ));
    assert!(futures::poll!(&mut running).is_pending());
    let sent = fake.expect(|_| None).await;
    assert!(matches!(sent, DaemonCommand::PromptAndWait { message, .. } if message == "next"));
    // The writer accepted the second prompt, but the response never arrived.
    fake.pending.lock().unwrap().clear();
    fake.reconnect(3);
    let CancelOrder::Armed(stop) = cancel_order(&params, &state).await else {
        panic!("a possibly delivered prompt requires a real stop");
    };
    run_cancel_stop(stop, &link, &state).await;
    assert!(futures::poll!(&mut running).is_ready());
    link.open_session_gate(3, || {});
    let refusal = admit_prompt(&params, &state).await.unwrap_err();
    assert!(refusal.contains("stop failed"), "{refusal}");
    assert!(fake.commands.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn a_successful_prompt_settles_while_binding_notifications_keep_competing() {
    let mut fake = fake_link();
    let link = Arc::clone(&fake.link);
    let (tx, mut frames) = mpsc::unbounded_channel();
    let mut hosted = hosted_session();
    hosted.producer = UpdateProducer::new("acp-1", tx.clone());
    hosted.producer.commit_session_new_response().await;
    let state = Arc::new(Mutex::new(state(Some(hosted))));
    let params = json!({ "sessionId": "acp-1", "prompt": [{ "type": "text", "text": "hello" }] });
    let admission = admit_prompt(&params, &state).await.unwrap();
    let mut turn = std::pin::pin!(prompt_turn(json!(1), params, &admission, &link, &state));
    assert!(futures::poll!(&mut turn).is_pending());
    let sent = fake.expect(|_| None).await;
    assert!(matches!(sent, DaemonCommand::PromptAndWait { .. }));
    handle_session_event_frame(&link, &state, &live_chunk("daemon-1", "answer")).await;
    let ack = fake.pending.lock().unwrap().drain().next().unwrap().1;
    ack.send(wire_reply(&sent)).unwrap();

    // Each notification holds the binding read lock until its frame is
    // consumed. A continuous stream must not starve the already-delivered
    // turn's settlement read of its enqueue opportunity.
    fake.queue_binding(binding_frame("other", "notice-0")).await;
    assert!(futures::poll!(&mut turn).is_pending());
    let started = tokio::time::Instant::now();
    let mut settlement = None;
    let mut notifications = 0u32;
    for notice in 1..=1024u32 {
        // Simulate a consumer holding the ACP state while the next
        // notification acquires its read guard.
        let blocker = state.lock().await;
        let frame = link.next_frame().await.expect("queued notification");
        let LinkFrame::SessionBinding(frame) = frame else {
            panic!("expected queued binding");
        };
        drop(frame);
        assert!(futures::poll!(&mut turn).is_pending());
        let read_ready = {
            let mut next = std::pin::pin!(
                fake.queue_binding(binding_frame("other", &format!("notice-{notice}")))
            );
            futures::poll!(&mut next).is_ready()
        };
        drop(blocker);
        assert!(futures::poll!(&mut turn).is_pending());
        notifications = notice;
        if let Ok(line) = fake.commands.try_recv() {
            settlement = Some(line);
            break;
        }
        assert!(
            read_ready,
            "notification {notice} did not acquire its binding read guard"
        );
        tokio::time::advance(Duration::from_millis(100)).await;
    }
    let Some(settlement_json) = settlement else {
        panic!(
            "settlement did not enqueue after {notifications} notifications over {:?}",
            started.elapsed()
        );
    };
    let envelope: pa_types::daemon::DaemonCommandEnvelope =
        serde_json::from_str(&settlement_json).unwrap();
    assert!(matches!(
        envelope.command,
        DaemonCommand::WaitForHeadlessCompletion { .. }
    ));
    let id = envelope.id.clone();
    fake.pending
        .lock()
        .unwrap()
        .remove(&id)
        .expect("settlement request is pending")
        .send(wire_reply(&envelope.command))
        .unwrap();
    let reply = loop {
        tokio::select! {
            reply = &mut turn => break reply,
            command = fake.expect(|command| Some(wire_reply(&command))) => {
                assert!(
                    !matches!(command, DaemonCommand::PromptAndWait { .. }),
                    "settlement replayed the prompt"
                );
            }
        }
    };
    assert_eq!(reply["result"]["stopReason"], "end_turn", "{reply}");
    let mut chunks = Vec::new();
    while let Ok(frame) = frames.try_recv() {
        if let Some(text) = frame["params"]["update"]["content"]["text"].as_str() {
            chunks.push(text.to_string());
        }
    }
    assert_eq!(chunks, ["answer"]);
    release_turn_slot(&state, &admission).await;
}

#[tokio::test(start_paused = true)]
async fn a_first_prompt_enqueues_while_binding_notifications_keep_competing() {
    let mut fake = fake_link();
    let link = Arc::clone(&fake.link);
    let (tx, mut frames) = mpsc::unbounded_channel();
    let mut hosted = hosted_session();
    hosted.producer = UpdateProducer::new("acp-1", tx.clone());
    hosted.producer.commit_session_new_response().await;
    let state = Arc::new(Mutex::new(state(Some(hosted))));
    let params = json!({ "sessionId": "acp-1", "prompt": [{ "type": "text", "text": "hello" }] });
    let admission = admit_prompt(&params, &state).await.unwrap();
    let mut turn = std::pin::pin!(prompt_turn(json!(1), params, &admission, &link, &state));

    // A queued notification holds the binding read lock while the prompt
    // waits in wait_session_ready for its first send opportunity.
    fake.queue_binding(binding_frame("other", "notice-0")).await;
    assert!(futures::poll!(&mut turn).is_pending());
    let started = tokio::time::Instant::now();
    let mut prompt_json = None;
    let mut notifications = 0u32;
    for notice in 1..=1024u32 {
        // Simulate the consumer holding ACP state while the next
        // notification acquires its binding read guard.
        let blocker = state.lock().await;
        let frame = link.next_frame().await.expect("queued notification");
        let LinkFrame::SessionBinding(frame) = frame else {
            panic!("expected queued binding");
        };
        drop(frame);
        assert!(futures::poll!(&mut turn).is_pending());
        let read_ready = {
            let mut next = std::pin::pin!(
                fake.queue_binding(binding_frame("other", &format!("notice-{notice}")))
            );
            futures::poll!(&mut next).is_ready()
        };
        drop(blocker);
        assert!(futures::poll!(&mut turn).is_pending());
        notifications = notice;
        if let Ok(line) = fake.commands.try_recv() {
            prompt_json = Some(line);
            break;
        }
        assert!(
            read_ready,
            "notification {notice} did not acquire its binding read guard"
        );
        tokio::time::advance(Duration::from_millis(100)).await;
    }
    let Some(prompt_json) = prompt_json else {
        panic!(
            "first prompt did not enqueue after {notifications} notifications over {:?}",
            started.elapsed()
        );
    };
    let envelope: pa_types::daemon::DaemonCommandEnvelope =
        serde_json::from_str(&prompt_json).unwrap();
    assert!(
        matches!(
            &envelope.command,
            DaemonCommand::PromptAndWait { active_session_id, .. } if active_session_id == "daemon-1"
        ),
        "unexpected first prompt: {:?}",
        envelope.command
    );
    handle_session_event_frame(&link, &state, &live_chunk("daemon-1", "answer")).await;
    let id = envelope.id.clone();
    fake.pending
        .lock()
        .unwrap()
        .remove(&id)
        .expect("prompt request is pending")
        .send(wire_reply(&envelope.command))
        .unwrap();
    let reply = loop {
        tokio::select! {
            reply = &mut turn => break reply,
            command = fake.expect(|command| Some(wire_reply(&command))) => {
                assert!(
                    !matches!(command, DaemonCommand::PromptAndWait { .. }),
                    "first prompt replayed"
                );
            }
        }
    };
    assert_eq!(reply["result"]["stopReason"], "end_turn", "{reply}");
    let mut chunks = Vec::new();
    while let Ok(frame) = frames.try_recv() {
        if let Some(text) = frame["params"]["update"]["content"]["text"].as_str() {
            chunks.push(text.to_string());
        }
    }
    assert_eq!(chunks, ["answer"]);
    release_turn_slot(&state, &admission).await;
}

#[tokio::test]
async fn a_delivered_prompt_settles_after_a_same_connection_rehost() {
    let mut fake = fake_link();
    let link = Arc::clone(&fake.link);
    let (tx, mut frames) = mpsc::unbounded_channel();
    let mut hosted = hosted_session();
    hosted.producer = UpdateProducer::new("acp-1", tx.clone());
    hosted.producer.commit_session_new_response().await;
    let state = Arc::new(Mutex::new(state(Some(hosted))));
    let params = json!({ "sessionId": "acp-1", "prompt": [{ "type": "text", "text": "hello" }] });
    let admission = admit_prompt(&params, &state).await.unwrap();
    let mut turn = std::pin::pin!(prompt_turn(json!(1), params, &admission, &link, &state));
    assert!(futures::poll!(&mut turn).is_pending());
    let sent = fake.expect(|_| None).await;
    assert!(matches!(
        &sent,
        DaemonCommand::PromptAndWait { active_session_id, .. } if active_session_id == "daemon-1"
    ));
    handle_session_event_frame(&link, &state, &live_chunk("daemon-1", "answer")).await;
    let ack = fake.pending.lock().unwrap().drain().next().unwrap().1;
    ack.send(wire_reply(&sent)).unwrap();

    // Complete the first two settlement reads on the original worker.
    let mut pre_rehost = 0;
    while pre_rehost < 2 {
        tokio::select! {
            reply = &mut turn => panic!("turn finished before rehost: {reply}"),
            command = fake.expect(|command| Some(wire_reply(&command))) => {
                let target = match &command {
                    DaemonCommand::WaitForHeadlessCompletion { active_session_id, .. }
                    | DaemonCommand::GetRlmChildren { active_session_id, .. } => {
                        active_session_id.as_str()
                    }
                    other => panic!("unexpected pre-rehost settlement command: {other:?}"),
                };
                assert_eq!(target, "daemon-1");
                pre_rehost += 1;
            }
        }
    }

    // A real same-connection rehost moves the hosted session to daemon-2
    // while the delivered response's settlement is still in flight.
    let mut moved = binding_frame("daemon-1", "daemon-2");
    moved["sessionId"] = json!("acp-1");
    fake.queue_binding(moved).await;
    let Some(LinkFrame::SessionBinding(frame)) = link.next_frame().await else {
        panic!("expected queued binding");
    };
    assert!(handle_session_binding_frame(&link, &state, &frame).await);
    drop(frame);
    let attach = fake.expect(|command| Some(wire_reply(&command))).await;
    assert!(matches!(
        attach,
        DaemonCommand::Attach { active_session_id, .. } if active_session_id == "daemon-2"
    ));
    let resolved = resolve_attached_daemon_session(&state, |guard| {
        guard
            .session
            .as_ref()
            .filter(|hosted| hosted.acp_session_id == "acp-1")
            .map(|hosted| (hosted.daemon_active_session_id.clone(), ()))
    })
    .await;
    assert_eq!(
        resolved.map(|(active, ())| active).as_deref(),
        Some("daemon-2")
    );

    let reply = loop {
        tokio::select! {
            reply = &mut turn => break reply,
            command = fake.expect(|command| Some(wire_reply(&command))) => {
                let target = match &command {
                    DaemonCommand::WaitForHeadlessCompletion { active_session_id, .. }
                    | DaemonCommand::GetRlmChildren { active_session_id, .. }
                    | DaemonCommand::GetSessionStats { active_session_id, .. }
                    | DaemonCommand::GetSemanticEdges { active_session_id, .. } => {
                        active_session_id.as_str()
                    }
                    DaemonCommand::PromptAndWait { .. } => {
                        panic!("prompt replayed after rehost")
                    }
                    other => panic!("unexpected settlement command after rehost: {other:?}"),
                };
                assert_eq!(target, "daemon-2");
            }
        }
    };
    assert_eq!(reply["result"]["stopReason"], "end_turn", "{reply}");
    let mut chunks = Vec::new();
    while let Ok(frame) = frames.try_recv() {
        if let Some(text) = frame["params"]["update"]["content"]["text"].as_str() {
            chunks.push(text.to_string());
        }
    }
    assert_eq!(chunks, ["answer"]);
    release_turn_slot(&state, &admission).await;
}

#[tokio::test]
async fn a_same_generation_rehost_after_restore_waits_for_delayed_attach_before_settling() {
    let mut fake = fake_link();
    let link = Arc::clone(&fake.link);
    let (tx, mut frames) = mpsc::unbounded_channel();
    let mut hosted = hosted_session();
    hosted.producer = UpdateProducer::new("acp-1", tx.clone());
    hosted.producer.commit_session_new_response().await;
    let mut st = state(Some(hosted));
    st.binding.active_session_id = "daemon-1".to_string();
    st.binding.session_id = "acp-1".to_string();
    st.restore = Some(SessionRestore {
        generation: 1,
        session_id: "acp-1".to_string(),
        supersedes: Vec::new(),
    });
    let state = Arc::new(Mutex::new(st));
    let params = json!({ "sessionId": "acp-1", "prompt": [{ "type": "text", "text": "hello" }] });
    let admission = admit_prompt(&params, &state).await.unwrap();
    let mut turn = std::pin::pin!(prompt_turn(json!(1), params, &admission, &link, &state));
    assert!(futures::poll!(&mut turn).is_pending());
    let sent = fake.expect(|_| None).await;
    assert!(matches!(
        &sent,
        DaemonCommand::PromptAndWait { active_session_id, .. } if active_session_id == "daemon-1"
    ));
    handle_session_event_frame(&link, &state, &live_chunk("daemon-1", "answer")).await;
    let ack = fake.pending.lock().unwrap().drain().next().unwrap().1;
    ack.send(wire_reply(&sent)).unwrap();

    let mut pre_rehost = 0;
    while pre_rehost < 2 {
        tokio::select! {
            reply = &mut turn => panic!("turn finished before rehost: {reply}"),
            command = fake.expect(|command| Some(wire_reply(&command))) => {
                let target = match &command {
                    DaemonCommand::WaitForHeadlessCompletion { active_session_id, .. }
                    | DaemonCommand::GetRlmChildren { active_session_id, .. } => {
                        active_session_id.as_str()
                    }
                    other => panic!("unexpected pre-rehost settlement command: {other:?}"),
                };
                assert_eq!(target, "daemon-1");
                pre_rehost += 1;
            }
        }
    }

    let mut moved = binding_frame("daemon-1", "daemon-2");
    moved["sessionId"] = json!("acp-1");
    fake.queue_binding(moved).await;
    let Some(LinkFrame::SessionBinding(frame)) = link.next_frame().await else {
        panic!("expected queued binding");
    };
    assert!(handle_session_binding_frame(&link, &state, &frame).await);
    drop(frame);
    let attach = fake
        .expect(|command| {
            assert!(matches!(
                command,
                DaemonCommand::Attach { ref active_session_id, .. } if active_session_id == "daemon-2"
            ));
            None
        })
        .await;
    let attach_ack = fake.pending.lock().unwrap().drain().next().unwrap().1;
    assert!(futures::poll!(&mut turn).is_pending());
    assert!(
        fake.commands.try_recv().is_err(),
        "settlement must wait for the same-generation restore Attach"
    );
    {
        let guard = state.lock().await;
        assert!(guard.pending_rehost_attach.contains_key("daemon-2"));
    }

    attach_ack.send(wire_reply(&attach)).unwrap();
    let reply = loop {
        tokio::select! {
            reply = &mut turn => break reply,
            command = fake.expect(|command| Some(wire_reply(&command))) => {
                let target = match &command {
                    DaemonCommand::WaitForHeadlessCompletion { active_session_id, .. }
                    | DaemonCommand::GetRlmChildren { active_session_id, .. }
                    | DaemonCommand::GetSessionStats { active_session_id, .. }
                    | DaemonCommand::GetSemanticEdges { active_session_id, .. } => {
                        active_session_id.as_str()
                    }
                    DaemonCommand::PromptAndWait { .. } => {
                        panic!("prompt replayed after rehost")
                    }
                    other => panic!("unexpected settlement command after rehost: {other:?}"),
                };
                assert_eq!(target, "daemon-2");
            }
        }
    };
    assert_eq!(reply["result"]["stopReason"], "end_turn", "{reply}");
    let mut chunks = Vec::new();
    while let Ok(frame) = frames.try_recv() {
        if let Some(text) = frame["params"]["update"]["content"]["text"].as_str() {
            chunks.push(text.to_string());
        }
    }
    assert_eq!(chunks, ["answer"]);
    {
        let guard = state.lock().await;
        assert_eq!(guard.binding.active_session_id, "daemon-2");
        assert_eq!(
            guard.session.as_ref().unwrap().daemon_active_session_id,
            "daemon-2"
        );
        assert!(guard.pending_rehost_attach.is_empty());
    }
    release_turn_slot(&state, &admission).await;
}

#[tokio::test]
async fn a_rejected_or_wrong_session_rehost_attach_fails_settlement_and_retains_previous_worker() {
    for label in ["rejected", "wrong_session"] {
        let mut fake = fake_link();
        let link = Arc::clone(&fake.link);
        let (tx, _frames) = mpsc::unbounded_channel();
        let mut hosted = hosted_session();
        hosted.producer = UpdateProducer::new("acp-1", tx.clone());
        hosted.producer.commit_session_new_response().await;
        let mut st = state(Some(hosted));
        st.binding.active_session_id = "daemon-1".to_string();
        st.binding.session_id = "acp-1".to_string();
        let state = Arc::new(Mutex::new(st));
        let params =
            json!({ "sessionId": "acp-1", "prompt": [{ "type": "text", "text": "hello" }] });
        let admission = admit_prompt(&params, &state).await.unwrap();
        let mut turn = std::pin::pin!(prompt_turn(
            json!(1),
            params.clone(),
            &admission,
            &link,
            &state
        ));
        assert!(futures::poll!(&mut turn).is_pending());
        let sent = fake.expect(|_| None).await;
        assert!(matches!(
            &sent,
            DaemonCommand::PromptAndWait { active_session_id, .. } if active_session_id == "daemon-1"
        ));
        let prompt_ack = fake.pending.lock().unwrap().drain().next().unwrap().1;
        handle_session_event_frame(&link, &state, &live_chunk("daemon-1", "answer")).await;

        let mut moved = binding_frame("daemon-1", "daemon-2");
        moved["sessionId"] = json!("acp-1");
        fake.queue_binding(moved).await;
        let Some(LinkFrame::SessionBinding(frame)) = link.next_frame().await else {
            panic!("expected queued binding");
        };
        assert!(handle_session_binding_frame(&link, &state, &frame).await);
        drop(frame);
        let attach = fake
            .expect(|command| {
                assert!(matches!(
                    command,
                    DaemonCommand::Attach { ref active_session_id, .. }
                        if active_session_id == "daemon-2"
                ));
                None
            })
            .await;
        let attach_ack = fake.pending.lock().unwrap().drain().next().unwrap().1;

        prompt_ack.send(wire_reply(&sent)).unwrap();
        assert!(futures::poll!(&mut turn).is_pending());
        assert!(
            fake.commands.try_recv().is_err(),
            "{label}: settlement sent a read while the rehost attach was pending"
        );
        let response = match label {
            "rejected" => DaemonResponse {
                success: false,
                error: Some("attach rejected".to_string()),
                ..daemon_response("attach", None)
            },
            "wrong_session" => daemon_response(
                "attach",
                Some(json!({ "sessionId": "acp-other", "activeSessionId": "daemon-2" })),
            ),
            _ => unreachable!(),
        };
        attach_ack.send(response).unwrap();
        let reply = tokio::time::timeout(std::time::Duration::from_secs(2), &mut turn)
            .await
            .expect("settlement settles after failed attach");
        assert!(reply.get("result").is_none(), "{label}: {reply}");
        assert_eq!(
            reply["error"]["code"],
            jsonrpc::INTERNAL_ERROR,
            "{label}: {reply}"
        );
        assert_ne!(
            reply["error"]["data"]["kind"], "daemon_connection",
            "{label}: {reply}"
        );
        assert!(
            fake.commands.try_recv().is_err(),
            "{label}: settlement continued reading after rejected attach"
        );
        {
            let guard = state.lock().await;
            assert_eq!(
                guard.binding.active_session_id, "daemon-1",
                "{label}: previous binding must remain usable"
            );
            assert_eq!(
                guard.session.as_ref().unwrap().daemon_active_session_id,
                "daemon-1",
                "{label}: previous hosted worker must remain usable"
            );
            assert!(guard.pending_rehost_attach.is_empty());
        }
        release_turn_slot(&state, &admission).await;
        let next = admit_prompt(&params, &state).await;
        assert!(
            next.is_ok(),
            "{label}: previous worker must accept a new prompt"
        );
        if let Ok(admission) = next {
            release_turn_slot(&state, &admission).await;
        }
        let _ = attach;
    }
}

#[tokio::test]
async fn a_first_prompt_waits_for_rehost_attach_and_fails_without_sending_on_rejection() {
    let mut fake = fake_link();
    let link = Arc::clone(&fake.link);
    let (tx, _frames) = mpsc::unbounded_channel();
    let mut hosted = hosted_session();
    hosted.producer = UpdateProducer::new("acp-1", tx);
    hosted.producer.commit_session_new_response().await;
    let mut st = state(Some(hosted));
    st.binding.active_session_id = "daemon-1".to_string();
    st.binding.session_id = "acp-1".to_string();
    let state = Arc::new(Mutex::new(st));
    let params = json!({ "sessionId": "acp-1", "prompt": [{ "type": "text", "text": "first" }] });
    let admission = admit_prompt(&params, &state).await.unwrap();

    let mut moved = binding_frame("daemon-1", "daemon-2");
    moved["sessionId"] = json!("acp-1");
    fake.queue_binding(moved).await;
    let Some(LinkFrame::SessionBinding(frame)) = link.next_frame().await else {
        panic!("expected queued binding");
    };
    assert!(handle_session_binding_frame(&link, &state, &frame).await);
    drop(frame);
    let attach = fake
        .expect(|command| {
            assert!(matches!(
                command,
                DaemonCommand::Attach { ref active_session_id, .. } if active_session_id == "daemon-2"
            ));
            None
        })
        .await;
    let attach_ack = fake.pending.lock().unwrap().drain().next().unwrap().1;

    let mut turn = std::pin::pin!(prompt_turn(
        json!(9),
        params.clone(),
        &admission,
        &link,
        &state
    ));
    assert!(futures::poll!(&mut turn).is_pending());
    assert!(
        fake.commands.try_recv().is_err(),
        "first prompt sent before the rehost attach resolved"
    );

    attach_ack
        .send(DaemonResponse {
            success: false,
            error: Some("attach rejected".to_string()),
            ..daemon_response("attach", None)
        })
        .unwrap();
    let reply = tokio::time::timeout(std::time::Duration::from_secs(2), &mut turn)
        .await
        .expect("first prompt settles after failed attach");
    assert!(reply.get("result").is_none(), "{reply}");
    assert_eq!(reply["error"]["code"], jsonrpc::INTERNAL_ERROR, "{reply}");
    assert_ne!(
        reply["error"]["data"]["kind"], "daemon_connection",
        "{reply}"
    );
    assert!(
        fake.commands.try_recv().is_err(),
        "first prompt must not be sent after rejected attach"
    );
    {
        let guard = state.lock().await;
        assert_eq!(guard.binding.active_session_id, "daemon-1");
        assert_eq!(
            guard.session.as_ref().unwrap().daemon_active_session_id,
            "daemon-1"
        );
        assert!(guard.pending_rehost_attach.is_empty());
    }
    release_turn_slot(&state, &admission).await;
    let next = admit_prompt(&params, &state).await;
    assert!(next.is_ok(), "the previous worker must remain usable");
    if let Ok(admission) = next {
        release_turn_slot(&state, &admission).await;
    }
    let _ = attach;
}
