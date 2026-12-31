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

#[tokio::test]
async fn a_load_interrupted_during_model_discovery_never_loses_the_stream() {
    let mut fake = fake_link();
    let link = Arc::clone(&fake.link);
    let state = Arc::new(Mutex::new(DaemonAcpState {
        binding: reconnect_binding(),
        ..DaemonAcpState::default()
    }));
    let options = DaemonAcpOptions {
        socket_path: PathBuf::new(),
        actual_cwd: PathBuf::from("/tmp"),
        product_version: String::new(),
        create: serde_json::from_value(json!({ "type": "create", "config": {} })).unwrap(),
    };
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

    let params = json!({ "sessionId": "B", "prompt": [{ "type": "text", "text": "next" }] });
    let admission = admit_prompt(&params, &state).await.unwrap();
    let mut turn = std::pin::pin!(handle_session_prompt(
        json!(4),
        params,
        admission,
        &link,
        &state,
        tx
    ));
    loop {
        let cmd = tokio::select! {
            () = &mut turn => break,
            cmd = fake.expect(|cmd| Some(wire_reply(&cmd))) => cmd,
        };
        if let DaemonCommand::PromptAndWait {
            active_session_id, ..
        } = cmd
        {
            assert_eq!(active_session_id, "worker-B");
            // The supervisor can execute B without a subscription but only
            // subscribed clients receive B's events before the response.
            if subscribed {
                handle_session_event_frame(
                    &link,
                    &state,
                    &json!({
                        "type": "session_event", "activeSessionId": active_session_id,
                        "event": { "type": "message_update", "message": { "role": "assistant" },
                            "assistantMessageEvent": { "type": "text_delta", "delta": "answer-B" } }
                    }),
                )
                .await;
            }
        }
    }
    let mut chunks = Vec::new();
    loop {
        let frame = frames.try_recv().unwrap();
        if frame["id"] == 4 {
            assert_eq!(frame["result"]["stopReason"], "end_turn", "{frame}");
            break;
        }
        if frame["params"]["update"]["sessionUpdate"] == "agent_message_chunk" {
            assert_eq!(frame["params"]["sessionId"], "B");
            chunks.push(frame["params"]["update"]["content"]["text"].clone());
        }
    }
    assert_eq!(chunks, ["answer-B"]);
}

#[tokio::test]
async fn a_delayed_rehost_attach_cannot_subscribe_on_the_replacement_socket() {
    let mut fake = fake_link();
    let state = Arc::new(Mutex::new(DaemonAcpState {
        binding: reconnect_binding(),
        ..DaemonAcpState::default()
    }));
    assert!(handle_session_binding_frame(&fake.link, &state, "daemon-old", "rehost").await);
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
    // The frame reader can deliver a supersede before the restore task
    // wakes up to consume the preceding Attach acknowledgement.
    assert!(handle_session_binding_frame(&link, &state, "daemon-old", "rehost").await);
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
