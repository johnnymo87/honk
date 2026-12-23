mod common;

use common::{Honkd, HookStub, Viewer, new_session, prompt_params};
use honk_testgoose::FakeGoose;
use serde_json::{Value, json};
use std::time::{Duration, Instant};

#[tokio::test(flavor = "multi_thread")]
async fn normal_prompt_reports_started_and_ended() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);

    let hook = HookStub::start().await;
    let token_dir = tempfile::tempdir().expect("token dir");
    let token_path = token_dir.path().join("hook_token");
    std::fs::write(&token_path, "secret-token-123\n").expect("write token");

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &[
            "--turn-hook-url",
            &hook.url(),
            "--turn-hook-token-file",
            token_path.to_str().unwrap(),
            "--turn-hook-retry-secs",
            "5",
        ],
    )
    .await;

    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;

    fake.script_prompt(vec!["reply 1 text".into()]);
    fake.set_export_data(
        &sid,
        json!({
            "sessionId": sid,
            "conversation": [
                {
                    "role": "user",
                    "metadata": { "userVisible": true },
                    "content": [{ "type": "text", "text": "test prompt 1" }]
                },
                {
                    "role": "assistant",
                    "content": [{ "type": "text", "text": "reply 1 text" }]
                }
            ]
        }),
    );

    let r = v
        .call(
            "session/prompt",
            prompt_params(&sid, "test prompt 1", Some("c1")),
        )
        .await;
    assert_eq!(r["result"]["stopReason"], "end_turn");
    let receipt_text = r["result"]["_meta"]["honk"]["text"]
        .as_str()
        .expect("receipt text");
    assert_eq!(receipt_text, "reply 1 text");

    let events = hook.wait_for_events(2, Duration::from_secs(5)).await;
    assert_eq!(
        events.len(),
        2,
        "expected exactly 2 hook events: {events:?}"
    );

    let (auth0, ev0) = &events[0];
    assert_eq!(auth0.as_deref(), Some("Bearer secret-token-123"));
    assert_eq!(ev0["v"], 1);
    assert_eq!(ev0["type"], "turn.started");
    let up_id = ev0["upstream_id"].as_str().expect("upstream_id");
    assert_eq!(ev0["event_id"], format!("{sid}:{up_id}:started"));
    assert_eq!(ev0["session_id"], sid);
    assert_eq!(ev0["client_req_ids"], json!(["c1"]));
    assert_eq!(ev0["prompt_text"], "test prompt 1");
    assert!(ev0["run_id"].is_string());
    assert!(ev0["at_ms"].as_u64().unwrap_or(0) > 0);

    let (auth1, ev1) = &events[1];
    assert_eq!(auth1.as_deref(), Some("Bearer secret-token-123"));
    assert_eq!(ev1["v"], 1);
    assert_eq!(ev1["type"], "turn.ended");
    assert_eq!(ev1["event_id"], format!("{sid}:{up_id}:ended"));
    assert_eq!(ev1["session_id"], sid);
    assert_eq!(ev1["upstream_id"], up_id);
    assert_eq!(ev1["client_req_ids"], json!(["c1"]));
    assert_eq!(ev1["prompt_text"], "test prompt 1");
    assert_eq!(ev1["stop_reason"], "end_turn");
    assert_eq!(ev1["final_text"], receipt_text);
    assert_eq!(ev1["final_text_truncated"], false);
    assert!(ev1.get("honk_reason").is_none());
    assert!(ev1.get("error").is_none());
    assert!(ev1["at_ms"].as_u64().unwrap_or(0) >= ev0["at_ms"].as_u64().unwrap_or(0));
}

#[tokio::test(flavor = "multi_thread")]
async fn two_viewers_one_prompt_reports_once() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);

    let hook = HookStub::start().await;

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &[
            "--turn-hook-url",
            &hook.url(),
            "--turn-hook-retry-secs",
            "5",
        ],
    )
    .await;

    let mut v1 = Viewer::connect(&h).await;
    let sid = new_session(&mut v1, ".").await;

    let mut v2 = Viewer::connect(&h).await;
    v2.call(
        "session/load",
        json!({"sessionId": &sid, "cwd": ".", "mcpServers": []}),
    )
    .await;

    fake.script_prompt(vec!["p2".into()]);
    let r = v1
        .call(
            "session/prompt",
            prompt_params(&sid, "test multi viewer", Some("c2")),
        )
        .await;
    assert_eq!(r["result"]["stopReason"], "end_turn");

    let events = hook.wait_for_events(2, Duration::from_secs(5)).await;
    assert_eq!(events.len(), 2, "expected 2 events: {events:?}");
    assert_eq!(events[0].1["type"], "turn.started");
    assert_eq!(events[1].1["type"], "turn.ended");

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        hook.received().await.len(),
        2,
        "two viewers must not cause duplicate hook events"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_announced_turn_reports_stop_reason_cancelled() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);

    let hook = HookStub::start().await;

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &[
            "--turn-hook-url",
            &hook.url(),
            "--turn-hook-retry-secs",
            "5",
        ],
    )
    .await;

    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;

    fake.script_prompt(vec!["chunk".to_string(); 50]);

    let p_id = v
        .request(
            "session/prompt",
            prompt_params(&sid, "test cancel turn", Some("c3")),
        )
        .await;

    v.wait_for(|f| {
        f.pointer("/params/update/_meta/goose/activeRunId")
            .and_then(Value::as_str)
            .is_some()
    })
    .await;

    v.call("session/cancel", json!({ "sessionId": &sid })).await;

    let resp = v.response(&p_id).await;
    assert_eq!(resp["result"]["stopReason"], "cancelled");

    let events = hook.wait_for_events(2, Duration::from_secs(5)).await;
    assert_eq!(events.len(), 2, "expected 2 events: {events:?}");
    assert_eq!(events[0].1["type"], "turn.started");
    assert_eq!(events[1].1["type"], "turn.ended");
    assert_eq!(events[1].1["stop_reason"], "cancelled");
}

#[tokio::test(flavor = "multi_thread")]
async fn goose_restart_mid_turn_reports_upstream_restart() {
    let mut fake = FakeGoose::start().await;
    fake.advertise_patched(true);

    let hook = HookStub::start().await;

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &[
            "--turn-hook-url",
            &hook.url(),
            "--turn-hook-retry-secs",
            "5",
        ],
    )
    .await;

    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;

    fake.script_prompt(vec!["chunk".to_string(); 50]);

    let p_id = v
        .request(
            "session/prompt",
            prompt_params(&sid, "test restart turn", Some("c4")),
        )
        .await;

    v.wait_for(|f| {
        f.pointer("/params/update/_meta/goose/activeRunId")
            .and_then(Value::as_str)
            .is_some()
    })
    .await;

    fake.restart().await;

    let resp = v.response_timeout(&p_id, Duration::from_secs(10)).await;
    assert_eq!(resp["result"]["stopReason"], "cancelled");
    assert_eq!(
        resp["result"]["_meta"]["honk"]["reason"],
        "upstream_restart"
    );

    let events = hook.wait_for_events(2, Duration::from_secs(5)).await;
    assert_eq!(events.len(), 2, "expected 2 events: {events:?}");
    assert_eq!(events[0].1["type"], "turn.started");
    assert_eq!(events[1].1["type"], "turn.ended");
    assert_eq!(events[1].1["stop_reason"], "cancelled");
    assert_eq!(events[1].1["honk_reason"], "upstream_restart");
}

#[tokio::test(flavor = "multi_thread")]
async fn goose_restart_unannounced_prompt_emits_started_then_ended() {
    let mut fake = FakeGoose::start().await;
    fake.advertise_patched(true);

    let hook = HookStub::start().await;

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &[
            "--turn-hook-url",
            &hook.url(),
            "--turn-hook-retry-secs",
            "5",
        ],
    )
    .await;

    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;

    // Drop run announcement so prompt is never announced while in-flight
    fake.set_drop_prompt_announcement(true);

    let p_id = v
        .request(
            "session/prompt",
            prompt_params(&sid, "test unannounced restart", Some("c-unannounced")),
        )
        .await;

    // Give honkd time to send prompt upstream to fake goose
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Restart goose while prompt is unannounced
    fake.restart().await;

    let resp = v.response_timeout(&p_id, Duration::from_secs(10)).await;
    assert_eq!(resp["result"]["stopReason"], "cancelled");
    assert_eq!(
        resp["result"]["_meta"]["honk"]["reason"],
        "upstream_restart"
    );

    let events = hook.wait_for_events(2, Duration::from_secs(5)).await;
    assert_eq!(events.len(), 2, "expected started then ended: {events:?}");
    assert_eq!(events[0].1["type"], "turn.started");
    assert_eq!(events[1].1["type"], "turn.ended");
    assert_eq!(events[1].1["honk_reason"], "upstream_restart");
    assert_eq!(events[0].1["upstream_id"], events[1].1["upstream_id"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn hook_receiver_down_prompts_answered_normally_and_promptly() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = listener.local_addr().unwrap();
    drop(listener);

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &[
            "--turn-hook-url",
            &format!("http://{dead_addr}/hook"),
            "--turn-hook-retry-secs",
            "1",
        ],
    )
    .await;

    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;

    fake.script_prompt(vec!["chunk".into()]);

    let start = Instant::now();
    let r = v
        .call(
            "session/prompt",
            prompt_params(&sid, "test dead hook", Some("c5")),
        )
        .await;
    let elapsed = start.elapsed();

    assert_eq!(r["result"]["stopReason"], "end_turn");
    assert!(
        elapsed < Duration::from_secs(3),
        "prompt must not be blocked by unreachable turn hook (took {elapsed:?})"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn no_turn_hook_url_sees_nothing() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);

    let hook = HookStub::start().await;

    let h = Honkd::spawn(&fake.url(), fake.secret_file(), &[]).await;

    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;

    fake.script_prompt(vec!["chunk".into()]);

    let r = v
        .call(
            "session/prompt",
            prompt_params(&sid, "test no hook flag", Some("c6")),
        )
        .await;
    assert_eq!(r["result"]["stopReason"], "end_turn");

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        hook.received().await.is_empty(),
        "receiver must see no events when --turn-hook-url is absent"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn stub_goose_normal_prompt_reports_to_hook() {
    let Some(g) = honk_testgoose::StubGoose::start_or_skip().await else {
        return;
    };
    g.model().push([honk_testgoose::Turn::Text(vec![
        "stub reply part 1".into(),
        "stub reply part 2".into(),
    ])]);

    let hook = HookStub::start().await;
    let h = Honkd::spawn(
        &g.url(),
        g.secret_file(),
        &[
            "--turn-hook-url",
            &hook.url(),
            "--turn-hook-retry-secs",
            "5",
        ],
    )
    .await;

    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, g.cwd().to_str().unwrap()).await;

    let r = v
        .call(
            "session/prompt",
            prompt_params(&sid, "hello stub goose", Some("c-stub")),
        )
        .await;
    assert_eq!(r["result"]["stopReason"], "end_turn");

    let events = hook.wait_for_events(2, Duration::from_secs(5)).await;
    assert_eq!(
        events.len(),
        2,
        "expected 2 events from StubGoose: {events:?}"
    );
    assert_eq!(events[0].1["type"], "turn.started");
    assert_eq!(events[0].1["client_req_ids"], json!(["c-stub"]));
    assert_eq!(events[1].1["type"], "turn.ended");
    assert_eq!(events[1].1["stop_reason"], "end_turn");
    assert_eq!(
        events[1].1["final_text"],
        r["result"]["_meta"]["honk"]["text"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn turn_hook_reports_usage_in_turn_ended() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);

    let hook = HookStub::start().await;

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &[
            "--turn-hook-url",
            &hook.url(),
            "--turn-hook-retry-secs",
            "5",
        ],
    )
    .await;

    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;

    // Phase 1: Turn with no usage_update anywhere
    fake.script_prompt(vec!["p0".into()]);
    fake.set_export_data(
        &sid,
        json!({
            "sessionId": &sid,
            "conversation": [
                {
                    "role": "user",
                    "metadata": { "userVisible": true },
                    "content": [{ "type": "text", "text": "prompt no usage" }]
                },
                {
                    "role": "assistant",
                    "content": [{ "type": "text", "text": "reply no usage" }]
                }
            ]
        }),
    );

    let r0 = v
        .call(
            "session/prompt",
            prompt_params(&sid, "prompt no usage", Some("c0")),
        )
        .await;
    assert_eq!(r0["result"]["stopReason"], "end_turn");

    let events0 = hook.wait_for_events(2, Duration::from_secs(5)).await;
    assert_eq!(events0.len(), 2);
    assert_eq!(events0[0].1["type"], "turn.started");
    assert!(
        events0[0].1.get("usage").is_none(),
        "turn.started must never have usage"
    );
    assert_eq!(events0[1].1["type"], "turn.ended");
    assert!(
        events0[1].1.get("usage").is_none(),
        "turn.ended with no usage_update must omit usage field"
    );

    // Phase 2: Turn with a usage_update emitted during the turn
    let chunk_frame = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": &sid,
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": {
                    "type": "text",
                    "text": "chunk text"
                }
            }
        }
    });
    let usage_frame = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": &sid,
            "update": {
                "sessionUpdate": "usage_update",
                "used": 60000,
                "size": 180000,
                "cost": {
                    "amount": 0.12,
                    "currency": "USD"
                }
            }
        }
    });

    fake.script_frames(vec![chunk_frame, usage_frame]);
    fake.set_export_data(
        &sid,
        json!({
            "sessionId": &sid,
            "conversation": [
                {
                    "role": "user",
                    "metadata": { "userVisible": true },
                    "content": [{ "type": "text", "text": "prompt no usage" }]
                },
                {
                    "role": "assistant",
                    "content": [{ "type": "text", "text": "reply no usage" }]
                },
                {
                    "role": "user",
                    "metadata": { "userVisible": true },
                    "content": [{ "type": "text", "text": "prompt with usage" }]
                },
                {
                    "role": "assistant",
                    "content": [{ "type": "text", "text": "chunk text" }]
                }
            ]
        }),
    );

    let r1 = v
        .call(
            "session/prompt",
            prompt_params(&sid, "prompt with usage", Some("c1")),
        )
        .await;
    assert_eq!(r1["result"]["stopReason"], "end_turn");

    let events1 = hook.wait_for_events(4, Duration::from_secs(5)).await;
    assert_eq!(events1.len(), 4);

    let ev_started = &events1[2].1;
    assert_eq!(ev_started["type"], "turn.started");
    assert!(
        ev_started.get("usage").is_none(),
        "turn.started must never have usage"
    );

    let ev_ended = &events1[3].1;
    assert_eq!(ev_ended["type"], "turn.ended");
    assert_eq!(
        ev_ended["usage"],
        json!({
            "used": 60000,
            "size": 180000,
            "cost": {
                "amount": 0.12,
                "currency": "USD"
            }
        }),
        "turn.ended must carry usage equal to last usage_update emitted"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_with_reason_propagates_and_logs_info() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);

    let hook = HookStub::start().await;

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &[
            "--turn-hook-url",
            &hook.url(),
            "--turn-hook-retry-secs",
            "5",
        ],
    )
    .await;

    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;

    fake.script_prompt(vec!["chunk".to_string(); 50]);

    let p_id = v
        .request(
            "session/prompt",
            prompt_params(&sid, "test cancel with reason", Some("c-reason-1")),
        )
        .await;

    v.wait_for(|f| {
        f.pointer("/params/update/_meta/goose/activeRunId")
            .and_then(Value::as_str)
            .is_some()
    })
    .await;

    v.call(
        "session/cancel",
        json!({
            "sessionId": &sid,
            "_meta": { "honk": { "reason": "stall-watch timeout" } }
        }),
    )
    .await;

    let resp = v.response(&p_id).await;
    assert_eq!(resp["result"]["stopReason"], "cancelled");
    assert_eq!(
        resp["result"]["_meta"]["honk"]["cancel_reason"],
        "stall-watch timeout"
    );

    let events = hook.wait_for_events(2, Duration::from_secs(5)).await;
    assert_eq!(events.len(), 2, "expected 2 events: {events:?}");
    assert_eq!(events[1].1["type"], "turn.ended");
    assert_eq!(events[1].1["stop_reason"], "cancelled");
    assert_eq!(events[1].1["cancel_reason"], "stall-watch timeout");
    assert!(events[1].1.get("honk_reason").is_none());

    let stderr = h.stderr_text();
    assert!(
        stderr.contains("session/cancel received")
            && stderr.contains(&sid)
            && stderr.contains("stall-watch timeout"),
        "expected INFO log for session/cancel in honkd stderr, got:\n{stderr}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_without_reason_omits_cancel_reason_and_logs_info() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);

    let hook = HookStub::start().await;

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &[
            "--turn-hook-url",
            &hook.url(),
            "--turn-hook-retry-secs",
            "5",
        ],
    )
    .await;

    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;

    fake.script_prompt(vec!["chunk".to_string(); 50]);

    let p_id = v
        .request(
            "session/prompt",
            prompt_params(&sid, "test cancel no reason", Some("c-noreason-1")),
        )
        .await;

    v.wait_for(|f| {
        f.pointer("/params/update/_meta/goose/activeRunId")
            .and_then(Value::as_str)
            .is_some()
    })
    .await;

    v.call("session/cancel", json!({ "sessionId": &sid })).await;

    let resp = v.response(&p_id).await;
    assert_eq!(resp["result"]["stopReason"], "cancelled");
    assert!(resp.pointer("/result/_meta/honk/cancel_reason").is_none());

    let events = hook.wait_for_events(2, Duration::from_secs(5)).await;
    assert_eq!(events.len(), 2, "expected 2 events: {events:?}");
    assert_eq!(events[1].1["type"], "turn.ended");
    assert_eq!(events[1].1["stop_reason"], "cancelled");
    assert!(events[1].1.get("cancel_reason").is_none());

    let stderr = h.stderr_text();
    assert!(
        stderr.contains("session/cancel received")
            && stderr.contains(&sid)
            && stderr.contains("\"reason\":\"unknown\""),
        "expected INFO log for session/cancel with reason=unknown in honkd stderr, got:\n{stderr}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn turn_text_uses_streamed_chunks_without_export_even_when_export_fails() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);

    let hook = HookStub::start().await;
    let token_dir = tempfile::tempdir().expect("token dir");
    let token_path = token_dir.path().join("hook_token");
    std::fs::write(&token_path, "secret-token-turn-text\n").expect("write token");

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &[
            "--turn-hook-url",
            &hook.url(),
            "--turn-hook-token-file",
            token_path.to_str().unwrap(),
            "--turn-hook-retry-secs",
            "5",
        ],
    )
    .await;

    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;

    // Make export fail (simulating timeout on a huge session) and record call count.
    fake.set_export_error(Some("timed out waiting for response".into()));
    let exports_before = fake.export_calls();

    // Turn 1: multi-step assistant reply (two messageIds, second separated by blank line).
    let step1_a = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": &sid,
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "messageId": "m-step-1",
                "content": { "type": "text", "text": "Checking " }
            }
        }
    });
    let step1_b = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": &sid,
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "messageId": "m-step-1",
                "content": { "type": "text", "text": "status." }
            }
        }
    });
    let step2 = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": &sid,
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "messageId": "m-step-2",
                "content": { "type": "text", "text": "All good." }
            }
        }
    });
    fake.script_frames(vec![step1_a, step1_b, step2]);

    let r1 = v
        .call(
            "session/prompt",
            prompt_params(&sid, "status?", Some("c-stream-1")),
        )
        .await;
    assert_eq!(r1["result"]["stopReason"], "end_turn");
    assert_eq!(
        r1["result"]["_meta"]["honk"]["text"],
        "Checking status.\n\nAll good."
    );

    let events1 = hook.wait_for_events(2, Duration::from_secs(5)).await;
    assert_eq!(events1[1].1["type"], "turn.ended");
    assert_eq!(events1[1].1["final_text"], "Checking status.\n\nAll good.");
    assert_eq!(
        fake.export_calls(),
        exports_before,
        "clean live turn must not call session/export"
    );

    // Turn 2: genuinely empty reply (tool call only, 0 agent_message_chunks) -> explicit "" (not omitted).
    let tool_only = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": &sid,
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "tc-1",
                "title": "noop"
            }
        }
    });
    fake.script_frames(vec![tool_only]);
    let r2 = v
        .call(
            "session/prompt",
            prompt_params(&sid, "silent?", Some("c-stream-2")),
        )
        .await;
    assert_eq!(r2["result"]["stopReason"], "end_turn");
    assert_eq!(r2["result"]["_meta"]["honk"]["text"], "");

    let events2 = hook.wait_for_events(4, Duration::from_secs(5)).await;
    assert_eq!(events2[3].1["type"], "turn.ended");
    assert_eq!(events2[3].1["final_text"], "");
    assert_eq!(
        fake.export_calls(),
        exports_before,
        "clean empty live turn must not call session/export"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn mid_turn_gap_with_export_failure_omits_final_text_distinct_from_empty() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);

    let hook = HookStub::start().await;
    let token_dir = tempfile::tempdir().expect("token dir");
    let token_path = token_dir.path().join("hook_token");
    std::fs::write(&token_path, "secret-token-gap-fail\n").expect("write token");

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &[
            "--turn-hook-url",
            &hook.url(),
            "--turn-hook-token-file",
            token_path.to_str().unwrap(),
            "--turn-hook-retry-secs",
            "5",
        ],
    )
    .await;

    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;

    // Force a mid-turn gap so live_turn_text is invalidated, AND make export fail.
    fake.gap_on_next_resume(&sid);
    fake.set_export_error(Some("export timed out".into()));
    fake.script_prompt((0..40).map(|i| format!("c{i}")).collect());

    let p_id = v
        .request(
            "session/prompt",
            prompt_params(&sid, "gap prompt", Some("c-gap-1")),
        )
        .await;
    v.wait_for(|f| {
        f.pointer("/params/update/_meta/goose/activeRunId")
            .and_then(Value::as_str)
            .is_some()
    })
    .await;
    fake.kick_stream(&sid);
    v.wait_for(|f| f.get("method").and_then(Value::as_str) == Some("_honk/gap"))
        .await;

    let resp = v.response(&p_id).await;
    assert_eq!(resp["result"]["stopReason"], "end_turn");
    // Missing turn_text must be omitted (not "") so callers distinguish unavailable from empty.
    assert!(
        resp.pointer("/result/_meta/honk/text").is_none(),
        "unavailable turn_text must omit _meta.honk.text: {resp}"
    );

    let events = hook.wait_for_events(2, Duration::from_secs(5)).await;
    assert_eq!(events[1].1["type"], "turn.ended");
    assert!(
        events[1].1.get("final_text").is_none(),
        "unavailable turn_text must omit final_text (distinct from empty string): {:?}",
        events[1].1
    );
}
