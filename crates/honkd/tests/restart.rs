mod common;

use common::{Honkd, Viewer, new_session, prompt_params};
use honk_testgoose::{FakeGoose, StubGoose, TcpProxy, Turn};
use serde_json::{Value, json};
use std::time::{Duration, Instant};

#[tokio::test(flavor = "multi_thread")]
async fn kill9_honkd_mid_turn_resumes_with_delta_and_no_duplicate_text() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    g.model().push([Turn::Gate(
        "g".into(),
        Box::new(Turn::Text(vec![
            "one ".into(),
            "two ".into(),
            "three".into(),
        ])),
    )]);
    let mut h = Honkd::spawn(&g.url(), g.secret_file(), &[]).await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, g.cwd().to_str().unwrap()).await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;
    v.request("session/prompt", prompt_params(&sid, "go", Some("r1")))
        .await;
    v.wait_for(|f| {
        f.pointer("/params/update/sessionUpdate")
            .and_then(Value::as_str)
            == Some("session_info_update")
    })
    .await;
    let cur = v.blocks.cursor.clone().unwrap();
    h.kill9();
    g.model().open("g");
    // The turn finishes while honkd is down. Wait for goose to have the whole
    // turn before restarting honkd: otherwise the reload can land mid-stream
    // (the mid-run path, covered by ring_gap_mid_run_appends_then_rebuilds_once_at_turn_end).
    let start = Instant::now();
    while g.turn_text(&sid).await != "one two three" {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "goose never finished the turn"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    h.restart().await;
    let mut w = Viewer::connect(&h).await;
    w.blocks = v.blocks.clone(); // same client state, resuming
    w.blocks.resets = 0;
    w.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": [], "_meta": {"honk": {"after": cur}}}),
    )
    .await;
    // After a restart the session actor serves attaches from its log while it
    // is still Reattaching (M1 plan: "attaches are served from the log"), so
    // the load reply can predate the catch-up; the missed frames then follow
    // live: still a delta, still exactly once. (Even once Live, nothing marks
    // the end of goose's resume replay, so the reply is never guaranteed to
    // contain it.)
    let start = Instant::now();
    while w.blocks.agent_text() != "one two three" {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "resumed viewer never got the turn's text (has {:?})",
            w.blocks.agent_text()
        );
        let _ = tokio::time::timeout(Duration::from_millis(200), w.recv_frame()).await;
    }
    assert_eq!(w.blocks.resets, 0, "patched resume keeps the epoch → delta");
    let r = w
        .call("session/prompt", prompt_params(&sid, "go", Some("r1")))
        .await; // retry
    assert_eq!(r["result"]["stopReason"], "end_turn");
    assert_eq!(r["result"]["_meta"]["honk"]["text"], "one two three");
    // Weak until honk-9qf.8 is fixed: the turn currently ends in a _honk/reset
    // and rebuild, which would erase any duplicated live text before this
    // check. The fix should add `assert_eq!(w.blocks.resets, 0)` here.
    assert_eq!(
        w.blocks.agent_text(),
        "one two three",
        "the retry does not duplicate the turn's text"
    );
    assert_eq!(
        g.model().turn_requests().len(),
        1,
        "the prompt reached the model once"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn ring_gap_mid_run_appends_then_rebuilds_once_at_turn_end() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);
    fake.set_keepalive_interval(Duration::from_secs(60));

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &["--stream-dead-secs", "2"],
    )
    .await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;
    assert_eq!(v.blocks.resets, 1, "initial load has 1 reset");

    fake.set_export_data(
        &sid,
        json!({
            "sessionId": sid,
            "conversation": [{
                "id": "msg_1",
                "role": "user",
                "created": 1,
                "content": [{"type": "text", "text": "go"}]
            }, {
                "id": "msg_2",
                "role": "assistant",
                "created": 2,
                "content": [{"type": "text", "text": "turn output text"}]
            }]
        }),
    );

    // Tell fake to return Gap on next resume
    fake.gap_on_next_resume(&sid);

    fake.script_prompt((0..50).map(|i| format!("chunk{i}")).collect());
    let p_id = v
        .request("session/prompt", prompt_params(&sid, "go", None))
        .await;

    // Wait until run is active
    v.wait_for(|f| {
        f.pointer("/params/update/sessionUpdate")
            .and_then(Value::as_str)
            == Some("session_info_update")
            && f.pointer("/params/update/_meta/goose/activeRunId")
                .and_then(Value::as_str)
                .is_some()
    })
    .await;

    // Kick the stream mid-run -> honkd reattaches with takeover, fake returns Gap
    fake.kick_stream(&sid);

    // Honk-aware viewer gets _honk/gap while run is active and NO reset yet
    v.wait_for(|f| f.get("method").and_then(Value::as_str) == Some("_honk/gap"))
        .await;
    assert_eq!(v.blocks.resets, 1, "no reset while run is active");

    // Turn finishes, activeRunId: null processed -> triggers rebuild at turn end
    // Viewer receives _honk/replay_done for epoch 2
    v.wait_for(|f| {
        f.get("method").and_then(Value::as_str) == Some("_honk/replay_done")
            && f.pointer("/params/epoch").and_then(Value::as_u64) == Some(2)
    })
    .await;

    assert_eq!(v.blocks.resets, 2, "exactly one reset at turn end");
    assert_eq!(
        v.blocks.cursor.as_ref().map(|c| c.epoch),
        Some(2),
        "epoch is 2 after rebuild"
    );

    let resp = v.response_timeout(&p_id, Duration::from_secs(10)).await;
    assert_eq!(resp["result"]["stopReason"], "end_turn");
    assert_eq!(v.blocks.agent_text(), "turn output text");
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_gap_rebuilds_immediately() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);
    fake.set_keepalive_interval(Duration::from_secs(60));

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &["--stream-dead-secs", "2"],
    )
    .await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;
    assert_eq!(v.blocks.resets, 1, "initial load without cursor gets reset");

    fake.set_export_data(
        &sid,
        json!({
            "sessionId": sid,
            "conversation": [{
                "id": "msg_1",
                "role": "user",
                "created": 1,
                "content": [{"type": "text", "text": "hello"}]
            }, {
                "id": "msg_2",
                "role": "assistant",
                "created": 2,
                "content": [{"type": "text", "text": "world"}]
            }]
        }),
    );

    fake.gap_on_next_resume(&sid);

    v.wait_for(|f| {
        f.get("method").and_then(Value::as_str) == Some("_honk/replay_done")
            && f.pointer("/params/epoch").and_then(Value::as_u64) == Some(2)
    })
    .await;

    assert_eq!(
        v.blocks.resets, 2,
        "idle gap rebuilds immediately with second reset"
    );
    assert_eq!(v.blocks.cursor.as_ref().map(|c| c.epoch), Some(2));
    assert_eq!(v.blocks.agent_text(), "world");
}

#[tokio::test(flavor = "multi_thread")]
async fn half_open_stream_detected_by_byte_watchdog() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);
    fake.set_keepalive_interval(Duration::from_secs(60));
    let proxy = TcpProxy::start(fake.addr()).await.expect("start proxy");
    let proxy_url = format!("http://{}/acp", proxy.addr());

    let h = Honkd::spawn(&proxy_url, fake.secret_file(), &["--stream-dead-secs", "2"]).await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;

    fake.script_prompt(vec!["hello".into()]);
    let pid = v
        .request("session/prompt", prompt_params(&sid, "go", None))
        .await;

    proxy.freeze();

    let resp = v.response_timeout(&pid, Duration::from_secs(10)).await;
    assert_eq!(resp["result"]["stopReason"], "end_turn");
    assert_eq!(v.blocks.agent_text(), "hello");
    let sid_conn_id = {
        let state_content =
            std::fs::read_to_string(h.state_dir.path().join("state.json")).expect("read state");
        let parsed: Value = serde_json::from_str(&state_content).expect("parse state");
        parsed["sessions"][&sid]["conn_id"]
            .as_str()
            .unwrap()
            .to_string()
    };

    assert!(
        !fake.deletes().contains(&sid_conn_id),
        "session connection must never be deleted on half-open reattach: deletes={:?}",
        fake.deletes()
    );

    proxy.release().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn prompt_never_posted_is_reported_not_delivered() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    let mut h = Honkd::spawn_with_env(
        &g.url(),
        g.secret_file(),
        &[],
        &[("HONKD_TEST_CRASH_BEFORE_POST", "1")],
    )
    .await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, g.cwd().to_str().unwrap()).await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;

    v.request(
        "session/prompt",
        prompt_params(&sid, "test_msg", Some("r1")),
    )
    .await;

    h.wait_for_exit(Duration::from_secs(5)).await;

    h.restart_with_env(&[("HONKD_TEST_CRASH_BEFORE_POST", "0")])
        .await;

    let mut w = Viewer::connect(&h).await;
    let r = w
        .call(
            "session/prompt",
            prompt_params(&sid, "test_msg", Some("r1")),
        )
        .await;

    assert_eq!(r["result"]["stopReason"], "cancelled");
    assert_eq!(r["result"]["_meta"]["honk"]["reason"], "not_delivered");
    assert_eq!(
        g.model().turn_requests().len(),
        0,
        "the model saw no request"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn prompt_with_repeated_text_after_completed_turn_reported_not_delivered_on_crash() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    g.model().push([Turn::Text(vec!["first response".into()])]);

    let mut h = Honkd::spawn_with_env(&g.url(), g.secret_file(), &[], &[]).await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, g.cwd().to_str().unwrap()).await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;

    // Turn 1 completes with prompt text "go"
    let r1 = v
        .call("session/prompt", prompt_params(&sid, "go", Some("r1")))
        .await;
    assert_eq!(r1["result"]["stopReason"], "end_turn");

    // Restart honkd with CRASH_BEFORE_POST=1
    h.restart_with_env(&[("HONKD_TEST_CRASH_BEFORE_POST", "1")])
        .await;
    let mut v2 = Viewer::connect(&h).await;

    // Turn 2 sends prompt "go" again with client_req_id "r2". Crashes before post!
    v2.request("session/prompt", prompt_params(&sid, "go", Some("r2")))
        .await;

    h.wait_for_exit(Duration::from_secs(5)).await;

    // Restart without crash hook
    h.restart_with_env(&[("HONKD_TEST_CRASH_BEFORE_POST", "0")])
        .await;

    let mut w = Viewer::connect(&h).await;
    let r2 = w
        .call("session/prompt", prompt_params(&sid, "go", Some("r2")))
        .await;

    assert_eq!(r2["result"]["stopReason"], "cancelled");
    assert_eq!(r2["result"]["_meta"]["honk"]["reason"], "not_delivered");
    assert_eq!(g.model().turn_requests().len(), 1, "model only saw turn 1");
}

#[tokio::test(flavor = "multi_thread")]
async fn turn_completed_on_upstream_during_honkd_restart_recognized_delivered_and_deduped() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    g.model()
        .push([Turn::Text(vec!["response while honkd was dead".into()])]);

    let mut h = Honkd::spawn(&g.url(), g.secret_file(), &[]).await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, g.cwd().to_str().unwrap()).await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;

    // Send prompt with client_req_id "r_mid"
    v.request(
        "session/prompt",
        prompt_params(&sid, "test prompt", Some("r_mid")),
    )
    .await;

    // Wait until model receives the request
    let wait_start = Instant::now();
    while g.model().turn_requests().is_empty() && wait_start.elapsed() < Duration::from_secs(5) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Kill honkd while turn is processing
    h.kill9();

    // Give stub goose enough time to complete the turn in SQLite
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Restart honkd
    h.restart().await;

    // Connect new viewer and send prompt with the same client_req_id "r_mid"
    let mut w = Viewer::connect(&h).await;
    let resp = w
        .call(
            "session/prompt",
            prompt_params(&sid, "test prompt", Some("r_mid")),
        )
        .await;

    assert_eq!(resp["result"]["stopReason"], "end_turn");
    assert_eq!(
        resp["result"]["_meta"]["honk"]["text"],
        "response while honkd was dead"
    );
    assert_eq!(g.model().turn_requests().len(), 1, "model only saw 1 turn");
}

#[tokio::test(flavor = "multi_thread")]
async fn tool_turn_completed_while_honkd_was_down_delivered_and_deduped() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    g.model().push([
        Turn::ToolCall {
            tool: "shell".into(),
            arguments: json!({"command": "echo tool_done"}),
        },
        Turn::Text(vec!["final answer after tool".into()]),
    ]);

    let mut h = Honkd::spawn(&g.url(), g.secret_file(), &[]).await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, g.cwd().to_str().unwrap()).await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;

    // Send prompt with client_req_id "r_tool"
    v.request(
        "session/prompt",
        prompt_params(&sid, "run shell tool", Some("r_tool")),
    )
    .await;

    // Wait until model receives the request
    let wait_start = Instant::now();
    while g.model().turn_requests().is_empty() && wait_start.elapsed() < Duration::from_secs(5) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Kill honkd while tool turn is processing
    h.kill9();

    // Give stub goose enough time to complete the tool execution and final text turn in SQLite
    tokio::time::sleep(Duration::from_millis(800)).await;

    // Restart honkd
    h.restart().await;

    // Connect new viewer and send prompt with the same client_req_id "r_tool"
    let mut w = Viewer::connect(&h).await;
    let resp = w
        .call(
            "session/prompt",
            prompt_params(&sid, "run shell tool", Some("r_tool")),
        )
        .await;

    assert_eq!(resp["result"]["stopReason"], "end_turn");
    assert_eq!(
        resp["result"]["_meta"]["honk"]["text"],
        "final answer after tool"
    );
    // Model saw 2 turn requests: 1 for tool call, 1 for final text — both part of that ONE prompt.
    // Retrying the prompt must NOT dispatch another prompt (model request count stays 2).
    assert_eq!(
        g.model().turn_requests().len(),
        2,
        "model only processed the single prompt's tool turn"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn crash_before_post_with_same_text_after_rebuild_reported_not_delivered() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    g.model().push([Turn::Text(vec!["first response".into()])]);

    let mut h = Honkd::spawn_with_env(&g.url(), g.secret_file(), &[], &[]).await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, g.cwd().to_str().unwrap()).await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;

    // Turn 1 completes with prompt text "repeated"
    let r1 = v
        .call(
            "session/prompt",
            prompt_params(&sid, "repeated", Some("r1")),
        )
        .await;
    assert_eq!(r1["result"]["stopReason"], "end_turn");

    // Detach and kill honkd
    h.kill9();

    // Restart honkd. Now session is activated fresh from export (triggering rebuild / client_prompts initialization)
    h.restart_with_env(&[("HONKD_TEST_CRASH_BEFORE_POST", "1")])
        .await;

    let mut v2 = Viewer::connect(&h).await;
    // Load triggers activation / rebuild from export where client_prompts is set to 1
    v2.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;

    // Turn 2 sends prompt "repeated" again with client_req_id "r2". Crashes before post!
    v2.request(
        "session/prompt",
        prompt_params(&sid, "repeated", Some("r2")),
    )
    .await;

    h.wait_for_exit(Duration::from_secs(5)).await;

    // Restart without crash hook
    h.restart_with_env(&[("HONKD_TEST_CRASH_BEFORE_POST", "0")])
        .await;

    let mut w = Viewer::connect(&h).await;
    let r2 = w
        .call(
            "session/prompt",
            prompt_params(&sid, "repeated", Some("r2")),
        )
        .await;

    assert_eq!(r2["result"]["stopReason"], "cancelled");
    assert_eq!(r2["result"]["_meta"]["honk"]["reason"], "not_delivered");
    assert_eq!(g.model().turn_requests().len(), 1, "model only saw turn 1");
}

#[tokio::test(flavor = "multi_thread")]
async fn delivered_but_reply_lost_synthesizes_end_turn_after_grace_no_hang() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);
    fake.set_keepalive_interval(Duration::from_secs(60));

    let mut h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &["--gap-synthesis-grace-ms", "200"],
    )
    .await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;

    fake.script_prompt((0..10).map(|i| format!("c{i}")).collect());
    v.request(
        "session/prompt",
        prompt_params(&sid, "lost prompt", Some("r_lost")),
    )
    .await;

    // Wait until run is active (activeRunId is non-null)
    v.wait_for(|f| {
        f.pointer("/params/update/_meta/goose/activeRunId")
            .and_then(Value::as_str)
            .is_some()
    })
    .await;

    // Kill honkd mid-turn after post was registered and run was active
    h.kill9();

    // Tell FakeGoose to drop the reply frame on replay and report a Gap so reply is lost
    fake.gap_on_next_resume(&sid);
    fake.set_drop_prompt_reply(true);

    // Set export with Turn 1 completed in SQLite, but FakeGoose will not send reply on new connection
    fake.set_export_data(
        &sid,
        json!({
            "sessionId": sid,
            "conversation": [
                {
                    "id": "msg_1",
                    "role": "user",
                    "created": 1,
                    "metadata": { "userVisible": true },
                    "content": [{"type": "text", "text": "lost prompt"}]
                },
                {
                    "id": "msg_2",
                    "role": "assistant",
                    "created": 2,
                    "metadata": { "userVisible": true },
                    "content": [{"type": "text", "text": "completed in sqlite"}]
                }
            ]
        }),
    );

    // Restart honkd
    h.restart().await;

    let mut w = Viewer::connect(&h).await;
    let resp = w
        .call(
            "session/prompt",
            prompt_params(&sid, "lost prompt", Some("r_lost")),
        )
        .await;

    assert_eq!(resp["result"]["stopReason"], "end_turn");
    assert_eq!(resp["result"]["_meta"]["honk"]["synthesized"], true);
    assert_eq!(
        resp["result"]["_meta"]["honk"]["text"],
        "completed in sqlite"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn steer_during_turn_kill9_restart_correct_delivery_verdict() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);
    fake.set_keepalive_interval(Duration::from_secs(60));

    let mut h = Honkd::spawn(&fake.url(), fake.secret_file(), &[]).await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;

    // Turn 1 completes through honkd
    fake.script_prompt(vec!["first reply".into()]);
    let r1 = v
        .call(
            "session/prompt",
            prompt_params(&sid, "first prompt", Some("r1")),
        )
        .await;
    assert_eq!(r1["result"]["stopReason"], "end_turn");

    // Conversation in export now also has steer instruction injected during Turn 1
    fake.set_export_data(
        &sid,
        json!({
            "sessionId": sid,
            "conversation": [
                {
                    "id": "msg_1",
                    "role": "user",
                    "created": 1,
                    "metadata": { "userVisible": true },
                    "content": [{"type": "text", "text": "first prompt"}]
                },
                {
                    "id": "msg_2",
                    "role": "assistant",
                    "created": 2,
                    "metadata": { "userVisible": true },
                    "content": [{"type": "text", "text": "first reply"}]
                },
                {
                    "id": "msg_3",
                    "role": "user",
                    "created": 3,
                    "metadata": { "userVisible": true, "steer": true },
                    "content": [{"type": "text", "text": "steer instruction"}]
                },
                {
                    "id": "msg_4",
                    "role": "assistant",
                    "created": 4,
                    "metadata": { "userVisible": true },
                    "content": [{"type": "text", "text": "steered completion"}]
                }
            ]
        }),
    );

    // Drain Turn 1's activeRunId: Some and activeRunId: None frames before Turn 2
    v.wait_for(|f| {
        f.pointer("/params/update/_meta/goose/activeRunId")
            .and_then(Value::as_str)
            .is_some()
    })
    .await;
    v.wait_for(|f| {
        f.pointer("/params/update/sessionUpdate")
            .and_then(Value::as_str)
            == Some("session_info_update")
            && f.pointer("/params/update/_meta/goose/activeRunId") == Some(&Value::Null)
    })
    .await;

    // Prompt "second prompt"
    fake.script_prompt((0..10).map(|i| format!("c{i}")).collect());
    v.request(
        "session/prompt",
        prompt_params(&sid, "second prompt", Some("r_second")),
    )
    .await;

    // Wait until Turn 2's run is actually active
    v.wait_for(|f| {
        f.pointer("/params/update/_meta/goose/activeRunId")
            .and_then(Value::as_str)
            .is_some()
    })
    .await;

    // Kill honkd while Turn 2 is running
    h.kill9();

    // Now update export to show Turn 2 also completed while honkd was dead
    fake.set_export_data(
        &sid,
        json!({
            "sessionId": sid,
            "conversation": [
                {
                    "id": "msg_1",
                    "role": "user",
                    "created": 1,
                    "metadata": { "userVisible": true },
                    "content": [{"type": "text", "text": "first prompt"}]
                },
                {
                    "id": "msg_2",
                    "role": "assistant",
                    "created": 2,
                    "metadata": { "userVisible": true },
                    "content": [{"type": "text", "text": "first reply"}]
                },
                {
                    "id": "msg_3",
                    "role": "user",
                    "created": 3,
                    "metadata": { "userVisible": true, "steer": true },
                    "content": [{"type": "text", "text": "steer instruction"}]
                },
                {
                    "id": "msg_4",
                    "role": "assistant",
                    "created": 4,
                    "metadata": { "userVisible": true },
                    "content": [{"type": "text", "text": "steered completion"}]
                },
                {
                    "id": "msg_5",
                    "role": "user",
                    "created": 5,
                    "metadata": { "userVisible": true },
                    "content": [{"type": "text", "text": "second prompt"}]
                },
                {
                    "id": "msg_6",
                    "role": "assistant",
                    "created": 6,
                    "metadata": { "userVisible": true },
                    "content": [{"type": "text", "text": "second reply"}]
                }
            ]
        }),
    );

    // Restart honkd
    h.restart().await;

    let mut w = Viewer::connect(&h).await;
    let resp = w
        .call(
            "session/prompt",
            prompt_params(&sid, "second prompt", Some("r_second")),
        )
        .await;

    assert_eq!(resp["result"]["stopReason"], "end_turn");
    assert_eq!(resp["result"]["_meta"]["honk"]["text"], "second reply");
}

#[tokio::test(flavor = "multi_thread")]
async fn degraded_mode_reattach_rebuilds_from_export() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(false);
    fake.set_keepalive_interval(Duration::from_secs(60));

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &["--allow-unpatched-upstream", "--stream-dead-secs", "2"],
    )
    .await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;
    assert_eq!(v.blocks.resets, 1, "initial load has 1 reset");

    fake.set_export_data(
        &sid,
        json!({
            "sessionId": sid,
            "conversation": [{
                "id": "msg_1",
                "role": "user",
                "created": 1,
                "content": [{"type": "text", "text": "prompt text"}]
            }, {
                "id": "msg_2",
                "role": "assistant",
                "created": 2,
                "content": [{"type": "text", "text": "export text"}]
            }]
        }),
    );

    fake.lose_next(&sid, |_| true);
    fake.kick_stream(&sid);

    v.wait_for(|f| {
        f.get("method").and_then(Value::as_str) == Some("_honk/replay_done")
            && f.pointer("/params/epoch").and_then(Value::as_u64) == Some(2)
    })
    .await;

    assert_eq!(v.blocks.resets, 2);
    assert_eq!(v.blocks.agent_text(), "export text");
}

#[tokio::test(flavor = "multi_thread")]
async fn rebuild_with_log_larger_than_viewer_queue_does_not_evict_and_dedupes_old_epoch() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);
    fake.set_keepalive_interval(Duration::from_secs(60));

    // viewer_queue is only 8!
    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &["--viewer-queue", "8", "--stream-dead-secs", "2"],
    )
    .await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;

    // Set export with 50 messages (> 8 viewer_queue)
    let mut conversation = Vec::new();
    for i in 0..50 {
        conversation.push(json!({
            "id": format!("msg_{i}"),
            "role": if i % 2 == 0 { "user" } else { "assistant" },
            "created": i,
            "content": [{"type": "text", "text": format!("text_{i}")}]
        }));
    }
    fake.set_export_data(
        &sid,
        json!({
            "sessionId": sid,
            "conversation": conversation
        }),
    );

    // Trigger gap resume while idle -> triggers rebuild
    fake.gap_on_next_resume(&sid);

    // Wait for replay_done with epoch 2
    v.wait_for(|f| {
        f.get("method").and_then(Value::as_str) == Some("_honk/replay_done")
            && f.pointer("/params/epoch").and_then(Value::as_u64) == Some(2)
    })
    .await;

    // Viewer MUST NOT be evicted (closed must be None)
    assert!(
        v.closed.is_none(),
        "viewer was evicted with queue overflow: {:?}",
        v.closed
    );
    assert_eq!(v.blocks.resets, 2);
    assert_eq!(v.blocks.cursor.as_ref().map(|c| c.epoch), Some(2));
}

#[tokio::test(flavor = "multi_thread")]
async fn prompt_retry_while_reply_finalizing_parks_and_answers_cached_done() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    g.model().push([Turn::Text(vec!["hello world".into()])]);

    let h = Honkd::spawn(&g.url(), g.secret_file(), &[]).await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, g.cwd().to_str().unwrap()).await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;

    // Send prompt with client_req_id "r1"
    let p1 = v
        .call("session/prompt", prompt_params(&sid, "test", Some("r1")))
        .await;
    assert_eq!(p1["result"]["stopReason"], "end_turn");
    assert_eq!(p1["result"]["_meta"]["honk"]["text"], "hello world");

    // Retry with same client_req_id "r1" -> answered from ledger Done immediately
    let mut w = Viewer::connect(&h).await;
    let p2 = w
        .call("session/prompt", prompt_params(&sid, "test", Some("r1")))
        .await;
    assert_eq!(p2["result"]["stopReason"], "end_turn");
    assert_eq!(p2["result"]["_meta"]["honk"]["text"], "hello world");
    assert_eq!(
        g.model().turn_requests().len(),
        1,
        "only 1 request reached model"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn reply_lost_in_gap_synthesizes_end_turn_after_rebuild() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);
    fake.set_keepalive_interval(Duration::from_secs(60));

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &["--stream-dead-secs", "2"],
    )
    .await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;

    fake.set_export_data(
        &sid,
        json!({
            "sessionId": sid,
            "conversation": [{
                "id": "msg_1",
                "role": "user",
                "created": 1,
                "content": [{"type": "text", "text": "test"}]
            }, {
                "id": "msg_2",
                "role": "assistant",
                "created": 2,
                "content": [{"type": "text", "text": "resp"}]
            }]
        }),
    );

    fake.gap_on_next_resume(&sid);

    fake.script_prompt(vec!["resp".into()]);
    let pid = v
        .request("session/prompt", prompt_params(&sid, "test", None))
        .await;

    fake.kick_stream(&sid);

    let resp = v.response_timeout(&pid, Duration::from_secs(10)).await;
    assert_eq!(resp["result"]["stopReason"], "end_turn");
}

#[tokio::test(flavor = "multi_thread")]
async fn inconsistent_inflight_client_req_id_returns_32000() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);

    let mut h = Honkd::spawn(&fake.url(), fake.secret_file(), &[]).await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;

    // Mutate state.json to add an InFlight ledger entry for this session with no turn inflight
    {
        let state_path = h.state_dir.path().join("state.json");
        let content = std::fs::read_to_string(&state_path).expect("read state");
        let mut parsed: Value = serde_json::from_str(&content).expect("parse state");
        parsed["ledger"]["lost_crid"] = json!({
            "state": "in_flight",
            "session": sid,
            "upstream_id": "hk_lost",
        });
        std::fs::write(&state_path, serde_json::to_string_pretty(&parsed).unwrap())
            .expect("write state");
    }

    h.restart().await;

    let mut w = Viewer::connect(&h).await;
    let resp = w
        .call(
            "session/prompt",
            prompt_params(&sid, "test", Some("lost_crid")),
        )
        .await;

    assert_eq!(resp["error"]["code"], -32000);
    assert!(
        resp["error"]["message"]
            .as_str()
            .unwrap()
            .contains("honkd lost track of this client_req_id; not resending")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn turn_ended_in_gap_synthesizes_end_turn_after_rebuild_without_hang() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);
    fake.set_keepalive_interval(Duration::from_secs(60));

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &["--stream-dead-secs", "2"],
    )
    .await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;

    // The turn committed on goose with assistant text, but the reply and activeRunId:null were in the gap
    fake.set_export_data(
        &sid,
        json!({
            "sessionId": sid,
            "conversation": [{
                "id": "msg_1",
                "role": "user",
                "created": 1,
                "content": [{"type": "text", "text": "gap_prompt"}]
            }, {
                "id": "msg_2",
                "role": "assistant",
                "created": 2,
                "content": [{"type": "text", "text": "assistant_gap_reply"}]
            }]
        }),
    );

    fake.gap_on_next_resume(&sid);
    fake.set_drop_prompt_reply(true);

    let pid = v
        .request("session/prompt", prompt_params(&sid, "gap_prompt", None))
        .await;

    // Wait until run starts so prompt is in flight
    v.wait_for(|f| {
        f.pointer("/params/update/sessionUpdate")
            .and_then(Value::as_str)
            == Some("session_info_update")
            && f.pointer("/params/update/_meta/goose/activeRunId")
                .and_then(Value::as_str)
                .is_some()
    })
    .await;

    // Clear ring to simulate that frames including the prompt reply were evicted from the ring
    fake.clear_ring(&sid);
    fake.kick_stream(&sid);

    // Reattach detects turn finished in gap from export, rebuilds immediately, synthesizes end_turn without hang
    let resp = v.response_timeout(&pid, Duration::from_secs(10)).await;
    assert_eq!(resp["result"]["stopReason"], "end_turn");
    assert_eq!(
        resp.pointer("/result/_meta/honk/synthesized"),
        Some(&json!(true))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_probe_overtakes_reply_real_reply_wins_no_synthesis() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);
    fake.set_keepalive_interval(Duration::from_secs(60));

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &[
            "--stream-dead-secs",
            "2",
            "--gap-synthesis-grace-ms",
            "1000",
        ],
    )
    .await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;

    fake.set_export_data(
        &sid,
        json!({
            "conversation": [{
                "id": "msg_1",
                "role": "user",
                "created": 1,
                "content": [{"type": "text", "text": "overtake_prompt"}]
            }, {
                "id": "msg_2",
                "role": "assistant",
                "created": 2,
                "content": [{"type": "text", "text": "assistant_real_reply"}]
            }]
        }),
    );

    fake.gap_on_next_resume(&sid);
    fake.set_probe_overtakes_reply(true);

    let pid = v
        .request(
            "session/prompt",
            prompt_params(&sid, "overtake_prompt", None),
        )
        .await;

    // Wait until run starts so prompt is in flight
    v.wait_for(|f| {
        f.pointer("/params/update/sessionUpdate")
            .and_then(Value::as_str)
            == Some("session_info_update")
            && f.pointer("/params/update/_meta/goose/activeRunId")
                .and_then(Value::as_str)
                .is_some()
    })
    .await;

    // Kick stream while turn is in flight -> gap on resume -> steer probe issued
    fake.kick_stream(&sid);

    // The idle probe overtakes the reply. Honkd rebuilds from export and waits in grace window.
    // The real reply arrives during the grace window and wins.
    let resp = v.response_timeout(&pid, Duration::from_secs(10)).await;
    assert_eq!(resp["result"]["stopReason"], "end_turn");
    assert_eq!(
        resp.pointer("/result/_meta/honk/synthesized"),
        None,
        "real reply must be used when arriving during grace window (no synthesis)"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn tool_turn_mid_run_gap_never_synthesizes_and_uses_real_reply() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);
    fake.set_keepalive_interval(Duration::from_secs(60));

    let h = Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &["--stream-dead-secs", "2"],
    )
    .await;
    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, ".").await;
    v.call(
        "session/load",
        json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
    )
    .await;
    assert_eq!(v.blocks.resets, 1, "initial load has 1 reset");

    fake.set_export_data(
        &sid,
        json!({
            "sessionId": sid,
            "conversation": [{
                "id": "msg_1",
                "role": "user",
                "created": 1,
                "content": [{"type": "text", "text": "run_tool"}]
            }, {
                "id": "msg_2",
                "role": "assistant",
                "created": 2,
                "content": [{"type": "text", "text": "final_turn_response"}]
            }]
        }),
    );

    fake.script_frames(vec![
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": &sid,
                "update": {
                    "sessionUpdate": "session_info_update",
                    "_meta": {
                        "goose": {
                            "activeRunId": "run_fake_tool"
                        }
                    }
                }
            }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": &sid,
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "tool_1",
                    "title": "shell"
                }
            }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": &sid,
                "update": {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "tool_1",
                    "status": "completed"
                }
            }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": &sid,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {
                        "type": "text",
                        "text": "final_turn_response"
                    }
                }
            }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": &sid,
                "update": {
                    "sessionUpdate": "session_info_update",
                    "_meta": {
                        "goose": {
                            "activeRunId": Value::Null
                        }
                    }
                }
            }
        }),
    ]);

    // Pause scripted emission right after `tool_call` (index 1) so the turn stays
    // in flight until we observe `_honk/gap`, avoiding any wall-clock race under load.
    let gate = fake.set_scripted_frame_gate(1);

    // Gap on resume
    fake.gap_on_next_resume(&sid);

    let pid = v
        .request("session/prompt", prompt_params(&sid, "run_tool", None))
        .await;

    // Wait until tool_call appears
    v.wait_for(|f| {
        f.pointer("/params/update/sessionUpdate")
            .and_then(Value::as_str)
            == Some("tool_call")
    })
    .await;

    // Kick stream while tool turn is in flight
    fake.kick_stream(&sid);

    // Watchdog reattaches via takeover, probe sees actualRunId -> stays Live, NO mid-run reset!
    v.wait_for(|f| f.get("method").and_then(Value::as_str) == Some("_honk/gap"))
        .await;
    assert_eq!(v.blocks.resets, 1, "NO reset while tool turn is running");

    // Release the rest of the turn now that mid-run gap has been observed
    gate.notify_one();

    // Turn completes live: real prompt response arrives, rebuild runs at turn end
    let resp = v.response_timeout(&pid, Duration::from_secs(10)).await;
    assert_eq!(resp["result"]["stopReason"], "end_turn");
    assert_eq!(
        resp.pointer("/result/_meta/honk/synthesized"),
        None,
        "real reply used, must NOT be synthesized"
    );

    // Rebuild at turn end delivered epoch 2
    v.wait_for(|f| {
        f.get("method").and_then(Value::as_str) == Some("_honk/replay_done")
            && f.pointer("/params/epoch").and_then(Value::as_u64) == Some(2)
    })
    .await;
    assert_eq!(v.blocks.resets, 2, "exactly one reset at turn end");
    assert!(v.blocks.agent_text().contains("final_turn_response"));
}

#[tokio::test(flavor = "multi_thread")]
async fn gap_rebuild_carries_usage_update_to_new_epoch() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);

    let h = Honkd::spawn(&fake.url(), fake.secret_file(), &[]).await;
    let mut v = Viewer::connect(&h).await;

    let sid = new_session(&mut v, "/tmp").await;

    // Emit a usage_update on the session stream
    let usage_frame = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": &sid,
            "update": {
                "sessionUpdate": "usage_update",
                "used": 50000,
                "size": 150000,
                "cost": {
                    "amount": 0.08,
                    "currency": "USD"
                }
            }
        }
    });
    fake.emit_frame(&sid, usage_frame);

    // Wait until viewer receives usage_update in epoch 1
    let u1 = v
        .wait_for(|f| {
            f.pointer("/params/update/sessionUpdate")
                .and_then(Value::as_str)
                == Some("usage_update")
        })
        .await;
    assert_eq!(
        u1.pointer("/params/_meta/honk/epoch")
            .and_then(Value::as_u64),
        Some(1)
    );

    // Set export data with usage.total_tokens different from last logged used
    fake.set_export_data(
        &sid,
        json!({
            "sessionId": &sid,
            "conversation": [],
            "usage": {
                "total_tokens": 52000
            }
        }),
    );

    // Induce gap rebuild while idle
    fake.gap_on_next_resume(&sid);
    fake.kick_stream(&sid);

    // Wait until epoch 2 replay_done arrives on v
    v.wait_for(|f| {
        f.get("method").and_then(Value::as_str) == Some("_honk/replay_done")
            && f.pointer("/params/epoch").and_then(Value::as_u64) == Some(2)
    })
    .await;

    // Attach fresh viewer v2
    let mut v2 = Viewer::connect(&h).await;
    let load_id = v2
        .request(
            "session/load",
            json!({
                "sessionId": &sid,
                "cwd": "/tmp",
                "mcpServers": []
            }),
        )
        .await;

    let mut frames_before_done = Vec::new();
    loop {
        let f = tokio::time::timeout(Duration::from_secs(5), v2.recv_frame())
            .await
            .expect("timeout waiting for frame")
            .expect("stream open");
        if f.get("method").and_then(Value::as_str) == Some("_honk/replay_done") {
            break;
        }
        frames_before_done.push(f);
    }

    let load_resp = frames_before_done
        .iter()
        .find(|f| honk_upstream::rpc_id_matches(&load_id, f.get("id").unwrap_or(&Value::Null)))
        .expect("must receive session/load response");
    assert!(load_resp.get("error").is_none());

    let usage_f = frames_before_done
        .iter()
        .find(|f| {
            f.get("method").and_then(Value::as_str) == Some("session/update")
                && f.pointer("/params/update/sessionUpdate")
                    .and_then(Value::as_str)
                    == Some("usage_update")
        })
        .expect("fresh viewer must receive usage_update in epoch 2 replay");

    assert_eq!(
        usage_f
            .pointer("/params/_meta/honk/epoch")
            .and_then(Value::as_u64),
        Some(2),
        "usage_update in new generation must have epoch 2"
    );

    let usage = honk_wire::usage(usage_f.pointer("/params/update").unwrap()).unwrap();
    assert_eq!(
        usage.used, 52000,
        "export usage.total_tokens must override carried used"
    );
    assert_eq!(usage.size, 150000);
    let cost = usage.cost.expect("cost present");
    assert_eq!(cost.amount, 0.08);
    assert_eq!(cost.currency, "USD");
}

/// honk-9qf.38: honkd restarts while goose has also restarted, so every held session's
/// reattach gets a 404 and its actor retires itself at boot. A retired session must load
/// afterwards (lazy re-activation), not fail with "Session actor terminated" because a
/// dead handle was left in the hub.
#[tokio::test(flavor = "multi_thread")]
async fn sessions_retired_at_boot_by_upstream_404_still_load() {
    let mut fake = FakeGoose::start().await;
    fake.advertise_patched(true);
    let mut h = Honkd::spawn(&fake.url(), fake.secret_file(), &[]).await;
    let mut v = Viewer::connect(&h).await;
    let mut sids = Vec::new();
    for _ in 0..6 {
        let sid = new_session(&mut v, ".").await;
        v.call(
            "session/load",
            json!({"sessionId": &sid, "cwd": ".", "mcpServers": []}),
        )
        .await;
        sids.push(sid);
    }
    drop(v);
    h.kill9();
    fake.restart().await; // old connections now answer 404
    // Slow the boot loop so early actors retire before it finishes, as large logs did.
    h.restart_with_env(&[("HONKD_TEST_BOOT_SPAWN_DELAY_MS", "300")])
        .await;
    // Let every actor's reattach fail and retire.
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let mut w = Viewer::connect(&h).await;
    for sid in &sids {
        let r = w
            .call(
                "session/load",
                json!({"sessionId": sid, "cwd": ".", "mcpServers": []}),
            )
            .await;
        assert!(
            r.get("error").is_none(),
            "session {sid} must load after retiring at boot: {r}"
        );
    }
}
