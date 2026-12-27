mod common;

use common::{Honkd, Viewer};
use honk_testgoose::FakeGoose;
use serde_json::{Value, json};
use std::time::Duration;

fn export_msg(id: &str, role: &str, text: &str, created: u64) -> Value {
    json!({
        "id": id,
        "role": role,
        "created": created,
        "content": [
            {
                "type": "text",
                "text": text,
            }
        ],
    })
}

async fn honkd(fake: &FakeGoose) -> Honkd {
    Honkd::spawn(
        &fake.url(),
        fake.secret_file(),
        &["--allow-unpatched-upstream"],
    )
    .await
}

struct LoadReplay {
    reset: Value,
    updates: Vec<Value>,
    load_resp: Value,
    replay_done: Value,
}

async fn load_and_collect(v: &mut Viewer, sid: &str, tail_blocks: Option<usize>) -> LoadReplay {
    let mut params = json!({
        "sessionId": sid,
        "cwd": "/tmp",
        "mcpServers": [],
    });
    if let Some(n) = tail_blocks {
        params["_meta"] = json!({
            "honk": {
                "tail_blocks": n,
            }
        });
    }
    let id = v.request("session/load", params).await;

    let mut reset = None;
    let mut updates = Vec::new();
    let mut load_resp = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);

    loop {
        let frame = tokio::time::timeout_at(deadline, v.recv_frame())
            .await
            .expect("timed out waiting for session/load replay")
            .expect("viewer websocket closed during session/load replay");

        if frame.get("id") == Some(&id) {
            load_resp = Some(frame);
            continue;
        }
        match frame.get("method").and_then(Value::as_str) {
            Some("_honk/reset")
                if frame.pointer("/params/sessionId").and_then(Value::as_str) == Some(sid) =>
            {
                reset = Some(frame);
            }
            Some("session/update")
                if frame.pointer("/params/sessionId").and_then(Value::as_str) == Some(sid) =>
            {
                updates.push(frame);
            }
            Some("_honk/replay_done")
                if frame.pointer("/params/sessionId").and_then(Value::as_str) == Some(sid) =>
            {
                return LoadReplay {
                    reset: reset.expect("expected _honk/reset before _honk/replay_done"),
                    updates,
                    load_resp: load_resp
                        .expect("expected session/load response before replay_done"),
                    replay_done: frame,
                };
            }
            _ => {}
        }
    }
}

fn msg_ids_and_texts(frames: &[Value]) -> Vec<(String, String)> {
    frames
        .iter()
        .map(|f| {
            let u = f.pointer("/params/update").expect("update");
            let id = u["messageId"].as_str().expect("messageId").to_string();
            let text = u
                .pointer("/content/text")
                .and_then(Value::as_str)
                .expect("text")
                .to_string();
            (id, text)
        })
        .collect()
}

fn expected_ids_and_texts(conv: &[Value]) -> Vec<(String, String)> {
    conv.iter()
        .map(|m| {
            let id = m["id"].as_str().unwrap().to_string();
            let text = m["content"][0]["text"].as_str().unwrap().to_string();
            (id, text)
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_tail_replay_and_log_paging_unpatched_goose() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);
    // Unpatched pagedExport: None (default).

    let sid = "ses_tail_unpatched";
    fake.insert_session(sid, "/tmp");

    let mut conv = Vec::new();
    for i in 0..15 {
        conv.push(export_msg(
            &format!("u{i}"),
            "user",
            &format!("user {i}"),
            1_700_000_000 + i * 2,
        ));
        conv.push(export_msg(
            &format!("a{i}"),
            "assistant",
            &format!("assistant {i}"),
            1_700_000_001 + i * 2,
        ));
    }
    fake.set_export_data(sid, json!({ "conversation": conv }));

    let h = honkd(&fake).await;
    let mut viewer_a = Viewer::connect(&h).await;
    let mut viewer_b = Viewer::connect(&h).await;

    // Viewer A requests tail_blocks = 6.
    let replay_a = load_and_collect(&mut viewer_a, sid, Some(6)).await;
    assert!(replay_a.load_resp["result"].is_object());
    assert!(replay_a.reset.is_object());
    assert!(
        replay_a.updates.len() < conv.len(),
        "tail replay should have fewer blocks than full ({} vs {})",
        replay_a.updates.len(),
        conv.len()
    );
    assert_eq!(
        replay_a.updates[0]
            .pointer("/params/update/sessionUpdate")
            .and_then(Value::as_str),
        Some("user_message_chunk"),
        "tail replay must be turn-aligned at a user_message_chunk"
    );

    let history = &replay_a.replay_done["params"]["history"];
    assert_eq!(
        history["hasMore"],
        json!(true),
        "{replay_a:?}",
        replay_a = replay_a.replay_done
    );
    let mut cursor = history["before"]
        .as_str()
        .expect("history.before cursor")
        .to_string();
    assert!(
        cursor.starts_with("log:"),
        "expected log: cursor, got {cursor}"
    );
    assert!(history["loadedBlocks"].as_u64().unwrap() >= 6);

    // Viewer B attaches without tail_blocks and gets the full log.
    let replay_b = load_and_collect(&mut viewer_b, sid, None).await;
    assert_eq!(
        msg_ids_and_texts(&replay_b.updates),
        expected_ids_and_texts(&conv),
        "non-paging viewer must receive full log"
    );
    assert!(
        replay_b.replay_done["params"].get("history").is_none(),
        "non-paging viewer on unpatched goose should not get history field: {}",
        replay_b.replay_done
    );

    // Viewer A pages backward until hasMore == false.
    let mut pages_older_first: Vec<Vec<Value>> = Vec::new();
    loop {
        let res = viewer_a
            .call(
                honk_wire::method::HISTORY_PAGE,
                json!({
                    "sessionId": sid,
                    "before": cursor,
                    "limitBlocks": 6,
                }),
            )
            .await;
        assert!(res.get("error").is_none(), "unexpected error: {res}");
        let r = &res["result"];
        assert_eq!(r["stale"], json!(false));
        let frames = r["frames"].as_array().expect("frames array").clone();
        assert!(!frames.is_empty(), "expected non-empty page");
        assert_eq!(
            frames[0]
                .pointer("/params/update/sessionUpdate")
                .and_then(Value::as_str),
            Some("user_message_chunk"),
            "each page must be turn-aligned at a user_message_chunk"
        );
        pages_older_first.push(frames);
        if r["hasMore"] == json!(true) {
            cursor = r["nextBefore"]
                .as_str()
                .expect("nextBefore when hasMore")
                .to_string();
            assert!(
                cursor.starts_with("log:"),
                "expected log: cursor, got {cursor}"
            );
        } else {
            assert!(r.get("nextBefore").is_none());
            break;
        }
    }

    let mut reconstructed = Vec::new();
    for page in pages_older_first.into_iter().rev() {
        reconstructed.extend(page);
    }
    reconstructed.extend(replay_a.updates);

    assert_eq!(
        msg_ids_and_texts(&reconstructed),
        expected_ids_and_texts(&conv),
        "reconstructed transcript must match full transcript with no gaps or duplicates"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_paged_export_tail_activation_and_upstream_paging() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);
    fake.set_paged_export_version(Some(1));

    let sid = "ses_paged_upstream";
    fake.insert_session(sid, "/tmp");

    // 310 user/assistant pairs = 620 messages (> INITIAL_EXPORT_MESSAGES = 500).
    let mut conv = Vec::new();
    for i in 0..310 {
        conv.push(export_msg(
            &format!("u{i}"),
            "user",
            &format!("user {i}"),
            1_700_000_000 + i * 2,
        ));
        conv.push(export_msg(
            &format!("a{i}"),
            "assistant",
            &format!("assistant {i}"),
            1_700_000_001 + i * 2,
        ));
    }
    fake.set_export_data(sid, json!({ "conversation": conv }));

    let h = honkd(&fake).await;
    let mut viewer = Viewer::connect(&h).await;

    let replay = load_and_collect(&mut viewer, sid, Some(20)).await;
    assert!(replay.load_resp["result"].is_object());

    let activation_reqs = fake.export_requests();
    assert!(
        !activation_reqs.is_empty(),
        "expected export call on activation"
    );
    assert_eq!(
        activation_reqs[0]["limit"],
        json!(500),
        "activation must request limit: 500, got: {activation_reqs:?}"
    );
    assert!(
        activation_reqs.iter().all(|r| r.get("limit").is_some()),
        "no unpaged full export should ever be requested: {activation_reqs:?}"
    );

    let history = &replay.replay_done["params"]["history"];
    assert_eq!(history["hasMore"], json!(true), "{}", replay.replay_done);
    let mut cursor = history["before"]
        .as_str()
        .expect("history.before")
        .to_string();
    assert!(
        cursor.starts_with("log:"),
        "expected initial cursor to start with log:, got {cursor}"
    );

    let mut saw_log = true;
    let mut saw_upstream = false;
    let mut pages_older_first: Vec<Vec<Value>> = Vec::new();

    loop {
        let res = viewer
            .call(
                honk_wire::method::HISTORY_PAGE,
                json!({
                    "sessionId": sid,
                    "before": cursor,
                    "limitBlocks": 200,
                }),
            )
            .await;
        assert!(res.get("error").is_none(), "unexpected error: {res}");
        let r = &res["result"];
        assert_eq!(r["stale"], json!(false));
        let frames = r["frames"].as_array().expect("frames").clone();
        assert!(!frames.is_empty(), "expected non-empty page for {cursor}");
        pages_older_first.push(frames);

        if r["hasMore"] == json!(true) {
            cursor = r["nextBefore"].as_str().expect("nextBefore").to_string();
            if cursor.starts_with("log:") {
                saw_log = true;
                assert!(
                    !saw_upstream,
                    "cursor must not go back from upstream: to log: ({cursor})"
                );
            } else if cursor.starts_with("upstream:") {
                saw_upstream = true;
            } else {
                panic!("unexpected cursor format: {cursor}");
            }
        } else {
            break;
        }
    }

    assert!(saw_log, "must have walked log: cursor");
    assert!(saw_upstream, "must have transitioned to upstream: cursor");

    let mut reconstructed = Vec::new();
    for page in pages_older_first.into_iter().rev() {
        reconstructed.extend(page);
    }
    reconstructed.extend(replay.updates);

    assert_eq!(
        msg_ids_and_texts(&reconstructed),
        expected_ids_and_texts(&conv),
        "full history reconstructed across log + upstream pages must match exactly"
    );

    let all_reqs = fake.export_requests();
    assert!(
        all_reqs.iter().all(|r| r.get("limit").is_some()),
        "all export calls must remain paged: {all_reqs:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_history_page_stale_epoch() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);

    let sid = "ses_stale_cursor";
    fake.insert_session(sid, "/tmp");
    fake.set_export_data(
        sid,
        json!({
            "conversation": [
                export_msg("u0", "user", "hello", 1_700_000_000),
                export_msg("a0", "assistant", "hi", 1_700_000_001),
            ]
        }),
    );

    let h = honkd(&fake).await;
    let mut viewer = Viewer::connect(&h).await;
    let _ = load_and_collect(&mut viewer, sid, Some(10)).await;

    for stale_cursor in ["log:999999:1", "upstream:999999:10"] {
        let res = viewer
            .call(
                honk_wire::method::HISTORY_PAGE,
                json!({
                    "sessionId": sid,
                    "before": stale_cursor,
                }),
            )
            .await;
        assert!(res.get("error").is_none(), "unexpected error: {res}");
        assert_eq!(res["result"]["stale"], json!(true), "{res}");
        assert_eq!(res["result"]["hasMore"], json!(false), "{res}");
        assert_eq!(res["result"]["frames"], json!([]), "{res}");
    }

    for invalid_cursor in [
        "bogus",
        "log:abc:1",
        "log:1:xyz",
        "upstream:1:",
        "other:1:2",
    ] {
        let res = viewer
            .call(
                honk_wire::method::HISTORY_PAGE,
                json!({
                    "sessionId": sid,
                    "before": invalid_cursor,
                }),
            )
            .await;
        assert_eq!(
            res["error"]["code"],
            json!(-32602),
            "expected -32602 for invalid cursor {invalid_cursor:?}: {res}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_quote_reads_full_history_across_paged_export() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);
    fake.set_paged_export_version(Some(1));

    let sid = "ses_quote_paged";
    fake.insert_session(sid, "/tmp");

    // Index 0 is the ONLY human prompt. Followed by 300 non-human wake+reply pairs (600 messages)
    // and one initial assistant reply (602 messages total), so the 500-message tail in SessionLog
    // has NO human prompt.
    let mut conv = vec![
        export_msg("u_human", "user", "status report please", 1_700_000_000),
        export_msg("a_first", "assistant", "FIRST_REPLY_MARKER", 1_700_000_001),
    ];
    for i in 0..300 {
        conv.push(export_msg(
            &format!("w{i}"),
            "user",
            "[sw wake run=r reason=mail] Woken",
            1_700_000_010 + i * 2,
        ));
        conv.push(export_msg(
            &format!("a{i}"),
            "assistant",
            &format!("wake reply {i}"),
            1_700_000_011 + i * 2,
        ));
    }
    fake.set_export_data(sid, json!({ "conversation": conv }));

    let h = honkd(&fake).await;
    let mut viewer = Viewer::connect(&h).await;
    let _ = load_and_collect(&mut viewer, sid, Some(10)).await;

    let reqs_before_quote = fake.export_requests().len();
    let res = viewer
        .call(
            honk_wire::quote::METHOD,
            json!({
                "sessionId": sid,
                "pick": { "kind": "since" },
                "full": true,
            }),
        )
        .await;
    assert!(res.get("error").is_none(), "unexpected error: {res}");
    let r = &res["result"];
    assert_eq!(r["empty"], Value::Null, "{res}");

    let replies = r["replies"].as_array().expect("replies array");
    assert_eq!(
        replies.len(),
        301,
        "expected all 301 replies since the human prompt at index 0, got {}",
        replies.len()
    );
    let first_passage = serde_json::to_string(&replies[0]["passages"]).unwrap();
    assert!(
        first_passage.contains("FIRST_REPLY_MARKER"),
        "expected first quoted reply to be the reply to the human prompt at index 0: {first_passage}"
    );
    let last_passage = serde_json::to_string(&replies[300]["passages"]).unwrap();
    assert!(
        last_passage.contains("wake reply 299"),
        "expected last quoted reply to be wake reply 299: {last_passage}"
    );

    let reqs_after_quote = fake.export_requests();
    assert!(
        reqs_after_quote.len() > reqs_before_quote,
        "quote must have paged older history from goose"
    );
    assert!(
        reqs_after_quote[reqs_before_quote..]
            .iter()
            .any(|req| req.get("before").is_some()),
        "expected at least one paged export request with `before`: {reqs_after_quote:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_quote_time_pick_pages_cold_loaded_session_over_500_messages() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);
    fake.set_paged_export_version(Some(1));

    let sid = "ses_quote_time_paged";
    fake.insert_session(sid, "/tmp");

    // Build 320 user+assistant turns (640 messages > 500-message cold-load tail), all within the
    // last ~10 hours so `MM-DD HH:MM` resolves in the current year regardless of when the test runs.
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // Anchor at the start of a minute ~10 hours ago, spacing turns 60s apart so each turn has a
    // distinct local minute.
    let start_secs = ((now - 10 * 3600) / 60) * 60;
    let mut conv = Vec::new();
    for i in 0..320u64 {
        let ts = start_secs + i * 60;
        let prompt = if i == 280 {
            // Human answered well after our target time (i = 20): Pick::Time must still quote
            // everything from turn 20 onward, including turns before and after turn 280.
            "human reply after cutoff".to_string()
        } else {
            format!("[sw wake run=r reason=t{i}] Woken {i}")
        };
        conv.push(export_msg(&format!("u{i}"), "user", &prompt, ts));
        conv.push(export_msg(
            &format!("a{i}"),
            "assistant",
            &format!("reply {i}"),
            ts + 10,
        ));
    }
    fake.set_export_data(sid, json!({ "conversation": conv }));

    let h = honkd(&fake).await;
    let mut viewer = Viewer::connect(&h).await;
    // Cold load: SessionLog on disk holds only the last ~500 messages (turns ~70..320).
    let _ = load_and_collect(&mut viewer, sid, Some(10)).await;

    // Target turn 20 (well before the 500-message tail!).
    let target_ts = (start_secs + 20 * 60 + 10) as i64;
    let target_header = honkd::quote::pick::local_time(target_ts).unwrap();

    let reqs_before = fake.export_requests().len();
    let res = viewer
        .call(
            honk_wire::quote::METHOD,
            json!({
                "sessionId": sid,
                "pick": { "kind": "time", "from": target_header },
                "full": true,
            }),
        )
        .await;
    assert!(res.get("error").is_none(), "unexpected error: {res}");
    let r = &res["result"];
    assert_eq!(r["empty"], Value::Null, "{res}");

    let replies = r["replies"].as_array().expect("replies array");
    assert_eq!(
        replies.len(),
        300,
        "expected turns 20..320 (300 replies), got {}",
        replies.len()
    );
    assert_eq!(replies[0]["passages"], json!([["reply 20"]]));
    assert!(
        replies[0]["header"]
            .as_str()
            .unwrap()
            .ends_with(" (wake: t20)"),
        "first reply must keep its user trigger after paging: {}",
        replies[0]["header"]
    );
    assert_eq!(replies[299]["passages"], json!([["reply 319"]]));
    assert_eq!(r["lastReplyId"], "a319");
    assert!(r.get("skippedSinceLastPrompt").is_none());

    let reqs_after = fake.export_requests();
    assert!(
        reqs_after[reqs_before..]
            .iter()
            .any(|req| req.get("before").is_some()),
        "Pick::Time must have paged older history from goose: {reqs_after:?}"
    );
}
