//! `_honk/quote` (honk-9qf.31.7): `/quote`'s pick and trim in honkd, read from the session's
//! log on disk, for honk chat and pigeon alike.

use common::{Honkd, Viewer};
use honk_testgoose::FakeGoose;
use serde_json::{Value, json};
use std::path::Path;
use std::time::Duration;

mod common;

fn sent(fake: &FakeGoose, method: &str) -> Vec<Value> {
    fake.inbound()
        .into_iter()
        .filter(|f| f.get("method").and_then(Value::as_str) == Some(method))
        .collect()
}

async fn wait_until(what: &str, f: impl Fn() -> bool) {
    let start = std::time::Instant::now();
    while !f() {
        assert!(start.elapsed() < Duration::from_secs(10), "never: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A honkd session log: your prompt, then three long wake replies (well over the size
/// `/quote` trims at), and a tool call and thought that must not be quoted.
fn write_log(state_dir: &Path, sid: &str) {
    let dir = state_dir.join("sessions");
    std::fs::create_dir_all(&dir).unwrap();
    let chunk = |kind: &str, id: &str, text: &str| {
        json!({ "jsonrpc": "2.0", "method": "session/update", "params": { "sessionId": sid,
            "update": { "sessionUpdate": kind, "messageId": id,
                "content": { "type": "text", "text": text },
                "_meta": { "goose": { "created": 1_795_121_237 } } } } })
    };
    let mut frames = vec![chunk("user_message_chunk", "u1", "status?")];
    for i in 0..3 {
        let body = format!(
            "head{i}\n\n{}\nQUESTION{i}?",
            format!("filler line {i} with plenty of words\n").repeat(40)
        );
        frames.push(chunk(
            "user_message_chunk",
            &format!("w{i}"),
            "[sw wake run=r reason=mail] Woken",
        ));
        frames.push(chunk("agent_thought_chunk", &format!("t{i}"), "THOUGHT"));
        frames.push(
            json!({ "method": "session/update", "params": { "sessionId": sid,
            "update": { "sessionUpdate": "tool_call", "toolCallId": format!("c{i}"),
                "title": "TOOL" } } }),
        );
        frames.push(chunk("agent_message_chunk", &format!("a{i}"), &body));
    }
    let mut out = json!({ "epoch": 1, "resume_from": null }).to_string();
    for (i, f) in frames.iter().enumerate() {
        out.push('\n');
        out.push_str(&json!({ "seq": i + 1, "id": null, "frame": f }).to_string());
    }
    out.push('\n');
    std::fs::write(dir.join(format!("{sid}.jsonl")), out).unwrap();
}

async fn honkd(fake: &FakeGoose, extra: &[&str]) -> Honkd {
    let mut args = vec!["--allow-unpatched-upstream"];
    args.extend_from_slice(extra);
    Honkd::spawn(&fake.url(), fake.secret_file(), &args).await
}

#[tokio::test(flavor = "multi_thread")]
async fn full_quote_reads_the_log_without_loading_the_session() {
    let fake = FakeGoose::start().await;
    let h = honkd(&fake, &[]).await;
    write_log(h.state_dir.path(), "20261124_1");
    let mut v = Viewer::connect(&h).await;
    let res = v
        .call(
            "_honk/quote",
            json!({ "sessionId": "20261124_1", "pick": { "kind": "last", "n": 2 }, "full": true }),
        )
        .await;
    let r = &res["result"];
    assert_eq!(r["summary"], Value::Null, "{res}");
    assert_eq!(r["empty"], Value::Null);
    assert_eq!(r["model"], Value::Null);
    assert_eq!(
        r["notices"],
        json!(["quoted the last 2 replies, untrimmed"])
    );
    let replies = r["replies"].as_array().unwrap();
    assert_eq!(replies.len(), 2);
    let header = replies[0]["header"].as_str().unwrap();
    assert!(
        header.starts_with("# ") && header.ends_with(" (wake: mail)"),
        "{header}"
    );
    assert_eq!(replies[0]["inProgress"], false);
    let lines = replies[1]["passages"][0].as_array().unwrap();
    assert_eq!(lines[0], "head2");
    assert_eq!(lines[1], "", "blank lines kept, unquoted");
    assert_eq!(lines.last().unwrap(), "QUESTION2?");
    assert!(!res.to_string().contains("THOUGHT") && !res.to_string().contains("TOOL"));
    assert!(
        sent(&fake, "session/load").is_empty(),
        "not loaded into goose"
    );
    assert!(sent(&fake, "session/new").is_empty(), "no model call");
}

/// The trim runs on goose's default model, charged to the `tag` asked for (not the quoted
/// session's), and the same replies again reuse the answer.
#[tokio::test(flavor = "multi_thread")]
async fn trimmed_quote_uses_the_model_tags_its_spend_and_caches() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let calls = dir.path().join("calls");
    let bin = dir.path().join("session-tags");
    std::fs::write(
        &bin,
        format!(
            "#!/bin/sh\necho \"$@\" >> {}\n[ \"$1\" = which ] && printf 'stall-watcher-runs\\tmanual\\t%s\\tsession\\n' \"$2\"\nexit 0\n",
            calls.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let fake = FakeGoose::start().await;
    fake.script_prompt(vec![
        r#"{"keep":[{"reply":1,"lines":[[1,1]],"tag":"fyi"},"#.into(),
        r#"{"reply":3,"lines":[[44,44]],"tag":"ask"}]}"#.into(),
    ]);
    let bin_arg = bin.to_string_lossy().to_string();
    let h = honkd(&fake, &["--session-tags-bin", &bin_arg]).await;
    write_log(h.state_dir.path(), "20261124_2");
    let mut v = Viewer::connect(&h).await;
    let req = json!({ "sessionId": "20261124_2", "pick": { "kind": "since" }, "tag": "honk",
        "quoteId": "q1" });
    let res = v.call("_honk/quote", req.clone()).await;
    let r = &res["result"];
    assert_eq!(
        r["summary"], "# honk: trimmed by claude-opus-5-5, kept 2 of 126 lines from 2 of 3 replies",
        "{res}"
    );
    assert_eq!(r["model"], "claude-opus-5-5");
    assert_eq!(
        r["notices"],
        json!(["trimmed 3 replies since your last prompt to what needs you"])
    );
    let replies = r["replies"].as_array().unwrap();
    assert!(
        replies[0]["header"]
            .as_str()
            .unwrap()
            .ends_with("(wake: mail) · fyi")
    );
    assert_eq!(replies[0]["passages"], json!([["head0"]]));
    assert!(
        replies[1]["header"]
            .as_str()
            .unwrap()
            .ends_with("(wake: mail) · ask")
    );
    assert_eq!(replies[1]["passages"], json!([["QUESTION2?"]]));
    let prompt = sent(&fake, "session/prompt");
    assert_eq!(prompt.len(), 1);
    let text = prompt[0]["params"]["prompt"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("<<<\nstatus?\n>>>") && text.contains("L44: QUESTION2?"),
        "{text}"
    );
    let oneshot = prompt[0]["params"]["sessionId"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        std::fs::read_to_string(&calls).unwrap_or_default(),
        format!("set honk goose:{oneshot}\n"),
        "the explicit tag, not the quoted session's"
    );
    wait_until("archived", || fake.archived_sessions().contains(&oneshot)).await;

    let again = v.call("_honk/quote", req).await;
    assert_eq!(again["result"]["replies"], res["result"]["replies"]);
    assert!(
        again["result"]["notices"][0]
            .as_str()
            .unwrap()
            .contains("reused that answer"),
        "{again}"
    );
    assert_eq!(
        sent(&fake, "session/prompt").len(),
        1,
        "cached: no second call"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn trimmed_quote_with_notes_prefills_returns_unmatched_and_separates_cache() {
    let fake = FakeGoose::start().await;
    fake.script_prompt(vec![
        r#"{"keep":[{"reply":1,"tag":"fyi","passages":[{"lines":[[1,1]]}]},{"reply":3,"tag":"ask","passages":[{"lines":[[44,44]],"prefill":"yes, proceed","notes":[1]}]}]}"#.into(),
    ]);
    let h = honkd(&fake, &[]).await;
    write_log(h.state_dir.path(), "20261124_notes");
    let mut v = Viewer::connect(&h).await;
    let res = v
        .call(
            "_honk/quote",
            json!({
                "sessionId": "20261124_notes",
                "pick": { "kind": "since" },
                "notes": "yes proceed on Q2\nask Sam about certs",
                "quoteId": "qn1"
            }),
        )
        .await;
    let r = &res["result"];
    let replies = r["replies"].as_array().unwrap();
    assert_eq!(replies.len(), 2, "{res}");
    assert!(replies[0].get("prefills").is_none(), "{replies:?}");
    assert_eq!(replies[1]["prefills"], json!(["yes, proceed"]));
    assert_eq!(r["unmatchedNotes"], json!(["ask Sam about certs"]));
    assert!(
        r.get("skippedSinceLastPrompt").is_none(),
        "plain since skips nothing: {r}"
    );

    let prompts = sent(&fake, "session/prompt");
    assert_eq!(prompts.len(), 1);
    let text = prompts[0]["params"]["prompt"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("N1: yes proceed on Q2") && text.contains("N2: ask Sam about certs"),
        "{text}"
    );

    // Same replies WITHOUT notes must NOT hit the notes-guided cache.
    fake.script_prompt(vec![
        r#"{"keep":[{"reply":3,"lines":[[44,44]],"tag":"ask"}]}"#.into(),
    ]);
    let res2 = v
        .call(
            "_honk/quote",
            json!({ "sessionId": "20261124_notes", "pick": { "kind": "since" }, "quoteId": "qn2" }),
        )
        .await;
    assert_eq!(sent(&fake, "session/prompt").len(), 2, "separate cache key");
    assert!(res2["result"].get("unmatchedNotes").is_none());
    assert!(res2["result"]["replies"][0].get("prefills").is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_stops_the_model_calls_and_cleans_up() {
    let fake = FakeGoose::start().await;
    fake.script_prompt((0..500).map(|i| format!("{i} ")).collect());
    let h = honkd(&fake, &[]).await;
    write_log(h.state_dir.path(), "20261124_3");
    let mut v = Viewer::connect(&h).await;
    let id = v
        .request(
            "_honk/quote",
            json!({ "sessionId": "20261124_3", "pick": { "kind": "since" }, "quoteId": "q3" }),
        )
        .await;
    wait_until("prompt sent", || !sent(&fake, "session/prompt").is_empty()).await;
    let c = v
        .call("_honk/quote/cancel", json!({ "quoteId": "q3" }))
        .await;
    assert_eq!(c["result"]["cancelled"], true);
    let res = v.response(&id).await;
    assert_eq!(res["error"]["code"], -32800, "{res}");
    assert_eq!(sent(&fake, "session/cancel").len(), 1);
    let oneshot = sent(&fake, "session/prompt")[0]["params"]["sessionId"]
        .as_str()
        .unwrap()
        .to_string();
    wait_until("archived", || fake.archived_sessions().contains(&oneshot)).await;
    let logs = wait_quote_logs(&h, 1).await;
    assert_eq!(logs[0]["level"], "WARN");
    assert_eq!(logs[0]["fields"]["quoteId"], "q3");
    assert_eq!(logs[0]["fields"]["error_code"], -32800);
    assert_eq!(logs[0]["fields"]["error"], "cancelled");
    assert_eq!(logs[0]["fields"]["replies_picked"], 3);
    assert_eq!(logs[0]["fields"]["batches"], 1);
}

fn quote_logs(h: &Honkd) -> Vec<Value> {
    h.stderr_text()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|entry| {
            entry.get("target").and_then(Value::as_str) == Some("honkd::quote")
                && entry.pointer("/fields/message").and_then(Value::as_str) == Some("_honk/quote")
        })
        .collect()
}

async fn wait_quote_logs(h: &Honkd, min: usize) -> Vec<Value> {
    wait_until("quote log lines", || quote_logs(h).len() >= min).await;
    quote_logs(h)
}

#[tokio::test(flavor = "multi_thread")]
async fn quote_emits_structured_info_and_warn_logs_without_raw_text() {
    let fake = FakeGoose::start().await;
    let h = honkd(&fake, &[]).await;

    // Session with 5 replies after Jonathan's prompt, spaced 5 minutes apart.
    let sid = "20261130_log";
    let dir = h.state_dir.path().join("sessions");
    std::fs::create_dir_all(&dir).unwrap();
    let chunk = |kind: &str, id: &str, text: &str, created: i64| {
        json!({ "jsonrpc": "2.0", "method": "session/update", "params": { "sessionId": sid,
            "update": { "sessionUpdate": kind, "messageId": id,
                "content": { "type": "text", "text": text },
                "_meta": { "goose": { "created": created } } } } })
    };
    let mut frames = vec![chunk("user_message_chunk", "u1", "status?", 1_795_120_000)];
    for i in 0..5i64 {
        let ts = 1_795_120_300 + i * 300;
        let body = format!(
            "SECRET_QUOTED_HEAD_{i}\n\n{}\nSECRET_QUOTED_TAIL_{i}?",
            format!("filler line {i} with plenty of words\n").repeat(40)
        );
        frames.push(chunk(
            "user_message_chunk",
            &format!("w{i}"),
            "[sw wake run=r reason=mail] Woken",
            ts,
        ));
        frames.push(chunk("agent_message_chunk", &format!("a{i}"), &body, ts));
    }
    let mut out = json!({ "epoch": 1, "resume_from": null }).to_string();
    for (i, f) in frames.iter().enumerate() {
        out.push('\n');
        out.push_str(&json!({ "seq": i + 1, "id": null, "frame": f }).to_string());
    }
    out.push('\n');
    std::fs::write(dir.join(format!("{sid}.jsonl")), out).unwrap();

    let mut v = Viewer::connect(&h).await;

    // 1. Trimmed notes-guided quote picking only last 2 of 5 replies since last prompt.
    fake.script_prompt(vec![
        r#"{"keep":[{"reply":1,"tag":"fyi","passages":[{"lines":[[1,1]]}]},{"reply":2,"tag":"ask","passages":[{"lines":[[44,44]],"prefill":"yes, proceed","notes":[1]}]}]}"#.into(),
    ]);
    let req = json!({
        "sessionId": sid,
        "pick": { "kind": "last", "n": 2 },
        "tag": "honk",
        "quoteId": "qlog1",
        "notes": "SECRET_NOTE_MATCHED\nSECRET_NOTE_UNMATCHED"
    });
    let res = v.call("_honk/quote", req.clone()).await;
    assert!(res.get("result").is_some(), "{res}");
    assert_eq!(res["result"]["skippedSinceLastPrompt"], json!(3), "{res}");

    // 2. Same request hits cache.
    let res_cached = v.call("_honk/quote", req).await;
    assert!(res_cached.get("result").is_some(), "{res_cached}");
    assert_eq!(
        res_cached["result"]["skippedSinceLastPrompt"],
        json!(3),
        "{res_cached}"
    );

    // 3. Trim failure (non-JSON answer) -> INFO with warnings field.
    fake.script_prompt(vec!["not valid json".into()]);
    let res_warn = v
        .call(
            "_honk/quote",
            json!({
                "sessionId": sid,
                "pick": { "kind": "last", "n": 1 },
                "quoteId": "qlog_warn",
                "notes": "SECRET_NOTE_ON_FAIL"
            }),
        )
        .await;
    assert!(
        !res_warn["result"]["warnings"]
            .as_array()
            .unwrap()
            .is_empty(),
        "{res_warn}"
    );

    // 4. Unknown session -> WARN with error_code -32602.
    let res_err = v
        .call(
            "_honk/quote",
            json!({ "sessionId": "20990101_missing", "pick": { "kind": "since" }, "quoteId": "qlog_err" }),
        )
        .await;
    assert_eq!(res_err["error"]["code"], -32602, "{res_err}");

    // 5. Invalid params -> WARN with error_code -32602.
    let res_bad = v
        .call(
            "_honk/quote",
            json!({ "sessionId": sid, "pick": { "kind": "bogus" }, "quoteId": "qlog_bad" }),
        )
        .await;
    assert_eq!(res_bad["error"]["code"], -32602, "{res_bad}");

    let logs = wait_quote_logs(&h, 5).await;
    assert_eq!(logs.len(), 5, "expected 5 quote log lines: {logs:#?}");

    // Line 1: trimmed + notes, 2 of 5 picked -> 3 skipped since last prompt, 300s span.
    assert_eq!(logs[0]["level"], "INFO");
    let f0 = &logs[0]["fields"];
    assert_eq!(f0["sessionId"], sid);
    assert_eq!(f0["pick_kind"], "last");
    assert_eq!(f0["pick_n"], 2);
    assert_eq!(f0["full"], false);
    assert_eq!(f0["tag"], "honk");
    assert_eq!(f0["quoteId"], "qlog1");
    assert_eq!(f0["replies_picked"], 2);
    assert_eq!(f0["replies_kept"], 2);
    assert_eq!(f0["span_secs"], 300);
    assert!(f0["span_start"].as_str().unwrap().ends_with('Z'));
    assert!(f0["span_end"].as_str().unwrap().ends_with('Z'));
    assert_eq!(f0["skipped_since_last_prompt"], 3);
    assert_eq!(f0["batches"], 1);
    assert_eq!(f0["model"], "claude-opus-5-5");
    assert!(f0["elapsed_ms"].is_u64());
    assert_eq!(f0["lines_kept"], 2);
    assert_eq!(f0["lines_total"], 84);
    assert_eq!(f0["passages"], 2);
    assert_eq!(f0["notes"], 2);
    assert_eq!(f0["prefilled"], 1);
    assert_eq!(f0["unmatched"], 1);
    assert_eq!(f0["cached"], false);
    assert!(f0.get("warnings").is_none());
    assert!(f0.get("error").is_none());

    // Line 2: cache hit.
    assert_eq!(logs[1]["level"], "INFO");
    assert_eq!(logs[1]["fields"]["cached"], true);
    assert_eq!(logs[1]["fields"]["batches"], 1);
    assert_eq!(logs[1]["fields"]["prefilled"], 1);
    assert_eq!(logs[1]["fields"]["unmatched"], 1);

    // Line 3: trim failure fallback -> INFO with warnings populated.
    assert_eq!(logs[2]["level"], "INFO");
    let f2 = &logs[2]["fields"];
    assert_eq!(f2["quoteId"], "qlog_warn");
    assert_eq!(f2["skipped_since_last_prompt"], 4);
    assert_eq!(f2["lines_kept"], 42);
    assert_eq!(f2["lines_total"], 42);
    assert_eq!(f2["notes"], 1);
    assert_eq!(f2["prefilled"], 0);
    assert_eq!(f2["unmatched"], 1);
    assert!(
        f2["warnings"]
            .as_str()
            .unwrap()
            .contains("trim failed (the answer was not JSON)"),
        "{f2}"
    );

    // Line 4: unknown session -> WARN.
    assert_eq!(logs[3]["level"], "WARN");
    let f3 = &logs[3]["fields"];
    assert_eq!(f3["sessionId"], "20990101_missing");
    assert_eq!(f3["quoteId"], "qlog_err");
    assert_eq!(f3["error_code"], -32602);
    assert!(f3["error"].as_str().unwrap().contains("unknown session"));

    // Line 5: invalid params -> WARN.
    assert_eq!(logs[4]["level"], "WARN");
    let f4 = &logs[4]["fields"];
    assert_eq!(f4["sessionId"], sid);
    assert_eq!(f4["quoteId"], "qlog_bad");
    assert_eq!(f4["error_code"], -32602);
    assert!(
        f4["error"]
            .as_str()
            .unwrap()
            .contains("invalid _honk/quote params")
    );

    // Raw notes text and quoted text must NEVER appear in logs.
    let stderr = h.stderr_text();
    for secret in [
        "SECRET_NOTE_MATCHED",
        "SECRET_NOTE_UNMATCHED",
        "SECRET_NOTE_ON_FAIL",
        "SECRET_QUOTED_HEAD_",
        "SECRET_QUOTED_TAIL_",
    ] {
        assert!(
            !stderr.contains(secret),
            "log leaked sensitive text {secret}:\n{stderr}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn empty_and_bad_requests() {
    let fake = FakeGoose::start().await;
    let h = honkd(&fake, &[]).await;
    write_log(h.state_dir.path(), "20261124_4");
    let mut v = Viewer::connect(&h).await;
    // Your last prompt was the first; `prev` counts from it, saying so.
    let res = v
        .call(
            "_honk/quote",
            json!({ "sessionId": "20261124_4", "pick": { "kind": "prev" }, "full": true }),
        )
        .await;
    assert!(
        res["result"]["notices"][0]
            .as_str()
            .unwrap()
            .starts_with("only one prompt of yours in this session, so counting from it; "),
        "{res}"
    );
    for (params, want) in [
        (
            json!({ "sessionId": "20990101_9", "pick": { "kind": "since" } }),
            "unknown session",
        ),
        (
            json!({ "sessionId": "../state", "pick": { "kind": "since" } }),
            "invalid sessionId",
        ),
        (
            json!({ "sessionId": "20261124_4", "pick": { "kind": "last", "n": 0 } }),
            "at least 1",
        ),
        (
            json!({ "sessionId": "20261124_4", "pick": { "kind": "after", "id": "  " } }),
            "must not be empty",
        ),
        (
            json!({ "sessionId": "20261124_4", "pick": { "kind": "newest" } }),
            "invalid _honk/quote params",
        ),
        (
            json!({ "pick": { "kind": "since" } }),
            "invalid _honk/quote params",
        ),
    ] {
        let res = v.call("_honk/quote", params.clone()).await;
        assert_eq!(res["error"]["code"], -32602, "{params}: {res}");
        assert!(
            res["error"]["message"].as_str().unwrap().contains(want),
            "{params}: {res}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn after_pick_returns_only_replies_after_last_reply_id() {
    let fake = FakeGoose::start().await;
    let h = honkd(&fake, &[]).await;
    let sid = "20261130_1";
    write_log(h.state_dir.path(), sid);
    let mut v = Viewer::connect(&h).await;

    // Initial quote of the last 2 replies returns lastReplyId = "a2".
    let res = v
        .call(
            "_honk/quote",
            json!({ "sessionId": sid, "pick": { "kind": "last", "n": 2 }, "full": true }),
        )
        .await;
    assert_eq!(res["result"]["lastReplyId"], "a2", "{res}");

    // Asking for `after: a2` before anything new arrives returns empty=nothing_since.
    let empty = v
        .call(
            "_honk/quote",
            json!({ "sessionId": sid, "pick": { "kind": "after", "id": "a2" }, "full": true }),
        )
        .await;
    assert_eq!(empty["result"]["empty"], "nothing_since", "{empty}");
    assert_eq!(
        empty["result"]["notices"],
        json!(["no new replies since your last quote"])
    );
    assert!(empty["result"].get("lastReplyId").is_none());

    // Append a new wake + reply to the log on disk.
    let log_path = h
        .state_dir
        .path()
        .join("sessions")
        .join(format!("{sid}.jsonl"));
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&log_path)
        .unwrap();
    use std::io::Write;
    let wake = json!({
        "seq": 100, "id": null,
        "frame": {
            "jsonrpc": "2.0", "method": "session/update",
            "params": { "sessionId": sid, "update": {
                "sessionUpdate": "user_message_chunk", "messageId": "w3",
                "content": { "type": "text", "text": "[sw wake run=r reason=ci] CI done" },
                "_meta": { "goose": { "created": 1_795_121_500 } }
            } }
        }
    });
    let reply = json!({
        "seq": 101, "id": null,
        "frame": {
            "jsonrpc": "2.0", "method": "session/update",
            "params": { "sessionId": sid, "update": {
                "sessionUpdate": "agent_message_chunk", "messageId": "a3",
                "content": { "type": "text", "text": "CI is green, ready to merge?" },
                "_meta": { "goose": { "created": 1_795_121_510 } }
            } }
        }
    });
    writeln!(file, "{wake}").unwrap();
    writeln!(file, "{reply}").unwrap();
    drop(file);

    // Asking for `after: a2` now returns only a3 and updates lastReplyId to "a3".
    let more = v
        .call(
            "_honk/quote",
            json!({ "sessionId": sid, "pick": { "kind": "after", "id": "a2" } }),
        )
        .await;
    assert_eq!(more["result"]["empty"], Value::Null, "{more}");
    assert_eq!(more["result"]["lastReplyId"], "a3", "{more}");
    assert!(more["result"].get("skippedSinceLastPrompt").is_none());
    let replies = more["result"]["replies"].as_array().unwrap();
    assert_eq!(replies.len(), 1);
    assert_eq!(
        replies[0]["passages"],
        json!([["CI is green, ready to merge?"]])
    );
    assert!(
        replies[0]["header"]
            .as_str()
            .unwrap()
            .ends_with(" (wake: ci)")
    );

    // `inclusive: true` re-includes the anchor turn itself (used when the previous quote caught
    // a streaming turn that later grew).
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&log_path)
        .unwrap();
    let reply_part2 = json!({
        "seq": 102, "id": null,
        "frame": {
            "jsonrpc": "2.0", "method": "session/update",
            "params": { "sessionId": sid, "update": {
                "sessionUpdate": "agent_message_chunk", "messageId": "a3b",
                "content": { "type": "text", "text": "Also bumped the lockfile." },
                "_meta": { "goose": { "created": 1_795_121_520 } }
            } }
        }
    });
    writeln!(file, "{reply_part2}").unwrap();
    drop(file);

    let inc = v
        .call(
            "_honk/quote",
            json!({ "sessionId": sid, "pick": { "kind": "after", "id": "a3", "inclusive": true } }),
        )
        .await;
    assert_eq!(inc["result"]["empty"], Value::Null, "{inc}");
    assert_eq!(inc["result"]["lastReplyId"], "a3", "{inc}");
    let inc_replies = inc["result"]["replies"].as_array().unwrap();
    assert_eq!(inc_replies.len(), 1);
    assert_eq!(
        inc_replies[0]["passages"],
        json!([[
            "CI is green, ready to merge?",
            "",
            "Also bumped the lockfile."
        ]])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn quote_time_pick_exact_inexact_empty_and_invalid() {
    let fake = FakeGoose::start().await;
    fake.advertise_patched(true);
    let h = Honkd::spawn(&fake.url(), fake.secret_file(), &[]).await;
    let mut v = Viewer::connect(&h).await;

    // Timestamps relative to now so `HH:MM` and `MM-DD HH:MM` always resolve cleanly in local TZ.
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let min0 = ((now - 600) / 60) * 60; // 10 minutes ago, start of minute
    let min2 = min0 + 120; // 8 minutes ago (exact minute with 2 replies)
    let min5 = min0 + 300; // 5 minutes ago (after a human answer)
    let min8 = min0 + 480; // 2 minutes ago (no replies at or after)

    let sid = "ses_time_pick";
    let log_dir = h.state_dir.path().join("sessions");
    std::fs::create_dir_all(&log_dir).unwrap();
    let log_path = log_dir.join(format!("{sid}.jsonl"));
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&log_path).unwrap();
        writeln!(f, "{}", json!({ "epoch": 1, "resume_from": null })).unwrap();
        let frames = [
            json!({ "seq": 1, "id": null, "frame": { "jsonrpc": "2.0", "method": "session/update", "params": { "sessionId": sid, "update": {
                "sessionUpdate": "user_message_chunk", "messageId": "u0",
                "content": { "type": "text", "text": "[sw wake run=r reason=early] early" },
                "_meta": { "goose": { "created": min0 } }
            }}}}),
            json!({ "seq": 2, "id": null, "frame": { "jsonrpc": "2.0", "method": "session/update", "params": { "sessionId": sid, "update": {
                "sessionUpdate": "agent_message_chunk", "messageId": "a0",
                "content": { "type": "text", "text": "early reply" },
                "_meta": { "goose": { "created": min0 + 5 } }
            }}}}),
            json!({ "seq": 3, "id": null, "frame": { "jsonrpc": "2.0", "method": "session/update", "params": { "sessionId": sid, "update": {
                "sessionUpdate": "user_message_chunk", "messageId": "u1",
                "content": { "type": "text", "text": "[sw wake run=r reason=m1] m1" },
                "_meta": { "goose": { "created": min2 } }
            }}}}),
            json!({ "seq": 4, "id": null, "frame": { "jsonrpc": "2.0", "method": "session/update", "params": { "sessionId": sid, "update": {
                "sessionUpdate": "agent_message_chunk", "messageId": "a1",
                "content": { "type": "text", "text": "same minute first" },
                "_meta": { "goose": { "created": min2 + 5 } }
            }}}}),
            json!({ "seq": 5, "id": null, "frame": { "jsonrpc": "2.0", "method": "session/update", "params": { "sessionId": sid, "update": {
                "sessionUpdate": "user_message_chunk", "messageId": "u2",
                "content": { "type": "text", "text": "[sw wake run=r reason=m2] m2" },
                "_meta": { "goose": { "created": min2 + 30 } }
            }}}}),
            json!({ "seq": 6, "id": null, "frame": { "jsonrpc": "2.0", "method": "session/update", "params": { "sessionId": sid, "update": {
                "sessionUpdate": "agent_message_chunk", "messageId": "a2",
                "content": { "type": "text", "text": "same minute second" },
                "_meta": { "goose": { "created": min2 + 45 } }
            }}}}),
            json!({ "seq": 7, "id": null, "frame": { "jsonrpc": "2.0", "method": "session/update", "params": { "sessionId": sid, "update": {
                "sessionUpdate": "user_message_chunk", "messageId": "u3",
                "content": { "type": "text", "text": "thanks, I answered after" },
                "_meta": { "goose": { "created": min5 } }
            }}}}),
            json!({ "seq": 8, "id": null, "frame": { "jsonrpc": "2.0", "method": "session/update", "params": { "sessionId": sid, "update": {
                "sessionUpdate": "agent_message_chunk", "messageId": "a3",
                "content": { "type": "text", "text": "reply after human answer" },
                "_meta": { "goose": { "created": min5 + 15 } }
            }}}}),
        ];
        for frame in frames {
            writeln!(f, "{frame}").unwrap();
        }
    }

    let hhmm = |ts: i64| honkd::quote::pick::local_time(ts).unwrap()[6..].to_string();
    let mmdd_hhmm = |ts: i64| honkd::quote::pick::local_time(ts).unwrap();

    // 1. Exact minute match with multiple replies in that minute + human reply after.
    let res = v
        .call(
            "_honk/quote",
            json!({ "sessionId": sid, "pick": { "kind": "time", "from": hhmm(min2) }, "full": true }),
        )
        .await;
    assert_eq!(res["result"]["empty"], Value::Null, "{res}");
    let replies = res["result"]["replies"].as_array().unwrap();
    assert_eq!(replies.len(), 3);
    assert_eq!(replies[0]["passages"], json!([["same minute first"]]));
    assert_eq!(replies[1]["passages"], json!([["same minute second"]]));
    assert_eq!(
        replies[2]["passages"],
        json!([["reply after human answer"]])
    );
    assert_eq!(res["result"]["lastReplyId"], "a3");
    assert!(res["result"].get("skippedSinceLastPrompt").is_none());
    assert_eq!(res["result"]["notices"].as_array().unwrap().len(), 1);

    // 2. Inexact minute (min2 + 60 has no reply; next reply is at min5): quotes from min5 with notice.
    let min3_hdr = mmdd_hhmm(min2 + 60);
    let min5_hdr = mmdd_hhmm(min5);
    let res = v
        .call(
            "_honk/quote",
            json!({ "sessionId": sid, "pick": { "kind": "time", "from": min3_hdr }, "full": true }),
        )
        .await;
    assert_eq!(res["result"]["empty"], Value::Null, "{res}");
    assert_eq!(res["result"]["replies"].as_array().unwrap().len(), 1);
    assert_eq!(
        res["result"]["notices"][0],
        json!(format!("no reply at {min3_hdr}; starting from {min5_hdr}"))
    );

    // 3. No reply at or after cutoff: empty = "nothing_since" naming latest reply's time.
    let min8_hhmm = hhmm(min8);
    let res = v
        .call(
            "_honk/quote",
            json!({ "sessionId": sid, "pick": { "kind": "time", "from": min8_hhmm }, "full": true }),
        )
        .await;
    assert_eq!(res["result"]["empty"], "nothing_since", "{res}");
    assert_eq!(
        res["result"]["notices"][0],
        json!(format!(
            "no replies at or after {min8_hhmm}; latest reply was at {min5_hdr}"
        ))
    );

    // 4. Invalid time returns JSON-RPC -32602 with user-facing message.
    let res = v
        .call(
            "_honk/quote",
            json!({ "sessionId": sid, "pick": { "kind": "time", "from": "02-30 00:07" }, "full": true }),
        )
        .await;
    assert_eq!(res["error"]["code"], -32602, "{res}");
    assert!(
        res["error"]["message"]
            .as_str()
            .unwrap()
            .contains("invalid time"),
        "{res}"
    );

    // 5. Future `to` field is rejected explicitly with -32602 rather than silently ignored.
    let res = v
        .call(
            "_honk/quote",
            json!({ "sessionId": sid, "pick": { "kind": "time", "from": hhmm(min2), "to": hhmm(min5) }, "full": true }),
        )
        .await;
    assert_eq!(res["error"]["code"], -32602, "{res}");
    assert!(
        res["error"]["message"]
            .as_str()
            .unwrap()
            .contains("not supported yet"),
        "{res}"
    );
}
