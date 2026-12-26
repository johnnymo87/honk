use futures::{SinkExt, StreamExt};
use honk::{TailOpts, tail};
use serde_json::{Value, json};
use std::io::Write;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

#[derive(Clone, Default)]
struct SharedBuf(Arc<Mutex<Vec<u8>>>);

impl SharedBuf {
    fn as_string(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl Write for SharedBuf {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn user_frame(id: &str, text: &str, ts: i64) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": "s1",
            "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": id,
                "content": { "type": "text", "text": text },
                "_meta": { "goose": { "created": ts } }
            }
        }
    })
}

fn agent_frame(id: &str, text: &str, ts: i64) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": "s1",
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "messageId": id,
                "content": { "type": "text", "text": text },
                "_meta": { "goose": { "created": ts } }
            }
        }
    })
}

fn run_state_frame(run_id: Option<&str>, ts: i64) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": "s1",
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": {
                    "goose": { "activeRunId": run_id },
                    "honk": { "ts": ts }
                }
            }
        }
    })
}

async fn spawn_paged_fake_honkd(send_live_during_page: bool) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();

        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            let msg: Value = serde_json::from_str(&txt).unwrap();
            let id = msg.get("id").cloned().unwrap_or(Value::Null);
            let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
            match method {
                "initialize" => {
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "protocolVersion": 1,
                            "_meta": {
                                "honk": {
                                    "protocol": honk_wire::PROTOCOL,
                                    "features": [
                                        honk_wire::FEATURE_RESUME_ONLY,
                                        honk_wire::FEATURE_HISTORY_PAGING
                                    ]
                                }
                            }
                        }
                    });
                    ws.send(Message::Text(resp.to_string().into()))
                        .await
                        .unwrap();
                }
                "session/load" => {
                    // Send _honk/reset + tail frames (TURN_200) + load response + _honk/replay_done with history.hasMore=true
                    let frames = vec![
                        json!({
                            "jsonrpc": "2.0",
                            "method": honk_wire::method::RESET,
                            "params": { "sessionId": "s1", "epoch": 1 }
                        }),
                        user_frame("u200", "prompt TURN_200", 1_798_200_200),
                        agent_frame("a200", "reply TURN_200", 1_798_200_205),
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {}
                        }),
                        json!({
                            "jsonrpc": "2.0",
                            "method": honk_wire::method::REPLAY_DONE,
                            "params": {
                                "sessionId": "s1",
                                "epoch": 1,
                                "seq": 10,
                                "running": send_live_during_page,
                                "lastError": null,
                                "history": {
                                    "hasMore": true,
                                    "before": "upstream:1:c2",
                                    "loadedBlocks": 2
                                }
                            }
                        }),
                    ];
                    for f in frames {
                        ws.send(Message::Text(f.to_string().into())).await.unwrap();
                    }
                }
                honk_wire::method::HISTORY_PAGE => {
                    let before = msg
                        .pointer("/params/before")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    if before == "upstream:1:c2" {
                        if send_live_during_page {
                            // Emit a live turn while paging is in flight!
                            for f in [
                                run_state_frame(Some("r_live"), 1_798_200_300),
                                user_frame("u300", "prompt TURN_LIVE", 1_798_200_300),
                                agent_frame("a300", "reply TURN_LIVE", 1_798_200_305),
                                run_state_frame(None, 1_798_200_306),
                            ] {
                                ws.send(Message::Text(f.to_string().into())).await.unwrap();
                            }
                        }
                        let resp = json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "frames": [
                                    user_frame("u100", "prompt TURN_100", 1_798_200_100),
                                    agent_frame("a100", "reply TURN_100", 1_798_200_105),
                                ],
                                "hasMore": true,
                                "nextBefore": "upstream:1:c1",
                                "stale": false
                            }
                        });
                        ws.send(Message::Text(resp.to_string().into()))
                            .await
                            .unwrap();
                    } else if before == "upstream:1:c1" {
                        let resp = json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "frames": [
                                    user_frame("u000", "prompt TURN_000", 1_798_200_000),
                                    agent_frame("a000", "reply TURN_000", 1_798_200_005),
                                ],
                                "hasMore": false,
                                "stale": false
                            }
                        });
                        ws.send(Message::Text(resp.to_string().into()))
                            .await
                            .unwrap();
                    }
                }
                _ => {}
            }
        }
    });

    addr
}

#[tokio::test]
async fn tail_pages_full_history_and_preserves_live_frames() {
    let addr = spawn_paged_fake_honkd(true).await;
    let buf = SharedBuf::default();
    let opts = TailOpts {
        url: format!("ws://{addr}/acp"),
        secret: "test-secret".into(),
        session: "s1".into(),
        text_only: false,
        thoughts: false,
        exit_on_turn_end: true,
    };

    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        tail::run(opts, buf.clone()),
    )
    .await
    .expect("tail should finish when live turn ends")
    .expect("tail ok");
    assert_eq!(outcome.resets, 1);

    let rendered = buf.as_string();
    let i0 = rendered.find("reply TURN_000").expect("missing TURN_000");
    let i1 = rendered.find("reply TURN_100").expect("missing TURN_100");
    let i2 = rendered.find("reply TURN_200").expect("missing TURN_200");
    let i3 = rendered.find("reply TURN_LIVE").expect("missing TURN_LIVE");
    assert!(
        i0 < i1 && i1 < i2 && i2 < i3,
        "expected chronological order TURN_000 < TURN_100 < TURN_200 < TURN_LIVE, got:\n{rendered}"
    );
}

#[tokio::test]
async fn tail_text_only_pages_full_history() {
    let addr = spawn_paged_fake_honkd(true).await;
    let buf = SharedBuf::default();
    let opts = TailOpts {
        url: format!("ws://{addr}/acp"),
        secret: "test-secret".into(),
        session: "s1".into(),
        text_only: true,
        thoughts: false,
        exit_on_turn_end: true,
    };

    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        tail::run(opts, buf.clone()),
    )
    .await
    .expect("tail should finish when live turn ends")
    .expect("tail ok");

    let rendered = buf.as_string();
    assert_eq!(
        rendered,
        "reply TURN_000reply TURN_100reply TURN_200reply TURN_LIVE"
    );
}

#[tokio::test]
async fn tail_disconnect_during_paging_does_not_exit_while_later_run_is_active() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        // Connection 1: sends replay with finished run r1 + active run r2, then drops on HISTORY_PAGE.
        // Connection 2: succeeds paging, then streams the rest of r2 and ends r2.
        for attempt in 0..2 {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            while let Some(Ok(Message::Text(txt))) = ws.next().await {
                let msg: Value = serde_json::from_str(&txt).unwrap();
                let id = msg.get("id").cloned().unwrap_or(Value::Null);
                let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
                match method {
                    "initialize" => {
                        let resp = json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "protocolVersion": 1,
                                "_meta": {
                                    "honk": {
                                        "protocol": honk_wire::PROTOCOL,
                                        "features": [honk_wire::FEATURE_HISTORY_PAGING]
                                    }
                                }
                            }
                        });
                        ws.send(Message::Text(resp.to_string().into()))
                            .await
                            .unwrap();
                    }
                    "session/load" => {
                        let frames = vec![
                            json!({
                                "jsonrpc": "2.0",
                                "method": honk_wire::method::RESET,
                                "params": { "sessionId": "s1", "epoch": 1 }
                            }),
                            run_state_frame(Some("r1"), 1_798_200_100),
                            user_frame("u1", "turn 1", 1_798_200_100),
                            agent_frame("a1", "reply 1", 1_798_200_101),
                            run_state_frame(None, 1_798_200_102),
                            run_state_frame(Some("r2"), 1_798_200_200),
                            user_frame("u2", "turn 2", 1_798_200_200),
                            agent_frame("a2", "reply 2 partial ", 1_798_200_201),
                            json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
                            json!({
                                "jsonrpc": "2.0",
                                "method": honk_wire::method::REPLAY_DONE,
                                "params": {
                                    "sessionId": "s1",
                                    "epoch": 1,
                                    "seq": 20,
                                    "running": true,
                                    "lastError": null,
                                    "history": {
                                        "hasMore": true,
                                        "before": "upstream:1:c1",
                                        "loadedBlocks": 4
                                    }
                                }
                            }),
                        ];
                        for f in frames {
                            ws.send(Message::Text(f.to_string().into())).await.unwrap();
                        }
                    }
                    honk_wire::method::HISTORY_PAGE => {
                        if attempt == 0 {
                            // Drop connection mid-paging!
                            break;
                        }
                        let resp = json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "frames": [
                                    user_frame("u0", "turn 0", 1_798_200_000),
                                    agent_frame("a0", "reply 0", 1_798_200_001),
                                ],
                                "hasMore": false,
                                "stale": false
                            }
                        });
                        ws.send(Message::Text(resp.to_string().into()))
                            .await
                            .unwrap();
                        // Now finish run r2 live
                        for f in [
                            agent_frame("a2", "and final!", 1_798_200_205),
                            run_state_frame(None, 1_798_200_206),
                        ] {
                            ws.send(Message::Text(f.to_string().into())).await.unwrap();
                        }
                    }
                    _ => {}
                }
            }
        }
    });

    let buf = SharedBuf::default();
    let opts = TailOpts {
        url: format!("ws://{addr}/acp"),
        secret: "test-secret".into(),
        session: "s1".into(),
        text_only: true,
        thoughts: false,
        exit_on_turn_end: true,
    };

    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        tail::run(opts, buf.clone()),
    )
    .await
    .expect("tail should finish after r2 ends")
    .expect("tail ok");

    assert_eq!(buf.as_string(), "reply 0reply 1reply 2 partial and final!");
}

#[tokio::test]
async fn tail_page_error_flushes_available_history_and_continues() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            let msg: Value = serde_json::from_str(&txt).unwrap();
            let id = msg.get("id").cloned().unwrap_or(Value::Null);
            let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
            match method {
                "initialize" => {
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "protocolVersion": 1,
                            "_meta": {
                                "honk": {
                                    "protocol": honk_wire::PROTOCOL,
                                    "features": [honk_wire::FEATURE_HISTORY_PAGING]
                                }
                            }
                        }
                    });
                    ws.send(Message::Text(resp.to_string().into()))
                        .await
                        .unwrap();
                }
                "session/load" => {
                    for f in [
                        json!({
                            "jsonrpc": "2.0",
                            "method": honk_wire::method::RESET,
                            "params": { "sessionId": "s1", "epoch": 1 }
                        }),
                        user_frame("u200", "prompt 200", 1_798_200_200),
                        agent_frame("a200", "reply 200", 1_798_200_205),
                        json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
                        json!({
                            "jsonrpc": "2.0",
                            "method": honk_wire::method::REPLAY_DONE,
                            "params": {
                                "sessionId": "s1",
                                "epoch": 1,
                                "seq": 10,
                                "running": true,
                                "lastError": null,
                                "history": {
                                    "hasMore": true,
                                    "before": "upstream:1:c1",
                                    "loadedBlocks": 2
                                }
                            }
                        }),
                    ] {
                        ws.send(Message::Text(f.to_string().into())).await.unwrap();
                    }
                }
                honk_wire::method::HISTORY_PAGE => {
                    let err_resp = json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32002, "message": "upstream export timed out" }
                    });
                    ws.send(Message::Text(err_resp.to_string().into()))
                        .await
                        .unwrap();
                    for f in [
                        run_state_frame(Some("r_live"), 1_798_200_300),
                        agent_frame("a300", "reply LIVE", 1_798_200_305),
                        run_state_frame(None, 1_798_200_306),
                    ] {
                        ws.send(Message::Text(f.to_string().into())).await.unwrap();
                    }
                }
                _ => {}
            }
        }
    });

    let buf = SharedBuf::default();
    let opts = TailOpts {
        url: format!("ws://{addr}/acp"),
        secret: "test-secret".into(),
        session: "s1".into(),
        text_only: true,
        thoughts: false,
        exit_on_turn_end: true,
    };

    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        tail::run(opts, buf.clone()),
    )
    .await
    .expect("tail should flush available tail and finish on live turn end")
    .expect("tail ok");

    assert_eq!(buf.as_string(), "reply 200reply LIVE");
}
