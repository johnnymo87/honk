//! `honk steer` against a scripted honkd and the pigeon stub.

mod support;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use honk::pigeon::PigeonSettings;
use honk::steer::{SteerOpts, SteerTimeouts, run};
use serde_json::{Value, json};
use support::pigeon_stub::{Behaviour, StubPigeon};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::protocol::Message;

const NATIVE_SID: &str = "20261215_7";
const GSE_SID: &str = "gse_abc-123";
const RUN_ID: &str = "run_active_42";

#[derive(Clone)]
enum SteerScript {
    /// Active turn with `RUN_ID`; probe returns `actualRunId`, matching steer succeeds.
    Active,
    /// Session exists, no active run.
    Idle,
    /// Session does not exist in honkd/goose.
    UnknownSession,
    /// Probe sees `RUN_ID`, then the turn ends before the real steer arrives.
    EndsMidFlight,
    /// Probe sees `RUN_ID`, then a different run is active when the real steer arrives.
    ChangesMidFlight,
}

struct FakeSteerHonkd {
    url: String,
    reqs: Arc<Mutex<Vec<(String, Value)>>>,
}

async fn fake_honkd(script: SteerScript) -> FakeSteerHonkd {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/acp", listener.local_addr().unwrap());
    let reqs = Arc::new(Mutex::new(Vec::new()));
    let r = reqs.clone();

    tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        let mut steer_calls = 0usize;
        while let Some(Ok(msg)) = ws.next().await {
            let Message::Text(t) = msg else {
                if matches!(msg, Message::Close(_)) {
                    break;
                }
                continue;
            };
            let v: Value = serde_json::from_str(&t).unwrap();
            let method = v["method"].as_str().unwrap_or("").to_string();
            let id = v["id"].clone();
            r.lock()
                .unwrap()
                .push((method.clone(), v["params"].clone()));

            let mut resp = match method.as_str() {
                "initialize" => json!({"id": id, "result": {"protocolVersion": 1}}),
                "_goose/unstable/session/steer" => {
                    steer_calls += 1;
                    let expected = v["params"]["expectedRunId"].as_str().unwrap_or("");
                    match script {
                        SteerScript::UnknownSession => json!({
                            "id": id,
                            "error": {
                                "code": -32602,
                                "message": "Session not found",
                            }
                        }),
                        SteerScript::Idle => json!({
                            "id": id,
                            "error": {
                                "code": -32602,
                                "message": "Invalid params",
                                "data": "no active run to steer",
                            }
                        }),
                        SteerScript::Active => {
                            if expected == RUN_ID {
                                json!({
                                    "id": id,
                                    "result": {
                                        "runId": RUN_ID,
                                        "messageId": "steer_msg_1",
                                    }
                                })
                            } else {
                                json!({
                                    "id": id,
                                    "error": {
                                        "code": -32602,
                                        "message": "Invalid params",
                                        "data": {
                                            "message": format!("expected active run id `{expected}` but found `{RUN_ID}`"),
                                            "expectedRunId": expected,
                                            "actualRunId": RUN_ID,
                                        }
                                    }
                                })
                            }
                        }
                        SteerScript::EndsMidFlight => {
                            if steer_calls == 1 {
                                json!({
                                    "id": id,
                                    "error": {
                                        "code": -32602,
                                        "message": "Invalid params",
                                        "data": {
                                            "message": format!("expected active run id `{expected}` but found `{RUN_ID}`"),
                                            "expectedRunId": expected,
                                            "actualRunId": RUN_ID,
                                        }
                                    }
                                })
                            } else {
                                json!({
                                    "id": id,
                                    "error": {
                                        "code": -32602,
                                        "message": "Invalid params",
                                        "data": "no active run to steer",
                                    }
                                })
                            }
                        }
                        SteerScript::ChangesMidFlight => {
                            let actual = if steer_calls == 1 {
                                RUN_ID
                            } else {
                                "run_newer_99"
                            };
                            json!({
                                "id": id,
                                "error": {
                                    "code": -32602,
                                    "message": "Invalid params",
                                    "data": {
                                        "message": format!("expected active run id `{expected}` but found `{actual}`"),
                                        "expectedRunId": expected,
                                        "actualRunId": actual,
                                    }
                                }
                            })
                        }
                    }
                }
                _ => json!({"id": id, "error": {"code": -32601, "message": "nope"}}),
            };
            resp["jsonrpc"] = json!("2.0");
            if ws
                .send(Message::Text(resp.to_string().into()))
                .await
                .is_err()
            {
                break;
            }
        }
    });

    FakeSteerHonkd { url, reqs }
}

fn opts(session: &str, text: &str, honk_url: String, pigeon_url: String) -> SteerOpts {
    SteerOpts {
        session: session.to_string(),
        text: text.to_string(),
        honk_url,
        secret: "test-secret".to_string(),
        pigeon: PigeonSettings {
            url: pigeon_url,
            token_file: None,
        },
        swarm_msgs: Vec::new(),
        timeouts: SteerTimeouts {
            connect: Duration::from_secs(2),
            steer: Duration::from_secs(2),
        },
    }
}

#[tokio::test]
async fn steer_by_native_id_succeeds_without_contacting_pigeon() {
    let honkd = fake_honkd(SteerScript::Active).await;
    let pigeon = StubPigeon::start(Behaviour::default()).await;

    let out = run(&opts(
        NATIVE_SID,
        "check your mail",
        honkd.url,
        pigeon.url.clone(),
    ))
    .await
    .expect("steer should succeed");

    assert_eq!(out.session_id, NATIVE_SID);
    assert_eq!(out.run_id, RUN_ID);
    assert_eq!(out.message_id.as_deref(), Some("steer_msg_1"));
    assert_eq!(
        out.line(),
        format!("session={NATIVE_SID} run={RUN_ID} message=steer_msg_1")
    );

    // Pigeon should not be contacted for a native goose id.
    assert!(
        pigeon.seen().is_empty(),
        "native id should not query pigeon"
    );

    let reqs = honkd.reqs.lock().unwrap();
    let steers: Vec<&Value> = reqs
        .iter()
        .filter(|(m, _)| m == "_goose/unstable/session/steer")
        .map(|(_, p)| p)
        .collect();
    assert_eq!(steers.len(), 2, "expected probe + real steer");
    assert_eq!(steers[0]["sessionId"], NATIVE_SID);
    assert!(
        steers[0]["expectedRunId"]
            .as_str()
            .unwrap()
            .starts_with("honk-steer-probe-")
    );
    assert_eq!(steers[1]["sessionId"], NATIVE_SID);
    assert_eq!(steers[1]["expectedRunId"], RUN_ID);
    assert_eq!(steers[1]["prompt"][0]["text"], "check your mail");
}

#[tokio::test]
async fn steer_by_gse_id_resolves_via_pigeon() {
    let honkd = fake_honkd(SteerScript::Active).await;
    let pigeon = StubPigeon::start(Behaviour {
        sessions: json!({
            "ok": true,
            "sessions": [
                {
                    "session_id": GSE_SID,
                    "backend_kind": "goose-acp",
                    "backend_session_id": NATIVE_SID,
                }
            ]
        }),
        ..Default::default()
    })
    .await;

    let out = run(&opts(GSE_SID, "please stop", honkd.url, pigeon.url.clone()))
        .await
        .expect("steer by gse_ id should succeed");

    assert_eq!(out.session_id, NATIVE_SID);
    assert_eq!(out.run_id, RUN_ID);
    assert_eq!(pigeon.seen().len(), 1);
    assert_eq!(pigeon.seen()[0].path, "/sessions");
}

#[tokio::test]
async fn steer_unknown_gse_id_errors_clearly() {
    let honkd = fake_honkd(SteerScript::Active).await;
    let pigeon = StubPigeon::start(Behaviour::default()).await;

    let err = run(&opts("gse_missing", "hi", honkd.url, pigeon.url))
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("unknown pigeon session 'gse_missing'"),
        "unexpected error: {err:#}"
    );
}

#[tokio::test]
async fn steer_non_goose_gse_id_errors_clearly() {
    let honkd = fake_honkd(SteerScript::Active).await;
    let pigeon = StubPigeon::start(Behaviour {
        sessions: json!({
            "ok": true,
            "sessions": [
                {
                    "session_id": "gse_oc",
                    "backend_kind": "opencode",
                    "backend_session_id": "ses_123",
                }
            ]
        }),
        ..Default::default()
    })
    .await;

    let err = run(&opts("gse_oc", "hi", honkd.url, pigeon.url))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("not a goose session"),
        "unexpected error: {err:#}"
    );
}

#[tokio::test]
async fn steer_idle_session_errors_clearly() {
    let honkd = fake_honkd(SteerScript::Idle).await;
    let pigeon = StubPigeon::start(Behaviour::default()).await;

    let err = run(&opts(NATIVE_SID, "hi", honkd.url, pigeon.url))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("no active turn running"),
        "unexpected error: {err:#}"
    );
}

#[tokio::test]
async fn steer_unknown_native_session_errors_clearly() {
    let honkd = fake_honkd(SteerScript::UnknownSession).await;
    let pigeon = StubPigeon::start(Behaviour::default()).await;

    let err = run(&opts("20261215_nope", "hi", honkd.url, pigeon.url))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("unknown session '20261215_nope'"),
        "unexpected error: {err:#}"
    );
}

#[tokio::test]
async fn steer_turn_ends_mid_flight_errors_clearly() {
    let honkd = fake_honkd(SteerScript::EndsMidFlight).await;
    let pigeon = StubPigeon::start(Behaviour::default()).await;

    let err = run(&opts(NATIVE_SID, "hi", honkd.url, pigeon.url))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("ended before the steer landed"),
        "unexpected error: {err:#}"
    );
}

#[tokio::test]
async fn steer_turn_changes_mid_flight_errors_clearly() {
    let honkd = fake_honkd(SteerScript::ChangesMidFlight).await;
    let pigeon = StubPigeon::start(Behaviour::default()).await;

    let err = run(&opts(NATIVE_SID, "hi", honkd.url, pigeon.url))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("changed before the steer landed"),
        "unexpected error: {err:#}"
    );
}

#[tokio::test]
async fn steer_empty_text_rejected() {
    let honkd = fake_honkd(SteerScript::Active).await;
    let pigeon = StubPigeon::start(Behaviour::default()).await;

    let err = run(&opts(NATIVE_SID, "   \n ", honkd.url, pigeon.url))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("steer text is empty"),
        "unexpected error: {err:#}"
    );
}

#[tokio::test]
async fn steer_with_swarm_msgs_acks_queue_in_pigeon() {
    let honkd = fake_honkd(SteerScript::Active).await;
    let pigeon = StubPigeon::start(Behaviour {
        goose_queue_ack: (
            axum::http::StatusCode::OK,
            json!({
                "ok": true,
                "session_id": GSE_SID,
                "dismissed": ["swarm:msg_1", "swarm:msg_2"],
                "not_found": []
            }),
        ),
        ..Default::default()
    })
    .await;

    let mut o = opts(NATIVE_SID, "check mail", honkd.url, pigeon.url.clone());
    o.swarm_msgs = vec!["msg_1".to_string(), "msg_2".to_string()];

    let out = run(&o).await.expect("steer + ack should succeed");
    assert_eq!(out.session_id, NATIVE_SID);
    assert_eq!(
        out.ack_dismissed.as_deref(),
        Some(&["swarm:msg_1".to_string(), "swarm:msg_2".to_string()][..])
    );
    assert!(out.ack_warning.is_none());

    let seen = pigeon.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(
        seen[0].path,
        format!("/goose/sessions/{NATIVE_SID}/queue/ack")
    );
    assert_eq!(seen[0].body, json!({"msg_ids": ["msg_1", "msg_2"]}));
}

#[tokio::test]
async fn steer_with_swarm_msgs_warns_best_effort_when_pigeon_ack_fails() {
    let honkd = fake_honkd(SteerScript::Active).await;
    let pigeon = StubPigeon::start(Behaviour::older_pigeon()).await;

    let mut o = opts(NATIVE_SID, "check mail", honkd.url, pigeon.url.clone());
    o.swarm_msgs = vec!["msg_1".to_string()];

    let out = run(&o)
        .await
        .expect("steer should still succeed even when pigeon queue/ack returns 404");
    assert_eq!(out.session_id, NATIVE_SID);
    assert!(out.ack_dismissed.is_none());
    assert!(
        out.ack_warning
            .as_deref()
            .is_some_and(|w| w.contains("pigeon queue ack failed") && w.contains("404")),
        "expected best-effort ack warning, got: {:?}",
        out.ack_warning
    );
}
