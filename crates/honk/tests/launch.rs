//! `honk launch` against a scripted honkd, the pigeon stub, and a fake
//! session-tags.

mod support;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::StatusCode;
use futures::{SinkExt, StreamExt};
use honk::launch::{AttachSettings, LaunchError, LaunchOpts, TagRequest, Timeouts, run};
use honk::pigeon::PigeonConfig;
use serde_json::{Value, json};
use support::pigeon_stub::{Behaviour, StubPigeon};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::protocol::Message;

const SID: &str = "20261104_9";

#[derive(Clone)]
enum PromptReply {
    /// honkd's synthesized user_message_chunk carrying our client_req_id.
    Echo,
    /// An echo for someone else's prompt, then nothing.
    ForeignEcho,
    /// An immediate JSON-RPC error.
    Error(&'static str),
    /// Nothing at all.
    Silent,
}

#[derive(Clone)]
struct Script {
    /// `_meta.honk.swarm` on the session/new reply; `None` omits it.
    swarm_meta: Option<Value>,
    /// Reply to `_honk/mcp/enable` (the whole frame minus id/jsonrpc).
    enable: Value,
    prompt: PromptReply,
    model_error: Option<&'static str>,
    provider_error: Option<&'static str>,
    model_delay: Option<Duration>,
    effort_error: Option<&'static str>,
    model_list: Option<Value>,
}

impl Default for Script {
    fn default() -> Self {
        Self {
            swarm_meta: Some(json!({"enabled": true})),
            enable: json!({"result": {"results": [{"name": "swarm", "ok": true}]}}),
            prompt: PromptReply::Echo,
            model_error: None,
            provider_error: None,
            model_delay: None,
            effort_error: None,
            model_list: None,
        }
    }
}

#[derive(Clone, Debug)]
struct Req {
    method: String,
    params: Value,
    /// What the fake session-tags had logged when this request arrived.
    tags_log_then: String,
    /// How many pigeon requests had arrived when this request arrived.
    pigeon_seen_then: usize,
}

struct FakeHonkd {
    url: String,
    reqs: Arc<Mutex<Vec<Req>>>,
    /// Set once the client closed the socket.
    closed: Arc<Mutex<bool>>,
    /// Push unsolicited server frames to the connected viewer.
    push_tx: tokio::sync::mpsc::UnboundedSender<Value>,
}

async fn fake_honkd(script: Script, tags_log: PathBuf, pigeon: Arc<StubPigeon>) -> FakeHonkd {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/acp", listener.local_addr().unwrap());
    let reqs = Arc::new(Mutex::new(Vec::new()));
    let closed = Arc::new(Mutex::new(false));
    let (push_tx, mut push_rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let (r, c) = (reqs.clone(), closed.clone());
    tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        loop {
            let msg = tokio::select! {
                pushed = push_rx.recv() => {
                    if let Some(mut f) = pushed {
                        f["jsonrpc"] = json!("2.0");
                        if ws.send(Message::Text(f.to_string().into())).await.is_err() {
                            break;
                        }
                    }
                    continue;
                }
                incoming = ws.next() => match incoming {
                    Some(Ok(m)) => m,
                    _ => break,
                }
            };
            let Message::Text(t) = msg else {
                if matches!(msg, Message::Close(_)) {
                    break;
                }
                continue;
            };
            let v: Value = serde_json::from_str(&t).unwrap();
            let method = v["method"].as_str().unwrap_or("").to_string();
            let id = v["id"].clone();
            r.lock().unwrap().push(Req {
                method: method.clone(),
                params: v["params"].clone(),
                tags_log_then: std::fs::read_to_string(&tags_log).unwrap_or_default(),
                pigeon_seen_then: pigeon.seen().len(),
            });
            let mut out: Vec<Value> = Vec::new();
            match method.as_str() {
                "initialize" => out.push(json!({"id": id, "result": {"protocolVersion": 1}})),
                "session/new" => {
                    let mut res = json!({"sessionId": SID});
                    if let Some(m) = &script.swarm_meta {
                        res["_meta"] = json!({"honk": {"swarm": m}});
                    }
                    out.push(json!({"id": id, "result": res}));
                }
                "_honk/mcp/enable" => {
                    let mut f = script.enable.clone();
                    f["id"] = id;
                    out.push(f);
                }
                "_honk/model/list" => {
                    if let Some(list) = &script.model_list {
                        let mut f = list.clone();
                        f["id"] = id;
                        out.push(f);
                    } else {
                        out.push(json!({"id": id, "error": {"code": -32601, "message": "Method not found"}}));
                    }
                }
                "_goose/unstable/session/rename" => out.push(json!({"id": id, "result": {}})),
                "session/set_config_option" => {
                    let config_id = v["params"]["configId"].as_str();
                    if config_id == Some("model")
                        && let Some(d) = script.model_delay
                    {
                        tokio::time::sleep(d).await;
                    }
                    let err = match config_id {
                        Some("provider") => script.provider_error,
                        Some("model") => script.model_error,
                        Some("thinking_effort") => script.effort_error,
                        _ => None,
                    };
                    if let Some(err) = err {
                        out.push(json!({"id": id, "error": {"code": -32602, "message": err}}));
                    } else {
                        out.push(json!({"id": id, "result": {"configOptions": []}}));
                    }
                }
                "session/prompt" => {
                    let crid = v["params"]["_meta"]["honk"]["client_req_id"]
                        .as_str()
                        .unwrap()
                        .to_string();
                    let echo = |crid: &str| {
                        json!({"method": "session/update", "params": {"sessionId": SID, "update": {
                            "sessionUpdate": "user_message_chunk", "messageId": format!("synth_{crid}"),
                            "content": {"type": "text", "text": "x"},
                            "_meta": {"honk": {"source": {"client_req_id": crid}}}}}})
                    };
                    match &script.prompt {
                        PromptReply::Echo => out.push(echo(&crid)),
                        PromptReply::ForeignEcho => out.push(echo("someone-else")),
                        PromptReply::Error(m) => {
                            out.push(json!({"id": id, "error": {"code": -32000, "message": m}}))
                        }
                        PromptReply::Silent => {}
                    }
                }
                _ => out.push(json!({"id": id, "error": {"code": -32601, "message": "nope"}})),
            }
            for mut f in out {
                f["jsonrpc"] = json!("2.0");
                if ws.send(Message::Text(f.to_string().into())).await.is_err() {
                    break;
                }
            }
        }
        *c.lock().unwrap() = true;
    });
    FakeHonkd {
        url,
        reqs,
        closed,
        push_tx,
    }
}

/// A session-tags that logs `$1 $2 ...` per call and answers `which` with
/// `which_line`; `set_exit` non-zero makes `set` fail.
fn fake_tags(dir: &Path, which_line: &str, set_exit: i32) -> (String, PathBuf) {
    use std::io::Write;
    let log = dir.join("tags.log");
    let bin = dir.join("session-tags");
    let body = format!(
        r#"#!/bin/sh
echo "$*" >> '{log}'
if [ "$1" = which ]; then printf '{which_line}\n'; exit 0; fi
if [ "$1" = set ]; then
  if [ {set_exit} -ne 0 ]; then echo 'error: tags.db is locked' >&2; exit {set_exit}; fi
  echo "Tagged session '$4' as '$3'"
fi
"#,
        log = log.display()
    );
    // Written from a child process (see octags tests: avoids ETXTBSY).
    let mut child = std::process::Command::new("/bin/sh")
        .args(["-c", "cat > \"$1\" && chmod 755 \"$1\"", "sh"])
        .arg(&bin)
        .stdin(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(body.as_bytes())
        .unwrap();
    assert!(child.wait().unwrap().success());
    (bin.to_string_lossy().into_owned(), log)
}

struct Rig {
    _tmp: tempfile::TempDir,
    dir: PathBuf,
    tags_bin: String,
    tags_log: PathBuf,
    pigeon: Arc<StubPigeon>,
    honkd: FakeHonkd,
}

async fn rig(script: Script, pigeon: Behaviour, which_line: &str, set_exit: i32) -> Rig {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().canonicalize().unwrap();
    let (tags_bin, tags_log) = fake_tags(&dir, which_line, set_exit);
    let pigeon = Arc::new(StubPigeon::start(pigeon).await);
    let honkd = fake_honkd(script, tags_log.clone(), pigeon.clone()).await;
    Rig {
        _tmp: tmp,
        dir,
        tags_bin,
        tags_log,
        pigeon,
        honkd,
    }
}

fn opts(r: &Rig, tag: TagRequest, launcher: Option<&str>, title: Option<&str>) -> LaunchOpts {
    LaunchOpts {
        dir: r.dir.clone(),
        prompt: "do the thing".into(),
        title: title.map(str::to_string),
        model: None,
        default_model_cmd: None,
        effort: None,
        tag,
        launcher: launcher.map(str::to_string),
        tags_bin: r.tags_bin.clone(),
        honk_url: r.honkd.url.clone(),
        secret: "honkd-secret".into(),
        pigeon: PigeonConfig {
            url: r.pigeon.url.clone(),
            token: Some("ptok".into()),
        },
        timeouts: Timeouts {
            prompt_confirm: Duration::from_secs(2),
            ..Timeouts::default()
        },
        attach: None,
        attach_skip_reason: None,
    }
}

fn methods(r: &Rig) -> Vec<String> {
    r.honkd
        .reqs
        .lock()
        .unwrap()
        .iter()
        .map(|q| q.method.clone())
        .collect()
}

fn tags_log(r: &Rig) -> String {
    std::fs::read_to_string(&r.tags_log).unwrap_or_default()
}

async fn wait_closed(r: &Rig) {
    for _ in 0..100 {
        if *r.honkd.closed.lock().unwrap() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("launch did not disconnect from honkd");
}

#[tokio::test]
async fn happy_path_tags_registers_then_prompts_and_disconnects() {
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let out = run(&opts(
        &r,
        TagRequest::Explicit("Honk".into()),
        Some("ses_launcher"),
        Some("Fix the thing"),
    ))
    .await
    .expect("launch");

    assert_eq!(out.native, SID);
    assert_eq!(out.gse.as_deref(), Some("gse_test"));
    assert_eq!(out.tag.as_deref(), Some("honk"), "session-tags lowercases");
    assert_eq!(
        out.line(),
        "native=20261104_9 gse=gse_test tag=honk prompt=ok"
    );

    assert_eq!(
        methods(&r),
        [
            "initialize",
            "session/new",
            "_goose/unstable/session/rename",
        ],
        "swarm was on at session/new, so no explicit enable; first prompt goes via pigeon"
    );
    let reqs = r.honkd.reqs.lock().unwrap().clone();
    assert_eq!(reqs[1].params["cwd"], json!(r.dir.to_string_lossy()));
    assert!(
        reqs[1].params.pointer("/_meta/honk/swarm").is_none(),
        "never opts out of swarm"
    );
    assert_eq!(
        reqs[2].params,
        json!({"sessionId": SID, "title": "Fix the thing"})
    );

    // Explicit tag wins: no `which` for the launcher.
    assert_eq!(tags_log(&r), format!("set -- Honk goose:{SID}\n"));

    let seen = r.pigeon.seen();
    assert_eq!(seen.len(), 4, "{seen:?}");
    assert_eq!(seen[0].path, "/sessions", "preflight checks pigeon first");
    assert_eq!(seen[0].auth.as_deref(), Some("Bearer ptok"));
    let seen = &seen[1..];
    assert_eq!(seen[0].path, "/goose/sessions");
    assert_eq!(seen[0].auth.as_deref(), Some("Bearer ptok"));
    assert_eq!(seen[0].body["session_id"], SID);
    assert_eq!(seen[0].body["endpoint"], r.honkd.url.as_str());
    assert_eq!(seen[0].body["auth_token"], "honkd-secret");
    assert_eq!(seen[0].body["cwd"], json!(r.dir.to_string_lossy()));
    assert_eq!(seen[1].path, "/stop");
    assert_eq!(seen[1].body["session_id"], "gse_test");
    assert_eq!(seen[1].body["title"], "Fix the thing");
    assert_eq!(seen[2].path, "/goose/sessions/gse_test/prompt");
    assert_eq!(seen[2].auth.as_deref(), Some("Bearer ptok"));
    assert!(seen[2].origin.is_none(), "must not send Origin header");
    assert!(
        seen[2]
            .content_type
            .as_deref()
            .is_some_and(|c| c.starts_with("application/json")),
        "must send application/json: {:?}",
        seen[2].content_type
    );
    assert_eq!(seen[2].body["prompt"], "do the thing");
    let cid = seen[2].body["client_id"].as_str().expect("client_id");
    assert!(!cid.is_empty() && cid.len() <= 128 && !cid.chars().any(char::is_control));

    wait_closed(&r).await;
}

#[tokio::test]
async fn swarm_not_reported_by_honkd_is_enabled_explicitly() {
    let script = Script {
        swarm_meta: None,
        ..Script::default()
    };
    let r = rig(script, Behaviour::default(), "", 0).await;
    run(&opts(&r, TagRequest::Off, None, None))
        .await
        .expect("launch");
    assert_eq!(
        methods(&r),
        ["initialize", "session/new", "_honk/mcp/enable"]
    );
    let reqs = r.honkd.reqs.lock().unwrap().clone();
    assert_eq!(
        reqs[2].params,
        json!({"sessionId": SID, "names": ["swarm"]})
    );
    assert_eq!(tags_log(&r), "", "--tag auto runs no session-tags at all");
}

#[tokio::test]
async fn swarm_failure_is_partial_and_nothing_else_happens() {
    let script = Script {
        swarm_meta: Some(json!({"error": {"code": -32601, "message": "MCP not configured"}})),
        enable: json!({"error": {"code": -32601, "message": "MCP catalog not configured"}}),
        ..Script::default()
    };
    let r = rig(script, Behaviour::default(), "", 0).await;
    let err = run(&opts(&r, TagRequest::Explicit("honk".into()), None, None))
        .await
        .unwrap_err();
    assert_eq!(err.exit_code(), 3);
    let LaunchError::Partial { launched, error } = err else {
        panic!("expected partial")
    };
    assert_eq!(
        launched.line(),
        format!("native={SID} gse=- tag=- prompt=no")
    );
    let msg = format!("{error:#}");
    assert!(msg.contains("swarm tools are not on"), "{msg}");
    assert!(msg.contains("MCP not configured"), "{msg}");
    assert!(!methods(&r).contains(&"session/prompt".to_string()));
    assert_eq!(r.pigeon.seen().len(), 1, "only the preflight");
    assert_eq!(tags_log(&r), "");
}

#[tokio::test]
async fn tag_failure_still_registers_and_prompts_but_exits_3() {
    let r = rig(Script::default(), Behaviour::default(), "", 1).await;
    let err = run(&opts(&r, TagRequest::Explicit("honk".into()), None, None))
        .await
        .unwrap_err();
    assert_eq!(err.exit_code(), 3);
    let LaunchError::Partial { launched, error } = err else {
        panic!("expected partial")
    };
    assert_eq!(
        launched.line(),
        format!("native={SID} gse=gse_test tag=- prompt=ok")
    );
    let msg = format!("{error:#}");
    assert!(msg.contains("tagging failed"), "{msg}");
    assert!(msg.contains("tags.db is locked"), "{msg}");
    assert_eq!(
        r.pigeon.seen().len(),
        4,
        "preflight, register, announce, prompt"
    );
    assert_eq!(r.pigeon.seen()[3].path, "/goose/sessions/gse_test/prompt");
}

#[tokio::test]
async fn pigeon_refusal_is_partial_and_unprompted() {
    let pigeon = Behaviour {
        register: (StatusCode::CONFLICT, json!({"error": "already exists"})),
        ..Behaviour::default()
    };
    let r = rig(Script::default(), pigeon, "", 0).await;
    let err = run(&opts(&r, TagRequest::Explicit("honk".into()), None, None))
        .await
        .unwrap_err();
    let LaunchError::Partial { launched, error } = err else {
        panic!("expected partial")
    };
    assert_eq!(
        launched.line(),
        format!("native={SID} gse=- tag=honk prompt=no")
    );
    assert!(format!("{error:#}").contains("registering with pigeon failed"));
    assert!(!methods(&r).contains(&"session/prompt".to_string()));
}

#[tokio::test]
async fn announce_failure_is_partial_with_the_gse_id() {
    let pigeon = Behaviour {
        stop: (StatusCode::INTERNAL_SERVER_ERROR, json!({"error": "boom"})),
        ..Behaviour::default()
    };
    let r = rig(Script::default(), pigeon, "", 0).await;
    let err = run(&opts(&r, TagRequest::Off, None, None))
        .await
        .unwrap_err();
    let LaunchError::Partial { launched, .. } = err else {
        panic!("expected partial")
    };
    assert_eq!(launched.gse.as_deref(), Some("gse_test"));
    assert!(!methods(&r).contains(&"session/prompt".to_string()));
}

#[tokio::test]
async fn prompt_refused_is_partial() {
    let script = Script {
        prompt: PromptReply::Error("busy"),
        ..Script::default()
    };
    let r = rig(script, Behaviour::older_pigeon(), "", 0).await;
    let err = run(&opts(&r, TagRequest::Off, None, None))
        .await
        .unwrap_err();
    let LaunchError::Partial { launched, error } = err else {
        panic!("expected partial")
    };
    assert_eq!(
        launched.line(),
        format!("native={SID} gse=gse_test tag=- prompt=no")
    );
    assert!(format!("{error:#}").contains("session/prompt refused: busy"));
    assert_eq!(launched.prompt, honk::launch::PromptState::No);
}

#[tokio::test]
async fn unconfirmed_prompt_is_partial_and_ignores_foreign_echoes() {
    for reply in [PromptReply::Silent, PromptReply::ForeignEcho] {
        let script = Script {
            prompt: reply,
            ..Script::default()
        };
        let r = rig(script, Behaviour::older_pigeon(), "", 0).await;
        let err = run(&opts(&r, TagRequest::Off, None, None))
            .await
            .unwrap_err();
        assert_eq!(err.exit_code(), 4);
        let LaunchError::Partial { launched, error } = err else {
            panic!("expected partial")
        };
        assert_eq!(
            launched.line(),
            format!("native={SID} gse=gse_test tag=- prompt=unknown")
        );
        let msg = format!("{error:#}");
        assert!(msg.contains("had not started the turn"), "{msg}");
        assert!(msg.contains("Do not relaunch"), "{msg}");
    }
}

#[tokio::test]
async fn inherits_the_launchers_tag() {
    let r = rig(
        Script::default(),
        Behaviour::default(),
        "billing\\tmanual\\tses_root\\tsession",
        0,
    )
    .await;
    let out = run(&opts(&r, TagRequest::Inherit, Some("ses_parent"), None))
        .await
        .expect("launch");
    assert_eq!(out.tag.as_deref(), Some("billing"));
    assert_eq!(
        tags_log(&r),
        format!("which -- ses_parent\nset -- billing goose:{SID}\n")
    );
}

#[tokio::test]
async fn no_launcher_and_no_tag_means_untagged() {
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let out = run(&opts(&r, TagRequest::Inherit, None, None))
        .await
        .expect("launch");
    assert_eq!(out.tag, None);
    assert_eq!(tags_log(&r), "");
}

#[tokio::test]
async fn launcher_without_a_session_tag_means_untagged() {
    let r = rig(
        Script::default(),
        Behaviour::default(),
        "auto:honk\\tdir\\t\\tauto",
        0,
    )
    .await;
    let out = run(&opts(
        &r,
        TagRequest::Inherit,
        Some("goose:20261104_1"),
        None,
    ))
    .await
    .expect("launch");
    assert_eq!(out.tag, None);
    assert_eq!(tags_log(&r), "which -- goose:20261104_1\n");
}

fn coordinator_rows() -> Value {
    json!({"ok": true, "sessions": [
        {"session_id": "gse_other", "backend_kind": "goose-acp", "backend_session_id": "20261021_39",
         "bound_topic_key": "stallwatch:lgtm"},
        {"session_id": "gse_coord", "backend_kind": "goose-acp", "backend_session_id": "20261021_40",
         "bound_topic_key": "stallwatch:honk"},
        {"session_id": "gse_worker", "backend_kind": "goose-acp", "backend_session_id": "20261104_2",
         "bound_topic_key": null}
    ]})
}

#[tokio::test]
async fn coordinator_launcher_gives_its_program_tag() {
    let pigeon = Behaviour {
        sessions: coordinator_rows(),
        ..Behaviour::default()
    };
    // Its own tag would be stall-watcher-runs; `which` must not even be asked.
    let r = rig(
        Script::default(),
        pigeon,
        "stall-watcher-runs\\tmanual\\tgoose:20261021_40\\tsession",
        0,
    )
    .await;
    let out = run(&opts(
        &r,
        TagRequest::Inherit,
        Some("goose:20261021_40"),
        None,
    ))
    .await
    .expect("launch");
    assert_eq!(out.tag.as_deref(), Some("honk"));
    assert_eq!(tags_log(&r), format!("set -- honk goose:{SID}\n"));
}

#[tokio::test]
async fn coordinator_tag_without_a_bound_program_creates_nothing() {
    for sessions in [
        // A pigeon that does not report bound topics at all.
        json!({"ok": true, "sessions": [
            {"session_id": "gse_coord", "backend_kind": "goose-acp", "backend_session_id": "20261021_40"}
        ]}),
        // One that does, with no program bound to this launcher.
        coordinator_rows(),
    ] {
        let pigeon = Behaviour {
            sessions,
            ..Behaviour::default()
        };
        let r = rig(
            Script::default(),
            pigeon,
            "stall-watcher-runs\\tmanual\\tgoose:20261104_5\\tsession",
            0,
        )
        .await;
        let err = run(&opts(
            &r,
            TagRequest::Inherit,
            Some("goose:20261104_5"),
            None,
        ))
        .await
        .unwrap_err();
        assert_eq!(err.exit_code(), 1);
        let LaunchError::NotCreated(e) = err else {
            panic!("expected not-created")
        };
        let msg = format!("{e:#}");
        assert!(
            msg.contains("stall-watcher-runs") && msg.contains("pass --tag"),
            "{msg}"
        );
        assert!(methods(&r).is_empty(), "honkd never contacted");
    }
}

#[tokio::test]
async fn undecidable_inheritance_creates_nothing() {
    // session-tags missing.
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let mut o = opts(&r, TagRequest::Inherit, Some("ses_parent"), None);
    o.tags_bin = r.dir.join("nope").to_string_lossy().into_owned();
    let err = run(&o).await.unwrap_err();
    assert_eq!(err.exit_code(), 1);
    assert!(
        format!(
            "{:#}",
            match err {
                LaunchError::NotCreated(e) => e,
                _ => panic!(),
            }
        )
        .contains("not found")
    );
    assert!(methods(&r).is_empty());

    // pigeon unreachable: cannot tell whether the launcher is a coordinator.
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let mut o = opts(&r, TagRequest::Inherit, Some("ses_parent"), None);
    o.pigeon.url = "http://127.0.0.1:1".into();
    let err = run(&o).await.unwrap_err();
    assert_eq!(err.exit_code(), 1);
    assert!(methods(&r).is_empty());
}

#[tokio::test]
async fn preflight_failures_create_nothing_even_with_an_explicit_tag() {
    // pigeon refusing our token.
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let mut o = opts(&r, TagRequest::Explicit("honk".into()), None, None);
    o.pigeon.url = "http://127.0.0.1:1".into();
    let err = run(&o).await.unwrap_err();
    assert_eq!(err.exit_code(), 1);
    let LaunchError::NotCreated(e) = err else {
        panic!()
    };
    assert!(
        format!("{e:#}").contains("pigeon preflight failed"),
        "{e:#}"
    );
    assert!(methods(&r).is_empty());

    // session-tags missing while a tag is wanted.
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let mut o = opts(&r, TagRequest::Explicit("honk".into()), None, None);
    o.tags_bin = r.dir.join("nope").to_string_lossy().into_owned();
    let err = run(&o).await.unwrap_err();
    assert_eq!(err.exit_code(), 1);
    assert!(methods(&r).is_empty());

    // ...but not needed for --tag auto.
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let mut o = opts(&r, TagRequest::Off, None, None);
    o.tags_bin = r.dir.join("nope").to_string_lossy().into_owned();
    run(&o).await.expect("launch");
}

fn make_fake_auto_attach(dir: &Path, record_path: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let script_path = dir.join("fake-oc-auto-attach.sh");
    let script = format!(
        "#!/bin/sh\n\
         tmp=\"{}.tmp$$\"\n\
         {{\n\
           echo \"ARGS:$*\"\n\
           echo \"{}:${{{}-ABSENT}}\"\n\
           echo \"{}:${{{}-ABSENT}}\"\n\
         }} > \"$tmp\"\n\
         mv \"$tmp\" \"{}\"\n",
        record_path.display(),
        honk::octags::OPENCODE_SESSION_ID_ENV,
        honk::octags::OPENCODE_SESSION_ID_ENV,
        honk::octags::AGENT_SESSION_ID_ENV,
        honk::octags::AGENT_SESSION_ID_ENV,
        record_path.display(),
    );
    std::fs::write(&script_path, script).unwrap();
    std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    script_path
}

async fn wait_for_record(path: &Path) -> Option<String> {
    for _ in 0..100 {
        if let Ok(c) = std::fs::read_to_string(path)
            && !c.trim().is_empty()
        {
            return Some(c);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    None
}

#[tokio::test]
async fn auto_attach_none_spawns_nothing() {
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let temp = tempfile::tempdir().unwrap();
    let record_path = temp.path().join("record.txt");
    let _script_path = make_fake_auto_attach(temp.path(), &record_path);

    let mut o = opts(&r, TagRequest::Off, None, None);
    o.attach = None;

    let out = run(&o).await.expect("launch");
    assert_eq!(out.native, SID);

    assert!(
        !record_path.exists(),
        "record file should not exist when attach: None"
    );
}

#[tokio::test]
async fn auto_attach_prompt_refused_spawns_nothing() {
    let script = Script {
        prompt: PromptReply::Error("busy"),
        ..Script::default()
    };
    let r = rig(script, Behaviour::older_pigeon(), "", 0).await;
    let temp = tempfile::tempdir().unwrap();
    let record_path = temp.path().join("record.txt");
    let log_path = temp.path().join("attach.log");
    let script_path = make_fake_auto_attach(temp.path(), &record_path);

    let mut o = opts(&r, TagRequest::Off, None, None);
    o.attach = Some(AttachSettings {
        bin: script_path.to_string_lossy().into_owned(),
        tmux_session: None,
        log_file: log_path,
    });

    let err = run(&o).await.unwrap_err();
    let LaunchError::Partial { launched, .. } = err else {
        panic!("expected partial error")
    };
    assert_eq!(launched.prompt, honk::launch::PromptState::No);

    assert!(
        !record_path.exists(),
        "record file should not exist when prompt was refused"
    );
}

#[tokio::test]
async fn auto_attach_tag_failure_partial_still_spawns() {
    let r = rig(Script::default(), Behaviour::default(), "", 1).await;
    let temp = tempfile::tempdir().unwrap();
    let record_path = temp.path().join("record.txt");
    let log_path = temp.path().join("attach.log");
    let script_path = make_fake_auto_attach(temp.path(), &record_path);

    let mut o = opts(&r, TagRequest::Explicit("honk".into()), None, None);
    o.attach = Some(AttachSettings {
        bin: script_path.to_string_lossy().into_owned(),
        tmux_session: None,
        log_file: log_path,
    });

    let err = run(&o).await.unwrap_err();
    let LaunchError::Partial { launched, .. } = err else {
        panic!("expected partial error on tag failure")
    };
    assert_eq!(launched.prompt, honk::launch::PromptState::Ok);

    let recorded = wait_for_record(&record_path)
        .await
        .expect("fake oc-auto-attach should have run even on tag failure");
    assert!(recorded.contains(&format!("ARGS:goose:{SID}")));
}

#[tokio::test]
async fn auto_attach_prompt_unknown_still_spawns() {
    let script = Script {
        prompt: PromptReply::Silent,
        ..Script::default()
    };
    let r = rig(script, Behaviour::older_pigeon(), "", 0).await;
    let temp = tempfile::tempdir().unwrap();
    let record_path = temp.path().join("record.txt");
    let log_path = temp.path().join("attach.log");
    let script_path = make_fake_auto_attach(temp.path(), &record_path);

    let mut o = opts(&r, TagRequest::Off, None, None);
    o.attach = Some(AttachSettings {
        bin: script_path.to_string_lossy().into_owned(),
        tmux_session: None,
        log_file: log_path,
    });

    let err = run(&o).await.unwrap_err();
    let LaunchError::Partial { launched, .. } = err else {
        panic!("expected partial error on silent prompt")
    };
    assert_eq!(launched.prompt, honk::launch::PromptState::Unknown);

    let recorded = wait_for_record(&record_path)
        .await
        .expect("fake oc-auto-attach should have run on prompt unknown");
    assert!(recorded.contains(&format!("ARGS:goose:{SID}")));
}

#[tokio::test]
async fn launch_with_model_sets_config_option_before_prompt() {
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let mut o = opts(&r, TagRequest::Off, None, Some("Fix the thing"));
    o.model = Some("gemini-3.8-flash".into());
    let out = run(&o).await.expect("launch");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);

    assert_eq!(
        methods(&r),
        [
            "initialize",
            "session/new",
            "_goose/unstable/session/rename",
            "_honk/model/list",
            "session/set_config_option",
        ],
        "set_config_option must be called after rename and before prompt"
    );
    let reqs = r.honkd.reqs.lock().unwrap().clone();
    let m = &reqs[4];
    assert_eq!(
        m.params,
        json!({
            "sessionId": SID,
            "configId": "model",
            "value": "gemini-3.8-flash",
        })
    );
}

#[tokio::test]
async fn launch_with_model_failure_aborts_before_prompt() {
    let script = Script {
        model_error: Some("unknown model"),
        ..Script::default()
    };
    let r = rig(script, Behaviour::default(), "", 0).await;
    let mut o = opts(&r, TagRequest::Off, None, None);
    o.model = Some("bad-model".into());
    let err = run(&o).await.unwrap_err();
    assert_eq!(err.exit_code(), honk::launch::EXIT_PARTIAL);
    let LaunchError::Partial { launched, error } = err else {
        panic!("expected partial error");
    };
    assert_eq!(launched.native, SID);
    assert_eq!(launched.prompt, honk::launch::PromptState::No);
    let msg = format!("{error:#}");
    assert!(
        msg.contains("setting the model failed"),
        "error must mention setting the model failed: {msg}"
    );
    assert!(
        msg.contains("unknown model"),
        "error must contain upstream message: {msg}"
    );

    assert_eq!(
        methods(&r),
        [
            "initialize",
            "session/new",
            "_honk/model/list",
            "session/set_config_option",
        ],
        "prompt must not be sent if set_config_option fails"
    );
}

#[tokio::test]
async fn launch_with_effort_sets_config_option_before_prompt() {
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let mut o = opts(&r, TagRequest::Off, None, Some("Fix the thing"));
    o.effort = Some("medium".into());
    let out = run(&o).await.expect("launch");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);

    assert_eq!(
        methods(&r),
        [
            "initialize",
            "session/new",
            "_goose/unstable/session/rename",
            "session/set_config_option",
        ],
        "set_config_option must be called after rename and before prompt"
    );
    let reqs = r.honkd.reqs.lock().unwrap().clone();
    let m = &reqs[3];
    assert_eq!(
        m.params,
        json!({
            "sessionId": SID,
            "configId": "thinking_effort",
            "value": "medium",
        })
    );
}

#[tokio::test]
async fn launch_with_model_and_effort_orders_effort_after_model() {
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let mut o = opts(&r, TagRequest::Off, None, Some("Fix the thing"));
    o.model = Some("gemini-3.8-flash".into());
    o.effort = Some("medium".into());
    let out = run(&o).await.expect("launch");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);

    assert_eq!(
        methods(&r),
        [
            "initialize",
            "session/new",
            "_goose/unstable/session/rename",
            "_honk/model/list",
            "session/set_config_option",
            "session/set_config_option",
        ],
        "both set_config_option calls must be before prompt, with effort after model"
    );
    let reqs = r.honkd.reqs.lock().unwrap().clone();
    let model_req = &reqs[4];
    assert_eq!(
        model_req.params,
        json!({
            "sessionId": SID,
            "configId": "model",
            "value": "gemini-3.8-flash",
        })
    );
    let effort_req = &reqs[5];
    assert_eq!(
        effort_req.params,
        json!({
            "sessionId": SID,
            "configId": "thinking_effort",
            "value": "medium",
        })
    );
}

#[tokio::test]
async fn launch_without_effort_sends_no_thinking_effort() {
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let o = opts(&r, TagRequest::Off, None, Some("Fix the thing"));
    let out = run(&o).await.expect("launch");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);

    let reqs = r.honkd.reqs.lock().unwrap().clone();
    let effort_calls = reqs
        .iter()
        .filter(|req| {
            req.method == "session/set_config_option"
                && req.params.get("configId").and_then(Value::as_str) == Some("thinking_effort")
        })
        .count();
    assert_eq!(
        effort_calls, 0,
        "launch without --effort must send no thinking_effort option"
    );
}

#[tokio::test]
async fn launch_with_effort_failure_aborts_before_prompt() {
    let script = Script {
        effort_error: Some("unsupported thinking effort"),
        ..Script::default()
    };
    let r = rig(script, Behaviour::default(), "", 0).await;
    let mut o = opts(&r, TagRequest::Off, None, None);
    o.effort = Some("high".into());
    let err = run(&o).await.unwrap_err();
    assert_eq!(err.exit_code(), honk::launch::EXIT_PARTIAL);
    let LaunchError::Partial { launched, error } = err else {
        panic!("expected partial error");
    };
    assert_eq!(launched.native, SID);
    assert_eq!(launched.prompt, honk::launch::PromptState::No);
    let msg = format!("{error:#}");
    assert!(
        msg.contains("setting the thinking effort failed"),
        "error must mention setting the thinking effort failed: {msg}"
    );
    assert!(
        msg.contains("unsupported thinking effort"),
        "error must contain upstream message: {msg}"
    );

    assert_eq!(
        methods(&r),
        ["initialize", "session/new", "session/set_config_option",],
        "prompt must not be sent if setting effort fails"
    );
}

#[tokio::test]
async fn launch_with_model_refuses_id_not_in_honkd_list() {
    let script = Script {
        model_list: Some(json!({
            "result": {
                "models": [
                    {"id": "claude-opus-5-5"}
                ]
            }
        })),
        ..Script::default()
    };
    let r = rig(script, Behaviour::default(), "", 0).await;
    let mut o = opts(&r, TagRequest::Off, None, None);
    o.model = Some("typo-model".into());
    let err = run(&o).await.unwrap_err();
    assert_eq!(err.exit_code(), honk::launch::EXIT_PARTIAL);
    let LaunchError::Partial { launched, error } = err else {
        panic!("expected partial error");
    };
    assert_eq!(launched.native, SID);
    assert_eq!(launched.prompt, honk::launch::PromptState::No);
    let msg = format!("{error:#}");
    assert!(
        msg.contains("setting the model failed"),
        "error must mention setting the model failed: {msg}"
    );
    assert!(
        msg.contains(
            "typo-model is not in honkd's model list (configured via honkd --models-file)"
        ),
        "error must contain honkd list message: {msg}"
    );
    assert_eq!(
        methods(&r),
        ["initialize", "session/new", "_honk/model/list"],
        "set_config_option and prompt must not be called when model check fails"
    );
}

#[tokio::test]
async fn launch_with_model_skips_check_on_empty_list() {
    let script = Script {
        model_list: Some(json!({
            "result": {
                "models": []
            }
        })),
        ..Script::default()
    };
    let r = rig(script, Behaviour::default(), "", 0).await;
    let mut o = opts(&r, TagRequest::Off, None, None);
    o.model = Some("custom-model".into());
    let out = run(&o).await.expect("launch");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);
    assert_eq!(
        methods(&r),
        [
            "initialize",
            "session/new",
            "_honk/model/list",
            "session/set_config_option",
        ]
    );
}

#[tokio::test]
async fn launch_with_model_skips_check_on_other_error_with_warning() {
    let script = Script {
        model_list: Some(json!({
            "error": { "code": -32603, "message": "internal error listing models" }
        })),
        ..Script::default()
    };
    let r = rig(script, Behaviour::default(), "", 0).await;
    let mut o = opts(&r, TagRequest::Off, None, None);
    o.model = Some("custom-model".into());
    let out = run(&o).await.expect("launch");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);
    assert_eq!(
        methods(&r),
        [
            "initialize",
            "session/new",
            "_honk/model/list",
            "session/set_config_option",
        ]
    );
}

fn make_hook_script(dir: &Path, name: &str, body: &str) -> PathBuf {
    use std::io::Write;
    let bin = dir.join(name);
    let mut child = std::process::Command::new("/bin/sh")
        .args(["-c", "cat > \"$1\" && chmod 755 \"$1\"", "sh"])
        .arg(&bin)
        .stdin(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(body.as_bytes())
        .unwrap();
    assert!(child.wait().unwrap().success());
    bin
}

#[tokio::test]
async fn launch_default_model_hook_resolves_with_tag_and_orders_before_effort() {
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let log_path = r.dir.join("hook.log");
    let script_body = format!(
        "#!/bin/sh\necho \"$*\" >> '{}'\necho 'resolved-hook-model'\n",
        log_path.display()
    );
    let hook_bin = make_hook_script(&r.dir, "default_hook.sh", &script_body);

    let mut o = opts(
        &r,
        TagRequest::Explicit("MyFeatureTag".into()),
        None,
        Some("Fix it"),
    );
    o.default_model_cmd = Some(hook_bin);
    o.effort = Some("medium".into());

    let out = run(&o).await.expect("launch");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);

    // Verify hook received lowercased tag
    let log_content = std::fs::read_to_string(&log_path).expect("read hook log");
    assert_eq!(log_content.trim(), "--tag myfeaturetag");

    // Verify ordering: initialize, session/new, rename, _honk/model/list, set_config_option (model), set_config_option (effort)
    assert_eq!(
        methods(&r),
        [
            "initialize",
            "session/new",
            "_goose/unstable/session/rename",
            "_honk/model/list",
            "session/set_config_option",
            "session/set_config_option",
        ]
    );

    let reqs = r.honkd.reqs.lock().unwrap().clone();
    let model_req = &reqs[4];
    assert_eq!(
        model_req.params,
        json!({
            "sessionId": SID,
            "configId": "model",
            "value": "resolved-hook-model",
        })
    );
    let effort_req = &reqs[5];
    assert_eq!(
        effort_req.params,
        json!({
            "sessionId": SID,
            "configId": "thinking_effort",
            "value": "medium",
        })
    );
}

#[tokio::test]
async fn launch_default_model_hook_resolves_when_untagged() {
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let log_path = r.dir.join("hook_args.log");
    let script_body = format!(
        "#!/bin/sh\necho \"arg_count=$#\" >> '{}'\necho 'untagged-model'\n",
        log_path.display()
    );
    let hook_bin = make_hook_script(&r.dir, "untagged_hook.sh", &script_body);

    let mut o = opts(&r, TagRequest::Off, None, None);
    o.default_model_cmd = Some(hook_bin);

    let out = run(&o).await.expect("launch");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);

    let log_content = std::fs::read_to_string(&log_path).expect("read hook log");
    assert_eq!(log_content.trim(), "arg_count=0");

    assert_eq!(
        methods(&r),
        [
            "initialize",
            "session/new",
            "_honk/model/list",
            "session/set_config_option",
        ]
    );

    let reqs = r.honkd.reqs.lock().unwrap().clone();
    let model_req = &reqs[3];
    assert_eq!(
        model_req.params,
        json!({
            "sessionId": SID,
            "configId": "model",
            "value": "untagged-model",
        })
    );
}

#[tokio::test]
async fn launch_explicit_model_does_not_invoke_default_model_hook() {
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let marker_path = r.dir.join("marker.txt");
    let script_body = format!(
        "#!/bin/sh\ntouch '{}'\necho 'hook-model'\n",
        marker_path.display()
    );
    let hook_bin = make_hook_script(&r.dir, "never_run_hook.sh", &script_body);

    let mut o = opts(&r, TagRequest::Off, None, None);
    o.model = Some("explicit-model".into());
    o.default_model_cmd = Some(hook_bin);

    let out = run(&o).await.expect("launch");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);

    assert!(!marker_path.exists(), "hook should not have been executed");

    let reqs = r.honkd.reqs.lock().unwrap().clone();
    let model_req = &reqs[3];
    assert_eq!(
        model_req.params,
        json!({
            "sessionId": SID,
            "configId": "model",
            "value": "explicit-model",
        })
    );
}

#[tokio::test]
async fn launch_default_model_hook_non_zero_exit_fails_open() {
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let fail_hook = make_hook_script(
        &r.dir,
        "fail_hook.sh",
        "#!/bin/sh\necho 'err' >&2\nexit 1\n",
    );
    let mut o = opts(&r, TagRequest::Off, None, None);
    o.default_model_cmd = Some(fail_hook);

    let out = run(&o)
        .await
        .expect("launch succeeds on hook non-zero exit");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);
    assert_eq!(methods(&r), ["initialize", "session/new"]);
}

#[tokio::test]
async fn launch_default_model_hook_missing_binary_fails_open() {
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let mut o = opts(&r, TagRequest::Off, None, None);
    o.default_model_cmd = Some(r.dir.join("nonexistent_hook.sh"));

    let out = run(&o)
        .await
        .expect("launch succeeds on missing hook binary");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);
    assert_eq!(methods(&r), ["initialize", "session/new"]);
}

#[tokio::test]
async fn launch_default_model_hook_timeout_fails_open() {
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let slow = make_hook_script(
        &r.dir,
        "slow.sh",
        "#!/bin/sh\nsleep 10\necho 'slow-model'\n",
    );
    let mut o = opts(&r, TagRequest::Off, None, None);
    o.default_model_cmd = Some(slow);
    o.timeouts.default_model = Duration::from_millis(50);

    let out = run(&o).await.expect("launch succeeds on hook timeout");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);
    assert_eq!(methods(&r), ["initialize", "session/new"]);
}

#[tokio::test]
async fn launch_default_model_hook_empty_output_fails_open() {
    let r = rig(Script::default(), Behaviour::default(), "", 0).await;
    let empty = make_hook_script(&r.dir, "empty.sh", "#!/bin/sh\nexit 0\n");
    let mut o = opts(&r, TagRequest::Off, None, None);
    o.default_model_cmd = Some(empty);

    let out = run(&o).await.expect("launch succeeds on hook empty output");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);
    assert_eq!(methods(&r), ["initialize", "session/new"]);
}

#[tokio::test]
async fn launch_default_model_hook_model_rejected_by_honkd_list_fails_open() {
    let script = Script {
        model_list: Some(json!({
            "result": {
                "models": [
                    { "id": "allowed-model-1" },
                    { "id": "allowed-model-2" }
                ]
            }
        })),
        ..Script::default()
    };
    let r = rig(script, Behaviour::default(), "", 0).await;
    let hook_bin = make_hook_script(
        &r.dir,
        "disallowed.sh",
        "#!/bin/sh\necho 'unlisted-model'\n",
    );

    let mut o = opts(&r, TagRequest::Off, None, None);
    o.default_model_cmd = Some(hook_bin);

    let out = run(&o)
        .await
        .expect("launch succeeds when hook model is rejected");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);

    // Checked model list, but skipped set_config_option and proceeded to prompt via pigeon
    assert_eq!(
        methods(&r),
        ["initialize", "session/new", "_honk/model/list"]
    );
}

#[tokio::test]
async fn launch_default_model_hook_set_config_option_error_fails_open() {
    let script = Script {
        model_error: Some("internal model configuration error"),
        ..Script::default()
    };
    let r = rig(script, Behaviour::default(), "", 0).await;
    let hook_bin = make_hook_script(&r.dir, "err_model.sh", "#!/bin/sh\necho 'failing-model'\n");

    let mut o = opts(&r, TagRequest::Off, None, None);
    o.default_model_cmd = Some(hook_bin);

    let out = run(&o)
        .await
        .expect("launch succeeds when setting hook model returns error");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);

    // Attempted model list and set_config_option, but still continued to prompt via pigeon
    assert_eq!(
        methods(&r),
        [
            "initialize",
            "session/new",
            "_honk/model/list",
            "session/set_config_option",
        ]
    );
}

#[tokio::test]
async fn launch_default_model_hook_set_model_timeout_fails_open() {
    let script = Script {
        model_delay: Some(Duration::from_millis(500)),
        ..Script::default()
    };
    let r = rig(script, Behaviour::default(), "", 0).await;
    let hook_bin = make_hook_script(
        &r.dir,
        "delayed_model.sh",
        "#!/bin/sh\necho 'delayed-model'\n",
    );

    let mut o = opts(&r, TagRequest::Off, None, None);
    o.default_model_cmd = Some(hook_bin);
    o.timeouts.model = Duration::from_millis(150);

    let out = run(&o)
        .await
        .expect("launch succeeds despite set_model timeout");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);

    // Attempted model list and set_config_option, timed out, but still continued to prompt via pigeon
    assert_eq!(
        methods(&r),
        [
            "initialize",
            "session/new",
            "_honk/model/list",
            "session/set_config_option",
        ]
    );
}

#[tokio::test]
async fn launch_with_cross_provider_model_sets_provider_then_model() {
    let script = Script {
        model_list: Some(json!({
            "result": {
                "provider": "gcp_vertex_ai",
                "current": "claude-opus-5-5",
                "models": [
                    { "id": "claude-opus-5-5", "name": "Claude Opus 5.5", "source": "configured", "provider": "gcp_vertex_ai" },
                    { "id": "gpt-6-astra", "name": "GPT-6 Astra", "source": "configured", "provider": "codex_lb" }
                ]
            }
        })),
        ..Script::default()
    };
    let r = rig(script, Behaviour::default(), "", 0).await;
    let mut o = opts(&r, TagRequest::Off, None, Some("Fix the thing"));
    o.model = Some("gpt-6-astra".into());
    let out = run(&o).await.expect("launch");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);

    assert_eq!(
        methods(&r),
        [
            "initialize",
            "session/new",
            "_goose/unstable/session/rename",
            "_honk/model/list",
            "session/set_config_option", // provider
            "session/set_config_option", // model
        ],
        "cross-provider set must call provider set then model set"
    );
    let reqs = r.honkd.reqs.lock().unwrap().clone();
    let prov_req = &reqs[4];
    assert_eq!(
        prov_req.params,
        json!({
            "sessionId": SID,
            "configId": "provider",
            "value": "codex_lb",
        })
    );
    let model_req = &reqs[5];
    assert_eq!(
        model_req.params,
        json!({
            "sessionId": SID,
            "configId": "model",
            "value": "gpt-6-astra",
        })
    );
}

#[tokio::test]
async fn launch_with_cross_provider_model_failure_aborts_before_model_and_prompt() {
    let script = Script {
        provider_error: Some("unknown provider"),
        model_list: Some(json!({
            "result": {
                "provider": "gcp_vertex_ai",
                "current": "claude-opus-5-5",
                "models": [
                    { "id": "gpt-6-astra", "name": "GPT-6 Astra", "source": "configured", "provider": "codex_lb" }
                ]
            }
        })),
        ..Script::default()
    };
    let r = rig(script, Behaviour::default(), "", 0).await;
    let mut o = opts(&r, TagRequest::Off, None, None);
    o.model = Some("gpt-6-astra".into());
    let err = run(&o)
        .await
        .expect_err("launch must fail on provider error");

    match err {
        LaunchError::Partial { error, .. } => {
            let msg = format!("{error:#}");
            assert!(
                msg.contains("setting the model failed"),
                "error must mention setting the model failed: {msg}"
            );
            assert!(
                msg.contains("unknown provider"),
                "error must include honkd's message: {msg}"
            );
        }
        other => panic!("expected Partial error, got {other:?}"),
    }

    assert_eq!(
        methods(&r),
        [
            "initialize",
            "session/new",
            "_honk/model/list",
            "session/set_config_option"
        ],
        "model set and prompt must not be called when provider set fails"
    );
}

#[tokio::test]
async fn launch_default_model_hook_cross_provider_sets_provider_then_model() {
    let script = Script {
        model_list: Some(json!({
            "result": {
                "provider": "gcp_vertex_ai",
                "current": "claude-opus-5-5",
                "models": [
                    { "id": "claude-opus-5-5", "source": "configured", "provider": "gcp_vertex_ai" },
                    { "id": "gpt-6-astra", "source": "configured", "provider": "codex_lb" }
                ]
            }
        })),
        ..Script::default()
    };
    let r = rig(script, Behaviour::default(), "", 0).await;
    let hook_bin = make_hook_script(&r.dir, "astra_hook.sh", "#!/bin/sh\necho 'gpt-6-astra'\n");
    let mut o = opts(&r, TagRequest::Off, None, None);
    o.default_model_cmd = Some(hook_bin);
    let out = run(&o).await.expect("launch");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);
    let reqs = r.honkd.reqs.lock().unwrap().clone();
    let sets: Vec<Value> = reqs
        .iter()
        .filter(|q| q.method == "session/set_config_option")
        .map(|q| q.params.clone())
        .collect();
    assert_eq!(
        sets,
        vec![
            json!({"sessionId": SID, "configId": "provider", "value": "codex_lb"}),
            json!({"sessionId": SID, "configId": "model", "value": "gpt-6-astra"}),
        ]
    );
}

#[tokio::test]
async fn launch_default_model_hook_provider_failure_warns_and_skips_model() {
    let script = Script {
        provider_error: Some("Unknown provider: codex_lb"),
        model_list: Some(json!({
            "result": {
                "provider": "gcp_vertex_ai",
                "current": "claude-opus-5-5",
                "models": [
                    { "id": "gpt-6-astra", "source": "configured", "provider": "codex_lb" }
                ]
            }
        })),
        ..Script::default()
    };
    let r = rig(script, Behaviour::default(), "", 0).await;
    let hook_bin = make_hook_script(&r.dir, "astra_hook2.sh", "#!/bin/sh\necho 'gpt-6-astra'\n");
    let mut o = opts(&r, TagRequest::Off, None, None);
    o.default_model_cmd = Some(hook_bin);
    let out = run(&o).await.expect("launch");
    assert_eq!(out.prompt, honk::launch::PromptState::Ok);
    let reqs = r.honkd.reqs.lock().unwrap().clone();
    let model_sets = reqs
        .iter()
        .filter(|q| q.method == "session/set_config_option" && q.params["configId"] == "model")
        .count();
    assert_eq!(model_sets, 0, "model must not be set on the old provider");
}

#[tokio::test]
async fn older_pigeon_404_not_found_falls_back_to_direct_honkd_prompt() {
    let r = rig(Script::default(), Behaviour::older_pigeon(), "", 0).await;
    let out = run(&opts(&r, TagRequest::Off, None, None))
        .await
        .expect("fallback launch should succeed");

    assert_eq!(
        out.line(),
        format!("native={SID} gse=gse_test tag=- prompt=ok")
    );
    assert_eq!(
        methods(&r),
        ["initialize", "session/new", "session/prompt"],
        "must fall back to direct honkd session/prompt on older pigeon 404"
    );
    let seen = r.pigeon.seen();
    assert_eq!(seen.len(), 4);
    assert_eq!(seen[3].path, "/goose/sessions/gse_test/prompt");
    let reqs = r.honkd.reqs.lock().unwrap().clone();
    let p = &reqs[2];
    assert_eq!(p.method, "session/prompt");
    assert_eq!(
        p.pigeon_seen_then, 4,
        "preflight, register, announce, and failed pigeon prompt all precede fallback"
    );
    assert_eq!(p.tags_log_then, "");
}

#[tokio::test]
async fn pigeon_prompt_404_session_not_found_does_not_fallback() {
    let pigeon = Behaviour {
        goose_prompt: (StatusCode::NOT_FOUND, json!({"error": "session_not_found"})),
        ..Behaviour::default()
    };
    let r = rig(Script::default(), pigeon, "", 0).await;
    let err = run(&opts(&r, TagRequest::Off, None, None))
        .await
        .unwrap_err();

    assert_eq!(err.exit_code(), honk::launch::EXIT_PARTIAL);
    let LaunchError::Partial { launched, error } = err else {
        panic!("expected partial");
    };
    assert_eq!(launched.prompt, honk::launch::PromptState::No);
    assert!(
        format!("{error:#}").contains("session_not_found"),
        "unexpected error: {error:#}"
    );
    assert!(
        !methods(&r).contains(&"session/prompt".to_string()),
        "must not fall back when pigeon explicitly says session_not_found"
    );
}

#[tokio::test]
async fn pigeon_prompt_502_delivery_failed_is_prompt_no() {
    let pigeon = Behaviour {
        goose_prompt: (
            StatusCode::BAD_GATEWAY,
            json!({"error": "delivery_failed", "detail": "honkd refused connection"}),
        ),
        ..Behaviour::default()
    };
    let r = rig(Script::default(), pigeon, "", 0).await;
    let err = run(&opts(&r, TagRequest::Off, None, None))
        .await
        .unwrap_err();

    assert_eq!(err.exit_code(), honk::launch::EXIT_PARTIAL);
    let LaunchError::Partial { launched, error } = err else {
        panic!("expected partial");
    };
    assert_eq!(launched.prompt, honk::launch::PromptState::No);
    assert!(
        format!("{error:#}").contains("delivery_failed"),
        "unexpected error: {error:#}"
    );
}

#[tokio::test]
async fn pigeon_prompt_502_steer_timeout_is_prompt_unknown() {
    let pigeon = Behaviour {
        goose_prompt: (
            StatusCode::BAD_GATEWAY,
            json!({"error": "steer-timeout", "detail": "timed out waiting for goose"}),
        ),
        ..Behaviour::default()
    };
    let r = rig(Script::default(), pigeon, "", 0).await;
    let err = run(&opts(&r, TagRequest::Off, None, None))
        .await
        .unwrap_err();

    assert_eq!(err.exit_code(), honk::launch::EXIT_PROMPT_UNKNOWN);
    let LaunchError::Partial { launched, error } = err else {
        panic!("expected partial");
    };
    assert_eq!(launched.prompt, honk::launch::PromptState::Unknown);
    assert!(
        format!("{error:#}").contains("steer-timeout"),
        "unexpected error: {error:#}"
    );
}

#[tokio::test]
async fn pigeon_prompt_503_goose_unavailable_falls_back_to_direct_honkd_prompt() {
    let pigeon = Behaviour {
        goose_prompt: (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error": "goose_unavailable"}),
        ),
        ..Behaviour::default()
    };
    let r = rig(Script::default(), pigeon, "", 0).await;
    let out = run(&opts(&r, TagRequest::Off, None, None))
        .await
        .expect("503 goose_unavailable should fall back to direct honkd prompt");

    assert_eq!(out.prompt, honk::launch::PromptState::Ok);
    assert_eq!(
        methods(&r),
        ["initialize", "session/new", "session/prompt"],
        "must fall back to direct honkd prompt when pigeon has no goose runner"
    );
}

#[tokio::test]
async fn pigeon_prompt_without_run_id_waits_for_honkd_turn_start() {
    for turn_start_frame in [
        json!({
            "method": "session/update",
            "params": {
                "sessionId": SID,
                "update": {
                    "sessionUpdate": "user_message_chunk",
                    "content": {"type": "text", "text": "do the thing"}
                }
            }
        }),
        json!({
            "method": "session/update",
            "params": {
                "sessionId": SID,
                "update": {
                    "sessionUpdate": "session_info_update",
                    "_meta": {"goose": {"activeRunId": "run_async_1"}}
                }
            }
        }),
    ] {
        let pigeon = Behaviour {
            goose_prompt: (
                StatusCode::ACCEPTED,
                json!({
                    "ok": true,
                    "session_id": "gse_test",
                    "command_id": "launch:cid",
                    "mode": "prompt"
                }),
            ),
            ..Behaviour::default()
        };
        let r = rig(Script::default(), pigeon, "", 0).await;
        let push_tx = r.honkd.push_tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(40)).await;
            let _ = push_tx.send(turn_start_frame);
        });
        let out = run(&opts(&r, TagRequest::Off, None, None))
            .await
            .expect("launch should confirm turn start via honkd frame");
        assert_eq!(out.prompt, honk::launch::PromptState::Ok);
    }
}

#[tokio::test]
async fn pigeon_prompt_without_run_id_times_out_as_unknown() {
    let pigeon = Behaviour {
        goose_prompt: (
            StatusCode::ACCEPTED,
            json!({
                "ok": true,
                "session_id": "gse_test",
                "command_id": "launch:cid",
                "mode": "prompt"
            }),
        ),
        ..Behaviour::default()
    };
    let r = rig(Script::default(), pigeon, "", 0).await;
    let mut o = opts(&r, TagRequest::Off, None, None);
    o.timeouts.prompt_confirm = Duration::from_millis(120);
    let err = run(&o).await.unwrap_err();

    assert_eq!(err.exit_code(), honk::launch::EXIT_PROMPT_UNKNOWN);
    let LaunchError::Partial { launched, error } = err else {
        panic!("expected partial");
    };
    assert_eq!(launched.prompt, honk::launch::PromptState::Unknown);
    assert!(
        format!("{error:#}").contains("had not started the turn"),
        "unexpected error: {error:#}"
    );
}
