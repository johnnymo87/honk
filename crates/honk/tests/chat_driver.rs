#![allow(clippy::result_large_err)]

mod support;

use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use tempfile::TempDir;

use futures::{SinkExt, StreamExt};
use honk::chat::{ConnectionState, DriverOpts, RunState, Target, UiCommand, UiEvent, start};
use honk_testgoose::{StubGoose, Turn};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::protocol::Message;

async fn fake_ws_server<F>(handler: F) -> (String, tokio::task::JoinHandle<()>)
where
    F: FnOnce(
            TcpListener,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'static>>
        + Send
        + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let url = format!("ws://{addr}/acp");
    let handle = tokio::spawn(handler(listener));
    (url, handle)
}

fn find_honkd_bin() -> Option<PathBuf> {
    if let Ok(p) = std::env::var("HONKD_BIN") {
        let pb = PathBuf::from(p);
        if pb.is_file() {
            return Some(pb);
        }
    }
    if let Ok(td) = std::env::var("CARGO_TARGET_DIR") {
        let pb = PathBuf::from(td).join("debug/honkd");
        if pb.is_file() {
            return Some(pb);
        }
    }
    let candidates = [
        PathBuf::from("target/debug/honkd"),
        PathBuf::from("../../target/debug/honkd"),
    ];
    for c in &candidates {
        if c.is_file() {
            return Some(c.canonicalize().unwrap_or_else(|_| c.clone()));
        }
    }
    None
}

#[allow(dead_code)]
struct HonkdHarness {
    child: Option<Child>,
    pub addr: SocketAddr,
    pub state_dir: TempDir,
    upstream: String,
    upstream_secret: PathBuf,
    bin_path: PathBuf,
    extra_args: Vec<String>,
}

impl HonkdHarness {
    pub async fn spawn(
        bin: &Path,
        upstream: &str,
        upstream_secret: &Path,
        explicit_addr: Option<SocketAddr>,
    ) -> Self {
        Self::spawn_with_extra(bin, upstream, upstream_secret, explicit_addr, &[]).await
    }

    pub async fn spawn_with_extra(
        bin: &Path,
        upstream: &str,
        upstream_secret: &Path,
        explicit_addr: Option<SocketAddr>,
        extra_args: &[&str],
    ) -> Self {
        let state_dir = tempfile::tempdir().expect("create state dir");
        let (child, addr) = spawn_honkd_process(
            bin,
            upstream,
            upstream_secret,
            state_dir.path(),
            explicit_addr,
            extra_args,
        )
        .await;

        Self {
            child: Some(child),
            addr,
            state_dir,
            upstream: upstream.to_string(),
            upstream_secret: upstream_secret.to_path_buf(),
            bin_path: bin.to_path_buf(),
            extra_args: extra_args.iter().map(|s| s.to_string()).collect(),
        }
    }

    pub fn ws_url(&self) -> String {
        format!("ws://{}/acp", self.addr)
    }

    pub fn secret(&self) -> String {
        let p = self.state_dir.path().join("secret");
        std::fs::read_to_string(&p)
            .unwrap_or_else(|e| panic!("failed to read secret at {}: {e}", p.display()))
            .trim()
            .to_string()
    }

    pub fn kill9(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    pub async fn restart(&mut self) {
        self.kill9();

        let start = std::time::Instant::now();
        loop {
            match std::net::TcpListener::bind(self.addr) {
                Ok(l) => {
                    drop(l);
                    break;
                }
                Err(_) => {
                    if start.elapsed() > Duration::from_secs(5) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }

        let extra: Vec<&str> = self.extra_args.iter().map(|s| s.as_str()).collect();
        let (child, addr) = spawn_honkd_process(
            &self.bin_path,
            &self.upstream,
            &self.upstream_secret,
            self.state_dir.path(),
            Some(self.addr),
            &extra,
        )
        .await;

        assert_eq!(addr, self.addr, "restarted honkd bound same address");
        self.child = Some(child);
    }
}

impl Drop for HonkdHarness {
    fn drop(&mut self) {
        self.kill9();
    }
}

async fn spawn_honkd_process(
    bin: &Path,
    upstream: &str,
    upstream_secret: &Path,
    state_dir: &Path,
    explicit_addr: Option<SocketAddr>,
    extra_args: &[&str],
) -> (Child, SocketAddr) {
    let mut cmd = Command::new(bin);
    if let Some(a) = explicit_addr {
        cmd.arg("--listen").arg(a.to_string());
    } else {
        cmd.arg("--listen").arg("127.0.0.1:0");
    }
    cmd.arg("--upstream").arg(upstream);
    cmd.arg("--upstream-secret-file").arg(upstream_secret);
    cmd.arg("--state-dir").arg(state_dir);
    for arg in extra_args {
        cmd.arg(arg);
    }
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());

    let mut child = cmd.spawn().expect("spawn honkd");
    let stdout = child.stdout.take().expect("honkd stdout");
    if let Some(stderr) = child.stderr.take() {
        std::thread::spawn(move || {
            let reader = BufReader::new(stderr);
            for _ in reader.lines().map_while(Result::ok) {}
        });
    }

    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let reader = BufReader::new(stdout);
        for line in reader.lines().map_while(Result::ok) {
            if let Some(rest) = line.strip_prefix("honkd listening on ")
                && let Ok(addr) = rest.trim().parse::<SocketAddr>()
            {
                let _ = tx.send(addr);
                return;
            }
        }
    });

    let addr = tokio::task::spawn_blocking(move || rx.recv_timeout(Duration::from_secs(10)))
        .await
        .expect("join wait thread")
        .expect("timed out waiting for honkd listening on");

    (child, addr)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_scenario_a_new_session_prompt_assistant_text_and_idle() {
    let Some(g) = StubGoose::start_or_skip().await else {
        eprintln!("skipping test: StubGoose unset");
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        eprintln!("skipping test: honkd binary not found");
        return;
    };

    g.model().push([Turn::Text(vec![
        "hello ".into(),
        "from ".into(),
        "driver!".into(),
    ])]);

    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;

    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let opts = DriverOpts::new(
        h.ws_url(),
        h.secret(),
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );

    let (handle, mut rx) = start(opts).await.expect("start driver");

    // We expect SessionNew and Attached to be emitted
    let mut session_new_emitted = false;
    let mut attached_emitted = false;

    // Collect events until attached and replay done
    let start_time = std::time::Instant::now();
    while let Some(evt) = rx.recv().await {
        match &evt {
            UiEvent::SessionNew { .. } => {
                session_new_emitted = true;
            }
            UiEvent::Attached { .. } => {
                attached_emitted = true;
            }
            UiEvent::State(s) => {
                if !s.replaying && attached_emitted {
                    break;
                }
            }
            UiEvent::Fatal(f) => panic!("fatal error during init: {f}"),
            _ => {}
        }
        if start_time.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for session init");
        }
    }

    assert!(session_new_emitted, "SessionNew event must be emitted");
    assert!(attached_emitted, "Attached event must be emitted");

    // Send line prompt
    handle
        .send(UiCommand::Line("say hello".to_string()))
        .expect("send line");

    // Wait for assistant text and idle state
    let mut user_echo_text = String::new();
    let mut assistant_text = String::new();
    let mut became_idle = false;
    let prompt_time = std::time::Instant::now();

    while let Some(evt) = rx.recv().await {
        match evt {
            UiEvent::Transcript(f) => {
                if let Some(u) = f.pointer("/params/update") {
                    let kind = u.get("sessionUpdate").and_then(Value::as_str);
                    if kind == Some("user_message_chunk") {
                        if let Some(text) = u.pointer("/content/text").and_then(Value::as_str) {
                            user_echo_text.push_str(text);
                        }
                    } else if kind == Some("agent_message_chunk")
                        && let Some(text) = u.pointer("/content/text").and_then(Value::as_str)
                    {
                        assistant_text.push_str(text);
                    }
                }
            }
            UiEvent::State(s) => {
                if s.run_state == RunState::Idle && !assistant_text.is_empty() {
                    became_idle = true;
                    break;
                }
            }
            UiEvent::Fatal(f) => panic!("fatal error during prompt: {f}"),
            _ => {}
        }
        if prompt_time.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for prompt response; text so far: {assistant_text}");
        }
    }

    assert_eq!(user_echo_text, "say hello");
    assert_eq!(assistant_text, "hello from driver!");
    assert!(became_idle, "State must transition back to Idle");

    // Clean shutdown
    handle.send(UiCommand::Shutdown).expect("send shutdown");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_scenario_b_attach_session_with_history_replay_not_live() {
    let Some(g) = StubGoose::start_or_skip().await else {
        eprintln!("skipping test: StubGoose unset");
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        eprintln!("skipping test: honkd binary not found");
        return;
    };

    g.model()
        .push([Turn::Text(vec!["history response".into()])]);

    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;

    // 1. Create and prompt session with a raw client first
    let mut client = honk::Client::connect(&h.ws_url(), &h.secret())
        .await
        .expect("raw connect");

    let new_res = client
        .call(
            "session/new",
            serde_json::json!({
                "cwd": g.cwd().to_str().unwrap(),
                "mcpServers": [],
                "_meta": {
                    "enabledExtensions": [{
                        "type": "platform",
                        "name": "developer"
                    }]
                }
            }),
        )
        .await
        .expect("session/new");
    let sid = new_res["result"]["sessionId"]
        .as_str()
        .expect("sessionId")
        .to_string();

    let prompt_res = client
        .call(
            "session/prompt",
            serde_json::json!({
                "sessionId": sid,
                "prompt": [{ "type": "text", "text": "initial question" }]
            }),
        )
        .await
        .expect("session/prompt");
    assert_eq!(prompt_res["result"]["stopReason"], "end_turn");
    drop(client);

    // 2. Attach driver to this session
    let opts = DriverOpts::new(h.ws_url(), h.secret(), Target::Attach(sid.clone()));
    let (handle, mut rx) = start(opts).await.expect("start driver attach");

    let mut attached_emitted = false;
    let mut replay_done_seen = false;
    let mut replayed_texts = Vec::new();

    let start_time = std::time::Instant::now();
    while let Some(evt) = rx.recv().await {
        match evt {
            UiEvent::Attached { .. } => {
                attached_emitted = true;
            }
            UiEvent::Transcript(f) => {
                if let Some(text) = f
                    .pointer("/params/update/content/text")
                    .and_then(Value::as_str)
                {
                    replayed_texts.push(text.to_string());
                }
            }
            UiEvent::State(s) => {
                if !s.replaying && attached_emitted {
                    replay_done_seen = true;
                    assert!(
                        !s.prompt_in_flight,
                        "no prompt should be in flight on attach"
                    );
                    assert_eq!(s.run_state, RunState::Idle);
                    break;
                }
            }
            UiEvent::Fatal(f) => panic!("fatal error during attach: {f}"),
            _ => {}
        }
        if start_time.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for replay on attach");
        }
    }

    assert!(attached_emitted, "Attached must be emitted");
    assert!(replay_done_seen, "Replay must finish with replaying=false");
    let full_replayed = replayed_texts.join("");
    assert!(
        full_replayed.contains("history response"),
        "history transcript must be received; got: {full_replayed}"
    );

    handle.send(UiCommand::Shutdown).expect("send shutdown");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_scenario_c_steer_consumed_in_own_gated_turn() {
    let Some(g) = StubGoose::start_or_skip().await else {
        eprintln!("skipping test: StubGoose unset");
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        eprintln!("skipping test: honkd binary not found");
        return;
    };

    g.model().push([
        Turn::Gate(
            "gate_steer".into(),
            Box::new(Turn::Text(vec!["first turn completion ".into()])),
        ),
        Turn::Text(vec!["steer answer".into()]),
    ]);

    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;
    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let opts = DriverOpts::new(
        h.ws_url(),
        h.secret(),
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );

    let (handle, mut rx) = start(opts).await.expect("start driver");

    // Wait until attached and live
    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && !s.replaying
            && matches!(s.run_state, RunState::Idle | RunState::Unknown)
        {
            break;
        }
    }

    // Send initial prompt
    handle
        .send(UiCommand::Line("run first turn".to_string()))
        .expect("send line");

    // Wait until run starts and is Own
    let mut run_active = false;
    let start_wait = std::time::Instant::now();

    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && s.run_state.is_running()
            && s.ownership == honk::chat::Ownership::Own
        {
            run_active = true;
            break;
        }
        if start_wait.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for own run to become active");
        }
    }

    assert!(run_active, "run should be active and Own");

    // Send steer into own running turn
    handle
        .send(UiCommand::Line("please also do this".to_string()))
        .expect("send steer");

    // Give a brief moment for the steer request to be sent and acknowledged
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Open gate to let goose finish first turn and process steer
    g.model().open("gate_steer");

    // Wait until turn finishes and steer answer is in transcript
    let mut full_transcript = String::new();
    let turn_wait = std::time::Instant::now();
    let mut became_idle = false;

    while let Some(evt) = rx.recv().await {
        match evt {
            UiEvent::Transcript(f) => {
                if let Some(text) = f
                    .pointer("/params/update/content/text")
                    .and_then(Value::as_str)
                {
                    full_transcript.push_str(text);
                }
            }
            UiEvent::State(s)
                if s.run_state == RunState::Idle && full_transcript.contains("steer answer") =>
            {
                became_idle = true;
                break;
            }
            _ => {}
        }
        if turn_wait.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for turn completion; transcript: {full_transcript}");
        }
    }

    assert!(became_idle, "driver state should be Idle");
    assert!(
        full_transcript.contains("steer answer"),
        "steer response must be in transcript: {full_transcript}"
    );

    handle.send(UiCommand::Shutdown).expect("send shutdown");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_scenario_d_foreign_gated_turn_queues_line_prompted_after_run_end() {
    let Some(g) = StubGoose::start_or_skip().await else {
        eprintln!("skipping test: StubGoose unset");
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        eprintln!("skipping test: honkd binary not found");
        return;
    };

    g.model().push([
        Turn::Gate(
            "gate_foreign".into(),
            Box::new(Turn::Text(vec!["foreign completion".into()])),
        ),
        Turn::Text(vec!["our queued answer".into()]),
    ]);

    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;

    // Create session with raw client
    let mut raw_client = honk::Client::connect(&h.ws_url(), &h.secret())
        .await
        .expect("raw connect");
    let new_res = raw_client
        .call(
            "session/new",
            serde_json::json!({
                "cwd": g.cwd().to_str().unwrap(),
                "mcpServers": [],
                "_meta": {
                    "enabledExtensions": [{
                        "type": "platform",
                        "name": "developer"
                    }]
                }
            }),
        )
        .await
        .expect("session/new");
    let sid = new_res["result"]["sessionId"]
        .as_str()
        .expect("sessionId")
        .to_string();

    // Start driver attached to session
    let opts = DriverOpts::new(h.ws_url(), h.secret(), Target::Attach(sid.clone()));
    let (handle, mut rx) = start(opts).await.expect("start driver");

    // Wait until driver attached
    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && !s.replaying
            && matches!(s.run_state, RunState::Idle | RunState::Unknown)
        {
            break;
        }
    }

    // Start foreign turn via raw client asynchronously (will pause at gate_foreign)
    let _foreign_req_id = raw_client
        .request(
            "session/prompt",
            serde_json::json!({
                "sessionId": sid,
                "prompt": [{ "type": "text", "text": "foreign prompt" }]
            }),
        )
        .await
        .expect("raw prompt");

    // Wait until driver sees foreign run active
    let mut foreign_seen = false;
    let start_wait = std::time::Instant::now();
    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && s.run_state.is_running()
            && s.ownership == honk::chat::Ownership::Foreign
        {
            foreign_seen = true;
            break;
        }
        if start_wait.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for foreign run state");
        }
    }
    assert!(foreign_seen, "driver should recognize foreign run");

    // Send line via driver: should be queued
    handle
        .send(UiCommand::Line("our queued prompt".to_string()))
        .expect("send line");

    // Wait for state showing queued_len == 1 and Foreign ownership
    let mut queued_seen = false;
    let queue_wait = std::time::Instant::now();
    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && s.queued_len == 1
            && s.ownership == honk::chat::Ownership::Foreign
        {
            queued_seen = true;
            break;
        }
        if queue_wait.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for queued_len == 1");
        }
    }
    assert!(queued_seen, "line should be queued with queued_len == 1");

    // Open gate to complete foreign turn
    g.model().open("gate_foreign");

    // Driver should automatically send our queued prompt and receive answer
    let mut transcript = String::new();
    let mut answer_seen = false;
    let prompt_wait = std::time::Instant::now();

    while let Some(evt) = rx.recv().await {
        match evt {
            UiEvent::Transcript(f) => {
                if let Some(text) = f
                    .pointer("/params/update/content/text")
                    .and_then(Value::as_str)
                {
                    transcript.push_str(text);
                }
            }
            UiEvent::State(s)
                if s.run_state == RunState::Idle
                    && s.queued_len == 0
                    && transcript.contains("our queued answer") =>
            {
                answer_seen = true;
                break;
            }
            _ => {}
        }
        if prompt_wait.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for queued prompt completion; transcript: {transcript}");
        }
    }

    assert!(answer_seen, "queued prompt must complete and be answered");
    handle.send(UiCommand::Shutdown).expect("send shutdown");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_scenario_e_interrupt_own_vs_foreign() {
    let Some(g) = StubGoose::start_or_skip().await else {
        eprintln!("skipping test: StubGoose unset");
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        eprintln!("skipping test: honkd binary not found");
        return;
    };

    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;

    // --- Part 1: Interrupt during own gated turn -> turn ends cancelled ---
    g.model().push([Turn::Gate(
        "gate_own_cancel".into(),
        Box::new(Turn::Text(vec!["should not reach here".into()])),
    )]);

    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let opts = DriverOpts::new(
        h.ws_url(),
        h.secret(),
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );

    let (handle, mut rx) = start(opts).await.expect("start driver own");

    // Wait until live
    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && !s.replaying
            && matches!(s.run_state, RunState::Idle | RunState::Unknown)
        {
            break;
        }
    }

    handle
        .send(UiCommand::Line("own prompt to cancel".to_string()))
        .expect("send line");

    // Wait until run starts and is Own
    let start_wait = std::time::Instant::now();
    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && s.run_state.is_running()
            && s.ownership == honk::chat::Ownership::Own
        {
            break;
        }
        if start_wait.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for own run");
        }
    }

    // Send Interrupt
    handle.send(UiCommand::Interrupt).expect("send interrupt");

    // Open gate on goose: goose sees cancel and finishes turn with stopReason cancelled
    tokio::time::sleep(Duration::from_millis(50)).await;
    g.model().open("gate_own_cancel");

    // Expect turn to end with stopReason cancelled and state returning to Idle
    let mut own_cancelled = false;
    let cancel_wait = std::time::Instant::now();
    while let Some(evt) = rx.recv().await {
        match evt {
            UiEvent::Notice(n) => {
                if n.text.contains("cancelled") {
                    own_cancelled = true;
                }
            }
            UiEvent::State(s) if s.run_state == RunState::Idle && own_cancelled => {
                break;
            }
            _ => {}
        }
        if cancel_wait.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for own cancellation");
        }
    }
    assert!(own_cancelled, "own turn should end cancelled");
    handle.send(UiCommand::Shutdown).expect("send shutdown");

    // --- Part 2: Interrupt during foreign turn -> not cancelled ---
    // Fresh goose + honkd: the cancelled part-1 turn can leave goose making
    // further model calls that would consume part 2's gate, letting the
    // "foreign" turn end before the interrupt arrives (seen as a CI flake).
    drop(h);
    drop(g);
    let Some(g) = StubGoose::start_or_skip().await else {
        eprintln!("skipping test: StubGoose unset");
        return;
    };
    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;
    g.model().push([Turn::Gate(
        "gate_foreign_cancel".into(),
        Box::new(Turn::Text(vec!["foreign completed successfully".into()])),
    )]);

    let mut raw_client = honk::Client::connect(&h.ws_url(), &h.secret())
        .await
        .expect("raw connect");
    let new_res = raw_client
        .call(
            "session/new",
            serde_json::json!({
                "cwd": g.cwd().to_str().unwrap(),
                "mcpServers": [],
                "_meta": {
                    "enabledExtensions": [{
                        "type": "platform",
                        "name": "developer"
                    }]
                }
            }),
        )
        .await
        .expect("session/new");
    let sid2 = new_res["result"]["sessionId"]
        .as_str()
        .expect("sessionId")
        .to_string();

    let opts2 = DriverOpts::new(h.ws_url(), h.secret(), Target::Attach(sid2.clone()));
    let (handle2, mut rx2) = start(opts2).await.expect("start driver foreign");

    while let Some(evt) = rx2.recv().await {
        if let UiEvent::State(s) = evt
            && !s.replaying
            && matches!(s.run_state, RunState::Idle | RunState::Unknown)
        {
            break;
        }
    }

    // Raw client starts turn (pauses at gate_foreign_cancel)
    let prompt_req_id = raw_client
        .request(
            "session/prompt",
            serde_json::json!({
                "sessionId": sid2,
                "prompt": [{ "type": "text", "text": "foreign prompt" }]
            }),
        )
        .await
        .expect("foreign prompt");

    // Wait until driver sees foreign run
    let f_wait = std::time::Instant::now();
    while let Some(evt) = rx2.recv().await {
        if let UiEvent::State(s) = evt
            && s.run_state.is_running()
            && s.ownership == honk::chat::Ownership::Foreign
        {
            break;
        }
        if f_wait.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for foreign run");
        }
    }

    // Driver sends Interrupt: should NOT cancel foreign turn
    handle2.send(UiCommand::Interrupt).expect("send interrupt");

    // Expect notice saying "another client" / "/cancel!"
    let mut notice_received = false;
    let mut seen_notices: Vec<String> = Vec::new();
    let n_wait = std::time::Instant::now();
    while let Ok(Some(evt)) = tokio::time::timeout(Duration::from_secs(5), rx2.recv()).await {
        if let UiEvent::Notice(n) = evt {
            if n.text.contains("another client") || n.text.contains("/cancel!") {
                notice_received = true;
                break;
            }
            seen_notices.push(n.text.clone());
        }
        if n_wait.elapsed() > Duration::from_secs(5) {
            break;
        }
    }
    assert!(
        notice_received,
        "should receive notice refusing cancel; other notices: {seen_notices:?}"
    );

    // Open gate on goose: foreign turn completes normally
    g.model().open("gate_foreign_cancel");

    // Wait until raw client prompt receives response
    let raw_resp = loop {
        let f = raw_client.next_frame().await.expect("next frame");
        match f {
            Some(f) => {
                if f.get("id") == Some(&serde_json::json!(prompt_req_id)) {
                    break f;
                }
            }
            None => panic!("raw client disconnected prematurely"),
        }
    };
    assert_eq!(
        raw_resp["result"]["stopReason"], "end_turn",
        "foreign turn should not be cancelled"
    );

    handle2.send(UiCommand::Shutdown).expect("send shutdown");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_scenario_f_own_turn_in_approve_mode_auto_approved() {
    let Some(g) = StubGoose::start_or_skip().await else {
        eprintln!("skipping test: StubGoose unset");
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        eprintln!("skipping test: honkd binary not found");
        return;
    };

    g.model().push([
        Turn::ToolCall {
            tool: "shell".to_string(),
            arguments: serde_json::json!({"command": "echo perm_tool_executed"}),
        },
        Turn::Text(vec!["tool finished".to_string()]),
    ]);

    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;

    // Create session and set mode to "approve"
    let mut client = honk::Client::connect(&h.ws_url(), &h.secret())
        .await
        .expect("connect");

    let new_res = client
        .call(
            "session/new",
            serde_json::json!({
                "cwd": g.cwd().to_str().unwrap(),
                "mcpServers": [],
                "_meta": {
                    "enabledExtensions": [{
                        "type": "platform",
                        "name": "developer"
                    }]
                }
            }),
        )
        .await
        .expect("session/new");
    let sid = new_res["result"]["sessionId"]
        .as_str()
        .expect("sessionId")
        .to_string();

    let mode_res = client
        .call(
            "session/set_mode",
            serde_json::json!({
                "sessionId": sid,
                "modeId": "approve"
            }),
        )
        .await
        .expect("session/set_mode");
    assert!(mode_res.get("error").is_none(), "mode approve set");
    drop(client);

    // Start driver attached to session
    let opts = DriverOpts::new(h.ws_url(), h.secret(), Target::Attach(sid.clone()));
    let (handle, mut rx) = start(opts).await.expect("start driver");

    // Wait until live
    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && !s.replaying
            && matches!(s.run_state, RunState::Idle | RunState::Unknown)
        {
            break;
        }
    }

    // Send prompt
    handle
        .send(UiCommand::Line("run tool in approve mode".to_string()))
        .expect("send line");

    // Wait for turn completion
    let mut transcript = String::new();
    let mut auto_approved_notice = false;
    let mut became_idle = false;
    let turn_wait = std::time::Instant::now();

    while let Some(evt) = rx.recv().await {
        match evt {
            UiEvent::Notice(n) => {
                if n.text.contains("auto-approved") {
                    auto_approved_notice = true;
                }
            }
            UiEvent::Transcript(f) => {
                if let Some(text) = f
                    .pointer("/params/update/content/text")
                    .and_then(Value::as_str)
                {
                    transcript.push_str(text);
                }
            }
            UiEvent::State(s)
                if s.run_state == RunState::Idle && transcript.contains("tool finished") =>
            {
                became_idle = true;
                break;
            }
            _ => {}
        }
        if turn_wait.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for turn completion; transcript: {transcript}");
        }
    }

    assert!(
        auto_approved_notice,
        "auto-approved notice should be emitted"
    );
    assert!(
        became_idle,
        "turn should complete and driver return to Idle"
    );
    assert!(
        transcript.contains("tool finished"),
        "tool finished in transcript"
    );

    // Verify tool actually executed in goose export
    let export = g.export(&sid).await;
    let export_str = export.to_string();
    assert!(
        export_str.contains("perm_tool_executed"),
        "tool execution output should be present in export: {export_str}"
    );

    handle.send(UiCommand::Shutdown).expect("send shutdown");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_scenario_g_kill9_honkd_mid_turn_reconnects_resends_crid_single_assistant_text() {
    let Some(g) = StubGoose::start_or_skip().await else {
        eprintln!("skipping test: StubGoose unset");
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        eprintln!("skipping test: honkd binary not found");
        return;
    };

    g.model().push([Turn::TextThenGate {
        before: vec!["part one ".into()],
        gate: "gate_mid_turn_restart".into(),
        after: vec!["part two".into()],
    }]);

    let mut h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;

    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let opts = DriverOpts::new(
        h.ws_url(),
        h.secret(),
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );

    let (handle, mut rx) = start(opts).await.expect("start driver");

    // Wait until live
    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && !s.replaying
            && matches!(s.run_state, RunState::Idle | RunState::Unknown)
        {
            break;
        }
    }

    // Send prompt
    handle
        .send(UiCommand::Line("start multi-part prompt".to_string()))
        .expect("send line");

    // Wait until driver receives pre-gate chunk
    let mut pre_kill_chunks = String::new();
    let pre_wait = std::time::Instant::now();
    let mut blocks = honk_wire::Blocks::default();

    while let Some(evt) = rx.recv().await {
        if let UiEvent::Transcript(f) = evt {
            blocks.apply(&f);
            if let Some(text) = f
                .pointer("/params/update/content/text")
                .and_then(Value::as_str)
            {
                pre_kill_chunks.push_str(text);
            }
            if pre_kill_chunks.contains("part one ") {
                break;
            }
        }
        if pre_wait.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for pre-gate chunk; got: {pre_kill_chunks}");
        }
    }

    assert!(
        pre_kill_chunks.contains("part one "),
        "pre-gate chunk received before kill"
    );

    // Kill -9 honkd mid turn
    h.kill9();

    // Release gate so goose completes turn while honkd is down
    g.model().open("gate_mid_turn_restart");
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Observe driver entering Reconnecting state
    let mut reconnecting_seen = false;
    let rec_wait = std::time::Instant::now();
    while let Ok(Some(evt)) = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await {
        if let UiEvent::State(s) = evt
            && matches!(s.connection, ConnectionState::Reconnecting { .. })
        {
            reconnecting_seen = true;
            break;
        }
        if rec_wait.elapsed() > Duration::from_secs(2) {
            break;
        }
    }
    assert!(reconnecting_seen, "driver should enter Reconnecting state");

    // Restart honkd
    h.restart().await;

    // Wait until driver transitions Reconnecting -> Live, prompt is resent with same crid,
    // turn end seen (Idle), and final assistant text is in blocks
    let mut live_seen = false;
    let mut idle_seen = false;
    let post_wait = std::time::Instant::now();

    while let Ok(Some(evt)) = tokio::time::timeout(Duration::from_secs(25), rx.recv()).await {
        match evt {
            UiEvent::Transcript(f) => {
                blocks.apply(&f);
            }
            UiEvent::State(s) => {
                if s.connection == ConnectionState::Live {
                    live_seen = true;
                }
                if live_seen && s.run_state == RunState::Idle && !s.prompt_in_flight {
                    idle_seen = true;
                    break;
                }
            }
            _ => {}
        }
        if post_wait.elapsed() > Duration::from_secs(25) {
            panic!("timed out waiting for reconnect and turn completion");
        }
    }

    assert!(live_seen, "driver should return to Live state");
    assert!(
        idle_seen,
        "turn end should be seen with state returning to Idle"
    );

    // Use honk_wire::Blocks to assert assistant text arrives exactly once
    let agent_text = blocks.agent_text();
    assert_eq!(
        agent_text, "part one part two",
        "assistant text must arrive exactly once in blocks model: {agent_text}"
    );

    handle.send(UiCommand::Shutdown).expect("send shutdown");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_driver_first_attach_nonexistent_session_is_fatal() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        return;
    };

    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;
    let opts = DriverOpts::new(
        h.ws_url(),
        h.secret(),
        Target::Attach("non_existent_session_99999".to_string()),
    );

    let (_handle, mut rx) = start(opts).await.expect("start driver");

    let mut fatal_seen = false;
    let mut exit_code = None;

    let wait = std::time::Instant::now();
    while let Some(evt) = rx.recv().await {
        match evt {
            UiEvent::Fatal(err) => {
                assert!(
                    err.contains("session/load failed"),
                    "fatal error must mention session/load failed: {err}"
                );
                fatal_seen = true;
            }
            UiEvent::Exit(code) => {
                exit_code = Some(code);
                break;
            }
            _ => {}
        }
        if wait.elapsed() > Duration::from_secs(5) {
            panic!("timed out waiting for fatal event on nonexistent session");
        }
    }

    assert!(fatal_seen, "UiEvent::Fatal must be emitted");
    assert_eq!(exit_code, Some(1), "exit code must be 1 on fatal attach");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_driver_bad_secret_auth_failure_is_fatal() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        return;
    };

    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;
    let opts = DriverOpts::new(
        h.ws_url(),
        "invalid_secret_token".to_string(),
        Target::Attach("any_session".to_string()),
    );

    let (_handle, mut rx) = start(opts).await.expect("start driver");

    let mut fatal_seen = false;
    let mut exit_code = None;

    let wait = std::time::Instant::now();
    while let Some(evt) = rx.recv().await {
        match evt {
            UiEvent::Fatal(err) => {
                assert!(
                    err.contains("authentication failed") || err.contains("401"),
                    "fatal error must indicate auth failure: {err}"
                );
                fatal_seen = true;
            }
            UiEvent::Exit(code) => {
                exit_code = Some(code);
                break;
            }
            _ => {}
        }
        if wait.elapsed() > Duration::from_secs(5) {
            panic!("timed out waiting for auth failure fatal event");
        }
    }

    assert!(fatal_seen, "UiEvent::Fatal must be emitted on auth failure");
    assert_eq!(exit_code, Some(1), "exit code must be 1 on fatal auth");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_driver_idle_detach_and_reattach() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        return;
    };

    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;
    let tmp = tempfile::tempdir().expect("create tmp cwd");

    let mut opts = DriverOpts::new(
        h.ws_url(),
        h.secret(),
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );
    // Short idle timeout so it detaches on ticks
    opts.idle_timeout = Some(Duration::from_millis(50));

    let (handle, mut rx) = start(opts).await.expect("start driver");

    // Wait until live
    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && !s.replaying
            && matches!(s.run_state, RunState::Idle | RunState::Unknown)
        {
            break;
        }
    }

    // Wait for Detached state
    let mut detached_seen = false;
    let wait_detach = std::time::Instant::now();
    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && s.connection == ConnectionState::Detached
        {
            detached_seen = true;
            break;
        }
        if wait_detach.elapsed() > Duration::from_secs(5) {
            panic!("timed out waiting for idle detach");
        }
    }
    assert!(
        detached_seen,
        "driver should transition to Detached on idle"
    );

    // Send Line to reattach
    handle
        .send(UiCommand::Line("wake up".to_string()))
        .expect("send line to reattach");

    // Wait until Live again
    let mut live_again = false;
    let wait_live = std::time::Instant::now();
    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && s.connection == ConnectionState::Live
        {
            live_again = true;
            break;
        }
        if wait_live.elapsed() > Duration::from_secs(5) {
            panic!("timed out waiting for reattach to Live");
        }
    }
    assert!(
        live_again,
        "driver should transition back to Live after line"
    );

    handle.send(UiCommand::Shutdown).expect("send shutdown");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_driver_reattach_failures_stopped_then_retry_attach() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            // Connection 1: initial connect + attach succeeds
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "initialize");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": { "protocolVersion": 1 }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/load");
            let load_id = v["id"].clone();
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": load_id,
                    "result": { "sessionId": "s1" }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "method": "_honk/replay_done",
                    "params": { "sessionId": "s1", "epoch": 1, "seq": 0 }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // Close connection 1 to force reconnect
            let _ = ws.close(None).await;
            drop(ws);

            // Connection 2: reconnect succeeds, but session/load fails 5 times
            let (tcp2, _) = listener.accept().await.unwrap();
            let mut ws2 =
                tokio_tungstenite::accept_hdr_async(tcp2, |_req: &Request, resp: Response| {
                    Ok(resp)
                })
                .await
                .unwrap();

            let msg = ws2.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "initialize");
            ws2.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": { "protocolVersion": 1 }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 5 failed session/load attempts
            for _ in 0..5 {
                let msg = ws2.next().await.unwrap().unwrap();
                let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
                assert_eq!(v["method"], "session/load");
                ws2.send(Message::Text(
                    json!({
                        "jsonrpc": "2.0",
                        "id": v["id"],
                        "error": { "code": -32000, "message": "held-session limit reached" }
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
            }

            // Driver enters Stopped. Wait for RetryAttach -> send successful session/load
            let msg = ws2.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/load");
            ws2.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": { "sessionId": "s1" }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // Drain close
            while let Some(msg_res) = ws2.next().await {
                if let Ok(Message::Close(_)) = msg_res {
                    break;
                }
            }
        })
    })
    .await;

    let opts = DriverOpts::new(url, "secret", Target::Attach("s1".to_string()));
    let (handle, mut rx) = start(opts).await.expect("start driver");

    // Wait until Live initially
    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && s.connection == ConnectionState::Live
            && !s.replaying
        {
            break;
        }
    }

    // Wait for driver to transition through 5 failed attempts to Stopped
    let mut stopped_seen = false;
    let wait_stopped = Instant::now();
    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && matches!(s.connection, ConnectionState::Stopped { .. })
        {
            stopped_seen = true;
            break;
        }
        if wait_stopped.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for Stopped state");
        }
    }
    assert!(
        stopped_seen,
        "driver should enter Stopped after 5 failed re-attach attempts"
    );

    // Send RetryAttach
    handle
        .send(UiCommand::RetryAttach)
        .expect("send retry attach");

    // Wait until Live again
    let mut live_again = false;
    let wait_live = Instant::now();
    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && s.connection == ConnectionState::Live
        {
            live_again = true;
            break;
        }
        if wait_live.elapsed() > Duration::from_secs(5) {
            panic!("timed out waiting for Live state after RetryAttach");
        }
    }
    assert!(live_again, "driver should return to Live after RetryAttach");

    handle.send(UiCommand::Shutdown).expect("send shutdown");
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_driver_shutdown_during_attach_backoff_returns_promptly() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": { "protocolVersion": 1 }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": { "sessionId": "s1" }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "method": "_honk/replay_done",
                    "params": { "sessionId": "s1", "epoch": 1, "seq": 0 }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            while let Ok(Some(_)) = tokio::time::timeout(Duration::from_millis(50), ws.next()).await
            {
            }
            let _ = ws.close(None).await;
            drop(ws);

            let (tcp2, _) = listener.accept().await.unwrap();
            let mut ws2 =
                tokio_tungstenite::accept_hdr_async(tcp2, |_req: &Request, resp: Response| {
                    Ok(resp)
                })
                .await
                .unwrap();

            let msg = ws2.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws2.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": { "protocolVersion": 1 }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // Fail session/load attempt -> driver enters backoff
            let msg = ws2.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws2.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "error": { "code": -32000, "message": "held-session limit reached" }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            while let Some(msg_res) = ws2.next().await {
                if let Ok(Message::Close(_)) = msg_res {
                    break;
                }
            }
        })
    })
    .await;

    let opts = DriverOpts::new(url, "secret", Target::Attach("s1".to_string()));
    let (handle, mut rx) = start(opts).await.expect("start driver");

    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && s.connection == ConnectionState::Live
            && !s.replaying
        {
            break;
        }
    }

    // Wait until driver sees attach failed notice and enters backoff
    while let Some(evt) = rx.recv().await {
        if let UiEvent::Notice(n) = evt
            && n.text.contains("attach failed")
            && n.text.contains("retrying in")
        {
            break;
        }
    }

    // Shutdown should return promptly (<200ms)
    let start_shutdown = Instant::now();
    handle.send(UiCommand::Shutdown).expect("send shutdown");

    let join_res = tokio::time::timeout(Duration::from_millis(500), handle.join()).await;
    assert!(
        join_res.is_ok(),
        "handle.join() must complete promptly during backoff"
    );
    assert!(start_shutdown.elapsed() < Duration::from_millis(500));
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_driver_quit_while_stopped_ends_task() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": { "protocolVersion": 1 }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": { "sessionId": "s1" }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "method": "_honk/replay_done",
                    "params": { "sessionId": "s1", "epoch": 1, "seq": 0 }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            let _ = ws.close(None).await;
            drop(ws);

            let (tcp2, _) = listener.accept().await.unwrap();
            let mut ws2 =
                tokio_tungstenite::accept_hdr_async(tcp2, |_req: &Request, resp: Response| {
                    Ok(resp)
                })
                .await
                .unwrap();

            let msg = ws2.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws2.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": { "protocolVersion": 1 }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 5 failed session/load attempts
            for _ in 0..5 {
                let msg = ws2.next().await.unwrap().unwrap();
                let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
                ws2.send(Message::Text(
                    json!({
                        "jsonrpc": "2.0",
                        "id": v["id"],
                        "error": { "code": -32000, "message": "held-session limit reached" }
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
            }

            // Driver is in Stopped state, receives /quit
            while let Some(msg_res) = ws2.next().await {
                if let Ok(Message::Close(_)) = msg_res {
                    break;
                }
            }
        })
    })
    .await;

    let opts = DriverOpts::new(url, "secret", Target::Attach("s1".to_string()));
    let (handle, mut rx) = start(opts).await.expect("start driver");

    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && s.connection == ConnectionState::Live
            && !s.replaying
        {
            break;
        }
    }

    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && matches!(s.connection, ConnectionState::Stopped { .. })
        {
            break;
        }
    }

    // Send /quit line
    handle
        .send(UiCommand::Line("/quit".to_string()))
        .expect("send /quit");

    // Join handle must complete cleanly
    let join_res = tokio::time::timeout(Duration::from_secs(2), handle.join()).await;
    assert!(
        join_res.is_ok(),
        "/quit while Stopped must terminate driver task"
    );
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_driver_attach_failed_auth_error_on_reconnect_is_fatal() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": { "protocolVersion": 1 }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": { "sessionId": "s1" }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "method": "_honk/replay_done",
                    "params": { "sessionId": "s1", "epoch": 1, "seq": 0 }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            while let Ok(Some(_)) = tokio::time::timeout(Duration::from_millis(50), ws.next()).await
            {
            }
            let _ = ws.close(None).await;
            drop(ws);

            let (tcp2, _) = listener.accept().await.unwrap();
            let mut ws2 =
                tokio_tungstenite::accept_hdr_async(tcp2, |_req: &Request, resp: Response| {
                    Ok(resp)
                })
                .await
                .unwrap();

            let msg = ws2.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws2.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": { "protocolVersion": 1 }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // Fail session/load with AUTH error (401)
            let msg = ws2.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws2.send(Message::Text(json!({
                "jsonrpc": "2.0",
                "id": v["id"],
                "error": { "code": 401, "message": "authentication failed: session unauthorized" }
            }).to_string().into())).await.unwrap();

            while let Some(msg_res) = ws2.next().await {
                if let Ok(Message::Close(_)) = msg_res {
                    break;
                }
            }
        })
    })
    .await;

    let opts = DriverOpts::new(url, "secret", Target::Attach("s1".to_string()));
    let (handle, mut rx) = start(opts).await.expect("start driver");

    while let Some(evt) = rx.recv().await {
        if let UiEvent::State(s) = evt
            && s.connection == ConnectionState::Live
            && !s.replaying
        {
            break;
        }
    }

    // Driver should receive Fatal event due to auth failure on reconnect
    let mut fatal_seen = false;
    let mut exit_seen = false;
    while let Some(evt) = rx.recv().await {
        match evt {
            UiEvent::Fatal(msg) => {
                assert!(
                    msg.contains("authentication failed") || msg.contains("401"),
                    "fatal msg: {msg}"
                );
                fatal_seen = true;
            }
            UiEvent::Exit(code) => {
                assert_eq!(code, 1);
                exit_seen = true;
                break;
            }
            _ => {}
        }
    }
    assert!(fatal_seen, "auth failure on reconnect must emit Fatal");
    assert!(exit_seen, "auth failure on reconnect must emit Exit(1)");

    let join_res = tokio::time::timeout(Duration::from_secs(2), handle.join()).await;
    assert!(join_res.is_ok(), "task must complete on fatal auth error");
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_session_info_with_cwd_emitted_on_attach_and_new() {
    let Some(g) = StubGoose::start_or_skip().await else {
        eprintln!("skipping test: StubGoose unset");
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        eprintln!("skipping test: honkd binary not found");
        return;
    };

    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;

    // Part 1: Target::Attach
    let mut client = honk::Client::connect(&h.ws_url(), &h.secret())
        .await
        .expect("raw connect");

    let new_res = client
        .call(
            "session/new",
            serde_json::json!({
                "cwd": g.cwd().to_str().unwrap(),
                "mcpServers": [],
            }),
        )
        .await
        .expect("session/new");
    let sid = new_res["result"]["sessionId"]
        .as_str()
        .expect("sessionId")
        .to_string();

    let _ = client
        .call(
            "session/prompt",
            serde_json::json!({
                "sessionId": sid,
                "prompt": [{ "type": "text", "text": "initial prompt" }]
            }),
        )
        .await
        .expect("session/prompt");
    drop(client);

    let opts = DriverOpts::new(h.ws_url(), h.secret(), Target::Attach(sid.clone()));
    let (handle, mut rx) = start(opts).await.expect("start driver attach");

    let mut session_info_seen = false;
    let mut seen_cwd = None;

    let start_time = std::time::Instant::now();
    while let Some(evt) = rx.recv().await {
        if let UiEvent::SessionInfo { title: _, cwd } = evt {
            session_info_seen = true;
            seen_cwd = cwd;
            break;
        }
        if start_time.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for SessionInfo on attach");
        }
    }

    assert!(session_info_seen, "SessionInfo must be emitted on attach");
    assert_eq!(seen_cwd.as_deref(), Some(g.cwd().to_str().unwrap()));
    handle.send(UiCommand::Shutdown).expect("send shutdown");

    // Part 2: Target::New
    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let tmp_cwd = tmp.path().to_path_buf();
    let opts_new = DriverOpts::new(
        h.ws_url(),
        h.secret(),
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );
    let (handle_new, mut rx_new) = start(opts_new).await.expect("start driver new");

    let mut session_info_new_seen = false;
    let mut seen_cwd_new = None;

    let start_time = std::time::Instant::now();
    while let Some(evt) = rx_new.recv().await {
        if let UiEvent::SessionInfo { title: _, cwd } = evt {
            session_info_new_seen = true;
            seen_cwd_new = cwd;
            break;
        }
        if start_time.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for SessionInfo on new");
        }
    }

    assert!(session_info_new_seen, "SessionInfo must be emitted on new");
    assert_eq!(seen_cwd_new.as_deref(), Some(tmp_cwd.to_str().unwrap()));
    handle_new.send(UiCommand::Shutdown).expect("send shutdown");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_reconnect_backoff_successive_delays_grow() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            // Connection 1: initialize + session/load, then drop immediately
            let (tcp1, _) = listener.accept().await.unwrap();
            let mut ws1 =
                tokio_tungstenite::accept_hdr_async(tcp1, |_req: &Request, resp: Response| {
                    Ok(resp)
                })
                .await
                .unwrap();

            let msg = ws1.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws1.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            let msg = ws1.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            let load_id = v["id"].clone();
            ws1.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": load_id, "result": { "sessionId": "s1" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            let drop_1_time = Instant::now();
            drop(ws1);

            // Connection 2: must reconnect after backoff (250ms)
            let (tcp2, _) = listener.accept().await.unwrap();
            let connect_2_time = Instant::now();
            let delay1 = connect_2_time.duration_since(drop_1_time);

            let mut ws2 =
                tokio_tungstenite::accept_hdr_async(tcp2, |_req: &Request, resp: Response| {
                    Ok(resp)
                })
                .await
                .unwrap();

            let msg = ws2.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws2.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            let msg = ws2.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            let load_id = v["id"].clone();
            ws2.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": load_id, "result": { "sessionId": "s1" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            let drop_2_time = Instant::now();
            drop(ws2);

            // Connection 3: must reconnect after larger backoff (500ms)
            let (tcp3, _) = listener.accept().await.unwrap();
            let connect_3_time = Instant::now();
            let delay2 = connect_3_time.duration_since(drop_2_time);

            assert!(
                delay1 >= Duration::from_millis(180),
                "delay 1 should be around 250ms, got: {delay1:?}"
            );
            assert!(
                delay2 >= Duration::from_millis(380),
                "delay 2 should be around 500ms, got: {delay2:?}"
            );
            assert!(
                delay2 > delay1,
                "successive reconnect delays must grow: delay1={delay1:?}, delay2={delay2:?}"
            );

            let mut ws3 =
                tokio_tungstenite::accept_hdr_async(tcp3, |_req: &Request, resp: Response| {
                    Ok(resp)
                })
                .await
                .unwrap();
            let msg = ws3.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws3.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
            drop(ws3);
        })
    })
    .await;

    let opts = DriverOpts::new(url, "secret", Target::Attach("s1".to_string()));
    let (handle, mut rx) = start(opts).await.expect("start driver");

    // Server task handles connection 1, connection 2, connection 3 and verifies delays
    tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("server task timed out")
        .unwrap();

    let mut attempt_2_seen = false;
    let mut attempt_3_seen = false;
    while let Ok(evt) = rx.try_recv() {
        if let UiEvent::State(s) = evt
            && let ConnectionState::Reconnecting { attempt } = s.connection
        {
            if attempt == 2 {
                attempt_2_seen = true;
            }
            if attempt == 3 {
                attempt_3_seen = true;
            }
        }
    }

    assert!(attempt_2_seen, "must see Reconnecting attempt 2");
    assert!(attempt_3_seen, "must see Reconnecting attempt 3");

    let _ = handle.send(UiCommand::Shutdown);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_driver_session_info_finds_target_on_page_3() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            // 1. initialize
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "initialize");
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 2. session/load
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/load");
            let load_id = v["id"].clone();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": load_id, "result": { "sessionId": "target-ses" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 3. session/list page 1 (50 dummy sessions)
            let mut v1 =
                serde_json::from_str::<Value>(ws.next().await.unwrap().unwrap().to_text().unwrap())
                    .unwrap();
            if v1["method"] == "_honk/model/list" {
                v1 = serde_json::from_str::<Value>(
                    ws.next().await.unwrap().unwrap().to_text().unwrap(),
                )
                .unwrap();
            }
            assert_eq!(v1["method"], "session/list");
            let mut p1_sessions = Vec::new();
            for i in 0..50 {
                p1_sessions.push(json!({
                    "sessionId": format!("dummy_p1_{i}"),
                    "title": format!("Dummy {i}"),
                    "cwd": "/dummy",
                }));
            }
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v1["id"],
                    "result": {
                        "sessions": p1_sessions,
                        "nextCursor": "page2_cursor"
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 4. session/list page 2 (50 dummy sessions)
            let mut v2 =
                serde_json::from_str::<Value>(ws.next().await.unwrap().unwrap().to_text().unwrap())
                    .unwrap();
            if v2["method"] == "_honk/model/list" {
                v2 = serde_json::from_str::<Value>(
                    ws.next().await.unwrap().unwrap().to_text().unwrap(),
                )
                .unwrap();
            }
            assert_eq!(v2["method"], "session/list");
            assert_eq!(v2["params"]["cursor"], "page2_cursor");
            let mut p2_sessions = Vec::new();
            for i in 0..50 {
                p2_sessions.push(json!({
                    "sessionId": format!("dummy_p2_{i}"),
                    "title": format!("Dummy {i}"),
                    "cwd": "/dummy",
                }));
            }
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v2["id"],
                    "result": {
                        "sessions": p2_sessions,
                        "nextCursor": "page3_cursor"
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 5. session/list page 3 (contains target-ses)
            let mut v3 =
                serde_json::from_str::<Value>(ws.next().await.unwrap().unwrap().to_text().unwrap())
                    .unwrap();
            if v3["method"] == "_honk/model/list" {
                v3 = serde_json::from_str::<Value>(
                    ws.next().await.unwrap().unwrap().to_text().unwrap(),
                )
                .unwrap();
            }
            assert_eq!(v3["method"], "session/list");
            assert_eq!(v3["params"]["cursor"], "page3_cursor");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v3["id"],
                    "result": {
                        "sessions": [
                            {
                                "sessionId": "target-ses",
                                "title": "Deep Session Title",
                                "cwd": "/deep/work/dir"
                            }
                        ]
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        })
    })
    .await;

    let opts = DriverOpts::new(url, "secret", Target::Attach("target-ses".to_string()));
    let (handle, mut rx) = start(opts).await.expect("start driver");

    let mut found_session_info = false;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            Ok(Some(UiEvent::SessionInfo { title, cwd })) => {
                if title.as_deref() == Some("Deep Session Title")
                    && cwd.as_deref() == Some("/deep/work/dir")
                {
                    found_session_info = true;
                    break;
                }
            }
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(_) => {}
        }
    }

    assert!(
        found_session_info,
        "driver must follow nextCursor to page 3 and find session title and cwd"
    );

    let _ = handle.send(UiCommand::Shutdown);
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_driver_forwards_known_cwd_to_session_list() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            // 1. initialize
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "initialize");
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 2. session/new
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/new");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "sessionId": "s_new",
                        "cwd": "/test/known/driver/cwd"
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 3. session/load
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/load");
            let load_id = v["id"].clone();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": load_id, "result": { "sessionId": "s_new" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 4. session/list must have cwd forwarded
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/list");
            assert_eq!(v["params"]["cwd"], "/test/known/driver/cwd");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "sessions": [
                            {
                                "sessionId": "s_new",
                                "title": "New Session",
                                "cwd": "/test/known/driver/cwd"
                            }
                        ]
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        })
    })
    .await;

    let mut opts = DriverOpts::new(
        url,
        "secret",
        Target::New {
            cwd: PathBuf::from("/test/known/driver/cwd"),
            extensions: None,
            mcp: None,
        },
    );
    opts.no_swarm = true;
    let (handle, mut rx) = start(opts).await.expect("start driver");

    let mut found_session_info = false;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            Ok(Some(UiEvent::SessionInfo { title, cwd })) => {
                if title.as_deref() == Some("New Session")
                    && cwd.as_deref() == Some("/test/known/driver/cwd")
                {
                    found_session_info = true;
                    break;
                }
            }
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(_) => {}
        }
    }

    assert!(
        found_session_info,
        "driver must forward known cwd to session/list and emit SessionInfo"
    );

    let _ = handle.send(UiCommand::Shutdown);
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_driver_session_info_terminates_on_repeated_cursor() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            // 1. initialize
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 2. session/load
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            let load_id = v["id"].clone();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": load_id, "result": { "sessionId": "target-ses" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 3. session/list page 1 returns loop_cursor
            let mut v1 =
                serde_json::from_str::<Value>(ws.next().await.unwrap().unwrap().to_text().unwrap())
                    .unwrap();
            if v1["method"] == "_honk/model/list" {
                v1 = serde_json::from_str::<Value>(
                    ws.next().await.unwrap().unwrap().to_text().unwrap(),
                )
                .unwrap();
            }
            assert_eq!(v1["method"], "session/list");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v1["id"],
                    "result": {
                        "sessions": [],
                        "nextCursor": "loop_cursor"
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 4. session/list page 2 returns loop_cursor again
            let mut v2 =
                serde_json::from_str::<Value>(ws.next().await.unwrap().unwrap().to_text().unwrap())
                    .unwrap();
            if v2["method"] == "_honk/model/list" {
                v2 = serde_json::from_str::<Value>(
                    ws.next().await.unwrap().unwrap().to_text().unwrap(),
                )
                .unwrap();
            }
            assert_eq!(v2["method"], "session/list");
            assert_eq!(v2["params"]["cursor"], "loop_cursor");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v2["id"],
                    "result": {
                        "sessions": [],
                        "nextCursor": "loop_cursor"
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        })
    })
    .await;

    let opts = DriverOpts::new(url, "secret", Target::Attach("target-ses".to_string()));
    let (handle, mut rx) = start(opts).await.expect("start driver");

    let mut session_info_seen = false;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            Ok(Some(UiEvent::SessionInfo { .. })) => {
                session_info_seen = true;
                break;
            }
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(_) => {}
        }
    }

    assert!(
        session_info_seen,
        "driver must terminate paging loop on repeated cursor and emit SessionInfo"
    );

    let _ = handle.send(UiCommand::Shutdown);
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_driver_dump_stale_emits_history_load_failed() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            // 1. initialize
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 2. session/load
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "sessionId": "target-ses" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 3. Respond stale: true to _honk/history/page, ignoring other startup requests.
            while let Some(Ok(msg)) = ws.next().await {
                let Ok(text) = msg.to_text() else { continue };
                let Ok(v) = serde_json::from_str::<Value>(text) else {
                    continue;
                };
                if v["method"] == "_honk/history/page" {
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": v["id"],
                            "result": {
                                "frames": [],
                                "hasMore": false,
                                "nextBefore": null,
                                "stale": true
                            }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    // Keep the socket open until the driver shuts down so the
                    // close frame does not race ahead of the stale reply.
                    while let Some(Ok(_)) = ws.next().await {}
                    break;
                }
            }
        })
    })
    .await;

    let opts = DriverOpts::new(url, "secret", Target::Attach("target-ses".to_string()));
    let (handle, mut rx) = start(opts).await.expect("start driver");
    handle
        .send(UiCommand::DumpFullHistory {
            before: "log:1:10".into(),
        })
        .expect("send DumpFullHistory");

    let mut failed_is_dump = None;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            Ok(Some(UiEvent::DumpFullHistoryReady(_))) => {
                panic!("stale :dump must not emit DumpFullHistoryReady");
            }
            Ok(Some(UiEvent::HistoryLoadFailed { message, is_dump })) => {
                assert!(
                    message.contains("retry :dump"),
                    "unexpected message: {message}"
                );
                failed_is_dump = Some(is_dump);
                break;
            }
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(_) => {}
        }
    }

    assert_eq!(failed_is_dump, Some(true));
    let _ = handle.send(UiCommand::Shutdown);
    let _ = server_task.await;
}

/// Drives `Target::New` with a pigeon configured and returns the session id
/// and the first pigeon-related notice, failing on any fatal event.
async fn new_session_pigeon_notice(
    h: &HonkdHarness,
    cwd: &Path,
    pigeon: honk::pigeon::PigeonSettings,
) -> (String, honk::chat::Notice) {
    let mut opts = DriverOpts::new(
        h.ws_url(),
        h.secret(),
        Target::New {
            cwd: cwd.to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );
    opts.pigeon = Some(pigeon);
    let (_handle, mut rx) = start(opts).await.expect("start driver");

    let mut session_id = None;
    let mut attached = false;
    let mut notice = None;
    let deadline = Instant::now() + Duration::from_secs(15);
    while notice.is_none() || !attached {
        let evt = tokio::time::timeout_at(deadline.into(), rx.recv())
            .await
            .expect("timed out waiting for session + pigeon notice")
            .expect("driver stream ended");
        match evt {
            UiEvent::SessionNew { result } => {
                session_id = result
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .map(str::to_string);
            }
            UiEvent::Attached { .. } => attached = true,
            UiEvent::Notice(n) if n.text.starts_with("pigeon:") => notice = Some(n),
            UiEvent::Fatal(f) => panic!("fatal: {f}"),
            _ => {}
        }
    }
    (
        session_id.expect("SessionNew carried a sessionId"),
        notice.unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_session_is_registered_with_pigeon() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        return;
    };
    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;
    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let p = support::pigeon_stub::StubPigeon::start(Default::default()).await;

    let (sid, notice) = new_session_pigeon_notice(
        &h,
        tmp.path(),
        honk::pigeon::PigeonSettings {
            url: p.url.clone(),
            token_file: None,
        },
    )
    .await;

    assert_eq!(notice.kind, honk::chat::NoticeKind::Info, "{notice:?}");
    let seen = p.seen();
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert_eq!(seen[0].path, "/goose/sessions");
    assert_eq!(seen[0].body["session_id"], sid.as_str());
    assert_eq!(seen[0].body["endpoint"], h.ws_url().as_str());
    assert_eq!(seen[0].body["auth_token"], h.secret().as_str());
    assert_eq!(seen[0].body["cwd"], tmp.path().to_string_lossy().as_ref());
    assert_eq!(seen[1].path, "/stop");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_session_pigeon_failure_is_a_warning_not_fatal() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        return;
    };
    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;
    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead = format!("http://{}", l.local_addr().unwrap());
    drop(l);

    let (_sid, notice) = new_session_pigeon_notice(
        &h,
        tmp.path(),
        honk::pigeon::PigeonSettings {
            url: dead,
            token_file: None,
        },
    )
    .await;
    assert_eq!(notice.kind, honk::chat::NoticeKind::Warning, "{notice:?}");
    assert!(notice.text.contains("not registered"), "{notice:?}");
}

/// A fake oc-tags that records its argv to `<dir>/argv` (one per line) after
/// `delay` seconds, then prints what oc-tags prints on success.
///
/// The script is written by a child process: written from this one, its
/// write fd can leak into a concurrent test's fork and make exec'ing it fail
/// with ETXTBSY ("Text file busy").
fn fake_oc_tags(dir: &Path, delay: &str) -> (String, PathBuf) {
    use std::io::Write;
    let argv = dir.join("argv");
    let bin = dir.join("oc-tags");
    let body = format!(
        "#!/bin/sh\nsleep {delay}\nfor a in \"$@\"; do printf '%s\\n' \"$a\"; done > '{}'\necho \"Tagged session '$4' as '$3'\"\n",
        argv.display()
    );
    let mut child = Command::new("/bin/sh")
        .args(["-c", "cat > \"$1\" && chmod 755 \"$1\"", "sh"])
        .arg(&bin)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(body.as_bytes()).unwrap();
    drop(stdin);
    assert!(child.wait().unwrap().success());
    (bin.to_string_lossy().into_owned(), argv)
}

fn new_target(cwd: &Path) -> Target {
    Target::New {
        cwd: cwd.to_path_buf(),
        extensions: None,
        mcp: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_session_is_tagged_in_oc_tags() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        return;
    };
    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;
    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let (bin, argv) = fake_oc_tags(tmp.path(), "0");

    let mut opts = DriverOpts::new(h.ws_url(), h.secret(), new_target(tmp.path()));
    opts.tag = Some(honk::octags::TagAction::Explicit(
        honk::octags::TagSettings {
            tag: "honk".to_string(),
            bin,
            timeout: Duration::from_secs(10),
        },
    ));
    let (_handle, mut rx) = start(opts).await.expect("start driver");

    let mut sid = None;
    let mut notice = None;
    let deadline = Instant::now() + Duration::from_secs(15);
    while notice.is_none() {
        let evt = tokio::time::timeout_at(deadline.into(), rx.recv())
            .await
            .expect("timed out waiting for the tag notice")
            .expect("driver stream ended");
        match evt {
            UiEvent::SessionNew { result } => {
                sid = result
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .map(str::to_string);
            }
            UiEvent::Notice(n) if n.text.starts_with("Tag:") => notice = Some(n),
            UiEvent::Fatal(f) => panic!("fatal: {f}"),
            _ => {}
        }
    }
    let sid = sid.expect("SessionNew came before the tag notice");
    let notice = notice.unwrap();
    assert_eq!(notice.kind, honk::chat::NoticeKind::Info, "{notice:?}");
    assert_eq!(
        notice.text,
        format!("Tag: Tagged session 'goose:{sid}' as 'honk'")
    );
    assert_eq!(
        std::fs::read_to_string(argv).unwrap(),
        format!("set\n--\nhonk\ngoose:{sid}\n")
    );
}

fn fake_oc_tags_with_which(dir: &Path) -> (String, PathBuf) {
    use std::io::Write;
    let argv = dir.join("argv");
    let bin = dir.join("oc-tags");
    let body = format!(
        r#"#!/bin/sh
for a in "$@"; do printf '%s\n' "$a"; done >> '{}'
if [ "$1" = 'which' ]; then
  printf 'honk\tsession\tses_root\tsession\n'
elif [ "$1" = 'set' ]; then
  echo "Tagged session '$4' as '$3'"
fi
"#,
        argv.display()
    );
    let mut child = Command::new("/bin/sh")
        .args(["-c", "cat > \"$1\" && chmod 755 \"$1\"", "sh"])
        .arg(&bin)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(body.as_bytes()).unwrap();
    drop(stdin);
    assert!(child.wait().unwrap().success());
    (bin.to_string_lossy().into_owned(), argv)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_session_inherits_launcher_tag() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        return;
    };
    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;
    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let (bin, argv) = fake_oc_tags_with_which(tmp.path());

    let mut opts = DriverOpts::new(h.ws_url(), h.secret(), new_target(tmp.path()));
    opts.tag = Some(honk::octags::TagAction::Inherit(
        honk::octags::InheritSettings {
            launcher: "ses_launcher".to_string(),
            bin,
            custom_bin: true,
            which_timeout: Duration::from_secs(5),
            set_timeout: Duration::from_secs(10),
        },
    ));
    let (_handle, mut rx) = start(opts).await.expect("start driver");

    let mut sid = None;
    let mut notice = None;
    let deadline = Instant::now() + Duration::from_secs(15);
    while notice.is_none() {
        let evt = tokio::time::timeout_at(deadline.into(), rx.recv())
            .await
            .expect("timed out waiting for the tag notice")
            .expect("driver stream ended");
        match evt {
            UiEvent::SessionNew { result } => {
                sid = result
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .map(str::to_string);
            }
            UiEvent::Notice(n) if n.text.starts_with("Tag:") => notice = Some(n),
            UiEvent::Fatal(f) => panic!("fatal: {f}"),
            _ => {}
        }
    }
    let sid = sid.expect("SessionNew came before the tag notice");
    let notice = notice.unwrap();
    assert_eq!(notice.kind, honk::chat::NoticeKind::Info, "{notice:?}");
    assert_eq!(
        notice.text,
        format!("Tag: Tagged session 'goose:{sid}' as 'honk' (inherited from ses_root)")
    );
    assert_eq!(
        std::fs::read_to_string(argv).unwrap(),
        format!("which\n--\nses_launcher\nset\n--\nhonk\ngoose:{sid}\n")
    );
}

/// `:q` straight after `--new` must not lose the tag: shutdown waits (up to a
/// grace) for tagging still in flight, as it does for pigeon registration.
#[tokio::test(flavor = "multi_thread")]
async fn test_quick_quit_after_new_still_tags() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        return;
    };
    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;
    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let (bin, argv) = fake_oc_tags(tmp.path(), "1");

    let mut opts = DriverOpts::new(h.ws_url(), h.secret(), new_target(tmp.path()));
    opts.tag = Some(honk::octags::TagAction::Explicit(
        honk::octags::TagSettings {
            tag: "honk".to_string(),
            bin,
            timeout: Duration::from_secs(10),
        },
    ));
    let (handle, mut rx) = start(opts).await.expect("start driver");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let evt = tokio::time::timeout_at(deadline.into(), rx.recv())
            .await
            .expect("timed out waiting for SessionNew")
            .expect("driver stream ended");
        match evt {
            UiEvent::SessionNew { .. } => break,
            UiEvent::Fatal(f) => panic!("fatal: {f}"),
            _ => {}
        }
    }
    handle.send(UiCommand::Shutdown).expect("send shutdown");
    tokio::time::timeout(Duration::from_secs(10), handle.join())
        .await
        .expect("driver did not stop")
        .expect("driver task panicked");
    assert!(
        argv.exists(),
        "oc-tags must have finished before the driver stopped"
    );
}

/// An oc-tags slower than the exit grace must not hold quitting hostage: the
/// driver stops after the grace (not the 10s tag timeout) and reports the tag
/// as unconfirmed, on the channel run_app drains after join.
#[tokio::test(flavor = "multi_thread")]
async fn test_quit_with_slow_oc_tags_waits_only_the_grace_and_says_unconfirmed() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        return;
    };
    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;
    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let (bin, _argv) = fake_oc_tags(tmp.path(), "30");

    let mut opts = DriverOpts::new(h.ws_url(), h.secret(), new_target(tmp.path()));
    opts.tag = Some(honk::octags::TagAction::Explicit(
        honk::octags::TagSettings {
            tag: "honk".to_string(),
            bin,
            timeout: Duration::from_secs(10),
        },
    ));
    let (handle, mut rx) = start(opts).await.expect("start driver");
    let deadline = Instant::now() + Duration::from_secs(15);
    let sid = loop {
        let evt = tokio::time::timeout_at(deadline.into(), rx.recv())
            .await
            .expect("timed out waiting for SessionNew")
            .expect("driver stream ended");
        match evt {
            UiEvent::SessionNew { result } => {
                break result["sessionId"].as_str().unwrap().to_string();
            }
            UiEvent::Fatal(f) => panic!("fatal: {f}"),
            _ => {}
        }
    };
    let quit_at = Instant::now();
    handle.send(UiCommand::Shutdown).expect("send shutdown");
    tokio::time::timeout(Duration::from_secs(8), handle.join())
        .await
        .expect("driver waited past the grace for a slow oc-tags")
        .expect("driver task panicked");
    assert!(
        quit_at.elapsed() < Duration::from_secs(6),
        "{:?}",
        quit_at.elapsed()
    );
    let mut unconfirmed = None;
    while let Ok(evt) = rx.try_recv() {
        if let UiEvent::Notice(n) = evt
            && n.text.starts_with("Tag:")
        {
            unconfirmed = Some(n);
        }
    }
    let n = unconfirmed.expect("an unconfirmed-tag warning after join");
    assert_eq!(n.kind, honk::chat::NoticeKind::Warning, "{n:?}");
    assert_eq!(
        n.text,
        format!(
            "Tag: 'honk' for goose:{sid} was not confirmed before exit; check with: oc-tags which goose:{sid}"
        )
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_quit_with_slow_which_waits_only_the_grace_and_says_unconfirmed_inheritance() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        return;
    };
    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;
    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let (bin, _argv) = fake_oc_tags(tmp.path(), "30");

    let mut opts = DriverOpts::new(h.ws_url(), h.secret(), new_target(tmp.path()));
    opts.tag = Some(honk::octags::TagAction::Inherit(
        honk::octags::InheritSettings {
            launcher: "ses_launcher".to_string(),
            bin,
            custom_bin: true,
            which_timeout: Duration::from_secs(10),
            set_timeout: Duration::from_secs(10),
        },
    ));
    let (handle, mut rx) = start(opts).await.expect("start driver");
    let deadline = Instant::now() + Duration::from_secs(15);
    let sid = loop {
        let evt = tokio::time::timeout_at(deadline.into(), rx.recv())
            .await
            .expect("timed out waiting for SessionNew")
            .expect("driver stream ended");
        match evt {
            UiEvent::SessionNew { result } => {
                break result["sessionId"].as_str().unwrap().to_string();
            }
            UiEvent::Fatal(f) => panic!("fatal: {f}"),
            _ => {}
        }
    };
    let quit_at = Instant::now();
    handle.send(UiCommand::Shutdown).expect("send shutdown");
    tokio::time::timeout(Duration::from_secs(8), handle.join())
        .await
        .expect("driver waited past the grace for a slow oc-tags which")
        .expect("driver task panicked");
    assert!(
        quit_at.elapsed() < Duration::from_secs(6),
        "{:?}",
        quit_at.elapsed()
    );
    let mut unconfirmed = None;
    while let Ok(evt) = rx.try_recv() {
        if let UiEvent::Notice(n) = evt
            && n.text.starts_with("Tag:")
        {
            unconfirmed = Some(n);
        }
    }
    let n = unconfirmed.expect("an unconfirmed-inheritance warning after join");
    assert_eq!(n.kind, honk::chat::NoticeKind::Warning, "{n:?}");
    assert_eq!(
        n.text,
        format!(
            "Tag: tag inheritance from ses_launcher did not finish before exit; to apply it: oc-tags which ses_launcher, then oc-tags set -- <tag> goose:{sid}"
        )
    );
}

fn fake_oc_tags_with_skip(dir: &Path) -> (String, PathBuf) {
    use std::io::Write;
    let argv = dir.join("argv");
    let bin = dir.join("oc-tags");
    let body = format!(
        r#"#!/bin/sh
for a in "$@"; do printf '%s\n' "$a"; done >> '{}'
if [ "$1" = 'which' ]; then
  printf 'auto:honk\tdir\t\tauto\n'
fi
"#,
        argv.display()
    );
    let mut child = Command::new("/bin/sh")
        .args(["-c", "cat > \"$1\" && chmod 755 \"$1\"", "sh"])
        .arg(&bin)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(body.as_bytes()).unwrap();
    drop(stdin);
    assert!(child.wait().unwrap().success());
    (bin.to_string_lossy().into_owned(), argv)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_quit_after_inheritance_skip_says_nothing() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        return;
    };
    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;
    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let (bin, _argv) = fake_oc_tags_with_skip(tmp.path());

    let mut opts = DriverOpts::new(h.ws_url(), h.secret(), new_target(tmp.path()));
    opts.tag = Some(honk::octags::TagAction::Inherit(
        honk::octags::InheritSettings {
            launcher: "ses_launcher".to_string(),
            bin,
            custom_bin: true,
            which_timeout: Duration::from_secs(5),
            set_timeout: Duration::from_secs(5),
        },
    ));
    let (handle, mut rx) = start(opts).await.expect("start driver");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let evt = tokio::time::timeout_at(deadline.into(), rx.recv())
            .await
            .expect("timed out waiting for SessionNew")
            .expect("driver stream ended");
        match evt {
            UiEvent::SessionNew { .. } => break,
            UiEvent::Fatal(f) => panic!("fatal: {f}"),
            _ => {}
        }
    }
    // Let driver finish the which query (which takes a couple ms)
    tokio::time::sleep(Duration::from_millis(50)).await;
    handle.send(UiCommand::Shutdown).expect("send shutdown");
    tokio::time::timeout(Duration::from_secs(8), handle.join())
        .await
        .expect("driver did not stop")
        .expect("driver task panicked");
    let mut tag_notices = Vec::new();
    while let Ok(evt) = rx.try_recv() {
        if let UiEvent::Notice(n) = evt
            && n.text.starts_with("Tag:")
        {
            tag_notices.push(n);
        }
    }
    assert!(
        tag_notices.is_empty(),
        "expected no tag notices, got: {tag_notices:?}"
    );
}

fn fake_oc_tags_which_immediate_set_sleeps(dir: &Path) -> (String, PathBuf) {
    use std::io::Write;
    let argv = dir.join("argv");
    let bin = dir.join("oc-tags");
    let body = format!(
        r#"#!/bin/sh
for a in "$@"; do printf '%s\n' "$a"; done >> '{}'
if [ "$1" = 'which' ]; then
  printf 'honk\tsession\tses_root\tsession\n'
elif [ "$1" = 'set' ]; then
  sleep 30
  echo "Tagged session '$4' as '$3'"
fi
"#,
        argv.display()
    );
    let mut child = Command::new("/bin/sh")
        .args(["-c", "cat > \"$1\" && chmod 755 \"$1\"", "sh"])
        .arg(&bin)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(body.as_bytes()).unwrap();
    drop(stdin);
    assert!(child.wait().unwrap().success());
    (bin.to_string_lossy().into_owned(), argv)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_quit_with_slow_set_during_inheritance_says_unconfirmed_explicit_tag() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        return;
    };
    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;
    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let (bin, _argv) = fake_oc_tags_which_immediate_set_sleeps(tmp.path());

    let mut opts = DriverOpts::new(h.ws_url(), h.secret(), new_target(tmp.path()));
    opts.tag = Some(honk::octags::TagAction::Inherit(
        honk::octags::InheritSettings {
            launcher: "ses_launcher".to_string(),
            bin,
            custom_bin: true,
            which_timeout: Duration::from_secs(5),
            set_timeout: Duration::from_secs(10),
        },
    ));
    let (handle, mut rx) = start(opts).await.expect("start driver");
    let deadline = Instant::now() + Duration::from_secs(15);
    let sid = loop {
        let evt = tokio::time::timeout_at(deadline.into(), rx.recv())
            .await
            .expect("timed out waiting for SessionNew")
            .expect("driver stream ended");
        match evt {
            UiEvent::SessionNew { result } => {
                break result["sessionId"].as_str().unwrap().to_string();
            }
            UiEvent::Fatal(f) => panic!("fatal: {f}"),
            _ => {}
        }
    };
    // Wait briefly so which finishes and set begins sleeping
    tokio::time::sleep(Duration::from_millis(50)).await;
    let quit_at = Instant::now();
    handle.send(UiCommand::Shutdown).expect("send shutdown");
    tokio::time::timeout(Duration::from_secs(8), handle.join())
        .await
        .expect("driver waited past the grace for a slow set")
        .expect("driver task panicked");
    assert!(
        quit_at.elapsed() < Duration::from_secs(6),
        "{:?}",
        quit_at.elapsed()
    );
    let mut unconfirmed = None;
    while let Ok(evt) = rx.try_recv() {
        if let UiEvent::Notice(n) = evt
            && n.text.starts_with("Tag:")
        {
            unconfirmed = Some(n);
        }
    }
    let n = unconfirmed.expect("an unconfirmed-tag warning after join");
    assert_eq!(n.kind, honk::chat::NoticeKind::Warning, "{n:?}");
    assert_eq!(
        n.text,
        format!(
            "Tag: 'honk' for goose:{sid} was not confirmed before exit; check with: oc-tags which goose:{sid}"
        )
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_self_compact_ownership_stays_own_and_no_steer_warning() {
    let Some(g) = StubGoose::start_or_skip().await else {
        eprintln!("skipping test: StubGoose unset");
        return;
    };
    let Some(honkd_bin) = find_honkd_bin() else {
        eprintln!("skipping test: honkd binary not found");
        return;
    };

    let h = HonkdHarness::spawn(&honkd_bin, &g.url(), g.secret_file(), None).await;

    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let opts = DriverOpts::new(
        h.ws_url(),
        h.secret(),
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );

    let (handle, mut rx) = start(opts).await.expect("start driver");

    let mut attached_sid = None;
    let start_time = std::time::Instant::now();
    while let Some(evt) = rx.recv().await {
        match &evt {
            UiEvent::SessionNew { result } => {
                if let Some(s) = result.get("sessionId").and_then(Value::as_str) {
                    attached_sid = Some(s.to_string());
                }
            }
            UiEvent::Attached { result } => {
                if let Some(s) = result.get("sessionId").and_then(Value::as_str) {
                    attached_sid = Some(s.to_string());
                }
            }
            UiEvent::State(s) => {
                if !s.replaying && attached_sid.is_some() {
                    break;
                }
            }
            UiEvent::Fatal(f) => panic!("fatal error during init: {f}"),
            _ => {}
        }
        if start_time.elapsed() > Duration::from_secs(10) {
            panic!("timed out waiting for session init");
        }
    }
    let sid = attached_sid.expect("session_id must be known");

    // Capability check: probe through honkd (reuses honkd's upstream session connection)
    let mut client = honk::Client::connect(&h.ws_url(), &h.secret())
        .await
        .expect("client connect to honkd");
    let tools_res = client
        .call(
            "_goose/unstable/tools/list",
            serde_json::json!({ "sessionId": sid }),
        )
        .await
        .expect("tools_list RPC call");
    assert!(
        tools_res.get("error").is_none(),
        "_goose/unstable/tools/list RPC error: {tools_res}"
    );
    let tools = tools_res
        .pointer("/result/tools")
        .and_then(Value::as_array)
        .unwrap_or_else(|| panic!("expected tools array in tools/list response, got: {tools_res}"));
    let has_self_compact = tools
        .iter()
        .any(|t| t.get("name").and_then(Value::as_str) == Some("self_compact_and_resume"));

    if !has_self_compact {
        if std::env::var("HONK_REQUIRE_SELF_COMPACT")
            .map(|v| v == "1")
            .unwrap_or(false)
        {
            panic!(
                "self_compact_and_resume tool required by HONK_REQUIRE_SELF_COMPACT=1 but not offered"
            );
        }
        eprintln!("skipping test: self_compact_and_resume tool not offered by goose under test");
        handle.send(UiCommand::Shutdown).expect("send shutdown");
        return;
    }

    g.model().push([
        Turn::ToolCall {
            tool: "self_compact_and_resume".into(),
            arguments: serde_json::json!({ "prompt": "Resume prompt" }),
        },
        Turn::Text(vec!["resumed response".into()]),
    ]);

    handle
        .send(UiCommand::Line("trigger compact".to_string()))
        .expect("send line");

    let mut full_transcript = String::new();
    let mut saw_running = false;
    let mut became_idle = false;
    let prompt_time = std::time::Instant::now();

    while let Some(evt) = rx.recv().await {
        match evt {
            UiEvent::Transcript(f) => {
                if let Some(text) = f
                    .pointer("/params/update/content/text")
                    .and_then(Value::as_str)
                {
                    full_transcript.push_str(text);
                }
            }
            UiEvent::Notice(notice) => {
                assert!(
                    !notice.text.to_lowercase().contains("steer")
                        && !notice.text.to_lowercase().contains("unconsumed"),
                    "unexpected steer warning: {:?}",
                    notice
                );
            }
            UiEvent::State(s) => {
                if s.run_state.is_running() {
                    saw_running = true;
                    assert_eq!(
                        s.ownership,
                        honk::chat::Ownership::Own,
                        "ownership must remain Own during self-compaction and resume"
                    );
                }
                if s.run_state == RunState::Idle && full_transcript.contains("resumed response") {
                    became_idle = true;
                    break;
                }
            }
            UiEvent::Fatal(f) => panic!("fatal error during prompt: {f}"),
            _ => {}
        }
        if prompt_time.elapsed() > Duration::from_secs(15) {
            panic!("timed out waiting for prompt response; text so far: {full_transcript}");
        }
    }

    assert!(saw_running, "must have seen running state");
    assert!(became_idle, "driver state should be Idle");
    assert!(
        full_transcript.contains("resumed response"),
        "transcript must contain resumed response: {full_transcript}"
    );

    handle.send(UiCommand::Shutdown).expect("send shutdown");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_mcp_driver_e2e_fake_goose() {
    let fake = honk_testgoose::FakeGoose::start().await;
    let Some(honkd_bin) = find_honkd_bin() else {
        eprintln!("skipping test: honkd binary not found");
        return;
    };

    let temp_cat_dir = tempfile::tempdir().unwrap();
    let cat_path = temp_cat_dir.path().join("opencode.json");
    let cat_json = json!({
        "mcp": {
            "local-test": {
                "type": "local",
                "command": ["/bin/sh"],
                "args": ["-c", "echo local-test"]
            },
            "slack": {
                "type": "local",
                "command": ["/bin/sh"],
                "args": ["-c", "echo slack"]
            },
            "slack-ro": {
                "type": "local",
                "command": ["/bin/sh"],
                "args": ["-c", "echo slack-ro"]
            }
        }
    });
    std::fs::write(&cat_path, cat_json.to_string()).unwrap();

    let cat_str = cat_path.to_str().unwrap();
    let h = HonkdHarness::spawn_with_extra(
        &honkd_bin,
        &fake.url(),
        fake.secret_file(),
        None,
        &[
            "--allow-unpatched-upstream",
            "--mcp-catalog",
            cat_str,
            "--mcp-no-confirm",
            "slack-ro",
        ],
    )
    .await;

    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let opts = DriverOpts::new(
        h.ws_url(),
        h.secret(),
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: Some(honk::chat::McpLaunchConfig {
                names: vec!["slack-ro".into()],
                confirm: vec![],
            }),
        },
    );

    let (handle, mut rx) = start(opts).await.expect("start driver");

    // Collect until attached
    let mut session_new_seen = false;
    let mut attached_seen = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && !attached_seen {
        if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            match evt {
                UiEvent::SessionNew { .. } => session_new_seen = true,
                UiEvent::Attached { .. } => attached_seen = true,
                _ => {}
            }
        }
    }
    assert!(session_new_seen);
    assert!(attached_seen);

    // Send /mcp list
    handle
        .send(UiCommand::Line("/mcp".into()))
        .expect("send /mcp");
    let mut list_notice_seen = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && !list_notice_seen {
        if let Ok(Some(UiEvent::Notice(n))) =
            tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
            && n.text.contains("on slack-ro")
            && n.text.contains("off slack !")
        {
            list_notice_seen = true;
            break;
        }
    }
    assert!(list_notice_seen, "expected /mcp list notice");

    // Enable slack with confirm
    handle
        .send(UiCommand::Line("/mcp enable slack!".into()))
        .expect("send /mcp enable slack!");
    let mut enable_notice_seen = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && !enable_notice_seen {
        if let Ok(Some(UiEvent::Notice(n))) =
            tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
            && n.text.contains("mcp: slack on (replaced slack-ro)")
        {
            enable_notice_seen = true;
            break;
        }
    }
    assert!(enable_notice_seen, "expected slack enable notice");

    // Disable slack
    handle
        .send(UiCommand::Line("/mcp disable slack".into()))
        .expect("send /mcp disable");
    let mut disable_notice_seen = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && !disable_notice_seen {
        if let Ok(Some(UiEvent::Notice(n))) =
            tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
            && n.text.contains("mcp: slack off")
        {
            disable_notice_seen = true;
            break;
        }
    }
    assert!(disable_notice_seen, "expected slack disable notice");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_session_enables_swarm_by_default_and_surfaces_failure_as_notice() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            // 1. initialize
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 2. session/new
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/new");
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "sessionId": "s_new" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 3. _honk/mcp/enable
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "_honk/mcp/enable");
            assert_eq!(v["params"]["sessionId"], "s_new");
            assert_eq!(v["params"]["names"], json!(["swarm"]));
            // Return JSON-RPC error
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "error": { "code": -32601, "message": "MCP catalog not configured" }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 4. session/load
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/load");
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "sessionId": "s_new" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // Keep alive until test finishes
            let _ = ws.next().await;
        })
    })
    .await;

    let tmp = tempfile::tempdir().unwrap();
    let opts = DriverOpts::new(
        url,
        "sekrit",
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );

    let (handle, mut rx) = start(opts).await.unwrap();

    let mut notice_seen = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            match evt {
                UiEvent::Notice(n) => {
                    if n.text.contains("MCP catalog not configured") {
                        assert_eq!(
                            n.kind,
                            honk::chat::NoticeKind::Info,
                            "failure must be dim (NoticeKind::Info)"
                        );
                        notice_seen = true;
                        break;
                    }
                }
                UiEvent::Fatal(f) => panic!("unexpected fatal: {f}"),
                _ => {}
            }
        }
    }

    assert!(
        notice_seen,
        "expected dim notice about swarm enable failure"
    );
    let _ = handle.send(UiCommand::Shutdown);
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_session_no_swarm_flag_skips_enable() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            // 1. initialize
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 2. session/new
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/new");
            assert_eq!(v["params"]["_meta"]["honk"]["swarm"], false);
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "sessionId": "s_new" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 3. session/load directly (NO _honk/mcp/enable)
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(
                v["method"], "session/load",
                "expected session/load, not _honk/mcp/enable"
            );
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "sessionId": "s_new" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            let _ = ws.next().await;
        })
    })
    .await;

    let tmp = tempfile::tempdir().unwrap();
    let mut opts = DriverOpts::new(
        url,
        "sekrit",
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );
    opts.no_swarm = true;

    let (handle, mut rx) = start(opts).await.unwrap();

    let mut attached = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            match evt {
                UiEvent::Attached { .. } => {
                    attached = true;
                    break;
                }
                UiEvent::Fatal(f) => panic!("unexpected fatal: {f}"),
                _ => {}
            }
        }
    }

    assert!(attached, "expected session to attach successfully");
    let _ = handle.send(UiCommand::Shutdown);
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_session_swarm_enable_timeout_surfaces_in_progress_notice() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            // 1. initialize
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 2. session/new
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/new");
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "sessionId": "s_new" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 3. _honk/mcp/enable (do NOT answer it - let it time out after 5s)
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "_honk/mcp/enable");

            // 4. session/load (arrives after the 5s timeout)
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/load");
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "sessionId": "s_new" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // Keep alive
            let _ = ws.next().await;
        })
    })
    .await;

    let tmp = tempfile::tempdir().unwrap();
    let opts = DriverOpts::new(
        url,
        "sekrit",
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );

    let (handle, mut rx) = start(opts).await.unwrap();

    let mut notice_seen = false;
    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline {
        if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            match evt {
                UiEvent::Notice(n) => {
                    if n.text
                        .contains("swarm: enabling is still in progress; /mcp shows the result")
                    {
                        assert_eq!(n.kind, honk::chat::NoticeKind::Info);
                        notice_seen = true;
                        break;
                    }
                }
                UiEvent::Fatal(f) => panic!("unexpected fatal: {f}"),
                _ => {}
            }
        }
    }

    assert!(
        notice_seen,
        "expected notice: swarm: enabling is still in progress; /mcp shows the result"
    );
    let _ = handle.send(UiCommand::Shutdown);
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_session_swarm_meta_error_skips_enable_and_surfaces_notice() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            // 1. initialize
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 2. session/new with _meta.honk.swarm.error
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/new");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "sessionId": "s_new",
                        "_meta": {
                            "honk": {
                                "swarm": {
                                    "error": {
                                        "code": -32603,
                                        "message": "swarm init failed"
                                    }
                                }
                            }
                        }
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 3. session/load (MUST skip _honk/mcp/enable because _meta.honk.swarm was present)
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/load");
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "sessionId": "s_new" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            let _ = ws.next().await;
        })
    })
    .await;

    let tmp = tempfile::tempdir().unwrap();
    let opts = DriverOpts::new(
        url,
        "sekrit",
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );

    let (handle, mut rx) = start(opts).await.unwrap();

    let mut swarm_notices = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            match evt {
                UiEvent::Notice(n) => {
                    if n.text.contains("swarm:") {
                        swarm_notices.push(n.text);
                    }
                }
                UiEvent::Attached { .. } => {
                    break;
                }
                UiEvent::Fatal(f) => panic!("unexpected fatal: {f}"),
                _ => {}
            }
        }
    }

    assert_eq!(
        swarm_notices,
        vec!["swarm: swarm init failed".to_string()],
        "should surface swarm failure notice from _meta.honk.swarm.error"
    );
    let _ = handle.send(UiCommand::Shutdown);
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_session_swarm_meta_enabled_skips_enable() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            // 1. initialize
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 2. session/new with _meta.honk.swarm.enabled
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/new");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "sessionId": "s_new",
                        "_meta": {
                            "honk": {
                                "swarm": {
                                    "enabled": true
                                }
                            }
                        }
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 3. session/load (MUST skip _honk/mcp/enable because _meta.honk.swarm was present)
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/load");
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "sessionId": "s_new" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            let _ = ws.next().await;
        })
    })
    .await;

    let tmp = tempfile::tempdir().unwrap();
    let opts = DriverOpts::new(
        url,
        "sekrit",
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );

    let (handle, mut rx) = start(opts).await.unwrap();

    let mut swarm_notices = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            match evt {
                UiEvent::Notice(n) => {
                    if n.text.contains("swarm:") {
                        swarm_notices.push(n.text);
                    }
                }
                UiEvent::Attached { .. } => {
                    break;
                }
                UiEvent::Fatal(f) => panic!("unexpected fatal: {f}"),
                _ => {}
            }
        }
    }

    assert!(
        swarm_notices.is_empty(),
        "expected no swarm notices when swarm was enabled by honkd: {swarm_notices:?}"
    );
    let _ = handle.send(UiCommand::Shutdown);
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_session_swarm_meta_pending_skips_enable_and_shows_no_error() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            // 1. initialize
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 2. session/new with _meta.honk.swarm.pending
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/new");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "sessionId": "s_new",
                        "_meta": {
                            "honk": {
                                "swarm": {
                                    "pending": true
                                }
                            }
                        }
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 3. session/load (MUST skip _honk/mcp/enable because _meta.honk.swarm was present)
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/load");
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "sessionId": "s_new" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            let _ = ws.next().await;
        })
    })
    .await;

    let tmp = tempfile::tempdir().unwrap();
    let opts = DriverOpts::new(
        url,
        "sekrit",
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );

    let (handle, mut rx) = start(opts).await.unwrap();

    let mut swarm_notices = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            match evt {
                UiEvent::Notice(n) => {
                    if n.text.contains("swarm:") {
                        swarm_notices.push(n.text);
                    }
                }
                UiEvent::Attached { .. } => {
                    break;
                }
                UiEvent::Fatal(f) => panic!("unexpected fatal: {f}"),
                _ => {}
            }
        }
    }

    assert!(
        swarm_notices.is_empty(),
        "expected no error notice for pending swarm: {swarm_notices:?}"
    );
    let _ = handle.send(UiCommand::Shutdown);
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_session_with_model_sets_config_option_and_updates_recents() {
    let temp_xdg = tempfile::tempdir().unwrap();
    let recent_dir = temp_xdg.path().join("honk");

    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            // 1. initialize
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 2. session/new
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/new");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "sessionId": "s_model_new",
                        "configOptions": [
                            {"id": "model", "currentValue": "claude-opus-5-5"}
                        ]
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 3. _honk/model/list (answering with method not found so it falls back to model-only)
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "_honk/model/list");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "error": { "code": -32601, "message": "method not found" }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 4. session/set_config_option
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/set_config_option");
            assert_eq!(v["params"]["sessionId"], "s_model_new");
            assert_eq!(v["params"]["configId"], "model");
            assert_eq!(v["params"]["value"], "gemini-3.8-flash");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "configOptions": [
                            {"id": "model", "currentValue": "gemini-3.8-flash"}
                        ]
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 5. session/load
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/load");
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "sessionId": "s_model_new" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            let _ = ws.next().await;
        })
    })
    .await;

    let tmp = tempfile::tempdir().unwrap();
    let mut opts = DriverOpts::new(
        url,
        "sekrit",
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );
    opts.no_swarm = true;
    opts.model = Some("gemini-3.8-flash".into());
    opts.recent_dir = Some(recent_dir.clone());

    let (handle, mut rx) = start(opts).await.unwrap();

    let mut model_in_state = None;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            match evt {
                UiEvent::State(s) => {
                    if s.model.is_some() {
                        model_in_state = s.model;
                        break;
                    }
                }
                UiEvent::Fatal(f) => panic!("unexpected fatal: {f}"),
                _ => {}
            }
        }
    }

    assert_eq!(model_in_state.as_deref(), Some("gemini-3.8-flash"));
    let recents = honk::chat::recent::load_from(&recent_dir);
    assert_eq!(recents, vec!["gemini-3.8-flash".to_string()]);

    let _ = handle.send(UiCommand::Shutdown);
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_session_with_cross_provider_model_sets_provider_then_model() {
    let temp_xdg = tempfile::tempdir().unwrap();
    let recent_dir = temp_xdg.path().join("honk");

    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            // 1. initialize
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 2. session/new
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/new");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "sessionId": "s_cross_new",
                        "configOptions": [
                            {"id": "provider", "currentValue": "gcp_vertex_ai"},
                            {"id": "model", "currentValue": "claude-opus-5-5"}
                        ]
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 3. _honk/model/list
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "_honk/model/list");
            assert_eq!(v["params"]["allProviders"], true);
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "provider": "gcp_vertex_ai",
                        "current": "claude-opus-5-5",
                        "models": [
                            {"id": "claude-opus-5-5", "name": "Claude Opus 5.5", "source": "configured", "provider": "gcp_vertex_ai"},
                            {"id": "gpt-6-astra", "name": "GPT-6 Astra", "source": "configured", "provider": "codex_lb"}
                        ]
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 4. session/set_config_option provider
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/set_config_option");
            assert_eq!(v["params"]["sessionId"], "s_cross_new");
            assert_eq!(v["params"]["configId"], "provider");
            assert_eq!(v["params"]["value"], "codex_lb");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "configOptions": [
                            {"id": "provider", "currentValue": "codex_lb"},
                            {"id": "model", "currentValue": "default-codex"}
                        ]
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 5. session/set_config_option model
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/set_config_option");
            assert_eq!(v["params"]["sessionId"], "s_cross_new");
            assert_eq!(v["params"]["configId"], "model");
            assert_eq!(v["params"]["value"], "gpt-6-astra");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "configOptions": [
                            {"id": "provider", "currentValue": "codex_lb"},
                            {"id": "model", "currentValue": "gpt-6-astra"}
                        ]
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 6. session/load
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/load");
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "sessionId": "s_cross_new" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            let _ = ws.next().await;
        })
    })
    .await;

    let tmp = tempfile::tempdir().unwrap();
    let mut opts = DriverOpts::new(
        url,
        "sekrit",
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );
    opts.no_swarm = true;
    opts.model = Some("gpt-6-astra".into());
    opts.recent_dir = Some(recent_dir.clone());

    let (handle, mut rx) = start(opts).await.unwrap();

    let mut model_in_state = None;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            match evt {
                UiEvent::State(s) => {
                    if s.model.is_some() {
                        model_in_state = s.model;
                        break;
                    }
                }
                UiEvent::Fatal(f) => panic!("unexpected fatal: {f}"),
                _ => {}
            }
        }
    }

    assert_eq!(model_in_state.as_deref(), Some("gpt-6-astra"));
    let recents = honk::chat::recent::load_from(&recent_dir);
    assert_eq!(recents, vec!["gpt-6-astra".to_string()]);

    let _ = handle.send(UiCommand::Shutdown);
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_session_with_model_error_shows_notice_and_stays_open() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            // 1. initialize
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 2. session/new
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/new");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "sessionId": "s_model_err",
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 3. _honk/model/list (answering with method not found so it falls back to model-only)
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "_honk/model/list");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "error": { "code": -32601, "message": "method not found" }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 4. session/set_config_option -> error
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/set_config_option");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "error": {
                        "code": -32602,
                        "message": "unknown model: bad-model"
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 5. session/load (must still happen, chat stays open!)
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/load");
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "sessionId": "s_model_err" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            let _ = ws.next().await;
        })
    })
    .await;

    let tmp = tempfile::tempdir().unwrap();
    let mut opts = DriverOpts::new(
        url,
        "sekrit",
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );
    opts.no_swarm = true;
    opts.model = Some("bad-model".into());

    let (handle, mut rx) = start(opts).await.unwrap();

    let mut notice_seen = false;
    let mut attached_seen = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            match evt {
                UiEvent::Notice(n) => {
                    if n.text.contains("unknown model: bad-model") {
                        assert_eq!(n.kind, honk::chat::NoticeKind::Error);
                        notice_seen = true;
                    }
                }
                UiEvent::Attached { .. } => {
                    attached_seen = true;
                }
                UiEvent::Fatal(f) => panic!("unexpected fatal: {f}"),
                _ => {}
            }
            if notice_seen && attached_seen {
                break;
            }
        }
    }

    assert!(notice_seen, "expected error notice for failed model switch");
    assert!(attached_seen, "session must stay open and attach");

    let _ = handle.send(UiCommand::Shutdown);
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_chat_new_cross_provider_model_failure_names_step_in_error() {
    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            // 1. initialize
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 2. session/new
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/new");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "sessionId": "s_cross_err",
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 3. _honk/model/list
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "_honk/model/list");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "provider": "gcp_vertex_ai",
                        "current": "claude-opus-5-5",
                        "models": [
                            { "id": "bad-model", "name": "Bad Model", "source": "configured", "provider": "codex_lb" }
                        ]
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 4. session/set_config_option for provider -> success
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/set_config_option");
            assert_eq!(v["params"]["configId"], "provider");
            assert_eq!(v["params"]["value"], "codex_lb");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "configOptions": [
                            { "id": "provider", "currentValue": "codex_lb" },
                            { "id": "model", "currentValue": "codex-default" }
                        ]
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 5. session/set_config_option for model -> error
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/set_config_option");
            assert_eq!(v["params"]["configId"], "model");
            assert_eq!(v["params"]["value"], "bad-model");
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "error": {
                        "code": -32602,
                        "message": "unsupported model"
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 6. session/load
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(v["method"], "session/load");
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "sessionId": "s_cross_err" } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            let _ = ws.next().await;
        })
    })
    .await;

    let tmp = tempfile::tempdir().unwrap();
    let mut opts = DriverOpts::new(
        url,
        "sekrit",
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );
    opts.no_swarm = true;
    opts.model = Some("bad-model".into());

    let (handle, mut rx) = start(opts).await.unwrap();

    let mut expected_error_seen = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(Some(UiEvent::Notice(n))) =
            tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
            && n.text
                == "model switch to bad-model failed after provider switch to codex_lb; session is now on codex_lb/codex-default"
        {
            assert_eq!(n.kind, honk::chat::NoticeKind::Error);
            expected_error_seen = true;
            break;
        }
    }

    assert!(
        expected_error_seen,
        "expected notice naming the step in the error"
    );

    let _ = handle.send(UiCommand::Shutdown);
    let _ = server_task.await;
}

/// Writes a honkd session log: your prompt, then three long wake replies (well over the
/// size `/quote` trims at).
fn write_quote_log(state_dir: &Path, sid: &str) {
    let dir = state_dir.join("sessions");
    std::fs::create_dir_all(&dir).unwrap();
    let chunk = |kind: &str, id: &str, text: &str| {
        json!({ "jsonrpc": "2.0", "method": "session/update", "params": { "sessionId": sid,
            "update": { "sessionUpdate": kind, "messageId": id,
                "content": { "type": "text", "text": text } } } })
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

/// honk chat's `/quote` through a real honkd's `_honk/quote` (honk-9qf.31.7): honkd reads the
/// log, trims with the model, and the app loads only the kept lines.
#[tokio::test(flavor = "multi_thread")]
async fn test_quote_through_honkd() {
    let fake = honk_testgoose::FakeGoose::start().await;
    let Some(honkd_bin) = find_honkd_bin() else {
        eprintln!("skipping test: honkd binary not found");
        return;
    };
    fake.script_prompt(vec![
        r#"{"keep":[{"reply":3,"lines":[[44,44]],"tag":"ask"}]}"#.into(),
    ]);
    let h = HonkdHarness::spawn_with_extra(
        &honkd_bin,
        &fake.url(),
        fake.secret_file(),
        None,
        &["--allow-unpatched-upstream"],
    )
    .await;
    write_quote_log(h.state_dir.path(), "20261124_1");

    let (cmd_tx, _cmd_rx) = tokio::sync::mpsc::unbounded_channel();
    let mut app = honk::tui::app::App::new("20261124_1", cmd_tx);
    app.trim_backend = honk::tui::app::TrimBackend::Honkd {
        url: h.ws_url().to_string(),
        secret: h.secret().to_string(),
    };
    let mut trim_rx = app.trim_rx.take().expect("trim_rx exists");
    app.execute_app_command("quote");
    let done = tokio::time::timeout(std::time::Duration::from_secs(20), trim_rx.recv())
        .await
        .expect("must not hang")
        .expect("an answer");
    app.on_trim_done(done);
    let text = app.get_composer_text();
    assert!(
        text.starts_with(
            "# honk: trimmed by claude-opus-5-5, kept 1 of 126 lines from 1 of 3 replies\n\n# "
        ),
        "{text}"
    );
    assert!(text.ends_with("(wake: mail) · ask\n> QUESTION2?"), "{text}");
    let sys = fake
        .inbound()
        .into_iter()
        .find(|f| f["method"] == "_goose/unstable/session/system-prompt/set")
        .expect("system prompt set");
    assert!(
        sys["params"]["text"]
            .as_str()
            .unwrap()
            .starts_with("You pick, from a coordinator agent's recent replies")
    );

    // An unknown session is an error, said as a warning.
    let err = honk::tui::app::run_quote(
        h.ws_url(),
        h.secret(),
        honk_wire::quote::QuoteReq {
            session_id: "20990101_1".into(),
            pick: honk_wire::quote::Pick::Since,
            full: false,
            tag: None,
            quote_id: None,
            notes: None,
        },
    )
    .await
    .unwrap_err();
    assert!(err.contains("unknown session"), "{err}");
}

/// When the trim fails with goose v1.60.2+'s turn_failed error shape, honkd quotes
/// everything with a warning naming data.message, and the app loads it rather than hanging.
#[tokio::test(flavor = "multi_thread")]
async fn test_quote_trim_failure_falls_back_to_untrimmed_quote_without_hanging() {
    let fake = honk_testgoose::FakeGoose::start().await;
    let Some(honkd_bin) = find_honkd_bin() else {
        eprintln!("skipping test: honkd binary not found");
        return;
    };
    fake.set_prompt_error_reply(Some(json!({
        "code": -32603,
        "message": "Internal error",
        "data": {
            "reason": "turn_failed",
            "kind": "provider",
            "message": "overloaded"
        }
    })));
    let h = HonkdHarness::spawn_with_extra(
        &honkd_bin,
        &fake.url(),
        fake.secret_file(),
        None,
        &["--allow-unpatched-upstream"],
    )
    .await;
    write_quote_log(h.state_dir.path(), "20261124_2");

    let (cmd_tx, _cmd_rx) = tokio::sync::mpsc::unbounded_channel();
    let mut app = honk::tui::app::App::new("20261124_2", cmd_tx);
    app.trim_backend = honk::tui::app::TrimBackend::Honkd {
        url: h.ws_url().to_string(),
        secret: h.secret().to_string(),
    };
    let mut trim_rx = app.trim_rx.take().expect("trim_rx exists");
    app.execute_app_command("quote");
    assert!(app.trim.is_some(), "quote should be initiated");
    let done = tokio::time::timeout(std::time::Duration::from_secs(20), trim_rx.recv())
        .await
        .expect("must not hang waiting for the quote")
        .expect("trim_rx produced a result");
    app.on_trim_done(done);
    assert!(app.trim.is_none(), "quote should be finished");

    let last_notice = app
        .transcript
        .blocks
        .iter()
        .rev()
        .find(|b| b.kind == honk::tui::transcript::BlockKind::Notice)
        .expect("a notice was posted");
    assert!(
        last_notice.text.contains("trim failed (model: overloaded)")
            && last_notice.text.contains("untrimmed"),
        "notice should warn about trim failure with data.message: {}",
        last_notice.text
    );
    let composer_text = app.get_composer_text();
    assert!(
        composer_text.contains("QUESTION0?") && composer_text.contains("filler line 2"),
        "composer should contain untrimmed quote: {composer_text}"
    );
    assert!(!composer_text.contains("# honk: trimmed"));
}

/// Goose v1.60 failure sequence (activeRunId Some, chunks, activeRunId null, error reply)
/// in honk chat: streams the partial assistant text, receives the turn_failed error reply,
/// emits an error notice with no returned text, and returns to Idle.
#[tokio::test(flavor = "multi_thread")]
async fn test_chat_turn_failed_real_sequence_shows_notice_no_returned_text() {
    let fake = honk_testgoose::FakeGoose::start().await;
    let Some(honkd_bin) = find_honkd_bin() else {
        eprintln!("skipping test: honkd binary not found");
        return;
    };
    fake.script_prompt(vec!["partial stream ".into(), "before failure".into()]);
    fake.set_prompt_turn_failed(Some("provider"), Some("overloaded"));

    let h = HonkdHarness::spawn_with_extra(
        &honkd_bin,
        &fake.url(),
        fake.secret_file(),
        None,
        &["--allow-unpatched-upstream"],
    )
    .await;

    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let opts = DriverOpts::new(
        h.ws_url(),
        h.secret(),
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );

    let (handle, mut rx) = start(opts).await.expect("start driver");

    let mut attached_seen = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && !attached_seen {
        if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
            && matches!(evt, UiEvent::Attached { .. })
        {
            attached_seen = true;
        }
    }
    assert!(attached_seen);

    handle
        .send(UiCommand::Line("run something".into()))
        .expect("send line");

    let mut assistant_text = String::new();
    let mut notice_received = None;
    let mut became_idle = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && !(became_idle && notice_received.is_some()) {
        if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            match evt {
                UiEvent::Transcript(f) => {
                    if let Some(text) = f
                        .pointer("/params/update/content/text")
                        .and_then(Value::as_str)
                    {
                        assistant_text.push_str(text);
                    }
                }
                UiEvent::Notice(n) => {
                    notice_received = Some(n);
                }
                UiEvent::State(s) if s.run_state == RunState::Idle => {
                    became_idle = true;
                }
                _ => {}
            }
        }
    }

    assert!(
        assistant_text.contains("partial stream"),
        "streamed chunks received: {assistant_text}"
    );
    let notice = notice_received.expect("notice was received");
    assert_eq!(notice.kind, honk::chat::NoticeKind::Error);
    assert_eq!(
        notice.returned_text, None,
        "turn_failed must NOT return text to composer"
    );
    assert!(
        notice.text.contains("turn failed (provider): overloaded"),
        "{notice:?}"
    );
    assert!(!notice.text.contains("your message did not run"));
    assert!(became_idle, "session returned to idle state");

    let _ = handle.send(UiCommand::Shutdown);
}

/// Stock goose turn_failed failure sequence (activeRunId Some, chunks, activeRunId null, error reply without kind/data.message)
/// in honk chat: emits "turn failed: {error.message}" with no returned text.
#[tokio::test(flavor = "multi_thread")]
async fn test_chat_turn_failed_stock_shape_shows_notice_no_returned_text() {
    let fake = honk_testgoose::FakeGoose::start().await;
    let Some(honkd_bin) = find_honkd_bin() else {
        eprintln!("skipping test: honkd binary not found");
        return;
    };
    fake.script_prompt(vec!["chunk".into()]);
    fake.set_prompt_end_error(Some(json!({
        "code": -32603,
        "message": "upstream failed",
        "data": { "reason": "turn_failed" }
    })));

    let h = HonkdHarness::spawn_with_extra(
        &honkd_bin,
        &fake.url(),
        fake.secret_file(),
        None,
        &["--allow-unpatched-upstream"],
    )
    .await;

    let tmp = tempfile::tempdir().expect("create tmp cwd");
    let opts = DriverOpts::new(
        h.ws_url(),
        h.secret(),
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );

    let (handle, mut rx) = start(opts).await.expect("start driver");

    let mut attached_seen = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && !attached_seen {
        if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
            && matches!(evt, UiEvent::Attached { .. })
        {
            attached_seen = true;
        }
    }
    assert!(attached_seen);

    handle
        .send(UiCommand::Line("run something".into()))
        .expect("send line");

    let mut notice_received = None;
    let mut became_idle = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && !(became_idle && notice_received.is_some()) {
        if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            match evt {
                UiEvent::Notice(n) => {
                    notice_received = Some(n);
                }
                UiEvent::State(s) if s.run_state == RunState::Idle => {
                    became_idle = true;
                }
                _ => {}
            }
        }
    }

    let notice = notice_received.expect("notice was received");
    assert_eq!(notice.kind, honk::chat::NoticeKind::Error);
    assert_eq!(
        notice.returned_text, None,
        "turn_failed must NOT return text to composer"
    );
    assert_eq!(notice.text, "turn failed: upstream failed");
    assert!(became_idle, "session returned to idle state");

    let _ = handle.send(UiCommand::Shutdown);
}

#[tokio::test(flavor = "multi_thread")]
async fn server_compacting_frames_flow_through_honkd_to_driver_and_activity() {
    let fake = honk_testgoose::FakeGoose::start().await;
    fake.advertise_patched(true);
    let Some(honkd_bin) = find_honkd_bin() else {
        eprintln!("skipping test: honkd binary not found");
        return;
    };

    // Script a turn that runs a pre-turn rolling-memory fold before thought/message chunks.
    // Gate right after compacting:true (index 1) so the driver observes compacting == true
    // before compacting:false arrives.
    fake.script_frames(vec![
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "{sid}",
                "update": {
                    "sessionUpdate": "session_info_update",
                    "_meta": { "goose": { "activeRunId": "run_fold_e2e" } }
                }
            }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "{sid}",
                "update": {
                    "sessionUpdate": "session_info_update",
                    "_meta": { "goose": { "compacting": true } }
                }
            }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "{sid}",
                "update": {
                    "sessionUpdate": "session_info_update",
                    "_meta": { "goose": { "compacting": false } }
                }
            }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "{sid}",
                "update": {
                    "sessionUpdate": "agent_thought_chunk",
                    "messageId": "m_th1",
                    "content": { "type": "text", "text": "thinking now" },
                    "_meta": { "goose": { "messageId": "m_th1" } }
                }
            }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "{sid}",
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "messageId": "m_a1",
                    "content": { "type": "text", "text": "done" },
                    "_meta": { "goose": { "messageId": "m_a1" } }
                }
            }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "{sid}",
                "update": {
                    "sessionUpdate": "session_info_update",
                    "_meta": { "goose": { "activeRunId": null } }
                }
            }
        }),
    ]);
    let gate = fake.set_scripted_frame_gate(1);

    let h = HonkdHarness::spawn(&honkd_bin, &fake.url(), fake.secret_file(), None).await;
    let tmp = tempfile::tempdir().unwrap();
    let opts = DriverOpts::new(
        h.ws_url(),
        h.secret(),
        Target::New {
            cwd: tmp.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );
    let (handle, mut rx) = start(opts).await.expect("start driver");

    let mut attached = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && !attached {
        if let Ok(Some(UiEvent::Attached { .. })) =
            tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
        {
            attached = true;
        }
    }
    assert!(attached, "driver attached");

    handle
        .send(UiCommand::Line("trigger fold".into()))
        .expect("send prompt");

    let mut transcript = honk::tui::transcript::Transcript::new();
    let mut viewport = honk::tui::transcript::Viewport::default();
    let mut saw_compacting_phase = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && !saw_compacting_phase {
        if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            transcript.apply_ui_event(&evt, &mut viewport);
            if let UiEvent::State(s) = evt
                && s.compacting
                && s.run_state == RunState::Running("run_fold_e2e".into())
            {
                assert_eq!(
                    honk::tui::activity::phase(Some(&s), &transcript),
                    Some(honk::tui::activity::Phase::Compacting)
                );
                saw_compacting_phase = true;
            }
        }
    }
    assert!(
        saw_compacting_phase,
        "driver observed compacting=true and Phase::Compacting while fold gated"
    );

    // Release remaining scripted frames (compacting:false -> thought -> message -> activeRunId:null)
    gate.notify_one();

    let mut saw_uncompacted_running = false;
    let mut became_idle = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && !became_idle {
        if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            transcript.apply_ui_event(&evt, &mut viewport);
            if let UiEvent::State(s) = evt {
                if !s.compacting && s.run_state == RunState::Running("run_fold_e2e".into()) {
                    saw_uncompacted_running = true;
                }
                if s.run_state == RunState::Idle {
                    assert!(!s.compacting);
                    became_idle = true;
                }
            }
        }
    }
    assert!(
        saw_uncompacted_running,
        "compacting cleared while turn was still running"
    );
    assert!(became_idle, "turn finished cleanly");

    let _ = handle.send(UiCommand::Shutdown);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn test_new_session_model_hold_pins_on_success_and_warns_on_failure() {
    use std::io::Write;

    async fn run_case(
        model_id: &str,
        set_model_ok: bool,
        bin_script: &str,
    ) -> (Vec<honk::chat::types::Notice>, Option<String>) {
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("pin.log");
        let bin_path = dir.path().join("fake-model-switch");
        let rendered = bin_script.replace("__LOG__", &log_path.to_string_lossy());
        let mut child = std::process::Command::new("/bin/sh")
            .args(["-c", "cat > \"$1\" && chmod 755 \"$1\"", "sh"])
            .arg(&bin_path)
            .stdin(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(rendered.as_bytes())
            .unwrap();
        assert!(child.wait().unwrap().success());

        let model_owned = model_id.to_string();
        let (url, server_task) = fake_ws_server(move |listener| {
            let model_owned = model_owned.clone();
            Box::pin(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut ws =
                    tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| {
                        Ok(resp)
                    })
                    .await
                    .unwrap();

                // 1. initialize
                let msg = ws.next().await.unwrap().unwrap();
                let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
                ws.send(Message::Text(
                    json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();

                // 2. session/new
                let msg = ws.next().await.unwrap().unwrap();
                let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
                ws.send(Message::Text(
                    json!({
                        "jsonrpc": "2.0",
                        "id": v["id"],
                        "result": {
                            "sessionId": "20261226_99",
                            "configOptions": [{
                                "id": "model",
                                "type": "select",
                                "currentValue": "gemini-4-neon",
                                "options": [
                                    { "value": "gemini-4-neon", "name": "Neon" },
                                    { "value": "claude-opus-5-6", "name": "Opus" }
                                ]
                            }]
                        }
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();

                // 3. _honk/model/list
                let msg = ws.next().await.unwrap().unwrap();
                let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
                ws.send(Message::Text(
                    json!({
                        "jsonrpc": "2.0",
                        "id": v["id"],
                        "result": { "models": [] }
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();

                // 4. session/set_config_option (model)
                let msg = ws.next().await.unwrap().unwrap();
                let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
                let resp = if set_model_ok {
                    json!({
                        "jsonrpc": "2.0",
                        "id": v["id"],
                        "result": {
                            "configOptions": [{
                                "id": "model",
                                "type": "select",
                                "currentValue": model_owned,
                                "options": []
                            }]
                        }
                    })
                } else {
                    json!({
                        "jsonrpc": "2.0",
                        "id": v["id"],
                        "error": { "code": -32000, "message": "model rejected" }
                    })
                };
                ws.send(Message::Text(resp.to_string().into()))
                    .await
                    .unwrap();

                // 5. session/load
                let msg = ws.next().await.unwrap().unwrap();
                let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
                ws.send(Message::Text(
                    json!({ "jsonrpc": "2.0", "id": v["id"], "result": {} })
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();

                let _ = ws.next().await;
            })
        })
        .await;

        let mut opts = DriverOpts::new(
            url,
            "sekrit",
            Target::New {
                cwd: dir.path().to_path_buf(),
                extensions: None,
                mcp: None,
            },
        );
        opts.no_swarm = true;
        opts.model = Some(model_id.into());
        opts.recent_dir = Some(dir.path().join("recent"));
        opts.model_hold = Some(honk::model_hold::ModelHoldSettings {
            bin: bin_path.to_string_lossy().to_string(),
            timeout: Duration::from_secs(5),
        });

        let (handle, mut rx) = start(opts).await.unwrap();
        let mut notices = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut saw_attached = false;
        while Instant::now() < deadline {
            if let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
            {
                match evt {
                    UiEvent::Notice(n) => notices.push(n),
                    UiEvent::State(s) if s.model.is_some() => {
                        saw_attached = true;
                        break;
                    }
                    UiEvent::Fatal(f) => panic!("unexpected fatal: {f}"),
                    _ => {}
                }
            }
        }
        assert!(saw_attached, "driver never reached attached state");

        // Graceful shutdown waits for background model-hold task to complete.
        let _ = handle.send(UiCommand::Shutdown);
        while let Ok(Some(evt)) = tokio::time::timeout(Duration::from_millis(300), rx.recv()).await
        {
            if let UiEvent::Notice(n) = evt {
                notices.push(n);
            }
        }
        let _ = server_task.await;
        let logged = std::fs::read_to_string(&log_path).ok();
        (notices, logged)
    }

    // 1. Success: pins silently, no noisy notice
    let (notices, logged) = run_case(
        "claude-opus-5-6",
        true,
        "#!/bin/sh\nprintf '%s\\n' \"$@\" > __LOG__\n",
    )
    .await;
    assert_eq!(
        logged.as_deref(),
        Some(
            "pin\ngoose:20261226_99\nopus\n--note\nhonk chat --model claude-opus-5-6\n--by\nhonk\n"
        )
    );
    assert!(
        notices.iter().all(|n| !n.text.contains("not pinned")),
        "unexpected pin warning on success: {notices:?}"
    );

    // 2. set_config_option error: must NOT pin
    let (_notices, logged) = run_case(
        "claude-opus-5-6",
        false,
        "#!/bin/sh\nprintf '%s\\n' \"$@\" > __LOG__\n",
    )
    .await;
    assert_eq!(logged, None, "must not pin when model switch failed");

    // 3. model-switch failure: emits warning notice, non-fatal
    let (notices, _logged) = run_case(
        "gemini-4-neon",
        true,
        "#!/bin/sh\necho 'state dir locked' >&2\nexit 1\n",
    )
    .await;
    assert!(
        notices
            .iter()
            .any(|n| n.text.contains("not pinned") && n.text.contains("state dir locked")),
        "expected pin failure warning, got: {notices:?}"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn test_model_hold_repins_when_user_switches_model_mid_session() {
    use std::io::Write;

    let dir = tempfile::tempdir().unwrap();
    let log_path = dir.path().join("pins.log");
    let bin_path = dir.path().join("fake-model-switch");
    let script = format!(
        "#!/bin/sh\nprintf '%s %s %s\\n' \"$1\" \"$2\" \"$3\" >> {}\n",
        log_path.display()
    );
    let mut child = std::process::Command::new("/bin/sh")
        .args(["-c", "cat > \"$1\" && chmod 755 \"$1\"", "sh"])
        .arg(&bin_path)
        .stdin(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(script.as_bytes())
        .unwrap();
    assert!(child.wait().unwrap().success());

    let (url, server_task) = fake_ws_server(|listener| {
        Box::pin(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws =
                tokio_tungstenite::accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
                    .await
                    .unwrap();

            // 1. initialize
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "protocolVersion": 1 } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 2. session/new
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "sessionId": "20261226_100",
                        "configOptions": [{
                            "id": "model",
                            "type": "select",
                            "currentValue": "gemini-4-neon",
                            "options": []
                        }]
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 3. _honk/model/list
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({ "jsonrpc": "2.0", "id": v["id"], "result": { "models": [] } })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            // 4. initial session/set_config_option (opus)
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "configOptions": [{
                            "id": "model",
                            "type": "select",
                            "currentValue": "claude-opus-5-6",
                            "options": []
                        }]
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 5. session/load + _honk/replay_done
            let msg = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "id": v["id"],
                    "result": {
                        "_meta": { "honk": { "run": { "state": "idle" } } }
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
            ws.send(Message::Text(
                json!({
                    "jsonrpc": "2.0",
                    "method": honk_wire::method::REPLAY_DONE,
                    "params": { "sessionId": "20261226_100", "epoch": 1, "seq": 0 }
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            // 6. mid-session session/set_config_option (neon)
            while let Some(Ok(Message::Text(txt))) = ws.next().await {
                let v: Value = serde_json::from_str(&txt).unwrap();
                if v.get("method").and_then(Value::as_str) == Some("session/set_config_option") {
                    let chosen = v
                        .pointer("/params/value")
                        .and_then(Value::as_str)
                        .unwrap_or("gemini-4-neon");
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": v["id"],
                            "result": {
                                "configOptions": [{
                                    "id": "model",
                                    "type": "select",
                                    "currentValue": chosen,
                                    "options": []
                                }]
                            }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
            }
        })
    })
    .await;

    let mut opts = DriverOpts::new(
        url,
        "sekrit",
        Target::New {
            cwd: dir.path().to_path_buf(),
            extensions: None,
            mcp: None,
        },
    );
    opts.no_swarm = true;
    opts.model = Some("claude-opus-5-6".into());
    opts.recent_dir = Some(dir.path().join("recent"));
    opts.model_hold = Some(honk::model_hold::ModelHoldSettings {
        bin: bin_path.to_string_lossy().to_string(),
        timeout: Duration::from_secs(5),
    });

    let (handle, mut rx) = start(opts).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut ready = false;
    while Instant::now() < deadline {
        if let Ok(Some(UiEvent::State(s))) =
            tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
            && !s.replaying
            && s.model.as_deref() == Some("claude-opus-5-6")
        {
            ready = true;
            break;
        }
    }
    assert!(ready, "expected driver to finish replay on opus");

    // Simulate F2 cycle (record_recent: false) to gemini-4-neon
    handle
        .send(UiCommand::SetModel {
            id: "gemini-4-neon".into(),
            provider: None,
            record_recent: false,
        })
        .unwrap();

    let mut switched_to_neon = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(Some(UiEvent::State(s))) =
            tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
            && s.model.as_deref() == Some("gemini-4-neon")
        {
            switched_to_neon = true;
            break;
        }
    }
    assert!(switched_to_neon, "expected mid-session switch to neon");

    // Graceful shutdown drains the serialized ModelHoldQueue before returning.
    let _ = handle.send(UiCommand::Shutdown);
    while tokio::time::timeout(Duration::from_millis(300), rx.recv())
        .await
        .ok()
        .flatten()
        .is_some()
    {}
    let _ = server_task.await;

    let logged = std::fs::read_to_string(&log_path).unwrap();
    let lines: Vec<&str> = logged.lines().collect();
    assert_eq!(
        lines.last().copied(),
        Some("pin goose:20261226_100 neon"),
        "final pin must be neon after mid-session switch; log: {lines:?}"
    );
}

/// Manual check of `/quote` on a real session against a live honkd (`_honk/quote`, the same
/// call honk chat and pigeon make; it runs model calls, so it spends):
/// `HONK_QUOTE_SID=<sid> HONK_QUOTE_URL=ws://127.0.0.1:4280 HONK_SECRET=... [HONK_QUOTE_N=63]
/// [HONK_QUOTE_TAG=<tag>] cargo test -p honk --test chat_driver quote_real_session -- --ignored
/// --nocapture`
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn quote_real_session() {
    use honk_wire::quote::{Pick, QuoteReq};
    let sid = std::env::var("HONK_QUOTE_SID").expect("HONK_QUOTE_SID");
    let url = std::env::var("HONK_QUOTE_URL").expect("HONK_QUOTE_URL");
    let secret = honk::client::resolve_secret(None).expect("secret");
    let pick = match std::env::var("HONK_QUOTE_N") {
        Ok(n) => Pick::Last {
            n: n.parse().expect("HONK_QUOTE_N is a number"),
        },
        Err(_) => Pick::Since,
    };
    let req = QuoteReq {
        session_id: sid,
        pick,
        full: false,
        tag: std::env::var("HONK_QUOTE_TAG").ok(),
        quote_id: None,
        notes: std::env::var("HONK_QUOTE_NOTES").ok(),
    };
    let started = std::time::Instant::now();
    let r = honk::tui::app::run_quote(url, secret, req)
        .await
        .expect("an answer");
    eprintln!("== in {:?}", started.elapsed());
    eprintln!("== notices: {:?}\n== warnings: {:?}", r.notices, r.warnings);
    eprintln!("{}", r.composer_text());
}
