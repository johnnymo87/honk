mod common;

use common::{Honkd, Viewer, new_session, prompt_params};
use honk_testgoose::{StubGoose, Turn};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

fn find_python3() -> Option<PathBuf> {
    if let Ok(output) = std::process::Command::new("which").arg("python3").output()
        && output.status.success()
    {
        let p = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if !p.is_empty() {
            let pb = PathBuf::from(p);
            if pb.exists() {
                return Some(pb);
            }
        }
    }
    if let Some(paths) = std::env::var_os("PATH") {
        for path in std::env::split_paths(&paths) {
            let candidate = path.join("python3");
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

const MCP_FIXTURE_PY: &str = r#"import sys
import json
import os

script_dir = os.path.dirname(os.path.abspath(__file__))
pid = os.getpid()
try:
    with open(os.path.join(script_dir, f"{pid}.pid"), "w") as f:
        f.write(str(pid))
except Exception:
    pass

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        req = json.loads(line)
    except Exception:
        continue
    req_id = req.get("id")
    # Ignore notifications (no id)
    if req_id is None:
        continue

    method = req.get("method")
    if method == "initialize":
        pv = req.get("params", {}).get("protocolVersion", "2025-06-18")
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": pv,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "honktest", "version": "1.0.0"}
            }
        }
    elif method == "tools/list":
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "tools": [
                    {
                        "name": "probe",
                        "description": "Probe test tool",
                        "inputSchema": {
                            "type": "object",
                            "properties": {}
                        }
                    }
                ]
            }
        }
    elif method == "tools/call":
        tool_name = req.get("params", {}).get("name")
        if tool_name == "probe":
            secret = os.environ.get("HONK_TEST_SECRET")
            slen = len(secret) if secret is not None else -1
            mode = os.environ.get("HONK_TEST_MODE", "unset")
            resp = {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [
                        {
                            "type": "text",
                            "text": f"secret_len={slen} mode={mode}"
                        }
                    ],
                    "isError": False
                }
            }
        else:
            resp = {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {
                    "code": -32601,
                    "message": f"Tool '{tool_name}' not found"
                }
            }
    else:
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {
                "code": -32601,
                "message": f"Method '{method}' not found"
            }
        }
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#;

fn assert_bytes_not_in_dir(dir: &Path, forbidden: &[u8]) {
    if !dir.exists() {
        return;
    }
    for entry in std::fs::read_dir(dir).expect("read dir") {
        let entry = entry.expect("dir entry");
        let path = entry.path();
        if path.is_dir() {
            assert_bytes_not_in_dir(&path, forbidden);
        } else if path.is_file() {
            let bytes = std::fs::read(&path).unwrap_or_default();
            assert!(
                !bytes.windows(forbidden.len()).any(|w| w == forbidden),
                "forbidden bytes {:?} found in file: {}",
                String::from_utf8_lossy(forbidden),
                path.display()
            );
        }
    }
}

fn assert_bytes_not_in_proc_cmdline(temp_dir: &Path, forbidden: &[u8]) {
    if let Ok(entries) = std::fs::read_dir(temp_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) == Some("pid")
                && let Ok(pid_str) = std::fs::read_to_string(&path)
            {
                let pid = pid_str.trim();
                let cmdline_path = PathBuf::from(format!("/proc/{pid}/cmdline"));
                if cmdline_path.exists() {
                    let bytes = std::fs::read(&cmdline_path).unwrap_or_default();
                    assert!(
                        !bytes.windows(forbidden.len()).any(|w| w == forbidden),
                        "forbidden bytes {:?} found in /proc/{pid}/cmdline",
                        String::from_utf8_lossy(forbidden)
                    );
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_mcp_live_e2e() {
    let Some(python3_bin) = find_python3() else {
        eprintln!("skipping test: python3 not on PATH");
        return;
    };

    let Some(mut g) = StubGoose::start_or_skip().await else {
        // StubGoose::start_or_skip already prints why when HONK_GOOSE_BIN is unset or missing
        return;
    };

    // 1 & 2. Setup tempdir with MCP fixture and catalog JSON
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let fixture_path = temp_dir.path().join("fixture.py");
    std::fs::write(&fixture_path, MCP_FIXTURE_PY).expect("write fixture.py");

    let secret_val = "s3cr3t-value";
    let secret_file_content = "  s3cr3t-value\n";
    let secret_path = temp_dir.path().join("secret");
    std::fs::write(&secret_path, secret_file_content).expect("write secret");

    let missing_secret_path = temp_dir.path().join("missing_secret");

    let catalog_content = json!({
        "mcp": {
            "honktest": {
                "type": "local",
                "command": [python3_bin.to_str().unwrap(), fixture_path.to_str().unwrap()],
                "environment": {
                    "HONK_TEST_SECRET": format!("{{file:{}}}", secret_path.display()),
                    "HONK_TEST_MODE": "ro"
                }
            },
            "honktest-w": {
                "type": "local",
                "command": [python3_bin.to_str().unwrap(), fixture_path.to_str().unwrap()]
            },
            "honktest-missing": {
                "type": "local",
                "command": [python3_bin.to_str().unwrap(), fixture_path.to_str().unwrap()],
                "environment": {
                    "HONK_TEST_SECRET": format!("{{file:{}}}", missing_secret_path.display())
                }
            }
        }
    });
    let catalog_path = temp_dir.path().join("opencode.json");
    std::fs::write(&catalog_path, catalog_content.to_string()).expect("write opencode.json");

    // 3. Spawn honkd with --mcp-catalog and --mcp-no-confirm honktest,honktest-missing
    let h = Honkd::spawn(
        &g.url(),
        g.secret_file(),
        &[
            "--mcp-catalog",
            catalog_path.to_str().unwrap(),
            "--mcp-no-confirm",
            "honktest,honktest-missing",
        ],
    )
    .await;

    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, g.cwd().to_str().unwrap()).await;

    v.call(
        "session/load",
        json!({"sessionId": &sid, "cwd": ".", "mcpServers": []}),
    )
    .await;
    v.wait_for(|f| {
        f.get("method").and_then(Value::as_str) == Some(honk_wire::method::REPLAY_DONE)
            && f.pointer("/params/epoch") == Some(&json!(1))
    })
    .await;

    // 4. Assert: _honk/mcp/list shows honktest off
    let list_res = v.call("_honk/mcp/list", json!({ "sessionId": &sid })).await;
    assert!(list_res.get("error").is_none());
    let servers = list_res["result"]["servers"].as_array().unwrap();
    let honktest_srv = servers.iter().find(|s| s["name"] == "honktest").unwrap();
    assert_eq!(honktest_srv["enabled"], false);

    // Enable honktest
    let enable_res = v
        .call(
            "_honk/mcp/enable",
            json!({
                "sessionId": &sid,
                "names": ["honktest"]
            }),
        )
        .await;
    assert!(
        enable_res.get("error").is_none(),
        "enable honktest failed: {enable_res}"
    );
    assert_eq!(enable_res["result"]["results"][0]["name"], "honktest");
    assert_eq!(enable_res["result"]["results"][0]["ok"], true);

    // Check tools list
    let tools = g.tools_list(&sid).await;
    let probe_tool = tools
        .iter()
        .find(|t| t.ends_with("probe"))
        .unwrap_or_else(|| panic!("expected probe tool in tools_list, found: {tools:?}"))
        .clone();
    // Document the actual tool name prefix used by goose (e.g. "honktest__probe")
    println!("Goose extension tool name: {probe_tool}");
    assert_eq!(probe_tool, "honktest__probe");

    // Script StubModel to call the probe tool
    g.model().push([
        Turn::ToolCall {
            tool: probe_tool.clone(),
            arguments: json!({}),
        },
        Turn::Text(vec!["done".into()]),
    ]);

    let pid = v
        .request(
            "session/prompt",
            prompt_params(&sid, "call probe tool", Some("crid-probe")),
        )
        .await;
    let prompt_resp = v.response(&pid).await;
    assert_eq!(prompt_resp["result"]["stopReason"], "end_turn");

    // Assert tool result text contains secret_len=12 and mode=ro
    let export = g.export(&sid).await;
    let export_str = export.to_string();
    assert!(
        export_str.contains("secret_len=12"),
        "export must contain secret_len=12: {export_str}"
    );
    assert!(
        export_str.contains("mode=ro"),
        "export must contain mode=ro: {export_str}"
    );

    // Assert secret value string does NOT appear in goose's session DB, honkd state dir, or /proc/<pid>/cmdline
    let forbidden = secret_val.as_bytes();
    assert_bytes_not_in_dir(g.root(), forbidden);
    assert_bytes_not_in_dir(h.state_dir.path(), forbidden);
    assert_bytes_not_in_proc_cmdline(temp_dir.path(), forbidden);

    // 5. _honk/mcp/enable honktest-w without confirm -> error -32602; with confirm -> ok
    let refuse_w = v
        .call(
            "_honk/mcp/enable",
            json!({
                "sessionId": &sid,
                "names": ["honktest-w"]
            }),
        )
        .await;
    assert_eq!(refuse_w["error"]["code"], -32602);
    assert!(
        refuse_w["error"]["message"]
            .as_str()
            .unwrap()
            .contains("'honktest-w' can write; use /mcp enable honktest-w! to confirm")
    );

    let enable_w = v
        .call(
            "_honk/mcp/enable",
            json!({
                "sessionId": &sid,
                "names": ["honktest-w"],
                "confirm": ["honktest-w"]
            }),
        )
        .await;
    assert!(
        enable_w.get("error").is_none(),
        "enable honktest-w failed: {enable_w}"
    );
    assert_eq!(enable_w["result"]["results"][0]["name"], "honktest-w");
    assert_eq!(enable_w["result"]["results"][0]["ok"], true);

    // 6. Persistence: restart goose and verify after honkd re-activates, honktest still enabled and tool present
    g.restart().await;

    v.wait_for(|f| {
        f.get("method").and_then(Value::as_str) == Some(honk_wire::method::REPLAY_DONE)
            && f.pointer("/params/epoch") == Some(&json!(2))
    })
    .await;

    let list_after_restart = v.call("_honk/mcp/list", json!({ "sessionId": &sid })).await;
    let servers_after = list_after_restart["result"]["servers"].as_array().unwrap();
    let honktest_after = servers_after
        .iter()
        .find(|s| s["name"] == "honktest")
        .unwrap();
    assert_eq!(honktest_after["enabled"], true);

    let tools_after = g.tools_list(&sid).await;
    assert!(
        tools_after.iter().any(|t| t == &probe_tool),
        "tool {probe_tool} must persist after restart, tools: {tools_after:?}"
    );

    // 7. _honk/mcp/disable honktest -> tools/list no longer contains it
    let disable_res = v
        .call(
            "_honk/mcp/disable",
            json!({
                "sessionId": &sid,
                "names": ["honktest"]
            }),
        )
        .await;
    assert!(disable_res.get("error").is_none());
    assert_eq!(disable_res["result"]["results"][0]["name"], "honktest");
    assert_eq!(disable_res["result"]["results"][0]["ok"], true);

    let tools_after_disable = g.tools_list(&sid).await;
    assert!(
        !tools_after_disable.iter().any(|t| t == &probe_tool),
        "tool {probe_tool} must no longer be present after disable: {tools_after_disable:?}"
    );

    let list_after_disable = v.call("_honk/mcp/list", json!({ "sessionId": &sid })).await;
    let srv_disabled = list_after_disable["result"]["servers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == "honktest")
        .unwrap();
    assert_eq!(srv_disabled["enabled"], false);

    // 8. Catalog entry with missing file -> per-name failure mentioning "cannot read" or exit status
    let enable_missing = v
        .call(
            "_honk/mcp/enable",
            json!({
                "sessionId": &sid,
                "names": ["honktest-missing"]
            }),
        )
        .await;
    assert!(enable_missing.get("error").is_none());
    let missing_res = &enable_missing["result"]["results"][0];
    assert_eq!(missing_res["name"], "honktest-missing");
    assert_eq!(missing_res["ok"], false);
    let err_str = missing_res["error"]
        .as_str()
        .expect("error string in per-name failure");
    assert!(
        err_str.contains("cannot read"),
        "error must mention 'cannot read', got: {err_str}"
    );

    let list_after_missing = v.call("_honk/mcp/list", json!({ "sessionId": &sid })).await;
    let srv_missing = list_after_missing["result"]["servers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == "honktest-missing")
        .unwrap();
    assert_eq!(srv_missing["enabled"], false);
}

fn find_honk_bin() -> Option<PathBuf> {
    if let Ok(p) = std::env::var("HONK_BIN") {
        let pb = PathBuf::from(p);
        if pb.is_file() {
            return Some(pb);
        }
    }
    let candidates = [
        PathBuf::from("target/debug/honk"),
        PathBuf::from("../../target/debug/honk"),
        PathBuf::from("../target/debug/honk"),
    ];
    for c in &candidates {
        if c.is_file() {
            return Some(c.canonicalize().unwrap_or_else(|_| c.clone()));
        }
    }
    None
}

#[tokio::test(flavor = "multi_thread")]
async fn test_swarm_live_e2e() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    let Some(honk_bin) = find_honk_bin() else {
        eprintln!("honk binary not found; skipping test_swarm_live_e2e");
        return;
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pigeon_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let app = axum::Router::new()
            .route(
                "/goose/swarm-mailbox",
                axum::routing::post(|| async {
                    (
                        axum::http::StatusCode::OK,
                        axum::Json(serde_json::json!({
                            "ok": true,
                            "session_id": "gse_live_test",
                            "backend_session_id": "test_sid"
                        })),
                    )
                }),
            )
            .route(
                "/sessions",
                axum::routing::get(|| async {
                    (
                        axum::http::StatusCode::OK,
                        axum::Json(serde_json::json!({
                            "ok": true,
                            "sessions": [
                                {
                                    "session_id": "ses_peer_opencode",
                                    "backend_kind": "opencode",
                                    "cwd": "/some/cwd",
                                    "title": "peer work",
                                    "updated_at": 1700000000000i64,
                                }
                            ]
                        })),
                    )
                }),
            );
        let _ = axum::serve(listener, app).await;
    });

    let h = Honkd::spawn(
        &g.url(),
        g.secret_file(),
        &[
            "--swarm-mcp-bin",
            honk_bin.to_str().unwrap(),
            "--swarm-pigeon-url",
            &pigeon_url,
        ],
    )
    .await;

    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, g.cwd().to_str().unwrap()).await;

    v.call(
        "session/load",
        json!({"sessionId": &sid, "cwd": ".", "mcpServers": []}),
    )
    .await;
    v.wait_for(|f| {
        f.get("method").and_then(Value::as_str) == Some(honk_wire::method::REPLAY_DONE)
            && f.pointer("/params/epoch") == Some(&json!(1))
    })
    .await;

    // Enable built-in swarm entry
    let enable_res = v
        .call(
            "_honk/mcp/enable",
            json!({
                "sessionId": &sid,
                "names": ["swarm"]
            }),
        )
        .await;
    assert!(
        enable_res.get("error").is_none(),
        "enable error: {enable_res:?}"
    );
    let results = &enable_res["result"]["results"];
    assert_eq!(results[0]["name"], "swarm");
    assert_eq!(results[0]["ok"], true, "swarm enable failed: {results:?}");

    // tools/list on goose should now show the three swarm tools
    let tools = g.tools_list(&sid).await;
    assert!(
        tools.iter().any(|n| n.ends_with("swarm_send")),
        "must include swarm_send tool: {tools:?}"
    );
    assert!(
        tools.iter().any(|n| n.ends_with("swarm_read")),
        "must include swarm_read tool: {tools:?}"
    );
    assert!(
        tools.iter().any(|n| n.ends_with("swarm_list")),
        "must include swarm_list tool: {tools:?}"
    );

    let swarm_list_tool = tools
        .iter()
        .find(|n| n.ends_with("swarm_list"))
        .expect("must include swarm_list tool")
        .clone();
    assert_eq!(swarm_list_tool, "swarm__swarm_list");

    // Script StubModel to call swarm_list tool
    g.model().push([
        Turn::ToolCall {
            tool: swarm_list_tool.clone(),
            arguments: json!({}),
        },
        Turn::Text(vec!["done".into()]),
    ]);

    let pid = v
        .request(
            "session/prompt",
            prompt_params(&sid, "call swarm list tool", Some("crid-swarm-list")),
        )
        .await;
    let prompt_resp = v.response(&pid).await;
    assert_eq!(prompt_resp["result"]["stopReason"], "end_turn");

    let export = g.export(&sid).await;
    let export_str = export.to_string();

    // Verify tool result in conversation is not an error and contains peer session
    let mut found_tool_response = false;
    if let Some(convo) = export.get("conversation").and_then(Value::as_array) {
        for msg in convo {
            if let Some(contents) = msg.get("content").and_then(Value::as_array) {
                for block in contents {
                    if block.get("type").and_then(Value::as_str) == Some("toolResponse") {
                        found_tool_response = true;
                        let is_error = block
                            .pointer("/toolResult/value/isError")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        assert!(!is_error, "tool result must not be an error: {block:?}");
                        let text = block
                            .pointer("/toolResult/value/content/0/text")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        assert!(
                            text.contains("ses_peer_opencode"),
                            "tool result must contain peer session from stub: {text}"
                        );
                        assert!(
                            !text.contains("subagents cannot use them"),
                            "tool result must not fail identity check: {text}"
                        );
                    }
                }
            }
        }
    }
    assert!(
        found_tool_response,
        "must find toolResponse in export: {export_str}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_mcp_self_grant_mid_turn_live_e2e() {
    let Some(python3_bin) = find_python3() else {
        eprintln!("skipping test: python3 not on PATH");
        return;
    };

    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };

    // 1. Setup tempdir with MCP fixture and catalog JSON
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let fixture_path = temp_dir.path().join("fixture.py");
    std::fs::write(&fixture_path, MCP_FIXTURE_PY).expect("write fixture.py");

    let catalog_content = json!({
        "mcp": {
            "honktest": {
                "type": "local",
                "command": [python3_bin.to_str().unwrap(), fixture_path.to_str().unwrap()]
            }
        }
    });
    let catalog_path = temp_dir.path().join("opencode.json");
    std::fs::write(&catalog_path, catalog_content.to_string()).expect("write opencode.json");

    // 2. Spawn honkd with --mcp-catalog, --mcp-no-confirm honktest, and --mcp-self-grant
    let h = Honkd::spawn(
        &g.url(),
        g.secret_file(),
        &[
            "--mcp-catalog",
            catalog_path.to_str().unwrap(),
            "--mcp-no-confirm",
            "honktest",
            "--mcp-self-grant",
        ],
    )
    .await;

    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, g.cwd().to_str().unwrap()).await;

    v.call(
        "session/load",
        json!({"sessionId": &sid, "cwd": ".", "mcpServers": []}),
    )
    .await;
    v.wait_for(|f| {
        f.get("method").and_then(Value::as_str) == Some(honk_wire::method::REPLAY_DONE)
            && f.pointer("/params/epoch") == Some(&json!(1))
    })
    .await;

    // 3. Queue a gated turn: Step 1 waits on gate_mid_turn then calls shell tool;
    // Step 2 calls honktest__probe (which will become available mid-turn); Step 3 finishes.
    g.model().push([
        Turn::Gate(
            "gate_mid_turn".into(),
            Box::new(Turn::ToolCall {
                tool: "shell".into(),
                arguments: json!({"command": "echo step1"}),
            }),
        ),
        Turn::ToolCall {
            tool: "honktest__probe".into(),
            arguments: json!({}),
        },
        Turn::Text(vec!["mid-turn self grant done".into()]),
    ]);

    // 4. Send prompt to start the turn
    let pid = v
        .request(
            "session/prompt",
            prompt_params(
                &sid,
                "start turn with mid-turn self-grant",
                Some("crid-mid-self-grant"),
            ),
        )
        .await;

    // Wait until prompt reaches the model and parks at gate_mid_turn
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if !g.model().requests().is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        !g.model().requests().is_empty(),
        "prompt never reached model"
    );

    // 5. Verify regular viewer enable is refused (-32002 session busy) while turn is running
    let viewer_busy = v
        .call(
            "_honk/mcp/enable",
            json!({
                "sessionId": &sid,
                "names": ["honktest"]
            }),
        )
        .await;
    assert_eq!(
        viewer_busy["error"]["code"], -32002,
        "expected session busy from viewer: {viewer_busy:?}"
    );

    // 6. POST /mcp/enable (self-grant route) mid-turn: must succeed (200 OK)
    let client = reqwest::Client::new();
    let res = client
        .post(format!("http://{}/mcp/enable", h.addr))
        .header("x-secret-key", h.secret())
        .json(&json!({
            "sessionId": &sid,
            "names": ["honktest"]
        }))
        .send()
        .await
        .expect("send POST /mcp/enable");
    assert_eq!(res.status(), reqwest::StatusCode::OK);
    let body: Value = res.json().await.expect("parse response body");
    assert!(
        body["enabled"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|n| n == "honktest")),
        "honktest must be in enabled array: {body:?}"
    );

    // 7. Unblock the gate so Step 1 completes and Step 2 executes in the SAME turn
    g.model().open("gate_mid_turn");

    let prompt_resp = v.response(&pid).await;
    assert_eq!(prompt_resp["result"]["stopReason"], "end_turn");

    // 8. Assert tools offered to the model in the SAME turn:
    let turn_reqs = g.model().turn_requests();
    assert!(
        turn_reqs.len() >= 2,
        "expected at least 2 turn requests in this turn, got {}",
        turn_reqs.len()
    );

    let tools_step1: Vec<String> = turn_reqs[0]
        .get("tools")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|t| {
                    t.pointer("/function/name")
                        .and_then(Value::as_str)
                        .map(String::from)
                })
                .collect()
        })
        .unwrap_or_default();
    assert!(
        !tools_step1.iter().any(|t| t.ends_with("probe")),
        "step 1 tools must NOT contain probe tool: {tools_step1:?}"
    );

    let tools_step2: Vec<String> = turn_reqs[1]
        .get("tools")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|t| {
                    t.pointer("/function/name")
                        .and_then(Value::as_str)
                        .map(String::from)
                })
                .collect()
        })
        .unwrap_or_default();
    assert!(
        tools_step2.iter().any(|t| t.ends_with("probe")),
        "step 2 tools in the SAME turn MUST contain probe tool: {tools_step2:?}"
    );

    // 9. Verify tool was actually called and executed in the SAME turn
    let export = g.export(&sid).await;
    let export_str = export.to_string();
    assert!(
        export_str.contains("secret_len=") || export_str.contains("mode="),
        "export must show probe tool was called in the turn: {export_str}"
    );

    // 10. Verify tools_list on goose also reflects the probe tool
    let tools_now = g.tools_list(&sid).await;
    assert!(
        tools_now.iter().any(|t| t.ends_with("probe")),
        "goose tools_list must contain probe tool: {tools_now:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_swarm_mcp_self_grant_mid_turn_real_path_e2e() {
    let Some(python3_bin) = find_python3() else {
        eprintln!("skipping test: python3 not on PATH");
        return;
    };
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    let Some(honk_bin) = find_honk_bin() else {
        eprintln!(
            "honk binary not found; skipping test_swarm_mcp_self_grant_mid_turn_real_path_e2e"
        );
        return;
    };

    // 1. Setup tempdir with MCP fixture and catalog JSON
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let fixture_path = temp_dir.path().join("fixture.py");
    std::fs::write(&fixture_path, MCP_FIXTURE_PY).expect("write fixture.py");

    let catalog_content = json!({
        "mcp": {
            "honktest": {
                "type": "local",
                "command": [python3_bin.to_str().unwrap(), fixture_path.to_str().unwrap()]
            }
        }
    });
    let catalog_path = temp_dir.path().join("opencode.json");
    std::fs::write(&catalog_path, catalog_content.to_string()).expect("write opencode.json");

    // Bind and drop a TCP listener so swarm-mcp's eager registration does not
    // touch a real pigeon daemon on 127.0.0.1:4731.
    let dead_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_pigeon_url = format!("http://{}", dead_listener.local_addr().unwrap());
    drop(dead_listener);

    // 2. Spawn honkd with --mcp-catalog, --mcp-no-confirm honktest, --mcp-self-grant, and swarm config
    let h = Honkd::spawn(
        &g.url(),
        g.secret_file(),
        &[
            "--mcp-catalog",
            catalog_path.to_str().unwrap(),
            "--mcp-no-confirm",
            "honktest",
            "--mcp-self-grant",
            "--swarm-mcp-bin",
            honk_bin.to_str().unwrap(),
            "--swarm-pigeon-url",
            &dead_pigeon_url,
        ],
    )
    .await;

    let mut v = Viewer::connect(&h).await;
    let sid = new_session(&mut v, g.cwd().to_str().unwrap()).await;

    v.call(
        "session/load",
        json!({"sessionId": &sid, "cwd": ".", "mcpServers": []}),
    )
    .await;
    v.wait_for(|f| {
        f.get("method").and_then(Value::as_str) == Some(honk_wire::method::REPLAY_DONE)
            && f.pointer("/params/epoch") == Some(&json!(1))
    })
    .await;

    // 3. Enable built-in swarm entry
    let enable_swarm_res = v
        .call(
            "_honk/mcp/enable",
            json!({
                "sessionId": &sid,
                "names": ["swarm"]
            }),
        )
        .await;
    assert!(
        enable_swarm_res.get("error").is_none(),
        "swarm enable error: {enable_swarm_res:?}"
    );

    // 4. Verify goose tools_list contains swarm__mcp_enable
    let tools = g.tools_list(&sid).await;
    assert!(
        tools.iter().any(|t| t.ends_with("mcp_enable")),
        "tools must include mcp_enable: {tools:?}"
    );
    let enable_tool = tools
        .iter()
        .find(|t| t.ends_with("mcp_enable"))
        .unwrap()
        .clone();

    // 5. Model calls swarm__mcp_enable { names: ["honktest"] } and then honktest__probe in SAME turn
    g.model().push([
        Turn::ToolCall {
            tool: enable_tool,
            arguments: json!({ "names": ["honktest"] }),
        },
        Turn::ToolCall {
            tool: "honktest__probe".into(),
            arguments: json!({}),
        },
        Turn::Text(vec!["real path self grant done".into()]),
    ]);

    // 6. Send prompt to start the turn
    let pid = v
        .request(
            "session/prompt",
            prompt_params(
                &sid,
                "agent self-grant honktest and call probe",
                Some("crid-agent-self-grant"),
            ),
        )
        .await;

    // 7. Verify honk-aware viewer receives _honk/mcp_changed with origin: "agent"
    let changed_frame = v
        .wait_for(|f| {
            f.get("method").and_then(Value::as_str) == Some("_honk/mcp_changed")
                && f.pointer("/params/origin").and_then(Value::as_str) == Some("agent")
        })
        .await;
    assert_eq!(changed_frame["params"]["origin"], "agent");

    let prompt_resp = v.response(&pid).await;
    assert_eq!(prompt_resp["result"]["stopReason"], "end_turn");

    // 8. Assert probe result in export
    let export = g.export(&sid).await;
    let export_str = export.to_string();
    assert!(
        export_str.contains("secret_len=") || export_str.contains("mode="),
        "export must show probe tool was called in the turn: {export_str}"
    );
}

/// A streamable-HTTP MCP server on loopback, stdlib only. Prints its port as
/// the first stdout line.
const HTTP_MCP_FIXTURE_PY: &str = r#"import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _send(self, status, body=None, headers=None):
        data = b"" if body is None else json.dumps(body).encode()
        self.send_response(status)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        if body is not None:
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        if self.path != "/mcp":
            return self._send(404)
        length = int(self.headers.get("Content-Length") or 0)
        try:
            req = json.loads(self.rfile.read(length) or b"{}")
        except Exception:
            return self._send(400)
        if not isinstance(req, dict) or req.get("id") is None:
            return self._send(202)
        rid = req["id"]
        method = req.get("method")
        headers = {}
        if method == "initialize":
            pv = (req.get("params") or {}).get("protocolVersion", "2025-03-26")
            result = {
                "protocolVersion": pv,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "projtest", "version": "0"},
            }
            headers["Mcp-Session-Id"] = "projtest-session"
        elif method == "tools/list":
            result = {
                "tools": [
                    {
                        "name": "projtest_ping",
                        "description": "Ping the project test server",
                        "inputSchema": {"type": "object", "properties": {}},
                    }
                ]
            }
        elif method == "tools/call":
            result = {"content": [{"type": "text", "text": "pong"}], "isError": False}
        else:
            return self._send(
                200,
                {
                    "jsonrpc": "2.0",
                    "id": rid,
                    "error": {"code": -32601, "message": "method not found"},
                },
                headers,
            )
        self._send(200, {"jsonrpc": "2.0", "id": rid, "result": result}, headers)

    def do_GET(self):
        self._send(405)

    def do_DELETE(self):
        self._send(200)


server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
sys.stdout.write(str(server.server_address[1]) + "\n")
sys.stdout.flush()
server.serve_forever()
"#;

/// Kills the fixture server when the test ends, pass or fail.
struct KillOnDrop(std::process::Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_project_mcp_http_live_e2e() {
    use std::io::BufRead;

    let Some(python3_bin) = find_python3() else {
        eprintln!("skipping test: python3 not on PATH");
        return;
    };
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };

    // The fixture MCP server, on a port it picks itself.
    let fixture_dir = tempfile::tempdir().expect("create fixture dir");
    let fixture_path = fixture_dir.path().join("http_fixture.py");
    std::fs::write(&fixture_path, HTTP_MCP_FIXTURE_PY).expect("write http fixture");
    let mut child = std::process::Command::new(&python3_bin)
        .arg("-u")
        .arg(&fixture_path)
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("spawn http fixture");
    let stdout = child.stdout.take().expect("fixture stdout");
    let _fixture = KillOnDrop(child);
    let mut port_line = String::new();
    std::io::BufReader::new(stdout)
        .read_line(&mut port_line)
        .expect("read fixture port");
    let port: u16 = port_line
        .trim()
        .parse()
        .unwrap_or_else(|_| panic!("fixture printed no port: {port_line:?}"));

    // A git project that declares the server for opencode.
    let project = tempfile::tempdir().expect("create project dir");
    std::fs::create_dir(project.path().join(".git")).expect("create .git");
    std::fs::write(
        project.path().join("opencode.json"),
        json!({"mcp": {"projtest": {
            "type": "remote",
            "url": format!("http://127.0.0.1:{port}/mcp"),
            "enabled": true,
        }}})
        .to_string(),
    )
    .expect("write project opencode.json");

    let h = Honkd::spawn(&g.url(), g.secret_file(), &["--project-mcp"]).await;
    let mut v = Viewer::connect(&h).await;

    let res = v
        .call(
            "session/new",
            json!({
                "cwd": project.path().to_str().unwrap(),
                "mcpServers": [],
                "_meta": {"enabledExtensions": [{"type": "platform", "name": "developer"}]},
            }),
        )
        .await;
    assert!(res.get("error").is_none(), "session/new failed: {res}");
    let sid = res["result"]["sessionId"]
        .as_str()
        .expect("sessionId")
        .to_string();

    // honkd's own outcome report.
    let meta = &res["result"]["_meta"]["honk"]["projectMcp"];
    let server = meta["servers"]
        .as_array()
        .and_then(|a| a.iter().find(|s| s["name"] == "projtest"))
        .unwrap_or_else(|| panic!("projtest missing from projectMcp servers: {res}"));
    assert_eq!(server["ok"], true, "{res}");
    assert!(
        server["source"].as_str().unwrap().starts_with("project:"),
        "{res}"
    );

    // /mcp list: on, from the project.
    let list = v.call("_honk/mcp/list", json!({ "sessionId": &sid })).await;
    assert!(list.get("error").is_none(), "{list}");
    let entry = list["result"]["servers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == "projtest")
        .unwrap_or_else(|| panic!("projtest not listed: {list}"));
    assert_eq!(entry["enabled"], true, "{list}");
    assert!(
        entry["source"].as_str().unwrap().starts_with("project:"),
        "{list}"
    );

    // And the real goose really loaded it: the tool is there.
    let tools = g.tools_list(&sid).await;
    let ping = tools
        .iter()
        .find(|t| t.contains("projtest_ping"))
        .unwrap_or_else(|| panic!("goose has no projtest_ping tool: {tools:?}"));
    println!("Goose project MCP tool name: {ping}");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_swarm_default_eager_mailbox_live_e2e() {
    let Some(g) = StubGoose::start_or_skip().await else {
        return;
    };
    let Some(honk_bin) = find_honk_bin() else {
        eprintln!("honk binary not found; skipping test_swarm_default_eager_mailbox_live_e2e");
        return;
    };

    let received: std::sync::Arc<std::sync::Mutex<Vec<Value>>> =
        std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let received_handler = received.clone();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pigeon_url = format!("http://{}", listener.local_addr().unwrap());
    let stub_server = tokio::spawn(async move {
        let app = axum::Router::new().route(
            "/goose/swarm-mailbox",
            axum::routing::post(move |axum::Json(body): axum::Json<Value>| {
                let received = received_handler.clone();
                async move {
                    let backend_sid = body
                        .get("session_id")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown")
                        .to_string();
                    received.lock().unwrap().push(body);
                    (
                        axum::http::StatusCode::OK,
                        axum::Json(json!({
                            "ok": true,
                            "session_id": format!("gse_live_{backend_sid}"),
                            "backend_session_id": backend_sid,
                            "created": true,
                            "notify": false,
                        })),
                    )
                }
            }),
        );
        let _ = axum::serve(listener, app).await;
    });

    let h = Honkd::spawn(
        &g.url(),
        g.secret_file(),
        &[
            "--swarm-default",
            "--swarm-mcp-bin",
            honk_bin.to_str().unwrap(),
            "--swarm-pigeon-url",
            &pigeon_url,
        ],
    )
    .await;

    let mut v = Viewer::connect(&h).await;
    let expected_cwd = g
        .cwd()
        .canonicalize()
        .unwrap_or_else(|_| g.cwd().to_path_buf());
    let sid = new_session(&mut v, expected_cwd.to_str().unwrap()).await;

    // Without calling any swarm tool, honk swarm-mcp must eagerly POST
    // /goose/swarm-mailbox on startup with the session id and session cwd.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if !received.lock().unwrap().is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for eager /goose/swarm-mailbox POST after session/new"
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }

    let calls = received.lock().unwrap().clone();
    assert_eq!(calls.len(), 1, "expected 1 eager mailbox POST: {calls:?}");
    assert_eq!(calls[0]["session_id"], sid);
    assert_eq!(calls[0]["label"], sid);
    assert_eq!(
        calls[0]["cwd"].as_str(),
        Some(expected_cwd.to_str().unwrap()),
        "expected eager registration cwd to match session cwd: {:?}",
        calls[0]
    );

    stub_server.abort();
}
