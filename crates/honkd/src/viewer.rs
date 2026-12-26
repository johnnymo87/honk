use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{Notify, mpsc};

use crate::hub::Hub;

pub type ViewerId = u64;

static NEXT_VIEWER_ID: AtomicU64 = AtomicU64::new(1);

const DEFAULT_SWARM_LAUNCH_TIMEOUT: Duration = Duration::from_secs(10);
/// Room for a few loopback servers to be probed (3 s each at worst, in
/// sequence) and added. `honk launch` gives `session/new` 30 s in all.
const DEFAULT_PROJECT_MCP_LAUNCH_TIMEOUT: Duration = Duration::from_secs(6);

// The honkd-side waits of one `session/new` add up: the swarm wait, then
// project discovery for the plan, then the project launch (which finds the
// project config again inside its own wait). Keep the sum well under the 30 s
// `honk launch` allows, leaving the upstream `session/new` itself its share.
const _: () = assert!(
    DEFAULT_SWARM_LAUNCH_TIMEOUT.as_secs()
        + crate::mcp::DISCOVERY_TIMEOUT.as_secs()
        + DEFAULT_PROJECT_MCP_LAUNCH_TIMEOUT.as_secs()
        <= 20
);

fn env_timeout(var: &str, default: Duration) -> Duration {
    match std::env::var(var).ok().and_then(|v| v.parse::<u64>().ok()) {
        Some(ms) => Duration::from_millis(ms),
        None => default,
    }
}

fn swarm_launch_timeout() -> Duration {
    env_timeout(
        "HONKD_TEST_SWARM_LAUNCH_TIMEOUT_MS",
        DEFAULT_SWARM_LAUNCH_TIMEOUT,
    )
}

fn project_mcp_launch_timeout() -> Duration {
    env_timeout(
        "HONKD_TEST_PROJECT_MCP_LAUNCH_TIMEOUT_MS",
        DEFAULT_PROJECT_MCP_LAUNCH_TIMEOUT,
    )
}

fn ensure_honk_meta(val: &mut Value) -> &mut serde_json::Map<String, Value> {
    if val.get("_meta").is_none() {
        val["_meta"] = json!({});
    }
    if val["_meta"].get("honk").is_none() {
        val["_meta"]["honk"] = json!({});
    }
    val["_meta"]["honk"].as_object_mut().unwrap()
}

async fn handle_client_mcp_launch(
    hub: &Arc<Hub>,
    session_tx: Option<&mpsc::Sender<crate::session::SessionMsg>>,
    viewer_id: ViewerId,
    mcp_req: &Value,
) -> Value {
    if hub.mcp.is_none() {
        return json!({
            "error": {
                "code": -32601,
                "message": "MCP catalog not configured (honkd --mcp-catalog)"
            }
        });
    }

    let Some(tx) = session_tx else {
        return json!({
            "error": {
                "code": -32000,
                "message": "session actor unavailable"
            }
        });
    };

    let names_opt = mcp_req
        .get("names")
        .and_then(Value::as_array)
        .and_then(|arr| {
            arr.iter()
                .map(Value::as_str)
                .map(|s| s.map(String::from))
                .collect::<Option<Vec<_>>>()
        });
    let confirm = mcp_req
        .get("confirm")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(String::from)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    match names_opt {
        Some(names) => {
            let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
            let _ = tx
                .send(crate::session::SessionMsg::McpLaunch {
                    viewer_id,
                    names,
                    confirm,
                    reply: reply_tx,
                })
                .await;
            match reply_rx.await {
                Ok(Ok(op_res)) => json!({
                    "results": op_res.results,
                    "servers": op_res.servers,
                    "other": op_res.other,
                }),
                Ok(Err(op_err)) => json!({
                    "error": {
                        "code": op_err.code,
                        "message": op_err.message,
                    }
                }),
                Err(_) => json!({
                    "error": {
                        "code": -32603,
                        "message": "failed to enable MCP servers",
                    }
                }),
            }
        }
        None => json!({
            "error": {
                "code": -32602,
                "message": "invalid names in _meta.honk.mcp"
            }
        }),
    }
}

async fn handle_swarm_launch(
    hub: &Arc<Hub>,
    session_tx: Option<&mpsc::Sender<crate::session::SessionMsg>>,
    viewer_id: ViewerId,
    sid: &str,
) -> Value {
    if hub.mcp.is_none() {
        tracing::warn!(
            sessionId = sid,
            "swarm launch failed: MCP config not present"
        );
        return json!({
            "error": {
                "code": -32601,
                "message": "MCP not configured"
            }
        });
    }

    let Some(tx) = session_tx else {
        tracing::warn!(
            sessionId = sid,
            "swarm launch failed: session actor unavailable"
        );
        return json!({
            "error": {
                "code": -32000,
                "message": "session actor unavailable"
            }
        });
    };

    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    let _ = tx
        .send(crate::session::SessionMsg::McpLaunch {
            viewer_id,
            names: vec!["swarm".to_string()],
            confirm: Vec::new(),
            reply: reply_tx,
        })
        .await;

    let swarm_timeout = swarm_launch_timeout();
    match tokio::time::timeout(swarm_timeout, reply_rx).await {
        Ok(Ok(Ok(op_res))) => {
            let all_ok = !op_res.results.is_empty() && op_res.results.iter().all(|r| r.ok);
            if all_ok {
                json!({
                    "enabled": true
                })
            } else {
                let err_msg = op_res
                    .results
                    .iter()
                    .find_map(|r| r.error.as_deref())
                    .unwrap_or("failed to enable swarm MCP");
                tracing::warn!(sessionId = sid, "swarm launch failed to enable: {err_msg}");
                json!({
                    "error": {
                        "code": -32603,
                        "message": err_msg
                    }
                })
            }
        }
        Ok(Ok(Err(op_err))) => {
            tracing::warn!(
                sessionId = sid,
                "swarm launch returned error: {}: {}",
                op_err.code,
                op_err.message
            );
            json!({
                "error": {
                    "code": op_err.code,
                    "message": op_err.message
                }
            })
        }
        Ok(Err(_)) => {
            tracing::warn!(sessionId = sid, "swarm launch sender dropped");
            json!({
                "error": {
                    "code": -32603,
                    "message": "failed to enable swarm MCP"
                }
            })
        }
        Err(_) => {
            tracing::warn!(
                sessionId = sid,
                "swarm launch timed out after {:?}; returning pending: true",
                swarm_timeout
            );
            json!({
                "pending": true
            })
        }
    }
}

/// Enables the session cwd's trusted project MCP servers and reports the outcome
/// as `_meta.honk.projectMcp`. Never fails `session/new`: every problem ends up
/// in the returned value. `None` when the project has nothing to report.
async fn handle_project_mcp_launch(
    hub: &Arc<Hub>,
    session_tx: Option<&mpsc::Sender<crate::session::SessionMsg>>,
    viewer_id: ViewerId,
    sid: &str,
    cwd: &str,
) -> Option<Value> {
    let cfg = hub.mcp.as_ref()?;
    let plan = match cfg.session_catalog(Some(cwd), sid).await {
        Ok(sc) => sc.project_launch_plan()?,
        Err(e) => {
            tracing::warn!(sessionId = sid, "project MCP: {e}");
            return Some(json!({
                "servers": [],
                "skipped": [],
                "problems": [e.message],
            }));
        }
    };

    let skipped: Vec<Value> = plan
        .skipped
        .iter()
        .map(|(name, reason)| json!({"name": name, "reason": reason}))
        .collect();
    let failed_all = |error: &str, pending: bool| -> Vec<Value> {
        plan.eligible
            .iter()
            .map(|(name, source)| {
                let mut v = json!({"name": name, "source": source, "ok": false, "error": error});
                if pending {
                    v["pending"] = json!(true);
                }
                v
            })
            .collect()
    };

    let servers: Vec<Value> = if plan.eligible.is_empty() {
        Vec::new()
    } else if let Some(tx) = session_tx {
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        let names: Vec<String> = plan.eligible.iter().map(|(n, _)| n.clone()).collect();
        let _ = tx
            .send(crate::session::SessionMsg::McpLaunch {
                viewer_id,
                names,
                confirm: Vec::new(),
                reply: reply_tx,
            })
            .await;
        let wait = project_mcp_launch_timeout();
        match tokio::time::timeout(wait, reply_rx).await {
            Ok(Ok(Ok(op_res))) => plan
                .eligible
                .iter()
                .map(
                    |(name, source)| match op_res.results.iter().find(|r| &r.name == name) {
                        Some(r) if r.ok => json!({"name": name, "source": source, "ok": true}),
                        Some(r) => json!({
                            "name": name,
                            "source": source,
                            "ok": false,
                            "error": r.error.as_deref().unwrap_or("failed to enable"),
                        }),
                        None => json!({
                            "name": name,
                            "source": source,
                            "ok": false,
                            "error": "no result",
                        }),
                    },
                )
                .collect(),
            Ok(Ok(Err(op_err))) => {
                tracing::warn!(sessionId = sid, "project MCP launch: {}", op_err.message);
                failed_all(&op_err.message, false)
            }
            Ok(Err(_)) => failed_all("failed to enable project MCP servers", false),
            Err(_) => {
                tracing::warn!(
                    sessionId = sid,
                    "project MCP launch timed out after {wait:?}; reporting pending"
                );
                failed_all("pending; may still land; run /mcp", true)
            }
        }
    } else {
        failed_all("session actor unavailable", false)
    };

    Some(json!({
        "servers": servers,
        "skipped": skipped,
        "problems": plan.problems,
    }))
}

#[derive(Clone)]
pub struct ViewerTx {
    tx: mpsc::Sender<Message>,
    replay_tx: mpsc::Sender<ReplayBatch>,
    evict: Arc<Notify>,
}

impl ViewerTx {
    pub fn new(
        tx: mpsc::Sender<Message>,
        replay_tx: mpsc::Sender<ReplayBatch>,
        evict: Arc<Notify>,
    ) -> Self {
        Self {
            tx,
            replay_tx,
            evict,
        }
    }

    pub fn send_frame(&self, msg: Message) -> bool {
        match self.tx.try_send(msg) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.evict.notify_one();
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }

    pub fn send_replay(&self, batch: ReplayBatch) -> bool {
        self.replay_tx.try_send(batch).is_ok()
    }

    pub fn offer(&self, msg: Message) -> bool {
        self.send_frame(msg)
    }
}

pub struct ReplayBatch {
    pub session_id: String,
    pub head: honk_wire::Cursor,
    pub msgs: Vec<Message>,
    pub done_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

fn is_duplicate(msg: &Message, heads: &HashMap<String, honk_wire::Cursor>) -> bool {
    if heads.is_empty() {
        return false;
    }
    let Message::Text(text) = msg else {
        return false;
    };
    let Ok(frame) = serde_json::from_str::<Value>(text) else {
        return false;
    };
    let Some(sid) = frame.pointer("/params/sessionId").and_then(Value::as_str) else {
        return false;
    };
    let Some(head) = heads.get(sid) else {
        return false;
    };
    if let Some(cursor) = honk_wire::frame_cursor(&frame)
        && (cursor.epoch < head.epoch || (cursor.epoch == head.epoch && cursor.seq <= head.seq))
    {
        return true;
    }
    false
}

pub struct Viewer {
    pub id: u64,
    pub is_honk_aware: bool,
    pub client_name: Option<String>,
    pub attached_sessions: HashSet<String>,
    pub tx: ViewerTx,
    /// In-flight `_honk/oneshot` calls by client `oneshotId`. Dropping a sender (the viewer
    /// disconnecting) cancels its call.
    pub oneshots: HashMap<String, tokio::sync::oneshot::Sender<()>>,
    /// In-flight `_honk/quote` calls by client `quoteId`, cancelled the same way.
    pub quotes: HashMap<String, tokio::sync::oneshot::Sender<()>>,
}

async fn dispatch_session_msg<F>(
    hub: &Arc<Hub>,
    viewer: &mut Viewer,
    sid: &str,
    id: &Value,
    mut make_msg: F,
) -> bool
where
    F: FnMut(&Viewer) -> crate::session::SessionMsg,
{
    let session_tx = {
        let sessions = hub.sessions.read().await;
        sessions.get(sid).map(|h| h.tx.clone())
    };

    let tx = match session_tx {
        Some(tx) => Some(tx),
        None => match hub.get_or_activate_session(sid).await {
            Ok(h) => Some(h.tx),
            Err(e) => {
                let err_resp = crate::rpc::error(id.clone(), e.code, e.message, None);
                return viewer
                    .tx
                    .send_frame(Message::Text(err_resp.to_string().into()));
            }
        },
    };

    if let Some(tx) = tx {
        // Auto-attach if not already attached
        if !viewer.attached_sessions.contains(sid) {
            let _ = tx
                .send(crate::session::SessionMsg::AttachLive {
                    viewer_id: viewer.id,
                    viewer: viewer.tx.clone(),
                    is_honk_aware: viewer.is_honk_aware,
                })
                .await;
            viewer.attached_sessions.insert(sid.to_string());
        }

        let msg = make_msg(viewer);
        if tx.send(msg).await.is_err() {
            match hub.get_or_activate_session(sid).await {
                Ok(new_h) => {
                    let msg = make_msg(viewer);
                    let _ = new_h.tx.send(msg).await;
                }
                Err(e) => {
                    let err_resp = crate::rpc::error(id.clone(), e.code, e.message, None);
                    return viewer
                        .tx
                        .send_frame(Message::Text(err_resp.to_string().into()));
                }
            }
        }
    }
    true
}

pub async fn viewer_loop(socket: WebSocket, hub: Arc<Hub>) {
    let viewer_id = NEXT_VIEWER_ID.fetch_add(1, Ordering::SeqCst);
    let (mut ws_sender, mut ws_receiver) = socket.split();
    let (tx, mut rx) = mpsc::channel::<Message>(hub.args.viewer_queue);
    let (replay_tx, mut replay_rx) = mpsc::channel::<ReplayBatch>(16);
    let evict = Arc::new(Notify::new());
    let evict_clone = evict.clone();

    let write_task = tokio::spawn(async move {
        let mut replayed_heads: HashMap<String, honk_wire::Cursor> = HashMap::new();
        loop {
            tokio::select! {
                biased;
                _ = evict_clone.notified() => {
                    let _ = ws_sender
                        .send(Message::Close(Some(CloseFrame {
                            code: 4001,
                            reason: "queue overflow".into(),
                        })))
                        .await;
                    break;
                }
                Some(batch) = replay_rx.recv() => {
                    let mut evicted = false;
                    for msg in batch.msgs {
                        tokio::select! {
                            biased;
                            _ = evict_clone.notified() => {
                                let _ = ws_sender
                                    .send(Message::Close(Some(CloseFrame {
                                        code: 4001,
                                        reason: "queue overflow".into(),
                                    })))
                                    .await;
                                evicted = true;
                                break;
                            }
                            res = ws_sender.send(msg) => {
                                if res.is_err() {
                                    evicted = true;
                                    break;
                                }
                            }
                        }
                    }
                    if evicted {
                        break;
                    }
                    replayed_heads.insert(batch.session_id, batch.head);
                    if let Some(done_tx) = batch.done_tx {
                        let _ = done_tx.send(());
                    }
                }
                msg = rx.recv() => {
                    match msg {
                        Some(m) => {
                            if !is_duplicate(&m, &replayed_heads)
                                && ws_sender.feed(m).await.is_err()
                            {
                                break;
                            }
                            let mut err = false;
                            while let Ok(m) = rx.try_recv() {
                                if !is_duplicate(&m, &replayed_heads)
                                    && ws_sender.feed(m).await.is_err()
                                {
                                    err = true;
                                    break;
                                }
                            }
                            if err || ws_sender.flush().await.is_err() {
                                break;
                            }
                        }
                        None => break,
                    }
                }
            }
        }
    });

    let viewer_tx = ViewerTx::new(tx, replay_tx.clone(), evict);

    let mut viewer = Viewer {
        id: viewer_id,
        is_honk_aware: false,
        client_name: None,
        attached_sessions: HashSet::new(),
        tx: viewer_tx,
        oneshots: HashMap::new(),
        quotes: HashMap::new(),
    };

    while let Some(msg_res) = ws_receiver.next().await {
        let msg = match msg_res {
            Ok(m) => m,
            Err(_) => break,
        };

        match msg {
            Message::Text(text) => {
                let frame: Value = match serde_json::from_str(&text) {
                    Ok(v) => v,
                    Err(_) => {
                        let err_resp = crate::rpc::error(Value::Null, -32700, "Parse error", None);
                        if !viewer
                            .tx
                            .send_frame(Message::Text(err_resp.to_string().into()))
                        {
                            break;
                        }
                        continue;
                    }
                };

                let kind = crate::rpc::kind(&frame);
                let id = frame.get("id").cloned().unwrap_or(Value::Null);

                match kind {
                    crate::rpc::Kind::Invalid => {
                        let err_resp = crate::rpc::error(id, -32600, "Invalid Request", None);
                        if !viewer
                            .tx
                            .send_frame(Message::Text(err_resp.to_string().into()))
                        {
                            break;
                        }
                        continue;
                    }
                    crate::rpc::Kind::Response => {
                        // Downstream response to a server request issued by a session (A13).
                        let id = frame.get("id").cloned().unwrap_or(Value::Null);
                        if !id.is_null() {
                            let session_tx = if viewer.attached_sessions.len() == 1 {
                                let sid = viewer.attached_sessions.iter().next().unwrap();
                                let sessions = hub.sessions.read().await;
                                sessions.get(sid).map(|h| h.tx.clone())
                            } else if viewer.attached_sessions.len() > 1 {
                                let sid_opt = {
                                    let s = hub.state.lock().await;
                                    let mut found = None;
                                    for sid in &viewer.attached_sessions {
                                        if let Some(h) = s.sessions.get(sid)
                                            && h.pending
                                                .iter()
                                                .any(|p| honk_upstream::rpc_id_matches(&p.id, &id))
                                        {
                                            found = Some(sid.clone());
                                            break;
                                        }
                                    }
                                    found
                                };
                                if let Some(sid) = sid_opt {
                                    let sessions = hub.sessions.read().await;
                                    sessions.get(&sid).map(|h| h.tx.clone())
                                } else {
                                    let sessions = hub.sessions.read().await;
                                    for sid in &viewer.attached_sessions {
                                        if let Some(h) = sessions.get(sid) {
                                            let _ =
                                                h.tx.send(crate::session::SessionMsg::Answer {
                                                    viewer_id: viewer.id,
                                                    frame: frame.clone(),
                                                })
                                                .await;
                                        }
                                    }
                                    None
                                }
                            } else {
                                None
                            };

                            let session_tx = if let Some(tx) = session_tx {
                                Some(tx)
                            } else {
                                let sid_opt = {
                                    let s = hub.state.lock().await;
                                    s.sessions.iter().find_map(|(sid, h)| {
                                        if h.pending
                                            .iter()
                                            .any(|p| honk_upstream::rpc_id_matches(&p.id, &id))
                                        {
                                            Some(sid.clone())
                                        } else {
                                            None
                                        }
                                    })
                                };
                                if let Some(sid) = sid_opt {
                                    match hub.sessions.read().await.get(&sid).map(|h| h.tx.clone())
                                    {
                                        Some(tx) => Some(tx),
                                        None => hub
                                            .get_or_activate_session(&sid)
                                            .await
                                            .ok()
                                            .map(|h| h.tx),
                                    }
                                } else {
                                    None
                                }
                            };

                            if let Some(tx) = session_tx {
                                let _ = tx
                                    .send(crate::session::SessionMsg::Answer {
                                        viewer_id: viewer.id,
                                        frame,
                                    })
                                    .await;
                            }
                        }
                        continue;
                    }
                    crate::rpc::Kind::Request | crate::rpc::Kind::Notification => {}
                }

                let method = frame.get("method").and_then(Value::as_str);
                let params = frame.get("params").cloned().unwrap_or(json!({}));

                if method == Some("$/cancel_request") {
                    // $/cancel_request is dropped per wire facts
                    continue;
                }

                if method == Some("session/close") {
                    // Detach session(s); reply {}; never forwarded; keep socket open
                    let sid_opt = params.get("sessionId").and_then(Value::as_str);
                    if let Some(sid) = sid_opt {
                        viewer.attached_sessions.remove(sid);
                        let session_tx = {
                            let sessions = hub.sessions.read().await;
                            sessions.get(sid).map(|h| h.tx.clone())
                        };
                        if let Some(tx) = session_tx {
                            let _ = tx
                                .send(crate::session::SessionMsg::Detach {
                                    viewer_id: viewer.id,
                                })
                                .await;
                        }
                    } else {
                        for sid in viewer.attached_sessions.drain() {
                            let session_tx = {
                                let sessions = hub.sessions.read().await;
                                sessions.get(&sid).map(|h| h.tx.clone())
                            };
                            if let Some(tx) = session_tx {
                                let _ = tx
                                    .send(crate::session::SessionMsg::Detach {
                                        viewer_id: viewer.id,
                                    })
                                    .await;
                            }
                        }
                    }

                    if !id.is_null() {
                        let resp = crate::rpc::response(id, json!({}));
                        if !viewer.tx.send_frame(Message::Text(resp.to_string().into())) {
                            break;
                        }
                    }
                    continue;
                }

                if method == Some("session/cancel") {
                    let sid = params.get("sessionId").and_then(Value::as_str);
                    let reason = params
                        .pointer("/_meta/honk/reason")
                        .and_then(Value::as_str)
                        .and_then(crate::turn::sanitize_cancel_reason);
                    if let Some(sid) = sid {
                        let session_tx = {
                            let sessions = hub.sessions.read().await;
                            sessions.get(sid).map(|h| h.tx.clone())
                        };
                        if let Some(tx) = session_tx {
                            let _ = tx
                                .send(crate::session::SessionMsg::Cancel {
                                    viewer_id: viewer.id,
                                    client_name: viewer.client_name.clone(),
                                    reason,
                                })
                                .await;
                        } else {
                            tracing::info!(
                                session_id = sid,
                                viewer_id = viewer.id,
                                caller = viewer.client_name.as_deref().unwrap_or("unknown"),
                                reason = reason.as_deref().unwrap_or("unknown"),
                                "session/cancel received for inactive session"
                            );
                        }
                    }
                    if !id.is_null() {
                        let resp = crate::rpc::response(id, json!({}));
                        if !viewer.tx.send_frame(Message::Text(resp.to_string().into())) {
                            break;
                        }
                    }
                    continue;
                }

                if method == Some("initialize") {
                    if params.pointer("/_meta/honk").is_some() {
                        viewer.is_honk_aware = true;
                    }
                    if let Some(name) = params
                        .pointer("/clientInfo/name")
                        .and_then(Value::as_str)
                        .and_then(crate::turn::sanitize_cancel_reason)
                    {
                        viewer.client_name = Some(name);
                    }
                    let res = hub.handle_initialize(&params);
                    let resp_frame = crate::rpc::response(id, res);
                    if !viewer
                        .tx
                        .send_frame(Message::Text(resp_frame.to_string().into()))
                    {
                        break;
                    }
                } else if method == Some("session/load") {
                    viewer.is_honk_aware = true;
                    let sid_opt = params.get("sessionId").and_then(Value::as_str);
                    let Some(sid) = sid_opt else {
                        let err_resp = crate::rpc::error(
                            id,
                            -32602,
                            "Missing sessionId in session/load",
                            None,
                        );
                        if !viewer
                            .tx
                            .send_frame(Message::Text(err_resp.to_string().into()))
                        {
                            break;
                        }
                        continue;
                    };

                    let session_tx = {
                        let sessions = hub.sessions.read().await;
                        sessions.get(sid).map(|h| h.tx.clone())
                    };

                    let tx = match session_tx {
                        Some(tx) => tx,
                        None => match hub.get_or_activate_session(sid).await {
                            Ok(h) => h.tx,
                            Err(e) => {
                                let err_resp = crate::rpc::error(id, e.code, e.message, None);
                                if !viewer
                                    .tx
                                    .send_frame(Message::Text(err_resp.to_string().into()))
                                {
                                    break;
                                }
                                continue;
                            }
                        },
                    };

                    let meta = honk_wire::honk_meta(&params);
                    let after = meta.after;
                    let tail_blocks = meta.tail_blocks;
                    let (reply_tx, mut reply_rx) = tokio::sync::oneshot::channel();
                    let mut tx = tx;
                    if tx
                        .send(crate::session::SessionMsg::Attach {
                            viewer_id: viewer.id,
                            viewer: viewer.tx.clone(),
                            after: after.clone(),
                            tail_blocks,
                            load_id: id.clone(),
                            reply: reply_tx,
                        })
                        .await
                        .is_err()
                    {
                        match hub.get_or_activate_session(sid).await {
                            Ok(new_h) => {
                                tx = new_h.tx;
                                let (reply_tx2, reply_rx2) = tokio::sync::oneshot::channel();
                                let _ = tx
                                    .send(crate::session::SessionMsg::Attach {
                                        viewer_id: viewer.id,
                                        viewer: viewer.tx.clone(),
                                        after,
                                        tail_blocks,
                                        load_id: id.clone(),
                                        reply: reply_tx2,
                                    })
                                    .await;
                                reply_rx = reply_rx2;
                            }
                            Err(e) => {
                                let err_resp = crate::rpc::error(id, e.code, e.message, None);
                                if !viewer
                                    .tx
                                    .send_frame(Message::Text(err_resp.to_string().into()))
                                {
                                    break;
                                }
                                continue;
                            }
                        }
                    }

                    match reply_rx.await {
                        Ok(true) => {
                            viewer.attached_sessions.insert(sid.to_string());
                        }
                        _ => {
                            let err_resp =
                                crate::rpc::error(id, -32603, "Session actor terminated", None);
                            if !viewer
                                .tx
                                .send_frame(Message::Text(err_resp.to_string().into()))
                            {
                                break;
                            }
                            continue;
                        }
                    }
                } else if method == Some("session/new") {
                    let mcp_launch_req = params.pointer("/_meta/honk/mcp").cloned();
                    let swarm_opt_out =
                        params.pointer("/_meta/honk/swarm").and_then(Value::as_bool) == Some(false);
                    let should_launch_swarm = hub.args.swarm_default && !swarm_opt_out;
                    let project_opt_out = params
                        .pointer("/_meta/honk/projectMcp")
                        .and_then(Value::as_bool)
                        == Some(false);
                    let project_mcp_cwd = (hub.args.project_mcp && !project_opt_out)
                        .then(|| params.get("cwd").and_then(Value::as_str).map(String::from))
                        .flatten();

                    if let Some(mcp_req) = &mcp_launch_req
                        && let Some(conf_val) = mcp_req.get("confirm")
                    {
                        let is_valid = conf_val
                            .as_array()
                            .is_some_and(|arr| arr.iter().all(Value::is_string));
                        if !is_valid {
                            let err_resp = crate::rpc::error(
                                id,
                                -32602,
                                "Invalid params: `confirm` in _meta.honk.mcp must be an array of strings",
                                None,
                            );
                            if !viewer
                                .tx
                                .send_frame(Message::Text(err_resp.to_string().into()))
                            {
                                break;
                            }
                            continue;
                        }
                    }
                    match hub.create_session(params).await {
                        Ok(mut new_res) => {
                            let sid_opt = new_res
                                .get("sessionId")
                                .and_then(Value::as_str)
                                .map(String::from);
                            if let Some(sid) = sid_opt {
                                viewer.attached_sessions.insert(sid.clone());
                                let session_tx = {
                                    let sessions = hub.sessions.read().await;
                                    sessions.get(&sid).map(|h| h.tx.clone())
                                };

                                if let Some(tx) = &session_tx {
                                    let _ = tx
                                        .send(crate::session::SessionMsg::AttachLive {
                                            viewer_id: viewer.id,
                                            viewer: viewer.tx.clone(),
                                            is_honk_aware: viewer.is_honk_aware,
                                        })
                                        .await;
                                }

                                if let Some(mcp_req) = &mcp_launch_req {
                                    let mcp_val = handle_client_mcp_launch(
                                        &hub,
                                        session_tx.as_ref(),
                                        viewer.id,
                                        mcp_req,
                                    )
                                    .await;
                                    ensure_honk_meta(&mut new_res)
                                        .insert("mcp".to_string(), mcp_val);
                                }

                                if should_launch_swarm {
                                    let swarm_val = handle_swarm_launch(
                                        &hub,
                                        session_tx.as_ref(),
                                        viewer.id,
                                        &sid,
                                    )
                                    .await;
                                    ensure_honk_meta(&mut new_res)
                                        .insert("swarm".to_string(), swarm_val);
                                }

                                if let Some(cwd) = &project_mcp_cwd
                                    && let Some(project_val) = handle_project_mcp_launch(
                                        &hub,
                                        session_tx.as_ref(),
                                        viewer.id,
                                        &sid,
                                        cwd,
                                    )
                                    .await
                                {
                                    ensure_honk_meta(&mut new_res)
                                        .insert("projectMcp".to_string(), project_val);
                                }
                            }
                            let resp_frame = crate::rpc::response(id, new_res);
                            if !viewer
                                .tx
                                .send_frame(Message::Text(resp_frame.to_string().into()))
                            {
                                break;
                            }
                        }
                        Err(e) => {
                            let (code, msg) =
                                if e.to_string().contains("honkd: held-session limit reached") {
                                    (-32000, "honkd: held-session limit reached".to_string())
                                } else {
                                    (-32603, format!("Failed to create session: {e:#}"))
                                };
                            let err_resp = crate::rpc::error(id, code, msg, None);
                            if !viewer
                                .tx
                                .send_frame(Message::Text(err_resp.to_string().into()))
                            {
                                break;
                            }
                        }
                    }
                } else if method == Some("session/prompt") {
                    if hub
                        .upstream_unpatched_refused
                        .load(std::sync::atomic::Ordering::SeqCst)
                    {
                        tracing::error!("upstream goose is no longer patched");
                        let err_resp = crate::rpc::error(
                            id,
                            -32000,
                            "upstream goose is no longer patched",
                            None,
                        );
                        if !viewer
                            .tx
                            .send_frame(Message::Text(err_resp.to_string().into()))
                        {
                            break;
                        }
                        continue;
                    }

                    let sid_opt = params.get("sessionId").and_then(Value::as_str);
                    if let Some(sid) = sid_opt {
                        let session_tx = {
                            let sessions = hub.sessions.read().await;
                            sessions.get(sid).map(|h| h.tx.clone())
                        };

                        if session_tx.is_none() && honk_wire::resume_only_requested(&params) {
                            let crid_opt = honk_wire::client_req_id(&params);
                            let cached = match crid_opt {
                                None => Some(Err(crate::rpc::error(
                                    id.clone(),
                                    honk_wire::ERR_UNKNOWN_CLIENT_REQ_ID,
                                    "unknown client_req_id; resume_only prompt not started",
                                    None,
                                ))),
                                Some(crid) => {
                                    let s = hub.state.lock().await;
                                    match s.ledger.get(crid) {
                                        Some(entry) if entry.session() != sid => {
                                            Some(Err(crate::rpc::error(
                                                id.clone(),
                                                -32602,
                                                "client_req_id belongs to another session",
                                                None,
                                            )))
                                        }
                                        Some(crate::state::LedgerEntry::Done {
                                            response, ..
                                        }) => {
                                            let mut resp = response.clone();
                                            resp["id"] = id.clone();
                                            Some(Ok(resp))
                                        }
                                        Some(crate::state::LedgerEntry::InFlight { .. }) => None,
                                        None => Some(Err(crate::rpc::error(
                                            id.clone(),
                                            honk_wire::ERR_UNKNOWN_CLIENT_REQ_ID,
                                            "unknown client_req_id; resume_only prompt not started",
                                            None,
                                        ))),
                                    }
                                }
                            };
                            if let Some(Ok(resp)) = cached {
                                if !viewer.tx.send_frame(Message::Text(resp.to_string().into())) {
                                    break;
                                }
                                continue;
                            }
                            if let Some(Err(err_resp)) = cached {
                                if !viewer
                                    .tx
                                    .send_frame(Message::Text(err_resp.to_string().into()))
                                {
                                    break;
                                }
                                continue;
                            }
                        }

                        let tx = match session_tx {
                            Some(tx) => Some(tx),
                            None => match hub.get_or_activate_session(sid).await {
                                Ok(h) => Some(h.tx),
                                Err(e) => {
                                    let err_resp = crate::rpc::error(id, e.code, e.message, None);
                                    if !viewer
                                        .tx
                                        .send_frame(Message::Text(err_resp.to_string().into()))
                                    {
                                        break;
                                    }
                                    continue;
                                }
                            },
                        };

                        if let Some(tx) = tx {
                            // Auto-attach if not already attached
                            if !viewer.attached_sessions.contains(sid) {
                                let _ = tx
                                    .send(crate::session::SessionMsg::AttachLive {
                                        viewer_id: viewer.id,
                                        viewer: viewer.tx.clone(),
                                        is_honk_aware: viewer.is_honk_aware,
                                    })
                                    .await;
                                viewer.attached_sessions.insert(sid.to_string());
                            }

                            if tx
                                .send(crate::session::SessionMsg::Prompt {
                                    viewer_id: viewer.id,
                                    viewer: viewer.tx.clone(),
                                    is_honk_aware: viewer.is_honk_aware,
                                    id: id.clone(),
                                    params: params.clone(),
                                })
                                .await
                                .is_err()
                            {
                                match hub.get_or_activate_session(sid).await {
                                    Ok(new_h) => {
                                        let _ = new_h
                                            .tx
                                            .send(crate::session::SessionMsg::Prompt {
                                                viewer_id: viewer.id,
                                                viewer: viewer.tx.clone(),
                                                is_honk_aware: viewer.is_honk_aware,
                                                id,
                                                params,
                                            })
                                            .await;
                                    }
                                    Err(e) => {
                                        let err_resp =
                                            crate::rpc::error(id, e.code, e.message, None);
                                        if !viewer
                                            .tx
                                            .send_frame(Message::Text(err_resp.to_string().into()))
                                        {
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    } else {
                        let err_resp = crate::rpc::error(
                            id,
                            -32602,
                            "Missing sessionId in session/prompt",
                            None,
                        );
                        if !viewer
                            .tx
                            .send_frame(Message::Text(err_resp.to_string().into()))
                        {
                            break;
                        }
                    }
                } else if method.is_some_and(|m| m.starts_with("_honk/mcp/")) {
                    if hub.mcp.is_none() {
                        let err_resp = crate::rpc::error(
                            id,
                            -32601,
                            "MCP catalog not configured (honkd --mcp-catalog)",
                            None,
                        );
                        if !viewer
                            .tx
                            .send_frame(Message::Text(err_resp.to_string().into()))
                        {
                            break;
                        }
                        continue;
                    }

                    let sid_opt = params.get("sessionId").and_then(Value::as_str);
                    let Some(sid) = sid_opt else {
                        let err_resp = crate::rpc::error(
                            id,
                            -32602,
                            format!("Missing sessionId in {}", method.unwrap_or("")),
                            None,
                        );
                        if !viewer
                            .tx
                            .send_frame(Message::Text(err_resp.to_string().into()))
                        {
                            break;
                        }
                        continue;
                    };

                    let op_res = match method.unwrap() {
                        "_honk/mcp/list" => Ok(crate::session::McpOpKind::List),
                        "_honk/mcp/enable" => {
                            let names =
                                params
                                    .get("names")
                                    .and_then(Value::as_array)
                                    .and_then(|arr| {
                                        arr.iter()
                                            .map(Value::as_str)
                                            .map(|s| s.map(String::from))
                                            .collect::<Option<Vec<_>>>()
                                    });
                            if let Some(conf_val) = params.get("confirm") {
                                let is_valid = conf_val
                                    .as_array()
                                    .is_some_and(|arr| arr.iter().all(Value::is_string));
                                if !is_valid {
                                    Err(crate::rpc::error(
                                        id.clone(),
                                        -32602,
                                        "Invalid params: `confirm` in _honk/mcp/enable must be an array of strings",
                                        None,
                                    ))
                                } else {
                                    let confirm = conf_val
                                        .as_array()
                                        .unwrap()
                                        .iter()
                                        .filter_map(Value::as_str)
                                        .map(String::from)
                                        .collect();
                                    match names {
                                        Some(names) => {
                                            Ok(crate::session::McpOpKind::Enable { names, confirm })
                                        }
                                        None => Err(crate::rpc::error(
                                            id.clone(),
                                            -32602,
                                            "Invalid or missing 'names' array in _honk/mcp/enable",
                                            None,
                                        )),
                                    }
                                }
                            } else {
                                match names {
                                    Some(names) => Ok(crate::session::McpOpKind::Enable {
                                        names,
                                        confirm: Vec::new(),
                                    }),
                                    None => Err(crate::rpc::error(
                                        id.clone(),
                                        -32602,
                                        "Invalid or missing 'names' array in _honk/mcp/enable",
                                        None,
                                    )),
                                }
                            }
                        }
                        "_honk/mcp/disable" => {
                            let names =
                                params
                                    .get("names")
                                    .and_then(Value::as_array)
                                    .and_then(|arr| {
                                        arr.iter()
                                            .map(Value::as_str)
                                            .map(|s| s.map(String::from))
                                            .collect::<Option<Vec<_>>>()
                                    });
                            match names {
                                Some(names) => Ok(crate::session::McpOpKind::Disable { names }),
                                None => Err(crate::rpc::error(
                                    id.clone(),
                                    -32602,
                                    "Invalid or missing 'names' array in _honk/mcp/disable",
                                    None,
                                )),
                            }
                        }
                        unknown => Err(crate::rpc::error(
                            id.clone(),
                            -32601,
                            format!("Method not found: {unknown}"),
                            None,
                        )),
                    };

                    let op = match op_res {
                        Ok(o) => o,
                        Err(err_resp) => {
                            if !viewer
                                .tx
                                .send_frame(Message::Text(err_resp.to_string().into()))
                            {
                                break;
                            }
                            continue;
                        }
                    };

                    if !dispatch_session_msg(&hub, &mut viewer, sid, &id, |v| {
                        crate::session::SessionMsg::McpOp {
                            viewer_id: v.id,
                            viewer: v.tx.clone(),
                            id: id.clone(),
                            op: op.clone(),
                        }
                    })
                    .await
                    {
                        break;
                    }
                    continue;
                } else if method == Some("_honk/oneshot") {
                    let req = match crate::oneshot::OneshotReq::from_params(&params) {
                        Ok(r) => r,
                        Err(msg) => {
                            let err_resp = crate::rpc::error(id, -32602, msg, None);
                            if !viewer
                                .tx
                                .send_frame(Message::Text(err_resp.to_string().into()))
                            {
                                break;
                            }
                            continue;
                        }
                    };
                    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel();
                    viewer.oneshots.retain(|_, tx| !tx.is_closed());
                    if let Some(key) = params.get("oneshotId").and_then(Value::as_str) {
                        viewer.oneshots.insert(key.to_string(), cancel_tx);
                    } else {
                        // Not cancellable by id; still cancelled when the viewer goes away.
                        viewer.oneshots.insert(format!("_anon_{id}"), cancel_tx);
                    }
                    let hub = hub.clone();
                    let tx = viewer.tx.clone();
                    tokio::spawn(async move {
                        let resp = match hub.oneshot(req, cancel_rx).await {
                            Ok(a) => crate::rpc::response(
                                id,
                                json!({ "text": a.text, "model": a.model }),
                            ),
                            Err(crate::oneshot::OneshotError::Cancelled) => {
                                crate::rpc::error(id, -32800, "cancelled", None)
                            }
                            Err(crate::oneshot::OneshotError::Failed(msg)) => {
                                crate::rpc::error(id, -32603, msg, None)
                            }
                        };
                        let _ = tx.send_frame(Message::Text(resp.to_string().into()));
                    });
                    continue;
                } else if method == Some("_honk/oneshot/cancel") {
                    let key = params.get("oneshotId").and_then(Value::as_str);
                    let found = key
                        .and_then(|k| viewer.oneshots.remove(k))
                        .map(|tx| tx.send(()).is_ok())
                        .unwrap_or(false);
                    if !id.is_null() {
                        let resp = crate::rpc::response(id, json!({ "cancelled": found }));
                        if !viewer.tx.send_frame(Message::Text(resp.to_string().into())) {
                            break;
                        }
                    }
                    continue;
                } else if method == Some(honk_wire::quote::METHOD) {
                    let req = match serde_json::from_value::<honk_wire::quote::QuoteReq>(
                        params.clone(),
                    ) {
                        Ok(r) => r,
                        Err(e) => {
                            let sid = params.get("sessionId").and_then(Value::as_str);
                            let quote_id = params.get("quoteId").and_then(Value::as_str);
                            let msg = format!("invalid _honk/quote params: {e}");
                            crate::quote::log_invalid_params(sid, quote_id, &msg);
                            let err_resp = crate::rpc::error(id, -32602, msg, None);
                            if !viewer
                                .tx
                                .send_frame(Message::Text(err_resp.to_string().into()))
                            {
                                break;
                            }
                            continue;
                        }
                    };
                    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel();
                    viewer.quotes.retain(|_, tx| !tx.is_closed());
                    let key = req
                        .quote_id
                        .clone()
                        .unwrap_or_else(|| format!("_anon_{id}"));
                    viewer.quotes.insert(key, cancel_tx);
                    let hub = hub.clone();
                    let tx = viewer.tx.clone();
                    tokio::spawn(async move {
                        let resp = match hub.quote(req, cancel_rx).await {
                            Ok(reply) => crate::rpc::response(
                                id,
                                serde_json::to_value(reply).unwrap_or(Value::Null),
                            ),
                            Err(e) => crate::rpc::error(id, e.code(), e.message(), None),
                        };
                        let _ = tx.send_frame(Message::Text(resp.to_string().into()));
                    });
                    continue;
                } else if method == Some(honk_wire::quote::CANCEL) {
                    let key = params.get("quoteId").and_then(Value::as_str);
                    let found = key
                        .and_then(|k| viewer.quotes.remove(k))
                        .map(|tx| tx.send(()).is_ok())
                        .unwrap_or(false);
                    if !id.is_null() {
                        let resp = crate::rpc::response(id, json!({ "cancelled": found }));
                        if !viewer.tx.send_frame(Message::Text(resp.to_string().into())) {
                            break;
                        }
                    }
                    continue;
                } else if method == Some(honk_wire::method::HISTORY_PAGE) {
                    let req = match serde_json::from_value::<honk_wire::HistoryPageReq>(params) {
                        Ok(r) => r,
                        Err(e) => {
                            let err_resp = crate::rpc::error(
                                id,
                                -32602,
                                format!("invalid _honk/history/page params: {e}"),
                                None,
                            );
                            if !viewer
                                .tx
                                .send_frame(Message::Text(err_resp.to_string().into()))
                            {
                                break;
                            }
                            continue;
                        }
                    };
                    if req.session_id.is_empty() || req.before.is_empty() {
                        let err_resp = crate::rpc::error(
                            id,
                            -32602,
                            "sessionId and before must be non-empty in _honk/history/page",
                            None,
                        );
                        if !viewer
                            .tx
                            .send_frame(Message::Text(err_resp.to_string().into()))
                        {
                            break;
                        }
                        continue;
                    }
                    let limit_blocks = req.limit_blocks.unwrap_or(200).clamp(1, 2000);
                    if !dispatch_session_msg(&hub, &mut viewer, &req.session_id, &id, |v| {
                        crate::session::SessionMsg::HistoryPage {
                            viewer_id: v.id,
                            viewer: v.tx.clone(),
                            id: id.clone(),
                            before: req.before.clone(),
                            limit_blocks,
                        }
                    })
                    .await
                    {
                        break;
                    }
                    continue;
                } else if method == Some("_honk/model/list") {
                    let sid_opt = params.get("sessionId").and_then(Value::as_str);
                    let Some(sid) = sid_opt else {
                        let err_resp = crate::rpc::error(
                            id,
                            -32602,
                            format!("Missing sessionId in {}", method.unwrap_or("")),
                            None,
                        );
                        if !viewer
                            .tx
                            .send_frame(Message::Text(err_resp.to_string().into()))
                        {
                            break;
                        }
                        continue;
                    };

                    let all_providers = params
                        .get("allProviders")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);

                    let (configured, warning) =
                        crate::models::load_for_list(hub.args.models_file.as_deref()).await;

                    if !dispatch_session_msg(&hub, &mut viewer, sid, &id, |v| {
                        crate::session::SessionMsg::ModelList {
                            viewer_id: v.id,
                            viewer: v.tx.clone(),
                            is_honk_aware: v.is_honk_aware,
                            id: id.clone(),
                            configured: configured.clone(),
                            warning: warning.clone(),
                            all_providers,
                        }
                    })
                    .await
                    {
                        break;
                    }
                    continue;
                } else if method.is_some_and(|m| {
                    matches!(
                        m,
                        "_honk/undo" | "_honk/redo" | "_honk/trash/list" | "_honk/trash/restore"
                    )
                }) {
                    let m = method.unwrap();
                    let sid_opt = params.get("sessionId").and_then(Value::as_str);
                    let Some(sid) = sid_opt else {
                        let err_resp = crate::rpc::error(
                            id,
                            -32602,
                            format!("Missing sessionId in {m}"),
                            None,
                        );
                        if !viewer
                            .tx
                            .send_frame(Message::Text(err_resp.to_string().into()))
                        {
                            break;
                        }
                        continue;
                    };

                    let dir = match m {
                        "_honk/undo" => crate::session::RevertDir::Undo,
                        "_honk/redo" => crate::session::RevertDir::Redo,
                        "_honk/trash/list" => {
                            let include_restored = params
                                .get("includeRestored")
                                .and_then(Value::as_bool)
                                .unwrap_or(false);
                            crate::session::RevertDir::TrashList { include_restored }
                        }
                        "_honk/trash/restore" => {
                            let Some(batch_id) = params
                                .get("batchId")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                            else {
                                let err_resp = crate::rpc::error(
                                    id,
                                    -32602,
                                    "Missing batchId in _honk/trash/restore",
                                    None,
                                );
                                if !viewer
                                    .tx
                                    .send_frame(Message::Text(err_resp.to_string().into()))
                                {
                                    break;
                                }
                                continue;
                            };
                            crate::session::RevertDir::TrashRestore {
                                batch_id: batch_id.to_string(),
                            }
                        }
                        _ => unreachable!(),
                    };

                    let session_tx = {
                        let sessions = hub.sessions.read().await;
                        sessions.get(sid).map(|h| h.tx.clone())
                    };

                    let tx = match session_tx {
                        Some(tx) => Some(tx),
                        None => match hub.get_or_activate_session(sid).await {
                            Ok(h) => Some(h.tx),
                            Err(e) => {
                                let err_resp = crate::rpc::error(id, e.code, e.message, None);
                                if !viewer
                                    .tx
                                    .send_frame(Message::Text(err_resp.to_string().into()))
                                {
                                    break;
                                }
                                continue;
                            }
                        },
                    };

                    if let Some(tx) = tx {
                        // Auto-attach if not already attached
                        if !viewer.attached_sessions.contains(sid) {
                            let _ = tx
                                .send(crate::session::SessionMsg::AttachLive {
                                    viewer_id: viewer.id,
                                    viewer: viewer.tx.clone(),
                                    is_honk_aware: viewer.is_honk_aware,
                                })
                                .await;
                            viewer.attached_sessions.insert(sid.to_string());
                        }

                        if tx
                            .send(crate::session::SessionMsg::Revert {
                                dir: dir.clone(),
                                viewer_id: viewer.id,
                                viewer: viewer.tx.clone(),
                                is_honk_aware: viewer.is_honk_aware,
                                id: id.clone(),
                            })
                            .await
                            .is_err()
                        {
                            match hub.get_or_activate_session(sid).await {
                                Ok(new_h) => {
                                    let _ = new_h
                                        .tx
                                        .send(crate::session::SessionMsg::Revert {
                                            dir,
                                            viewer_id: viewer.id,
                                            viewer: viewer.tx.clone(),
                                            is_honk_aware: viewer.is_honk_aware,
                                            id,
                                        })
                                        .await;
                                }
                                Err(e) => {
                                    let err_resp = crate::rpc::error(id, e.code, e.message, None);
                                    if !viewer
                                        .tx
                                        .send_frame(Message::Text(err_resp.to_string().into()))
                                    {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                } else if method.is_some_and(|m| {
                    matches!(
                        m,
                        "_goose/unstable/session/conversation/truncate"
                            | "_goose/unstable/session/conversation/truncate_from_message"
                            | "_goose/unstable/session/conversation/trash_turn"
                            | "_goose/unstable/session/conversation/restore_trash"
                    )
                }) {
                    let err_resp = crate::rpc::error(
                        id,
                        -32601,
                        "direct destructive goose methods are blocked by honkd; use _honk/undo, _honk/redo, or _honk/trash/*",
                        None,
                    );
                    if !viewer
                        .tx
                        .send_frame(Message::Text(err_resp.to_string().into()))
                    {
                        break;
                    }
                    continue;
                } else if let Some(sid) = params.get("sessionId").and_then(Value::as_str) {
                    let session_tx = {
                        let sessions = hub.sessions.read().await;
                        sessions.get(sid).map(|h| h.tx.clone())
                    };

                    let tx = match session_tx {
                        Some(tx) => Some(tx),
                        None => match hub.get_or_activate_session(sid).await {
                            Ok(h) => Some(h.tx),
                            Err(e) => {
                                let err_resp = crate::rpc::error(id, e.code, e.message, None);
                                if !viewer
                                    .tx
                                    .send_frame(Message::Text(err_resp.to_string().into()))
                                {
                                    break;
                                }
                                continue;
                            }
                        },
                    };

                    if let Some(tx) = tx {
                        // Auto-attach if not already attached
                        if !viewer.attached_sessions.contains(sid) {
                            let _ = tx
                                .send(crate::session::SessionMsg::AttachLive {
                                    viewer_id: viewer.id,
                                    viewer: viewer.tx.clone(),
                                    is_honk_aware: viewer.is_honk_aware,
                                })
                                .await;
                            viewer.attached_sessions.insert(sid.to_string());
                        }

                        if method == Some("_goose/unstable/session/steer") {
                            if tx
                                .send(crate::session::SessionMsg::Steer {
                                    viewer_id: viewer.id,
                                    viewer: viewer.tx.clone(),
                                    id: id.clone(),
                                    params: params.clone(),
                                })
                                .await
                                .is_err()
                            {
                                match hub.get_or_activate_session(sid).await {
                                    Ok(new_h) => {
                                        let _ = new_h
                                            .tx
                                            .send(crate::session::SessionMsg::Steer {
                                                viewer_id: viewer.id,
                                                viewer: viewer.tx.clone(),
                                                id,
                                                params,
                                            })
                                            .await;
                                    }
                                    Err(e) => {
                                        let err_resp =
                                            crate::rpc::error(id, e.code, e.message, None);
                                        if !viewer
                                            .tx
                                            .send_frame(Message::Text(err_resp.to_string().into()))
                                        {
                                            break;
                                        }
                                    }
                                }
                            }
                        } else if tx
                            .send(crate::session::SessionMsg::Forward {
                                viewer_id: viewer.id,
                                viewer: viewer.tx.clone(),
                                id: id.clone(),
                                method: method.unwrap_or("").to_string(),
                                params: params.clone(),
                            })
                            .await
                            .is_err()
                        {
                            match hub.get_or_activate_session(sid).await {
                                Ok(new_h) => {
                                    let _ = new_h
                                        .tx
                                        .send(crate::session::SessionMsg::Forward {
                                            viewer_id: viewer.id,
                                            viewer: viewer.tx.clone(),
                                            id,
                                            method: method.unwrap_or("").to_string(),
                                            params,
                                        })
                                        .await;
                                }
                                Err(e) => {
                                    let err_resp = crate::rpc::error(id, e.code, e.message, None);
                                    if !viewer
                                        .tx
                                        .send_frame(Message::Text(err_resp.to_string().into()))
                                    {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                } else if method == Some("session/list")
                    || !params
                        .as_object()
                        .is_some_and(|o| o.contains_key("sessionId"))
                {
                    match hub
                        .control_request(method.unwrap_or(""), params, id.clone())
                        .await
                    {
                        Ok(resp) => {
                            if !viewer.tx.send_frame(Message::Text(resp.to_string().into())) {
                                break;
                            }
                        }
                        Err(e) => {
                            let err_resp = crate::rpc::error(
                                id,
                                -32603,
                                format!("Control connection error: {e:#}"),
                                None,
                            );
                            if !viewer
                                .tx
                                .send_frame(Message::Text(err_resp.to_string().into()))
                            {
                                break;
                            }
                        }
                    }
                } else {
                    let err_resp =
                        crate::rpc::error(id, -32601, "Method not implemented in A8", None);
                    if !viewer
                        .tx
                        .send_frame(Message::Text(err_resp.to_string().into()))
                    {
                        break;
                    }
                }
            }
            Message::Ping(payload) => {
                if !viewer.tx.send_frame(Message::Pong(payload)) {
                    break;
                }
            }
            Message::Close(_) => {
                break;
            }
            _ => {}
        }
    }

    for sid in viewer.attached_sessions.drain() {
        let session_tx = {
            let sessions = hub.sessions.read().await;
            sessions.get(&sid).map(|h| h.tx.clone())
        };
        if let Some(tx) = session_tx {
            let _ = tx
                .send(crate::session::SessionMsg::Detach {
                    viewer_id: viewer.id,
                })
                .await;
        }
    }

    drop(viewer);
    let _ = write_task.await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_send_frame_overflow_triggers_evict() {
        let (tx, _rx) = mpsc::channel::<Message>(1);
        let (replay_tx, _replay_rx) = mpsc::channel::<ReplayBatch>(1);
        let evict = Arc::new(Notify::new());
        let viewer_tx = ViewerTx::new(tx, replay_tx, evict.clone());

        // First message fits in buffer
        assert!(viewer_tx.send_frame(Message::Text("1".into())));
        // Second message overflows
        assert!(!viewer_tx.send_frame(Message::Text("2".into())));

        // Verify evict was notified
        let notified =
            tokio::time::timeout(std::time::Duration::from_millis(100), evict.notified())
                .await
                .is_ok();
        assert!(notified);
    }
}
