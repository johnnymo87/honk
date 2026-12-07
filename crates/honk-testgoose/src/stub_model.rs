use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use std::collections::{HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, oneshot};

#[derive(Clone, Debug)]
pub enum Turn {
    /// assistant text, streamed one chunk per SSE event
    Text(Vec<String>),
    /// one tool call (OpenAI `tool_calls` delta). `tool` is matched against the request's
    /// `tools[].function.name` (exact, else suffix match, e.g. "shell"); args {"command":"echo hi"}
    ToolCall {
        tool: String,
        arguments: serde_json::Value,
    },
    /// wait until `StubModel::open(name)` before answering the NEXT turn
    Gate(String, Box<Turn>),
    /// streams before chunks, waits until `StubModel::open(name)`, then streams after chunks
    TextThenGate {
        before: Vec<String>,
        gate: String,
        after: Vec<String>,
    },
}

#[derive(Clone)]
struct AppState {
    turns: Arc<Mutex<VecDeque<Turn>>>,
    gates: Arc<Mutex<HashSet<String>>>,
    gate_notify: Arc<Notify>,
    epoch: Arc<std::sync::atomic::AtomicU64>,
    requests: Arc<Mutex<Vec<serde_json::Value>>>,
    turn_requests: Arc<Mutex<Vec<serde_json::Value>>>,
    classification_log: Arc<Mutex<Vec<(String, serde_json::Value)>>>,
    seen_tool_names: Arc<Mutex<HashSet<String>>>,
    tool_call_counter: Arc<std::sync::atomic::AtomicU64>,
}

pub struct StubModel {
    pub(crate) addr: SocketAddr,
    pub(crate) turns: Arc<Mutex<VecDeque<Turn>>>,
    pub(crate) gates: Arc<Mutex<HashSet<String>>>,
    pub(crate) gate_notify: Arc<Notify>,
    pub(crate) epoch: Arc<std::sync::atomic::AtomicU64>,
    pub(crate) requests: Arc<Mutex<Vec<serde_json::Value>>>,
    pub(crate) turn_requests: Arc<Mutex<Vec<serde_json::Value>>>,
    pub(crate) classification_log: Arc<Mutex<Vec<(String, serde_json::Value)>>>,
    pub(crate) seen_tool_names: Arc<Mutex<HashSet<String>>>,
    pub(crate) tool_call_counter: Arc<std::sync::atomic::AtomicU64>,
    pub(crate) shutdown_tx: Option<oneshot::Sender<()>>,
}

impl StubModel {
    pub async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind stub model listener");
        let addr = listener.local_addr().expect("local addr");

        let turns = Arc::new(Mutex::new(VecDeque::new()));
        let gates = Arc::new(Mutex::new(HashSet::new()));
        let gate_notify = Arc::new(Notify::new());
        let epoch = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let turn_requests = Arc::new(Mutex::new(Vec::new()));
        let classification_log = Arc::new(Mutex::new(Vec::new()));
        let seen_tool_names = Arc::new(Mutex::new(HashSet::new()));
        let tool_call_counter = Arc::new(std::sync::atomic::AtomicU64::new(1));

        let state = AppState {
            turns: turns.clone(),
            gates: gates.clone(),
            gate_notify: gate_notify.clone(),
            epoch: epoch.clone(),
            requests: requests.clone(),
            turn_requests: turn_requests.clone(),
            classification_log: classification_log.clone(),
            seen_tool_names: seen_tool_names.clone(),
            tool_call_counter: tool_call_counter.clone(),
        };

        let app = Router::new()
            .route("/v1/models", get(get_models))
            .route("/v1/chat/completions", post(chat_completions))
            .with_state(state);

        let (shutdown_tx, shutdown_rx) = oneshot::channel();

        tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await;
        });

        Self {
            addr,
            turns,
            gates,
            gate_notify,
            epoch,
            requests,
            turn_requests,
            classification_log,
            seen_tool_names,
            tool_call_counter,
            shutdown_tx: Some(shutdown_tx),
        }
    }

    pub fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn push(&self, turns: impl IntoIterator<Item = Turn>) {
        let mut q = self.turns.lock().unwrap();
        for t in turns {
            q.push_back(t);
        }
    }

    pub fn open(&self, gate: &str) {
        self.gates.lock().unwrap().insert(gate.to_string());
        self.gate_notify.notify_waiters();
    }

    pub fn open_all(&self) {
        self.epoch.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.gate_notify.notify_waiters();
    }

    pub fn requests(&self) -> Vec<serde_json::Value> {
        self.requests.lock().unwrap().clone()
    }

    pub fn turn_requests(&self) -> Vec<serde_json::Value> {
        self.turn_requests.lock().unwrap().clone()
    }

    pub fn classification_log(&self) -> Vec<(String, serde_json::Value)> {
        self.classification_log.lock().unwrap().clone()
    }

    pub fn seen_tool_names(&self) -> Vec<String> {
        let mut names: Vec<_> = self
            .seen_tool_names
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect();
        names.sort();
        names
    }

    pub fn tool_call_counter(&self) -> u64 {
        self.tool_call_counter
            .load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl Drop for StubModel {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

async fn get_models() -> impl IntoResponse {
    Json(serde_json::json!({
        "data": [
            { "id": "stub-model" }
        ]
    }))
}

async fn chat_completions(
    State(state): State<AppState>,
    Json(req): Json<serde_json::Value>,
) -> Response {
    // 1. Record raw request
    state.requests.lock().unwrap().push(req.clone());

    // 2. Extract tools and record seen tool names
    let available_tools: Vec<String> = req
        .get("tools")
        .and_then(|t| t.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|t| {
                    t.pointer("/function/name")
                        .and_then(|v| v.as_str())
                        .map(str::to_string)
                })
                .collect()
        })
        .unwrap_or_default();

    if !available_tools.is_empty() {
        let mut seen = state.seen_tool_names.lock().unwrap();
        for name in &available_tools {
            seen.insert(name.clone());
        }
    }

    // 3. Classify request:
    // A request is a turn request when it carries the session's tools array, its
    // last message is a user or tool message, and it is not an in-band compaction
    // summary request (which keeps the session's tools intact to preserve prompt
    // cache prefix). Turn requests pop the next scripted Turn. Any other request
    // is auxiliary and gets Text(["ok"]).
    let has_tools = req
        .get("tools")
        .and_then(|t| t.as_array())
        .is_some_and(|a| !a.is_empty());

    let last_msg = req
        .get("messages")
        .and_then(|m| m.as_array())
        .and_then(|a| a.last());

    let last_role = last_msg
        .and_then(|msg| msg.get("role"))
        .and_then(|r| r.as_str());

    let is_user_or_tool = matches!(last_role, Some("user") | Some("tool"));
    let is_inband_compaction = last_msg.is_some_and(is_inband_compaction_message);
    let is_turn_request = has_tools && is_user_or_tool && !is_inband_compaction;

    let turn = if is_turn_request {
        state.turn_requests.lock().unwrap().push(req.clone());
        state
            .classification_log
            .lock()
            .unwrap()
            .push(("turn".to_string(), req.clone()));

        // "A turn request with the queue empty also answers Text(["ok"]), so nothing hangs."
        state
            .turns
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Turn::Text(vec!["ok".to_string()]))
    } else {
        state
            .classification_log
            .lock()
            .unwrap()
            .push(("auxiliary".to_string(), req.clone()));

        Turn::Text(vec!["ok".to_string()])
    };

    // 4. Resolve gates: race-free wait armed before checking gate set, bounded by 60s timeout
    let mut resolved_turn = turn;
    let gate_deadline = std::time::Instant::now() + Duration::from_secs(60);
    while let Turn::Gate(gate_name, inner) = resolved_turn {
        let wait_start_epoch = state.epoch.load(std::sync::atomic::Ordering::SeqCst);
        loop {
            let notified = state.gate_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let current_epoch = state.epoch.load(std::sync::atomic::Ordering::SeqCst);
            if wait_start_epoch < current_epoch || state.gates.lock().unwrap().contains(&gate_name)
            {
                break;
            }

            let now = std::time::Instant::now();
            if now >= gate_deadline {
                return (
                    StatusCode::GATEWAY_TIMEOUT,
                    Json(serde_json::json!({
                        "error": {
                            "message": format!("Timed out waiting for gate '{gate_name}'")
                        }
                    })),
                )
                    .into_response();
            }

            let remaining = gate_deadline - now;
            if tokio::time::timeout(remaining, notified).await.is_err() {
                return (
                    StatusCode::GATEWAY_TIMEOUT,
                    Json(serde_json::json!({
                        "error": {
                            "message": format!("Timed out waiting for gate '{gate_name}'")
                        }
                    })),
                )
                    .into_response();
            }
        }
        resolved_turn = *inner;
    }

    // 5. Match tool name if ToolCall
    let resolved_turn = match resolved_turn {
        Turn::ToolCall { tool, arguments } => {
            let matched_name = available_tools
                .iter()
                .find(|name| *name == &tool)
                .cloned()
                .or_else(|| {
                    available_tools
                        .iter()
                        .find(|name| name.ends_with(&format!("__{tool}")) || name.ends_with(&tool))
                        .cloned()
                })
                .unwrap_or(tool);
            Turn::ToolCall {
                tool: matched_name,
                arguments,
            }
        }
        other => other,
    };

    let stream = req.get("stream").and_then(|s| s.as_bool()).unwrap_or(false);

    if stream {
        build_sse_response(resolved_turn, state).into_response()
    } else {
        build_json_response(resolved_turn, state)
            .await
            .into_response()
    }
}

async fn build_json_response(turn: Turn, state: AppState) -> (StatusCode, Json<serde_json::Value>) {
    match turn {
        Turn::Text(chunks) => {
            let full_text = chunks.concat();
            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "id": "chatcmpl-stub",
                    "object": "chat.completion",
                    "created": 1770000000,
                    "model": "stub-model",
                    "choices": [
                        {
                            "index": 0,
                            "message": {
                                "role": "assistant",
                                "content": full_text
                            },
                            "finish_reason": "stop"
                        }
                    ],
                    "usage": {
                        "prompt_tokens": 10,
                        "completion_tokens": 10,
                        "total_tokens": 20
                    }
                })),
            )
        }
        Turn::ToolCall { tool, arguments } => {
            let call_id = format!(
                "call_stub_{:03}",
                state
                    .tool_call_counter
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            );
            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "id": "chatcmpl-stub",
                    "object": "chat.completion",
                    "created": 1770000000,
                    "model": "stub-model",
                    "choices": [
                        {
                            "index": 0,
                            "message": {
                                "role": "assistant",
                                "content": serde_json::Value::Null,
                                "tool_calls": [
                                    {
                                        "id": call_id,
                                        "type": "function",
                                        "function": {
                                            "name": tool,
                                            "arguments": arguments.to_string()
                                        }
                                    }
                                ]
                            },
                            "finish_reason": "tool_calls"
                        }
                    ],
                    "usage": {
                        "prompt_tokens": 10,
                        "completion_tokens": 10,
                        "total_tokens": 20
                    }
                })),
            )
        }
        Turn::TextThenGate {
            before,
            gate,
            after,
        } => {
            let wait_start_epoch = state.epoch.load(std::sync::atomic::Ordering::SeqCst);
            let deadline = std::time::Instant::now() + Duration::from_secs(60);
            loop {
                let notified = state.gate_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let cur_epoch = state.epoch.load(std::sync::atomic::Ordering::SeqCst);
                if wait_start_epoch < cur_epoch || state.gates.lock().unwrap().contains(&gate) {
                    break;
                }
                let now = std::time::Instant::now();
                if now >= deadline {
                    break;
                }
                let _ = tokio::time::timeout(deadline - now, notified).await;
            }
            let full_text = before.concat() + &after.concat();
            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "id": "chatcmpl-stub",
                    "object": "chat.completion",
                    "created": 1770000000,
                    "model": "stub-model",
                    "choices": [
                        {
                            "index": 0,
                            "message": {
                                "role": "assistant",
                                "content": full_text
                            },
                            "finish_reason": "stop"
                        }
                    ],
                    "usage": {
                        "prompt_tokens": 10,
                        "completion_tokens": 10,
                        "total_tokens": 20
                    }
                })),
            )
        }
        Turn::Gate(_, _) => unreachable!("gates must be resolved"),
    }
}

fn build_sse_response(turn: Turn, state: AppState) -> Response {
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<bytes::Bytes, std::convert::Infallible>>(16);
    tokio::spawn(async move {
        match turn {
            Turn::Text(chunks) => {
                let mut frames: Vec<String> = Vec::new();
                frames.push(format!(
                    "data: {}\n\n",
                    serde_json::json!({
                        "id": "chatcmpl-stub",
                        "object": "chat.completion.chunk",
                        "created": 1770000000,
                        "model": "stub-model",
                        "choices": [
                            {
                                "index": 0,
                                "delta": {
                                    "role": "assistant",
                                    "content": ""
                                },
                                "finish_reason": serde_json::Value::Null
                            }
                        ]
                    })
                ));

                for chunk in chunks {
                    frames.push(format!(
                        "data: {}\n\n",
                        serde_json::json!({
                            "id": "chatcmpl-stub",
                            "object": "chat.completion.chunk",
                            "created": 1770000000,
                            "model": "stub-model",
                            "choices": [
                                {
                                    "index": 0,
                                    "delta": {
                                        "content": chunk
                                    },
                                    "finish_reason": serde_json::Value::Null
                                }
                            ]
                        })
                    ));
                }

                frames.push(format!(
                    "data: {}\n\n",
                    serde_json::json!({
                        "id": "chatcmpl-stub",
                        "object": "chat.completion.chunk",
                        "created": 1770000000,
                        "model": "stub-model",
                        "choices": [
                            {
                                "index": 0,
                                "delta": {},
                                "finish_reason": "stop"
                            }
                        ]
                    })
                ));

                frames.push(format!(
                    "data: {}\n\n",
                    serde_json::json!({
                        "id": "chatcmpl-stub",
                        "object": "chat.completion.chunk",
                        "created": 1770000000,
                        "model": "stub-model",
                        "choices": [],
                        "usage": {
                            "prompt_tokens": 10,
                            "completion_tokens": 10,
                            "total_tokens": 20
                        }
                    })
                ));

                frames.push("data: [DONE]\n\n".to_string());

                let frames_len = frames.len();
                for frame in frames {
                    let _ = tx.send(Ok(bytes::Bytes::from(frame))).await;
                    if frames_len <= 100 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    } else {
                        tokio::task::yield_now().await;
                    }
                }
            }
            Turn::ToolCall { tool, arguments } => {
                let call_id = format!(
                    "call_stub_{:03}",
                    state
                        .tool_call_counter
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                );
                let mut frames: Vec<String> = Vec::new();
                frames.push(format!(
                    "data: {}\n\n",
                    serde_json::json!({
                        "id": "chatcmpl-stub",
                        "object": "chat.completion.chunk",
                        "created": 1770000000,
                        "model": "stub-model",
                        "choices": [
                            {
                                "index": 0,
                                "delta": {
                                    "role": "assistant",
                                    "content": serde_json::Value::Null,
                                    "tool_calls": [
                                        {
                                            "index": 0,
                                            "id": call_id,
                                            "type": "function",
                                            "function": {
                                                "name": tool,
                                                "arguments": arguments.to_string()
                                            }
                                        }
                                    ]
                                },
                                "finish_reason": "tool_calls"
                            }
                        ]
                    })
                ));

                frames.push(format!(
                    "data: {}\n\n",
                    serde_json::json!({
                        "id": "chatcmpl-stub",
                        "object": "chat.completion.chunk",
                        "created": 1770000000,
                        "model": "stub-model",
                        "choices": [],
                        "usage": {
                            "prompt_tokens": 10,
                            "completion_tokens": 10,
                            "total_tokens": 20
                        }
                    })
                ));

                frames.push("data: [DONE]\n\n".to_string());

                let frames_len = frames.len();
                for frame in frames {
                    let _ = tx.send(Ok(bytes::Bytes::from(frame))).await;
                    if frames_len <= 100 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    } else {
                        tokio::task::yield_now().await;
                    }
                }
            }
            Turn::TextThenGate {
                before,
                gate,
                after,
            } => {
                // Initial role frame
                let _ = tx
                    .send(Ok(bytes::Bytes::from(format!(
                        "data: {}\n\n",
                        serde_json::json!({
                            "id": "chatcmpl-stub",
                            "object": "chat.completion.chunk",
                            "created": 1770000000,
                            "model": "stub-model",
                            "choices": [
                                {
                                    "index": 0,
                                    "delta": {
                                        "role": "assistant",
                                        "content": ""
                                    },
                                    "finish_reason": serde_json::Value::Null
                                }
                            ]
                        })
                    ))))
                    .await;

                // Send before chunks
                for chunk in before {
                    let _ = tx
                        .send(Ok(bytes::Bytes::from(format!(
                            "data: {}\n\n",
                            serde_json::json!({
                                "id": "chatcmpl-stub",
                                "object": "chat.completion.chunk",
                                "created": 1770000000,
                                "model": "stub-model",
                                "choices": [
                                    {
                                        "index": 0,
                                        "delta": {
                                            "content": chunk
                                        },
                                        "finish_reason": serde_json::Value::Null
                                    }
                                ]
                            })
                        ))))
                        .await;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }

                // Pause until gate opens
                let wait_start_epoch = state.epoch.load(std::sync::atomic::Ordering::SeqCst);
                let deadline = std::time::Instant::now() + Duration::from_secs(60);
                loop {
                    let notified = state.gate_notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    let cur_epoch = state.epoch.load(std::sync::atomic::Ordering::SeqCst);
                    if wait_start_epoch < cur_epoch || state.gates.lock().unwrap().contains(&gate) {
                        break;
                    }
                    let now = std::time::Instant::now();
                    if now >= deadline {
                        break;
                    }
                    let _ = tokio::time::timeout(deadline - now, notified).await;
                }

                // Send after chunks
                for chunk in after {
                    let _ = tx
                        .send(Ok(bytes::Bytes::from(format!(
                            "data: {}\n\n",
                            serde_json::json!({
                                "id": "chatcmpl-stub",
                                "object": "chat.completion.chunk",
                                "created": 1770000000,
                                "model": "stub-model",
                                "choices": [
                                    {
                                        "index": 0,
                                        "delta": {
                                            "content": chunk
                                        },
                                        "finish_reason": serde_json::Value::Null
                                    }
                                ]
                            })
                        ))))
                        .await;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }

                // Final finish_reason frame & DONE
                let _ = tx
                    .send(Ok(bytes::Bytes::from(format!(
                        "data: {}\n\n",
                        serde_json::json!({
                            "id": "chatcmpl-stub",
                            "object": "chat.completion.chunk",
                            "created": 1770000000,
                            "model": "stub-model",
                            "choices": [
                                {
                                    "index": 0,
                                    "delta": {},
                                    "finish_reason": "stop"
                                }
                            ]
                        })
                    ))))
                    .await;

                let _ = tx
                    .send(Ok(bytes::Bytes::from(format!(
                        "data: {}\n\n",
                        serde_json::json!({
                            "id": "chatcmpl-stub",
                            "object": "chat.completion.chunk",
                            "created": 1770000000,
                            "model": "stub-model",
                            "choices": [],
                            "usage": {
                                "prompt_tokens": 10,
                                "completion_tokens": 10,
                                "total_tokens": 20
                            }
                        })
                    ))))
                    .await;

                let _ = tx.send(Ok(bytes::Bytes::from("data: [DONE]\n\n"))).await;
            }
            Turn::Gate(_, _) => unreachable!("gates must be resolved"),
        }
    });

    let stream = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });

    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, "text/event-stream".parse().unwrap());
    headers.insert(header::CACHE_CONTROL, "no-cache".parse().unwrap());
    headers.insert(header::CONNECTION, "keep-alive".parse().unwrap());

    (
        StatusCode::OK,
        headers,
        axum::body::Body::from_stream(stream),
    )
        .into_response()
}

const INBAND_COMPACTION_MARKER: &str = "This conversation is being compacted to free up context.";

fn is_inband_compaction_message(msg: &serde_json::Value) -> bool {
    if msg.get("role").and_then(|r| r.as_str()) != Some("user") {
        return false;
    }
    match msg.get("content") {
        Some(serde_json::Value::String(s)) => s.contains(INBAND_COMPACTION_MARKER),
        Some(serde_json::Value::Array(parts)) => parts.iter().any(|part| {
            part.get("text")
                .and_then(|t| t.as_str())
                .is_some_and(|s| s.contains(INBAND_COMPACTION_MARKER))
        }),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_inband_compaction_classified_as_auxiliary() {
        let model = StubModel::start().await;
        model.push([Turn::Text(vec!["resumed".into()])]);

        let client = reqwest::Client::new();
        let url = format!("{}/v1/chat/completions", model.base_url());
        let tools = serde_json::json!([{"type": "function", "function": {"name": "shell"}}]);

        let compact_str: serde_json::Value = client
            .post(&url)
            .json(&serde_json::json!({
                "model": "stub-model",
                "messages": [{"role": "user", "content": format!("{INBAND_COMPACTION_MARKER}\nSummarize.")}],
                "tools": tools,
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(compact_str["choices"][0]["message"]["content"], "ok");

        let compact_parts: serde_json::Value = client
            .post(&url)
            .json(&serde_json::json!({
                "model": "stub-model",
                "messages": [{"role": "user", "content": [
                    {"type": "text", "text": "prefix"},
                    {"type": "text", "text": INBAND_COMPACTION_MARKER}
                ]}],
                "tools": tools,
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(compact_parts["choices"][0]["message"]["content"], "ok");

        let resumed: serde_json::Value = client
            .post(&url)
            .json(&serde_json::json!({
                "model": "stub-model",
                "messages": [{"role": "user", "content": "continue"}],
                "tools": tools,
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(resumed["choices"][0]["message"]["content"], "resumed");

        let kinds: Vec<String> = model
            .classification_log()
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(kinds, vec!["auxiliary", "auxiliary", "turn"]);
    }

    #[tokio::test]
    async fn test_stub_model_mints_unique_tool_call_ids() {
        let model = StubModel::start().await;
        model.push([
            Turn::ToolCall {
                tool: "tool_a".into(),
                arguments: serde_json::json!({}),
            },
            Turn::ToolCall {
                tool: "tool_b".into(),
                arguments: serde_json::json!({}),
            },
        ]);

        let client = reqwest::Client::new();
        let url = format!("{}/v1/chat/completions", model.base_url());

        // First call
        let res1: serde_json::Value = client
            .post(&url)
            .json(&serde_json::json!({
                "model": "stub-model",
                "messages": [{"role": "user", "content": "hi"}],
                "tools": [{"type": "function", "function": {"name": "tool_a"}}],
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let id1 = res1["choices"][0]["message"]["tool_calls"][0]["id"]
            .as_str()
            .unwrap();

        // Second call
        let res2: serde_json::Value = client
            .post(&url)
            .json(&serde_json::json!({
                "model": "stub-model",
                "messages": [{"role": "user", "content": "again"}],
                "tools": [{"type": "function", "function": {"name": "tool_b"}}],
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let id2 = res2["choices"][0]["message"]["tool_calls"][0]["id"]
            .as_str()
            .unwrap();

        assert_eq!(id1, "call_stub_001");
        assert_eq!(id2, "call_stub_002");
        assert_ne!(id1, id2);
    }
}
