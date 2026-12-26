use axum::Router;
use axum::body::Body;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::sync::{Notify, mpsc, oneshot};

type Predicate = Box<dyn Fn(&Value) -> bool + Send + Sync>;
type StreamSubscriber = (
    mpsc::UnboundedReceiver<Result<bytes::Bytes, std::convert::Infallible>>,
    oneshot::Receiver<()>,
);

struct StreamState {
    next_seq: u64,
    queue: VecDeque<(u64, Value)>,
    ring: VecDeque<(u64, Value)>,
    sender: Option<mpsc::UnboundedSender<Result<bytes::Bytes, std::convert::Infallible>>>,
    evict_tx: Option<oneshot::Sender<()>>,
}

impl StreamState {
    fn new() -> Self {
        Self {
            next_seq: 1,
            queue: VecDeque::new(),
            ring: VecDeque::new(),
            sender: None,
            evict_tx: None,
        }
    }

    fn push_frame(&mut self, frame: Value, patched: bool, is_lost: bool) {
        let seq = self.next_seq;
        self.next_seq += 1;

        if is_lost {
            if patched {
                self.ring.push_back((seq, frame));
            }
            return;
        }

        if let Some(sender) = &self.sender {
            let sse_str = if patched {
                format!("id: {seq}\ndata: {frame}\n\n")
            } else {
                format!("data: {frame}\n\n")
            };

            if sender.send(Ok(bytes::Bytes::from(sse_str))).is_ok() {
                if patched {
                    self.ring.push_back((seq, frame));
                }
            } else {
                self.sender = None;
                self.queue.push_back((seq, frame));
            }
        } else {
            self.queue.push_back((seq, frame));
        }
    }

    fn subscribe(
        &mut self,
        patched: bool,
        takeover: bool,
        last_event_id: Option<u64>,
    ) -> Result<StreamSubscriber, ()> {
        if self.sender.is_some() {
            if patched && takeover {
                if let Some(evict) = self.evict_tx.take() {
                    let _ = evict.send(());
                }
                self.sender = None;
            } else {
                return Err(());
            }
        }

        let (tx, rx) = mpsc::unbounded_channel();
        let (evict_tx, evict_rx) = oneshot::channel();
        self.sender = Some(tx.clone());
        self.evict_tx = Some(evict_tx);

        if patched && let Some(last_id) = last_event_id {
            while self.ring.front().is_some_and(|(seq, _)| *seq <= last_id) {
                self.ring.pop_front();
            }
            for (seq, frame) in &self.ring {
                if *seq > last_id {
                    let sse_str = format!("id: {seq}\ndata: {frame}\n\n");
                    let _ = tx.send(Ok(bytes::Bytes::from(sse_str)));
                }
            }
        }

        while let Some((seq, frame)) = self.queue.pop_front() {
            let sse_str = if patched {
                format!("id: {seq}\ndata: {frame}\n\n")
            } else {
                format!("data: {frame}\n\n")
            };
            let _ = tx.send(Ok(bytes::Bytes::from(sse_str)));
            if patched {
                self.ring.push_back((seq, frame));
            }
        }

        Ok((rx, evict_rx))
    }
}

struct ConnectionState {
    conn_stream: StreamState,
    sessions: HashMap<String, StreamState>,
}

impl ConnectionState {
    fn new() -> Self {
        Self {
            conn_stream: StreamState::new(),
            sessions: HashMap::new(),
        }
    }
}

struct FakeGooseInner {
    secret: String,
    secret_path: PathBuf,
    advertise_patched: AtomicBool,
    conflict_connections: Mutex<HashSet<String>>,
    lose_next_predicates: Mutex<HashMap<String, Vec<Predicate>>>,
    gap_on_next_resume: Mutex<HashSet<String>>,
    inbound_frames: Mutex<Vec<(Instant, Value)>>,
    deleted_connections: Mutex<Vec<String>>,
    deleted_sessions: Mutex<Vec<String>>,
    archived_sessions: Mutex<Vec<String>>,
    connections: Mutex<HashMap<String, ConnectionState>>,
    next_conn_num: AtomicU64,
    next_session_num: AtomicU64,
    prompt_chunks: Mutex<Vec<String>>,
    scripted_frames: Mutex<Vec<Value>>,
    scripted_frame_gate: Mutex<Option<(usize, Arc<Notify>)>>,
    load_frames: Mutex<HashMap<String, Vec<Value>>>,
    load_frames_before: Mutex<HashMap<String, Vec<Value>>>,
    scripted_load_frames: Mutex<Vec<Value>>,
    export_data: Mutex<HashMap<String, Value>>,
    active_prompt_cancels: Mutex<HashMap<String, Arc<AtomicBool>>>,
    active_runs: Mutex<HashMap<String, String>>,
    all_sessions: Mutex<HashMap<String, String>>,
    session_list_page_size: Mutex<Option<usize>>,
    keepalive_interval: Mutex<Duration>,
    drop_prompt_reply: AtomicBool,
    drop_prompt_announcement: AtomicBool,
    probe_overtakes_reply: AtomicBool,
    steer_status: Mutex<Option<StatusCode>>,
    respond_status: Mutex<Option<StatusCode>>,
    prompt_status: Mutex<Option<StatusCode>>,
    prompt_error_reply: Mutex<Option<Value>>,
    prompt_end_error: Mutex<Option<Value>>,
    prompt_result_meta: Mutex<Option<Value>>,
    session_new_status: Mutex<Option<StatusCode>>,
    session_new_error_reply: Mutex<Option<Value>>,
    session_new_delay: Mutex<Option<Duration>>,
    export_delay: Mutex<Option<Duration>>,
    export_error: Mutex<Option<String>>,
    export_calls: AtomicUsize,
    export_requests: Mutex<Vec<Value>>,
    paged_export_version: Mutex<Option<u64>>,
    run_announcement_delay: Mutex<Option<Duration>>,
    export_commit_delay: Mutex<Option<Duration>>,
    session_info_error: Mutex<Option<(i64, String)>>,
    session_config_options: Mutex<HashMap<String, Vec<Value>>>,
    session_extensions: Mutex<HashMap<String, Vec<Value>>>,
    extension_fail_command: Mutex<Option<(String, String)>>,
    extension_add_delay: Mutex<Option<Duration>>,
    truncate_error: Mutex<Option<Value>>,
    truncate_found: Mutex<Option<bool>>,
    conversation_trash_version: Mutex<Option<u64>>,
    trash_batches: Mutex<HashMap<String, Vec<FakeTrashBatch>>>,
    next_trash_num: AtomicU64,
    trash_turn_errors: Mutex<VecDeque<Value>>,
    restore_trash_errors: Mutex<VecDeque<Value>>,
    set_config_option_error: Mutex<Option<Value>>,
    set_config_option_delay: Mutex<Option<Duration>>,
    set_config_option_result: Mutex<Option<Value>>,
}

#[derive(Clone, Debug)]
struct FakeTrashBatch {
    batch_id: String,
    reason: String,
    first_message_id: Option<String>,
    label: String,
    deleted_at_ms: i64,
    restored_at_ms: Option<i64>,
    expires_at_ms: i64,
    /// `(original_index_in_conversation, message_json)`
    messages: Vec<(usize, Value)>,
}

pub struct FakeGoose {
    addr: SocketAddr,
    state: Arc<FakeGooseInner>,
    _temp_dir: Arc<TempDir>,
    shutdown_tx: Option<oneshot::Sender<()>>,
}

#[derive(Deserialize)]
struct AuthQuery {
    token: Option<String>,
}

impl FakeGoose {
    pub async fn start() -> Self {
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let secret = "fake-secret-key-1234-0123456789abcdef".to_string();
        let secret_path = temp_dir.path().join("secret");
        std::fs::write(&secret_path, &secret).expect("write secret file");

        let inner = Arc::new(FakeGooseInner {
            secret,
            secret_path,
            advertise_patched: AtomicBool::new(false),
            conflict_connections: Mutex::new(HashSet::new()),
            lose_next_predicates: Mutex::new(HashMap::new()),
            gap_on_next_resume: Mutex::new(HashSet::new()),
            inbound_frames: Mutex::new(Vec::new()),
            deleted_connections: Mutex::new(Vec::new()),
            deleted_sessions: Mutex::new(Vec::new()),
            archived_sessions: Mutex::new(Vec::new()),
            connections: Mutex::new(HashMap::new()),
            next_conn_num: AtomicU64::new(1),
            next_session_num: AtomicU64::new(1),
            prompt_chunks: Mutex::new(vec!["fake chunk".to_string()]),
            scripted_frames: Mutex::new(Vec::new()),
            scripted_frame_gate: Mutex::new(None),
            load_frames: Mutex::new(HashMap::new()),
            load_frames_before: Mutex::new(HashMap::new()),
            scripted_load_frames: Mutex::new(Vec::new()),
            export_data: Mutex::new(HashMap::new()),
            active_prompt_cancels: Mutex::new(HashMap::new()),
            active_runs: Mutex::new(HashMap::new()),
            all_sessions: Mutex::new(HashMap::new()),
            session_list_page_size: Mutex::new(None),
            keepalive_interval: Mutex::new(Duration::from_secs(15)),
            drop_prompt_reply: AtomicBool::new(false),
            drop_prompt_announcement: AtomicBool::new(false),
            probe_overtakes_reply: AtomicBool::new(false),
            steer_status: Mutex::new(None),
            respond_status: Mutex::new(None),
            prompt_status: Mutex::new(None),
            prompt_error_reply: Mutex::new(None),
            prompt_end_error: Mutex::new(None),
            prompt_result_meta: Mutex::new(None),
            session_new_status: Mutex::new(None),
            session_new_error_reply: Mutex::new(None),
            session_new_delay: Mutex::new(None),
            export_delay: Mutex::new(None),
            export_error: Mutex::new(None),
            export_calls: AtomicUsize::new(0),
            export_requests: Mutex::new(Vec::new()),
            paged_export_version: Mutex::new(None),
            run_announcement_delay: Mutex::new(None),
            export_commit_delay: Mutex::new(None),
            session_info_error: Mutex::new(None),
            session_config_options: Mutex::new(HashMap::new()),
            session_extensions: Mutex::new(HashMap::new()),
            extension_fail_command: Mutex::new(None),
            extension_add_delay: Mutex::new(None),
            truncate_error: Mutex::new(None),
            truncate_found: Mutex::new(None),
            conversation_trash_version: Mutex::new(None),
            trash_batches: Mutex::new(HashMap::new()),
            next_trash_num: AtomicU64::new(1),
            trash_turn_errors: Mutex::new(VecDeque::new()),
            restore_trash_errors: Mutex::new(VecDeque::new()),
            set_config_option_error: Mutex::new(None),
            set_config_option_delay: Mutex::new(None),
            set_config_option_result: Mutex::new(None),
        });

        let app = Router::new()
            .route(
                "/acp",
                post(handle_post).get(handle_get).delete(handle_delete),
            )
            .with_state(inner.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake goose listener");
        let addr = listener.local_addr().expect("local addr");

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
            state: inner,
            _temp_dir: Arc::new(temp_dir),
            shutdown_tx: Some(shutdown_tx),
        }
    }

    pub fn url(&self) -> String {
        format!("http://{}/acp", self.addr)
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn secret(&self) -> &str {
        &self.state.secret
    }

    pub fn secret_file(&self) -> &Path {
        &self.state.secret_path
    }

    pub fn advertise_patched(&self, patched: bool) {
        self.state
            .advertise_patched
            .store(patched, Ordering::SeqCst);
    }

    pub fn remove_session(&self, sid: &str) {
        self.state.all_sessions.lock().unwrap().remove(sid);
    }

    pub fn insert_session(&self, sid: &str, cwd: &str) {
        self.state
            .all_sessions
            .lock()
            .unwrap()
            .insert(sid.to_string(), cwd.to_string());
    }

    pub fn set_session_list_page_size(&self, page_size: usize) {
        *self.state.session_list_page_size.lock().unwrap() = Some(page_size);
    }

    pub fn gap_on_next_resume(&self, sid: &str) {
        self.state
            .gap_on_next_resume
            .lock()
            .unwrap()
            .insert(sid.to_string());
    }

    pub fn conflict_forever(&self, conn: &str) {
        self.state
            .conflict_connections
            .lock()
            .unwrap()
            .insert(conn.to_string());
    }

    pub fn lose_next(&self, sid: &str, pred: impl Fn(&Value) -> bool + Send + Sync + 'static) {
        self.state
            .lose_next_predicates
            .lock()
            .unwrap()
            .entry(sid.to_string())
            .or_default()
            .push(Box::new(pred));
    }

    pub fn inbound(&self) -> Vec<Value> {
        self.state
            .inbound_frames
            .lock()
            .unwrap()
            .iter()
            .map(|(_, v)| v.clone())
            .collect()
    }

    pub fn inbound_with_timestamps(&self) -> Vec<(Instant, Value)> {
        self.state.inbound_frames.lock().unwrap().clone()
    }

    pub fn deletes(&self) -> Vec<String> {
        self.state.deleted_connections.lock().unwrap().clone()
    }

    /// Session ids that received `session/delete`, in order.
    pub fn deleted_sessions(&self) -> Vec<String> {
        self.state.deleted_sessions.lock().unwrap().clone()
    }

    /// Session ids that received `_goose/unstable/session/archive`, in order.
    pub fn archived_sessions(&self) -> Vec<String> {
        self.state.archived_sessions.lock().unwrap().clone()
    }

    pub fn script_prompt(&self, chunks: Vec<String>) {
        *self.state.prompt_chunks.lock().unwrap() = chunks;
    }

    pub fn script_frames(&self, frames: Vec<Value>) {
        *self.state.scripted_frames.lock().unwrap() = frames;
    }

    /// Pause scripted frame emission after emitting the frame at `after_index` (0-based)
    /// until the returned `Notify` is notified.
    pub fn set_scripted_frame_gate(&self, after_index: usize) -> Arc<Notify> {
        let notify = Arc::new(Notify::new());
        *self.state.scripted_frame_gate.lock().unwrap() = Some((after_index, notify.clone()));
        notify
    }

    pub fn set_load_frames(&self, sid: &str, frames: Vec<Value>) {
        self.state
            .load_frames
            .lock()
            .unwrap()
            .insert(sid.to_string(), frames);
    }

    pub fn set_load_frames_before(&self, sid: &str, frames: Vec<Value>) {
        self.state
            .load_frames_before
            .lock()
            .unwrap()
            .insert(sid.to_string(), frames);
    }

    pub fn script_load_frames(&self, frames: Vec<Value>) {
        *self.state.scripted_load_frames.lock().unwrap() = frames;
    }

    pub fn set_export_data(&self, sid: &str, data: Value) {
        self.state
            .export_data
            .lock()
            .unwrap()
            .insert(sid.to_string(), data);
    }

    pub fn set_export_delay(&self, delay: Option<Duration>) {
        *self.state.export_delay.lock().unwrap() = delay;
    }

    pub fn set_export_error(&self, err: Option<String>) {
        *self.state.export_error.lock().unwrap() = err;
    }

    pub fn export_calls(&self) -> usize {
        self.state.export_calls.load(Ordering::SeqCst)
    }

    pub fn set_paged_export_version(&self, v: Option<u64>) {
        *self.state.paged_export_version.lock().unwrap() = v;
    }

    pub fn export_requests(&self) -> Vec<Value> {
        self.state.export_requests.lock().unwrap().clone()
    }

    pub fn set_keepalive_interval(&self, interval: Duration) {
        *self.state.keepalive_interval.lock().unwrap() = interval;
    }

    pub fn kick_stream(&self, sid: &str) {
        let mut conns = self.state.connections.lock().unwrap();
        for conn in conns.values_mut() {
            if let Some(stream) = conn.sessions.get_mut(sid) {
                if let Some(evict) = stream.evict_tx.take() {
                    let _ = evict.send(());
                }
                stream.sender = None;
            }
            if let Some(evict) = conn.conn_stream.evict_tx.take() {
                let _ = evict.send(());
            }
            conn.conn_stream.sender = None;
        }
    }

    pub fn clear_ring(&self, sid: &str) {
        let mut conns = self.state.connections.lock().unwrap();
        for conn in conns.values_mut() {
            if let Some(stream) = conn.sessions.get_mut(sid) {
                stream.ring.clear();
            }
        }
    }

    pub fn set_drop_prompt_reply(&self, drop: bool) {
        self.state.drop_prompt_reply.store(drop, Ordering::SeqCst);
    }

    pub fn set_drop_prompt_announcement(&self, drop: bool) {
        self.state
            .drop_prompt_announcement
            .store(drop, Ordering::SeqCst);
    }

    pub fn set_probe_overtakes_reply(&self, overtakes: bool) {
        self.state
            .probe_overtakes_reply
            .store(overtakes, Ordering::SeqCst);
    }

    pub fn set_steer_status(&self, status: Option<StatusCode>) {
        *self.state.steer_status.lock().unwrap() = status;
    }

    pub fn set_respond_status(&self, status: Option<StatusCode>) {
        *self.state.respond_status.lock().unwrap() = status;
    }

    pub fn set_prompt_status(&self, status: Option<StatusCode>) {
        *self.state.prompt_status.lock().unwrap() = status;
    }

    pub fn set_prompt_error_reply(&self, err: Option<Value>) {
        *self.state.prompt_error_reply.lock().unwrap() = err;
    }

    /// Error reply to emit at the end of `session/prompt` (after chunks or custom frames),
    /// in place of `result`.
    pub fn set_prompt_end_error(&self, err: Option<Value>) {
        *self.state.prompt_end_error.lock().unwrap() = err;
    }

    /// Configures the fake goose to emit the v1.60.2+ turn_failed failure sequence
    /// (activeRunId Some, chunks, activeRunId null, then the error reply).
    pub fn set_prompt_turn_failed(&self, kind: Option<&str>, message: Option<&str>) {
        self.set_prompt_end_error(Some(turn_failed_error(kind, message)));
    }

    /// JSON-RPC error reply for goose v1.60.2+ turn failure:
    /// `{"code": -32603, "message": message, "data": {"reason": "turn_failed", "kind": kind, "message": message}}`.
    pub fn turn_failed_error(kind: Option<&str>, message: Option<&str>) -> Value {
        turn_failed_error(kind, message)
    }

    /// `_meta` for the result of every later `session/prompt` (e.g.
    /// `{"goose": {"turnError": ...}}`); `None` sends no `_meta`.
    pub fn set_prompt_result_meta(&self, meta: Option<Value>) {
        *self.state.prompt_result_meta.lock().unwrap() = meta;
    }

    pub fn set_session_new_status(&self, status: Option<StatusCode>) {
        *self.state.session_new_status.lock().unwrap() = status;
    }

    pub fn set_session_new_error_reply(&self, err: Option<Value>) {
        *self.state.session_new_error_reply.lock().unwrap() = err;
    }

    pub fn set_session_new_delay(&self, delay: Option<Duration>) {
        *self.state.session_new_delay.lock().unwrap() = delay;
    }

    pub fn set_run_announcement_delay(&self, delay: Option<Duration>) {
        *self.state.run_announcement_delay.lock().unwrap() = delay;
    }

    pub fn set_export_commit_delay(&self, delay: Option<Duration>) {
        *self.state.export_commit_delay.lock().unwrap() = delay;
    }

    pub fn set_extension_add_delay(&self, delay: Option<Duration>) {
        *self.state.extension_add_delay.lock().unwrap() = delay;
    }

    pub fn error_next_session_info(&self, code: i64, message: &str) {
        *self.state.session_info_error.lock().unwrap() = Some((code, message.to_string()));
    }

    pub fn received_prompts(&self, sid: &str) -> Vec<Value> {
        let frames = self.state.inbound_frames.lock().unwrap();
        frames
            .iter()
            .filter(|(_, f)| {
                f.get("method").and_then(Value::as_str) == Some("session/prompt")
                    && (f.pointer("/params/sessionId").and_then(Value::as_str) == Some(sid)
                        || f.get("sessionId").and_then(Value::as_str) == Some(sid))
            })
            .map(|(_, f)| f.clone())
            .collect()
    }

    pub fn emit_frame(&self, sid: &str, frame: Value) {
        let conn_id = {
            let conns = self.state.connections.lock().unwrap();
            conns
                .iter()
                .find(|(_, conn)| conn.sessions.contains_key(sid))
                .map(|(cid, _)| cid.clone())
        };
        if let Some(cid) = conn_id {
            emit_session_frame(&self.state, &cid, sid, frame);
        }
    }

    pub fn script_extension_add_failure(
        &self,
        command_needle: impl Into<String>,
        error_msg: impl Into<String>,
    ) {
        *self.state.extension_fail_command.lock().unwrap() =
            Some((command_needle.into(), error_msg.into()));
    }

    pub fn get_session_extensions(&self, sid: &str) -> Vec<Value> {
        self.state
            .session_extensions
            .lock()
            .unwrap()
            .get(sid)
            .cloned()
            .unwrap_or_default()
    }

    pub fn get_session_config_options(&self, sid: &str) -> Vec<Value> {
        self.state
            .session_config_options
            .lock()
            .unwrap()
            .get(sid)
            .cloned()
            .unwrap_or_else(default_config_options)
    }

    pub fn set_session_config_options(&self, sid: &str, options: Vec<Value>) {
        self.state
            .session_config_options
            .lock()
            .unwrap()
            .insert(sid.to_string(), options);
    }

    pub fn set_config_option_error(&self, err: Option<Value>) {
        *self.state.set_config_option_error.lock().unwrap() = err;
    }

    pub fn set_config_option_delay(&self, delay: Option<Duration>) {
        *self.state.set_config_option_delay.lock().unwrap() = delay;
    }

    pub fn set_config_option_result(&self, result: Option<Value>) {
        *self.state.set_config_option_result.lock().unwrap() = result;
    }

    pub fn script_truncate_error(&self, error: Value) {
        *self.state.truncate_error.lock().unwrap() = Some(error);
    }

    pub fn script_truncate_found(&self, found: bool) {
        *self.state.truncate_found.lock().unwrap() = Some(found);
    }

    pub fn set_conversation_trash_version(&self, version: Option<u64>) {
        *self.state.conversation_trash_version.lock().unwrap() = version;
    }

    pub fn script_trash_turn_error(&self, error: Value) {
        self.state
            .trash_turn_errors
            .lock()
            .unwrap()
            .push_back(error);
    }

    pub fn script_restore_trash_error(&self, error: Value) {
        self.state
            .restore_trash_errors
            .lock()
            .unwrap()
            .push_back(error);
    }

    pub fn trash_turn_calls(&self) -> Vec<Value> {
        let frames = self.state.inbound_frames.lock().unwrap();
        frames
            .iter()
            .filter(|(_, f)| {
                f.get("method").and_then(Value::as_str)
                    == Some("_goose/unstable/session/conversation/trash_turn")
            })
            .map(|(_, f)| f.clone())
            .collect()
    }

    pub fn restore_trash_calls(&self) -> Vec<Value> {
        let frames = self.state.inbound_frames.lock().unwrap();
        frames
            .iter()
            .filter(|(_, f)| {
                f.get("method").and_then(Value::as_str)
                    == Some("_goose/unstable/session/conversation/restore_trash")
            })
            .map(|(_, f)| f.clone())
            .collect()
    }

    pub fn truncate_calls(&self) -> Vec<Value> {
        let frames = self.state.inbound_frames.lock().unwrap();
        frames
            .iter()
            .filter(|(_, f)| {
                f.get("method").and_then(Value::as_str)
                    == Some("_goose/unstable/session/conversation/truncate_from_message")
            })
            .map(|(_, f)| f.clone())
            .collect()
    }

    pub async fn restart(&mut self) {
        self.state.connections.lock().unwrap().clear();
    }
}

impl Drop for FakeGoose {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

pub fn default_config_options() -> Vec<Value> {
    vec![
        json!({
            "id": "provider",
            "name": "Provider",
            "type": "select",
            "currentValue": "gcp_vertex_ai",
            "options": [
                { "name": "Goose (Default)", "value": "goose" },
                { "name": "GCP Vertex AI", "value": "gcp_vertex_ai" },
            ]
        }),
        json!({
            "id": "model",
            "name": "Model",
            "type": "select",
            "currentValue": "claude-opus-5-5",
            "options": [
                { "name": "Claude Opus 5.5", "value": "claude-opus-5-5" },
                { "name": "Gemini 3.8 Flash", "value": "gemini-3.8-flash" },
            ]
        }),
        json!({
            "id": "thinking_effort",
            "name": "Thinking Effort",
            "type": "select",
            "currentValue": "off",
            "options": [
                { "name": "Off", "value": "off" },
                { "name": "Low", "value": "low" },
                { "name": "Medium", "value": "medium" },
                { "name": "High", "value": "high" },
                { "name": "Max", "value": "max" },
            ]
        }),
    ]
}

fn check_auth(state: &FakeGooseInner, headers: &HeaderMap, query: &AuthQuery) -> bool {
    if let Some(key) = headers.get("x-secret-key").and_then(|v| v.to_str().ok())
        && key == state.secret
    {
        return true;
    }
    if let Some(token) = &query.token
        && token == &state.secret
    {
        return true;
    }
    false
}

fn method_requires_session(method: &str) -> bool {
    matches!(
        method,
        "session/prompt"
            | "session/cancel"
            | "session/close"
            | "session/delete"
            | "_goose/unstable/session/archive"
            | "session/fork"
            | "session/load"
            | "session/resume"
            | "session/set_config_option"
            | "session/set_mode"
            | "session/set_model"
            | "_goose/unstable/session/export"
            | "_goose/unstable/session/steer"
            | "_goose/unstable/session/extensions/list"
            | "_goose/unstable/session/extensions/add"
            | "_goose/unstable/session/extensions/remove"
            | "_goose/unstable/session/conversation/truncate_from_message"
            | "_goose/unstable/session/conversation/trash_turn"
            | "_goose/unstable/session/conversation/restore_trash"
            | "_goose/unstable/session/conversation/list_trash"
            | "_goose/unstable/session/conversation/get_trash"
    )
}

fn name_to_key(name: &str) -> String {
    let mut result = String::with_capacity(name.len());
    for c in name.chars() {
        if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
            result.push(c);
        } else {
            result.push('_');
        }
    }
    result
}

fn register_new_session(
    state: &FakeGooseInner,
    conn_id: &str,
    sid: &str,
    req_id: Option<Value>,
    patched: bool,
) {
    let mut conns = state.connections.lock().unwrap();
    if let Some(conn) = conns.get_mut(conn_id) {
        conn.sessions.insert(sid.to_string(), StreamState::new());
        if let Some(id) = req_id {
            let config_options = state
                .session_config_options
                .lock()
                .unwrap()
                .entry(sid.to_string())
                .or_insert_with(default_config_options)
                .clone();
            let resp = json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "sessionId": sid,
                    "configOptions": config_options,
                }
            });
            conn.conn_stream.push_frame(resp, patched, false);
        }
    }
}

async fn handle_post(
    State(state): State<Arc<FakeGooseInner>>,
    Query(query): Query<AuthQuery>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if !check_auth(&state, &headers, &query) {
        return StatusCode::UNAUTHORIZED.into_response();
    }

    let frame: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };

    let method = frame.get("method").and_then(|m| m.as_str());
    let req_id = frame.get("id").cloned();

    if method == Some("initialize") {
        state
            .inbound_frames
            .lock()
            .unwrap()
            .push((Instant::now(), frame.clone()));
        let conn_id = format!(
            "conn-{}",
            state.next_conn_num.fetch_add(1, Ordering::SeqCst)
        );
        {
            let mut conns = state.connections.lock().unwrap();
            conns.insert(conn_id.clone(), ConnectionState::new());
        }

        let mut agent_caps = json!({
            "loadSession": true
        });
        let mut goose_meta = serde_json::Map::new();
        if let Some(v) = *state.conversation_trash_version.lock().unwrap() {
            goose_meta.insert("conversationTrash".to_string(), json!(v));
        }
        let paged_export_version = *state.paged_export_version.lock().unwrap();
        if let Some(v) = paged_export_version {
            goose_meta.insert("pagedExport".to_string(), json!(v));
        }
        if !goose_meta.is_empty() {
            agent_caps["_meta"] = json!({
                "goose": Value::Object(goose_meta)
            });
        }

        let mut result = json!({
            "protocolVersion": 1,
            "agentCapabilities": agent_caps,
            "serverInfo": {
                "name": "fake-goose",
                "version": "1.54.0"
            }
        });
        if let Some(v) = paged_export_version {
            result["_meta"] = json!({
                "goose": {
                    "pagedExport": v
                }
            });
        }

        let resp_json = json!({
            "jsonrpc": "2.0",
            "id": req_id.unwrap_or(json!(1)),
            "result": result
        });

        return Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/json")
            .header("acp-connection-id", conn_id)
            .body(Body::from(resp_json.to_string()))
            .unwrap();
    }

    let conn_id = match headers
        .get("acp-connection-id")
        .and_then(|v| v.to_str().ok())
    {
        Some(cid) => cid.to_string(),
        None => {
            return (StatusCode::BAD_REQUEST, "Acp-Connection-Id header required").into_response();
        }
    };

    {
        let conns = state.connections.lock().unwrap();
        if !conns.contains_key(&conn_id) {
            return StatusCode::NOT_FOUND.into_response();
        }
    }

    let session_header = headers
        .get("acp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    let session_param = frame
        .pointer("/params/sessionId")
        .and_then(|v| v.as_str())
        .map(String::from);
    let target_session = session_header.or(session_param);

    // Snapshot prompt-drop flags BEFORE recording the inbound frame so tests that
    // poll `received_prompts` and then toggle these flags cannot race this request.
    let drop_announcement_at_start = state.drop_prompt_announcement.load(Ordering::SeqCst);
    let drop_reply_at_start = state.drop_prompt_reply.load(Ordering::SeqCst);

    let mut recorded_frame = frame.clone();
    if let Some(ref sid) = target_session
        && recorded_frame.get("sessionId").is_none()
        && recorded_frame.pointer("/params/sessionId").is_none()
    {
        recorded_frame["sessionId"] = json!(sid);
    }
    state
        .inbound_frames
        .lock()
        .unwrap()
        .push((Instant::now(), recorded_frame));

    if method.is_some_and(method_requires_session) && target_session.is_none() {
        return (StatusCode::BAD_REQUEST, "Acp-Session-Id header required").into_response();
    }

    if let Some(ref sid) = target_session {
        let mut conns = state.connections.lock().unwrap();
        if let Some(conn) = conns.get_mut(&conn_id) {
            conn.sessions
                .entry(sid.clone())
                .or_insert_with(StreamState::new);
        }
        if method != Some("_goose/unstable/session/info") {
            state
                .all_sessions
                .lock()
                .unwrap()
                .entry(sid.clone())
                .or_insert_with(|| "/tmp".to_string());
        }
    }

    let patched = state.advertise_patched.load(Ordering::SeqCst);

    match method {
        Some("session/new") => {
            if let Some(status) = *state.session_new_status.lock().unwrap() {
                return status.into_response();
            }
            if let Some(err_val) = state.session_new_error_reply.lock().unwrap().clone() {
                let mut conns = state.connections.lock().unwrap();
                if let Some(conn) = conns.get_mut(&conn_id)
                    && let Some(id) = req_id
                {
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": err_val
                    });
                    conn.conn_stream.push_frame(resp, patched, false);
                }
                return StatusCode::ACCEPTED.into_response();
            }

            let sid = format!(
                "ses_{}",
                state.next_session_num.fetch_add(1, Ordering::SeqCst)
            );
            let cwd = frame
                .pointer("/params/cwd")
                .and_then(|v| v.as_str())
                .unwrap_or("/tmp")
                .to_string();

            state.all_sessions.lock().unwrap().insert(sid.clone(), cwd);

            let delay_opt = *state.session_new_delay.lock().unwrap();
            let Some(delay) = delay_opt else {
                // No delay configured: register the session and answer before
                // returning 202, as before the delay knob existed (callers
                // rely on the session being registered once the POST returns).
                register_new_session(&state, &conn_id, &sid, req_id, patched);
                return StatusCode::ACCEPTED.into_response();
            };
            let state_clone = state.clone();
            let conn_id_clone = conn_id.clone();
            let sid_clone = sid.clone();
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                register_new_session(&state_clone, &conn_id_clone, &sid_clone, req_id, patched);
            });

            StatusCode::ACCEPTED.into_response()
        }
        Some("session/list") => {
            let page_size = *state.session_list_page_size.lock().unwrap();
            let (sessions_list, next_cursor) = match page_size {
                Some(limit) => {
                    let mut sessions: Vec<(String, String)> = state
                        .all_sessions
                        .lock()
                        .unwrap()
                        .clone()
                        .into_iter()
                        .collect();
                    sessions.sort_by(|a, b| a.0.cmp(&b.0));

                    let req_cursor = frame.pointer("/params/cursor").and_then(|v| v.as_str());
                    let start_idx = req_cursor
                        .and_then(|c| {
                            c.strip_prefix("cur_")
                                .and_then(|idx| idx.parse::<usize>().ok())
                        })
                        .unwrap_or(0);
                    let end_idx = (start_idx + limit).min(sessions.len());
                    let slice = if start_idx < sessions.len() {
                        &sessions[start_idx..end_idx]
                    } else {
                        &[]
                    };
                    let list: Vec<Value> = slice
                        .iter()
                        .map(|(s, cwd)| {
                            json!({
                                "sessionId": s,
                                "cwd": cwd,
                                "title": Value::Null,
                                "updatedAt": Value::Null
                            })
                        })
                        .collect();
                    let next = if end_idx < sessions.len() {
                        Some(format!("cur_{end_idx}"))
                    } else {
                        None
                    };
                    (list, next)
                }
                None => {
                    let sessions_guard = state.all_sessions.lock().unwrap();
                    let list: Vec<Value> = sessions_guard
                        .iter()
                        .map(|(s, cwd)| {
                            json!({
                                "sessionId": s,
                                "cwd": cwd,
                                "title": Value::Null,
                                "updatedAt": Value::Null
                            })
                        })
                        .collect();
                    (list, None)
                }
            };

            let mut conns = state.connections.lock().unwrap();
            if let Some(conn) = conns.get_mut(&conn_id)
                && let Some(id) = req_id
            {
                let mut result = json!({
                    "sessions": sessions_list
                });
                if let Some(nc) = next_cursor {
                    result["nextCursor"] = json!(nc);
                }
                let resp = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": result
                });
                conn.conn_stream.push_frame(resp, patched, false);
            }
            StatusCode::ACCEPTED.into_response()
        }
        Some("session/load") => {
            let mut conns = state.connections.lock().unwrap();
            if let Some(conn) = conns.get_mut(&conn_id)
                && let Some(id) = req_id
            {
                let config_options = target_session
                    .as_ref()
                    .map(|sid| {
                        state
                            .session_config_options
                            .lock()
                            .unwrap()
                            .entry(sid.clone())
                            .or_insert_with(default_config_options)
                            .clone()
                    })
                    .unwrap_or_else(default_config_options);
                let resp = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "configOptions": config_options,
                    }
                });
                if let Some(sid) = &target_session {
                    let stream = conn
                        .sessions
                        .entry(sid.clone())
                        .or_insert_with(StreamState::new);
                    if let Some(before_frames) = state.load_frames_before.lock().unwrap().get(sid) {
                        for f in before_frames {
                            stream.push_frame(f.clone(), patched, false);
                        }
                    }
                    stream.push_frame(resp, patched, false);
                    if let Some(after_frames) = state.load_frames.lock().unwrap().get(sid) {
                        for f in after_frames {
                            stream.push_frame(f.clone(), patched, false);
                        }
                    }
                    let scripted = state.scripted_load_frames.lock().unwrap().clone();
                    for f in scripted {
                        stream.push_frame(f, patched, false);
                    }
                } else {
                    conn.conn_stream.push_frame(resp, patched, false);
                }
            }
            StatusCode::ACCEPTED.into_response()
        }
        Some("_goose/unstable/session/info") => {
            let injected_error = state.session_info_error.lock().unwrap().take();
            let target_sid = target_session.clone().or_else(|| {
                frame
                    .pointer("/params/sessionId")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            });

            let sid = target_sid.unwrap_or_default();
            let cwd_opt = state.all_sessions.lock().unwrap().get(&sid).cloned();

            let mut conns = state.connections.lock().unwrap();
            if let Some(conn) = conns.get_mut(&conn_id)
                && let Some(id) = req_id
            {
                let resp = if let Some((code, msg)) = injected_error {
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": {
                            "code": code,
                            "message": msg,
                            "data": msg
                        }
                    })
                } else {
                    match cwd_opt {
                        Some(cwd) => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "session": {
                                    "sessionId": sid,
                                    "cwd": cwd,
                                    "title": Value::Null,
                                    "updatedAt": Value::Null
                                }
                            }
                        }),
                        None => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {
                                "code": -32002,
                                "message": format!("Session not found: {sid}"),
                                "data": format!("Session not found: {sid}")
                            }
                        }),
                    }
                };
                if let Some(target) = &target_session {
                    let stream = conn
                        .sessions
                        .entry(target.clone())
                        .or_insert_with(StreamState::new);
                    stream.push_frame(resp, patched, false);
                } else {
                    conn.conn_stream.push_frame(resp, patched, false);
                }
            }
            StatusCode::ACCEPTED.into_response()
        }
        Some("_goose/unstable/session/export") => {
            state.export_calls.fetch_add(1, Ordering::SeqCst);
            let params = frame.get("params").cloned().unwrap_or(Value::Null);
            state.export_requests.lock().unwrap().push(params.clone());

            let delay_opt = *state.export_delay.lock().unwrap();
            if let Some(d) = delay_opt {
                tokio::time::sleep(d).await;
            }

            let err_opt = state.export_error.lock().unwrap().clone();
            let paged_version = *state.paged_export_version.lock().unwrap();
            let export_val = target_session
                .as_ref()
                .and_then(|sid| state.export_data.lock().unwrap().get(sid).cloned())
                .unwrap_or_else(|| json!({"conversation": []}));

            let mut conns = state.connections.lock().unwrap();
            if let Some(conn) = conns.get_mut(&conn_id)
                && let Some(id) = req_id
            {
                let resp = if let Some(msg) = err_opt {
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": {
                            "code": -32603,
                            "message": msg
                        }
                    })
                } else if paged_version.is_some_and(|v| v >= 1)
                    && let Some(limit_u64) = params.get("limit").and_then(Value::as_u64)
                    && limit_u64 >= 1
                {
                    let conv = export_val
                        .get("conversation")
                        .and_then(Value::as_array)
                        .map(Vec::as_slice)
                        .unwrap_or(&[]);
                    let total = conv.len();
                    let before_opt = params.get("before");
                    let parsed_before: Result<Option<usize>, ()> = match before_opt {
                        None | Some(Value::Null) => Ok(None),
                        Some(Value::String(b)) => match b.parse::<usize>() {
                            Ok(idx) if idx <= total => Ok(Some(idx)),
                            _ => Err(()),
                        },
                        Some(_) => Err(()),
                    };
                    match parsed_before {
                        Err(()) => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {
                                "code": -32602,
                                "message": "invalid before cursor"
                            }
                        }),
                        Ok(before_idx) => {
                            let end = before_idx.unwrap_or(total);
                            let limit = usize::try_from(limit_u64).unwrap_or(usize::MAX);
                            let start = end.saturating_sub(limit);
                            let mut page_val = export_val.clone();
                            page_val["conversation"] = Value::Array(conv[start..end].to_vec());
                            let has_more = start > 0;
                            let next_before = has_more.then(|| start.to_string());
                            let mut result = json!({
                                "data": page_val.to_string(),
                                "hasMore": has_more,
                                "totalMessages": total,
                            });
                            if let Some(nb) = next_before {
                                result["nextBefore"] = Value::String(nb);
                            }
                            if before_idx.is_none() {
                                result["clientPromptCount"] =
                                    json!(honk_wire::export::client_prompts(&export_val).len());
                            }
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": result
                            })
                        }
                    }
                } else {
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "data": export_val.to_string()
                        }
                    })
                };
                if let Some(sid) = &target_session {
                    let stream = conn
                        .sessions
                        .entry(sid.clone())
                        .or_insert_with(StreamState::new);
                    stream.push_frame(resp, patched, false);
                } else {
                    conn.conn_stream.push_frame(resp, patched, false);
                }
            }
            StatusCode::ACCEPTED.into_response()
        }
        Some("_goose/unstable/session/steer") => {
            if let Some(status) = *state.steer_status.lock().unwrap() {
                return status.into_response();
            }
            let Some(sid) = target_session
                .as_deref()
                .or_else(|| frame.pointer("/params/sessionId").and_then(Value::as_str))
            else {
                return (StatusCode::BAD_REQUEST, "sessionId required").into_response();
            };
            let expected_run_id = frame
                .pointer("/params/expectedRunId")
                .and_then(Value::as_str)
                .unwrap_or("");
            let active_run = state.active_runs.lock().unwrap().get(sid).cloned();

            let force_idle = state.probe_overtakes_reply.load(Ordering::SeqCst);
            let resp = match active_run {
                _ if force_idle => json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {
                        "code": -32602,
                        "message": "Invalid params",
                        "data": "no active run to steer"
                    }
                }),
                None => json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {
                        "code": -32602,
                        "message": "Invalid params",
                        "data": "no active run to steer"
                    }
                }),
                Some(actual_run_id) if actual_run_id != expected_run_id => json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {
                        "code": -32602,
                        "message": "Invalid params",
                        "data": {
                            "message": format!(
                                "expected active run id `{expected_run_id}` but found `{actual_run_id}`"
                            ),
                            "expectedRunId": expected_run_id,
                            "actualRunId": actual_run_id
                        }
                    }
                }),
                Some(actual_run_id) => {
                    let msg_id = format!(
                        "steer_{}",
                        state.next_session_num.fetch_add(1, Ordering::SeqCst)
                    );
                    json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "runId": actual_run_id,
                            "messageId": msg_id
                        }
                    })
                }
            };

            let mut conns = state.connections.lock().unwrap();
            if let Some(conn) = conns.get_mut(&conn_id) {
                let stream = conn
                    .sessions
                    .entry(sid.to_string())
                    .or_insert_with(StreamState::new);
                stream.push_frame(resp, patched, false);
            }
            StatusCode::ACCEPTED.into_response()
        }
        Some("_goose/unstable/session/extensions/list") => {
            let sid = target_session
                .as_deref()
                .or_else(|| frame.pointer("/params/sessionId").and_then(Value::as_str))
                .unwrap_or_default()
                .to_string();
            let exts = state
                .session_extensions
                .lock()
                .unwrap()
                .get(&sid)
                .cloned()
                .unwrap_or_default();

            let mut conns = state.connections.lock().unwrap();
            if let Some(conn) = conns.get_mut(&conn_id)
                && let Some(id) = req_id
            {
                let resp = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "extensions": exts
                    }
                });
                let stream = conn
                    .sessions
                    .entry(sid.clone())
                    .or_insert_with(StreamState::new);
                stream.push_frame(resp, patched, false);
            }
            StatusCode::ACCEPTED.into_response()
        }
        Some("_goose/unstable/session/extensions/add") => {
            let add_delay = *state.extension_add_delay.lock().unwrap();
            if let Some(delay) = add_delay {
                tokio::time::sleep(delay).await;
            }
            let sid = target_session
                .as_deref()
                .or_else(|| frame.pointer("/params/sessionId").and_then(Value::as_str))
                .unwrap_or_default()
                .to_string();
            let ext = frame
                .pointer("/params/extension")
                .cloned()
                .unwrap_or(Value::Null);
            let srv_name = ext
                .pointer("/server/name")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            let key = name_to_key(srv_name);

            let fail_check = state.extension_fail_command.lock().unwrap().clone();
            let should_fail = if let Some((cmd_needle, err_msg)) = fail_check {
                let cmd_str = ext
                    .pointer("/server/command")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let cmd_arr = ext.pointer("/server/command").and_then(Value::as_array);
                let matches_cmd = cmd_str.contains(&cmd_needle)
                    || cmd_arr.is_some_and(|arr| {
                        arr.iter()
                            .any(|v| v.as_str().is_some_and(|s| s.contains(&cmd_needle)))
                    });
                if matches_cmd { Some(err_msg) } else { None }
            } else {
                None
            };

            let mut conns = state.connections.lock().unwrap();
            if let Some(conn) = conns.get_mut(&conn_id)
                && let Some(id) = req_id
            {
                let resp = if let Some(err_msg) = should_fail {
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": {
                            "code": -32603,
                            "message": err_msg,
                            "data": err_msg
                        }
                    })
                } else {
                    let mut all_exts = state.session_extensions.lock().unwrap();
                    let session_exts = all_exts.entry(sid.clone()).or_default();
                    session_exts
                        .retain(|e| e.get("extensionKey").and_then(Value::as_str) != Some(&key));
                    session_exts.push(json!({
                        "extensionKey": key,
                        "extension": ext
                    }));

                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "extensionKey": key
                        }
                    })
                };

                let stream = conn
                    .sessions
                    .entry(sid.clone())
                    .or_insert_with(StreamState::new);
                stream.push_frame(resp, patched, false);
            }
            StatusCode::ACCEPTED.into_response()
        }
        Some("_goose/unstable/session/extensions/remove") => {
            let sid = target_session
                .as_deref()
                .or_else(|| frame.pointer("/params/sessionId").and_then(Value::as_str))
                .unwrap_or_default()
                .to_string();
            let key = frame
                .pointer("/params/extensionKey")
                .and_then(Value::as_str)
                .unwrap_or("");

            let mut all_exts = state.session_extensions.lock().unwrap();
            let session_exts = all_exts.entry(sid.clone()).or_default();
            let pos = session_exts
                .iter()
                .position(|e| e.get("extensionKey").and_then(Value::as_str) == Some(key));

            let mut conns = state.connections.lock().unwrap();
            if let Some(conn) = conns.get_mut(&conn_id)
                && let Some(id) = req_id
            {
                let resp = match pos {
                    Some(idx) => {
                        session_exts.remove(idx);
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {}
                        })
                    }
                    None => {
                        let msg = format!("Extension '{key}' not found");
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {
                                "code": -32603,
                                "message": msg,
                                "data": msg
                            }
                        })
                    }
                };

                let stream = conn
                    .sessions
                    .entry(sid.clone())
                    .or_insert_with(StreamState::new);
                stream.push_frame(resp, patched, false);
            }
            StatusCode::ACCEPTED.into_response()
        }
        Some("_goose/unstable/session/conversation/truncate_from_message") => {
            let error_opt = state.truncate_error.lock().unwrap().take();
            let found = state.truncate_found.lock().unwrap().take().unwrap_or(true);
            let mut conns = state.connections.lock().unwrap();
            if let Some(conn) = conns.get_mut(&conn_id)
                && let Some(id) = req_id
            {
                let resp = if let Some(err) = error_opt {
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": err
                    })
                } else {
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "found": found
                        }
                    })
                };
                if let Some(sid) = &target_session {
                    let stream = conn
                        .sessions
                        .entry(sid.clone())
                        .or_insert_with(StreamState::new);
                    stream.push_frame(resp, patched, false);
                } else {
                    conn.conn_stream.push_frame(resp, patched, false);
                }
            }
            StatusCode::ACCEPTED.into_response()
        }
        Some("_goose/unstable/session/conversation/trash_turn") => {
            let sid = target_session
                .as_deref()
                .or_else(|| frame.pointer("/params/sessionId").and_then(Value::as_str))
                .unwrap_or("")
                .to_string();
            let msg_id = frame
                .pointer("/params/messageId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let dry_run = frame
                .pointer("/params/dryRun")
                .and_then(Value::as_bool)
                .unwrap_or(false);

            let scripted_err = state.trash_turn_errors.lock().unwrap().pop_front();
            let resp_body = if let Some(err) = scripted_err {
                Err(err)
            } else if sid.is_empty() || msg_id.is_empty() {
                Err(json!({
                    "code": -32602,
                    "message": "sessionId and messageId are required",
                    "data": { "kind": "invalid_params", "message": "sessionId and messageId are required" }
                }))
            } else {
                fake_trash_turn(&state, &sid, &msg_id, dry_run)
            };

            let mut conns = state.connections.lock().unwrap();
            if let Some(conn) = conns.get_mut(&conn_id)
                && let Some(id) = req_id
            {
                let resp = match resp_body {
                    Ok(res) => json!({ "jsonrpc": "2.0", "id": id, "result": res }),
                    Err(err) => json!({ "jsonrpc": "2.0", "id": id, "error": err }),
                };
                if let Some(sid) = &target_session {
                    let stream = conn
                        .sessions
                        .entry(sid.clone())
                        .or_insert_with(StreamState::new);
                    stream.push_frame(resp, patched, false);
                } else {
                    conn.conn_stream.push_frame(resp, patched, false);
                }
            }
            StatusCode::ACCEPTED.into_response()
        }
        Some("_goose/unstable/session/conversation/restore_trash") => {
            let sid = target_session
                .as_deref()
                .or_else(|| frame.pointer("/params/sessionId").and_then(Value::as_str))
                .unwrap_or("")
                .to_string();
            let batch_id = frame
                .pointer("/params/batchId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();

            let scripted_err = state.restore_trash_errors.lock().unwrap().pop_front();
            let resp_body = if let Some(err) = scripted_err {
                Err(err)
            } else if sid.is_empty() || batch_id.is_empty() {
                Err(json!({
                    "code": -32602,
                    "message": "sessionId and batchId are required",
                    "data": { "kind": "invalid_params", "message": "sessionId and batchId are required" }
                }))
            } else {
                fake_restore_trash(&state, &sid, &batch_id)
            };

            let mut conns = state.connections.lock().unwrap();
            if let Some(conn) = conns.get_mut(&conn_id)
                && let Some(id) = req_id
            {
                let resp = match resp_body {
                    Ok(res) => json!({ "jsonrpc": "2.0", "id": id, "result": res }),
                    Err(err) => json!({ "jsonrpc": "2.0", "id": id, "error": err }),
                };
                if let Some(sid) = &target_session {
                    let stream = conn
                        .sessions
                        .entry(sid.clone())
                        .or_insert_with(StreamState::new);
                    stream.push_frame(resp, patched, false);
                } else {
                    conn.conn_stream.push_frame(resp, patched, false);
                }
            }
            StatusCode::ACCEPTED.into_response()
        }
        Some("_goose/unstable/session/conversation/list_trash") => {
            let sid = target_session
                .as_deref()
                .or_else(|| frame.pointer("/params/sessionId").and_then(Value::as_str))
                .unwrap_or("")
                .to_string();
            let include_restored = frame
                .pointer("/params/includeRestored")
                .and_then(Value::as_bool)
                .unwrap_or(false);

            let batches_json: Vec<Value> = {
                let map = state.trash_batches.lock().unwrap();
                let mut list: Vec<(usize, &FakeTrashBatch)> = map
                    .get(&sid)
                    .map(|v| {
                        v.iter()
                            .enumerate()
                            .filter(|(_, b)| include_restored || b.restored_at_ms.is_none())
                            .collect()
                    })
                    .unwrap_or_default();
                list.sort_by_key(|(idx, b)| {
                    (std::cmp::Reverse(b.deleted_at_ms), std::cmp::Reverse(*idx))
                });
                list.into_iter()
                    .map(|(_, b)| fake_batch_to_json(b))
                    .collect()
            };

            let mut conns = state.connections.lock().unwrap();
            if let Some(conn) = conns.get_mut(&conn_id)
                && let Some(id) = req_id
            {
                let resp = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": { "batches": batches_json }
                });
                if let Some(sid) = &target_session {
                    let stream = conn
                        .sessions
                        .entry(sid.clone())
                        .or_insert_with(StreamState::new);
                    stream.push_frame(resp, patched, false);
                } else {
                    conn.conn_stream.push_frame(resp, patched, false);
                }
            }
            StatusCode::ACCEPTED.into_response()
        }
        Some("_goose/unstable/session/conversation/get_trash") => {
            let sid = target_session
                .as_deref()
                .or_else(|| frame.pointer("/params/sessionId").and_then(Value::as_str))
                .unwrap_or("")
                .to_string();
            let batch_id = frame
                .pointer("/params/batchId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();

            let resp_body = {
                let map = state.trash_batches.lock().unwrap();
                match map
                    .get(&sid)
                    .and_then(|v| v.iter().find(|b| b.batch_id == batch_id))
                {
                    Some(b) => Ok(json!({
                        "batch": fake_batch_to_json(b),
                        "messages": b.messages.iter().map(|(_, m)| m.clone()).collect::<Vec<_>>()
                    })),
                    None => Err(json!({
                        "code": -32002,
                        "message": "trash batch not found",
                        "data": { "kind": "not_found", "message": "trash batch not found" }
                    })),
                }
            };

            let mut conns = state.connections.lock().unwrap();
            if let Some(conn) = conns.get_mut(&conn_id)
                && let Some(id) = req_id
            {
                let resp = match resp_body {
                    Ok(res) => json!({ "jsonrpc": "2.0", "id": id, "result": res }),
                    Err(err) => json!({ "jsonrpc": "2.0", "id": id, "error": err }),
                };
                if let Some(sid) = &target_session {
                    let stream = conn
                        .sessions
                        .entry(sid.clone())
                        .or_insert_with(StreamState::new);
                    stream.push_frame(resp, patched, false);
                } else {
                    conn.conn_stream.push_frame(resp, patched, false);
                }
            }
            StatusCode::ACCEPTED.into_response()
        }
        Some("session/prompt") => {
            if let Some(status) = *state.prompt_status.lock().unwrap() {
                return status.into_response();
            }

            let Some(sid) = target_session else {
                return (StatusCode::BAD_REQUEST, "Acp-Session-Id header required").into_response();
            };

            if let Some(err_val) = state.prompt_error_reply.lock().unwrap().clone() {
                let state_clone = state.clone();
                let conn_id_clone = conn_id.clone();
                let sid_clone = sid.clone();
                let req_id_clone = req_id.clone();
                tokio::spawn(async move {
                    if let Some(id) = req_id_clone {
                        emit_session_frame(
                            &state_clone,
                            &conn_id_clone,
                            &sid_clone,
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": err_val
                            }),
                        );
                    }
                });
                return StatusCode::ACCEPTED.into_response();
            }

            if drop_announcement_at_start {
                return StatusCode::ACCEPTED.into_response();
            }

            let cancel_flag = Arc::new(AtomicBool::new(false));
            state
                .active_prompt_cancels
                .lock()
                .unwrap()
                .insert(sid.clone(), cancel_flag.clone());

            let user_text = frame
                .pointer("/params/prompt")
                .and_then(Value::as_array)
                .and_then(|arr| {
                    arr.iter().find_map(|b| {
                        if b.get("type").and_then(Value::as_str) == Some("text") {
                            b.get("text").and_then(Value::as_str)
                        } else {
                            None
                        }
                    })
                })
                .map(String::from);

            let commit_delay = *state.export_commit_delay.lock().unwrap();
            if let Some(delay) = commit_delay {
                let state_c = state.clone();
                let sid_c = sid.clone();
                let text_c = user_text.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    if let Some(text) = text_c {
                        let mut data = state_c.export_data.lock().unwrap();
                        let entry = data
                            .entry(sid_c)
                            .or_insert_with(|| json!({ "conversation": [] }));
                        if let Some(conv) =
                            entry.get_mut("conversation").and_then(Value::as_array_mut)
                        {
                            conv.push(json!({
                                "role": "user",
                                "content": [{
                                    "type": "text",
                                    "text": text
                                }]
                            }));
                        }
                    }
                });
            }

            let state_clone = state.clone();
            let conn_id_clone = conn_id.clone();
            let sid_clone = sid.clone();
            let req_id_clone = req_id.clone();

            tokio::spawn(async move {
                let run_delay = *state_clone.run_announcement_delay.lock().unwrap();
                if let Some(delay) = run_delay {
                    tokio::time::sleep(delay).await;
                }

                let custom_frames = state_clone.scripted_frames.lock().unwrap().clone();
                let frame_gate = state_clone.scripted_frame_gate.lock().unwrap().take();
                let run_id = "run_fake_001".to_string();

                if !custom_frames.is_empty() {
                    state_clone
                        .active_runs
                        .lock()
                        .unwrap()
                        .insert(sid_clone.clone(), run_id.clone());
                    for (idx, f) in custom_frames.into_iter().enumerate() {
                        if cancel_flag.load(Ordering::SeqCst) {
                            break;
                        }
                        emit_session_frame(&state_clone, &conn_id_clone, &sid_clone, f);
                        if let Some((gate_idx, ref notify)) = frame_gate
                            && idx == gate_idx
                        {
                            notify.notified().await;
                        } else {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                    state_clone.active_runs.lock().unwrap().remove(&sid_clone);
                    if state_clone.probe_overtakes_reply.load(Ordering::SeqCst) {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                    if drop_reply_at_start || state_clone.drop_prompt_reply.load(Ordering::SeqCst) {
                        return;
                    }
                    if let Some(id) = req_id_clone {
                        let stop_reason = if cancel_flag.load(Ordering::SeqCst) {
                            "cancelled"
                        } else {
                            "end_turn"
                        };
                        let resp = if let Some(err) =
                            state_clone.prompt_end_error.lock().unwrap().clone()
                        {
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": err
                            })
                        } else {
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": prompt_result(&state_clone, stop_reason)
                            })
                        };
                        emit_session_frame(&state_clone, &conn_id_clone, &sid_clone, resp);
                    }
                    return;
                }

                let chunks = state_clone.prompt_chunks.lock().unwrap().clone();
                let message_id = format!("msg_fake_{run_id}");

                // 1. Run start
                state_clone
                    .active_runs
                    .lock()
                    .unwrap()
                    .insert(sid_clone.clone(), run_id.clone());
                emit_session_frame(
                    &state_clone,
                    &conn_id_clone,
                    &sid_clone,
                    json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": &sid_clone,
                            "update": {
                                "sessionUpdate": "session_info_update",
                                "_meta": {
                                    "goose": {
                                        "activeRunId": run_id
                                    }
                                }
                            }
                        }
                    }),
                );

                tokio::time::sleep(Duration::from_millis(10)).await;

                // 2. Chunks carrying messageId and _meta.goose.messageId
                for chunk in chunks {
                    if cancel_flag.load(Ordering::SeqCst) {
                        break;
                    }
                    emit_session_frame(
                        &state_clone,
                        &conn_id_clone,
                        &sid_clone,
                        json!({
                            "jsonrpc": "2.0",
                            "method": "session/update",
                            "params": {
                                "sessionId": &sid_clone,
                                "update": {
                                    "sessionUpdate": "agent_message_chunk",
                                    "messageId": &message_id,
                                    "content": {
                                        "type": "text",
                                        "text": chunk
                                    },
                                    "_meta": {
                                        "goose": {
                                            "messageId": &message_id
                                        }
                                    }
                                }
                            }
                        }),
                    );
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }

                // 3. Run end
                state_clone.active_runs.lock().unwrap().remove(&sid_clone);
                emit_session_frame(
                    &state_clone,
                    &conn_id_clone,
                    &sid_clone,
                    json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": &sid_clone,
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
                );

                // 4. Prompt reply
                if state_clone.probe_overtakes_reply.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                if drop_reply_at_start || state_clone.drop_prompt_reply.load(Ordering::SeqCst) {
                    return;
                }
                if let Some(id) = req_id_clone {
                    let stop_reason = if cancel_flag.load(Ordering::SeqCst) {
                        "cancelled"
                    } else {
                        "end_turn"
                    };
                    let resp =
                        if let Some(err) = state_clone.prompt_end_error.lock().unwrap().clone() {
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": err
                            })
                        } else {
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": prompt_result(&state_clone, stop_reason)
                            })
                        };
                    emit_session_frame(&state_clone, &conn_id_clone, &sid_clone, resp);
                }

                state_clone
                    .active_prompt_cancels
                    .lock()
                    .unwrap()
                    .remove(&sid_clone);
            });

            StatusCode::ACCEPTED.into_response()
        }
        Some("session/cancel") => {
            if let Some(sid) = target_session
                && let Some(cancel) = state.active_prompt_cancels.lock().unwrap().get(&sid)
            {
                cancel.store(true, Ordering::SeqCst);
            }
            StatusCode::ACCEPTED.into_response()
        }
        Some("session/set_config_option") => {
            let sid = target_session
                .as_deref()
                .or_else(|| frame.pointer("/params/sessionId").and_then(Value::as_str))
                .unwrap_or_default()
                .to_string();

            if let Some(err) = state.set_config_option_error.lock().unwrap().clone() {
                let mut conns = state.connections.lock().unwrap();
                if let Some(conn) = conns.get_mut(&conn_id)
                    && let Some(id) = req_id
                {
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": err,
                    });
                    let stream = conn
                        .sessions
                        .entry(sid.clone())
                        .or_insert_with(StreamState::new);
                    stream.push_frame(resp, patched, false);
                }
                return StatusCode::ACCEPTED.into_response();
            }

            let config_id = frame
                .pointer("/params/configId")
                .and_then(Value::as_str)
                .map(String::from);
            let value = frame
                .pointer("/params/value")
                .and_then(Value::as_str)
                .map(String::from);

            let delay_opt = *state.set_config_option_delay.lock().unwrap();
            let state_clone = state.clone();
            let conn_id_clone = conn_id.clone();
            let sid_clone = sid.clone();
            let respond = move || {
                let updated_options = {
                    let mut all_opts = state_clone.session_config_options.lock().unwrap();
                    let opts = all_opts
                        .entry(sid_clone.clone())
                        .or_insert_with(default_config_options);
                    if let (Some(cid), Some(val)) = (&config_id, &value) {
                        for opt in opts.iter_mut() {
                            if opt.get("id").and_then(Value::as_str) == Some(cid)
                                && let Some(obj) = opt.as_object_mut()
                            {
                                obj.insert(
                                    "currentValue".to_string(),
                                    Value::String(val.to_string()),
                                );
                            }
                        }
                    }
                    opts.clone()
                };

                // Respond with { configOptions } or custom result
                let custom_result = state_clone.set_config_option_result.lock().unwrap().clone();
                let result_val = custom_result.unwrap_or_else(|| {
                    json!({
                        "configOptions": updated_options,
                    })
                });

                let notification_options = result_val
                    .get("configOptions")
                    .cloned()
                    .unwrap_or_else(|| json!(updated_options));

                // Emit session/update notification first
                let update_frame = json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": sid_clone,
                        "update": {
                            "sessionUpdate": "config_option_update",
                            "configOptions": notification_options,
                        }
                    }
                });
                emit_session_frame(&state_clone, &conn_id_clone, &sid_clone, update_frame);

                let mut conns = state_clone.connections.lock().unwrap();
                if let Some(conn) = conns.get_mut(&conn_id_clone)
                    && let Some(id) = req_id
                {
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": result_val,
                    });
                    let stream = conn
                        .sessions
                        .entry(sid_clone.clone())
                        .or_insert_with(StreamState::new);
                    stream.push_frame(resp, patched, false);
                }
            };

            if let Some(delay) = delay_opt {
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    respond();
                });
            } else {
                respond();
            }

            StatusCode::ACCEPTED.into_response()
        }
        Some(
            "session/delete"
            | "_goose/unstable/session/archive"
            | "_goose/unstable/session/system-prompt/set",
        ) => {
            let sid = target_session
                .as_deref()
                .or_else(|| frame.pointer("/params/sessionId").and_then(Value::as_str))
                .unwrap_or_default()
                .to_string();
            if frame.get("method").and_then(Value::as_str) == Some("session/delete") {
                state.deleted_sessions.lock().unwrap().push(sid.clone());
            }
            if frame.get("method").and_then(Value::as_str)
                == Some("_goose/unstable/session/archive")
            {
                state.archived_sessions.lock().unwrap().push(sid.clone());
            }
            if let Some(id) = req_id {
                emit_session_frame(
                    &state,
                    &conn_id,
                    &sid,
                    json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
                );
            }
            StatusCode::ACCEPTED.into_response()
        }
        None => {
            if let Some(status) = *state.respond_status.lock().unwrap() {
                return status.into_response();
            }
            StatusCode::ACCEPTED.into_response()
        }
        _ => StatusCode::ACCEPTED.into_response(),
    }
}

fn prompt_result(state: &FakeGooseInner, stop_reason: &str) -> Value {
    let mut result = json!({ "stopReason": stop_reason });
    if let Some(meta) = state.prompt_result_meta.lock().unwrap().clone() {
        result["_meta"] = meta;
    }
    result
}

fn emit_session_frame(state: &FakeGooseInner, conn_id: &str, sid: &str, frame: Value) {
    let should_lose = {
        let mut preds = state.lose_next_predicates.lock().unwrap();
        if let Some(list) = preds.get_mut(sid) {
            if let Some(pos) = list.iter().position(|pred| pred(&frame)) {
                let _ = list.remove(pos);
                true
            } else {
                false
            }
        } else {
            false
        }
    };

    let patched = state.advertise_patched.load(Ordering::SeqCst);
    let mut conns = state.connections.lock().unwrap();
    if let Some(conn) = conns.get_mut(conn_id) {
        let stream = conn
            .sessions
            .entry(sid.to_string())
            .or_insert_with(StreamState::new);
        stream.push_frame(frame, patched, should_lose);
    }
}

async fn handle_get(
    State(state): State<Arc<FakeGooseInner>>,
    Query(query): Query<AuthQuery>,
    headers: HeaderMap,
) -> Response {
    if !check_auth(&state, &headers, &query) {
        return StatusCode::UNAUTHORIZED.into_response();
    }

    let conn_id = match headers
        .get("acp-connection-id")
        .and_then(|v| v.to_str().ok())
    {
        Some(cid) => cid.to_string(),
        None => {
            return (StatusCode::BAD_REQUEST, "Acp-Connection-Id header required").into_response();
        }
    };

    let patched = state.advertise_patched.load(Ordering::SeqCst);

    if state
        .conflict_connections
        .lock()
        .unwrap()
        .contains(&conn_id)
    {
        let mut res = (
            StatusCode::CONFLICT,
            "outbound stream already has a subscriber",
        )
            .into_response();
        if patched {
            res.headers_mut().insert(
                "acp-stream-features",
                HeaderValue::from_static("takeover, replay"),
            );
        }
        return res;
    }

    let session_id = headers
        .get("acp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    let takeover = headers
        .get("acp-takeover")
        .is_some_and(|v| v.as_bytes() == b"1");
    let last_event_id = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok());

    let (rx, evict_rx) = {
        let mut conns = state.connections.lock().unwrap();
        let Some(conn) = conns.get_mut(&conn_id) else {
            return StatusCode::NOT_FOUND.into_response();
        };

        let stream = match &session_id {
            Some(sid) => conn
                .sessions
                .entry(sid.clone())
                .or_insert_with(StreamState::new),
            None => &mut conn.conn_stream,
        };

        match stream.subscribe(patched, takeover, last_event_id) {
            Ok(pair) => pair,
            Err(()) => {
                let mut res = (
                    StatusCode::CONFLICT,
                    "outbound stream already has a subscriber",
                )
                    .into_response();
                if patched {
                    res.headers_mut().insert(
                        "acp-stream-features",
                        HeaderValue::from_static("takeover, replay"),
                    );
                }
                return res;
            }
        }
    };

    let replay_header = if patched && last_event_id.is_some() {
        let is_gap = session_id
            .as_ref()
            .is_some_and(|sid| state.gap_on_next_resume.lock().unwrap().remove(sid));
        if is_gap {
            Some("gap")
        } else {
            Some("complete")
        }
    } else {
        None
    };

    let interval_dur = *state.keepalive_interval.lock().unwrap();
    let mut ticker = tokio::time::interval(interval_dur);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.reset();

    let stream = futures::stream::unfold(
        (rx, evict_rx, ticker),
        |(mut rx, mut evict_rx, mut ticker)| async move {
            tokio::select! {
                biased;
                _ = &mut evict_rx => None,
                item = rx.recv() => item.map(|val| (val, (rx, evict_rx, ticker))),
                _ = ticker.tick() => {
                    Some((Ok(bytes::Bytes::from("data:\n\n")), (rx, evict_rx, ticker)))
                }
            }
        },
    );

    let mut response_headers = HeaderMap::new();
    response_headers.insert(header::CONTENT_TYPE, "text/event-stream".parse().unwrap());
    response_headers.insert(header::CACHE_CONTROL, "no-cache".parse().unwrap());
    response_headers.insert(header::CONNECTION, "keep-alive".parse().unwrap());
    response_headers.insert(
        "acp-connection-id",
        HeaderValue::from_str(&conn_id).unwrap(),
    );

    if let Some(sid) = &session_id
        && let Ok(val) = HeaderValue::from_str(sid)
    {
        response_headers.insert("acp-session-id", val);
    }

    if patched {
        response_headers.insert(
            "acp-stream-features",
            HeaderValue::from_static("takeover, replay"),
        );
        if let Some(replay) = replay_header {
            response_headers.insert("acp-replay", HeaderValue::from_static(replay));
        }
    }

    (StatusCode::OK, response_headers, Body::from_stream(stream)).into_response()
}

async fn handle_delete(
    State(state): State<Arc<FakeGooseInner>>,
    Query(query): Query<AuthQuery>,
    headers: HeaderMap,
) -> Response {
    if !check_auth(&state, &headers, &query) {
        return StatusCode::UNAUTHORIZED.into_response();
    }

    let conn_id = match headers
        .get("acp-connection-id")
        .and_then(|v| v.to_str().ok())
    {
        Some(cid) => cid.to_string(),
        None => {
            return (StatusCode::BAD_REQUEST, "Acp-Connection-Id header required").into_response();
        }
    };

    let removed = {
        let mut conns = state.connections.lock().unwrap();
        conns.remove(&conn_id).is_some()
    };

    if !removed {
        return StatusCode::NOT_FOUND.into_response();
    }

    state.deleted_connections.lock().unwrap().push(conn_id);
    StatusCode::ACCEPTED.into_response()
}

/// JSON-RPC error reply for goose v1.60.2+ turn failure:
/// `{"code": -32603, "message": message, "data": {"reason": "turn_failed", "kind": kind, "message": message}}`.
pub fn turn_failed_error(kind: Option<&str>, message: Option<&str>) -> Value {
    let mut data = json!({ "reason": "turn_failed" });
    if let Some(k) = kind {
        data["kind"] = json!(k);
    }
    if let Some(m) = message {
        data["message"] = json!(m);
    }
    json!({
        "code": -32603,
        "message": message.unwrap_or("turn failed"),
        "data": data,
    })
}

fn fake_msg_text(msg: &Value) -> String {
    let mut text = String::new();
    if let Some(content) = msg.get("content").and_then(Value::as_array) {
        for block in content {
            if block.get("type").and_then(Value::as_str) == Some("text")
                && let Some(t) = block.get("text").and_then(Value::as_str)
            {
                text.push_str(t);
            }
        }
    }
    text
}

fn fake_is_tool_response(msg: &Value) -> bool {
    msg.get("content")
        .and_then(Value::as_array)
        .is_some_and(|arr| {
            arr.iter()
                .any(|b| b.get("type").and_then(Value::as_str) == Some("toolResponse"))
        })
}

fn fake_is_turn_kickoff(msg: &Value) -> bool {
    if msg.get("role").and_then(Value::as_str) != Some("user") {
        return false;
    }
    if fake_is_tool_response(msg) {
        return false;
    }
    let user_visible = msg
        .pointer("/metadata/userVisible")
        .or_else(|| msg.pointer("/metadata/user_visible"))
        .and_then(Value::as_bool)
        .unwrap_or(true);
    if !user_visible {
        return false;
    }
    if msg.pointer("/metadata/steer").and_then(Value::as_bool) == Some(true) {
        return false;
    }
    if msg
        .pointer("/metadata/turnContext")
        .or_else(|| msg.pointer("/metadata/turn_context"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        return false;
    }
    if msg
        .pointer("/metadata/compactionSummary")
        .or_else(|| msg.pointer("/metadata/compaction_summary"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        return false;
    }
    true
}

fn fake_batch_to_json(b: &FakeTrashBatch) -> Value {
    json!({
        "batchId": b.batch_id,
        "reason": b.reason,
        "firstMessageId": b.first_message_id,
        "label": b.label,
        "rowCount": b.messages.len(),
        "deletedAtMs": b.deleted_at_ms,
        "restoredAtMs": b.restored_at_ms,
        "expiresAtMs": b.expires_at_ms,
    })
}

fn fake_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn fake_trash_turn(
    state: &FakeGooseInner,
    sid: &str,
    msg_id: &str,
    dry_run: bool,
) -> Result<Value, Value> {
    if state.active_runs.lock().unwrap().contains_key(sid) {
        return Err(json!({
            "code": -32600,
            "message": "session has an active run",
            "data": { "kind": "active_run", "message": "session has an active run" }
        }));
    }

    let mut exports = state.export_data.lock().unwrap();
    let Some(export_val) = exports.get_mut(sid) else {
        return Err(json!({
            "code": -32002,
            "message": "session not found",
            "data": { "kind": "not_found", "message": "session not found" }
        }));
    };
    let Some(conv) = export_val
        .get_mut("conversation")
        .and_then(Value::as_array_mut)
    else {
        return Err(json!({
            "code": -32002,
            "message": "message not found",
            "data": { "kind": "not_found", "message": "message not found" }
        }));
    };

    let Some(start_idx) = conv
        .iter()
        .position(|m| m.get("id").and_then(Value::as_str) == Some(msg_id))
    else {
        return Err(json!({
            "code": -32002,
            "message": "message not found",
            "data": { "kind": "not_found", "message": "message not found" }
        }));
    };

    if !fake_is_turn_kickoff(&conv[start_idx]) {
        return Err(json!({
            "code": -32600,
            "message": "message is not a turn start",
            "data": { "kind": "not_turn_start", "message": "message is not a turn start" }
        }));
    }

    // Compaction guard: refuse if any row at or after T has compactionSummary or rolling_memory
    let has_compaction = conv[start_idx..].iter().any(|m| {
        m.pointer("/metadata/compactionSummary")
            .or_else(|| m.pointer("/metadata/compaction_summary"))
            .and_then(Value::as_bool)
            == Some(true)
            || m.pointer("/metadata/operations/rolling_memory").is_some()
    });
    if has_compaction {
        return Err(json!({
            "code": -32600,
            "message": "cannot trash turn across a compaction",
            "data": { "kind": "compaction", "message": "cannot trash turn across a compaction" }
        }));
    }

    let end_idx = conv[start_idx + 1..]
        .iter()
        .position(fake_is_turn_kickoff)
        .map(|rel| start_idx + 1 + rel)
        .unwrap_or(conv.len());

    let later_turn_count = conv[end_idx..]
        .iter()
        .filter(|m| fake_is_turn_kickoff(m))
        .count();

    let slice = &conv[start_idx..end_idx];
    let row_count = slice.len();
    let kickoff_text = fake_msg_text(&slice[0]);
    let first_message_id = slice[0]
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or(msg_id)
        .to_string();
    let last_message_id = slice
        .last()
        .and_then(|m| m.get("id").and_then(Value::as_str))
        .unwrap_or(&first_message_id)
        .to_string();
    let steer_texts: Vec<String> = slice
        .iter()
        .filter(|m| m.pointer("/metadata/steer").and_then(Value::as_bool) == Some(true))
        .map(fake_msg_text)
        .collect();
    let steer_count = steer_texts.len();

    let batch_id = if dry_run {
        None
    } else {
        let num = state.next_trash_num.fetch_add(1, Ordering::Relaxed);
        let bid = format!("trash_{num}");
        let now_ms = fake_now_ms() + num as i64;
        let label: String = kickoff_text.chars().take(200).collect();
        let removed: Vec<(usize, Value)> = conv
            .drain(start_idx..end_idx)
            .enumerate()
            .map(|(off, m)| (start_idx + off, m))
            .collect();
        let batch = FakeTrashBatch {
            batch_id: bid.clone(),
            reason: "undo".to_string(),
            first_message_id: Some(first_message_id.clone()),
            label,
            deleted_at_ms: now_ms,
            restored_at_ms: None,
            expires_at_ms: now_ms + 30 * 86_400_000,
            messages: removed,
        };
        state
            .trash_batches
            .lock()
            .unwrap()
            .entry(sid.to_string())
            .or_default()
            .push(batch);
        Some(bid)
    };

    Ok(json!({
        "batchId": batch_id,
        "rowCount": row_count,
        "firstMessageId": first_message_id,
        "lastMessageId": last_message_id,
        "kickoffText": kickoff_text,
        "steerCount": steer_count,
        "steerTexts": steer_texts,
        "laterTurnCount": later_turn_count,
    }))
}

fn fake_restore_trash(state: &FakeGooseInner, sid: &str, batch_id: &str) -> Result<Value, Value> {
    if state.active_runs.lock().unwrap().contains_key(sid) {
        return Err(json!({
            "code": -32600,
            "message": "session has an active run",
            "data": { "kind": "active_run", "message": "session has an active run" }
        }));
    }

    let mut trash_map = state.trash_batches.lock().unwrap();
    let Some(batch) = trash_map
        .get_mut(sid)
        .and_then(|v| v.iter_mut().find(|b| b.batch_id == batch_id))
    else {
        return Err(json!({
            "code": -32002,
            "message": "trash batch not found",
            "data": { "kind": "not_found", "message": "trash batch not found" }
        }));
    };

    if batch.restored_at_ms.is_some() {
        return Err(json!({
            "code": -32600,
            "message": "trash batch already restored",
            "data": { "kind": "already_restored", "message": "trash batch already restored" }
        }));
    }

    let mut exports = state.export_data.lock().unwrap();
    let export_val = exports
        .entry(sid.to_string())
        .or_insert_with(|| json!({"conversation": []}));
    let conv = export_val
        .get_mut("conversation")
        .and_then(Value::as_array_mut)
        .expect("conversation array");

    let existing_ids: HashSet<String> = conv
        .iter()
        .filter_map(|m| m.get("id").and_then(Value::as_str).map(String::from))
        .collect();

    let mut restored = 0usize;
    let mut skipped = 0usize;
    for (orig_idx, msg) in &batch.messages {
        if let Some(mid) = msg.get("id").and_then(Value::as_str)
            && existing_ids.contains(mid)
        {
            skipped += 1;
            continue;
        }
        let pos = (*orig_idx).min(conv.len());
        conv.insert(pos, msg.clone());
        restored += 1;
    }

    batch.restored_at_ms = Some(fake_now_ms());

    Ok(json!({
        "restored": restored,
        "skipped": skipped,
        "reordered": false,
    }))
}
