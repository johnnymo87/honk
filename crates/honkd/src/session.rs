use honk_upstream::{
    Event, EventRx, Recorder, Redactor, ReplayOutcome, StreamKey, SubscribeOpts, Upstream,
    UpstreamHandle, UpstreamOpts,
};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::{Mutex, mpsc};

use crate::hub::Hub;
use crate::log::SessionLog;
use crate::rpc::UpstreamIds;
use crate::turn::{Action, OwnerRef, Reply, TurnCore, TurnMeta};
use crate::turn_hook::{TurnEvent, now_ms};
use crate::viewer::{ViewerId, ViewerTx};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActorState {
    Live,
    Reattaching,
    Rebuilding,
    Gone,
}

#[derive(Debug)]
pub enum PendingTarget {
    Viewer {
        viewer_id: ViewerId,
        downstream_id: Value,
        is_steer: bool,
        raw_extension_op: bool,
    },
    Internal(tokio::sync::oneshot::Sender<Result<Value, String>>),
}

pub struct PendingSessionRequest {
    pub target: PendingTarget,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum McpOpKind {
    List,
    Enable {
        names: Vec<String>,
        confirm: Vec<String>,
    },
    Disable {
        names: Vec<String>,
    },
}

#[derive(Clone, Debug)]
pub struct ActorRequester {
    pub tx: tokio::sync::mpsc::Sender<SessionMsg>,
}

impl crate::mcp::ops::GooseRequester for ActorRequester {
    async fn request(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Value, crate::mcp::ops::RequestError> {
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        self.tx
            .send(SessionMsg::Internal {
                method: method.to_string(),
                params,
                reply: reply_tx,
            })
            .await
            .map_err(|_| crate::mcp::ops::RequestError::new("session actor channel closed"))?;

        match tokio::time::timeout(std::time::Duration::from_secs(45), reply_rx).await {
            Ok(Ok(Ok(val))) => Ok(val),
            Ok(Ok(Err(err_msg))) => Err(crate::mcp::ops::RequestError::new(err_msg)),
            Ok(Err(_dropped)) => Err(crate::mcp::ops::RequestError::new(
                "request cancelled or dropped",
            )),
            Err(_elapsed) => Err(crate::mcp::ops::RequestError::new(
                "request timed out waiting for upstream",
            )),
        }
    }
}

/// The catalog an MCP operation on session `sid` works from: the user catalog,
/// the project overlay for the cwd honkd holds for the session, and `swarm`.
/// A session without a stored cwd has no project config.
async fn session_mcp_catalog(
    hub: &Hub,
    cfg: &crate::mcp::McpConfig,
    sid: &str,
) -> Result<crate::mcp::catalog::Catalog, crate::mcp::ops::OpError> {
    let cwd = if cfg.project {
        let state = hub.state.lock().await;
        state.sessions.get(sid).map(|h| h.cwd.clone())
    } else {
        None
    };
    Ok(cfg.session_catalog(cwd.as_deref(), sid).await?.catalog)
}

pub const MCP_VIEWER_WORKER_TIMEOUT: Duration = Duration::from_secs(60);
pub const MCP_AGENT_WORKER_TIMEOUT: Duration = Duration::from_secs(55);

#[derive(Debug, Clone)]
pub enum McpOpOutput {
    List(crate::mcp::ops::ListResult),
    Op(crate::mcp::ops::OpResult),
}

#[derive(Debug, Clone)]
pub enum McpOpOrigin {
    Viewer(Option<ViewerId>),
    Agent { reason: Option<String> },
}

pub enum McpTarget {
    Viewer {
        viewer: ViewerTx,
        id: Value,
    },
    Launch {
        reply: tokio::sync::oneshot::Sender<
            Result<crate::mcp::ops::OpResult, crate::mcp::ops::OpError>,
        >,
    },
    SelfOp {
        reply: tokio::sync::oneshot::Sender<Result<McpOpOutput, crate::mcp::ops::OpError>>,
    },
    None,
}

impl McpTarget {
    pub fn deliver(self, outcome: Result<McpOpOutput, crate::mcp::ops::OpError>) {
        match self {
            McpTarget::Viewer { viewer, id } => {
                let resp = match &outcome {
                    Ok(McpOpOutput::List(res)) => {
                        crate::rpc::response(id, serde_json::to_value(res).unwrap())
                    }
                    Ok(McpOpOutput::Op(res)) => {
                        crate::rpc::response(id, serde_json::to_value(res).unwrap())
                    }
                    Err(err) => crate::rpc::error(id, err.code as i64, err.message.clone(), None),
                };
                let _ =
                    viewer.send_frame(axum::extract::ws::Message::Text(resp.to_string().into()));
            }
            McpTarget::Launch { reply } => {
                let res = match outcome.as_ref() {
                    Ok(McpOpOutput::Op(res)) => Ok(res.clone()),
                    Ok(McpOpOutput::List(_)) => unreachable!(),
                    Err(err) => Err(err.clone()),
                };
                let _ = reply.send(res);
            }
            McpTarget::SelfOp { reply } => {
                let _ = reply.send(outcome);
            }
            McpTarget::None => {}
        }
    }

    pub fn reply_error(self, code: i32, message: impl Into<String>) {
        let err = crate::mcp::ops::OpError {
            code,
            message: message.into(),
        };
        self.deliver(Err(err));
    }
}

pub struct QueuedMcpLaunch {
    pub viewer_id: ViewerId,
    pub names: Vec<String>,
    pub confirm: Vec<String>,
    pub reply:
        tokio::sync::oneshot::Sender<Result<crate::mcp::ops::OpResult, crate::mcp::ops::OpError>>,
}

pub struct ReactivationData {
    pub conn_id: String,
    pub up_handle: UpstreamHandle,
    pub event_rx: EventRx,
    pub new_log: SessionLog,
    pub next_epoch: u64,
    pub load_reply: Value,
    pub keys: HashSet<honk_wire::BlockKey>,
    pub initial_events: Vec<Event>,
    pub client_prompts: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RevertDir {
    Undo,
    Redo,
    TrashList { include_restored: bool },
    TrashRestore { batch_id: String },
}

pub struct ViewerInfo {
    pub tx: ViewerTx,
    pub is_honk_aware: bool,
    pub tail_blocks: Option<usize>,
}

enum HistoryCursor<'a> {
    Log { epoch: u64, before_seq: u64 },
    Upstream { epoch: u64, token: &'a str },
}

fn parse_history_cursor(before: &str) -> Option<HistoryCursor<'_>> {
    let mut parts = before.splitn(3, ':');
    let kind = parts.next()?;
    let epoch: u64 = parts.next()?.parse().ok()?;
    let rest = parts.next()?;
    match kind {
        "log" => Some(HistoryCursor::Log {
            epoch,
            before_seq: rest.parse().ok()?,
        }),
        "upstream" if !rest.is_empty() => Some(HistoryCursor::Upstream { epoch, token: rest }),
        _ => None,
    }
}

fn count_distinct_blocks(entries: &[crate::log::Entry]) -> usize {
    let mut keys = HashSet::new();
    for entry in entries {
        let frame = entry.frame();
        if let Some(key) = frame
            .pointer("/params/update")
            .and_then(honk_wire::block_key)
        {
            keys.insert(key);
        }
    }
    keys.len()
}

fn build_history_state(
    before_seq: Option<u64>,
    epoch: u64,
    upstream: &crate::log::UpstreamPageMeta,
    loaded_blocks: usize,
) -> honk_wire::HistoryState {
    let before = if let Some(seq) = before_seq {
        Some(format!("log:{epoch}:{seq}"))
    } else if upstream.has_more {
        upstream
            .before
            .as_ref()
            .filter(|t| !t.is_empty())
            .map(|t| format!("upstream:{epoch}:{t}"))
    } else {
        None
    };
    honk_wire::HistoryState {
        has_more: before.is_some(),
        before,
        loaded_blocks: Some(loaded_blocks),
    }
}

pub enum SessionMsg {
    // from viewers / hub
    Attach {
        viewer_id: ViewerId,
        viewer: ViewerTx,
        after: Option<honk_wire::Cursor>,
        tail_blocks: Option<usize>,
        load_id: Value,
        reply: tokio::sync::oneshot::Sender<bool>,
    },
    AttachLive {
        viewer_id: ViewerId,
        viewer: ViewerTx,
        is_honk_aware: bool,
    },
    HistoryPage {
        viewer_id: ViewerId,
        viewer: ViewerTx,
        id: Value,
        before: String,
        limit_blocks: usize,
    },
    Detach {
        viewer_id: ViewerId,
    },
    Prompt {
        viewer_id: ViewerId,
        viewer: ViewerTx,
        is_honk_aware: bool,
        id: Value,
        params: Value,
    },
    Steer {
        viewer_id: ViewerId,
        viewer: ViewerTx,
        id: Value,
        params: Value,
    },
    Cancel {
        viewer_id: ViewerId,
        client_name: Option<String>,
        reason: Option<String>,
    },
    Answer {
        viewer_id: ViewerId,
        frame: Value,
    },
    Forward {
        viewer_id: ViewerId,
        viewer: ViewerTx,
        id: Value,
        method: String,
        params: Value,
    },
    ModelList {
        viewer_id: ViewerId,
        viewer: ViewerTx,
        is_honk_aware: bool,
        id: Value,
        configured: Option<crate::models::ModelsFile>,
        warning: Option<String>,
        all_providers: bool,
    },
    Internal {
        method: String,
        params: Value,
        reply: tokio::sync::oneshot::Sender<Result<Value, String>>,
    },
    McpOp {
        viewer_id: ViewerId,
        viewer: ViewerTx,
        id: Value,
        op: McpOpKind,
    },
    McpLaunch {
        viewer_id: ViewerId,
        names: Vec<String>,
        confirm: Vec<String>,
        reply: tokio::sync::oneshot::Sender<
            Result<crate::mcp::ops::OpResult, crate::mcp::ops::OpError>,
        >,
    },
    McpSelfOp {
        op: McpOpKind,
        reason: Option<String>,
        reply: tokio::sync::oneshot::Sender<Result<McpOpOutput, crate::mcp::ops::OpError>>,
    },
    McpOpDone {
        origin: McpOpOrigin,
        enabled: Vec<String>,
        change: String,
        changed: bool,
        target: McpTarget,
        outcome: Result<McpOpOutput, crate::mcp::ops::OpError>,
    },
    Revert {
        dir: RevertDir,
        viewer_id: ViewerId,
        viewer: ViewerTx,
        is_honk_aware: bool,
        id: Value,
    },
    // from spawned recovery / helper tasks (I1)
    Reattached {
        outcome: honk_upstream::SubscribeOutcome,
    },
    ReattachFailed {
        gone: bool,
        error: String,
    },
    RetryReattach,
    Rebuilt {
        token: u64,
        frames: Vec<Value>,
        /// The export permit, held until the new log generation is built (honk-9qf.37).
        permit: Option<tokio::sync::OwnedSemaphorePermit>,
        keys: std::collections::HashSet<honk_wire::BlockKey>,
        export_used: Option<u64>,
        resume_from: Option<u64>,
        client_prompts: usize,
        upstream_meta: crate::log::UpstreamPageMeta,
    },
    ReplyText {
        owners: Vec<OwnerRef>,
        body: Reply,
        text: Option<String>,
        turn: Option<TurnMeta>,
    },
    SynthesizeGapEndTurn {
        upstream_id: String,
    },
    AmbiguousCheckPoll {
        token: u64,
        upstream_id: String,
        is_last: bool,
    },
    AmbiguousExportResult {
        token: u64,
        upstream_id: String,
        is_last: bool,
        result: anyhow::Result<(Vec<String>, usize, usize)>,
    },
    ProbeTimeout {
        probe_id: String,
    },
    MarkPendingStale,
    ReactivationComplete {
        token: u64,
        data: Box<ReactivationData>,
    },
    ReactivationFailed {
        token: u64,
        reason: String,
        permanent: bool,
    },
}

#[derive(Debug, PartialEq, Eq)]
enum PromptPostFailure {
    Gone,
    CertainlyNotStarted,
    Ambiguous,
}

fn classify_prompt_post_error(err: &anyhow::Error) -> PromptPostFailure {
    if honk_upstream::is_gone(err) {
        return PromptPostFailure::Gone;
    }

    // Goose answers prompt POST with 202 Accepted and the reply arrives on the session stream.
    // Therefore, any 4xx/5xx HTTP status means goose rejected the POST (prompt certainly not started).
    if honk_upstream::status_of(err).is_some() {
        return PromptPostFailure::CertainlyNotStarted;
    }

    // Connection errors before sending (connection refused, connect timeout, DNS failure).
    // The request was never sent over TCP.
    if honk_upstream::is_connect(err) {
        return PromptPostFailure::CertainlyNotStarted;
    }

    // Any transport error after sending (timeout waiting for 202, TCP reset/drop after body read).
    // The prompt may have reached goose and started executing.
    PromptPostFailure::Ambiguous
}

pub struct Session {
    pub sid: String,
    pub state_dir: PathBuf,
    pub state_store: Arc<Mutex<crate::state::StateStore>>,
    pub hub: Arc<Hub>,
    pub up: UpstreamHandle,
    pub events: EventRx,
    pub rx: mpsc::Receiver<SessionMsg>,
    pub self_tx: mpsc::Sender<SessionMsg>,
    pub log: SessionLog,
    pub turn: TurnCore,
    pub state: ActorState,
    pub ids: UpstreamIds,
    pub last_processed_session_id: Option<u64>,
    pub last_processed_conn_id: Option<u64>,
    pub viewers: HashMap<ViewerId, ViewerInfo>,
    pub pending_requests: HashMap<String, PendingSessionRequest>,
    pub pending_server_requests: Vec<crate::state::PendingRequest>,
    pub recently_resolved: HashSet<String>,
    pub init_result: Value,
    pub queued_msgs: VecDeque<SessionMsg>,
    pub rebuilding_buffered_frames: Vec<(Option<u64>, Value)>,
    pub rebuild_at_turn_end: bool,
    pub suppressed_keys: HashSet<honk_wire::BlockKey>,
    pub gap_evidenced: bool,
    pub start_reattach: bool,
    pub needs_rebuild: bool,
    pub inflight_needs_delivery_check: bool,
    pub finalizing_waiters: HashMap<String, Vec<OwnerRef>>,
    pub active_probe_id: Option<String>,
    pub gap_synthesis_grace: Duration,
    pub synthesized_replies: HashSet<String>,
    pub initial_events: Vec<honk_upstream::Event>,
    pub gap_synthesis_pending: bool,
    pub reactivating: bool,
    pub reactivation_token: u64,
    pub rebuild_token: u64,
    pub ambiguous_check_token: u64,
    pub ambiguous_window_expired: bool,
    pub ambiguous_export_in_flight: bool,
    pub last_started_upstream: Option<String>,
    pub last_usage: Option<honk_wire::Usage>,
    pub live_turn_text: Option<LiveTurnText>,
    pub mcp_op_running: bool,
    pub queued_mcp_launches: VecDeque<QueuedMcpLaunch>,
}

/// Accumulates streamed `agent_message_chunk` text for the currently active turn
/// so `turn_text` can be computed in O(turn) without exporting the full session.
/// Reflects what viewers saw streamed (including any notices goose emits as
/// `agent_message_chunk`), joined across message steps with `push_step`.
#[derive(Debug, Default)]
pub struct LiveTurnText {
    upstream_id: String,
    /// Ordered assistant message steps for this turn. Each keyed `messageId` is one
    /// step (using the same blank-line separator rule as `honk_wire::export::turn_text`).
    /// Chunks without a `messageId` append to the most recent unkeyed step.
    steps: Vec<(Option<String>, String)>,
    index: HashMap<String, usize>,
}

impl LiveTurnText {
    pub fn new(upstream_id: String) -> Self {
        Self {
            upstream_id,
            steps: Vec::new(),
            index: HashMap::new(),
        }
    }

    pub fn push_update(&mut self, update: &Value) {
        if update.get("sessionUpdate").and_then(Value::as_str) != Some("agent_message_chunk") {
            return;
        }
        let Some(text) = honk_wire::text_of(update) else {
            return;
        };
        if text.is_empty() {
            return;
        }
        let msg_id = update
            .get("messageId")
            .or_else(|| update.pointer("/_meta/goose/messageId"))
            .and_then(Value::as_str);
        if let Some(id) = msg_id {
            if let Some(&idx) = self.index.get(id) {
                self.steps[idx].1.push_str(text);
            } else {
                let idx = self.steps.len();
                self.steps.push((Some(id.to_string()), text.to_string()));
                self.index.insert(id.to_string(), idx);
            }
        } else if let Some((None, existing)) = self.steps.last_mut() {
            existing.push_str(text);
        } else {
            self.steps.push((None, text.to_string()));
        }
    }

    pub fn finish(self) -> String {
        let mut out = String::new();
        for (_, segment) in &self.steps {
            honk_wire::export::push_step(&mut out, segment);
        }
        out
    }
}

pub async fn bump_epoch(
    sid: &str,
    log_path: &Path,
    state_store: &Arc<Mutex<crate::state::StateStore>>,
) -> anyhow::Result<u64> {
    let log_header_epoch = if log_path.exists() {
        crate::log::read_header_epoch(log_path).unwrap_or(0)
    } else {
        0
    };

    let mut next_epoch = 1;
    let mut s = state_store.lock().await;
    s.mutate(|st| {
        if let Some(h) = st.sessions.get_mut(sid) {
            next_epoch = h.epoch.max(log_header_epoch) + 1;
            h.epoch = next_epoch;
        } else if let Some(ret) = st.retired_epochs.get_mut(sid) {
            next_epoch = (*ret).max(log_header_epoch) + 1;
            *ret = next_epoch;
        } else {
            next_epoch = log_header_epoch + 1;
            st.retired_epochs.insert(sid.to_string(), next_epoch);
        }
    })?;
    Ok(next_epoch)
}

async fn export_prompt_lookup(
    hub: &crate::hub::Hub,
    sid: &str,
    prompt_index: usize,
) -> anyhow::Result<(Vec<String>, usize, usize)> {
    let mut exp = hub
        .export_tail(sid, crate::hub::INITIAL_EXPORT_MESSAGES)
        .await?;
    if exp.has_more() && exp.client_prompt_count().is_none() {
        drop(exp);
        exp = hub.export(sid).await?;
        let prompts = honk_wire::export::client_prompts(&exp);
        let total = prompts.len();
        return Ok((prompts, total, 0));
    }
    let tail_prompts = honk_wire::export::client_prompts(&exp);
    let total_prompts = exp.client_prompt_count().unwrap_or(tail_prompts.len());
    let base_idx = total_prompts.saturating_sub(tail_prompts.len());
    if prompt_index < base_idx && exp.has_more() {
        drop(exp);
        exp = hub.export(sid).await?;
        let prompts = honk_wire::export::client_prompts(&exp);
        let total = prompts.len();
        return Ok((prompts, total, 0));
    }
    Ok((tail_prompts, total_prompts, base_idx))
}

#[allow(clippy::too_many_arguments)]
pub async fn create_new_generation_from_export(
    sid: &str,
    state_dir: &Path,
    state_store: &Arc<Mutex<crate::state::StateStore>>,
    frames: Vec<Value>,
    keys: HashSet<honk_wire::BlockKey>,
    buffered_frames: Vec<(Option<u64>, Value)>,
    carried_usage: Option<Value>,
    export_used: Option<u64>,
    resume_from: Option<u64>,
    last_processed_session_id: Option<u64>,
    upstream_meta: crate::log::UpstreamPageMeta,
) -> anyhow::Result<(SessionLog, u64)> {
    let log_path = state_dir.join("sessions").join(format!("{sid}.jsonl"));

    // Legacy reverts/redo sidecars from pre-conversationTrash honkd are dropped
    // without truncating goose so no messages are ever hard-deleted.
    let had_legacy_revert = {
        let s = state_store.lock().await;
        s.state().reverts.contains_key(sid)
    };
    if had_legacy_revert {
        let mut s = state_store.lock().await;
        let _ = s.mutate(|st| {
            st.reverts.remove(sid);
        });
    }
    let _ = crate::log::delete_redo_sidecar(&log_path);

    let next_epoch = bump_epoch(sid, &log_path, state_store).await?;

    let mut combined: Vec<(Option<u64>, Value)> = Vec::with_capacity(
        frames.len() + buffered_frames.len() + if carried_usage.is_some() { 1 } else { 0 },
    );
    for f in frames {
        combined.push((None, f));
    }
    if let Some(mut u) = carried_usage {
        if let Some(used) = export_used
            && let Some(update) = u.pointer_mut("/params/update")
        {
            update["used"] = serde_json::json!(used);
        }
        if let Some(params) = u.get_mut("params").and_then(Value::as_object_mut)
            && let Some(meta) = params.get_mut("_meta").and_then(Value::as_object_mut)
        {
            meta.remove("honk");
        }
        combined.push((None, u));
    }
    for (id_opt, f) in buffered_frames {
        let key = f.pointer("/params/update").and_then(honk_wire::block_key);
        if let Some(k) = key
            && keys.contains(&k)
        {
            continue;
        }
        combined.push((id_opt, f));
    }

    let max_resume = match (resume_from, last_processed_session_id) {
        (Some(r), Some(l)) => Some(r.max(l)),
        (None, l) => l,
        (r, None) => r,
    };

    let new_log = crate::log::SessionLog::create_with_meta(
        &log_path,
        next_epoch,
        max_resume,
        combined,
        upstream_meta,
    )?;
    Ok((new_log, next_epoch))
}

impl Drop for Session {
    fn drop(&mut self) {
        self.hub.set_session_running(&self.sid, false);
    }
}

impl Session {
    fn sync_running(&self) {
        self.hub
            .set_session_running(&self.sid, self.turn.is_running());
    }

    pub async fn run(mut self) {
        if self.last_usage.is_none() {
            self.last_usage = crate::log::last_usage_frame(self.log.entries())
                .and_then(|f| honk_wire::usage(f.pointer("/params/update")?));
        }
        self.sync_running();
        let mut watchdog = tokio::time::interval(Duration::from_secs(5));
        let mut idle = tokio::time::interval(Duration::from_millis(200));
        let mut idle_since: Option<std::time::Instant> = None;

        if self.start_reattach {
            self.start_reattach = false;
            // Check if sidecar has reply for inflight
            if let Some(inf) = self.turn.inflight.as_ref() {
                let sidecar_path = self
                    .state_dir
                    .join("sessions")
                    .join(format!("{}.replies.jsonl", self.sid));
                let replies = load_reply_sidecar(&sidecar_path);
                if let Some(reply) = replies.get(&inf.upstream_id) {
                    let upstream_id = inf.upstream_id.clone();
                    let actions = self
                        .turn
                        .on_prompt_reply(&upstream_id, reply, &mut self.ids);
                    self.execute_actions(actions).await;
                }
            }
            self.trigger_reattach().await;
        }

        for ev in std::mem::take(&mut self.initial_events) {
            self.on_upstream(ev).await;
        }

        loop {
            if self.state == ActorState::Gone {
                break;
            }
            tokio::select! {
                biased;
                ev = self.events.recv(), if self.state == ActorState::Live => match ev {
                    Some(ev) => {
                        self.on_upstream(ev).await;
                        tokio::task::yield_now().await;
                    }
                    None => {
                        tracing::warn!(
                            "Session {} upstream event stream closed; triggering reattach",
                            self.sid
                        );
                        self.trigger_reattach().await;
                    }
                },
                msg = self.rx.recv() => match msg {
                    Some(m) => self.on_msg(m).await,
                    None => break,
                },
                _ = watchdog.tick() => {
                    self.check_streams().await;
                }
                _ = idle.tick() => {
                    if self.is_idle() {
                        let since = *idle_since.get_or_insert_with(std::time::Instant::now);
                        if since.elapsed() >= Duration::from_secs(self.hub.args.idle_ttl_secs)
                            && self.evict().await
                        {
                            break;
                        }
                    } else {
                        idle_since = None;
                    }
                }
            }
        }
        self.return_undelivered_to_hub();
    }

    async fn check_streams(&mut self) {
        if self.state != ActorState::Live {
            return;
        }
        let dead_secs = Duration::from_secs(self.hub.args.stream_dead_secs);
        let now = std::time::Instant::now();

        let session_key = StreamKey::Session(self.sid.clone());
        let conn_key = StreamKey::Conn;

        let session_dead = self
            .up
            .last_byte_at(&session_key)
            .map(|t| now.duration_since(t) > dead_secs)
            .unwrap_or(false);
        let conn_dead = self
            .up
            .last_byte_at(&conn_key)
            .map(|t| now.duration_since(t) > dead_secs)
            .unwrap_or(false);

        if session_dead || conn_dead {
            tracing::warn!(
                "Session {} watchdog detected dead/half-open stream (session_dead={}, conn_dead={}); reattaching",
                self.sid,
                session_dead,
                conn_dead
            );
            self.trigger_reattach().await;
        }
    }

    async fn trigger_reattach(&mut self) {
        if self.state == ActorState::Gone
            || self.state == ActorState::Reattaching
            || self.reactivating
        {
            return;
        }
        self.state = ActorState::Reattaching;
        self.do_reattach().await;
    }

    async fn do_reattach(&mut self) {
        let session_resume = Some(self.log.last_upstream_id().unwrap_or(0));
        let conn_resume = Some(self.last_processed_conn_id.unwrap_or(0));
        let is_patched = self
            .up
            .stream_features()
            .map(|f| f.is_patched())
            .unwrap_or(false);

        if is_patched {
            let session_res = self
                .up
                .subscribe_with(
                    Some(&self.sid),
                    SubscribeOpts {
                        takeover: true,
                        resume_after: session_resume,
                    },
                )
                .await;

            let outcome = match session_res {
                Ok(out) => out,
                Err(e) => {
                    let gone = honk_upstream::is_gone(&e);
                    self.on_reattach_failed(gone, e.to_string()).await;
                    return;
                }
            };

            let _ = self
                .up
                .subscribe_with(
                    None,
                    SubscribeOpts {
                        takeover: true,
                        resume_after: conn_resume,
                    },
                )
                .await;

            self.on_reattached(outcome).await;
        } else {
            let up = self.up.clone();
            let sid = self.sid.clone();
            let self_tx = self.self_tx.clone();
            tokio::spawn(async move {
                let session_res = up
                    .subscribe_with(
                        Some(&sid),
                        SubscribeOpts {
                            takeover: true,
                            resume_after: session_resume,
                        },
                    )
                    .await;

                let outcome = match session_res {
                    Ok(out) => out,
                    Err(e) => {
                        let gone = honk_upstream::is_gone(&e);
                        let _ = self_tx
                            .send(SessionMsg::ReattachFailed {
                                gone,
                                error: e.to_string(),
                            })
                            .await;
                        return;
                    }
                };

                let _ = up
                    .subscribe_with(
                        None,
                        SubscribeOpts {
                            takeover: true,
                            resume_after: conn_resume,
                        },
                    )
                    .await;

                let _ = self_tx.send(SessionMsg::Reattached { outcome }).await;
            });
        }
    }

    async fn on_reattached(&mut self, outcome: honk_upstream::SubscribeOutcome) {
        if std::mem::take(&mut self.inflight_needs_delivery_check) {
            let actions = self.check_restored_inflight_delivery().await;
            self.execute_actions(actions).await;
        }

        if self.needs_rebuild {
            self.needs_rebuild = false;
            self.start_rebuild().await;
            return;
        }

        match outcome.replay {
            ReplayOutcome::Complete => {
                self.state = ActorState::Live;
                self.drain_queued_msgs().await;
            }
            ReplayOutcome::Gap | ReplayOutcome::Unsupported => {
                self.gap_evidenced = true;
                self.live_turn_text = None;

                // Non-destructive active-run probe after gap:
                // When a gap occurs during an active turn or inflight prompt, we issue a non-destructive
                // steer probe with a bogus expectedRunId (_goose/unstable/session/steer, require_active_run
                // in crates/goose/src/acp/server.rs:2391).
                //
                // Note on concurrent dispatch in goose:
                // ACP requests in goose are dispatched concurrently via cx.spawn (server/dispatch.rs:128,479).
                // The prompt task clears the active run (clear_active_run, server.rs:2360) BEFORE completing
                // usage updates and returning the prompt reply.
                //
                // Soundness of the branches:
                // Case (a): Probe answers actualRunId -> The run is still active at that instant, so its end
                //           and prompt reply will be emitted later on the session stream. Stay Live, set
                //           rebuild_at_turn_end, and await the real reply. Sound.
                // Case (b): Probe answers idle ("no active run to steer") -> The run has ended (clear_active_run
                //           has occurred). Rebuild export starts immediately. However, because goose dispatches
                //           concurrently, an idle probe response can overtake the real prompt reply (which is
                //           waiting on send_session_usage_updates).
                //           Rule: After rebuild export completes, do NOT synthesize end_turn immediately.
                //           Instead, wait for a grace window (gap_synthesis_grace) for the real reply to arrive.
                //           Any reply arriving in that window wins (no synthesis). Only if the grace window expires
                //           with no reply does honkd synthesize end_turn (the reply was truly lost in the gap).
                if self.turn.run.is_some() || self.turn.inflight.is_some() {
                    self.state = ActorState::Live;
                    let gap_marker = json!({
                        "jsonrpc": "2.0",
                        "method": "_honk/gap",
                        "params": {
                            "sessionId": self.sid,
                        }
                    });
                    self.fan_out_stamped(&gap_marker, true);

                    // Issue non-destructive steer probe
                    self.issue_steer_probe().await;
                    self.drain_queued_msgs().await;
                } else {
                    self.start_rebuild().await;
                }
            }
            ReplayOutcome::NotRequested => {
                self.live_turn_text = None;
                self.state = ActorState::Live;
                self.drain_queued_msgs().await;
            }
        }
    }

    pub(crate) async fn issue_steer_probe(&mut self) {
        if self.active_probe_id.is_some() {
            return;
        }
        let probe_id = self.ids.next();
        self.active_probe_id = Some(probe_id.clone());
        let probe_params = json!({
            "sessionId": self.sid,
            "expectedRunId": format!("honk-probe-{}", self.ids.next()),
            "prompt": [{"type": "text", "text": "probe"}]
        });
        let up = self.up.clone();
        let sid = self.sid.clone();
        let self_tx = self.self_tx.clone();
        let send_probe_id = probe_id.clone();
        tokio::spawn(async move {
            let mut backoff = Duration::from_millis(50);
            let max_backoff = Duration::from_secs(1);
            let max_retries = 5;
            for attempt in 0..=max_retries {
                if self_tx.is_closed() {
                    return;
                }
                match up
                    .request_with_id(
                        json!(send_probe_id),
                        "_goose/unstable/session/steer",
                        probe_params.clone(),
                        Some(&sid),
                    )
                    .await
                {
                    Ok(()) => return,
                    Err(e) => {
                        let gone = honk_upstream::is_gone(&e);
                        if gone {
                            let _ = self_tx
                                .send(SessionMsg::ReattachFailed {
                                    gone: true,
                                    error: e.to_string(),
                                })
                                .await;
                            return;
                        }
                        if attempt == max_retries {
                            tracing::error!(
                                "steer probe failed after {max_retries} retries: {e:#}"
                            );
                            let _ = self_tx
                                .send(SessionMsg::ReattachFailed {
                                    gone: false,
                                    error: e.to_string(),
                                })
                                .await;
                            return;
                        }
                    }
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(max_backoff);
            }
        });

        let timeout_secs = Duration::from_secs(self.hub.args.probe_timeout_secs);
        let timeout_probe_id = probe_id;
        let timeout_tx = self.self_tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(timeout_secs).await;
            let _ = timeout_tx
                .send(SessionMsg::ProbeTimeout {
                    probe_id: timeout_probe_id,
                })
                .await;
        });
    }

    // In honkd, a 404 (Not Found) returned by goose for a session-scoped connection (POST, GET,
    // or reattach) indicates that the upstream goose process was restarted or its in-memory
    // connection table was cleared. Goose persists session conversation history in its SQLite
    // database, but connection state exists only in memory. When goose restarts:
    // 1. All prior connection IDs return 404 (Not Found).
    // 2. The session itself remains intact in SQLite.
    // 3. honkd treats connection-level 404s as an upstream restart ("upstream_restart"),
    //    cleans up the dead connection without calling DELETE, and re-activates the session
    //    via A16 using its stored cwd and export transcript.
    //
    // Other potential "Gone" / Not Found causes:
    // - A session that does not exist in SQLite (e.g. deleted or never created) fails at the
    //   session level during session/list or session/load with error -32602 ("Session not found"),
    //   not as a connection-level 404.
    // - Explicit upstream connection deletion by an external actor similarly invalidates the
    //   in-memory connection ID (404), which is handled identically by re-activating a fresh
    //   connection to the persistent session.
    async fn on_reattach_failed(&mut self, gone: bool, error: String) {
        tracing::error!(
            "Session {} reattach failed: gone={gone}, err={error}",
            self.sid
        );
        self.active_probe_id = None;
        if gone {
            Box::pin(self.handle_gone()).await;
        } else {
            self.state = ActorState::Reattaching;
            let self_tx = self.self_tx.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(500)).await;
                let _ = self_tx.send(SessionMsg::RetryReattach).await;
            });
        }
    }

    fn fail_pending_requests(&mut self, reason: &str) {
        let pending = std::mem::take(&mut self.pending_requests);
        for (_, req) in pending {
            match req.target {
                PendingTarget::Viewer {
                    viewer_id,
                    downstream_id,
                    ..
                } => {
                    let err_resp = crate::rpc::error(
                        downstream_id,
                        -32000,
                        format!("Upstream connection was replaced; request cancelled ({reason})"),
                        None,
                    );
                    self.send_to_viewer(viewer_id, err_resp);
                }
                PendingTarget::Internal(reply) => {
                    let _ = reply.send(Err(format!(
                        "Upstream connection was replaced; request cancelled ({reason})"
                    )));
                }
            }
        }
    }

    fn fail_queued_on_gone(&mut self, reason: &str) {
        // Fail all queued msgs with -32000
        let msgs = std::mem::take(&mut self.queued_msgs);
        for m in msgs {
            match m {
                SessionMsg::Prompt { viewer_id, id, .. }
                | SessionMsg::Steer { viewer_id, id, .. }
                | SessionMsg::Forward { viewer_id, id, .. }
                | SessionMsg::ModelList { viewer_id, id, .. }
                | SessionMsg::HistoryPage { viewer_id, id, .. }
                | SessionMsg::McpOp { viewer_id, id, .. }
                | SessionMsg::Revert { viewer_id, id, .. } => {
                    let err_resp =
                        crate::rpc::error(id, -32000, format!("Session is gone: {reason}"), None);
                    self.send_to_viewer(viewer_id, err_resp);
                }
                SessionMsg::Internal { reply, .. } => {
                    let _ = reply.send(Err(format!("Session is gone: {reason}")));
                }
                SessionMsg::McpLaunch { reply, .. } => {
                    let _ = reply.send(Err(crate::mcp::ops::OpError {
                        code: -32000,
                        message: format!("Session is gone: {reason}"),
                    }));
                }
                SessionMsg::McpSelfOp { reply, .. } => {
                    let _ = reply.send(Err(crate::mcp::ops::OpError {
                        code: -32000,
                        message: format!("Session is gone: {reason}"),
                    }));
                }
                _ => {}
            }
        }

        // Fail all queued mcp launches with -32000
        for launch in self.queued_mcp_launches.drain(..) {
            let _ = launch.reply.send(Err(crate::mcp::ops::OpError {
                code: -32000,
                message: format!("Session is gone: {reason}"),
            }));
        }
    }

    async fn handle_gone(&mut self) {
        if self.state == ActorState::Gone || self.reactivating {
            tracing::warn!(
                "Session {} ignoring Gone while already reactivating or Gone",
                self.sid
            );
            return;
        }
        tracing::warn!("Session {} handling upstream gone / restart", self.sid);
        self.active_probe_id = None;

        // Cancel any in-flight gap rebuild so a late Rebuilt msg will be ignored
        self.rebuild_token += 1;

        // Fail any in-flight pending steer / forward requests
        self.fail_pending_requests("upstream_gone");

        // Step 1: turn.interrupt("upstream_restart")
        let actions = self.turn.interrupt("upstream_restart");
        Box::pin(self.execute_actions(actions)).await;

        // Ensure any inflight ledger entries for this session in state become Done
        // with the cancelled/upstream_restart response (reconciliation with A14)
        self.resolve_inflight_on_restart().await;

        // Step 2: pending entries become stale
        self.mark_pending_stale().await;

        // Step 3: push a synthesized activeRunId:null into the log (stamped, fanned out to honk-aware)
        let synth_frame = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": self.sid,
                "update": {
                    "sessionUpdate": "session_info_update",
                    "_meta": {
                        "goose": {
                            "activeRunId": Value::Null
                        }
                    }
                }
            }
        });
        let stamped_opt = match self.log.append(vec![(None, synth_frame)]) {
            Ok(mut frames) => frames.pop(),
            Err(_) => None,
        };
        if let Some(frame) = stamped_opt {
            // Synthesized activeRunId:null reaches both honk-aware and legacy viewers (pigeon tracks runs by it)
            self.fan_out_stamped(&frame, false);
        }

        // Step 4: never auto-resend

        // Step 5: The dead connection returned 404 (Not Found), meaning upstream goose has
        // already dropped it from memory (e.g. process restart). We do not send DELETE upstream,
        // and we do not record it in state.orphan_conns (orphans are cleaned up by sending DELETE
        // at boot, which would only fail with 404 again). We simply drop the dead handle in-memory.

        // Step 6: re-activate (A16)
        // Sessions with attached viewers re-activate 500 ms apart; others lazily on first use.
        let has_attached_viewers = !self.viewers.is_empty();
        if !has_attached_viewers {
            tracing::info!(
                "Session {} has no attached viewers; retiring session for lazy re-activation",
                self.sid
            );
            self.fail_queued_on_gone("upstream_gone");
            let sid = self.sid.clone();
            let epoch = self.log.head().epoch;
            {
                let mut s = self.state_store.lock().await;
                let _ = s.mutate(|st| {
                    if let Some(held) = st.sessions.remove(&sid) {
                        st.retired_epochs.insert(sid.clone(), held.epoch);
                    } else {
                        st.retired_epochs.insert(sid.clone(), epoch);
                    }
                });
            }
            self.hub.sessions.write().await.remove(&self.sid);
            self.state = ActorState::Gone;
            return;
        }

        self.state = ActorState::Rebuilding;
        self.reactivating = true;
        self.reactivation_token += 1;
        let token = self.reactivation_token;

        // Spawn reactivation task so the actor never awaits recovery inline (plan ~80-84)
        let sid = self.sid.clone();
        let hub = self.hub.clone();
        let state_dir = self.state_dir.clone();
        let state_store = self.state_store.clone();
        let self_tx = self.self_tx.clone();

        tokio::spawn(async move {
            Self::run_reactivation_task(token, sid, hub, state_dir, state_store, self_tx).await;
        });
    }

    async fn resolve_inflight_on_restart(&mut self) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let sid = self.sid.clone();
        let mut s = self.state_store.lock().await;
        let _ = s.mutate(|st| {
            if let Some(h) = st.sessions.get_mut(&sid) {
                h.inflight = None;
            }
            for entry in st.ledger.values_mut() {
                if entry.session() == sid
                    && matches!(entry, crate::state::LedgerEntry::InFlight { .. })
                {
                    *entry = crate::state::LedgerEntry::Done {
                        session: sid.clone(),
                        response: json!({
                            "jsonrpc": "2.0",
                            "id": Value::Null,
                            "result": {
                                "stopReason": "cancelled",
                                "_meta": {
                                    "honk": {
                                        "reason": "upstream_restart"
                                    }
                                }
                            }
                        }),
                        done_unix: now,
                    };
                }
            }
            st.prune_ledger(
                now,
                crate::state::LEDGER_PRUNE_TTL_SECS,
                crate::state::LEDGER_PRUNE_MAX_ENTRIES,
                None,
            );
        });
    }

    async fn run_reactivation_task(
        token: u64,
        sid: String,
        hub: Arc<Hub>,
        state_dir: PathBuf,
        state_store: Arc<Mutex<crate::state::StateStore>>,
        self_tx: mpsc::Sender<SessionMsg>,
    ) {
        // 1. Wait for control connection to become available
        hub.wait_for_control_connected().await;

        // 2. Check if upstream unpatched is refused (permanent failure)
        if hub.upstream_unpatched_refused.load(Ordering::SeqCst) {
            let _ = self_tx
                .send(SessionMsg::ReactivationFailed {
                    token,
                    reason: "upstream goose is no longer patched".to_string(),
                    permanent: true,
                })
                .await;
            return;
        }

        // 3. Acquire staggered reactivation slot (500 ms apart)
        hub.acquire_reactivation_slot().await;

        // 4. Bounded retries on transient errors (up to 5 attempts with backoff)
        let mut attempts = 0;
        let max_attempts = 5;
        let mut backoff = Duration::from_millis(200);

        loop {
            attempts += 1;

            let stored_cwd = match hub.get_stored_cwd(&sid).await {
                Ok(cwd) => cwd,
                Err(e) => {
                    if e.code == -32602 {
                        // Session not found in session/list -> permanent failure
                        let _ = self_tx
                            .send(SessionMsg::ReactivationFailed {
                                token,
                                reason: format!("session not found upstream: {e:#}"),
                                permanent: true,
                            })
                            .await;
                        return;
                    }
                    if attempts >= max_attempts {
                        let _ = self_tx
                            .send(SessionMsg::ReactivationFailed {
                                token,
                                reason: format!(
                                    "failed to get stored cwd after {attempts} attempts: {e:#}"
                                ),
                                permanent: true,
                            })
                            .await;
                        return;
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                    continue;
                }
            };

            let result: Result<ReactivationData, anyhow::Error> = async {
                let init_opts = UpstreamOpts {
                    allow_production: hub.args.allow_production_upstream,
                    client_capabilities: json!({
                        "fs": {
                            "readTextFile": false,
                            "writeTextFile": false
                        },
                        "terminal": false
                    }),
                };
                let recorder = if let Some(rec_path) = &hub.args.record {
                    let redactor = Redactor::from_env();
                    Recorder::file(rec_path, redactor).unwrap_or_else(|_| Recorder::disabled())
                } else {
                    Recorder::disabled()
                };

                let mut session_upstream = Upstream::initialize_with(
                    &hub.upstream_url,
                    hub.upstream_secret.clone(),
                    recorder,
                    &init_opts,
                )
                .await?;

                let conn_id = session_upstream.conn_id().to_string();

                {
                    let mut s = state_store.lock().await;
                    s.mutate(|st| {
                        st.orphan_conns.push(conn_id.clone());
                    })?;
                }

                session_upstream
                    .subscribe_with(
                        None,
                        SubscribeOpts {
                            takeover: true,
                            resume_after: Some(0),
                        },
                    )
                    .await?;

                session_upstream
                    .subscribe_with(
                        Some(&sid),
                        SubscribeOpts {
                            takeover: true,
                            resume_after: Some(0),
                        },
                    )
                    .await?;

                let t_reactivate = std::time::Instant::now();
                let t_load = std::time::Instant::now();
                let mut load_reply = session_upstream
                    .call(
                        "session/load",
                        json!({
                            "sessionId": &sid,
                            "cwd": stored_cwd,
                            "mcpServers": [],
                            "_meta": { "replayTail": 1 }
                        }),
                        Some(&sid),
                        Duration::from_secs(30),
                    )
                    .await?;
                if let Some(meta) = load_reply.get_mut("_meta").and_then(Value::as_object_mut) {
                    meta.remove("replaySkipped");
                }
                let d_load = t_load.elapsed();

                let (up_handle, mut event_rx) = session_upstream.split();

                let mut initial_events = Vec::new();
                // Safety net: real goose sends usage_update after the load reply after an await, so in production it arrives later via the normal path.
                let mut carried_usage = None;
                while let Ok(ev) = event_rx.try_recv() {
                    if let honk_upstream::Event::Frame(key, frame, _) = &ev
                        && key == &honk_upstream::StreamKey::Session(sid.clone())
                        && crate::rpc::kind(frame) == crate::rpc::Kind::Notification
                    {
                        if frame.get("method").and_then(Value::as_str) == Some("session/update")
                            && frame
                                .pointer("/params/update")
                                .and_then(honk_wire::usage)
                                .is_some()
                        {
                            carried_usage = Some(frame.clone());
                        }
                        continue;
                    }
                    initial_events.push(ev);
                }

                let t_export = std::time::Instant::now();
                let export_val = hub
                    .export_tail(&sid, crate::hub::INITIAL_EXPORT_MESSAGES)
                    .await?;
                let d_export = t_export.elapsed();
                let export_used = honk_wire::export::export_used_tokens(&export_val);
                let upstream_meta = export_val.upstream_meta();
                let raw_client_prompts = export_val
                    .client_prompt_count()
                    .unwrap_or_else(|| honk_wire::export::client_prompts(&export_val).len());
                let frames = honk_wire::export::to_updates(&export_val, &sid);
                let frame_count = frames.len();
                let mut keys = HashSet::new();
                for f in &frames {
                    if let Some(k) = f.pointer("/params/update").and_then(honk_wire::block_key) {
                        keys.insert(k);
                    }
                }

                let t_log = std::time::Instant::now();
                let (new_log, next_epoch) = create_new_generation_from_export(
                    &sid,
                    &state_dir,
                    &state_store,
                    frames,
                    keys.clone(),
                    Vec::new(),
                    carried_usage,
                    export_used,
                    None,
                    None,
                    upstream_meta,
                )
                .await?;
                let d_log = t_log.elapsed();
                tracing::info!(
                    sessionId = %sid,
                    total_ms = t_reactivate.elapsed().as_millis() as u64,
                    load_ms = d_load.as_millis() as u64,
                    export_ms = d_export.as_millis() as u64,
                    log_ms = d_log.as_millis() as u64,
                    frames = frame_count,
                    epoch = next_epoch,
                    "reactivated session"
                );

                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();

                {
                    let mut s = state_store.lock().await;
                    let sid_clone = sid.clone();
                    let conn_id_clone = conn_id.clone();
                    let stored_cwd_clone = stored_cwd.clone();
                    let load_reply_clone = load_reply.clone();
                    s.mutate(|st| {
                        st.orphan_conns.retain(|id| id != &conn_id_clone);
                        st.retired_epochs.remove(&sid_clone);
                        st.sessions.insert(
                            sid_clone,
                            crate::state::HeldSession {
                                conn_id: conn_id_clone,
                                cwd: stored_cwd_clone,
                                epoch: next_epoch,
                                last_conn_event_id: None,
                                pending: Vec::new(),
                                inflight: None,
                                last_active_unix: now,
                                init_result: Some(load_reply_clone),
                                client_prompts: raw_client_prompts,
                            },
                        );
                    })?;
                }

                let _ = std::fs::remove_file(
                    state_dir
                        .join("sessions")
                        .join(format!("{sid}.replies.jsonl")),
                );

                Ok(ReactivationData {
                    conn_id,
                    up_handle,
                    event_rx,
                    new_log,
                    next_epoch,
                    load_reply,
                    keys,
                    initial_events,
                    client_prompts: raw_client_prompts,
                })
            }
            .await;

            match result {
                Ok(data) => {
                    let _ = self_tx
                        .send(SessionMsg::ReactivationComplete {
                            token,
                            data: Box::new(data),
                        })
                        .await;
                    return;
                }
                Err(e) => {
                    tracing::warn!(
                        "run_reactivation_task for {sid} attempt {attempts} error: {e:#}"
                    );
                    if attempts >= max_attempts {
                        let _ = self_tx
                            .send(SessionMsg::ReactivationFailed {
                                token,
                                reason: format!(
                                    "reactivation failed after {attempts} attempts: {e:#}"
                                ),
                                permanent: true,
                            })
                            .await;
                        return;
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
            }
        }
    }

    /// Restored inflight delivery check used only at restart/boot time.
    /// Note: After a crash, honkd restarts much later, so goose has usually committed the user message.
    /// However, there is a residual race if honkd restarts within milliseconds of the prompt POST.
    async fn check_restored_inflight_delivery(&mut self) -> Vec<Action> {
        let Some(inf) = self.turn.inflight.as_ref() else {
            return vec![];
        };
        let n = inf.prompt_index;
        let expected_text = crate::rpc::extract_user_text(&inf.params);

        match export_prompt_lookup(&self.hub, &self.sid, n).await {
            Ok((prompts, total_prompts, base_idx)) => {
                let prompt_at_n = n.checked_sub(base_idx).and_then(|i| prompts.get(i));
                if total_prompts == n {
                    // Goose does not have prompt N; it was never received by goose before the crash.
                    return self.turn.interrupt("not_delivered");
                } else if total_prompts > n
                    && prompt_at_n.map(String::as_str) == Some(&expected_text)
                {
                    // Prompt N is present in export at the expected index: delivered!
                    if self.turn.client_prompts <= n {
                        self.turn.client_prompts = n + 1;
                        self.sync_inflight().await;
                    }

                    // Bound the "delivered" wait:
                    // If goose finished the turn or is idle, issue the steer probe to discover it.
                    // If goose is idle, it triggers gap rebuild and grace window synthesis.
                    self.gap_evidenced = true;
                    self.issue_steer_probe().await;
                    return vec![];
                } else {
                    // Out-of-contract: total_prompts > n but mismatch.
                    // Contract: honkd is the sole interactive ACP client for held upstream sessions.
                    // Prompts sent directly to goose by other clients bypassing honkd are out of contract.
                    // Safe side: we err toward NOT re-posting automatically to prevent duplicate or
                    // out-of-order execution. Finish the inflight with cancelled reason "delivery_unknown".
                    tracing::error!(
                        "Session {}: export prompt at index {n} ({:?}) does not match inflight expected text ({:?})",
                        self.sid,
                        prompt_at_n,
                        expected_text
                    );
                    return self.turn.interrupt("delivery_unknown");
                }
            }
            Err(e) => {
                tracing::warn!(
                    "failed to export session {} for inflight check: {e:#}",
                    self.sid
                );
            }
        }
        vec![]
    }

    async fn start_rebuild(&mut self) {
        if self.state == ActorState::Gone
            || self.state == ActorState::Rebuilding
            || self.reactivating
        {
            return;
        }
        self.state = ActorState::Rebuilding;
        self.live_turn_text = None;
        self.rebuilding_buffered_frames.clear();
        self.rebuild_token += 1;
        let token = self.rebuild_token;

        let hub = self.hub.clone();
        let sid = self.sid.clone();
        let self_tx = self.self_tx.clone();
        let resume_from = self.last_processed_session_id;

        tokio::spawn(async move {
            match hub
                .export_tail(&sid, crate::hub::INITIAL_EXPORT_MESSAGES)
                .await
            {
                Ok(export_val) => {
                    let export_used = honk_wire::export::export_used_tokens(&export_val);
                    let upstream_meta = export_val.upstream_meta();
                    let client_prompts = export_val
                        .client_prompt_count()
                        .unwrap_or_else(|| honk_wire::export::client_prompts(&export_val).len());
                    let frames = honk_wire::export::to_updates(&export_val, &sid);
                    let mut keys = HashSet::new();
                    for f in &frames {
                        if let Some(k) = f.pointer("/params/update").and_then(honk_wire::block_key)
                        {
                            keys.insert(k);
                        }
                    }
                    let permit = export_val.into_permit();
                    let _ = self_tx
                        .send(SessionMsg::Rebuilt {
                            token,
                            frames,
                            permit,
                            keys,
                            export_used,
                            resume_from,
                            client_prompts,
                            upstream_meta,
                        })
                        .await;
                }
                Err(e) => {
                    tracing::error!("rebuild export failed for {sid}: {e:#}");
                    let gone = honk_upstream::is_gone(&e);
                    let _ = self_tx
                        .send(SessionMsg::ReattachFailed {
                            gone,
                            error: e.to_string(),
                        })
                        .await;
                }
            }
        });
    }

    async fn on_rebuilt(
        &mut self,
        frames: Vec<Value>,
        keys: HashSet<honk_wire::BlockKey>,
        export_used: Option<u64>,
        resume_from: Option<u64>,
        client_prompts: usize,
        upstream_meta: crate::log::UpstreamPageMeta,
    ) {
        let carried_usage = crate::log::last_usage_frame(self.log.entries());
        let buffered = std::mem::take(&mut self.rebuilding_buffered_frames);
        let (new_log, _next_epoch) = match create_new_generation_from_export(
            &self.sid,
            &self.state_dir,
            &self.state_store,
            frames,
            keys.clone(),
            buffered,
            carried_usage,
            export_used,
            resume_from,
            self.last_processed_session_id,
            upstream_meta,
        )
        .await
        {
            Ok(res) => res,
            Err(e) => {
                tracing::error!("rebuild new generation failed for {}: {e:#}", self.sid);
                return;
            }
        };

        self.log = new_log;
        if let Some(u) = crate::log::last_usage_frame(self.log.entries())
            .and_then(|f| honk_wire::usage(f.pointer("/params/update")?))
        {
            self.last_usage = Some(u);
        }
        let _ = std::fs::remove_file(
            self.state_dir
                .join("sessions")
                .join(format!("{}.replies.jsonl", self.sid)),
        );
        self.last_processed_session_id = self.log.last_upstream_id();
        self.turn.client_prompts = client_prompts;
        self.sync_inflight().await;

        self.fan_out_reset_and_replay().await;

        self.suppressed_keys = keys;
        self.state = ActorState::Live;

        // Drain already-buffered events from the session stream before checking synthesis
        while let Ok(ev) = self.events.try_recv() {
            self.on_upstream(ev).await;
        }

        if self.gap_evidenced
            && let Some(inf) = self.turn.inflight.as_ref()
        {
            let upstream_id = inf.upstream_id.clone();
            let grace = self.gap_synthesis_grace;
            let self_tx = self.self_tx.clone();
            self.gap_synthesis_pending = true;
            tokio::spawn(async move {
                tokio::time::sleep(grace).await;
                let _ = self_tx
                    .send(SessionMsg::SynthesizeGapEndTurn { upstream_id })
                    .await;
            });
        }
        self.gap_evidenced = false;
        self.drain_queued_msgs().await;
    }

    async fn drain_queued_msgs(&mut self) {
        let msgs = std::mem::take(&mut self.queued_msgs);
        for m in msgs {
            Box::pin(self.on_msg(m)).await;
        }
        self.check_queued_mcp_launches();
    }

    pub fn prune_closed_internal_requests(&mut self) {
        self.pending_requests.retain(|_, req| {
            if let PendingTarget::Internal(reply) = &req.target {
                !reply.is_closed()
            } else {
                true
            }
        });
    }

    pub fn is_idle(&mut self) -> bool {
        self.prune_closed_internal_requests();
        self.viewers.is_empty()
            && self.turn.run.is_none()
            && self.turn.inflight.is_none()
            && self.turn.parked.is_empty()
            && self.pending_server_requests.is_empty()
            && self.pending_requests.is_empty()
            && self.queued_msgs.is_empty()
            && self.queued_mcp_launches.is_empty()
            && self.active_probe_id.is_none()
            && !self.gap_synthesis_pending
            && self.state == ActorState::Live
            && !self.rebuild_at_turn_end
            && !self.needs_rebuild
            && self.finalizing_waiters.is_empty()
            && !self.mcp_op_running
    }

    async fn evict(&mut self) -> bool {
        if !self.is_idle() {
            return false;
        }

        // Notify hub that eviction has begun for sid so concurrent activations wait
        let notify = self.hub.begin_eviction(&self.sid).await;

        // Remove from hub.sessions so no new triggers can acquire our tx
        self.hub.sessions.write().await.remove(&self.sid);

        // Check if a message arrived right before removal
        if let Ok(msg) = self.rx.try_recv() {
            self.hub.sessions.write().await.insert(
                self.sid.clone(),
                crate::hub::SessionHandle {
                    sid: self.sid.clone(),
                    conn_id: self.up.conn_id().to_string(),
                    tx: self.self_tx.clone(),
                },
            );
            self.hub.finish_eviction(&self.sid, notify).await;
            self.on_msg(msg).await;
            return false;
        }

        #[cfg(debug_assertions)]
        if let Ok(pause_str) = std::env::var("HONKD_TEST_PAUSE_EVICT_MS")
            && let Ok(ms) = pause_str.parse::<u64>()
        {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }

        let conn_id = self.up.conn_id().to_string();
        let sid = self.sid.clone();
        let epoch = self.log.epoch();

        // 1. Move connection to orphans
        {
            let mut s = self.state_store.lock().await;
            let _ = s.mutate(|st| {
                st.orphan_conns.push(conn_id.clone());
            });
        }

        // 2. DELETE
        let _ = self.up.delete().await;

        // 3. Remove orphan entry and session, record state.retired_epochs[sid]
        {
            let mut s = self.state_store.lock().await;
            let _ = s.mutate(|st| {
                st.orphan_conns.retain(|id| id != &conn_id);
                if let Some(held) = st.sessions.remove(&sid) {
                    st.retired_epochs.insert(sid.clone(), held.epoch);
                } else {
                    st.retired_epochs.insert(sid.clone(), epoch);
                }
            });
        }

        self.hub.finish_eviction(&self.sid, notify).await;
        self.state = ActorState::Gone;
        true
    }

    fn return_undelivered_to_hub(&mut self) {
        let mut undelivered = Vec::new();
        while let Ok(msg) = self.rx.try_recv() {
            undelivered.push(msg);
        }
        if undelivered.is_empty() {
            return;
        }

        let sid = self.sid.clone();
        let hub = self.hub.clone();
        tokio::spawn(async move {
            tracing::warn!(
                "Session {sid} exiting; re-dispatching {} undelivered msg(s) in order",
                undelivered.len()
            );
            match hub.get_or_activate_session(&sid).await {
                Ok(handle) => {
                    for msg in undelivered {
                        let _ = handle.tx.send(msg).await;
                    }
                }
                Err(e) => {
                    for msg in undelivered {
                        match msg {
                            SessionMsg::Prompt { viewer, id, .. }
                            | SessionMsg::Steer { viewer, id, .. }
                            | SessionMsg::Forward { viewer, id, .. }
                            | SessionMsg::ModelList { viewer, id, .. }
                            | SessionMsg::HistoryPage { viewer, id, .. }
                            | SessionMsg::McpOp { viewer, id, .. }
                            | SessionMsg::Revert { viewer, id, .. } => {
                                let err_frame =
                                    crate::rpc::error(id, e.code, e.message.clone(), None);
                                let _ = viewer.send_frame(axum::extract::ws::Message::Text(
                                    err_frame.to_string().into(),
                                ));
                            }
                            SessionMsg::Attach { viewer, .. } => {
                                let err_frame =
                                    crate::rpc::error(Value::Null, e.code, e.message.clone(), None);
                                let _ = viewer.send_frame(axum::extract::ws::Message::Text(
                                    err_frame.to_string().into(),
                                ));
                            }
                            SessionMsg::McpOpDone {
                                target, outcome, ..
                            } => {
                                target.deliver(outcome);
                            }
                            SessionMsg::McpLaunch { reply, .. } => {
                                let _ = reply.send(Err(crate::mcp::ops::OpError {
                                    code: e.code as i32,
                                    message: e.message.clone(),
                                }));
                            }
                            SessionMsg::McpSelfOp { reply, .. } => {
                                let _ = reply.send(Err(crate::mcp::ops::OpError {
                                    code: e.code as i32,
                                    message: e.message.clone(),
                                }));
                            }
                            _ => {}
                        }
                    }
                }
            }
        });
    }

    async fn sync_inflight(&self) {
        let target = self.turn.to_persisted();
        let client_prompts = self.turn.client_prompts;
        let sid = &self.sid;
        let mut s = self.state_store.lock().await;
        if let Some(h) = s.sessions.get(sid)
            && h.inflight == target
            && h.client_prompts == client_prompts
        {
            return;
        }
        let _ = s.mutate(|st| {
            if let Some(h) = st.sessions.get_mut(sid) {
                h.inflight = target;
                h.client_prompts = client_prompts;
            }
        });
    }

    fn send_to_viewer(&mut self, viewer_id: ViewerId, frame: Value) -> bool {
        self.send_msg_to_viewer(
            viewer_id,
            axum::extract::ws::Message::Text(frame.to_string().into()),
        )
    }

    fn send_msg_to_viewer(&mut self, viewer_id: ViewerId, msg: axum::extract::ws::Message) -> bool {
        if let Some(info) = self.viewers.get(&viewer_id) {
            if !info.tx.send_frame(msg) {
                self.viewers.remove(&viewer_id);
                return false;
            }
            true
        } else {
            false
        }
    }

    fn fan_out_legacy(&mut self, frame: &Value) {
        let legacy_vids: Vec<ViewerId> = self
            .viewers
            .iter()
            .filter_map(|(vid, info)| (!info.is_honk_aware).then_some(*vid))
            .collect();
        for vid in legacy_vids {
            self.send_to_viewer(vid, frame.clone());
        }
    }

    async fn on_upstream(&mut self, ev: Event) {
        let (key, frame, id_opt) = match ev {
            Event::Frame(key, frame, id_opt) => (key, frame, id_opt),
            Event::StreamEnded { key, error } => {
                tracing::warn!(
                    "Session {} stream ended: key={key:?}, error={error:?}",
                    self.sid
                );
                if self.state == ActorState::Live
                    || (self.state == ActorState::Rebuilding && !self.reactivating)
                {
                    self.trigger_reattach().await;
                }
                return;
            }
        };

        // 1. Dedupe
        if let Some(id) = id_opt {
            match &key {
                StreamKey::Session(_) => {
                    if let Some(last) = self.last_processed_session_id
                        && id <= last
                    {
                        return;
                    }
                }
                StreamKey::Conn => {
                    if let Some(last) = self.last_processed_conn_id
                        && id <= last
                    {
                        return;
                    }
                }
            }
        }

        // 2. Process
        let is_session_stream = matches!(&key, StreamKey::Session(_));
        let kind = crate::rpc::kind(&frame);

        if is_session_stream
            && frame.get("method").and_then(Value::as_str) == Some("session/update")
            && let Some(u) = frame.pointer("/params/update").and_then(honk_wire::usage)
        {
            self.last_usage = Some(u);
        }

        let block_k = if is_session_stream {
            frame
                .pointer("/params/update")
                .and_then(honk_wire::block_key)
        } else {
            None
        };
        let is_suppressed = block_k
            .as_ref()
            .is_some_and(|k| self.suppressed_keys.contains(k));

        if self.state == ActorState::Rebuilding
            && is_session_stream
            && kind == crate::rpc::Kind::Notification
        {
            self.live_turn_text = None;
            if let Some(update) = frame.pointer("/params/update") {
                if update.get("sessionUpdate").and_then(Value::as_str) == Some("user_message_chunk")
                    && let Some(msg_id) = update
                        .get("messageId")
                        .or_else(|| update.pointer("/_meta/goose/messageId"))
                        .and_then(Value::as_str)
                {
                    self.turn.on_user_message(msg_id);
                    if self.turn.current_prompt_msg_id() == Some(msg_id) {
                        if let Some(id) = id_opt {
                            let _ = self.log.mark_processed(id);
                            self.last_processed_session_id = Some(id);
                        }
                        return;
                    }
                }

                if update.get("sessionUpdate").and_then(Value::as_str)
                    == Some("config_option_update")
                    && let Some(config_options) =
                        update.get("configOptions").and_then(Value::as_array)
                {
                    self.update_config_options(config_options).await;
                }

                if let Some(run_opt) = honk_wire::run_state(update) {
                    if run_opt.is_some() {
                        self.record_turn_outcome(crate::turn::TurnOutcome::Clean, None)
                            .await;
                    }
                    let actions = self.turn.on_run_state(run_opt, &mut self.ids);
                    self.execute_actions(actions).await;
                }
            }

            let mut legacy_frame = frame.clone();
            crate::rpc::strip_honk_meta(&mut legacy_frame);
            self.fan_out_legacy(&legacy_frame);

            self.rebuilding_buffered_frames.push((id_opt, frame));
            if let Some(id) = id_opt {
                self.last_processed_session_id = Some(id);
            }
            return;
        }

        if is_session_stream {
            if let Some(update) = frame.pointer("/params/update") {
                if let Some(acc) = self.live_turn_text.as_mut() {
                    acc.push_update(update);
                }

                // If user_message_chunk, notify turn core of live user message
                if update.get("sessionUpdate").and_then(Value::as_str) == Some("user_message_chunk")
                    && let Some(msg_id) = update
                        .get("messageId")
                        .or_else(|| update.pointer("/_meta/goose/messageId"))
                        .and_then(Value::as_str)
                {
                    self.turn.on_user_message(msg_id);
                }

                if update.get("sessionUpdate").and_then(Value::as_str)
                    == Some("config_option_update")
                    && let Some(config_options) =
                        update.get("configOptions").and_then(Value::as_array)
                {
                    self.update_config_options(config_options).await;
                }

                if let Some(run_opt) = honk_wire::run_state(update) {
                    if run_opt.is_some() {
                        self.ambiguous_check_token += 1;
                        self.record_turn_outcome(crate::turn::TurnOutcome::Clean, None)
                            .await;
                    }
                    let actions = self.turn.on_run_state(run_opt.clone(), &mut self.ids);
                    self.execute_actions(actions).await;

                    if run_opt.is_none() {
                        self.suppressed_keys.clear();

                        if self.rebuild_at_turn_end {
                            self.rebuild_at_turn_end = false;
                            self.start_rebuild().await;
                        }
                    }
                }
            } else if kind == crate::rpc::Kind::Response {
                let is_probe_response = self.active_probe_id.as_ref().is_some_and(|pid| {
                    honk_upstream::rpc_id_matches(
                        &json!(pid),
                        frame.get("id").unwrap_or(&Value::Null),
                    )
                });

                if is_probe_response {
                    self.active_probe_id = None;

                    let is_idle = frame.pointer("/error/data").and_then(Value::as_str)
                        == Some("no active run to steer")
                        || frame
                            .pointer("/error/message")
                            .and_then(Value::as_str)
                            .is_some_and(|m| m.contains("no active run to steer"));

                    let actual_run_id = frame
                        .pointer("/error/data/actualRunId")
                        .and_then(Value::as_str);

                    if let Some(run_id) = actual_run_id {
                        // Case (a): Turn is still running live on goose!
                        if let Some(inf) = self.turn.inflight.as_mut() {
                            inf.run_id = Some(run_id.to_string());
                        }
                        // If we were checking an ambiguous inflight prompt: DELIVERED!
                        let delivered_info = if let Some(inf) = self.turn.inflight.as_mut()
                            && !inf.announced
                        {
                            tracing::info!(
                                "Session {}: ambiguous prompt {} confirmed delivered via probe actualRunId `{run_id}`",
                                self.sid,
                                inf.upstream_id
                            );
                            inf.announced = true;
                            Some((
                                inf.prompt_index,
                                inf.params.clone(),
                                inf.owners.first().cloned(),
                                inf.upstream_id.clone(),
                            ))
                        } else {
                            None
                        };
                        if let Some((n, params, owner_opt, up_id)) = delivered_info {
                            self.ambiguous_check_token += 1;
                            if self.turn.client_prompts <= n {
                                self.turn.client_prompts = n + 1;
                            }
                            if let Some(owner) = owner_opt {
                                let synth_action = Action::SynthUser {
                                    params,
                                    owner,
                                    upstream_id: Some(up_id),
                                };
                                self.execute_actions(vec![synth_action]).await;
                            }
                        }
                        self.sync_inflight().await;
                        // The run's start frame was missed; this is where it
                        // starts for honkd, so the same clear applies.
                        self.record_turn_outcome(crate::turn::TurnOutcome::Clean, None)
                            .await;
                        self.turn.run = Some(run_id.to_string());
                        self.sync_running();
                        self.rebuild_at_turn_end = true;
                    } else if is_idle {
                        if self.gap_evidenced {
                            // Case (b): Turn ended inside the gap, or session is idle after evidenced delivery!
                            self.turn.run = None;
                            self.sync_running();
                            self.start_rebuild().await;
                        } else if let Some(inf) = self.turn.inflight.as_ref()
                            && !inf.announced
                        {
                            let up_id = inf.upstream_id.clone();
                            self.maybe_finish_ambiguous_not_delivered(&up_id).await;
                        }
                    }
                } else {
                    // Check if this is a response to pending steer or forward
                    let found_pending = self
                        .pending_requests
                        .keys()
                        .find(|k| {
                            honk_upstream::rpc_id_matches(
                                &json!(k),
                                frame.get("id").unwrap_or(&Value::Null),
                            )
                        })
                        .cloned();

                    if let Some(up_id) = found_pending {
                        let pending = self.pending_requests.remove(&up_id).unwrap();
                        match pending.target {
                            PendingTarget::Viewer {
                                viewer_id,
                                downstream_id,
                                is_steer,
                                raw_extension_op,
                            } => {
                                let mut resp = frame.clone();
                                resp["id"] = downstream_id;

                                if is_steer
                                    && let Some(msg_id) =
                                        frame.pointer("/result/messageId").and_then(Value::as_str)
                                {
                                    let actions =
                                        self.turn.on_steer_ok(msg_id.to_string(), viewer_id);
                                    self.execute_actions(actions).await;
                                }

                                self.send_to_viewer(viewer_id, resp);

                                if raw_extension_op && frame.get("error").is_none() {
                                    let viewers: Vec<ViewerId> = self
                                        .viewers
                                        .iter()
                                        .filter_map(|(vid, info)| {
                                            info.is_honk_aware.then_some(*vid)
                                        })
                                        .collect();
                                    for vid in viewers {
                                        let origin = if vid == viewer_id { "you" } else { "other" };
                                        let notif = json!({
                                            "jsonrpc": "2.0",
                                            "method": "_honk/mcp_changed",
                                            "params": {
                                                "sessionId": self.sid,
                                                "origin": origin,
                                            }
                                        });
                                        self.send_to_viewer(vid, notif);
                                    }
                                }
                            }
                            PendingTarget::Internal(reply) => {
                                if let Some(err) = frame.get("error") {
                                    let msg = err
                                        .get("message")
                                        .and_then(Value::as_str)
                                        .unwrap_or("upstream request failed");
                                    let raw_msg = match err.get("data") {
                                        Some(Value::String(s)) => format!("{msg}: {s}"),
                                        Some(other) if !other.is_null() => {
                                            format!("{msg}: {other}")
                                        }
                                        _ => msg.to_string(),
                                    };
                                    let redactor = honk_upstream::Redactor::from_env();
                                    let redacted = redactor.redact_string(&raw_msg);
                                    let _ = reply.send(Err(redacted));
                                } else {
                                    let res = frame.get("result").cloned().unwrap_or(Value::Null);
                                    let _ = reply.send(Ok(res));
                                }
                            }
                        }
                    } else {
                        // Check if response to inflight prompt
                        let is_inflight_reply = self.turn.inflight.as_ref().is_some_and(|inf| {
                            honk_upstream::rpc_id_matches(
                                &json!(inf.upstream_id),
                                frame.get("id").unwrap_or(&Value::Null),
                            )
                        });

                        if is_inflight_reply {
                            self.ambiguous_check_token += 1;
                            let inf = self.turn.inflight.as_ref().unwrap();
                            let upstream_id = inf.upstream_id.clone();
                            let user_text = crate::rpc::extract_user_text(&inf.params);
                            let prompt_index = inf.prompt_index;
                            let sidecar_path = self
                                .state_dir
                                .join("sessions")
                                .join(format!("{}.replies.jsonl", self.sid));
                            let _ = append_reply_sidecar(
                                &sidecar_path,
                                &upstream_id,
                                &frame,
                                Some(&user_text),
                                Some(prompt_index),
                            );

                            let actions =
                                self.turn
                                    .on_prompt_reply(&upstream_id, &frame, &mut self.ids);
                            self.gap_synthesis_pending = false;
                            self.execute_actions(actions).await;
                        } else {
                            let up_id_opt = frame
                                .get("id")
                                .and_then(Value::as_str)
                                .or_else(|| frame.pointer("/id").and_then(Value::as_str));

                            if let Some(id_str) = up_id_opt
                                && self.synthesized_replies.contains(id_str)
                            {
                                // The real prompt reply arrived AFTER synthesis grace window expired.
                                // Documented residual: requires >grace delay in goose's usage updates.
                                // Record real reply in replies sidecar and log a warning; do not double-reply.
                                tracing::warn!(
                                    "Session {}: real prompt reply arrived after synthesis for id: {id_str}",
                                    self.sid
                                );
                                let sidecar_path = self
                                    .state_dir
                                    .join("sessions")
                                    .join(format!("{}.replies.jsonl", self.sid));
                                let _ =
                                    append_reply_sidecar(&sidecar_path, id_str, &frame, None, None);
                            } else {
                                // Unmatched upstream response -> warn with upstream id only
                                let id_disp = frame
                                    .get("id")
                                    .map(|v| v.to_string())
                                    .unwrap_or_else(|| "null".into());
                                tracing::warn!("unmatched upstream response for id: {id_disp}");
                            }
                        }
                    }
                }
            } else if kind == crate::rpc::Kind::Request {
                // Server request (e.g. request_permission) -> forward to viewers
                self.on_server_request(frame.clone(), id_opt).await;
            }
        }

        let is_echo = is_session_stream
            && kind == crate::rpc::Kind::Notification
            && frame
                .pointer("/params/update")
                .and_then(|u| {
                    if u.get("sessionUpdate").and_then(Value::as_str) == Some("user_message_chunk")
                    {
                        u.get("messageId")
                            .or_else(|| u.pointer("/_meta/goose/messageId"))
                            .and_then(Value::as_str)
                    } else {
                        None
                    }
                })
                .is_some_and(|msg_id| self.turn.current_prompt_msg_id() == Some(msg_id));

        // 3. Record & 4. Fan out stamped frame
        if is_session_stream {
            if kind == crate::rpc::Kind::Notification {
                if is_echo {
                    if let Some(id) = id_opt {
                        let _ = self.log.mark_processed(id);
                    }
                } else if is_suppressed {
                    if let Some(id) = id_opt {
                        let _ = self.log.mark_processed(id);
                    }
                    let mut legacy_frame = frame.clone();
                    crate::rpc::strip_honk_meta(&mut legacy_frame);
                    self.fan_out_legacy(&legacy_frame);
                } else {
                    let stamped = match self.log.append(vec![(id_opt, frame)]) {
                        Ok(mut frames) => frames.pop(),
                        Err(e) => {
                            tracing::error!("failed to append frame to session log: {e:#}");
                            None
                        }
                    };
                    if let Some(frame) = stamped {
                        self.fan_out_stamped(&frame, false);
                    }
                }
            } else if let Some(id) = id_opt {
                let _ = self.log.mark_processed(id);
            }
            if let Some(id) = id_opt {
                self.last_processed_session_id = Some(id);
            }
        } else {
            // Conn stream
            if let Some(id) = id_opt {
                self.last_processed_conn_id = Some(id);
                let sid = self.sid.clone();
                let mut s = self.state_store.lock().await;
                let _ = s.mutate(|st| {
                    if let Some(h) = st.sessions.get_mut(&sid) {
                        h.last_conn_event_id = Some(id);
                    }
                });
            }
        }
    }

    async fn update_config_options(&mut self, config_options: &[Value]) {
        let opts_val = Value::Array(config_options.to_vec());
        if let Some(obj) = self.init_result.as_object_mut() {
            obj.insert("configOptions".to_string(), opts_val.clone());
        } else {
            self.init_result = json!({ "configOptions": opts_val.clone() });
        }
        let sid = self.sid.clone();
        let mut s = self.state_store.lock().await;
        if !s.sessions.contains_key(&sid) {
            return;
        }
        if let Err(e) = s.mutate(|st| {
            if let Some(h) = st.sessions.get_mut(&sid) {
                if let Some(ref mut ir) = h.init_result {
                    if let Some(obj) = ir.as_object_mut() {
                        obj.insert("configOptions".to_string(), opts_val);
                    } else {
                        *ir = json!({ "configOptions": opts_val });
                    }
                } else {
                    h.init_result = Some(json!({ "configOptions": opts_val }));
                }
            }
        }) {
            tracing::error!("Session {sid}: failed to persist configOptions: {e:#}");
        }
    }

    /// Records or clears the session's turn error. A clear writes state only
    /// when there is an entry, so clean turns cost no extra save.
    async fn record_turn_outcome(
        &mut self,
        outcome: crate::turn::TurnOutcome,
        failure_log: Option<(&str, &str, &Reply)>,
    ) {
        let sid = self.sid.clone();
        if let crate::turn::TurnOutcome::Failed {
            ref kind,
            ref message,
        } = outcome
        {
            let redactor = Redactor::from_env();
            let (upstream_id, method, raw_error) = match failure_log {
                Some((up_id, method, body)) => (
                    up_id,
                    method,
                    crate::turn::raw_turn_error_with_redactor(body, |v| redactor.apply(v)),
                ),
                None => ("-", "session/prompt", String::new()),
            };
            let redacted_msg = crate::turn::capped(redactor.redact_string(message));
            tracing::warn!(
                sid = %sid,
                kind = %kind,
                error_message = %redacted_msg,
                upstream_id = %upstream_id,
                method = %method,
                raw_error = %raw_error,
                "Session {sid}: turn failed (kind={kind} upstream_id={upstream_id} method={method}): {redacted_msg}"
            );
        }
        let mut failed_frame: Option<Value> = None;
        let res = {
            let mut s = self.state_store.lock().await;
            match outcome {
                crate::turn::TurnOutcome::Clean => {
                    if !s.turn_errors.contains_key(&sid) {
                        return;
                    }
                    s.mutate(|st| {
                        st.turn_errors.remove(&sid);
                    })
                }
                crate::turn::TurnOutcome::Failed { kind, message } => {
                    let at_unix = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs();
                    let redactor = Redactor::from_env();
                    let redacted_msg = crate::turn::capped(redactor.redact_string(&message));
                    failed_frame = Some(json!({
                        "jsonrpc": "2.0",
                        "method": honk_wire::method::TURN_ERROR,
                        "params": {
                            "sessionId": sid,
                            "kind": kind,
                            "message": redacted_msg,
                            "at": at_unix,
                        }
                    }));
                    s.mutate(|st| {
                        st.turn_errors.insert(
                            sid.clone(),
                            crate::state::TurnErrorRecord {
                                kind,
                                message,
                                at_unix,
                            },
                        );
                    })
                }
            }
        };
        if let Err(e) = res {
            tracing::warn!("Session {sid}: failed to persist turn error state: {e:#}");
        }
        if let Some(frame) = failed_frame {
            match self.log.append(vec![(None, frame)]) {
                Ok(mut stamped) => {
                    if let Some(f) = stamped.pop() {
                        self.fan_out_stamped(&f, true);
                    }
                }
                Err(e) => {
                    tracing::warn!("Session {sid}: failed to log _honk/turn_error: {e:#}");
                }
            }
        }
    }

    async fn listed_turn_error_json(&self) -> Value {
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let s = self.state_store.lock().await;
        match s.listed_turn_error(&self.sid, now_unix) {
            Some(e) => json!({
                "kind": e.kind,
                "message": e.message,
                "at": e.at_unix,
            }),
            None => Value::Null,
        }
    }

    async fn execute_actions(&mut self, actions: Vec<Action>) {
        let mut queue = std::collections::VecDeque::from(actions);
        while let Some(action) = queue.pop_front() {
            // In actor order, before a Result reply's export: a parked turn's
            // inline failure must not be overwritten by the earlier turn's
            // late clean reply.
            if let Action::Reply {
                body,
                turn,
                prompt_index,
                upstream_id,
                ..
            } = &action
                && let Some(outcome) = crate::turn::turn_outcome(body, turn.as_ref(), *prompt_index)
            {
                let up_id = upstream_id
                    .as_deref()
                    .or_else(|| turn.as_ref().map(|t| t.upstream_id.as_str()))
                    .unwrap_or("-");
                let failure_log = matches!(outcome, crate::turn::TurnOutcome::Failed { .. })
                    .then_some((up_id, "session/prompt", body));
                self.record_turn_outcome(outcome, failure_log).await;
            }
            match action {
                Action::SendPrompt {
                    upstream_id,
                    params,
                } => {
                    self.live_turn_text = Some(LiveTurnText::new(upstream_id.clone()));
                    let sid = self.sid.clone();

                    if let Some(inf) = self.turn.inflight.as_ref() {
                        let persisted = inf.to_persisted();
                        let client_prompts = self.turn.client_prompts;
                        let mutate_res = {
                            let mut s = self.state_store.lock().await;
                            s.mutate(|st| {
                                if let Some(h) = st.sessions.get_mut(&sid) {
                                    h.inflight = Some(persisted.clone());
                                    h.client_prompts = client_prompts;
                                }
                                for crid in &persisted.client_req_ids {
                                    st.ledger.insert(
                                        crid.clone(),
                                        crate::state::LedgerEntry::InFlight {
                                            session: sid.clone(),
                                            upstream_id: upstream_id.clone(),
                                        },
                                    );
                                }
                            })
                        };
                        if let Err(e) = mutate_res {
                            tracing::error!(
                                "Session {}: failed to persist inflight before POST: {e:#}",
                                sid
                            );
                        }
                    }

                    // Any new prompt (human, swarm, wake, injected, /compact) ends the /redo chain.
                    {
                        let mut s = self.state_store.lock().await;
                        if s.state().redo_batches.contains_key(&sid)
                            || s.state().redo_tail_id.contains_key(&sid)
                        {
                            let _ = s.mutate(|st| {
                                st.redo_batches.remove(&sid);
                                st.redo_tail_id.remove(&sid);
                            });
                        }
                    }

                    #[cfg(any(test, debug_assertions))]
                    if std::env::var("HONKD_TEST_CRASH_BEFORE_POST").as_deref() == Ok("1") {
                        std::process::abort();
                    }

                    let mut clean_params = params;
                    crate::rpc::strip_honk_meta(&mut clean_params);

                    // Awaited INLINE on handle (no tokio::spawn)
                    if let Err(e) = self
                        .up
                        .request_with_id(
                            json!(upstream_id),
                            "session/prompt",
                            clean_params,
                            Some(&self.sid),
                        )
                        .await
                    {
                        let failure = classify_prompt_post_error(&e);
                        match failure {
                            PromptPostFailure::Gone => {
                                Box::pin(self.handle_gone()).await;
                            }
                            PromptPostFailure::CertainlyNotStarted => {
                                // 4xx/5xx rejection from goose, or connect error before sending.
                                // Prompt was certainly not started -> remove ledger entry and clear inflight.
                                let failed_inf =
                                    self.turn.inflight.as_ref().map(|i| i.to_persisted());
                                let mutate_res = {
                                    let mut s = self.state_store.lock().await;
                                    s.mutate(|st| {
                                        if let Some(h) = st.sessions.get_mut(&sid) {
                                            h.inflight = None;
                                        }
                                        if let Some(inf) = &failed_inf {
                                            for crid in &inf.client_req_ids {
                                                st.ledger.remove(crid);
                                            }
                                        }
                                    })
                                };
                                if let Err(e) = mutate_res {
                                    tracing::error!(
                                        "Session {}: failed to clear inflight after prompt POST error: {e:#}",
                                        sid
                                    );
                                }

                                let err_val = json!({
                                    "code": -32603,
                                    "message": format!("Prompt POST failed: {e:#}"),
                                });
                                let fail_actions = self.turn.on_prompt_send_failed(
                                    &upstream_id,
                                    err_val,
                                    &mut self.ids,
                                );
                                for a in fail_actions.into_iter().rev() {
                                    queue.push_front(a);
                                }
                            }
                            PromptPostFailure::Ambiguous => {
                                tracing::warn!(
                                    "Session {}: ambiguous prompt POST failure for {upstream_id} ({e:#}); scheduling conservative bounded polling",
                                    sid
                                );
                                self.ambiguous_check_token += 1;
                                let token = self.ambiguous_check_token;
                                self.ambiguous_window_expired = false;
                                self.ambiguous_export_in_flight = false;

                                let total_secs =
                                    self.hub.args.ambiguous_inflight_timeout_secs.max(1);
                                let total_duration = Duration::from_secs(total_secs);
                                let ratios =
                                    [2.0 / 30.0, 5.0 / 30.0, 10.0 / 30.0, 20.0 / 30.0, 1.0];
                                let targets: Vec<Duration> =
                                    ratios.iter().map(|&r| total_duration.mul_f64(r)).collect();

                                let self_tx = self.self_tx.clone();
                                let up_id = upstream_id.clone();
                                tokio::spawn(async move {
                                    let mut prev = Duration::ZERO;
                                    let n = targets.len();
                                    for (i, &target) in targets.iter().enumerate() {
                                        let delay = target.saturating_sub(prev);
                                        prev = target;
                                        tokio::time::sleep(delay).await;
                                        let is_last = i + 1 == n;
                                        if self_tx
                                            .send(SessionMsg::AmbiguousCheckPoll {
                                                token,
                                                upstream_id: up_id.clone(),
                                                is_last,
                                            })
                                            .await
                                            .is_err()
                                        {
                                            break;
                                        }
                                    }
                                });
                            }
                        }
                    }
                }
                Action::SendCancel => {
                    // Awaited INLINE
                    let _ = self
                        .up
                        .notify(
                            "session/cancel",
                            json!({ "sessionId": self.sid }),
                            Some(&self.sid),
                        )
                        .await;
                }
                Action::SynthUser {
                    params,
                    owner,
                    upstream_id,
                } => {
                    if let Some(ref uid) = upstream_id
                        && self.last_started_upstream.as_deref() != Some(uid.as_str())
                    {
                        self.last_started_upstream = Some(uid.clone());
                        if let Some(hook) = &self.hub.turn_hook {
                            let meta = self
                                .turn
                                .inflight
                                .as_ref()
                                .filter(|inf| &inf.upstream_id == uid)
                                .map(|inf| inf.to_turn_meta(None, None))
                                .unwrap_or_else(|| TurnMeta {
                                    upstream_id: uid.clone(),
                                    client_req_ids: owner
                                        .client_req_id
                                        .clone()
                                        .into_iter()
                                        .collect(),
                                    prompt_text: crate::rpc::extract_user_text(&params),
                                    run_id: self.turn.run.clone(),
                                    honk_reason: None,
                                    cancel_reason: None,
                                });
                            let now_ms = now_ms();
                            hook.emit(TurnEvent::started(&self.sid, &meta, now_ms));
                        }
                    }

                    let user_text = crate::rpc::extract_user_text(&params);
                    let crid = owner.client_req_id.clone();
                    let msg_id = params
                        .pointer("/_meta/goose/messageId")
                        .and_then(Value::as_str)
                        .map(String::from)
                        .unwrap_or_else(|| {
                            crid.as_ref()
                                .map(|c| format!("synth_{c}"))
                                .unwrap_or_else(|| format!("synth_{}", self.ids.next()))
                        });
                    let now_secs = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_secs() as i64)
                        .unwrap_or(0);
                    let mut meta = json!({
                        "goose": {
                            "created": now_secs
                        }
                    });
                    if let Some(cid) = crid {
                        meta["honk"] = json!({
                            "source": {
                                "client_req_id": cid
                            }
                        });
                    }
                    let synth_frame = json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": self.sid,
                            "update": {
                                "sessionUpdate": "user_message_chunk",
                                "messageId": msg_id,
                                "content": {
                                    "type": "text",
                                    "text": user_text,
                                },
                                "_meta": meta,
                            }
                        }
                    });

                    // Record first -> fan out stamped entry
                    let stamped = match self.log.append(vec![(None, synth_frame.clone())]) {
                        Ok(mut frames) => frames.pop(),
                        Err(_) => None,
                    };
                    if let Some(frame) = stamped {
                        self.fan_out_stamped(&frame, true); // honk-aware only
                    }
                }
                Action::Reply {
                    owners,
                    body,
                    user_text,
                    prompt_index,
                    turn,
                    upstream_id,
                } => {
                    let live_text =
                        if self.live_turn_text.as_ref().is_some_and(|acc| {
                            upstream_id.as_deref() == Some(acc.upstream_id.as_str())
                        }) {
                            self.live_turn_text.take().map(LiveTurnText::finish)
                        } else {
                            None
                        };
                    match body {
                        Reply::Error(err) => {
                            self.handle_reply_text(owners, Reply::Error(err), None, turn)
                                .await;
                        }
                        Reply::Result(result_val) => {
                            if user_text.is_none() {
                                self.handle_reply_text(
                                    owners,
                                    Reply::Result(result_val),
                                    None,
                                    turn,
                                )
                                .await;
                            } else if let Some(text) = live_text {
                                // Clean live turn: we observed every streamed agent_message_chunk
                                // from SendPrompt through Reply, so no full-session export is needed.
                                let test_delay_ms = std::env::var("HONKD_TEST_EXPORT_DELAY_MS")
                                    .ok()
                                    .and_then(|s| s.parse::<u64>().ok());
                                if let Some(ms) = test_delay_ms {
                                    for o in &owners {
                                        if let Some(crid) = &o.client_req_id {
                                            self.finalizing_waiters
                                                .entry(crid.clone())
                                                .or_default();
                                        }
                                    }
                                    let self_tx = self.self_tx.clone();
                                    tokio::spawn(async move {
                                        tokio::time::sleep(Duration::from_millis(ms)).await;
                                        let _ = self_tx
                                            .send(SessionMsg::ReplyText {
                                                owners,
                                                body: Reply::Result(result_val),
                                                text: Some(text),
                                                turn,
                                            })
                                            .await;
                                    });
                                } else {
                                    self.handle_reply_text(
                                        owners,
                                        Reply::Result(result_val),
                                        Some(text),
                                        turn,
                                    )
                                    .await;
                                }
                            } else {
                                // Incomplete live observation (e.g. mid-turn honkd restart,
                                // gap/reconnect, or synthesized gap end_turn): fall back to
                                // session export. If export fails or times out, text stays None
                                // (omitted on the wire, distinct from Some("")).
                                for o in &owners {
                                    if let Some(crid) = &o.client_req_id {
                                        self.finalizing_waiters.entry(crid.clone()).or_default();
                                    }
                                }
                                let hub = self.hub.clone();
                                let sid = self.sid.clone();
                                let self_tx = self.self_tx.clone();
                                tokio::spawn(async move {
                                    // Test hook: test-controlled delay before export task to simulate kill between reply and export
                                    if let Ok(delay_str) =
                                        std::env::var("HONKD_TEST_EXPORT_DELAY_MS")
                                        && let Ok(ms) = delay_str.parse::<u64>()
                                    {
                                        tokio::time::sleep(Duration::from_millis(ms)).await;
                                    }
                                    let u_text = user_text.as_deref().unwrap_or("");
                                    let text = match hub
                                        .export_tail(&sid, crate::hub::INITIAL_EXPORT_MESSAGES)
                                        .await
                                    {
                                        Ok(exp) => {
                                            let has_more = exp.has_more();
                                            let tail_text = if !has_more {
                                                prompt_index
                                                    .and_then(|idx| {
                                                        honk_wire::export::turn_text_at_index(
                                                            &exp, idx, u_text,
                                                        )
                                                    })
                                                    .or_else(|| {
                                                        honk_wire::export::turn_text(&exp, u_text)
                                                    })
                                            } else if let Some(idx) = prompt_index {
                                                exp.client_prompt_count().and_then(|total| {
                                                    let tail_len =
                                                        honk_wire::export::client_prompts(&exp)
                                                            .len();
                                                    let base = total.saturating_sub(tail_len);
                                                    let local = idx.checked_sub(base)?;
                                                    honk_wire::export::turn_text_at_index(
                                                        &exp, local, u_text,
                                                    )
                                                })
                                            } else {
                                                honk_wire::export::turn_text(&exp, u_text)
                                            };
                                            if tail_text.is_none() && has_more {
                                                drop(exp);
                                                match hub.export(&sid).await {
                                                    Ok(full_exp) => prompt_index
                                                        .and_then(|idx| {
                                                            honk_wire::export::turn_text_at_index(
                                                                &full_exp, idx, u_text,
                                                            )
                                                        })
                                                        .or_else(|| {
                                                            honk_wire::export::turn_text(
                                                                &full_exp, u_text,
                                                            )
                                                        }),
                                                    Err(e) => {
                                                        tracing::warn!(
                                                            "failed to full-export session {sid} for turn_text: {e:#}"
                                                        );
                                                        None
                                                    }
                                                }
                                            } else {
                                                tail_text
                                            }
                                        }
                                        Err(e) => {
                                            tracing::warn!(
                                                "failed to export session {sid} for turn_text: {e:#}"
                                            );
                                            None
                                        }
                                    };
                                    let _ = self_tx
                                        .send(SessionMsg::ReplyText {
                                            owners,
                                            body: Reply::Result(result_val),
                                            text,
                                            turn,
                                        })
                                        .await;
                                });
                            }
                        }
                    }
                }
                Action::NotifySteerUnconsumed { viewer, message_id } => {
                    if let Some(info) = self.viewers.get(&viewer) {
                        if info.is_honk_aware {
                            let notify_frame = json!({
                                "jsonrpc": "2.0",
                                "method": "_honk/steer_unconsumed",
                                "params": {
                                    "sessionId": self.sid,
                                    "messageId": message_id,
                                }
                            });
                            self.send_to_viewer(viewer, notify_frame);
                        } else {
                            tracing::warn!(
                                "Session {}: unconsumed steer {message_id} for legacy viewer {viewer}",
                                self.sid
                            );
                        }
                    } else {
                        tracing::warn!(
                            "Session {}: unconsumed steer {message_id} for disconnected viewer {viewer}",
                            self.sid
                        );
                    }
                }
            }
        }

        self.sync_inflight().await;
        self.sync_running();
    }

    fn queue_msg(&mut self, viewer_id: ViewerId, id: Value, msg: SessionMsg) {
        if self.queued_msgs.len() >= 1024 {
            let err = crate::rpc::error(id, -32603, "Session message queue full", None);
            self.send_to_viewer(viewer_id, err);
        } else {
            self.queued_msgs.push_back(msg);
        }
    }

    fn check_queued_mcp_launches(&mut self) {
        if self.mcp_op_running {
            return;
        }
        if matches!(self.state, ActorState::Reattaching | ActorState::Rebuilding) {
            return;
        }
        if let Some(launch) = self.queued_mcp_launches.pop_front() {
            self.mcp_op_running = true;
            self.spawn_mcp_task(
                McpOpOrigin::Viewer(Some(launch.viewer_id)),
                McpOpKind::Enable {
                    names: launch.names,
                    confirm: launch.confirm,
                },
                McpTarget::Launch {
                    reply: launch.reply,
                },
            );
        }
    }

    fn spawn_mcp_task(&mut self, origin: McpOpOrigin, op: McpOpKind, target: McpTarget) {
        let is_list = matches!(op, McpOpKind::List);
        let mcp_config = match &self.hub.mcp {
            Some(cfg) => cfg.clone(),
            None => {
                if !is_list {
                    self.mcp_op_running = false;
                }
                let err = crate::mcp::ops::OpError {
                    code: -32601,
                    message: "MCP catalog not configured (honkd --mcp-catalog)".to_string(),
                };
                target.deliver(Err(err));
                self.check_queued_mcp_launches();
                return;
            }
        };

        let sid = self.sid.clone();
        let hub = self.hub.clone();
        let self_tx = self.self_tx.clone();
        let requester = ActorRequester {
            tx: self_tx.clone(),
        };

        let agent_reason: Option<String> = match &origin {
            McpOpOrigin::Agent { reason } => reason.clone(),
            McpOpOrigin::Viewer(_) => None,
        };
        let is_agent = matches!(origin, McpOpOrigin::Agent { .. });

        if is_list {
            tokio::spawn(async move {
                let budget = if is_agent {
                    MCP_AGENT_WORKER_TIMEOUT
                } else {
                    MCP_VIEWER_WORKER_TIMEOUT
                };
                let work = async {
                    let catalog = session_mcp_catalog(&hub, &mcp_config, &sid).await?;
                    let res = crate::mcp::ops::list(&requester, &catalog, &mcp_config.policy, &sid)
                        .await?;
                    Ok(McpOpOutput::List(res))
                };
                let outcome: Result<McpOpOutput, crate::mcp::ops::OpError> =
                    match tokio::time::timeout(budget, work).await {
                        Ok(res) => res,
                        Err(_) => {
                            let msg = if is_agent {
                                "timed out; the change may still land; call mcp_list"
                            } else {
                                "MCP change timed out; run /mcp to see the current state"
                            };
                            Err(crate::mcp::ops::OpError::request_failed(msg))
                        }
                    };
                target.deliver(outcome);
            });
            return;
        }

        tokio::spawn(async move {
            let work_task = tokio::spawn(async move {
                let budget = if is_agent {
                    MCP_AGENT_WORKER_TIMEOUT
                } else {
                    MCP_VIEWER_WORKER_TIMEOUT
                };
                let work = async {
                    let catalog = session_mcp_catalog(&hub, &mcp_config, &sid).await?;
                    match op {
                        McpOpKind::List => unreachable!(),
                        McpOpKind::Enable { names, confirm } => {
                            let reason_policy = if is_agent {
                                crate::mcp::ops::ReasonPolicy::Required(agent_reason.as_deref())
                            } else {
                                crate::mcp::ops::ReasonPolicy::NotRequired
                            };
                            let res = crate::mcp::ops::enable_with_reason(
                                &requester,
                                &crate::mcp::probe::HttpProbe,
                                &catalog,
                                &mcp_config.policy,
                                &sid,
                                &names,
                                &confirm,
                                reason_policy,
                            )
                            .await?;
                            Ok(McpOpOutput::Op(res))
                        }
                        McpOpKind::Disable { names } => {
                            let res = crate::mcp::ops::disable(
                                &requester,
                                &catalog,
                                &mcp_config.policy,
                                &sid,
                                &names,
                            )
                            .await?;
                            Ok(McpOpOutput::Op(res))
                        }
                    }
                };

                match tokio::time::timeout(budget, work).await {
                    Ok(res) => res,
                    Err(_) => {
                        let msg = if is_agent {
                            "timed out; the change may still land; call mcp_list"
                        } else {
                            "MCP change timed out; run /mcp to see the current state"
                        };
                        Err(crate::mcp::ops::OpError::request_failed(msg))
                    }
                }
            });

            let outcome = match work_task.await {
                Ok(res) => res,
                Err(e) => {
                    tracing::error!("MCP operation task panicked or was cancelled: {e}");
                    Err(crate::mcp::ops::OpError::request_failed(
                        "MCP operation failed unexpectedly",
                    ))
                }
            };

            let (enabled, change, changed) = match &outcome {
                Ok(McpOpOutput::Op(res)) => {
                    (res.enabled.clone(), res.summary.clone(), res.has_changes())
                }
                _ => (Vec::new(), String::new(), false),
            };

            if let Err(tokio::sync::mpsc::error::SendError(SessionMsg::McpOpDone {
                target, ..
            })) = self_tx
                .send(SessionMsg::McpOpDone {
                    origin,
                    enabled,
                    change,
                    changed,
                    target,
                    outcome,
                })
                .await
            {
                // Session actor is gone; deliver error to target
                target.reply_error(-32000, "session terminated");
            }
        });
    }

    async fn on_msg(&mut self, msg: SessionMsg) {
        match msg {
            SessionMsg::Attach {
                viewer_id,
                viewer,
                after,
                tail_blocks,
                load_id,
                reply,
            } => {
                let tail_blocks = tail_blocks.filter(|&n| n > 0);
                let (reset, entries) = match self.log.resume(after.as_ref()) {
                    crate::log::Resume::Reset(e) => (true, e),
                    crate::log::Resume::Delta(e) => (false, e),
                };
                let (entries, before_seq) = if reset {
                    if let Some(limit) = tail_blocks {
                        crate::log::tail_slice_turn_aligned(entries, limit)
                    } else {
                        (entries, None)
                    }
                } else {
                    (entries, None)
                };
                let head = self.log.head();

                let mut msgs = Vec::new();
                if reset {
                    let reset_frame = json!({
                        "jsonrpc": "2.0",
                        "method": "_honk/reset",
                        "params": {
                            "sessionId": self.sid,
                            "epoch": head.epoch,
                        }
                    });
                    msgs.push(axum::extract::ws::Message::Text(
                        reset_frame.to_string().into(),
                    ));
                }

                msgs.reserve(entries.len() + 3 + self.pending_server_requests.len());
                for entry in entries {
                    msgs.push(axum::extract::ws::Message::Text(entry.raw().clone()));
                }

                let mut load_res = self.init_result.clone();
                if !load_res.is_object() {
                    load_res = json!({ "sessionId": self.sid });
                }
                if let Some(meta) = load_res.get_mut("_meta").and_then(Value::as_object_mut) {
                    meta.insert(
                        "honk".to_string(),
                        json!({
                            "epoch": head.epoch,
                            "seq": head.seq,
                        }),
                    );
                } else {
                    load_res["_meta"] = json!({
                        "honk": {
                            "epoch": head.epoch,
                            "seq": head.seq,
                        }
                    });
                }
                let load_reply_frame = crate::rpc::response(load_id, load_res);
                msgs.push(axum::extract::ws::Message::Text(
                    load_reply_frame.to_string().into(),
                ));

                let mut replay_done_params = json!({
                    "sessionId": self.sid,
                    "epoch": head.epoch,
                    "seq": head.seq,
                    "running": self.turn.is_running(),
                    "lastError": self.listed_turn_error_json().await,
                });
                if reset && (tail_blocks.is_some() || self.log.upstream_meta().has_more) {
                    let history = build_history_state(
                        before_seq,
                        head.epoch,
                        self.log.upstream_meta(),
                        count_distinct_blocks(entries),
                    );
                    if tail_blocks.is_some() || history.has_more {
                        replay_done_params["history"] =
                            serde_json::to_value(&history).unwrap_or(Value::Null);
                    }
                }
                let replay_done_frame = json!({
                    "jsonrpc": "2.0",
                    "method": "_honk/replay_done",
                    "params": replay_done_params,
                });
                msgs.push(axum::extract::ws::Message::Text(
                    replay_done_frame.to_string().into(),
                ));

                for p in &self.pending_server_requests {
                    let pending_frame = json!({
                        "jsonrpc": "2.0",
                        "id": p.id,
                        "method": p.method,
                        "params": p.params,
                    });
                    msgs.push(axum::extract::ws::Message::Text(
                        pending_frame.to_string().into(),
                    ));
                }

                let batch = crate::viewer::ReplayBatch {
                    session_id: self.sid.clone(),
                    head: head.clone(),
                    msgs,
                    done_tx: None,
                };
                let sent_ok = viewer.send_replay(batch);
                if sent_ok {
                    self.viewers.insert(
                        viewer_id,
                        ViewerInfo {
                            tx: viewer,
                            is_honk_aware: true,
                            tail_blocks,
                        },
                    );
                }
                let _ = reply.send(sent_ok);
            }
            SessionMsg::AttachLive {
                viewer_id,
                viewer,
                is_honk_aware,
            } => {
                self.attach_live(viewer_id, viewer, is_honk_aware);
            }
            SessionMsg::HistoryPage {
                viewer_id,
                viewer,
                id,
                before,
                limit_blocks,
            } => {
                if matches!(self.state, ActorState::Reattaching | ActorState::Rebuilding) {
                    self.queue_msg(
                        viewer_id,
                        id.clone(),
                        SessionMsg::HistoryPage {
                            viewer_id,
                            viewer,
                            id,
                            before,
                            limit_blocks,
                        },
                    );
                    return;
                }
                let Some(cursor) = parse_history_cursor(&before) else {
                    let err = crate::rpc::error(id, -32602, "invalid history cursor", None);
                    self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
                    return;
                };
                let head = self.log.head();
                let cursor_epoch = match cursor {
                    HistoryCursor::Log { epoch, .. } | HistoryCursor::Upstream { epoch, .. } => {
                        epoch
                    }
                };
                if cursor_epoch != head.epoch {
                    let reply = honk_wire::HistoryPageReply {
                        frames: Vec::new(),
                        has_more: false,
                        next_before: None,
                        stale: true,
                    };
                    let resp = crate::rpc::response(
                        id,
                        serde_json::to_value(reply).unwrap_or(Value::Null),
                    );
                    self.send_to_viewer_or_fallback(viewer_id, &viewer, resp);
                    return;
                }
                match cursor {
                    HistoryCursor::Log { before_seq, .. } => {
                        let (slice, prev_before_seq) = crate::log::page_before_turn_aligned(
                            self.log.entries(),
                            before_seq,
                            limit_blocks,
                        );
                        let frames: Vec<Value> = slice.iter().map(|e| e.frame()).collect();
                        let next_before = if let Some(seq) = prev_before_seq {
                            Some(format!("log:{}:{}", head.epoch, seq))
                        } else if self.log.upstream_meta().has_more {
                            self.log
                                .upstream_meta()
                                .before
                                .as_ref()
                                .filter(|t| !t.is_empty())
                                .map(|t| format!("upstream:{}:{t}", head.epoch))
                        } else {
                            None
                        };
                        let reply = honk_wire::HistoryPageReply {
                            frames,
                            has_more: next_before.is_some(),
                            next_before,
                            stale: false,
                        };
                        let resp = crate::rpc::response(
                            id,
                            serde_json::to_value(reply).unwrap_or(Value::Null),
                        );
                        self.send_to_viewer_or_fallback(viewer_id, &viewer, resp);
                    }
                    HistoryCursor::Upstream { token, .. } => {
                        let hub = self.hub.clone();
                        let sid = self.sid.clone();
                        let token = token.to_string();
                        let epoch = head.epoch;
                        tokio::spawn(async move {
                            let resp = match hub
                                .export_page(&sid, Some(limit_blocks.max(200)), Some(&token))
                                .await
                            {
                                Ok(exp) => {
                                    let frames = honk_wire::export::to_updates(&exp, &sid);
                                    let next_before = if exp.has_more() {
                                        exp.next_before()
                                            .filter(|t| !t.is_empty())
                                            .map(|t| format!("upstream:{epoch}:{t}"))
                                    } else {
                                        None
                                    };
                                    let has_more = next_before.is_some();
                                    let reply = honk_wire::HistoryPageReply {
                                        frames,
                                        has_more,
                                        next_before,
                                        stale: false,
                                    };
                                    crate::rpc::response(
                                        id,
                                        serde_json::to_value(reply).unwrap_or(Value::Null),
                                    )
                                }
                                Err(e) => crate::rpc::error(
                                    id,
                                    -32603,
                                    format!("failed to load history page: {e:#}"),
                                    None,
                                ),
                            };
                            let _ = viewer.send_frame(axum::extract::ws::Message::Text(
                                resp.to_string().into(),
                            ));
                        });
                    }
                }
            }
            SessionMsg::Detach { viewer_id } => {
                self.viewers.remove(&viewer_id);
            }
            SessionMsg::Prompt {
                viewer_id,
                viewer,
                is_honk_aware,
                id,
                params,
            } => {
                if self.hub.upstream_unpatched_refused.load(Ordering::SeqCst) {
                    tracing::error!("upstream goose is no longer patched");
                    let err_resp =
                        crate::rpc::error(id, -32000, "upstream goose is no longer patched", None);
                    self.send_to_viewer(viewer_id, err_resp);
                    return;
                }
                if !self.viewers.contains_key(&viewer_id) {
                    self.attach_live(viewer_id, viewer.clone(), is_honk_aware);
                }
                if matches!(self.state, ActorState::Reattaching | ActorState::Rebuilding) {
                    self.queue_msg(
                        viewer_id,
                        id.clone(),
                        SessionMsg::Prompt {
                            viewer_id,
                            viewer,
                            is_honk_aware,
                            id,
                            params,
                        },
                    );
                    return;
                }
                let resume_only = honk_wire::resume_only_requested(&params);
                let client_req_id = honk_wire::client_req_id(&params).map(String::from);

                let owner = OwnerRef {
                    viewer: Some(viewer_id),
                    downstream_id: id.clone(),
                    client_req_id: client_req_id.clone(),
                };

                if let Some(crid) = &client_req_id
                    && let Some(waiters) = self.finalizing_waiters.get_mut(crid)
                {
                    waiters.push(owner);
                    return;
                }

                if let Some(crid) = &client_req_id
                    && self.turn.attach_waiter(crid, owner.clone())
                {
                    return;
                }

                if let Some(crid) = &client_req_id {
                    let cached = {
                        let s = self.state_store.lock().await;
                        match s.ledger.get(crid) {
                            Some(entry) if entry.session() != self.sid => {
                                Some(Err(crate::rpc::error(
                                    id.clone(),
                                    -32602,
                                    "client_req_id belongs to another session",
                                    None,
                                )))
                            }
                            Some(crate::state::LedgerEntry::Done { response, .. }) => {
                                let mut resp = response.clone();
                                resp["id"] = id.clone();
                                Some(Ok(resp))
                            }
                            Some(crate::state::LedgerEntry::InFlight { .. }) => None,
                            None => None,
                        }
                    };
                    match cached {
                        Some(Ok(resp)) => {
                            self.send_to_viewer(viewer_id, resp);
                            return;
                        }
                        Some(Err(err_resp)) => {
                            self.send_to_viewer(viewer_id, err_resp);
                            return;
                        }
                        None => {}
                    }
                }

                if let Some(crid) = &client_req_id {
                    let is_inconsistent_inflight = {
                        let s = self.state_store.lock().await;
                        matches!(
                            s.ledger.get(crid),
                            Some(crate::state::LedgerEntry::InFlight { session: led_sid, .. }) if led_sid == &self.sid
                        )
                    };
                    if is_inconsistent_inflight {
                        let err_resp = crate::rpc::error(
                            id,
                            -32000,
                            "honkd lost track of this client_req_id; not resending".to_string(),
                            None,
                        );
                        self.send_to_viewer(viewer_id, err_resp);
                        return;
                    }
                }

                if resume_only {
                    let err_resp = crate::rpc::error(
                        id,
                        honk_wire::ERR_UNKNOWN_CLIENT_REQ_ID,
                        "unknown client_req_id; resume_only prompt not started",
                        None,
                    );
                    self.send_to_viewer(viewer_id, err_resp);
                    return;
                }

                let actions = self.turn.on_prompt(owner, params, &mut self.ids);
                self.execute_actions(actions).await;
            }
            SessionMsg::Steer {
                viewer_id,
                viewer,
                id,
                params,
            } => {
                if matches!(self.state, ActorState::Reattaching | ActorState::Rebuilding) {
                    self.queue_msg(
                        viewer_id,
                        id.clone(),
                        SessionMsg::Steer {
                            viewer_id,
                            viewer,
                            id,
                            params,
                        },
                    );
                    return;
                }
                let up_id = self.ids.next();
                self.pending_requests.insert(
                    up_id.clone(),
                    PendingSessionRequest {
                        target: PendingTarget::Viewer {
                            viewer_id,
                            downstream_id: id.clone(),
                            is_steer: true,
                            raw_extension_op: false,
                        },
                    },
                );

                let mut clean_params = params;
                crate::rpc::strip_honk_meta(&mut clean_params);

                // Any steer also ends the /redo chain.
                {
                    let mut s = self.state_store.lock().await;
                    if s.state().redo_batches.contains_key(&self.sid)
                        || s.state().redo_tail_id.contains_key(&self.sid)
                    {
                        let sid = self.sid.clone();
                        let _ = s.mutate(|st| {
                            st.redo_batches.remove(&sid);
                            st.redo_tail_id.remove(&sid);
                        });
                    }
                }

                // Awaited INLINE on handle
                if let Err(e) = self
                    .up
                    .request_with_id(
                        json!(up_id),
                        "_goose/unstable/session/steer",
                        clean_params,
                        Some(&self.sid),
                    )
                    .await
                {
                    self.pending_requests.remove(&up_id);
                    let is_gone = honk_upstream::is_gone(&e);
                    let err_code = if is_gone { -32000 } else { -32603 };
                    let err_resp =
                        crate::rpc::error(id, err_code, format!("Steer POST failed: {e:#}"), None);
                    self.send_to_viewer(viewer_id, err_resp);
                    if is_gone {
                        Box::pin(self.handle_gone()).await;
                    }
                }
            }
            SessionMsg::Cancel {
                viewer_id,
                client_name,
                reason,
            } => {
                if matches!(self.state, ActorState::Reattaching | ActorState::Rebuilding)
                    && self.queued_msgs.len() < 1024
                {
                    tracing::info!(
                        session_id = %self.sid,
                        viewer_id = viewer_id,
                        caller = client_name.as_deref().unwrap_or("unknown"),
                        reason = reason.as_deref().unwrap_or("unknown"),
                        queued = true,
                        "session/cancel queued while session reattaching/rebuilding"
                    );
                    self.queued_msgs.push_back(SessionMsg::Cancel {
                        viewer_id,
                        client_name,
                        reason,
                    });
                    return;
                }
                let turn_upstream_id = self
                    .turn
                    .inflight
                    .as_ref()
                    .map(|i| i.upstream_id.as_str())
                    .unwrap_or("none");
                let run_id = self
                    .turn
                    .inflight
                    .as_ref()
                    .and_then(|i| i.run_id.as_deref())
                    .or(self.turn.run.as_deref())
                    .unwrap_or("none");
                tracing::info!(
                    session_id = %self.sid,
                    upstream_id = turn_upstream_id,
                    run_id = run_id,
                    viewer_id = viewer_id,
                    caller = client_name.as_deref().unwrap_or("unknown"),
                    reason = reason.as_deref().unwrap_or("unknown"),
                    "session/cancel received"
                );
                let mut actions = self.turn.on_cancel(reason);

                // If inflight prompt was unannounced (e.g. prompt POST was ambiguous and never arrived at goose),
                // cancel resolves it immediately so owners get a cancelled reply and the ledger is updated to Done.
                if self.turn.inflight.as_ref().is_some_and(|i| !i.announced) {
                    self.ambiguous_check_token += 1;
                    actions.extend(self.turn.interrupt("cancelled"));
                }

                self.execute_actions(actions).await;

                if !self.pending_server_requests.is_empty() {
                    let pending_list = std::mem::take(&mut self.pending_server_requests);
                    let sid = self.sid.clone();
                    let mutate_res = {
                        let mut s = self.state_store.lock().await;
                        s.mutate(|st| {
                            if let Some(h) = st.sessions.get_mut(&sid) {
                                h.pending.clear();
                            }
                        })
                    };
                    if let Err(e) = mutate_res {
                        tracing::error!(
                            "Session {}: failed to clear pending requests on cancel: {e:#}",
                            sid
                        );
                    }
                    let honk_vids: Vec<ViewerId> = self
                        .viewers
                        .iter()
                        .filter_map(|(vid, info)| info.is_honk_aware.then_some(*vid))
                        .collect();

                    for p in pending_list {
                        let _ = self
                            .up
                            .respond(
                                p.id.clone(),
                                json!({
                                    "outcome": {
                                        "outcome": "cancelled"
                                    }
                                }),
                                Some(&sid),
                            )
                            .await;
                        self.recently_resolved.insert(p.id.to_string());
                        let resolved_frame = json!({
                            "jsonrpc": "2.0",
                            "method": honk_wire::method::REQUEST_RESOLVED,
                            "params": {
                                "sessionId": sid,
                                "requestId": p.id,
                                "reason": "cancelled",
                            }
                        });
                        for vid in &honk_vids {
                            self.send_to_viewer(*vid, resolved_frame.clone());
                        }
                    }
                }
            }
            SessionMsg::Answer { viewer_id, frame } => {
                if matches!(self.state, ActorState::Reattaching | ActorState::Rebuilding)
                    && self.queued_msgs.len() < 1024
                {
                    self.queued_msgs
                        .push_back(SessionMsg::Answer { viewer_id, frame });
                    return;
                }
                self.handle_server_request_answer(viewer_id, frame).await;
            }
            SessionMsg::MarkPendingStale => {
                self.mark_pending_stale().await;
            }
            SessionMsg::Forward {
                viewer_id,
                viewer,
                id,
                method,
                params,
            } => {
                if matches!(self.state, ActorState::Reattaching | ActorState::Rebuilding) {
                    self.queue_msg(
                        viewer_id,
                        id.clone(),
                        SessionMsg::Forward {
                            viewer_id,
                            viewer,
                            id,
                            method,
                            params,
                        },
                    );
                    return;
                }
                if method == "session/set_config_option" && self.turn.is_running() {
                    let err_resp = crate::rpc::error(
                        id,
                        -32002,
                        "session is busy; try after this turn",
                        Some(serde_json::json!({"honk": "busy"})),
                    );
                    self.send_to_viewer(viewer_id, err_resp);
                    return;
                }
                let raw_extension_op = method == "_goose/unstable/session/extensions/add"
                    || method == "_goose/unstable/session/extensions/remove";
                let up_id = self.ids.next();
                self.pending_requests.insert(
                    up_id.clone(),
                    PendingSessionRequest {
                        target: PendingTarget::Viewer {
                            viewer_id,
                            downstream_id: id.clone(),
                            is_steer: false,
                            raw_extension_op,
                        },
                    },
                );

                let mut clean_params = params;
                crate::rpc::strip_honk_meta(&mut clean_params);

                // Awaited INLINE on handle
                if let Err(e) = self
                    .up
                    .request_with_id(json!(up_id), &method, clean_params, Some(&self.sid))
                    .await
                {
                    self.pending_requests.remove(&up_id);
                    let is_gone = honk_upstream::is_gone(&e);
                    let err_code = if is_gone { -32000 } else { -32603 };
                    let err_resp = crate::rpc::error(
                        id,
                        err_code,
                        format!("Forward POST failed: {e:#}"),
                        None,
                    );
                    self.send_to_viewer(viewer_id, err_resp);
                    if is_gone {
                        Box::pin(self.handle_gone()).await;
                    }
                }
            }
            SessionMsg::ModelList {
                viewer_id,
                viewer,
                is_honk_aware,
                id,
                configured,
                warning,
                all_providers,
            } => {
                if !self.viewers.contains_key(&viewer_id) {
                    self.attach_live(viewer_id, viewer.clone(), is_honk_aware);
                }
                let reply = crate::models::list_reply(
                    configured.as_ref(),
                    warning,
                    &self.init_result,
                    all_providers,
                );
                self.send_to_viewer(viewer_id, crate::rpc::response(id, reply));
            }
            SessionMsg::Internal {
                method,
                params,
                reply,
            } => {
                if reply.is_closed() {
                    return;
                }
                if matches!(self.state, ActorState::Reattaching | ActorState::Rebuilding) {
                    if self.queued_msgs.len() >= 1024 {
                        let _ = reply.send(Err("Session message queue full".to_string()));
                    } else {
                        self.queued_msgs.push_back(SessionMsg::Internal {
                            method,
                            params,
                            reply,
                        });
                    }
                    return;
                }
                let up_id = self.ids.next();
                self.pending_requests.insert(
                    up_id.clone(),
                    PendingSessionRequest {
                        target: PendingTarget::Internal(reply),
                    },
                );

                let mut clean_params = params;
                crate::rpc::strip_honk_meta(&mut clean_params);

                if let Err(e) = self
                    .up
                    .request_with_id(json!(up_id), &method, clean_params, Some(&self.sid))
                    .await
                    && let Some(req) = self.pending_requests.remove(&up_id)
                    && let PendingTarget::Internal(reply) = req.target
                {
                    let is_gone = honk_upstream::is_gone(&e);
                    let redactor = honk_upstream::Redactor::from_env();
                    let err_msg =
                        redactor.redact_string(&format!("Internal request POST failed: {e:#}"));
                    let _ = reply.send(Err(err_msg));
                    if is_gone {
                        Box::pin(self.handle_gone()).await;
                    }
                }
            }
            SessionMsg::McpOp {
                viewer_id,
                viewer,
                id,
                op,
            } => {
                if matches!(self.state, ActorState::Reattaching | ActorState::Rebuilding) {
                    self.queue_msg(
                        viewer_id,
                        id.clone(),
                        SessionMsg::McpOp {
                            viewer_id,
                            viewer,
                            id,
                            op,
                        },
                    );
                    return;
                }

                let is_list = matches!(op, McpOpKind::List);
                if !is_list {
                    if self.turn.run.is_some() || self.turn.inflight.is_some() {
                        let err = crate::rpc::error(
                            id,
                            -32002,
                            "session is busy; try after this turn",
                            None,
                        );
                        self.send_to_viewer(viewer_id, err);
                        return;
                    }
                    if self.mcp_op_running {
                        let err = crate::rpc::error(
                            id,
                            -32002,
                            "another /mcp change is in progress",
                            None,
                        );
                        self.send_to_viewer(viewer_id, err);
                        return;
                    }
                    self.mcp_op_running = true;
                }

                self.spawn_mcp_task(
                    McpOpOrigin::Viewer(Some(viewer_id)),
                    op,
                    McpTarget::Viewer { viewer, id },
                );
            }
            SessionMsg::McpLaunch {
                viewer_id,
                names,
                confirm,
                reply,
            } => {
                if matches!(self.state, ActorState::Reattaching | ActorState::Rebuilding) {
                    if self.queued_msgs.len() >= 1024 {
                        let _ = reply.send(Err(crate::mcp::ops::OpError {
                            code: -32603,
                            message: "Session message queue full".to_string(),
                        }));
                    } else {
                        self.queued_msgs.push_back(SessionMsg::McpLaunch {
                            viewer_id,
                            names,
                            confirm,
                            reply,
                        });
                    }
                    return;
                }

                if self.mcp_op_running {
                    if self.queued_mcp_launches.len() >= 1024 {
                        let _ = reply.send(Err(crate::mcp::ops::OpError {
                            code: -32603,
                            message: "Session message queue full".to_string(),
                        }));
                    } else {
                        self.queued_mcp_launches.push_back(QueuedMcpLaunch {
                            viewer_id,
                            names,
                            confirm,
                            reply,
                        });
                    }
                    return;
                }

                self.mcp_op_running = true;
                self.spawn_mcp_task(
                    McpOpOrigin::Viewer(Some(viewer_id)),
                    McpOpKind::Enable { names, confirm },
                    McpTarget::Launch { reply },
                );
            }
            SessionMsg::McpSelfOp { op, reason, reply } => {
                if reply.is_closed() {
                    tracing::info!("dropping self-op whose caller timed out");
                    return;
                }
                if matches!(self.state, ActorState::Reattaching | ActorState::Rebuilding) {
                    if self.queued_msgs.len() >= 1024 {
                        let _ = reply.send(Err(crate::mcp::ops::OpError {
                            code: -32603,
                            message: "Session message queue full".to_string(),
                        }));
                    } else {
                        self.queued_msgs
                            .push_back(SessionMsg::McpSelfOp { op, reason, reply });
                    }
                    return;
                }

                let is_list = matches!(op, McpOpKind::List);
                if !is_list {
                    // No busy refusal for turn.run / turn.inflight (agent's own turn is running)
                    if self.mcp_op_running {
                        let _ = reply.send(Err(crate::mcp::ops::OpError {
                            code: -32002,
                            message: "another /mcp change is in progress".to_string(),
                        }));
                        return;
                    }
                    self.mcp_op_running = true;
                }

                self.spawn_mcp_task(
                    McpOpOrigin::Agent { reason },
                    op,
                    McpTarget::SelfOp { reply },
                );
            }
            SessionMsg::McpOpDone {
                origin,
                enabled,
                change,
                changed,
                target,
                outcome,
            } => {
                self.mcp_op_running = false;
                if changed {
                    let viewers: Vec<ViewerId> = self
                        .viewers
                        .iter()
                        .filter_map(|(vid, info)| info.is_honk_aware.then_some(*vid))
                        .collect();

                    match &origin {
                        McpOpOrigin::Agent { reason } => {
                            let mut params = json!({
                                "sessionId": self.sid,
                                "enabled": enabled,
                                "change": change,
                                "origin": "agent",
                            });
                            if let Some(r) = reason {
                                params["reason"] = json!(r);
                            }
                            let frame = json!({
                                "jsonrpc": "2.0",
                                "method": "_honk/mcp_changed",
                                "params": params,
                            });
                            for vid in viewers {
                                self.send_to_viewer(vid, frame.clone());
                            }
                        }
                        McpOpOrigin::Viewer(origin_viewer) => {
                            for vid in viewers {
                                let origin_str = if Some(vid) == *origin_viewer {
                                    "you"
                                } else {
                                    "other"
                                };
                                let frame = json!({
                                    "jsonrpc": "2.0",
                                    "method": "_honk/mcp_changed",
                                    "params": {
                                        "sessionId": self.sid,
                                        "enabled": enabled,
                                        "change": change,
                                        "origin": origin_str,
                                    }
                                });
                                self.send_to_viewer(vid, frame);
                            }
                        }
                    }
                }
                target.deliver(outcome);
                self.check_queued_mcp_launches();
            }
            SessionMsg::Reattached { outcome } => {
                self.on_reattached(outcome).await;
            }
            SessionMsg::ReattachFailed { gone, error } => {
                self.on_reattach_failed(gone, error).await;
            }
            SessionMsg::RetryReattach => {
                if self.state == ActorState::Reattaching {
                    self.do_reattach().await;
                }
            }
            SessionMsg::Revert {
                dir,
                viewer_id,
                viewer,
                is_honk_aware,
                id,
            } => {
                if !self.viewers.contains_key(&viewer_id) {
                    self.attach_live(viewer_id, viewer.clone(), is_honk_aware);
                }
                if matches!(self.state, ActorState::Reattaching | ActorState::Rebuilding) {
                    let err = crate::rpc::error(
                        id,
                        -32002,
                        "the session is rebuilding; try again in a moment",
                        None,
                    );
                    self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
                    return;
                }

                self.handle_revert(dir, viewer_id, viewer, id).await;
            }
            SessionMsg::Rebuilt {
                token,
                frames,
                permit,
                keys,
                export_used,
                resume_from,
                client_prompts,
                upstream_meta,
            } => {
                if token != self.rebuild_token
                    || self.state != ActorState::Rebuilding
                    || self.reactivating
                {
                    tracing::warn!(
                        "Session {}: ignoring stale Rebuilt msg (token={token}, current={})",
                        self.sid,
                        self.rebuild_token
                    );
                    return;
                }
                self.on_rebuilt(
                    frames,
                    keys,
                    export_used,
                    resume_from,
                    client_prompts,
                    upstream_meta,
                )
                .await;
                drop(permit);
            }
            SessionMsg::ReplyText {
                owners,
                body,
                text,
                turn,
            } => {
                self.handle_reply_text(owners, body, text, turn).await;
            }
            SessionMsg::SynthesizeGapEndTurn { upstream_id } => {
                self.gap_synthesis_pending = false;
                if self
                    .turn
                    .inflight
                    .as_ref()
                    .is_some_and(|inf| inf.upstream_id == upstream_id)
                {
                    self.synthesized_replies.insert(upstream_id.clone());
                    let synth_reply = json!({
                        "jsonrpc": "2.0",
                        "id": upstream_id,
                        "result": {
                            "stopReason": "end_turn",
                            "_meta": {
                                "honk": {
                                    "synthesized": true
                                }
                            }
                        }
                    });
                    let reply_actions =
                        self.turn
                            .on_prompt_reply(&upstream_id, &synth_reply, &mut self.ids);
                    self.execute_actions(reply_actions).await;
                }
            }
            // Conservative Bounded Rule for Ambiguous Prompt POST Failures:
            //
            // When a prompt POST fails ambiguously (e.g. transport reset or timeout after bytes were sent),
            // honkd cannot immediately determine whether goose received the request.
            // Goose handles requests concurrently (dispatch.rs cx.spawn) and resolves the session agent
            // (which may involve loading extensions, taking seconds) BEFORE starting an active run
            // (start_active_run) and BEFORE committing the user message to the session export.
            // Therefore, a probe returning "no active run to steer" or an export missing the prompt in the
            // first few hundred milliseconds is NOT evidence of non-delivery. Declaring false-negative
            // not_delivered causes client retries to duplicate the prompt, and unparking next prompts while
            // goose is still running the first causes concurrent prompt runs.
            //
            // Rule:
            // 1. If a run is announced on the session stream or a prompt reply arrives, the prompt is
            //    delivered (existing paths). Pending ambiguous check timers become no-ops.
            // 2. Otherwise, poll at roughly 2s, 5s, 10s, 20s, 30s after the failure (proportionally scaled
            //    by --ambiguous-inflight-timeout-secs, default 30s). At each point, issue a non-destructive
            //    steer probe and export check.
            // 3. If ANY probe shows an active run (actualRunId) or the export contains the prompt at index N,
            //    the prompt is delivered: stop polling and transition to existing bounded-wait machinery
            //    (probe + grace synthesis).
            // 4. Only if the entire window expires with every probe idle AND the export never containing
            //    prompt N do we call turn.on_prompt_not_delivered, returning cancelled/not_delivered to
            //    the owner and dispatching any parked prompts.
            //
            // Residual Risk:
            // If a prompt POST actually reached goose, but goose's request handler stalls longer than
            // the entire window (--ambiguous-inflight-timeout-secs) before registering its run or committing
            // the prompt (e.g. due to severe system overload or stalled extension loading), honkd will
            // declare not_delivered after the window expires. If the client subsequently retries, goose
            // may eventually process both the stalled request and the retry, resulting in a duplicate prompt.
            SessionMsg::AmbiguousCheckPoll {
                token,
                upstream_id,
                is_last,
            } => {
                if token != self.ambiguous_check_token {
                    return;
                }
                let Some(inf) = self.turn.inflight.as_ref() else {
                    return;
                };
                if inf.upstream_id != upstream_id || inf.announced {
                    return;
                }
                let prompt_index = inf.prompt_index;

                if is_last {
                    self.ambiguous_window_expired = true;
                }

                // 1. Issue non-destructive steer probe
                self.issue_steer_probe().await;

                // 2. Issue export check via spawned task (actor never blocks)
                let hub = self.hub.clone();
                let sid = self.sid.clone();
                let self_tx = self.self_tx.clone();
                let up_id = upstream_id.clone();
                self.ambiguous_export_in_flight = true;
                tokio::spawn(async move {
                    // Release the export permit before queueing the result on the actor.
                    let res = export_prompt_lookup(&hub, &sid, prompt_index).await;
                    let _ = self_tx
                        .send(SessionMsg::AmbiguousExportResult {
                            token,
                            upstream_id: up_id,
                            is_last,
                            result: res,
                        })
                        .await;
                });
            }
            SessionMsg::AmbiguousExportResult {
                token,
                upstream_id,
                is_last: _,
                result,
            } => {
                if token != self.ambiguous_check_token {
                    return;
                }
                let Some(inf) = self.turn.inflight.as_ref() else {
                    return;
                };
                if inf.upstream_id != upstream_id || inf.announced {
                    return;
                }
                self.ambiguous_export_in_flight = false;
                match result {
                    Ok((prompts, total_prompts, base_idx)) => {
                        let n = inf.prompt_index;
                        let expected_text = crate::rpc::extract_user_text(&inf.params);
                        let prompt_at_n = n.checked_sub(base_idx).and_then(|i| prompts.get(i));
                        if total_prompts > n
                            && prompt_at_n.map(String::as_str) == Some(&expected_text)
                        {
                            tracing::info!(
                                "Session {}: ambiguous prompt {upstream_id} confirmed delivered via export at index {n}",
                                self.sid
                            );
                            self.on_ambiguous_delivered_via_export(n).await;
                            return;
                        }
                    }
                    Err(e) => {
                        tracing::error!(
                            "Session {}: export check for ambiguous prompt failed: {e:#}",
                            self.sid
                        );
                    }
                }

                self.maybe_finish_ambiguous_not_delivered(&upstream_id)
                    .await;
            }
            SessionMsg::ProbeTimeout { probe_id } => {
                if self.active_probe_id.as_deref() == Some(&probe_id) {
                    tracing::warn!(
                        "Session {}: steer probe {probe_id} timed out without response; resetting active probe",
                        self.sid
                    );
                    self.active_probe_id = None;
                    if self.turn.run.is_some() || self.gap_evidenced {
                        self.issue_steer_probe().await;
                    } else if let Some(inf) = self.turn.inflight.as_ref()
                        && !inf.announced
                    {
                        let up_id = inf.upstream_id.clone();
                        self.maybe_finish_ambiguous_not_delivered(&up_id).await;
                    }
                }
            }
            SessionMsg::ReactivationComplete { token, data } => {
                if token != self.reactivation_token || !self.reactivating {
                    tracing::warn!(
                        "Session {}: ignoring stale ReactivationComplete (token={token}, current={})",
                        self.sid,
                        self.reactivation_token
                    );
                    return;
                }
                self.reactivating = false;
                self.live_turn_text = None;
                let ReactivationData {
                    conn_id,
                    up_handle,
                    event_rx,
                    new_log,
                    next_epoch: _,
                    load_reply,
                    keys,
                    initial_events,
                    client_prompts,
                } = *data;

                let handle = crate::hub::SessionHandle {
                    sid: self.sid.clone(),
                    conn_id,
                    tx: self.self_tx.clone(),
                };
                self.hub
                    .sessions
                    .write()
                    .await
                    .insert(self.sid.clone(), handle);

                self.up = up_handle;
                self.events = event_rx;
                self.log = new_log;
                if let Some(u) = crate::log::last_usage_frame(self.log.entries())
                    .and_then(|f| honk_wire::usage(f.pointer("/params/update")?))
                {
                    self.last_usage = Some(u);
                }
                self.last_processed_session_id = self.log.last_upstream_id();
                self.last_processed_conn_id = None;
                self.init_result = load_reply;
                self.suppressed_keys = keys;
                self.turn.client_prompts = client_prompts;
                self.sync_inflight().await;
                self.fail_pending_requests("connection_replaced");

                self.fan_out_reset_and_replay().await;

                for ev in initial_events {
                    self.on_upstream(ev).await;
                }

                self.state = ActorState::Live;
                self.drain_queued_msgs().await;
            }
            SessionMsg::ReactivationFailed {
                token,
                reason,
                permanent: _,
            } => {
                if token != self.reactivation_token || !self.reactivating {
                    tracing::warn!(
                        "Session {}: ignoring stale ReactivationFailed (token={token}, current={})",
                        self.sid,
                        self.reactivation_token
                    );
                    return;
                }
                self.reactivating = false;
                tracing::error!("Session {} reactivation failed: {reason}", self.sid);
                self.state = ActorState::Gone;
                self.fail_pending_requests("reactivation_failed");

                // Remove from hub.sessions
                self.hub.sessions.write().await.remove(&self.sid);

                // Remove from state.sessions and record retired_epochs
                let sid = self.sid.clone();
                let epoch = self.log.head().epoch;
                {
                    let mut s = self.state_store.lock().await;
                    let _ = s.mutate(|st| {
                        if let Some(held) = st.sessions.remove(&sid) {
                            st.retired_epochs.insert(sid.clone(), held.epoch);
                        } else {
                            st.retired_epochs.insert(sid.clone(), epoch);
                        }
                    });
                }

                // Fail all finalizing waiters with -32000
                let finalizing = std::mem::take(&mut self.finalizing_waiters);
                for (_, waiters) in finalizing {
                    for w in waiters {
                        let err_resp = crate::rpc::error(
                            w.downstream_id.clone(),
                            -32000,
                            format!("Session is gone: {reason}"),
                            None,
                        );
                        self.send_to_owner(&w, err_resp);
                    }
                }

                self.fail_queued_on_gone(&reason);

                // Notify honk-aware viewers with _honk/evicted
                let evicted_frame = json!({
                    "jsonrpc": "2.0",
                    "method": honk_wire::method::EVICTED,
                    "params": {
                        "sessionId": self.sid,
                    }
                });
                for info in self.viewers.values() {
                    if info.is_honk_aware {
                        let _ = info.tx.send_frame(axum::extract::ws::Message::Text(
                            evicted_frame.to_string().into(),
                        ));
                    }
                }
            }
        }
    }

    async fn on_ambiguous_delivered_via_export(&mut self, n: usize) {
        self.ambiguous_check_token += 1;
        let delivered_info = if let Some(inf) = self.turn.inflight.as_mut()
            && !inf.announced
        {
            inf.announced = true;
            Some((
                inf.params.clone(),
                inf.owners.first().cloned(),
                inf.upstream_id.clone(),
            ))
        } else {
            None
        };
        if let Some((params, Some(owner), up_id)) = delivered_info {
            let synth_action = Action::SynthUser {
                params,
                owner,
                upstream_id: Some(up_id),
            };
            self.execute_actions(vec![synth_action]).await;
        }
        if self.turn.client_prompts <= n {
            self.turn.client_prompts = n + 1;
            self.sync_inflight().await;
        }
        self.gap_evidenced = true;
        self.issue_steer_probe().await;
    }

    async fn maybe_finish_ambiguous_not_delivered(&mut self, upstream_id: &str) {
        if !self.ambiguous_window_expired {
            return;
        }
        if self.ambiguous_export_in_flight {
            return;
        }
        if self.active_probe_id.is_some() {
            return;
        }
        let Some(inf) = self.turn.inflight.as_ref() else {
            return;
        };
        if inf.upstream_id != upstream_id || inf.announced {
            return;
        }

        tracing::warn!(
            "Session {}: ambiguous prompt {upstream_id} window expired with all probes idle and not in export; marking not_delivered",
            self.sid
        );
        self.ambiguous_check_token += 1;
        let actions = self
            .turn
            .on_prompt_not_delivered(upstream_id, &mut self.ids);
        self.execute_actions(actions).await;
    }

    async fn handle_reply_text(
        &mut self,
        owners: Vec<OwnerRef>,
        body: Reply,
        text: Option<String>,
        turn: Option<TurnMeta>,
    ) {
        let (stop_reason, error) = if self.hub.turn_hook.is_some() && turn.is_some() {
            match &body {
                Reply::Result(res) => (
                    res.get("stopReason")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    None,
                ),
                Reply::Error(err) => (
                    None,
                    err.get("message")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                ),
            }
        } else {
            (None, None)
        };

        match body {
            Reply::Result(mut res) => {
                if let Some(t) = text.as_ref() {
                    if let Some(meta) = res.get_mut("_meta").and_then(Value::as_object_mut) {
                        if let Some(honk) = meta.get_mut("honk").and_then(Value::as_object_mut) {
                            honk.insert("text".to_string(), Value::String(t.clone()));
                        } else {
                            meta.insert("honk".to_string(), json!({ "text": t }));
                        }
                    } else {
                        res["_meta"] = json!({ "honk": { "text": t } });
                    }
                }

                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();

                for o in &owners {
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": o.downstream_id,
                        "result": res,
                    });

                    // Ledger: InFlight -> Done{response}
                    if let Some(crid) = &o.client_req_id {
                        let sid = self.sid.clone();
                        let mut s = self.state_store.lock().await;
                        let _ = s.mutate(|st| {
                            let mut cached_resp = resp.clone();
                            cached_resp["id"] = Value::Null;
                            st.insert_done_entry(crid.clone(), sid, cached_resp, now);
                        });
                        drop(s);

                        if let Some(waiters) = self.finalizing_waiters.remove(crid) {
                            for w in waiters {
                                let mut w_resp = resp.clone();
                                w_resp["id"] = w.downstream_id.clone();
                                self.send_to_owner(&w, w_resp);
                            }
                        }
                    }

                    self.send_to_owner(o, resp);
                }
            }
            Reply::Error(err) => {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();

                let is_busy = crate::rpc::busy_run_id(&err).is_some();
                if is_busy {
                    let sid = self.sid.clone();
                    let crids: Vec<String> = owners
                        .iter()
                        .filter_map(|o| o.client_req_id.clone())
                        .collect();
                    let mut s = self.state_store.lock().await;
                    let _ = s.mutate(|st| {
                        if let Some(h) = st.sessions.get_mut(&sid) {
                            h.inflight = None;
                        }
                        for crid in crids {
                            st.ledger.remove(&crid);
                        }
                    });
                }

                for o in &owners {
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": o.downstream_id,
                        "error": err,
                    });
                    if let Some(crid) = &o.client_req_id {
                        if !is_busy {
                            let sid = self.sid.clone();
                            let mut s = self.state_store.lock().await;
                            let _ = s.mutate(|st| {
                                if matches!(
                                    st.ledger.get(crid),
                                    Some(crate::state::LedgerEntry::InFlight { .. })
                                ) {
                                    st.insert_done_entry(crid.clone(), sid, resp.clone(), now);
                                }
                            });
                            drop(s);
                        }

                        if let Some(waiters) = self.finalizing_waiters.remove(crid) {
                            for w in waiters {
                                let mut w_resp = resp.clone();
                                w_resp["id"] = w.downstream_id.clone();
                                self.send_to_owner(&w, w_resp);
                            }
                        }
                    }
                    self.send_to_owner(o, resp);
                }
            }
        }

        if let Some(hook) = &self.hub.turn_hook
            && let Some(meta) = &turn
        {
            if self.last_started_upstream.as_deref() != Some(&meta.upstream_id) {
                self.last_started_upstream = Some(meta.upstream_id.clone());
                let started_ms = now_ms();
                hook.emit(TurnEvent::started(&self.sid, meta, started_ms));
            }
            let now_ms = now_ms();
            let usage = self.last_usage.clone();
            let ev = TurnEvent::ended(&self.sid, meta, stop_reason, text, error, usage, now_ms);
            hook.emit(ev);
        }

        self.sync_inflight().await;
    }

    fn attach_live(&mut self, viewer_id: ViewerId, viewer: ViewerTx, is_honk_aware: bool) {
        let was_present = self
            .viewers
            .insert(
                viewer_id,
                ViewerInfo {
                    tx: viewer.clone(),
                    is_honk_aware,
                    tail_blocks: None,
                },
            )
            .is_some();

        if !was_present {
            if !is_honk_aware {
                let synth_info = json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": self.sid,
                        "update": {
                            "sessionUpdate": "session_info_update",
                            "_meta": {
                                "goose": {
                                    "activeRunId": self.turn.run
                                }
                            }
                        }
                    }
                });
                viewer.send_frame(axum::extract::ws::Message::Text(
                    synth_info.to_string().into(),
                ));
            }

            for p in &self.pending_server_requests {
                let pending_frame = json!({
                    "jsonrpc": "2.0",
                    "id": p.id,
                    "method": p.method,
                    "params": p.params,
                });
                viewer.send_frame(axum::extract::ws::Message::Text(
                    pending_frame.to_string().into(),
                ));
            }
        }
    }

    async fn on_server_request(&mut self, frame: Value, _id_opt: Option<u64>) {
        let req_id = match frame.get("id") {
            Some(id) if !id.is_null() => id.clone(),
            _ => return,
        };
        let method = match frame.get("method").and_then(Value::as_str) {
            Some(m) if !m.is_empty() => m.to_string(),
            _ => return,
        };

        // If the id is already pending (a replayed frame), skip it
        if self
            .pending_server_requests
            .iter()
            .any(|p| honk_upstream::rpc_id_matches(&p.id, &req_id))
        {
            return;
        }

        // If this id was already resolved in this session, skip it
        if self.recently_resolved.contains(&req_id.to_string()) {
            return;
        }

        let params = frame.get("params").cloned().unwrap_or(json!({}));
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let pending_req = crate::state::PendingRequest {
            id: req_id.clone(),
            method: method.clone(),
            params: params.clone(),
            received_unix: now,
        };

        // Persist via state.mutate BEFORE offering per ground rules.
        // If disk persistence fails, log and return early without adding to memory or
        // offering to viewers. This allows a subsequent replayed frame to retry persistence.
        let sid = self.sid.clone();
        let pending_clone = pending_req.clone();
        let mutate_res = {
            let mut s = self.state_store.lock().await;
            s.mutate(|st| {
                if let Some(h) = st.sessions.get_mut(&sid) {
                    h.pending.push(pending_clone);
                }
            })
        };
        if let Err(e) = mutate_res {
            tracing::error!(
                "Session {}: failed to persist pending request {} before offer: {e:#}",
                self.sid,
                req_id
            );
            return;
        }
        self.pending_server_requests.push(pending_req);

        // Offer verbatim (goose's id) to every attached viewer, honk-aware and legacy alike
        let viewer_ids: Vec<ViewerId> = self.viewers.keys().copied().collect();
        for vid in viewer_ids {
            self.send_to_viewer(vid, frame.clone());
        }
    }

    // Crash window safety note:
    // We execute up.respond BEFORE removing the pending request from persistent state (state.mutate).
    // If honkd crashes after up.respond succeeds but before state removal completes, the pending request
    // remains on disk and will be restored on restart and re-offered to viewers. A subsequent answer will
    // be sent upstream again with up.respond.
    //
    // As verified in goose source:
    // - vendor/agent-client-protocol-http/src/http_server.rs:183-186:
    //   POST /acp accepts any valid JSON-RPC response frame and returns HTTP 202 Accepted via
    //   connection.send_frame_to_agent.
    // - crates/goose/src/acp/server.rs:1606-1632:
    //   cx.send_request(permission_request).on_receiving_result(...) completes when the first result arrives.
    // - vendor/agent-client-protocol-http/src/connection.rs:373-383:
    //   The response route is removed once completed; subsequent response frames for an already-resolved
    //   request id are discarded without error.
    //
    // Therefore, a duplicate upstream answer is completely harmless. Conversely, if we removed from state
    // before up.respond succeeded and crashed, the pending request would be permanently lost from honkd while
    // goose remained parked forever waiting for a response. Thus, respond-then-remove is strictly safer.
    async fn handle_server_request_answer(&mut self, viewer_id: ViewerId, frame: Value) {
        let resp_id = match frame.get("id") {
            Some(id) if !id.is_null() => id.clone(),
            _ => return,
        };

        let pending_idx = self
            .pending_server_requests
            .iter()
            .position(|p| honk_upstream::rpc_id_matches(&p.id, &resp_id));

        let Some(idx) = pending_idx else {
            tracing::debug!(
                "Session {}: ignoring late or unknown server request answer for id {}",
                self.sid,
                resp_id
            );
            return;
        };

        // Note: Do not pop from pending_server_requests yet! If up.respond fails with 404/Gone,
        // on_reattach_failed -> mark_pending_stale needs this request in the list to broadcast "stale".
        // If up.respond fails with a non-gone error, we keep it pending and re-offer it.
        let pending = self.pending_server_requests[idx].clone();
        let sid = self.sid.clone();
        let up_id = pending.id.clone();
        let result = frame.get("result").cloned().unwrap_or(Value::Null);

        // 1. First viewer answer goes upstream with up.respond(id, result, Some(sid)) on this connection.
        // Include one bounded retry for transient errors.
        let mut respond_res = self
            .up
            .respond(up_id.clone(), result.clone(), Some(&sid))
            .await;
        if let Err(ref e) = respond_res
            && !honk_upstream::is_gone(e)
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
            respond_res = self.up.respond(up_id.clone(), result, Some(&sid)).await;
        }

        if let Err(e) = respond_res {
            tracing::error!(
                "Session {}: failed to send upstream respond for id {}: {e:#}",
                self.sid,
                up_id
            );
            if honk_upstream::is_gone(&e) {
                // Request is still in pending_server_requests, so mark_pending_stale will find it
                // and broadcast "stale" to viewers.
                self.on_reattach_failed(true, e.to_string()).await;
                return;
            }

            // On non-gone failure: keep it pending in memory and state, do not broadcast request_resolved.
            // Re-offer the request verbatim to the answering viewer. A JSON-RPC response cannot receive
            // an error reply, so re-offering the request frame informs the viewer that the request is still pending.
            let pending_frame = json!({
                "jsonrpc": "2.0",
                "id": pending.id,
                "method": pending.method,
                "params": pending.params,
            });
            self.send_to_viewer(viewer_id, pending_frame);
            return;
        }

        // 2. Success: remove from in-memory pending_server_requests
        self.pending_server_requests
            .retain(|p| !honk_upstream::rpc_id_matches(&p.id, &up_id));

        // 3. Remove from persistent state
        let mutate_res = {
            let mut s = self.state_store.lock().await;
            s.mutate(|st| {
                if let Some(h) = st.sessions.get_mut(&sid) {
                    h.pending
                        .retain(|p| !honk_upstream::rpc_id_matches(&p.id, &up_id));
                }
            })
        };
        if let Err(e) = mutate_res {
            tracing::error!(
                "Session {}: failed to remove answered pending request {} from state: {e:#}",
                self.sid,
                up_id
            );
        }
        self.recently_resolved.insert(up_id.to_string());

        // 4. Send other honk-aware viewers _honk/request_resolved{reason:"answered"}
        let resolved_frame = json!({
            "jsonrpc": "2.0",
            "method": honk_wire::method::REQUEST_RESOLVED,
            "params": {
                "sessionId": sid,
                "requestId": up_id,
                "reason": "answered",
            }
        });

        let honk_vids: Vec<ViewerId> = self
            .viewers
            .iter()
            .filter_map(|(vid, info)| (info.is_honk_aware && *vid != viewer_id).then_some(*vid))
            .collect();

        for vid in honk_vids {
            self.send_to_viewer(vid, resolved_frame.clone());
        }
    }

    pub async fn mark_pending_stale(&mut self) {
        if self.pending_server_requests.is_empty() {
            return;
        }

        let pending_list = std::mem::take(&mut self.pending_server_requests);
        let sid = self.sid.clone();

        let mutate_res = {
            let mut s = self.state_store.lock().await;
            s.mutate(|st| {
                if let Some(h) = st.sessions.get_mut(&sid) {
                    h.pending.clear();
                }
            })
        };
        if let Err(e) = mutate_res {
            tracing::error!(
                "Session {}: failed to clear pending requests in state on stale: {e:#}",
                sid
            );
        }

        let honk_vids: Vec<ViewerId> = self
            .viewers
            .iter()
            .filter_map(|(vid, info)| info.is_honk_aware.then_some(*vid))
            .collect();

        for p in pending_list {
            self.recently_resolved.insert(p.id.to_string());
            let resolved_frame = json!({
                "jsonrpc": "2.0",
                "method": honk_wire::method::REQUEST_RESOLVED,
                "params": {
                    "sessionId": sid,
                    "requestId": p.id,
                    "reason": "stale",
                }
            });
            for vid in &honk_vids {
                self.send_to_viewer(*vid, resolved_frame.clone());
            }
        }
    }

    fn send_to_owner(&mut self, owner: &OwnerRef, frame: Value) {
        if let Some(vid) = owner.viewer {
            self.send_to_viewer(vid, frame);
        }
    }

    fn fan_out_stamped(&mut self, stamped_frame: &Value, honk_aware_only: bool) {
        // Serialize once per variant; every viewer's queue then shares the same bytes.
        let mut stamped_msg = None;
        let mut legacy_msg = None;
        let mut to_send = Vec::new();

        for (vid, info) in &self.viewers {
            if info.is_honk_aware {
                let msg = stamped_msg.get_or_insert_with(|| {
                    axum::extract::ws::Message::Text(stamped_frame.to_string().into())
                });
                to_send.push((*vid, msg.clone()));
            } else if !honk_aware_only {
                let msg = legacy_msg.get_or_insert_with(|| {
                    let mut f = stamped_frame.clone();
                    crate::rpc::strip_honk_meta(&mut f);
                    axum::extract::ws::Message::Text(f.to_string().into())
                });
                to_send.push((*vid, msg.clone()));
            }
        }

        for (vid, msg) in to_send {
            self.send_msg_to_viewer(vid, msg);
        }
    }

    async fn fan_out_reset_and_replay(&self) {
        if !self.viewers.values().any(|info| info.is_honk_aware) {
            return;
        }
        let head = self.log.head();
        let reset_msg = axum::extract::ws::Message::Text(
            json!({
                "jsonrpc": "2.0",
                "method": "_honk/reset",
                "params": {
                    "sessionId": self.sid,
                    "epoch": head.epoch,
                }
            })
            .to_string()
            .into(),
        );
        let last_error = self.listed_turn_error_json().await;
        let all_entries = self.log.entries();
        let upstream_meta = self.log.upstream_meta();
        let mut built: HashMap<Option<usize>, Vec<axum::extract::ws::Message>> = HashMap::new();

        for info in self.viewers.values() {
            if !info.is_honk_aware {
                continue;
            }
            let key = info.tail_blocks.filter(|&n| n > 0);
            let msgs = built.entry(key).or_insert_with(|| {
                let (entries, before_seq) = if let Some(limit) = key {
                    crate::log::tail_slice_turn_aligned(all_entries, limit)
                } else {
                    (all_entries, None)
                };
                let mut replay_done_params = json!({
                    "sessionId": self.sid,
                    "epoch": head.epoch,
                    "seq": head.seq,
                    "running": self.turn.is_running(),
                    "lastError": last_error,
                });
                if key.is_some() || upstream_meta.has_more {
                    let history = build_history_state(
                        before_seq,
                        head.epoch,
                        upstream_meta,
                        count_distinct_blocks(entries),
                    );
                    if key.is_some() || history.has_more {
                        replay_done_params["history"] =
                            serde_json::to_value(&history).unwrap_or(Value::Null);
                    }
                }
                let replay_done_msg = axum::extract::ws::Message::Text(
                    json!({
                        "jsonrpc": "2.0",
                        "method": "_honk/replay_done",
                        "params": replay_done_params,
                    })
                    .to_string()
                    .into(),
                );
                let mut v = Vec::with_capacity(entries.len() + 2);
                v.push(reset_msg.clone());
                for entry in entries {
                    v.push(axum::extract::ws::Message::Text(entry.raw().clone()));
                }
                v.push(replay_done_msg);
                v
            });
            let batch = crate::viewer::ReplayBatch {
                session_id: self.sid.clone(),
                head: head.clone(),
                msgs: msgs.clone(),
                done_tx: None,
            };
            let _ = info.tx.send_replay(batch);
        }
    }

    fn send_to_viewer_or_fallback(&mut self, viewer_id: ViewerId, viewer: &ViewerTx, frame: Value) {
        if !self.send_to_viewer(viewer_id, frame.clone()) {
            let _ = viewer.send_frame(axum::extract::ws::Message::Text(frame.to_string().into()));
        }
    }

    async fn handle_revert(
        &mut self,
        dir: RevertDir,
        viewer_id: ViewerId,
        viewer: ViewerTx,
        id: Value,
    ) {
        let supported = {
            let init_lock = self.hub.control_init_result.read().unwrap();
            let res = init_lock.get("result").unwrap_or(&*init_lock);
            res.pointer("/agentCapabilities/_meta/goose/conversationTrash")
                .and_then(Value::as_u64)
                .unwrap_or(0)
                >= 1
        };
        if !supported {
            let err = crate::rpc::error(
                id,
                -32002,
                "goose does not support safe undo (needs goose with conversationTrash >= 1; disabled to avoid hard-deleting messages)",
                None,
            );
            self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
            return;
        }

        if self.state != ActorState::Live || self.reactivating {
            let err = crate::rpc::error(id, -32002, "session is not live", None);
            self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
            return;
        }

        if let RevertDir::TrashList { include_restored } = dir {
            self.handle_trash_list(include_restored, viewer_id, viewer, id)
                .await;
            return;
        }

        if self.turn.is_running() {
            let err = crate::rpc::error(
                id,
                -32002,
                "a turn is running; cancel (Esc) then try again",
                None,
            );
            self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
            return;
        }
        if !self.pending_server_requests.is_empty() {
            let err = crate::rpc::error(id, -32002, "a permission request is pending", None);
            self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
            return;
        }
        if !self.pending_requests.is_empty()
            || !self.turn.steers.is_empty()
            || !self.queued_msgs.is_empty()
        {
            let err = crate::rpc::error(id, -32002, "prompts are queued", None);
            self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
            return;
        }
        if self.mcp_op_running {
            let err = crate::rpc::error(id, -32002, "an mcp operation is in progress", None);
            self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
            return;
        }

        match dir {
            RevertDir::Undo => self.handle_undo(viewer_id, viewer, id).await,
            RevertDir::Redo => self.handle_redo(viewer_id, viewer, id).await,
            RevertDir::TrashRestore { batch_id } => {
                self.handle_trash_restore(batch_id, viewer_id, viewer, id)
                    .await
            }
            RevertDir::TrashList { .. } => unreachable!(),
        }
    }

    async fn call_trash_rpc_with_retry(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Value, (i64, String, Option<Value>, bool)> {
        // Retry `active_run` every 250ms for up to 5s (goose's turn lock can outlive
        // the prompt response briefly). The trailing `bool` is `true` on transport/timeout
        // failures where goose's mutation outcome is unknown.
        const MAX_ATTEMPTS: usize = 20;
        for attempt in 0..MAX_ATTEMPTS {
            match self
                .hub
                .session_call_rpc(&self.sid, method, params.clone(), Duration::from_secs(15))
                .await
            {
                Ok(Ok(val)) => return Ok(val),
                Ok(Err(err_val)) => {
                    let kind = err_val
                        .pointer("/data/kind")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    if kind == "active_run" && attempt + 1 < MAX_ATTEMPTS {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        continue;
                    }
                    let msg = map_trash_error_message(kind, &err_val);
                    let data = err_val.get("data").cloned();
                    return Err((-32002, msg, data, false));
                }
                Err(e) => {
                    return Err((-32002, format!("{method} failed: {e:#}"), None, true));
                }
            }
        }
        Err((
            -32002,
            "a turn is still running in goose; try again in a moment".to_string(),
            None,
            false,
        ))
    }

    async fn rebuild_from_export_sync(&mut self) -> anyhow::Result<Value> {
        let export_val = self
            .hub
            .export_tail(&self.sid, crate::hub::INITIAL_EXPORT_MESSAGES)
            .await?;
        let export_used = honk_wire::export::export_used_tokens(&export_val);
        let upstream_meta = export_val.upstream_meta();
        let client_prompts = export_val
            .client_prompt_count()
            .unwrap_or_else(|| honk_wire::export::client_prompts(&export_val).len());
        let frames = honk_wire::export::to_updates(&export_val, &self.sid);
        let mut keys = HashSet::new();
        for f in &frames {
            if let Some(k) = f.pointer("/params/update").and_then(honk_wire::block_key) {
                keys.insert(k);
            }
        }
        let carried_usage = crate::log::last_usage_frame(self.log.entries());
        let (new_log, _next_epoch) = create_new_generation_from_export(
            &self.sid,
            &self.state_dir,
            &self.state_store,
            frames,
            keys.clone(),
            Vec::new(),
            carried_usage,
            export_used,
            self.last_processed_session_id,
            self.last_processed_session_id,
            upstream_meta,
        )
        .await?;

        self.log = new_log;
        if let Some(u) = crate::log::last_usage_frame(self.log.entries())
            .and_then(|f| honk_wire::usage(f.pointer("/params/update")?))
        {
            self.last_usage = Some(u);
        }
        let _ = std::fs::remove_file(
            self.state_dir
                .join("sessions")
                .join(format!("{}.replies.jsonl", self.sid)),
        );
        self.last_processed_session_id = self.log.last_upstream_id();
        self.turn.client_prompts = client_prompts;
        self.suppressed_keys = keys;
        self.sync_inflight().await;
        self.fan_out_reset_and_replay().await;
        Ok(export_val.into_value())
    }

    /// Handles `_honk/undo` requests via goose's soft-delete `trash_turn` endpoint.
    /// Removes the most recent turn (anyone's kickoff message and the agent's response to it).
    async fn handle_undo(&mut self, viewer_id: ViewerId, viewer: ViewerTx, id: Value) {
        let find_kickoff = |val: &Value| -> Option<String> {
            val.get("conversation")
                .and_then(Value::as_array)?
                .iter()
                .rev()
                .find(|m| is_turn_kickoff_export(m))
                .and_then(|m| {
                    m.get("id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(String::from)
                })
        };

        let export_val = match self
            .hub
            .export_tail(&self.sid, crate::hub::INITIAL_EXPORT_MESSAGES)
            .await
        {
            Ok(v) => v,
            Err(e) => {
                let err =
                    crate::rpc::error(id, -32002, format!("failed to export session: {e:#}"), None);
                self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
                return;
            }
        };

        let mut target = find_kickoff(&export_val);
        let has_more = export_val.has_more();
        // Release the export concurrency permit before any fallback export or
        // rebuild_from_export_sync (which acquires its own permit).
        drop(export_val);

        if target.is_none() && has_more {
            let full_val = match self.hub.export(&self.sid).await {
                Ok(v) => v,
                Err(e) => {
                    let err = crate::rpc::error(
                        id,
                        -32002,
                        format!("failed to export session: {e:#}"),
                        None,
                    );
                    self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
                    return;
                }
            };
            target = find_kickoff(&full_val);
            drop(full_val);
        }

        let Some(target) = target else {
            let err = crate::rpc::error(id, -32002, "nothing to undo", None);
            self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
            return;
        };

        let trash_res = self
            .call_trash_rpc_with_retry(
                "_goose/unstable/session/conversation/trash_turn",
                json!({
                    "sessionId": self.sid,
                    "messageId": target,
                    "dryRun": false,
                }),
            )
            .await;
        let trash = match trash_res {
            Ok(v) => v,
            Err((code, msg, data, outcome_unknown)) => {
                let final_msg = if outcome_unknown {
                    self.start_rebuild().await;
                    format!("{msg} (state unknown; transcript refreshed)")
                } else {
                    msg
                };
                let err = crate::rpc::error(id, code, final_msg, data);
                self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
                return;
            }
        };

        let post_undo_tail = match self.rebuild_from_export_sync().await {
            Ok(export_val) => Some(last_conversation_msg_id(&export_val)),
            Err(e) => {
                tracing::warn!(
                    "Session {}: rebuild after trash_turn failed: {e:#}; scheduling async rebuild",
                    self.sid
                );
                self.start_rebuild().await;
                None
            }
        };

        let batch_id = trash
            .get("batchId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if !batch_id.is_empty() {
            let sid = self.sid.clone();
            let bid = batch_id.clone();
            let mut s = self.state_store.lock().await;
            let _ = s.mutate(|st| {
                st.redo_batches.entry(sid.clone()).or_default().push(bid);
                if let Some(tail) = post_undo_tail {
                    st.redo_tail_id.insert(sid, tail);
                } else {
                    st.redo_tail_id.remove(&sid);
                }
            });
        }

        let row_count = trash.get("rowCount").and_then(Value::as_u64).unwrap_or(0);
        let kickoff_text = trash
            .get("kickoffText")
            .and_then(Value::as_str)
            .unwrap_or("");
        let trigger = honk_wire::classify(kickoff_text);
        // Only return human prompts to the composer; undoing a swarm message, wake,
        // or injected prompt should not dump raw envelopes into the user's composer.
        let (composer_text, sender) = if trigger == honk_wire::Trigger::You {
            (kickoff_text, None)
        } else {
            ("", Some(trigger.label()))
        };
        let steer_count = trash.get("steerCount").and_then(Value::as_u64).unwrap_or(0);
        let later_turn_count = trash
            .get("laterTurnCount")
            .and_then(Value::as_u64)
            .unwrap_or(0);

        let mut reply = json!({
            "batchId": batch_id,
            "turns": 1,
            "rowCount": row_count,
            "text": composer_text,
            "messageId": target,
            "steerCount": steer_count,
            "laterTurnCount": later_turn_count,
        });
        if let Some(s) = sender {
            reply["sender"] = json!(s);
        }
        let resp = crate::rpc::response(id, reply);
        self.send_to_viewer_or_fallback(viewer_id, &viewer, resp);
    }

    /// Handles `_honk/redo` requests via honkd's redo stack + goose's `list_trash` / `restore_trash`.
    async fn handle_redo(&mut self, viewer_id: ViewerId, viewer: ViewerTx, id: Value) {
        let (mut stack, expected_tail) = {
            let s = self.state_store.lock().await;
            (
                s.state()
                    .redo_batches
                    .get(&self.sid)
                    .cloned()
                    .unwrap_or_default(),
                s.state().redo_tail_id.get(&self.sid).cloned(),
            )
        };
        if stack.is_empty() {
            let err = crate::rpc::error(id, -32002, "nothing to redo", None);
            self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
            return;
        }

        // Guard against messages that reached goose outside honkd: if the conversation
        // tail has changed since the last /undo or /redo, end the /redo chain.
        if let Some(expected) = expected_tail {
            let export_val = match self.hub.export_tail(&self.sid, 5).await {
                Ok(v) => v,
                Err(e) => {
                    let err = crate::rpc::error(
                        id,
                        -32002,
                        format!("failed to export session: {e:#}"),
                        None,
                    );
                    self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
                    return;
                }
            };
            let current_tail = last_conversation_msg_id(&export_val);
            drop(export_val);
            if current_tail != expected {
                {
                    let sid = self.sid.clone();
                    let mut s = self.state_store.lock().await;
                    let _ = s.mutate(|st| {
                        st.redo_batches.remove(&sid);
                        st.redo_tail_id.remove(&sid);
                    });
                }
                let err = crate::rpc::error(
                    id,
                    -32002,
                    "nothing to redo (new messages arrived; use /trash to restore older turns)",
                    None,
                );
                self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
                return;
            }
        }

        let list_res = self
            .call_trash_rpc_with_retry(
                "_goose/unstable/session/conversation/list_trash",
                json!({
                    "sessionId": self.sid,
                    "includeRestored": false,
                }),
            )
            .await;
        let list_val = match list_res {
            Ok(v) => v,
            Err((code, msg, data, _)) => {
                let err = crate::rpc::error(id, code, msg, data);
                self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
                return;
            }
        };

        let unrestored: HashMap<String, Option<String>> = list_val
            .get("batches")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter(|b| b.get("restoredAtMs").is_none_or(Value::is_null))
                    .filter_map(|b| {
                        let bid = b.get("batchId").and_then(Value::as_str)?.to_string();
                        let fid = b
                            .get("firstMessageId")
                            .and_then(Value::as_str)
                            .map(String::from);
                        Some((bid, fid))
                    })
                    .collect()
            })
            .unwrap_or_default();

        stack.retain(|bid| unrestored.contains_key(bid));

        let Some(batch_id) = stack.pop() else {
            {
                let sid = self.sid.clone();
                let mut s = self.state_store.lock().await;
                let _ = s.mutate(|st| {
                    st.redo_batches.remove(&sid);
                    st.redo_tail_id.remove(&sid);
                });
            }
            let err = crate::rpc::error(id, -32002, "nothing to redo", None);
            self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
            return;
        };
        let first_msg_id = unrestored.get(&batch_id).cloned().flatten();
        let cleared = stack.is_empty();

        let restore_res = self
            .call_trash_rpc_with_retry(
                "_goose/unstable/session/conversation/restore_trash",
                json!({
                    "sessionId": self.sid,
                    "batchId": batch_id,
                }),
            )
            .await;
        let restore_val = match restore_res {
            Ok(v) => v,
            Err((code, msg, data, outcome_unknown)) => {
                let final_msg = if outcome_unknown {
                    self.start_rebuild().await;
                    format!("{msg} (state unknown; transcript refreshed)")
                } else {
                    msg
                };
                let err = crate::rpc::error(id, code, final_msg, data);
                self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
                return;
            }
        };

        let (later_turns_exist, post_redo_tail) = match self.rebuild_from_export_sync().await {
            Ok(export_val) => (
                first_msg_id
                    .as_deref()
                    .is_some_and(|fid| has_later_kickoff_after(&export_val, fid)),
                Some(last_conversation_msg_id(&export_val)),
            ),
            Err(e) => {
                tracing::warn!(
                    "Session {}: rebuild after restore_trash failed: {e:#}; scheduling async rebuild",
                    self.sid
                );
                self.start_rebuild().await;
                (false, None)
            }
        };

        {
            let sid = self.sid.clone();
            let mut s = self.state_store.lock().await;
            let _ = s.mutate(|st| {
                if stack.is_empty() {
                    st.redo_batches.remove(&sid);
                    st.redo_tail_id.remove(&sid);
                } else {
                    st.redo_batches.insert(sid.clone(), stack);
                    if let Some(tail) = post_redo_tail {
                        st.redo_tail_id.insert(sid, tail);
                    } else {
                        st.redo_tail_id.remove(&sid);
                    }
                }
            });
        }

        let restored_rows = restore_val
            .get("restored")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let skipped = restore_val
            .get("skipped")
            .and_then(Value::as_u64)
            .unwrap_or(0);

        let reply = json!({
            "restored": 1,
            "rowCount": restored_rows,
            "skipped": skipped,
            "cleared": cleared,
            "batchId": batch_id,
            "laterTurnsExist": later_turns_exist,
        });
        let resp = crate::rpc::response(id, reply);
        self.send_to_viewer_or_fallback(viewer_id, &viewer, resp);
    }

    async fn handle_trash_list(
        &mut self,
        include_restored: bool,
        viewer_id: ViewerId,
        viewer: ViewerTx,
        id: Value,
    ) {
        let res = self
            .call_trash_rpc_with_retry(
                "_goose/unstable/session/conversation/list_trash",
                json!({
                    "sessionId": self.sid,
                    "includeRestored": include_restored,
                }),
            )
            .await;
        match res {
            Ok(val) => {
                let resp = crate::rpc::response(id, val);
                self.send_to_viewer_or_fallback(viewer_id, &viewer, resp);
            }
            Err((code, msg, data, _)) => {
                let err = crate::rpc::error(id, code, msg, data);
                self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
            }
        }
    }

    async fn handle_trash_restore(
        &mut self,
        batch_id: String,
        viewer_id: ViewerId,
        viewer: ViewerTx,
        id: Value,
    ) {
        let restore_res = self
            .call_trash_rpc_with_retry(
                "_goose/unstable/session/conversation/restore_trash",
                json!({
                    "sessionId": self.sid,
                    "batchId": batch_id,
                }),
            )
            .await;
        let restore_val = match restore_res {
            Ok(v) => v,
            Err((code, msg, data, outcome_unknown)) => {
                let final_msg = if outcome_unknown {
                    self.start_rebuild().await;
                    format!("{msg} (state unknown; transcript refreshed)")
                } else {
                    msg
                };
                let err = crate::rpc::error(id, code, final_msg, data);
                self.send_to_viewer_or_fallback(viewer_id, &viewer, err);
                return;
            }
        };

        {
            let sid = self.sid.clone();
            let bid = batch_id.clone();
            let mut s = self.state_store.lock().await;
            if s.state()
                .redo_batches
                .get(&sid)
                .is_some_and(|v| v.contains(&bid))
            {
                let _ = s.mutate(|st| {
                    if let Some(v) = st.redo_batches.get_mut(&sid) {
                        v.retain(|x| x != &bid);
                        if v.is_empty() {
                            st.redo_batches.remove(&sid);
                        }
                    }
                });
            }
        }

        if let Err(e) = self.rebuild_from_export_sync().await {
            tracing::warn!(
                "Session {}: rebuild after trash restore failed: {e:#}; scheduling async rebuild",
                self.sid
            );
            self.start_rebuild().await;
        }

        let reply = json!({
            "batchId": batch_id,
            "restored": restore_val.get("restored").and_then(Value::as_u64).unwrap_or(0),
            "skipped": restore_val.get("skipped").and_then(Value::as_u64).unwrap_or(0),
            "reordered": restore_val.get("reordered").and_then(Value::as_bool).unwrap_or(false),
        });
        let resp = crate::rpc::response(id, reply);
        self.send_to_viewer_or_fallback(viewer_id, &viewer, resp);
    }
}

fn map_trash_error_message(kind: &str, err_val: &Value) -> String {
    let raw = err_val
        .pointer("/data/message")
        .or_else(|| err_val.get("message"))
        .and_then(Value::as_str)
        .unwrap_or("unknown error");
    match kind {
        "compaction" => "can't undo/restore past a compaction".to_string(),
        "active_run" => "a turn is still running in goose; cancel it and try again".to_string(),
        "not_found" => format!("not found: {raw}"),
        "not_turn_start" => "selected message is not a turn start".to_string(),
        "tool_pair" => "can't undo: a tool call pair crosses the turn boundary".to_string(),
        "already_restored" => "that trash batch was already restored".to_string(),
        "conflict" => format!("can't restore: {raw}"),
        "invalid_params" => format!("invalid parameters: {raw}"),
        _ => raw.to_string(),
    }
}

fn last_conversation_msg_id(export_val: &Value) -> Option<String> {
    export_val
        .get("conversation")
        .and_then(Value::as_array)
        .and_then(|arr| arr.last())
        .and_then(|m| m.get("id").and_then(Value::as_str))
        .map(String::from)
}

fn has_later_kickoff_after(export_val: &Value, first_msg_id: &str) -> bool {
    let Some(conv) = export_val.get("conversation").and_then(Value::as_array) else {
        return false;
    };
    let Some(pos) = conv
        .iter()
        .position(|m| m.get("id").and_then(Value::as_str) == Some(first_msg_id))
    else {
        return false;
    };
    conv[pos + 1..].iter().any(is_turn_kickoff_export)
}

fn is_turn_kickoff_export(msg: &Value) -> bool {
    if msg.get("role").and_then(Value::as_str) != Some("user") {
        return false;
    }
    let is_tool_resp = msg
        .get("content")
        .and_then(Value::as_array)
        .is_some_and(|arr| {
            arr.iter()
                .any(|b| b.get("type").and_then(Value::as_str) == Some("toolResponse"))
        });
    if is_tool_resp {
        return false;
    }
    if !honk_wire::export::is_message_user_visible(msg) {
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
    if extract_msg_text(msg)
        == "You MUST call the `final_output` tool NOW with the final output for the user."
    {
        return false;
    }
    true
}

fn extract_msg_text(msg: &Value) -> String {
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

pub(crate) fn append_reply_sidecar(
    path: &Path,
    upstream_id: &str,
    reply: &Value,
    user_text: Option<&str>,
    prompt_index: Option<usize>,
) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut opts = std::fs::OpenOptions::new();
    opts.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(path)?;
    let mut line = json!({
        "upstream_id": upstream_id,
        "reply": reply,
    });
    if let Some(t) = user_text {
        line["user_text"] = json!(t);
    }
    if let Some(idx) = prompt_index {
        line["prompt_index"] = json!(idx);
    }
    let mut s = serde_json::to_string(&line)?;
    s.push('\n');
    file.write_all(s.as_bytes())?;
    file.sync_all()?;
    Ok(())
}

pub(crate) fn load_reply_sidecar(path: &Path) -> HashMap<String, Value> {
    let mut map = HashMap::new();
    let Ok(content) = std::fs::read_to_string(path) else {
        return map;
    };
    for line in content.lines() {
        if let Ok(v) = serde_json::from_str::<Value>(line)
            && let Some(uid) = v.get("upstream_id").and_then(Value::as_str)
            && let Some(reply) = v.get("reply")
        {
            map.insert(uid.to_string(), reply.clone());
        }
    }
    map
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn text_frame(sid: &str, text: &str) -> Value {
        crate::rpc::notification(
            "session/update",
            json!({
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {
                        "type": "text",
                        "text": text,
                    }
                }
            }),
        )
    }

    fn usage_frame(sid: &str, used: u64, size: u64) -> Value {
        crate::rpc::notification(
            "session/update",
            json!({
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "usage_update",
                    "used": used,
                    "size": size,
                }
            }),
        )
    }

    #[tokio::test]
    async fn test_create_new_generation_carried_usage_ordering() {
        let d = tempfile::tempdir().unwrap();
        let state_store = Arc::new(Mutex::new(
            crate::state::StateStore::open(d.path(), None, false).unwrap(),
        ));
        let sid = "session-1";

        let export_frames = vec![text_frame(sid, "export text")];
        let carried = Some(usage_frame(sid, 100, 200));
        let buffered_frames = vec![
            (Some(10), text_frame(sid, "buffered text")),
            (Some(11), usage_frame(sid, 300, 400)),
        ];

        let (log, epoch) = create_new_generation_from_export(
            sid,
            d.path(),
            &state_store,
            export_frames,
            HashSet::new(),
            buffered_frames,
            carried,
            None,
            None,
            None,
            crate::log::UpstreamPageMeta::default(),
        )
        .await
        .unwrap();

        assert_eq!(epoch, 1);
        let entries = log.entries();
        assert_eq!(entries.len(), 4);

        // 1. Export frame
        assert_eq!(entries[0].upstream_id, None);
        assert_eq!(
            entries[0]
                .frame()
                .pointer("/params/update/content/text")
                .and_then(Value::as_str),
            Some("export text")
        );

        // 2. Carried usage frame (id None)
        assert_eq!(entries[1].upstream_id, None);
        assert_eq!(
            entries[1]
                .frame()
                .pointer("/params/update/used")
                .and_then(Value::as_u64),
            Some(100)
        );

        // 3. Buffered text frame
        assert_eq!(entries[2].upstream_id, Some(10));

        // 4. Buffered newer usage frame
        assert_eq!(entries[3].upstream_id, Some(11));
        assert_eq!(
            entries[3]
                .frame()
                .pointer("/params/update/used")
                .and_then(Value::as_u64),
            Some(300)
        );

        // Verify last_usage_frame on this log returns the newer buffered usage
        let last_u = crate::log::last_usage_frame(log.entries()).unwrap();
        assert_eq!(
            last_u
                .pointer("/params/update/used")
                .and_then(Value::as_u64),
            Some(300)
        );
    }

    #[tokio::test]
    async fn test_create_new_generation_export_used_override() {
        let d = tempfile::tempdir().unwrap();
        let state_store = Arc::new(Mutex::new(
            crate::state::StateStore::open(d.path(), None, false).unwrap(),
        ));
        let sid = "session-override";

        let export_frames = vec![text_frame(sid, "export text")];
        let carried_with_cost = crate::rpc::notification(
            "session/update",
            json!({
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "usage_update",
                    "used": 100,
                    "size": 200,
                    "cost": {
                        "amount": 0.05,
                        "currency": "USD"
                    }
                }
            }),
        );

        // Case 1: Carried usage exists, export_used is Some(175) -> overrides used, keeps size and cost
        let (log1, _epoch) = create_new_generation_from_export(
            sid,
            d.path(),
            &state_store,
            export_frames.clone(),
            HashSet::new(),
            Vec::new(),
            Some(carried_with_cost.clone()),
            Some(175),
            None,
            None,
            crate::log::UpstreamPageMeta::default(),
        )
        .await
        .unwrap();

        let entries1 = log1.entries();
        assert_eq!(entries1.len(), 2);
        let u1_frame = entries1[1].frame();
        let u1 = u1_frame.pointer("/params/update").unwrap();
        assert_eq!(u1.get("used").and_then(Value::as_u64), Some(175));
        assert_eq!(u1.get("size").and_then(Value::as_u64), Some(200));
        assert_eq!(
            u1.pointer("/cost/amount").and_then(Value::as_f64),
            Some(0.05)
        );

        // Case 2: No carried usage, export_used is Some(175) -> does NOT synthesize a frame
        let (log2, _epoch) = create_new_generation_from_export(
            sid,
            d.path(),
            &state_store,
            export_frames,
            HashSet::new(),
            Vec::new(),
            None,
            Some(175),
            None,
            None,
            crate::log::UpstreamPageMeta::default(),
        )
        .await
        .unwrap();

        let entries2 = log2.entries();
        assert_eq!(
            entries2.len(),
            1,
            "must not synthesize usage frame when carried is None"
        );
    }

    async fn hook_test_handler(
        axum::extract::State(tx): axum::extract::State<
            tokio::sync::mpsc::Sender<serde_json::Value>,
        >,
        axum::extract::Json(event): axum::extract::Json<serde_json::Value>,
    ) -> axum::http::StatusCode {
        let _ = tx.send(event).await;
        axum::http::StatusCode::OK
    }

    #[tokio::test]
    async fn test_usage_update_while_rebuilding_updates_last_usage_and_reports_to_hook() {
        let fake = honk_testgoose::FakeGoose::start().await;
        fake.advertise_patched(true);

        let d = tempfile::tempdir().unwrap();
        let state_store = Arc::new(Mutex::new(
            crate::state::StateStore::open(d.path(), None, false).unwrap(),
        ));
        let sid = "ses_rebuilding_hook";

        // Setup a test hook receiver
        let (hook_tx, mut hook_rx) = tokio::sync::mpsc::channel(10);
        let app = axum::Router::new()
            .route("/hook", axum::routing::post(hook_test_handler))
            .with_state(hook_tx);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let hook_opts = crate::turn_hook::HookOpts {
            queue: 16,
            request_timeout: Duration::from_secs(2),
            retry_window: Duration::from_secs(5),
            backoff_initial: Duration::from_millis(10),
            backoff_max: Duration::from_millis(50),
        };
        let turn_hook =
            crate::turn_hook::TurnHook::spawn(format!("http://{addr}/hook"), None, None, hook_opts);

        let up_stream = honk_upstream::Upstream::initialize_with(
            &fake.url(),
            fake.secret().to_string(),
            honk_upstream::Recorder::disabled(),
            &honk_upstream::UpstreamOpts::default(),
        )
        .await
        .unwrap();
        let (up_handle, event_rx) = up_stream.split();
        let (self_tx, rx) = tokio::sync::mpsc::channel(32);

        // Pre-populate log with turn 1 usage (used: 100, size: 200)
        let log_path = d.path().join("sessions").join(format!("{sid}.jsonl"));
        let initial_entries = vec![(None, usage_frame(sid, 100, 200))];
        let log = crate::log::SessionLog::create(&log_path, 1, None, initial_entries).unwrap();

        use clap::Parser;
        let args = Arc::new(crate::config::Args::parse_from([
            "honkd",
            "--upstream",
            &fake.url(),
            "--upstream-secret-file",
            fake.secret_file().to_str().unwrap(),
            "--turn-hook-url",
            &format!("http://{addr}/hook"),
        ]));

        let hub = Arc::new(crate::hub::Hub {
            args,
            state: state_store.clone(),
            state_dir: d.path().to_path_buf(),
            upstream_url: fake.url(),
            upstream_secret: fake.secret().to_string(),
            turn_hook: Some(turn_hook),
            control: Arc::new(tokio::sync::RwLock::new(up_handle.clone())),
            control_init_result: Arc::new(std::sync::RwLock::new(json!({}))),
            is_control_connected: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            upstream_unpatched_refused: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            control_connected_notify: Arc::new(tokio::sync::Notify::new()),
            control_reconnecting: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            reactivation_slot: Arc::new(tokio::sync::Mutex::new(tokio::time::Instant::now())),
            export_permits: Arc::new(tokio::sync::Semaphore::new(
                crate::hub::MAX_CONCURRENT_EXPORTS,
            )),
            upstream_ids: Arc::new(tokio::sync::Mutex::new(crate::rpc::UpstreamIds::new(1))),
            pending_control: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            sessions: Arc::new(tokio::sync::RwLock::new(HashMap::new())),
            running_sessions: Arc::new(std::sync::RwLock::new(HashSet::new())),
            self_weak: std::sync::RwLock::new(None),
            activating: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            evicting: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            in_flight_creations: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            next_actor_id: Arc::new(std::sync::atomic::AtomicU64::new(1)),
            mcp: None,
            quote_reads: Arc::new(tokio::sync::Semaphore::new(1)),
            quote_cache: Default::default(),
            quote_batch_bytes: crate::quote::trim::BATCH_BYTES,
            quote_posts: None,
        });

        // Seeded from log::last_usage_frame
        let seeded_usage = crate::log::last_usage_frame(log.entries())
            .and_then(|f| honk_wire::usage(f.pointer("/params/update")?));
        assert_eq!(seeded_usage.as_ref().map(|u| u.used), Some(100));

        let mut session = Session {
            sid: sid.to_string(),
            state_dir: d.path().to_path_buf(),
            state_store,
            hub,
            up: up_handle,
            events: event_rx,
            rx,
            self_tx,
            log,
            turn: TurnCore::default(),
            state: ActorState::Rebuilding, // Simulating turn-end rebuild in progress
            ids: crate::rpc::UpstreamIds::new(1),
            last_processed_session_id: None,
            last_processed_conn_id: None,
            viewers: HashMap::new(),
            pending_requests: HashMap::new(),
            pending_server_requests: Vec::new(),
            recently_resolved: HashSet::new(),
            init_result: json!({}),
            queued_msgs: VecDeque::new(),
            rebuilding_buffered_frames: Vec::new(),
            rebuild_at_turn_end: false,
            suppressed_keys: HashSet::new(),
            gap_evidenced: false,
            start_reattach: false,
            needs_rebuild: false,
            inflight_needs_delivery_check: false,
            finalizing_waiters: HashMap::new(),
            active_probe_id: None,
            gap_synthesis_grace: Duration::from_millis(500),
            synthesized_replies: HashSet::new(),
            initial_events: Vec::new(),
            gap_synthesis_pending: false,
            reactivating: false,
            reactivation_token: 0,
            rebuild_token: 0,
            ambiguous_check_token: 0,
            ambiguous_window_expired: false,
            ambiguous_export_in_flight: false,
            last_started_upstream: None,
            last_usage: seeded_usage,
            live_turn_text: None,
            mcp_op_running: false,
            queued_mcp_launches: VecDeque::new(),
        };

        // 1. Upstream frame with method != "session/update" must NOT update last_usage
        let custom_method_frame = crate::rpc::notification(
            "_goose/unstable/session/update",
            json!({
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "usage_update",
                    "used": 999,
                    "size": 999,
                }
            }),
        );
        session
            .on_upstream(honk_upstream::Event::Frame(
                honk_upstream::StreamKey::Session(sid.to_string()),
                custom_method_frame,
                Some(1),
            ))
            .await;
        assert_eq!(session.last_usage.as_ref().map(|u| u.used), Some(100));

        // 2. Upstream usage_update (used: 40) arrives while Rebuilding
        let new_usage = usage_frame(sid, 40, 200);
        session
            .on_upstream(honk_upstream::Event::Frame(
                honk_upstream::StreamKey::Session(sid.to_string()),
                new_usage,
                Some(2),
            ))
            .await;

        // Verify it was buffered into rebuilding_buffered_frames, NOT appended to log
        assert_eq!(session.rebuilding_buffered_frames.len(), 2);
        assert_eq!(
            crate::log::last_usage_frame(session.log.entries())
                .unwrap()
                .pointer("/params/update/used")
                .and_then(Value::as_u64),
            Some(100),
            "log must still have old value (100) while rebuilding"
        );

        // Verify session.last_usage WAS updated to the new value (40)
        assert_eq!(
            session.last_usage.as_ref().map(|u| u.used),
            Some(40),
            "last_usage must reflect the buffered frame (40)"
        );

        // 3. Prompt reply arrives -> handle_reply_text fires turn hook
        let turn_meta = crate::turn::TurnMeta {
            upstream_id: "up_1".to_string(),
            run_id: Some("run_1".to_string()),
            client_req_ids: vec!["c1".to_string()],
            prompt_text: "test prompt".to_string(),
            honk_reason: None,
            cancel_reason: None,
        };
        session
            .handle_reply_text(
                vec![],
                crate::session::Reply::Result(json!({
                    "stopReason": "end_turn",
                })),
                Some("assistant response".to_string()),
                Some(turn_meta),
            )
            .await;

        // Verify hook receives turn.started then turn.ended with usage = 40
        let ev1 = hook_rx.recv().await.unwrap();
        assert_eq!(ev1["type"], "turn.started");

        let ev2 = hook_rx.recv().await.unwrap();
        assert_eq!(ev2["type"], "turn.ended");
        assert_eq!(
            ev2.pointer("/usage/used").and_then(Value::as_u64),
            Some(40),
            "hook must report the fresh usage (40), not the stale log value (100)"
        );
    }

    use clap::Parser;

    fn test_viewer_tx(
        tx: tokio::sync::mpsc::Sender<axum::extract::ws::Message>,
    ) -> crate::viewer::ViewerTx {
        let (replay_tx, _replay_rx) = tokio::sync::mpsc::channel(1);
        let evict = Arc::new(tokio::sync::Notify::new());
        crate::viewer::ViewerTx::new(tx, replay_tx, evict)
    }

    #[tokio::test]
    async fn test_internal_request_and_actor_requester() {
        use crate::mcp::ops::GooseRequester;
        let (self_tx, mut self_rx) = tokio::sync::mpsc::channel(10);
        let requester = ActorRequester { tx: self_tx };

        let req_fut = requester.request(
            "_goose/unstable/session/extensions/list",
            json!({"sessionId": "ses_test"}),
        );

        let handle_msg = tokio::spawn(async move {
            let msg = self_rx.recv().await.unwrap();
            match msg {
                SessionMsg::Internal {
                    method,
                    params,
                    reply,
                } => {
                    assert_eq!(method, "_goose/unstable/session/extensions/list");
                    assert_eq!(params["sessionId"], "ses_test");
                    let _ = reply.send(Ok(json!({"extensions": []})));
                }
                _ => panic!("unexpected msg"),
            }
        });

        let res = req_fut.await.unwrap();
        assert_eq!(res, json!({"extensions": []}));
        handle_msg.await.unwrap();
    }

    async fn create_test_session(
        sid: &str,
        state: ActorState,
    ) -> (Session, tempfile::TempDir, honk_testgoose::FakeGoose) {
        let d = tempfile::tempdir().unwrap();
        let state_store = Arc::new(tokio::sync::Mutex::new(
            crate::state::StateStore::open(d.path(), None, false).unwrap(),
        ));
        let log = crate::log::SessionLog::create(&d.path().join("test.jsonl"), 1, None, Vec::new())
            .unwrap();
        let (self_tx, rx) = tokio::sync::mpsc::channel(10);
        let fake = honk_testgoose::FakeGoose::start().await;
        let up = honk_upstream::Upstream::initialize(
            &fake.url(),
            fake.secret().to_string(),
            honk_upstream::Recorder::disabled(),
        )
        .await
        .unwrap();
        let (up_handle, event_rx) = up.split();

        let hub = Arc::new(crate::hub::Hub {
            args: Arc::new(
                crate::config::Args::try_parse_from([
                    "honkd",
                    "--upstream-secret-file",
                    fake.secret_file().to_str().unwrap(),
                ])
                .unwrap(),
            ),
            state: state_store.clone(),
            state_dir: d.path().to_path_buf(),
            upstream_url: fake.url(),
            upstream_secret: fake.secret().to_string(),
            turn_hook: None,
            control: Arc::new(tokio::sync::RwLock::new(up_handle.clone())),
            control_init_result: Arc::new(std::sync::RwLock::new(json!({}))),
            is_control_connected: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            upstream_unpatched_refused: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            control_connected_notify: Arc::new(tokio::sync::Notify::new()),
            control_reconnecting: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            reactivation_slot: Arc::new(tokio::sync::Mutex::new(tokio::time::Instant::now())),
            export_permits: Arc::new(tokio::sync::Semaphore::new(
                crate::hub::MAX_CONCURRENT_EXPORTS,
            )),
            upstream_ids: Arc::new(tokio::sync::Mutex::new(crate::rpc::UpstreamIds::new(1))),
            pending_control: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            sessions: Arc::new(tokio::sync::RwLock::new(HashMap::new())),
            running_sessions: Arc::new(std::sync::RwLock::new(HashSet::new())),
            self_weak: std::sync::RwLock::new(None),
            activating: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            evicting: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            in_flight_creations: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            next_actor_id: Arc::new(std::sync::atomic::AtomicU64::new(1)),
            mcp: None,
            quote_reads: Arc::new(tokio::sync::Semaphore::new(1)),
            quote_cache: Default::default(),
            quote_batch_bytes: crate::quote::trim::BATCH_BYTES,
            quote_posts: None,
        });

        let session = Session {
            sid: sid.to_string(),
            state_dir: d.path().to_path_buf(),
            state_store: state_store.clone(),
            hub,
            up: up_handle,
            events: event_rx,
            rx,
            self_tx,
            log,
            turn: TurnCore::default(),
            state,
            ids: crate::rpc::UpstreamIds::new(1),
            last_processed_session_id: None,
            last_processed_conn_id: None,
            viewers: HashMap::new(),
            pending_requests: HashMap::new(),
            pending_server_requests: Vec::new(),
            recently_resolved: HashSet::new(),
            init_result: json!({}),
            queued_msgs: VecDeque::new(),
            rebuilding_buffered_frames: Vec::new(),
            rebuild_at_turn_end: false,
            suppressed_keys: HashSet::new(),
            gap_evidenced: false,
            start_reattach: false,
            needs_rebuild: false,
            inflight_needs_delivery_check: false,
            finalizing_waiters: HashMap::new(),
            active_probe_id: None,
            gap_synthesis_grace: Duration::from_millis(500),
            synthesized_replies: HashSet::new(),
            initial_events: Vec::new(),
            gap_synthesis_pending: false,
            reactivating: false,
            reactivation_token: 0,
            rebuild_token: 0,
            ambiguous_check_token: 0,
            ambiguous_window_expired: false,
            ambiguous_export_in_flight: false,
            last_started_upstream: None,
            last_usage: None,
            live_turn_text: None,
            mcp_op_running: false,
            queued_mcp_launches: VecDeque::new(),
        };
        (session, d, fake)
    }

    #[tokio::test]
    async fn test_internal_and_mcp_op_queued_while_rebuilding() {
        let (mut session, _d, _fake) =
            create_test_session("ses_queue_test", ActorState::Rebuilding).await;

        let (reply_tx, _reply_rx) = tokio::sync::oneshot::channel();
        session
            .on_msg(SessionMsg::Internal {
                method: "_goose/unstable/session/extensions/list".to_string(),
                params: json!({"sessionId": "ses_queue_test"}),
                reply: reply_tx,
            })
            .await;
        assert_eq!(session.queued_msgs.len(), 1);

        let (v_tx, _v_rx) = tokio::sync::mpsc::channel(10);
        session
            .on_msg(SessionMsg::McpOp {
                viewer_id: 1,
                viewer: test_viewer_tx(v_tx),
                id: json!(10),
                op: McpOpKind::List,
            })
            .await;
        assert_eq!(session.queued_msgs.len(), 2);

        let (self_reply_tx, _self_reply_rx) = tokio::sync::oneshot::channel();
        session
            .on_msg(SessionMsg::McpSelfOp {
                op: McpOpKind::List,
                reason: None,
                reply: self_reply_tx,
            })
            .await;
        assert_eq!(session.queued_msgs.len(), 3);
    }

    #[tokio::test]
    async fn test_model_list_auto_attaches_unknown_viewer() {
        let (mut session, _d, _fake) =
            create_test_session("ses_model_list_attach", ActorState::Live).await;
        assert!(!session.viewers.contains_key(&1));

        let (v_tx, mut v_rx) = tokio::sync::mpsc::channel(10);
        session
            .on_msg(SessionMsg::ModelList {
                viewer_id: 1,
                viewer: test_viewer_tx(v_tx),
                is_honk_aware: true,
                id: json!(42),
                configured: None,
                warning: None,
                all_providers: false,
            })
            .await;

        assert!(session.viewers.contains_key(&1));
        let msg = v_rx.recv().await.expect("received frame");
        match msg {
            axum::extract::ws::Message::Text(t) => {
                let v: Value = serde_json::from_str(&t).unwrap();
                assert_eq!(v.get("id"), Some(&json!(42)));
            }
            other => panic!("expected Text message, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_fail_pending_requests_fails_internal_oneshot() {
        let (mut session, _d, _fake) = create_test_session("ses_fail_test", ActorState::Live).await;
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        session.pending_requests.insert(
            "up_req_1".to_string(),
            PendingSessionRequest {
                target: PendingTarget::Internal(reply_tx),
            },
        );

        session.fail_pending_requests("upstream_gone");

        let err = reply_rx.await.unwrap().unwrap_err();
        assert!(err.contains("Upstream connection was replaced"));
        assert!(err.contains("upstream_gone"));
    }

    #[tokio::test]
    async fn test_is_idle_requires_mcp_op_not_running() {
        let (mut session, _d, _fake) = create_test_session("ses_idle_test", ActorState::Live).await;
        assert!(session.is_idle());

        session.mcp_op_running = true;
        assert!(!session.is_idle());

        session.mcp_op_running = false;
        assert!(session.is_idle());
    }

    #[tokio::test]
    async fn test_internal_request_closed_reply_not_sent() {
        let (mut session, _d, _fake) =
            create_test_session("ses_internal_closed", ActorState::Live).await;
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        drop(reply_rx); // receiver gone/timed out

        session
            .on_msg(SessionMsg::Internal {
                method: "test_method".to_string(),
                params: json!({}),
                reply: reply_tx,
            })
            .await;

        assert!(session.pending_requests.is_empty());
        assert!(session.queued_msgs.is_empty());
    }

    #[tokio::test]
    async fn test_is_idle_prunes_closed_internal_requests() {
        let (mut session, _d, _fake) =
            create_test_session("ses_idle_prune", ActorState::Live).await;
        assert!(session.is_idle());

        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        session.pending_requests.insert(
            "up_req_internal".to_string(),
            PendingSessionRequest {
                target: PendingTarget::Internal(reply_tx),
            },
        );

        // While receiver is alive, not idle
        assert!(!session.is_idle());

        // Drop receiver -> receiver is closed
        drop(reply_rx);

        // is_idle() must prune closed internal requests and return true
        assert!(session.is_idle());
        assert!(session.pending_requests.is_empty());
    }

    #[tokio::test]
    async fn test_reactivation_failed_fails_queued_mcp_and_internal_msgs() {
        let (mut session, _d, _fake) =
            create_test_session("ses_react_fail", ActorState::Reattaching).await;
        session.reactivating = true;

        let (internal_tx, internal_rx) = tokio::sync::oneshot::channel();
        session.queued_msgs.push_back(SessionMsg::Internal {
            method: "test_method".to_string(),
            params: json!({}),
            reply: internal_tx,
        });

        let (launch_tx, launch_rx) = tokio::sync::oneshot::channel();
        session.queued_msgs.push_back(SessionMsg::McpLaunch {
            viewer_id: 1,
            names: vec!["slack".to_string()],
            confirm: vec!["slack".to_string()],
            reply: launch_tx,
        });

        let (viewer_tx, mut viewer_rx) = tokio::sync::mpsc::channel(10);
        let vtx = test_viewer_tx(viewer_tx);
        session.attach_live(2, vtx.clone(), true);

        session.queued_msgs.push_back(SessionMsg::McpOp {
            viewer_id: 2,
            viewer: vtx,
            id: json!(42),
            op: McpOpKind::List,
        });

        session
            .on_msg(SessionMsg::ReactivationFailed {
                token: session.reactivation_token,
                reason: "upstream gone".to_string(),
                permanent: true,
            })
            .await;

        // Internal oneshot failed
        let int_res = internal_rx.await.unwrap();
        assert!(int_res.unwrap_err().contains("Session is gone"));

        // Launch oneshot failed
        let launch_res = launch_rx.await.unwrap();
        assert_eq!(launch_res.unwrap_err().code, -32000);

        // Viewer got -32000 error
        let v_frame = viewer_rx.recv().await.unwrap();
        let v_json: Value = serde_json::from_str(v_frame.to_text().unwrap()).unwrap();
        assert_eq!(v_json["id"], 42);
        assert_eq!(v_json["error"]["code"], -32000);
    }

    #[tokio::test]
    async fn test_mcp_op_refusals_busy_and_in_progress() {
        let (mut session, _d, _fake) =
            create_test_session("ses_mcp_busy_test", ActorState::Live).await;
        let (viewer_tx, mut viewer_rx) = tokio::sync::mpsc::channel(10);
        let vtx = test_viewer_tx(viewer_tx);
        session.attach_live(1, vtx.clone(), true);

        // 1. Simulate active run: turn.run is Some
        session.turn.run = Some("run_active_123".to_string());
        session
            .on_msg(SessionMsg::McpOp {
                viewer_id: 1,
                viewer: vtx.clone(),
                id: json!(101),
                op: McpOpKind::Enable {
                    names: vec!["slack".to_string()],
                    confirm: vec![],
                },
            })
            .await;

        let frame1 = viewer_rx.recv().await.unwrap();
        let frame1_json: Value = serde_json::from_str(frame1.to_text().unwrap()).unwrap();
        assert_eq!(frame1_json["error"]["code"], -32002);
        assert_eq!(
            frame1_json["error"]["message"],
            "session is busy; try after this turn"
        );

        // 2. Clear run, simulate mcp_op_running = true
        session.turn.run = None;
        session.mcp_op_running = true;

        session
            .on_msg(SessionMsg::McpOp {
                viewer_id: 1,
                viewer: vtx.clone(),
                id: json!(102),
                op: McpOpKind::Disable {
                    names: vec!["slack".to_string()],
                },
            })
            .await;

        let frame2 = viewer_rx.recv().await.unwrap();
        let frame2_json: Value = serde_json::from_str(frame2.to_text().unwrap()).unwrap();
        assert_eq!(frame2_json["error"]["code"], -32002);
        assert_eq!(
            frame2_json["error"]["message"],
            "another /mcp change is in progress"
        );
    }

    #[tokio::test]
    async fn test_mcp_op_done_fanout_origins() {
        let (mut session, _d, _fake) =
            create_test_session("ses_mcp_done_test", ActorState::Live).await;
        session.mcp_op_running = true;

        let (v1_tx, mut v1_rx) = tokio::sync::mpsc::channel(10);
        let (v2_tx, mut v2_rx) = tokio::sync::mpsc::channel(10);
        let (v3_tx, mut v3_rx) = tokio::sync::mpsc::channel(10);

        session.attach_live(1, test_viewer_tx(v1_tx), true);
        session.attach_live(2, test_viewer_tx(v2_tx), true);
        session.attach_live(3, test_viewer_tx(v3_tx), false);

        // Legacy viewer gets synthetic session_info_update on attach; drain it
        let initial_v3 = v3_rx.recv().await.unwrap();
        let initial_v3_json: Value = serde_json::from_str(initial_v3.to_text().unwrap()).unwrap();
        assert_eq!(
            initial_v3_json.pointer("/params/update/sessionUpdate"),
            Some(&json!("session_info_update"))
        );

        session
            .on_msg(SessionMsg::McpOpDone {
                origin: McpOpOrigin::Viewer(Some(1)),
                enabled: vec!["slack".to_string()],
                change: "enabled slack".to_string(),
                changed: true,
                target: McpTarget::None,
                outcome: Ok(McpOpOutput::Op(crate::mcp::ops::OpResult {
                    results: vec![],
                    servers: vec![],
                    other: vec![],
                    enabled: vec!["slack".to_string()],
                    summary: "enabled slack".to_string(),
                })),
            })
            .await;

        // mcp_op_running must be cleared
        assert!(!session.mcp_op_running);

        // Viewer 1 gets origin: "you"
        let f1 = v1_rx.recv().await.unwrap();
        let f1_json: Value = serde_json::from_str(f1.to_text().unwrap()).unwrap();
        assert_eq!(f1_json["method"], "_honk/mcp_changed");
        assert_eq!(f1_json["params"]["origin"], "you");
        assert_eq!(f1_json["params"]["change"], "enabled slack");
        assert_eq!(f1_json["params"]["enabled"], json!(["slack"]));

        // Viewer 2 gets origin: "other"
        let f2 = v2_rx.recv().await.unwrap();
        let f2_json: Value = serde_json::from_str(f2.to_text().unwrap()).unwrap();
        assert_eq!(f2_json["method"], "_honk/mcp_changed");
        assert_eq!(f2_json["params"]["origin"], "other");
        assert_eq!(f2_json["params"]["change"], "enabled slack");

        // Viewer 3 (legacy) receives NOTHING
        assert!(v3_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_mcp_self_op_not_busy_during_turn() {
        let (mut session, _d, _fake) =
            create_test_session("ses_self_op_busy_test", ActorState::Live).await;

        // Simulate active turn
        session.turn.run = Some("run_active_456".to_string());

        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        session
            .on_msg(SessionMsg::McpSelfOp {
                op: McpOpKind::Enable {
                    names: vec!["slack-ro".to_string()],
                    confirm: vec![],
                },
                reason: None,
                reply: reply_tx,
            })
            .await;

        // Since hub.mcp is None in create_test_session, it proceeds past busy check and returns catalog unconfigured (-32601)
        let res = reply_rx.await.unwrap();
        assert_eq!(res.unwrap_err().code, -32601);
    }

    #[tokio::test]
    async fn test_mcp_self_op_refused_when_another_op_running() {
        let (mut session, _d, _fake) =
            create_test_session("ses_self_op_in_prog", ActorState::Live).await;
        session.mcp_op_running = true;

        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        session
            .on_msg(SessionMsg::McpSelfOp {
                op: McpOpKind::Enable {
                    names: vec!["slack-ro".to_string()],
                    confirm: vec![],
                },
                reason: None,
                reply: reply_tx,
            })
            .await;

        let res = reply_rx.await.unwrap();
        let err = res.unwrap_err();
        assert_eq!(err.code, -32002);
        assert_eq!(err.message, "another /mcp change is in progress");
    }

    #[tokio::test]
    async fn test_mcp_op_done_fanout_agent_origin_and_reason() {
        let (mut session, _d, _fake) =
            create_test_session("ses_mcp_done_agent_test", ActorState::Live).await;
        session.mcp_op_running = true;

        let (v1_tx, mut v1_rx) = tokio::sync::mpsc::channel(10);
        let (v2_tx, mut v2_rx) = tokio::sync::mpsc::channel(10);
        let (v3_tx, mut v3_rx) = tokio::sync::mpsc::channel(10);

        session.attach_live(1, test_viewer_tx(v1_tx), true);
        session.attach_live(2, test_viewer_tx(v2_tx), true);
        session.attach_live(3, test_viewer_tx(v3_tx), false);

        // Drain synthetic session_info_update from legacy viewer v3
        let _ = v3_rx.recv().await.unwrap();

        // 1. With reason
        session
            .on_msg(SessionMsg::McpOpDone {
                origin: McpOpOrigin::Agent {
                    reason: Some("investigate incident".to_string()),
                },
                enabled: vec!["slack".to_string()],
                change: "enabled slack".to_string(),
                changed: true,
                target: McpTarget::None,
                outcome: Ok(McpOpOutput::Op(crate::mcp::ops::OpResult {
                    results: vec![],
                    servers: vec![],
                    other: vec![],
                    enabled: vec!["slack".to_string()],
                    summary: "enabled slack".to_string(),
                })),
            })
            .await;

        assert!(!session.mcp_op_running);

        let f1 = v1_rx.recv().await.unwrap();
        let f1_json: Value = serde_json::from_str(f1.to_text().unwrap()).unwrap();
        assert_eq!(f1_json["method"], "_honk/mcp_changed");
        assert_eq!(f1_json["params"]["origin"], "agent");
        assert_eq!(f1_json["params"]["reason"], "investigate incident");
        assert_eq!(f1_json["params"]["change"], "enabled slack");
        assert_eq!(f1_json["params"]["enabled"], json!(["slack"]));

        let f2 = v2_rx.recv().await.unwrap();
        let f2_json: Value = serde_json::from_str(f2.to_text().unwrap()).unwrap();
        assert_eq!(f2_json["method"], "_honk/mcp_changed");
        assert_eq!(f2_json["params"]["origin"], "agent");
        assert_eq!(f2_json["params"]["reason"], "investigate incident");

        // Legacy viewer v3 receives nothing
        assert!(v3_rx.try_recv().is_err());

        // 2. Without reason
        session.mcp_op_running = true;
        session
            .on_msg(SessionMsg::McpOpDone {
                origin: McpOpOrigin::Agent { reason: None },
                enabled: vec![],
                change: "disabled slack".to_string(),
                changed: true,
                target: McpTarget::None,
                outcome: Ok(McpOpOutput::Op(crate::mcp::ops::OpResult {
                    results: vec![],
                    servers: vec![],
                    other: vec![],
                    enabled: vec![],
                    summary: "disabled slack".to_string(),
                })),
            })
            .await;

        let f1_no_reason = v1_rx.recv().await.unwrap();
        let f1_no_reason_json: Value =
            serde_json::from_str(f1_no_reason.to_text().unwrap()).unwrap();
        assert_eq!(f1_no_reason_json["params"]["origin"], "agent");
        assert!(f1_no_reason_json["params"].get("reason").is_none());
    }

    #[tokio::test]
    async fn test_mcp_task_timeout_message_agent_vs_viewer() {
        tokio::time::pause();

        let (mut session, _d, _fake) =
            create_test_session("ses_timeout_msg_test", ActorState::Live).await;
        let tmp_cat = tempfile::tempdir().unwrap();
        let cat_path = tmp_cat.path().join("opencode.json");
        std::fs::write(
            &cat_path,
            json!({
                "mcp": {
                    "local-test": {
                        "type": "local",
                        "command": ["echo"]
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        Arc::get_mut(&mut session.hub).unwrap().mcp = Some(crate::mcp::McpConfig {
            catalog_path: Some(cat_path),
            policy: crate::mcp::ops::Policy::new(vec!["local-test".to_string()]),
            swarm: None,
            project: false,
            mcp_remote_bin: None,
            query_overrides: Default::default(),
        });

        // 1. Agent origin timeout
        let (reply_tx, mut reply_rx) = tokio::sync::oneshot::channel();
        session
            .on_msg(SessionMsg::McpSelfOp {
                op: McpOpKind::Enable {
                    names: vec!["local-test".to_string()],
                    confirm: vec![],
                },
                reason: None,
                reply: reply_tx,
            })
            .await;

        tokio::task::yield_now().await;
        let internal1 = session.rx.recv().await.unwrap();
        if let SessionMsg::Internal { reply, .. } = internal1 {
            tokio::time::advance(Duration::from_secs(35)).await;
            let _ = reply.send(Ok(json!([])));
        }

        tokio::task::yield_now().await;
        let _internal2 = session.rx.recv().await.unwrap();
        tokio::time::advance(Duration::from_secs(30)).await;
        tokio::task::yield_now().await;

        let done_msg = session.rx.recv().await.unwrap();
        session.on_msg(done_msg).await;
        assert!(!session.mcp_op_running);

        let err_agent = reply_rx.try_recv().unwrap().unwrap_err();
        assert_eq!(err_agent.code, -32603);
        assert_eq!(
            err_agent.message,
            "timed out; the change may still land; call mcp_list"
        );

        // 2. Viewer origin timeout
        let (v_tx, mut v_rx) = tokio::sync::mpsc::channel(10);
        session
            .on_msg(SessionMsg::McpOp {
                viewer_id: 1,
                viewer: test_viewer_tx(v_tx),
                id: json!(42),
                op: McpOpKind::Enable {
                    names: vec!["local-test".to_string()],
                    confirm: vec![],
                },
            })
            .await;

        tokio::task::yield_now().await;
        let v_internal1 = session.rx.recv().await.unwrap();
        if let SessionMsg::Internal { reply, .. } = v_internal1 {
            tokio::time::advance(Duration::from_secs(35)).await;
            let _ = reply.send(Ok(json!([])));
        }

        tokio::task::yield_now().await;
        let _v_internal2 = session.rx.recv().await.unwrap();
        tokio::time::advance(Duration::from_secs(30)).await;
        tokio::task::yield_now().await;

        let v_done_msg = session.rx.recv().await.unwrap();
        session.on_msg(v_done_msg).await;
        assert!(!session.mcp_op_running);

        let frame = v_rx.recv().await.unwrap();
        let frame_json: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        assert_eq!(frame_json["error"]["code"], -32603);
        assert_eq!(
            frame_json["error"]["message"],
            "MCP change timed out; run /mcp to see the current state"
        );
    }

    #[tokio::test]
    async fn test_internal_request_error_includes_error_data() {
        let (mut session, _d, _fake) =
            create_test_session("ses_internal_err_test", ActorState::Live).await;
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        session.pending_requests.insert(
            "up_req_internal".to_string(),
            PendingSessionRequest {
                target: PendingTarget::Internal(reply_tx),
            },
        );

        let err_frame = json!({
            "jsonrpc": "2.0",
            "id": "up_req_internal",
            "error": {
                "code": -32603,
                "message": "Internal error",
                "data": "honk-mcp: cannot read /path/to/secret"
            }
        });

        session
            .on_upstream(honk_upstream::Event::Frame(
                honk_upstream::StreamKey::Session(session.sid.clone()),
                err_frame,
                None,
            ))
            .await;

        let err = reply_rx.await.unwrap().unwrap_err();
        assert!(err.contains("Internal error"));
        assert!(err.contains("cannot read /path/to/secret"));
    }

    #[tokio::test]
    async fn test_return_undelivered_to_hub_mcp_messages() {
        let (mut session, _d, fake) =
            create_test_session("ses_undelivered_mcp", ActorState::Live).await;
        *session.hub.self_weak.write().unwrap() = Some(Arc::downgrade(&session.hub));

        // Drop fake server so get_or_activate_session will fail
        drop(fake);

        // 1. McpOpDone: target should receive the computed outcome
        let (done_reply_tx, done_reply_rx) = tokio::sync::oneshot::channel();
        let done_target = McpTarget::SelfOp {
            reply: done_reply_tx,
        };
        session
            .self_tx
            .send(SessionMsg::McpOpDone {
                origin: McpOpOrigin::Viewer(Some(1)),
                enabled: vec![],
                change: "".to_string(),
                changed: false,
                target: done_target,
                outcome: Ok(McpOpOutput::Op(crate::mcp::ops::OpResult {
                    results: vec![],
                    servers: vec![],
                    other: vec![],
                    enabled: vec![],
                    summary: "ok".to_string(),
                })),
            })
            .await
            .unwrap();

        // 2. McpOp: viewer should receive an error frame
        let (viewer_tx, mut viewer_rx) = tokio::sync::mpsc::channel(10);
        let vtx = test_viewer_tx(viewer_tx);
        session
            .self_tx
            .send(SessionMsg::McpOp {
                viewer_id: 1,
                viewer: vtx,
                id: json!(99),
                op: McpOpKind::List,
            })
            .await
            .unwrap();

        // 3. McpLaunch: reply oneshot should receive Err(OpError)
        let (launch_tx, launch_rx) = tokio::sync::oneshot::channel();
        session
            .self_tx
            .send(SessionMsg::McpLaunch {
                viewer_id: 1,
                names: vec!["slack".to_string()],
                confirm: vec![],
                reply: launch_tx,
            })
            .await
            .unwrap();

        // 4. McpSelfOp: reply oneshot should receive Err(OpError)
        let (self_op_tx, self_op_rx) = tokio::sync::oneshot::channel();
        session
            .self_tx
            .send(SessionMsg::McpSelfOp {
                op: McpOpKind::List,
                reason: None,
                reply: self_op_tx,
            })
            .await
            .unwrap();

        // Call return_undelivered_to_hub
        session.return_undelivered_to_hub();

        // Verify done_reply_rx got Ok outcome
        let done_res = tokio::time::timeout(Duration::from_secs(5), done_reply_rx)
            .await
            .expect("timeout waiting for done_reply_rx")
            .expect("done_reply_rx channel closed");
        assert!(done_res.is_ok());

        // Verify viewer got error frame
        let frame = tokio::time::timeout(Duration::from_secs(5), viewer_rx.recv())
            .await
            .expect("timeout waiting for viewer_rx")
            .expect("viewer_rx closed");
        let v: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        assert_eq!(v["id"], 99);
        assert!(v.get("error").is_some());

        // Verify launch_rx got Err(OpError)
        let launch_res = tokio::time::timeout(Duration::from_secs(5), launch_rx)
            .await
            .expect("timeout waiting for launch_rx")
            .expect("launch_rx channel closed");
        assert!(launch_res.is_err());

        // Verify self_op_rx got Err(OpError)
        let self_op_res = tokio::time::timeout(Duration::from_secs(5), self_op_rx)
            .await
            .expect("timeout waiting for self_op_rx")
            .expect("self_op_rx channel closed");
        assert!(self_op_res.is_err());
    }

    #[tokio::test]
    async fn test_handle_gone_no_viewers_drains_queued_mcp() {
        let (mut session, _d, _fake) =
            create_test_session("ses_gone_no_viewers", ActorState::Live).await;

        // No viewers attached
        assert!(session.viewers.is_empty());

        // Queue McpLaunch in queued_mcp_launches
        let (launch_tx, launch_rx) = tokio::sync::oneshot::channel();
        session.queued_mcp_launches.push_back(QueuedMcpLaunch {
            viewer_id: 1,
            names: vec!["slack".to_string()],
            confirm: vec![],
            reply: launch_tx,
        });

        // Queue McpSelfOp in queued_msgs
        let (self_op_tx, self_op_rx) = tokio::sync::oneshot::channel();
        session.queued_msgs.push_back(SessionMsg::McpSelfOp {
            op: McpOpKind::List,
            reason: None,
            reply: self_op_tx,
        });

        // Trigger handle_gone
        session.handle_gone().await;

        assert_eq!(session.state, ActorState::Gone);

        // Verify launch_rx received -32000 "Session is gone: upstream_gone"
        let launch_err = tokio::time::timeout(Duration::from_millis(500), launch_rx)
            .await
            .expect("timeout waiting for launch_rx")
            .unwrap()
            .unwrap_err();
        assert_eq!(launch_err.code, -32000);
        assert_eq!(launch_err.message, "Session is gone: upstream_gone");

        // Verify self_op_rx received -32000 "Session is gone: upstream_gone"
        let self_op_err = tokio::time::timeout(Duration::from_millis(500), self_op_rx)
            .await
            .expect("timeout waiting for self_op_rx")
            .unwrap()
            .unwrap_err();
        assert_eq!(self_op_err.code, -32000);
        assert_eq!(self_op_err.message, "Session is gone: upstream_gone");
    }

    #[tokio::test]
    async fn test_mcp_staggered_timeouts() {
        assert_eq!(MCP_AGENT_WORKER_TIMEOUT, Duration::from_secs(55));
        assert_eq!(MCP_VIEWER_WORKER_TIMEOUT, Duration::from_secs(60));
        assert_eq!(
            crate::downstream::MCP_HTTP_DEADLINE,
            Duration::from_secs(60)
        );
    }

    #[tokio::test]
    async fn test_mcp_staggered_timeout_agent_fires_before_viewer() {
        tokio::time::pause();

        let (mut session, _d, _fake) =
            create_test_session("ses_stagger_timeout_test", ActorState::Live).await;
        let tmp_cat = tempfile::tempdir().unwrap();
        let cat_path = tmp_cat.path().join("opencode.json");
        std::fs::write(
            &cat_path,
            json!({
                "mcp": {
                    "local-test": {
                        "type": "local",
                        "command": ["echo"]
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        Arc::get_mut(&mut session.hub).unwrap().mcp = Some(crate::mcp::McpConfig {
            catalog_path: Some(cat_path),
            policy: crate::mcp::ops::Policy::new(vec!["local-test".to_string()]),
            swarm: None,
            project: false,
            mcp_remote_bin: None,
            query_overrides: Default::default(),
        });

        // 1. Agent origin op
        let (reply_tx, mut reply_rx) = tokio::sync::oneshot::channel();
        session
            .on_msg(SessionMsg::McpSelfOp {
                op: McpOpKind::Enable {
                    names: vec!["local-test".to_string()],
                    confirm: vec![],
                },
                reason: None,
                reply: reply_tx,
            })
            .await;

        tokio::task::yield_now().await;
        let internal1 = session.rx.recv().await.unwrap();
        if let SessionMsg::Internal { reply, .. } = internal1 {
            tokio::time::advance(Duration::from_secs(30)).await;
            let _ = reply.send(Ok(json!([])));
        }

        tokio::task::yield_now().await;
        let _internal2 = session.rx.recv().await.unwrap();
        // Advance 26s (total 56s > 55s agent budget)
        tokio::time::advance(Duration::from_secs(26)).await;
        tokio::task::yield_now().await;

        // Session receives McpOpDone from the timed out task
        let done_msg = session.rx.recv().await.unwrap();
        session.on_msg(done_msg).await;

        let err_agent = reply_rx.try_recv().unwrap().unwrap_err();
        assert_eq!(err_agent.code, -32603);
        assert_eq!(
            err_agent.message,
            "timed out; the change may still land; call mcp_list"
        );

        // 2. Viewer origin op
        let (v_tx, mut v_rx) = tokio::sync::mpsc::channel(10);
        session
            .on_msg(SessionMsg::McpOp {
                viewer_id: 1,
                viewer: test_viewer_tx(v_tx),
                id: json!(42),
                op: McpOpKind::Enable {
                    names: vec!["local-test".to_string()],
                    confirm: vec![],
                },
            })
            .await;

        tokio::task::yield_now().await;
        let v_internal1 = session.rx.recv().await.unwrap();
        if let SessionMsg::Internal { reply, .. } = v_internal1 {
            tokio::time::advance(Duration::from_secs(30)).await;
            let _ = reply.send(Ok(json!([])));
        }

        tokio::task::yield_now().await;
        let _v_internal2 = session.rx.recv().await.unwrap();
        // Advance 26s (total 56s < 60s viewer budget, so it must NOT have timed out yet)
        tokio::time::advance(Duration::from_secs(26)).await;
        tokio::task::yield_now().await;

        // No McpOpDone in session.rx yet because 56s < 60s
        assert!(session.rx.try_recv().is_err());
        assert!(session.mcp_op_running);

        // Advance another 5 seconds (total 61s > 60s)
        tokio::time::advance(Duration::from_secs(5)).await;
        tokio::task::yield_now().await;

        // Now viewer McpOpDone arrives
        let v_done = session.rx.recv().await.unwrap();
        session.on_msg(v_done).await;
        assert!(!session.mcp_op_running);
        let frame = v_rx.recv().await.unwrap();
        let v: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        assert_eq!(
            v["error"]["message"],
            "MCP change timed out; run /mcp to see the current state"
        );
    }

    #[tokio::test]
    async fn test_mcp_self_op_dropped_when_reply_closed() {
        let (mut session, _d, _fake) =
            create_test_session("ses_closed_reply_test", ActorState::Live).await;
        Arc::get_mut(&mut session.hub).unwrap().mcp = Some(crate::mcp::McpConfig {
            catalog_path: None,
            policy: crate::mcp::ops::Policy::new(vec!["local-test".to_string()]),
            swarm: None,
            project: false,
            mcp_remote_bin: None,
            query_overrides: Default::default(),
        });

        // 1. Immediate McpSelfOp with closed reply
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        drop(reply_rx); // Caller timed out / disconnected

        session
            .on_msg(SessionMsg::McpSelfOp {
                op: McpOpKind::Enable {
                    names: vec!["local-test".to_string()],
                    confirm: vec![],
                },
                reason: None,
                reply: reply_tx,
            })
            .await;

        assert!(!session.mcp_op_running, "mcp_op_running must stay false");
        assert!(session.rx.try_recv().is_err(), "no task should be spawned");

        // 2. Drained from queued_msgs with closed reply
        let (reply_tx2, reply_rx2) = tokio::sync::oneshot::channel();
        drop(reply_rx2); // Caller timed out while queued

        session.state = ActorState::Rebuilding;
        session.queued_msgs.push_back(SessionMsg::McpSelfOp {
            op: McpOpKind::Enable {
                names: vec!["local-test".to_string()],
                confirm: vec![],
            },
            reason: None,
            reply: reply_tx2,
        });

        session.state = ActorState::Live;
        session.drain_queued_msgs().await;

        assert!(!session.mcp_op_running, "mcp_op_running must stay false");
        assert!(session.rx.try_recv().is_err(), "no task should be spawned");
    }

    #[tokio::test]
    async fn test_synth_user_block_message_id() {
        let (mut session, _d, _fake) =
            create_test_session("ses_synth_id_test", ActorState::Live).await;

        let owner = OwnerRef {
            viewer: Some(1),
            downstream_id: json!(10),
            client_req_id: Some("req_42".to_string()),
        };

        // Case 1: Prompt params carry injected messageId
        let params_with_id = json!({
            "prompt": "hello with id",
            "_meta": {
                "goose": {
                    "messageId": "msg_honk_abcdef1234567890abcdef1234567890"
                }
            }
        });

        session
            .execute_actions(vec![Action::SynthUser {
                params: params_with_id,
                owner: owner.clone(),
                upstream_id: Some("up_1".to_string()),
            }])
            .await;

        let entries = session.log.entries();
        assert_eq!(entries.len(), 1);
        let update_frame = entries[0].frame();
        let update = update_frame.pointer("/params/update").unwrap();
        assert_eq!(
            update.get("sessionUpdate").and_then(Value::as_str),
            Some("user_message_chunk")
        );
        assert_eq!(
            update.get("messageId").and_then(Value::as_str),
            Some("msg_honk_abcdef1234567890abcdef1234567890")
        );

        // Case 2: Prompt params do NOT carry injected messageId -> fallback to synth_{crid}
        let params_without_id = json!({
            "prompt": "hello fallback"
        });

        session
            .execute_actions(vec![Action::SynthUser {
                params: params_without_id,
                owner,
                upstream_id: Some("up_2".to_string()),
            }])
            .await;

        let entries = session.log.entries();
        assert_eq!(entries.len(), 2);
        let update2_frame = entries[1].frame();
        let update2 = update2_frame.pointer("/params/update").unwrap();
        assert_eq!(
            update2.get("messageId").and_then(Value::as_str),
            Some("synth_req_42")
        );
    }

    #[tokio::test]
    async fn test_drop_goose_echo_live() {
        let (mut session, _d, _fake) =
            create_test_session("ses_echo_live_test", ActorState::Live).await;

        // Simulate prompt in flight
        let owner = OwnerRef {
            viewer: Some(1),
            downstream_id: json!(10),
            client_req_id: Some("req_1".to_string()),
        };
        let params = json!({"prompt": "compact"});
        let _ = session.turn.on_prompt(owner, params, &mut session.ids);
        let prompt_id = session
            .turn
            .current_prompt_msg_id()
            .expect("prompt id present")
            .to_string();

        // 1. Goose echoes the prompt back with matching messageId
        let echo_frame = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session.sid,
                "update": {
                    "sessionUpdate": "user_message_chunk",
                    "messageId": prompt_id,
                    "content": { "type": "text", "text": "compact" }
                }
            }
        });

        session
            .on_upstream(honk_upstream::Event::Frame(
                honk_upstream::StreamKey::Session(session.sid.clone()),
                echo_frame,
                Some(101),
            ))
            .await;

        // Verify echo is NOT in log
        assert_eq!(session.log.entries().len(), 0);
        // Verify upstream event id was marked processed
        assert_eq!(session.last_processed_session_id, Some(101));
        assert_eq!(session.log.last_upstream_id(), Some(101));

        // 2. A different user_message_chunk arrives (e.g. steer or different id)
        let other_frame = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session.sid,
                "update": {
                    "sessionUpdate": "user_message_chunk",
                    "messageId": "msg_other_9999",
                    "content": { "type": "text", "text": "other text" }
                }
            }
        });

        session
            .on_upstream(honk_upstream::Event::Frame(
                honk_upstream::StreamKey::Session(session.sid.clone()),
                other_frame,
                Some(102),
            ))
            .await;

        // Verify other frame IS in log
        assert_eq!(session.log.entries().len(), 1);
        assert_eq!(
            session.log.entries()[0]
                .frame()
                .pointer("/params/update/messageId")
                .and_then(Value::as_str),
            Some("msg_other_9999")
        );
        assert_eq!(session.last_processed_session_id, Some(102));
        assert_eq!(session.log.last_upstream_id(), Some(102));
    }

    #[tokio::test]
    async fn test_drop_goose_echo_rebuilding() {
        let (mut session, _d, _fake) =
            create_test_session("ses_echo_rebuild_test", ActorState::Rebuilding).await;

        let owner = OwnerRef {
            viewer: Some(1),
            downstream_id: json!(10),
            client_req_id: Some("req_1".to_string()),
        };
        let params = json!({"prompt": "compact"});
        let _ = session.turn.on_prompt(owner, params, &mut session.ids);
        let prompt_id = session
            .turn
            .current_prompt_msg_id()
            .expect("prompt id present")
            .to_string();

        // 1. Goose echo arrives during rebuilding
        let echo_frame = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session.sid,
                "update": {
                    "sessionUpdate": "user_message_chunk",
                    "messageId": prompt_id,
                    "content": { "type": "text", "text": "compact" }
                }
            }
        });

        session
            .on_upstream(honk_upstream::Event::Frame(
                honk_upstream::StreamKey::Session(session.sid.clone()),
                echo_frame,
                Some(201),
            ))
            .await;

        // Verify echo is NOT in rebuilding_buffered_frames
        assert_eq!(session.rebuilding_buffered_frames.len(), 0);
        // Verify upstream event id was marked processed
        assert_eq!(session.last_processed_session_id, Some(201));
        assert_eq!(session.log.last_upstream_id(), Some(201));

        // 2. A different user_message_chunk arrives during rebuilding
        let other_frame = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session.sid,
                "update": {
                    "sessionUpdate": "user_message_chunk",
                    "messageId": "msg_other_7777",
                    "content": { "type": "text", "text": "other" }
                }
            }
        });

        session
            .on_upstream(honk_upstream::Event::Frame(
                honk_upstream::StreamKey::Session(session.sid.clone()),
                other_frame,
                Some(202),
            ))
            .await;

        // Verify other frame IS in rebuilding_buffered_frames
        assert_eq!(session.rebuilding_buffered_frames.len(), 1);
        assert_eq!(session.last_processed_session_id, Some(202));
    }

    fn enable_trash_capability(session: &Session) {
        *session.hub.control_init_result.write().unwrap() = json!({
            "result": {
                "agentCapabilities": {
                    "_meta": {
                        "goose": {
                            "conversationTrash": 1,
                            "truncateFromMessage": true
                        }
                    }
                }
            }
        });
    }

    async fn recv_rpc_frame(
        rx: &mut tokio::sync::mpsc::Receiver<axum::extract::ws::Message>,
    ) -> Value {
        let msg = rx.recv().await.expect("expected RPC response frame");
        let axum::extract::ws::Message::Text(t) = msg else {
            panic!("expected text frame");
        };
        serde_json::from_str(&t).unwrap()
    }

    #[tokio::test]
    async fn test_undo_missing_capability_refusal() {
        let (mut session, _d, _fake) = create_test_session("ses_undo_cap", ActorState::Live).await;
        // Even if legacy truncateFromMessage is advertised, safe undo stays disabled without conversationTrash >= 1.
        *session.hub.control_init_result.write().unwrap() = json!({
            "result": {
                "agentCapabilities": {
                    "_meta": {
                        "goose": {
                            "truncateFromMessage": true
                        }
                    }
                }
            }
        });
        let (v_tx, mut v_rx) = tokio::sync::mpsc::channel(10);
        let viewer = test_viewer_tx(v_tx);
        session.attach_live(1, viewer.clone(), true);

        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Undo,
                viewer_id: 1,
                viewer,
                is_honk_aware: true,
                id: json!(10),
            })
            .await;

        let resp = recv_rpc_frame(&mut v_rx).await;
        assert_eq!(resp["id"], 10);
        assert_eq!(resp["error"]["code"], -32002);
        assert!(
            resp["error"]["message"]
                .as_str()
                .unwrap()
                .contains("conversationTrash >= 1")
        );
    }

    #[tokio::test]
    async fn test_undo_busy_refusals() {
        let (mut session, _d, _fake) = create_test_session("ses_undo_busy", ActorState::Live).await;
        enable_trash_capability(&session);
        let (v_tx, mut v_rx) = tokio::sync::mpsc::channel(10);
        let viewer = test_viewer_tx(v_tx);
        session.attach_live(1, viewer.clone(), true);

        // 1. Run active
        session.turn.run = Some("run_1".to_string());
        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Undo,
                viewer_id: 1,
                viewer: viewer.clone(),
                is_honk_aware: true,
                id: json!(1),
            })
            .await;
        let r1 = recv_rpc_frame(&mut v_rx).await;
        assert!(
            r1["error"]["message"]
                .as_str()
                .unwrap()
                .contains("a turn is running")
        );
        session.turn.run = None;

        // 2. MCP op running
        session.mcp_op_running = true;
        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Undo,
                viewer_id: 1,
                viewer: viewer.clone(),
                is_honk_aware: true,
                id: json!(2),
            })
            .await;
        let r2 = recv_rpc_frame(&mut v_rx).await;
        assert_eq!(r2["error"]["message"], "an mcp operation is in progress");
        session.mcp_op_running = false;

        // 3. Rebuilding refused immediately
        session.state = ActorState::Rebuilding;
        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Undo,
                viewer_id: 1,
                viewer,
                is_honk_aware: true,
                id: json!(3),
            })
            .await;
        let r3 = recv_rpc_frame(&mut v_rx).await;
        assert!(
            r3["error"]["message"]
                .as_str()
                .unwrap()
                .contains("rebuilding")
        );
    }

    #[tokio::test]
    async fn test_undo_removes_last_turn_regardless_of_sender_and_redo_restores_one_by_one() {
        let sid = "ses_tail_undo";
        let (mut session, _d, fake) = create_test_session(sid, ActorState::Live).await;
        enable_trash_capability(&session);
        fake.set_conversation_trash_version(Some(1));

        // Conversation:
        //   Human P1 -> Assistant A1
        //   Swarm S1 -> Assistant AS1
        //   Human P2 -> Assistant A2
        //   Swarm S2 -> Assistant AS2
        fake.set_export_data(
            sid,
            json!({
                "conversation": [
                    {
                        "id": "msg_honk_p1",
                        "role": "user",
                        "created": 1000,
                        "content": [{"type": "text", "text": "first human prompt"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    },
                    {
                        "id": "ast_1",
                        "role": "assistant",
                        "created": 1001,
                        "content": [{"type": "text", "text": "first reply"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    },
                    {
                        "id": "msg_honk_s1",
                        "role": "user",
                        "created": 1010,
                        "content": [{"type": "text", "text": "<swarm_message v=\"1\" from=\"peer\">update 1</swarm_message>"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    },
                    {
                        "id": "ast_s1",
                        "role": "assistant",
                        "created": 1011,
                        "content": [{"type": "text", "text": "handled swarm 1"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    },
                    {
                        "id": "msg_honk_p2",
                        "role": "user",
                        "created": 1020,
                        "content": [{"type": "text", "text": "second human prompt"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    },
                    {
                        "id": "ast_2",
                        "role": "assistant",
                        "created": 1021,
                        "content": [{"type": "text", "text": "second reply"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    },
                    {
                        "id": "msg_honk_s2",
                        "role": "user",
                        "created": 1030,
                        "content": [{"type": "text", "text": "<swarm_message v=\"1\" from=\"peer\">update 2</swarm_message>"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    },
                    {
                        "id": "ast_s2",
                        "role": "assistant",
                        "created": 1031,
                        "content": [{"type": "text", "text": "handled swarm 2"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    }
                ]
            }),
        );

        let (v_tx, mut v_rx) = tokio::sync::mpsc::channel(10);
        let (replay_tx, mut replay_rx) = tokio::sync::mpsc::channel(10);
        let viewer = ViewerTx::new(
            v_tx,
            replay_tx,
            std::sync::Arc::new(tokio::sync::Notify::new()),
        );
        session.attach_live(1, viewer.clone(), true);

        // 1. First /undo removes S2 + AS2 (the most recent turn); does not refill composer with swarm XML.
        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Undo,
                viewer_id: 1,
                viewer: viewer.clone(),
                is_honk_aware: true,
                id: json!(1),
            })
            .await;

        let resp1 = recv_rpc_frame(&mut v_rx).await;
        assert_eq!(resp1["id"], 1);
        assert_eq!(resp1["result"]["messageId"], "msg_honk_s2");
        assert_eq!(resp1["result"]["text"], "");
        assert_eq!(resp1["result"]["rowCount"], 2);
        assert_eq!(resp1["result"]["laterTurnCount"], 0);
        assert!(replay_rx.try_recv().is_ok(), "reset+replay sent");
        assert_eq!(session.turn.client_prompts, 3);

        // 2. Second /undo removes P2 + A2 and returns the human prompt to the composer.
        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Undo,
                viewer_id: 1,
                viewer: viewer.clone(),
                is_honk_aware: true,
                id: json!(2),
            })
            .await;

        let resp2 = recv_rpc_frame(&mut v_rx).await;
        assert_eq!(resp2["result"]["messageId"], "msg_honk_p2");
        assert_eq!(resp2["result"]["text"], "second human prompt");
        assert_eq!(resp2["result"]["laterTurnCount"], 0);
        assert!(replay_rx.try_recv().is_ok());
        assert_eq!(session.turn.client_prompts, 2);

        // 3. First /redo restores P2 (cleared=false, laterTurnsExist=false)
        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Redo,
                viewer_id: 1,
                viewer: viewer.clone(),
                is_honk_aware: true,
                id: json!(3),
            })
            .await;
        let resp3 = recv_rpc_frame(&mut v_rx).await;
        assert_eq!(resp3["result"]["restored"], 1);
        assert_eq!(resp3["result"]["cleared"], false);
        assert_eq!(resp3["result"]["laterTurnsExist"], false);
        assert!(replay_rx.try_recv().is_ok());
        assert_eq!(session.turn.client_prompts, 3);

        // 4. Second /redo restores S2 (cleared=true, laterTurnsExist=false)
        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Redo,
                viewer_id: 1,
                viewer,
                is_honk_aware: true,
                id: json!(4),
            })
            .await;
        let resp4 = recv_rpc_frame(&mut v_rx).await;
        assert_eq!(resp4["result"]["restored"], 1);
        assert_eq!(resp4["result"]["cleared"], true);
        assert_eq!(resp4["result"]["laterTurnsExist"], false);
        assert!(replay_rx.try_recv().is_ok());
        assert_eq!(session.turn.client_prompts, 4);
    }

    #[tokio::test]
    async fn test_any_new_message_after_undo_ends_redo_but_trash_keeps_batch_recoverable() {
        let sid = "ses_redo_cutoff";
        let (mut session, _d, fake) = create_test_session(sid, ActorState::Live).await;
        enable_trash_capability(&session);
        fake.set_conversation_trash_version(Some(1));

        fake.set_export_data(
            sid,
            json!({
                "conversation": [
                    {
                        "id": "msg_honk_p1",
                        "role": "user",
                        "created": 1000,
                        "content": [{"type": "text", "text": "hello world"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    },
                    {
                        "id": "ast_1",
                        "role": "assistant",
                        "created": 1001,
                        "content": [{"type": "text", "text": "hi"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    }
                ]
            }),
        );

        let (v_tx, mut v_rx) = tokio::sync::mpsc::channel(10);
        let viewer = test_viewer_tx(v_tx);
        session.attach_live(1, viewer.clone(), true);

        // Undo P1
        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Undo,
                viewer_id: 1,
                viewer: viewer.clone(),
                is_honk_aware: true,
                id: json!(1),
            })
            .await;
        let undo_resp = recv_rpc_frame(&mut v_rx).await;
        let batch_id = undo_resp["result"]["batchId"].as_str().unwrap().to_string();

        // Any new message (including a swarm message) arrives via SendPrompt ->
        // MUST NOT call truncate_from_message, and MUST clear redo_batches!
        session
            .on_msg(SessionMsg::Prompt {
                viewer_id: 1,
                viewer: viewer.clone(),
                is_honk_aware: true,
                id: json!(2),
                params: json!({
                    "sessionId": sid,
                    "prompt": [{"type": "text", "text": "<swarm_message v=\"1\" from=\"peer\">hi</swarm_message>"}]
                }),
            })
            .await;
        assert_eq!(fake.truncate_calls().len(), 0);
        {
            let s = session.state_store.lock().await;
            assert!(!s.state().redo_batches.contains_key(sid));
        }

        // Clear inflight so idle checks pass
        session.turn.inflight = None;
        session.turn.run = None;

        // /redo now says "nothing to redo"
        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Redo,
                viewer_id: 1,
                viewer: viewer.clone(),
                is_honk_aware: true,
                id: json!(3),
            })
            .await;
        let redo_resp = recv_rpc_frame(&mut v_rx).await;
        assert_eq!(redo_resp["error"]["message"], "nothing to redo");

        // But /trash/list still shows the batch and /trash/restore still recovers it!
        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::TrashList {
                    include_restored: false,
                },
                viewer_id: 1,
                viewer: viewer.clone(),
                is_honk_aware: true,
                id: json!(4),
            })
            .await;
        let list_resp = recv_rpc_frame(&mut v_rx).await;
        assert_eq!(list_resp["result"]["batches"].as_array().unwrap().len(), 1);
        assert_eq!(list_resp["result"]["batches"][0]["batchId"], batch_id);

        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::TrashRestore {
                    batch_id: batch_id.clone(),
                },
                viewer_id: 1,
                viewer,
                is_honk_aware: true,
                id: json!(5),
            })
            .await;
        let restore_resp = recv_rpc_frame(&mut v_rx).await;
        assert_eq!(restore_resp["result"]["restored"], 2);
    }

    #[tokio::test]
    async fn test_undo_with_steer_needs_no_confirm_and_compaction_still_refuses() {
        let sid = "ses_undo_guards";
        let (mut session, _d, fake) = create_test_session(sid, ActorState::Live).await;
        enable_trash_capability(&session);
        fake.set_conversation_trash_version(Some(1));

        // Turn with a non-human steer inside succeeds directly without confirmation
        fake.set_export_data(
            sid,
            json!({
                "conversation": [
                    {
                        "id": "msg_honk_p1",
                        "role": "user",
                        "created": 1000,
                        "content": [{"type": "text", "text": "my prompt"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    },
                    {
                        "id": "steer_1",
                        "role": "user",
                        "created": 1001,
                        "content": [{"type": "text", "text": "<swarm_message v=\"1\" from=\"peer\">injected steer</swarm_message>"}],
                        "metadata": {"userVisible": true, "agentVisible": true, "steer": true}
                    },
                    {
                        "id": "ast_1",
                        "role": "assistant",
                        "created": 1002,
                        "content": [{"type": "text", "text": "done"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    }
                ]
            }),
        );

        let (v_tx, mut v_rx) = tokio::sync::mpsc::channel(10);
        let viewer = test_viewer_tx(v_tx);
        session.attach_live(1, viewer.clone(), true);

        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Undo,
                viewer_id: 1,
                viewer: viewer.clone(),
                is_honk_aware: true,
                id: json!(1),
            })
            .await;
        let r1 = recv_rpc_frame(&mut v_rx).await;
        assert_eq!(r1["result"]["rowCount"], 3);
        assert_eq!(r1["result"]["steerCount"], 1);

        // Compaction guard from goose still refuses
        fake.set_export_data(
            sid,
            json!({
                "conversation": [
                    {
                        "id": "msg_honk_old",
                        "role": "user",
                        "created": 900,
                        "content": [{"type": "text", "text": "before compaction"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    },
                    {
                        "id": "cmp_1",
                        "role": "user",
                        "created": 950,
                        "content": [{"type": "text", "text": "summary"}],
                        "metadata": {"userVisible": false, "agentVisible": true, "compactionSummary": true}
                    }
                ]
            }),
        );
        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Undo,
                viewer_id: 1,
                viewer,
                is_honk_aware: true,
                id: json!(2),
            })
            .await;
        let r2 = recv_rpc_frame(&mut v_rx).await;
        assert!(
            r2["error"]["message"]
                .as_str()
                .unwrap()
                .contains("compaction")
        );
    }

    #[tokio::test]
    async fn test_undo_retries_transient_active_run_error() {
        let sid = "ses_undo_retry";
        let (mut session, _d, fake) = create_test_session(sid, ActorState::Live).await;
        enable_trash_capability(&session);
        fake.set_conversation_trash_version(Some(1));
        fake.set_export_data(
            sid,
            json!({
                "conversation": [
                    {
                        "id": "msg_honk_p1",
                        "role": "user",
                        "created": 1000,
                        "content": [{"type": "text", "text": "retry me"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    }
                ]
            }),
        );
        // First call gets transient active_run, second succeeds.
        fake.script_trash_turn_error(json!({
            "code": -32600,
            "message": "session has an active run",
            "data": { "kind": "active_run", "message": "session has an active run" }
        }));

        let (v_tx, mut v_rx) = tokio::sync::mpsc::channel(10);
        let viewer = test_viewer_tx(v_tx);
        session.attach_live(1, viewer.clone(), true);

        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Undo,
                viewer_id: 1,
                viewer,
                is_honk_aware: true,
                id: json!(1),
            })
            .await;
        let r = recv_rpc_frame(&mut v_rx).await;
        assert!(r.get("result").is_some(), "expected retry to succeed: {r}");
        assert_eq!(r["result"]["messageId"], "msg_honk_p1");
    }

    #[tokio::test]
    async fn test_undo_kickoff_edge_cases_and_sender_labels_and_direct_goose_redo_guard() {
        let sid = "ses_undo_edges";
        let (mut session, _d, fake) = create_test_session(sid, ActorState::Live).await;
        enable_trash_capability(&session);
        fake.set_conversation_trash_version(Some(1));

        // 1. Kickoff without msg_honk_ prefix, wake kickoff, and legacy final_output nudge (skipped).
        fake.set_export_data(
            sid,
            json!({
                "conversation": [
                    {
                        "id": "goose_custom_1",
                        "role": "user",
                        "created": 1000,
                        "content": [{"type": "text", "text": "You are goose session abc"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    },
                    {
                        "id": "wake_1",
                        "role": "user",
                        "created": 1010,
                        "content": [{"type": "text", "text": "[sw wake run=1 reason=idle] check status"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    },
                    {
                        "id": "nudge_1",
                        "role": "user",
                        "created": 1011,
                        "content": [{"type": "text", "text": "You MUST call the `final_output` tool NOW with the final output for the user."}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    },
                    {
                        "id": "ast_wake",
                        "role": "assistant",
                        "created": 1012,
                        "content": [{"type": "text", "text": "all good"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    }
                ]
            }),
        );

        let (v_tx, mut v_rx) = tokio::sync::mpsc::channel(10);
        let viewer = test_viewer_tx(v_tx);
        session.attach_live(1, viewer.clone(), true);

        // Undo skips final_output nudge and targets wake_1 (returns empty text + sender label)
        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Undo,
                viewer_id: 1,
                viewer: viewer.clone(),
                is_honk_aware: true,
                id: json!(1),
            })
            .await;
        let r1 = recv_rpc_frame(&mut v_rx).await;
        assert_eq!(r1["result"]["messageId"], "wake_1");
        assert_eq!(r1["result"]["text"], "");
        assert_eq!(r1["result"]["sender"], "wake: idle");

        // Undo non-msg_honk_ goose-written kickoff -> returns empty text + sender "goose"
        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Undo,
                viewer_id: 1,
                viewer: viewer.clone(),
                is_honk_aware: true,
                id: json!(2),
            })
            .await;
        let r2 = recv_rpc_frame(&mut v_rx).await;
        assert_eq!(r2["result"]["messageId"], "goose_custom_1");
        assert_eq!(r2["result"]["text"], "");
        assert_eq!(r2["result"]["sender"], "goose");

        // 2. Direct-to-goose message (bypassing honkd) invalidates /redo via redo_tail_id guard
        fake.set_export_data(
            sid,
            json!({
                "conversation": [
                    {
                        "id": "direct_goose_msg",
                        "role": "user",
                        "created": 2000,
                        "content": [{"type": "text", "text": "sent directly to goose"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    }
                ]
            }),
        );
        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Redo,
                viewer_id: 1,
                viewer: viewer.clone(),
                is_honk_aware: true,
                id: json!(3),
            })
            .await;
        let r3 = recv_rpc_frame(&mut v_rx).await;
        assert!(
            r3["error"]["message"]
                .as_str()
                .unwrap()
                .contains("new messages arrived")
        );

        // 3. Steer clears redo_batches + redo_tail_id
        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Undo,
                viewer_id: 1,
                viewer: viewer.clone(),
                is_honk_aware: true,
                id: json!(4),
            })
            .await;
        let _r4 = recv_rpc_frame(&mut v_rx).await;
        assert!(
            session
                .state_store
                .lock()
                .await
                .state()
                .redo_batches
                .contains_key(sid)
        );

        session
            .on_msg(SessionMsg::Steer {
                viewer_id: 1,
                viewer: viewer.clone(),
                id: json!(5),
                params: json!({
                    "sessionId": sid,
                    "prompt": [{"type": "text", "text": "a steer"}]
                }),
            })
            .await;
        {
            let s = session.state_store.lock().await;
            assert!(!s.state().redo_batches.contains_key(sid));
            assert!(!s.state().redo_tail_id.contains_key(sid));
        }
        session.turn.steers.clear();
        session.pending_requests.clear();

        // 4. Id-less last kickoff returns "nothing to undo" rather than targeting an older turn
        fake.set_export_data(
            sid,
            json!({
                "conversation": [
                    {
                        "id": "older_ok",
                        "role": "user",
                        "created": 3000,
                        "content": [{"type": "text", "text": "older"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    },
                    {
                        "role": "user",
                        "created": 3001,
                        "content": [{"type": "text", "text": "missing id"}],
                        "metadata": {"userVisible": true, "agentVisible": true}
                    }
                ]
            }),
        );
        session
            .on_msg(SessionMsg::Revert {
                dir: RevertDir::Undo,
                viewer_id: 1,
                viewer,
                is_honk_aware: true,
                id: json!(6),
            })
            .await;
        let r6 = recv_rpc_frame(&mut v_rx).await;
        assert_eq!(r6["error"]["message"], "nothing to undo");
    }

    #[tokio::test]
    async fn test_legacy_revert_dropped_on_generation_without_truncating() {
        let sid = "ses_legacy_revert";
        let d = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(tokio::sync::Mutex::new(
            crate::state::StateStore::open(d.path(), None, false).unwrap(),
        ));
        {
            let mut s = store.lock().await;
            s.mutate(|st| {
                st.reverts.insert(
                    sid.to_string(),
                    crate::state::Revert {
                        target: "msg_honk_1".into(),
                        stops: vec!["msg_honk_1".into()],
                        prompts_before: 0,
                    },
                );
            })
            .unwrap();
        }
        let log_p = d.path().join("sessions").join(format!("{sid}.jsonl"));
        std::fs::create_dir_all(log_p.parent().unwrap()).unwrap();
        crate::log::write_redo_sidecar(&log_p, &[json!({"dummy": true})]).unwrap();
        let sidecar_p = crate::log::redo_sidecar_path(&log_p);
        assert!(sidecar_p.exists());

        let frame = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "user_message_chunk",
                    "messageId": "msg_honk_1",
                    "content": {"type": "text", "text": "keep me"}
                }
            }
        });
        let (log, _ep) = create_new_generation_from_export(
            sid,
            d.path(),
            &store,
            vec![frame],
            HashSet::new(),
            Vec::new(),
            None,
            None,
            None,
            None,
            crate::log::UpstreamPageMeta::default(),
        )
        .await
        .unwrap();

        // Frame is kept (not cut), legacy revert cleared, sidecar deleted.
        assert_eq!(log.entries().len(), 1);
        assert!(!sidecar_p.exists());
        let s = store.lock().await;
        assert!(!s.state().reverts.contains_key(sid));
    }

    #[test]
    fn test_live_turn_text_steps_and_filtering() {
        // Empty accumulator -> ""
        let acc = LiveTurnText::new("u1".into());
        assert_eq!(acc.finish(), "");

        // Multi-step with trailing newline top-up, _meta.goose.messageId, unkeyed chunks,
        // and non-agent_message_chunk updates ignored.
        let mut acc = LiveTurnText::new("u2".into());
        acc.push_update(&json!({
            "sessionUpdate": "user_message_chunk",
            "messageId": "u-1",
            "content": { "type": "text", "text": "ignored user" }
        }));
        acc.push_update(&json!({
            "sessionUpdate": "agent_thought_chunk",
            "messageId": "t-1",
            "content": { "type": "text", "text": "ignored thought" }
        }));
        acc.push_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "messageId": "m1",
            "content": { "type": "text", "text": "first " }
        }));
        acc.push_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "_meta": { "goose": { "messageId": "m1" } },
            "content": { "type": "text", "text": "step\n" }
        }));
        acc.push_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "messageId": "m-empty",
            "content": { "type": "text", "text": "" }
        }));
        acc.push_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "messageId": "m2",
            "content": { "type": "text", "text": "second step" }
        }));
        acc.push_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "content": { "type": "text", "text": "unkeyed " }
        }));
        acc.push_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "content": { "type": "text", "text": "tail" }
        }));
        assert_eq!(acc.finish(), "first step\n\nsecond step\n\nunkeyed tail");
    }
}
