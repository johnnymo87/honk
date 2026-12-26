use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc};

use crate::chat::core::ChatCore;
use crate::chat::types::{ChatOpts, Effect, IdAlloc, Input, Notice, Ownership, RunState};
use crate::conn::Conn;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpLaunchConfig {
    pub names: Vec<String>,
    pub confirm: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Target {
    Attach(String),
    New {
        cwd: PathBuf,
        extensions: Option<Vec<String>>,
        mcp: Option<McpLaunchConfig>,
    },
}

#[derive(Clone, Debug)]
pub struct DriverOpts {
    pub url: String,
    pub secret: String,
    pub target: Target,
    pub crid_seed: Option<u64>,
    pub idle_timeout: Option<Duration>,
    pub max_turns: Option<u32>,
    /// When set, a session created by `Target::New` is registered with this
    /// pigeon daemon (so it gets a pigeon chat channel). Runs in the background;
    /// its outcome arrives as a `UiEvent::Notice` and never blocks the chat.
    pub pigeon: Option<crate::pigeon::PigeonSettings>,
    /// When set, a session created by `Target::New` is tagged in oc-tags as
    /// `goose:<id>`. Background and best-effort like `pigeon`; the outcome
    /// arrives as a `UiEvent::Notice` starting with `Tag:`.
    pub tag: Option<crate::octags::TagAction>,
    /// When true, do not enable the swarm MCP server by default on a new session.
    pub no_swarm: bool,
    /// When set, the initial model to set after session/new.
    pub model: Option<String>,
    /// When set alongside `model`, best-effort `model-switch pin` after the
    /// initial model is applied so the fleet model switch does not move it.
    pub model_hold: Option<crate::model_hold::ModelHoldSettings>,
    /// When set, the directory to store/load recent models in.
    pub recent_dir: Option<PathBuf>,
}

impl DriverOpts {
    pub fn new(url: impl Into<String>, secret: impl Into<String>, target: Target) -> Self {
        Self {
            url: url.into(),
            secret: secret.into(),
            target,
            crid_seed: None,
            idle_timeout: None,
            max_turns: None,
            pigeon: None,
            tag: None,
            no_swarm: false,
            model: None,
            model_hold: None,
            recent_dir: None,
        }
    }
}

/// Registers a just-created session with pigeon in the background and reports
/// the outcome as a notice. A failure is a warning, never fatal: the chat works
/// the same without a pigeon channel.
fn spawn_pigeon_registration(
    settings: crate::pigeon::PigeonSettings,
    honk_url: &str,
    honk_secret: &str,
    goose_session_id: String,
    cwd: String,
    ui_tx: mpsc::UnboundedSender<UiEvent>,
) -> tokio::task::JoinHandle<()> {
    let endpoint = crate::pigeon::acp_endpoint(honk_url);
    let auth_token = honk_secret.to_string();
    tokio::spawn(async move {
        let notice = match endpoint.and_then(|ep| Ok((ep, settings.load()?))) {
            Err(e) => Notice::warning(format!("pigeon: not registered with pigeon: {e:#}")),
            Ok((endpoint, cfg)) => {
                let reg = crate::pigeon::Registration {
                    goose_session_id,
                    endpoint,
                    auth_token,
                    cwd,
                    title: None,
                    reason: crate::pigeon::Reason::NewChat,
                };
                match crate::pigeon::register(&cfg, &reg).await {
                    Ok(r) if r.announced => Notice::info(r.summary()),
                    Ok(r) => Notice::warning(r.summary()),
                    Err(e) => Notice::warning(format!("pigeon: not registered with pigeon: {e:#}")),
                }
            }
        };
        let _ = ui_tx.send(UiEvent::Notice(notice));
    })
}

/// Tags a just-created session in oc-tags in the background and reports the
/// outcome as a notice. Never fatal, like pigeon registration.
fn spawn_tagging(
    action: crate::octags::TagAction,
    goose_session_id: String,
    unconfirmed: UnconfirmedCell,
    ui_tx: mpsc::UnboundedSender<UiEvent>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        if let Some(notice) = crate::octags::run_tag_action_with_unconfirmed(
            &action,
            &goose_session_id,
            Some(&unconfirmed),
        )
        .await
        {
            let _ = ui_tx.send(UiEvent::Notice(notice));
        }
        *unconfirmed.lock().unwrap() = None;
    })
}

/// Serialized, latest-wins worker for `model-switch pin` calls on a session.
///
/// Rapid model switches (e.g. F2 cycling) coalesce so the final choice always
/// wins and independent subprocesses cannot finish out of order. Dropping the
/// queue on driver exit closes the channel so the worker drains its final pin
/// within `EXIT_GRACE`.
struct ModelHoldQueue {
    tx: mpsc::UnboundedSender<String>,
    unconfirmed: UnconfirmedCell,
}

impl ModelHoldQueue {
    fn start(
        settings: crate::model_hold::ModelHoldSettings,
        goose_session_id: String,
        ui_tx: mpsc::UnboundedSender<UiEvent>,
        background: &BackgroundTasks,
    ) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<String>();
        let unconfirmed: UnconfirmedCell = Arc::new(std::sync::Mutex::new(None));
        let unconfirmed_worker = unconfirmed.clone();
        let task = tokio::spawn(async move {
            while let Some(mut model) = rx.recv().await {
                while let Ok(newer) = rx.try_recv() {
                    model = newer;
                }
                if let Err(why) =
                    crate::model_hold::pin_model(&settings, &goose_session_id, &model).await
                {
                    let _ = ui_tx.send(UiEvent::Notice(Notice::warning(format!(
                        "model: not pinned (model-switch pin: {why}); the fleet model switch may move it"
                    ))));
                }
                if rx.is_empty() {
                    *unconfirmed_worker.lock().unwrap() = None;
                }
            }
            *unconfirmed_worker.lock().unwrap() = None;
        });
        background.lock().unwrap().push((unconfirmed.clone(), task));
        Self { tx, unconfirmed }
    }

    fn enqueue(&self, goose_session_id: &str, model: &str) {
        let Some(choice) = crate::model_hold::fleet_pair_choice(model) else {
            return;
        };
        *self.unconfirmed.lock().unwrap() = Some(format!(
            "model: pinning {goose_session_id} to {choice} was not confirmed before exit; run `model-switch pin goose:{goose_session_id} {choice}` if needed"
        ));
        let _ = self.tx.send(model.to_string());
    }
}

/// How long quitting waits for post-create work still in flight (pigeon
/// registration, oc-tags tagging), so that a quick `:q` after `--new` still
/// reports how it went. One deadline covers all of them; each is time-bounded
/// on its own as well. A task still running at the deadline is not aborted
/// (an oc-tags write finishes on its own); it is reported as unconfirmed.
const EXIT_GRACE: Duration = Duration::from_secs(3);

type UnconfirmedCell = Arc<std::sync::Mutex<Option<String>>>;

/// Background tasks started after `session/new` that quitting waits for, each
/// with the warning to give if it has not finished by the deadline.
type BackgroundTasks = Arc<std::sync::Mutex<Vec<(UnconfirmedCell, tokio::task::JoinHandle<()>)>>>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionState {
    Connecting,
    Live,
    Reconnecting { attempt: u32 },
    Stopped { reason: String },
    Detached,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateSnapshot {
    pub run_state: RunState,
    pub ownership: Ownership,
    pub queued_len: usize,
    pub replaying: bool,
    pub prompt_in_flight: bool,
    pub connection: ConnectionState,
    pub mcp_enabled: Vec<String>,
    pub model: Option<String>,
    pub known_models: Vec<String>,
    pub models_listed: bool,
    /// A local `/compact` is in flight or running.
    pub compacting: bool,
    /// Another client's turn is waiting on a permission answer from us.
    pub awaiting_permission: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoryLoadKind {
    Scroll,
    JumpTop,
    LoadAll,
}

#[derive(Clone, Debug, PartialEq)]
pub enum UiEvent {
    Transcript(Value),
    Notice(Notice),
    Attached {
        result: Value,
    },
    SessionNew {
        result: Value,
    },
    SessionInfo {
        title: Option<String>,
        cwd: Option<String>,
    },
    State(StateSnapshot),
    ModelList {
        provider: Option<String>,
        current: Option<String>,
        models: Vec<crate::chat::types::ModelItem>,
        warning: Option<String>,
    },
    HistoryState(honk_wire::HistoryState),
    HistoryPageLoaded {
        frames: Vec<Value>,
        has_more: bool,
        next_before: Option<String>,
        stale: bool,
        requested_before: String,
        kind: HistoryLoadKind,
    },
    HistoryLoadFailed {
        message: String,
        is_dump: bool,
    },
    DumpFullHistoryReady(Vec<Value>),
    Fatal(String),
    Exit(i32),
}

impl UiEvent {
    pub fn exit_code(&self) -> Option<i32> {
        match self {
            UiEvent::Exit(code) => Some(*code),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UiCommand {
    Line(String),
    Interrupt,
    Eof,
    RetryAttach,
    Shutdown,
    SetModel {
        id: String,
        provider: Option<String>,
        record_recent: bool,
    },
    LoadHistoryPage {
        before: String,
        limit_blocks: usize,
        kind: HistoryLoadKind,
    },
    LoadAllHistory {
        before: String,
    },
    DumpFullHistory {
        before: String,
    },
}

#[derive(Clone, Debug)]
pub struct DriverHandle {
    cmd_tx: mpsc::UnboundedSender<UiCommand>,
    join_handle: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

impl DriverHandle {
    pub fn send(&self, cmd: UiCommand) -> Result<(), mpsc::error::SendError<UiCommand>> {
        self.cmd_tx.send(cmd)
    }

    pub fn cmd_tx(&self) -> mpsc::UnboundedSender<UiCommand> {
        self.cmd_tx.clone()
    }

    pub async fn join(&self) -> Result<(), tokio::task::JoinError> {
        let mut guard = self.join_handle.lock().await;
        if let Some(h) = guard.take() {
            h.await
        } else {
            Ok(())
        }
    }
}

fn id_matches(frame_id: Option<&Value>, expected: u64) -> bool {
    let Some(id) = frame_id else {
        return false;
    };
    if let Some(n) = id.as_u64() {
        n == expected
    } else if let Some(s) = id.as_str() {
        s.parse::<u64>().ok() == Some(expected)
    } else {
        false
    }
}

const HISTORY_BULK_PAGE_BLOCKS: usize = 500;

#[derive(Debug)]
enum HistoryReqKind {
    Single {
        kind: HistoryLoadKind,
        requested_before: String,
    },
    LoadAll {
        prev_before: String,
    },
}

#[derive(Debug)]
struct DumpHistoryReq {
    prev_before: String,
    pages: Vec<Vec<Value>>,
}

#[derive(Default, Debug)]
struct HistoryPagingState {
    pending_id: Option<u64>,
    req: Option<HistoryReqKind>,
    pending_dump_id: Option<u64>,
    dump_req: Option<DumpHistoryReq>,
}

impl HistoryPagingState {
    fn reset(&mut self) -> (bool, bool) {
        let had_page = self.pending_id.take().is_some();
        let had_dump = self.pending_dump_id.take().is_some();
        self.req = None;
        self.dump_req = None;
        (had_page, had_dump)
    }
}

async fn send_history_page_req(
    core: &mut ChatCore,
    conn_opt: &mut Option<Conn>,
    before: &str,
    limit_blocks: usize,
) -> Result<u64, String> {
    let Some(conn) = conn_opt.as_mut() else {
        return Err("disconnected".to_string());
    };
    let id = core.allocate_id();
    let req = honk_wire::HistoryPageReq {
        session_id: core.session_id.clone(),
        before: before.to_string(),
        limit_blocks: Some(limit_blocks),
    };
    let params = serde_json::to_value(req).map_err(|e| format!("encode history page req: {e}"))?;
    conn.send_request(id, honk_wire::method::HISTORY_PAGE, params)
        .await
        .map_err(|e| format!("send history page req: {e}"))?;
    Ok(id)
}

#[derive(Default, Debug)]
struct ListPagingState {
    pending_id: Option<u64>,
    page_count: usize,
    seen_cursors: std::collections::HashSet<String>,
}

impl ListPagingState {
    fn start(&mut self, id: u64) {
        self.pending_id = Some(id);
        self.page_count = 1;
        self.seen_cursors.clear();
    }

    fn reset(&mut self) {
        self.pending_id = None;
        self.page_count = 0;
        self.seen_cursors.clear();
    }
}

fn random_seed() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let mut hasher = DefaultHasher::new();
    SystemTime::now().hash(&mut hasher);
    std::process::id().hash(&mut hasher);
    COUNTER.fetch_add(1, Ordering::Relaxed).hash(&mut hasher);
    hasher.finish()
}

fn is_auth_error(error: &Value) -> bool {
    if let Some(code) = error.get("code").and_then(Value::as_i64)
        && (code == 401 || code == 403)
    {
        return true;
    }
    if let Some(msg) = error.get("message").and_then(Value::as_str) {
        let lower = msg.to_ascii_lowercase();
        if lower.contains("auth") || lower.contains("401") || lower.contains("403") {
            return true;
        }
    }
    if let Some(data) = error.get("data").and_then(Value::as_str) {
        let lower = data.to_ascii_lowercase();
        if lower.contains("auth") || lower.contains("401") || lower.contains("403") {
            return true;
        }
    }
    if let Some(s) = error.as_str() {
        let lower = s.to_ascii_lowercase();
        if lower.contains("auth") || lower.contains("401") || lower.contains("403") {
            return true;
        }
    }
    false
}

fn maybe_emit_state(
    core: &ChatCore,
    connection: &ConnectionState,
    last_state: &mut Option<StateSnapshot>,
    ui_tx: &mpsc::UnboundedSender<UiEvent>,
) {
    let current = StateSnapshot {
        run_state: core.run_state().clone(),
        ownership: core.ownership(),
        queued_len: core.queued_len(),
        replaying: core.is_replaying(),
        prompt_in_flight: core.prompt_in_flight(),
        connection: connection.clone(),
        mcp_enabled: core.mcp_enabled().to_vec(),
        model: core.model().map(str::to_string),
        known_models: core.known_model_ids().to_vec(),
        models_listed: core.models_listed(),
        compacting: core.is_compacting(),
        awaiting_permission: !core.pending_permissions().is_empty(),
    };
    if last_state.as_ref() != Some(&current) {
        *last_state = Some(current.clone());
        let _ = ui_tx.send(UiEvent::State(current));
    }
}

enum EffectAction {
    Continue,
    Reattach,
    Exit,
}

fn record_recent_model(recent_dir: Option<&Path>, id: &str) {
    let res = match recent_dir {
        Some(dir) => crate::chat::recent::record_in(dir, id),
        None => crate::chat::recent::record(id),
    };
    if let Err(e) = res {
        tracing::warn!("failed to record recent model {id}: {e}");
    }
}

#[allow(clippy::too_many_arguments)]
async fn process_effects(
    effects: Vec<Effect>,
    core: &mut ChatCore,
    conn_opt: &mut Option<Conn>,
    ui_tx: &mpsc::UnboundedSender<UiEvent>,
    is_first_attach: &mut bool,
    attach_failed_attempts: &mut u32,
    attach_retry_timer: &mut Option<std::pin::Pin<Box<tokio::time::Sleep>>>,
    connection_state: &mut ConnectionState,
    list_paging: &mut ListPagingState,
    known_cwd: &mut Option<String>,
    recent_dir: Option<&Path>,
    model_hold: Option<&ModelHoldQueue>,
) -> EffectAction {
    for effect in effects {
        match effect {
            Effect::Request { id, method, params } => {
                let Some(conn) = conn_opt.as_mut() else {
                    return EffectAction::Reattach;
                };
                if conn.send_request(id, &method, params).await.is_err() {
                    return EffectAction::Reattach;
                }
            }
            Effect::Notify { method, params } => {
                let Some(conn) = conn_opt.as_mut() else {
                    return EffectAction::Reattach;
                };
                if conn.notify(&method, params).await.is_err() {
                    return EffectAction::Reattach;
                }
            }
            Effect::Respond { id, result } => {
                let Some(conn) = conn_opt.as_mut() else {
                    return EffectAction::Reattach;
                };
                if conn.respond(id, result).await.is_err() {
                    return EffectAction::Reattach;
                }
            }
            Effect::Transcript(val) => {
                let _ = ui_tx.send(UiEvent::Transcript(val));
            }
            Effect::Notice(notice) => {
                let _ = ui_tx.send(UiEvent::Notice(notice));
            }
            Effect::Attached { result } => {
                *is_first_attach = false;
                *attach_failed_attempts = 0;
                *attach_retry_timer = None;
                if let Some(wd) = result
                    .pointer("/_meta/workingDir")
                    .or_else(|| result.get("cwd"))
                    .and_then(Value::as_str)
                {
                    *known_cwd = Some(wd.to_string());
                }
                let _ = ui_tx.send(UiEvent::Attached { result });
                if let Some(conn) = conn_opt.as_mut() {
                    let list_id = core.allocate_id();
                    list_paging.start(list_id);
                    let mut params = serde_json::Map::new();
                    if let Some(cwd) = known_cwd.as_deref() {
                        params.insert("cwd".to_string(), json!(cwd));
                    }
                    let _ = conn
                        .send_request(list_id, "session/list", Value::Object(params))
                        .await;
                }
            }
            Effect::AttachFailed { error } => {
                if *is_first_attach || is_auth_error(&error) {
                    let msg = error
                        .get("message")
                        .and_then(Value::as_str)
                        .or_else(|| error.as_str())
                        .unwrap_or("attach failed");
                    let _ = ui_tx.send(UiEvent::Fatal(format!("session/load failed: {msg}")));
                    let _ = ui_tx.send(UiEvent::Exit(1));
                    return EffectAction::Exit;
                }
                *attach_failed_attempts += 1;
                if *attach_failed_attempts < 5 {
                    let delay = Duration::from_millis(
                        (250 * (1 << (*attach_failed_attempts - 1))).min(5000),
                    );
                    let _ = ui_tx.send(UiEvent::Notice(Notice::warning(format!(
                        "attach failed ({error}); retrying in {delay:?}..."
                    ))));
                    *attach_retry_timer = Some(Box::pin(tokio::time::sleep(delay)));
                } else {
                    *attach_retry_timer = None;
                    *connection_state = ConnectionState::Stopped {
                        reason: format!("attach failed after 5 attempts: {error}"),
                    };
                    let _ = ui_tx.send(UiEvent::Notice(Notice::warning(
                        "attach failed 5 times; press any key to retry",
                    )));
                }
            }
            Effect::Detach => {
                if let Some(conn) = conn_opt.as_mut() {
                    let _ = conn
                        .notify("session/close", json!({"sessionId": core.session_id}))
                        .await;
                    let _ = conn.close().await;
                }
                *conn_opt = None;
                *attach_retry_timer = None;
                *connection_state = ConnectionState::Detached;
            }
            Effect::Reattach => {
                return EffectAction::Reattach;
            }
            Effect::RecordRecentModel(id) => {
                record_recent_model(recent_dir, &id);
            }
            Effect::ModelChanged(id) => {
                if let Some(q) = model_hold {
                    q.enqueue(&core.session_id, &id);
                }
            }
            Effect::ModelList {
                provider,
                current,
                models,
                warning,
            } => {
                let _ = ui_tx.send(UiEvent::ModelList {
                    provider,
                    current,
                    models,
                    warning,
                });
            }
            Effect::Exit(code) => {
                if let Some(conn) = conn_opt.as_mut() {
                    let _ = conn.close().await;
                }
                *conn_opt = None;
                let _ = ui_tx.send(UiEvent::Exit(code));
                return EffectAction::Exit;
            }
        }
    }
    EffectAction::Continue
}

fn reconnect_backoff(attempt: u32) -> Duration {
    if attempt <= 1 {
        Duration::ZERO
    } else {
        Duration::from_millis((250 * (1 << (attempt.saturating_sub(2)).min(5))).min(5000))
    }
}

#[allow(clippy::too_many_arguments)]
fn trigger_disconnect(
    core: &mut ChatCore,
    conn_opt: &mut Option<Conn>,
    frame_rx_opt: &mut Option<mpsc::UnboundedReceiver<Value>>,
    attach_retry_timer: &mut Option<std::pin::Pin<Box<tokio::time::Sleep>>>,
    reconnect_timer: &mut Option<std::pin::Pin<Box<tokio::time::Sleep>>>,
    reconnect_attempt: &mut u32,
    connection_state: &mut ConnectionState,
    last_state: &mut Option<StateSnapshot>,
    ui_tx: &mpsc::UnboundedSender<UiEvent>,
    live_since: &mut Option<Instant>,
    list_paging: &mut ListPagingState,
    history_paging: &mut HistoryPagingState,
) {
    list_paging.reset();
    let (had_page, had_dump) = history_paging.reset();
    if had_page {
        let _ = ui_tx.send(UiEvent::HistoryLoadFailed {
            message: "disconnected".to_string(),
            is_dump: false,
        });
    }
    if had_dump {
        let _ = ui_tx.send(UiEvent::HistoryLoadFailed {
            message: "disconnected".to_string(),
            is_dump: true,
        });
    }
    let effects = core.handle(Input::Disconnected);
    for effect in effects {
        match effect {
            Effect::Transcript(v) => {
                let _ = ui_tx.send(UiEvent::Transcript(v));
            }
            Effect::Notice(n) => {
                let _ = ui_tx.send(UiEvent::Notice(n));
            }
            _ => {}
        }
    }
    *conn_opt = None;
    *frame_rx_opt = None;
    *attach_retry_timer = None;
    let was_stable = live_since
        .take()
        .is_some_and(|t| t.elapsed() >= Duration::from_secs(10));
    if was_stable {
        *reconnect_attempt = 1;
    } else {
        *reconnect_attempt = reconnect_attempt.saturating_add(1);
    }
    *connection_state = ConnectionState::Reconnecting {
        attempt: *reconnect_attempt,
    };
    maybe_emit_state(core, connection_state, last_state, ui_tx);
    let delay = reconnect_backoff(*reconnect_attempt);
    *reconnect_timer = Some(Box::pin(tokio::time::sleep(delay)));
}

async fn run_driver(
    opts: DriverOpts,
    mut cmd_rx: mpsc::UnboundedReceiver<UiCommand>,
    ui_tx: mpsc::UnboundedSender<UiEvent>,
    background: BackgroundTasks,
) {
    let mut connection_state = ConnectionState::Connecting;
    let mut last_state = Some(StateSnapshot {
        run_state: RunState::Unknown,
        ownership: Ownership::Unknown,
        queued_len: 0,
        replaying: true,
        prompt_in_flight: false,
        connection: connection_state.clone(),
        mcp_enabled: Vec::new(),
        model: None,
        known_models: Vec::new(),
        models_listed: false,
        compacting: false,
        awaiting_permission: false,
    });
    let _ = ui_tx.send(UiEvent::State(last_state.clone().unwrap()));

    let (conn, mut frame_rx, _init_res) = match Conn::connect(&opts.url, &opts.secret).await {
        Ok(c) => c,
        Err(e) => {
            let _ = ui_tx.send(UiEvent::Fatal(format!("connection failed: {e}")));
            let _ = ui_tx.send(UiEvent::Exit(1));
            return;
        }
    };

    let crid_seed = opts.crid_seed.unwrap_or_else(random_seed);
    let chat_opts = ChatOpts {
        crid_seed,
        idle_timeout: opts.idle_timeout,
        max_turns: opts.max_turns,
    };

    let (mut core, initial_model_set) = match opts.target.clone() {
        Target::New {
            cwd,
            extensions,
            mcp,
        } => {
            let cwd_for_pigeon = cwd.to_string_lossy().to_string();
            let mut ids = IdAlloc::new();
            let new_req_id = ids.allocate();
            let mut params = json!({
                "cwd": cwd.to_string_lossy(),
                "mcpServers": [],
            });
            if let Some(exts) = extensions {
                let ext_arr: Vec<Value> = exts
                    .into_iter()
                    .map(|name| {
                        json!({
                            "type": "platform",
                            "name": name,
                        })
                    })
                    .collect();
                params["_meta"] = json!({
                    "enabledExtensions": ext_arr,
                });
            }
            if let Some(ref mcp_cfg) = mcp {
                if params.get("_meta").is_none() {
                    params["_meta"] = json!({});
                }
                if params["_meta"].get("honk").is_none() {
                    params["_meta"]["honk"] = json!({});
                }
                params["_meta"]["honk"]["mcp"] = json!({
                    "names": mcp_cfg.names,
                    "confirm": mcp_cfg.confirm,
                });
            }
            if opts.no_swarm {
                if params.get("_meta").is_none() {
                    params["_meta"] = json!({});
                }
                if params["_meta"].get("honk").is_none() {
                    params["_meta"]["honk"] = json!({});
                }
                params["_meta"]["honk"]["swarm"] = json!(false);
            }

            if let Err(e) = conn.send_request(new_req_id, "session/new", params).await {
                let _ = ui_tx.send(UiEvent::Fatal(format!(
                    "session/new failed: {e}; a session may have been created (see `honk list`)"
                )));
                let _ = ui_tx.send(UiEvent::Exit(1));
                return;
            }

            let timeout_duration = session_new_timeout_secs(mcp.as_ref());
            let new_res = tokio::time::timeout(timeout_duration, async {
                while let Some(frame) = frame_rx.recv().await {
                    if frame.get("id") == Some(&json!(new_req_id))
                        && crate::conn::is_response(&frame)
                    {
                        return Ok(frame);
                    }
                }
                Err(anyhow::anyhow!(
                    "stream closed while awaiting session/new response"
                ))
            })
            .await;

            let frame = match new_res {
                Ok(Ok(f)) => f,
                Ok(Err(e)) => {
                    let _ = ui_tx.send(UiEvent::Fatal(format!(
                        "session/new failed: {e}; a session may have been created (see `honk list`)"
                    )));
                    let _ = ui_tx.send(UiEvent::Exit(1));
                    return;
                }
                Err(_) => {
                    let _ = ui_tx.send(UiEvent::Fatal(
                        "session/new failed: timed out; a session may have been created (see `honk list`)".to_string(),
                    ));
                    let _ = ui_tx.send(UiEvent::Exit(1));
                    return;
                }
            };

            if let Some(err) = frame.get("error") {
                let _ = ui_tx.send(UiEvent::Fatal(format!(
                    "session/new failed: {err}; a session may have been created (see `honk list`)"
                )));
                let _ = ui_tx.send(UiEvent::Exit(1));
                return;
            }

            let result = frame.get("result").unwrap_or(&Value::Null);
            let Some(session_id) = result.get("sessionId").and_then(Value::as_str) else {
                let _ = ui_tx.send(UiEvent::Fatal(
                    "session/new failed: missing sessionId in response; a session may have been created (see `honk list`)".to_string(),
                ));
                let _ = ui_tx.send(UiEvent::Exit(1));
                return;
            };

            let _ = ui_tx.send(UiEvent::SessionNew {
                result: result.clone(),
            });

            let mut reported_swarm_error = false;
            if let Some(err_val) = result.pointer("/_meta/honk/swarm/error") {
                let msg = err_val
                    .get("message")
                    .and_then(Value::as_str)
                    .or_else(|| err_val.as_str())
                    .unwrap_or("failed to enable");
                let _ = ui_tx.send(UiEvent::Notice(Notice::info(format!("swarm: {msg}"))));
                reported_swarm_error = true;
            }

            if let Some(settings) = opts.pigeon.clone() {
                let task = spawn_pigeon_registration(
                    settings,
                    &opts.url,
                    &opts.secret,
                    session_id.to_string(),
                    cwd_for_pigeon.clone(),
                    ui_tx.clone(),
                );
                let unconfirmed = format!(
                    "pigeon: registering {session_id} with pigeon was not confirmed before exit; `honk pigeon {session_id}` registers it (it refuses if pigeon already has it)"
                );
                background
                    .lock()
                    .unwrap()
                    .push((Arc::new(std::sync::Mutex::new(Some(unconfirmed))), task));
            }
            if let Some(action) = opts.tag.clone() {
                let unconfirmed_text = crate::octags::unconfirmed_action_text(&action, session_id);
                let unconfirmed = Arc::new(std::sync::Mutex::new(Some(unconfirmed_text)));
                let task = spawn_tagging(
                    action,
                    session_id.to_string(),
                    unconfirmed.clone(),
                    ui_tx.clone(),
                );
                background.lock().unwrap().push((unconfirmed, task));
            }

            let swarm_handled_by_honkd = result.pointer("/_meta/honk/swarm").is_some();
            if !opts.no_swarm && !swarm_handled_by_honkd {
                let mcp_req_id = ids.allocate();
                let mcp_params = json!({
                    "sessionId": session_id,
                    "names": ["swarm"],
                });
                if let Err(e) = conn
                    .send_request(mcp_req_id, "_honk/mcp/enable", mcp_params)
                    .await
                {
                    if !reported_swarm_error {
                        let _ = ui_tx.send(UiEvent::Notice(Notice::info(format!(
                            "swarm: failed to send enable: {e}"
                        ))));
                    }
                } else {
                    let mcp_timeout = Duration::from_secs(5);
                    let mcp_res = tokio::time::timeout(mcp_timeout, async {
                        while let Some(frame) = frame_rx.recv().await {
                            if frame.get("id") == Some(&json!(mcp_req_id))
                                && crate::conn::is_response(&frame)
                            {
                                return Ok(frame);
                            }
                        }
                        Err(anyhow::anyhow!(
                            "stream closed while awaiting _honk/mcp/enable response"
                        ))
                    })
                    .await;

                    match mcp_res {
                        Ok(Ok(frame)) => {
                            if !reported_swarm_error {
                                if let Some(err) = frame.get("error") {
                                    let msg = err
                                        .get("message")
                                        .and_then(Value::as_str)
                                        .unwrap_or("enable failed");
                                    let _ = ui_tx.send(UiEvent::Notice(Notice::info(format!(
                                        "swarm: {msg}"
                                    ))));
                                } else if let Some(res) = frame.get("result")
                                    && let Some(results) =
                                        res.get("results").and_then(Value::as_array)
                                {
                                    for r in results {
                                        if r.get("name").and_then(Value::as_str) == Some("swarm")
                                            && r.get("ok") == Some(&json!(false))
                                        {
                                            let err_msg = r
                                                .get("error")
                                                .and_then(Value::as_str)
                                                .unwrap_or("failed to enable");
                                            let _ = ui_tx.send(UiEvent::Notice(Notice::info(
                                                format!("swarm: {err_msg}"),
                                            )));
                                        }
                                    }
                                }
                            }
                        }
                        Ok(Err(e)) => {
                            if !reported_swarm_error {
                                let _ = ui_tx
                                    .send(UiEvent::Notice(Notice::info(format!("swarm: {e}"))));
                            }
                        }
                        Err(_) => {
                            if !reported_swarm_error {
                                let _ = ui_tx.send(UiEvent::Notice(Notice::info(
                                    "swarm: enabling is still in progress; /mcp shows the result"
                                        .to_string(),
                                )));
                            }
                        }
                    }
                }
            }

            let mut model_config_options = None;
            let mut initial_model_set: Option<String> = None;
            if let Some(ref initial_model_arg) = opts.model {
                // Fetch model list to resolve provider if cross-provider
                let list_req_id = ids.allocate();
                let mut target_provider = None;
                let mut target_model = initial_model_arg.clone();

                let list_params = json!({
                    "sessionId": session_id,
                    "allProviders": true,
                });
                if let Ok(()) = conn
                    .send_request(list_req_id, "_honk/model/list", list_params)
                    .await
                {
                    let list_timeout = Duration::from_secs(5);
                    let list_res = tokio::time::timeout(list_timeout, async {
                        while let Some(frame) = frame_rx.recv().await {
                            if frame.get("id") == Some(&json!(list_req_id))
                                && crate::conn::is_response(&frame)
                            {
                                return Ok(frame);
                            }
                        }
                        Err(anyhow::anyhow!(
                            "stream closed while awaiting _honk/model/list"
                        ))
                    })
                    .await;

                    if let Ok(Ok(frame)) = list_res
                        && let Some(res) = frame.get("result")
                    {
                        let session_provider = res.get("provider").and_then(Value::as_str);
                        let models = res.get("models").and_then(Value::as_array);

                        if let Some(models) = models {
                            let matched_entry = models
                                .iter()
                                .find(|m| {
                                    m.get("id").and_then(Value::as_str)
                                        == Some(initial_model_arg.as_str())
                                        && m.get("provider").and_then(Value::as_str)
                                            == session_provider
                                })
                                .or_else(|| {
                                    models.iter().find(|m| {
                                        m.get("id").and_then(Value::as_str)
                                            == Some(initial_model_arg.as_str())
                                    })
                                });

                            if let Some(m) = matched_entry {
                                let m_prov = m.get("provider").and_then(Value::as_str);
                                if session_provider.is_some()
                                    && m_prov.is_some()
                                    && m_prov != session_provider
                                {
                                    target_provider = m_prov.map(str::to_string);
                                }
                            } else if let Some((prov, m_id)) = initial_model_arg.split_once('/')
                                && models.iter().any(|m| {
                                    m.get("provider").and_then(Value::as_str) == Some(prov)
                                })
                            {
                                target_model = m_id.to_string();
                                if session_provider.is_some() && session_provider != Some(prov) {
                                    target_provider = Some(prov.to_string());
                                }
                            }
                        }
                    }
                }

                let mut provider_ok = true;
                if let Some(ref prov) = target_provider {
                    let prov_req_id = ids.allocate();
                    let prov_params = json!({
                        "sessionId": session_id,
                        "configId": "provider",
                        "value": prov,
                    });
                    if let Err(e) = conn
                        .send_request(prov_req_id, "session/set_config_option", prov_params)
                        .await
                    {
                        let _ = ui_tx.send(UiEvent::Notice(Notice::error(format!(
                            "provider switch to {prov} failed: {e}"
                        ))));
                        provider_ok = false;
                    } else {
                        let prov_timeout = Duration::from_secs(5);
                        let prov_res = tokio::time::timeout(prov_timeout, async {
                            while let Some(frame) = frame_rx.recv().await {
                                if frame.get("id") == Some(&json!(prov_req_id))
                                    && crate::conn::is_response(&frame)
                                {
                                    return Ok(frame);
                                }
                            }
                            Err(anyhow::anyhow!(
                                "stream closed while awaiting session/set_config_option response"
                            ))
                        })
                        .await;

                        match prov_res {
                            Ok(Ok(frame)) => {
                                if let Some(err) = frame.get("error") {
                                    let msg = err
                                        .get("message")
                                        .and_then(Value::as_str)
                                        .unwrap_or("provider error");
                                    let _ = ui_tx.send(UiEvent::Notice(Notice::error(format!(
                                        "provider switch to {prov} failed: {msg}"
                                    ))));
                                    provider_ok = false;
                                } else {
                                    let res = frame.get("result").cloned().unwrap_or(Value::Null);
                                    model_config_options = Some(res);
                                }
                            }
                            Ok(Err(e)) => {
                                let _ = ui_tx.send(UiEvent::Notice(Notice::error(format!(
                                    "provider switch to {prov} failed: {e}"
                                ))));
                                provider_ok = false;
                            }
                            Err(_) => {
                                let _ = ui_tx.send(UiEvent::Notice(Notice::error(format!(
                                    "provider switch to {prov} failed: timed out setting provider"
                                ))));
                                provider_ok = false;
                            }
                        }
                    }
                }

                if provider_ok {
                    let model_req_id = ids.allocate();
                    let model_params = json!({
                        "sessionId": session_id,
                        "configId": "model",
                        "value": target_model,
                    });
                    if let Err(e) = conn
                        .send_request(model_req_id, "session/set_config_option", model_params)
                        .await
                    {
                        let _ = ui_tx.send(UiEvent::Notice(Notice::error(format!("model: {e}"))));
                    } else {
                        let model_timeout = Duration::from_secs(5);
                        let model_res = tokio::time::timeout(model_timeout, async {
                            while let Some(frame) = frame_rx.recv().await {
                                if frame.get("id") == Some(&json!(model_req_id))
                                    && crate::conn::is_response(&frame)
                                {
                                    return Ok(frame);
                                }
                            }
                            Err(anyhow::anyhow!(
                                "stream closed while awaiting session/set_config_option response"
                            ))
                        })
                        .await;

                        match model_res {
                            Ok(Ok(frame)) => {
                                if let Some(err) = frame.get("error") {
                                    let msg = err
                                        .get("message")
                                        .and_then(Value::as_str)
                                        .unwrap_or("model error");
                                    let err_text = if let Some(ref prov) = target_provider {
                                        let cur_prov = model_config_options
                                            .as_ref()
                                            .and_then(|val| {
                                                honk_wire::config_select_value(val, "provider")
                                            })
                                            .unwrap_or_else(|| prov.clone());
                                        let cur_model = model_config_options
                                            .as_ref()
                                            .and_then(|val| {
                                                honk_wire::config_select_value(val, "model")
                                            })
                                            .unwrap_or_else(|| "unknown".to_string());
                                        format!(
                                            "model switch to {target_model} failed after provider switch to {cur_prov}; session is now on {cur_prov}/{cur_model}"
                                        )
                                    } else {
                                        msg.to_string()
                                    };
                                    let _ = ui_tx.send(UiEvent::Notice(Notice::error(err_text)));
                                } else {
                                    let res = frame.get("result").cloned().unwrap_or(Value::Null);
                                    model_config_options = Some(res);
                                    record_recent_model(opts.recent_dir.as_deref(), &target_model);
                                    initial_model_set = Some(target_model.clone());
                                }
                            }
                            Ok(Err(e)) => {
                                let _ = ui_tx
                                    .send(UiEvent::Notice(Notice::error(format!("model: {e}"))));
                            }
                            Err(_) => {
                                let _ = ui_tx.send(UiEvent::Notice(Notice::error(
                                    "model: timed out setting initial model",
                                )));
                            }
                        }
                    }
                }
            }

            let mut core =
                ChatCore::with_ids(session_id.to_string(), chat_opts, Instant::now(), ids);
            core.set_config_options(result);
            if let Some(ref m_res) = model_config_options {
                core.set_config_options(m_res);
            }
            (core, initial_model_set)
        }
        Target::Attach(session_id) => (ChatCore::new(session_id, chat_opts, Instant::now()), None),
    };

    let model_hold_queue = opts.model_hold.clone().map(|settings| {
        ModelHoldQueue::start(
            settings,
            core.session_id.clone(),
            ui_tx.clone(),
            &background,
        )
    });
    if let (Some(q), Some(m)) = (&model_hold_queue, initial_model_set.as_deref()) {
        q.enqueue(&core.session_id, m);
    }

    let (load_id, method, params) = core.attach_request();
    if let Err(e) = conn.send_request(load_id, &method, params).await {
        let _ = ui_tx.send(UiEvent::Fatal(format!("failed to send session/load: {e}")));
        let _ = ui_tx.send(UiEvent::Exit(1));
        return;
    }

    connection_state = ConnectionState::Live;
    let mut is_first_attach = true;
    let mut attach_failed_attempts = 0u32;
    maybe_emit_state(&core, &connection_state, &mut last_state, &ui_tx);

    let mut tick_interval = tokio::time::interval(Duration::from_secs(1));
    tick_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut conn_opt = Some(conn);
    let mut frame_rx_opt = Some(frame_rx);
    let mut attach_retry_timer: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = None;
    let mut reconnect_timer: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = None;
    let mut reconnect_attempt = 1u32;
    let mut list_paging = ListPagingState::default();
    let mut history_paging = HistoryPagingState::default();
    let mut known_cwd = match &opts.target {
        Target::New { cwd, .. } => Some(cwd.to_string_lossy().to_string()),
        Target::Attach(_) => None,
    };
    let mut live_since: Option<Instant> = None;

    loop {
        tokio::select! {
            cmd_opt = cmd_rx.recv() => {
                let Some(cmd) = cmd_opt else {
                    if let Some(c) = conn_opt.as_mut() {
                        let _ = c.notify("session/close", json!({"sessionId": core.session_id})).await;
                        let _ = c.close().await;
                    }
                    let _ = ui_tx.send(UiEvent::Exit(0));
                    return;
                };

                match cmd {
                    UiCommand::Line(l) => {
                        let effects = core.handle(Input::Line(l));
                        let action = process_effects(
                            effects,
                            &mut core,
                            &mut conn_opt,
                            &ui_tx,
                            &mut is_first_attach,
                            &mut attach_failed_attempts,
                            &mut attach_retry_timer,
                            &mut connection_state,
                            &mut list_paging,
                            &mut known_cwd,
                            opts.recent_dir.as_deref(),
                            model_hold_queue.as_ref(),
                        ).await;
                        if matches!(action, EffectAction::Exit) {
                            return;
                        }
                        if matches!(action, EffectAction::Reattach) {
                            trigger_disconnect(
                                &mut core,
                                &mut conn_opt,
                                &mut frame_rx_opt,
                                &mut attach_retry_timer,
                                &mut reconnect_timer,
                                &mut reconnect_attempt,
                                &mut connection_state,
                                &mut last_state,
                                &ui_tx,
                                &mut live_since,
                                &mut list_paging,
                                &mut history_paging,
                            );
                        }
                        maybe_emit_state(&core, &connection_state, &mut last_state, &ui_tx);
                    }
                    UiCommand::Interrupt => {
                        let effects = core.handle(Input::Interrupt);
                        let action = process_effects(
                            effects,
                            &mut core,
                            &mut conn_opt,
                            &ui_tx,
                            &mut is_first_attach,
                            &mut attach_failed_attempts,
                            &mut attach_retry_timer,
                            &mut connection_state,
                            &mut list_paging,
                            &mut known_cwd,
                            opts.recent_dir.as_deref(),
                            model_hold_queue.as_ref(),
                        ).await;
                        if matches!(action, EffectAction::Exit) {
                            return;
                        }
                        if matches!(action, EffectAction::Reattach) {
                            trigger_disconnect(
                                &mut core,
                                &mut conn_opt,
                                &mut frame_rx_opt,
                                &mut attach_retry_timer,
                                &mut reconnect_timer,
                                &mut reconnect_attempt,
                                &mut connection_state,
                                &mut last_state,
                                &ui_tx,
                                &mut live_since,
                                &mut list_paging,
                                &mut history_paging,
                            );
                        }
                        maybe_emit_state(&core, &connection_state, &mut last_state, &ui_tx);
                    }
                    UiCommand::Eof => {
                        let effects = core.handle(Input::Eof);
                        let action = process_effects(
                            effects,
                            &mut core,
                            &mut conn_opt,
                            &ui_tx,
                            &mut is_first_attach,
                            &mut attach_failed_attempts,
                            &mut attach_retry_timer,
                            &mut connection_state,
                            &mut list_paging,
                            &mut known_cwd,
                            opts.recent_dir.as_deref(),
                            model_hold_queue.as_ref(),
                        ).await;
                        if matches!(action, EffectAction::Exit) {
                            return;
                        }
                        return;
                    }
                    UiCommand::SetModel {
                        id,
                        provider,
                        record_recent,
                    } => {
                        let effects =
                            core.handle_model_set_command(&id, provider.as_deref(), record_recent);
                        let action = process_effects(
                            effects,
                            &mut core,
                            &mut conn_opt,
                            &ui_tx,
                            &mut is_first_attach,
                            &mut attach_failed_attempts,
                            &mut attach_retry_timer,
                            &mut connection_state,
                            &mut list_paging,
                            &mut known_cwd,
                            opts.recent_dir.as_deref(),
                            model_hold_queue.as_ref(),
                        ).await;
                        if matches!(action, EffectAction::Exit) {
                            return;
                        }
                        if matches!(action, EffectAction::Reattach) {
                            trigger_disconnect(
                                &mut core,
                                &mut conn_opt,
                                &mut frame_rx_opt,
                                &mut attach_retry_timer,
                                &mut reconnect_timer,
                                &mut reconnect_attempt,
                                &mut connection_state,
                                &mut last_state,
                                &ui_tx,
                                &mut live_since,
                                &mut list_paging,
                                &mut history_paging,
                            );
                        }
                        maybe_emit_state(&core, &connection_state, &mut last_state, &ui_tx);
                    }
                    UiCommand::LoadHistoryPage {
                        before,
                        limit_blocks,
                        kind,
                    } => {
                        if history_paging.pending_id.is_some() {
                            continue;
                        }
                        match send_history_page_req(&mut core, &mut conn_opt, &before, limit_blocks)
                            .await
                        {
                            Ok(id) => {
                                history_paging.pending_id = Some(id);
                                history_paging.req = Some(HistoryReqKind::Single {
                                    kind,
                                    requested_before: before,
                                });
                            }
                            Err(msg) => {
                                let _ = ui_tx.send(UiEvent::HistoryLoadFailed {
                                    message: msg,
                                    is_dump: false,
                                });
                            }
                        }
                    }
                    UiCommand::LoadAllHistory { before } => {
                        if history_paging.pending_id.is_some() {
                            continue;
                        }
                        match send_history_page_req(
                            &mut core,
                            &mut conn_opt,
                            &before,
                            HISTORY_BULK_PAGE_BLOCKS,
                        )
                        .await
                        {
                            Ok(id) => {
                                history_paging.pending_id = Some(id);
                                history_paging.req = Some(HistoryReqKind::LoadAll {
                                    prev_before: before,
                                });
                            }
                            Err(msg) => {
                                let _ = ui_tx.send(UiEvent::HistoryLoadFailed {
                                    message: msg,
                                    is_dump: false,
                                });
                            }
                        }
                    }
                    UiCommand::DumpFullHistory { before } => {
                        if history_paging.pending_dump_id.is_some() {
                            continue;
                        }
                        match send_history_page_req(
                            &mut core,
                            &mut conn_opt,
                            &before,
                            HISTORY_BULK_PAGE_BLOCKS,
                        )
                        .await
                        {
                            Ok(id) => {
                                history_paging.pending_dump_id = Some(id);
                                history_paging.dump_req = Some(DumpHistoryReq {
                                    prev_before: before,
                                    pages: Vec::new(),
                                });
                            }
                            Err(msg) => {
                                let _ = ui_tx.send(UiEvent::HistoryLoadFailed {
                                    message: msg,
                                    is_dump: true,
                                });
                            }
                        }
                    }
                    UiCommand::Shutdown => {
                        if let Some(c) = conn_opt.as_mut() {
                            let _ = c.notify("session/close", json!({"sessionId": core.session_id})).await;
                            let _ = c.close().await;
                        }
                        let _ = ui_tx.send(UiEvent::Exit(0));
                        return;
                    }
                    UiCommand::RetryAttach => {
                        if matches!(connection_state, ConnectionState::Stopped { .. } | ConnectionState::Detached) {
                            attach_failed_attempts = 0;
                            attach_retry_timer = None;
                            if let Some(c) = conn_opt.as_mut() {
                                let (load_id, method, params) = core.attach_request();
                                if c.send_request(load_id, &method, params).await.is_err() {
                                    trigger_disconnect(
                                        &mut core,
                                        &mut conn_opt,
                                        &mut frame_rx_opt,
                                        &mut attach_retry_timer,
                                        &mut reconnect_timer,
                                        &mut reconnect_attempt,
                                        &mut connection_state,
                                        &mut last_state,
                                        &ui_tx,
                                        &mut live_since,
                                        &mut list_paging,
                                        &mut history_paging,
                                    );
                                } else {
                                    connection_state = ConnectionState::Live;
                                    maybe_emit_state(&core, &connection_state, &mut last_state, &ui_tx);
                                }
                            } else {
                                trigger_disconnect(
                                    &mut core,
                                    &mut conn_opt,
                                    &mut frame_rx_opt,
                                    &mut attach_retry_timer,
                                    &mut reconnect_timer,
                                    &mut reconnect_attempt,
                                    &mut connection_state,
                                    &mut last_state,
                                    &ui_tx,
                                    &mut live_since,
                                    &mut list_paging,
                                    &mut history_paging,
                                );
                            }
                        }
                    }
                }
            }
            frame_opt = async {
                match frame_rx_opt.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                match frame_opt {
                    Some(frame) => {
                        if let Some(hp_id) = history_paging.pending_id
                            && id_matches(frame.get("id"), hp_id)
                            && frame.get("method").is_none()
                        {
                            history_paging.pending_id = None;
                            let req = history_paging.req.take();
                            if let Some(err) = frame.get("error") {
                                let msg = err
                                    .get("message")
                                    .and_then(Value::as_str)
                                    .unwrap_or("history page request failed");
                                let _ = ui_tx.send(UiEvent::HistoryLoadFailed {
                                    message: msg.to_string(),
                                    is_dump: false,
                                });
                                continue;
                            }
                            let Some(res) = frame.get("result") else {
                                let _ = ui_tx.send(UiEvent::HistoryLoadFailed {
                                    message: "missing result in history page reply".to_string(),
                                    is_dump: false,
                                });
                                continue;
                            };
                            let reply: honk_wire::HistoryPageReply =
                                match serde_json::from_value(res.clone()) {
                                    Ok(r) => r,
                                    Err(e) => {
                                        let _ = ui_tx.send(UiEvent::HistoryLoadFailed {
                                            message: format!("invalid history page reply: {e}"),
                                            is_dump: false,
                                        });
                                        continue;
                                    }
                                };
                            match req {
                                Some(HistoryReqKind::Single {
                                    kind,
                                    requested_before,
                                }) => {
                                    let _ = ui_tx.send(UiEvent::HistoryPageLoaded {
                                        frames: reply.frames,
                                        has_more: reply.has_more,
                                        next_before: reply.next_before,
                                        stale: reply.stale,
                                        requested_before,
                                        kind,
                                    });
                                }
                                Some(HistoryReqKind::LoadAll { prev_before }) => {
                                    let next_cursor = if reply.has_more && !reply.stale {
                                        reply
                                            .next_before
                                            .clone()
                                            .filter(|nb| nb != &prev_before)
                                    } else {
                                        None
                                    };
                                    let has_more = next_cursor.is_some();
                                    let _ = ui_tx.send(UiEvent::HistoryPageLoaded {
                                        frames: reply.frames,
                                        has_more,
                                        next_before: next_cursor.clone(),
                                        stale: reply.stale,
                                        requested_before: prev_before,
                                        kind: HistoryLoadKind::LoadAll,
                                    });
                                    if let Some(nb) = next_cursor {
                                        match send_history_page_req(
                                            &mut core,
                                            &mut conn_opt,
                                            &nb,
                                            HISTORY_BULK_PAGE_BLOCKS,
                                        )
                                        .await
                                        {
                                            Ok(id) => {
                                                history_paging.pending_id = Some(id);
                                                history_paging.req = Some(
                                                    HistoryReqKind::LoadAll { prev_before: nb },
                                                );
                                            }
                                            Err(msg) => {
                                                let _ = ui_tx.send(UiEvent::HistoryLoadFailed {
                                                    message: msg,
                                                    is_dump: false,
                                                });
                                            }
                                        }
                                    }
                                }
                                None => {}
                            }
                            continue;
                        }

                        if let Some(dump_id) = history_paging.pending_dump_id
                            && id_matches(frame.get("id"), dump_id)
                            && frame.get("method").is_none()
                        {
                            history_paging.pending_dump_id = None;
                            let Some(mut req) = history_paging.dump_req.take() else {
                                continue;
                            };
                            if let Some(err) = frame.get("error") {
                                let msg = err
                                    .get("message")
                                    .and_then(Value::as_str)
                                    .unwrap_or("history page request failed");
                                let _ = ui_tx.send(UiEvent::HistoryLoadFailed {
                                    message: msg.to_string(),
                                    is_dump: true,
                                });
                                continue;
                            }
                            let Some(res) = frame.get("result") else {
                                let _ = ui_tx.send(UiEvent::HistoryLoadFailed {
                                    message: "missing result in history page reply".to_string(),
                                    is_dump: true,
                                });
                                continue;
                            };
                            let reply: honk_wire::HistoryPageReply =
                                match serde_json::from_value(res.clone()) {
                                    Ok(r) => r,
                                    Err(e) => {
                                        let _ = ui_tx.send(UiEvent::HistoryLoadFailed {
                                            message: format!("invalid history page reply: {e}"),
                                            is_dump: true,
                                        });
                                        continue;
                                    }
                                };
                            if reply.stale {
                                let _ = ui_tx.send(UiEvent::HistoryLoadFailed {
                                    message: "session changed while loading full history; retry :dump"
                                        .to_string(),
                                    is_dump: true,
                                });
                                continue;
                            }
                            req.pages.push(reply.frames);
                            if reply.has_more {
                                let Some(nb) =
                                    reply.next_before.filter(|nb| nb != &req.prev_before)
                                else {
                                    let _ = ui_tx.send(UiEvent::HistoryLoadFailed {
                                        message: "history cursor stalled while loading full history; retry :dump"
                                            .to_string(),
                                        is_dump: true,
                                    });
                                    continue;
                                };
                                match send_history_page_req(
                                    &mut core,
                                    &mut conn_opt,
                                    &nb,
                                    HISTORY_BULK_PAGE_BLOCKS,
                                )
                                .await
                                {
                                    Ok(id) => {
                                        history_paging.pending_dump_id = Some(id);
                                        req.prev_before = nb;
                                        history_paging.dump_req = Some(req);
                                    }
                                    Err(msg) => {
                                        let _ = ui_tx.send(UiEvent::HistoryLoadFailed {
                                            message: msg,
                                            is_dump: true,
                                        });
                                    }
                                }
                            } else {
                                let mut all_older = Vec::new();
                                for mut page in req.pages.into_iter().rev() {
                                    all_older.append(&mut page);
                                }
                                let _ = ui_tx.send(UiEvent::DumpFullHistoryReady(all_older));
                            }
                            continue;
                        }

                        if let Some(list_id) = list_paging.pending_id
                            && id_matches(frame.get("id"), list_id)
                            && frame.get("method").is_none()
                        {
                            let mut found = false;
                            let mut title = None;
                            let mut cwd = None;
                            let sessions = frame
                                .pointer("/result/sessions")
                                .or_else(|| frame.get("sessions"))
                                .or_else(|| frame.get("result"))
                                .and_then(Value::as_array);
                            if let Some(arr) = sessions {
                                for s in arr {
                                    let sid_matches = s
                                        .get("sessionId")
                                        .or_else(|| s.get("id"))
                                        .and_then(Value::as_str)
                                        == Some(&core.session_id);
                                    if sid_matches {
                                        found = true;
                                        title = s
                                            .get("title")
                                            .or_else(|| s.get("name"))
                                            .and_then(Value::as_str)
                                            .map(String::from);
                                        cwd = s
                                            .get("cwd")
                                            .or_else(|| s.pointer("/_meta/workingDir"))
                                            .and_then(Value::as_str)
                                            .map(String::from);
                                        break;
                                    }
                                }
                            }

                            if found {
                                if let Some(ref c) = cwd {
                                    known_cwd = Some(c.clone());
                                } else if cwd.is_none() {
                                    cwd = known_cwd.clone();
                                }
                                let _ = ui_tx.send(UiEvent::SessionInfo { title, cwd });
                                list_paging.reset();
                                continue;
                            }

                            // Session not found on this page: check nextCursor to follow pages
                            let next_cursor = frame
                                .pointer("/result/nextCursor")
                                .or_else(|| frame.get("nextCursor"))
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                                .map(String::from);

                            const MAX_PAGES: usize = 100;
                            if let Some(cursor) = next_cursor
                                && list_paging.page_count < MAX_PAGES
                                && list_paging.seen_cursors.insert(cursor.clone())
                                && let Some(conn) = conn_opt.as_mut()
                            {
                                list_paging.page_count += 1;
                                let next_list_id = core.allocate_id();
                                list_paging.pending_id = Some(next_list_id);
                                let mut params = serde_json::Map::new();
                                params.insert("cursor".to_string(), json!(cursor));
                                if let Some(k_cwd) = known_cwd.as_deref() {
                                    params.insert("cwd".to_string(), json!(k_cwd));
                                }
                                if conn
                                    .send_request(
                                        next_list_id,
                                        "session/list",
                                        Value::Object(params),
                                    )
                                    .await
                                    .is_ok()
                                {
                                    continue;
                                }
                            }

                            // Pages exhausted, cap reached, repeated cursor, or send failed
                            if cwd.is_none() {
                                cwd = known_cwd.clone();
                            }
                            let _ = ui_tx.send(UiEvent::SessionInfo { title, cwd });
                            list_paging.reset();
                            continue;
                        }

                        // Re-fetch session/list when a run ends (activeRunId -> null)
                        if let Some(u) = frame.pointer("/params/update")
                            && let Some(state) = honk_wire::run_state(u)
                            && state.is_none()
                            && connection_state == ConnectionState::Live
                            && !core.is_replaying()
                            && let Some(conn) = conn_opt.as_mut()
                        {
                            let list_id = core.allocate_id();
                            list_paging.start(list_id);
                            let mut params = serde_json::Map::new();
                            if let Some(cwd) = known_cwd.as_deref() {
                                params.insert("cwd".to_string(), json!(cwd));
                            }
                            let _ = conn
                                .send_request(list_id, "session/list", Value::Object(params))
                                .await;

                            if let Some(Effect::Request { id, method, params }) =
                                core.auto_refresh_mcp()
                            {
                                let _ = conn.send_request(id, &method, params).await;
                            }
                        }

                        let mut replay_history_state: Option<honk_wire::HistoryState> = None;
                        if frame.get("method").and_then(Value::as_str)
                            == Some(honk_wire::method::REPLAY_DONE)
                            && connection_state == ConnectionState::Live
                        {
                            live_since = Some(Instant::now());
                            if let Some(val) = frame.pointer("/params/history")
                                && let Ok(hs) =
                                    serde_json::from_value::<honk_wire::HistoryState>(val.clone())
                            {
                                replay_history_state = Some(hs);
                            }
                            if let Some(conn) = conn_opt.as_mut()
                                && let Some(Effect::Request { id, method, params }) =
                                    core.auto_refresh_mcp()
                            {
                                let _ = conn.send_request(id, &method, params).await;
                            }
                        }
                        if frame.get("method").and_then(Value::as_str)
                            == Some(honk_wire::method::RESET)
                        {
                            live_since = None;
                            let (_had_page, had_dump) = history_paging.reset();
                            if had_dump {
                                let _ = ui_tx.send(UiEvent::HistoryLoadFailed {
                                    message: "session reset while loading full history; retry :dump"
                                        .to_string(),
                                    is_dump: true,
                                });
                            }
                        }

                        let effects = core.handle(Input::Frame(frame));
                        let action = process_effects(
                            effects,
                            &mut core,
                            &mut conn_opt,
                            &ui_tx,
                            &mut is_first_attach,
                            &mut attach_failed_attempts,
                            &mut attach_retry_timer,
                            &mut connection_state,
                            &mut list_paging,
                            &mut known_cwd,
                            opts.recent_dir.as_deref(),
                            model_hold_queue.as_ref(),
                        ).await;
                        if let Some(hs) = replay_history_state {
                            let _ = ui_tx.send(UiEvent::HistoryState(hs));
                        }
                        if matches!(action, EffectAction::Exit) {
                            return;
                        }
                        if matches!(action, EffectAction::Reattach) {
                            trigger_disconnect(
                                &mut core,
                                &mut conn_opt,
                                &mut frame_rx_opt,
                                &mut attach_retry_timer,
                                &mut reconnect_timer,
                                &mut reconnect_attempt,
                                &mut connection_state,
                                &mut last_state,
                                &ui_tx,
                                &mut live_since,
                                &mut list_paging,
                                &mut history_paging,
                            );
                        }
                        maybe_emit_state(&core, &connection_state, &mut last_state, &ui_tx);
                    }
                    None => {
                        trigger_disconnect(
                            &mut core,
                            &mut conn_opt,
                            &mut frame_rx_opt,
                            &mut attach_retry_timer,
                            &mut reconnect_timer,
                            &mut reconnect_attempt,
                            &mut connection_state,
                            &mut last_state,
                            &ui_tx,
                            &mut live_since,
                            &mut list_paging,
                            &mut history_paging,
                        );
                    }
                }
            }
            _ = async {
                match attach_retry_timer.as_mut() {
                    Some(timer) => timer.as_mut().await,
                    None => std::future::pending().await,
                }
            } => {
                attach_retry_timer = None;
                if let Some(c) = conn_opt.as_mut() {
                    let (load_id, method, params) = core.attach_request();
                    if c.send_request(load_id, &method, params).await.is_err() {
                        trigger_disconnect(
                            &mut core,
                            &mut conn_opt,
                            &mut frame_rx_opt,
                            &mut attach_retry_timer,
                            &mut reconnect_timer,
                            &mut reconnect_attempt,
                            &mut connection_state,
                            &mut last_state,
                            &ui_tx,
                            &mut live_since,
                            &mut list_paging,
                            &mut history_paging,
                        );
                    }
                }
            }
            _ = async {
                match reconnect_timer.as_mut() {
                    Some(timer) => timer.as_mut().await,
                    None => std::future::pending().await,
                }
            } => {
                reconnect_timer = None;
                match Conn::connect(&opts.url, &opts.secret).await {
                    Ok((new_conn, new_frame_rx, _init_res)) => {
                        let (load_id, method, params) = core.attach_request();
                        if new_conn.send_request(load_id, &method, params).await.is_err() {
                            live_since = None;
                            reconnect_attempt = reconnect_attempt.saturating_add(1);
                            connection_state = ConnectionState::Reconnecting { attempt: reconnect_attempt };
                            maybe_emit_state(&core, &connection_state, &mut last_state, &ui_tx);
                            let backoff = reconnect_backoff(reconnect_attempt);
                            reconnect_timer = Some(Box::pin(tokio::time::sleep(backoff)));
                        } else {
                            let effects = core.handle(Input::Connected);
                            let mut temp_conn = Some(new_conn);
                            let action = process_effects(
                                effects,
                                &mut core,
                                &mut temp_conn,
                                &ui_tx,
                                &mut is_first_attach,
                                &mut attach_failed_attempts,
                                &mut attach_retry_timer,
                                &mut connection_state,
                                &mut list_paging,
                                &mut known_cwd,
                                opts.recent_dir.as_deref(),
                                model_hold_queue.as_ref(),
                            ).await;
                            if matches!(action, EffectAction::Exit) {
                                return;
                            }
                            if matches!(action, EffectAction::Reattach) {
                                live_since = None;
                                reconnect_attempt = reconnect_attempt.saturating_add(1);
                                connection_state = ConnectionState::Reconnecting { attempt: reconnect_attempt };
                                maybe_emit_state(&core, &connection_state, &mut last_state, &ui_tx);
                                let backoff = reconnect_backoff(reconnect_attempt);
                                reconnect_timer = Some(Box::pin(tokio::time::sleep(backoff)));
                            } else {
                                conn_opt = temp_conn;
                                frame_rx_opt = Some(new_frame_rx);
                                connection_state = ConnectionState::Live;
                                maybe_emit_state(&core, &connection_state, &mut last_state, &ui_tx);
                            }
                        }
                    }
                    Err(e) => {
                        let err_str = e.to_string();
                        if err_str.starts_with("fatal: ")
                            || err_str.contains("authentication failed")
                            || err_str.contains("401")
                            || err_str.contains("403")
                        {
                            let _ = ui_tx.send(UiEvent::Fatal(err_str));
                            let _ = ui_tx.send(UiEvent::Exit(1));
                            return;
                        }
                        live_since = None;
                        reconnect_attempt = reconnect_attempt.saturating_add(1);
                        connection_state = ConnectionState::Reconnecting { attempt: reconnect_attempt };
                        maybe_emit_state(&core, &connection_state, &mut last_state, &ui_tx);
                        let backoff = reconnect_backoff(reconnect_attempt);
                        reconnect_timer = Some(Box::pin(tokio::time::sleep(backoff)));
                    }
                }
            }
            _ = tick_interval.tick() => {
                let effects = core.handle(Input::Tick(Instant::now()));
                let action = process_effects(
                    effects,
                    &mut core,
                    &mut conn_opt,
                    &ui_tx,
                    &mut is_first_attach,
                    &mut attach_failed_attempts,
                    &mut attach_retry_timer,
                    &mut connection_state,
                    &mut list_paging,
                    &mut known_cwd,
                    opts.recent_dir.as_deref(),
                    model_hold_queue.as_ref(),
                ).await;
                if matches!(action, EffectAction::Exit) {
                    return;
                }
                if matches!(action, EffectAction::Reattach) {
                    trigger_disconnect(
                        &mut core,
                        &mut conn_opt,
                        &mut frame_rx_opt,
                        &mut attach_retry_timer,
                        &mut reconnect_timer,
                        &mut reconnect_attempt,
                        &mut connection_state,
                        &mut last_state,
                        &ui_tx,
                        &mut live_since,
                        &mut list_paging,
                        &mut history_paging,
                    );
                }
                maybe_emit_state(&core, &connection_state, &mut last_state, &ui_tx);
            }
        }
    }
}

pub async fn start(
    opts: DriverOpts,
) -> anyhow::Result<(DriverHandle, mpsc::UnboundedReceiver<UiEvent>)> {
    let (ui_tx, ui_rx) = mpsc::unbounded_channel();
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let join_handle = Arc::new(Mutex::new(None));
    let handle = DriverHandle {
        cmd_tx,
        join_handle: join_handle.clone(),
    };

    let task = tokio::spawn(async move {
        let background = BackgroundTasks::default();
        let exit_tx = ui_tx.clone();
        run_driver(opts, cmd_rx, ui_tx, background.clone()).await;
        let pending = std::mem::take(&mut *background.lock().unwrap());
        let deadline = tokio::time::Instant::now() + EXIT_GRACE;
        for (unconfirmed, h) in pending {
            // Past the deadline the task is left running, not aborted: an
            // oc-tags write still finishes. The user is told it is unconfirmed
            // (run_app prints warnings the TUI never showed).
            if tokio::time::timeout_at(deadline, h).await.is_err()
                && let Some(msg) = unconfirmed.lock().unwrap().take()
            {
                let _ = exit_tx.send(UiEvent::Notice(Notice::warning(msg)));
            }
        }
    });
    *join_handle.lock().await = Some(task);

    Ok((handle, ui_rx))
}

fn session_new_timeout_secs(mcp_launch: Option<&McpLaunchConfig>) -> Duration {
    if mcp_launch.is_some_and(|c| !c.names.is_empty()) {
        Duration::from_secs(120)
    } else {
        Duration::from_secs(30)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_random_seed_different() {
        let s1 = random_seed();
        let s2 = random_seed();
        assert_ne!(s1, s2);
    }

    #[test]
    fn test_driver_opts_defaults() {
        let opts = DriverOpts::new(
            "ws://127.0.0.1:4280/acp",
            "secret",
            Target::Attach("s1".into()),
        );
        assert_eq!(opts.url, "ws://127.0.0.1:4280/acp");
        assert_eq!(opts.secret, "secret");
        assert_eq!(opts.target, Target::Attach("s1".into()));
        assert!(opts.crid_seed.is_none());
        assert!(opts.idle_timeout.is_none());
    }

    #[test]
    fn test_ui_event_exit_code() {
        let evt = UiEvent::Exit(42);
        assert_eq!(evt.exit_code(), Some(42));
        let fatal = UiEvent::Fatal("err".into());
        assert_eq!(fatal.exit_code(), None);
    }

    #[test]
    fn test_connection_state_equality() {
        assert_eq!(ConnectionState::Live, ConnectionState::Live);
        assert_eq!(
            ConnectionState::Reconnecting { attempt: 1 },
            ConnectionState::Reconnecting { attempt: 1 }
        );
        assert_ne!(
            ConnectionState::Reconnecting { attempt: 1 },
            ConnectionState::Reconnecting { attempt: 2 }
        );
        assert_eq!(
            ConnectionState::Stopped {
                reason: "err".into()
            },
            ConnectionState::Stopped {
                reason: "err".into()
            }
        );
        assert_eq!(ConnectionState::Detached, ConnectionState::Detached);
    }

    #[test]
    fn test_session_new_timeout_secs_with_and_without_mcp() {
        assert_eq!(session_new_timeout_secs(None), Duration::from_secs(30));
        let empty_mcp = McpLaunchConfig {
            names: vec![],
            confirm: vec![],
        };
        assert_eq!(
            session_new_timeout_secs(Some(&empty_mcp)),
            Duration::from_secs(30)
        );
        let with_mcp = McpLaunchConfig {
            names: vec!["slack-ro".into()],
            confirm: vec![],
        };
        assert_eq!(
            session_new_timeout_secs(Some(&with_mcp)),
            Duration::from_secs(120)
        );
    }

    #[test]
    fn test_history_paging_state_reset_clears_both_pending_ids() {
        let mut st = HistoryPagingState {
            pending_id: Some(1),
            req: Some(HistoryReqKind::LoadAll {
                prev_before: "log:1:10".into(),
            }),
            pending_dump_id: Some(2),
            dump_req: Some(DumpHistoryReq {
                prev_before: "log:1:10".into(),
                pages: Vec::new(),
            }),
        };
        assert_eq!(st.reset(), (true, true));
        assert!(st.pending_id.is_none());
        assert!(st.req.is_none());
        assert!(st.pending_dump_id.is_none());
        assert!(st.dump_req.is_none());
        assert_eq!(st.reset(), (false, false));
    }
}
