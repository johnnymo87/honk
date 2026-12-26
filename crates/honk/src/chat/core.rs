use crate::conn::is_response;
use honk_wire::Cursor;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Instant;

use super::parse::{
    busy_run_id, is_busy_error, is_lost_track, is_no_active_run, is_run_mismatch, is_turn_failed,
};
use super::types::{
    ChatOpts, Effect, IdAlloc, InflightSteer, Input, Notice, Ownership, PendingPermission,
    PromptSent, RunState,
};

pub const DEFAULT_TAIL_BLOCKS: usize = 200;

#[derive(Clone, Debug)]
pub(crate) struct PendingModelChain {
    pub target_model: String,
    pub original_model: Option<String>,
}

pub struct ChatCore {
    pub(crate) session_id: String,
    pub(crate) opts: ChatOpts,
    pub(crate) ids: IdAlloc,
    pub(crate) run_state: RunState,
    pub(crate) run_ownership: Ownership,
    pub(crate) last_echo_crid: Option<String>,
    pub(crate) replay_echo_matched_inflight: bool,
    pub(crate) crid_counter: u64,
    pub(crate) pending_load_req_id: Option<u64>,
    pub(crate) is_replaying: bool,
    pub(crate) is_detached: bool,
    pub(crate) is_reattaching: bool,
    pub(crate) run_is_command: bool,
    pub(crate) server_compacting: bool,
    pub(crate) detached_buffered_lines: Vec<String>,
    pub(crate) prompt_sent: Option<PromptSent>,
    pub(crate) held_steers: Vec<(String, u32)>,
    pub(crate) local_queue: VecDeque<(String, u32)>,
    pub(crate) pending_steer_reqs: HashMap<u64, InflightSteer>,
    pub(crate) pending_steers: HashMap<String, (String, String)>,
    pub(crate) consumed_steer_ids: HashSet<String>,
    pub(crate) unconsumed_steer_ids: HashSet<String>,
    pub(crate) answered_permissions: HashMap<String, Value>,
    pub(crate) pending_permissions: Vec<PendingPermission>,
    pub(crate) last_cursor: Option<Cursor>,
    pub(crate) current_time: Instant,
    pub(crate) last_activity: Instant,
    pub(crate) disconnected: bool,
    pub(crate) mcp_enabled: Vec<String>,
    pub(crate) mcp_available: bool,
    pub(crate) pending_mcp_reqs: HashMap<u64, super::types::PendingMcpReq>,
    pub(crate) model: Option<String>,
    pub(crate) provider: Option<String>,
    pub(crate) goose_model_ids: Vec<String>,
    pub(crate) listed_models: Vec<super::types::ModelItem>,
    pub(crate) listed_model_ids: Vec<String>,
    pub(crate) known_model_ids: Vec<String>,
    pub(crate) models_listed: bool,
    pub(crate) pending_model_reqs: HashMap<u64, super::types::PendingModelReq>,
    pub(crate) pending_model_chain: Option<PendingModelChain>,
    pub(crate) pending_revert_reqs: HashMap<u64, super::types::PendingRevertReq>,
    pub(crate) undone_prompts: Vec<String>,
    pub(crate) last_trash_batches: Vec<String>,
}

impl ChatCore {
    /// Creates a new `ChatCore` with a fresh ID allocator.
    pub fn new(session_id: String, opts: ChatOpts, now: Instant) -> Self {
        Self::with_ids(session_id, opts, now, IdAlloc::new())
    }

    /// Creates a new `ChatCore` reusing an existing ID allocator.
    ///
    /// This is useful for `--new` workflows where the driver allocates request
    /// IDs for `session/new` before the session ID is known:
    /// ```text
    /// let mut ids = IdAlloc::new();
    /// let new_req_id = ids.allocate();
    /// // ... send session/new, receive session_id ...
    /// let mut core = ChatCore::with_ids(session_id, opts, now, ids);
    /// let (load_id, method, params) = core.attach_request(); // continues ID sequence
    /// ```
    pub fn with_ids(session_id: String, opts: ChatOpts, now: Instant, ids: IdAlloc) -> Self {
        Self {
            session_id,
            opts,
            ids,
            run_state: RunState::Unknown,
            run_ownership: Ownership::Unknown,
            last_echo_crid: None,
            replay_echo_matched_inflight: false,
            crid_counter: 0,
            pending_load_req_id: None,
            is_replaying: true,
            is_detached: false,
            is_reattaching: false,
            run_is_command: false,
            server_compacting: false,
            detached_buffered_lines: Vec::new(),
            prompt_sent: None,
            held_steers: Vec::new(),
            local_queue: VecDeque::new(),
            pending_steer_reqs: HashMap::new(),
            pending_steers: HashMap::new(),
            consumed_steer_ids: HashSet::new(),
            unconsumed_steer_ids: HashSet::new(),
            answered_permissions: HashMap::new(),
            pending_permissions: Vec::new(),
            last_cursor: None,
            current_time: now,
            last_activity: now,
            disconnected: false,
            mcp_enabled: Vec::new(),
            mcp_available: true,
            pending_mcp_reqs: HashMap::new(),
            model: None,
            provider: None,
            goose_model_ids: Vec::new(),
            listed_models: Vec::new(),
            listed_model_ids: Vec::new(),
            known_model_ids: Vec::new(),
            models_listed: false,
            pending_model_reqs: HashMap::new(),
            pending_model_chain: None,
            pending_revert_reqs: HashMap::new(),
            undone_prompts: Vec::new(),
            last_trash_batches: Vec::new(),
        }
    }

    pub fn allocate_id(&mut self) -> u64 {
        self.ids.allocate()
    }

    pub fn attach_request(&mut self) -> (u64, String, Value) {
        let id = self.allocate_id();
        self.pending_load_req_id = Some(id);
        self.is_replaying = true;
        (id, "session/load".to_string(), self.attach_params())
    }

    pub fn cursor(&self) -> Option<Cursor> {
        self.last_cursor.clone()
    }

    pub fn attach_params(&self) -> Value {
        if let Some(cursor) = &self.last_cursor {
            json!({
                "sessionId": self.session_id,
                "_meta": {
                    "honk": {
                        "after": {
                            "epoch": cursor.epoch,
                            "seq": cursor.seq,
                        },
                        "tail_blocks": DEFAULT_TAIL_BLOCKS,
                    }
                }
            })
        } else {
            json!({
                "sessionId": self.session_id,
                "_meta": {
                    "honk": {
                        "tail_blocks": DEFAULT_TAIL_BLOCKS,
                    }
                }
            })
        }
    }

    pub fn run_state(&self) -> &RunState {
        &self.run_state
    }

    pub fn ownership(&self) -> Ownership {
        self.run_ownership
    }

    pub fn is_replaying(&self) -> bool {
        self.is_replaying
    }

    pub fn is_detached(&self) -> bool {
        self.is_detached
    }

    pub fn prompt_in_flight(&self) -> bool {
        self.prompt_sent.is_some()
    }

    /// A local `/compact` turn or a server-side rolling-memory fold is running.
    pub fn is_compacting(&self) -> bool {
        self.server_compacting
            || self.prompt_sent.as_ref().is_some_and(|p| p.is_command)
            || self.run_is_command
    }

    pub fn queued_len(&self) -> usize {
        self.local_queue.len() + self.held_steers.len() + self.detached_buffered_lines.len()
    }

    pub fn prompt_sent(&self) -> Option<&PromptSent> {
        self.prompt_sent.as_ref()
    }

    pub fn local_queue(&self) -> &VecDeque<(String, u32)> {
        &self.local_queue
    }

    pub fn held_steers(&self) -> &[(String, u32)] {
        &self.held_steers
    }

    pub fn pending_permissions(&self) -> &[PendingPermission] {
        &self.pending_permissions
    }

    pub fn max_turns(&self) -> Option<u32> {
        self.opts.max_turns
    }

    pub fn mcp_enabled(&self) -> &[String] {
        &self.mcp_enabled
    }

    pub fn model(&self) -> Option<&str> {
        self.model.as_deref()
    }

    pub fn provider(&self) -> Option<&str> {
        self.provider.as_deref()
    }

    pub fn known_model_ids(&self) -> &[String] {
        &self.known_model_ids
    }

    pub fn listed_models(&self) -> &[super::types::ModelItem] {
        &self.listed_models
    }

    pub fn models_listed(&self) -> bool {
        self.models_listed
    }

    fn recompute_known_model_ids(&mut self) {
        let mut known = self.listed_model_ids.clone();
        for id in &self.goose_model_ids {
            if !known.contains(id) {
                known.push(id.clone());
            }
        }
        self.known_model_ids = known;
    }

    pub fn resolve_target_provider(
        &self,
        target_model: &str,
        explicit_provider: Option<&str>,
    ) -> (Option<String>, String) {
        if let Some(prov) = explicit_provider {
            let p = if self.provider.is_some() {
                Some(prov.to_string())
            } else {
                None
            };
            return (p, target_model.to_string());
        }

        // Try exact listed-id match first (current provider first, then any)
        if let Some(m) = self
            .listed_models
            .iter()
            .find(|m| m.id == target_model && m.provider == self.provider)
        {
            let p = if self.provider.is_some() {
                m.provider.clone()
            } else {
                None
            };
            return (p, target_model.to_string());
        }
        if let Some(m) = self.listed_models.iter().find(|m| m.id == target_model) {
            let p = if self.provider.is_some() {
                m.provider.clone()
            } else {
                None
            };
            return (p, target_model.to_string());
        }

        // Next, try splitting on '/'
        if let Some((prov, m_id)) = target_model.split_once('/')
            && (self
                .listed_models
                .iter()
                .any(|m| m.provider.as_deref() == Some(prov))
                || self.provider.as_deref() == Some(prov))
        {
            let p = if self.provider.is_some() {
                Some(prov.to_string())
            } else {
                None
            };
            return (p, m_id.to_string());
        }

        (None, target_model.to_string())
    }

    pub(crate) fn request_model_list_silent(&mut self, effects: &mut Vec<Effect>) {
        let req_id = self.allocate_id();
        self.pending_model_reqs
            .insert(req_id, super::types::PendingModelReq::List { silent: true });
        effects.push(Effect::Request {
            id: req_id,
            method: "_honk/model/list".to_string(),
            params: json!({
                "sessionId": self.session_id,
                "allProviders": true,
            }),
        });
    }

    pub fn on_session_new(&mut self, result: &Value) -> Vec<Effect> {
        let mut effects = Vec::new();
        self.set_config_options(result);
        self.request_model_list_silent(&mut effects);
        effects
    }

    pub(crate) fn update_model_state(
        &mut self,
        val: &Value,
        allow_notice: bool,
        effects: &mut Vec<Effect>,
    ) {
        if let Some(new_p) = honk_wire::config_select_value(val, "provider") {
            if allow_notice
                && !self.is_replaying
                && let Some(ref old_p) = self.provider
                && old_p != &new_p
            {
                effects.push(Effect::Notice(Notice::info(format!(
                    "provider: {old_p} → {new_p}"
                ))));
            }
            self.provider = Some(new_p);
        }
        let opts = honk_wire::config_select_options(val, "model");
        if !opts.is_empty() {
            self.goose_model_ids = opts;
            self.recompute_known_model_ids();
        }
        if let Some(new_m) = honk_wire::config_select_value(val, "model") {
            if let Some(ref chain) = self.pending_model_chain.clone() {
                if new_m == chain.target_model {
                    if allow_notice && !self.is_replaying {
                        let old = chain.original_model.as_deref().or(self.model.as_deref());
                        if let Some(old_m) = old
                            && old_m != new_m
                        {
                            effects.push(Effect::Notice(Notice::info(format!(
                                "model: {old_m} → {new_m}"
                            ))));
                        }
                    }
                    self.pending_model_chain = None;
                } else {
                    // Suppress intermediate notice for provider default model!
                }
            } else if allow_notice
                && !self.is_replaying
                && let Some(ref old_m) = self.model
                && old_m != &new_m
            {
                effects.push(Effect::Notice(Notice::info(format!(
                    "model: {old_m} → {new_m}"
                ))));
            }
            self.model = Some(new_m);
        }
    }

    pub fn set_config_options(&mut self, val: &Value) {
        self.update_model_state(val, false, &mut Vec::new());
    }

    pub fn handle(&mut self, input: Input) -> Vec<Effect> {
        let mut effects = Vec::new();
        match input {
            Input::Line(line) => {
                self.last_activity = self.current_time;
                self.handle_line(line, &mut effects);
            }
            Input::Interrupt => {
                self.last_activity = self.current_time;
                self.handle_cancel(false, &mut effects);
            }
            Input::Eof => {
                effects.push(Effect::Notify {
                    method: "session/close".into(),
                    params: json!({"sessionId": self.session_id}),
                });
                effects.push(Effect::Exit(0));
            }
            Input::Tick(now) => {
                self.handle_tick(now, &mut effects);
            }
            Input::Frame(frame) => {
                self.handle_frame(frame, &mut effects);
            }
            Input::Connected => {
                self.last_activity = self.current_time;
                self.handle_connected(&mut effects);
            }
            Input::Disconnected => {
                self.handle_disconnected(&mut effects);
            }
        }
        effects
    }

    pub(crate) fn buffer_if_detached_or_replaying(
        &mut self,
        line: String,
        effects: &mut Vec<Effect>,
    ) -> bool {
        if self.is_detached {
            self.is_detached = false;
            self.is_reattaching = true;
            effects.push(Effect::Reattach);
            effects.push(Effect::Notice(Notice::info("re-attaching...")));
            let trimmed = line.trim();
            if !trimmed.is_empty() {
                self.detached_buffered_lines.push(line);
            }
            return true;
        }

        if self.is_reattaching || self.is_replaying {
            let trimmed = line.trim();
            if !trimmed.is_empty() {
                self.detached_buffered_lines.push(line);
            }
            return true;
        }

        false
    }

    fn handle_line(&mut self, line: String, effects: &mut Vec<Effect>) {
        if line.starts_with('/') && !line.starts_with("//") && self.handle_command(&line, effects) {
            return;
        }

        if self.buffer_if_detached_or_replaying(line.clone(), effects) {
            return;
        }

        if line.starts_with("//") {
            let text = line[1..].to_string();
            self.process_text_input(text, 0, effects);
            return;
        }

        self.process_text_input(line, 0, effects);
    }

    fn process_text_input(
        &mut self,
        text: String,
        conversion_count: u32,
        effects: &mut Vec<Effect>,
    ) {
        let is_command_turn =
            self.prompt_sent.as_ref().is_some_and(|p| p.is_command) || self.run_is_command;
        if is_command_turn {
            self.local_queue.push_back((text, conversion_count));
            effects.push(Effect::Notice(Notice::info(
                "compaction running; message queued for after it ends",
            )));
            return;
        }

        if self.has_pending_model_mutation() {
            self.local_queue.push_back((text, conversion_count));
            effects.push(Effect::Notice(Notice::info(
                "queued until the model switch completes",
            )));
            return;
        }

        if let Some(prompt) = &mut self.prompt_sent {
            if self.run_ownership == Ownership::Own
                && let RunState::Running(ref run_id) = self.run_state
            {
                let run_id = run_id.clone();
                self.send_steer(text, run_id, conversion_count, effects);
                return;
            }
            // Run not yet started, or run is Pending/Foreign
            if !prompt.run_seen || self.run_ownership == Ownership::Pending {
                self.held_steers.push((text, conversion_count));
                effects.push(Effect::Notice(Notice::info(
                    "prompt sent, waiting for turn to start; line held for steer",
                )));
                return;
            } else if self.run_state.is_running() {
                // Foreign run active while our prompt is parked
                self.held_steers.push((text, conversion_count));
                effects.push(Effect::Notice(Notice::info(
                    "prompt sent, waiting for turn to start; line held for steer",
                )));
                return;
            } else {
                self.local_queue.push_back((text, conversion_count));
                effects.push(Effect::Notice(Notice::info(
                    "turn ended; message queued for next turn",
                )));
                return;
            }
        }

        match &self.run_state {
            RunState::Unknown | RunState::Idle => {
                if !self.local_queue.is_empty() {
                    self.local_queue.push_back((text, conversion_count));
                    self.check_queued_prompts(effects);
                } else {
                    self.send_prompt(text, conversion_count, effects);
                }
            }
            RunState::Running(run_id) => {
                if self.run_ownership == Ownership::Own {
                    let run_id = run_id.clone();
                    self.send_steer(text, run_id, conversion_count, effects);
                } else {
                    self.local_queue.push_back((text, conversion_count));
                    effects.push(Effect::Notice(Notice::info(
                        "turn belongs to another client; message queued for after it ends (use /drop to discard)",
                    )));
                }
            }
        }
    }

    pub(crate) fn send_prompt(
        &mut self,
        text: String,
        conversion_count: u32,
        effects: &mut Vec<Effect>,
    ) {
        self.crid_counter += 1;
        let crid = format!(
            "honk-chat-{:016x}-{}",
            self.opts.crid_seed, self.crid_counter
        );
        let req_id = self.allocate_id();

        let mut meta = json!({
            "honk": {
                "client_req_id": crid
            }
        });
        if let Some(max_turns) = self.opts.max_turns {
            meta["goose"] = json!({ "maxTurns": max_turns });
        }

        let params = json!({
            "sessionId": self.session_id,
            "prompt": [{"type": "text", "text": text}],
            "_meta": meta
        });

        let is_command = text == "/compact";
        self.run_is_command = is_command;
        self.undone_prompts.clear();
        self.prompt_sent = Some(PromptSent {
            crid,
            text,
            req_id,
            run_seen: false,
            conversion_count,
            is_command,
        });

        effects.push(Effect::Request {
            id: req_id,
            method: "session/prompt".into(),
            params,
        });
    }

    fn send_steer(
        &mut self,
        text: String,
        run_id: String,
        conversion_count: u32,
        effects: &mut Vec<Effect>,
    ) {
        let req_id = self.allocate_id();

        let params = json!({
            "sessionId": self.session_id,
            "expectedRunId": run_id,
            "prompt": [{"type": "text", "text": text}]
        });

        self.pending_steer_reqs.insert(
            req_id,
            InflightSteer {
                text,
                expected_run_id: run_id,
                conversion_count,
            },
        );

        effects.push(Effect::Request {
            id: req_id,
            method: "_goose/unstable/session/steer".into(),
            params,
        });
    }

    fn flush_held_steers_for_run(&mut self, run_id: &str, effects: &mut Vec<Effect>) {
        let held = std::mem::take(&mut self.held_steers);
        if self.prompt_sent.as_ref().is_some_and(|p| p.is_command) || self.run_is_command {
            let count = held.len();
            for (t, c) in held.into_iter().rev() {
                self.local_queue.push_front((t, c));
            }
            if count > 0 {
                effects.push(Effect::Notice(Notice::info("held lines moved to queue")));
            }
        } else {
            for (held_text, conv_count) in held {
                self.send_steer(held_text, run_id.to_string(), conv_count, effects);
            }
        }
    }

    pub fn has_pending_mcp_mutation(&self) -> bool {
        self.pending_mcp_reqs.values().any(|req| {
            matches!(
                req,
                super::types::PendingMcpReq::Enable { .. }
                    | super::types::PendingMcpReq::Disable { .. }
            )
        })
    }

    pub fn has_pending_model_mutation(&self) -> bool {
        self.pending_model_reqs.values().any(|req| {
            matches!(
                req,
                super::types::PendingModelReq::Set { .. }
                    | super::types::PendingModelReq::SetProvider { .. }
            )
        })
    }

    fn check_queued_prompts(&mut self, effects: &mut Vec<Effect>) {
        if !self.is_replaying
            && !self.run_state.is_running()
            && self.prompt_sent.is_none()
            && !self.has_pending_mcp_mutation()
            && !self.has_pending_model_mutation()
            && let Some((next_text, conv_count)) = self.local_queue.pop_front()
        {
            if next_text.starts_with("/mcp ") {
                self.handle_queued_mcp_command(&next_text, conv_count, effects);
            } else if next_text.starts_with("/model ") {
                self.handle_queued_model_command(&next_text, conv_count, effects);
            } else if let Some(id) = next_text.strip_prefix("\0model:") {
                self.handle_queued_model_set(id, conv_count, effects);
            } else {
                self.send_prompt(next_text, conv_count, effects);
            }
        }
    }

    fn handle_tick(&mut self, now: Instant, effects: &mut Vec<Effect>) {
        self.current_time = now;
        if self.run_state.is_running() {
            self.last_activity = now;
        }

        if let Some(idle_timeout) = self.opts.idle_timeout
            && !self.is_detached
            && !self.run_state.is_running()
            && self.prompt_sent.is_none()
            && self.local_queue.is_empty()
            && self.pending_steer_reqs.is_empty()
            && now.saturating_duration_since(self.last_activity) >= idle_timeout
        {
            self.is_detached = true;
            effects.push(Effect::Detach);
            effects.push(Effect::Notice(Notice::info(
                "detached (idle); press Enter to re-attach",
            )));
        }
    }

    fn handle_frame(&mut self, frame: Value, effects: &mut Vec<Effect>) {
        if is_response(&frame) {
            if let Some(id) = frame.get("id").and_then(Value::as_u64) {
                if Some(id) == self.pending_load_req_id {
                    self.pending_load_req_id = None;
                    if let Some(err) = frame.get("error") {
                        self.is_replaying = false;
                        effects.push(Effect::AttachFailed { error: err.clone() });
                    } else {
                        let result = frame.get("result").cloned().unwrap_or(Value::Null);
                        self.set_config_options(&result);
                        effects.push(Effect::Attached { result });
                        self.request_model_list_silent(effects);
                    }
                    return;
                }
                self.handle_response(id, &frame, effects);
            }
            return;
        }

        if frame.get("id").is_some() && frame.get("method").is_some() {
            if self.is_replaying {
                return;
            }
            let method = frame["method"].as_str().unwrap_or("");
            if method.contains("elicit") {
                if self.run_ownership == Ownership::Own {
                    effects.push(Effect::Respond {
                        id: frame["id"].clone(),
                        result: json!({"action": "decline"}),
                    });
                    effects.push(Effect::Notice(Notice::info(format!(
                        "declined elicitation request: {method}"
                    ))));
                } else {
                    effects.push(Effect::Notice(Notice::info(format!(
                        "elicitation request from another client's turn: {method}"
                    ))));
                }
                return;
            }
            if method == "session/request_permission" || method == "request_permission" {
                self.handle_permission_request(&frame, effects);
            } else {
                effects.push(Effect::Notice(Notice::warning(format!(
                    "unsupported request {method}; answer it from another client"
                ))));
            }
            return;
        }

        if let Some(method) = frame.get("method").and_then(Value::as_str) {
            let method = method.to_string();
            self.handle_notification(&method, &frame, effects);
        }
    }

    fn handle_response(&mut self, id: u64, frame: &Value, effects: &mut Vec<Effect>) {
        if let Some(prompt) = self.prompt_sent.as_ref()
            && prompt.req_id == id
        {
            let prompt = self.prompt_sent.take().unwrap();
            self.run_is_command = false;
            if !frame.get("error").is_some_and(is_busy_error)
                && !(self.run_state.is_running() && self.run_ownership == Ownership::Foreign)
            {
                self.server_compacting = false;
            }
            let mut unstarted_to_queue = Vec::new();
            if let Some(err) = frame.get("error") {
                if is_busy_error(err) {
                    if let Some(run_id) = busy_run_id(err) {
                        self.run_state = RunState::Running(run_id);
                        self.run_ownership = Ownership::Foreign;
                    }
                    unstarted_to_queue.push((prompt.text, prompt.conversion_count));
                    effects.push(Effect::Notice(Notice::info(
                        "turn belongs to another client; message queued for after it ends (use /drop to discard)",
                    )));
                } else if is_lost_track(err) {
                    effects.push(Effect::Notice(Notice::returned(
                        format!(
                            "lost track of prompt; your message did not run: {}",
                            prompt.text
                        ),
                        prompt.text.clone(),
                    )));
                } else if is_turn_failed(err) {
                    self.run_state = RunState::Idle;
                    self.run_ownership = Ownership::Unknown;
                    let kind = err
                        .pointer("/data/kind")
                        .and_then(Value::as_str)
                        .filter(|k| !k.is_empty());
                    let msg = err
                        .pointer("/data/message")
                        .and_then(Value::as_str)
                        .filter(|m| !m.is_empty())
                        .or_else(|| err.get("message").and_then(Value::as_str))
                        .unwrap_or("unknown error");
                    let text = match kind {
                        Some(k) => format!("turn failed ({k}): {msg}"),
                        None => format!("turn failed: {msg}"),
                    };
                    effects.push(Effect::Notice(Notice::error(text)));
                } else {
                    let msg = err
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown error");
                    effects.push(Effect::Notice(Notice::returned(
                        format!(
                            "prompt error: {msg}; your message did not run: {}",
                            prompt.text
                        ),
                        prompt.text.clone(),
                    )));
                }
            } else {
                let res = frame.get("result").unwrap_or(&Value::Null);
                let stop_reason = res
                    .get("stopReason")
                    .and_then(Value::as_str)
                    .unwrap_or("end_turn");
                self.run_state = RunState::Idle;
                self.run_ownership = Ownership::Unknown;
                if stop_reason == "cancelled" {
                    let honk_reason = res.pointer("/_meta/honk/reason").and_then(Value::as_str);
                    if honk_reason == Some("not_delivered")
                        || honk_reason == Some("upstream_restart")
                    {
                        effects.push(Effect::Notice(Notice::returned(
                            format!("your message did not run: {}", prompt.text),
                            prompt.text.clone(),
                        )));
                    } else {
                        effects.push(Effect::Notice(Notice::info(
                            "turn ended (stopReason: cancelled)",
                        )));
                    }
                } else if stop_reason != "end_turn" {
                    effects.push(Effect::Notice(Notice::info(format!(
                        "turn ended (stopReason: {stop_reason})"
                    ))));
                }
            }

            if !self.held_steers.is_empty() {
                let held = std::mem::take(&mut self.held_steers);
                unstarted_to_queue.extend(held);
                effects.push(Effect::Notice(Notice::info("held lines moved to queue")));
            }

            for (t, c) in unstarted_to_queue.into_iter().rev() {
                self.local_queue.push_front((t, c));
            }

            self.check_queued_prompts(effects);
            return;
        }

        if let Some(inflight) = self.pending_steer_reqs.remove(&id) {
            if let Some(err) = frame.get("error") {
                if is_no_active_run(err) {
                    if inflight.conversion_count < 1 {
                        effects.push(Effect::Notice(Notice::info(
                            "no active run to steer; converting to prompt",
                        )));
                        self.send_prompt(inflight.text, inflight.conversion_count + 1, effects);
                    } else {
                        effects.push(Effect::Notice(Notice::returned(
                            format!(
                                "steer error: no active run; your message did not run: {}",
                                inflight.text
                            ),
                            inflight.text,
                        )));
                    }
                } else if is_run_mismatch(err) {
                    effects.push(Effect::Notice(Notice::returned(
                        format!(
                            "the turn you were steering ended; re-send to send it to the current one: {}",
                            inflight.text
                        ),
                        inflight.text,
                    )));
                } else {
                    let msg = err
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown error");
                    effects.push(Effect::Notice(Notice::returned(
                        format!(
                            "steer error: {msg}; your message did not run: {}",
                            inflight.text
                        ),
                        inflight.text,
                    )));
                }
            } else if let Some(msg_id) = frame.pointer("/result/messageId").and_then(Value::as_str)
            {
                if self.consumed_steer_ids.contains(msg_id) {
                    // steer accepted dropped
                } else if self.unconsumed_steer_ids.remove(msg_id)
                    || self.run_state != RunState::Running(inflight.expected_run_id.clone())
                {
                    effects.push(Effect::Notice(Notice::warning(format!(
                        "steer not consumed: {}",
                        inflight.text
                    ))));
                } else {
                    self.pending_steers.insert(
                        msg_id.to_string(),
                        (inflight.text, inflight.expected_run_id),
                    );
                    // steer accepted dropped
                }
            }
            return;
        }

        if let Some(mcp_req) = self.pending_mcp_reqs.remove(&id) {
            let requeued = self.handle_mcp_response(mcp_req, frame, effects);
            if !requeued {
                self.check_queued_prompts(effects);
            }
            return;
        }

        if let Some(model_req) = self.pending_model_reqs.remove(&id) {
            let requeued = self.handle_model_response(model_req, frame, effects);
            if !requeued {
                self.check_queued_prompts(effects);
            }
            #[allow(clippy::needless_return)]
            return;
        }

        if let Some(revert_req) = self.pending_revert_reqs.remove(&id) {
            self.handle_revert_response(revert_req, frame, effects);
        }
    }

    fn handle_revert_response(
        &mut self,
        req: super::types::PendingRevertReq,
        frame: &Value,
        effects: &mut Vec<Effect>,
    ) {
        let op = match &req {
            super::types::PendingRevertReq::Undo => "undo",
            super::types::PendingRevertReq::Redo => "redo",
            super::types::PendingRevertReq::TrashList => "trash",
            super::types::PendingRevertReq::TrashRestore { .. } => "trash restore",
        };

        if let Some(err) = frame.get("error") {
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown error");
            effects.push(Effect::Notice(Notice::warning(format!("{op}: {msg}"))));
            return;
        }

        let result = frame.get("result").unwrap_or(&Value::Null);
        match req {
            super::types::PendingRevertReq::Undo => {
                let turns = result.get("turns").and_then(Value::as_u64).unwrap_or(1);
                let row_count = result.get("rowCount").and_then(Value::as_u64).unwrap_or(0);
                let steer_count = result
                    .get("steerCount")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let later_turn_count = result
                    .get("laterTurnCount")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let sender = result
                    .get("sender")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty());
                let raw_text = result.get("text").and_then(Value::as_str).unwrap_or("");
                let composer_text = if raw_text.starts_with('/') {
                    format!("/{raw_text}")
                } else {
                    raw_text.to_string()
                };
                let sender_prefix = match sender {
                    Some(s) => format!("{s}, "),
                    None => String::new(),
                };
                let steer_suffix = if steer_count > 0 {
                    let ss = if steer_count == 1 { "" } else { "s" };
                    format!(", {steer_count} steer{ss}")
                } else {
                    String::new()
                };
                let msg = if later_turn_count > 0 {
                    let ls = if later_turn_count == 1 { "" } else { "s" };
                    format!(
                        "undid 1 turn ({sender_prefix}{row_count} msgs{steer_suffix}); kept {later_turn_count} later turn{ls}. Files are not restored; /redo restores."
                    )
                } else if row_count > 0 {
                    format!(
                        "undid 1 turn ({sender_prefix}{row_count} msgs{steer_suffix}); files are not restored. /redo restores."
                    )
                } else {
                    let s = if turns == 1 { "" } else { "s" };
                    format!("undid {turns} turn{s}; files are not restored. /redo restores.")
                };
                self.undone_prompts.push(composer_text.clone());
                let notice = if composer_text.is_empty() {
                    Notice::returned(msg, composer_text)
                } else {
                    Notice::returned(msg, composer_text).with_composer_note()
                };
                effects.push(Effect::Notice(notice));
            }
            super::types::PendingRevertReq::Redo => {
                let restored = result.get("restored").and_then(Value::as_u64).unwrap_or(0);
                let cleared = result
                    .get("cleared")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let later_turns_exist = result
                    .get("laterTurnsExist")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let s = if restored == 1 { "" } else { "s" };
                let base = if later_turns_exist {
                    format!("restored {restored} turn{s} in place (later turns did not see it)")
                } else {
                    format!("restored {restored} turn{s}")
                };
                let msg = if cleared {
                    format!("{base} — nothing left to redo")
                } else {
                    base
                };
                let clear_candidate = self.undone_prompts.pop();
                if cleared {
                    self.undone_prompts.clear();
                }
                if let Some(undone_text) = clear_candidate {
                    effects.push(Effect::Notice(Notice::returned_clear(msg, undone_text)));
                } else {
                    effects.push(Effect::Notice(Notice::info(msg)));
                }
            }
            super::types::PendingRevertReq::TrashList => {
                let batches = result
                    .get("batches")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                self.last_trash_batches = batches
                    .iter()
                    .filter_map(|b| b.get("batchId").and_then(Value::as_str).map(String::from))
                    .collect();
                if batches.is_empty() {
                    effects.push(Effect::Notice(Notice::info("trash is empty")));
                } else {
                    let mut lines = Vec::with_capacity(batches.len() + 2);
                    lines.push(format!("trash ({}):", batches.len()));
                    for (i, b) in batches.iter().enumerate() {
                        let bid = b.get("batchId").and_then(Value::as_str).unwrap_or("?");
                        let reason = b.get("reason").and_then(Value::as_str).unwrap_or("?");
                        let rows = b.get("rowCount").and_then(Value::as_u64).unwrap_or(0);
                        let label: String = b
                            .get("label")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .replace('\n', " ")
                            .chars()
                            .take(60)
                            .collect();
                        lines.push(format!(
                            "  [{}] {bid}  {reason} ({rows} msgs)  {label}",
                            i + 1
                        ));
                    }
                    lines.push("use /trash restore <N|batchId> to restore".to_string());
                    effects.push(Effect::Notice(Notice::info(lines.join("\n"))));
                }
            }
            super::types::PendingRevertReq::TrashRestore { batch_id } => {
                let restored = result.get("restored").and_then(Value::as_u64).unwrap_or(0);
                let skipped = result.get("skipped").and_then(Value::as_u64).unwrap_or(0);
                let msg = if skipped > 0 {
                    format!("restored trash batch {batch_id} ({restored} msgs, {skipped} skipped)")
                } else {
                    format!("restored trash batch {batch_id} ({restored} msgs)")
                };
                effects.push(Effect::Notice(Notice::info(msg)));
            }
        }
    }

    fn handle_notification(&mut self, method: &str, frame: &Value, effects: &mut Vec<Effect>) {
        if method == "session/update"
            || method == honk_wire::method::RESET
            || method == honk_wire::method::REPLAY_DONE
        {
            effects.push(Effect::Transcript(frame.clone()));
        }

        if let Some(cursor) = honk_wire::frame_cursor(frame) {
            self.last_cursor = Some(cursor);
        }

        match method {
            honk_wire::method::RESET => {
                self.is_replaying = true;
                self.run_state = RunState::Unknown;
                self.run_ownership = Ownership::Unknown;
                self.run_is_command = false;
                self.server_compacting = false;
                self.last_echo_crid = None;
                self.replay_echo_matched_inflight = false;
                self.pending_permissions.clear();
                effects.push(Effect::Transcript(frame.clone()));
            }
            honk_wire::method::REPLAY_DONE => {
                self.is_replaying = false;
                self.is_reattaching = false;
                self.last_echo_crid = None;
                if let (Some(epoch), Some(seq)) = (
                    frame.pointer("/params/epoch").and_then(Value::as_u64),
                    frame.pointer("/params/seq").and_then(Value::as_u64),
                ) {
                    self.last_cursor = Some(Cursor { epoch, seq });
                }

                if let Some(p) = self.prompt_sent.as_mut() {
                    if self.replay_echo_matched_inflight {
                        if let RunState::Running(ref run_id) = self.run_state {
                            self.run_ownership = Ownership::Own;
                            p.run_seen = true;
                            let run_id = run_id.clone();
                            self.flush_held_steers_for_run(&run_id, effects);
                        } else {
                            self.last_echo_crid = Some(p.crid.clone());
                        }
                    } else {
                        self.run_ownership = Ownership::Unknown;
                    }
                } else {
                    self.run_ownership = Ownership::Unknown;
                }
                self.replay_echo_matched_inflight = false;

                let buffered = std::mem::take(&mut self.detached_buffered_lines);
                for line in buffered {
                    self.handle_line(line, effects);
                }
                self.check_queued_prompts(effects);
            }
            "session/update" => {
                if let Some(u) = frame.pointer("/params/update") {
                    if u.get("sessionUpdate").and_then(Value::as_str)
                        == Some("config_option_update")
                    {
                        self.update_model_state(u, true, effects);
                    }

                    if u.get("sessionUpdate").and_then(Value::as_str) == Some("user_message_chunk")
                    {
                        let msg_id = u
                            .get("messageId")
                            .or_else(|| u.pointer("/_meta/goose/messageId"))
                            .and_then(Value::as_str);
                        if let Some(mid) = msg_id {
                            self.consumed_steer_ids.insert(mid.to_string());
                            self.pending_steers.remove(mid);
                        }
                        if let Some(crid) = u
                            .pointer("/_meta/honk/source/client_req_id")
                            .and_then(Value::as_str)
                        {
                            if self.is_replaying {
                                if self.prompt_sent.as_ref().is_some_and(|p| p.crid == crid) {
                                    self.replay_echo_matched_inflight = true;
                                }
                            } else if !self.run_state.is_running() {
                                self.last_echo_crid = Some(crid.to_string());
                            } else if self.run_ownership == Ownership::Pending {
                                if self.prompt_sent.as_ref().is_some_and(|p| p.crid == crid) {
                                    self.run_ownership = Ownership::Own;
                                    if let Some(p) = self.prompt_sent.as_mut() {
                                        p.run_seen = true;
                                    }
                                    if let RunState::Running(ref run_id) = self.run_state {
                                        let run_id = run_id.clone();
                                        self.flush_held_steers_for_run(&run_id, effects);
                                    }
                                } else {
                                    self.run_ownership = Ownership::Foreign;
                                }
                            }
                        }
                    }

                    if let Some(run_opt) = honk_wire::run_state(u) {
                        match run_opt {
                            Some(run_id) => {
                                if self.run_state != RunState::Running(run_id.clone()) {
                                    self.server_compacting = false;
                                }
                                self.run_state = RunState::Running(run_id.clone());
                                if !self.is_replaying {
                                    let echo_crid = self.last_echo_crid.take();
                                    let is_own = self.prompt_sent.as_ref().is_some_and(|p| {
                                        echo_crid.as_deref() == Some(p.crid.as_str())
                                    });
                                    if is_own {
                                        self.run_ownership = Ownership::Own;
                                        if let Some(p) = self.prompt_sent.as_mut() {
                                            p.run_seen = true;
                                        }
                                        self.flush_held_steers_for_run(&run_id, effects);
                                    } else if echo_crid.is_some() {
                                        self.run_ownership = Ownership::Foreign;
                                    } else if self.prompt_sent.is_some() {
                                        self.run_ownership = Ownership::Pending;
                                    } else {
                                        self.run_ownership = Ownership::Foreign;
                                    }
                                }
                            }
                            None => {
                                let ended_run_id = match &self.run_state {
                                    RunState::Running(r) => Some(r.clone()),
                                    _ => None,
                                };
                                let was_ownership = self.run_ownership;
                                self.run_state = RunState::Idle;
                                self.run_ownership = Ownership::Unknown;
                                self.run_is_command = false;
                                self.server_compacting = false;
                                self.last_echo_crid = None;
                                self.replay_echo_matched_inflight = false;
                                self.pending_permissions.clear();
                                if !self.is_replaying {
                                    if was_ownership != Ownership::Own
                                        && !self.held_steers.is_empty()
                                    {
                                        let held = std::mem::take(&mut self.held_steers);
                                        for (t, c) in held.into_iter().rev() {
                                            self.local_queue.push_front((t, c));
                                        }
                                        effects.push(Effect::Notice(Notice::info(
                                            "held lines moved to queue",
                                        )));
                                    }

                                    let mut unconsumed = Vec::new();
                                    self.pending_steers.retain(|_mid, (text, run_id)| {
                                        if ended_run_id.as_ref() == Some(run_id) {
                                            unconsumed.push(text.clone());
                                            false
                                        } else {
                                            true
                                        }
                                    });
                                    unconsumed.sort();
                                    for steer_text in unconsumed {
                                        effects.push(Effect::Notice(Notice::warning(format!(
                                            "steer not consumed: {steer_text}"
                                        ))));
                                    }
                                    self.check_queued_prompts(effects);
                                }
                            }
                        }
                    }

                    if let Some(compacting) = honk_wire::compacting_state(u) {
                        self.server_compacting = compacting;
                    }
                }
            }
            honk_wire::method::REQUEST_RESOLVED => {
                let goose_req_id = frame.pointer("/params/requestId").unwrap_or(&Value::Null);
                self.pending_permissions
                    .retain(|p| p.goose_req_id != *goose_req_id);
                if !self.is_replaying {
                    let reason = frame
                        .pointer("/params/reason")
                        .and_then(Value::as_str)
                        .unwrap_or("resolved");
                    effects.push(Effect::Notice(Notice::info(format!(
                        "permission request resolved: {reason}"
                    ))));
                }
            }
            honk_wire::method::STEER_UNCONSUMED => {
                if !self.is_replaying
                    && let Some(mid) = frame.pointer("/params/messageId").and_then(Value::as_str)
                {
                    if let Some((text, _)) = self.pending_steers.remove(mid) {
                        effects.push(Effect::Notice(Notice::warning(format!(
                            "steer not consumed: {text}"
                        ))));
                    } else {
                        self.unconsumed_steer_ids.insert(mid.to_string());
                    }
                }
            }
            honk_wire::method::GAP => {
                if !self.is_replaying {
                    effects.push(Effect::Notice(Notice::warning(
                        "frame gap detected; transcript will reset at turn end",
                    )));
                }
            }
            honk_wire::method::EVICTED => {
                self.handle_disconnected(effects);
                effects.push(Effect::Reattach);
                effects.push(Effect::Notice(Notice::info(
                    "session evicted; re-attaching...",
                )));
            }
            honk_wire::method::NOTICE => {
                if !self.is_replaying {
                    let level = frame
                        .pointer("/params/level")
                        .and_then(Value::as_str)
                        .unwrap_or("info");
                    let msg = frame
                        .pointer("/params/message")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let notice = match level {
                        "warning" => Notice::warning(msg),
                        "error" => Notice::error(msg),
                        _ => Notice::info(msg),
                    };
                    effects.push(Effect::Notice(notice));
                }
            }
            "_honk/mcp_changed" => {
                if let Some(params) = frame.get("params") {
                    let origin = params
                        .get("origin")
                        .and_then(Value::as_str)
                        .unwrap_or("other");
                    if let Some(enabled_arr) = params.get("enabled").and_then(Value::as_array) {
                        let mut enabled: Vec<String> = enabled_arr
                            .iter()
                            .filter_map(|v| v.as_str().map(String::from))
                            .collect();
                        enabled.sort();
                        self.mcp_enabled = enabled;
                        self.mcp_available = true;
                    } else {
                        self.maybe_refresh_mcp(effects, false);
                    }

                    if let Some(change) = params.get("change").and_then(Value::as_str) {
                        if origin == "other" {
                            effects.push(Effect::Notice(Notice::info(format!(
                                "mcp: {change} (by another client)"
                            ))));
                        } else if origin == "agent" {
                            let text = match params.get("reason").and_then(Value::as_str) {
                                Some(reason) if !reason.is_empty() => {
                                    format!("mcp: {change} (by the agent: {reason})")
                                }
                                _ => format!("mcp: {change} (by the agent)"),
                            };
                            effects.push(Effect::Notice(Notice::info(text)));
                        }
                    }
                }
            }
            _ => {}
        }
    }

    fn handle_connected(&mut self, effects: &mut Vec<Effect>) {
        self.disconnected = false;
        self.mcp_available = true;
        if self.prompt_sent.is_some() {
            let req_id = self.allocate_id();
            let p = self.prompt_sent.as_mut().unwrap();
            p.req_id = req_id;

            let mut meta = json!({
                "honk": {
                    "client_req_id": p.crid
                }
            });
            if let Some(max_turns) = self.opts.max_turns {
                meta["goose"] = json!({ "maxTurns": max_turns });
            }

            let params = json!({
                "sessionId": self.session_id,
                "prompt": [{"type": "text", "text": p.text}],
                "_meta": meta
            });
            effects.push(Effect::Request {
                id: req_id,
                method: "session/prompt".into(),
                params,
            });
            effects.push(Effect::Notice(Notice::info(format!(
                "re-sent prompt (crid: {})",
                p.crid
            ))));
        }
    }

    fn handle_disconnected(&mut self, effects: &mut Vec<Effect>) {
        if !self.disconnected {
            self.disconnected = true;
            effects.push(Effect::Notice(Notice::info(
                "disconnected; reconnecting...",
            )));
        }
        self.run_state = RunState::Unknown;
        self.run_ownership = Ownership::Unknown;
        self.run_is_command = false;
        self.server_compacting = false;
        self.last_echo_crid = None;
        self.replay_echo_matched_inflight = false;
        self.is_replaying = true;
        self.pending_permissions.clear();
        for (_req_id, inflight) in self.pending_steer_reqs.drain() {
            effects.push(Effect::Notice(Notice::warning(format!(
                "steer may not have been delivered: {}",
                inflight.text
            ))));
        }
        let mut had_mutation = false;
        for (_req_id, req) in self.pending_mcp_reqs.drain() {
            if matches!(
                req,
                super::types::PendingMcpReq::Enable { .. }
                    | super::types::PendingMcpReq::Disable { .. }
            ) {
                had_mutation = true;
            }
        }
        if had_mutation {
            effects.push(Effect::Notice(Notice::warning(
                "mcp: change may or may not have applied; run /mcp to check",
            )));
        }
        let had_model_mutation = self.pending_model_reqs.values().any(|req| {
            matches!(
                req,
                super::types::PendingModelReq::Set { .. }
                    | super::types::PendingModelReq::SetProvider { .. }
            )
        });
        self.pending_model_reqs.clear();
        if had_model_mutation {
            effects.push(Effect::Notice(Notice::warning(
                "model: change may or may not have applied; reconnect to check",
            )));
        }
    }

    pub fn auto_refresh_mcp(&mut self) -> Option<Effect> {
        if !self.mcp_available {
            return None;
        }
        let req_id = self.allocate_id();
        self.pending_mcp_reqs.insert(
            req_id,
            super::types::PendingMcpReq::List { explicit: false },
        );
        Some(Effect::Request {
            id: req_id,
            method: "_honk/mcp/list".to_string(),
            params: json!({ "sessionId": self.session_id }),
        })
    }

    pub(crate) fn maybe_refresh_mcp(&mut self, effects: &mut Vec<Effect>, explicit: bool) {
        if !explicit && !self.mcp_available {
            return;
        }
        let req_id = self.allocate_id();
        self.pending_mcp_reqs
            .insert(req_id, super::types::PendingMcpReq::List { explicit });
        effects.push(Effect::Request {
            id: req_id,
            method: "_honk/mcp/list".to_string(),
            params: json!({ "sessionId": self.session_id }),
        });
    }

    fn handle_mcp_response(
        &mut self,
        req: super::types::PendingMcpReq,
        frame: &Value,
        effects: &mut Vec<Effect>,
    ) -> bool {
        if let Some(err) = frame.get("error") {
            let code = err.get("code").and_then(Value::as_i64).unwrap_or(0);
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("MCP error");

            if code == -32601 {
                self.mcp_available = false;
            }

            if code == -32002 {
                let queued_info = match &req {
                    super::types::PendingMcpReq::Enable { queued, .. }
                    | super::types::PendingMcpReq::Disable { queued, .. } => queued.clone(),
                    _ => None,
                };
                if let Some((raw_line, count)) = queued_info
                    && count < 3
                {
                    self.local_queue.push_front((raw_line, count + 1));
                    return true;
                }
            }

            let explicit = match req {
                super::types::PendingMcpReq::List { explicit } => explicit,
                super::types::PendingMcpReq::Enable { .. }
                | super::types::PendingMcpReq::Disable { .. } => true,
            };

            if explicit {
                effects.push(Effect::Notice(Notice::error(msg)));
            }
            return false;
        }

        let result = frame.get("result").unwrap_or(&Value::Null);

        if let Some(servers) = result.get("servers").and_then(Value::as_array) {
            let mut enabled: Vec<String> = servers
                .iter()
                .filter(|s| s.get("enabled").and_then(Value::as_bool).unwrap_or(false))
                .filter_map(|s| s.get("name").and_then(Value::as_str).map(String::from))
                .collect();
            enabled.sort();
            self.mcp_enabled = enabled;
            self.mcp_available = true;
        } else if let Some(enabled_arr) = result.get("enabled").and_then(Value::as_array) {
            let mut enabled: Vec<String> = enabled_arr
                .iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect();
            enabled.sort();
            self.mcp_enabled = enabled;
            self.mcp_available = true;
        }

        match req {
            super::types::PendingMcpReq::List { explicit } => {
                if explicit {
                    let text = format_mcp_list_block(result);
                    effects.push(Effect::Notice(Notice::info(text)));
                }
            }
            super::types::PendingMcpReq::Enable { .. } => {
                if let Some(results) = result.get("results").and_then(Value::as_array) {
                    for r in results {
                        let name = r.get("name").and_then(Value::as_str).unwrap_or("unknown");
                        let ok = r.get("ok").and_then(Value::as_bool).unwrap_or(false);
                        if ok {
                            let line =
                                if let Some(replaced) = r.get("replaced").and_then(Value::as_str) {
                                    format!("mcp: {name} on (replaced {replaced})")
                                } else if let Some(note) = r.get("note").and_then(Value::as_str) {
                                    format!("mcp: {name} on ({note})")
                                } else {
                                    format!("mcp: {name} on")
                                };
                            effects.push(Effect::Notice(Notice::info(line)));
                        } else {
                            let err = r.get("error").and_then(Value::as_str).unwrap_or("failed");
                            effects.push(Effect::Notice(Notice::error(format!(
                                "mcp: {name} failed: {err}"
                            ))));
                        }
                    }
                }
            }
            super::types::PendingMcpReq::Disable { .. } => {
                if let Some(results) = result.get("results").and_then(Value::as_array) {
                    for r in results {
                        let name = r.get("name").and_then(Value::as_str).unwrap_or("unknown");
                        let ok = r.get("ok").and_then(Value::as_bool).unwrap_or(false);
                        if ok {
                            let line = if let Some(note) = r.get("note").and_then(Value::as_str) {
                                format!("mcp: {name} off ({note})")
                            } else {
                                format!("mcp: {name} off")
                            };
                            effects.push(Effect::Notice(Notice::info(line)));
                        } else {
                            let err = r.get("error").and_then(Value::as_str).unwrap_or("failed");
                            effects.push(Effect::Notice(Notice::error(format!(
                                "mcp: {name} failed: {err}"
                            ))));
                        }
                    }
                }
            }
        }
        false
    }

    fn handle_model_response(
        &mut self,
        req: super::types::PendingModelReq,
        frame: &Value,
        effects: &mut Vec<Effect>,
    ) -> bool {
        match req {
            super::types::PendingModelReq::List { silent } => {
                if let Some(err) = frame.get("error") {
                    if !silent {
                        let msg = err
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("model error");
                        effects.push(Effect::Notice(Notice::error(msg)));
                    }
                    return false;
                }

                let result = frame.get("result").unwrap_or(&Value::Null);
                let provider = result
                    .get("provider")
                    .and_then(Value::as_str)
                    .map(String::from)
                    .or_else(|| self.provider.clone());
                if let Some(ref p) = provider {
                    self.provider = Some(p.clone());
                }
                let current = result
                    .get("current")
                    .and_then(Value::as_str)
                    .map(String::from)
                    .or_else(|| self.model().map(String::from));
                if let Some(ref c) = current {
                    self.model = Some(c.clone());
                }
                let warning = result
                    .get("warning")
                    .and_then(Value::as_str)
                    .map(String::from);
                let models: Vec<super::types::ModelItem> = result
                    .get("models")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|m| {
                                let id = m.get("id").and_then(Value::as_str)?.to_string();
                                let name = m
                                    .get("name")
                                    .and_then(Value::as_str)
                                    .unwrap_or(&id)
                                    .to_string();
                                let source = m
                                    .get("source")
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_string();
                                let provider =
                                    m.get("provider").and_then(Value::as_str).map(String::from);
                                Some(super::types::ModelItem {
                                    id,
                                    name,
                                    source,
                                    provider,
                                })
                            })
                            .collect()
                    })
                    .unwrap_or_default();

                self.models_listed = true;
                self.listed_models = models.clone();
                self.listed_model_ids = models.iter().map(|m| m.id.clone()).collect();
                self.recompute_known_model_ids();

                if !silent {
                    if let Some(ref w) = warning {
                        effects.push(Effect::Notice(Notice::warning(w.clone())));
                    }

                    effects.push(Effect::ModelList {
                        provider,
                        current,
                        models,
                        warning,
                    });
                }
                false
            }
            super::types::PendingModelReq::SetProvider {
                provider,
                then_model,
                queued,
                record_recent,
            } => {
                if let Some(err) = frame.get("error") {
                    self.pending_model_chain = None;
                    let code = err.get("code").and_then(Value::as_i64).unwrap_or(0);
                    let msg = err
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("provider error");

                    let is_busy = code == -32002
                        && err.pointer("/data/honk").and_then(Value::as_str) == Some("busy");

                    if is_busy
                        && let Some((raw_line, count)) = queued
                        && count < 3
                    {
                        self.local_queue.push_front((raw_line, count + 1));
                        return true;
                    }

                    effects.push(Effect::Notice(Notice::error(format!(
                        "provider switch to {provider} failed: {msg}"
                    ))));
                    self.request_model_list_silent(effects);
                    return false;
                }

                let result = frame.get("result").unwrap_or(&Value::Null);
                self.update_model_state(result, true, effects);

                let req_id = self.allocate_id();
                self.pending_model_reqs.insert(
                    req_id,
                    super::types::PendingModelReq::Set {
                        model: then_model.clone(),
                        queued,
                        record_recent,
                        after_provider: Some(provider),
                    },
                );
                effects.push(Effect::Request {
                    id: req_id,
                    method: "session/set_config_option".to_string(),
                    params: json!({
                        "sessionId": self.session_id,
                        "configId": "model",
                        "value": then_model,
                    }),
                });
                false
            }
            super::types::PendingModelReq::Set {
                model,
                queued,
                record_recent,
                after_provider,
            } => {
                if let Some(err) = frame.get("error") {
                    self.pending_model_chain = None;
                    let code = err.get("code").and_then(Value::as_i64).unwrap_or(0);
                    let msg = err
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("model error");

                    let is_busy = code == -32002
                        && err.pointer("/data/honk").and_then(Value::as_str) == Some("busy");

                    if is_busy
                        && let Some((raw_line, count)) = queued
                        && count < 3
                    {
                        self.local_queue.push_front((raw_line, count + 1));
                        return true;
                    }

                    let notice_text = if let Some(ref prov) = after_provider {
                        let cur_prov = self.provider.as_deref().unwrap_or(prov.as_str());
                        let cur_model = self.model.as_deref().unwrap_or("unknown");
                        format!(
                            "model switch to {model} failed after provider switch to {cur_prov}; session is now on {cur_prov}/{cur_model}"
                        )
                    } else {
                        msg.to_string()
                    };
                    effects.push(Effect::Notice(Notice::error(notice_text)));
                    self.request_model_list_silent(effects);
                    if after_provider.is_some() {
                        // Do not flush prompts queued during switch; keep them queued
                        return true;
                    }
                    return false;
                }

                let result = frame.get("result").unwrap_or(&Value::Null);
                self.update_model_state(result, true, effects);
                effects.push(Effect::ModelChanged(model.clone()));
                // If honkd's model list has been received, enforce recents hygiene by only
                // recording models present in the known list (typos not recorded).
                // Before a list reply arrives (or if honkd is too old to support _honk/model/list),
                // record any successful model set so valid models aren't dropped.
                let should_record =
                    record_recent && (self.known_model_ids.contains(&model) || !self.models_listed);
                if should_record {
                    effects.push(Effect::RecordRecentModel(model));
                }

                false
            }
        }
    }
}

fn format_mcp_list_block(result: &Value) -> String {
    let mut lines = Vec::new();

    if let Some(servers) = result.get("servers").and_then(Value::as_array) {
        for s in servers {
            let name = s.get("name").and_then(Value::as_str).unwrap_or("");
            let supported = s.get("supported").and_then(Value::as_bool).unwrap_or(true);
            let reason = s.get("reason").and_then(Value::as_str);

            if !supported {
                lines.push(format!(
                    "n/a {} — {}",
                    name,
                    reason.unwrap_or("unsupported")
                ));
            } else {
                let enabled = s.get("enabled").and_then(Value::as_bool).unwrap_or(false);
                let state = if enabled { "on" } else { "off" };
                let mut line = format!("{state} {name}");
                let confirm = s.get("confirm").and_then(Value::as_bool).unwrap_or(false);
                if confirm {
                    line.push_str(" !");
                }
                let conflict = s.get("conflict").and_then(Value::as_bool).unwrap_or(false);
                if conflict {
                    line.push_str(" (conflict)");
                }
                let from_project = s
                    .get("source")
                    .and_then(Value::as_str)
                    .is_some_and(|src| src.starts_with("project:"));
                if from_project {
                    line.push_str(" (project)");
                }
                lines.push(line);
            }
        }
    }

    if let Some(other) = result.get("other").and_then(Value::as_array) {
        let keys: Vec<&str> = other
            .iter()
            .filter_map(|o| o.get("key").and_then(Value::as_str))
            .collect();
        if !keys.is_empty() {
            lines.push(format!("other: {}", keys.join(", ")));
        }
    }

    lines.push(
        "/mcp enable <name> · /mcp enable <name>! for servers marked ! · /mcp disable <name>"
            .to_string(),
    );
    lines.join("\n")
}
