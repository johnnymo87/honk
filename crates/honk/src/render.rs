//! Terminal renderer for honk tail sessions.
//!
//! Handles streaming updates, tool progress/completion, user prompt echoes,
//! per-entry UTC timestamps, turn-end markers, and delta/rebuild reconciliation
//! across resets.
//!
//! When `text_only` is true, only agent message text chunks (`agent_message_chunk` /
//! `BlockKey::Text`) are emitted. User messages (`> ...`), tool calls (`▸ ...`),
//! tool status marks (` ✓`/` ✗`), thoughts, timestamps, turn-end markers, and
//! transcript rebuild markers (`\n[honk: transcript rebuilt]\n`) are suppressed.
//! This produces the turn text returned in export except for step breaks: export
//! puts a blank line between assistant messages (honk-iks), while text-only
//! output streams their chunks with nothing between them.

use honk_wire::BlockKey;
use serde_json::Value;
use std::collections::HashMap;
use std::io::{self, Write};

const MAX_ERROR_MSG_CHARS: usize = 120;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum RenderKey {
    Block(BlockKey),
    /// Primary turn-end marker keyed by the turn's starting user message id
    /// (or `"_initial"` if assistant frames arrived before any user prompt).
    TurnEnd(String),
    /// Follow-up error marker when `_honk/turn_error` arrives after
    /// `activeRunId: null` already emitted `TurnEnd(turn_id)`.
    TurnError(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum TurnEndKind {
    Text,
    ToolOnly,
    ThinkingOnly,
    Empty,
    Error { kind: String, message: String },
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct TurnTracker {
    turn_id: Option<String>,
    turn_start_ts: Option<i64>,
    in_turn: bool,
    has_assistant_activity: bool,
    has_tool: bool,
    after_tool_text: bool,
    after_tool_thought: bool,
    last_ts: Option<i64>,
    run_active: bool,
    ended: bool,
    error_emitted_for_last_turn: bool,
}

impl TurnTracker {
    fn reset_activity(&mut self) {
        self.has_assistant_activity = false;
        self.has_tool = false;
        self.after_tool_text = false;
        self.after_tool_thought = false;
    }

    fn current_turn_id(&self) -> String {
        self.turn_id
            .clone()
            .unwrap_or_else(|| "_initial".to_string())
    }

    fn classify_non_error(&self) -> TurnEndKind {
        if self.after_tool_text {
            TurnEndKind::Text
        } else if self.after_tool_thought {
            TurnEndKind::ThinkingOnly
        } else if self.has_tool {
            TurnEndKind::ToolOnly
        } else {
            TurnEndKind::Empty
        }
    }

    fn start_turn(&mut self, turn_id: Option<&str>, ts: Option<i64>) {
        if !self.in_turn || self.ended {
            self.reset_activity();
            self.turn_id = turn_id.map(str::to_string);
            self.turn_start_ts = ts;
        } else {
            if self.turn_id.is_none()
                && let Some(id) = turn_id
            {
                self.turn_id = Some(id.to_string());
            }
            if self.turn_start_ts.is_none() {
                self.turn_start_ts = ts;
            }
        }
        self.in_turn = true;
        self.ended = false;
        self.error_emitted_for_last_turn = false;
        if let Some(t) = ts {
            self.last_ts = Some(t);
        }
    }

    fn mark_ended(&mut self, is_error: bool) {
        self.ended = true;
        self.in_turn = false;
        self.reset_activity();
        if is_error {
            self.error_emitted_for_last_turn = true;
        }
    }
}

/// Converts days since 1970-01-01 to `(year, month, day)` in the proleptic
/// Gregorian calendar (Howard Hinnant's civil-from-days algorithm).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = y + i64::from(m <= 2);
    (y, m as u32, d as u32)
}

/// Formats Unix seconds as `[YYYY-MM-DD HH:MM:SSZ]`.
pub fn format_utc_timestamp(unix_secs: i64) -> String {
    let days = unix_secs.div_euclid(86_400);
    let secs_of_day = unix_secs.rem_euclid(86_400);
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;
    let (year, month, day) = civil_from_days(days);
    format!("[{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}Z]")
}

fn ts_prefix(ts: Option<i64>) -> String {
    match ts {
        Some(t) => format!("{} ", format_utc_timestamp(t)),
        None => String::new(),
    }
}

/// Strips a leading `[YYYY-MM-DD HH:MM:SSZ] ` prefix if present.
/// Used during reset reconciliation so a 1s timestamp skew between live
/// `honk.ts` and export `goose.created` does not falsely trigger a rebuild marker.
fn strip_timestamp_prefix(s: &str) -> &str {
    let b = s.as_bytes();
    if b.len() >= 23
        && b[0] == b'['
        && b[5] == b'-'
        && b[8] == b'-'
        && b[11] == b' '
        && b[14] == b':'
        && b[17] == b':'
        && b[20] == b'Z'
        && b[21] == b']'
        && b[22] == b' '
        && b[1..5].iter().all(u8::is_ascii_digit)
        && b[6..8].iter().all(u8::is_ascii_digit)
        && b[9..11].iter().all(u8::is_ascii_digit)
        && b[12..14].iter().all(u8::is_ascii_digit)
        && b[15..17].iter().all(u8::is_ascii_digit)
        && b[18..20].iter().all(u8::is_ascii_digit)
    {
        &s[23..]
    } else {
        s
    }
}

fn compact_error_message(message: &str) -> String {
    let first = message
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("");
    if first.chars().count() > MAX_ERROR_MSG_CHARS {
        let truncated: String = first.chars().take(MAX_ERROR_MSG_CHARS).collect();
        format!("{truncated}…")
    } else {
        first.to_string()
    }
}

fn format_turn_end_line(kind: &TurnEndKind, ts: Option<i64>) -> String {
    let prefix = ts_prefix(ts);
    match kind {
        TurnEndKind::Text => format!("{prefix}[turn end: text]\n"),
        TurnEndKind::ToolOnly => format!("{prefix}[turn end: tool-only]\n"),
        TurnEndKind::ThinkingOnly => format!("{prefix}[turn end: thinking-only]\n"),
        TurnEndKind::Empty => format!("{prefix}[turn end: empty]\n"),
        TurnEndKind::Error { kind, message } => {
            let compact = compact_error_message(message);
            let k = if kind.is_empty() {
                "unknown"
            } else {
                kind.as_str()
            };
            if compact.is_empty() {
                format!("{prefix}[turn end: error ({k})]\n")
            } else {
                format!("{prefix}[turn end: error ({k}): {compact}]\n")
            }
        }
    }
}

fn format_turn_error_addon_line(kind: &str, message: &str, ts: Option<i64>) -> String {
    let prefix = ts_prefix(ts);
    let compact = compact_error_message(message);
    let k = if kind.is_empty() { "unknown" } else { kind };
    if compact.is_empty() {
        format!("{prefix}[turn error ({k})]\n")
    } else {
        format!("{prefix}[turn error ({k}): {compact}]\n")
    }
}

fn format_user_line(text: &str, ts: Option<i64>) -> String {
    let prefix = ts_prefix(ts);
    if text.ends_with('\n') {
        format!("{prefix}> {text}")
    } else {
        format!("{prefix}> {text}\n")
    }
}

fn format_tool_line(title: &str, status: Option<&str>, ts: Option<i64>) -> String {
    let prefix = ts_prefix(ts);
    match status {
        Some("completed" | "success") => format!("{prefix}▸ {title} ✓\n"),
        Some("failed" | "error") => format!("{prefix}▸ {title} ✗\n"),
        _ => format!("{prefix}▸ {title}"),
    }
}

pub struct Renderer {
    pub text_only: bool,
    pub thoughts: bool,
    printed: HashMap<RenderKey, String>,
    is_resetting: bool,
    resets: u32,
    shadow: HashMap<RenderKey, String>,
    shadow_order: Vec<RenderKey>,
    tool_titles: HashMap<String, String>,
    tool_statuses: HashMap<String, String>,
    tool_timestamps: HashMap<String, i64>,
    shadow_tool_titles: HashMap<String, String>,
    shadow_tool_statuses: HashMap<String, String>,
    shadow_tool_timestamps: HashMap<String, i64>,
    live_user_raw: HashMap<String, String>,
    shadow_user_raw: HashMap<String, String>,
    shadow_user_timestamps: HashMap<String, i64>,
    user_line_open: bool,
    open_user_id: Option<String>,
    rebuild_marker_printed: bool,
    at_line_start: bool,
    turn: TurnTracker,
    shadow_turn: TurnTracker,
}

impl Renderer {
    pub fn new(text_only: bool, thoughts: bool) -> Self {
        Self {
            text_only,
            thoughts,
            printed: HashMap::new(),
            is_resetting: false,
            resets: 0,
            shadow: HashMap::new(),
            shadow_order: Vec::new(),
            tool_titles: HashMap::new(),
            tool_statuses: HashMap::new(),
            tool_timestamps: HashMap::new(),
            shadow_tool_titles: HashMap::new(),
            shadow_tool_statuses: HashMap::new(),
            shadow_tool_timestamps: HashMap::new(),
            live_user_raw: HashMap::new(),
            shadow_user_raw: HashMap::new(),
            shadow_user_timestamps: HashMap::new(),
            user_line_open: false,
            open_user_id: None,
            rebuild_marker_printed: false,
            at_line_start: true,
            turn: TurnTracker::default(),
            shadow_turn: TurnTracker::default(),
        }
    }

    fn write_bytes<W: Write>(&mut self, out: &mut W, bytes: &[u8]) -> io::Result<()> {
        if !bytes.is_empty() {
            out.write_all(bytes)?;
            self.at_line_start = bytes.ends_with(b"\n");
        }
        Ok(())
    }

    fn ensure_newline<W: Write>(&mut self, out: &mut W) -> io::Result<()> {
        if !self.at_line_start {
            self.write_bytes(out, b"\n")?;
        }
        Ok(())
    }

    fn close_user_line<W: Write>(&mut self, out: &mut W) -> io::Result<()> {
        if self.user_line_open {
            self.write_bytes(out, b"\n")?;
            out.flush()?;
            if let Some(id) = self.open_user_id.take() {
                self.printed
                    .entry(RenderKey::Block(BlockKey::User(id)))
                    .or_default()
                    .push('\n');
            }
            self.user_line_open = false;
        }
        Ok(())
    }

    pub fn flush_open_line<W: Write>(&mut self, out: &mut W) -> io::Result<()> {
        self.close_user_line(out)
    }

    pub fn reset_count(&self) -> u32 {
        self.resets
    }

    fn emit_marker<W: Write>(
        &mut self,
        key: RenderKey,
        line: String,
        out: &mut W,
    ) -> io::Result<()> {
        if self.text_only {
            return Ok(());
        }
        if self.is_resetting {
            if !self.shadow_order.contains(&key) {
                self.shadow_order.push(key.clone());
            }
            self.shadow.insert(key, line);
        } else {
            self.close_user_line(out)?;
            self.ensure_newline(out)?;
            self.write_bytes(out, line.as_bytes())?;
            out.flush()?;
            self.printed.insert(key, line);
        }
        Ok(())
    }

    fn emit_turn_end<W: Write>(
        &mut self,
        turn_id: String,
        kind: TurnEndKind,
        ts: Option<i64>,
        out: &mut W,
    ) -> io::Result<()> {
        let line = format_turn_end_line(&kind, ts);
        self.emit_marker(RenderKey::TurnEnd(turn_id), line, out)
    }

    fn emit_turn_error_addon<W: Write>(
        &mut self,
        turn_id: String,
        kind: &str,
        message: &str,
        ts: Option<i64>,
        out: &mut W,
    ) -> io::Result<()> {
        let line = format_turn_error_addon_line(kind, message, ts);
        self.emit_marker(RenderKey::TurnError(turn_id), line, out)
    }

    fn active_tracker_mut(&mut self) -> &mut TurnTracker {
        if self.is_resetting {
            &mut self.shadow_turn
        } else {
            &mut self.turn
        }
    }

    fn handle_replay_done_turn_state<W: Write>(
        &mut self,
        frame: &Value,
        out: &mut W,
    ) -> io::Result<()> {
        if self.text_only {
            return Ok(());
        }
        let running = frame.pointer("/params/running").and_then(Value::as_bool);
        if running != Some(false) {
            return Ok(());
        }
        let last_error = frame.pointer("/params/lastError").filter(|v| v.is_object());

        let to_emit = {
            let tracker = self.active_tracker_mut();
            tracker.run_active = false;
            if tracker.in_turn && !tracker.ended {
                let tid = tracker.current_turn_id();
                // Only attribute lastError to this turn if no error was emitted yet
                // and lastError.at is not older than the turn's start timestamp
                // (1s slack for clock/rounding skew).
                let matching_error = last_error.filter(|err| {
                    if tracker.error_emitted_for_last_turn {
                        return false;
                    }
                    match (err.get("at").and_then(Value::as_i64), tracker.turn_start_ts) {
                        (Some(err_at), Some(start_ts)) => err_at + 1 >= start_ts,
                        _ => true,
                    }
                });
                if let Some(err) = matching_error {
                    let kind = err
                        .get("kind")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown")
                        .to_string();
                    let message = err
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let ts = err.get("at").and_then(Value::as_i64).or(tracker.last_ts);
                    tracker.mark_ended(true);
                    Some((tid, TurnEndKind::Error { kind, message }, ts))
                } else {
                    let kind = tracker.classify_non_error();
                    let ts = tracker.last_ts;
                    tracker.mark_ended(false);
                    Some((tid, kind, ts))
                }
            } else {
                None
            }
        };

        if let Some((tid, kind, ts)) = to_emit {
            self.emit_turn_end(tid, kind, ts, out)?;
        }
        Ok(())
    }

    pub fn handle_frame<W: Write>(&mut self, frame: &Value, out: &mut W) -> io::Result<()> {
        let method = frame.get("method").and_then(Value::as_str);
        match method {
            Some(honk_wire::method::RESET) => {
                self.is_resetting = true;
                self.resets += 1;
                self.shadow.clear();
                self.shadow_order.clear();
                self.shadow_tool_titles.clear();
                self.shadow_tool_statuses.clear();
                self.shadow_tool_timestamps.clear();
                self.shadow_user_raw.clear();
                self.shadow_user_timestamps.clear();
                self.live_user_raw.clear();
                self.user_line_open = false;
                self.open_user_id = None;
                self.rebuild_marker_printed = false;
                self.shadow_turn = TurnTracker::default();
                Ok(())
            }
            Some(honk_wire::method::REPLAY_DONE) => {
                if !self.is_resetting {
                    self.handle_replay_done_turn_state(frame, out)?;
                    return Ok(());
                }
                self.handle_replay_done_turn_state(frame, out)?;
                let order = std::mem::take(&mut self.shadow_order);
                let shadow_map = std::mem::take(&mut self.shadow);
                for key in &order {
                    let shadow_str = shadow_map.get(key).map(|s| s.as_str()).unwrap_or("");
                    match self.printed.get(key).cloned() {
                        None => {
                            if !self.text_only && shadow_str.starts_with('[') {
                                self.ensure_newline(out)?;
                            }
                            self.write_bytes(out, shadow_str.as_bytes())?;
                            self.printed.insert(key.clone(), shadow_str.to_string());
                        }
                        Some(printed_str) => {
                            let (shadow_cmp, printed_cmp, is_user) = match key {
                                RenderKey::Block(BlockKey::User(_)) => (
                                    shadow_str.trim_end_matches('\n'),
                                    printed_str.trim_end_matches('\n'),
                                    true,
                                ),
                                _ => (shadow_str, printed_str.as_str(), false),
                            };

                            let shadow_body = strip_timestamp_prefix(shadow_cmp);
                            let printed_body = strip_timestamp_prefix(printed_cmp);

                            if let Some(suffix) = shadow_body.strip_prefix(printed_body) {
                                if !suffix.is_empty() {
                                    self.write_bytes(out, suffix.as_bytes())?;
                                    if is_user {
                                        self.write_bytes(out, b"\n")?;
                                    }
                                }
                                self.printed.insert(key.clone(), shadow_str.to_string());
                            } else if let RenderKey::TurnEnd(tid) = key
                                && self
                                    .printed
                                    .contains_key(&RenderKey::TurnError(tid.clone()))
                                && shadow_body.starts_with("[turn end: error")
                            {
                                // Live stream emitted [turn end: <kind>] + [turn error (...)]
                                // (real goose order: activeRunId:null then _honk/turn_error);
                                // export replay collapsed them into [turn end: error (...)].
                                // Both turn-end and error were already printed — no rebuild.
                            } else {
                                if !self.text_only && !self.rebuild_marker_printed {
                                    self.write_bytes(out, b"\n[honk: transcript rebuilt]\n")?;
                                    self.rebuild_marker_printed = true;
                                }
                                self.write_bytes(out, shadow_str.as_bytes())?;
                                self.printed.insert(key.clone(), shadow_str.to_string());
                            }
                        }
                    }
                }
                out.flush()?;
                self.is_resetting = false;
                self.shadow.clear();
                self.shadow_tool_titles.clear();
                self.shadow_tool_statuses.clear();
                self.shadow_tool_timestamps.clear();
                self.shadow_user_raw.clear();
                self.shadow_user_timestamps.clear();
                self.turn = std::mem::take(&mut self.shadow_turn);
                Ok(())
            }
            Some(honk_wire::method::TURN_ERROR) => {
                if self.text_only {
                    return Ok(());
                }
                let kind = frame
                    .pointer("/params/kind")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .to_string();
                let message = frame
                    .pointer("/params/message")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let ts = honk_wire::frame_timestamp(frame);
                enum ErrorAction {
                    Primary(String, Option<i64>),
                    Addon(String, Option<i64>),
                    Skip,
                }
                let action = {
                    let tracker = self.active_tracker_mut();
                    let t = ts.or(tracker.last_ts);
                    let tid = tracker.current_turn_id();
                    tracker.run_active = false;
                    if tracker.error_emitted_for_last_turn {
                        ErrorAction::Skip
                    } else if tracker.ended {
                        tracker.error_emitted_for_last_turn = true;
                        ErrorAction::Addon(tid, t)
                    } else {
                        tracker.mark_ended(true);
                        ErrorAction::Primary(tid, t)
                    }
                };
                match action {
                    ErrorAction::Primary(tid, effective_ts) => {
                        self.emit_turn_end(
                            tid,
                            TurnEndKind::Error { kind, message },
                            effective_ts,
                            out,
                        )?;
                    }
                    ErrorAction::Addon(tid, effective_ts) => {
                        self.emit_turn_error_addon(tid, &kind, &message, effective_ts, out)?;
                    }
                    ErrorAction::Skip => {}
                }
                Ok(())
            }
            Some("session/update") => {
                let Some(u) = frame.pointer("/params/update") else {
                    return Ok(());
                };
                let frame_ts = honk_wire::frame_timestamp(frame);

                // Handle activeRunId transitions for turn-end markers.
                if let Some(rs) = honk_wire::run_state(u) {
                    match rs {
                        Some(_run_id) => {
                            let tracker = self.active_tracker_mut();
                            tracker.start_turn(None, frame_ts);
                            tracker.run_active = true;
                        }
                        None => {
                            let to_emit = {
                                let tracker = self.active_tracker_mut();
                                tracker.run_active = false;
                                if let Some(t) = frame_ts {
                                    tracker.last_ts = Some(t);
                                }
                                if tracker.in_turn && !tracker.ended {
                                    let tid = tracker.current_turn_id();
                                    let kind = tracker.classify_non_error();
                                    let ts = frame_ts.or(tracker.last_ts);
                                    tracker.mark_ended(false);
                                    Some((tid, kind, ts))
                                } else {
                                    None
                                }
                            };
                            if let Some((tid, kind, ts)) = to_emit {
                                self.emit_turn_end(tid, kind, ts, out)?;
                            }
                        }
                    }
                    return Ok(());
                }

                let Some(key) = honk_wire::block_key(u) else {
                    return Ok(());
                };

                // Update turn state BEFORE filtering out thoughts so a thinking-only
                // turn is still classified as thinking-only when --thoughts is false.
                if !self.text_only {
                    match &key {
                        BlockKey::User(id) => {
                            let is_steer = honk_wire::is_steer_update(u);
                            if !is_steer {
                                let implicit_end = {
                                    let tracker = self.active_tracker_mut();
                                    if tracker.run_active {
                                        // Mid-run user chunk (live steer): do not split the turn.
                                        None
                                    } else if tracker.has_assistant_activity && !tracker.ended {
                                        let tid = tracker.current_turn_id();
                                        let kind = tracker.classify_non_error();
                                        let ts = tracker.last_ts;
                                        tracker.mark_ended(false);
                                        Some((tid, kind, ts))
                                    } else {
                                        None
                                    }
                                };
                                if let Some((tid, kind, ts)) = implicit_end {
                                    self.emit_turn_end(tid, kind, ts, out)?;
                                }
                                let tracker = self.active_tracker_mut();
                                if !tracker.run_active {
                                    tracker.start_turn(Some(id), frame_ts);
                                }
                            }
                        }
                        BlockKey::Text(_) => {
                            let tracker = self.active_tracker_mut();
                            tracker.start_turn(None, frame_ts);
                            tracker.has_assistant_activity = true;
                            if honk_wire::text_of(u).is_some_and(|t| !t.trim().is_empty()) {
                                tracker.after_tool_text = true;
                            }
                        }
                        BlockKey::Thought(_) => {
                            let tracker = self.active_tracker_mut();
                            tracker.start_turn(None, frame_ts);
                            tracker.has_assistant_activity = true;
                            if honk_wire::text_of(u).is_some_and(|t| !t.trim().is_empty()) {
                                tracker.after_tool_thought = true;
                            }
                        }
                        BlockKey::Tool(_) => {
                            let tracker = self.active_tracker_mut();
                            tracker.start_turn(None, frame_ts);
                            tracker.has_assistant_activity = true;
                            tracker.has_tool = true;
                            tracker.after_tool_text = false;
                            tracker.after_tool_thought = false;
                        }
                        BlockKey::Notice(_) => {}
                    }
                }

                // Close open user line if block is not the same user block
                if !self.is_resetting {
                    let is_same_user_block = match &key {
                        BlockKey::User(id) => self.open_user_id.as_deref() == Some(id),
                        _ => false,
                    };
                    if self.user_line_open && !is_same_user_block {
                        self.close_user_line(out)?;
                    }
                }

                // Filter blocks based on flags
                match &key {
                    BlockKey::Text(_) => {}
                    BlockKey::Thought(_) => {
                        if !self.thoughts || self.text_only {
                            return Ok(());
                        }
                    }
                    BlockKey::User(_) | BlockKey::Tool(_) => {
                        if self.text_only {
                            return Ok(());
                        }
                    }
                    BlockKey::Notice(_) => {}
                }

                if self.is_resetting {
                    self.apply_shadow(&key, u, frame_ts);
                } else {
                    self.apply_live(&key, u, frame_ts, out)?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn apply_shadow(&mut self, key: &BlockKey, u: &Value, frame_ts: Option<i64>) {
        let rkey = RenderKey::Block(key.clone());
        if !self.shadow_order.contains(&rkey) {
            self.shadow_order.push(rkey.clone());
        }
        match key {
            BlockKey::Text(_) | BlockKey::Thought(_) => {
                if let Some(t) = honk_wire::text_of(u) {
                    let entry = self.shadow.entry(rkey).or_default();
                    if entry.is_empty()
                        && !self.text_only
                        && let Some(ts) = frame_ts
                    {
                        entry.push_str(&ts_prefix(Some(ts)));
                        if matches!(key, BlockKey::Thought(_)) {
                            entry.push_str("[thought] ");
                        }
                    }
                    entry.push_str(t);
                }
            }
            BlockKey::User(id) => {
                if let Some(ts) = frame_ts {
                    self.shadow_user_timestamps.entry(id.clone()).or_insert(ts);
                }
                if let Some(t) = honk_wire::text_of(u) {
                    let raw = self.shadow_user_raw.entry(id.clone()).or_default();
                    raw.push_str(t);
                    let ts = self.shadow_user_timestamps.get(id).copied();
                    let user_str = format_user_line(raw, ts);
                    self.shadow.insert(rkey, user_str);
                }
            }
            BlockKey::Tool(id) => {
                if let Some(ts) = frame_ts {
                    self.shadow_tool_timestamps.entry(id.clone()).or_insert(ts);
                }
                if let Some(title) = u.get("title").and_then(Value::as_str) {
                    self.shadow_tool_titles
                        .insert(id.clone(), title.to_string());
                }
                if let Some(status) = u.get("status").and_then(Value::as_str) {
                    self.shadow_tool_statuses
                        .insert(id.clone(), status.to_string());
                }
                let title = self
                    .shadow_tool_titles
                    .get(id)
                    .map(|s| s.as_str())
                    .unwrap_or("");
                let status = self.shadow_tool_statuses.get(id).map(|s| s.as_str());
                let ts = self.shadow_tool_timestamps.get(id).copied();
                let tool_str = format_tool_line(title, status, ts);
                self.shadow.insert(rkey, tool_str);
            }
            BlockKey::Notice(_) => {}
        }
    }

    fn apply_live<W: Write>(
        &mut self,
        key: &BlockKey,
        u: &Value,
        frame_ts: Option<i64>,
        out: &mut W,
    ) -> io::Result<()> {
        let rkey = RenderKey::Block(key.clone());
        match key {
            BlockKey::Text(_) | BlockKey::Thought(_) => {
                if let Some(t) = honk_wire::text_of(u) {
                    let is_first = self.printed.get(&rkey).is_none_or(String::is_empty);
                    if is_first
                        && !self.text_only
                        && let Some(ts) = frame_ts
                    {
                        self.ensure_newline(out)?;
                        let mut prefix = ts_prefix(Some(ts));
                        if matches!(key, BlockKey::Thought(_)) {
                            prefix.push_str("[thought] ");
                        }
                        self.write_bytes(out, prefix.as_bytes())?;
                        self.printed
                            .entry(rkey.clone())
                            .or_default()
                            .push_str(&prefix);
                    }
                    self.write_bytes(out, t.as_bytes())?;
                    out.flush()?;
                    self.printed.entry(rkey).or_default().push_str(t);
                }
            }
            BlockKey::User(id) => {
                if let Some(t) = honk_wire::text_of(u) {
                    let is_first = self.live_user_raw.get(id).is_none_or(String::is_empty);
                    if is_first {
                        if frame_ts.is_some() {
                            self.ensure_newline(out)?;
                        }
                        let prefix = format!("{}> ", ts_prefix(frame_ts));
                        self.write_bytes(out, prefix.as_bytes())?;
                        self.printed
                            .entry(rkey.clone())
                            .or_default()
                            .push_str(&prefix);
                    }
                    self.write_bytes(out, t.as_bytes())?;
                    out.flush()?;
                    self.live_user_raw
                        .entry(id.clone())
                        .or_default()
                        .push_str(t);
                    self.printed.entry(rkey).or_default().push_str(t);
                    self.user_line_open = !t.ends_with('\n');
                    self.open_user_id = if self.user_line_open {
                        Some(id.clone())
                    } else {
                        None
                    };
                }
            }
            BlockKey::Tool(id) => {
                if let Some(ts) = frame_ts {
                    self.tool_timestamps.entry(id.clone()).or_insert(ts);
                }
                if let Some(title) = u.get("title").and_then(Value::as_str) {
                    self.tool_titles.insert(id.clone(), title.to_string());
                }
                if let Some(status) = u.get("status").and_then(Value::as_str) {
                    self.tool_statuses.insert(id.clone(), status.to_string());
                }
                let title = self.tool_titles.get(id).map(|s| s.as_str()).unwrap_or("");
                let status = self.tool_statuses.get(id).map(|s| s.as_str());
                let ts = self.tool_timestamps.get(id).copied();
                let target_str = format_tool_line(title, status, ts);
                let existing = self.printed.get(&rkey).cloned().unwrap_or_default();
                if existing.is_empty() && ts.is_some() {
                    self.ensure_newline(out)?;
                }
                if target_str.starts_with(existing.as_str()) {
                    let suffix = &target_str[existing.len()..];
                    if !suffix.is_empty() {
                        self.write_bytes(out, suffix.as_bytes())?;
                        out.flush()?;
                    }
                    self.printed.insert(rkey, target_str);
                } else {
                    self.write_bytes(out, target_str.as_bytes())?;
                    out.flush()?;
                    self.printed.insert(rkey, target_str);
                }
            }
            BlockKey::Notice(_) => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn make_update_frame(session_update: &str, content: Value, extra: Option<Value>) -> Value {
        let mut update = json!({
            "sessionUpdate": session_update,
        });
        if let Some(c) = content.as_object() {
            for (k, v) in c {
                update[k] = v.clone();
            }
        }
        if let Some(e) = extra.and_then(|v| v.as_object().cloned()) {
            for (k, v) in e {
                update[k] = v;
            }
        }
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "s1",
                "update": update,
            }
        })
    }

    fn with_created(mut frame: Value, created: i64) -> Value {
        frame["params"]["update"]["_meta"] = json!({
            "goose": { "created": created }
        });
        frame
    }

    fn with_honk_ts(mut frame: Value, ts: i64) -> Value {
        frame["params"]["_meta"] = json!({
            "honk": { "epoch": 1, "seq": 1, "ts": ts }
        });
        frame
    }

    fn make_text_frame(msg_id: &str, text: &str) -> Value {
        make_update_frame(
            "agent_message_chunk",
            json!({
                "messageId": msg_id,
                "content": { "type": "text", "text": text },
            }),
            None,
        )
    }

    fn make_thought_frame(msg_id: &str, text: &str) -> Value {
        make_update_frame(
            "agent_thought_chunk",
            json!({
                "messageId": msg_id,
                "content": { "type": "text", "text": text },
            }),
            None,
        )
    }

    fn make_user_frame(msg_id: &str, text: &str) -> Value {
        make_update_frame(
            "user_message_chunk",
            json!({
                "messageId": msg_id,
                "content": { "type": "text", "text": text },
            }),
            None,
        )
    }

    fn make_tool_call_frame(tool_id: &str, title: &str) -> Value {
        make_update_frame(
            "tool_call",
            json!({
                "toolCallId": tool_id,
                "title": title,
            }),
            None,
        )
    }

    fn make_tool_update_frame(tool_id: &str, status: &str) -> Value {
        make_update_frame(
            "tool_call_update",
            json!({
                "toolCallId": tool_id,
                "status": status,
            }),
            None,
        )
    }

    fn make_run_state_frame(run_id: Option<&str>, ts: Option<i64>) -> Value {
        let mut frame = make_update_frame(
            "session_info_update",
            json!({}),
            Some(json!({
                "_meta": {
                    "goose": {
                        "activeRunId": run_id,
                    }
                }
            })),
        );
        if let Some(t) = ts {
            frame = with_honk_ts(frame, t);
        }
        frame
    }

    fn make_turn_error_frame(kind: &str, message: &str, at: i64) -> Value {
        json!({
            "jsonrpc": "2.0",
            "method": "_honk/turn_error",
            "params": {
                "sessionId": "s1",
                "kind": kind,
                "message": message,
                "at": at,
            }
        })
    }

    fn make_reset_frame() -> Value {
        json!({
            "jsonrpc": "2.0",
            "method": "_honk/reset",
            "params": {
                "sessionId": "s1",
                "epoch": 2,
            }
        })
    }

    fn make_replay_done_frame() -> Value {
        json!({
            "jsonrpc": "2.0",
            "method": "_honk/replay_done",
            "params": {
                "sessionId": "s1",
                "epoch": 2,
                "seq": 10,
            }
        })
    }

    fn make_replay_done_with_state(running: bool, last_error: Value) -> Value {
        json!({
            "jsonrpc": "2.0",
            "method": "_honk/replay_done",
            "params": {
                "sessionId": "s1",
                "epoch": 2,
                "seq": 10,
                "running": running,
                "lastError": last_error,
            }
        })
    }

    #[test]
    fn test_format_utc_timestamp() {
        assert_eq!(format_utc_timestamp(0), "[1970-01-01 00:00:00Z]");
        assert_eq!(
            format_utc_timestamp(1_709_208_000),
            "[2024-02-29 12:00:00Z]"
        );
        // 2026-11-30 21:23:07Z = 1796073787
        assert_eq!(
            format_utc_timestamp(1_796_073_787),
            "[2026-11-30 21:23:07Z]"
        );
    }

    #[test]
    fn test_streaming() {
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();

        r.handle_frame(&make_text_frame("m1", "Hello "), &mut out)
            .unwrap();
        r.handle_frame(&make_text_frame("m1", "world!"), &mut out)
            .unwrap();

        assert_eq!(String::from_utf8(out).unwrap(), "Hello world!");
    }

    #[test]
    fn test_suffix_after_reset() {
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();

        // 1. Live streaming
        r.handle_frame(&make_text_frame("m1", "Hello "), &mut out)
            .unwrap();
        assert_eq!(String::from_utf8(out.clone()).unwrap(), "Hello ");

        // 2. Reset arrives
        r.handle_frame(&make_reset_frame(), &mut out).unwrap();

        // 3. Replay with longer text
        r.handle_frame(&make_text_frame("m1", "Hello world!"), &mut out)
            .unwrap();

        // While resetting, nothing new should be emitted yet
        assert_eq!(String::from_utf8(out.clone()).unwrap(), "Hello ");

        // 4. Replay done
        r.handle_frame(&make_replay_done_frame(), &mut out).unwrap();

        // Only suffix "world!" should be emitted
        assert_eq!(String::from_utf8(out).unwrap(), "Hello world!");
    }

    #[test]
    fn test_identical_replay_prints_nothing() {
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();

        // 1. Live streaming
        r.handle_frame(&make_text_frame("m1", "Hello world!"), &mut out)
            .unwrap();
        assert_eq!(String::from_utf8(out.clone()).unwrap(), "Hello world!");

        // 2. Reset and replay identical content
        r.handle_frame(&make_reset_frame(), &mut out).unwrap();
        r.handle_frame(&make_text_frame("m1", "Hello world!"), &mut out)
            .unwrap();
        r.handle_frame(&make_replay_done_frame(), &mut out).unwrap();

        // Total output is still identical - nothing printed on replay
        assert_eq!(String::from_utf8(out).unwrap(), "Hello world!");
    }

    #[test]
    fn test_divergent_replay_prints_marker_once() {
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();

        // 1. Live streaming two blocks
        r.handle_frame(&make_text_frame("m1", "Hello "), &mut out)
            .unwrap();
        r.handle_frame(&make_text_frame("m2", "there"), &mut out)
            .unwrap();
        assert_eq!(String::from_utf8(out.clone()).unwrap(), "Hello there");

        // 2. Reset and replay completely different content
        r.handle_frame(&make_reset_frame(), &mut out).unwrap();
        r.handle_frame(&make_text_frame("m1", "Goodbye "), &mut out)
            .unwrap();
        r.handle_frame(&make_text_frame("m2", "friends"), &mut out)
            .unwrap();
        r.handle_frame(&make_replay_done_frame(), &mut out).unwrap();

        let s = String::from_utf8(out).unwrap();
        let marker = "\n[honk: transcript rebuilt]\n";
        let marker_count = s.matches(marker).count();
        assert_eq!(
            marker_count, 1,
            "rebuilt marker should be printed exactly once"
        );
        assert!(s.ends_with("Goodbye friends"));
    }

    #[test]
    fn test_tool_check_cross_and_user_lines() {
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();

        // User line
        r.handle_frame(&make_user_frame("u1", "list files"), &mut out)
            .unwrap();
        assert_eq!(String::from_utf8(out.clone()).unwrap(), "> list files");

        // Tool call 1: completes (closes user line with newline)
        r.handle_frame(&make_tool_call_frame("t1", "shell: ls"), &mut out)
            .unwrap();
        assert_eq!(
            String::from_utf8(out.clone()).unwrap(),
            "> list files\n▸ shell: ls"
        );

        r.handle_frame(&make_tool_update_frame("t1", "completed"), &mut out)
            .unwrap();
        assert_eq!(
            String::from_utf8(out.clone()).unwrap(),
            "> list files\n▸ shell: ls ✓\n"
        );

        // Tool call 2: fails
        r.handle_frame(&make_tool_call_frame("t2", "shell: cat missing"), &mut out)
            .unwrap();
        assert_eq!(
            String::from_utf8(out.clone()).unwrap(),
            "> list files\n▸ shell: ls ✓\n▸ shell: cat missing"
        );

        r.handle_frame(&make_tool_update_frame("t2", "failed"), &mut out)
            .unwrap();
        assert_eq!(
            String::from_utf8(out.clone()).unwrap(),
            "> list files\n▸ shell: ls ✓\n▸ shell: cat missing ✗\n"
        );
    }

    #[test]
    fn test_text_only_mode() {
        let mut r = Renderer::new(true, false);
        let mut out = Vec::new();

        let t = 1_796_073_780;
        // User line, tool calls, text, run end, and turn error with timestamps
        r.handle_frame(
            &with_created(make_user_frame("u1", "list files"), t),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_run_state_frame(Some("r1"), Some(t)), &mut out)
            .unwrap();
        r.handle_frame(
            &with_created(make_tool_call_frame("t1", "shell: ls"), t + 1),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_tool_update_frame("t1", "completed"), &mut out)
            .unwrap();
        r.handle_frame(
            &with_created(make_text_frame("m1", "Here is the result."), t + 2),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_run_state_frame(None, Some(t + 3)), &mut out)
            .unwrap();
        r.handle_frame(&make_turn_error_frame("network", "reset", t + 4), &mut out)
            .unwrap();

        // Divergent reset
        r.handle_frame(&make_reset_frame(), &mut out).unwrap();
        r.handle_frame(
            &with_created(make_text_frame("m1", "Rebuilt result."), t + 5),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_replay_done_with_state(false, Value::Null), &mut out)
            .unwrap();

        let s = String::from_utf8(out).unwrap();
        // In text_only mode, no user line (>), no tool line (▸), no checkmark (✓),
        // no timestamps, no turn-end markers, no rebuild marker
        assert!(!s.contains('>'));
        assert!(!s.contains('▸'));
        assert!(!s.contains('✓'));
        assert!(!s.contains("[turn end:"));
        assert!(!s.contains("2026-"));
        assert!(!s.contains("[honk: transcript rebuilt]"));
        assert_eq!(s, "Here is the result.Rebuilt result.");
    }

    #[test]
    fn test_thoughts_flag() {
        let thought_frame = make_thought_frame("th1", "thinking deep");

        // thoughts disabled: should output nothing
        let mut r1 = Renderer::new(false, false);
        let mut out1 = Vec::new();
        r1.handle_frame(&thought_frame, &mut out1).unwrap();
        assert_eq!(String::from_utf8(out1).unwrap(), "");

        // thoughts enabled: should output thought text
        let mut r2 = Renderer::new(false, true);
        let mut out2 = Vec::new();
        r2.handle_frame(&thought_frame, &mut out2).unwrap();
        assert_eq!(String::from_utf8(out2).unwrap(), "thinking deep");
    }

    #[test]
    fn test_chunked_user_message_does_not_duplicate() {
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();

        r.handle_frame(&make_user_frame("u1", "hello "), &mut out)
            .unwrap();
        r.handle_frame(&make_user_frame("u1", "world"), &mut out)
            .unwrap();
        // Agent message closes the user line block
        r.handle_frame(&make_text_frame("m1", "reply"), &mut out)
            .unwrap();

        assert_eq!(String::from_utf8(out).unwrap(), "> hello world\nreply");
    }

    #[test]
    fn test_user_line_cleared_on_reset() {
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();

        r.handle_frame(&make_user_frame("u1", "hello"), &mut out)
            .unwrap();
        r.handle_frame(&make_reset_frame(), &mut out).unwrap();
        r.handle_frame(&make_user_frame("u1", "hello world"), &mut out)
            .unwrap();
        r.handle_frame(&make_replay_done_frame(), &mut out).unwrap();

        assert_eq!(String::from_utf8(out).unwrap(), "> hello world\n");
    }

    #[test]
    fn test_timestamps_and_turn_end_text() {
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();
        let t = 1_796_073_780; // 2026-11-30 21:23:00Z

        r.handle_frame(
            &with_honk_ts(make_user_frame("u1", "check status"), t),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_run_state_frame(Some("r1"), Some(t)), &mut out)
            .unwrap();
        r.handle_frame(
            &with_created(make_tool_call_frame("t1", "shell · ls"), t + 1),
            &mut out,
        )
        .unwrap();
        r.handle_frame(
            &with_honk_ts(make_tool_update_frame("t1", "completed"), t + 2),
            &mut out,
        )
        .unwrap();
        r.handle_frame(
            &with_created(make_text_frame("m1", "All "), t + 3),
            &mut out,
        )
        .unwrap();
        r.handle_frame(
            &with_created(make_text_frame("m1", "good."), t + 3),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_run_state_frame(None, Some(t + 4)), &mut out)
            .unwrap();

        assert_eq!(
            String::from_utf8(out).unwrap(),
            "[2026-11-30 21:23:00Z] > check status\n\
             [2026-11-30 21:23:01Z] ▸ shell · ls ✓\n\
             [2026-11-30 21:23:03Z] All good.\n\
             [2026-11-30 21:23:04Z] [turn end: text]\n"
        );
    }

    #[test]
    fn test_turn_end_tool_only() {
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();
        let t = 1_796_073_780;

        r.handle_frame(&with_created(make_user_frame("u1", "run"), t), &mut out)
            .unwrap();
        r.handle_frame(&make_run_state_frame(Some("r1"), Some(t)), &mut out)
            .unwrap();
        r.handle_frame(
            &with_created(make_tool_call_frame("t1", "shell · ls"), t + 1),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_tool_update_frame("t1", "completed"), &mut out)
            .unwrap();
        r.handle_frame(&make_run_state_frame(None, Some(t + 2)), &mut out)
            .unwrap();

        assert_eq!(
            String::from_utf8(out).unwrap(),
            "[2026-11-30 21:23:00Z] > run\n\
             [2026-11-30 21:23:01Z] ▸ shell · ls ✓\n\
             [2026-11-30 21:23:02Z] [turn end: tool-only]\n"
        );
    }

    #[test]
    fn test_turn_end_thinking_only_even_without_thoughts_flag() {
        // Wisetail shape: tools followed by trailing thinking-only message,
        // rendered with --thoughts=false.
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();
        let t = 1_796_073_780;

        r.handle_frame(&with_created(make_user_frame("u1", "work"), t), &mut out)
            .unwrap();
        r.handle_frame(&make_run_state_frame(Some("r1"), Some(t)), &mut out)
            .unwrap();
        r.handle_frame(
            &with_created(make_tool_call_frame("t1", "shell · check"), t + 1),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_tool_update_frame("t1", "completed"), &mut out)
            .unwrap();
        r.handle_frame(
            &with_created(make_thought_frame("th1", "silent reasoning"), t + 7),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_run_state_frame(None, Some(t + 7)), &mut out)
            .unwrap();

        assert_eq!(
            String::from_utf8(out).unwrap(),
            "[2026-11-30 21:23:00Z] > work\n\
             [2026-11-30 21:23:01Z] ▸ shell · check ✓\n\
             [2026-11-30 21:23:07Z] [turn end: thinking-only]\n"
        );
    }

    #[test]
    fn test_turn_end_empty() {
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();
        let t = 1_796_073_780;

        r.handle_frame(&with_created(make_user_frame("u1", "hello"), t), &mut out)
            .unwrap();
        r.handle_frame(&make_run_state_frame(Some("r1"), Some(t)), &mut out)
            .unwrap();
        r.handle_frame(&with_created(make_text_frame("m1", "   "), t + 1), &mut out)
            .unwrap();
        r.handle_frame(&make_run_state_frame(None, Some(t + 2)), &mut out)
            .unwrap();

        assert_eq!(
            String::from_utf8(out).unwrap(),
            "[2026-11-30 21:23:00Z] > hello\n\
             [2026-11-30 21:23:01Z]    \n\
             [2026-11-30 21:23:02Z] [turn end: empty]\n"
        );
    }

    #[test]
    fn test_turn_end_error_live_and_replay_done() {
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();
        let t = 1_796_073_780;

        r.handle_frame(&with_created(make_user_frame("u1", "go"), t), &mut out)
            .unwrap();
        r.handle_frame(&make_run_state_frame(Some("r1"), Some(t)), &mut out)
            .unwrap();
        r.handle_frame(
            &make_turn_error_frame("network", "Could not connect\nPlease retry", t + 5),
            &mut out,
        )
        .unwrap();
        // Subsequent activeRunId: null must not emit a duplicate turn-end marker.
        r.handle_frame(&make_run_state_frame(None, Some(t + 5)), &mut out)
            .unwrap();

        assert_eq!(
            String::from_utf8(out).unwrap(),
            "[2026-11-30 21:23:00Z] > go\n\
             [2026-11-30 21:23:05Z] [turn end: error (network): Could not connect]\n"
        );

        // Export-rebuilt replay with lastError on _honk/replay_done (no _honk/turn_error frame)
        let mut r2 = Renderer::new(false, false);
        let mut out2 = Vec::new();
        r2.handle_frame(&with_created(make_user_frame("u1", "go"), t), &mut out2)
            .unwrap();
        r2.handle_frame(
            &make_replay_done_with_state(
                false,
                json!({ "kind": "provider", "message": "HTTP 503", "at": t + 6 }),
            ),
            &mut out2,
        )
        .unwrap();

        assert_eq!(
            String::from_utf8(out2).unwrap(),
            "[2026-11-30 21:23:00Z] > go\n\
             [2026-11-30 21:23:06Z] [turn end: error (provider): HTTP 503]\n"
        );
    }

    #[test]
    fn test_export_replay_without_active_run_marks_each_turn_and_respects_running() {
        let t = 1_796_073_780;

        // Idle export-rebuilt session: 2 turns, no activeRunId frames.
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();
        r.handle_frame(&with_created(make_user_frame("u1", "first"), t), &mut out)
            .unwrap();
        r.handle_frame(
            &with_created(make_text_frame("m1", "done 1"), t + 1),
            &mut out,
        )
        .unwrap();
        r.handle_frame(
            &with_created(make_user_frame("u2", "second"), t + 10),
            &mut out,
        )
        .unwrap();
        r.handle_frame(
            &with_created(make_tool_call_frame("tc1", "shell · date"), t + 11),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_tool_update_frame("tc1", "completed"), &mut out)
            .unwrap();
        r.handle_frame(&make_replay_done_with_state(false, Value::Null), &mut out)
            .unwrap();

        assert_eq!(
            String::from_utf8(out).unwrap(),
            "[2026-11-30 21:23:00Z] > first\n\
             [2026-11-30 21:23:01Z] done 1\n\
             [2026-11-30 21:23:01Z] [turn end: text]\n\
             [2026-11-30 21:23:10Z] > second\n\
             [2026-11-30 21:23:11Z] ▸ shell · date ✓\n\
             [2026-11-30 21:23:11Z] [turn end: tool-only]\n"
        );

        // Running session at replay_done: no turn-end marker for the in-flight turn.
        let mut r_run = Renderer::new(false, false);
        let mut out_run = Vec::new();
        r_run
            .handle_frame(
                &with_created(make_user_frame("u1", "working"), t),
                &mut out_run,
            )
            .unwrap();
        r_run
            .handle_frame(
                &with_created(make_tool_call_frame("tc1", "shell · sleep"), t + 1),
                &mut out_run,
            )
            .unwrap();
        r_run
            .handle_frame(
                &make_replay_done_with_state(true, Value::Null),
                &mut out_run,
            )
            .unwrap();

        let s = String::from_utf8(out_run).unwrap();
        assert!(
            !s.contains("[turn end:"),
            "running turn must not show turn end: {s}"
        );
    }

    #[test]
    fn test_reset_deduplicates_turn_end_and_tolerates_timestamp_skew() {
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();
        let t = 1_796_073_780;

        // Live turn with honk.ts = t
        r.handle_frame(&with_honk_ts(make_user_frame("u1", "hi"), t), &mut out)
            .unwrap();
        r.handle_frame(&make_run_state_frame(Some("r1"), Some(t)), &mut out)
            .unwrap();
        r.handle_frame(
            &with_created(make_text_frame("m1", "hello"), t + 1),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_run_state_frame(None, Some(t + 2)), &mut out)
            .unwrap();

        let before = String::from_utf8(out.clone()).unwrap();

        // Reset + export replay where user message has created = t + 1 (1s skew)
        r.handle_frame(&make_reset_frame(), &mut out).unwrap();
        r.handle_frame(&with_created(make_user_frame("u1", "hi"), t + 1), &mut out)
            .unwrap();
        r.handle_frame(
            &with_created(make_text_frame("m1", "hello"), t + 1),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_replay_done_with_state(false, Value::Null), &mut out)
            .unwrap();

        let after = String::from_utf8(out).unwrap();
        assert_eq!(
            after, before,
            "reset replay must not duplicate output or rebuild marker"
        );
        assert_eq!(after.matches("[turn end: text]").count(), 1);
    }

    #[test]
    fn test_null_before_turn_error_emits_addon_and_survives_reset() {
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();
        let t = 1_796_073_780;

        // Real goose order: activeRunId: null arrives BEFORE _honk/turn_error.
        r.handle_frame(&with_honk_ts(make_user_frame("u1", "run"), t), &mut out)
            .unwrap();
        r.handle_frame(&make_run_state_frame(Some("r1"), Some(t)), &mut out)
            .unwrap();
        r.handle_frame(
            &with_created(make_tool_call_frame("tc1", "shell · ls"), t + 1),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_tool_update_frame("tc1", "completed"), &mut out)
            .unwrap();
        r.handle_frame(&make_run_state_frame(None, Some(t + 2)), &mut out)
            .unwrap();
        r.handle_frame(
            &make_turn_error_frame("network", "connection reset", t + 2),
            &mut out,
        )
        .unwrap();

        let live = String::from_utf8(out.clone()).unwrap();
        assert_eq!(
            live,
            "[2026-11-30 21:23:00Z] > run\n\
             [2026-11-30 21:23:01Z] ▸ shell · ls ✓\n\
             [2026-11-30 21:23:02Z] [turn end: tool-only]\n\
             [2026-11-30 21:23:02Z] [turn error (network): connection reset]\n"
        );
        assert_eq!(
            live.matches("[turn end:").count(),
            1,
            "must not emit two [turn end: ...] lines"
        );

        // Export rebuild reset after the failed turn (no activeRunId, no _honk/turn_error,
        // only replay_done.lastError): must NOT print [honk: transcript rebuilt] or duplicate.
        r.handle_frame(&make_reset_frame(), &mut out).unwrap();
        r.handle_frame(&with_created(make_user_frame("u1", "run"), t), &mut out)
            .unwrap();
        r.handle_frame(
            &with_created(make_tool_call_frame("tc1", "shell · ls"), t + 1),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_tool_update_frame("tc1", "completed"), &mut out)
            .unwrap();
        r.handle_frame(
            &make_replay_done_with_state(
                false,
                json!({ "kind": "network", "message": "connection reset", "at": t + 2 }),
            ),
            &mut out,
        )
        .unwrap();

        let after_reset = String::from_utf8(out).unwrap();
        assert_eq!(
            after_reset, live,
            "export rebuild after failed turn must not emit rebuild marker or duplicates"
        );
    }

    #[test]
    fn test_steered_turn_survives_export_reset_without_splitting() {
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();
        let t = 1_796_073_780;

        // Live turn with a mid-run steer
        r.handle_frame(&with_honk_ts(make_user_frame("u1", "start"), t), &mut out)
            .unwrap();
        r.handle_frame(&make_run_state_frame(Some("r1"), Some(t)), &mut out)
            .unwrap();
        r.handle_frame(
            &with_created(make_tool_call_frame("tc1", "shell · step1"), t + 1),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_tool_update_frame("tc1", "completed"), &mut out)
            .unwrap();
        // Steer arrives while run_active is true
        r.handle_frame(
            &with_honk_ts(make_user_frame("u_steer", "adjust"), t + 2),
            &mut out,
        )
        .unwrap();
        r.handle_frame(
            &with_created(make_text_frame("m1", "done"), t + 3),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_run_state_frame(None, Some(t + 4)), &mut out)
            .unwrap();

        let live = String::from_utf8(out.clone()).unwrap();
        assert_eq!(live.matches("[turn end:").count(), 1);
        assert!(live.ends_with("[2026-11-30 21:23:04Z] [turn end: text]\n"));

        // Reset + export replay where steer carries _meta.goose.steer = true
        let mut steer_export = with_created(make_user_frame("u_steer", "adjust"), t + 2);
        steer_export["params"]["update"]["_meta"]["goose"]["steer"] = json!(true);

        r.handle_frame(&make_reset_frame(), &mut out).unwrap();
        r.handle_frame(&with_created(make_user_frame("u1", "start"), t), &mut out)
            .unwrap();
        r.handle_frame(
            &with_created(make_tool_call_frame("tc1", "shell · step1"), t + 1),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_tool_update_frame("tc1", "completed"), &mut out)
            .unwrap();
        r.handle_frame(&steer_export, &mut out).unwrap();
        r.handle_frame(
            &with_created(make_text_frame("m1", "done"), t + 3),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_replay_done_with_state(false, Value::Null), &mut out)
            .unwrap();

        let after_reset = String::from_utf8(out).unwrap();
        assert_eq!(
            after_reset, live,
            "export rebuild of steered turn must not split turn or emit rebuild marker"
        );
    }

    #[test]
    fn test_attach_between_prompt_and_active_run_does_not_emit_empty_turn_end() {
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();
        let t = 1_796_073_780;

        // Prompt echoed, honkd reports running: true (inflight) before activeRunId arrives
        r.handle_frame(&with_honk_ts(make_user_frame("u1", "go"), t), &mut out)
            .unwrap();
        r.handle_frame(&make_replay_done_with_state(true, Value::Null), &mut out)
            .unwrap();

        let mid = String::from_utf8(out.clone()).unwrap();
        assert!(
            !mid.contains("[turn end:"),
            "inflight prompt before activeRunId must not emit [turn end: empty]: {mid}"
        );

        // Now run starts and finishes cleanly
        r.handle_frame(&make_run_state_frame(Some("r1"), Some(t + 1)), &mut out)
            .unwrap();
        r.handle_frame(&with_created(make_text_frame("m1", "ok"), t + 2), &mut out)
            .unwrap();
        r.handle_frame(&make_run_state_frame(None, Some(t + 3)), &mut out)
            .unwrap();

        let done = String::from_utf8(out).unwrap();
        assert_eq!(done.matches("[turn end:").count(), 1);
        assert!(done.ends_with("[2026-11-30 21:23:03Z] [turn end: text]\n"));
    }

    #[test]
    fn test_stale_last_error_not_attributed_to_later_turn() {
        let mut r = Renderer::new(false, false);
        let mut out = Vec::new();
        let t = 1_796_073_780;

        // Turn A failed at t+2
        r.handle_frame(&with_honk_ts(make_user_frame("u1", "turn A"), t), &mut out)
            .unwrap();
        r.handle_frame(&make_run_state_frame(Some("r1"), Some(t)), &mut out)
            .unwrap();
        r.handle_frame(
            &make_turn_error_frame("network", "old failure", t + 2),
            &mut out,
        )
        .unwrap();

        // Turn B ran later (t+100) and ended cleanly via activeRunId: null,
        // while honkd still returned Turn A's stale lastError on replay_done.
        r.handle_frame(
            &with_honk_ts(make_user_frame("u2", "turn B"), t + 100),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_run_state_frame(Some("r2"), Some(t + 100)), &mut out)
            .unwrap();
        r.handle_frame(
            &with_created(make_text_frame("m2", "fine"), t + 101),
            &mut out,
        )
        .unwrap();
        r.handle_frame(&make_run_state_frame(None, Some(t + 102)), &mut out)
            .unwrap();
        r.handle_frame(
            &make_replay_done_with_state(
                false,
                json!({ "kind": "network", "message": "old failure", "at": t + 2 }),
            ),
            &mut out,
        )
        .unwrap();

        let s = String::from_utf8(out).unwrap();
        assert_eq!(
            s.matches("old failure").count(),
            1,
            "stale lastError must not be re-emitted on Turn B: {s}"
        );
        assert!(s.ends_with("[2026-11-30 21:24:42Z] [turn end: text]\n"));

        // Also test export-rebuilt case (no activeRunId frames) where Turn B started at t+100
        // and stale lastError.at is t+2 (< t+100).
        let mut r2 = Renderer::new(false, false);
        let mut out2 = Vec::new();
        r2.handle_frame(
            &with_created(make_user_frame("u2", "turn B"), t + 100),
            &mut out2,
        )
        .unwrap();
        r2.handle_frame(
            &with_created(make_text_frame("m2", "fine"), t + 101),
            &mut out2,
        )
        .unwrap();
        r2.handle_frame(
            &make_replay_done_with_state(
                false,
                json!({ "kind": "network", "message": "old failure", "at": t + 2 }),
            ),
            &mut out2,
        )
        .unwrap();
        let s2 = String::from_utf8(out2).unwrap();
        assert!(
            !s2.contains("old failure"),
            "stale lastError older than turn start must not be pinned on Turn B: {s2}"
        );
        assert!(s2.ends_with("[turn end: text]\n"));
    }
}
