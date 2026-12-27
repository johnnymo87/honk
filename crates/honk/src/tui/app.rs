use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use edtui::EditorMode;
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Position, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::Line;
use ratatui::widgets::Paragraph;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::chat::driver::{ConnectionState, HistoryLoadKind, StateSnapshot, UiCommand, UiEvent};
use crate::chat::types::Notice;
use crate::tui::activity;
use crate::tui::clipboard::{
    self, ClipboardBackend, ClipboardDone, CopyTransport, CopyWorker, OpenTransport,
};
use crate::tui::composer;
use crate::tui::copy_picker::{CopyPicker, CopyPickerOutcome};
use crate::tui::hyperlink::{HyperlinkBackend, LinkEntry, LinkOverlay};
use crate::tui::keys::{Action, configure_key_handler, resolve};
use crate::tui::model_picker::{ModelPicker, PickerOutcome};
use crate::tui::status::StatusBar;
use crate::tui::transcript::{Transcript, Viewport};
use honk_wire::quote::{Empty, Pick, QuoteReply, QuoteReq};

/// Transcript rows kept visible above a maximized composer.
const MAXIMIZED_TRANSCRIPT_ROWS: u16 = 3;

const HISTORY_BANNER_IDLE: &str =
    "─── ↑ older history available (scroll up / gg to load more, :load-all for all) ───";
const HISTORY_BANNER_LOADING: &str = "─── ⟳ loading older history… ───";

/// Blank columns left and right of everything honk chat draws, as in opencode's session
/// view (`paddingLeft={2} paddingRight={2}` around both transcript and prompt).
const SIDE_PADDING: u16 = 2;

/// Narrowest content width the padding may leave; below it the full width is used.
const MIN_PADDED_CONTENT_WIDTH: u16 = 20;

/// The frame area minus the side padding: transcript, status bar, composer and command
/// line all lay out (and wrap) within it.
fn content_area(area: Rect) -> Rect {
    if area.width < MIN_PADDED_CONTENT_WIDTH + 2 * SIDE_PADDING {
        return area;
    }
    Rect {
        x: area.x + SIDE_PADDING,
        width: area.width - 2 * SIDE_PADDING,
        ..area
    }
}

/// If `line` is the local command `name` (e.g. `/yank`, `quote`), its argument (possibly empty).
/// Mirrors how honk chat recognizes commands: trimmed, and `//text` is a literal.
fn local_command<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    let t = line.trim();
    if t.starts_with("//") {
        return None;
    }
    if t == name {
        return Some("");
    }
    t.strip_prefix(name)
        .filter(|rest| rest.starts_with(' '))
        .map(str::trim)
}

/// If `text` is a `/quote` command (single-line or multi-line with notes on subsequent lines),
/// returns everything after `/quote` (preserving a leading `\n` so line 2+ is parsed as notes).
fn parse_slash_quote(text: &str) -> Option<&str> {
    let t = text.trim();
    if t.starts_with("//") {
        return None;
    }
    if t == "/quote" {
        return Some("");
    }
    t.strip_prefix("/quote")
        .filter(|rest| rest.starts_with(' ') || rest.starts_with('\n') || rest.starts_with('\r'))
}

/// Splits the first line of `/quote`'s argument at a standalone `--` token into
/// `(cmd_part, has_dash, inline_notes)`.
fn split_quote_dash(first_line: &str) -> (&str, bool, Option<&str>) {
    let trimmed = first_line.trim();
    if trimmed == "--" {
        return ("", true, None);
    }
    if let Some(after) = trimmed.strip_prefix("-- ") {
        let after = after.trim();
        return ("", true, (!after.is_empty()).then_some(after));
    }
    if let Some((before, after)) = trimmed.split_once(" -- ") {
        let after = after.trim();
        return (before.trim(), true, (!after.is_empty()).then_some(after));
    }
    if let Some(before) = trimmed.strip_suffix(" --") {
        return (before.trim(), true, None);
    }
    (trimmed, false, None)
}

pub struct App {
    pub session_id: String,
    pub session_title: Option<String>,
    pub cwd: Option<String>,
    pub transcript: Transcript,
    pub viewport: Viewport,
    pub composer: edtui::EditorState,
    pub event_handler: edtui::EditorEventHandler,
    pub history: Vec<String>,
    pub history_index: Option<usize>,
    pub history_stash: String,
    pub command_line: Option<String>,
    pub model_picker: Option<ModelPicker>,
    pub copy_picker: Option<CopyPicker>,
    pub state_snapshot: Option<StateSnapshot>,
    pub pending_prefix: Option<char>,
    pub should_quit: bool,
    pub exit_code: Option<i32>,
    pub fatal_error: Option<String>,
    pub cmd_tx: mpsc::UnboundedSender<UiCommand>,
    pub last_transcript_area: Rect,
    pub pending_dump: bool,
    pub history_has_more: bool,
    pub history_before: Option<String>,
    pub history_loading: bool,
    pub pending_dump_older_frames: Option<Vec<Value>>,
    dump_loading: bool,
    /// First visible visual row of the composer (see `tui::composer`).
    pub composer_scroll: usize,
    /// When set, the directory to store/load recent models in.
    pub recent_dir: Option<PathBuf>,
    /// `zm`: the composer takes most of the screen (see `/quote`).
    pub composer_maximized: bool,
    /// When the current busy stretch began (see `tui::activity`).
    pub activity_clock: activity::Clock,
    /// Spinner animates (off with `HONK_NO_ANIM=1`).
    pub animate: bool,
    /// The activity indicator text as last drawn, to redraw only when it changes.
    drawn_activity: Option<String>,
    /// Where `/quote` runs: honkd's `_honk/quote`, which picks and trims.
    pub trim_backend: TrimBackend,
    /// The `/quote` in flight, if any.
    pub trim: Option<PendingTrim>,
    trim_seq: u64,
    trim_tx: mpsc::UnboundedSender<TrimDone>,
    pub trim_rx: Option<mpsc::UnboundedReceiver<TrimDone>>,
    /// Last elapsed second drawn in the status bar, so the tick only redraws when it changes.
    trim_drawn_secs: Option<u64>,
    /// Assistant message id of the newest reply covered by the last `/quote` in this view,
    /// used by `:quote more`.
    pub last_quote_id: Option<String>,
    /// True when the newest reply of the last `/quote` was still in progress (streaming), so
    /// `:quote more` re-includes that turn via `inclusive: true` to pick up the rest of it.
    pub last_quote_in_progress: bool,
    /// True when a `/quote` succeeded in this view without honkd returning `lastReplyId`
    /// (deploy skew against an older honkd).
    last_quote_missing_id: bool,
    /// Screen-space OSC 8 hyperlink overlay populated during `draw` and read by
    /// `HyperlinkBackend`.
    pub link_overlay: LinkOverlay,
    /// Shared queue of yanks produced by `edtui`'s custom clipboard hook.
    composer_yanks: composer::YankQueue,
    /// Runtime clipboard & URL-opener backend (`gclpr`/`pbcopy`/OSC 52).
    pub clipboard_backend: ClipboardBackend,
    clipboard_worker: Option<CopyWorker>,
    clipboard_seq: u64,
    clipboard_tx: mpsc::UnboundedSender<ClipboardDone>,
    pub clipboard_rx: Option<mpsc::UnboundedReceiver<ClipboardDone>>,
    /// Captures OSC 52 output in unit tests instead of leaking escape codes to stdout.
    #[cfg(test)]
    pub(crate) osc52_buf: Vec<u8>,
    /// Captures URLs passed to `open_url` in unit tests.
    #[cfg(test)]
    pub(crate) opened_urls: Vec<String>,
}

/// Parsed target of a `/quote` or `:quote` command before resolving `more` against
/// `last_quote_id`.
enum QuotePick {
    Normal(Pick),
    More,
}

/// Where `/quote` goes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum TrimBackend {
    /// Nowhere: `/quote` says so.
    #[default]
    None,
    /// honkd's `_honk/quote`, on a connection of its own.
    Honkd { url: String, secret: String },
    /// Tests: record the request; the test answers it with `on_trim_done`.
    #[cfg(test)]
    Record,
}

/// A `/quote` in flight: what it asked, and how to stop it.
pub struct PendingTrim {
    pub seq: u64,
    pub started: std::time::Instant,
    pub req: QuoteReq,
    /// The untrimmed form of the same pick (`/quote full 5`), for notices.
    pub full: String,
    /// True for `:quote more` / `/quote more`: append to the end of the composer without
    /// touching existing content.
    pub append: bool,
    /// The composer text when it was asked: if it is still that when the answer comes, the
    /// quote goes above it with the cursor at the top, as an immediate quote would.
    draft: String,
    /// Notes sent with this request, restored into the composer if cancelled or failed.
    restore_notes: Option<String>,
    abort: Option<tokio::task::AbortHandle>,
}

/// honkd's answer to a `/quote`, or why there is none.
#[derive(Debug)]
pub struct TrimDone {
    pub seq: u64,
    pub result: Result<QuoteReply, String>,
}

/// How long honk waits for honkd's answer. A long span takes several model calls (90 s
/// each, four at a time), so this is generous; Ctrl-C cancels sooner.
const QUOTE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15 * 60);

/// Asks honkd's `_honk/quote` for a quote. Closing the connection (aborting this) cancels it.
pub async fn run_quote(url: String, secret: String, req: QuoteReq) -> Result<QuoteReply, String> {
    let call = async {
        let mut client = crate::client::Client::connect(&url, &secret)
            .await
            .map_err(|e| format!("{e:#}"))?;
        let params = serde_json::to_value(&req).map_err(|e| e.to_string())?;
        let res = client
            .call(honk_wire::quote::METHOD, params)
            .await
            .map_err(|e| format!("{e:#}"))?;
        if let Some(err) = res.get("error") {
            if err.get("code").and_then(Value::as_i64) == Some(-32601) {
                return Err("honkd is too old for /quote; restart it".to_string());
            }
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("error");
            return Err(msg.to_string());
        }
        serde_json::from_value(res.get("result").cloned().unwrap_or(Value::Null))
            .map_err(|e| format!("honkd's answer was malformed: {e}"))
    };
    match tokio::time::timeout(QUOTE_TIMEOUT, call).await {
        Ok(r) => r,
        Err(_) => Err(format!("no answer within {}s", QUOTE_TIMEOUT.as_secs())),
    }
}

/// What a trimmed `/quote` is about, for the notice while it runs.
fn asked_what(pick: &Pick) -> String {
    match pick {
        Pick::Last { .. } => pick.describe(),
        _ => format!("the replies {}", pick.describe()),
    }
}

impl App {
    pub fn new(session_id: impl Into<String>, cmd_tx: mpsc::UnboundedSender<UiCommand>) -> Self {
        let mut key_handler = edtui::events::KeyEventHandler::vim_mode();
        configure_key_handler(&mut key_handler);
        let event_handler = edtui::EditorEventHandler::new(key_handler);
        let (trim_tx, trim_rx) = mpsc::unbounded_channel();
        let (clipboard_tx, clipboard_rx) = mpsc::unbounded_channel();

        let composer_yanks: composer::YankQueue = Default::default();
        let mut composer = edtui::EditorState::default();
        composer.mode = EditorMode::Insert;
        composer.set_clipboard(composer::ComposerClipboard::new(composer_yanks.clone()));

        #[cfg(not(test))]
        let clipboard_backend = ClipboardBackend::detect();
        #[cfg(test)]
        let clipboard_backend = ClipboardBackend::osc52_only();

        Self {
            session_id: session_id.into(),
            session_title: None,
            cwd: None,
            transcript: Transcript::new(),
            viewport: Viewport::new(),
            composer,
            event_handler,
            history: Vec::new(),
            history_index: None,
            history_stash: String::new(),
            command_line: None,
            model_picker: None,
            copy_picker: None,
            state_snapshot: None,
            pending_prefix: None,
            should_quit: false,
            exit_code: None,
            fatal_error: None,
            cmd_tx,
            last_transcript_area: Rect::new(0, 0, 80, 24),
            pending_dump: false,
            history_has_more: false,
            history_before: None,
            history_loading: false,
            pending_dump_older_frames: None,
            dump_loading: false,
            composer_scroll: 0,
            composer_maximized: false,
            recent_dir: None,
            activity_clock: activity::Clock::default(),
            animate: activity::animation_enabled(),
            drawn_activity: None,
            trim_backend: TrimBackend::None,
            trim: None,
            trim_seq: 0,
            trim_tx,
            trim_rx: Some(trim_rx),
            trim_drawn_secs: None,
            last_quote_id: None,
            last_quote_in_progress: false,
            last_quote_missing_id: false,
            link_overlay: LinkOverlay::new(),
            composer_yanks,
            clipboard_backend,
            clipboard_worker: None,
            clipboard_seq: 0,
            clipboard_tx,
            clipboard_rx: Some(clipboard_rx),
            #[cfg(test)]
            osc52_buf: Vec::new(),
            #[cfg(test)]
            opened_urls: Vec::new(),
        }
    }

    fn load_recent(&self) -> Vec<String> {
        match &self.recent_dir {
            Some(dir) => crate::chat::recent::load_from(dir),
            None => crate::chat::recent::load(),
        }
    }

    fn reset_event_handler(&mut self) {
        let mut key_handler = edtui::events::KeyEventHandler::vim_mode();
        configure_key_handler(&mut key_handler);
        self.event_handler = edtui::EditorEventHandler::new(key_handler);
    }

    pub fn is_composer_empty(&self) -> bool {
        self.get_composer_text().is_empty()
    }

    pub fn get_composer_text(&self) -> String {
        self.composer.lines.to_string()
    }

    pub fn set_composer_text(&mut self, text: &str) {
        self.composer.lines = if text.is_empty() {
            edtui::Lines::default()
        } else {
            edtui::Lines::from(text)
        };
        let rows = self.composer.lines.len();
        if rows > 0 {
            let last_row = rows - 1;
            let last_col = self.composer.lines.len_col(last_row).unwrap_or(0);
            self.composer.cursor = edtui::Index2::new(last_row, last_col);
        } else {
            self.composer.cursor = edtui::Index2::new(0, 0);
        }
    }

    pub fn connection_state(&self) -> &ConnectionState {
        self.state_snapshot
            .as_ref()
            .map(|s| &s.connection)
            .unwrap_or(&ConnectionState::Live)
    }

    pub fn is_idle(&self) -> bool {
        match &self.state_snapshot {
            Some(s) => !s.run_state.is_running() && !s.prompt_in_flight,
            None => true,
        }
    }

    /// The status bar's activity indicator for this instant, `None` when idle.
    pub fn activity(&self) -> Option<activity::Indicator> {
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs() as i64);
        activity::indicator(
            self.state_snapshot.as_ref(),
            &self.transcript,
            &self.activity_clock,
            self.animate,
            Instant::now(),
            now_unix,
        )
    }

    /// Whether the indicator has moved on since the last draw (a spinner frame
    /// or a second ticked), so the render loop redraws only then.
    pub fn activity_changed(&self) -> bool {
        self.activity().map(|a| a.text) != self.drawn_activity
    }

    pub fn handle_key(&mut self, key_event: KeyEvent) {
        // Stopped state + any key -> UiCommand::RetryAttach (in addition to key's normal effect)
        if matches!(self.connection_state(), ConnectionState::Stopped { .. }) {
            let _ = self.cmd_tx.send(UiCommand::RetryAttach);
        }

        // While trimming, Ctrl-C cancels the trim instead of the run:
        // - for a normal `/quote`, only on an empty composer (with text in the composer it does
        //   what it always does: leave insert mode, clear a maximized draft).
        // - for `:quote more` (append), in any non-insert mode even when the composer has text,
        //   so Ctrl-C cancels the trim without wiping the open quote and typed answers.
        if let Some(t) = &self.trim
            && self.model_picker.is_none()
            && self.copy_picker.is_none()
            && self.command_line.is_none()
            && (self.is_composer_empty() || (t.append && self.composer.mode != EditorMode::Insert))
            && key_event.code == KeyCode::Char('c')
            && key_event.modifiers.contains(KeyModifiers::CONTROL)
        {
            self.cancel_trim();
            return;
        }

        // If copy picker is active
        if let Some(mut picker) = self.copy_picker.take() {
            match picker.handle_key(key_event) {
                CopyPickerOutcome::Stay => {
                    self.copy_picker = Some(picker);
                }
                CopyPickerOutcome::Close => {
                    self.pending_prefix = None;
                }
                CopyPickerOutcome::Copy { text, label } => {
                    self.pending_prefix = None;
                    self.copy_to_clipboard(&text, &label, false);
                }
                CopyPickerOutcome::OpenUrl(url) => {
                    self.pending_prefix = None;
                    self.open_url(&url);
                }
            }
            return;
        }

        // If model picker is active
        if let Some(mut picker) = self.model_picker.take() {
            match picker.handle_key(key_event) {
                PickerOutcome::Stay => {
                    self.model_picker = Some(picker);
                }
                PickerOutcome::Close => {
                    self.pending_prefix = None;
                }
                PickerOutcome::Select { id, provider } => {
                    self.pending_prefix = None;
                    let _ = self.cmd_tx.send(UiCommand::SetModel {
                        id,
                        provider,
                        record_recent: true,
                    });
                }
            }
            return;
        }

        // If app command line is active
        if let Some(mut cmd) = self.command_line.take() {
            match key_event.code {
                KeyCode::Esc => {
                    // Esc closes command line
                    return;
                }
                KeyCode::Char('c') if key_event.modifiers.contains(KeyModifiers::CONTROL) => {
                    // Ctrl-C closes command line
                    return;
                }
                KeyCode::Enter => {
                    // Execute command line
                    self.execute_app_command(&cmd);
                    return;
                }
                KeyCode::Backspace => {
                    cmd.pop();
                    self.command_line = Some(cmd);
                    return;
                }
                KeyCode::Char(c)
                    if key_event.modifiers.is_empty()
                        || key_event.modifiers == KeyModifiers::SHIFT =>
                {
                    cmd.push(c);
                    self.command_line = Some(cmd);
                    return;
                }
                _ => {
                    self.command_line = Some(cmd);
                    return;
                }
            }
        }

        let mode = self.composer.mode;
        let composer_empty = self.is_composer_empty();
        let action = resolve(mode, composer_empty, key_event, self.pending_prefix);

        // Reset pending prefix unless new action is a prefix
        if let Action::PendingPrefix(c) = action {
            self.pending_prefix = Some(c);
            return;
        } else {
            self.pending_prefix = None;
        }

        let (width, height) = (
            self.last_transcript_area.width,
            self.transcript_body_height(),
        );

        match action {
            Action::ScrollLines(delta) => {
                self.viewport
                    .scroll_lines(delta, &mut self.transcript, width, height);
                if delta < 0 && self.viewport.is_at_top(&mut self.transcript, width, height) {
                    self.maybe_trigger_history_load(HistoryLoadKind::Scroll);
                }
            }
            Action::ScrollHalfPage(dir) => {
                self.viewport
                    .half_page(dir, &mut self.transcript, width, height);
                if dir < 0 && self.viewport.is_at_top(&mut self.transcript, width, height) {
                    self.maybe_trigger_history_load(HistoryLoadKind::Scroll);
                }
            }
            Action::ScrollPage(dir) => {
                self.viewport.page(dir, &mut self.transcript, width, height);
                if dir < 0 && self.viewport.is_at_top(&mut self.transcript, width, height) {
                    self.maybe_trigger_history_load(HistoryLoadKind::Scroll);
                }
            }
            Action::ScrollTop => {
                if self.history_has_more
                    && self.viewport.is_at_top(&mut self.transcript, width, height)
                {
                    self.maybe_trigger_history_load(HistoryLoadKind::JumpTop);
                } else {
                    self.viewport.top(&mut self.transcript, width, height);
                }
            }
            Action::ScrollBottom => {
                self.viewport.bottom(&mut self.transcript, width, height);
            }
            Action::ToggleTools => {
                self.transcript.toggle_tools();
            }
            Action::ToggleThoughts => {
                self.transcript.toggle_thoughts();
            }
            Action::ToggleJson => {
                self.transcript.toggle_json();
            }
            Action::ToggleMaximize => {
                self.composer_maximized = !self.composer_maximized;
            }
            Action::CopySessionId => {
                self.copy_session_id_to_terminal();
            }
            Action::CopyLastUrl => {
                self.copy_last_url();
            }
            Action::OpenUrlPicker => {
                self.open_url_picker();
            }
            Action::CopyLastCode => {
                self.copy_last_code();
            }
            Action::OpenCodePicker => {
                self.open_code_picker();
            }
            Action::OpenCommand => {
                self.command_line = Some(String::new());
            }
            Action::OpenModelPicker => {
                let _ = self.cmd_tx.send(UiCommand::Line("/model".into()));
            }
            Action::CycleModelNext => {
                let mut recent = self.load_recent();
                let models_listed = self
                    .state_snapshot
                    .as_ref()
                    .is_some_and(|s| s.models_listed);
                if models_listed {
                    let known_models = self
                        .state_snapshot
                        .as_ref()
                        .map(|s| s.known_models.as_slice())
                        .unwrap_or(&[]);
                    if !known_models.is_empty() {
                        recent.retain(|id| known_models.contains(id));
                    }
                }
                let current = self
                    .state_snapshot
                    .as_ref()
                    .and_then(|s| s.model.as_deref());
                match crate::chat::recent::cycle(
                    &recent,
                    current,
                    crate::chat::recent::CycleDirection::Next,
                ) {
                    crate::chat::recent::CycleResult::Switch(id) => {
                        let _ = self.cmd_tx.send(UiCommand::SetModel {
                            id,
                            provider: None,
                            record_recent: false,
                        });
                    }
                    crate::chat::recent::CycleResult::NoOtherRecent => {
                        self.transcript.apply_notice(Notice::info(
                            "no other recent model; use /model to pick one",
                        ));
                    }
                }
            }
            Action::CycleModelPrev => {
                let mut recent = self.load_recent();
                let models_listed = self
                    .state_snapshot
                    .as_ref()
                    .is_some_and(|s| s.models_listed);
                if models_listed {
                    let known_models = self
                        .state_snapshot
                        .as_ref()
                        .map(|s| s.known_models.as_slice())
                        .unwrap_or(&[]);
                    if !known_models.is_empty() {
                        recent.retain(|id| known_models.contains(id));
                    }
                }
                let current = self
                    .state_snapshot
                    .as_ref()
                    .and_then(|s| s.model.as_deref());
                match crate::chat::recent::cycle(
                    &recent,
                    current,
                    crate::chat::recent::CycleDirection::Prev,
                ) {
                    crate::chat::recent::CycleResult::Switch(id) => {
                        let _ = self.cmd_tx.send(UiCommand::SetModel {
                            id,
                            provider: None,
                            record_recent: false,
                        });
                    }
                    crate::chat::recent::CycleResult::NoOtherRecent => {
                        self.transcript.apply_notice(Notice::info(
                            "no other recent model; use /model to pick one",
                        ));
                    }
                }
            }
            Action::Submit => {
                let text = self.get_composer_text();
                let text = text.trim_end_matches('\n').to_string();
                let trimmed = text.trim();
                if let Some(arg) = parse_slash_quote(trimmed) {
                    let arg = arg.to_string();
                    self.quote(&arg, false);
                } else if local_command(trimmed, "/yank").is_some() {
                    self.set_composer_text("");
                    self.reset_event_handler();
                    self.reset_history_recall();
                    self.yank_last_assistant_to_clipboard();
                } else if local_command(trimmed, "/id").is_some() {
                    self.set_composer_text("");
                    self.reset_event_handler();
                    self.reset_history_recall();
                    self.copy_session_id_to_terminal();
                } else if local_command(trimmed, "/url").is_some() {
                    self.set_composer_text("");
                    self.reset_event_handler();
                    self.reset_history_recall();
                    self.copy_last_url();
                } else if local_command(trimmed, "/urls").is_some() {
                    self.set_composer_text("");
                    self.reset_event_handler();
                    self.reset_history_recall();
                    self.open_url_picker();
                } else if local_command(trimmed, "/code").is_some() {
                    self.set_composer_text("");
                    self.reset_event_handler();
                    self.reset_history_recall();
                    self.copy_last_code();
                } else if local_command(trimmed, "/codes").is_some() {
                    self.set_composer_text("");
                    self.reset_event_handler();
                    self.reset_history_recall();
                    self.open_code_picker();
                } else if !trimmed.is_empty() {
                    let restored_notes = if !trimmed.starts_with('/') || trimmed.starts_with("//") {
                        // You answered; a quote of what came before would arrive stale.
                        self.drop_trim("trim cancelled: you sent a prompt")
                    } else {
                        None
                    };
                    let _ = self.cmd_tx.send(UiCommand::Line(text.clone()));
                    self.history.push(text);
                    self.reset_history_recall();
                    self.set_composer_text("");
                    self.reset_event_handler();
                    self.composer.mode = EditorMode::Insert;
                    self.composer_maximized = false;
                    if let Some(notes) = restored_notes {
                        self.restore_notes_to_composer(&notes);
                    }
                }
            }
            Action::Newline => {
                self.composer.execute(edtui::actions::LineBreak(1));
            }
            Action::HistoryPrev => {
                if !self.history.is_empty() {
                    if self.history_index.is_none() {
                        self.history_stash = self.get_composer_text();
                        let idx = self.history.len() - 1;
                        self.history_index = Some(idx);
                        let text = self.history[idx].clone();
                        self.set_composer_text(&text);
                    } else if let Some(idx) = self.history_index
                        && idx > 0
                    {
                        let new_idx = idx - 1;
                        self.history_index = Some(new_idx);
                        let text = self.history[new_idx].clone();
                        self.set_composer_text(&text);
                    }
                }
            }
            Action::HistoryNext => {
                if let Some(idx) = self.history_index {
                    if idx + 1 < self.history.len() {
                        let new_idx = idx + 1;
                        self.history_index = Some(new_idx);
                        let text = self.history[new_idx].clone();
                        self.set_composer_text(&text);
                    } else {
                        self.history_index = None;
                        let stash = std::mem::take(&mut self.history_stash);
                        self.set_composer_text(&stash);
                    }
                }
            }
            Action::Interrupt => {
                // A maximized composer (with or without a draft) is always unmaximized first
                // (clearing any draft), even mid-run, so Ctrl-C never cancels a turn while the
                // maximized composer is open.
                if self.composer_maximized {
                    if !self.is_composer_empty() {
                        self.set_composer_text("");
                    }
                    self.composer_maximized = false;
                } else if self.is_idle() && !self.is_composer_empty() {
                    self.set_composer_text("");
                } else {
                    let _ = self.cmd_tx.send(UiCommand::Interrupt);
                }
            }
            Action::LeaveInsertMode => {
                self.composer.mode = EditorMode::Normal;
            }
            Action::Quit => {
                let _ = self.cmd_tx.send(UiCommand::Eof);
            }
            Action::Edtui(key) => {
                let prev_mode = self.composer.mode;
                self.event_handler.on_key_event(key, &mut self.composer);
                composer::clamp_cursor(&mut self.composer);
                if prev_mode == EditorMode::Insert {
                    // Insert-mode editing keys (Ctrl-W, Ctrl-U, Ctrl-K) write to edtui's
                    // internal register, which is not Vim behavior and must not clobber
                    // the user's system clipboard while typing.
                    self.composer_yanks.borrow_mut().clear();
                } else {
                    self.drain_composer_yanks();
                }
                if !composer_empty && self.is_composer_empty() {
                    self.composer_maximized = false;
                }
            }
            Action::EscKey(next_key) => {
                self.composer.mode = EditorMode::Normal;
                self.handle_key(next_key);
            }
            Action::PendingPrefix(_) | Action::Ignore => {}
        }
    }

    pub fn execute_app_command(&mut self, raw: &str) {
        let cmd = raw.strip_prefix(':').unwrap_or(raw).trim();
        match cmd {
            "q" | "quit" => {
                let _ = self.cmd_tx.send(UiCommand::Eof);
            }
            "yank" => {
                self.yank_last_assistant_to_clipboard();
            }
            "id" => {
                self.copy_session_id_to_terminal();
            }
            "url" => {
                self.copy_last_url();
            }
            "urls" => {
                self.open_url_picker();
            }
            "code" => {
                self.copy_last_code();
            }
            "codes" => {
                self.open_code_picker();
            }
            "load-all" => {
                if self.history_has_more && !self.history_loading {
                    if let Some(before) = self.history_before.clone() {
                        self.history_loading = true;
                        let _ = self.cmd_tx.send(UiCommand::LoadAllHistory { before });
                    }
                } else if self.history_loading {
                    self.transcript
                        .apply_notice(Notice::info("Already loading older history."));
                } else {
                    self.transcript
                        .apply_notice(Notice::info("All session history is already loaded."));
                }
            }
            "dump" => {
                if self.history_has_more && !self.dump_loading {
                    if let Some(before) = self.history_before.clone() {
                        self.dump_loading = true;
                        self.transcript
                            .apply_notice(Notice::info("Loading full history for :dump…"));
                        let _ = self.cmd_tx.send(UiCommand::DumpFullHistory { before });
                    }
                } else if !self.dump_loading {
                    self.pending_dump = true;
                }
            }
            cmd if local_command(cmd, "quote").is_some() => {
                let arg = local_command(cmd, "quote").unwrap_or("").to_string();
                self.quote(&arg, true);
            }
            "cancel" => {
                let _ = self.cmd_tx.send(UiCommand::Line("/cancel".into()));
            }
            "cancel!" => {
                let _ = self.cmd_tx.send(UiCommand::Line("/cancel!".into()));
            }
            "drop" => {
                let _ = self.cmd_tx.send(UiCommand::Line("/drop".into()));
            }
            "approve" => {
                let _ = self.cmd_tx.send(UiCommand::Line("/approve".into()));
            }
            "help" => {
                let _ = self.cmd_tx.send(UiCommand::Line("/help".into()));
            }
            "json" => {
                self.transcript.toggle_json();
            }
            cmd if cmd.starts_with("turns ") || cmd == "turns" => {
                let _ = self.cmd_tx.send(UiCommand::Line(format!("/{cmd}")));
            }
            cmd if cmd == "compact" || cmd.starts_with("compact ") => {
                let _ = self.cmd_tx.send(UiCommand::Line(format!("/{cmd}")));
            }
            cmd if cmd == "undo" || cmd.starts_with("undo ") => {
                let _ = self.cmd_tx.send(UiCommand::Line(format!("/{cmd}")));
            }
            cmd if cmd == "redo" || cmd.starts_with("redo ") => {
                let _ = self.cmd_tx.send(UiCommand::Line(format!("/{cmd}")));
            }
            cmd if cmd == "trash" || cmd.starts_with("trash ") => {
                let _ = self.cmd_tx.send(UiCommand::Line(format!("/{cmd}")));
            }
            cmd if cmd == "mcp" || cmd.starts_with("mcp ") => {
                let _ = self.cmd_tx.send(UiCommand::Line(format!("/{cmd}")));
            }
            cmd if cmd == "model" || cmd.starts_with("model ") => {
                let _ = self.cmd_tx.send(UiCommand::Line(format!("/{cmd}")));
            }
            other => {
                self.transcript
                    .apply_notice(Notice::warning(format!("unknown command: :{other}")));
            }
        }
    }

    fn reset_history_recall(&mut self) {
        self.history_index = None;
        self.history_stash.clear();
    }

    /// `/quote [full|all] [N|prev|more|since <HH:MM|MM-DD HH:MM>] [-- <notes>]` (or multi-line
    /// `/quote [N|prev|since <time>]\n<notes>`) / `:quote ...`: loads coordinator replies, quoted,
    /// into the composer: since your last prompt, the last N, since your previous prompt, since a
    /// local time, or (`more`) since the newest reply already quoted in this view (appended to the
    /// end of the composer without touching existing text). Without `full`, trimmed by the default
    /// model to what you need to see. Notes guide selection (floor, not ceiling) and prefill
    /// answers under matching passages; unmatched notes appear at the end. For `:quote [N|prev|since <time>] --`
    /// (trailing `--` with no inline notes), non-empty composer text is sent as notes; plain
    /// `:quote` keeps the current composer text as a draft below the quote.
    pub fn quote(&mut self, arg: &str, keep_draft: bool) {
        let (quote_pick, trim, has_dash, inline_notes) = match self.parse_quote_arg(arg) {
            Ok(parsed) => parsed,
            Err(err) => {
                if !keep_draft && !arg.contains('\n') && !arg.contains("--") {
                    self.set_composer_text("");
                    self.reset_event_handler();
                }
                self.transcript.apply_notice(Notice::warning(err));
                return;
            }
        };
        let (pick, append) = match quote_pick {
            QuotePick::Normal(p) => (p, false),
            QuotePick::More => {
                let Some(id) = self.last_quote_id.clone() else {
                    if !keep_draft && !arg.contains('\n') && !arg.contains("--") {
                        self.set_composer_text("");
                        self.reset_event_handler();
                    }
                    let msg = if self.last_quote_missing_id {
                        "honkd didn't report a reply id on your last /quote (restart honkd to update); run /quote instead"
                    } else {
                        "no /quote in this view yet; run /quote first"
                    };
                    self.transcript.apply_notice(Notice::warning(msg));
                    return;
                };
                (
                    Pick::After {
                        id,
                        inclusive: self.last_quote_in_progress,
                    },
                    true,
                )
            }
        };
        if trim && self.trim.is_some() {
            self.transcript.apply_notice(Notice::warning(
                "/quote is already trimming; Ctrl-C cancels it",
            ));
            return;
        }
        if matches!(self.trim_backend, TrimBackend::None) {
            self.transcript
                .apply_notice(Notice::warning("/quote needs honkd, and honk has none"));
            return;
        }
        let cancelled_notes = if !trim {
            self.drop_trim("trim cancelled for the untrimmed quote")
        } else {
            None
        };
        let (notes, mut draft) = if append {
            // `:quote more` never touches existing composer text (not even with bare `--`).
            if !keep_draft {
                self.set_composer_text("");
                self.reset_event_handler();
            }
            (inline_notes, String::new())
        } else if keep_draft {
            let composer = self.get_composer_text();
            if has_dash && inline_notes.is_none() && !composer.trim().is_empty() {
                self.set_composer_text("");
                self.reset_event_handler();
                (Some(composer.trim().to_string()), String::new())
            } else {
                (inline_notes, composer)
            }
        } else {
            self.set_composer_text("");
            self.reset_event_handler();
            (inline_notes, String::new())
        };
        if let Some(prev_notes) = cancelled_notes {
            if append {
                self.append_to_composer(&prev_notes);
            } else {
                if draft.trim().is_empty() {
                    draft = prev_notes;
                } else {
                    draft = format!("{prev_notes}\n\n{draft}");
                }
                self.set_composer_text(&draft);
            }
        }
        let seq = self.trim_seq + 1;
        let full = pick.full_form();
        let req = QuoteReq {
            session_id: self.session_id.clone(),
            pick,
            full: !trim,
            // honkd charges a coordinator's quote to its program, and anything else to the
            // quoted session's own tag.
            tag: None,
            quote_id: Some(format!("honk-chat-{seq}")),
            notes: notes.clone(),
        };
        let abort = match &self.trim_backend {
            TrimBackend::None => unreachable!("checked above"),
            TrimBackend::Honkd { url, secret } => {
                let (url, secret, r) = (url.clone(), secret.clone(), req.clone());
                let tx = self.trim_tx.clone();
                Some(
                    tokio::spawn(async move {
                        let result = run_quote(url, secret, r).await;
                        let _ = tx.send(TrimDone { seq, result });
                    })
                    .abort_handle(),
                )
            }
            #[cfg(test)]
            TrimBackend::Record => None,
        };
        self.trim_seq = seq;
        if trim {
            let with_notes = if req.notes.is_some() {
                " with your notes"
            } else {
                ""
            };
            self.transcript.apply_notice(Notice::info(format!(
                "trimming {} to what needs you{with_notes}; Ctrl-C cancels, {full} skips the model",
                asked_what(&req.pick)
            )));
        }
        self.trim = Some(PendingTrim {
            seq,
            started: std::time::Instant::now(),
            req,
            full,
            append,
            draft,
            restore_notes: notes,
            abort,
        });
        self.trim_drawn_secs = None;
    }

    /// `[full|all] [N|prev|more|since <HH:MM|MM-DD HH:MM>] [-- <notes>]` (optionally followed by
    /// `\n<notes>`) as `(which replies, whether to trim them, has_dash, optional notes)`.
    fn parse_quote_arg(
        &self,
        arg: &str,
    ) -> Result<(QuotePick, bool, bool, Option<String>), String> {
        let generic_err = || {
            format!(
                "invalid /quote argument {:?}: use /quote, /quote N, /quote prev, /quote since \
                 <HH:MM|MM-DD HH:MM> or :quote more (trimmed by the model; add notes after a \
                 newline, `-- <notes>`, or `:quote --`), or add `full` (every line)",
                arg.trim()
            )
        };
        let (first_line, rest_lines) = match arg.split_once('\n') {
            Some((a, b)) => (
                a.trim_end_matches('\r'),
                Some(b.trim()).filter(|s| !s.is_empty()),
            ),
            None => (arg.trim_end_matches('\r'), None),
        };
        let (cmd_part, has_dash, inline_notes) = split_quote_dash(first_line);
        // `full` (or `all`) may come before or after the rest: `/quote all 20`, `/quote 20 all`,
        // `:quote more full`, `:quote full more`, `/quote full since 00:07`, `/quote since 00:07 full`.
        let all: Vec<&str> = cmd_part.split_whitespace().collect();
        let words: Vec<&str> = all
            .iter()
            .copied()
            .filter(|w| !matches!(*w, "full" | "all"))
            .collect();
        let trim = match all.len() - words.len() {
            0 => true,
            1 => false,
            _ => return Err(generic_err()),
        };
        let pick = match words.as_slice() {
            [] => QuotePick::Normal(Pick::Since),
            ["prev"] => QuotePick::Normal(Pick::Prev),
            ["more"] => QuotePick::More,
            ["since"] => {
                return Err("/quote since requires a time: HH:MM or MM-DD HH:MM \
                     (e.g. /quote since 00:07 or /quote since 12-27 00:07)"
                    .into());
            }
            ["since", rest @ ..] => {
                let raw = rest.join(" ");
                let spec = honk_wire::quote::parse_time_spec(&raw)?;
                QuotePick::Normal(Pick::Time {
                    from: spec.display(),
                    to: None,
                })
            }
            [n] => match n.parse::<usize>().ok().filter(|&n| n > 0) {
                Some(n) => QuotePick::Normal(Pick::Last { n }),
                None => return Err(generic_err()),
            },
            _ => return Err(generic_err()),
        };
        let notes = match (inline_notes, rest_lines) {
            (Some(a), Some(b)) => Some(format!("{a}\n{b}")),
            (Some(a), None) => Some(a.to_string()),
            (None, Some(b)) => Some(b.to_string()),
            (None, None) => None,
        };
        Ok((pick, trim, has_dash, notes))
    }

    /// Puts `text` in the composer ahead of `draft`, maximized, in normal mode at the top.
    fn load_quote(&mut self, text: &str, draft: &str) {
        let text = if draft.trim().is_empty() {
            text.to_string()
        } else {
            format!("{text}\n\n{draft}")
        };
        self.set_composer_text(&text);
        self.composer.cursor = edtui::Index2::new(0, 0);
        self.composer.mode = EditorMode::Normal;
        self.composer_scroll = 0;
        self.composer_maximized = true;
        self.reset_history_recall();
    }

    /// Appends `text` to the end of the composer separated by a blank line, without modifying
    /// any existing content, cursor position, mode, or scroll offset.
    fn append_to_composer(&mut self, text: &str) {
        let existing = self.get_composer_text();
        if existing.trim().is_empty() {
            self.set_composer_text(text);
            return;
        }
        let cursor = self.composer.cursor;
        let mode = self.composer.mode;
        let scroll = self.composer_scroll;
        let combined = if existing.ends_with("\n\n") {
            format!("{existing}{text}")
        } else if existing.ends_with('\n') {
            format!("{existing}\n{text}")
        } else {
            format!("{existing}\n\n{text}")
        };
        self.set_composer_text(&combined);
        self.composer.cursor = cursor;
        self.composer.mode = mode;
        self.composer_scroll = scroll;
    }

    /// Ctrl-C while trimming: stop the quote (honkd cancels its model calls when the
    /// connection closes) and quote nothing, restoring any notes sent with it.
    pub fn cancel_trim(&mut self) {
        if let Some((full, append)) = self.trim.as_ref().map(|t| (t.full.clone(), t.append)) {
            let restore = self.drop_trim(&format!(
                "trim cancelled; {full} quotes the same replies without the model"
            ));
            if let Some(notes) = restore {
                if append {
                    self.append_to_composer(&notes);
                } else {
                    self.restore_notes_to_composer(&notes);
                }
            }
        }
    }

    fn restore_notes_to_composer(&mut self, notes: &str) {
        let current = self.get_composer_text();
        if current.trim().is_empty() {
            self.set_composer_text(notes);
            self.composer.mode = EditorMode::Normal;
            self.composer.cursor = edtui::Index2::new(0, 0);
        } else {
            self.set_composer_text(&format!("{notes}\n\n{current}"));
        }
    }

    /// Stops a pending quote, if any, saying why. Returns any notes carried by the cancelled
    /// quote so the caller can restore them.
    fn drop_trim(&mut self, why: &str) -> Option<String> {
        if let Some(t) = self.trim.take() {
            if let Some(a) = t.abort {
                a.abort();
            }
            self.transcript.apply_notice(Notice::info(why));
            return t.restore_notes;
        }
        None
    }

    /// honkd answered: show its notices and load (or append, for `:quote more`) the quote, if
    /// any. Text typed while it ran stays where it was, and so does the cursor.
    pub fn on_trim_done(&mut self, done: TrimDone) {
        if self.trim.as_ref().is_none_or(|t| t.seq != done.seq) {
            return;
        }
        let t = self.trim.take().expect("checked");
        let mut reply = match done.result {
            Ok(r) => r,
            Err(why) => {
                self.transcript
                    .apply_notice(Notice::warning(format!("/quote failed: {why}")));
                if let Some(notes) = t.restore_notes {
                    if t.append {
                        self.append_to_composer(&notes);
                    } else {
                        self.restore_notes_to_composer(&notes);
                    }
                }
                return;
            }
        };
        if let Some(id) = reply.last_reply_id.clone() {
            self.last_quote_id = Some(id);
            self.last_quote_in_progress = reply.replies.last().is_some_and(|r| r.in_progress);
            self.last_quote_missing_id = false;
        } else if !reply.replies.is_empty() {
            self.last_quote_missing_id = true;
        }
        // Deploy-skew guard: an older honkd silently drops unknown `notes`, returning neither
        // any prefill nor any `unmatchedNotes`. Warn and preserve the raw notes so none are lost.
        if let Some(raw_notes) = t.restore_notes
            && !reply.has_notes_outcome()
        {
            reply.warnings.push(
                "honkd ignored your notes (restart honkd to update); kept your notes below".into(),
            );
            reply.unmatched_notes.push(raw_notes);
        }
        // Nothing to quote is a warning, as it always was; the model keeping nothing is not.
        let nothing = reply.empty.is_some_and(|e| e != Empty::NothingKept);
        for n in &reply.notices {
            self.transcript.apply_notice(if nothing {
                Notice::warning(n.clone())
            } else {
                Notice::info(n.clone())
            });
        }
        for w in &reply.warnings {
            self.transcript.apply_notice(Notice::warning(w.clone()));
        }
        let text = reply.composer_text();
        if text.is_empty() {
            return;
        }
        if t.append {
            let existing = self.get_composer_text();
            if existing.trim().is_empty() {
                self.load_quote(&text, "");
            } else {
                self.append_to_composer(&text);
                self.composer_maximized = true;
            }
            return;
        }
        let draft = self.get_composer_text();
        if draft.trim().is_empty() || draft == t.draft {
            self.load_quote(&text, &draft);
        } else {
            let rows = text.lines().count() + 1;
            let cursor = self.composer.cursor;
            self.set_composer_text(&format!("{text}\n\n{draft}"));
            self.composer.cursor = edtui::Index2::new(cursor.row + rows, cursor.col);
            self.composer_scroll = 0;
            self.composer_maximized = true;
        }
    }

    /// Render tick: whether the trim's elapsed seconds changed since the last draw.
    pub fn trim_tick(&mut self) -> bool {
        let secs = self.trim.as_ref().map(|t| t.started.elapsed().as_secs());
        if secs != self.trim_drawn_secs {
            self.trim_drawn_secs = secs;
            return true;
        }
        false
    }

    fn write_osc52<W: Write>(writer: &mut W, text: &str) -> Result<(), usize> {
        clipboard::write_osc52(writer, text)
    }

    fn emit_osc52(&mut self, text: &str) -> Result<(), usize> {
        #[cfg(not(test))]
        {
            let mut stdout = std::io::stdout();
            Self::write_osc52(&mut stdout, text)
        }
        #[cfg(test)]
        {
            let mut buf = Vec::new();
            let res = Self::write_osc52(&mut buf, text);
            self.osc52_buf = buf;
            res
        }
    }

    /// Unified non-blocking clipboard sink: enqueues `gclpr copy` / `pbcopy` on a single
    /// serialized background worker when available (falling back to OSC 52 on the main loop
    /// if the external command fails), or emits OSC 52 directly when no external command is
    /// configured.
    fn copy_to_clipboard(&mut self, text: &str, label: &str, silent_on_ok: bool) {
        self.clipboard_seq = self.clipboard_seq.wrapping_add(1);
        let seq = self.clipboard_seq;
        match self.clipboard_backend.copy {
            CopyTransport::Pbcopy | CopyTransport::Gclpr => {
                let worker = self.clipboard_worker.get_or_insert_with(CopyWorker::new);
                worker.enqueue(
                    seq,
                    self.clipboard_backend.copy,
                    text.to_string(),
                    label.to_string(),
                    silent_on_ok,
                    self.clipboard_tx.clone(),
                );
                if !silent_on_ok {
                    self.transcript
                        .apply_notice(Notice::info(format!("copied {label}")));
                }
            }
            CopyTransport::Osc52Only => match self.emit_osc52(text) {
                Ok(()) => {
                    if !silent_on_ok {
                        self.transcript
                            .apply_notice(Notice::info(format!("copied {label}")));
                    }
                }
                Err(len) => {
                    self.transcript.apply_notice(Notice::warning(format!(
                        "{label} too large to yank via OSC 52 ({} KB > 100 KB limit)",
                        len / 1024
                    )));
                }
            },
        }
    }

    /// Handles completion messages from background clipboard / URL-open threads on the main
    /// TUI thread so OSC 52 writes never interleave with Ratatui rendering.
    pub fn on_clipboard_done(&mut self, done: ClipboardDone) {
        match done {
            ClipboardDone::FallbackOsc52 {
                seq,
                text,
                silent_on_ok: _,
                label,
            } => {
                if seq != self.clipboard_seq {
                    // A newer copy has already been issued; drop stale fallback so latest wins.
                    return;
                }
                if let Err(len) = self.emit_osc52(&text) {
                    self.transcript.apply_notice(Notice::warning(format!(
                        "{label} too large to yank via OSC 52 ({} KB > 100 KB limit)",
                        len / 1024
                    )));
                }
            }
            ClipboardDone::Notice(notice) => {
                self.transcript.apply_notice(notice);
            }
        }
    }

    fn drain_composer_yanks(&mut self) {
        let last = {
            let mut q = self.composer_yanks.borrow_mut();
            let item = q.pop();
            q.clear();
            item
        };
        if let Some(raw) = last {
            let normalized = clipboard::normalize_edtui_yank(&raw);
            if !normalized.is_empty() {
                self.copy_to_clipboard(normalized, "selection", true);
            }
        }
    }

    pub fn yank_last_assistant<W: Write>(&mut self, writer: &mut W) {
        if let Some(text) = self.transcript.last_assistant_text()
            && let Err(len) = Self::write_osc52(writer, text)
        {
            self.transcript.apply_notice(Notice::warning(format!(
                "assistant message too large to yank via OSC 52 ({} KB > 100 KB limit)",
                len / 1024
            )));
        }
    }

    fn yank_last_assistant_to_clipboard(&mut self) {
        let Some(text) = self.transcript.last_assistant_text().map(str::to_string) else {
            self.transcript
                .apply_notice(Notice::warning("no assistant message to yank"));
            return;
        };
        self.copy_to_clipboard(&text, "assistant message", false);
    }

    fn copy_session_id_to_terminal(&mut self) {
        if self.session_id.is_empty() {
            self.transcript
                .apply_notice(Notice::warning("no session id yet"));
            return;
        }
        let sid = self.session_id.clone();
        self.copy_to_clipboard(&sid, &sid, false);
    }

    pub fn copy_session_id<W: Write>(&mut self, writer: &mut W) {
        if self.session_id.is_empty() {
            self.transcript
                .apply_notice(Notice::warning("no session id yet"));
            return;
        }
        if let Err(len) = Self::write_osc52(writer, &self.session_id) {
            self.transcript.apply_notice(Notice::warning(format!(
                "session id too large to yank via OSC 52 ({} KB > 100 KB limit)",
                len / 1024
            )));
            return;
        }
        self.transcript
            .apply_notice(Notice::info(format!("copied {}", self.session_id)));
    }

    fn copy_last_url(&mut self) {
        let urls = self.transcript.extract_urls();
        let Some(first) = urls.first() else {
            self.transcript
                .apply_notice(Notice::warning("no URLs found in transcript"));
            return;
        };
        let label = clipboard::truncate_preview(&first.url, 60);
        self.copy_to_clipboard(&first.url, &label, false);
    }

    fn open_url_picker(&mut self) {
        let urls = self.transcript.extract_urls();
        if urls.is_empty() {
            self.transcript
                .apply_notice(Notice::warning("no URLs found in transcript"));
            return;
        }
        let can_open = cfg!(test) || self.clipboard_backend.open != OpenTransport::None;
        self.copy_picker = Some(CopyPicker::urls(urls, can_open));
    }

    fn copy_last_code(&mut self) {
        let codes = self.transcript.extract_code_blocks();
        let Some(first) = codes.first() else {
            self.transcript
                .apply_notice(Notice::warning("no code blocks found in transcript"));
            return;
        };
        let lang_tag = if first.lang.is_empty() {
            String::new()
        } else {
            format!(" {}", first.lang)
        };
        let lines_tag = if first.line_count == 1 {
            "1 line".to_string()
        } else {
            format!("{} lines", first.line_count)
        };
        let label = format!(
            "code block ({lines_tag}{lang_tag}): {}",
            clipboard::truncate_preview(&first.preview, 40)
        );
        self.copy_to_clipboard(&first.code, &label, false);
    }

    fn open_code_picker(&mut self) {
        let codes = self.transcript.extract_code_blocks();
        if codes.is_empty() {
            self.transcript
                .apply_notice(Notice::warning("no code blocks found in transcript"));
            return;
        }
        self.copy_picker = Some(CopyPicker::codes(codes));
    }

    fn open_url(&mut self, url: &str) {
        if !clipboard::is_safe_http_url(url) {
            self.transcript
                .apply_notice(Notice::warning("refused to open non-http(s) URL"));
            return;
        }
        #[cfg(test)]
        {
            self.opened_urls.push(url.to_string());
            self.transcript.apply_notice(Notice::info(format!(
                "opening {}",
                clipboard::truncate_preview(url, 60)
            )));
        }
        #[cfg(not(test))]
        {
            if self.clipboard_backend.open == OpenTransport::None {
                self.transcript.apply_notice(Notice::warning(
                    "cannot open URL on this host (gclpr not configured); press Enter to copy",
                ));
                return;
            }
            clipboard::spawn_open_url(
                self.clipboard_backend.open,
                url.to_string(),
                self.clipboard_tx.clone(),
            );
            self.transcript.apply_notice(Notice::info(format!(
                "opening {}",
                clipboard::truncate_preview(url, 60)
            )));
        }
    }

    pub fn suspend_terminal(&self) -> anyhow::Result<()> {
        let mut stdout = std::io::stdout();
        let _ = crossterm::terminal::disable_raw_mode();
        let _ = crossterm::execute!(
            stdout,
            crossterm::event::DisableBracketedPaste,
            crossterm::terminal::LeaveAlternateScreen,
            crossterm::cursor::Show
        );
        let _ = stdout.write_all(b"\x1b[?1007l");
        let _ = stdout.flush();
        Ok(())
    }

    pub fn resume_terminal(&self) -> anyhow::Result<()> {
        crossterm::terminal::enable_raw_mode()?;
        let mut stdout = std::io::stdout();
        crossterm::execute!(
            stdout,
            crossterm::terminal::EnterAlternateScreen,
            crossterm::event::EnableBracketedPaste,
            crossterm::cursor::Hide
        )?;
        let _ = stdout.write_all(b"\x1b[?1007h");
        let _ = stdout.flush();
        Ok(())
    }

    fn should_show_history_banner(&mut self, width: u16, height: usize) -> bool {
        self.history_has_more
            && (self
                .viewport
                .fits_in_viewport(&mut self.transcript, width, height)
                || self.viewport.is_at_top(&mut self.transcript, width, height))
    }

    fn transcript_body_height(&mut self) -> usize {
        let width = self.last_transcript_area.width;
        let height = self.last_transcript_area.height as usize;
        if height > 0 && self.should_show_history_banner(width, height) {
            height.saturating_sub(1)
        } else {
            height
        }
    }

    fn maybe_trigger_history_load(&mut self, kind: HistoryLoadKind) {
        if self.history_has_more
            && !self.history_loading
            && let Some(before) = self.history_before.clone()
        {
            self.history_loading = true;
            let _ = self.cmd_tx.send(UiCommand::LoadHistoryPage {
                before,
                limit_blocks: crate::chat::core::DEFAULT_TAIL_BLOCKS,
                kind,
            });
        }
    }

    pub fn dump_transcript(&mut self) -> anyhow::Result<()> {
        let older_frames = self.pending_dump_older_frames.take();
        let md = match older_frames {
            Some(ref frames) if !frames.is_empty() => {
                self.transcript.to_markdown_with_older(frames)
            }
            _ => self.transcript.to_markdown(),
        };
        let mut temp = tempfile::Builder::new()
            .prefix("honk-dump-")
            .suffix(".md")
            .tempfile()?;
        temp.write_all(md.as_bytes())?;
        temp.flush()?;
        let path = temp.path().to_path_buf();

        let prog = std::env::var("PAGER")
            .or_else(|_| std::env::var("EDITOR"))
            .unwrap_or_else(|_| "less -R".to_string());

        let _ = self.suspend_terminal();

        let _ = std::process::Command::new("sh")
            .arg("-c")
            .arg(format!("{} \"$1\"", prog))
            .arg("sh")
            .arg(&path)
            .status();

        let _ = self.resume_terminal();

        Ok(())
    }

    pub fn handle_paste(&mut self, text: String) {
        composer::paste(&mut self.composer, &self.event_handler, &text);
        // `edtui`'s Normal-mode `on_paste_event` writes pasted text into `state.clip`;
        // discard it so incoming bracketed paste is never bounced back to the clipboard.
        self.composer_yanks.borrow_mut().clear();
    }

    pub fn handle_ui_event(&mut self, mut event: UiEvent) {
        if let UiEvent::Notice(ref mut notice) = event {
            if let Some(ref text) = notice.returned_text
                && !text.is_empty()
            {
                if self.is_composer_empty() {
                    self.set_composer_text(text);
                    self.composer.mode = EditorMode::Insert;
                    if notice.note_composer_refill {
                        notice.text.push_str(" Prompt returned to composer.");
                    }
                } else if notice.note_composer_refill {
                    notice.text.push_str(
                        " Composer not empty; undone prompt not loaded (/redo restores it).",
                    );
                }
            }
            if let Some(ref text) = notice.returned_clear
                && self.get_composer_text() == *text
            {
                self.set_composer_text("");
            }
        }
        self.transcript.apply_ui_event(&event, &mut self.viewport);
        match event {
            UiEvent::Attached { result } => {
                if let Some(title) = result.get("title").and_then(Value::as_str) {
                    self.session_title = Some(title.to_string());
                } else if let Some(title) = result
                    .get("session")
                    .and_then(|s| s.get("title"))
                    .and_then(Value::as_str)
                {
                    self.session_title = Some(title.to_string());
                }
                if let Some(cwd) = result
                    .get("cwd")
                    .or_else(|| result.pointer("/_meta/workingDir"))
                    .or_else(|| result.pointer("/session/cwd"))
                    .and_then(Value::as_str)
                {
                    self.cwd = Some(cwd.to_string());
                }
                if let Some(id) = result.get("sessionId").and_then(Value::as_str)
                    && self.session_id.is_empty()
                {
                    self.session_id = id.to_string();
                }
                self.update_terminal_title();
            }
            UiEvent::SessionNew { result } => {
                if let Some(title) = result.get("title").and_then(Value::as_str) {
                    self.session_title = Some(title.to_string());
                } else if let Some(title) = result
                    .get("session")
                    .and_then(|s| s.get("title"))
                    .and_then(Value::as_str)
                {
                    self.session_title = Some(title.to_string());
                }
                if let Some(cwd) = result
                    .get("cwd")
                    .or_else(|| result.pointer("/_meta/workingDir"))
                    .or_else(|| result.pointer("/session/cwd"))
                    .and_then(Value::as_str)
                {
                    self.cwd = Some(cwd.to_string());
                }
                if let Some(id) = result.get("sessionId").and_then(Value::as_str)
                    && id != self.session_id
                {
                    self.session_id = id.to_string();
                    self.last_quote_id = None;
                    self.last_quote_in_progress = false;
                    self.last_quote_missing_id = false;
                }
                self.update_terminal_title();
            }
            UiEvent::SessionInfo { title, cwd } => {
                if let Some(t) = title {
                    self.session_title = Some(t);
                    self.update_terminal_title();
                }
                if let Some(c) = cwd {
                    self.cwd = Some(c);
                }
            }
            UiEvent::State(snapshot) => {
                self.activity_clock.observe(&snapshot, Instant::now());
                self.state_snapshot = Some(snapshot);
            }
            UiEvent::Notice(_) => {}
            UiEvent::Fatal(err) => {
                self.fatal_error = Some(err);
                self.should_quit = true;
            }
            UiEvent::Exit(code) => {
                self.exit_code = Some(code);
                self.should_quit = true;
            }
            UiEvent::Transcript(frame) => {
                if frame.get("method").and_then(Value::as_str) == Some(honk_wire::method::RESET) {
                    self.history_has_more = false;
                    self.history_before = None;
                    self.history_loading = false;
                    self.dump_loading = false;
                    self.pending_dump_older_frames = None;
                }
            }
            UiEvent::HistoryState(hs) => {
                self.history_has_more = hs.has_more && hs.before.is_some();
                self.history_before = hs.before;
                self.history_loading = false;
            }
            UiEvent::HistoryPageLoaded {
                frames,
                has_more,
                next_before,
                stale,
                requested_before,
                kind,
            } => {
                if stale {
                    self.history_loading = false;
                    if self.history_before.as_deref() == Some(requested_before.as_str()) {
                        self.history_has_more = false;
                        self.history_before = None;
                    }
                } else {
                    let added = self.transcript.prepend_frames(&frames);
                    self.viewport.on_blocks_prepended(added);
                    self.history_has_more = has_more && next_before.is_some();
                    self.history_before = next_before;
                    if kind != HistoryLoadKind::LoadAll || !self.history_has_more {
                        self.history_loading = false;
                    }
                    if kind == HistoryLoadKind::JumpTop {
                        let width = self.last_transcript_area.width;
                        let height = self.transcript_body_height();
                        self.viewport.top(&mut self.transcript, width, height);
                    }
                }
            }
            UiEvent::HistoryLoadFailed { message, is_dump } => {
                if is_dump {
                    self.dump_loading = false;
                } else {
                    self.history_loading = false;
                }
                self.transcript
                    .apply_notice(Notice::warning(format!("history: {message}")));
            }
            UiEvent::DumpFullHistoryReady(older_frames) => {
                self.dump_loading = false;
                self.pending_dump_older_frames = Some(older_frames);
                self.pending_dump = true;
            }
            UiEvent::ModelList {
                provider,
                current,
                models,
                warning: _,
            } => {
                self.pending_prefix = None;
                self.command_line = None;
                let recent = self.load_recent();
                self.model_picker = Some(ModelPicker::new(provider, current, models, recent));
            }
        }
    }

    pub fn update_terminal_title(&self) {
        let title = self.session_title.as_deref().unwrap_or(&self.session_id);
        let mut stdout = std::io::stdout();
        let _ = stdout.write_all(format!("\x1b]0;{title}\x07").as_bytes());
        let _ = stdout.flush();
    }

    pub fn draw(&mut self, frame: &mut Frame) {
        let full_area = frame.area();
        self.link_overlay
            .with_mut(|fl| fl.reset(full_area.width, full_area.height));

        let area = content_area(full_area);
        if area.width == 0 || area.height == 0 {
            return;
        }

        // The composer spans the content width; render it first to learn its wrapped height.
        let rendered_composer = composer::Rendered::new(&mut self.composer, area.width);
        // Rows left for the composer after the status bar, the command line and a few
        // transcript rows.
        let reserved = 1 + u16::from(self.command_line.is_some()) + MAXIMIZED_TRANSCRIPT_ROWS;
        let available = area.height.saturating_sub(reserved).max(1);
        let composer_height = if self.composer_maximized {
            available
        } else {
            rendered_composer.height().min(available)
        };

        let chunks = if self.command_line.is_some() {
            Layout::vertical([
                Constraint::Min(0),
                Constraint::Length(1),
                Constraint::Length(composer_height),
                Constraint::Length(1),
            ])
            .split(area)
        } else {
            Layout::vertical([
                Constraint::Min(0),
                Constraint::Length(1),
                Constraint::Length(composer_height),
            ])
            .split(area)
        };

        let transcript_area = chunks[0];
        let status_area = chunks[1];
        let composer_area = chunks[2];

        self.last_transcript_area = transcript_area;

        // 1. Transcript pane: render optional history paging banner at top row, then
        // each pre-wrapped `Line` directly so its `Line::style` fills the full row width.
        let show_banner = transcript_area.height > 0
            && self
                .should_show_history_banner(transcript_area.width, transcript_area.height as usize);
        let body_area = if show_banner {
            let banner_text = if self.history_loading {
                HISTORY_BANNER_LOADING
            } else {
                HISTORY_BANNER_IDLE
            };
            let banner_style = if self.transcript.color {
                Style::default().add_modifier(Modifier::DIM)
            } else {
                Style::default()
            };
            let banner_line = Line::styled(banner_text, banner_style);
            let banner_rect = Rect::new(
                transcript_area.x,
                transcript_area.y,
                transcript_area.width,
                1,
            );
            frame.render_widget(banner_line, banner_rect);
            Rect::new(
                transcript_area.x,
                transcript_area.y + 1,
                transcript_area.width,
                transcript_area.height.saturating_sub(1),
            )
        } else {
            transcript_area
        };

        let lines = self.viewport.visible_lines_with_links(
            &mut self.transcript,
            body_area.width,
            body_area.height as usize,
        );
        self.link_overlay.with_mut(|fl| {
            for (i, (line, row_links)) in lines.iter().enumerate() {
                let y = body_area.y + i as u16;
                if y >= body_area.bottom() {
                    break;
                }
                let row = Rect::new(body_area.x, y, body_area.width, 1);
                frame.render_widget(line, row);
                for span in row_links {
                    let x_start = body_area.x.saturating_add(span.col_start);
                    let x_end = body_area
                        .x
                        .saturating_add(span.col_end)
                        .min(body_area.right());
                    fl.set_row_span(
                        y,
                        x_start,
                        x_end,
                        LinkEntry {
                            id: span.id,
                            url: span.url.clone(),
                        },
                    );
                }
            }
        });

        // 2. Status bar
        let status_bar = StatusBar {
            session_id: &self.session_id,
            session_title: self.session_title.as_deref(),
            cwd: self.cwd.as_deref(),
            state_snapshot: self.state_snapshot.as_ref(),
            mode: self.composer.mode,
            usage: self.transcript.usage(),
            trimming: self.trim.as_ref().map(|t| t.started.elapsed().as_secs()),
        };
        let activity = self.activity();
        status_bar.render_with(status_area, frame.buffer_mut(), activity.as_ref());
        self.drawn_activity = activity.map(|a| a.text);

        // 3. Composer
        let composer_cursor =
            rendered_composer.blit(composer_area, frame.buffer_mut(), &mut self.composer_scroll);

        // 4. Command line if active
        if let Some(cmd_area) = chunks.get(3)
            && let Some(ref cmd) = self.command_line
        {
            let cmd_text = format!(":{}", cmd);
            let p = Paragraph::new(cmd_text);
            frame.render_widget(p, *cmd_area);
            let cursor_x = cmd_area.x + 1 + cmd.len() as u16;
            frame.set_cursor_position(Position::new(
                cursor_x.min(cmd_area.right().saturating_sub(1)),
                cmd_area.y,
            ));
            return;
        }

        // 5. Copy picker popup if active
        if let Some(ref mut picker) = self.copy_picker {
            // Clear transcript links while the modal overlay covers the screen.
            self.link_overlay.with_mut(|fl| fl.clear_all());
            picker.render(area, frame.buffer_mut());
            if let Some((cx, cy)) = picker.cursor_position(area) {
                frame.set_cursor_position(Position::new(cx, cy));
                return;
            }
        }

        // 6. Model picker popup if active
        if let Some(ref mut picker) = self.model_picker {
            // Clear transcript links while the modal overlay covers the screen.
            self.link_overlay.with_mut(|fl| fl.clear_all());
            picker.render(area, frame.buffer_mut());
            if let Some((cx, cy)) = picker.cursor_position(area) {
                frame.set_cursor_position(Position::new(cx, cy));
                return;
            }
        }

        frame.set_cursor_position(composer_cursor);
    }
}

static RESTORED: AtomicBool = AtomicBool::new(false);

pub struct TerminalGuard;

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        restore_terminal();
    }
}

pub fn restore_terminal() {
    if RESTORED.swap(true, Ordering::SeqCst) {
        return;
    }
    let mut stdout = std::io::stdout();
    let _ = crossterm::terminal::disable_raw_mode();
    let _ = crossterm::execute!(
        stdout,
        crossterm::event::DisableBracketedPaste,
        crossterm::terminal::LeaveAlternateScreen,
        crossterm::cursor::Show
    );
    // Close any open OSC 8 hyperlink, disable alternate scroll mode, and pop title from stack
    let _ = stdout.write_all(b"\x1b]8;;\x1b\\\x1b[?1007l\x1b[23;0t");
    let _ = stdout.flush();
}

pub fn setup_terminal(
    link_overlay: LinkOverlay,
) -> anyhow::Result<(
    ratatui::Terminal<HyperlinkBackend<std::io::Stdout>>,
    TerminalGuard,
)> {
    RESTORED.store(false, Ordering::SeqCst);
    crossterm::terminal::enable_raw_mode()?;
    let mut stdout = std::io::stdout();
    crossterm::execute!(
        stdout,
        crossterm::terminal::EnterAlternateScreen,
        crossterm::event::EnableBracketedPaste,
        crossterm::cursor::Hide
    )?;

    // Push terminal title onto stack and enable alternate scroll
    stdout.write_all(b"\x1b[22;0t\x1b[?1007h")?;
    stdout.flush()?;

    let guard = TerminalGuard;

    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        restore_terminal();
        default_hook(info);
    }));

    let backend = HyperlinkBackend::new(stdout, link_overlay);
    let terminal = ratatui::Terminal::new(backend)?;
    Ok((terminal, guard))
}

/// Drains warning and error notices still queued for the TUI.
fn unseen_warnings(ui_rx: &mut mpsc::UnboundedReceiver<UiEvent>) -> Vec<String> {
    let mut out = Vec::new();
    while let Ok(evt) = ui_rx.try_recv() {
        if let UiEvent::Notice(n) = evt
            && n.kind != crate::chat::NoticeKind::Info
        {
            out.push(n.text);
        }
    }
    out
}

pub async fn run_app(
    mut app: App,
    mut ui_rx: mpsc::UnboundedReceiver<UiEvent>,
    handle: crate::chat::driver::DriverHandle,
) -> anyhow::Result<i32> {
    let (mut terminal, _guard) = setup_terminal(app.link_overlay.clone())?;

    let mut event_stream = crossterm::event::EventStream::new();
    let mut render_interval = tokio::time::interval(std::time::Duration::from_millis(33));
    render_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut sighup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;

    terminal.draw(|f| app.draw(f))?;
    let mut dirty = false;
    let mut trim_rx = app
        .trim_rx
        .take()
        .expect("run_app takes the trim receiver once");
    let mut clipboard_rx = app
        .clipboard_rx
        .take()
        .expect("run_app takes the clipboard receiver once");

    loop {
        if app.should_quit {
            break;
        }

        tokio::select! {
            _ = render_interval.tick() => {
                if app.trim_tick() {
                    dirty = true;
                }
                if dirty || app.activity_changed() {
                    terminal.draw(|f| app.draw(f))?;
                    dirty = false;
                }
            }
            _ = sigterm.recv() => {
                break;
            }
            _ = sighup.recv() => {
                break;
            }
            _ = sigint.recv() => {
                break;
            }
            maybe_event = futures::StreamExt::next(&mut event_stream) => {
                match maybe_event {
                    Some(Ok(event)) => {
                        match event {
                            crossterm::event::Event::Key(key_event) => {
                                app.handle_key(key_event);
                                dirty = true;
                            }
                            crossterm::event::Event::Paste(text) => {
                                app.handle_paste(text);
                                dirty = true;
                            }
                            crossterm::event::Event::Resize(_w, _h) => {
                                dirty = true;
                            }
                            _ => {}
                        }
                    }
                    Some(Err(_)) => {
                        // Pty died or input stream error -> exit cleanly
                        break;
                    }
                    None => break,
                }
            }
            Some(done) = trim_rx.recv() => {
                app.on_trim_done(done);
                dirty = true;
            }
            Some(done) = clipboard_rx.recv() => {
                app.on_clipboard_done(done);
                dirty = true;
            }
            maybe_ui_event = ui_rx.recv() => {
                match maybe_ui_event {
                    Some(event) => {
                        let is_fatal = matches!(&event, UiEvent::Fatal(_));
                        let is_exit = matches!(&event, UiEvent::Exit(_));
                        app.handle_ui_event(event);
                        dirty = true;
                        if is_fatal || is_exit {
                            break;
                        }
                    }
                    None => break,
                }
            }
        }

        if app.pending_dump {
            app.pending_dump = false;
            let older_frames = app.pending_dump_older_frames.take();
            let markdown = match older_frames {
                Some(ref frames) if !frames.is_empty() => {
                    app.transcript.to_markdown_with_older(frames)
                }
                _ => app.transcript.to_markdown(),
            };

            // 1. Drop event_stream so crossterm doesn't read stdin while pager runs
            drop(event_stream);

            // 2. Suspend terminal
            let _ = app.suspend_terminal();

            // 3. Write markdown to tempfile and run pager via tokio::process
            let temp_opt = tempfile::Builder::new()
                .prefix("honk-dump-")
                .suffix(".md")
                .tempfile();

            if let Ok(mut temp) = temp_opt {
                use std::io::Write;
                let _ = temp.write_all(markdown.as_bytes());
                let _ = temp.flush();
                let path = temp.path().to_path_buf();

                let prog = std::env::var("PAGER")
                    .or_else(|_| std::env::var("EDITOR"))
                    .unwrap_or_else(|_| "less -R".to_string());

                let _ = tokio::process::Command::new("sh")
                    .arg("-c")
                    .arg(format!("{} \"$1\"", prog))
                    .arg("sh")
                    .arg(&path)
                    .status()
                    .await;
            }

            // 4. Resume terminal
            let _ = app.resume_terminal();

            // 5. Clear terminal
            let _ = terminal.clear();

            // 6. Recreate event stream
            event_stream = crossterm::event::EventStream::new();

            dirty = true;
        }
    }

    drop(_guard);

    // Join before any process::exit below, so the driver's own shutdown (which
    // waits briefly for a pigeon registration in flight) runs on every exit path.
    let _ = handle.send(UiCommand::Shutdown);
    let _ = handle.join().await;
    // Warnings that arrived after the TUI stopped drawing (a pigeon or oc-tags
    // failure right after a quick `:q`, or one not confirmed by the exit
    // grace) would otherwise be lost; the terminal is restored, so print them.
    for text in unseen_warnings(&mut ui_rx) {
        eprintln!("honk: {text}");
    }

    if let Some(err) = app.fatal_error {
        eprintln!("{err}");
        std::process::exit(1);
    }
    if let Some(code) = app.exit_code {
        std::process::exit(code);
    }

    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unseen_warnings_keeps_warnings_and_errors_only() {
        use crate::chat::Notice;
        let (tx, mut rx) = mpsc::unbounded_channel();
        tx.send(UiEvent::Notice(Notice::info("Tag: fine"))).unwrap();
        tx.send(UiEvent::Notice(Notice::warning("Tag: not applied")))
            .unwrap();
        tx.send(UiEvent::Exit(0)).unwrap();
        tx.send(UiEvent::Notice(Notice::error("boom"))).unwrap();
        assert_eq!(
            unseen_warnings(&mut rx),
            vec!["Tag: not applied".to_string(), "boom".to_string()]
        );
        assert!(unseen_warnings(&mut rx).is_empty());
    }
    use crate::chat::types::NoticeKind;
    use crate::chat::types::{Ownership, RunState};
    use crate::tui::BlockKind;
    use crossterm::event::{KeyEventKind, KeyEventState};
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use serde_json::json;

    fn press(code: KeyCode, modifiers: KeyModifiers) -> KeyEvent {
        KeyEvent {
            code,
            modifiers,
            kind: KeyEventKind::Press,
            state: KeyEventState::empty(),
        }
    }

    fn key(code: KeyCode) -> KeyEvent {
        press(code, KeyModifiers::empty())
    }

    fn ctrl(c: char) -> KeyEvent {
        press(KeyCode::Char(c), KeyModifiers::CONTROL)
    }

    fn shift(c: char) -> KeyEvent {
        press(KeyCode::Char(c), KeyModifiers::SHIFT)
    }

    fn submit(app: &mut App) {
        if app.composer.mode != EditorMode::Normal {
            app.handle_key(key(KeyCode::Esc));
        }
        app.handle_key(key(KeyCode::Enter));
    }

    #[test]
    fn test_insert_enter_inserts_newline_and_normal_enter_submits() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);
        app.composer.mode = EditorMode::Insert;

        type_str(&mut app, "line 1");
        app.handle_key(key(KeyCode::Enter));
        assert!(cmd_rx.try_recv().is_err(), "insert Enter must not submit");
        type_str(&mut app, "line 2");
        assert_eq!(app.get_composer_text(), "line 1\nline 2");

        // Ctrl-Enter in insert mode must not submit
        app.handle_key(press(KeyCode::Enter, KeyModifiers::CONTROL));
        assert!(
            cmd_rx.try_recv().is_err(),
            "insert Ctrl-Enter must not submit"
        );

        // Normal-mode plain Enter submits
        submit(&mut app);
        assert_eq!(
            cmd_rx.try_recv().unwrap(),
            UiCommand::Line("line 1\nline 2".into())
        );
        assert!(app.is_composer_empty());
        assert_eq!(app.composer.mode, EditorMode::Insert);

        // Habitual Enter on an empty composer does not insert a hidden "\n":
        // composer stays empty so Ctrl-C still interrupts and Ctrl-D still quits.
        app.handle_key(key(KeyCode::Enter));
        assert!(app.is_composer_empty());
        app.handle_key(ctrl('c'));
        assert_eq!(cmd_rx.try_recv().unwrap(), UiCommand::Interrupt);
        app.handle_key(ctrl('d'));
        assert_eq!(cmd_rx.try_recv().unwrap(), UiCommand::Eof);

        // Trailing newline (e.g. habitual Enter before Esc+Enter) is stripped on submit.
        app.composer.mode = EditorMode::Insert;
        type_str(&mut app, "hello");
        app.handle_key(key(KeyCode::Enter));
        submit(&mut app);
        assert_eq!(cmd_rx.try_recv().unwrap(), UiCommand::Line("hello".into()));
        assert_eq!(app.history.last().map(String::as_str), Some("hello"));
    }

    #[test]
    fn test_submit_sends_line_and_clears_composer() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);
        app.set_composer_text("hello honk");
        app.composer.mode = EditorMode::Insert;

        submit(&mut app);

        assert_eq!(
            cmd_rx.try_recv().unwrap(),
            UiCommand::Line("hello honk".into())
        );
        assert!(app.is_composer_empty());
        assert_eq!(app.composer.mode, EditorMode::Insert);
    }

    #[test]
    fn test_history_recall() {
        let (cmd_tx, mut _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);
        app.composer.mode = EditorMode::Insert;

        // Submit first prompt
        app.set_composer_text("first prompt");
        submit(&mut app);

        // Submit second prompt
        app.set_composer_text("second prompt");
        submit(&mut app);

        // Recall prev (second prompt)
        app.handle_key(ctrl('p'));
        assert_eq!(app.get_composer_text(), "second prompt");

        // Recall prev again (first prompt)
        app.handle_key(ctrl('p'));
        assert_eq!(app.get_composer_text(), "first prompt");

        // Forward to next (second prompt)
        app.handle_key(ctrl('n'));
        assert_eq!(app.get_composer_text(), "second prompt");

        // Forward past newest restores stash (empty)
        app.handle_key(ctrl('n'));
        assert_eq!(app.get_composer_text(), "");
    }

    #[test]
    fn test_returned_text_refills_composer_when_empty() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);

        let notice = Notice::returned("Your message did not run", "my rejected prompt");

        // When empty: fills composer
        app.handle_ui_event(UiEvent::Notice(notice));
        assert_eq!(app.get_composer_text(), "my rejected prompt");

        // When not empty: does NOT overwrite composer
        app.set_composer_text("user is currently typing something else");
        let notice2 = Notice::returned("Another failure", "another rejected prompt");
        app.handle_ui_event(UiEvent::Notice(notice2));
        assert_eq!(
            app.get_composer_text(),
            "user is currently typing something else"
        );
    }

    #[test]
    fn test_returned_clear_clears_matching_composer_text() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);

        // When composer matches returned_clear: clears composer
        app.set_composer_text("undone prompt");
        let notice = Notice::returned_clear("restored 1 turn", "undone prompt");
        app.handle_ui_event(UiEvent::Notice(notice));
        assert_eq!(app.get_composer_text(), "");

        // When composer has been modified: does NOT clear composer
        app.set_composer_text("undone prompt with user edit");
        let notice2 = Notice::returned_clear("restored 1 turn", "undone prompt");
        app.handle_ui_event(UiEvent::Notice(notice2));
        assert_eq!(app.get_composer_text(), "undone prompt with user edit");

        // When composer is already empty: remains empty
        app.set_composer_text("");
        let notice3 = Notice::returned_clear("restored 1 turn", "undone prompt");
        app.handle_ui_event(UiEvent::Notice(notice3));
        assert_eq!(app.get_composer_text(), "");
    }

    #[test]
    fn test_fast_esc_colon_in_insert_mode_opens_command() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);
        app.composer.mode = EditorMode::Insert;

        // Fast Esc + : arrives as Alt+:
        let alt_colon = press(KeyCode::Char(':'), KeyModifiers::ALT);
        app.handle_key(alt_colon);

        assert_eq!(app.composer.mode, EditorMode::Normal);
        assert_eq!(app.command_line, Some(String::new()));
    }

    #[test]
    fn test_colon_q_sends_eof() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);
        app.composer.mode = EditorMode::Normal;

        // Open command line with ':'
        app.handle_key(key(KeyCode::Char(':')));
        assert_eq!(app.command_line, Some(String::new()));

        // Type 'q'
        app.handle_key(key(KeyCode::Char('q')));
        assert_eq!(app.command_line, Some("q".into()));

        // Enter
        app.handle_key(key(KeyCode::Enter));
        assert_eq!(cmd_rx.try_recv().unwrap(), UiCommand::Eof);
        assert!(app.command_line.is_none());
    }

    #[test]
    fn test_colon_slash_commands() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);
        app.composer.mode = EditorMode::Normal;

        let commands = [
            ("cancel", "/cancel"),
            ("cancel!", "/cancel!"),
            ("drop", "/drop"),
            ("approve", "/approve"),
            ("help", "/help"),
            ("turns 5", "/turns 5"),
            ("turns off", "/turns off"),
            ("compact", "/compact"),
            ("compact now", "/compact now"),
            ("mcp", "/mcp"),
            ("mcp enable slack-ro", "/mcp enable slack-ro"),
            ("model", "/model"),
            ("model claude-opus-5-5", "/model claude-opus-5-5"),
        ];

        for (typed, expected_cmd) in commands {
            app.handle_key(key(KeyCode::Char(':')));
            for c in typed.chars() {
                app.handle_key(key(KeyCode::Char(c)));
            }
            app.handle_key(key(KeyCode::Enter));
            assert_eq!(
                cmd_rx.try_recv().unwrap(),
                UiCommand::Line(expected_cmd.into())
            );
            assert!(app.command_line.is_none());
        }
    }

    #[test]
    fn test_colon_yank() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);
        app.composer.mode = EditorMode::Normal;

        // Feed assistant message chunk
        let chunk = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "messageId": "msg_ast",
                    "content": {
                        "type": "text",
                        "text": "Hello, assistant text here!\n"
                    }
                }
            }
        });
        app.handle_ui_event(UiEvent::Transcript(chunk));

        assert_eq!(
            app.transcript.last_assistant_text(),
            Some("Hello, assistant text here!\n")
        );

        // Execute yank to test buffer (no escape codes leaking to stdout)
        let mut buf = Vec::new();
        app.yank_last_assistant(&mut buf);
        let output = String::from_utf8(buf).unwrap();
        assert!(output.starts_with("\x1b]52;c;"));
        assert!(output.ends_with("\x07"));

        // Refuse with notice when text is above 100 KB base64
        let large_text = "A".repeat(80_000); // 80 KB raw -> ~106 KB base64
        let chunk_large = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "messageId": "msg_large",
                    "content": {
                        "type": "text",
                        "text": large_text
                    }
                }
            }
        });
        app.handle_ui_event(UiEvent::Transcript(chunk_large));

        let mut buf2 = Vec::new();
        app.yank_last_assistant(&mut buf2);
        assert!(buf2.is_empty(), "Large text must not be written to sink");
        // Check that a notice was applied
        let last_block = app.transcript.blocks.last().unwrap();
        assert_eq!(last_block.kind, BlockKind::Notice);
    }

    #[test]
    fn test_colon_dump() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);
        app.composer.mode = EditorMode::Normal;

        let chunk = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "messageId": "msg_dump",
                    "content": {
                        "type": "text",
                        "text": "# Markdown Header\nSome body text\n"
                    }
                }
            }
        });
        app.handle_ui_event(UiEvent::Transcript(chunk));

        // Execute :dump
        app.handle_key(key(KeyCode::Char(':')));
        for c in "dump".chars() {
            app.handle_key(key(KeyCode::Char(c)));
        }
        app.handle_key(key(KeyCode::Enter));

        assert!(app.pending_dump);
        let md = app.transcript.to_markdown();
        assert!(md.contains("Markdown Header"));
    }

    #[test]
    fn test_za_expands_tools_and_zt_toggles_thoughts() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);
        app.composer.mode = EditorMode::Normal;

        // Feed a tool call
        let tool_frame = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "t1",
                    "title": "shell · ls",
                    "status": "completed"
                }
            }
        });
        app.handle_ui_event(UiEvent::Transcript(tool_frame));
        assert!(!app.transcript.tools_expanded);

        // 'z' then 'a' toggles tools
        app.handle_key(key(KeyCode::Char('z')));
        assert_eq!(app.pending_prefix, Some('z'));
        app.handle_key(key(KeyCode::Char('a')));
        assert_eq!(app.pending_prefix, None);
        assert!(app.transcript.tools_expanded);

        // 'z' then 't' toggles thoughts (expanded by default)
        assert!(app.transcript.thoughts_expanded);
        app.handle_key(key(KeyCode::Char('z')));
        app.handle_key(key(KeyCode::Char('t')));
        assert_eq!(app.pending_prefix, None);
        assert!(!app.transcript.thoughts_expanded);

        // 'z' then 'j' toggles json
        assert!(!app.transcript.json_expanded);
        app.handle_key(key(KeyCode::Char('z')));
        app.handle_key(key(KeyCode::Char('j')));
        assert_eq!(app.pending_prefix, None);
        assert!(app.transcript.json_expanded);

        // ':json' toggles json back off
        app.execute_app_command(":json");
        assert!(!app.transcript.json_expanded);
    }

    #[test]
    fn test_scrolling_changes_visible_lines() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);
        app.last_transcript_area = Rect::new(0, 0, 80, 5);
        app.composer.mode = EditorMode::Normal;

        // Feed multiple text blocks
        for i in 0..20 {
            let chunk = json!({
                "method": "session/update",
                "params": {
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "messageId": format!("msg_{i}"),
                        "content": {
                            "type": "text",
                            "text": format!("Line {i}\n")
                        }
                    }
                }
            });
            app.handle_ui_event(UiEvent::Transcript(chunk));
        }

        // Initially follows tail
        let lines_tail = app.viewport.visible_lines(&mut app.transcript, 80, 5);
        let tail_text: Vec<String> = lines_tail.iter().map(|l| l.to_string()).collect();
        assert!(!tail_text.is_empty());

        // Scroll up using Up arrow (3 lines)
        app.handle_key(key(KeyCode::Up));
        let lines_up = app.viewport.visible_lines(&mut app.transcript, 80, 5);
        let up_text: Vec<String> = lines_up.iter().map(|l| l.to_string()).collect();
        assert_ne!(tail_text, up_text);

        // Scroll to top with gg (when composer empty)
        app.handle_key(key(KeyCode::Char('g')));
        app.handle_key(key(KeyCode::Char('g')));
        let lines_top = app.viewport.visible_lines(&mut app.transcript, 80, 5);
        let top_text: Vec<String> = lines_top.iter().map(|l| l.to_string()).collect();
        assert_ne!(up_text, top_text);
        assert!(top_text[0].contains("Line 0"));

        // Scroll to bottom with G
        app.handle_key(shift('G'));
        let lines_bottom = app.viewport.visible_lines(&mut app.transcript, 80, 5);
        let bottom_text: Vec<String> = lines_bottom.iter().map(|l| l.to_string()).collect();
        assert_eq!(tail_text, bottom_text);
    }

    #[test]
    fn test_stopped_state_any_key_sends_retry_attach() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);
        app.composer.mode = EditorMode::Normal;

        app.state_snapshot = Some(StateSnapshot {
            run_state: RunState::Idle,
            ownership: Ownership::Unknown,
            queued_len: 0,
            replaying: false,
            prompt_in_flight: false,
            connection: ConnectionState::Stopped {
                reason: "closed".into(),
            },
            mcp_enabled: Vec::new(),
            model: None,
            known_models: Vec::new(),
            models_listed: false,
            compacting: false,
            awaiting_permission: false,
        });

        // Any key sends RetryAttach AND performs normal key
        app.handle_key(key(KeyCode::Char('j')));
        assert_eq!(cmd_rx.try_recv().unwrap(), UiCommand::RetryAttach);
    }

    #[test]
    fn test_ctrl_c_interrupt_and_leave_insert() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);

        // Normal mode: Ctrl-C sends Interrupt
        app.composer.mode = EditorMode::Normal;
        app.handle_key(ctrl('c'));
        assert_eq!(cmd_rx.try_recv().unwrap(), UiCommand::Interrupt);

        // Insert mode with text: leaves insert mode, does not send interrupt
        app.composer.mode = EditorMode::Insert;
        app.set_composer_text("important draft");
        app.handle_key(ctrl('c'));
        assert!(cmd_rx.try_recv().is_err());
        assert_eq!(app.composer.mode, EditorMode::Normal);
        assert_eq!(app.get_composer_text(), "important draft");

        // Insert mode empty: sends Interrupt
        app.composer.mode = EditorMode::Insert;
        app.set_composer_text("");
        app.handle_key(ctrl('c'));
        assert_eq!(cmd_rx.try_recv().unwrap(), UiCommand::Interrupt);
    }

    #[test]
    fn test_ctrl_c_idle_with_text_clears_composer() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);
        app.composer.mode = EditorMode::Normal;
        app.set_composer_text("some draft in normal mode");

        // When idle and composer non-empty in normal mode: clears composer, does NOT send Interrupt
        app.handle_key(ctrl('c'));
        assert!(app.is_composer_empty());
        assert!(cmd_rx.try_recv().is_err());

        // When composer is now empty in normal mode: sends Interrupt
        app.handle_key(ctrl('c'));
        assert_eq!(cmd_rx.try_recv().unwrap(), UiCommand::Interrupt);

        // When active run is running and composer is non-empty in normal mode: sends Interrupt (does NOT clear)
        app.set_composer_text("draft during active run");
        app.state_snapshot = Some(StateSnapshot {
            run_state: RunState::Running("run_1".into()),
            ownership: Ownership::Own,
            queued_len: 0,
            replaying: false,
            prompt_in_flight: false,
            connection: ConnectionState::Live,
            mcp_enabled: Vec::new(),
            model: None,
            known_models: Vec::new(),
            models_listed: false,
            compacting: false,
            awaiting_permission: false,
        });
        app.handle_key(ctrl('c'));
        assert_eq!(cmd_rx.try_recv().unwrap(), UiCommand::Interrupt);
        assert_eq!(app.get_composer_text(), "draft during active run");
    }

    #[test]
    fn test_fatal_and_exit_events() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);

        app.handle_ui_event(UiEvent::Fatal("Authentication failed".into()));
        assert!(app.should_quit);
        assert_eq!(app.fatal_error, Some("Authentication failed".into()));

        app.should_quit = false;
        app.handle_ui_event(UiEvent::Exit(42));
        assert!(app.should_quit);
        assert_eq!(app.exit_code, Some(42));
    }

    #[test]
    fn test_status_bar_buffer_contents_in_app_draw() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("test_session_id", cmd_tx);
        app.handle_ui_event(UiEvent::Attached {
            result: json!({
                "title": "My Active Session",
                "cwd": "/tmp/test-work",
                "sessionId": "test_session_id"
            }),
        });

        app.handle_ui_event(UiEvent::State(StateSnapshot {
            run_state: RunState::Running("run_1".into()),
            ownership: Ownership::Foreign,
            queued_len: 2,
            replaying: false,
            prompt_in_flight: false,
            connection: ConnectionState::Live,
            mcp_enabled: Vec::new(),
            model: None,
            known_models: Vec::new(),
            models_listed: false,
            compacting: false,
            awaiting_permission: false,
        }));

        let backend = TestBackend::new(100, 20);
        let mut terminal = Terminal::new(backend).unwrap();

        terminal.draw(|f| app.draw(f)).unwrap();

        let buffer = terminal.backend().buffer();
        let buffer_str: String = buffer.content.iter().map(|cell| cell.symbol()).collect();

        assert!(buffer_str.contains("My Active Session — /tmp/test-work"));
        assert!(buffer_str.contains("working · other client"));
        assert!(buffer_str.contains("queued: 2"));
        assert!(buffer_str.contains("live"));
        assert!(buffer_str.contains("INSERT"));
    }

    #[test]
    fn test_status_bar_usage_in_app_draw() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("test_session_id", cmd_tx);
        app.handle_ui_event(UiEvent::Attached {
            result: json!({
                "title": "My Session",
                "cwd": "/tmp/work",
                "sessionId": "test_session_id"
            }),
        });

        let usage_frame = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "usage_update",
                    "used": 45231,
                    "size": 200000,
                    "cost": {
                        "amount": 1.84,
                        "currency": "USD"
                    }
                }
            }
        });
        app.handle_ui_event(UiEvent::Transcript(usage_frame));

        let backend = TestBackend::new(100, 20);
        let mut terminal = Terminal::new(backend).unwrap();

        terminal.draw(|f| app.draw(f)).unwrap();

        let buffer = terminal.backend().buffer();
        let buffer_str: String = buffer.content.iter().map(|cell| cell.symbol()).collect();

        assert!(
            buffer_str.contains("45.2K (23%) · $1.84"),
            "buffer did not contain usage readout: {buffer_str}"
        );
    }

    // ---- composer wrapping and paste ----

    /// Draws `app` on a `w`x`h` test terminal and returns each screen row as a string,
    /// plus the cursor position.
    fn render_rows(app: &mut App, w: u16, h: u16) -> (Vec<String>, Position) {
        let backend = TestBackend::new(w, h);
        let mut terminal = Terminal::new(backend).unwrap();
        terminal.draw(|f| app.draw(f)).unwrap();
        let cursor = terminal.get_cursor_position().unwrap();
        let buffer = terminal.backend().buffer();
        let rows = (0..h)
            .map(|y| (0..w).map(|x| buffer[(x, y)].symbol()).collect::<String>())
            .collect();
        (rows, cursor)
    }

    fn type_str(app: &mut App, text: &str) {
        for ch in text.chars() {
            app.handle_key(key(KeyCode::Char(ch)));
        }
    }

    /// The composer is the bottom block of rows below the status bar; returns (top row, rows).
    fn composer_rows(rows: &[String], status_marker: &str) -> (usize, Vec<String>) {
        let status = rows
            .iter()
            .rposition(|r| r.contains(status_marker))
            .expect("status bar row");
        (status + 1, rows[status + 1..].to_vec())
    }

    #[test]
    fn test_typing_past_width_wraps_and_stays_visible() {
        let (cmd_tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_wrap", cmd_tx);
        // 45 chars at width 20 = 3 visual rows.
        let text = "aaaaaaaaaabbbbbbbbbbccccccccccddddddddddeeeee";
        type_str(&mut app, text);
        assert_eq!(app.get_composer_text(), text);

        let (rows, cursor) = render_rows(&mut app, 20, 12);
        let (top, composer) = composer_rows(&rows, "INSERT");
        assert_eq!(
            composer.len(),
            3,
            "composer grows to 3 visual rows: {rows:#?}"
        );
        assert_eq!(composer[0], "aaaaaaaaaabbbbbbbbbb");
        assert_eq!(composer[1], "ccccccccccdddddddddd");
        assert_eq!(composer[2].trim_end(), "eeeee");
        // Cursor sits right after the last typed char, inside the composer.
        assert_eq!(cursor, Position::new(5, (top + 2) as u16));
    }

    #[test]
    fn test_long_line_taller_than_composer_follows_cursor() {
        let (cmd_tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_wrap", cmd_tx);
        // One logical line of 12 visual rows at width 10; composer caps at 8.
        let text: String = (0..12)
            .map(|i| char::from(b'a' + i as u8).to_string().repeat(10))
            .collect::<String>()
            + "Z";
        type_str(&mut app, &text);

        let (rows, cursor) = render_rows(&mut app, 10, 20);
        let (top, composer) = composer_rows(&rows, "INSERT");
        assert_eq!(composer.len(), 8, "{rows:#?}");
        // The cursor's visual row (the 13th, holding "Z") is the bottom row.
        assert_eq!(composer[7].trim_end(), "Z", "{rows:#?}");
        assert_eq!(composer[6], "llllllllll");
        assert_eq!(cursor, Position::new(1, (top + 7) as u16));

        // Jumping to the start of the line scrolls back to the first visual row.
        app.handle_key(key(KeyCode::Esc));
        app.handle_key(key(KeyCode::Char('0')));
        let (rows, cursor) = render_rows(&mut app, 10, 20);
        let (top, composer) = composer_rows(&rows, "NORMAL");
        assert_eq!(composer[0], "aaaaaaaaaa", "{rows:#?}");
        assert_eq!(cursor, Position::new(0, top as u16));
    }

    #[test]
    fn test_paste_with_carriage_returns_becomes_lines() {
        let (cmd_tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_paste", cmd_tx);
        // tmux and many terminals send CR (or CRLF) between pasted lines.
        app.handle_paste("one\rtwo\r\nthree".to_string());
        assert_eq!(app.get_composer_text(), "one\ntwo\nthree");

        let (rows, _) = render_rows(&mut app, 30, 12);
        let (_, composer) = composer_rows(&rows, "INSERT");
        let composer: Vec<&str> = composer.iter().map(|r| r.trim()).collect();
        assert_eq!(composer, vec!["one", "two", "three"]);
    }

    #[test]
    fn test_side_padding_insets_every_region() {
        let (cmd_tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_pad", cmd_tx);
        let reply = "w".repeat(50);
        app.handle_ui_event(UiEvent::Transcript(json!({
            "method": "session/update",
            "params": {"update": {
                "sessionUpdate": "agent_message_chunk",
                "messageId": "msg_pad",
                "content": {"type": "text", "text": reply}
            }}
        })));
        // 45 chars wrap at the 36-column content width, not the 40-column terminal.
        let text = "a".repeat(36) + "bbbbbbbbb";
        type_str(&mut app, &text);

        let (rows, cursor) = render_rows(&mut app, 40, 16);
        assert_eq!(app.last_transcript_area, Rect::new(2, 0, 36, 13));
        for row in &rows {
            assert!(
                row.starts_with("  ") && row.ends_with("  "),
                "two blank columns each side: {rows:#?}"
            );
        }
        // The reply wraps within the content width.
        let reply_rows: Vec<&str> = rows
            .iter()
            .map(|r| r.trim())
            .filter(|r| r.contains('w'))
            .collect();
        assert_eq!(reply_rows.len(), 2, "{rows:#?}");
        assert!(reply_rows[0].len() <= 36, "{rows:#?}");

        let (top, composer) = composer_rows(&rows, "INSERT");
        assert_eq!(composer[0], format!("  {}  ", "a".repeat(36)));
        assert_eq!(composer[1].trim_end(), "  bbbbbbbbb");
        assert_eq!(cursor, Position::new(2 + 9, (top + 1) as u16));

        // The `:` command line is inset too, and so is its cursor.
        app.handle_key(key(KeyCode::Esc));
        app.handle_key(key(KeyCode::Char(':')));
        type_str(&mut app, "dump");
        let (rows, cursor) = render_rows(&mut app, 40, 16);
        assert_eq!(rows[15].trim_end(), "  :dump");
        assert_eq!(cursor, Position::new(2 + 5, 15));
    }

    #[test]
    fn test_narrow_terminal_drops_side_padding() {
        let (cmd_tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_pad", cmd_tx);
        type_str(&mut app, &"a".repeat(23));
        let (rows, cursor) = render_rows(&mut app, 23, 12);
        let (top, composer) = composer_rows(&rows, "INSERT");
        assert_eq!(composer[0], "a".repeat(23), "{rows:#?}");
        assert_eq!(cursor, Position::new(0, (top + 1) as u16));
        // 24 columns is the narrowest that keeps the padding (20 content columns).
        assert_eq!(content_area(Rect::new(0, 0, 24, 5)), Rect::new(2, 0, 20, 5));
        assert_eq!(content_area(Rect::new(0, 0, 23, 5)), Rect::new(0, 0, 23, 5));
    }

    #[test]
    fn test_paste_long_text_wraps() {
        let (cmd_tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_paste", cmd_tx);
        app.handle_paste("x".repeat(25));
        let (rows, _) = render_rows(&mut app, 10, 12);
        let (_, composer) = composer_rows(&rows, "INSERT");
        let composer: Vec<&str> = composer.iter().map(|r| r.trim_end()).collect();
        assert_eq!(composer, vec!["xxxxxxxxxx", "xxxxxxxxxx", "xxxxx"]);
    }

    #[test]
    fn test_paste_in_insert_mode_goes_at_cursor() {
        let (cmd_tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_paste", cmd_tx);
        type_str(&mut app, "abc");
        app.handle_paste("XYZ".to_string());
        assert_eq!(app.get_composer_text(), "abcXYZ");
        type_str(&mut app, "!");
        assert_eq!(app.get_composer_text(), "abcXYZ!");

        // Mid-line: cursor between 'a' and 'b'.
        let mut app2 = App::new("ses_paste2", mpsc::unbounded_channel().0);
        type_str(&mut app2, "ab");
        app2.handle_key(key(KeyCode::Left));
        app2.handle_paste("1\n2".to_string());
        assert_eq!(app2.get_composer_text(), "a1\n2b");
    }

    #[test]
    fn test_ui_event_model_list_opens_picker_and_captures_keys() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_picker", cmd_tx);

        assert!(app.model_picker.is_none());

        // UiEvent::ModelList arrives -> picker opens
        let models = vec![
            crate::chat::types::ModelItem {
                id: "model-a".to_string(),
                name: "Model A".to_string(),
                source: "configured".to_string(),
                provider: None,
            },
            crate::chat::types::ModelItem {
                id: "model-b".to_string(),
                name: "Model B".to_string(),
                source: "goose".to_string(),
                provider: None,
            },
        ];
        app.handle_ui_event(UiEvent::ModelList {
            provider: None,
            current: Some("model-a".to_string()),
            models,
            warning: None,
        });

        assert!(app.model_picker.is_some());

        // Keys are captured by the picker overlay:
        // Move down to select model-b
        app.handle_key(key(KeyCode::Down));
        let picker = app.model_picker.as_ref().unwrap();
        assert_eq!(picker.selected, Some(3));

        // Pressing Enter on model-b -> sends SetModel { id: model-b, record_recent: true } and closes picker
        app.handle_key(key(KeyCode::Enter));
        assert!(app.model_picker.is_none());

        let cmd = cmd_rx.try_recv().expect("expected /model command");
        assert_eq!(
            cmd,
            UiCommand::SetModel {
                id: "model-b".to_string(),
                provider: None,
                record_recent: true
            }
        );
    }

    #[test]
    fn test_picker_clears_pending_prefix_on_open_and_close() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_prefix", cmd_tx);

        // 1. Prefix is cleared when picker opens
        app.pending_prefix = Some('z');
        app.handle_ui_event(UiEvent::ModelList {
            provider: None,
            current: None,
            models: vec![],
            warning: None,
        });
        assert_eq!(app.pending_prefix, None);

        // 2. Prefix is cleared when picker closes via Esc
        app.pending_prefix = Some('\x18');
        app.handle_key(key(KeyCode::Esc));
        assert!(app.model_picker.is_none());
        assert_eq!(app.pending_prefix, None);

        // 3. Prefix is cleared when picker closes via Enter (Select)
        app.handle_ui_event(UiEvent::ModelList {
            provider: None,
            current: None,
            models: vec![crate::chat::types::ModelItem {
                id: "m1".to_string(),
                name: "m1".to_string(),
                source: "goose".to_string(),
                provider: None,
            }],
            warning: None,
        });
        app.pending_prefix = Some('g');
        app.handle_key(key(KeyCode::Enter));
        assert!(app.model_picker.is_none());
        assert_eq!(app.pending_prefix, None);
    }

    #[test]
    fn test_ctrl_x_m_sends_slash_model() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_ctrl_x", cmd_tx);

        // Ctrl-X then m
        app.handle_key(ctrl('x'));
        assert_eq!(app.pending_prefix, Some('\x18'));
        app.handle_key(key(KeyCode::Char('m')));
        assert_eq!(app.pending_prefix, None);

        let cmd = cmd_rx.try_recv().expect("expected /model command");
        assert_eq!(cmd, UiCommand::Line("/model".to_string()));
    }

    #[test]
    fn test_f2_cycling_fewer_than_2_emits_notice() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_f2", cmd_tx);

        app.state_snapshot = Some(StateSnapshot {
            run_state: crate::chat::types::RunState::Idle,
            ownership: crate::chat::types::Ownership::Unknown,
            queued_len: 0,
            replaying: false,
            prompt_in_flight: false,
            connection: ConnectionState::Live,
            mcp_enabled: Vec::new(),
            model: Some("single-model".to_string()),
            known_models: vec!["single-model".to_string()],
            models_listed: true,
            compacting: false,
            awaiting_permission: false,
        });

        let temp = tempfile::tempdir().unwrap();
        app.recent_dir = Some(temp.path().join("honk"));

        app.handle_key(key(KeyCode::F(2)));
        assert!(cmd_rx.try_recv().is_err());
        let last_block = app.transcript.blocks.last().unwrap();
        assert_eq!(last_block.kind, BlockKind::Notice);
        assert_eq!(
            last_block.notice.as_ref().unwrap().text,
            "no other recent model; use /model to pick one"
        );
    }

    #[test]
    fn test_f2_and_shift_f2_cycle_switches() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_f2_cycle", cmd_tx);

        app.state_snapshot = Some(StateSnapshot {
            run_state: crate::chat::types::RunState::Idle,
            ownership: crate::chat::types::Ownership::Unknown,
            queued_len: 0,
            replaying: false,
            prompt_in_flight: false,
            connection: ConnectionState::Live,
            mcp_enabled: Vec::new(),
            model: Some("model-1".to_string()),
            known_models: vec!["model-1".to_string(), "model-2".to_string()],
            models_listed: true,
            compacting: false,
            awaiting_permission: false,
        });

        let temp = tempfile::tempdir().unwrap();
        crate::chat::recent::record_in(temp.path().join("honk").as_path(), "model-2").unwrap();
        crate::chat::recent::record_in(temp.path().join("honk").as_path(), "model-1").unwrap();
        app.recent_dir = Some(temp.path().join("honk"));

        // F2 -> next after model-1 is model-2
        app.handle_key(key(KeyCode::F(2)));
        let cmd = cmd_rx.try_recv().expect("expected /model command");
        assert_eq!(
            cmd,
            UiCommand::SetModel {
                id: "model-2".to_string(),
                provider: None,
                record_recent: false
            }
        );

        // Shift-F2 -> prev before model-1 is model-2 (wrapping)
        app.handle_key(press(KeyCode::F(2), KeyModifiers::SHIFT));
        let cmd = cmd_rx.try_recv().expect("expected /model command");
        assert_eq!(
            cmd,
            UiCommand::SetModel {
                id: "model-2".to_string(),
                provider: None,
                record_recent: false
            }
        );
    }

    #[test]
    fn test_f2_cycling_three_times_visits_b_c_a_without_reordering_recents() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_f2_3x", cmd_tx);

        let temp = tempfile::tempdir().unwrap();
        // Record in order: C, then B, then A -> recent list is [A, B, C]
        crate::chat::recent::record_in(temp.path().join("honk").as_path(), "model-c").unwrap();
        crate::chat::recent::record_in(temp.path().join("honk").as_path(), "model-b").unwrap();
        crate::chat::recent::record_in(temp.path().join("honk").as_path(), "model-a").unwrap();
        app.recent_dir = Some(temp.path().join("honk"));

        let make_snapshot = |current_model: &str| StateSnapshot {
            run_state: crate::chat::types::RunState::Idle,
            ownership: crate::chat::types::Ownership::Unknown,
            queued_len: 0,
            replaying: false,
            prompt_in_flight: false,
            connection: ConnectionState::Live,
            mcp_enabled: Vec::new(),
            model: Some(current_model.to_string()),
            known_models: vec![
                "model-a".to_string(),
                "model-b".to_string(),
                "model-c".to_string(),
            ],
            models_listed: true,
            compacting: false,
            awaiting_permission: false,
        };

        // Starting with current model A
        app.state_snapshot = Some(make_snapshot("model-a"));

        // 1st F2: next after A in [A, B, C] is B
        app.handle_key(key(KeyCode::F(2)));
        let cmd1 = cmd_rx.try_recv().expect("expected SetModel B");
        assert_eq!(
            cmd1,
            UiCommand::SetModel {
                id: "model-b".to_string(),
                provider: None,
                record_recent: false
            }
        );
        // Apply switch result: model is now B, and recent list is NOT reordered
        app.state_snapshot = Some(make_snapshot("model-b"));
        assert_eq!(
            app.load_recent(),
            vec![
                "model-a".to_string(),
                "model-b".to_string(),
                "model-c".to_string()
            ]
        );

        // 2nd F2: next after B in [A, B, C] is C
        app.handle_key(key(KeyCode::F(2)));
        let cmd2 = cmd_rx.try_recv().expect("expected SetModel C");
        assert_eq!(
            cmd2,
            UiCommand::SetModel {
                id: "model-c".to_string(),
                provider: None,
                record_recent: false
            }
        );
        // Apply switch result: model is now C, recents still [A, B, C]
        app.state_snapshot = Some(make_snapshot("model-c"));
        assert_eq!(
            app.load_recent(),
            vec![
                "model-a".to_string(),
                "model-b".to_string(),
                "model-c".to_string()
            ]
        );

        // 3rd F2: next after C in [A, B, C] wraps to A
        app.handle_key(key(KeyCode::F(2)));
        let cmd3 = cmd_rx.try_recv().expect("expected SetModel A");
        assert_eq!(
            cmd3,
            UiCommand::SetModel {
                id: "model-a".to_string(),
                provider: None,
                record_recent: false
            }
        );
        // Apply switch result: model is now A, recents still [A, B, C]
        app.state_snapshot = Some(make_snapshot("model-a"));
        assert_eq!(
            app.load_recent(),
            vec![
                "model-a".to_string(),
                "model-b".to_string(),
                "model-c".to_string()
            ]
        );
    }

    #[test]
    fn test_f2_recents_not_filtered_before_models_listed() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_f2_not_listed", cmd_tx);

        // Before _honk/model/list reply arrives, models_listed is false,
        // and known_models only has goose's stale static list.
        app.state_snapshot = Some(StateSnapshot {
            run_state: crate::chat::types::RunState::Idle,
            ownership: crate::chat::types::Ownership::Unknown,
            queued_len: 0,
            replaying: false,
            prompt_in_flight: false,
            connection: ConnectionState::Live,
            mcp_enabled: Vec::new(),
            model: Some("custom-author-model-1".to_string()),
            known_models: vec!["goose-stale-model".to_string()],
            models_listed: false,
            compacting: false,
            awaiting_permission: false,
        });

        let temp = tempfile::tempdir().unwrap();
        crate::chat::recent::record_in(temp.path().join("honk").as_path(), "custom-author-model-2")
            .unwrap();
        crate::chat::recent::record_in(temp.path().join("honk").as_path(), "custom-author-model-1")
            .unwrap();
        app.recent_dir = Some(temp.path().join("honk"));

        // F2 should NOT filter out custom-author-model-2 even though it's not in known_models yet
        app.handle_key(key(KeyCode::F(2)));
        let cmd = cmd_rx.try_recv().expect("expected SetModel command");
        assert_eq!(
            cmd,
            UiCommand::SetModel {
                id: "custom-author-model-2".to_string(),
                provider: None,
                record_recent: false
            }
        );
    }

    #[test]
    fn test_picker_opens_closes_command_line() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_picker_cmd", cmd_tx);

        // Colon command line is open
        app.command_line = Some("model".to_string());
        assert!(app.command_line.is_some());

        // UiEvent::ModelList arrives
        app.handle_ui_event(UiEvent::ModelList {
            provider: None,
            current: None,
            models: vec![],
            warning: None,
        });

        // Command line must be closed
        assert!(app.command_line.is_none());
        assert!(app.model_picker.is_some());
    }

    fn quote_app() -> (App, mpsc::UnboundedReceiver<UiCommand>) {
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_q", cmd_tx);
        app.trim_backend = TrimBackend::Record;
        (app, cmd_rx)
    }

    fn last_notice(app: &App) -> String {
        let last = app.transcript.blocks.last().unwrap();
        assert_eq!(last.kind, BlockKind::Notice);
        last.text.clone()
    }

    fn last_notice_kind(app: &App) -> NoticeKind {
        let last = app.transcript.blocks.last().unwrap();
        last.notice.as_ref().expect("a notice").kind
    }

    fn quoted(header: &str, lines: &[&str]) -> honk_wire::quote::QuotedReply {
        honk_wire::quote::QuotedReply {
            header: header.into(),
            passages: vec![lines.iter().map(|l| l.to_string()).collect()],
            prefills: Vec::new(),
            in_progress: false,
        }
    }

    /// An untrimmed answer: two replies.
    fn full_reply() -> QuoteReply {
        QuoteReply {
            replies: vec![
                quoted("# 11-19 10:01 (you)", &["reply one"]),
                quoted("# 11-19 10:02 (wake: mail)", &["reply two", "", "more"]),
            ],
            notices: vec!["quoted 2 replies since your last prompt, untrimmed".into()],
            ..Default::default()
        }
    }
    const FULL_TEXT: &str =
        "# 11-19 10:01 (you)\n> reply one\n\n# 11-19 10:02 (wake: mail)\n> reply two\n>\n> more";

    fn answer(app: &mut App, result: Result<QuoteReply, &str>) {
        let seq = app.trim.as_ref().expect("a quote is pending").seq;
        app.on_trim_done(TrimDone {
            seq,
            result: result.map_err(str::to_string),
        });
    }

    #[test]
    fn test_slash_quote_asks_honkd_and_fills_maximized_normal_composer() {
        let (mut app, mut cmd_rx) = quote_app();
        type_str(&mut app, "/quote 2");
        submit(&mut app);
        assert!(cmd_rx.try_recv().is_err(), "/quote must not go upstream");
        let t = app.trim.as_ref().expect("asked");
        assert_eq!(t.req.session_id, "ses_q");
        assert_eq!(
            (t.req.pick.clone(), t.req.full),
            (Pick::Last { n: 2 }, false)
        );
        assert_eq!(t.req.tag, None, "honkd picks the program");
        assert!(t.req.quote_id.is_some());
        assert!(
            last_notice(&app).starts_with(
                "trimming the last 2 replies to what needs you; Ctrl-C cancels, /quote full 2 skips the model"
            ),
            "{}",
            last_notice(&app)
        );
        assert!(app.is_composer_empty());
        answer(&mut app, Ok(full_reply()));
        assert!(app.trim.is_none());
        assert_eq!(app.get_composer_text(), FULL_TEXT);
        assert_eq!(app.composer.mode, EditorMode::Normal);
        assert_eq!(app.composer.cursor, edtui::Index2::new(0, 0));
        assert!(app.composer_maximized);
        assert!(app.history.is_empty());
        assert!(last_notice(&app).contains("untrimmed"));
        assert_eq!(last_notice_kind(&app), NoticeKind::Info);
    }

    #[test]
    fn test_quote_forms_map_to_requests() {
        for (arg, pick, full) in [
            ("quote", Pick::Since, false),
            ("quote prev", Pick::Prev, false),
            ("quote 7", Pick::Last { n: 7 }, false),
            ("quote full", Pick::Since, true),
            ("quote all", Pick::Since, true),
            ("quote full 2", Pick::Last { n: 2 }, true),
            ("quote all 2", Pick::Last { n: 2 }, true),
            ("quote 2 all", Pick::Last { n: 2 }, true),
            ("quote full prev", Pick::Prev, true),
            (
                "quote since 00:07",
                Pick::Time {
                    from: "00:07".into(),
                    to: None,
                },
                false,
            ),
            (
                "quote since 9:05",
                Pick::Time {
                    from: "09:05".into(),
                    to: None,
                },
                false,
            ),
            (
                "quote since 12-27 00:07",
                Pick::Time {
                    from: "12-27 00:07".into(),
                    to: None,
                },
                false,
            ),
            (
                "quote full since 00:07",
                Pick::Time {
                    from: "00:07".into(),
                    to: None,
                },
                true,
            ),
            (
                "quote since 00:07 full",
                Pick::Time {
                    from: "00:07".into(),
                    to: None,
                },
                true,
            ),
            (
                "quote all since 12-27 00:07",
                Pick::Time {
                    from: "12-27 00:07".into(),
                    to: None,
                },
                true,
            ),
        ] {
            let (mut app, _rx) = quote_app();
            app.execute_app_command(arg);
            let t = app.trim.as_ref().expect(arg);
            assert_eq!((t.req.pick.clone(), t.req.full), (pick, full), "{arg}");
            let notice = app.transcript.blocks.last().map(|b| b.text.clone());
            assert_eq!(
                notice.is_some_and(|n| n.starts_with("trimming ")),
                !full,
                "{arg}"
            );
        }
    }

    #[test]
    fn test_colon_quote_keeps_draft_below() {
        let (mut app, mut cmd_rx) = quote_app();
        app.set_composer_text("my draft");
        app.execute_app_command("quote full 1");
        assert!(cmd_rx.try_recv().is_err());
        answer(&mut app, Ok(full_reply()));
        assert_eq!(app.get_composer_text(), format!("{FULL_TEXT}\n\nmy draft"));
        assert_eq!(app.composer.cursor, edtui::Index2::new(0, 0));
        assert_eq!(app.composer.mode, EditorMode::Normal);
    }

    #[test]
    fn test_quote_with_nothing_to_quote_warns() {
        for (empty, msg) in [
            (Empty::NoReplies, "no replies to quote"),
            (
                Empty::NothingSince,
                "no replies since your last prompt; /quote N quotes the last N replies",
            ),
        ] {
            let (mut app, _rx) = quote_app();
            app.execute_app_command("quote");
            answer(
                &mut app,
                Ok(QuoteReply {
                    empty: Some(empty),
                    notices: vec![msg.into()],
                    ..Default::default()
                }),
            );
            assert!(app.is_composer_empty());
            assert!(!app.composer_maximized);
            assert_eq!(last_notice(&app), msg);
            assert_eq!(last_notice_kind(&app), NoticeKind::Warning);
        }
    }

    #[test]
    fn test_trimmed_answer_loads_summary_and_passages_with_warnings() {
        let (mut app, _rx) = quote_app();
        app.execute_app_command("quote");
        let mut r = QuoteReply {
            summary: Some("# honk: trimmed by m, kept 2 of 9 lines from 1 of 2 replies".into()),
            replies: vec![quoted("# T1 (wake: mail) · ask", &["a"])],
            notices: vec!["trimmed 2 replies since your last prompt to what needs you".into()],
            warnings: vec!["1 of 2 trim calls failed (x); their replies are quoted in full".into()],
            model: Some("m".into()),
            ..Default::default()
        };
        r.replies[0].passages.push(vec!["b".into()]);
        answer(&mut app, Ok(r));
        assert_eq!(
            app.get_composer_text(),
            "# honk: trimmed by m, kept 2 of 9 lines from 1 of 2 replies\n\n\
             # T1 (wake: mail) · ask\n> a\n# …\n> b"
        );
        assert!(last_notice(&app).contains("1 of 2 trim calls failed"));
        assert_eq!(last_notice_kind(&app), NoticeKind::Warning);
    }

    #[test]
    fn test_trim_keeping_nothing_says_so_and_leaves_the_composer() {
        let (mut app, _rx) = quote_app();
        app.execute_app_command("quote");
        answer(
            &mut app,
            Ok(QuoteReply {
                empty: Some(Empty::NothingKept),
                notices: vec![
                    "trimmed 3 replies".into(),
                    "the model found nothing that needs you; /quote full quotes them all".into(),
                ],
                ..Default::default()
            }),
        );
        assert!(app.is_composer_empty());
        assert!(last_notice(&app).contains("nothing that needs you"));
        assert_eq!(last_notice_kind(&app), NoticeKind::Info);
    }

    #[test]
    fn test_honkd_failure_warns() {
        let (mut app, _rx) = quote_app();
        app.execute_app_command("quote");
        answer(
            &mut app,
            Err("unknown session ses_q: honkd has no log for it"),
        );
        assert!(app.is_composer_empty());
        assert_eq!(
            last_notice(&app),
            "/quote failed: unknown session ses_q: honkd has no log for it"
        );
        let (cmd_tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_q", cmd_tx);
        app.execute_app_command("quote");
        assert!(app.trim.is_none());
        assert!(last_notice(&app).contains("needs honkd"));
    }

    #[test]
    fn test_ctrl_c_cancels_the_trim_without_interrupting_the_run() {
        let (mut app, mut cmd_rx) = quote_app();
        app.execute_app_command("quote");
        let seq = app.trim.as_ref().unwrap().seq;
        app.handle_key(ctrl('c'));
        assert!(app.trim.is_none());
        assert!(cmd_rx.try_recv().is_err(), "no Interrupt");
        assert!(last_notice(&app).contains("trim cancelled"));
        assert!(last_notice(&app).contains("/quote full quotes the same replies"));
        // A late answer for the cancelled quote is ignored.
        app.on_trim_done(TrimDone {
            seq,
            result: Ok(full_reply()),
        });
        assert!(app.is_composer_empty());
        // The next Ctrl-C is an ordinary interrupt again.
        app.handle_key(ctrl('c'));
        assert_eq!(cmd_rx.try_recv().unwrap(), UiCommand::Interrupt);
    }

    #[test]
    fn test_text_typed_while_trimming_stays_below_with_its_cursor() {
        let (mut app, _rx) = quote_app();
        app.execute_app_command("quote");
        type_str(&mut app, "typing");
        assert_eq!(app.composer.mode, EditorMode::Insert);
        answer(&mut app, Ok(full_reply()));
        let text = app.get_composer_text();
        assert_eq!(text, format!("{FULL_TEXT}\n\ntyping"));
        assert_eq!(app.composer.mode, EditorMode::Insert, "mode left alone");
        assert_eq!(app.composer.cursor, edtui::Index2::new(8, 6));
    }

    #[test]
    fn test_ctrl_c_with_a_draft_while_trimming_keeps_its_usual_meaning() {
        let (mut app, mut cmd_rx) = quote_app();
        app.execute_app_command("quote");
        type_str(&mut app, "draft");
        app.handle_key(ctrl('c'));
        assert!(app.trim.is_some(), "the trim keeps running");
        assert_eq!(
            app.composer.mode,
            EditorMode::Normal,
            "Ctrl-C left insert mode"
        );
        assert!(cmd_rx.try_recv().is_err());
    }

    #[test]
    fn test_sending_a_prompt_or_an_untrimmed_quote_cancels_the_trim() {
        let (mut app, mut cmd_rx) = quote_app();
        app.execute_app_command("quote");
        type_str(&mut app, "go ahead");
        submit(&mut app);
        assert!(app.trim.is_none());
        assert_eq!(
            cmd_rx.try_recv().unwrap(),
            UiCommand::Line("go ahead".into())
        );
        assert!(last_notice(&app).contains("you sent a prompt"));

        let (mut app, _rx) = quote_app();
        app.execute_app_command("quote");
        let first = app.trim.as_ref().unwrap().seq;
        app.execute_app_command("quote full 1");
        let t = app.trim.as_ref().expect("the untrimmed quote");
        assert!(t.seq != first && t.req.full);
        assert!(
            app.transcript
                .blocks
                .iter()
                .any(|b| b.text.contains("trim cancelled for the untrimmed quote"))
        );
    }

    #[test]
    fn test_second_bare_quote_while_trimming_warns() {
        let (mut app, _rx) = quote_app();
        app.execute_app_command("quote");
        let seq = app.trim.as_ref().unwrap().seq;
        app.execute_app_command("quote");
        assert_eq!(app.trim.as_ref().unwrap().seq, seq);
        assert!(last_notice(&app).contains("already trimming"));
    }

    #[test]
    fn test_quote_bad_arg_and_literal_escape() {
        let (mut app, mut cmd_rx) = quote_app();
        for bad in [
            "quote zero",
            "quote 0",
            "quote full full",
            "quote 2 3",
            "quote prev 2",
        ] {
            app.execute_app_command(bad);
            assert!(app.is_composer_empty(), "{bad}");
            assert!(last_notice(&app).contains("invalid /quote"), "{bad}");
        }
        assert!(
            app.transcript
                .blocks
                .last()
                .unwrap()
                .text
                .contains("invalid /quote")
        );
        // `//quote` is the literal escape and goes upstream untouched.
        type_str(&mut app, "//quote");
        submit(&mut app);
        assert_eq!(
            cmd_rx.try_recv().unwrap(),
            UiCommand::Line("//quote".into())
        );
        // `/quoted` is not the command.
        type_str(&mut app, "/quoted");
        submit(&mut app);
        assert_eq!(
            cmd_rx.try_recv().unwrap(),
            UiCommand::Line("/quoted".into())
        );
    }

    #[test]
    fn test_quote_since_time_notes_and_errors() {
        let (mut app, _rx) = quote_app();

        // Inline `--` separates digit-leading notes from the time.
        app.set_composer_text("/quote since 00:07 -- 12:30 check this");
        submit(&mut app);
        let t = app.trim.as_ref().expect("trim started");
        assert_eq!(
            t.req.pick,
            Pick::Time {
                from: "00:07".into(),
                to: None,
            }
        );
        assert_eq!(t.req.notes.as_deref(), Some("12:30 check this"));
        assert!(last_notice(&app).contains("since 00:07"));
        assert!(last_notice(&app).contains("/quote full since 00:07"));
        app.cancel_trim();

        // Multi-line notes starting with digits.
        app.set_composer_text("/quote since 12-27 00:07\n42 things to check");
        submit(&mut app);
        let t = app.trim.as_ref().expect("trim started");
        assert_eq!(
            t.req.pick,
            Pick::Time {
                from: "12-27 00:07".into(),
                to: None,
            }
        );
        assert_eq!(t.req.notes.as_deref(), Some("42 things to check"));
        app.cancel_trim();

        // `:quote since <time> --` pulls pre-typed digit-leading notes from composer.
        app.set_composer_text("12-28 01:00 looks fine");
        app.execute_app_command("quote since 00:07 --");
        let t = app.trim.as_ref().expect("trim started");
        assert_eq!(
            t.req.pick,
            Pick::Time {
                from: "00:07".into(),
                to: None,
            }
        );
        assert_eq!(t.req.notes.as_deref(), Some("12-28 01:00 looks fine"));
        app.cancel_trim();

        // Missing time after `since`.
        app.execute_app_command("quote since");
        assert!(app.trim.is_none());
        assert!(last_notice(&app).contains("/quote since requires a time"));

        // Invalid time formats and unseparated trailing tokens.
        for bad in [
            "quote since 25:00",
            "quote since 02-30 00:07",
            "quote since 12-27",
            "quote since 00:07 extra",
            "quote since 00:07 12:30 note",
            "quote since noon",
        ] {
            app.execute_app_command(bad);
            assert!(app.trim.is_none(), "{bad}");
            assert!(
                last_notice(&app).contains("invalid time"),
                "{bad} -> {}",
                last_notice(&app)
            );
        }
    }

    #[test]
    fn test_slash_yank_stays_local() {
        let (mut app, mut cmd_rx) = quote_app();
        type_str(&mut app, "/yank");
        submit(&mut app);
        assert!(cmd_rx.try_recv().is_err());
        assert!(app.is_composer_empty());
    }

    #[test]
    fn test_copy_session_id_osc52_and_notice() {
        use base64::Engine;

        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("20261201_57", cmd_tx);

        let mut buf = Vec::new();
        app.copy_session_id(&mut buf);
        let expected_b64 = base64::prelude::BASE64_STANDARD.encode("20261201_57");
        assert_eq!(
            String::from_utf8(buf).unwrap(),
            format!("\x1b]52;c;{expected_b64}\x07")
        );
        let last_block = app.transcript.blocks.last().unwrap();
        assert_eq!(last_block.kind, BlockKind::Notice);
        assert_eq!(last_block.text, "copied 20261201_57");

        // Empty session id warns and emits nothing.
        app.session_id.clear();
        let mut buf_empty = Vec::new();
        app.copy_session_id(&mut buf_empty);
        assert!(buf_empty.is_empty());
        let last_block = app.transcript.blocks.last().unwrap();
        assert_eq!(last_block.kind, BlockKind::Notice);
        assert_eq!(last_block.text, "no session id yet");
    }

    #[test]
    fn test_slash_colon_and_zi_copy_session_id() {
        use base64::Engine;

        let (mut app, mut cmd_rx) = quote_app();
        let expected_osc = format!(
            "\x1b]52;c;{}\x07",
            base64::prelude::BASE64_STANDARD.encode("ses_q")
        );
        app.composer.mode = EditorMode::Normal;

        // `zi` in normal mode with empty composer
        app.handle_key(KeyEvent::new(KeyCode::Char('z'), KeyModifiers::NONE));
        app.handle_key(KeyEvent::new(KeyCode::Char('i'), KeyModifiers::NONE));
        assert!(cmd_rx.try_recv().is_err());
        assert_eq!(last_notice(&app), "copied ses_q");
        assert_eq!(
            String::from_utf8(app.osc52_buf.clone()).unwrap(),
            expected_osc
        );

        // `zi` in normal mode with draft text preserves composer content
        app.osc52_buf.clear();
        app.set_composer_text("draft reply");
        app.composer.mode = EditorMode::Normal;
        app.handle_key(KeyEvent::new(KeyCode::Char('z'), KeyModifiers::NONE));
        app.handle_key(KeyEvent::new(KeyCode::Char('i'), KeyModifiers::NONE));
        assert!(cmd_rx.try_recv().is_err());
        assert_eq!(app.get_composer_text(), "draft reply");
        assert_eq!(last_notice(&app), "copied ses_q");
        assert_eq!(
            String::from_utf8(app.osc52_buf.clone()).unwrap(),
            expected_osc
        );

        // `:id` command stays local
        app.osc52_buf.clear();
        app.execute_app_command(":id");
        assert!(cmd_rx.try_recv().is_err());
        assert_eq!(last_notice(&app), "copied ses_q");
        assert_eq!(
            String::from_utf8(app.osc52_buf.clone()).unwrap(),
            expected_osc
        );

        // `/id` stays local and clears composer
        app.osc52_buf.clear();
        app.set_composer_text("");
        app.composer.mode = EditorMode::Insert;
        type_str(&mut app, "/id");
        submit(&mut app);
        assert!(cmd_rx.try_recv().is_err());
        assert!(app.is_composer_empty());
        assert_eq!(last_notice(&app), "copied ses_q");
        assert_eq!(
            String::from_utf8(app.osc52_buf.clone()).unwrap(),
            expected_osc
        );

        // `//id` goes upstream untouched
        app.composer.mode = EditorMode::Insert;
        type_str(&mut app, "//id");
        submit(&mut app);
        assert_eq!(cmd_rx.try_recv().unwrap(), UiCommand::Line("//id".into()));
    }

    #[test]
    fn test_quote_with_multiline_and_inline_notes_sends_notes_and_loads_prefills() {
        let (mut app, mut cmd_rx) = quote_app();
        app.set_composer_text("/quote 5\nyes, ship v2\nask Sam");
        app.composer.mode = EditorMode::Normal;
        submit(&mut app);
        assert!(cmd_rx.try_recv().is_err());
        let t = app.trim.as_ref().expect("pending");
        assert_eq!(t.req.pick, Pick::Last { n: 5 });
        assert!(!t.req.full);
        assert_eq!(t.req.notes.as_deref(), Some("yes, ship v2\nask Sam"));
        assert!(last_notice(&app).contains("with your notes"));
        assert!(app.is_composer_empty());

        let mut rep = quoted("# T1 (wake: mail) · ask", &["ship v2?"]);
        rep.prefills = vec![Some("yes, ship v2".into())];
        answer(
            &mut app,
            Ok(QuoteReply {
                summary: Some("# honk: trimmed".into()),
                replies: vec![rep],
                unmatched_notes: vec!["ask Sam".into()],
                ..Default::default()
            }),
        );
        assert_eq!(
            app.get_composer_text(),
            "# honk: trimmed\n\n# T1 (wake: mail) · ask\n> ship v2?\n\nyes, ship v2\n\n# unmatched notes\nask Sam"
        );

        // Inline `-- <notes>` on `/quote` and `:quote`.
        let (mut app, _rx) = quote_app();
        app.set_composer_text("/quote prev -- hold off on migration");
        app.composer.mode = EditorMode::Normal;
        submit(&mut app);
        let t = app.trim.as_ref().expect("pending");
        assert_eq!(t.req.pick, Pick::Prev);
        assert_eq!(t.req.notes.as_deref(), Some("hold off on migration"));

        let (mut app, _rx) = quote_app();
        app.execute_app_command("quote -- single note");
        let t = app.trim.as_ref().expect("pending");
        assert_eq!(t.req.pick, Pick::Since);
        assert_eq!(t.req.notes.as_deref(), Some("single note"));
    }

    #[test]
    fn test_quote_n_with_unmatched_notes_shows_skipped_hint_in_composer() {
        let (mut app, _rx) = quote_app();
        app.set_composer_text("/quote 3\nnote about earlier reply");
        app.composer.mode = EditorMode::Normal;
        submit(&mut app);
        answer(
            &mut app,
            Ok(QuoteReply {
                summary: Some("# honk: trimmed".into()),
                replies: vec![quoted("# T1 (wake: mail) · ask", &["ship v2?"])],
                unmatched_notes: vec!["note about earlier reply".into()],
                skipped_since_last_prompt: Some(8),
                ..Default::default()
            }),
        );
        assert_eq!(
            app.get_composer_text(),
            "# honk: trimmed\n\n\
             # T1 (wake: mail) · ask\n> ship v2?\n\n\
             # unmatched notes\n\
             # 8 earlier replies since your last prompt were not searched; try /quote\n\
             note about earlier reply"
        );

        // No warning when all notes matched even if replies were skipped.
        let (mut app, _rx) = quote_app();
        app.set_composer_text("/quote 3\nyes");
        app.composer.mode = EditorMode::Normal;
        submit(&mut app);
        let mut rep = quoted("# T1 (wake: mail) · ask", &["ship v2?"]);
        rep.prefills = vec![Some("yes".into())];
        answer(
            &mut app,
            Ok(QuoteReply {
                summary: Some("# honk: trimmed".into()),
                replies: vec![rep],
                skipped_since_last_prompt: Some(8),
                ..Default::default()
            }),
        );
        assert!(!app.get_composer_text().contains("not searched"));

        // No warning for plain `/quote` (nothing skipped).
        let (mut app, _rx) = quote_app();
        app.set_composer_text("/quote\nleftover");
        app.composer.mode = EditorMode::Normal;
        submit(&mut app);
        answer(
            &mut app,
            Ok(QuoteReply {
                summary: Some("# honk: trimmed".into()),
                replies: vec![quoted("# T1 (wake: mail) · ask", &["ship v2?"])],
                unmatched_notes: vec!["leftover".into()],
                skipped_since_last_prompt: None,
                ..Default::default()
            }),
        );
        assert!(!app.get_composer_text().contains("not searched"));
    }

    #[test]
    fn test_colon_quote_uses_pretyped_composer_with_dash_and_restores_on_cancel_error_or_old_honkd()
    {
        // Plain `:quote` keeps composer draft below unchanged.
        let (mut app, _rx) = quote_app();
        app.set_composer_text("my draft");
        app.execute_app_command("quote");
        let t = app.trim.as_ref().expect("pending");
        assert_eq!(t.req.notes, None);
        assert_eq!(app.get_composer_text(), "my draft");

        // `:quote --` sends pre-typed composer text as notes.
        let (mut app, mut cmd_rx) = quote_app();
        app.set_composer_text("- ship v2\n- check logs");
        app.execute_app_command("quote --");
        assert!(cmd_rx.try_recv().is_err());
        assert!(app.is_composer_empty(), "notes moved into request");
        let t = app.trim.as_ref().expect("pending");
        assert_eq!(t.req.pick, Pick::Since);
        assert_eq!(t.req.notes.as_deref(), Some("- ship v2\n- check logs"));

        // Ctrl-C cancels and restores notes so nothing is lost.
        app.handle_key(ctrl('c'));
        assert!(app.trim.is_none());
        assert_eq!(app.get_composer_text(), "- ship v2\n- check logs");

        // Error from honkd also restores notes.
        app.execute_app_command("quote 3 --");
        assert!(app.is_composer_empty());
        answer(&mut app, Err("boom"));
        assert_eq!(app.get_composer_text(), "- ship v2\n- check logs");
        assert!(last_notice(&app).contains("/quote failed: boom"));

        // Older honkd ignoring notes (neither prefills nor unmatchedNotes): warns and keeps notes.
        app.execute_app_command("quote --");
        answer(&mut app, Ok(full_reply()));
        assert!(
            app.transcript
                .blocks
                .iter()
                .any(|b| b.text.contains("honkd ignored your notes"))
        );
        assert!(
            app.get_composer_text()
                .ends_with("# unmatched notes\n- ship v2\n- check logs"),
            "{}",
            app.get_composer_text()
        );

        // Sending a prompt while guided trim is running restores notes into the composer.
        let (mut app, mut cmd_rx) = quote_app();
        app.set_composer_text("/quote -- keep me");
        app.composer.mode = EditorMode::Normal;
        submit(&mut app);
        app.composer.mode = EditorMode::Insert;
        type_str(&mut app, "go ahead");
        submit(&mut app);
        assert_eq!(
            cmd_rx.try_recv().unwrap(),
            UiCommand::Line("go ahead".into())
        );
        assert_eq!(app.get_composer_text(), "keep me");

        // Replacing a guided trim with `/quote full` preserves the cancelled notes as draft.
        let (mut app, _rx) = quote_app();
        app.set_composer_text("/quote -- keep me too");
        app.composer.mode = EditorMode::Normal;
        submit(&mut app);
        app.execute_app_command("quote full 1");
        answer(&mut app, Ok(full_reply()));
        assert!(
            app.get_composer_text().ends_with("\n\nkeep me too"),
            "{}",
            app.get_composer_text()
        );
    }

    #[test]
    fn test_quote_more_before_any_quote_and_deploy_skew_warn_without_touching_composer() {
        // No quote taken in this view yet.
        let (mut app, _rx) = quote_app();
        app.set_composer_text("my draft");
        app.execute_app_command("quote more");
        assert!(app.trim.is_none());
        assert_eq!(app.get_composer_text(), "my draft");
        assert!(last_notice(&app).contains("no /quote in this view yet"));

        // Deploy skew: older honkd succeeded without `lastReplyId`.
        let (mut app, _rx) = quote_app();
        app.execute_app_command("quote full");
        answer(&mut app, Ok(full_reply())); // last_reply_id is None
        let before = app.get_composer_text();
        app.execute_app_command("quote more");
        assert!(app.trim.is_none());
        assert_eq!(app.get_composer_text(), before);
        assert!(last_notice(&app).contains("honkd didn't report a reply id"));
    }

    #[test]
    fn test_quote_more_appends_to_end_preserving_edits_cursor_and_advances_anchor() {
        let (mut app, _rx) = quote_app();
        app.execute_app_command("quote");
        let mut r1 = full_reply();
        r1.last_reply_id = Some("a2".into());
        answer(&mut app, Ok(r1));
        assert_eq!(app.last_quote_id.as_deref(), Some("a2"));

        // User types an answer inside the quote screen and places cursor on row 1, col 3.
        let edited = format!("{}\n\nmy typed answer", app.get_composer_text());
        app.set_composer_text(&edited);
        app.composer.mode = EditorMode::Normal;
        app.composer.cursor = edtui::Index2::new(1, 3);
        app.composer_scroll = 2;

        // `:quote more` sends Pick::After { id: "a2", inclusive: false } without touching the composer.
        app.execute_app_command("quote more");
        let t = app.trim.as_ref().expect("pending :quote more");
        assert_eq!(
            t.req.pick,
            Pick::After {
                id: "a2".into(),
                inclusive: false,
            }
        );
        assert!(!t.req.full);
        assert!(t.append);
        assert_eq!(t.req.notes, None);
        assert_eq!(app.get_composer_text(), edited);
        assert!(
            last_notice(&app).contains(":quote more full skips the model"),
            "{}",
            last_notice(&app)
        );

        // User keeps editing in Insert mode while `:quote more` is trimming.
        app.composer.mode = EditorMode::Insert;
        let mid_edit = format!("{edited} (still typing)");
        app.set_composer_text(&mid_edit);
        app.composer.cursor = edtui::Index2::new(2, 5);
        app.composer_scroll = 1;

        // Reply arrives: appended to the end, existing text + cursor + mode + scroll untouched.
        answer(
            &mut app,
            Ok(QuoteReply {
                summary: Some(
                    "# honk: trimmed by m, kept 1 of 10 lines from 1 of 1 replies".into(),
                ),
                replies: vec![quoted("# 11-19 10:05 (wake: ci) · ask", &["new question?"])],
                notices: vec!["trimmed 1 reply since your last quote to what needs you".into()],
                last_reply_id: Some("a3".into()),
                ..Default::default()
            }),
        );
        assert_eq!(app.last_quote_id.as_deref(), Some("a3"));
        assert_eq!(app.composer.cursor, edtui::Index2::new(2, 5));
        assert_eq!(app.composer.mode, EditorMode::Insert);
        assert_eq!(app.composer_scroll, 1);
        assert!(app.composer_maximized);
        assert_eq!(
            app.get_composer_text(),
            format!(
                "{mid_edit}\n\n\
                 # honk: trimmed by m, kept 1 of 10 lines from 1 of 1 replies\n\n\
                 # 11-19 10:05 (wake: ci) · ask\n> new question?"
            )
        );

        // Second `:quote more` uses the updated anchor "a3"; nothing new leaves composer untouched.
        let before_empty = app.get_composer_text();
        app.execute_app_command("quote more");
        assert_eq!(
            app.trim.as_ref().unwrap().req.pick,
            Pick::After {
                id: "a3".into(),
                inclusive: false,
            }
        );
        answer(
            &mut app,
            Ok(QuoteReply {
                empty: Some(Empty::NothingSince),
                notices: vec!["no new replies since your last quote".into()],
                ..Default::default()
            }),
        );
        assert_eq!(app.get_composer_text(), before_empty);
        assert_eq!(app.last_quote_id.as_deref(), Some("a3"));
        assert_eq!(last_notice(&app), "no new replies since your last quote");
    }

    #[test]
    fn test_quote_more_forms_ctrl_c_and_notes_safety() {
        let (mut app, _rx) = quote_app();
        app.last_quote_id = Some("a1".into());
        app.set_composer_text("# existing\n> line\n\nmy answer");
        app.composer_maximized = true;
        app.composer.mode = EditorMode::Normal;

        // All `full`/`all` orderings work with `more`.
        for cmd in [
            "quote more full",
            "quote full more",
            "quote more all",
            "quote all more",
        ] {
            app.execute_app_command(cmd);
            let t = app.trim.as_ref().expect(cmd);
            assert_eq!(
                t.req.pick,
                Pick::After {
                    id: "a1".into(),
                    inclusive: false,
                },
                "{cmd}"
            );
            assert!(t.req.full, "{cmd}");
            assert!(t.append, "{cmd}");
            app.trim = None;
        }

        // Ctrl-C in Normal mode while `:quote more` is trimming cancels without wiping composer.
        app.execute_app_command("quote more");
        assert!(app.trim.is_some());
        app.handle_key(ctrl('c'));
        assert!(app.trim.is_none());
        assert_eq!(app.get_composer_text(), "# existing\n> line\n\nmy answer");
        assert!(app.composer_maximized);
        assert!(last_notice(&app).contains(":quote more full quotes the same replies"));

        // Ctrl-C in Insert mode leaves Insert mode first; second Ctrl-C cancels trim without wiping.
        app.execute_app_command("quote more");
        app.composer.mode = EditorMode::Insert;
        app.handle_key(ctrl('c'));
        assert_eq!(app.composer.mode, EditorMode::Normal);
        assert!(app.trim.is_some());
        app.handle_key(ctrl('c'));
        assert!(app.trim.is_none());
        assert_eq!(app.get_composer_text(), "# existing\n> line\n\nmy answer");

        // Bare `:quote more --` must NEVER consume or clear the existing composer text.
        app.execute_app_command("quote more --");
        let t = app.trim.as_ref().unwrap();
        assert_eq!(t.req.notes, None);
        assert_eq!(app.get_composer_text(), "# existing\n> line\n\nmy answer");
        app.trim = None;

        // Invalid `more` combinations warn without touching composer.
        for bad in ["quote more 2", "quote more prev", "quote prev more"] {
            app.execute_app_command(bad);
            assert!(app.trim.is_none(), "{bad}");
            assert!(last_notice(&app).contains("invalid /quote"), "{bad}");
            assert_eq!(app.get_composer_text(), "# existing\n> line\n\nmy answer");
        }

        // `/quote more` on an empty composer loads normally into maximized Normal composer.
        app.set_composer_text("/quote more");
        app.composer.mode = EditorMode::Normal;
        app.composer_maximized = false;
        submit(&mut app);
        let t = app.trim.as_ref().unwrap();
        assert_eq!(
            t.req.pick,
            Pick::After {
                id: "a1".into(),
                inclusive: false,
            }
        );
        assert!(app.is_composer_empty());
        answer(
            &mut app,
            Ok(QuoteReply {
                replies: vec![quoted("# T2 (wake: ci)", &["done"])],
                last_reply_id: Some("a2".into()),
                ..Default::default()
            }),
        );
        assert_eq!(app.get_composer_text(), "# T2 (wake: ci)\n> done");
        assert!(app.composer_maximized);
        assert_eq!(app.composer.mode, EditorMode::Normal);
        assert_eq!(app.last_quote_id.as_deref(), Some("a2"));
        assert!(!app.last_quote_in_progress);
    }

    #[test]
    fn test_quote_more_reincludes_in_progress_turn_until_complete() {
        let (mut app, _rx) = quote_app();
        app.execute_app_command("quote");
        let mut streaming = quoted("# 11-19 10:05 (you, in progress) · untrimmed", &["partial"]);
        streaming.in_progress = true;
        answer(
            &mut app,
            Ok(QuoteReply {
                replies: vec![streaming],
                last_reply_id: Some("a1".into()),
                ..Default::default()
            }),
        );
        assert_eq!(app.last_quote_id.as_deref(), Some("a1"));
        assert!(app.last_quote_in_progress);

        // Next `:quote more` asks with inclusive: true so the finished turn isn't lost.
        app.execute_app_command("quote more");
        assert_eq!(
            app.trim.as_ref().unwrap().req.pick,
            Pick::After {
                id: "a1".into(),
                inclusive: true,
            }
        );
        answer(
            &mut app,
            Ok(QuoteReply {
                replies: vec![quoted("# 11-19 10:05 (you)", &["partial finished"])],
                last_reply_id: Some("a1".into()),
                ..Default::default()
            }),
        );
        assert!(!app.last_quote_in_progress);

        // Once complete, the next `:quote more` uses inclusive: false.
        app.execute_app_command("quote more");
        assert_eq!(
            app.trim.as_ref().unwrap().req.pick,
            Pick::After {
                id: "a1".into(),
                inclusive: false,
            }
        );
    }

    #[test]
    fn test_zm_maximizes_composer_and_submit_resets() {
        let (cmd_tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_max", cmd_tx);
        type_str(&mut app, "hi");
        let (rows, _) = render_rows(&mut app, 20, 20);
        assert_eq!(composer_rows(&rows, "INSERT").1.len(), 1);

        app.handle_key(key(KeyCode::Esc));
        app.handle_key(key(KeyCode::Char('z')));
        app.handle_key(key(KeyCode::Char('m')));
        assert!(app.composer_maximized);
        let (rows, _) = render_rows(&mut app, 20, 20);
        // 20 rows - status bar - 3 transcript rows.
        assert_eq!(composer_rows(&rows, "NORMAL").1.len(), 16);

        app.handle_key(key(KeyCode::Char('a')));
        assert_eq!(app.composer.mode, EditorMode::Insert);
        submit(&mut app);
        assert!(app.is_composer_empty(), "submitted");
        assert!(!app.composer_maximized);
    }

    #[test]
    fn test_maximized_composer_on_tiny_terminal_does_not_panic() {
        let (cmd_tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_tiny", cmd_tx);
        app.composer_maximized = true;
        app.command_line = Some(String::new());
        for h in 1..6 {
            render_rows(&mut app, 10, h);
        }
    }

    #[test]
    fn test_ctrl_c_clears_maximized_draft_even_mid_run() {
        let (mut app, mut cmd_rx) = quote_app();
        app.state_snapshot = Some(StateSnapshot {
            run_state: RunState::Running("r".into()),
            ownership: Ownership::Foreign,
            queued_len: 0,
            replaying: false,
            prompt_in_flight: false,
            connection: ConnectionState::Live,
            mcp_enabled: Vec::new(),
            model: None,
            known_models: Vec::new(),
            models_listed: false,
            compacting: false,
            awaiting_permission: false,
        });
        app.execute_app_command("quote full 1");
        let mut r = full_reply();
        r.replies[1].header = "# 11-19 10:02 (wake: mail, in progress)".into();
        answer(&mut app, Ok(r));
        assert!(app.composer_maximized);
        assert!(!app.is_idle());
        app.handle_key(press(KeyCode::Char('c'), KeyModifiers::CONTROL));
        assert!(app.is_composer_empty());
        assert!(!app.composer_maximized);
        assert!(cmd_rx.try_recv().is_err(), "no interrupt sent");
    }

    #[test]
    fn test_editing_maximized_composer_to_empty_unmaximizes() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();

        // Normal mode `x` deleting the last character unmaximizes.
        let mut app = App::new("ses_edit", cmd_tx.clone());
        app.set_composer_text("a");
        app.composer.mode = EditorMode::Normal;
        app.composer.cursor = edtui::Index2::new(0, 0);
        app.composer_maximized = true;
        app.handle_key(key(KeyCode::Char('x')));
        assert!(app.is_composer_empty());
        assert!(!app.composer_maximized);

        // Normal mode `dd` keeps maximized while lines remain, then unmaximizes on empty.
        let mut app = App::new("ses_dd", cmd_tx.clone());
        app.set_composer_text("line 1\nline 2");
        app.composer.mode = EditorMode::Normal;
        app.composer.cursor = edtui::Index2::new(0, 0);
        app.composer_maximized = true;
        app.handle_key(key(KeyCode::Char('d')));
        app.handle_key(key(KeyCode::Char('d')));
        assert!(!app.is_composer_empty());
        assert!(app.composer_maximized);
        app.handle_key(key(KeyCode::Char('d')));
        app.handle_key(key(KeyCode::Char('d')));
        assert!(app.is_composer_empty());
        assert!(!app.composer_maximized);

        // Normal mode `cw` emptying a single-word composer unmaximizes and enters insert mode.
        let mut app = App::new("ses_cw", cmd_tx.clone());
        app.set_composer_text("only");
        app.composer.mode = EditorMode::Normal;
        app.composer.cursor = edtui::Index2::new(0, 0);
        app.composer_maximized = true;
        app.handle_key(key(KeyCode::Char('c')));
        app.handle_key(key(KeyCode::Char('w')));
        assert_eq!(app.get_composer_text(), "");
        assert_eq!(app.composer.mode, EditorMode::Insert);
        assert!(!app.composer_maximized);

        // Visual-line delete (`V`, `j`, `d`) emptying all lines unmaximizes.
        let mut app = App::new("ses_vis", cmd_tx.clone());
        app.set_composer_text("one\ntwo");
        app.composer.mode = EditorMode::Normal;
        app.composer.cursor = edtui::Index2::new(0, 0);
        app.composer_maximized = true;
        app.handle_key(press(KeyCode::Char('V'), KeyModifiers::SHIFT));
        app.handle_key(key(KeyCode::Char('j')));
        app.handle_key(key(KeyCode::Char('d')));
        assert_eq!(app.get_composer_text(), "");
        assert!(!app.composer_maximized);

        // Insert mode `Backspace` deleting the last character unmaximizes.
        let mut app = App::new("ses_bs", cmd_tx);
        app.set_composer_text("z");
        app.composer.mode = EditorMode::Insert;
        app.composer_maximized = true;
        app.handle_key(key(KeyCode::Backspace));
        assert!(app.is_composer_empty());
        assert!(!app.composer_maximized);
    }

    #[test]
    fn test_zm_on_empty_composer_stays_maximized_until_text_is_emptied() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_zm_empty", cmd_tx);
        app.composer.mode = EditorMode::Normal;

        // `zm` on an empty composer maximizes it.
        app.handle_key(key(KeyCode::Char('z')));
        app.handle_key(key(KeyCode::Char('m')));
        assert!(app.composer_maximized);
        assert!(app.is_composer_empty());

        // No-op edits while already empty must not unmaximize it.
        app.handle_key(key(KeyCode::Char('d')));
        app.handle_key(key(KeyCode::Char('d')));
        assert!(app.composer_maximized);

        app.handle_key(key(KeyCode::Char('i')));
        assert_eq!(app.composer.mode, EditorMode::Insert);
        assert!(app.composer_maximized);

        app.handle_key(key(KeyCode::Backspace));
        assert!(app.composer_maximized);

        // Typing text keeps it maximized; deleting that text back to empty unmaximizes.
        app.handle_key(key(KeyCode::Char('x')));
        assert!(!app.is_composer_empty());
        assert!(app.composer_maximized);

        app.handle_key(key(KeyCode::Backspace));
        assert!(app.is_composer_empty());
        assert!(!app.composer_maximized);

        // `zm` toggles back on and off manually.
        app.handle_key(key(KeyCode::Esc));
        app.handle_key(key(KeyCode::Char('z')));
        app.handle_key(key(KeyCode::Char('m')));
        assert!(app.composer_maximized);
        app.handle_key(key(KeyCode::Char('z')));
        app.handle_key(key(KeyCode::Char('m')));
        assert!(!app.composer_maximized);
    }

    #[test]
    fn test_ctrl_c_on_empty_maximized_composer_unmaximizes_without_interrupting() {
        let running_snapshot = || {
            Some(StateSnapshot {
                run_state: RunState::Running("r".into()),
                ownership: Ownership::Foreign,
                queued_len: 0,
                replaying: false,
                prompt_in_flight: false,
                connection: ConnectionState::Live,
                mcp_enabled: Vec::new(),
                model: None,
                known_models: Vec::new(),
                models_listed: false,
                compacting: false,
                awaiting_permission: false,
            })
        };

        for mode in [EditorMode::Normal, EditorMode::Insert] {
            for busy in [false, true] {
                let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
                let mut app = App::new("ses_ctrl_c_max", cmd_tx);
                if busy {
                    app.state_snapshot = running_snapshot();
                }
                app.composer.mode = mode;
                app.composer_maximized = true;
                assert!(app.is_composer_empty());

                // First Ctrl-C unmaximizes and does NOT interrupt.
                app.handle_key(ctrl('c'));
                assert!(
                    !app.composer_maximized,
                    "mode={mode:?} busy={busy}: should unmaximize"
                );
                assert!(
                    cmd_rx.try_recv().is_err(),
                    "mode={mode:?} busy={busy}: should not interrupt"
                );

                // Second Ctrl-C (now empty and unmaximized) interrupts as usual.
                app.handle_key(ctrl('c'));
                assert_eq!(
                    cmd_rx.try_recv().unwrap(),
                    UiCommand::Interrupt,
                    "mode={mode:?} busy={busy}: second Ctrl-C should interrupt"
                );
            }
        }

        // Insert mode with text in a maximized composer: first Ctrl-C leaves insert mode
        // (preserving text and maximized), second Ctrl-C in normal mode clears & unmaximizes
        // without interrupting.
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_ctrl_c_max_ins_text", cmd_tx);
        app.state_snapshot = running_snapshot();
        app.set_composer_text("draft");
        app.composer.mode = EditorMode::Insert;
        app.composer_maximized = true;

        app.handle_key(ctrl('c'));
        assert_eq!(app.composer.mode, EditorMode::Normal);
        assert_eq!(app.get_composer_text(), "draft");
        assert!(app.composer_maximized);
        assert!(cmd_rx.try_recv().is_err());

        app.handle_key(ctrl('c'));
        assert!(app.is_composer_empty());
        assert!(!app.composer_maximized);
        assert!(cmd_rx.try_recv().is_err());
    }

    #[test]
    fn test_execute_app_command_undo_and_redo() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);

        app.execute_app_command(":undo");
        assert_eq!(cmd_rx.try_recv().unwrap(), UiCommand::Line("/undo".into()));

        app.execute_app_command("undo");
        assert_eq!(cmd_rx.try_recv().unwrap(), UiCommand::Line("/undo".into()));

        app.execute_app_command(":redo");
        assert_eq!(cmd_rx.try_recv().unwrap(), UiCommand::Line("/redo".into()));

        app.execute_app_command("redo");
        assert_eq!(cmd_rx.try_recv().unwrap(), UiCommand::Line("/redo".into()));
    }

    #[test]
    fn test_visual_line_delete_tail_keeps_cursor_at_bottom_and_typing_appends() {
        let (cmd_tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_vgd", cmd_tx);

        // 10 logical lines; each is 70 chars -> 2 visual rows at content width 40 (terminal 44).
        let quote = (0..10)
            .map(|i| format!("> line {i}: {}", "x".repeat(60)))
            .collect::<Vec<_>>()
            .join("\n");
        app.set_composer_text(&quote);
        app.composer.cursor = edtui::Index2::new(0, 0);
        app.composer.mode = EditorMode::Normal;
        app.composer_scroll = 0;
        app.composer_maximized = true;

        // Render initial maximized state.
        let _ = render_rows(&mut app, 44, 24);

        // Move to logical line 5, Visual-Line select to end (V G), delete (d).
        for _ in 0..5 {
            app.handle_key(key(KeyCode::Char('j')));
        }
        app.handle_key(KeyEvent::new(KeyCode::Char('V'), KeyModifiers::SHIFT));
        app.handle_key(KeyEvent::new(KeyCode::Char('G'), KeyModifiers::SHIFT));
        let _ = render_rows(&mut app, 44, 24);
        app.handle_key(key(KeyCode::Char('d')));

        // 5 logical lines remain (0..=4), occupying 10 visual rows (0..=9).
        assert_eq!(app.composer.lines.len(), 5);
        assert_eq!(
            app.composer.cursor.row, 4,
            "cursor should clamp to the last remaining logical line, not stay out of bounds"
        );

        let (rows, cursor) = render_rows(&mut app, 44, 24);
        let (top, comp) = composer_rows(&rows, "NORMAL");
        // Line 4 starts at visual row 8 (4 lines * 2 visual rows each), NOT logical row 5.
        assert_eq!(
            cursor,
            Position::new(2, (top + 8) as u16),
            "cursor should sit on the start of line 4 (visual row 8), got {cursor:?} (top={top}): {comp:#?}"
        );

        // Open a line below (`o`) and type: cursor moves to visual row 10 (below line 4's
        // wrapped continuation at visual row 9) and text appears right there.
        app.handle_key(key(KeyCode::Char('o')));
        let (rows, cursor) = render_rows(&mut app, 44, 24);
        let (top, comp) = composer_rows(&rows, "INSERT");
        assert_eq!(
            cursor,
            Position::new(2, (top + 10) as u16),
            "after `o`, cursor should sit below all wrapped text (visual row 10): {comp:#?}"
        );

        type_str(&mut app, "tail");
        let (rows, cursor) = render_rows(&mut app, 44, 24);
        let (top, comp) = composer_rows(&rows, "INSERT");
        assert_eq!(
            comp[10].trim(),
            "tail",
            "typed text at visual row 10: {comp:#?}"
        );
        assert_eq!(cursor, Position::new(6, (top + 10) as u16));
        assert!(app.get_composer_text().ends_with("\ntail"));
        assert!(!app.get_composer_text().ends_with("\n\ntail"));
    }

    #[test]
    fn test_visual_line_change_tail_keeps_cursor_at_bottom() {
        let (cmd_tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_vgc", cmd_tx);

        let quote = (0..10)
            .map(|i| format!("> line {i}: {}", "x".repeat(60)))
            .collect::<Vec<_>>()
            .join("\n");
        app.set_composer_text(&quote);
        app.composer.cursor = edtui::Index2::new(0, 0);
        app.composer.mode = EditorMode::Normal;
        app.composer_scroll = 0;
        app.composer_maximized = true;
        let _ = render_rows(&mut app, 44, 24);

        for _ in 0..5 {
            app.handle_key(key(KeyCode::Char('j')));
        }
        app.handle_key(KeyEvent::new(KeyCode::Char('V'), KeyModifiers::SHIFT));
        app.handle_key(KeyEvent::new(KeyCode::Char('G'), KeyModifiers::SHIFT));
        app.handle_key(key(KeyCode::Char('c')));

        assert_eq!(app.composer.mode, EditorMode::Insert);
        let (rows, cursor) = render_rows(&mut app, 44, 24);
        let (top, comp) = composer_rows(&rows, "INSERT");
        // Replacement line sits below the 10 visual rows of lines 0..=4.
        assert_eq!(
            cursor,
            Position::new(2, (top + 10) as u16),
            "after `VGc`, cursor should sit on the replacement line at visual row 10: {comp:#?}"
        );

        type_str(&mut app, "replacement");
        let (rows, cursor) = render_rows(&mut app, 44, 24);
        let (top, comp) = composer_rows(&rows, "INSERT");
        assert_eq!(comp[10].trim(), "replacement", "{comp:#?}");
        assert_eq!(cursor, Position::new(2 + 11, (top + 10) as u16));
        assert!(app.get_composer_text().ends_with("\nreplacement"));
    }

    #[test]
    fn test_visual_line_paste_empty_clipboard_over_tail_keeps_cursor_in_bounds() {
        let (cmd_tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_vgp", cmd_tx);

        // Fresh session: edtui's internal clipboard is empty.
        let quote = (0..6)
            .map(|i| format!("> line {i}: {}", "x".repeat(60)))
            .collect::<Vec<_>>()
            .join("\n");
        app.set_composer_text(&quote);
        app.composer.cursor = edtui::Index2::new(0, 0);
        app.composer.mode = EditorMode::Normal;
        app.composer_scroll = 0;
        app.composer_maximized = true;
        let _ = render_rows(&mut app, 44, 24);

        // Move to logical line 3, Visual-Line select to end (V G), paste (p) with empty clipboard.
        for _ in 0..3 {
            app.handle_key(key(KeyCode::Char('j')));
        }
        app.handle_key(KeyEvent::new(KeyCode::Char('V'), KeyModifiers::SHIFT));
        app.handle_key(KeyEvent::new(KeyCode::Char('G'), KeyModifiers::SHIFT));
        app.handle_key(key(KeyCode::Char('p')));

        assert_eq!(app.composer.lines.len(), 3);
        assert_eq!(
            app.composer.cursor.row, 2,
            "cursor must clamp to the last remaining line after empty VGp, not stay OOB at lines.len()"
        );

        let (rows, cursor) = render_rows(&mut app, 44, 24);
        let (top, comp) = composer_rows(&rows, "NORMAL");
        // Line 2 starts at visual row 4 (2 lines * 2 visual rows each).
        assert_eq!(
            cursor,
            Position::new(2, (top + 4) as u16),
            "cursor should sit on line 2 (visual row 4): {comp:#?}"
        );
    }

    #[test]
    fn test_delete_tail_then_unmaximize_keeps_cursor_and_viewport_at_bottom() {
        let (cmd_tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_vgd_unmax", cmd_tx);

        // 12 logical lines, each 2 visual rows at content width 40 (terminal 44).
        let quote = (0..12)
            .map(|i| format!("> line {i:02}: {}", "x".repeat(59)))
            .collect::<Vec<_>>()
            .join("\n");
        app.set_composer_text(&quote);
        app.composer.cursor = edtui::Index2::new(0, 0);
        app.composer.mode = EditorMode::Normal;
        app.composer_scroll = 0;
        app.composer_maximized = true;
        let _ = render_rows(&mut app, 44, 24);

        // Keep lines 0..=5 (12 visual rows), delete lines 6..=11.
        for _ in 0..6 {
            app.handle_key(key(KeyCode::Char('j')));
        }
        app.handle_key(KeyEvent::new(KeyCode::Char('V'), KeyModifiers::SHIFT));
        app.handle_key(KeyEvent::new(KeyCode::Char('G'), KeyModifiers::SHIFT));
        app.handle_key(key(KeyCode::Char('d')));
        let _ = render_rows(&mut app, 44, 24);

        // Unmaximize (`zm`): composer shrinks from 20 rows to MAX_HEIGHT (8 rows).
        app.handle_key(key(KeyCode::Char('z')));
        app.handle_key(key(KeyCode::Char('m')));
        assert!(!app.composer_maximized);

        let (rows, cursor) = render_rows(&mut app, 44, 24);
        let (top, comp) = composer_rows(&rows, "NORMAL");
        assert_eq!(comp.len(), composer::MAX_HEIGHT as usize);
        // Line 5 (visual rows 10..=11) must be visible in the 8-row viewport, with cursor on
        // line 5's first visual row (not jumped up to logical row 6).
        let line5_idx = comp
            .iter()
            .position(|r| r.contains("> line 05:"))
            .unwrap_or_else(|| panic!("line 05 not visible in unmaximized viewport: {comp:#?}"));
        assert_eq!(
            cursor,
            Position::new(2, (top + line5_idx) as u16),
            "cursor should be on line 05 in unmaximized viewport: {comp:#?}"
        );

        // Open a line below and type: must appear at the bottom row of the 8-row composer.
        app.handle_key(key(KeyCode::Char('o')));
        type_str(&mut app, "more");
        let (rows, cursor) = render_rows(&mut app, 44, 24);
        let (top, comp) = composer_rows(&rows, "INSERT");
        assert_eq!(comp[7].trim(), "more", "{comp:#?}");
        assert_eq!(cursor, Position::new(6, (top + 7) as u16));
    }

    // ---- opencode-style user message blocks (TestBackend snapshots) ----

    fn user_chunk_event(id: &str, text: &str) -> UiEvent {
        UiEvent::Transcript(json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "user_message_chunk",
                    "messageId": id,
                    "content": { "type": "text", "text": text }
                }
            }
        }))
    }

    fn assistant_chunk_event(id: &str, text: &str) -> UiEvent {
        UiEvent::Transcript(json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "messageId": id,
                    "content": { "type": "text", "text": text }
                }
            }
        }))
    }

    #[test]
    fn test_user_block_human_vs_assistant_snapshot() {
        use crate::tui::transcript::{USER_BAR, USER_BAR_HUMAN, USER_BG, USER_FG};
        use ratatui::style::Color;

        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("s1", cmd_tx);
        app.transcript.set_color(true);
        app.handle_ui_event(user_chunk_event(
            "u1",
            "Find the homepage button and make it blue",
        ));
        app.handle_ui_event(assistant_chunk_event(
            "a1",
            "# Heading\n\nI'll search for the homepage button.",
        ));

        let backend = TestBackend::new(60, 14);
        let mut terminal = Terminal::new(backend).unwrap();
        terminal.draw(|f| app.draw(f)).unwrap();

        let area = app.last_transcript_area;
        let buf = terminal.backend().buffer();

        // Rows 0..3: user prompt card (top pad, content, bottom pad)
        let row_text = |y: u16| -> String {
            (area.x..area.right())
                .map(|x| buf[(x, y)].symbol())
                .collect::<String>()
        };
        assert_eq!(row_text(0).trim_end(), USER_BAR);
        assert_eq!(
            row_text(1).trim_end(),
            format!("{USER_BAR}  Find the homepage button and make it blue")
        );
        assert_eq!(row_text(2).trim_end(), USER_BAR);

        // Every cell across the full transcript width of all 3 rows has USER_BG,
        // text cells carry explicit light USER_FG, and column area.x has USER_BAR
        // with USER_BAR_HUMAN foreground.
        for y in 0..3 {
            let bar_cell = &buf[(area.x, y)];
            assert_eq!(bar_cell.symbol(), USER_BAR, "row {y} bar glyph");
            assert_eq!(bar_cell.fg, USER_BAR_HUMAN, "row {y} bar fg");
            assert_eq!(bar_cell.bg, USER_BG, "row {y} bar bg");
            for x in area.x..area.right() {
                assert_eq!(
                    buf[(x, y)].bg,
                    USER_BG,
                    "row {y} col {x} should have full-width USER_BG"
                );
            }
        }
        assert_eq!(buf[(area.x + 3, 1)].fg, USER_FG, "user prompt text fg");

        // Row 3: blank separator on plain background
        assert_eq!(row_text(3).trim(), "");
        assert_eq!(buf[(area.x, 3)].bg, Color::Reset);

        // Row 4: assistant H1 heading must NOT bleed cyan/underline across blank trailing cells
        assert!(row_text(4).contains("Heading"), "row 4: {:?}", row_text(4));
        assert_ne!(buf[(area.x, 4)].symbol(), USER_BAR);
        assert_eq!(
            buf[(area.right() - 1, 4)].bg,
            Color::Reset,
            "assistant H1 trailing cell must stay on plain background"
        );
        assert!(
            buf[(area.right() - 1, 4)].modifier.is_empty(),
            "assistant H1 trailing cell must not carry heading modifiers"
        );
    }

    #[test]
    fn test_user_block_injected_prompts_use_distinct_bar_color() {
        use crate::tui::transcript::{USER_BAR, USER_BAR_HUMAN, USER_BAR_INJECTED, USER_BG};

        assert_ne!(USER_BAR_HUMAN, USER_BAR_INJECTED);

        let injected_cases = [
            (
                "swarm",
                "<swarm_message v=\"1\" kind=\"chat\" from=\"ses_abc\" to=\"gse_x\" msg_id=\"m1\">\nstatus update",
            ),
            (
                "scheduled",
                "<swarm_message v=\"1\" kind=\"chat\" from=\"gse_x\" to=\"gse_x\" scheduled_for=\"2026-12-01T18:00:00Z\">\ncheck deploy",
            ),
            ("wake", "[sw wake run=r_1 reason=activity] check workers"),
            ("goose", "You MUST call the `final_output` tool NOW"),
        ];

        for (label, text) in injected_cases {
            let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
            let mut app = App::new("s1", cmd_tx);
            app.transcript.set_color(true);
            app.handle_ui_event(user_chunk_event("u1", text));

            let backend = TestBackend::new(60, 12);
            let mut terminal = Terminal::new(backend).unwrap();
            terminal.draw(|f| app.draw(f)).unwrap();

            let area = app.last_transcript_area;
            let buf = terminal.backend().buffer();
            let bar_cell = &buf[(area.x, 1)];
            assert_eq!(bar_cell.symbol(), USER_BAR, "{label}: bar glyph");
            assert_eq!(
                bar_cell.fg, USER_BAR_INJECTED,
                "{label}: expected injected bar color"
            );
            assert_eq!(bar_cell.bg, USER_BG, "{label}: expected tinted bg");
            assert_eq!(
                buf[(area.right() - 1, 1)].bg,
                USER_BG,
                "{label}: right edge should be tinted"
            );
        }
    }

    #[test]
    fn test_user_block_structured_json_collapsed_and_expanded_snapshot() {
        use crate::tui::transcript::{USER_BAR, USER_BAR_INJECTED, USER_BG};

        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("s1", cmd_tx);
        app.transcript.set_color(true);
        let payload = json!({
            "program": "honk",
            "wake_reason": "activity"
        });
        app.handle_ui_event(user_chunk_event("u1", &payload.to_string()));

        // Collapsed: 1 compact line with bar + tint
        let backend = TestBackend::new(70, 10);
        let mut terminal = Terminal::new(backend).unwrap();
        terminal.draw(|f| app.draw(f)).unwrap();
        let area = app.last_transcript_area;
        let buf = terminal.backend().buffer();
        let row0: String = (area.x..area.right())
            .map(|x| buf[(x, 0)].symbol())
            .collect();
        assert!(
            row0.starts_with(&format!("{USER_BAR}  ▸ structured input")),
            "collapsed row: {row0:?}"
        );
        assert_eq!(buf[(area.x, 0)].fg, USER_BAR_INJECTED);
        assert_eq!(buf[(area.x, 0)].bg, USER_BG);
        assert_eq!(buf[(area.right() - 1, 0)].bg, USER_BG);

        // Expanded (`zj`): padded block with bar + tint on every row
        app.transcript.toggle_json();
        terminal.draw(|f| app.draw(f)).unwrap();
        let buf = terminal.backend().buffer();
        let rows: Vec<String> = (0..4)
            .map(|y| {
                (area.x..area.right())
                    .map(|x| buf[(x, y)].symbol())
                    .collect::<String>()
            })
            .collect();
        assert_eq!(rows[0].trim_end(), USER_BAR);
        assert!(rows[1].contains(&format!("{USER_BAR}  program: honk")));
        assert!(rows[2].contains(&format!("{USER_BAR}  wake_reason: activity")));
        assert_eq!(rows[3].trim_end(), USER_BAR);
        for y in 0..4 {
            assert_eq!(buf[(area.x, y)].fg, USER_BAR_INJECTED);
            assert_eq!(buf[(area.right() - 1, y)].bg, USER_BG);
        }
    }

    #[test]
    fn test_user_block_wraps_with_bar_and_right_margin() {
        use crate::tui::transcript::{USER_BAR, USER_BAR_HUMAN, USER_BG};

        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("s1", cmd_tx);
        app.transcript.set_color(true);
        app.handle_ui_event(user_chunk_event(
            "u1",
            "one two three four five six seven eight nine ten",
        ));

        // Terminal width 34 -> transcript area width 30 (2-col side padding each side)
        // -> inner_width = 25, so this text wraps to 2 content rows (+2 pad rows = 4 rows).
        let backend = TestBackend::new(34, 10);
        let mut terminal = Terminal::new(backend).unwrap();
        terminal.draw(|f| app.draw(f)).unwrap();

        let area = app.last_transcript_area;
        let buf = terminal.backend().buffer();
        let rows: Vec<String> = (0..4)
            .map(|y| {
                (area.x..area.right())
                    .map(|x| buf[(x, y)].symbol())
                    .collect::<String>()
            })
            .collect();
        assert_eq!(rows[0].trim_end(), USER_BAR);
        assert!(rows[1].starts_with(&format!("{USER_BAR}  ")));
        assert!(rows[2].starts_with(&format!("{USER_BAR}  ")));
        assert_eq!(rows[3].trim_end(), USER_BAR);

        // Right margin (last 2 columns of transcript area) stays blank spaces with USER_BG
        for y in 1..=2 {
            assert_eq!(buf[(area.right() - 1, y)].symbol(), " ");
            assert_eq!(buf[(area.right() - 2, y)].symbol(), " ");
            assert_eq!(buf[(area.right() - 1, y)].bg, USER_BG);
            assert_eq!(buf[(area.x, y)].fg, USER_BAR_HUMAN);
        }
    }

    #[test]
    fn test_user_block_no_color_and_no_anim_degradation() {
        use crate::tui::transcript::USER_BAR;
        use ratatui::style::Color;

        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("s1", cmd_tx);
        app.transcript.set_color(false);
        app.animate = false; // HONK_NO_ANIM=1
        app.handle_ui_event(user_chunk_event("u1", "hello without color"));

        let backend = TestBackend::new(50, 10);
        let mut terminal = Terminal::new(backend).unwrap();
        terminal.draw(|f| app.draw(f)).unwrap();

        let area = app.last_transcript_area;
        let buf = terminal.backend().buffer();
        let row1: String = (area.x..area.right())
            .map(|x| buf[(x, 1)].symbol())
            .collect();
        assert_eq!(row1.trim_end(), format!("{USER_BAR}  hello without color"));

        // No ANSI colors emitted on bar or background when color is disabled.
        for y in 0..3 {
            assert_eq!(buf[(area.x, y)].symbol(), USER_BAR);
            assert_eq!(buf[(area.x, y)].fg, Color::Reset);
            assert_eq!(buf[(area.x, y)].bg, Color::Reset);
            assert_eq!(buf[(area.right() - 1, y)].bg, Color::Reset);
        }
    }

    #[test]
    fn test_user_block_multiline_and_narrow_widths_do_not_panic() {
        use crate::tui::transcript::{USER_BAR, USER_BG};

        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("s1", cmd_tx);
        app.transcript.set_color(true);
        app.handle_ui_event(user_chunk_event("u1", "line one\n\nline three"));

        // Normal width: top pad + 3 content lines (including preserved blank line) + bottom pad = 5 rows
        let backend = TestBackend::new(40, 10);
        let mut terminal = Terminal::new(backend).unwrap();
        terminal.draw(|f| app.draw(f)).unwrap();
        let area = app.last_transcript_area;
        let buf = terminal.backend().buffer();
        for y in 0..5 {
            assert_eq!(buf[(area.x, y)].symbol(), USER_BAR);
            assert_eq!(buf[(area.right() - 1, y)].bg, USER_BG);
        }
        let row2: String = (area.x..area.right())
            .map(|x| buf[(x, 2)].symbol())
            .collect();
        assert_eq!(row2.trim_end(), USER_BAR);

        // Very narrow widths must not panic
        for w in [1u16, 3, 6, 8] {
            let backend = TestBackend::new(w, 8);
            let mut terminal = Terminal::new(backend).unwrap();
            terminal.draw(|f| app.draw(f)).unwrap();
        }
    }

    #[test]
    fn test_wide_markdown_table_fits_transcript_width_without_wrapping_borders() {
        let (cmd_tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_table_wrap", cmd_tx);
        let md = "\
| Source | Current storage | Search gap today |
|---|---|---|
| **Zvi (*Don't Worry About the Vase*)** | `/persist/my-podcasts/zvi-cache/` — RSS split into one `.md` per `<h4>` section for roundups + full essays | **Pruned after 180 days** (`consumer.py:242`); RSS-only (no historical backfill). |
| **Astral Codex Ten (ACX)** | Not in `my-podcasts` — currently only in `~/Code/Substack2Markdown/posts/astralcodexten/` on your Mac (1,403 posts) | Manual local scrape |
";
        app.handle_ui_event(assistant_chunk_event("m_table", md));

        // Terminal 64x30 -> transcript_area.width is 60 (2-col horizontal margins).
        let (rows, _) = render_rows(&mut app, 64, 30);
        let status_idx = rows
            .iter()
            .rposition(|r| r.contains("INSERT") || r.contains("NORMAL"))
            .expect("status bar row");
        let transcript_rows: Vec<&str> = rows[..status_idx]
            .iter()
            .map(|r| r.trim())
            .filter(|r| !r.is_empty())
            .collect();

        assert!(
            !transcript_rows.is_empty(),
            "expected rendered table rows, got empty transcript"
        );
        let top = transcript_rows[0];
        assert!(
            top.starts_with('┌') && top.ends_with('┐'),
            "top border wrapped across lines:\n{}",
            transcript_rows.join("\n")
        );
        let bottom = *transcript_rows.last().unwrap();
        assert!(
            bottom.starts_with('└') && bottom.ends_with('┘'),
            "bottom border wrapped across lines:\n{}",
            transcript_rows.join("\n")
        );
        for (i, row) in transcript_rows[1..transcript_rows.len() - 1]
            .iter()
            .enumerate()
        {
            let is_sep = row.starts_with('├') && row.ends_with('┤');
            let is_cell_row =
                row.starts_with('│') && row.ends_with('│') && row.matches('│').count() == 4;
            assert!(
                is_sep || is_cell_row,
                "row {} has broken/wrapped border: {:?}\nfull table:\n{}",
                i + 1,
                row,
                transcript_rows.join("\n")
            );
        }
        let all = transcript_rows.join(" ");
        assert!(all.contains("Zvi"), "missing Zvi in {all}");
        assert!(all.contains("180"), "missing 180 in {all}");
        assert!(all.contains("ACX"), "missing ACX in {all}");
        assert!(all.contains("Manual"), "missing Manual in {all}");
    }

    #[test]
    fn test_markdown_table_relayouts_on_resize_and_degenerate_width() {
        let (cmd_tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_table_resize", cmd_tx);
        let md = "\
| Source | Current storage | Search gap today |
|---|---|---|
| **Zvi** | `/persist/my-podcasts/zvi-cache/` with long description | **Pruned after 180 days** |
| **ACX** | Local Mac archive | Manual local scrape |
";
        app.handle_ui_event(assistant_chunk_event("m_resize", md));

        let extract_transcript = |rows: &[String]| -> Vec<String> {
            let status_idx = rows
                .iter()
                .rposition(|r| r.contains("INSERT") || r.contains("NORMAL"))
                .expect("status bar row");
            rows[..status_idx]
                .iter()
                .map(|r| r.trim().to_string())
                .filter(|r| !r.is_empty())
                .collect()
        };

        // 1. Narrow boxed width (terminal 44 -> transcript 40).
        let (rows_narrow, _) = render_rows(&mut app, 44, 30);
        let t_narrow = extract_transcript(&rows_narrow);
        assert!(
            t_narrow[0].starts_with('┌') && t_narrow[0].ends_with('┐'),
            "narrow top border broken:\n{}",
            t_narrow.join("\n")
        );
        let narrow_height = t_narrow.len();

        // 2. Wider width (terminal 124 -> transcript 120): should re-layout with fewer wrapped rows.
        let (rows_wide, _) = render_rows(&mut app, 124, 30);
        let t_wide = extract_transcript(&rows_wide);
        assert!(
            t_wide[0].starts_with('┌') && t_wide[0].ends_with('┐'),
            "wide top border broken:\n{}",
            t_wide.join("\n")
        );
        assert!(
            t_wide.len() < narrow_height,
            "expected wider terminal ({} rows) to wrap less than narrow ({} rows)",
            t_wide.len(),
            narrow_height
        );

        // 3. Degenerate narrow width (terminal 20 -> transcript 16; 3 cols need >= 22):
        // falls back to non-boxed list with no broken box borders.
        let (rows_tiny, _) = render_rows(&mut app, 20, 40);
        let t_tiny = extract_transcript(&rows_tiny);
        let tiny_joined = t_tiny.join("\n");
        assert!(
            !tiny_joined.contains('┌') && !tiny_joined.contains('│') && !tiny_joined.contains('└'),
            "expected non-boxed fallback at transcript width 16:\n{tiny_joined}"
        );
        assert!(tiny_joined.contains("Zvi"), "missing Zvi:\n{tiny_joined}");
        assert!(tiny_joined.contains("ACX"), "missing ACX:\n{tiny_joined}");

        // 4. Resize back to boxed width (terminal 44 -> transcript 40): restores boxed layout.
        let (rows_back, _) = render_rows(&mut app, 44, 30);
        let t_back = extract_transcript(&rows_back);
        assert!(
            t_back[0].starts_with('┌') && t_back[0].ends_with('┐'),
            "restored top border broken:\n{}",
            t_back.join("\n")
        );
        assert_eq!(t_back.len(), narrow_height);
    }

    #[test]
    fn test_undo_multiline_quote_does_not_echo_prompt_into_transcript_and_shows_notice() {
        use crate::chat::core::ChatCore;
        use crate::chat::types::{ChatOpts, Effect, Input};

        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);
        let mut core = ChatCore::new(
            "ses_1".into(),
            ChatOpts {
                crid_seed: 1,
                idle_timeout: None,
                max_turns: None,
            },
            Instant::now(),
        );
        core.handle(Input::Frame(json!({
            "jsonrpc": "2.0",
            "method": "_honk/replay_done",
            "params": { "sessionId": "ses_1", "epoch": 1, "seq": 0 }
        })));

        let earlier_user = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "user_message_chunk",
                    "messageId": "msg_honk_1",
                    "content": { "type": "text", "text": "earlier prompt" }
                }
            }
        });
        let earlier_ast = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "messageId": "ast_1",
                    "content": { "type": "text", "text": "earlier reply" }
                }
            }
        });

        let quote_prompt: String = (1..=25)
            .map(|i| format!("> quoted line {i:02} from /quote all"))
            .collect::<Vec<_>>()
            .join("\n");

        let undone_user = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "user_message_chunk",
                    "messageId": "msg_honk_2",
                    "content": { "type": "text", "text": quote_prompt }
                }
            }
        });
        let undone_ast = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "messageId": "ast_2",
                    "content": { "type": "text", "text": "reply to early quote" }
                }
            }
        });

        app.handle_ui_event(UiEvent::Transcript(earlier_user.clone()));
        app.handle_ui_event(UiEvent::Transcript(earlier_ast.clone()));
        app.handle_ui_event(UiEvent::Transcript(undone_user));
        app.handle_ui_event(UiEvent::Transcript(undone_ast));

        // Drive /undo through ChatCore -> App (reset + replay of kept frames + undo reply).
        let effs = core.handle(Input::Line("/undo".into()));
        let req_id = effs
            .iter()
            .find_map(|e| match e {
                Effect::Request { id, method, .. } if method == "_honk/undo" => Some(*id),
                _ => None,
            })
            .expect("should send _honk/undo");

        app.handle_ui_event(UiEvent::Transcript(json!({
            "method": honk_wire::method::RESET,
            "params": { "sessionId": "ses_1", "epoch": 2 }
        })));
        app.handle_ui_event(UiEvent::Transcript(earlier_user));
        app.handle_ui_event(UiEvent::Transcript(earlier_ast));
        app.handle_ui_event(UiEvent::Transcript(json!({
            "method": honk_wire::method::REPLAY_DONE,
            "params": { "sessionId": "ses_1", "epoch": 2, "seq": 2, "running": false }
        })));

        let undo_effs = core.handle(Input::Frame(json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "turns": 1,
                "text": quote_prompt,
                "messageId": "msg_honk_2"
            }
        })));
        for eff in undo_effs {
            if let Effect::Notice(n) = eff {
                app.handle_ui_event(UiEvent::Notice(n));
            }
        }

        let (rows, _) = render_rows(&mut app, 80, 24);
        let status_idx = rows
            .iter()
            .rposition(|r| r.contains("INSERT") || r.contains("NORMAL"))
            .expect("status bar row");
        let transcript_pane = rows[..status_idx].join("\n");
        let transcript_flat = rows[..status_idx]
            .iter()
            .flat_map(|r| r.split_whitespace())
            .collect::<Vec<_>>()
            .join(" ");

        assert!(
            !transcript_pane.contains("quoted line"),
            "undone /quote all prompt leaked into transcript pane:\n{transcript_pane}"
        );
        assert!(
            transcript_flat.contains("undid 1 turn"),
            "undo notice was pushed out of transcript pane:\n{transcript_pane}"
        );
        assert!(
            transcript_flat.contains("Prompt returned to composer."),
            "undo notice should mention composer refill:\n{transcript_pane}"
        );
        assert_eq!(app.get_composer_text(), quote_prompt);

        // Second undo while composer is already non-empty: must not overwrite composer
        // and must tell the user how to recover.
        let effs2 = core.handle(Input::Line("/undo".into()));
        let req_id2 = effs2
            .iter()
            .find_map(|e| match e {
                Effect::Request { id, method, .. } if method == "_honk/undo" => Some(*id),
                _ => None,
            })
            .expect("should send second _honk/undo");
        let undo_effs2 = core.handle(Input::Frame(json!({
            "jsonrpc": "2.0",
            "id": req_id2,
            "result": {
                "turns": 1,
                "text": "earlier prompt",
                "messageId": "msg_honk_1"
            }
        })));
        for eff in undo_effs2 {
            if let Effect::Notice(n) = eff {
                app.handle_ui_event(UiEvent::Notice(n));
            }
        }
        assert_eq!(app.get_composer_text(), quote_prompt);
        let (rows2, _) = render_rows(&mut app, 80, 24);
        let status_idx2 = rows2
            .iter()
            .rposition(|r| r.contains("INSERT") || r.contains("NORMAL"))
            .expect("status bar row");
        let transcript_pane2 = rows2[..status_idx2].join("\n");
        let transcript_flat2 = rows2[..status_idx2]
            .iter()
            .flat_map(|r| r.split_whitespace())
            .collect::<Vec<_>>()
            .join(" ");
        assert!(
            transcript_flat2
                .contains("Composer not empty; undone prompt not loaded (/redo restores it)."),
            "non-empty composer notice should say prompt was not loaded:\n{transcript_pane2}"
        );
    }

    #[test]
    fn test_error_returned_notice_renders_prompt_once() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_1", cmd_tx);

        app.handle_ui_event(UiEvent::Notice(Notice::returned(
            "your message did not run: unique_error_prompt_xyz",
            "unique_error_prompt_xyz",
        )));

        let (rows, _) = render_rows(&mut app, 80, 24);
        let status_idx = rows
            .iter()
            .rposition(|r| r.contains("INSERT") || r.contains("NORMAL"))
            .expect("status bar row");
        let transcript_pane = rows[..status_idx].join("\n");
        assert_eq!(
            transcript_pane.matches("unique_error_prompt_xyz").count(),
            1,
            "error notice should render prompt once, not twice:\n{transcript_pane}"
        );
        assert_eq!(app.get_composer_text(), "unique_error_prompt_xyz");
    }

    fn decode_osc52(buf: &[u8]) -> String {
        use base64::Engine;
        let s = std::str::from_utf8(buf).expect("valid utf8 osc52");
        let b64 = s
            .strip_prefix("\x1b]52;c;")
            .and_then(|rest| rest.strip_suffix('\x07'))
            .expect("valid osc52 envelope");
        String::from_utf8(base64::prelude::BASE64_STANDARD.decode(b64).unwrap()).unwrap()
    }

    #[test]
    fn test_composer_yank_mirrors_to_system_clipboard_and_preserves_internal_paste() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_clip", cmd_tx);
        app.set_composer_text("first line\nsecond line");
        app.composer.mode = EditorMode::Normal;
        app.composer.cursor = edtui::Index2::new(0, 0);

        // `yy` yanks line 0: system clipboard gets "first line" (no leading `\n`),
        // no notice is spammed into transcript, and in-composer `p` still pastes linewise.
        app.handle_key(KeyEvent::new(KeyCode::Char('y'), KeyModifiers::NONE));
        app.handle_key(KeyEvent::new(KeyCode::Char('y'), KeyModifiers::NONE));
        assert_eq!(decode_osc52(&app.osc52_buf), "first line");
        assert!(app.transcript.blocks.is_empty());

        app.handle_key(KeyEvent::new(KeyCode::Char('p'), KeyModifiers::NONE));
        assert_eq!(
            app.get_composer_text(),
            "first line\nfirst line\nsecond line"
        );

        // Bracketed paste in Normal mode must NOT bounce back to the system clipboard.
        app.osc52_buf.clear();
        app.handle_paste("pasted text".to_string());
        assert!(app.osc52_buf.is_empty());

        // Insert-mode editing keys (Ctrl-W, Ctrl-U, Ctrl-K) must NOT overwrite system clipboard.
        app.osc52_buf.clear();
        app.set_composer_text("hello world");
        app.composer.mode = EditorMode::Insert;
        app.composer.cursor = edtui::Index2::new(0, 11);
        app.handle_key(KeyEvent::new(KeyCode::Char('w'), KeyModifiers::CONTROL));
        assert!(app.osc52_buf.is_empty());
        app.handle_key(KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL));
        assert!(app.osc52_buf.is_empty());
    }

    #[test]
    fn test_extract_urls_and_zu_z_upper_u_copy_and_open() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_url", cmd_tx);

        // Empty transcript warns.
        app.composer.mode = EditorMode::Normal;
        app.handle_key(KeyEvent::new(KeyCode::Char('z'), KeyModifiers::NONE));
        app.handle_key(KeyEvent::new(KeyCode::Char('u'), KeyModifiers::NONE));
        assert_eq!(last_notice(&app), "no URLs found in transcript");
        assert!(app.osc52_buf.is_empty());

        // Populate assistant + tool blocks with URLs including a long OAuth URL and a duplicate.
        let long_oauth = "https://accounts.google.com/o/oauth2/auth?client_id=123456&redirect_uri=http%3A%2F%2Flocalhost%3A8080%2Fcb&scope=https://www.googleapis.com/auth/gmail.readonly";
        app.handle_ui_event(UiEvent::Transcript(serde_json::json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "messageId": "m_url_1",
                    "content": {
                        "type": "text",
                        "text": format!("See [PR](https://github.com/johnnymo87/honk/pull/86) and login:\n{long_oauth}")
                    }
                }
            }
        })));
        app.handle_ui_event(UiEvent::Transcript(serde_json::json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "tc1",
                    "title": "ba exec",
                    "status": "completed",
                    "content": [{
                        "type": "content",
                        "content": { "type": "text", "text": "Open https://sso.example.com/device?code=ABCD" }
                    }]
                }
            }
        })));

        // `zu` copies the most recent URL (from tool output).
        app.handle_key(KeyEvent::new(KeyCode::Char('z'), KeyModifiers::NONE));
        app.handle_key(KeyEvent::new(KeyCode::Char('u'), KeyModifiers::NONE));
        assert_eq!(
            decode_osc52(&app.osc52_buf),
            "https://sso.example.com/device?code=ABCD"
        );
        assert!(last_notice(&app).starts_with("copied https://sso.example.com/device?code=ABCD"));

        // `zU` opens the URL picker, `j` selects the long OAuth URL, `o` opens it.
        app.handle_key(KeyEvent::new(KeyCode::Char('z'), KeyModifiers::NONE));
        app.handle_key(KeyEvent::new(KeyCode::Char('U'), KeyModifiers::SHIFT));
        assert!(app.copy_picker.is_some());
        let _ = render_rows(&mut app, 80, 24);
        app.handle_key(KeyEvent::new(KeyCode::Char('j'), KeyModifiers::NONE));
        app.handle_key(KeyEvent::new(KeyCode::Char('o'), KeyModifiers::NONE));
        assert!(app.copy_picker.is_none());
        assert_eq!(app.opened_urls, vec![long_oauth.to_string()]);
        assert!(last_notice(&app).starts_with("opening https://accounts.google.com/"));

        // `:urls` + `j` + `j` + `Enter` copies the PR URL.
        app.osc52_buf.clear();
        app.execute_app_command(":urls");
        assert!(app.copy_picker.is_some());
        app.handle_key(KeyEvent::new(KeyCode::Char('j'), KeyModifiers::NONE));
        app.handle_key(KeyEvent::new(KeyCode::Char('j'), KeyModifiers::NONE));
        app.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        assert!(app.copy_picker.is_none());
        assert_eq!(
            decode_osc52(&app.osc52_buf),
            "https://github.com/johnnymo87/honk/pull/86"
        );

        // `/url` stays local and clears composer.
        app.osc52_buf.clear();
        app.composer.mode = EditorMode::Insert;
        type_str(&mut app, "/url");
        submit(&mut app);
        assert!(cmd_rx.try_recv().is_err());
        assert!(app.is_composer_empty());
        assert_eq!(
            decode_osc52(&app.osc52_buf),
            "https://sso.example.com/device?code=ABCD"
        );
    }

    #[test]
    fn test_extract_code_blocks_and_zc_z_upper_c() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_code", cmd_tx);

        // Inline fallback when no fenced blocks exist.
        app.handle_ui_event(UiEvent::Transcript(serde_json::json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "messageId": "m_code_1",
                    "content": { "type": "text", "text": "Run `git status -sb` to verify." }
                }
            }
        })));
        app.composer.mode = EditorMode::Normal;
        app.handle_key(KeyEvent::new(KeyCode::Char('z'), KeyModifiers::NONE));
        app.handle_key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::NONE));
        assert_eq!(decode_osc52(&app.osc52_buf), "git status -sb");

        // Once fenced blocks appear, `zc` copies the last fenced block with trailing `\n` stripped.
        app.handle_ui_event(UiEvent::Transcript(serde_json::json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "messageId": "m_code_2",
                    "content": {
                        "type": "text",
                        "text": "\n\n```bash\necho one\n```\n\n```rust\nfn main() {\n    println!(\"hi\");\n}\n```\n"
                    }
                }
            }
        })));
        app.osc52_buf.clear();
        app.handle_key(KeyEvent::new(KeyCode::Char('z'), KeyModifiers::NONE));
        app.handle_key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::NONE));
        assert_eq!(
            decode_osc52(&app.osc52_buf),
            "fn main() {\n    println!(\"hi\");\n}"
        );
        assert!(last_notice(&app).contains("copied code block (3 lines rust)"));

        // `zC` opens code picker, `j` moves to `echo one`, `Enter` copies it.
        app.osc52_buf.clear();
        app.handle_key(KeyEvent::new(KeyCode::Char('z'), KeyModifiers::NONE));
        app.handle_key(KeyEvent::new(KeyCode::Char('C'), KeyModifiers::SHIFT));
        assert!(app.copy_picker.is_some());
        let _ = render_rows(&mut app, 80, 24);
        app.handle_key(KeyEvent::new(KeyCode::Char('j'), KeyModifiers::NONE));
        app.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        assert!(app.copy_picker.is_none());
        assert_eq!(decode_osc52(&app.osc52_buf), "echo one");

        // `/code` stays local.
        app.osc52_buf.clear();
        app.composer.mode = EditorMode::Insert;
        type_str(&mut app, "/code");
        submit(&mut app);
        assert!(cmd_rx.try_recv().is_err());
        assert_eq!(
            decode_osc52(&app.osc52_buf),
            "fn main() {\n    println!(\"hi\");\n}"
        );

        // A newer reply with only inline backticks still wins for `zc` (per-reply fallback).
        app.handle_ui_event(UiEvent::Transcript(serde_json::json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "messageId": "m_code_3",
                    "content": { "type": "text", "text": "Now run `bd close honk-9qf.60`." }
                }
            }
        })));
        app.osc52_buf.clear();
        app.composer.mode = EditorMode::Normal;
        app.handle_key(KeyEvent::new(KeyCode::Char('z'), KeyModifiers::NONE));
        app.handle_key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::NONE));
        assert_eq!(decode_osc52(&app.osc52_buf), "bd close honk-9qf.60");
    }

    #[test]
    fn test_on_clipboard_done_osc52_fallback_drops_stale_seq() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_fb", cmd_tx);
        app.clipboard_seq = 5;

        // Stale seq (4 < 5) is ignored so an older failed copy cannot overwrite a newer one.
        app.on_clipboard_done(clipboard::ClipboardDone::FallbackOsc52 {
            seq: 4,
            text: "stale text".into(),
            silent_on_ok: false,
            label: "selection".into(),
        });
        assert!(app.osc52_buf.is_empty());

        // Current seq (5 == 5) writes OSC 52.
        app.on_clipboard_done(clipboard::ClipboardDone::FallbackOsc52 {
            seq: 5,
            text: "fallback text".into(),
            silent_on_ok: false,
            label: "selection".into(),
        });
        assert_eq!(decode_osc52(&app.osc52_buf), "fallback text");
    }

    fn make_agent_frame(msg_id: &str, text: &str) -> Value {
        json!({
            "method": "session/update",
            "params": {
                "sessionId": "ses_hist",
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "messageId": msg_id,
                    "content": { "type": "text", "text": text }
                }
            }
        })
    }

    fn buffer_text(terminal: &Terminal<TestBackend>) -> String {
        let buf = terminal.backend().buffer();
        let mut s = String::new();
        for y in 0..buf.area.height {
            for x in 0..buf.area.width {
                s.push_str(buf[(x, y)].symbol());
            }
            s.push('\n');
        }
        s
    }

    #[test]
    fn test_history_banner_renders_idle_and_loading_at_top() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_hist", cmd_tx);
        app.handle_ui_event(UiEvent::Transcript(make_agent_frame("a1", "hello")));
        app.handle_ui_event(UiEvent::HistoryState(honk_wire::HistoryState {
            has_more: true,
            before: Some("cur-1".into()),
            loaded_blocks: Some(1),
        }));

        let backend = TestBackend::new(100, 10);
        let mut terminal = Terminal::new(backend).unwrap();

        terminal.draw(|f| app.draw(f)).unwrap();
        let text = buffer_text(&terminal);
        assert!(
            text.contains(HISTORY_BANNER_IDLE),
            "expected idle banner:\n{text}"
        );

        app.history_loading = true;
        terminal.draw(|f| app.draw(f)).unwrap();
        let text_loading = buffer_text(&terminal);
        assert!(
            text_loading.contains(HISTORY_BANNER_LOADING),
            "expected loading banner:\n{text_loading}"
        );
    }

    #[test]
    fn test_scroll_up_at_top_emits_load_history_page() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_hist", cmd_tx);
        app.last_transcript_area = Rect::new(0, 0, 80, 5);
        for i in 0..10 {
            app.handle_ui_event(UiEvent::Transcript(make_agent_frame(
                &format!("a{i}"),
                &format!("line {i}"),
            )));
        }
        app.handle_ui_event(UiEvent::HistoryState(honk_wire::HistoryState {
            has_more: true,
            before: Some("cur-10".into()),
            loaded_blocks: Some(10),
        }));
        let body_height = app.transcript_body_height();
        app.viewport.top(&mut app.transcript, 80, body_height);
        app.composer.mode = EditorMode::Normal;

        app.handle_key(press(KeyCode::Char('y'), KeyModifiers::CONTROL));
        let cmd = cmd_rx.try_recv().expect("expected LoadHistoryPage");
        assert_eq!(
            cmd,
            UiCommand::LoadHistoryPage {
                before: "cur-10".into(),
                limit_blocks: crate::chat::core::DEFAULT_TAIL_BLOCKS,
                kind: HistoryLoadKind::Scroll,
            }
        );
    }

    #[test]
    fn test_gg_jumps_to_top_then_loads_more_and_stays_at_top() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_hist", cmd_tx);
        app.last_transcript_area = Rect::new(0, 0, 80, 5);
        for i in 10..20 {
            app.handle_ui_event(UiEvent::Transcript(make_agent_frame(
                &format!("a{i}"),
                &format!("line {i}"),
            )));
        }
        app.handle_ui_event(UiEvent::HistoryState(honk_wire::HistoryState {
            has_more: true,
            before: Some("cur-10".into()),
            loaded_blocks: Some(10),
        }));
        app.composer.mode = EditorMode::Normal;

        // First `gg` jumps to top of loaded window without fetching.
        app.handle_key(press(KeyCode::Char('g'), KeyModifiers::NONE));
        app.handle_key(press(KeyCode::Char('g'), KeyModifiers::NONE));
        assert!(cmd_rx.try_recv().is_err());
        assert_eq!(
            app.viewport.anchor.0,
            honk_wire::BlockKey::Text("a10".into())
        );

        // Second `gg` at top emits JumpTop page request.
        app.handle_key(press(KeyCode::Char('g'), KeyModifiers::NONE));
        app.handle_key(press(KeyCode::Char('g'), KeyModifiers::NONE));
        assert_eq!(
            cmd_rx.try_recv().unwrap(),
            UiCommand::LoadHistoryPage {
                before: "cur-10".into(),
                limit_blocks: crate::chat::core::DEFAULT_TAIL_BLOCKS,
                kind: HistoryLoadKind::JumpTop,
            }
        );

        // Older page arrives -> prepended and viewport jumps to oldest block.
        let older: Vec<Value> = (0..10)
            .map(|i| make_agent_frame(&format!("a{i}"), &format!("line {i}")))
            .collect();
        app.handle_ui_event(UiEvent::HistoryPageLoaded {
            frames: older,
            has_more: false,
            next_before: None,
            stale: false,
            requested_before: "cur-10".into(),
            kind: HistoryLoadKind::JumpTop,
        });
        assert!(!app.history_loading);
        assert!(!app.history_has_more);
        assert_eq!(
            app.viewport.anchor.0,
            honk_wire::BlockKey::Text("a0".into())
        );
    }

    #[test]
    fn test_colon_load_all_emits_command() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_hist", cmd_tx);
        app.handle_ui_event(UiEvent::HistoryState(honk_wire::HistoryState {
            has_more: true,
            before: Some("cur-all".into()),
            loaded_blocks: Some(5),
        }));

        app.execute_app_command("load-all");
        assert!(app.history_loading);
        assert_eq!(
            cmd_rx.try_recv().unwrap(),
            UiCommand::LoadAllHistory {
                before: "cur-all".into(),
            }
        );
    }

    #[test]
    fn test_colon_dump_with_history_has_more_does_not_mutate_transcript() {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_hist", cmd_tx);
        app.handle_ui_event(UiEvent::Transcript(make_agent_frame("a2", "new body")));
        app.handle_ui_event(UiEvent::HistoryState(honk_wire::HistoryState {
            has_more: true,
            before: Some("cur-dump".into()),
            loaded_blocks: Some(1),
        }));

        app.execute_app_command("dump");
        assert!(!app.pending_dump);
        assert_eq!(
            cmd_rx.try_recv().unwrap(),
            UiCommand::DumpFullHistory {
                before: "cur-dump".into(),
            }
        );

        let older = vec![make_agent_frame("a1", "old body")];
        app.handle_ui_event(UiEvent::DumpFullHistoryReady(older));
        assert!(app.pending_dump);
        assert!(app.pending_dump_older_frames.is_some());
        // Loaded transcript must NOT be bloated by older frames fetched for :dump
        // (only the original message block + the "Loading full history for :dump…" notice).
        assert!(
            !app.transcript
                .block_indices
                .contains_key(&honk_wire::BlockKey::Text("a1".into()))
        );
        assert_eq!(
            app.transcript
                .blocks
                .iter()
                .filter(|b| b.kind != crate::tui::BlockKind::Notice)
                .count(),
            1
        );
    }

    #[test]
    fn test_zu_and_zc_inspect_only_loaded_window() {
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let mut app = App::new("ses_hist", cmd_tx);
        app.handle_ui_event(UiEvent::Transcript(make_agent_frame(
            "a_loaded",
            "visit https://loaded.example.com\n\n```sh\necho loaded\n```\n",
        )));
        app.handle_ui_event(UiEvent::HistoryState(honk_wire::HistoryState {
            has_more: true,
            before: Some("cur-older".into()),
            loaded_blocks: Some(1),
        }));

        app.composer.mode = EditorMode::Normal;
        app.handle_key(press(KeyCode::Char('z'), KeyModifiers::NONE));
        app.handle_key(press(KeyCode::Char('U'), KeyModifiers::SHIFT));
        let picker = app.copy_picker.as_ref().expect("URL picker should open");
        assert_eq!(picker.filtered.len(), 1);
        app.copy_picker = None;

        app.handle_key(press(KeyCode::Char('z'), KeyModifiers::NONE));
        app.handle_key(press(KeyCode::Char('C'), KeyModifiers::SHIFT));
        let picker = app.copy_picker.as_ref().expect("code picker should open");
        assert_eq!(picker.filtered.len(), 1);
    }
}
