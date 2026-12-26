//! Transcript model and rendering for honk chat TUI.
//!
//! Pure, no terminal I/O.
//! Handles streaming updates, markdown rendering via tui-markdown, layout caching,
//! viewport virtualization, and reset/replay reconciliation.

use honk_wire::BlockKey;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;

use crate::chat::driver::{ConnectionState, UiEvent};
use crate::chat::types::{Notice, NoticeKind};
use crate::tui::hyperlink::{HyperlinkSpan, find_urls, hash_seed, link_id};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BlockKind {
    User,
    Assistant,
    Thought,
    Tool,
    Notice,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Block {
    pub key: BlockKey,
    pub kind: BlockKind,
    pub revision: u64,
    pub text: String,
    pub title: String,
    pub status: String,
    pub tool_kind: Option<String>,
    pub input_text: String,
    pub output_text: String,
    pub notification_line: Option<String>,
    pub notice: Option<Notice>,
    /// Unix seconds from goose's `_meta.goose.created` (first chunk that carries it).
    pub created: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ExpansionFlags {
    pub thoughts: bool,
    pub tools: bool,
    pub json: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LayoutKey {
    pub key: BlockKey,
    pub width: u16,
    pub flags: ExpansionFlags,
}

#[derive(Clone, Debug)]
pub struct CachedBlock {
    pub revision: u64,
    pub height: usize,
    pub lines: Arc<[Line<'static>]>,
    pub links: Arc<[Vec<HyperlinkSpan>]>,
}

#[derive(Clone, Debug)]
struct CachedPrefixSums {
    width: u16,
    flags: ExpansionFlags,
    sums: Vec<usize>,
    valid_up_to: usize,
}

pub struct Transcript {
    pub blocks: Vec<Block>,
    pub block_indices: HashMap<BlockKey, usize>,
    pub thoughts_expanded: bool,
    pub tools_expanded: bool,
    pub json_expanded: bool,
    pub color: bool,
    pub active_run: Option<String>,
    pub usage: Option<honk_wire::Usage>,
    pub layout_cache: HashMap<LayoutKey, CachedBlock>,
    pub render_count: usize,
    last_width: Option<u16>,
    cached_prefix_sums: Option<CachedPrefixSums>,
    pending_rebuild: Option<Box<Transcript>>,
    is_rebuilding: bool,
    next_notice_id: u64,
    anchor_idx_before_reset: Option<usize>,
    anchor_key_before_reset: Option<BlockKey>,
    anchor_offset_before_reset: usize,
}

impl Default for Transcript {
    fn default() -> Self {
        Self::new()
    }
}

impl Transcript {
    pub fn new() -> Self {
        Self {
            blocks: Vec::new(),
            block_indices: HashMap::new(),
            thoughts_expanded: true,
            tools_expanded: false,
            json_expanded: false,
            color: color_enabled_from_env(),
            active_run: None,
            usage: None,
            layout_cache: HashMap::new(),
            render_count: 0,
            last_width: None,
            cached_prefix_sums: None,
            pending_rebuild: None,
            is_rebuilding: false,
            next_notice_id: 1,
            anchor_idx_before_reset: None,
            anchor_key_before_reset: None,
            anchor_offset_before_reset: 0,
        }
    }

    fn invalidate_prefix_sums_from(&mut self, idx: usize) {
        if let Some(ref mut c) = self.cached_prefix_sums {
            c.valid_up_to = c.valid_up_to.min(idx);
        }
    }

    pub fn apply_frame(&mut self, frame: &Value) -> bool {
        match frame.get("method").and_then(Value::as_str) {
            Some(honk_wire::method::RESET) => {
                self.is_rebuilding = true;
                let mut fresh = Transcript::new();
                fresh.thoughts_expanded = self.thoughts_expanded;
                fresh.tools_expanded = self.tools_expanded;
                fresh.json_expanded = self.json_expanded;
                fresh.color = self.color;
                fresh.active_run = self.active_run.clone();
                fresh.next_notice_id = self.next_notice_id;
                self.pending_rebuild = Some(Box::new(fresh));
                false
            }
            Some(honk_wire::method::REPLAY_DONE) => {
                if let Some(mut fresh) = self.pending_rebuild.take() {
                    for b in &self.blocks {
                        if b.kind == BlockKind::Notice {
                            let idx = fresh.blocks.len();
                            fresh.blocks.push(b.clone());
                            fresh.block_indices.insert(b.key.clone(), idx);
                        }
                    }
                    self.blocks = fresh.blocks;
                    self.block_indices = fresh.block_indices;
                    self.usage = fresh.usage.or(self.usage.take());
                    self.layout_cache.clear();
                    self.cached_prefix_sums = None;
                    self.is_rebuilding = false;
                    self.next_notice_id = self.next_notice_id.max(fresh.next_notice_id);
                    true
                } else {
                    false
                }
            }
            Some("session/update") => {
                if self.is_rebuilding {
                    if let Some(ref mut fresh) = self.pending_rebuild {
                        fresh.apply_session_update(frame);
                    }
                } else {
                    self.apply_session_update(frame);
                }
                false
            }
            _ => false,
        }
    }

    /// Prepend older `session/update` frames ahead of existing blocks, skipping any
    /// block keys already present (except backfilling missing metadata on split
    /// `BlockKind::Tool` blocks). Rebuilds `block_indices` and invalidates prefix sums
    /// while preserving existing `layout_cache` entries (keyed by `BlockKey`).
    /// Returns the number of newly prepended blocks.
    pub fn prepend_frames(&mut self, frames: &[Value]) -> usize {
        let mut tmp = Transcript::new();
        tmp.color = self.color;
        tmp.thoughts_expanded = self.thoughts_expanded;
        tmp.tools_expanded = self.tools_expanded;
        tmp.json_expanded = self.json_expanded;

        for frame in frames {
            if frame.get("method").and_then(Value::as_str) == Some("session/update") {
                tmp.apply_frame(frame);
            }
        }

        let mut older_blocks = Vec::new();
        let mut merged_existing = false;
        for b in tmp.blocks {
            if let Some(&existing_idx) = self.block_indices.get(&b.key) {
                if b.kind == BlockKind::Tool
                    && self.blocks[existing_idx].kind == BlockKind::Tool
                    && merge_older_tool_metadata(&mut self.blocks[existing_idx], b)
                {
                    merged_existing = true;
                }
                continue;
            }
            older_blocks.push(b);
        }

        if older_blocks.is_empty() {
            if merged_existing {
                self.cached_prefix_sums = None;
            }
            return 0;
        }

        let added = older_blocks.len();
        older_blocks.append(&mut self.blocks);
        self.blocks = older_blocks;
        if added < self.blocks.len() {
            self.blocks[added].revision += 1;
        }

        self.block_indices.clear();
        for (idx, b) in self.blocks.iter().enumerate() {
            self.block_indices.insert(b.key.clone(), idx);
        }
        self.cached_prefix_sums = None;
        added
    }

    /// Render markdown for `older_frames` (deduplicated against currently loaded blocks,
    /// merging split `BlockKind::Tool` metadata into the loaded half) concatenated before
    /// `self.to_markdown()`, without mutating `self`.
    pub fn to_markdown_with_older(&self, older_frames: &[Value]) -> String {
        if older_frames.is_empty() {
            return self.to_markdown();
        }
        let mut tmp = Transcript::new();
        tmp.color = self.color;
        tmp.thoughts_expanded = self.thoughts_expanded;
        tmp.tools_expanded = self.tools_expanded;
        tmp.json_expanded = self.json_expanded;
        for frame in older_frames {
            if frame.get("method").and_then(Value::as_str) == Some("session/update") {
                tmp.apply_frame(frame);
            }
        }
        let mut current_blocks: Option<Vec<Block>> = None;
        let mut older_blocks = Vec::new();
        for b in tmp.blocks {
            if let Some(&existing_idx) = self.block_indices.get(&b.key) {
                if b.kind == BlockKind::Tool && self.blocks[existing_idx].kind == BlockKind::Tool {
                    let blocks = current_blocks.get_or_insert_with(|| self.blocks.clone());
                    merge_older_tool_metadata(&mut blocks[existing_idx], b);
                }
                continue;
            }
            older_blocks.push(b);
        }
        tmp.blocks = older_blocks;
        let older_md = tmp.to_markdown();
        let current_md = match current_blocks {
            Some(blocks) => render_blocks_markdown(&blocks),
            None => self.to_markdown(),
        };
        match (older_md.is_empty(), current_md.is_empty()) {
            (true, _) => current_md,
            (false, true) => older_md,
            (false, false) => format!("{older_md}{current_md}"),
        }
    }

    fn apply_session_update(&mut self, frame: &Value) {
        let Some(u) = frame.pointer("/params/update") else {
            return;
        };

        if let Some(usage) = honk_wire::usage(u) {
            self.usage = Some(usage);
        }

        if let Some(state) = honk_wire::run_state(u) {
            self.active_run = state;
            if self.active_run.is_none() {
                // Run ended (activeRunId null): mark any pending/in-progress tool blocks as interrupted
                let mut first_modified = None;
                for (idx, b) in self.blocks.iter_mut().enumerate() {
                    if b.kind == BlockKind::Tool
                        && (b.status == "pending"
                            || b.status == "in_progress"
                            || b.status.is_empty())
                    {
                        b.status = "interrupted".to_string();
                        b.revision += 1;
                        if first_modified.is_none() {
                            first_modified = Some(idx);
                        }
                    }
                }
                // Invalidate the last assistant block if any, so streaming placeholder flips to markdown
                if let Some(last_ast_idx) = self
                    .blocks
                    .iter()
                    .rposition(|b| b.kind == BlockKind::Assistant)
                {
                    self.blocks[last_ast_idx].revision += 1;
                    first_modified =
                        Some(first_modified.map_or(last_ast_idx, |m| m.min(last_ast_idx)));
                }
                if let Some(idx) = first_modified {
                    self.invalidate_prefix_sums_from(idx);
                }
            }
        }

        let Some(key) = honk_wire::block_key(u) else {
            return;
        };
        let kind = match &key {
            BlockKey::User(_) => BlockKind::User,
            BlockKey::Text(_) => BlockKind::Assistant,
            BlockKey::Thought(_) => BlockKind::Thought,
            BlockKey::Tool(_) => BlockKind::Tool,
            BlockKey::Notice(_) => BlockKind::Notice,
        };

        let idx = if let Some(&i) = self.block_indices.get(&key) {
            i
        } else {
            let i = self.blocks.len();
            self.blocks.push(Block {
                key: key.clone(),
                kind,
                revision: 0,
                text: String::new(),
                title: String::new(),
                status: String::new(),
                tool_kind: None,
                input_text: String::new(),
                output_text: String::new(),
                notification_line: None,
                notice: None,
                created: None,
            });
            self.block_indices.insert(key.clone(), i);
            i
        };

        self.invalidate_prefix_sums_from(idx);
        self.blocks[idx].revision += 1;
        if self.blocks[idx].created.is_none() {
            self.blocks[idx].created = u.pointer("/_meta/goose/created").and_then(Value::as_i64);
        }

        match &key {
            BlockKey::Tool(_) => {
                let block = &mut self.blocks[idx];
                if let Some(t) = u.get("title").and_then(Value::as_str) {
                    block.title = t.to_string();
                }
                if let Some(s) = u.get("status").and_then(Value::as_str) {
                    block.status = s.to_string();
                }
                if let Some(raw_in) = u.get("rawInput") {
                    block.input_text = extract_input_text(raw_in);
                    if !block.title.contains(" · ") && !block.title.is_empty() {
                        block.title =
                            honk_wire::export::format_tool_title(&block.title, Some(raw_in));
                    }
                }
                if let Some(out) = extract_output_text(u) {
                    if !block.output_text.is_empty() && !out.is_empty() {
                        block.output_text.push('\n');
                    }
                    block.output_text.push_str(&out);
                }
                if let Some(notif) = extract_notification_line(u) {
                    block.notification_line = Some(notif);
                }
            }
            _ => {
                let is_user = self.blocks[idx].kind == BlockKind::User;
                let prev_run_start = if is_user
                    && idx > 0
                    && self.blocks[idx - 1].kind == BlockKind::User
                    && self.blocks[idx - 1].text == self.blocks[idx].text
                {
                    let mut f = idx - 1;
                    while f > 0
                        && self.blocks[f - 1].kind == BlockKind::User
                        && self.blocks[f - 1].text == self.blocks[idx].text
                    {
                        f -= 1;
                    }
                    Some(f)
                } else {
                    None
                };

                if let Some(t) = honk_wire::text_of(u) {
                    self.blocks[idx].text.push_str(t);
                }

                if is_user {
                    if let Some(prs) = prev_run_start
                        && self.blocks[prs].text != self.blocks[idx].text
                    {
                        self.blocks[prs].revision += 1;
                        self.invalidate_prefix_sums_from(prs);
                    }

                    let mut first_idx = idx;
                    while first_idx > 0
                        && self.blocks[first_idx - 1].kind == BlockKind::User
                        && self.blocks[first_idx - 1].text == self.blocks[idx].text
                    {
                        first_idx -= 1;
                    }
                    if first_idx != idx {
                        self.blocks[first_idx].revision += 1;
                        self.invalidate_prefix_sums_from(first_idx);
                    }
                }
            }
        }
    }

    pub fn apply_notice(&mut self, notice: Notice) {
        let key = BlockKey::Notice(format!("notice_{}", self.next_notice_id));
        self.next_notice_id += 1;
        if let Some(ref mut fresh) = self.pending_rebuild {
            fresh.next_notice_id = fresh.next_notice_id.max(self.next_notice_id);
        }

        let clean_text = notice
            .text
            .strip_prefix("[honk] ")
            .or_else(|| notice.text.strip_prefix("[honk]"))
            .unwrap_or(&notice.text)
            .to_string();

        let idx = self.blocks.len();
        self.invalidate_prefix_sums_from(idx);
        self.blocks.push(Block {
            key: key.clone(),
            kind: BlockKind::Notice,
            revision: 1,
            text: clean_text,
            title: String::new(),
            status: String::new(),
            tool_kind: None,
            input_text: String::new(),
            output_text: String::new(),
            notification_line: None,
            notice: Some(notice),
            created: None,
        });
        self.block_indices.insert(key, idx);
    }

    pub fn usage(&self) -> Option<&honk_wire::Usage> {
        self.usage.as_ref()
    }

    pub fn abort_rebuild(&mut self) {
        if self.is_rebuilding {
            self.pending_rebuild = None;
            self.is_rebuilding = false;
        }
    }

    pub fn apply_ui_event(&mut self, event: &UiEvent, viewport: &mut Viewport) {
        match event {
            UiEvent::Transcript(frame) => {
                let method = frame.get("method").and_then(Value::as_str);
                if method == Some(honk_wire::method::RESET) {
                    self.anchor_idx_before_reset =
                        self.block_indices.get(&viewport.anchor.0).copied();
                    self.anchor_key_before_reset = Some(viewport.anchor.0.clone());
                    self.anchor_offset_before_reset = viewport.anchor.1;
                }

                let was_follow = viewport.follow;
                let swapped = self.apply_frame(frame);
                if swapped {
                    if was_follow {
                        viewport.follow = true;
                    } else if let Some(ref old_key) = self.anchor_key_before_reset {
                        if self.block_indices.contains_key(old_key) {
                            viewport.anchor = (old_key.clone(), self.anchor_offset_before_reset);
                        } else if !self.blocks.is_empty() {
                            let fallback_idx = self
                                .anchor_idx_before_reset
                                .unwrap_or(0)
                                .min(self.blocks.len() - 1);
                            viewport.anchor = (self.blocks[fallback_idx].key.clone(), 0);
                        }
                    } else if !self.blocks.is_empty() {
                        let fallback_idx = self
                            .block_indices
                            .get(&viewport.anchor.0)
                            .copied()
                            .unwrap_or(0)
                            .min(self.blocks.len() - 1);
                        viewport.anchor = (self.blocks[fallback_idx].key.clone(), 0);
                    }
                }
            }
            UiEvent::Notice(notice) => {
                self.apply_notice(notice.clone());
            }
            UiEvent::SessionNew { result } => {
                if let Some((text, has_failures)) = format_extension_results(result) {
                    let notice = if has_failures {
                        Notice::warning(text)
                    } else {
                        Notice::info(text)
                    };
                    self.apply_notice(notice);
                }
                for notice in format_mcp_launch_notices(result) {
                    self.apply_notice(notice);
                }
            }
            UiEvent::Attached { result } => {
                if let Some(text) = format_failed_extensions(result) {
                    self.apply_notice(Notice::warning(text));
                }
            }
            UiEvent::State(snapshot) if snapshot.connection != ConnectionState::Live => {
                self.abort_rebuild();
            }
            _ => {}
        }
    }

    pub fn toggle_thoughts(&mut self) {
        self.thoughts_expanded = !self.thoughts_expanded;
        self.cached_prefix_sums = None;
    }

    pub fn toggle_tools(&mut self) {
        self.tools_expanded = !self.tools_expanded;
        self.cached_prefix_sums = None;
    }

    pub fn toggle_json(&mut self) {
        self.json_expanded = !self.json_expanded;
        self.cached_prefix_sums = None;
    }

    pub fn set_color(&mut self, color: bool) {
        if self.color != color {
            self.color = color;
            self.layout_cache.clear();
            self.cached_prefix_sums = None;
        }
        if let Some(ref mut fresh) = self.pending_rebuild {
            fresh.color = color;
        }
    }

    pub fn render_block(&mut self, block_idx: usize, width: u16) -> Arc<[Line<'static>]> {
        self.render_block_with_links(block_idx, width).0
    }

    pub fn render_block_with_links(
        &mut self,
        block_idx: usize,
        width: u16,
    ) -> (Arc<[Line<'static>]>, Arc<[Vec<HyperlinkSpan>]>) {
        if block_idx >= self.blocks.len() {
            return (Arc::new([]), Arc::new([]));
        }
        let block = &self.blocks[block_idx];
        let flags = ExpansionFlags {
            thoughts: self.thoughts_expanded,
            tools: self.tools_expanded,
            json: self.json_expanded,
        };
        let key = LayoutKey {
            key: block.key.clone(),
            width,
            flags,
        };

        if self.last_width != Some(width) {
            self.layout_cache.retain(|k, _| k.width == width);
            self.last_width = Some(width);
        }

        if let Some(entry) = self
            .layout_cache
            .get(&key)
            .filter(|e| e.revision == block.revision)
        {
            return (entry.lines.clone(), entry.links.clone());
        }

        self.render_count += 1;

        let is_streaming = self.active_run.is_some() && block_idx == self.blocks.len() - 1;
        let mut link_ctx = LinkCtx::new(&block.key);

        let mut rows = match block.kind {
            BlockKind::User => {
                if block_idx > 0
                    && self.blocks[block_idx - 1].kind == BlockKind::User
                    && self.blocks[block_idx - 1].text == block.text
                {
                    Vec::new()
                } else {
                    let mut count = 1;
                    while block_idx + count < self.blocks.len()
                        && self.blocks[block_idx + count].kind == BlockKind::User
                        && self.blocks[block_idx + count].text == block.text
                    {
                        count += 1;
                    }
                    render_user(
                        &block.text,
                        count,
                        self.json_expanded,
                        self.color,
                        width,
                        &mut link_ctx,
                    )
                }
            }
            BlockKind::Assistant => {
                render_assistant(&block.text, is_streaming, width, &mut link_ctx)
            }
            BlockKind::Thought => {
                render_thought(&block.text, self.thoughts_expanded, width, &mut link_ctx)
            }
            BlockKind::Tool => render_tool(block, self.tools_expanded, width, &mut link_ctx),
            BlockKind::Notice => render_notice(block, width, &mut link_ctx),
        };

        if !rows.is_empty()
            && block_idx > 0
            && needs_separator(self.blocks[block_idx - 1].kind, block.kind)
        {
            rows.insert(0, (Line::raw(""), Vec::new()));
        }

        let height = rows.len();
        let mut lines_vec = Vec::with_capacity(height);
        let mut links_vec = Vec::with_capacity(height);
        for (line, links) in rows {
            lines_vec.push(line);
            links_vec.push(links);
        }
        let arc_lines: Arc<[Line<'static>]> = lines_vec.into();
        let arc_links: Arc<[Vec<HyperlinkSpan>]> = links_vec.into();
        self.layout_cache.insert(
            key,
            CachedBlock {
                revision: block.revision,
                height,
                lines: arc_lines.clone(),
                links: arc_links.clone(),
            },
        );
        (arc_lines, arc_links)
    }

    pub fn block_height(&mut self, block_idx: usize, width: u16) -> usize {
        if block_idx >= self.blocks.len() {
            return 0;
        }
        let block = &self.blocks[block_idx];
        let key = LayoutKey {
            key: block.key.clone(),
            width,
            flags: ExpansionFlags {
                thoughts: self.thoughts_expanded,
                tools: self.tools_expanded,
                json: self.json_expanded,
            },
        };

        if let Some(entry) = self
            .layout_cache
            .get(&key)
            .filter(|e| e.revision == block.revision)
        {
            return entry.height;
        }

        self.render_block(block_idx, width).len()
    }

    fn ensure_prefix_sums(&mut self, width: u16) {
        let flags = ExpansionFlags {
            thoughts: self.thoughts_expanded,
            tools: self.tools_expanded,
            json: self.json_expanded,
        };
        let n_blocks = self.blocks.len();
        let (valid_up_to, start_sum) = match &self.cached_prefix_sums {
            Some(c) if c.width == width && c.flags == flags => {
                let v = c.valid_up_to.min(n_blocks);
                let sum = if v < c.sums.len() { c.sums[v] } else { 0 };
                (v, sum)
            }
            _ => (0, 0),
        };

        if valid_up_to == 0 {
            self.cached_prefix_sums = Some(CachedPrefixSums {
                width,
                flags,
                sums: vec![0],
                valid_up_to: 0,
            });
        } else if let Some(ref mut c) = self.cached_prefix_sums {
            c.sums.truncate(valid_up_to + 1);
        }

        let mut current = start_sum;
        for i in valid_up_to..n_blocks {
            let h = self.block_height(i, width);
            current += h;
            self.cached_prefix_sums.as_mut().unwrap().sums.push(current);
        }
        self.cached_prefix_sums.as_mut().unwrap().valid_up_to = n_blocks;
    }

    pub fn prefix_sums(&mut self, width: u16) -> Vec<usize> {
        self.ensure_prefix_sums(width);
        self.cached_prefix_sums.as_ref().unwrap().sums.clone()
    }

    pub fn total_height(&mut self, width: u16) -> usize {
        self.ensure_prefix_sums(width);
        *self
            .cached_prefix_sums
            .as_ref()
            .unwrap()
            .sums
            .last()
            .unwrap_or(&0)
    }

    pub fn to_markdown(&self) -> String {
        render_blocks_markdown(&self.blocks)
    }

    pub fn last_assistant_text(&self) -> Option<&str> {
        self.blocks
            .iter()
            .rev()
            .find(|b| b.kind == BlockKind::Assistant)
            .map(|b| b.text.as_str())
    }

    /// Extracts unwrapped `http://` / `https://` URLs from transcript blocks, newest-first
    /// and deduplicated by exact URL string.
    pub fn extract_urls(&self) -> Vec<crate::tui::copy_picker::UrlItem> {
        use crate::tui::copy_picker::UrlItem;
        use std::collections::HashSet;

        let mut seen = HashSet::new();
        let mut out = Vec::new();

        let push_from_text = |text: &str,
                              source: &'static str,
                              seen: &mut HashSet<String>,
                              out: &mut Vec<UrlItem>| {
            for line in text.lines().rev() {
                let found = find_urls(line);
                for u in found.into_iter().rev() {
                    let url = u.url.to_string();
                    if seen.insert(url.clone()) {
                        out.push(UrlItem {
                            url,
                            context: line.trim().to_string(),
                            source,
                        });
                    }
                }
            }
        };

        for b in self.blocks.iter().rev() {
            match b.kind {
                BlockKind::Assistant => push_from_text(&b.text, "assistant", &mut seen, &mut out),
                BlockKind::Tool => {
                    push_from_text(&b.output_text, "tool", &mut seen, &mut out);
                    push_from_text(&b.input_text, "tool", &mut seen, &mut out);
                }
                BlockKind::User => push_from_text(&b.text, "you", &mut seen, &mut out),
                BlockKind::Thought | BlockKind::Notice => {}
            }
        }

        out
    }

    /// Extracts code snippets from assistant messages, newest-first (last snippet in the
    /// newest reply at index 0).
    ///
    /// For each assistant reply, prefers fenced code blocks (stripping markdown fences and a
    /// single trailing newline so single-line commands don't auto-execute on paste). If a
    /// reply has no fenced blocks, falls back to its inline backtick spans so a latest reply
    /// like ``Run `bd close ...` `` is still picked up by `zc` and shown in `zC`.
    pub fn extract_code_blocks(&self) -> Vec<crate::tui::copy_picker::CodeItem> {
        use crate::tui::copy_picker::CodeItem;
        use pulldown_cmark::{CodeBlockKind, Event, Options, Parser, Tag, TagEnd};
        use std::collections::HashSet;

        let mut out = Vec::new();
        let mut seen_inline = HashSet::new();

        for b in self.blocks.iter().rev() {
            if b.kind != BlockKind::Assistant {
                continue;
            }
            let has_fence = b.text.contains("```") || b.text.contains("~~~");
            if !has_fence && !b.text.contains('`') {
                continue;
            }

            let parser = Parser::new_ext(&b.text, Options::empty());
            let mut in_fenced: Option<(String, String)> = None;
            let mut fenced_items: Vec<CodeItem> = Vec::new();
            let mut inline_items: Vec<CodeItem> = Vec::new();

            for ev in parser {
                match ev {
                    Event::Start(Tag::CodeBlock(CodeBlockKind::Fenced(info))) => {
                        let lang = info.split_whitespace().next().unwrap_or("").to_string();
                        in_fenced = Some((lang, String::new()));
                    }
                    Event::Text(t) => {
                        if let Some((_, ref mut buf)) = in_fenced {
                            buf.push_str(&t);
                        }
                    }
                    Event::Code(c) => {
                        if let Some((_, ref mut buf)) = in_fenced {
                            buf.push_str(&c);
                        } else {
                            let s = c.trim();
                            if !s.is_empty() {
                                inline_items.push(CodeItem {
                                    code: s.to_string(),
                                    lang: "inline".to_string(),
                                    preview: s.to_string(),
                                    line_count: 1,
                                });
                            }
                        }
                    }
                    Event::End(TagEnd::CodeBlock) => {
                        if let Some((lang, raw)) = in_fenced.take() {
                            let code = raw.strip_suffix('\n').unwrap_or(&raw).to_string();
                            if !code.trim().is_empty() {
                                let line_count = code.lines().count().max(1);
                                let preview = code
                                    .lines()
                                    .find(|l| !l.trim().is_empty())
                                    .unwrap_or("")
                                    .trim()
                                    .to_string();
                                fenced_items.push(CodeItem {
                                    code,
                                    lang,
                                    preview,
                                    line_count,
                                });
                            }
                        }
                    }
                    _ => {}
                }
            }

            if !fenced_items.is_empty() {
                out.extend(fenced_items.into_iter().rev());
            } else {
                for item in inline_items.into_iter().rev() {
                    if seen_inline.insert(item.code.clone()) {
                        out.push(item);
                    }
                }
            }
        }

        out
    }
}

fn extract_input_text(val: &Value) -> String {
    if let Some(s) = val.as_str() {
        s.to_string()
    } else if val.is_object() || val.is_array() {
        serde_json::to_string_pretty(val).unwrap_or_else(|_| val.to_string())
    } else {
        val.to_string()
    }
}

fn extract_output_text(u: &Value) -> Option<String> {
    if let Some(content) = u.get("content") {
        if let Some(arr) = content.as_array() {
            let mut parts = Vec::new();
            for item in arr {
                if let Some(t) = item.pointer("/content/text").and_then(Value::as_str) {
                    parts.push(t.to_string());
                } else if let Some(t) = item.get("text").and_then(Value::as_str) {
                    parts.push(t.to_string());
                }
            }
            if !parts.is_empty() {
                return Some(parts.join("\n"));
            }
        } else if let Some(s) = content.as_str() {
            return Some(s.to_string());
        }
    }

    if let Some(raw_out) = u.get("rawOutput") {
        if let Some(obj) = raw_out.as_object() {
            let stdout = obj.get("stdout").and_then(Value::as_str).unwrap_or("");
            let stderr = obj.get("stderr").and_then(Value::as_str).unwrap_or("");
            let mut s = String::new();
            if !stdout.is_empty() {
                s.push_str(stdout);
            }
            if !stderr.is_empty() {
                if !s.is_empty() && !s.ends_with('\n') {
                    s.push('\n');
                }
                s.push_str("stderr: ");
                s.push_str(stderr);
            }
            if !s.is_empty() {
                return Some(s);
            }
        } else if let Some(s) = raw_out.as_str() {
            return Some(s.to_string());
        } else {
            return Some(
                serde_json::to_string_pretty(raw_out).unwrap_or_else(|_| raw_out.to_string()),
            );
        }
    }

    None
}

fn extract_notification_line(u: &Value) -> Option<String> {
    let notif = u.pointer("/_meta/toolNotification")?;
    if let Some(chunks) = notif.pointer("/params/chunks").and_then(Value::as_array) {
        for chunk in chunks.iter().rev() {
            if let Some(out) = chunk.get("output").and_then(Value::as_str) {
                let trimmed = out.trim();
                if !trimmed.is_empty() {
                    let last_line = trimmed.lines().next_back().unwrap_or(trimmed);
                    return Some(last_line.trim().to_string());
                }
            }
        }
    }

    for key in &["summary", "message", "status", "text", "type"] {
        if let Some(s) = notif.get(*key).and_then(Value::as_str) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                let line = trimmed.lines().next().unwrap_or(trimmed);
                return Some(line.to_string());
            }
        }
    }

    None
}

// Line wrapping helpers
type WrappedRow = (Line<'static>, Vec<HyperlinkSpan>);

struct LinkCtx {
    seed: u64,
    next_occ: usize,
}

impl LinkCtx {
    fn new(key: &BlockKey) -> Self {
        let key_str = format!("{key:?}");
        Self {
            seed: hash_seed(key_str.as_bytes()),
            next_occ: 0,
        }
    }

    fn next_id(&mut self, url: &str) -> u64 {
        let occ = self.next_occ;
        self.next_occ += 1;
        link_id(self.seed, occ, url)
    }
}

struct IndexedUrl {
    byte_start: usize,
    byte_end: usize,
    id: u64,
    url: Arc<str>,
}

/// Display width as rendered by Ratatui's `Line`/`Span` widget: skips control
/// graphemes (e.g. `\t`) and measures each remaining grapheme as a unit (e.g.
/// VS16 emoji like `⚠️`).
fn ratatui_str_width(s: &str) -> usize {
    Span::raw(s)
        .styled_graphemes(Style::default())
        .map(|g| unicode_width::UnicodeWidthStr::width(g.symbol))
        .sum()
}

fn ratatui_spans_width(spans: &[Span<'_>]) -> usize {
    spans
        .iter()
        .map(|s| ratatui_str_width(s.content.as_ref()))
        .sum()
}

fn record_links_for_slice(
    row_links: &mut Vec<HyperlinkSpan>,
    plain: &str,
    urls: &[IndexedUrl],
    b_start: usize,
    b_end: usize,
    col_start: usize,
) {
    if urls.is_empty() || b_start >= b_end {
        return;
    }
    for u in urls {
        if u.byte_end <= b_start {
            continue;
        }
        if u.byte_start >= b_end {
            break;
        }
        let ov_start = b_start.max(u.byte_start);
        let ov_end = b_end.min(u.byte_end);
        let prefix_w = ratatui_str_width(&plain[b_start..ov_start]);
        let seg_w = ratatui_str_width(&plain[ov_start..ov_end]);
        if seg_w == 0 {
            continue;
        }
        let c_start = (col_start + prefix_w) as u16;
        let c_end = (col_start + prefix_w + seg_w) as u16;
        if let Some(last) = row_links.last_mut()
            && last.id == u.id
            && last.col_end == c_start
        {
            last.col_end = c_end;
        } else {
            row_links.push(HyperlinkSpan {
                col_start: c_start,
                col_end: c_end,
                id: u.id,
                url: u.url.clone(),
            });
        }
    }
}

struct Token {
    text: String,
    style: Style,
    is_whitespace: bool,
    is_newline: bool,
    width: usize,
    byte_start: usize,
}

fn detect_hanging_indent(line: &Line) -> usize {
    if line.spans.is_empty() {
        return 0;
    }

    let mut span_idx = 0;
    let mut base = 0;

    // Check for user prompt prefix ("> " or "  ")
    if let Some(first) = line.spans.first()
        && (first.content == "> "
            || (first.content == "  "
                && line.spans.len() > 1
                && (line.spans[1].content.ends_with(": ")
                    || line.spans[1].content.starts_with("• "))))
    {
        base = 2;
        span_idx = 1;
    }

    if span_idx >= line.spans.len() {
        return base;
    }

    let first_text = line.spans[span_idx].content.as_ref();

    // Bullets
    if first_text.starts_with("  • ") {
        return base + 4;
    }
    if first_text.starts_with("    • ") {
        return base + 6;
    }
    if first_text.starts_with("      • ") {
        return base + 8;
    }
    if first_text.starts_with("• ") {
        return base + 2;
    }

    // Key: value lines (e.g. "key: ")
    if first_text.ends_with(": ") {
        return base + unicode_width::UnicodeWidthStr::width(first_text);
    }

    // Indented sub-block markers
    if first_text == "  - " || first_text == "    " || first_text == "  " || first_text == "      "
    {
        let lead_w = unicode_width::UnicodeWidthStr::width(first_text);
        if span_idx + 1 < line.spans.len() {
            let second_text = line.spans[span_idx + 1].content.as_ref();
            if second_text.ends_with(": ") {
                return base + lead_w + unicode_width::UnicodeWidthStr::width(second_text);
            }
        }
        return base + lead_w;
    }

    base
}

pub fn wrap_line(line: Line<'static>, width: usize) -> Vec<Line<'static>> {
    let hanging_indent = detect_hanging_indent(&line);
    wrap_line_with_indent(line, width, hanging_indent)
}

pub fn wrap_line_with_indent(
    line: Line<'static>,
    width: usize,
    hanging_indent: usize,
) -> Vec<Line<'static>> {
    let mut ctx = LinkCtx {
        seed: 0,
        next_occ: 0,
    };
    wrap_line_with_indent_and_links(line, width, hanging_indent, &mut ctx)
        .into_iter()
        .map(|(l, _)| l)
        .collect()
}

fn wrap_line_with_links(
    line: Line<'static>,
    width: usize,
    link_ctx: &mut LinkCtx,
) -> Vec<WrappedRow> {
    let hanging_indent = detect_hanging_indent(&line);
    wrap_line_with_indent_and_links(line, width, hanging_indent, link_ctx)
}

fn wrap_line_with_indent_and_links(
    line: Line<'static>,
    width: usize,
    hanging_indent: usize,
    link_ctx: &mut LinkCtx,
) -> Vec<WrappedRow> {
    let line_style = line.style;
    let max_width = width.max(1);

    // Detect bare URLs on the unwrapped line so every wrapped segment of the
    // same URL gets the exact same OSC 8 id and unmodified target URI.
    let (plain, indexed_urls): (String, Vec<IndexedUrl>) =
        if line.spans.iter().any(|s| s.content.contains(':')) {
            let mut buf = String::new();
            for s in &line.spans {
                buf.push_str(s.content.as_ref());
            }
            let urls = find_urls(&buf)
                .into_iter()
                .map(|u| {
                    let id = link_ctx.next_id(&u.url);
                    IndexedUrl {
                        byte_start: u.byte_start,
                        byte_end: u.byte_end,
                        id,
                        url: u.url,
                    }
                })
                .collect();
            (buf, urls)
        } else {
            (String::new(), Vec::new())
        };

    let total_width: usize = line
        .spans
        .iter()
        .map(|s| unicode_width::UnicodeWidthStr::width(s.content.as_ref()))
        .sum();

    if total_width <= max_width && !line.spans.iter().any(|s| s.content.contains('\n')) {
        let mut row_links = Vec::new();
        if !indexed_urls.is_empty() {
            record_links_for_slice(&mut row_links, &plain, &indexed_urls, 0, plain.len(), 0);
        }
        return vec![(line, row_links)];
    }

    let hanging_indent = hanging_indent.min(max_width.saturating_sub(10));
    let indent_span = if hanging_indent > 0 {
        Some(Span::raw(" ".repeat(hanging_indent)))
    } else {
        None
    };

    // Tokenize
    let mut tokens: Vec<Token> = Vec::new();
    let mut byte_cursor: usize = 0;
    for span in line.spans {
        let content = span.content;
        let style = span.style;
        let mut chars = content.chars().peekable();

        while let Some(&c) = chars.peek() {
            let tok_byte_start = byte_cursor;
            if c == '\n' {
                chars.next();
                byte_cursor += c.len_utf8();
                tokens.push(Token {
                    text: "\n".to_string(),
                    style,
                    is_whitespace: true,
                    is_newline: true,
                    width: 0,
                    byte_start: tok_byte_start,
                });
            } else if c.is_whitespace() {
                let mut ws = String::new();
                let mut w = 0;
                while let Some(&next_c) = chars.peek() {
                    if next_c != '\n' && next_c.is_whitespace() {
                        ws.push(next_c);
                        w += unicode_width::UnicodeWidthChar::width(next_c).unwrap_or(1);
                        byte_cursor += next_c.len_utf8();
                        chars.next();
                    } else {
                        break;
                    }
                }
                tokens.push(Token {
                    text: ws,
                    style,
                    is_whitespace: true,
                    is_newline: false,
                    width: w,
                    byte_start: tok_byte_start,
                });
            } else {
                let char_width = unicode_width::UnicodeWidthChar::width(c).unwrap_or(1);
                if char_width >= 2 {
                    // CJK or emoji: individual token so it can wrap freely
                    chars.next();
                    byte_cursor += c.len_utf8();
                    tokens.push(Token {
                        text: c.to_string(),
                        style,
                        is_whitespace: false,
                        is_newline: false,
                        width: char_width,
                        byte_start: tok_byte_start,
                    });
                } else {
                    // ASCII word
                    let mut word = String::new();
                    let mut w = 0;
                    while let Some(&next_c) = chars.peek() {
                        if !next_c.is_whitespace() {
                            let nw = unicode_width::UnicodeWidthChar::width(next_c).unwrap_or(1);
                            if nw < 2 {
                                word.push(next_c);
                                w += nw;
                                byte_cursor += next_c.len_utf8();
                                chars.next();
                            } else {
                                break;
                            }
                        } else {
                            break;
                        }
                    }
                    tokens.push(Token {
                        text: word,
                        style,
                        is_whitespace: false,
                        is_newline: false,
                        width: w,
                        byte_start: tok_byte_start,
                    });
                }
            }
        }
    }

    let mut result: Vec<WrappedRow> = Vec::new();
    let mut current_spans: Vec<Span<'static>> = Vec::new();
    let mut current_links: Vec<HyperlinkSpan> = Vec::new();
    let mut current_width: usize = 0;
    let mut is_start_of_original_line = true;

    for token in tokens {
        if token.is_newline {
            let mut l = Line::from(std::mem::take(&mut current_spans));
            l.style = line_style;
            result.push((l, std::mem::take(&mut current_links)));
            current_width = 0;
            is_start_of_original_line = true;
            continue;
        }

        if token.is_whitespace {
            if current_width == 0 {
                if is_start_of_original_line {
                    current_spans.push(Span::styled(token.text, token.style));
                    current_width += token.width;
                }
            } else if current_width == hanging_indent && !is_start_of_original_line {
                // Ignore inter-word whitespace right at the wrap boundary of continuation line
            } else if current_width + token.width <= max_width {
                current_spans.push(Span::styled(token.text, token.style));
                current_width += token.width;
            } else {
                let mut l = Line::from(std::mem::take(&mut current_spans));
                l.style = line_style;
                result.push((l, std::mem::take(&mut current_links)));
                if let Some(ref ind) = indent_span {
                    current_spans.push(ind.clone());
                    current_width = hanging_indent;
                } else {
                    current_width = 0;
                }
            }
            continue;
        }

        // Non-whitespace
        is_start_of_original_line = false;
        if current_width == 0
            && hanging_indent > 0
            && !result.is_empty()
            && let Some(ref ind) = indent_span
        {
            current_spans.push(ind.clone());
            current_width = hanging_indent;
        }

        if current_width + token.width <= max_width {
            if !indexed_urls.is_empty() {
                let b_end = token.byte_start + token.text.len();
                let col_start = ratatui_spans_width(&current_spans);
                record_links_for_slice(
                    &mut current_links,
                    &plain,
                    &indexed_urls,
                    token.byte_start,
                    b_end,
                    col_start,
                );
            }
            current_spans.push(Span::styled(token.text, token.style));
            current_width += token.width;
        } else {
            if current_width > 0 && (current_width > hanging_indent || result.is_empty()) {
                let mut l = Line::from(std::mem::take(&mut current_spans));
                l.style = line_style;
                result.push((l, std::mem::take(&mut current_links)));
                current_width = 0;
            }

            if current_width == 0
                && hanging_indent > 0
                && !result.is_empty()
                && let Some(ref ind) = indent_span
            {
                current_spans.push(ind.clone());
                current_width = hanging_indent;
            }

            if current_width + token.width <= max_width {
                if !indexed_urls.is_empty() {
                    let b_end = token.byte_start + token.text.len();
                    let col_start = ratatui_spans_width(&current_spans);
                    record_links_for_slice(
                        &mut current_links,
                        &plain,
                        &indexed_urls,
                        token.byte_start,
                        b_end,
                        col_start,
                    );
                }
                current_spans.push(Span::styled(token.text, token.style));
                current_width += token.width;
            } else {
                // Token itself exceeds max_width (e.g. 100-char continuous string)
                // Coalesce: split an over-wide token into chunks of available width,
                // one span per wrapped line.
                let mut chars = token.text.chars().peekable();
                let mut chunk_byte_start = token.byte_start;
                while chars.peek().is_some() {
                    let avail = max_width.saturating_sub(current_width);
                    if avail == 0 {
                        let mut l = Line::from(std::mem::take(&mut current_spans));
                        l.style = line_style;
                        result.push((l, std::mem::take(&mut current_links)));
                        if let Some(ref ind) = indent_span {
                            current_spans.push(ind.clone());
                            current_width = hanging_indent;
                        } else {
                            current_width = 0;
                        }
                        continue;
                    }
                    let mut chunk = String::new();
                    let mut chunk_w = 0;
                    while let Some(&c) = chars.peek() {
                        let cw = unicode_width::UnicodeWidthChar::width(c).unwrap_or(1);
                        if chunk_w + cw <= avail {
                            chunk.push(c);
                            chunk_w += cw;
                            chars.next();
                        } else {
                            if chunk_w == 0 && current_width == 0 {
                                chunk.push(c);
                                chunk_w += cw;
                                chars.next();
                            }
                            break;
                        }
                    }
                    if !chunk.is_empty() {
                        if !indexed_urls.is_empty() {
                            let chunk_byte_end = chunk_byte_start + chunk.len();
                            let col_start = ratatui_spans_width(&current_spans);
                            record_links_for_slice(
                                &mut current_links,
                                &plain,
                                &indexed_urls,
                                chunk_byte_start,
                                chunk_byte_end,
                                col_start,
                            );
                            chunk_byte_start = chunk_byte_end;
                        } else {
                            chunk_byte_start += chunk.len();
                        }
                        current_spans.push(Span::styled(chunk, token.style));
                        current_width += chunk_w;
                    }
                    if current_width >= max_width && chars.peek().is_some() {
                        let mut l = Line::from(std::mem::take(&mut current_spans));
                        l.style = line_style;
                        result.push((l, std::mem::take(&mut current_links)));
                        if let Some(ref ind) = indent_span {
                            current_spans.push(ind.clone());
                            current_width = hanging_indent;
                        } else {
                            current_width = 0;
                        }
                    }
                }
            }
        }
    }

    if !current_spans.is_empty() {
        let is_only_hanging_indent =
            hanging_indent > 0 && current_width == hanging_indent && current_spans.len() == 1;
        if !is_only_hanging_indent || result.is_empty() {
            let mut l = Line::from(current_spans);
            l.style = line_style;
            result.push((l, current_links));
        }
    }

    result
}

fn merge_older_tool_metadata(existing: &mut Block, older: Block) -> bool {
    let mut changed = false;
    if existing.title.is_empty() && !older.title.is_empty() {
        existing.title = older.title;
        changed = true;
    }
    if existing.input_text.is_empty() && !older.input_text.is_empty() {
        existing.input_text = older.input_text;
        changed = true;
    }
    if existing.tool_kind.is_none() && older.tool_kind.is_some() {
        existing.tool_kind = older.tool_kind;
        changed = true;
    }
    if existing.created.is_none() && older.created.is_some() {
        existing.created = older.created;
        changed = true;
    }
    if changed {
        existing.revision += 1;
    }
    changed
}

fn render_blocks_markdown(blocks: &[Block]) -> String {
    let mut out = String::new();
    for (i, b) in blocks.iter().enumerate() {
        match b.kind {
            BlockKind::User => {
                let is_dup =
                    i > 0 && blocks[i - 1].kind == BlockKind::User && blocks[i - 1].text == b.text;
                if is_dup {
                    continue;
                }
                let mut count = 1;
                while i + count < blocks.len()
                    && blocks[i + count].kind == BlockKind::User
                    && blocks[i + count].text == b.text
                {
                    count += 1;
                }
                if count > 1 {
                    out.push_str(&format!("## User (×{count})\n\n"));
                } else {
                    out.push_str("## User\n\n");
                }
                out.push_str(&b.text);
                if !b.text.ends_with('\n') {
                    out.push('\n');
                }
                out.push('\n');
            }
            BlockKind::Assistant => {
                out.push_str("## Assistant\n\n");
                out.push_str(&b.text);
                if !b.text.ends_with('\n') {
                    out.push('\n');
                }
                out.push('\n');
            }
            BlockKind::Thought => {
                out.push_str("> Thought:\n");
                for l in b.text.lines() {
                    out.push_str(&format!("> {}\n", l));
                }
                out.push('\n');
            }
            BlockKind::Tool => {
                out.push_str(&format!("### Tool: {} ({})\n\n", b.title, b.status));
                if !b.input_text.is_empty() {
                    out.push_str("**Input:**\n```\n");
                    out.push_str(&b.input_text);
                    out.push_str("\n```\n\n");
                }
                if !b.output_text.is_empty() {
                    out.push_str("**Output:**\n```\n");
                    out.push_str(&b.output_text);
                    out.push_str("\n```\n\n");
                }
            }
            BlockKind::Notice => {
                out.push_str(&format!("> [honk] {}\n\n", b.text));
            }
        }
    }
    out
}

fn needs_separator(prev_kind: BlockKind, curr_kind: BlockKind) -> bool {
    if prev_kind == curr_kind {
        // Distinct consecutive user blocks get a blank separator so their tinted
        // cards do not merge visually; collapsed duplicates render 0 lines and
        // never reach the separator insert.
        return prev_kind == BlockKind::User;
    }
    // Consecutive tools form a group: no separator between tools. A thought gets
    // a blank line before the reply too: expanded, it can run to many lines.
    true
}

#[derive(Clone, Debug, PartialEq)]
pub enum OrderedValue {
    Null,
    Bool(bool),
    Number(serde_json::Number),
    String(String),
    Array(Vec<OrderedValue>),
    Object(indexmap::IndexMap<String, OrderedValue>),
}

impl OrderedValue {
    pub fn is_object(&self) -> bool {
        matches!(self, OrderedValue::Object(_))
    }
    pub fn is_array(&self) -> bool {
        matches!(self, OrderedValue::Array(_))
    }
    pub fn as_object(&self) -> Option<&indexmap::IndexMap<String, OrderedValue>> {
        match self {
            OrderedValue::Object(o) => Some(o),
            _ => None,
        }
    }
    pub fn as_array(&self) -> Option<&[OrderedValue]> {
        match self {
            OrderedValue::Array(a) => Some(a),
            _ => None,
        }
    }
    pub fn as_str(&self) -> Option<&str> {
        match self {
            OrderedValue::String(s) => Some(s),
            _ => None,
        }
    }
}

impl std::fmt::Display for OrderedValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OrderedValue::Null => write!(f, "null"),
            OrderedValue::Bool(b) => write!(f, "{b}"),
            OrderedValue::Number(n) => write!(f, "{n}"),
            OrderedValue::String(s) => write!(f, "{s}"),
            OrderedValue::Array(a) => {
                if a.is_empty() {
                    write!(f, "[]")
                } else {
                    write!(f, "[...]")
                }
            }
            OrderedValue::Object(o) => {
                if o.is_empty() {
                    write!(f, "{{}}")
                } else {
                    write!(f, "{{...}}")
                }
            }
        }
    }
}

impl<'de> serde::Deserialize<'de> for OrderedValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct OrderedVisitor;

        impl<'de> serde::de::Visitor<'de> for OrderedVisitor {
            type Value = OrderedValue;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("any valid JSON value")
            }

            fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
                Ok(OrderedValue::Bool(v))
            }

            fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
                Ok(OrderedValue::Number(v.into()))
            }

            fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
                Ok(OrderedValue::Number(v.into()))
            }

            fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E> {
                Ok(OrderedValue::Number(
                    serde_json::Number::from_f64(v).unwrap_or_else(|| 0.into()),
                ))
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(OrderedValue::String(v.to_string()))
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
                Ok(OrderedValue::String(v))
            }

            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(OrderedValue::Null)
            }

            fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                serde::Deserialize::deserialize(deserializer)
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(OrderedValue::Null)
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                let mut vec = Vec::new();
                while let Some(elem) = seq.next_element()? {
                    vec.push(elem);
                }
                Ok(OrderedValue::Array(vec))
            }

            fn visit_map<M>(self, mut access: M) -> Result<Self::Value, M::Error>
            where
                M: serde::de::MapAccess<'de>,
            {
                let mut map = indexmap::IndexMap::new();
                while let Some((key, val)) = access.next_entry()? {
                    map.insert(key, val);
                }
                Ok(OrderedValue::Object(map))
            }
        }

        deserializer.deserialize_any(OrderedVisitor)
    }
}

fn is_empty_value(v: &OrderedValue) -> bool {
    match v {
        OrderedValue::String(s) => s.trim().is_empty(),
        OrderedValue::Array(a) => a.is_empty(),
        OrderedValue::Object(o) => o.is_empty(),
        _ => false,
    }
}

fn to_owned_spans(spans: Vec<Span<'_>>) -> Vec<Span<'static>> {
    spans
        .into_iter()
        .map(|s| Span::styled(s.content.into_owned(), s.style))
        .collect()
}

fn extract_wake_summary(val: &OrderedValue, max_len: usize) -> String {
    let mut fields = Vec::new();
    let mut current_len = 0;

    let Some(map) = val.as_object() else {
        return String::new();
    };

    let preferred_keys = [
        "program",
        "wake_reason",
        "session",
        "action",
        "task",
        "status",
        "source",
        "type",
    ];

    let mut candidate_keys: Vec<&str> = Vec::new();
    for &pk in &preferred_keys {
        if map.contains_key(pk) {
            candidate_keys.push(pk);
        }
    }
    for k in map.keys() {
        if !candidate_keys.contains(&k.as_str()) {
            candidate_keys.push(k.as_str());
        }
    }

    for k in candidate_keys {
        if let Some(v) = map.get(k)
            && let Some(s) = v.as_str()
        {
            let s_trim = s.trim();
            if !s_trim.is_empty() && s_trim.len() <= 40 && !s_trim.contains('\n') && k.len() <= 20 {
                let field = format!("{k}={s_trim}");
                let added_len = field.len() + 3; // " · "
                if current_len + added_len <= max_len {
                    current_len += added_len;
                    fields.push(field);
                    if fields.len() == 3 {
                        break;
                    }
                }
            }
        }
    }

    if fields.is_empty() {
        String::new()
    } else {
        format!(" · {}", fields.join(" · "))
    }
}

fn render_structured_json(
    val: &OrderedValue,
    width: u16,
    count: usize,
    link_ctx: &mut LinkCtx,
) -> Vec<WrappedRow> {
    let mut raw_lines: Vec<(Line<'static>, usize)> = Vec::new();

    if let Some(map) = val.as_object() {
        if map.is_empty() {
            // Empty {} reply: render raw text rather than zero lines
            let mut l = Line::from(val.to_string());
            if count > 1 {
                l.spans.push(Span::styled(
                    format!(" ×{count}"),
                    Style::default().add_modifier(Modifier::DIM),
                ));
            }
            return wrap_line_with_links(l, width as usize, link_ctx);
        }
        for (key, v) in map {
            if is_empty_value(v) {
                continue;
            }
            render_value_lines(&mut raw_lines, Some(key), v, 0, 0, width);
        }
    } else if let Some(arr) = val.as_array() {
        if arr.is_empty() {
            // Empty [] reply: render raw text rather than zero lines
            let mut l = Line::from(val.to_string());
            if count > 1 {
                l.spans.push(Span::styled(
                    format!(" ×{count}"),
                    Style::default().add_modifier(Modifier::DIM),
                ));
            }
            return wrap_line_with_links(l, width as usize, link_ctx);
        }
        for item in arr {
            if is_empty_value(item) {
                continue;
            }
            render_array_item(&mut raw_lines, item, 0, 0, width);
        }
    }

    let mut out = Vec::new();
    for (i, (mut line, hanging_indent)) in raw_lines.into_iter().enumerate() {
        if i == 0 && count > 1 {
            line.spans.push(Span::styled(
                format!(" ×{count}"),
                Style::default().add_modifier(Modifier::DIM),
            ));
        }
        out.extend(wrap_line_with_indent_and_links(
            line,
            width as usize,
            hanging_indent,
            link_ctx,
        ));
    }
    out
}

fn render_value_lines(
    raw_lines: &mut Vec<(Line<'static>, usize)>,
    key: Option<&str>,
    v: &OrderedValue,
    depth: usize,
    indent: usize,
    width: u16,
) {
    let label_style = if depth == 0 {
        Style::default()
            .add_modifier(Modifier::BOLD)
            .add_modifier(Modifier::DIM)
    } else {
        Style::default().add_modifier(Modifier::BOLD)
    };

    if depth >= 6 {
        let s = v.to_string();
        let truncated = if s.chars().count() > 200 {
            let t: String = s.chars().take(200).collect();
            format!("{t}…")
        } else {
            s
        };
        let prefix = " ".repeat(indent);
        let line = if let Some(k) = key {
            let h_indent = indent + k.len() + 2;
            (
                Line::from(vec![
                    Span::raw(prefix),
                    Span::styled(format!("{k}: "), label_style),
                    Span::raw(truncated),
                ]),
                h_indent,
            )
        } else {
            (Line::from(format!("{prefix}{truncated}")), indent)
        };
        raw_lines.push(line);
        return;
    }

    match v {
        OrderedValue::Null | OrderedValue::Bool(_) | OrderedValue::Number(_) => {
            let prefix = " ".repeat(indent);
            if let Some(k) = key {
                let h_indent = indent + k.len() + 2;
                raw_lines.push((
                    Line::from(vec![
                        Span::raw(prefix),
                        Span::styled(format!("{k}: "), label_style),
                        Span::raw(v.to_string()),
                    ]),
                    h_indent,
                ));
            } else {
                raw_lines.push((
                    Line::from(vec![Span::raw(prefix), Span::raw(v.to_string())]),
                    indent,
                ));
            }
        }
        OrderedValue::String(s) => {
            let prefix = " ".repeat(indent);
            let s_str = s.as_str();
            if !s_str.contains('\n') {
                let md = tui_markdown::from_str(s_str);
                if let Some(k) = key {
                    let h_indent = indent + k.len() + 2;
                    let mut spans = vec![
                        Span::raw(prefix),
                        Span::styled(format!("{k}: "), label_style),
                    ];
                    if let Some(first) = md.lines.into_iter().next() {
                        spans.extend(to_owned_spans(first.spans));
                    }
                    raw_lines.push((Line::from(spans), h_indent));
                } else {
                    let mut spans = vec![Span::raw(prefix)];
                    if let Some(first) = md.lines.into_iter().next() {
                        spans.extend(to_owned_spans(first.spans));
                    }
                    raw_lines.push((Line::from(spans), indent));
                }
            } else {
                if let Some(k) = key {
                    raw_lines.push((
                        Line::from(vec![
                            Span::raw(prefix),
                            Span::styled(format!("{k}:"), label_style),
                        ]),
                        indent,
                    ));
                }
                let sub_indent = indent + 2;
                let md_lines = super::markdown::render_markdown(
                    s_str,
                    width.saturating_sub(sub_indent as u16),
                );
                let sub_prefix = " ".repeat(sub_indent);
                for line in md_lines {
                    let mut spans = vec![Span::raw(sub_prefix.clone())];
                    spans.extend(line.spans);
                    raw_lines.push((Line::from(spans), sub_indent));
                }
            }
        }
        OrderedValue::Array(arr) => {
            let prefix = " ".repeat(indent);
            if let Some(k) = key {
                raw_lines.push((
                    Line::from(vec![
                        Span::raw(prefix),
                        Span::styled(format!("{k}:"), label_style),
                    ]),
                    indent,
                ));
            }
            for item in arr {
                if is_empty_value(item) {
                    continue;
                }
                render_array_item(raw_lines, item, depth + 1, indent + 2, width);
            }
        }
        OrderedValue::Object(sub_map) => {
            let prefix = " ".repeat(indent);
            if let Some(k) = key {
                raw_lines.push((
                    Line::from(vec![
                        Span::raw(prefix),
                        Span::styled(format!("{k}:"), label_style),
                    ]),
                    indent,
                ));
            }
            let sub_indent = if key.is_some() { indent + 2 } else { indent };
            for (sub_k, sub_v) in sub_map {
                if is_empty_value(sub_v) {
                    continue;
                }
                render_value_lines(raw_lines, Some(sub_k), sub_v, depth + 1, sub_indent, width);
            }
        }
    }
}

fn render_array_item(
    raw_lines: &mut Vec<(Line<'static>, usize)>,
    item: &OrderedValue,
    depth: usize,
    indent: usize,
    width: u16,
) {
    let sub_label_style = Style::default().add_modifier(Modifier::BOLD);
    let prefix = " ".repeat(indent);

    if let Some(s) = item.as_str() {
        let h_indent = indent + 2;
        let md_lines = super::markdown::render_markdown(s, width.saturating_sub(h_indent as u16));
        for (idx, line) in md_lines.into_iter().enumerate() {
            let (bullet_prefix, cur_h_indent) = if idx == 0 {
                (format!("{prefix}• "), h_indent)
            } else {
                (format!("{prefix}  "), h_indent)
            };
            let mut spans = vec![Span::raw(bullet_prefix)];
            spans.extend(line.spans);
            raw_lines.push((Line::from(spans), cur_h_indent));
        }
    } else if let Some(obj) = item.as_object() {
        let mut is_first = true;
        for (sub_k, sub_v) in obj {
            if is_empty_value(sub_v) {
                continue;
            }
            let item_prefix = if is_first {
                format!("{prefix}- ")
            } else {
                format!("{prefix}  ")
            };
            is_first = false;
            let h_indent = indent + 2 + sub_k.len() + 2;

            match sub_v {
                OrderedValue::Null | OrderedValue::Bool(_) | OrderedValue::Number(_) => {
                    raw_lines.push((
                        Line::from(vec![
                            Span::raw(item_prefix),
                            Span::styled(format!("{sub_k}: "), sub_label_style),
                            Span::raw(sub_v.to_string()),
                        ]),
                        h_indent,
                    ));
                }
                OrderedValue::String(s_sub) => {
                    if !s_sub.contains('\n') {
                        let md = tui_markdown::from_str(s_sub);
                        let mut spans = vec![
                            Span::raw(item_prefix),
                            Span::styled(format!("{sub_k}: "), sub_label_style),
                        ];
                        if let Some(first) = md.lines.into_iter().next() {
                            spans.extend(to_owned_spans(first.spans));
                        }
                        raw_lines.push((Line::from(spans), h_indent));
                    } else {
                        raw_lines.push((
                            Line::from(vec![
                                Span::raw(item_prefix),
                                Span::styled(format!("{sub_k}:"), sub_label_style),
                            ]),
                            indent + 2,
                        ));
                        let deep_indent = indent + 4;
                        let md_lines = super::markdown::render_markdown(
                            s_sub,
                            width.saturating_sub(deep_indent as u16),
                        );
                        let deep_prefix = format!("{prefix}    ");
                        for line in md_lines {
                            let mut spans = vec![Span::raw(deep_prefix.clone())];
                            spans.extend(line.spans);
                            raw_lines.push((Line::from(spans), deep_indent));
                        }
                    }
                }
                OrderedValue::Array(sub_arr) => {
                    raw_lines.push((
                        Line::from(vec![
                            Span::raw(item_prefix),
                            Span::styled(format!("{sub_k}:"), sub_label_style),
                        ]),
                        indent + 2,
                    ));
                    for el in sub_arr {
                        if is_empty_value(el) {
                            continue;
                        }
                        render_array_item(raw_lines, el, depth + 1, indent + 4, width);
                    }
                }
                OrderedValue::Object(deep_obj) => {
                    raw_lines.push((
                        Line::from(vec![
                            Span::raw(item_prefix),
                            Span::styled(format!("{sub_k}:"), sub_label_style),
                        ]),
                        indent + 2,
                    ));
                    for (dk, dv) in deep_obj {
                        if is_empty_value(dv) {
                            continue;
                        }
                        render_value_lines(raw_lines, Some(dk), dv, depth + 1, indent + 4, width);
                    }
                }
            }
        }
    } else {
        let h_indent = indent + 2;
        raw_lines.push((
            Line::from(vec![
                Span::raw(format!("{prefix}• ")),
                Span::raw(item.to_string()),
            ]),
            h_indent,
        ));
    }
}

/// Left accent bar glyph for user-role message blocks (matches opencode's `BorderStyle::Heavy` left border).
pub(crate) const USER_BAR: &str = "┃";
/// Subtle raised background tint (xterm-256 #303030) that works in 256-color and truecolor terminals.
pub(crate) const USER_BG: Color = Color::Indexed(236);
/// Explicit light text foreground (xterm-256 #d0d0d0) paired with `USER_BG` so prompts stay readable
/// even on light-background terminals.
pub(crate) const USER_FG: Color = Color::Indexed(252);
/// Accent bar color for human-typed prompts (`Trigger::You`), matching opencode's blue accent.
pub(crate) const USER_BAR_HUMAN: Color = Color::Indexed(75);
/// Accent bar color for injected/automated user-role prompts (swarm, stall-watch wake, scheduled, goose).
pub(crate) const USER_BAR_INJECTED: Color = Color::Indexed(214);

/// Color is enabled unless `NO_COLOR` is set to a non-empty value (no-color.org) or `TERM=dumb`.
pub(crate) fn color_enabled_from_env() -> bool {
    if std::env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty()) {
        return false;
    }
    if std::env::var("TERM").is_ok_and(|t| t == "dumb") {
        return false;
    }
    true
}

fn user_block_styles(raw: &str, color: bool) -> (Style, Style) {
    if !color {
        return (Style::default(), Style::default());
    }
    let bar_fg = if honk_wire::is_human_prompt(raw) {
        USER_BAR_HUMAN
    } else {
        USER_BAR_INJECTED
    };
    let row_style = Style::default().fg(USER_FG).bg(USER_BG);
    let bar_style = Style::default().fg(bar_fg).bg(USER_BG);
    (bar_style, row_style)
}

fn user_chrome_widths(width: u16) -> (usize, &'static str) {
    // Normal: "┃" (1) + "  " (2) + content + right margin (2) = 5 cols chrome
    // Narrow (width <= 6): "┃" (1) + " " (1) + content
    if width > 6 {
        ((width as usize).saturating_sub(5).max(1), "  ")
    } else if width > 2 {
        ((width as usize).saturating_sub(2).max(1), " ")
    } else {
        (1, "")
    }
}

fn frame_user_lines(
    inner_lines: Vec<WrappedRow>,
    bar_style: Style,
    row_style: Style,
    left_pad: &'static str,
    vertical_pad: bool,
) -> Vec<WrappedRow> {
    let prefix_w = (unicode_width::UnicodeWidthStr::width(USER_BAR) + left_pad.len()) as u16;
    let mut out = Vec::with_capacity(inner_lines.len() + if vertical_pad { 2 } else { 0 });
    let pad_row = || {
        (
            Line::from(Span::styled(USER_BAR, bar_style)).style(row_style),
            Vec::new(),
        )
    };
    if vertical_pad {
        out.push(pad_row());
    }
    for (mut line, mut links) in inner_lines {
        if !left_pad.is_empty() {
            line.spans.insert(0, Span::raw(left_pad));
        }
        line.spans.insert(0, Span::styled(USER_BAR, bar_style));
        line.style = line.style.patch(row_style);
        for span in &mut links {
            span.col_start = span.col_start.saturating_add(prefix_w);
            span.col_end = span.col_end.saturating_add(prefix_w);
        }
        out.push((line, links));
    }
    if vertical_pad {
        out.push(pad_row());
    }
    out
}

fn render_user(
    raw: &str,
    count: usize,
    json_expanded: bool,
    color: bool,
    width: u16,
    link_ctx: &mut LinkCtx,
) -> Vec<WrappedRow> {
    let (bar_style, row_style) = user_block_styles(raw, color);
    let (inner_width, left_pad) = user_chrome_widths(width);

    let trimmed = raw.trim();
    if ((trimmed.starts_with('{') && trimmed.ends_with('}'))
        || (trimmed.starts_with('[') && trimmed.ends_with(']')))
        && let Ok(val) = serde_json::from_str::<OrderedValue>(trimmed)
        && (val.is_object() || val.is_array())
    {
        if json_expanded {
            let inner = render_structured_json(&val, inner_width as u16, count, link_ctx);
            return frame_user_lines(inner, bar_style, row_style, left_pad, true);
        } else {
            let kb = raw.len().div_ceil(1024);
            let suffix = if count > 1 {
                format!(" ×{count}")
            } else {
                String::new()
            };
            let base_str = format!("▸ structured input · {kb} KB{suffix}");
            let base_w = unicode_width::UnicodeWidthStr::width(base_str.as_str());
            let avail = inner_width.saturating_sub(base_w);
            let summary = extract_wake_summary(&val, avail);
            let mut text = format!("▸ structured input{summary} · {kb} KB{suffix}");
            if inner_width > 4 && text.chars().count() > inner_width {
                let take_c = inner_width.saturating_sub(1);
                let s: String = text.chars().take(take_c).collect();
                text = format!("{s}…");
            }
            let line = Line::from(Span::styled(
                text,
                Style::default().add_modifier(Modifier::DIM),
            ));
            let inner = wrap_line_with_links(line, inner_width, link_ctx);
            return frame_user_lines(inner, bar_style, row_style, left_pad, false);
        }
    }

    let mut inner: Vec<WrappedRow> = Vec::new();
    let lines: Vec<&str> = raw.lines().collect();
    if lines.is_empty() {
        let mut spans = Vec::new();
        if count > 1 {
            spans.push(Span::styled(
                format!("×{count}"),
                Style::default().add_modifier(Modifier::DIM),
            ));
        }
        inner.push((Line::from(spans), Vec::new()));
        return frame_user_lines(inner, bar_style, row_style, left_pad, true);
    }

    if count > 1 {
        let first_line = lines[0];
        let spans = vec![
            Span::raw(first_line.to_string()),
            Span::styled(
                format!(" ×{count}"),
                Style::default().add_modifier(Modifier::DIM),
            ),
        ];
        inner.extend(wrap_line_with_indent_and_links(
            Line::from(spans),
            inner_width,
            0,
            link_ctx,
        ));
        return frame_user_lines(inner, bar_style, row_style, left_pad, true);
    }

    for l in lines {
        if l.is_empty() {
            inner.push((Line::raw(""), Vec::new()));
        } else {
            inner.extend(wrap_line_with_indent_and_links(
                Line::from(Span::raw(l.to_string())),
                inner_width,
                0,
                link_ctx,
            ));
        }
    }
    frame_user_lines(inner, bar_style, row_style, left_pad, true)
}

fn ends_with_unclosed_code_block(s: &str) -> bool {
    let mut open_fence: Option<(char, usize)> = None;
    for line in s.lines() {
        let trimmed = line.trim_start();
        let indent = line.len() - trimmed.len();
        if indent > 3 {
            continue;
        }
        if let Some((fence_char, fence_len)) = open_fence {
            let fence_run = trimmed.chars().take_while(|&c| c == fence_char).count();
            if fence_run >= fence_len && trimmed[fence_run..].trim().is_empty() {
                open_fence = None;
            }
        } else {
            let (ch, run) = if trimmed.starts_with("```") {
                ('`', trimmed.chars().take_while(|&c| c == '`').count())
            } else if trimmed.starts_with("~~~") {
                ('~', trimmed.chars().take_while(|&c| c == '~').count())
            } else {
                (' ', 0)
            };
            if run >= 3 {
                let info = &trimmed[run..];
                if ch != '`' || !info.contains('`') {
                    open_fence = Some((ch, run));
                }
            }
        }
    }
    open_fence.is_some()
}

fn looks_like_json_opening(text: &str) -> bool {
    let trimmed = text.trim_start();
    if trimmed.starts_with("{\"") || trimmed.starts_with("[{") || trimmed.starts_with("[\"") {
        return true;
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        let r = rest.trim_start();
        if r.starts_with('{') || r.starts_with('"') {
            return true;
        }
    }
    if let Some(rest) = trimmed.strip_prefix('{') {
        let r = rest.trim_start();
        if r.starts_with('"') {
            return true;
        }
    }
    false
}

fn render_assistant(
    raw: &str,
    is_streaming: bool,
    width: u16,
    link_ctx: &mut LinkCtx,
) -> Vec<WrappedRow> {
    let trimmed = raw.trim();
    if ((trimmed.starts_with('{') && trimmed.ends_with('}'))
        || (trimmed.starts_with('[') && trimmed.ends_with(']')))
        && let Ok(val) = serde_json::from_str::<OrderedValue>(trimmed)
        && (val.is_object() || val.is_array())
    {
        return render_structured_json(&val, width, 1, link_ctx);
    }

    if is_streaming && looks_like_json_opening(raw) {
        let kb = raw.len().div_ceil(1024);
        let line = Line::from(vec![
            Span::styled("◌ ", Style::default().fg(Color::Yellow)),
            Span::styled(
                format!("receiving structured reply ({kb} KB)…"),
                Style::default().add_modifier(Modifier::DIM),
            ),
        ]);
        return wrap_line_with_links(line, width as usize, link_ctx);
    }

    let last_nl = raw.rfind('\n');
    let mut out_lines = Vec::new();
    let (committed, tail) = match last_nl {
        Some(idx) => (&raw[..=idx], &raw[idx + 1..]),
        None => ("", raw),
    };

    if !committed.is_empty() {
        if raw.len() > 200 * 1024 {
            for line in committed.lines() {
                out_lines.extend(wrap_line_with_links(
                    Line::from(line.to_string()),
                    width as usize,
                    link_ctx,
                ));
            }
        } else {
            let mut lines = super::markdown::render_markdown(committed, width);
            let unclosed = ends_with_unclosed_code_block(committed);
            if unclosed
                && !lines.is_empty()
                && let Some(last) = lines.last()
            {
                let text: String = last.spans.iter().map(|s| s.content.as_ref()).collect();
                if text.trim() == "```" || text.trim() == "~~~" {
                    lines.pop();
                }
            }
            for line in lines {
                out_lines.extend(wrap_line_with_links(line, width as usize, link_ctx));
            }
        }
    }

    if !tail.is_empty() {
        let tail_line = Line::from(tail.to_string());
        out_lines.extend(wrap_line_with_links(tail_line, width as usize, link_ctx));
    }

    out_lines
}

/// Split a leading `**Title**` paragraph off reasoning text, the way opencode's
/// `reasoningSummary` does: summarized thinking often opens with one.
fn thought_title(raw: &str) -> (Option<&str>, &str) {
    let content = raw.trim();
    if let Some(rest) = content.strip_prefix("**")
        && let Some(end) = rest.find("**")
    {
        let title = &rest[..end];
        let after = &rest[end + 2..];
        // As opencode's /^\*\*([^*\n]+)\*\*(?:\r?\n\r?\n|$)/
        if title.trim().is_empty() || title.contains(['*', '\n']) {
            return (None, content);
        }
        let body = if after.is_empty() {
            Some("")
        } else {
            after
                .strip_prefix("\r\n\r\n")
                .or_else(|| after.strip_prefix("\n\n"))
        };
        if let Some(body) = body {
            return (
                Some(title.trim()),
                body.trim_matches(['\r', '\n']).trim_end(),
            );
        }
    }
    (None, content)
}

/// A thinking block: a header (`- Thought: <title>` expanded, `+ Thought: <title> · N
/// lines` collapsed, after opencode's reasoning header) and, when expanded, the
/// reasoning text. A block with no text says so instead of looking like one blank line.
fn render_thought(
    raw: &str,
    expanded: bool,
    width: u16,
    link_ctx: &mut LinkCtx,
) -> Vec<WrappedRow> {
    let header_style = Style::default()
        .fg(Color::Yellow)
        .add_modifier(Modifier::DIM);
    let body_style = Style::default()
        .add_modifier(Modifier::DIM)
        .add_modifier(Modifier::ITALIC);
    let (title, body) = thought_title(raw);
    let n = body.lines().count();

    let mut header = format!("{} Thought", if expanded { "-" } else { "+" });
    if let Some(title) = title {
        header.push_str(": ");
        header.push_str(title);
    }
    if title.is_none() && n == 0 {
        header.push_str(" (no text)");
    } else if !expanded && n > 0 {
        header.push_str(&format!(" · {n} line{}", if n == 1 { "" } else { "s" }));
    }

    let mut out = wrap_line_with_links(
        Line::from(Span::styled(header, header_style)),
        width as usize,
        link_ctx,
    );
    if expanded {
        for l in body.lines() {
            let line = Line::from(Span::styled(l.to_string(), body_style));
            out.extend(wrap_line_with_links(line, width as usize, link_ctx));
        }
    }
    out
}

fn truncate_tool_text(text: &str) -> (Vec<String>, usize) {
    let mut lines = Vec::new();
    let mut total_lines: usize = 0;
    for (i, raw_line) in text.lines().enumerate() {
        total_lines += 1;
        if i < 40 {
            let mut char_iter = raw_line.chars();
            let mut prefix: String = char_iter.by_ref().take(200).collect();
            if char_iter.next().is_some() {
                prefix.push('…');
            }
            lines.push(prefix);
        }
    }
    let more_count = total_lines.saturating_sub(40);
    (lines, more_count)
}

fn render_tool(
    block: &Block,
    expanded: bool,
    width: u16,
    link_ctx: &mut LinkCtx,
) -> Vec<WrappedRow> {
    let is_final_output = block.title.ends_with("final_output");

    let (glyph, glyph_style) = match block.status.as_str() {
        "completed" | "success" => ("✓ ", Style::default().fg(Color::Green)),
        "failed" | "error" => ("✗ ", Style::default().fg(Color::Red)),
        "interrupted" | "cancelled" => ("⊘ ", Style::default().add_modifier(Modifier::DIM)),
        _ => ("◌ ", Style::default().fg(Color::Yellow)),
    };
    let title_style = if is_final_output {
        Style::default().add_modifier(Modifier::DIM)
    } else {
        Style::default().add_modifier(Modifier::BOLD)
    };
    let title_text = if is_final_output {
        "final output".to_string()
    } else {
        block.title.clone()
    };

    let mut header_spans = vec![
        Span::styled(glyph.to_string(), glyph_style),
        Span::styled(title_text, title_style),
    ];
    if let Some(notif) = &block.notification_line {
        header_spans.push(Span::styled(
            format!("  {}", notif),
            Style::default().add_modifier(Modifier::DIM),
        ));
    }
    let mut out = wrap_line_with_links(Line::from(header_spans), width as usize, link_ctx);

    if expanded {
        if !block.input_text.is_empty() {
            out.push((
                Line::from(Span::styled(
                    "  Input:",
                    Style::default().add_modifier(Modifier::DIM),
                )),
                Vec::new(),
            ));
            let (in_lines, more_count) = truncate_tool_text(&block.input_text);
            for l in in_lines {
                out.extend(wrap_line_with_links(
                    Line::from(format!("    {}", l)),
                    width as usize,
                    link_ctx,
                ));
            }
            if more_count > 0 {
                out.push((
                    Line::from(Span::styled(
                        format!("    … {} more lines", more_count),
                        Style::default().add_modifier(Modifier::DIM),
                    )),
                    Vec::new(),
                ));
            }
        }
        if !block.output_text.is_empty() {
            out.push((
                Line::from(Span::styled(
                    "  Output:",
                    Style::default().add_modifier(Modifier::DIM),
                )),
                Vec::new(),
            ));
            let (out_lines, more_count) = truncate_tool_text(&block.output_text);
            for l in out_lines {
                out.extend(wrap_line_with_links(
                    Line::from(format!("    {}", l)),
                    width as usize,
                    link_ctx,
                ));
            }
            if more_count > 0 {
                out.push((
                    Line::from(Span::styled(
                        format!("    … {} more lines", more_count),
                        Style::default().add_modifier(Modifier::DIM),
                    )),
                    Vec::new(),
                ));
            }
        }
    }

    out
}

fn format_extension_results(result: &Value) -> Option<(String, bool)> {
    let exts = result
        .pointer("/_meta/extensionResults")
        .or_else(|| result.get("extensionResults"))
        .and_then(Value::as_array)?;

    if exts.is_empty() {
        return None;
    }

    let mut successes = Vec::new();
    let mut failures = Vec::new();

    for ext in exts {
        let name = ext.get("name").and_then(Value::as_str).unwrap_or("unknown");
        let success = ext.get("success").and_then(Value::as_bool).unwrap_or(true);
        if success {
            successes.push(format!("{name} ✓"));
        } else {
            failures.push(format!("{name} ✗"));
        }
    }

    let has_failures = !failures.is_empty();
    let text = match (successes.is_empty(), failures.is_empty()) {
        (false, false) => format!(
            "extensions: {}; failed: {}",
            successes.join(", "),
            failures.join(", ")
        ),
        (false, true) => format!("extensions: {}", successes.join(", ")),
        (true, false) => format!("failed extensions: {}", failures.join(", ")),
        (true, true) => return None,
    };

    Some((text, has_failures))
}

fn format_failed_extensions(result: &Value) -> Option<String> {
    let exts = result
        .pointer("/_meta/extensionResults")
        .or_else(|| result.get("extensionResults"))
        .and_then(Value::as_array)?;

    let mut failures = Vec::new();
    for ext in exts {
        let name = ext.get("name").and_then(Value::as_str).unwrap_or("unknown");
        let success = ext.get("success").and_then(Value::as_bool).unwrap_or(true);
        if !success {
            failures.push(format!("{name} ✗"));
        }
    }

    if failures.is_empty() {
        None
    } else {
        Some(format!("failed extensions: {}", failures.join(", ")))
    }
}

fn format_mcp_launch_notices(result: &Value) -> Vec<Notice> {
    let mut notices = Vec::new();
    let Some(mcp) = result.pointer("/_meta/honk/mcp") else {
        return notices;
    };

    if let Some(err) = mcp.get("error") {
        let msg = err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("MCP error");
        notices.push(Notice::error(msg));
        return notices;
    }

    if let Some(results) = mcp.get("results").and_then(Value::as_array) {
        for r in results {
            let name = r.get("name").and_then(Value::as_str).unwrap_or("unknown");
            let ok = r.get("ok").and_then(Value::as_bool).unwrap_or(false);
            if ok {
                let line = if let Some(replaced) = r.get("replaced").and_then(Value::as_str) {
                    format!("mcp: {name} on (replaced {replaced})")
                } else if let Some(note) = r.get("note").and_then(Value::as_str) {
                    format!("mcp: {name} on ({note})")
                } else {
                    format!("mcp: {name} on")
                };
                notices.push(Notice::info(line));
            } else {
                let err = r.get("error").and_then(Value::as_str).unwrap_or("failed");
                notices.push(Notice::error(format!("mcp: {name} failed: {err}")));
            }
        }
    }

    notices
}

fn render_notice(block: &Block, width: u16, link_ctx: &mut LinkCtx) -> Vec<WrappedRow> {
    let (prefix_style, text_style) = match block.notice.as_ref().map(|n| n.kind) {
        Some(NoticeKind::Error) => (
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
            Style::default().fg(Color::Red),
        ),
        Some(NoticeKind::Warning) => (
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
            Style::default().fg(Color::Yellow),
        ),
        _ => (
            Style::default().add_modifier(Modifier::DIM),
            Style::default().add_modifier(Modifier::DIM),
        ),
    };
    let spans = vec![
        Span::styled("[honk] ".to_string(), prefix_style),
        Span::styled(block.text.clone(), text_style),
    ];
    wrap_line_with_links(Line::from(spans), width as usize, link_ctx)
}

#[derive(Clone, Debug, PartialEq)]
pub struct Viewport {
    pub follow: bool,
    pub anchor: (BlockKey, usize),
}

impl Default for Viewport {
    fn default() -> Self {
        Self::new()
    }
}

impl Viewport {
    pub fn new() -> Self {
        Self {
            follow: true,
            anchor: (BlockKey::User(String::new()), 0),
        }
    }

    pub fn visible_lines(
        &mut self,
        transcript: &mut Transcript,
        width: u16,
        height: usize,
    ) -> Vec<Line<'static>> {
        self.visible_lines_with_links(transcript, width, height)
            .into_iter()
            .map(|(l, _)| l)
            .collect()
    }

    pub fn visible_lines_with_links(
        &mut self,
        transcript: &mut Transcript,
        width: u16,
        height: usize,
    ) -> Vec<(Line<'static>, Vec<HyperlinkSpan>)> {
        if transcript.blocks.is_empty() || height == 0 {
            return Vec::new();
        }

        if self.follow {
            return self.tail_lines_with_links(transcript, width, height);
        }

        let n = transcript.blocks.len();
        let (start_idx, start_offset) =
            if let Some(&idx) = transcript.block_indices.get(&self.anchor.0) {
                (idx, self.anchor.1)
            } else {
                (0, 0)
            };

        let mut out = Vec::with_capacity(height);
        let mut last_idx = start_idx;
        let mut last_end_row = 0usize;
        let mut last_block_len = 0usize;

        for i in start_idx..n {
            let (lines, links) = transcript.render_block_with_links(i, width);
            let h = lines.len();
            let slice_start = if i == start_idx {
                start_offset.min(h.saturating_sub(1))
            } else {
                0
            };
            if slice_start < h {
                let need = height - out.len();
                let slice_end = (slice_start + need).min(h);
                for row_idx in slice_start..slice_end {
                    out.push((
                        lines[row_idx].clone(),
                        links.get(row_idx).cloned().unwrap_or_default(),
                    ));
                }
                last_idx = i;
                last_end_row = slice_end;
                last_block_len = h;
                if out.len() >= height {
                    break;
                }
            }
        }

        if out.len() < height {
            // Anchor was closer to the bottom than `height` (e.g. after resize or collapse),
            // or total_h <= height: clamp to tail and resume follow mode.
            self.follow = true;
            return self.tail_lines_with_links(transcript, width, height);
        }

        // Check whether at least one line exists below the viewport; if not, we reached bottom.
        let mut has_more = last_end_row < last_block_len;
        if !has_more {
            for j in (last_idx + 1)..n {
                if transcript.block_height(j, width) > 0 {
                    has_more = true;
                    break;
                }
            }
        }
        if !has_more {
            self.follow = true;
        }
        out
    }

    fn tail_lines_with_links(
        &mut self,
        transcript: &mut Transcript,
        width: u16,
        height: usize,
    ) -> Vec<(Line<'static>, Vec<HyperlinkSpan>)> {
        let n = transcript.blocks.len();
        type RenderedBlock = (Arc<[Line<'static>]>, Arc<[Vec<HyperlinkSpan>]>);
        let mut chunks: Vec<RenderedBlock> = Vec::new();
        let mut acc = 0usize;
        let mut reached_start = true;
        let mut anchor_idx = 0usize;
        let mut anchor_offset = 0usize;
        let mut last_nonempty_idx: Option<usize> = None;

        for i in (0..n).rev() {
            let (lines, links) = transcript.render_block_with_links(i, width);
            let h = lines.len();
            let prev_acc = acc;
            acc += h;
            if h > 0 {
                chunks.push((lines, links));
            }
            if acc > height {
                reached_start = false;
                if prev_acc == height {
                    // Viewport starts cleanly at offset 0 of the next non-empty block after `i`.
                    anchor_idx = last_nonempty_idx.unwrap_or(i);
                    anchor_offset = 0;
                    chunks.pop();
                } else {
                    anchor_idx = i;
                    anchor_offset = acc - height;
                }
                break;
            }
            if h > 0 {
                last_nonempty_idx = Some(i);
            }
        }

        if reached_start {
            self.follow = true;
            self.anchor = (transcript.blocks[0].key.clone(), 0);
            let mut out = Vec::with_capacity(acc);
            for (lines, links) in chunks.into_iter().rev() {
                for row_idx in 0..lines.len() {
                    out.push((
                        lines[row_idx].clone(),
                        links.get(row_idx).cloned().unwrap_or_default(),
                    ));
                }
            }
            return out;
        }

        self.anchor = (transcript.blocks[anchor_idx].key.clone(), anchor_offset);
        let mut out = Vec::with_capacity(height);
        for (chunk_pos, (lines, links)) in chunks.into_iter().rev().enumerate() {
            let start_row = if chunk_pos == 0 { anchor_offset } else { 0 };
            for row_idx in start_row..lines.len() {
                out.push((
                    lines[row_idx].clone(),
                    links.get(row_idx).cloned().unwrap_or_default(),
                ));
            }
        }
        out
    }

    /// Walk backwards from the end of `transcript` to locate the anchor that sits
    /// `height + extra_up` lines above the bottom.
    fn resolve_from_tail(
        &mut self,
        transcript: &mut Transcript,
        width: u16,
        height: usize,
        extra_up: usize,
    ) {
        let n = transcript.blocks.len();
        let target = height.saturating_add(extra_up);
        let mut acc = 0usize;
        let mut last_nonempty_idx: Option<usize> = None;

        for i in (0..n).rev() {
            let h = transcript.block_height(i, width);
            let prev_acc = acc;
            acc += h;
            if acc > target {
                let (anchor_idx, anchor_offset) = if prev_acc == target {
                    (last_nonempty_idx.unwrap_or(i), 0)
                } else {
                    (i, acc - target)
                };
                self.follow = extra_up == 0;
                self.anchor = (transcript.blocks[anchor_idx].key.clone(), anchor_offset);
                return;
            }
            if h > 0 {
                last_nonempty_idx = Some(i);
            }
        }

        // Reached block 0 with total_h == acc <= target.
        if acc <= height {
            self.follow = true;
            return;
        }
        // height < total_h <= height + extra_up: clamped to top (0, 0).
        self.follow = false;
        self.anchor = (transcript.blocks[0].key.clone(), 0);
    }

    /// Returns true if strictly more than `height` lines exist from `(start_idx, start_offset)`
    /// through the end of `transcript`.
    fn has_more_than_height_from(
        transcript: &mut Transcript,
        width: u16,
        height: usize,
        start_idx: usize,
        start_offset: usize,
    ) -> bool {
        let n = transcript.blocks.len();
        let mut rem = 0usize;
        for i in start_idx..n {
            let h = transcript.block_height(i, width);
            let avail = if i == start_idx {
                h.saturating_sub(start_offset.min(h.saturating_sub(1)))
            } else {
                h
            };
            rem += avail;
            if rem > height {
                return true;
            }
        }
        false
    }

    pub fn scroll_lines(
        &mut self,
        delta: i32,
        transcript: &mut Transcript,
        width: u16,
        height: usize,
    ) {
        if transcript.blocks.is_empty() || height == 0 {
            return;
        }

        let n = transcript.blocks.len();
        if self.follow {
            if delta >= 0 {
                return;
            }
            let up = delta.unsigned_abs() as usize;
            self.resolve_from_tail(transcript, width, height, up);
            return;
        }

        let (mut idx, mut offset) = if let Some(&i) = transcript.block_indices.get(&self.anchor.0) {
            let bh = transcript.block_height(i, width);
            (i, self.anchor.1.min(bh.saturating_sub(1)))
        } else {
            (0, 0)
        };

        if delta < 0 {
            let up = delta.unsigned_abs() as usize;
            if up <= offset {
                offset -= up;
            } else {
                let mut rem = up - offset;
                offset = 0;
                while idx > 0 && rem > 0 {
                    idx -= 1;
                    let h = transcript.block_height(idx, width);
                    if h >= rem {
                        offset = h - rem;
                        rem = 0;
                    } else {
                        rem -= h;
                    }
                }
                if rem > 0 {
                    idx = 0;
                    offset = 0;
                }
            }
            // If the anchor lands on a 0-height block (e.g. duplicate user) at offset 0,
            // advance to the next non-empty block if one exists so it matches partition_point.
            if offset == 0 && transcript.block_height(idx, width) == 0 {
                while idx + 1 < n && transcript.block_height(idx, width) == 0 {
                    idx += 1;
                }
            }
        } else if delta > 0 {
            let mut rem = delta as usize;
            while idx < n && rem > 0 {
                let h = transcript.block_height(idx, width);
                let avail = h.saturating_sub(offset);
                if rem < avail {
                    offset += rem;
                    rem = 0;
                } else {
                    rem -= avail;
                    idx += 1;
                    offset = 0;
                }
            }
            // Skip any trailing 0-height blocks when offset == 0.
            while idx < n && offset == 0 && transcript.block_height(idx, width) == 0 {
                idx += 1;
            }
        }

        if idx >= n || !Self::has_more_than_height_from(transcript, width, height, idx, offset) {
            self.resolve_from_tail(transcript, width, height, 0);
            return;
        }

        self.follow = false;
        self.anchor = (transcript.blocks[idx].key.clone(), offset);
    }

    pub fn half_page(&mut self, dir: i32, transcript: &mut Transcript, width: u16, height: usize) {
        let step = (height / 2).max(1) as i32 * dir.signum();
        self.scroll_lines(step, transcript, width, height);
    }

    pub fn page(&mut self, dir: i32, transcript: &mut Transcript, width: u16, height: usize) {
        let step = height.max(1) as i32 * dir.signum();
        self.scroll_lines(step, transcript, width, height);
    }

    pub fn top(&mut self, transcript: &mut Transcript, width: u16, height: usize) {
        if transcript.blocks.is_empty() {
            return;
        }
        self.follow = !Self::has_more_than_height_from(transcript, width, height, 0, 0);
        self.anchor = (transcript.blocks[0].key.clone(), 0);
    }

    pub fn bottom(&mut self, _transcript: &mut Transcript, _width: u16, _height: usize) {
        self.follow = true;
    }

    pub fn reconcile(&mut self, transcript: &Transcript) {
        if self.follow {
            return;
        }
        if !transcript.block_indices.contains_key(&self.anchor.0) && !transcript.blocks.is_empty() {
            self.anchor = (transcript.blocks[0].key.clone(), 0);
        }
    }

    /// Notify the viewport that `added_count` older blocks were prepended.
    /// Because `Viewport::anchor` is keyed by `BlockKey` (not numeric index), the
    /// visual scroll position is naturally preserved once `Transcript::block_indices`
    /// is rebuilt.
    pub fn on_blocks_prepended(&mut self, _added_count: usize) {}

    /// Returns true if the loaded transcript starts at the top row of the viewport:
    /// either `follow == false` anchored at the first non-empty block row 0, or
    /// `follow == true` with all loaded blocks fitting within `height` lines.
    pub fn is_at_top(&self, transcript: &mut Transcript, width: u16, height: usize) -> bool {
        if transcript.blocks.is_empty() {
            return true;
        }
        if self.follow {
            return !Self::has_more_than_height_from(transcript, width, height, 0, 0);
        }
        if self.anchor.1 != 0 {
            return false;
        }
        let Some(&idx) = transcript.block_indices.get(&self.anchor.0) else {
            return true;
        };
        for j in 0..idx {
            if transcript.block_height(j, width) > 0 {
                return false;
            }
        }
        true
    }

    /// Returns true if all loaded blocks in `transcript` fit within `height` lines.
    pub fn fits_in_viewport(&self, transcript: &mut Transcript, width: u16, height: usize) -> bool {
        transcript.blocks.is_empty()
            || !Self::has_more_than_height_from(transcript, width, height, 0, 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn make_chunk_frame(session_update: &str, msg_id: &str, text: &str) -> Value {
        json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": session_update,
                    "messageId": msg_id,
                    "content": {
                        "type": "text",
                        "text": text,
                    }
                }
            }
        })
    }

    #[test]
    fn test_streaming_chunks_across_fence_no_flicker() {
        let mut transcript = Transcript::new();
        let chunk1 = make_chunk_frame("agent_message_chunk", "msg_1", "```rust\nfn foo() {\n");
        transcript.apply_frame(&chunk1);
        let render1 = transcript.render_block(0, 80);
        assert!(!render1.is_empty());

        let chunk2 = make_chunk_frame("agent_message_chunk", "msg_1", "    let x = 1;\n");
        transcript.apply_frame(&chunk2);
        let render2 = transcript.render_block(0, 80);
        assert!(render2.len() >= render1.len());
        // Committed lines must match exactly
        for i in 0..render1.len() {
            assert_eq!(render1[i], render2[i], "line {i} flickered between renders");
        }

        let chunk3 = make_chunk_frame("agent_message_chunk", "msg_1", "}\n```\n");
        transcript.apply_frame(&chunk3);
        let render3 = transcript.render_block(0, 80);
        assert!(render3.len() >= render2.len());
        for i in 0..render2.len() {
            assert_eq!(
                render2[i], render3[i],
                "line {i} flickered after close fence"
            );
        }
    }

    #[test]
    fn test_inline_code_split_across_chunks() {
        let mut transcript = Transcript::new();
        let chunk1 = make_chunk_frame("agent_message_chunk", "msg_1", "Use `foo");
        transcript.apply_frame(&chunk1);
        let lines1 = transcript.render_block(0, 80);
        assert_eq!(lines1.len(), 1);

        let chunk2 = make_chunk_frame("agent_message_chunk", "msg_1", "bar` to test\n");
        transcript.apply_frame(&chunk2);
        let lines2 = transcript.render_block(0, 80);
        assert!(!lines2.is_empty());
        // Rendered line contains foobar
        let plain: String = lines2[0].spans.iter().map(|s| s.content.as_ref()).collect();
        assert!(plain.contains("foobar"), "rendered: {plain}");
    }

    #[test]
    fn test_long_line_no_newline_wraps() {
        let mut transcript = Transcript::new();
        // 100 characters with no newline
        let long_text = "a".repeat(100);
        let chunk = make_chunk_frame("agent_message_chunk", "msg_1", &long_text);
        transcript.apply_frame(&chunk);
        let lines = transcript.render_block(0, 40);
        // At width 40, 100 characters must wrap into 3 lines (40, 40, 20)
        assert_eq!(lines.len(), 3);
        for line in lines.iter() {
            let width: usize = line
                .spans
                .iter()
                .map(|s| unicode_width::UnicodeWidthStr::width(s.content.as_ref()))
                .sum();
            assert!(width <= 40);
        }
    }

    #[test]
    fn test_wide_chars_wrap_by_display_width() {
        let mut transcript = Transcript::new();
        // 5 CJK characters = 10 display width. 8 chars = 16 width.
        let cjk = "你好世界测试文字";
        let chunk = make_chunk_frame("agent_message_chunk", "msg_1", cjk);
        transcript.apply_frame(&chunk);
        let lines = transcript.render_block(0, 10);
        assert_eq!(lines.len(), 2); // 10 cols, then 6 cols
        for line in lines.iter() {
            let width: usize = line
                .spans
                .iter()
                .map(|s| unicode_width::UnicodeWidthStr::width(s.content.as_ref()))
                .sum();
            assert!(width <= 10, "line width {width} exceeds 10");
        }

        // Emoji
        let mut transcript_emoji = Transcript::new();
        let emoji = "🦆🦆🦆"; // 3 ducks = 6 cols
        let chunk_e = make_chunk_frame("agent_message_chunk", "msg_e", emoji);
        transcript_emoji.apply_frame(&chunk_e);
        let lines_e = transcript_emoji.render_block(0, 4);
        assert_eq!(lines_e.len(), 2); // 2 ducks (4 cols), then 1 duck (2 cols)
    }

    #[test]
    fn test_tool_status_glyphs_and_notification() {
        let mut transcript = Transcript::new();
        let call = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "t1",
                    "title": "shell · ls",
                    "status": "pending",
                }
            }
        });
        transcript.apply_frame(&call);
        let lines_pending = transcript.render_block(0, 80);
        let plain_p: String = lines_pending[0]
            .spans
            .iter()
            .map(|s| s.content.as_ref())
            .collect();
        assert!(plain_p.contains('◌'));

        let update_running = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "t1",
                    "status": "in_progress",
                    "_meta": {
                        "toolNotification": {
                            "type": "live_output",
                            "params": {
                                "chunks": [{"output": "running step 1\n", "stream": "stdout"}]
                            }
                        }
                    }
                }
            }
        });
        transcript.apply_frame(&update_running);
        let lines_running = transcript.render_block(0, 80);
        let plain_r: String = lines_running[0]
            .spans
            .iter()
            .map(|s| s.content.as_ref())
            .collect();
        assert!(plain_r.contains('◌'));
        assert!(plain_r.contains("running step 1"));

        let update_done = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "t1",
                    "status": "completed",
                }
            }
        });
        transcript.apply_frame(&update_done);
        let lines_done = transcript.render_block(0, 80);
        let plain_d: String = lines_done[0]
            .spans
            .iter()
            .map(|s| s.content.as_ref())
            .collect();
        assert!(plain_d.contains('✓'));

        let update_fail = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "t1",
                    "status": "failed",
                }
            }
        });
        transcript.apply_frame(&update_fail);
        let lines_fail = transcript.render_block(0, 80);
        let plain_f: String = lines_fail[0]
            .spans
            .iter()
            .map(|s| s.content.as_ref())
            .collect();
        assert!(plain_f.contains('✗'));
    }

    #[test]
    fn test_tools_expanded_truncation() {
        let mut transcript = Transcript::new();
        let long_output = (1..=60)
            .map(|i| format!("out line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let call = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "t1",
                    "title": "shell · cat",
                    "status": "completed",
                    "content": [{"type": "text", "text": long_output}],
                }
            }
        });
        transcript.apply_frame(&call);

        // When collapsed: 1 line
        let lines_collapsed = transcript.render_block(0, 80);
        assert_eq!(lines_collapsed.len(), 1);

        // When expanded: header + output header + 40 lines + truncation marker
        transcript.toggle_tools();
        let lines_expanded = transcript.render_block(0, 80);
        let joined: String = lines_expanded
            .iter()
            .flat_map(|l| l.spans.iter().map(|s| s.content.as_ref()))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(joined.contains("… 20 more lines"));
    }

    #[test]
    fn test_final_output_glyph_and_expanded() {
        let mut transcript = Transcript::new();
        let call = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "t_out",
                    "title": "recipe__final_output",
                    "status": "completed",
                    "rawInput": {"response": "All tasks done"},
                    "content": [{"type": "content", "content": {"type": "text", "text": "All tasks done"}}],
                }
            }
        });
        transcript.apply_frame(&call);

        // Collapsed: "✓ final output"
        let lines = transcript.render_block(0, 80);
        assert_eq!(lines.len(), 1);
        let plain: String = lines[0].spans.iter().map(|s| s.content.as_ref()).collect();
        assert_eq!(plain, "✓ final output");

        // Expanded: shows header with "✓ final output" and Input/Output blocks
        transcript.toggle_tools();
        let lines_exp = transcript.render_block(0, 80);
        assert!(lines_exp.len() > 1);
        let plain_exp: String = lines_exp[0]
            .spans
            .iter()
            .map(|s| s.content.as_ref())
            .collect();
        assert_eq!(plain_exp, "✓ final output");
        let joined: String = lines_exp
            .iter()
            .map(|l| {
                l.spans
                    .iter()
                    .map(|s| s.content.as_ref())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(joined.contains("Input:"));
        assert!(joined.contains("Output:"));

        // Failed final_output shows ✗
        let fail_call = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "t_fail",
                    "title": "final_output",
                    "status": "failed",
                }
            }
        });
        transcript.apply_frame(&fail_call);
        let fail_lines = transcript.render_block(1, 80);
        let fail_plain: String = fail_lines[0]
            .spans
            .iter()
            .map(|s| s.content.as_ref())
            .collect();
        assert_eq!(fail_plain, "✗ final output");
    }

    #[test]
    fn test_prose_containing_colon_does_not_get_hanging_indent() {
        let mut transcript = Transcript::new();
        let prose = "This is a paragraph of markdown prose ending at: `code` and continuing with more text that will wrap onto the next line";
        let frame = make_chunk_frame("agent_message_chunk", "msg_prose", prose);
        transcript.apply_frame(&frame);

        // Wrap at 40 cols
        let lines = transcript.render_block(0, 40);
        assert!(lines.len() > 1);
        for (i, l) in lines.iter().enumerate() {
            let plain: String = l.spans.iter().map(|s| s.content.as_ref()).collect();
            if i > 0 {
                // Continuation line must NOT have a hanging indent (must not start with space)
                assert!(
                    !plain.starts_with(' '),
                    "line {i} should not have a hanging indent, got: {plain:?}"
                );
            }
        }
    }

    #[test]
    fn test_streaming_vs_ended_structured_reply() {
        let mut transcript = Transcript::new();

        // 1. Text starting with '[' but not JSON opening: "[PR #42](https://...) is merged"
        let pr_text = "[PR #42](https://example.com) is merged";
        let frame_pr = make_chunk_frame("agent_message_chunk", "msg_pr", pr_text);
        transcript.apply_frame(&frame_pr);

        let lines_pr = transcript.render_block(0, 80);
        let plain_pr: String = lines_pr
            .iter()
            .map(|l| {
                l.spans
                    .iter()
                    .map(|s| s.content.as_ref())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(!plain_pr.contains("receiving structured reply"));
        assert!(plain_pr.contains("PR #42"));

        // 2. Text that has JSON opening but does not parse completely: `{"a":1}\n\nThat is the config.`
        let mut transcript2 = Transcript::new();
        // Start an active run
        let run_start = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "session_info_update",
                    "_meta": {
                        "goose": {
                            "activeRunId": "run_123"
                        }
                    }
                }
            }
        });
        transcript2.apply_frame(&run_start);

        // Chunk while streaming
        let chunk_stream = "{\"a\": 1}\n\nThat is the config.";
        let frame_stream = make_chunk_frame("agent_message_chunk", "msg_stream", chunk_stream);
        transcript2.apply_frame(&frame_stream);

        // Now end the run
        let run_end = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "session_info_update",
                    "_meta": {
                        "goose": {
                            "activeRunId": null
                        }
                    }
                }
            }
        });
        transcript2.apply_frame(&run_end);

        // Once turn ended, it must fall through to normal markdown, NOT the streaming placeholder!
        let lines_ended = transcript2.render_block(0, 80);
        let plain_ended: String = lines_ended
            .iter()
            .map(|l| {
                l.spans
                    .iter()
                    .map(|s| s.content.as_ref())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(!plain_ended.contains("receiving structured reply"));
        assert!(plain_ended.contains("That is the config."));
    }

    #[test]
    fn test_nested_json_deep_recursion_and_empty_collections() {
        let mut transcript = Transcript::new();
        let deep_json = json!({
            "level1": {
                "level2": {
                    "level3": {
                        "level4": "deep_value"
                    }
                }
            }
        });
        let frame_deep =
            make_chunk_frame("agent_message_chunk", "msg_deep", &deep_json.to_string());
        transcript.apply_frame(&frame_deep);

        let lines = transcript.render_block(0, 80);
        let joined: String = lines
            .iter()
            .map(|l| {
                l.spans
                    .iter()
                    .map(|s| s.content.as_ref())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(joined.contains("level1:"));
        assert!(joined.contains("level2:"));
        assert!(joined.contains("level3:"));
        assert!(joined.contains("level4: deep_value"));

        // Empty {} assistant message renders raw text "{}" rather than zero lines
        let mut transcript_empty_obj = Transcript::new();
        let frame_empty_obj = make_chunk_frame("agent_message_chunk", "msg_empty_o", "{}");
        transcript_empty_obj.apply_frame(&frame_empty_obj);
        let lines_empty_obj = transcript_empty_obj.render_block(0, 80);
        assert_eq!(lines_empty_obj.len(), 1);
        let plain_empty_obj: String = lines_empty_obj[0]
            .spans
            .iter()
            .map(|s| s.content.as_ref())
            .collect();
        assert_eq!(plain_empty_obj, "{}");

        // Empty [] assistant message renders raw text "[]" rather than zero lines
        let mut transcript_empty_arr = Transcript::new();
        let frame_empty_arr = make_chunk_frame("agent_message_chunk", "msg_empty_a", "[]");
        transcript_empty_arr.apply_frame(&frame_empty_arr);
        let lines_empty_arr = transcript_empty_arr.render_block(0, 80);
        assert_eq!(lines_empty_arr.len(), 1);
        let plain_empty_arr: String = lines_empty_arr[0]
            .spans
            .iter()
            .map(|s| s.content.as_ref())
            .collect();
        assert_eq!(plain_empty_arr, "[]");
    }

    #[test]
    fn test_consecutive_user_message_stops_being_equal_updates_earlier_block() {
        let mut transcript = Transcript::new();
        let frame1 = make_chunk_frame("user_message_chunk", "msg_1", "nag");
        let frame2 = make_chunk_frame("user_message_chunk", "msg_2", "nag");
        transcript.apply_frame(&frame1);
        transcript.apply_frame(&frame2);

        // Before append: collapsed with ×2, total height 3 (top pad + content + bottom pad)
        assert_eq!(transcript.total_height(80), 3);
        let lines0 = transcript.render_block(0, 80);
        let plain0: String = lines0[1].spans.iter().map(|s| s.content.as_ref()).collect();
        assert!(plain0.ends_with("×2"));

        // Message 2 receives a chunk making it "nag different"
        let frame2_chunk2 = make_chunk_frame("user_message_chunk", "msg_2", " different");
        transcript.apply_frame(&frame2_chunk2);

        // Now block 0 must no longer have ×2, and block 1 renders with a leading blank separator
        // + 3-line card ("nag different"), total height 3 + 1 + 3 = 7
        let lines0_after = transcript.render_block(0, 80);
        let plain0_after: String = lines0_after[1]
            .spans
            .iter()
            .map(|s| s.content.as_ref())
            .collect();
        assert!(!plain0_after.contains("×"));

        let lines1_after = transcript.render_block(1, 80);
        assert_eq!(lines1_after.len(), 4);
        assert_eq!(lines1_after[0].to_string(), "");
        let plain1_after: String = lines1_after[2]
            .spans
            .iter()
            .map(|s| s.content.as_ref())
            .collect();
        assert!(plain1_after.contains("nag different"));

        assert_eq!(transcript.total_height(80), 7);
    }

    #[test]
    fn test_tool_title_formats_from_raw_input() {
        let mut transcript = Transcript::new();
        let call = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "t_sh",
                    "title": "shell",
                    "status": "completed",
                    "rawInput": {"command": "cargo test --workspace\necho done"},
                }
            }
        });
        transcript.apply_frame(&call);

        assert_eq!(transcript.blocks[0].title, "shell · cargo test --workspace");
        let lines = transcript.render_block(0, 80);
        let plain: String = lines[0].spans.iter().map(|s| s.content.as_ref()).collect();
        assert!(plain.contains("shell · cargo test --workspace"));
    }

    #[test]
    fn test_structured_json_rendering_in_assistant() {
        let mut transcript = Transcript::new();
        let json_body = json!({
            "episode_status": "complete",
            "notes": "**Summary**\n\n- task completed",
            "count": 42,
            "active": true,
            "empty_str": "",
            "empty_arr": [],
            "empty_obj": {},
            "actions": ["checked logs", "verified fix"],
            "sessions": [
                {"id": "ses_1", "status": "running"},
                {"id": "ses_2", "status": "idle"}
            ]
        });
        let frame = make_chunk_frame("agent_message_chunk", "msg_ast", &json_body.to_string());
        transcript.apply_frame(&frame);

        let lines = transcript.render_block(0, 80);
        let joined: String = lines
            .iter()
            .map(|l| {
                l.spans
                    .iter()
                    .map(|s| s.content.as_ref())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");

        // Top level labels and scalars inline
        assert!(joined.contains("episode_status: complete"));
        assert!(joined.contains("count: 42"));
        assert!(joined.contains("active: true"));

        // Markdown rendered and unescaped
        assert!(joined.contains("Summary"));
        assert!(joined.contains("task completed"));

        // Empty values omitted
        assert!(!joined.contains("empty_str"));
        assert!(!joined.contains("empty_arr"));
        assert!(!joined.contains("empty_obj"));

        // Array of strings as bullet list
        assert!(joined.contains("actions:"));
        assert!(joined.contains("• checked logs"));
        assert!(joined.contains("• verified fix"));

        // Array of objects as indented sub-blocks
        assert!(joined.contains("sessions:"));
        assert!(joined.contains("- id: ses_1"));
        assert!(joined.contains("status: running"));
        assert!(joined.contains("- id: ses_2"));
        assert!(joined.contains("status: idle"));
    }

    #[test]
    fn test_structured_json_preserves_key_order() {
        let mut transcript = Transcript::new();
        // b_key before a_key, and z before a in sub_obj
        let json_str = r#"{
            "b_key": "first",
            "a_key": "second",
            "sub_obj": {
                "z_field": 10,
                "a_field": 20
            }
        }"#;
        let frame = make_chunk_frame("agent_message_chunk", "msg_order", json_str);
        transcript.apply_frame(&frame);

        let lines = transcript.render_block(0, 80);
        let joined: String = lines
            .iter()
            .map(|l| {
                l.spans
                    .iter()
                    .map(|s| s.content.as_ref())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");

        let b_pos = joined.find("b_key").expect("b_key present");
        let a_pos = joined.find("a_key").expect("a_key present");
        assert!(
            b_pos < a_pos,
            "b_key should appear before a_key in rendered output (order preserved)"
        );

        let z_pos = joined.find("z_field").expect("z_field present");
        let sub_a_pos = joined.find("a_field").expect("a_field present");
        assert!(
            z_pos < sub_a_pos,
            "z_field should appear before a_field in sub_obj (order preserved)"
        );
    }

    #[test]
    fn test_hanging_indent_on_wrapped_lines() {
        let mut transcript = Transcript::new();
        let json_str = r#"{
            "bullet_list": [
                "This is a long bullet item that will wrap onto multiple continuation lines in a narrow viewport"
            ],
            "notes": "A very long note that wraps onto multiple continuation lines in a narrow viewport",
            "sub_block": [
                {
                    "text": "A long text property in a sub block that wraps onto multiple lines"
                }
            ]
        }"#;
        let frame = make_chunk_frame("agent_message_chunk", "msg_hang", json_str);
        transcript.apply_frame(&frame);

        // Render at width 35 to force multiple wrapped lines
        let lines = transcript.render_block(0, 35);
        let plain_lines: Vec<String> = lines
            .iter()
            .map(|l| {
                l.spans
                    .iter()
                    .map(|s| s.content.as_ref())
                    .collect::<String>()
            })
            .collect();

        // 1. Bullet list continuation line starts with 4 spaces ("    ")
        let bullet_start = plain_lines
            .iter()
            .position(|l| l.starts_with("  • "))
            .expect("bullet start line");
        let bullet_cont = &plain_lines[bullet_start + 1];
        assert!(
            bullet_cont.starts_with("    ") && !bullet_cont.starts_with("     "),
            "bullet continuation line should have hanging indent of 4 spaces, got: {bullet_cont:?}"
        );

        // 2. "notes: " continuation line starts with 7 spaces ("notes: ".len() == 7)
        let notes_start = plain_lines
            .iter()
            .position(|l| l.starts_with("notes: "))
            .expect("notes start line");
        let notes_cont = &plain_lines[notes_start + 1];
        assert!(
            notes_cont.starts_with("       ") && !notes_cont.starts_with("        "),
            "notes continuation line should have hanging indent of 7 spaces, got: {notes_cont:?}"
        );

        // 3. Sub-block "  - text: " continuation line starts with 10 spaces ("  - text: ".len() == 10)
        let sub_start = plain_lines
            .iter()
            .position(|l| l.starts_with("  - text: "))
            .expect("sub-block start line");
        let sub_cont = &plain_lines[sub_start + 1];
        assert!(
            sub_cont.starts_with("          ") && !sub_cont.starts_with("           "),
            "sub-block continuation line should have hanging indent of 10 spaces, got: {sub_cont:?}"
        );
    }

    #[test]
    fn test_user_wake_payload_collapsed_by_default_and_expanded_with_toggle() {
        let mut transcript = Transcript::new();
        let payload = json!({
            "program": "example-program",
            "wake_reason": "activity",
            "open_items": [{"id": "item_1"}],
            "field_notes": "very long notes..."
        });
        let frame = make_chunk_frame("user_message_chunk", "msg_user_json", &payload.to_string());
        transcript.apply_frame(&frame);

        // Collapsed by default: exactly 1 compact line with bar + dim summary
        let lines_collapsed = transcript.render_block(0, 80);
        assert_eq!(lines_collapsed.len(), 1);
        let plain_collapsed: String = lines_collapsed[0]
            .spans
            .iter()
            .map(|s| s.content.as_ref())
            .collect();
        assert!(plain_collapsed.starts_with("┃  ▸ structured input"));
        assert!(plain_collapsed.contains("program=example-program"));
        assert!(plain_collapsed.contains("wake_reason=activity"));
        assert!(plain_collapsed.contains("KB"));
        assert!(
            lines_collapsed[0]
                .spans
                .iter()
                .any(|s| s.content.contains("▸ structured input")
                    && s.style.add_modifier.contains(Modifier::DIM))
        );

        // Toggle JSON expanded
        transcript.toggle_json();
        let lines_expanded = transcript.render_block(0, 80);
        assert!(lines_expanded.len() > 3);
        let joined_expanded: String = lines_expanded
            .iter()
            .map(|l| {
                l.spans
                    .iter()
                    .map(|s| s.content.as_ref())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(joined_expanded.contains("┃  program: example-program"));
        assert!(joined_expanded.contains("┃  wake_reason: activity"));
    }

    #[test]
    fn test_streaming_incomplete_json_assistant() {
        let mut transcript = Transcript::new();
        // Set active run
        let run_start = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "session_info_update",
                    "_meta": {
                        "goose": {
                            "activeRunId": "run_999"
                        }
                    }
                }
            }
        });
        transcript.apply_frame(&run_start);

        let incomplete = "{\"program\": \"example-program\", \"items\": [";
        let frame = make_chunk_frame("agent_message_chunk", "msg_stream", incomplete);
        transcript.apply_frame(&frame);

        let lines = transcript.render_block(0, 80);
        assert_eq!(lines.len(), 1);
        let plain: String = lines[0].spans.iter().map(|s| s.content.as_ref()).collect();
        assert!(plain.contains("◌ receiving structured reply"));
        assert!(plain.contains("KB)…"));
    }

    #[test]
    #[ignore]
    fn render_dump_file_visual_check() {
        let dump_path = std::env::var("HONK_DUMP_FILE").unwrap_or_default();
        if dump_path.is_empty() {
            return;
        }
        let content = std::fs::read_to_string(&dump_path).expect("read dump");
        let mut transcript = Transcript::new();
        for line in content.lines() {
            if line.trim().is_empty() {
                continue;
            }
            if let Ok(frame) = serde_json::from_str::<Value>(line) {
                transcript.apply_frame(&frame);
            }
        }

        let mut viewport = Viewport::new();
        let height = transcript.total_height(140);
        let visible = viewport.visible_lines(&mut transcript, 140, height);
        for l in visible {
            let plain: String = l.spans.iter().map(|s| s.content.as_ref()).collect();
            println!("{plain}");
        }
    }

    #[test]
    fn test_consecutive_identical_user_messages_collapse_with_count() {
        let mut transcript = Transcript::new();
        let nag = "You MUST call the `final_output` tool NOW";
        let frame1 = make_chunk_frame("user_message_chunk", "msg_1", nag);
        let frame2 = make_chunk_frame("user_message_chunk", "msg_2", nag);
        let frame3 = make_chunk_frame("user_message_chunk", "msg_3", nag);

        transcript.apply_frame(&frame1);
        transcript.apply_frame(&frame2);
        transcript.apply_frame(&frame3);

        assert_eq!(transcript.blocks.len(), 3);

        // Block 0 renders as 3-line card (pad + content with ×3 suffix + pad)
        let lines0 = transcript.render_block(0, 80);
        assert_eq!(lines0.len(), 3);
        let plain0: String = lines0[1].spans.iter().map(|s| s.content.as_ref()).collect();
        assert!(plain0.contains(nag));
        assert!(plain0.ends_with("×3"), "expected ×3 suffix, got: {plain0}");

        // Blocks 1 and 2 render 0 lines
        let lines1 = transcript.render_block(1, 80);
        assert_eq!(lines1.len(), 0);
        let lines2 = transcript.render_block(2, 80);
        assert_eq!(lines2.len(), 0);

        assert_eq!(transcript.total_height(80), 3);

        // Applying a 4th identical message updates block 0 to ×4
        let frame4 = make_chunk_frame("user_message_chunk", "msg_4", nag);
        transcript.apply_frame(&frame4);
        let lines0_updated = transcript.render_block(0, 80);
        assert_eq!(lines0_updated.len(), 3);
        let plain0_updated: String = lines0_updated[1]
            .spans
            .iter()
            .map(|s| s.content.as_ref())
            .collect();
        assert!(
            plain0_updated.ends_with("×4"),
            "expected ×4 suffix, got: {plain0_updated}"
        );
        assert_eq!(transcript.total_height(80), 3);

        // Markdown export contains ## User (×4) once
        let md = transcript.to_markdown();
        assert!(md.contains("## User (×4)"));
        assert_eq!(md.matches(nag).count(), 1);
    }

    #[test]
    fn test_thoughts_collapsed_and_expanded() {
        let mut transcript = Transcript::new();
        let thought_frame = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "agent_thought_chunk",
                    "messageId": "msg_th",
                    "content": {
                        "type": "text",
                        "text": "line 1\nline 2\nline 3\nline 4\nline 5\n"
                    }
                }
            }
        });
        transcript.apply_frame(&thought_frame);

        // Expanded by default: header plus the five lines
        assert!(transcript.thoughts_expanded);
        let lines_expanded = transcript.render_block(0, 80);
        assert_eq!(lines_expanded.len(), 6);
        assert_eq!(plain(&lines_expanded[0]), "- Thought");
        assert_eq!(plain(&lines_expanded[1]), "line 1");
        assert_eq!(plain(&lines_expanded[5]), "line 5");

        // zt collapses to the header alone
        transcript.toggle_thoughts();
        let lines_collapsed = transcript.render_block(0, 80);
        assert_eq!(lines_collapsed.len(), 1);
        assert_eq!(plain(&lines_collapsed[0]), "+ Thought · 5 lines");
    }

    fn plain(line: &Line<'_>) -> String {
        line.spans.iter().map(|s| s.content.as_ref()).collect()
    }

    #[test]
    fn test_render_thought_title_singular_and_empty() {
        let render = |raw: &str, expanded: bool, w: u16| -> Vec<Line<'static>> {
            let mut ctx = LinkCtx {
                seed: 0,
                next_occ: 0,
            };
            render_thought(raw, expanded, w, &mut ctx)
                .into_iter()
                .map(|(l, _)| l)
                .collect()
        };
        // A leading **Title** paragraph becomes the header, as in opencode.
        let raw = "**Checking the plan**\n\nOne line of reasoning.\n";
        let lines = render(raw, true, 80);
        assert_eq!(plain(&lines[0]), "- Thought: Checking the plan");
        assert_eq!(lines.len(), 2);
        assert_eq!(plain(&lines[1]), "One line of reasoning.");
        let lines = render(raw, false, 80);
        assert_eq!(lines.len(), 1);
        assert_eq!(plain(&lines[0]), "+ Thought: Checking the plan · 1 line");

        // A title alone, no body
        let lines = render("**Only a title**", false, 80);
        assert_eq!(plain(&lines[0]), "+ Thought: Only a title");

        // Bold text that is not a standalone paragraph stays in the body.
        let lines = render("**Note** this is inline\n", true, 80);
        assert_eq!(plain(&lines[0]), "- Thought");
        assert_eq!(plain(&lines[1]), "**Note** this is inline");

        // Extra blank lines after the title are dropped; '*' or blank titles aren't titles.
        let lines = render("**T**\n\n\n\nbody\n", false, 80);
        assert_eq!(plain(&lines[0]), "+ Thought: T · 1 line");
        let lines = render("**a*b**\n\nx", false, 80);
        assert_eq!(plain(&lines[0]), "+ Thought · 3 lines");
        let lines = render("**   **\n\nx", false, 80);
        assert_eq!(plain(&lines[0]), "+ Thought · 3 lines");

        // No text at all (a provider that withholds thinking)
        for expanded in [true, false] {
            let lines = render("", expanded, 80);
            assert_eq!(lines.len(), 1);
            assert!(plain(&lines[0]).ends_with("Thought (no text)"));
        }
    }

    #[test]
    fn test_reset_replay_keeps_anchor_or_falls_back() {
        let mut transcript = Transcript::new();
        let mut viewport = Viewport::new();
        viewport.follow = false;

        let b1 = make_chunk_frame("user_message_chunk", "msg_1", "hello");
        let b2 = make_chunk_frame("agent_message_chunk", "msg_2", "world\n");
        transcript.apply_ui_event(&UiEvent::Transcript(b1), &mut viewport);
        transcript.apply_ui_event(&UiEvent::Transcript(b2), &mut viewport);

        viewport.anchor = (BlockKey::Text("msg_2".into()), 0);

        // Reset
        let reset_frame = json!({"method": "_honk/reset"});
        transcript.apply_ui_event(&UiEvent::Transcript(reset_frame), &mut viewport);

        // Replay contains msg_2
        let replay_b2 = make_chunk_frame("agent_message_chunk", "msg_2", "world replayed\n");
        transcript.apply_ui_event(&UiEvent::Transcript(replay_b2), &mut viewport);

        let replay_done = json!({"method": "_honk/replay_done"});
        transcript.apply_ui_event(&UiEvent::Transcript(replay_done), &mut viewport);

        // Anchor should still be msg_2
        assert_eq!(viewport.anchor.0, BlockKey::Text("msg_2".into()));

        // Now test fallback when block doesn't exist
        viewport.anchor = (BlockKey::User("nonexistent".into()), 0);
        let reset2 = json!({"method": "_honk/reset"});
        transcript.apply_ui_event(&UiEvent::Transcript(reset2), &mut viewport);
        let replay2_b2 = make_chunk_frame("agent_message_chunk", "msg_2", "world replayed 2\n");
        transcript.apply_ui_event(&UiEvent::Transcript(replay2_b2), &mut viewport);
        let replay_done2 = json!({"method": "_honk/replay_done"});
        transcript.apply_ui_event(&UiEvent::Transcript(replay_done2), &mut viewport);

        // Falls back to nearest (msg_2)
        assert_eq!(viewport.anchor.0, BlockKey::Text("msg_2".into()));
    }

    #[test]
    fn test_follow_mode_stays_at_bottom_on_new_content() {
        let mut transcript = Transcript::new();
        let mut viewport = Viewport::new();
        assert!(viewport.follow);

        for i in 1..=10 {
            let chunk = make_chunk_frame(
                "agent_message_chunk",
                &format!("msg_{i}"),
                &format!("line {i}\n"),
            );
            transcript.apply_ui_event(&UiEvent::Transcript(chunk), &mut viewport);
        }

        let lines = viewport.visible_lines(&mut transcript, 80, 4);
        assert_eq!(lines.len(), 4);
        let plain: String = lines
            .iter()
            .flat_map(|l| l.spans.iter().map(|s| s.content.as_ref()))
            .collect();
        assert!(plain.contains("line 10"));
        assert!(plain.contains("line 7"));

        // Add 2 more lines
        for i in 11..=12 {
            let chunk = make_chunk_frame(
                "agent_message_chunk",
                &format!("msg_{i}"),
                &format!("line {i}\n"),
            );
            transcript.apply_ui_event(&UiEvent::Transcript(chunk), &mut viewport);
        }

        let lines2 = viewport.visible_lines(&mut transcript, 80, 4);
        let plain2: String = lines2
            .iter()
            .flat_map(|l| l.spans.iter().map(|s| s.content.as_ref()))
            .collect();
        assert!(plain2.contains("line 12"));
        assert!(plain2.contains("line 9"));
    }

    #[test]
    fn test_not_following_keeps_anchor_on_new_content() {
        let mut transcript = Transcript::new();
        let mut viewport = Viewport::new();

        for i in 1..=10 {
            let chunk = make_chunk_frame(
                "agent_message_chunk",
                &format!("msg_{i}"),
                &format!("line {i}\n"),
            );
            transcript.apply_ui_event(&UiEvent::Transcript(chunk), &mut viewport);
        }

        // Scroll to top
        viewport.top(&mut transcript, 80, 4);
        assert!(!viewport.follow);

        let lines = viewport.visible_lines(&mut transcript, 80, 4);
        let plain: String = lines
            .iter()
            .flat_map(|l| l.spans.iter().map(|s| s.content.as_ref()))
            .collect();
        assert!(plain.contains("line 1"));
        assert!(plain.contains("line 4"));

        // New content arrives at the bottom
        for i in 11..=15 {
            let chunk = make_chunk_frame(
                "agent_message_chunk",
                &format!("msg_{i}"),
                &format!("line {i}\n"),
            );
            transcript.apply_ui_event(&UiEvent::Transcript(chunk), &mut viewport);
        }

        // Viewport should STILL show lines 1..4!
        let lines2 = viewport.visible_lines(&mut transcript, 80, 4);
        let plain2: String = lines2
            .iter()
            .flat_map(|l| l.spans.iter().map(|s| s.content.as_ref()))
            .collect();
        assert!(plain2.contains("line 1"));
        assert!(plain2.contains("line 4"));
    }

    #[test]
    fn test_scroll_ops_clamp_at_top_and_bottom() {
        let mut transcript = Transcript::new();
        let mut viewport = Viewport::new();

        for i in 1..=20 {
            let chunk = make_chunk_frame(
                "agent_message_chunk",
                &format!("msg_{i}"),
                &format!("line {i}\n"),
            );
            transcript.apply_ui_event(&UiEvent::Transcript(chunk), &mut viewport);
        }

        viewport.top(&mut transcript, 80, 5);
        assert_eq!(viewport.anchor.0, BlockKey::Text("msg_1".into()));
        assert!(!viewport.follow);

        // Scroll up past top clamps at top
        viewport.scroll_lines(-10, &mut transcript, 80, 5);
        assert_eq!(viewport.anchor.0, BlockKey::Text("msg_1".into()));

        // Page down 2 pages (10 lines)
        viewport.page(1, &mut transcript, 80, 5);
        viewport.page(1, &mut transcript, 80, 5);

        // Scroll down past bottom clamps and enables follow
        viewport.scroll_lines(30, &mut transcript, 80, 5);
        assert!(viewport.follow);

        // Half page up
        viewport.half_page(-1, &mut transcript, 80, 5);
        assert!(!viewport.follow);

        // Bottom
        viewport.bottom(&mut transcript, 80, 5);
        assert!(viewport.follow);
    }

    #[test]
    fn test_resize_invalidates_cache_and_rewraps() {
        let mut transcript = Transcript::new();
        let chunk = make_chunk_frame("agent_message_chunk", "msg_1", &"word ".repeat(30));
        transcript.apply_frame(&chunk);

        let lines80 = transcript.render_block(0, 80);
        let count80 = lines80.len();

        let lines40 = transcript.render_block(0, 40);
        let count40 = lines40.len();

        assert!(count40 > count80, "count40: {count40}, count80: {count80}");

        // Rendering again at 80 uses cached or returns exact same count80
        let lines80_again = transcript.render_block(0, 80);
        assert_eq!(lines80_again.len(), count80);
    }

    #[test]
    fn test_notices_survive_reset() {
        let mut transcript = Transcript::new();
        let mut viewport = Viewport::new();

        transcript.apply_ui_event(&UiEvent::Notice(Notice::warning("Notice 1")), &mut viewport);
        assert_eq!(transcript.blocks.len(), 1);

        let reset = json!({"method": "_honk/reset"});
        transcript.apply_ui_event(&UiEvent::Transcript(reset), &mut viewport);

        let chunk = make_chunk_frame("agent_message_chunk", "msg_1", "text\n");
        transcript.apply_ui_event(&UiEvent::Transcript(chunk), &mut viewport);

        let done = json!({"method": "_honk/replay_done"});
        transcript.apply_ui_event(&UiEvent::Transcript(done), &mut viewport);

        // Transcript now has msg_1 and the notice!
        assert_eq!(transcript.blocks.len(), 2);
        assert!(
            transcript
                .blocks
                .iter()
                .any(|b| b.kind == BlockKind::Notice && b.text.contains("Notice 1"))
        );
    }

    #[test]
    fn test_to_markdown_and_last_assistant_text() {
        let mut transcript = Transcript::new();
        let user = make_chunk_frame("user_message_chunk", "u1", "What is 2+2?\n");
        let th = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "agent_thought_chunk",
                    "messageId": "th1",
                    "content": {"type": "text", "text": "Computing math\n"}
                }
            }
        });
        let a1 = make_chunk_frame("agent_message_chunk", "a1", "4\n");
        let a2 = make_chunk_frame("agent_message_chunk", "a2", "Done!\n");

        transcript.apply_frame(&user);
        transcript.apply_frame(&th);
        transcript.apply_frame(&a1);
        transcript.apply_frame(&a2);

        assert_eq!(transcript.last_assistant_text(), Some("Done!\n"));

        let md = transcript.to_markdown();
        assert!(md.contains("What is 2+2?"));
        assert!(md.contains("Computing math"));
        assert!(md.contains("Done!"));
    }

    #[test]
    fn test_wrapped_line_style() {
        let line = Line::from("this is a line that will definitely wrap across multiple lines")
            .style(Style::default().bg(Color::Blue));
        let wrapped = wrap_line(line, 15);
        assert!(wrapped.len() > 1);
        for l in &wrapped {
            assert_eq!(l.style, Style::default().bg(Color::Blue));
        }
    }

    #[test]
    fn test_four_backtick_fence_keeps_three_backtick_content() {
        let mut transcript = Transcript::new();
        let chunk = make_chunk_frame("agent_message_chunk", "a1", "````markdown\n```\n````\n");
        transcript.apply_frame(&chunk);
        let lines = transcript.render_block(0, 80);
        let text_lines: Vec<String> = lines
            .iter()
            .map(|l| {
                l.spans
                    .iter()
                    .map(|s| s.content.as_ref())
                    .collect::<String>()
            })
            .collect();
        // The inner ``` must be present as content AND the closing fence must be present
        let fence_count = text_lines.iter().filter(|l| l.trim() == "```").count();
        assert_eq!(
            fence_count, 2,
            "expected 2 ``` lines (content + closing fence), got: {:?}",
            text_lines
        );
    }

    #[test]
    fn test_abort_rebuild_path() {
        use crate::chat::driver::ConnectionState;
        use crate::chat::types::{Ownership, RunState};
        let mut transcript = Transcript::new();
        let mut viewport = Viewport::new();

        let chunk = make_chunk_frame("user_message_chunk", "u1", "hello");
        transcript.apply_ui_event(&UiEvent::Transcript(chunk), &mut viewport);
        assert_eq!(transcript.blocks.len(), 1);

        let reset = json!({"method": "_honk/reset"});
        transcript.apply_ui_event(&UiEvent::Transcript(reset), &mut viewport);
        assert!(transcript.is_rebuilding);

        // Connection drops into reconnecting
        let snapshot = crate::chat::driver::StateSnapshot {
            run_state: RunState::Idle,
            ownership: Ownership::Unknown,
            queued_len: 0,
            replaying: false,
            prompt_in_flight: false,
            connection: ConnectionState::Reconnecting { attempt: 1 },
            mcp_enabled: Vec::new(),
            model: None,
            known_models: Vec::new(),
            models_listed: false,
            compacting: false,
            awaiting_permission: false,
        };
        transcript.apply_ui_event(&UiEvent::State(snapshot), &mut viewport);
        assert!(!transcript.is_rebuilding);
        assert_eq!(transcript.blocks.len(), 1);
    }

    #[test]
    fn test_notice_ids_unique_across_reset() {
        let mut transcript = Transcript::new();
        let mut viewport = Viewport::new();

        transcript.apply_notice(Notice::info("n1"));
        let reset = json!({"method": "_honk/reset"});
        transcript.apply_ui_event(&UiEvent::Transcript(reset), &mut viewport);
        transcript.apply_notice(Notice::info("n2"));
        let done = json!({"method": "_honk/replay_done"});
        transcript.apply_ui_event(&UiEvent::Transcript(done), &mut viewport);
        transcript.apply_notice(Notice::info("n3"));

        let keys: Vec<BlockKey> = transcript.blocks.iter().map(|b| b.key.clone()).collect();
        let mut unique = keys.clone();
        unique.sort();
        unique.dedup();
        assert_eq!(keys.len(), unique.len(), "keys had duplicates: {:?}", keys);
    }

    #[test]
    fn test_streaming_300_chunks_bounds_cache() {
        let mut transcript = Transcript::new();
        for i in 1..=300 {
            let chunk = make_chunk_frame("agent_message_chunk", "stream_msg", &format!("word{i} "));
            transcript.apply_frame(&chunk);
            transcript.render_block(0, 80);
        }
        assert_eq!(
            transcript.layout_cache.len(),
            1,
            "cache leaked intermediate streaming frames: len={}",
            transcript.layout_cache.len()
        );
    }

    #[test]
    fn test_5k_blocks_incremental_render_counter() {
        let mut transcript = Transcript::new();
        let mut viewport = Viewport::new();

        for i in 0..5000 {
            let chunk = make_chunk_frame(
                "user_message_chunk",
                &format!("u_{i}"),
                &format!("msg {i}\n"),
            );
            transcript.apply_frame(&chunk);
        }

        // Render viewport of height 20: lazy tail rendering only lays out the visible tail
        // blocks rather than all 5,000 blocks.
        let lines = viewport.visible_lines(&mut transcript, 80, 20);
        assert_eq!(lines.len(), 20);
        let initial_renders = transcript.render_count;
        assert!(
            initial_renders <= 20,
            "expected lazy tail render of <=20 blocks, rendered {initial_renders}"
        );

        // Now stream a chunk into the last block (4999)
        let chunk_last = make_chunk_frame("user_message_chunk", "u_4999", " appended\n");
        transcript.apply_frame(&chunk_last);

        // Render viewport again
        let _ = viewport.visible_lines(&mut transcript, 80, 20);
        let delta_renders = transcript.render_count - initial_renders;
        // Only the modified block should have been re-rendered!
        assert_eq!(
            delta_renders, 1,
            "prefix sums re-rendered untouched blocks: delta={delta_renders}"
        );
    }

    #[test]
    fn test_cancelled_run_marks_pending_tool_interrupted() {
        let mut transcript = Transcript::new();
        let call = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "t1",
                    "title": "shell · ls",
                    "status": "in_progress",
                }
            }
        });
        transcript.apply_frame(&call);
        assert_eq!(transcript.blocks[0].status, "in_progress");

        // Run ends
        let run_end = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "session_info_update",
                    "_meta": {
                        "goose": {
                            "activeRunId": null
                        }
                    }
                }
            }
        });
        transcript.apply_frame(&run_end);
        assert_eq!(transcript.blocks[0].status, "interrupted");
        let lines = transcript.render_block(0, 80);
        let plain: String = lines[0].spans.iter().map(|s| s.content.as_ref()).collect();
        assert!(plain.contains('⊘'));
    }

    #[test]
    fn test_extension_results_notices_session_new_and_attached() {
        let mut transcript = Transcript::new();
        let mut viewport = Viewport::new();

        // SessionNew with developer success and failed extension
        let new_evt = UiEvent::SessionNew {
            result: json!({
                "_meta": {
                    "extensionResults": [
                        {"name": "developer", "success": true},
                        {"name": "broken_ext", "success": false}
                    ]
                }
            }),
        };
        transcript.apply_ui_event(&new_evt, &mut viewport);
        assert_eq!(transcript.blocks.len(), 1);
        assert!(transcript.blocks[0].text.contains("developer ✓"));
        assert!(transcript.blocks[0].text.contains("broken_ext ✗"));

        // Attached with failed extension emits warning notice
        let attach_evt = UiEvent::Attached {
            result: json!({
                "_meta": {
                    "extensionResults": [
                        {"name": "developer", "success": true},
                        {"name": "failed_ext_2", "success": false}
                    ]
                }
            }),
        };
        transcript.apply_ui_event(&attach_evt, &mut viewport);
        assert_eq!(transcript.blocks.len(), 2);
        assert!(transcript.blocks[1].text.contains("failed_ext_2 ✗"));
    }

    #[test]
    fn test_blank_line_separator_between_different_kinds() {
        let mut transcript = Transcript::new();

        // 0. User block
        let u1 = make_chunk_frame("user_message_chunk", "u1", "User line 1\n");
        transcript.apply_frame(&u1);
        let l0 = transcript.render_block(0, 80);
        assert_ne!(l0[0].to_string(), ""); // No leading blank line for block 0

        // 1. Assistant block
        let a1 = make_chunk_frame("agent_message_chunk", "a1", "Assistant reply\n");
        transcript.apply_frame(&a1);
        let l1 = transcript.render_block(1, 80);
        assert_eq!(l1[0].to_string(), ""); // Leading blank line before assistant

        // 2. Tool 1
        let t1 = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "t1",
                    "title": "shell · ls",
                    "status": "completed",
                }
            }
        });
        transcript.apply_frame(&t1);
        let l2 = transcript.render_block(2, 80);
        assert_eq!(l2[0].to_string(), ""); // Leading blank line before tool group

        // 3. Tool 2 (consecutive tool in same group)
        let t2 = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "t2",
                    "title": "shell · pwd",
                    "status": "completed",
                }
            }
        });
        transcript.apply_frame(&t2);
        let l3 = transcript.render_block(3, 80);
        assert_ne!(l3[0].to_string(), ""); // NO leading blank line between tools in group!

        // 4. User block 2
        let u2 = make_chunk_frame("user_message_chunk", "u2", "User line 2\n");
        transcript.apply_frame(&u2);
        let l4 = transcript.render_block(4, 80);
        assert_eq!(l4[0].to_string(), ""); // Leading blank line before next user block
    }

    #[test]
    fn test_wrap_line_coalesces_wide_tokens() {
        let long_word = "a".repeat(100);
        let line = Line::from(long_word);
        let wrapped = wrap_line(line, 40);
        assert_eq!(wrapped.len(), 3);
        // Each wrapped line must have only 1 span, not 40 spans!
        assert_eq!(wrapped[0].spans.len(), 1);
        assert_eq!(wrapped[1].spans.len(), 1);
        assert_eq!(wrapped[2].spans.len(), 1);
    }

    #[test]
    fn test_assistant_huge_message_plain_text_fallback() {
        let mut transcript = Transcript::new();
        // 250 KB assistant message
        let huge_text = format!("{}\n", "hello world ".repeat(22_000));
        assert!(huge_text.len() > 200 * 1024);
        let chunk = make_chunk_frame("agent_message_chunk", "huge_1", &huge_text);
        transcript.apply_frame(&chunk);
        let lines = transcript.render_block(0, 80);
        assert!(!lines.is_empty());
    }

    #[test]
    fn test_tool_line_length_truncation_with_ellipsis() {
        let mut transcript = Transcript::new();
        let long_line = "a".repeat(300);
        let tool_call = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "t_long",
                    "title": "shell · long",
                    "status": "completed",
                    "rawInput": long_line,
                }
            }
        });
        transcript.apply_frame(&tool_call);
        transcript.toggle_tools();
        let lines = transcript.render_block(0, 80);
        let joined: String = lines
            .iter()
            .flat_map(|l| l.spans.iter().map(|s| s.content.as_ref()))
            .collect();
        assert!(joined.contains('…'));
    }

    #[test]
    fn test_5k_blocks_with_huge_tool_outputs_relayout_fast() {
        let mut transcript = Transcript::new();
        let mut viewport = Viewport::new();

        let huge_json = format!("{{\"file\":\"{}\"}}", "x".repeat(1_000_000));

        for i in 0..5000 {
            if i % 250 == 0 && i > 0 {
                // Tool block with 1 MB input
                let tool_call = json!({
                    "method": "session/update",
                    "params": {
                        "update": {
                            "sessionUpdate": "tool_call",
                            "toolCallId": format!("tool_{i}"),
                            "title": format!("write · large_{i}.json"),
                            "status": "completed",
                            "rawInput": huge_json.clone(),
                        }
                    }
                });
                transcript.apply_frame(&tool_call);
            } else {
                let chunk = make_chunk_frame(
                    "user_message_chunk",
                    &format!("u_{i}"),
                    &format!("message {i}\n"),
                );
                transcript.apply_frame(&chunk);
            }
        }

        // Toggle tools to expanded
        let start = std::time::Instant::now();
        transcript.toggle_tools();
        let lines = viewport.visible_lines(&mut transcript, 80, 20);
        let elapsed = start.elapsed();

        assert_eq!(lines.len(), 20);
        assert!(
            elapsed < std::time::Duration::from_secs(1),
            "relayout took too long: {:?}",
            elapsed
        );

        let total_cached_lines: usize = transcript
            .layout_cache
            .values()
            .map(|entry| entry.height)
            .sum();
        assert!(
            total_cached_lines < 500_000,
            "cached lines exceeded bound: {total_cached_lines}"
        );
    }

    #[test]
    fn test_transcript_usage_lifecycle() {
        use honk_wire::{Cost, Usage};

        let mut transcript = Transcript::new();
        assert_eq!(transcript.usage(), None);

        // 1. Live usage_update sets usage
        let f1 = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "usage_update",
                    "used": 150_000,
                    "size": 200_000,
                    "cost": {
                        "amount": 1.25,
                        "currency": "USD"
                    }
                }
            }
        });
        transcript.apply_frame(&f1);

        assert_eq!(
            transcript.usage(),
            Some(&Usage {
                used: 150_000,
                size: 200_000,
                cost: Some(Cost {
                    amount: 1.25,
                    currency: "USD".to_string()
                }),
            })
        );
        // Usage frames must create no blocks!
        assert_eq!(transcript.blocks.len(), 0);

        // 2. Later one replaces it (e.g. compaction drop 150000 -> 20000)
        let f2 = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "usage_update",
                    "used": 20_000,
                    "size": 200_000,
                    "cost": {
                        "amount": 1.30,
                        "currency": "USD"
                    }
                }
            }
        });
        transcript.apply_frame(&f2);

        assert_eq!(
            transcript.usage(),
            Some(&Usage {
                used: 20_000,
                size: 200_000,
                cost: Some(Cost {
                    amount: 1.30,
                    currency: "USD".to_string()
                }),
            })
        );
        assert_eq!(transcript.blocks.len(), 0);

        // 3. Reset + replay containing a usage frame -> new value after replay_done
        let reset_frame = json!({ "method": honk_wire::method::RESET });
        transcript.apply_frame(&reset_frame);
        // While rebuilding, usage is still accessible from transcript before replay finishes
        assert_eq!(transcript.usage().map(|u| u.used), Some(20_000));

        let replay_usage = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "usage_update",
                    "used": 50_000,
                    "size": 200_000,
                    "cost": {
                        "amount": 1.50,
                        "currency": "USD"
                    }
                }
            }
        });
        transcript.apply_frame(&replay_usage);
        // Still rebuilding, replay_done not received yet
        assert_eq!(transcript.usage().map(|u| u.used), Some(20_000));

        let replay_done = json!({ "method": honk_wire::method::REPLAY_DONE });
        transcript.apply_frame(&replay_done);
        // After replay_done, new generation's value wins
        assert_eq!(
            transcript.usage(),
            Some(&Usage {
                used: 50_000,
                size: 200_000,
                cost: Some(Cost {
                    amount: 1.50,
                    currency: "USD".to_string()
                }),
            })
        );
        assert_eq!(transcript.blocks.len(), 0);

        // 4. Reset + replay without usage -> old value kept
        transcript.apply_frame(&reset_frame);
        // Only content chunks during replay, no usage frame
        let chunk = make_chunk_frame("agent_message_chunk", "msg_1", "hello");
        transcript.apply_frame(&chunk);
        transcript.apply_frame(&replay_done);
        // Old usage value preserved!
        assert_eq!(transcript.usage().map(|u| u.used), Some(50_000));

        // 5. Rebuild abort keeps current value
        transcript.apply_frame(&reset_frame);
        let replay_usage2 = json!({
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "usage_update",
                    "used": 99_000,
                    "size": 200_000
                }
            }
        });
        transcript.apply_frame(&replay_usage2);
        transcript.abort_rebuild();
        // Aborted: kept the pre-reset value (50_000)
        assert_eq!(transcript.usage().map(|u| u.used), Some(50_000));
    }

    #[test]
    fn test_format_mcp_launch_notices_success_and_error() {
        let success_result = json!({
            "sessionId": "ses_123",
            "_meta": {
                "honk": {
                    "mcp": {
                        "results": [
                            { "name": "slack-ro", "ok": true },
                            { "name": "slack", "ok": true, "replaced": "slack-ro" },
                            { "name": "fail", "ok": false, "error": "timeout" }
                        ],
                        "servers": []
                    }
                }
            }
        });
        let notices = format_mcp_launch_notices(&success_result);
        assert_eq!(notices.len(), 3);
        assert_eq!(notices[0].text, "mcp: slack-ro on");
        assert_eq!(notices[0].kind, NoticeKind::Info);
        assert_eq!(notices[1].text, "mcp: slack on (replaced slack-ro)");
        assert_eq!(notices[1].kind, NoticeKind::Info);
        assert_eq!(notices[2].text, "mcp: fail failed: timeout");
        assert_eq!(notices[2].kind, NoticeKind::Error);

        let error_result = json!({
            "sessionId": "ses_123",
            "_meta": {
                "honk": {
                    "mcp": {
                        "error": {
                            "code": -32601,
                            "message": "MCP catalog not configured (honkd --mcp-catalog)"
                        }
                    }
                }
            }
        });
        let err_notices = format_mcp_launch_notices(&error_result);
        assert_eq!(err_notices.len(), 1);
        assert_eq!(
            err_notices[0].text,
            "MCP catalog not configured (honkd --mcp-catalog)"
        );
        assert_eq!(err_notices[0].kind, NoticeKind::Error);
    }

    #[test]
    fn test_structured_json_string_markdown_table_fits_width() {
        let mut transcript = Transcript::new();
        let payload = json!({
            "report": "| Source | Details | Status |\n|---|---|---|\n| alpha | a long description that would overflow without fitting | done |\n"
        });
        let frame = make_chunk_frame("agent_message_chunk", "msg_json_tbl", &payload.to_string());
        transcript.apply_frame(&frame);

        let lines = transcript.render_block(0, 40);
        let plain: Vec<String> = lines
            .iter()
            .map(|l| l.spans.iter().map(|s| s.content.as_ref()).collect())
            .collect();
        let top = plain.iter().find(|l| l.contains('┌')).unwrap_or_else(|| {
            panic!(
                "expected boxed table in structured JSON:\n{}",
                plain.join("\n")
            )
        });
        assert!(
            top.trim().starts_with('┌') && top.trim().ends_with('┐'),
            "table border wrapped inside structured JSON:\n{}",
            plain.join("\n")
        );
        for l in lines.iter() {
            let w: usize = l
                .spans
                .iter()
                .map(|s| unicode_width::UnicodeWidthStr::width(s.content.as_ref()))
                .sum();
            assert!(w <= 40, "structured JSON line overflowed 40 ({w}): {l:?}");
        }
    }

    #[test]
    fn test_lazy_viewport_matches_prefix_sum_oracle() {
        // Reference oracle matching the pre-lazy prefix-sum Viewport behavior.
        struct OracleViewport {
            follow: bool,
            anchor: (BlockKey, usize),
        }
        impl OracleViewport {
            fn new() -> Self {
                Self {
                    follow: true,
                    anchor: (BlockKey::User(String::new()), 0),
                }
            }
            fn visible_lines(
                &mut self,
                t: &mut Transcript,
                width: u16,
                height: usize,
            ) -> Vec<Line<'static>> {
                if t.blocks.is_empty() || height == 0 {
                    return Vec::new();
                }
                let sums = t.prefix_sums(width);
                let total_h = *sums.last().unwrap_or(&0);
                let (v_start, v_end) = if total_h <= height {
                    self.follow = true;
                    self.anchor = (t.blocks[0].key.clone(), 0);
                    (0, total_h)
                } else if self.follow {
                    let start = total_h - height;
                    let anchor_idx = sums[1..].partition_point(|&end| end <= start);
                    self.anchor = (t.blocks[anchor_idx].key.clone(), start - sums[anchor_idx]);
                    (start, total_h)
                } else {
                    let start = if let Some(&idx) = t.block_indices.get(&self.anchor.0) {
                        let block_h = sums[idx + 1] - sums[idx];
                        let offset = self.anchor.1.min(block_h.saturating_sub(1));
                        (sums[idx] + offset).min(total_h.saturating_sub(height))
                    } else {
                        0
                    };
                    if start + height >= total_h {
                        self.follow = true;
                    }
                    (start, (start + height).min(total_h))
                };
                let first_idx = sums[1..].partition_point(|&end| end <= v_start);
                let mut out = Vec::new();
                for i in first_idx..t.blocks.len() {
                    let (b_start, b_end) = (sums[i], sums[i + 1]);
                    if b_start >= v_end {
                        break;
                    }
                    let lines = t.render_block(i, width);
                    let slice_start = v_start.saturating_sub(b_start);
                    let slice_end = if v_end < b_end {
                        v_end - b_start
                    } else {
                        lines.len()
                    };
                    if slice_start < lines.len() {
                        let end = slice_end.min(lines.len());
                        for row_idx in slice_start..end {
                            out.push(lines[row_idx].clone());
                        }
                    }
                }
                out
            }
            fn scroll_lines(&mut self, delta: i32, t: &mut Transcript, width: u16, height: usize) {
                if t.blocks.is_empty() || height == 0 {
                    return;
                }
                let sums = t.prefix_sums(width);
                let total_h = *sums.last().unwrap_or(&0);
                if total_h <= height {
                    self.follow = true;
                    return;
                }
                let max_start = total_h - height;
                let current_start = if self.follow {
                    max_start
                } else if let Some(&idx) = t.block_indices.get(&self.anchor.0) {
                    let block_h = sums[idx + 1] - sums[idx];
                    let offset = self.anchor.1.min(block_h.saturating_sub(1));
                    sums[idx] + offset
                } else {
                    0
                };
                let new_start =
                    (current_start as i64 + delta as i64).clamp(0, max_start as i64) as usize;
                self.follow = new_start >= max_start;
                let anchor_idx = sums[1..].partition_point(|&end| end <= new_start);
                self.anchor = (
                    t.blocks[anchor_idx].key.clone(),
                    new_start - sums[anchor_idx],
                );
            }
            fn top(&mut self, t: &mut Transcript, width: u16, height: usize) {
                if t.blocks.is_empty() {
                    return;
                }
                self.follow = t.total_height(width) <= height;
                self.anchor = (t.blocks[0].key.clone(), 0);
            }
            fn bottom(&mut self) {
                self.follow = true;
            }
        }

        // Build a transcript containing multi-line user, duplicate (0-height) user,
        // thought, tool, and markdown assistant blocks.
        let build_transcript = || {
            let mut t = Transcript::new();
            for i in 0..25 {
                let text = if i % 5 == 1 || i % 5 == 2 {
                    // Consecutive identical user messages -> second renders to 0 lines!
                    format!("duplicate user {}", i / 5)
                } else {
                    format!("user message {i} line one\nline two of {i}\n")
                };
                t.apply_frame(&make_chunk_frame(
                    "user_message_chunk",
                    &format!("u_{i}"),
                    &text,
                ));
                if i % 3 == 0 {
                    t.apply_frame(&make_chunk_frame(
                        "agent_thought_chunk",
                        &format!("th_{i}"),
                        &format!("thinking step {i}\nmore thought\n"),
                    ));
                }
                t.apply_frame(&make_chunk_frame(
                    "agent_message_chunk",
                    &format!("a_{i}"),
                    &format!("reply {i}\n- item a\n- item b\n"),
                ));
            }
            t
        };

        for &(width, height) in &[(80u16, 10usize), (40, 7), (80, 500)] {
            let mut t_lazy = build_transcript();
            let mut t_oracle = build_transcript();
            let mut v_lazy = Viewport::new();
            let mut v_oracle = OracleViewport::new();

            let check = |label: &str,
                         vl: &mut Viewport,
                         vo: &mut OracleViewport,
                         tl: &mut Transcript,
                         to: &mut Transcript,
                         w: u16,
                         h: usize| {
                let ll = vl.visible_lines(tl, w, h);
                let lo = vo.visible_lines(to, w, h);
                assert_eq!(ll, lo, "{label} (w={w}, h={h}): visible lines diverged");
                assert_eq!(
                    vl.follow, vo.follow,
                    "{label} (w={w}, h={h}): follow diverged"
                );
            };

            check(
                "initial follow",
                &mut v_lazy,
                &mut v_oracle,
                &mut t_lazy,
                &mut t_oracle,
                width,
                height,
            );

            for &delta in &[-1, -3, -7, -20, 4, -50, 2, 15, -5, 1000, -1000, 3, 5, -2] {
                v_lazy.scroll_lines(delta, &mut t_lazy, width, height);
                v_oracle.scroll_lines(delta, &mut t_oracle, width, height);
                check(
                    &format!("scroll({delta})"),
                    &mut v_lazy,
                    &mut v_oracle,
                    &mut t_lazy,
                    &mut t_oracle,
                    width,
                    height,
                );
            }

            v_lazy.top(&mut t_lazy, width, height);
            v_oracle.top(&mut t_oracle, width, height);
            check(
                "top",
                &mut v_lazy,
                &mut v_oracle,
                &mut t_lazy,
                &mut t_oracle,
                width,
                height,
            );

            v_lazy.scroll_lines(7, &mut t_lazy, width, height);
            v_oracle.scroll_lines(7, &mut t_oracle, width, height);
            check(
                "after top +7",
                &mut v_lazy,
                &mut v_oracle,
                &mut t_lazy,
                &mut t_oracle,
                width,
                height,
            );

            // Toggle thoughts mid-scroll and resize
            t_lazy.toggle_thoughts();
            t_oracle.toggle_thoughts();
            check(
                "toggle thoughts",
                &mut v_lazy,
                &mut v_oracle,
                &mut t_lazy,
                &mut t_oracle,
                width,
                height,
            );
            check(
                "widen resize",
                &mut v_lazy,
                &mut v_oracle,
                &mut t_lazy,
                &mut t_oracle,
                width + 40,
                height,
            );

            v_lazy.bottom(&mut t_lazy, width, height);
            v_oracle.bottom();
            check(
                "bottom",
                &mut v_lazy,
                &mut v_oracle,
                &mut t_lazy,
                &mut t_oracle,
                width,
                height,
            );
        }
    }

    #[test]
    fn test_prepend_frames_preserves_order_dedups_and_rebuilds_indices() {
        let mut t = Transcript::new();
        t.apply_frame(&make_chunk_frame("user_message_chunk", "u2", "tail user"));
        t.apply_frame(&make_chunk_frame(
            "agent_message_chunk",
            "a2",
            "tail assistant",
        ));

        let older = vec![
            make_chunk_frame("user_message_chunk", "u1", "older user"),
            make_chunk_frame("agent_message_chunk", "a1", "older assistant"),
            // Duplicate of already-loaded block u2: must be skipped.
            make_chunk_frame("user_message_chunk", "u2", "duplicate tail user"),
        ];

        let added = t.prepend_frames(&older);
        assert_eq!(added, 2);

        let keys: Vec<BlockKey> = t.blocks.iter().map(|b| b.key.clone()).collect();
        assert_eq!(
            keys,
            vec![
                BlockKey::User("u1".into()),
                BlockKey::Text("a1".into()),
                BlockKey::User("u2".into()),
                BlockKey::Text("a2".into()),
            ]
        );
        for (idx, k) in keys.iter().enumerate() {
            assert_eq!(t.block_indices.get(k), Some(&idx));
        }
        // Tail block text must not be overwritten by duplicate frame.
        assert_eq!(t.blocks[2].text, "tail user");

        // Prepending the same frames again is a no-op.
        assert_eq!(t.prepend_frames(&older), 0);
    }

    #[test]
    fn test_viewport_on_blocks_prepended_preserves_scroll_anchor() {
        let mut t = Transcript::new();
        for i in 10..15 {
            t.apply_frame(&make_chunk_frame(
                "agent_message_chunk",
                &format!("a{i}"),
                &format!("line {i}"),
            ));
        }
        let mut vp = Viewport::new();
        vp.top(&mut t, 80, 3);
        assert!(!vp.follow);
        assert_eq!(vp.anchor, (BlockKey::Text("a10".into()), 0));
        assert!(vp.is_at_top(&mut t, 80, 3));

        let before_lines: Vec<String> = vp
            .visible_lines(&mut t, 80, 3)
            .into_iter()
            .map(|l| l.to_string())
            .collect();

        let older: Vec<Value> = (0..10)
            .map(|i| {
                make_chunk_frame(
                    "agent_message_chunk",
                    &format!("a{i}"),
                    &format!("line {i}"),
                )
            })
            .collect();
        let added = t.prepend_frames(&older);
        assert_eq!(added, 10);
        vp.on_blocks_prepended(added);

        // Scroll anchor stays on a10 (now index 10); viewport does not jump.
        assert_eq!(vp.anchor, (BlockKey::Text("a10".into()), 0));
        assert_eq!(
            t.block_indices.get(&BlockKey::Text("a10".into())),
            Some(&10)
        );
        assert!(!vp.is_at_top(&mut t, 80, 3));
        let after_lines: Vec<String> = vp
            .visible_lines(&mut t, 80, 3)
            .into_iter()
            .map(|l| l.to_string())
            .collect();
        assert_eq!(after_lines, before_lines);

        // Jump to top now shows the oldest block.
        vp.top(&mut t, 80, 3);
        assert_eq!(vp.anchor, (BlockKey::Text("a0".into()), 0));
        assert!(vp.is_at_top(&mut t, 80, 3));
    }

    #[test]
    fn test_to_markdown_with_older_does_not_mutate_transcript() {
        let mut t = Transcript::new();
        t.apply_frame(&make_chunk_frame("user_message_chunk", "u2", "new q"));
        t.apply_frame(&make_chunk_frame("agent_message_chunk", "a2", "new a"));

        let older = vec![
            make_chunk_frame("user_message_chunk", "u1", "old q"),
            make_chunk_frame("agent_message_chunk", "a1", "old a"),
            make_chunk_frame("user_message_chunk", "u2", "dup q"),
        ];
        let md = t.to_markdown_with_older(&older);
        assert_eq!(t.blocks.len(), 2, "must not mutate loaded transcript");
        let old_pos = md.find("old q").unwrap();
        let new_pos = md.find("new q").unwrap();
        assert!(old_pos < new_pos);
        assert!(!md.contains("dup q"));
    }

    #[test]
    fn test_split_tool_call_merges_on_prepend_and_to_markdown_with_older() {
        let older_call = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "tc-split",
                    "title": "shell",
                    "rawInput": {"command": "echo hi"},
                    "_meta": {"goose": {"created": 1700000123}}
                }
            }
        });
        let tail_update = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "tc-split",
                    "status": "completed",
                    "content": [{"type": "content", "content": {"type": "text", "text": "hi"}}]
                }
            }
        });

        let mut t = Transcript::new();
        t.apply_frame(&tail_update);
        assert_eq!(t.blocks.len(), 1);
        assert!(t.blocks[0].title.is_empty());
        assert!(t.blocks[0].input_text.is_empty());
        assert_eq!(t.blocks[0].created, None);
        let rev_before = t.blocks[0].revision;

        // to_markdown_with_older must merge metadata without mutating `self`.
        let md = t.to_markdown_with_older(std::slice::from_ref(&older_call));
        assert!(
            md.contains("shell"),
            "expected tool title in markdown:\n{md}"
        );
        assert!(md.contains("echo hi"), "expected input in markdown:\n{md}");
        assert!(
            md.contains("completed"),
            "expected status in markdown:\n{md}"
        );
        assert!(md.contains("hi"), "expected output in markdown:\n{md}");
        assert_eq!(md.matches("### Tool:").count(), 1);
        assert!(t.blocks[0].title.is_empty(), "must not mutate transcript");

        // prepend_frames merges metadata into existing tool block and bumps revision.
        let added = t.prepend_frames(std::slice::from_ref(&older_call));
        assert_eq!(added, 0);
        assert_eq!(t.blocks.len(), 1);
        assert!(t.blocks[0].title.starts_with("shell"));
        assert!(t.blocks[0].input_text.contains("echo hi"));
        assert_eq!(t.blocks[0].created, Some(1700000123));
        assert!(t.blocks[0].revision > rev_before);

        // tool_kind backfill works via merge_older_tool_metadata as well.
        let mut existing = t.blocks[0].clone();
        existing.tool_kind = None;
        let mut older_blk = existing.clone();
        older_blk.tool_kind = Some("execute".into());
        assert!(merge_older_tool_metadata(&mut existing, older_blk));
        assert_eq!(existing.tool_kind.as_deref(), Some("execute"));
    }

    #[test]
    fn test_prepend_frames_bumps_old_first_block_revision_for_separator() {
        let mut t = Transcript::new();
        t.apply_frame(&make_chunk_frame("agent_message_chunk", "a2", "tail reply"));
        // Prime layout cache while a2 is at index 0 (no leading separator).
        let (lines_before, _) = t.render_block_with_links(0, 80);
        assert!(
            !lines_before[0].to_string().is_empty(),
            "block at index 0 should have no leading separator"
        );
        let rev_before = t.blocks[0].revision;

        let older = vec![make_chunk_frame("user_message_chunk", "u1", "older prompt")];
        let added = t.prepend_frames(&older);
        assert_eq!(added, 1);
        assert!(
            t.blocks[1].revision > rev_before,
            "old first block revision must bump on prepend"
        );

        let (lines_after, _) = t.render_block_with_links(1, 80);
        assert!(
            lines_after[0].to_string().is_empty(),
            "old first block must re-render with leading separator line, got {:?}",
            lines_after
        );
    }
}
