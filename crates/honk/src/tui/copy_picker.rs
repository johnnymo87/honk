//! Modal picker for copying/opening URLs (`zU` / `:urls`) and copying code blocks (`zC` / `:codes`).
//!
//! Uses Vim-native navigation by default (`j`/`k`/`↑`/`↓`, `Enter` copies, `o` opens URL,
//! `q`/`Esc` closes) with `/` entering filter mode so `o` never collides with filter typing.

use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Widget};
use unicode_width::UnicodeWidthStr;

use crate::tui::clipboard::truncate_preview;
use crate::tui::model_picker::is_subsequence;

/// A URL extracted from the transcript (newest-first, deduplicated).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UrlItem {
    pub url: String,
    pub context: String,
    pub source: &'static str,
}

/// A code block extracted from the transcript (newest-first).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodeItem {
    pub code: String,
    pub lang: String,
    pub preview: String,
    pub line_count: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CopyPickerKind {
    Urls(Vec<UrlItem>),
    Codes(Vec<CodeItem>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CopyPickerOutcome {
    Stay,
    Close,
    Copy { text: String, label: String },
    OpenUrl(String),
}

pub struct CopyPicker {
    pub kind: CopyPickerKind,
    pub can_open: bool,
    pub query: String,
    pub filtering: bool,
    /// Indices into the underlying `Vec<UrlItem>` or `Vec<CodeItem>`.
    pub filtered: Vec<usize>,
    pub selected: Option<usize>,
    pub scroll_offset: usize,
}

impl CopyPicker {
    pub fn urls(items: Vec<UrlItem>, can_open: bool) -> Self {
        let mut p = Self {
            kind: CopyPickerKind::Urls(items),
            can_open,
            query: String::new(),
            filtering: false,
            filtered: Vec::new(),
            selected: None,
            scroll_offset: 0,
        };
        p.recompute();
        p
    }

    pub fn codes(items: Vec<CodeItem>) -> Self {
        let mut p = Self {
            kind: CopyPickerKind::Codes(items),
            can_open: false,
            query: String::new(),
            filtering: false,
            filtered: Vec::new(),
            selected: None,
            scroll_offset: 0,
        };
        p.recompute();
        p
    }

    pub fn is_urls(&self) -> bool {
        matches!(self.kind, CopyPickerKind::Urls(_))
    }

    pub fn recompute(&mut self) {
        let prev_orig = self.selected.and_then(|s| self.filtered.get(s).copied());

        self.filtered.clear();
        match &self.kind {
            CopyPickerKind::Urls(items) => {
                for (i, item) in items.iter().enumerate() {
                    if self.query.is_empty()
                        || is_subsequence(&self.query, &item.url)
                        || is_subsequence(&self.query, &item.context)
                    {
                        self.filtered.push(i);
                    }
                }
            }
            CopyPickerKind::Codes(items) => {
                for (i, item) in items.iter().enumerate() {
                    if self.query.is_empty()
                        || is_subsequence(&self.query, &item.lang)
                        || is_subsequence(&self.query, &item.code)
                    {
                        self.filtered.push(i);
                    }
                }
            }
        }

        if self.filtered.is_empty() {
            self.selected = None;
            self.scroll_offset = 0;
        } else if let Some(orig) = prev_orig
            && let Some(pos) = self.filtered.iter().position(|&idx| idx == orig)
        {
            self.selected = Some(pos);
        } else {
            self.selected = Some(0);
            self.scroll_offset = 0;
        }
    }

    pub fn move_selection(&mut self, delta: isize) {
        let len = self.filtered.len();
        if len == 0 {
            self.selected = None;
            return;
        }
        let cur = self.selected.unwrap_or(0) as isize;
        let next = (cur + delta).rem_euclid(len as isize) as usize;
        self.selected = Some(next);
    }

    fn selected_copy_outcome(&self) -> CopyPickerOutcome {
        let Some(pos) = self.selected else {
            return CopyPickerOutcome::Stay;
        };
        let Some(&idx) = self.filtered.get(pos) else {
            return CopyPickerOutcome::Stay;
        };
        match &self.kind {
            CopyPickerKind::Urls(items) => {
                let item = &items[idx];
                CopyPickerOutcome::Copy {
                    text: item.url.clone(),
                    label: truncate_preview(&item.url, 60),
                }
            }
            CopyPickerKind::Codes(items) => {
                let item = &items[idx];
                let lang_tag = if item.lang.is_empty() {
                    String::new()
                } else {
                    format!(" {}", item.lang)
                };
                let label = format!(
                    "code block ({}{}): {}",
                    if item.line_count == 1 {
                        "1 line".to_string()
                    } else {
                        format!("{} lines", item.line_count)
                    },
                    lang_tag,
                    truncate_preview(&item.preview, 40)
                );
                CopyPickerOutcome::Copy {
                    text: item.code.clone(),
                    label,
                }
            }
        }
    }

    fn selected_open_outcome(&self) -> CopyPickerOutcome {
        let CopyPickerKind::Urls(items) = &self.kind else {
            return CopyPickerOutcome::Stay;
        };
        let Some(pos) = self.selected else {
            return CopyPickerOutcome::Stay;
        };
        let Some(&idx) = self.filtered.get(pos) else {
            return CopyPickerOutcome::Stay;
        };
        CopyPickerOutcome::OpenUrl(items[idx].url.clone())
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> CopyPickerOutcome {
        if key.kind == KeyEventKind::Release {
            return CopyPickerOutcome::Stay;
        }

        // Ctrl-C always closes.
        if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
            return CopyPickerOutcome::Close;
        }

        // Arrow keys and Ctrl-n / Ctrl-p work in both modes.
        match (key.code, key.modifiers) {
            (KeyCode::Up, _) | (KeyCode::Char('p'), KeyModifiers::CONTROL) => {
                self.move_selection(-1);
                return CopyPickerOutcome::Stay;
            }
            (KeyCode::Down, _) | (KeyCode::Char('n'), KeyModifiers::CONTROL) => {
                self.move_selection(1);
                return CopyPickerOutcome::Stay;
            }
            (KeyCode::Enter, _) => {
                return self.selected_copy_outcome();
            }
            _ => {}
        }

        if self.filtering {
            match key.code {
                KeyCode::Esc => {
                    self.filtering = false;
                    CopyPickerOutcome::Stay
                }
                KeyCode::Backspace => {
                    self.query.pop();
                    self.recompute();
                    CopyPickerOutcome::Stay
                }
                KeyCode::Char(c) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                    self.query.push(c);
                    self.recompute();
                    CopyPickerOutcome::Stay
                }
                _ => CopyPickerOutcome::Stay,
            }
        } else {
            match key.code {
                KeyCode::Esc | KeyCode::Char('q') => CopyPickerOutcome::Close,
                KeyCode::Char('j') if key.modifiers.is_empty() => {
                    self.move_selection(1);
                    CopyPickerOutcome::Stay
                }
                KeyCode::Char('k') if key.modifiers.is_empty() => {
                    self.move_selection(-1);
                    CopyPickerOutcome::Stay
                }
                KeyCode::Char('o') if key.modifiers.is_empty() && self.is_urls() => {
                    self.selected_open_outcome()
                }
                KeyCode::Char('/') if key.modifiers.is_empty() => {
                    self.filtering = true;
                    CopyPickerOutcome::Stay
                }
                KeyCode::Backspace if !self.query.is_empty() => {
                    self.query.pop();
                    self.recompute();
                    CopyPickerOutcome::Stay
                }
                _ => CopyPickerOutcome::Stay,
            }
        }
    }

    pub fn popup_rect(area: Rect) -> Rect {
        let width = area.width.clamp(30, 90).min(area.width);
        let height = area.height.clamp(10, 22).min(area.height);
        let x = area.x + area.width.saturating_sub(width) / 2;
        let y = area.y + area.height.saturating_sub(height) / 2;
        Rect::new(x, y, width, height)
    }

    pub fn cursor_position(&self, area: Rect) -> Option<(u16, u16)> {
        if !self.filtering {
            return None;
        }
        let popup = Self::popup_rect(area);
        if popup.width < 6 || popup.height < 6 {
            return None;
        }
        let x = (popup.x + 1 + 2 + self.query.width() as u16).min(popup.right().saturating_sub(2));
        let y = popup.y + 1;
        Some((x, y))
    }

    pub fn render(&mut self, area: Rect, buf: &mut Buffer) {
        let popup = Self::popup_rect(area);
        if popup.width < 10 || popup.height < 6 {
            return;
        }

        Clear.render(popup, buf);

        let title = if self.is_urls() && self.can_open {
            " Copy / Open URL "
        } else if self.is_urls() {
            " Copy URL "
        } else {
            " Copy Code Block "
        };
        let footer = if self.filtering {
            " Enter: copy · ↑/↓: move · Esc: stop filter "
        } else if self.is_urls() && self.can_open {
            " Enter: copy · o: open · j/k: move · /: filter · q/Esc: close "
        } else {
            " Enter: copy · j/k: move · /: filter · q/Esc: close "
        };

        let block = Block::default()
            .borders(Borders::ALL)
            .title(title)
            .title_bottom(Line::from(Span::styled(
                footer,
                Style::default().fg(Color::DarkGray),
            )));
        let inner = block.inner(popup);
        block.render(popup, buf);

        if inner.width == 0 || inner.height < 3 {
            return;
        }

        // Row 0: filter bar
        let filter_line = if self.filtering || !self.query.is_empty() {
            Line::from(vec![
                Span::styled("/ ", Style::default().fg(Color::Cyan)),
                Span::raw(&self.query),
            ])
        } else {
            Line::from(Span::styled(
                "/ to filter…",
                Style::default().fg(Color::DarkGray),
            ))
        };
        buf.set_line(inner.x, inner.y, &filter_line, inner.width);

        // Separator at row 1
        let sep = "─".repeat(inner.width as usize);
        buf.set_line(
            inner.x,
            inner.y + 1,
            &Line::from(Span::styled(
                sep.clone(),
                Style::default().fg(Color::DarkGray),
            )),
            inner.width,
        );

        let body_height = inner.height.saturating_sub(2) as usize;
        // Reserve up to 4 rows at the bottom for preview (1 sep + 3 preview lines) if tall enough.
        let (list_height, preview_height) = if body_height >= 8 {
            (body_height - 4, 3)
        } else {
            (body_height, 0)
        };

        // Keep selection inside scroll window
        if let Some(sel) = self.selected {
            if sel < self.scroll_offset {
                self.scroll_offset = sel;
            } else if list_height > 0 && sel >= self.scroll_offset + list_height {
                self.scroll_offset = sel + 1 - list_height;
            }
        }

        let list_y = inner.y + 2;
        if self.filtered.is_empty() {
            buf.set_line(
                inner.x,
                list_y,
                &Line::from(Span::styled(
                    "  (no matches)",
                    Style::default().fg(Color::DarkGray),
                )),
                inner.width,
            );
        } else {
            for row_idx in 0..list_height {
                let pos = self.scroll_offset + row_idx;
                let Some(&orig_idx) = self.filtered.get(pos) else {
                    break;
                };
                let is_sel = self.selected == Some(pos);
                let style = if is_sel {
                    Style::default()
                        .bg(Color::DarkGray)
                        .fg(Color::White)
                        .add_modifier(Modifier::BOLD)
                } else {
                    Style::default()
                };
                let prefix = if is_sel { "▸ " } else { "  " };
                let max_text = (inner.width as usize).saturating_sub(4);

                let text = match &self.kind {
                    CopyPickerKind::Urls(items) => {
                        let item = &items[orig_idx];
                        truncate_preview(&item.url, max_text)
                    }
                    CopyPickerKind::Codes(items) => {
                        let item = &items[orig_idx];
                        let meta = if item.lang.is_empty() {
                            format!("[{}L] ", item.line_count)
                        } else {
                            format!("[{}, {}L] ", item.lang, item.line_count)
                        };
                        let combined = format!("{meta}{}", item.preview);
                        truncate_preview(&combined, max_text)
                    }
                };

                let y = list_y + row_idx as u16;
                // Fill row background when selected
                if is_sel {
                    for x in inner.x..inner.right() {
                        buf[(x, y)].set_style(style);
                    }
                }
                buf.set_line(
                    inner.x,
                    y,
                    &Line::from(Span::styled(format!("{prefix}{text}"), style)),
                    inner.width,
                );
            }
        }

        // Bottom preview pane
        if preview_height > 0 {
            let preview_sep_y = list_y + list_height as u16;
            buf.set_line(
                inner.x,
                preview_sep_y,
                &Line::from(Span::styled(sep, Style::default().fg(Color::DarkGray))),
                inner.width,
            );
            if let Some(pos) = self.selected
                && let Some(&orig_idx) = self.filtered.get(pos)
            {
                let max_w = inner.width as usize;
                let preview_lines: Vec<String> = match &self.kind {
                    CopyPickerKind::Urls(items) => {
                        let item = &items[orig_idx];
                        // Wrap the full URL across up to `preview_height` rows so long URLs are readable.
                        wrap_chars(&item.url, max_w, preview_height)
                    }
                    CopyPickerKind::Codes(items) => {
                        let item = &items[orig_idx];
                        item.code
                            .lines()
                            .take(preview_height)
                            .map(|l| truncate_preview(l, max_w.saturating_sub(1)))
                            .collect()
                    }
                };
                for (i, line) in preview_lines.into_iter().enumerate() {
                    buf.set_line(
                        inner.x,
                        preview_sep_y + 1 + i as u16,
                        &Line::from(Span::styled(line, Style::default().fg(Color::Gray))),
                        inner.width,
                    );
                }
            }
        }
    }
}

fn wrap_chars(s: &str, width: usize, max_lines: usize) -> Vec<String> {
    if width == 0 || max_lines == 0 {
        return Vec::new();
    }
    let chars: Vec<char> = s.chars().collect();
    let mut out = Vec::new();
    let mut idx = 0;
    while idx < chars.len() && out.len() < max_lines {
        let end = (idx + width).min(chars.len());
        let mut chunk: String = chars[idx..end].iter().collect();
        if out.len() + 1 == max_lines && end < chars.len() && width > 1 {
            chunk.pop();
            chunk.push('…');
        }
        out.push(chunk);
        idx = end;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_urls() -> Vec<UrlItem> {
        vec![
            UrlItem {
                url: "https://accounts.google.com/o/oauth2/auth?client_id=123".into(),
                context: "Sign in: https://accounts.google.com/o/oauth2/auth?client_id=123".into(),
                source: "assistant",
            },
            UrlItem {
                url: "https://github.com/johnnymo87/honk/pull/86".into(),
                context: "PR https://github.com/johnnymo87/honk/pull/86".into(),
                source: "assistant",
            },
        ]
    }

    #[test]
    fn url_picker_nav_copy_open_and_filter() {
        let mut picker = CopyPicker::urls(sample_urls(), true);
        assert_eq!(picker.selected, Some(0));

        // `o` opens first URL directly in normal mode.
        assert_eq!(
            picker.handle_key(KeyEvent::new(KeyCode::Char('o'), KeyModifiers::NONE)),
            CopyPickerOutcome::OpenUrl(
                "https://accounts.google.com/o/oauth2/auth?client_id=123".into()
            )
        );

        // `j` moves down to second URL, `Enter` copies it.
        assert_eq!(
            picker.handle_key(KeyEvent::new(KeyCode::Char('j'), KeyModifiers::NONE)),
            CopyPickerOutcome::Stay
        );
        assert_eq!(picker.selected, Some(1));
        assert_eq!(
            picker.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
            CopyPickerOutcome::Copy {
                text: "https://github.com/johnnymo87/honk/pull/86".into(),
                label: "https://github.com/johnnymo87/honk/pull/86".into(),
            }
        );

        // `/` enters filter mode; typing `oauth` filters to item 0 (note `o` types into filter!).
        picker.handle_key(KeyEvent::new(KeyCode::Char('/'), KeyModifiers::NONE));
        assert!(picker.filtering);
        for c in "oauth".chars() {
            let outcome = picker.handle_key(KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE));
            assert_eq!(outcome, CopyPickerOutcome::Stay);
        }
        assert_eq!(picker.filtered, vec![0]);
        // `Esc` leaves filter mode without closing picker.
        assert_eq!(
            picker.handle_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE)),
            CopyPickerOutcome::Stay
        );
        assert!(!picker.filtering);
        // Second `Esc` closes picker.
        assert_eq!(
            picker.handle_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE)),
            CopyPickerOutcome::Close
        );
    }

    #[test]
    fn code_picker_ignores_o_and_copies_on_enter() {
        let mut picker = CopyPicker::codes(vec![CodeItem {
            code: "cargo test --workspace".into(),
            lang: "bash".into(),
            preview: "cargo test --workspace".into(),
            line_count: 1,
        }]);
        assert_eq!(
            picker.handle_key(KeyEvent::new(KeyCode::Char('o'), KeyModifiers::NONE)),
            CopyPickerOutcome::Stay
        );
        assert_eq!(
            picker.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
            CopyPickerOutcome::Copy {
                text: "cargo test --workspace".into(),
                label: "code block (1 line bash): cargo test --workspace".into(),
            }
        );
    }
}
