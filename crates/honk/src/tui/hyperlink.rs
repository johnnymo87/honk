//! OSC 8 hyperlink detection and ratatui backend wrapper.
//!
//! Ratatui's `Buffer` / `Cell` has no hyperlink attribute, so `honk` keeps the
//! cell buffer pure plain text + styles (preserving all layout/width math and
//! `TestBackend` assertions) and tracks screen-space hyperlink spans in a
//! side-channel `LinkOverlay` populated during `App::draw`.
//!
//! `HyperlinkBackend<W>` wraps `CrosstermBackend<W>`, mirrors drawn cells in a
//! shadow grid, and diffs `prev_links` vs `next_links` alongside Ratatui's cell
//! updates so link-only changes (such as scrolling identical text or closing a
//! modal overlay) always redraw cleanly without leaving stale hyperlinks behind.
//! Every wrapped segment of the same URL shares a deterministic `id=` parameter
//! so terminals (iTerm2, Neovim `:terminal`, tmux with `terminal-features
//! hyperlinks`, etc.) treat all wrapped rows as a single clickable link.

use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use ratatui::backend::{Backend, ClearType, CrosstermBackend, WindowSize};
use ratatui::buffer::Cell;
use ratatui::layout::{Position, Size};
use unicode_width::UnicodeWidthStr;

/// A URL detected in an unwrapped line before wrapping splits it into rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DetectedUrl {
    pub byte_start: usize,
    pub byte_end: usize,
    pub url: Arc<str>,
}

/// Column range `[col_start, col_end)` within a single rendered transcript row
/// belonging to one URL occurrence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HyperlinkSpan {
    pub col_start: u16,
    pub col_end: u16,
    /// Deterministic ID shared across all wrapped segments of the same URL
    /// occurrence so terminals join wrapped rows into one clickable link.
    pub id: u64,
    /// Exact, unmodified URL text.
    pub url: Arc<str>,
}

/// Per-cell hyperlink identity stored in the frame overlay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkEntry {
    pub id: u64,
    pub url: Arc<str>,
}

/// Frame-sized grid of per-cell hyperlinks populated during `App::draw`.
#[derive(Debug, Default, Clone)]
pub struct FrameLinks {
    width: u16,
    height: u16,
    cells: Vec<Option<LinkEntry>>,
}

impl FrameLinks {
    pub fn reset(&mut self, width: u16, height: u16) {
        self.width = width;
        self.height = height;
        let len = width as usize * height as usize;
        self.cells.clear();
        self.cells.resize(len, None);
    }

    pub fn clear_all(&mut self) {
        self.cells.fill(None);
    }

    pub fn clear_rect(&mut self, rect: ratatui::layout::Rect) {
        let y_end = rect.bottom().min(self.height);
        let x_end = rect.right().min(self.width);
        for y in rect.y.min(self.height)..y_end {
            let row_offset = y as usize * self.width as usize;
            for x in rect.x.min(self.width)..x_end {
                self.cells[row_offset + x as usize] = None;
            }
        }
    }

    pub fn set_row_span(&mut self, y: u16, x_start: u16, x_end: u16, entry: LinkEntry) {
        if y >= self.height || x_start >= x_end {
            return;
        }
        let start = x_start.min(self.width) as usize;
        let end = x_end.min(self.width) as usize;
        let row_offset = y as usize * self.width as usize;
        for x in start..end {
            self.cells[row_offset + x] = Some(entry.clone());
        }
    }

    pub fn get(&self, x: u16, y: u16) -> Option<&LinkEntry> {
        if x >= self.width || y >= self.height {
            return None;
        }
        self.cells[y as usize * self.width as usize + x as usize].as_ref()
    }

    pub fn dimensions(&self) -> (u16, u16) {
        (self.width, self.height)
    }
}

/// Shared handle connecting `App::draw` (writer) and `HyperlinkBackend` (reader).
///
/// Any modal popup rendered over the transcript must clear its covered region
/// via `FrameLinks::clear_rect` or `FrameLinks::clear_all` so underlying
/// transcript hyperlinks do not remain clickable through the popup.
#[derive(Debug, Default, Clone)]
pub struct LinkOverlay {
    inner: Arc<Mutex<FrameLinks>>,
}

impl LinkOverlay {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_mut<R>(&self, f: impl FnOnce(&mut FrameLinks) -> R) -> R {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        f(&mut guard)
    }

    pub fn snapshot(&self) -> FrameLinks {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.clone()
    }
}

/// Deterministic FNV-1a 64-bit hash for a block key or string seed.
pub fn hash_seed(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

/// Deterministic non-zero OSC 8 `id` for one URL occurrence inside a block.
pub fn link_id(block_seed: u64, occurrence: usize, url: &str) -> u64 {
    let mut h = block_seed ^ 0x9e37_79b9_7f4a_7c15;
    for b in (occurrence as u64).to_le_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    for &b in url.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    if h == 0 { 1 } else { h }
}

/// Hard safety guard: never emit control characters inside an OSC 8 URI.
pub fn is_safe_osc8_url(url: &str) -> bool {
    !url.is_empty() && !url.chars().any(char::is_control)
}

fn is_url_terminator(c: char) -> bool {
    c.is_whitespace()
        || c.is_control()
        || matches!(c, '<' | '>' | '"' | '`' | '\\' | '|')
        || ('\u{2500}'..='\u{257F}').contains(&c)
}

/// Scan `text` for bare `http://` and `https://` URLs without modifying them.
///
/// Nested `http://`/`https://` inside a query string (such as Google OAuth
/// `scope=https://...` or `redirect_uri=...`) are consumed as part of the outer
/// URL rather than split into separate links.
///
/// Candidates whose raw run ends with `…` (U+2026) are skipped because they
/// come from display truncation (e.g. `truncate_tool_text`) and would point to
/// a broken prefix. Pipe `|` is treated as a terminator to avoid bleeding
/// across Markdown table cell separators.
pub fn find_urls(text: &str) -> Vec<DetectedUrl> {
    if !text.contains("://") {
        return Vec::new();
    }

    let mut out = Vec::new();
    let mut cursor = 0;

    while cursor < text.len() {
        let rest = &text[cursor..];
        let next_https = rest.find("https://");
        let next_http = rest.find("http://");
        let rel = match (next_https, next_http) {
            (Some(a), Some(b)) => a.min(b),
            (Some(a), None) => a,
            (None, Some(b)) => b,
            (None, None) => break,
        };

        let start = cursor + rel;

        // Require a non-alphanumeric boundary before `http://` / `https://` so
        // tokens like `foohttps://example.com` are not partially linked.
        if start > 0
            && let Some(prev) = text[..start].chars().next_back()
            && prev.is_ascii_alphanumeric()
        {
            cursor = start + 4;
            continue;
        }

        let mut raw_end = start;
        for (offset, ch) in text[start..].char_indices() {
            if is_url_terminator(ch) {
                break;
            }
            raw_end = start + offset + ch.len_utf8();
        }

        // Skip URLs that were visibly truncated with an ellipsis (e.g. tool output
        // capped at 200 chars by `truncate_tool_text`) rather than emitting a broken link.
        if text[start..raw_end].ends_with('…') {
            cursor = raw_end;
            continue;
        }

        let mut end = raw_end;
        loop {
            let slice = &text[start..end];
            let Some(last) = slice.chars().next_back() else {
                break;
            };
            let trim = match last {
                '.' | ',' | ';' | ':' | '!' | '?' | '\'' => true,
                ')' => slice.matches(')').count() > slice.matches('(').count(),
                ']' => slice.matches(']').count() > slice.matches('[').count(),
                '}' => slice.matches('}').count() > slice.matches('{').count(),
                _ => false,
            };
            if trim {
                end -= last.len_utf8();
            } else {
                break;
            }
        }

        let candidate = &text[start..end];
        let valid = is_safe_osc8_url(candidate)
            && url::Url::parse(candidate)
                .map(|u| matches!(u.scheme(), "http" | "https") && u.host().is_some())
                .unwrap_or(false);

        if valid {
            out.push(DetectedUrl {
                byte_start: start,
                byte_end: end,
                url: Arc::from(candidate),
            });
            cursor = raw_end.max(end);
        } else {
            cursor = start + 4;
        }
    }

    out
}

/// Whether OSC 8 hyperlinks should be emitted in the current environment.
pub fn osc8_enabled_from_env() -> bool {
    if std::env::var_os("NO_HYPERLINKS").is_some() {
        return false;
    }
    !matches!(std::env::var("TERM"), Ok(term) if term == "dumb")
}

/// Ratatui `Backend` wrapper that emits OSC 8 hyperlinks from a shared
/// `LinkOverlay` while delegating all ANSI styling and terminal control to
/// `CrosstermBackend<W>`.
pub struct HyperlinkBackend<W: Write> {
    inner: CrosstermBackend<W>,
    overlay: LinkOverlay,
    enabled: bool,
    shadow_width: u16,
    shadow_height: u16,
    shadow_cells: Vec<Cell>,
    shadow_skip: Vec<bool>,
    prev_links: Vec<Option<LinkEntry>>,
    fixed_size: Option<Size>,
}

impl<W: Write> HyperlinkBackend<W> {
    pub fn new(writer: W, overlay: LinkOverlay) -> Self {
        Self::with_enabled(writer, overlay, osc8_enabled_from_env())
    }

    pub fn with_enabled(writer: W, overlay: LinkOverlay, enabled: bool) -> Self {
        Self {
            inner: CrosstermBackend::new(writer),
            overlay,
            enabled,
            shadow_width: 0,
            shadow_height: 0,
            shadow_cells: Vec::new(),
            shadow_skip: Vec::new(),
            prev_links: Vec::new(),
            fixed_size: None,
        }
    }

    /// Construct a backend with a fixed terminal size for deterministic tests
    /// that write into an in-memory buffer without a TTY.
    pub fn with_fixed_size(writer: W, overlay: LinkOverlay, size: Size, enabled: bool) -> Self {
        let mut backend = Self::with_enabled(writer, overlay, enabled);
        backend.fixed_size = Some(size);
        backend
    }

    fn reset_shadow(&mut self, width: u16, height: u16) {
        self.shadow_width = width;
        self.shadow_height = height;
        let len = width as usize * height as usize;
        self.shadow_cells.clear();
        self.shadow_cells.resize(len, Cell::default());
        self.shadow_skip.clear();
        self.shadow_skip.resize(len, false);
        self.prev_links.clear();
        self.prev_links.resize(len, None);
    }

    fn clear_shadow(&mut self) {
        for cell in &mut self.shadow_cells {
            *cell = Cell::default();
        }
        self.shadow_skip.fill(false);
        self.prev_links.fill(None);
    }
}

impl<W: Write> Write for HyperlinkBackend<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        std::io::Write::write(&mut self.inner, buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        std::io::Write::flush(&mut self.inner)
    }
}

impl<W: Write> Backend for HyperlinkBackend<W> {
    type Error = io::Error;

    fn draw<'a, I>(&mut self, content: I) -> io::Result<()>
    where
        I: Iterator<Item = (u16, u16, &'a Cell)>,
    {
        if !self.enabled {
            return self.inner.draw(content);
        }

        let next = self.overlay.snapshot();
        let (w, h) = next.dimensions();
        if w == 0 || h == 0 {
            return self.inner.draw(content);
        }

        if (w, h) != (self.shadow_width, self.shadow_height) {
            self.reset_shadow(w, h);
        }

        let total = w as usize * h as usize;
        let mut dirty = vec![false; total];
        let mut out_of_bounds: Vec<(u16, u16, Cell)> = Vec::new();

        for (x, y, cell) in content {
            if x >= w || y >= h {
                out_of_bounds.push((x, y, cell.clone()));
                continue;
            }
            let idx = y as usize * w as usize + x as usize;
            self.shadow_cells[idx] = cell.clone();
            self.shadow_skip[idx] = false;
            dirty[idx] = true;

            let sym_w = UnicodeWidthStr::width(cell.symbol());
            if sym_w > 1 {
                for dx in 1..sym_w {
                    let nx = x as usize + dx;
                    if nx < w as usize {
                        let nidx = y as usize * w as usize + nx;
                        self.shadow_skip[nidx] = true;
                    }
                }
            }
        }

        for idx in 0..total {
            if self.prev_links[idx] != next.cells[idx] {
                dirty[idx] = true;
                // If a trailing wide-char continuation cell changed link state,
                // redraw its leading cell so the wide glyph carries the new link.
                if self.shadow_skip[idx] {
                    let row_start = (idx / w as usize) * w as usize;
                    let mut lead = idx;
                    while lead > row_start && self.shadow_skip[lead] {
                        lead -= 1;
                    }
                    dirty[lead] = true;
                }
            }
        }

        // Emit dirty cells in row-major order, grouping contiguous runs on the
        // same row that share the same Option<LinkEntry>.
        let mut run_coords: Vec<(u16, u16)> = Vec::new();
        for y in 0..h {
            let row_offset = y as usize * w as usize;
            let mut x = 0u16;
            while x < w {
                let idx = row_offset + x as usize;
                if !dirty[idx] || self.shadow_skip[idx] {
                    x += 1;
                    continue;
                }

                let link = next.cells[idx].as_ref();
                run_coords.clear();

                let mut cur_x = x;
                while cur_x < w {
                    let cidx = row_offset + cur_x as usize;
                    if !dirty[cidx] {
                        break;
                    }
                    if self.shadow_skip[cidx] {
                        cur_x += 1;
                        continue;
                    }
                    if next.cells[cidx].as_ref() != link {
                        break;
                    }
                    run_coords.push((cur_x, y));
                    let step = UnicodeWidthStr::width(self.shadow_cells[cidx].symbol()).max(1);
                    cur_x = cur_x.saturating_add(step as u16);
                }

                if !run_coords.is_empty() {
                    let emit_link = link.filter(|e| is_safe_osc8_url(&e.url));
                    if let Some(entry) = emit_link {
                        write!(
                            self.inner,
                            "\x1b]8;id=honk{:x};{}\x1b\\",
                            entry.id, entry.url
                        )?;
                    }
                    let shadow = &self.shadow_cells;
                    let width = w as usize;
                    self.inner.draw(
                        run_coords
                            .iter()
                            .map(|&(rx, ry)| (rx, ry, &shadow[ry as usize * width + rx as usize])),
                    )?;
                    if emit_link.is_some() {
                        std::io::Write::write_all(&mut self.inner, b"\x1b]8;;\x1b\\")?;
                    }
                }

                x = cur_x;
            }
        }

        if !out_of_bounds.is_empty() {
            self.inner
                .draw(out_of_bounds.iter().map(|(x, y, c)| (*x, *y, c)))?;
        }

        self.prev_links = next.cells;
        Ok(())
    }

    fn hide_cursor(&mut self) -> io::Result<()> {
        self.inner.hide_cursor()
    }

    fn show_cursor(&mut self) -> io::Result<()> {
        self.inner.show_cursor()
    }

    fn get_cursor_position(&mut self) -> io::Result<Position> {
        self.inner.get_cursor_position()
    }

    fn set_cursor_position<P: Into<Position>>(&mut self, position: P) -> io::Result<()> {
        self.inner.set_cursor_position(position)
    }

    fn clear(&mut self) -> io::Result<()> {
        self.clear_shadow();
        self.inner.clear()
    }

    fn clear_region(&mut self, clear_type: ClearType) -> io::Result<()> {
        if matches!(clear_type, ClearType::All) {
            self.clear_shadow();
        }
        self.inner.clear_region(clear_type)
    }

    fn append_lines(&mut self, n: u16) -> io::Result<()> {
        self.inner.append_lines(n)
    }

    fn size(&self) -> io::Result<Size> {
        if let Some(s) = self.fixed_size {
            return Ok(s);
        }
        self.inner.size()
    }

    fn window_size(&mut self) -> io::Result<WindowSize> {
        if let Some(s) = self.fixed_size {
            return Ok(WindowSize {
                columns_rows: s,
                pixels: Size::default(),
            });
        }
        self.inner.window_size()
    }

    fn flush(&mut self) -> io::Result<()> {
        Backend::flush(&mut self.inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::Terminal;
    use ratatui::layout::Rect;
    use ratatui::text::Line;

    #[derive(Clone, Default)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    impl SharedBuf {
        fn take_string(&self) -> String {
            let mut guard = self.0.lock().unwrap();
            let s = String::from_utf8(guard.clone()).unwrap();
            guard.clear();
            s
        }
    }

    impl Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    const OAUTH_URL: &str = "https://accounts.google.com/o/oauth2/auth?access_type=offline&client_id=1234567890-abcdefghijklmnopqrstuvwxyz.apps.googleusercontent.com&redirect_uri=http%3A%2F%2Flocalhost%3A8085%2F&response_type=code&scope=https%3A%2F%2Fwww.googleapis.com%2Fauth%2Fgmail.readonly%20https%3A%2F%2Fwww.googleapis.com%2Fauth%2Fcalendar.readonly+https://www.googleapis.com/auth/drive.metadata.readonly&state=abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890&prompt=consent&login_hint=user%40example.com&include_granted_scopes=true&extra_param_padding=0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";

    #[test]
    fn find_urls_detects_long_oauth_url_with_nested_scheme_unmodified() {
        let urls = find_urls(OAUTH_URL);
        assert_eq!(urls.len(), 1);
        assert_eq!(urls[0].byte_start, 0);
        assert_eq!(urls[0].byte_end, OAUTH_URL.len());
        assert_eq!(urls[0].url.as_ref(), OAUTH_URL);
    }

    #[test]
    fn find_urls_trims_punctuation_and_preserves_balanced_parens() {
        let s = "See (https://en.wikipedia.org/wiki/Rust_(programming_language)). Also <http://localhost:8085/cb?a=1&b=2>, `https://example.com/x`!";
        let urls = find_urls(s);
        let found: Vec<&str> = urls.iter().map(|u| u.url.as_ref()).collect();
        assert_eq!(
            found,
            vec![
                "https://en.wikipedia.org/wiki/Rust_(programming_language)",
                "http://localhost:8085/cb?a=1&b=2",
                "https://example.com/x",
            ]
        );
    }

    #[test]
    fn find_urls_stops_at_box_drawing_and_rejects_invalid_or_embedded() {
        let s = "│https://example.com/a│ foohttps://nope.example https:// https://...";
        let urls = find_urls(s);
        let found: Vec<&str> = urls.iter().map(|u| u.url.as_ref()).collect();
        assert_eq!(found, vec!["https://example.com/a"]);
    }

    #[test]
    fn backend_emits_osc8_and_clears_stale_links_when_text_unchanged() {
        let overlay = LinkOverlay::new();
        let buf = SharedBuf::default();
        let backend =
            HyperlinkBackend::with_fixed_size(buf.clone(), overlay.clone(), Size::new(20, 4), true);
        let mut terminal = Terminal::new(backend).unwrap();

        // Frame 1: draw text with link on cols 2..12 of row 0.
        terminal
            .draw(|f| {
                overlay.with_mut(|fl| {
                    fl.reset(20, 4);
                    fl.set_row_span(
                        0,
                        2,
                        12,
                        LinkEntry {
                            id: 0xdeadbeef,
                            url: Arc::from("https://example.com/one"),
                        },
                    );
                });
                f.render_widget(Line::raw("  https://ex"), Rect::new(0, 0, 20, 1));
            })
            .unwrap();

        let out1 = buf.take_string();
        assert!(
            out1.contains("\x1b]8;id=honkdeadbeef;https://example.com/one\x1b\\"),
            "missing OSC 8 open: {out1:?}"
        );
        assert!(
            out1.contains("\x1b]8;;\x1b\\"),
            "missing OSC 8 close: {out1:?}"
        );

        // Frame 2: exact same text & link -> no OSC 8 re-emitted.
        terminal
            .draw(|f| {
                overlay.with_mut(|fl| {
                    fl.reset(20, 4);
                    fl.set_row_span(
                        0,
                        2,
                        12,
                        LinkEntry {
                            id: 0xdeadbeef,
                            url: Arc::from("https://example.com/one"),
                        },
                    );
                });
                f.render_widget(Line::raw("  https://ex"), Rect::new(0, 0, 20, 1));
            })
            .unwrap();
        let out2 = buf.take_string();
        assert!(
            !out2.contains("\x1b]8;"),
            "unchanged link should not re-emit OSC 8: {out2:?}"
        );

        // Frame 3: exact same text, but link REMOVED -> must redraw cells without OSC 8.
        terminal
            .draw(|f| {
                overlay.with_mut(|fl| fl.reset(20, 4));
                f.render_widget(Line::raw("  https://ex"), Rect::new(0, 0, 20, 1));
            })
            .unwrap();
        let out3 = buf.take_string();
        assert!(
            out3.contains("https://ex"),
            "removed link must redraw underlying text to clear terminal link attribute: {out3:?}"
        );
        assert!(
            !out3.contains("\x1b]8;id="),
            "removed link must not emit OSC 8 open: {out3:?}"
        );
    }

    #[test]
    fn backend_disabled_emits_zero_osc8() {
        let overlay = LinkOverlay::new();
        let buf = SharedBuf::default();
        let backend = HyperlinkBackend::with_fixed_size(
            buf.clone(),
            overlay.clone(),
            Size::new(20, 4),
            false,
        );
        let mut terminal = Terminal::new(backend).unwrap();

        terminal
            .draw(|f| {
                overlay.with_mut(|fl| {
                    fl.reset(20, 4);
                    fl.set_row_span(
                        0,
                        0,
                        10,
                        LinkEntry {
                            id: 1,
                            url: Arc::from("https://example.com"),
                        },
                    );
                });
                f.render_widget(Line::raw("https://ex"), Rect::new(0, 0, 20, 1));
            })
            .unwrap();

        let out = buf.take_string();
        assert!(
            !out.contains("\x1b]8;"),
            "disabled backend emitted OSC 8: {out:?}"
        );
    }
}
