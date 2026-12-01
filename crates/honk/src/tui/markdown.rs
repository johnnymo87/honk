//! Width-aware Markdown rendering for the TUI transcript.
//!
//! Uses `tui-markdown`'s `Options::table_width` to fit GFM tables within the
//! available pane width (shrinking the widest columns first and wrapping cell
//! content inside intact Unicode box borders). When the available width is too
//! narrow for even minimal boxed columns — or if a rendered box line still
//! overflows `width` — those tables fall back to a non-boxed bulleted
//! key-value list rendered cell-by-cell so borders never wrap onto the next
//! line and cell content never cross-contaminates across columns.

use std::ops::Range;

use pulldown_cmark::{Event, Options as MdOptions, Parser, Tag, TagEnd};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use unicode_width::UnicodeWidthStr;

/// Minimum readable content width per column when deciding whether a boxed
/// table still makes sense at the current pane width. Columns whose natural
/// width is narrower (e.g. a 1-char `#` column) only require their natural
/// width; columns containing wide graphemes (CJK/emoji) require at least their
/// widest single grapheme.
pub const MIN_TABLE_COL_WIDTH: usize = 4;

/// Render Markdown into owned ratatui lines, fitting any GFM tables to `width`.
pub fn render_markdown(md: &str, width: u16) -> Vec<Line<'static>> {
    let options = tui_markdown::Options::default().table_width(width);
    if !md.contains('|') {
        return to_owned_lines(tui_markdown::from_str_with_options(md, &options).lines);
    }

    let tables = parse_tables(md);
    if tables.is_empty() {
        return to_owned_lines(tui_markdown::from_str_with_options(md, &options).lines);
    }

    let mut force_fallback: Vec<bool> = tables
        .iter()
        .map(|t| {
            let avail = usize::from(width).saturating_sub(t.enclosing_prefix_width);
            t.min_boxed_width() > avail
        })
        .collect();

    let lines = render_with_fallbacks(md, &tables, &force_fallback, width, &options);

    // Post-render backstop: if any surviving boxed table still produced a
    // border/row line wider than `width` (for example due to nested list
    // prefix math), force those tables to the list fallback and re-render once.
    if width > 0
        && force_fallback.iter().any(|&f| !f)
        && mark_overflowing_boxed_tables(&lines, width, &mut force_fallback)
    {
        return render_with_fallbacks(md, &tables, &force_fallback, width, &options);
    }

    lines
}

fn to_owned_lines(lines: Vec<Line<'_>>) -> Vec<Line<'static>> {
    lines.into_iter().map(to_owned_line).collect()
}

fn to_owned_line(line: Line<'_>) -> Line<'static> {
    // Merge any line-level style (e.g. tui-markdown H1's `on_cyan().bold().underlined()`)
    // into the text spans rather than keeping it on `Line::style`, so per-row `Line` widget
    // rendering does not paint background/underline across blank trailing columns.
    let line_style = line.style;
    let spans: Vec<Span<'static>> = line
        .spans
        .into_iter()
        .map(|s| Span::styled(s.content.into_owned(), line_style.patch(s.style)))
        .collect();
    let mut owned = Line::from(spans);
    if let Some(a) = line.alignment {
        owned = owned.alignment(a);
    }
    owned
}

/// Exact `pulldown-cmark` options used by `tui-markdown`.
fn tui_markdown_parse_options() -> MdOptions {
    let mut opts = MdOptions::empty();
    opts.insert(MdOptions::ENABLE_STRIKETHROUGH);
    opts.insert(MdOptions::ENABLE_TASKLISTS);
    opts.insert(MdOptions::ENABLE_HEADING_ATTRIBUTES);
    opts.insert(MdOptions::ENABLE_YAML_STYLE_METADATA_BLOCKS);
    opts.insert(MdOptions::ENABLE_SUPERSCRIPT);
    opts.insert(MdOptions::ENABLE_SUBSCRIPT);
    opts.insert(MdOptions::ENABLE_MATH);
    opts.insert(MdOptions::ENABLE_FOOTNOTES);
    opts.insert(MdOptions::ENABLE_DEFINITION_LIST);
    opts.insert(MdOptions::ENABLE_GFM);
    opts.insert(MdOptions::ENABLE_TABLES);
    opts
}

#[derive(Default)]
struct CellInfo {
    plain: String,
    natural_width: usize,
    min_grapheme: usize,
    raw_md: String,
}

impl CellInfo {
    fn push_text(&mut self, text: &str) {
        self.plain.push_str(text);
        self.natural_width += UnicodeWidthStr::width(text);
        self.update_min_grapheme(text);
    }

    fn push_link_dest(&mut self, dest: &str) {
        if !dest.is_empty() {
            // tui-markdown appends " (<dest>)" when link text differs from dest.
            self.natural_width += 3 + UnicodeWidthStr::width(dest);
            self.update_min_grapheme(dest);
        }
    }

    fn update_min_grapheme(&mut self, text: &str) {
        for g in Span::raw(text).styled_graphemes(Style::default()) {
            let w = Span::raw(g.symbol).width();
            if w > self.min_grapheme {
                self.min_grapheme = w;
            }
        }
    }
}

struct ParsedTable {
    range: Range<usize>,
    enclosing_prefix_width: usize,
    col_count_hint: usize,
    headers: Vec<CellInfo>,
    rows: Vec<Vec<CellInfo>>,
}

impl ParsedTable {
    fn column_count(&self) -> usize {
        self.col_count_hint
            .max(self.headers.len())
            .max(self.rows.iter().map(Vec::len).max().unwrap_or(0))
    }

    /// Minimum total display width required to render this table with intact
    /// Unicode box borders and readable columns.
    fn min_boxed_width(&self) -> usize {
        let cols = self.column_count();
        if cols == 0 {
            return 0;
        }
        let mut nat = vec![1usize; cols];
        let mut min_g = vec![1usize; cols];
        for cells in std::iter::once(&self.headers).chain(self.rows.iter()) {
            for (j, cell) in cells.iter().enumerate() {
                if j < cols {
                    nat[j] = nat[j].max(cell.natural_width);
                    min_g[j] = min_g[j].max(cell.min_grapheme);
                }
            }
        }
        let content_min: usize = (0..cols)
            .map(|j| nat[j].min(MIN_TABLE_COL_WIDTH).max(min_g[j]))
            .sum();
        // Each column needs 2 padding spaces + 1 right border, plus 1 left border.
        3 * cols + 1 + content_min
    }
}

struct TableAccum {
    start: usize,
    enclosing_prefix_width: usize,
    col_count_hint: usize,
    headers: Vec<CellInfo>,
    rows: Vec<Vec<CellInfo>>,
    current_row: Vec<CellInfo>,
    current_cell: CellInfo,
    in_cell: bool,
    link_dest: Option<String>,
}

fn parse_tables(md: &str) -> Vec<ParsedTable> {
    let parser = Parser::new_ext(md, tui_markdown_parse_options()).into_offset_iter();
    let mut tables = Vec::new();
    let mut blockquote_depth: usize = 0;
    // Each entry: (next_ordered_index: Option<u64>, continuation_width: usize)
    // Mirrors tui-markdown's list continuation_width formula.
    let mut list_stack: Vec<(Option<u64>, usize)> = Vec::new();
    let mut current: Option<TableAccum> = None;

    for (event, range) in parser {
        match event {
            Event::Start(Tag::BlockQuote(_)) => blockquote_depth += 1,
            Event::End(TagEnd::BlockQuote(_)) => {
                blockquote_depth = blockquote_depth.saturating_sub(1);
            }
            Event::Start(Tag::List(start)) => {
                list_stack.push((start, 0));
            }
            Event::End(TagEnd::List(_)) => {
                list_stack.pop();
            }
            Event::Start(Tag::Item) => {
                let depth = list_stack.len();
                if let Some((next_num, cont_w)) = list_stack.last_mut() {
                    if let Some(n) = next_num {
                        let digits = n.to_string().len();
                        let width = digits.max(4 * depth - 3) + 2;
                        *cont_w = width;
                        *n += 1;
                    } else {
                        *cont_w = 4 * depth - 2;
                    }
                }
            }
            Event::Start(Tag::Table(alignments)) => {
                let quote_w = if blockquote_depth > 0 {
                    blockquote_depth + 1
                } else {
                    0
                };
                let list_w = list_stack.last().map_or(0, |(_, w)| *w);
                current = Some(TableAccum {
                    start: range.start,
                    enclosing_prefix_width: quote_w + list_w,
                    col_count_hint: alignments.len(),
                    headers: Vec::new(),
                    rows: Vec::new(),
                    current_row: Vec::new(),
                    current_cell: CellInfo::default(),
                    in_cell: false,
                    link_dest: None,
                });
            }
            Event::Start(Tag::TableHead) => {
                if let Some(t) = current.as_mut() {
                    t.current_row.clear();
                }
            }
            Event::End(TagEnd::TableHead) => {
                if let Some(t) = current.as_mut() {
                    t.headers = std::mem::take(&mut t.current_row);
                }
            }
            Event::Start(Tag::TableRow) => {
                if let Some(t) = current.as_mut() {
                    t.current_row.clear();
                }
            }
            Event::End(TagEnd::TableRow) => {
                if let Some(t) = current.as_mut() {
                    t.rows.push(std::mem::take(&mut t.current_row));
                }
            }
            Event::Start(Tag::TableCell) => {
                if let Some(t) = current.as_mut() {
                    t.in_cell = true;
                    t.current_cell = CellInfo {
                        raw_md: md.get(range.clone()).unwrap_or("").trim().to_string(),
                        ..CellInfo::default()
                    };
                }
            }
            Event::End(TagEnd::TableCell) => {
                if let Some(t) = current.as_mut() {
                    t.in_cell = false;
                    t.link_dest = None;
                    let cell = std::mem::take(&mut t.current_cell);
                    t.current_row.push(cell);
                }
            }
            Event::Start(Tag::Link { dest_url, .. }) => {
                if let Some(t) = current.as_mut()
                    && t.in_cell
                {
                    t.link_dest = Some(dest_url.into_string());
                }
            }
            Event::End(TagEnd::Link) => {
                if let Some(t) = current.as_mut()
                    && t.in_cell
                    && let Some(dest) = t.link_dest.take()
                {
                    t.current_cell.push_link_dest(&dest);
                }
            }
            Event::Text(text)
            | Event::Code(text)
            | Event::InlineMath(text)
            | Event::DisplayMath(text) => {
                if let Some(t) = current.as_mut()
                    && t.in_cell
                {
                    t.current_cell.push_text(&text);
                }
            }
            Event::End(TagEnd::Table) => {
                if let Some(t) = current.take() {
                    tables.push(ParsedTable {
                        range: t.start..range.end,
                        enclosing_prefix_width: t.enclosing_prefix_width,
                        col_count_hint: t.col_count_hint,
                        headers: t.headers,
                        rows: t.rows,
                    });
                }
            }
            _ => {}
        }
    }

    tables
}

fn render_with_fallbacks(
    md: &str,
    tables: &[ParsedTable],
    force_fallback: &[bool],
    _width: u16,
    options: &tui_markdown::Options,
) -> Vec<Line<'static>> {
    if !force_fallback.iter().any(|&f| f) {
        return to_owned_lines(tui_markdown::from_str_with_options(md, options).lines);
    }

    let mut sentinel_base = String::from("HONKTABLEFALLBACK");
    while md.contains(&sentinel_base) {
        sentinel_base.push('X');
    }

    let mut prepared = String::with_capacity(md.len());
    let mut cursor = 0;
    for (idx, table) in tables.iter().enumerate() {
        if !force_fallback[idx] {
            continue;
        }
        if table.range.start >= cursor && table.range.end <= md.len() {
            prepared.push_str(&md[cursor..table.range.start]);
            let ends_with_nl = md
                .get(table.range.clone())
                .is_some_and(|s| s.ends_with('\n'));
            prepared.push_str(&format!("{sentinel_base}IDX{idx}END"));
            if ends_with_nl {
                prepared.push('\n');
            }
            cursor = table.range.end;
        }
    }
    prepared.push_str(&md[cursor..]);

    let rendered = to_owned_lines(tui_markdown::from_str_with_options(&prepared, options).lines);
    let mut out = Vec::with_capacity(rendered.len());

    for line in rendered {
        if let Some((prefix_spans, table_idx)) = extract_sentinel_line(&line, &sentinel_base)
            && let Some(table) = tables.get(table_idx)
        {
            out.extend(render_table_as_list_lines(table, &prefix_spans));
        } else {
            out.push(line);
        }
    }

    out
}

/// Checks if `line` contains `{sentinel_base}IDX{idx}END`; if so, returns the
/// enclosing prefix spans preceding the sentinel and the table index.
fn extract_sentinel_line(
    line: &Line<'static>,
    sentinel_base: &str,
) -> Option<(Vec<Span<'static>>, usize)> {
    let marker_prefix = format!("{sentinel_base}IDX");
    let mut prefix_spans = Vec::new();

    for span in &line.spans {
        if let Some(pos) = span.content.find(&marker_prefix) {
            if pos > 0 {
                prefix_spans.push(Span::styled(span.content[..pos].to_string(), span.style));
            }
            let after = &span.content[pos + marker_prefix.len()..];
            let end_marker = after.find("END")?;
            let idx = after[..end_marker].parse::<usize>().ok()?;
            return Some((prefix_spans, idx));
        }
        prefix_spans.push(span.clone());
    }

    None
}

/// Builds continuation prefix spans matching the display width of `prefix_spans`:
/// blockquote vertical bars (`│`/`>`) are preserved, while list markers are
/// replaced with spaces so nested fields align cleanly.
fn continuation_prefix(prefix_spans: &[Span<'static>]) -> Vec<Span<'static>> {
    prefix_spans
        .iter()
        .map(|s| {
            let text = s.content.as_ref();
            if text.contains('│') || text.contains('>') {
                s.clone()
            } else {
                let w = UnicodeWidthStr::width(text);
                Span::raw(" ".repeat(w))
            }
        })
        .collect()
}

/// Render a single table cell in isolation as inline markdown so block-level
/// syntax (`1. Speed`, `# Cost`) and cross-cell math/formatting (`$5`..`10$`)
/// cannot misparse.
fn render_inline_cell(raw_md: &str) -> Vec<Span<'static>> {
    let unescaped = raw_md.trim().replace("\\|", "|");
    if unescaped.is_empty() {
        return Vec::new();
    }
    let prefixed = format!("x {unescaped}");
    let text = tui_markdown::from_str(&prefixed);
    let mut spans = Vec::new();
    for (line_idx, line) in text.lines.into_iter().enumerate() {
        if line_idx > 0 {
            spans.push(Span::raw(" "));
        }
        for span in line.spans {
            spans.push(Span::styled(span.content.into_owned(), span.style));
        }
    }
    strip_leading_prefix(&mut spans, "x ");
    spans
}

fn strip_leading_prefix(spans: &mut Vec<Span<'static>>, mut prefix: &str) {
    while !prefix.is_empty() && !spans.is_empty() {
        let content = spans[0].content.as_ref();
        if let Some(rest) = content.strip_prefix(prefix) {
            if rest.is_empty() {
                spans.remove(0);
            } else {
                let style = spans[0].style;
                spans[0] = Span::styled(rest.to_string(), style);
            }
            return;
        } else if let Some(rem) = prefix.strip_prefix(content) {
            prefix = rem;
            spans.remove(0);
        } else {
            return;
        }
    }
}

fn render_table_as_list_lines(
    table: &ParsedTable,
    first_prefix: &[Span<'static>],
) -> Vec<Line<'static>> {
    let cont_prefix = continuation_prefix(first_prefix);
    let label_style = Style::default().add_modifier(Modifier::BOLD);
    let mut out = Vec::new();

    if table.rows.is_empty() {
        let labels: Vec<String> = table
            .headers
            .iter()
            .map(|h| h.plain.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if !labels.is_empty() {
            let mut spans = first_prefix.to_vec();
            spans.push(Span::raw("• "));
            spans.push(Span::raw(labels.join(", ")));
            out.push(Line::from(spans));
        }
        return out;
    }

    let mut is_first_line = true;
    for row in &table.rows {
        let entries: Vec<(Option<&str>, Vec<Span<'static>>)> = row
            .iter()
            .enumerate()
            .filter_map(|(j, cell)| {
                let cell_spans = render_inline_cell(&cell.raw_md);
                if cell_spans.is_empty() {
                    return None;
                }
                let hdr = table
                    .headers
                    .get(j)
                    .map(|h| h.plain.trim())
                    .filter(|h| !h.is_empty());
                Some((hdr, cell_spans))
            })
            .collect();

        if entries.is_empty() {
            continue;
        }

        for (entry_idx, (hdr, cell_spans)) in entries.into_iter().enumerate() {
            let mut spans = if is_first_line {
                is_first_line = false;
                first_prefix.to_vec()
            } else {
                cont_prefix.clone()
            };

            if entry_idx == 0 {
                spans.push(Span::raw("• "));
            } else {
                spans.push(Span::raw("  "));
            }

            if let Some(h) = hdr {
                spans.push(Span::styled(format!("{h}: "), label_style));
            }
            spans.extend(cell_spans);
            out.push(Line::from(spans));
        }
    }

    out
}

fn line_display_width(line: &Line<'_>) -> usize {
    line.spans
        .iter()
        .map(|s| UnicodeWidthStr::width(s.content.as_ref()))
        .sum()
}

fn is_table_top_border(plain: &str) -> bool {
    let trimmed = plain.trim_start_matches([' ', '│', '>']).trim_end();
    trimmed.starts_with('┌')
        && trimmed.ends_with('┐')
        && trimmed.chars().all(|c| matches!(c, '┌' | '─' | '┬' | '┐'))
}

fn is_table_bottom_border(plain: &str) -> bool {
    let trimmed = plain.trim_start_matches([' ', '│', '>']).trim_end();
    trimmed.starts_with('└')
        && trimmed.ends_with('┘')
        && trimmed.chars().all(|c| matches!(c, '└' | '─' | '┴' | '┘'))
}

/// Scans rendered lines for surviving boxed tables whose lines exceed `width`
/// and marks them in `force_fallback`. Returns `true` if any table was newly
/// marked for fallback.
fn mark_overflowing_boxed_tables(
    lines: &[Line<'static>],
    width: u16,
    force_fallback: &mut [bool],
) -> bool {
    let max_w = usize::from(width);
    let boxed_indices: Vec<usize> = force_fallback
        .iter()
        .enumerate()
        .filter_map(|(i, &f)| (!f).then_some(i))
        .collect();

    let mut boxed_cursor = 0usize;
    let mut in_table_idx: Option<usize> = None;
    let mut changed = false;

    for line in lines {
        let plain: String = line.spans.iter().map(|s| s.content.as_ref()).collect();
        if in_table_idx.is_none() && is_table_top_border(&plain) {
            if let Some(&table_idx) = boxed_indices.get(boxed_cursor) {
                boxed_cursor += 1;
                in_table_idx = Some(table_idx);
                if line_display_width(line) > max_w {
                    force_fallback[table_idx] = true;
                    changed = true;
                }
            }
        } else if let Some(table_idx) = in_table_idx {
            if line_display_width(line) > max_w {
                force_fallback[table_idx] = true;
                changed = true;
            }
            if is_table_bottom_border(&plain) {
                in_table_idx = None;
            }
        }
    }

    changed
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::text::Line;

    fn line_plain(line: &Line<'_>) -> String {
        line.spans.iter().map(|s| s.content.as_ref()).collect()
    }

    #[test]
    fn narrow_table_fits_within_width_with_intact_borders() {
        let md = "\
| Source | Current storage | Search gap today |
|---|---|---|
| **Zvi (*Don't Worry About the Vase*)** | `/persist/my-podcasts/zvi-cache/` — RSS split into one `.md` per `<h4>` section | **Pruned after 180 days** (`consumer.py:242`); RSS-only. |
| **Astral Codex Ten (ACX)** | Not in `my-podcasts` — currently only on your Mac | Manual local scrape |
";
        for width in [30u16, 45, 60, 80, 120] {
            let lines = render_markdown(md, width);
            let non_empty: Vec<String> = lines
                .iter()
                .map(line_plain)
                .filter(|s| !s.trim().is_empty())
                .collect();
            assert!(!non_empty.is_empty(), "width={width}");
            for l in &lines {
                assert!(
                    line_display_width(l) <= width as usize,
                    "width={width}: line exceeded width ({}): {:?}",
                    line_display_width(l),
                    line_plain(l)
                );
            }
            assert!(
                non_empty[0].starts_with('┌') && non_empty[0].ends_with('┐'),
                "width={width}: broken top border: {:?}",
                non_empty[0]
            );
            let last = non_empty.last().unwrap();
            assert!(
                last.starts_with('└') && last.ends_with('┘'),
                "width={width}: broken bottom border: {:?}",
                last
            );
            for mid in &non_empty[1..non_empty.len() - 1] {
                let is_sep = mid.starts_with('├') && mid.ends_with('┤');
                let is_row =
                    mid.starts_with('│') && mid.ends_with('│') && mid.matches('│').count() == 4;
                assert!(is_sep || is_row, "width={width}: broken row: {mid:?}");
            }
        }
    }

    #[test]
    fn degenerate_narrow_width_falls_back_to_indented_list() {
        let md = "\
| Col A | Col B | Col C | Col D | Col E |
|---|---|---|---|---|
| alpha value | beta value | gamma value | delta value | epsilon value |
| row2 a | row2 b | row2 c | row2 d | row2 e |
";
        // 5 columns need at least 3*5 + 1 + 5*4 = 36 cols; at width 24 it must fall back.
        let lines = render_markdown(md, 24);
        let plain_lines: Vec<String> = lines.iter().map(line_plain).collect();
        let rendered = plain_lines.join("\n");
        assert!(
            !rendered.contains('┌') && !rendered.contains('│') && !rendered.contains('└'),
            "expected non-boxed list fallback at width 24, got:\n{rendered}"
        );
        // Verify exact list structure: first field has "• ", continuation fields are indented "  ".
        let row1_a = plain_lines
            .iter()
            .find(|l| l.contains("alpha value"))
            .unwrap();
        let row1_b = plain_lines
            .iter()
            .find(|l| l.contains("beta value"))
            .unwrap();
        let row2_a = plain_lines.iter().find(|l| l.contains("row2 a")).unwrap();
        let row2_e = plain_lines.iter().find(|l| l.contains("row2 e")).unwrap();
        assert!(
            row1_a.starts_with("• Col A: "),
            "first field should start with bullet: {row1_a:?}"
        );
        assert!(
            row1_b.starts_with("  Col B: "),
            "continuation field should be indented by 2 spaces: {row1_b:?}"
        );
        assert!(
            row2_a.starts_with("• Col A: "),
            "second row should start with bullet: {row2_a:?}"
        );
        assert!(
            row2_e.starts_with("  Col E: "),
            "second row continuation should be indented: {row2_e:?}"
        );
    }

    #[test]
    fn mixed_document_keeps_wide_table_boxed_and_narrow_table_list() {
        let md = "\
Intro paragraph.

| K | V |
|---|---|
| a | 1 |

| C1 | C2 | C3 | C4 | C5 | C6 |
|---|---|---|---|---|---|
| one | two | three | four | five | six |

Outro paragraph.
";
        // At width 25: 2-col table needs 3*2+1+2 = 9 (fits boxed);
        // 6-col table needs 3*6+1+24 = 43 (falls back to list).
        let lines = render_markdown(md, 25);
        let rendered: String = lines.iter().map(line_plain).collect::<Vec<_>>().join("\n");
        assert!(rendered.contains("Intro paragraph."), "{rendered}");
        assert!(rendered.contains("Outro paragraph."), "{rendered}");
        assert!(
            rendered.contains('┌'),
            "2-col table should stay boxed:\n{rendered}"
        );
        assert!(
            rendered.contains("C1"),
            "6-col table headers should appear:\n{rendered}"
        );
        assert!(
            rendered.contains("six"),
            "6-col table cells should appear:\n{rendered}"
        );
        for l in &lines {
            let p = line_plain(l);
            if p.contains('┌') || p.contains('│') || p.contains('└') {
                assert!(
                    line_display_width(l) <= 25,
                    "boxed line overflowed 25: {p:?}"
                );
            }
        }
    }

    #[test]
    fn nested_list_table_never_overflows_borders() {
        let md = "\
- outer
  - inner
    | a | b | c | d |
    |---|---|---|---|
    | 1 | 2 | 3 | 4 |
";
        for width in 10u16..=30 {
            let lines = render_markdown(md, width);
            for l in &lines {
                let p = line_plain(l);
                if p.contains('┌') || p.contains('├') || p.contains('└') || p.contains('│')
                {
                    assert!(
                        line_display_width(l) <= width as usize,
                        "width={width}: nested-list table border overflowed ({}): {p:?}",
                        line_display_width(l)
                    );
                }
            }
            let joined: String = lines.iter().map(line_plain).collect::<Vec<_>>().join("\n");
            assert!(joined.contains("outer"), "width={width}: {joined}");
            assert!(joined.contains("inner"), "width={width}: {joined}");
            assert!(joined.contains('4'), "width={width}: {joined}");
        }
    }

    #[test]
    fn fallback_isolates_cells_with_empty_headers_block_syntax_math_and_escaped_pipes() {
        let md = "\
| | Option A | Option B |
|---|---|---|
| 1. Speed | fast | slow |
| # Cost | $5 | 10$ |
| Pipe | `a\\|b` | ok |
";
        // Force fallback (3 cols with nat=[8,8,8] -> min_boxed_width = 10 + 12 = 22).
        let lines = render_markdown(md, 18);
        let plain_lines: Vec<String> = lines.iter().map(line_plain).collect();
        let rendered = plain_lines.join("\n");
        assert!(!rendered.contains('┌'), "{rendered}");

        // Empty-header cells must stay inline, not become headings or nested lists.
        assert!(
            plain_lines.iter().any(|l| l == "• 1. Speed"),
            "1. Speed should stay inline:\n{rendered}"
        );
        assert!(
            plain_lines.iter().any(|l| l == "• # Cost"),
            "# Cost should stay inline (not a heading):\n{rendered}"
        );
        // $5 and 10$ in separate cells must not merge into an inline math span.
        assert!(
            plain_lines.iter().any(|l| l == "  Option A: $5"),
            "$5 cell corrupted:\n{rendered}"
        );
        assert!(
            plain_lines.iter().any(|l| l == "  Option B: 10$"),
            "10$ cell corrupted:\n{rendered}"
        );
        // Escaped pipe inside inline code must unescape to `a|b`.
        assert!(
            plain_lines.iter().any(|l| l == "  Option A: a|b"),
            "escaped pipe not unescaped:\n{rendered}"
        );
    }

    #[test]
    fn degenerate_table_with_cjk_wide_chars_falls_back_cleanly() {
        let md = "\
| 名称 | 描述 | 状态 |
|---|---|---|
| 测试项目 | 这是一个非常长的中文描述文本 | 完成 |
";
        // 3 columns with CJK (nat = [8, 28, 4] -> min_col = [4, 4, 4]): 3*3+1+12 = 22.
        // At width 20 -> list fallback.
        let lines = render_markdown(md, 20);
        let rendered: String = lines.iter().map(line_plain).collect::<Vec<_>>().join("\n");
        assert!(
            !rendered.contains('┌'),
            "expected list fallback:\n{rendered}"
        );
        assert!(rendered.contains("名称"), "{rendered}");
        assert!(rendered.contains("测试项目"), "{rendered}");
        assert!(rendered.contains("完成"), "{rendered}");

        // At width 24 -> boxed, all lines <= 24.
        let boxed = render_markdown(md, 24);
        for l in &boxed {
            assert!(
                line_display_width(l) <= 24,
                "CJK boxed line exceeded 24 ({}): {:?}",
                line_display_width(l),
                line_plain(l)
            );
        }
        assert!(boxed.iter().any(|l| line_plain(l).starts_with('┌')));
    }

    #[test]
    fn zero_width_does_not_panic() {
        let md = "| A | B |\n|---|---|\n| 1 | 2 |\n";
        let lines = render_markdown(md, 0);
        assert!(!lines.is_empty());
    }

    #[test]
    fn table_inside_blockquote_fits_and_falls_back_with_indent() {
        let md = "\
> | Col A | Col B | Col C |
> |---|---|---|
> | first long cell | second long cell | third long cell |
";
        // Boxed at width 30 (avail 28 >= 22).
        let boxed = render_markdown(md, 30);
        for l in &boxed {
            assert!(
                line_display_width(l) <= 30,
                "blockquote table overflowed 30 ({}): {:?}",
                line_display_width(l),
                line_plain(l)
            );
        }
        assert!(boxed.iter().any(|l| line_plain(l).contains('┌')));

        // Degenerate at width 20 (avail 18 < 22): list fallback inside blockquote with indent.
        let tiny = render_markdown(md, 20);
        let plain_lines: Vec<String> = tiny.iter().map(line_plain).collect();
        let rendered = plain_lines.join("\n");
        assert!(
            !rendered.contains('┌'),
            "expected list fallback:\n{rendered}"
        );
        assert!(
            plain_lines
                .iter()
                .any(|l| l.contains("• Col A: first long cell")),
            "missing first bullet:\n{rendered}"
        );
        assert!(
            plain_lines
                .iter()
                .any(|l| l.contains("  Col B: second long cell")),
            "continuation line should keep 2-space indent:\n{rendered}"
        );
        assert!(rendered.contains("third long cell"), "{rendered}");
    }

    #[test]
    fn header_only_and_empty_cells_fallback_cleanly() {
        let header_only = "| Alpha | Beta | Gamma | Delta |\n|---|---|---|---|\n";
        let lines = render_markdown(header_only, 16);
        let rendered: String = lines.iter().map(line_plain).collect::<Vec<_>>().join("\n");
        assert!(!rendered.contains('┌'), "{rendered}");
        assert!(rendered.contains("Alpha"), "{rendered}");
        assert!(rendered.contains("Delta"), "{rendered}");

        let sparse = "| A | B | C | D |\n|---|---|---|---|\n| only a | | | only d |\n";
        let lines = render_markdown(sparse, 16);
        let rendered: String = lines.iter().map(line_plain).collect::<Vec<_>>().join("\n");
        assert!(!rendered.contains('┌'), "{rendered}");
        assert!(rendered.contains("only a"), "{rendered}");
        assert!(rendered.contains("only d"), "{rendered}");
        assert!(
            !rendered.contains("B:"),
            "empty cell should be omitted:\n{rendered}"
        );
    }
}
