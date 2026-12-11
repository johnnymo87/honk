use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use honk::chat::UiEvent;
use honk::tui::app::App;
use honk::tui::hyperlink::HyperlinkBackend;
use ratatui::Terminal;
use ratatui::layout::Size;
use serde_json::json;
use tokio::sync::mpsc;

const OAUTH_URL: &str = "https://accounts.google.com/o/oauth2/auth?access_type=offline&client_id=1234567890-abcdefghijklmnopqrstuvwxyz.apps.googleusercontent.com&redirect_uri=http%3A%2F%2Flocalhost%3A8085%2F&response_type=code&scope=https%3A%2F%2Fwww.googleapis.com%2Fauth%2Fgmail.readonly%20https%3A%2F%2Fwww.googleapis.com%2Fauth%2Fcalendar.readonly+https://www.googleapis.com/auth/drive.metadata.readonly&state=abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890&prompt=consent&login_hint=user%40example.com&include_granted_scopes=true&extra_param_padding=0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";

#[derive(Clone, Default)]
struct CaptureBuf(Arc<Mutex<Vec<u8>>>);

impl CaptureBuf {
    fn take(&self) -> String {
        let mut g = self.0.lock().unwrap();
        let s = String::from_utf8(g.clone()).unwrap();
        g.clear();
        s
    }
}

impl Write for CaptureBuf {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Parse all `(id, url, visible_text)` segments enclosed in OSC 8 open/close
/// pairs from a raw ANSI byte stream (stripping CSI sequences inside the span).
fn extract_osc8_segments(raw: &str) -> Vec<(String, String, String)> {
    let mut out = Vec::new();
    let mut rest = raw;
    while let Some(start) = rest.find("\x1b]8;") {
        let after_prefix = &rest[start + 4..];
        let Some(st_pos) = after_prefix.find("\x1b\\") else {
            break;
        };
        let header = &after_prefix[..st_pos];
        rest = &after_prefix[st_pos + 2..];
        if header == ";" {
            continue;
        }
        let Some((params, url)) = header.split_once(';') else {
            continue;
        };
        let Some(close_pos) = rest.find("\x1b]8;;\x1b\\") else {
            break;
        };
        let body = &rest[..close_pos];
        rest = &rest[close_pos + 7..];
        out.push((params.to_string(), url.to_string(), strip_csi(body)));
    }
    out
}

fn strip_csi(s: &str) -> String {
    let mut out = String::new();
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == 0x1b && i + 1 < bytes.len() && bytes[i + 1] == b'[' {
            i += 2;
            while i < bytes.len() && !(0x40..=0x7e).contains(&bytes[i]) {
                i += 1;
            }
            if i < bytes.len() {
                i += 1;
            }
        } else {
            let ch = s[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

fn assistant_event(id: &str, text: &str) -> UiEvent {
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

fn user_event(id: &str, text: &str) -> UiEvent {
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

#[test]
fn wrapped_long_oauth_url_emits_single_id_osc8_across_all_rows() {
    let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
    let mut app = App::new("ses_oauth", cmd_tx);
    let md = format!("Open this URL to authenticate:\n\n{OAUTH_URL}\n\nThen paste the code.\n");
    app.handle_ui_event(assistant_event("m1", &md));

    let buf = CaptureBuf::default();
    let backend = HyperlinkBackend::with_fixed_size(
        buf.clone(),
        app.link_overlay.clone(),
        Size::new(84, 30),
        true,
    );
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|f| app.draw(f)).unwrap();

    let raw = buf.take();
    let segs = extract_osc8_segments(&raw);

    // 609 chars at 80-col transcript width wraps across 8 rows.
    assert_eq!(
        segs.len(),
        8,
        "expected 8 wrapped OSC 8 segments: {segs:#?}"
    );

    let first_id = &segs[0].0;
    assert!(
        first_id.starts_with("id=honk"),
        "expected honk id param, got {first_id:?}"
    );
    let mut joined = String::new();
    for (id, url, text) in &segs {
        assert_eq!(
            id, first_id,
            "all wrapped rows must share the same OSC 8 id"
        );
        assert_eq!(
            url, OAUTH_URL,
            "OSC 8 target URL must be exact and unmodified"
        );
        joined.push_str(text);
    }
    assert_eq!(
        joined, OAUTH_URL,
        "concatenated visible linked text must equal exact original URL without margins"
    );

    // Verify 2-column left/right margins are NOT linked in the overlay.
    let snap = app.link_overlay.snapshot();
    for y in 2..10 {
        assert!(snap.get(0, y).is_none(), "left margin col 0 row {y} linked");
        assert!(snap.get(1, y).is_none(), "left margin col 1 row {y} linked");
        assert!(
            snap.get(82, y).is_none(),
            "right margin col 82 row {y} linked"
        );
        assert!(
            snap.get(83, y).is_none(),
            "right margin col 83 row {y} linked"
        );
        assert_eq!(
            snap.get(2, y).map(|e| e.url.as_ref()),
            Some(OAUTH_URL),
            "row {y} col 2 should be linked"
        );
    }
}

#[test]
fn bullet_hanging_indent_and_user_bar_are_not_linked() {
    let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
    let mut app = App::new("ses_indent", cmd_tx);
    let md = format!("- Authorize: {OAUTH_URL}\n");
    app.handle_ui_event(assistant_event("m1", &md));
    app.handle_ui_event(user_event("u1", OAUTH_URL));

    let buf = CaptureBuf::default();
    let backend = HyperlinkBackend::with_fixed_size(
        buf.clone(),
        app.link_overlay.clone(),
        Size::new(64, 40),
        true,
    );
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|f| app.draw(f)).unwrap();

    let raw = buf.take();
    let segs = extract_osc8_segments(&raw);

    // Two distinct blocks -> two distinct OSC 8 IDs, each reconstructing the exact URL.
    let mut by_id: std::collections::BTreeMap<String, String> = std::collections::BTreeMap::new();
    for (id, url, text) in segs {
        assert_eq!(url, OAUTH_URL);
        by_id.entry(id).or_default().push_str(&text);
    }
    assert_eq!(
        by_id.len(),
        2,
        "assistant and user URLs must have distinct ids"
    );
    for (id, text) in &by_id {
        assert_eq!(
            text, OAUTH_URL,
            "linked text for {id} must exclude bullet/hanging indent/user bar"
        );
    }
}

#[test]
fn markdown_link_and_disabled_fallback() {
    let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
    let mut app = App::new("ses_md", cmd_tx);
    let md = format!("Click [Authorize Google]({OAUTH_URL}).\n");
    app.handle_ui_event(assistant_event("m1", &md));

    // Enabled: links the exact URL (excluding surrounding parens/period).
    let buf = CaptureBuf::default();
    let backend = HyperlinkBackend::with_fixed_size(
        buf.clone(),
        app.link_overlay.clone(),
        Size::new(84, 30),
        true,
    );
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|f| app.draw(f)).unwrap();
    let segs = extract_osc8_segments(&buf.take());
    assert!(!segs.is_empty());
    let joined: String = segs.iter().map(|(_, _, t)| t.as_str()).collect();
    assert_eq!(joined, OAUTH_URL);
    assert!(segs.iter().all(|(_, u, _)| u == OAUTH_URL));

    // Disabled (e.g. TERM=dumb): emits zero OSC 8 sequences.
    let buf_off = CaptureBuf::default();
    let backend_off = HyperlinkBackend::with_fixed_size(
        buf_off.clone(),
        app.link_overlay.clone(),
        Size::new(84, 30),
        false,
    );
    let mut terminal_off = Terminal::new(backend_off).unwrap();
    terminal_off.draw(|f| app.draw(f)).unwrap();
    let raw_off = buf_off.take();
    assert!(!raw_off.contains("\x1b]8;"));
    assert!(raw_off.contains("accounts.google.com"));
}

#[test]
fn tab_and_vs16_emoji_prefixes_align_link_columns_with_rendered_cells() {
    let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
    let mut app = App::new("ses_align", cmd_tx);
    let u1 = "https://example.com/repo";
    let u2 = "https://example.com/warn";
    // Both lines exceed width so they go through the full wrapping path too,
    // and we also test short lines via early return.
    let text = format!("origin\t{u1}\n⚠️ {u2}\n");
    app.handle_ui_event(user_event("u_align", &text));

    let buf = CaptureBuf::default();
    let backend = HyperlinkBackend::with_fixed_size(
        buf.clone(),
        app.link_overlay.clone(),
        Size::new(84, 20),
        true,
    );
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|f| app.draw(f)).unwrap();

    let segs = extract_osc8_segments(&buf.take());
    let pairs: Vec<(&str, &str)> = segs
        .iter()
        .map(|(_, url, vis)| (url.as_str(), vis.as_str()))
        .collect();
    assert_eq!(pairs, vec![(u1, u1), (u2, u2)]);
}

#[test]
fn truncated_tool_output_url_does_not_emit_broken_link() {
    let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
    let mut app = App::new("ses_trunc", cmd_tx);
    app.transcript.tools_expanded = true;
    app.handle_ui_event(UiEvent::Transcript(json!({
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "tc1",
                "title": "shell",
                "status": "completed",
                "rawOutput": { "stdout": OAUTH_URL }
            }
        }
    })));

    let buf = CaptureBuf::default();
    let backend = HyperlinkBackend::with_fixed_size(
        buf.clone(),
        app.link_overlay.clone(),
        Size::new(84, 30),
        true,
    );
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|f| app.draw(f)).unwrap();

    let segs = extract_osc8_segments(&buf.take());
    assert!(
        segs.is_empty(),
        "truncated 200-char tool URL with trailing ellipsis should not emit a broken link: {segs:#?}"
    );
}
