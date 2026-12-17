//! System clipboard and URL-opening integration for `honk chat`.
//!
//! Transport strategy:
//! - On macOS: `pbcopy` for copy, `open` for URL opening.
//! - On remote Linux hosts (e.g. cloudbox / devbox over mosh): `gclpr copy` / `gclpr open`
//!   when `gclpr` is on `PATH` and `~/.gclpr/key` exists.
//! - Fallback: OSC 52 (`\x1b]52;c;<base64>\x07`) written synchronously on the main TUI thread
//!   (works inside Neovim 0.12 `:terminal`, plain SSH + iTerm2, and local terminals).
//!
//! External commands run on a background OS thread with short timeouts so a stalled SSH
//! tunnel never freezes the TUI event loop. Failures fall back to OSC 52 via `ClipboardDone`
//! on the main loop so stdout writes never interleave with Ratatui rendering.

use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Condvar, Mutex};

use tokio::sync::mpsc;

use crate::chat::types::Notice;

/// Maximum base64 payload size for OSC 52 (100 KB), matching existing honk behavior.
pub const OSC52_MAX_B64_BYTES: usize = 100 * 1024;

/// Messages sent from background clipboard/open worker threads back to the TUI main loop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClipboardDone {
    /// External copy failed; emit OSC 52 on the main thread instead (if `seq` is still latest).
    FallbackOsc52 {
        seq: u64,
        text: String,
        /// When true (e.g. composer yank), stay silent unless OSC 52 itself fails.
        silent_on_ok: bool,
        label: String,
    },
    /// Emit a notice on the transcript (e.g. `open_url` failure).
    Notice(Notice),
}

struct CopyJob {
    seq: u64,
    transport: CopyTransport,
    text: String,
    label: String,
    silent_on_ok: bool,
    tx: mpsc::UnboundedSender<ClipboardDone>,
}

/// Single long-lived background worker for external clipboard copies (`gclpr copy` / `pbcopy`).
///
/// Serializes copies and coalesces bursts by overwriting any queued-but-unstarted job with
/// the latest one, so the newest copy always wins.
pub struct CopyWorker {
    slot: Arc<(Mutex<Option<CopyJob>>, Condvar)>,
}

impl Default for CopyWorker {
    fn default() -> Self {
        Self::new()
    }
}

impl CopyWorker {
    pub fn new() -> Self {
        let slot: Arc<(Mutex<Option<CopyJob>>, Condvar)> =
            Arc::new((Mutex::new(None), Condvar::new()));
        let worker_slot = slot.clone();
        std::thread::spawn(move || {
            let (lock, cvar) = &*worker_slot;
            loop {
                let job = {
                    let mut guard = match lock.lock() {
                        Ok(g) => g,
                        Err(e) => e.into_inner(),
                    };
                    while guard.is_none() {
                        guard = match cvar.wait(guard) {
                            Ok(g) => g,
                            Err(e) => e.into_inner(),
                        };
                    }
                    guard.take().expect("checked is_some")
                };
                if !run_external_copy(job.transport, &job.text) {
                    let _ = job.tx.send(ClipboardDone::FallbackOsc52 {
                        seq: job.seq,
                        text: job.text,
                        silent_on_ok: job.silent_on_ok,
                        label: job.label,
                    });
                }
            }
        });
        Self { slot }
    }

    pub fn enqueue(
        &self,
        seq: u64,
        transport: CopyTransport,
        text: String,
        label: String,
        silent_on_ok: bool,
        tx: mpsc::UnboundedSender<ClipboardDone>,
    ) {
        let (lock, cvar) = &*self.slot;
        let mut guard = match lock.lock() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        *guard = Some(CopyJob {
            seq,
            transport,
            text,
            label,
            silent_on_ok,
            tx,
        });
        cvar.notify_one();
    }
}

/// Which external copy command (if any) is available on this host.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyTransport {
    /// `pbcopy` on macOS.
    Pbcopy,
    /// `gclpr -connect-timeout 1s -timeout 3s copy` on remote Linux with `~/.gclpr/key`.
    Gclpr,
    /// Emit OSC 52 directly on stdout.
    Osc52Only,
}

/// Which external URL opener (if any) is available on this host.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenTransport {
    /// `open <url>` on macOS.
    MacOpen,
    /// `gclpr -connect-timeout 1s -timeout 5s open <url>` on remote Linux with `~/.gclpr/key`.
    Gclpr,
    /// No URL opener available on this host.
    None,
}

/// Runtime clipboard & URL-opener configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClipboardBackend {
    pub copy: CopyTransport,
    pub open: OpenTransport,
}

impl ClipboardBackend {
    /// Detects the best transport for the current host.
    pub fn detect() -> Self {
        if cfg!(target_os = "macos") {
            return Self {
                copy: CopyTransport::Pbcopy,
                open: OpenTransport::MacOpen,
            };
        }
        if has_gclpr() {
            return Self {
                copy: CopyTransport::Gclpr,
                open: OpenTransport::Gclpr,
            };
        }
        Self {
            copy: CopyTransport::Osc52Only,
            open: OpenTransport::None,
        }
    }

    /// Pure OSC 52 backend (used in unit tests so tests never spawn external processes).
    pub fn osc52_only() -> Self {
        Self {
            copy: CopyTransport::Osc52Only,
            open: OpenTransport::None,
        }
    }
}

fn gclpr_key_path() -> Option<PathBuf> {
    std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".gclpr").join("key"))
}

fn executable_on_path(name: &str) -> bool {
    let Some(path) = std::env::var_os("PATH") else {
        return false;
    };
    std::env::split_paths(&path).any(|dir| dir.join(name).is_file())
}

fn has_gclpr() -> bool {
    gclpr_key_path().is_some_and(|p| p.is_file()) && executable_on_path("gclpr")
}

/// Writes an OSC 52 clipboard sequence (`\x1b]52;c;<base64>\x07`) to `writer`.
/// Returns `Err(encoded_len)` if the base64 payload exceeds `OSC52_MAX_B64_BYTES`.
pub fn write_osc52<W: Write>(writer: &mut W, text: &str) -> Result<(), usize> {
    use base64::Engine;
    let encoded = base64::prelude::BASE64_STANDARD.encode(text.as_bytes());
    if encoded.len() > OSC52_MAX_B64_BYTES {
        return Err(encoded.len());
    }
    let osc = format!("\x1b]52;c;{encoded}\x07");
    let _ = writer.write_all(osc.as_bytes());
    let _ = writer.flush();
    Ok(())
}

/// Validates that `url` uses an `http://` or `https://` scheme and contains no control chars.
pub fn is_safe_http_url(url: &str) -> bool {
    (url.starts_with("http://") || url.starts_with("https://"))
        && !url.chars().any(|c| c.is_control() || c.is_whitespace())
}

fn run_external_copy(transport: CopyTransport, text: &str) -> bool {
    let mut cmd = match transport {
        CopyTransport::Pbcopy => Command::new("pbcopy"),
        CopyTransport::Gclpr => {
            let mut c = Command::new("gclpr");
            c.args(["-connect-timeout", "1s", "-timeout", "3s", "copy"]);
            c
        }
        CopyTransport::Osc52Only => return false,
    };

    let Ok(mut child) = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
    else {
        return false;
    };

    if let Some(mut stdin) = child.stdin.take()
        && stdin.write_all(text.as_bytes()).is_err()
    {
        let _ = child.kill();
        let _ = child.wait();
        return false;
    }

    child.wait().is_ok_and(|s| s.success())
}

/// Spawns a background thread to open `url` in the user's browser via `transport`.
/// Sends a warning notice on `tx` if opening fails.
pub fn spawn_open_url(
    transport: OpenTransport,
    url: String,
    tx: mpsc::UnboundedSender<ClipboardDone>,
) {
    if !is_safe_http_url(&url) {
        let _ = tx.send(ClipboardDone::Notice(Notice::warning(
            "refused to open non-http(s) URL",
        )));
        return;
    }
    if transport == OpenTransport::None {
        let _ = tx.send(ClipboardDone::Notice(Notice::warning(
            "cannot open URL on this host (gclpr not configured); press Enter to copy",
        )));
        return;
    }
    std::thread::spawn(move || {
        let res = run_open_url(transport, &url);
        if let Err(err) = res {
            let _ = tx.send(ClipboardDone::Notice(Notice::warning(format!(
                "failed to open URL ({err}); press Enter to copy"
            ))));
        }
    });
}

fn run_open_url(transport: OpenTransport, url: &str) -> Result<(), String> {
    let mut cmd = match transport {
        OpenTransport::MacOpen => {
            let mut c = Command::new("open");
            c.arg(url);
            c
        }
        OpenTransport::Gclpr => {
            let mut c = Command::new("gclpr");
            c.args(["-connect-timeout", "1s", "-timeout", "5s", "open", url]);
            c
        }
        OpenTransport::None => return Err("no opener".to_string()),
    };

    let output = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .map_err(|e| e.to_string())?;

    if output.status.success() {
        Ok(())
    } else {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let msg = stderr.trim();
        if msg.is_empty() {
            Err(format!("exit {}", output.status))
        } else {
            Err(msg.lines().next().unwrap_or(msg).to_string())
        }
    }
}

/// Normalizes text yanked from `edtui` for the system clipboard.
///
/// `edtui` prefixes linewise yanks (`yy`, `dd`, visual-line `y`) with a leading `\n` so
/// its own `p`/`P` knows to paste linewise. Strip that single leading `\n` for the system
/// clipboard while leaving internal newlines intact.
pub fn normalize_edtui_yank(raw: &str) -> &str {
    raw.strip_prefix('\n').unwrap_or(raw)
}

/// Truncates a string to at most `max_chars` Unicode scalar values for notices/previews.
pub fn truncate_preview(s: &str, max_chars: usize) -> String {
    let mut chars = s.chars();
    let head: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{head}…")
    } else {
        head
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_osc52_encodes_and_enforces_limit() {
        let mut buf = Vec::new();
        assert!(write_osc52(&mut buf, "hello").is_ok());
        assert_eq!(String::from_utf8(buf).unwrap(), "\x1b]52;c;aGVsbG8=\x07");

        let huge = "a".repeat(80 * 1024); // base64 > 100 KB
        let mut buf2 = Vec::new();
        assert!(write_osc52(&mut buf2, &huge).is_err());
        assert!(buf2.is_empty());
    }

    #[test]
    fn normalize_edtui_yank_strips_single_leading_newline() {
        assert_eq!(normalize_edtui_yank("word"), "word");
        assert_eq!(normalize_edtui_yank("\nline one"), "line one");
        assert_eq!(
            normalize_edtui_yank("\nline one\nline two"),
            "line one\nline two"
        );
        assert_eq!(normalize_edtui_yank(""), "");
    }

    #[test]
    fn is_safe_http_url_validates_scheme_and_chars() {
        assert!(is_safe_http_url("https://example.com/a?b=1&c=2#frag"));
        assert!(is_safe_http_url("http://localhost:8080/cb"));
        assert!(!is_safe_http_url("file:///etc/passwd"));
        assert!(!is_safe_http_url("javascript:alert(1)"));
        assert!(!is_safe_http_url("https://example.com/bad url"));
        assert!(!is_safe_http_url("https://example.com/\x1b]52"));
    }

    #[test]
    fn truncate_preview_handles_short_and_long() {
        assert_eq!(truncate_preview("short", 10), "short");
        assert_eq!(truncate_preview("0123456789abcdef", 6), "012345…");
    }
}
