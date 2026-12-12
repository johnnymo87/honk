//! WebSocket client and JSON-RPC transport for honkd.

use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::Message;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListOpts {
    pub cwd: Option<String>,
    pub max_pages: usize,
    /// Stop paginating once at least this many matching entries have been
    /// collected, returning at most `limit` entries. `None` = unlimited.
    pub limit: Option<usize>,
    /// Include only sessions whose recency (`last_message_at`, else `updated_at`)
    /// is at or after this Unix timestamp (seconds). Stops paginating after any
    /// page that contains an entry older than `since_unix`.
    pub since_unix: Option<i64>,
    /// Exclude sessions with `archived_at.is_some()`.
    pub exclude_archived: bool,
    /// Keep only sessions whose `session_id` is in this set, and stop paginating
    /// early once every requested id has been seen. `None` = no id filter.
    /// `Some(empty)` returns an empty vec with zero RPCs.
    pub ids: Option<Vec<String>>,
}

impl Default for ListOpts {
    fn default() -> Self {
        Self {
            cwd: None,
            max_pages: Self::DEFAULT_MAX_PAGES,
            limit: None,
            since_unix: None,
            exclude_archived: false,
            ids: None,
        }
    }
}

impl ListOpts {
    pub const DEFAULT_MAX_PAGES: usize = 100;

    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_cwd(mut self, cwd: impl Into<String>) -> Self {
        self.cwd = Some(cwd.into());
        self
    }

    pub fn with_max_pages(mut self, max_pages: usize) -> Self {
        self.max_pages = max_pages;
        self
    }

    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn with_since_unix(mut self, since_unix: i64) -> Self {
        self.since_unix = Some(since_unix);
        self
    }

    pub fn with_exclude_archived(mut self, exclude_archived: bool) -> Self {
        self.exclude_archived = exclude_archived;
        self
    }

    pub fn with_ids(mut self, ids: Vec<String>) -> Self {
        self.ids = Some(ids);
        self
    }
}

/// Parse an RFC 3339 timestamp (`YYYY-MM-DDTHH:MM:SS[.frac](Z|+HH:MM|-HH:MM)`)
/// into Unix seconds. Returns `None` on malformed input.
pub fn parse_rfc3339_unix(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    // Minimum length: "YYYY-MM-DDTHH:MM:SSZ" = 20 bytes
    if b.len() < 20 {
        return None;
    }
    if b[4] != b'-' || b[7] != b'-' || (b[10] != b'T' && b[10] != b't' && b[10] != b' ') {
        return None;
    }
    if b[13] != b':' || b[16] != b':' {
        return None;
    }
    let parse_u32 = |slice: &[u8]| -> Option<u32> {
        let mut v: u32 = 0;
        for &c in slice {
            if !c.is_ascii_digit() {
                return None;
            }
            v = v * 10 + (c - b'0') as u32;
        }
        Some(v)
    };
    let year = parse_u32(&b[0..4])? as i64;
    let month = parse_u32(&b[5..7])?;
    let day = parse_u32(&b[8..10])?;
    let hour = parse_u32(&b[11..13])? as i64;
    let min = parse_u32(&b[14..16])? as i64;
    let sec = parse_u32(&b[17..19])? as i64;

    if !(1..=12).contains(&month) || hour > 23 || min > 59 || sec > 60 {
        return None;
    }
    let leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if leap {
                29
            } else {
                28
            }
        }
        _ => return None,
    };
    if day == 0 || day > max_day {
        return None;
    }

    // Optional fractional seconds
    let mut pos = 19;
    if pos < b.len() && b[pos] == b'.' {
        pos += 1;
        let frac_start = pos;
        while pos < b.len() && b[pos].is_ascii_digit() {
            pos += 1;
        }
        if pos == frac_start {
            return None;
        }
    }

    // Timezone: Z/z or (+|-)HH:MM
    if pos >= b.len() {
        return None;
    }
    let offset_secs: i64 = match b[pos] {
        b'Z' | b'z' => {
            if pos + 1 != b.len() {
                return None;
            }
            0
        }
        b'+' | b'-' => {
            if pos + 6 != b.len() || b[pos + 3] != b':' {
                return None;
            }
            let sign: i64 = if b[pos] == b'+' { 1 } else { -1 };
            let oh = parse_u32(&b[pos + 1..pos + 3])? as i64;
            let om = parse_u32(&b[pos + 4..pos + 6])? as i64;
            if oh > 23 || om > 59 {
                return None;
            }
            sign * (oh * 3600 + om * 60)
        }
        _ => return None,
    };

    // Howard Hinnant's civil-to-days algorithm (days since 1970-01-01).
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = month as i64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + day as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;

    Some(days * 86_400 + hour * 3600 + min * 60 + sec - offset_secs)
}

/// Parse a human duration like `30s`, `15m`, `48h`, `7d`, `2w` into seconds.
pub fn parse_duration_secs(s: &str) -> Result<u64, String> {
    let s = s.trim();
    let Some((last_idx, unit)) = s.char_indices().last() else {
        return Err(format!(
            "invalid duration '{s}': expected <number><s|m|h|d|w> (e.g. 48h, 7d)"
        ));
    };
    let num_str = &s[..last_idx];
    if num_str.is_empty() {
        return Err(format!(
            "invalid duration '{s}': expected <number><s|m|h|d|w> (e.g. 48h, 7d)"
        ));
    }
    let mult: u64 = match unit {
        's' => 1,
        'm' => 60,
        'h' => 3600,
        'd' => 86_400,
        'w' => 7 * 86_400,
        _ => {
            return Err(format!(
                "invalid duration '{s}': expected <number><s|m|h|d|w> (e.g. 48h, 7d)"
            ));
        }
    };
    let n: u64 = num_str.parse().map_err(|_| {
        format!("invalid duration '{s}': expected <number><s|m|h|d|w> (e.g. 48h, 7d)")
    })?;
    if n == 0 {
        return Err("duration must be greater than zero".to_string());
    }
    n.checked_mul(mult)
        .ok_or_else(|| format!("duration '{s}' is too large"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionEntry {
    pub session_id: String,
    pub held: bool,
    pub running: bool,
    pub title: String,
    pub cwd: String,
    /// goose's `updatedAt` (RFC 3339), when it sends one.
    pub updated_at: Option<String>,
    /// `_meta.lastMessageAt` (RFC 3339).
    pub last_message_at: Option<String>,
    /// `_meta.archivedAt` (RFC 3339); set only for archived sessions.
    pub archived_at: Option<String>,
    /// `_meta.sessionType`: `acp`, `user`, `scheduled`, ...
    pub session_type: Option<String>,
    /// `_meta.hasRecipe`: true for recipe runs (lanes, stall-watch coordinators).
    pub has_recipe: Option<bool>,
    /// `_meta.honk.pending`: requests from goose (permission prompts,
    /// elicitations) waiting on an answer. `None` from an older honkd.
    pub pending_requests: Option<u64>,
    /// `_meta.honk.error`: why the session's last turn failed, if it did
    /// recently. `None` from an older honkd too.
    pub last_error: Option<TurnError>,
}

/// A failed last turn, as honkd reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnError {
    /// `network`, `provider`, `context_length`, ... from goose, or honkd's
    /// `rpc` (an error reply) and `interrupted` (goose restarted mid-turn).
    pub kind: String,
    pub message: String,
    /// Unix seconds when honkd recorded it.
    pub at: Option<u64>,
}

impl TurnError {
    fn from_meta(v: &Value) -> Option<Self> {
        Some(Self {
            kind: v.get("kind")?.as_str()?.to_string(),
            message: v
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            at: v.get("at").and_then(Value::as_u64),
        })
    }

    fn to_json(&self) -> Value {
        json!({ "kind": self.kind, "message": self.message, "at": self.at })
    }
}

impl SessionEntry {
    /// Parse one entry of a `session/list` result: goose's ACP `SessionInfo`
    /// plus the `_meta.honk.{held,running}` that honkd adds. Every field is
    /// optional on the wire; missing ones become empty, `false` or `None`.
    pub fn from_list_entry(s: &Value) -> Self {
        let str_at = |v: Option<&Value>| v.and_then(Value::as_str).map(String::from);
        Self {
            session_id: str_at(s.get("sessionId").or_else(|| s.get("id"))).unwrap_or_default(),
            title: str_at(s.get("title").or_else(|| s.get("name"))).unwrap_or_default(),
            cwd: str_at(s.get("cwd").or_else(|| s.pointer("/_meta/workingDir")))
                .unwrap_or_default(),
            held: s
                .pointer("/_meta/honk/held")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            running: s
                .pointer("/_meta/honk/running")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            updated_at: str_at(s.get("updatedAt")),
            last_message_at: str_at(s.pointer("/_meta/lastMessageAt")),
            archived_at: str_at(s.pointer("/_meta/archivedAt")),
            session_type: str_at(s.pointer("/_meta/sessionType")),
            has_recipe: s.pointer("/_meta/hasRecipe").and_then(Value::as_bool),
            pending_requests: s.pointer("/_meta/honk/pending").and_then(Value::as_u64),
            last_error: s
                .pointer("/_meta/honk/error")
                .and_then(TurnError::from_meta),
        }
    }

    /// The object `honk list --json` prints for this session. A machine
    /// contract (workstation's oc-session-list reads it): every key is always
    /// present, and an unknown value is `null` rather than a missing key.
    pub fn to_json(&self) -> Value {
        json!({
            "sessionId": self.session_id,
            "title": self.title,
            "cwd": self.cwd,
            "held": self.held,
            "running": self.running,
            "updatedAt": self.updated_at,
            "lastMessageAt": self.last_message_at,
            "archivedAt": self.archived_at,
            "sessionType": self.session_type,
            "hasRecipe": self.has_recipe,
            "pendingRequests": self.pending_requests,
            "lastError": self.last_error.as_ref().map(TurnError::to_json),
        })
    }

    /// Formats one line per session:
    /// `{sessionId}  {held (running)|held (idle)|     running|    }  {title}  {cwd}`
    pub fn format_line(&self) -> String {
        format_session_line(
            &self.session_id,
            self.held,
            self.running,
            &self.title,
            &self.cwd,
        )
    }
}

pub fn format_session_line(
    session_id: &str,
    held: bool,
    running: bool,
    title: &str,
    cwd: &str,
) -> String {
    let state = match (held, running) {
        (true, true) => "held (running)",
        (true, false) => "held (idle)",
        (false, true) => "     running",
        (false, false) => "    ",
    };
    format!("{session_id}  {state}  {title}  {cwd}")
}

/// `honk list --json` output: one JSON array of [`SessionEntry::to_json`] objects.
pub fn sessions_json(entries: &[SessionEntry]) -> String {
    Value::Array(entries.iter().map(SessionEntry::to_json).collect()).to_string()
}

use url::Url;

/// Normalizes a URL to a WebSocket URL ending in `/acp`, preserving queries and handling trailing slashes.
pub fn normalize_ws_url(url: &str) -> String {
    let trimmed = url.trim();
    let has_scheme = trimmed.contains("://");
    let url_str = if has_scheme {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    };

    let Ok(mut parsed) = Url::parse(&url_str) else {
        return trimmed.to_string();
    };

    let new_scheme = match parsed.scheme() {
        "https" | "wss" => "wss",
        _ => "ws",
    };
    let _ = parsed.set_scheme(new_scheme);

    let path = parsed.path().trim_end_matches('/').to_string();
    if path.is_empty() || path == "/" {
        parsed.set_path("/acp");
    } else if path.ends_with("/acp") {
        parsed.set_path(&path);
    } else {
        parsed.set_path(&format!("{path}/acp"));
    }

    parsed.to_string()
}

/// Resolves the base honk state directory from `$XDG_STATE_HOME/honk`
/// (fallback `~/.local/state/honk`).
pub fn honk_state_dir() -> anyhow::Result<std::path::PathBuf> {
    if let Ok(xdg) = std::env::var("XDG_STATE_HOME")
        && !xdg.trim().is_empty()
    {
        Ok(std::path::PathBuf::from(xdg.trim()).join("honk"))
    } else if let Ok(home) = std::env::var("HOME")
        && !home.trim().is_empty()
    {
        Ok(std::path::PathBuf::from(home.trim()).join(".local/state/honk"))
    } else {
        anyhow::bail!("cannot resolve honk state dir: XDG_STATE_HOME and HOME unset");
    }
}

/// Resolves the honkd secret from:
/// 1. explicit `--secret` argument
/// 2. `$HONK_SECRET` environment variable
/// 3. `$XDG_STATE_HOME/honk/secret`
/// 4. `~/.local/state/honk/secret`
pub fn resolve_secret(secret_arg: Option<&str>) -> anyhow::Result<String> {
    if let Some(s) = secret_arg
        && !s.trim().is_empty()
    {
        return Ok(s.trim().to_string());
    }
    if let Ok(s) = std::env::var("HONK_SECRET")
        && !s.trim().is_empty()
    {
        return Ok(s.trim().to_string());
    }
    let secret_path = honk_state_dir()
        .map_err(|_| anyhow::anyhow!("cannot find honk secret: HONK_SECRET unset and HOME unset"))?
        .join("secret");

    let content = std::fs::read_to_string(&secret_path).map_err(|e| {
        anyhow::anyhow!("failed to read secret from {}: {e}", secret_path.display())
    })?;
    let secret = content.trim().to_string();
    if secret.is_empty() {
        anyhow::bail!("secret file at {} is empty", secret_path.display());
    }
    Ok(secret)
}

pub struct Client {
    ws: WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    next_req_id: u64,
}

pub async fn connect_and_initialize(
    url: &str,
    secret: &str,
) -> anyhow::Result<(
    WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    Value,
)> {
    let ws_url = normalize_ws_url(url);
    let mut req = ws_url.into_client_request()?;
    req.headers_mut().insert(
        "x-secret-key",
        secret
            .parse()
            .map_err(|e| anyhow::anyhow!("invalid secret header: {e}"))?,
    );

    let (mut ws, _) = match tokio_tungstenite::connect_async(req).await {
        Ok(pair) => pair,
        Err(tokio_tungstenite::tungstenite::Error::Http(resp))
            if resp.status().as_u16() == 401 || resp.status().as_u16() == 403 =>
        {
            anyhow::bail!("fatal: authentication failed (HTTP {})", resp.status());
        }
        Err(e) => return Err(e.into()),
    };

    // Send honk-aware initialize
    let init_req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": 1,
            "clientCapabilities": {},
            "_meta": { "honk": {} }
        }
    });
    ws.send(Message::Text(init_req.to_string().into()))
        .await
        .map_err(|e| anyhow::anyhow!("failed to send initialize request: {e}"))?;

    let init_res = loop {
        match ws.next().await {
            Some(Ok(Message::Text(t))) => {
                if let Ok(v) = serde_json::from_str::<Value>(&t)
                    && v.get("id") == Some(&json!(1))
                {
                    break v;
                }
            }
            Some(Ok(Message::Ping(payload))) => {
                let _ = ws.send(Message::Pong(payload)).await;
            }
            Some(Ok(Message::Close(_))) => {
                anyhow::bail!("connection closed while awaiting initialize response");
            }
            Some(Err(e)) => return Err(e.into()),
            None => anyhow::bail!("stream ended while awaiting initialize response"),
            _ => {}
        }
    };

    if let Some(err) = init_res.get("error") {
        anyhow::bail!("fatal: honkd initialize failed: {err}");
    }

    let init_result = init_res.get("result").cloned().unwrap_or(init_res);
    Ok((ws, init_result))
}

impl Client {
    pub async fn connect(url: &str, secret: &str) -> anyhow::Result<Self> {
        let (ws, _init_result) = connect_and_initialize(url, secret).await?;
        Ok(Self { ws, next_req_id: 2 })
    }

    pub async fn request(&mut self, method: &str, params: Value) -> anyhow::Result<u64> {
        let id = self.next_req_id;
        self.next_req_id += 1;
        let req = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        self.ws
            .send(Message::Text(req.to_string().into()))
            .await
            .map_err(|e| anyhow::anyhow!("failed to send {method} request: {e}"))?;
        Ok(id)
    }

    /// Sends a JSON-RPC request and awaits the matching response by id.
    ///
    /// NOTE: Preflight-only. Any session notifications or unsolicited frames
    /// received while awaiting the response are dropped. For full session streaming
    /// and frame processing, use `request` followed by `next_frame`.
    pub async fn call(&mut self, method: &str, params: Value) -> anyhow::Result<Value> {
        let id = self.request(method, params).await?;
        loop {
            match self.ws.next().await {
                Some(Ok(Message::Text(t))) => {
                    if let Ok(v) = serde_json::from_str::<Value>(&t)
                        && v.get("id") == Some(&json!(id))
                    {
                        return Ok(v);
                    }
                }
                Some(Ok(Message::Ping(payload))) => {
                    let _ = self.ws.send(Message::Pong(payload)).await;
                }
                Some(Ok(Message::Close(_))) => {
                    anyhow::bail!("connection closed while awaiting response for request {id}");
                }
                Some(Err(e)) => return Err(e.into()),
                None => anyhow::bail!("stream ended while awaiting response for request {id}"),
                _ => {}
            }
        }
    }

    pub async fn next_frame(&mut self) -> anyhow::Result<Option<Value>> {
        while let Some(msg_res) = self.ws.next().await {
            match msg_res {
                Ok(Message::Text(t)) => {
                    if let Ok(v) = serde_json::from_str::<Value>(&t) {
                        return Ok(Some(v));
                    }
                }
                Ok(Message::Ping(payload)) => {
                    let _ = self.ws.send(Message::Pong(payload)).await;
                }
                Ok(Message::Close(_)) => return Ok(None),
                Ok(_) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(None)
    }

    pub async fn list_sessions(&mut self) -> anyhow::Result<Vec<SessionEntry>> {
        self.list_sessions_with(ListOpts::default()).await
    }

    pub async fn list_sessions_with(
        &mut self,
        opts: ListOpts,
    ) -> anyhow::Result<Vec<SessionEntry>> {
        if opts.limit == Some(0) {
            return Ok(Vec::new());
        }
        let wanted_ids: Option<std::collections::HashSet<&str>> = opts.ids.as_ref().map(|ids| {
            ids.iter()
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .collect()
        });
        if wanted_ids.as_ref().is_some_and(|w| w.is_empty()) {
            return Ok(Vec::new());
        }

        let max_pages = if opts.max_pages == 0 {
            ListOpts::DEFAULT_MAX_PAGES
        } else {
            opts.max_pages
        };

        let mut entries = Vec::new();
        let mut current_cursor: Option<String> = None;
        let mut seen_cursors = std::collections::HashSet::new();
        let mut found_ids = std::collections::HashSet::new();
        let mut pages_fetched = 0;

        loop {
            if pages_fetched >= max_pages {
                break;
            }

            let mut params = serde_json::Map::new();
            if let Some(ref cwd) = opts.cwd {
                params.insert("cwd".to_string(), json!(cwd));
            }
            if let Some(ref cursor) = current_cursor {
                params.insert("cursor".to_string(), json!(cursor));
            }

            let res = self.call("session/list", Value::Object(params)).await?;
            if let Some(err) = res.get("error") {
                anyhow::bail!("session/list returned error: {err}");
            }

            let sessions_val = res
                .pointer("/result/sessions")
                .or_else(|| res.get("sessions"))
                .and_then(Value::as_array)
                .ok_or_else(|| anyhow::anyhow!("missing sessions array in response: {res}"))?;

            let mut reached_cutoff = false;
            for s in sessions_val {
                let entry = SessionEntry::from_list_entry(s);

                // Check recency cutoff first so early-stop fires even when
                // `--ids` or `--no-archived` drops the older entry.
                let mut before_cutoff = false;
                if let Some(cutoff) = opts.since_unix {
                    let ts = entry
                        .last_message_at
                        .as_deref()
                        .and_then(parse_rfc3339_unix)
                        .or_else(|| entry.updated_at.as_deref().and_then(parse_rfc3339_unix));
                    match ts {
                        Some(t) if t < cutoff => {
                            reached_cutoff = true;
                            before_cutoff = true;
                        }
                        None => {
                            before_cutoff = true;
                        }
                        Some(_) => {}
                    }
                }

                if let Some(ref wanted) = wanted_ids {
                    if !wanted.contains(entry.session_id.as_str()) {
                        continue;
                    }
                    // Record that we saw this id even if filtered out by
                    // --no-archived or --since so pagination can still stop.
                    found_ids.insert(entry.session_id.clone());
                }

                if before_cutoff {
                    continue;
                }
                if opts.exclude_archived && entry.archived_at.is_some() {
                    continue;
                }

                entries.push(entry);
                if opts.limit.is_some_and(|lim| entries.len() >= lim) {
                    break;
                }
            }

            pages_fetched += 1;

            if opts.limit.is_some_and(|lim| entries.len() >= lim) {
                break;
            }
            if wanted_ids
                .as_ref()
                .is_some_and(|wanted| found_ids.len() >= wanted.len())
            {
                break;
            }
            if reached_cutoff {
                break;
            }

            let next_cursor = res
                .pointer("/result/nextCursor")
                .or_else(|| res.get("nextCursor"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(String::from);

            match next_cursor {
                Some(cursor) => {
                    if !seen_cursors.insert(cursor.clone()) {
                        break;
                    }
                    current_cursor = Some(cursor);
                }
                None => break,
            }
        }

        Ok(entries)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_rfc3339_unix() {
        assert_eq!(parse_rfc3339_unix("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(
            parse_rfc3339_unix("2026-12-12T00:33:48Z"),
            Some(1_797_035_628)
        );
        assert_eq!(
            parse_rfc3339_unix("2026-12-12T00:33:48+00:00"),
            Some(1_797_035_628)
        );
        assert_eq!(
            parse_rfc3339_unix("2026-12-11T19:33:48-05:00"),
            Some(1_797_035_628)
        );
        assert_eq!(
            parse_rfc3339_unix("2026-12-12T06:03:48.123456+05:30"),
            Some(1_797_035_628)
        );
        // Leap day valid in 2024, invalid in 2026
        assert!(parse_rfc3339_unix("2024-02-29T12:00:00Z").is_some());
        assert_eq!(parse_rfc3339_unix("2026-02-29T12:00:00Z"), None);
        // Malformed
        assert_eq!(parse_rfc3339_unix(""), None);
        assert_eq!(parse_rfc3339_unix("2026-12-12"), None);
        assert_eq!(parse_rfc3339_unix("2026-13-01T00:00:00Z"), None);
        assert_eq!(parse_rfc3339_unix("2026-12-12T00:00:00"), None);
        assert_eq!(parse_rfc3339_unix("2026-12-12T00:00:00.Z"), None);
    }

    #[test]
    fn test_parse_duration_secs() {
        assert_eq!(parse_duration_secs("30s"), Ok(30));
        assert_eq!(parse_duration_secs("15m"), Ok(900));
        assert_eq!(parse_duration_secs("48h"), Ok(48 * 3600));
        assert_eq!(parse_duration_secs("7d"), Ok(7 * 86_400));
        assert_eq!(parse_duration_secs("2w"), Ok(14 * 86_400));
        assert!(parse_duration_secs("0h").is_err());
        assert!(parse_duration_secs("").is_err());
        assert!(parse_duration_secs("7x").is_err());
        assert!(parse_duration_secs("-5h").is_err());
        assert!(parse_duration_secs("48").is_err());
        assert!(parse_duration_secs("5µ").is_err());
        assert!(parse_duration_secs("é").is_err());
    }

    #[test]
    fn test_format_session_line() {
        // held and running
        let line1 = format_session_line("ses_1", true, true, "Build project", "/path/to/work");
        assert_eq!(line1, "ses_1  held (running)  Build project  /path/to/work");

        // held and not running
        let line2 = format_session_line("ses_2", true, false, "Idle session", "/path/to/work");
        assert_eq!(line2, "ses_2  held (idle)  Idle session  /path/to/work");

        // not held and running
        let line3 = format_session_line("ses_3", false, true, "Running detached", "/path/to/work");
        assert_eq!(
            line3,
            "ses_3       running  Running detached  /path/to/work"
        );

        // not held and not running
        let line4 = format_session_line("ses_4", false, false, "Old session", "/path/to/work");
        assert_eq!(line4, "ses_4        Old session  /path/to/work");
    }

    #[test]
    fn test_from_list_entry_reads_goose_meta_and_honk_state() {
        // The shape goose's ACP session/list returns, with honkd's `_meta.honk` added.
        let v = json!({
            "sessionId": "20261016_222",
            "cwd": "/work/honk",
            "title": "Honk TUI",
            "updatedAt": "2026-10-19T22:33:01+00:00",
            "_meta": {
                "messageCount": 12,
                "createdAt": "2026-10-16T10:00:00Z",
                "lastMessageAt": "2026-10-19T22:33:00Z",
                "userSetName": false,
                "sessionType": "acp",
                "hasRecipe": false,
                "workingDir": "/work/honk",
                "honk": { "held": true, "running": true, "pending": 2 }
            }
        });
        let e = SessionEntry::from_list_entry(&v);
        assert_eq!(e.session_id, "20261016_222");
        assert_eq!(e.title, "Honk TUI");
        assert_eq!(e.cwd, "/work/honk");
        assert!(e.held);
        assert!(e.running);
        assert_eq!(e.updated_at.as_deref(), Some("2026-10-19T22:33:01+00:00"));
        assert_eq!(e.last_message_at.as_deref(), Some("2026-10-19T22:33:00Z"));
        assert_eq!(e.archived_at, None);
        assert_eq!(e.session_type.as_deref(), Some("acp"));
        assert_eq!(e.has_recipe, Some(false));
        assert_eq!(e.pending_requests, Some(2));
        assert_eq!(e.last_error, None);
    }

    #[test]
    fn test_from_list_entry_reads_the_last_turn_error() {
        let with_error = |error: Value| {
            SessionEntry::from_list_entry(&json!({
                "sessionId": "s1",
                "_meta": { "honk": { "held": false, "running": false, "pending": 0, "error": error } }
            }))
        };
        let e = with_error(
            json!({ "kind": "network", "message": "connection reset", "at": 1_760_000_000 }),
        );
        assert_eq!(
            e.last_error,
            Some(TurnError {
                kind: "network".into(),
                message: "connection reset".into(),
                at: Some(1_760_000_000),
            })
        );
        assert_eq!(
            e.to_json()["lastError"],
            json!({ "kind": "network", "message": "connection reset", "at": 1_760_000_000 })
        );
        assert_eq!(with_error(Value::Null).last_error, None);
        assert_eq!(with_error(json!({ "message": "no kind" })).last_error, None);
    }

    #[test]
    fn test_from_list_entry_tolerates_missing_fields() {
        // An older goose (or a bare stub) sends none of the optional fields.
        let v = json!({ "id": "s1", "name": "n", "_meta": { "workingDir": "/w" } });
        let e = SessionEntry::from_list_entry(&v);
        assert_eq!(e.session_id, "s1");
        assert_eq!(e.title, "n");
        assert_eq!(e.cwd, "/w");
        assert!(!e.held);
        assert!(!e.running);
        assert_eq!(e.updated_at, None);
        assert_eq!(e.last_message_at, None);
        assert_eq!(e.archived_at, None);
        assert_eq!(e.session_type, None);
        assert_eq!(e.has_recipe, None);
        assert_eq!(e.pending_requests, None);
        assert_eq!(e.last_error, None);
    }

    #[test]
    fn test_to_json_is_the_machine_contract() {
        // oc-session-list (workstation) parses exactly these keys. Every key is
        // always present; unknown values are null rather than omitted.
        let v = json!({
            "sessionId": "20261019_2",
            "cwd": "/state/coord",
            "title": "stallwatch-x",
            "updatedAt": "2026-10-19T22:27:10+00:00",
            "_meta": {
                "archivedAt": "2026-10-19T23:00:00Z",
                "sessionType": "acp",
                "hasRecipe": true,
                "honk": { "held": true, "running": false, "pending": 0 }
            }
        });
        let got = SessionEntry::from_list_entry(&v).to_json();
        assert_eq!(
            got,
            json!({
                "sessionId": "20261019_2",
                "title": "stallwatch-x",
                "cwd": "/state/coord",
                "held": true,
                "running": false,
                "updatedAt": "2026-10-19T22:27:10+00:00",
                "lastMessageAt": null,
                "archivedAt": "2026-10-19T23:00:00Z",
                "sessionType": "acp",
                "hasRecipe": true,
                "pendingRequests": 0,
                "lastError": null
            })
        );
    }

    #[test]
    fn test_sessions_json_is_an_array() {
        let entries = vec![
            SessionEntry::from_list_entry(&json!({ "sessionId": "a" })),
            SessionEntry::from_list_entry(&json!({ "sessionId": "b" })),
        ];
        let out = sessions_json(&entries);
        let parsed: Value = serde_json::from_str(&out).unwrap();
        let arr = parsed.as_array().unwrap();
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["sessionId"], "a");
        assert_eq!(arr[1]["sessionId"], "b");
        assert_eq!(sessions_json(&[]), "[]");
    }

    #[test]
    fn test_normalize_ws_url() {
        assert_eq!(
            normalize_ws_url("http://127.0.0.1:4280/acp"),
            "ws://127.0.0.1:4280/acp"
        );
        assert_eq!(
            normalize_ws_url("ws://127.0.0.1:4280/acp"),
            "ws://127.0.0.1:4280/acp"
        );
        assert_eq!(
            normalize_ws_url("127.0.0.1:4280"),
            "ws://127.0.0.1:4280/acp"
        );
        assert_eq!(
            normalize_ws_url("http://127.0.0.1:4280"),
            "ws://127.0.0.1:4280/acp"
        );
        assert_eq!(
            normalize_ws_url("https://example.com/acp"),
            "wss://example.com/acp"
        );
        assert_eq!(
            normalize_ws_url("http://127.0.0.1:4280/"),
            "ws://127.0.0.1:4280/acp"
        );
        assert_eq!(
            normalize_ws_url("http://127.0.0.1:4280/acp/"),
            "ws://127.0.0.1:4280/acp"
        );
        assert_eq!(
            normalize_ws_url("http://127.0.0.1:4280?token=abc"),
            "ws://127.0.0.1:4280/acp?token=abc"
        );
        assert_eq!(
            normalize_ws_url("http://127.0.0.1:4280/?token=abc"),
            "ws://127.0.0.1:4280/acp?token=abc"
        );
        assert_eq!(
            normalize_ws_url("http://127.0.0.1:4280/acp?token=abc"),
            "ws://127.0.0.1:4280/acp?token=abc"
        );
        assert_eq!(
            normalize_ws_url("http://127.0.0.1:4280/acp/?token=abc"),
            "ws://127.0.0.1:4280/acp?token=abc"
        );
    }
}
