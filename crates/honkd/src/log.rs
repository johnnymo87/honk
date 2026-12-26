use anyhow::Result;
use axum::extract::ws::Utf8Bytes;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// One logged frame. The frame is held as its serialized JSON text, not a `serde_json::Value`:
/// a `Value` tree costs ~7x its JSON size, and an actor holds every entry of its session's
/// log for as long as it lives (honk-9qf.37). The text is refcounted, so replaying it to a
/// viewer shares the bytes instead of copying them.
#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    pub seq: u64,
    pub upstream_id: Option<u64>,
    raw: Utf8Bytes,
}

impl Entry {
    pub fn new(seq: u64, upstream_id: Option<u64>, frame: &Value) -> Self {
        Self {
            seq,
            upstream_id,
            raw: Utf8Bytes::from(frame.to_string()),
        }
    }

    /// The frame's JSON text, exactly as logged (stamped with `_meta.honk`).
    pub fn raw(&self) -> &Utf8Bytes {
        &self.raw
    }

    /// Parse the frame. Allocates a full `Value` tree; use for rare inspection only.
    pub fn frame(&self) -> Value {
        // `raw` only ever comes from serializing a Value or from a line `open` parsed.
        serde_json::from_str(self.raw.as_str()).unwrap_or(Value::Null)
    }
}

#[derive(Debug, PartialEq)]
pub enum Resume<'a> {
    Delta(&'a [Entry]),
    Reset(&'a [Entry]),
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpstreamPageMeta {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub has_more: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_messages: Option<usize>,
}

#[derive(Serialize, Deserialize)]
struct LogHeader {
    epoch: u64,
    resume_from: Option<u64>,
    #[serde(flatten, default)]
    upstream: UpstreamPageMeta,
}

pub fn read_header_epoch(path: &Path) -> Result<u64> {
    let file = std::fs::File::open(path)?;
    let mut reader = std::io::BufReader::new(file);
    let mut first_line = String::new();
    std::io::BufRead::read_line(&mut reader, &mut first_line)?;
    let header: LogHeader = serde_json::from_str(&first_line)?;
    Ok(header.epoch)
}

#[derive(Serialize)]
struct BorrowedLogLine<'a> {
    seq: Option<u64>,
    id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    frame: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct RawLogLine<'a> {
    seq: Option<u64>,
    id: Option<u64>,
    #[serde(default, borrow)]
    frame: Option<&'a RawValue>,
}

/// Serialize one stamped frame: its log line (appended to `buf`) and its entry.
fn encode_line(
    buf: &mut String,
    seq: u64,
    upstream_id: Option<u64>,
    frame: &Value,
) -> Result<Entry> {
    let raw = serde_json::value::to_raw_value(frame)?;
    let line = BorrowedLogLine {
        seq: Some(seq),
        id: upstream_id,
        frame: Some(&raw),
    };
    buf.push_str(&serde_json::to_string(&line)?);
    buf.push('\n');
    Ok(Entry {
        seq,
        upstream_id,
        raw: Utf8Bytes::from(String::from(Box::<str>::from(raw))),
    })
}

fn stamp_frame(frame: &mut Value, epoch: u64, seq: u64, ts: Option<u64>) {
    if !frame.is_object() {
        return;
    }
    let params = match frame.get_mut("params") {
        Some(p) => p,
        None => {
            frame
                .as_object_mut()
                .unwrap()
                .insert("params".into(), serde_json::json!({}));
            frame.get_mut("params").unwrap()
        }
    };
    if !params.is_object() {
        *params = serde_json::json!({});
    }
    let meta = match params.get_mut("_meta") {
        Some(m) => m,
        None => {
            params
                .as_object_mut()
                .unwrap()
                .insert("_meta".into(), serde_json::json!({}));
            params.get_mut("_meta").unwrap()
        }
    };
    if !meta.is_object() {
        *meta = serde_json::json!({});
    }
    let effective_ts = ts.or_else(|| meta.pointer("/honk/ts").and_then(Value::as_u64));
    let honk_meta = match effective_ts {
        Some(t) => serde_json::json!({ "epoch": epoch, "seq": seq, "ts": t }),
        None => serde_json::json!({ "epoch": epoch, "seq": seq }),
    };
    meta.as_object_mut()
        .unwrap()
        .insert("honk".into(), honk_meta);
}

#[derive(Debug)]
pub struct SessionLog {
    path: PathBuf,
    file: std::fs::File,
    epoch: u64,
    resume_from: Option<u64>,
    upstream: UpstreamPageMeta,
    entries: Vec<Entry>,
    last_processed_id: Option<u64>,
}

impl SessionLog {
    /// New generation: write header + frames to a tmp file, fsync, rename. Used on every
    /// new connection and on `Acp-Replay: gap` (frames = export rebuild, ids None, plus any
    /// buffered live frames with their ids).
    pub fn create(
        path: &Path,
        epoch: u64,
        resume_from: Option<u64>,
        frames: Vec<(Option<u64>, Value)>,
    ) -> Result<Self> {
        Self::create_with_meta(
            path,
            epoch,
            resume_from,
            frames,
            UpstreamPageMeta::default(),
        )
    }

    pub fn create_with_meta(
        path: &Path,
        epoch: u64,
        resume_from: Option<u64>,
        frames: Vec<(Option<u64>, Value)>,
        upstream: UpstreamPageMeta,
    ) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
            }
        }
        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("session.jsonl");
        let tmp_path = path.with_file_name(format!(".{file_name}.tmp"));

        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut tmp_file = opts.open(&tmp_path)?;

        let header = LogHeader {
            epoch,
            resume_from,
            upstream: upstream.clone(),
        };
        let mut buf = serde_json::to_string(&header)?;
        buf.push('\n');

        let mut entries = Vec::with_capacity(frames.len());
        let mut last_upstream_id = resume_from;
        let mut seq = 0u64;

        for (upstream_id, mut frame) in frames {
            debug_assert_eq!(
                crate::rpc::kind(&frame),
                crate::rpc::Kind::Notification,
                "logged frame must be a notification (has method, no id)"
            );
            seq += 1;
            stamp_frame(&mut frame, epoch, seq, None);
            if let Some(id) = upstream_id {
                last_upstream_id = Some(last_upstream_id.map_or(id, |prev| prev.max(id)));
            }
            entries.push(encode_line(&mut buf, seq, upstream_id, &frame)?);
        }

        tmp_file.write_all(buf.as_bytes())?;
        tmp_file.sync_all()?;
        drop(tmp_file);

        std::fs::rename(&tmp_path, path)?;

        #[cfg(unix)]
        if let Some(parent) = path.parent() {
            let dir_file = std::fs::File::open(parent)?;
            dir_file.sync_all()?;
        }

        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)?;
        file.seek(SeekFrom::End(0))?;

        Ok(Self {
            path: path.to_path_buf(),
            file,
            epoch,
            resume_from,
            upstream,
            entries,
            last_processed_id: last_upstream_id,
        })
    }

    pub fn open(path: &Path) -> Result<Self> {
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)?;

        let metadata = file.metadata()?;
        let file_len = metadata.len() as usize;

        let mut data = Vec::with_capacity(file_len);
        file.read_to_end(&mut data)?;
        // One shared buffer: every entry's text is a refcounted slice of it.
        let data = bytes::Bytes::from(data);

        if data.is_empty() {
            anyhow::bail!("log file {} is empty", path.display());
        }

        let header_end = data
            .iter()
            .position(|&b| b == b'\n')
            .ok_or_else(|| anyhow::anyhow!("log file missing header newline"))?;

        let header_bytes = &data[..header_end];
        let header: LogHeader = serde_json::from_slice(header_bytes)?;
        let mut offset = header_end + 1;

        let epoch = header.epoch;
        let resume_from = header.resume_from;
        let upstream = header.upstream;
        let mut last_upstream_id = resume_from;
        let mut entries = Vec::new();
        let mut valid_file_len = offset;

        while offset < data.len() {
            let line_start = offset;
            let has_newline = data[offset..].iter().position(|&b| b == b'\n');
            let Some(pos) = has_newline else {
                // Final partial line (no trailing \n) -> truncate it
                break;
            };
            let line_end = offset + pos;
            let line_bytes = &data[line_start..line_end];
            let more_bytes_follow = line_end + 1 < data.len();

            match serde_json::from_slice::<RawLogLine>(line_bytes) {
                Ok(line) => {
                    if let Some(id) = line.id {
                        last_upstream_id = Some(last_upstream_id.map_or(id, |prev| prev.max(id)));
                    }
                    if let (Some(seq), Some(frame)) = (line.seq, line.frame) {
                        let raw = Utf8Bytes::try_from(data.slice_ref(frame.get().as_bytes()))
                            .map_err(|e| anyhow::anyhow!("log frame is not UTF-8: {e}"))?;
                        entries.push(Entry {
                            seq,
                            upstream_id: line.id,
                            raw,
                        });
                    }
                    valid_file_len = line_end + 1;
                    offset = line_end + 1;
                }
                Err(e) => {
                    if more_bytes_follow {
                        anyhow::bail!(
                            "corrupt log line in middle of log file {} at offset {line_start}: {e}",
                            path.display()
                        );
                    } else {
                        tracing::warn!(
                            path = %path.display(),
                            error = %e,
                            "final complete log line is unparseable; truncating"
                        );
                        break;
                    }
                }
            }
        }

        if valid_file_len < data.len() {
            file.set_len(valid_file_len as u64)?;
        }
        file.seek(SeekFrom::End(0))?;

        Ok(Self {
            path: path.to_path_buf(),
            file,
            epoch,
            resume_from,
            upstream,
            entries,
            last_processed_id: last_upstream_id,
        })
    }

    /// Stamp params._meta.honk = {epoch, seq, ts} and append as ONE write. Returns the stamped frames.
    pub fn append(&mut self, frames: Vec<(Option<u64>, Value)>) -> Result<Vec<Value>> {
        if frames.is_empty() {
            return Ok(Vec::new());
        }
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let mut stamped = Vec::with_capacity(frames.len());
        let mut new_entries = Vec::with_capacity(frames.len());
        let mut seq = self.head().seq;
        let mut buf = String::new();

        for (upstream_id, mut frame) in frames {
            debug_assert_eq!(
                crate::rpc::kind(&frame),
                crate::rpc::Kind::Notification,
                "appended frame must be a notification (has method, no id)"
            );
            seq += 1;
            stamp_frame(&mut frame, self.epoch, seq, Some(now_unix));
            if let Some(id) = upstream_id {
                self.last_processed_id =
                    Some(self.last_processed_id.map_or(id, |prev| prev.max(id)));
            }
            new_entries.push(encode_line(&mut buf, seq, upstream_id, &frame)?);
            stamped.push(frame);
        }

        self.file.write_all(buf.as_bytes())?;
        self.entries.extend(new_entries);
        Ok(stamped)
    }

    /// Id-only line: a session-stream frame that was processed but not logged.
    pub fn mark_processed(&mut self, id: u64) -> Result<()> {
        self.last_processed_id = Some(self.last_processed_id.map_or(id, |prev| prev.max(id)));
        let line = BorrowedLogLine {
            seq: None,
            id: Some(id),
            frame: None,
        };
        let mut buf = serde_json::to_string(&line)?;
        buf.push('\n');
        self.file.write_all(buf.as_bytes())?;
        Ok(())
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn head(&self) -> honk_wire::Cursor {
        honk_wire::Cursor {
            epoch: self.epoch,
            seq: self.entries.last().map_or(0, |e| e.seq),
        }
    }

    /// Last processed session-stream event id: max(resume_from, last id on any line, incl. id-only).
    pub fn last_upstream_id(&self) -> Option<u64> {
        self.last_processed_id
    }

    pub fn resume(&self, after: Option<&honk_wire::Cursor>) -> Resume<'_> {
        match after {
            Some(cursor) if cursor.epoch == self.epoch && cursor.seq <= self.head().seq => {
                let idx = self
                    .entries
                    .iter()
                    .position(|e| e.seq > cursor.seq)
                    .unwrap_or(self.entries.len());
                Resume::Delta(&self.entries[idx..])
            }
            _ => Resume::Reset(&self.entries),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn resume_from(&self) -> Option<u64> {
        self.resume_from
    }

    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    pub fn upstream_meta(&self) -> &UpstreamPageMeta {
        &self.upstream
    }

    pub fn read_redo_sidecar(&self) -> Result<Vec<Value>> {
        read_redo_sidecar(&self.path)
    }

    pub fn write_redo_sidecar(&self, frames: &[Value]) -> Result<()> {
        write_redo_sidecar(&self.path, frames)
    }

    pub fn prepend_redo_sidecar(&self, frames: &[Value]) -> Result<()> {
        prepend_redo_sidecar(&self.path, frames)
    }

    pub fn delete_redo_sidecar(&self) -> Result<()> {
        delete_redo_sidecar(&self.path)
    }
}

/// Returns the redo sidecar path for a session log: `<log stem>.redo.jsonl`.
pub fn redo_sidecar_path(log_path: &Path) -> PathBuf {
    let stem = log_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("session");
    log_path.with_file_name(format!("{stem}.redo.jsonl"))
}

/// Reads all frames from the redo sidecar file, oldest first.
/// Returns Ok(vec![]) if the file does not exist.
pub fn read_redo_sidecar(log_path: &Path) -> Result<Vec<Value>> {
    let path = redo_sidecar_path(log_path);
    if !path.exists() {
        return Ok(Vec::new());
    }
    let file = std::fs::File::open(&path)?;
    let reader = std::io::BufReader::new(file);
    use std::io::BufRead;
    let mut frames = Vec::new();
    for line in reader.lines() {
        let line = line?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let frame: Value = serde_json::from_str(trimmed)?;
        frames.push(frame);
    }
    Ok(frames)
}

/// Atomically writes frames to the redo sidecar file (or deletes it if frames is empty).
pub fn write_redo_sidecar(log_path: &Path, frames: &[Value]) -> Result<()> {
    let path = redo_sidecar_path(log_path);
    if frames.is_empty() {
        return delete_redo_sidecar(log_path);
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
        }
    }
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("redo.jsonl");
    let tmp_path = path.with_file_name(format!(".{file_name}.tmp"));

    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut tmp_file = opts.open(&tmp_path)?;
    for frame in frames {
        serde_json::to_writer(&mut tmp_file, frame)?;
        tmp_file.write_all(b"\n")?;
    }
    tmp_file.sync_all()?;
    drop(tmp_file);

    std::fs::rename(&tmp_path, &path)?;
    #[cfg(unix)]
    if let Some(parent) = path.parent()
        && let Ok(dir_file) = std::fs::File::open(parent)
    {
        let _ = dir_file.sync_all();
    }
    Ok(())
}

/// Prepends frames to the redo sidecar file (new frames become the oldest).
pub fn prepend_redo_sidecar(log_path: &Path, new_frames: &[Value]) -> Result<()> {
    if new_frames.is_empty() {
        return Ok(());
    }
    let mut existing = read_redo_sidecar(log_path)?;
    let mut combined = Vec::with_capacity(new_frames.len() + existing.len());
    combined.extend_from_slice(new_frames);
    combined.append(&mut existing);
    write_redo_sidecar(log_path, &combined)
}

/// Deletes the redo sidecar file if it exists.
pub fn delete_redo_sidecar(log_path: &Path) -> Result<()> {
    let path = redo_sidecar_path(log_path);
    if let Err(e) = std::fs::remove_file(&path)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        return Err(e.into());
    }
    Ok(())
}

pub fn last_usage_frame(entries: &[Entry]) -> Option<Value> {
    entries.iter().rev().find_map(|entry| {
        // A usage frame carries this literal; skip parsing the (many, large) frames without it.
        if !entry.raw.as_str().contains("\"usage_update\"") {
            return None;
        }
        let frame = entry.frame();
        if frame.get("method").and_then(Value::as_str) != Some("session/update") {
            return None;
        }
        honk_wire::usage(frame.pointer("/params/update")?)?;
        Some(frame)
    })
}

/// Returns a turn-aligned tail slice of `entries` containing at least `limit_blocks` distinct
/// blocks (non-block frames like `usage_update` do not increment the count), extended backwards
/// to the nearest preceding `BlockKey::User` block (up to `limit_blocks + 200` distinct blocks
/// for pathological single-turn histories) without splitting contiguous multi-chunk blocks.
///
/// Returns `(slice, next_before_seq)`, where `next_before_seq` is `Some(slice[0].seq)` when
/// earlier entries exist before the slice.
pub fn tail_slice_turn_aligned(entries: &[Entry], limit_blocks: usize) -> (&[Entry], Option<u64>) {
    if entries.is_empty() || limit_blocks == 0 {
        return (entries, None);
    }
    let cap = limit_blocks.saturating_add(200);
    let mut seen: std::collections::HashSet<honk_wire::BlockKey> = std::collections::HashSet::new();
    let mut cut_key: Option<honk_wire::BlockKey> = None;
    let mut start_idx = entries.len();
    let mut hit_prev_block = false;

    for i in (0..entries.len()).rev() {
        let frame = entries[i].frame();
        let Some(key) = frame
            .pointer("/params/update")
            .and_then(honk_wire::block_key)
        else {
            continue;
        };

        if let Some(ref ck) = cut_key {
            if &key == ck {
                start_idx = i;
                continue;
            }
            hit_prev_block = true;
            break;
        }

        let is_user = matches!(key, honk_wire::BlockKey::User(_));
        seen.insert(key.clone());

        if seen.len() >= limit_blocks && (is_user || seen.len() >= cap) {
            cut_key = Some(key);
            start_idx = i;
        }
    }

    if !hit_prev_block {
        start_idx = 0;
    }

    let before_seq = (start_idx > 0).then(|| entries[start_idx].seq);
    (&entries[start_idx..], before_seq)
}

/// Returns a turn-aligned slice ending strictly before `before_seq`.
pub fn page_before_turn_aligned(
    entries: &[Entry],
    before_seq: u64,
    limit_blocks: usize,
) -> (&[Entry], Option<u64>) {
    let end_idx = entries.partition_point(|e| e.seq < before_seq);
    tail_slice_turn_aligned(&entries[..end_idx], limit_blocks)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn chunk(msg_id: &str, text: &str) -> Value {
        crate::rpc::notification(
            "session/update",
            json!({
                "sessionId": "s",
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "messageId": msg_id,
                    "content": {
                        "type": "text",
                        "text": text,
                    }
                }
            }),
        )
    }

    fn usage_frame(used: u64, size: u64) -> Value {
        crate::rpc::notification(
            "session/update",
            json!({
                "sessionId": "s",
                "update": {
                    "sessionUpdate": "usage_update",
                    "used": used,
                    "size": size,
                }
            }),
        )
    }

    #[test]
    fn test_last_usage_frame() {
        let entries = vec![
            Entry::new(1, Some(1), &chunk("m1", "hello")),
            Entry::new(2, Some(2), &usage_frame(100, 200)),
            Entry::new(3, Some(3), &chunk("m2", "world")),
            Entry::new(4, Some(4), &usage_frame(150, 200)),
            Entry::new(5, Some(5), &chunk("m3", "!")),
        ];

        let found = last_usage_frame(&entries);
        assert!(found.is_some());
        let val = found.unwrap();
        assert_eq!(
            val.pointer("/params/update/used").and_then(Value::as_u64),
            Some(150)
        );

        let empty: Vec<Entry> = vec![];
        assert_eq!(last_usage_frame(&empty), None);

        let chunks_only = vec![Entry::new(1, Some(1), &chunk("m1", "hello"))];
        assert_eq!(last_usage_frame(&chunks_only), None);

        // Frame with method != "session/update" must be ignored
        let mut entries_with_custom = entries.clone();
        entries_with_custom.push(Entry::new(
            6,
            Some(6),
            &crate::rpc::notification(
                "_goose/unstable/session/update",
                json!({
                    "sessionId": "s",
                    "update": {
                        "sessionUpdate": "usage_update",
                        "used": 250,
                        "size": 200,
                    }
                }),
            ),
        ));
        let found_custom = last_usage_frame(&entries_with_custom);
        assert_eq!(
            found_custom
                .unwrap()
                .pointer("/params/update/used")
                .and_then(Value::as_u64),
            Some(150),
            "custom method must be ignored, returning previous session/update frame"
        );

        let custom_only = vec![Entry::new(
            1,
            Some(1),
            &crate::rpc::notification(
                "_goose/unstable/session/update",
                json!({
                    "sessionId": "s",
                    "update": {
                        "sessionUpdate": "usage_update",
                        "used": 250,
                        "size": 200,
                    }
                }),
            ),
        )];
        assert_eq!(last_usage_frame(&custom_only), None);
    }

    #[test]
    fn entries_hold_the_logged_json_text_across_append_and_reopen() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("s.jsonl");
        let mut log = SessionLog::create(&p, 2, None, vec![(None, chunk("m", "a"))]).unwrap();
        let stamped = log.append(vec![(Some(7), chunk("m", "b"))]).unwrap();
        assert_eq!(stamped.len(), 1);
        assert_eq!(log.entries()[1].frame(), stamped[0]);
        assert_eq!(log.entries()[1].raw().as_str(), stamped[0].to_string());

        let before: Vec<String> = log.entries().iter().map(|e| e.raw().to_string()).collect();
        drop(log);
        let reopened = SessionLog::open(&p).unwrap();
        let after: Vec<String> = reopened
            .entries()
            .iter()
            .map(|e| e.raw().to_string())
            .collect();
        assert_eq!(before, after, "reopen must yield the same frame text");
        assert_eq!(
            reopened.entries()[0]
                .frame()
                .pointer("/params/update/content/text")
                .and_then(Value::as_str),
            Some("a")
        );
        assert_eq!(reopened.entries()[1].upstream_id, Some(7));
    }

    #[test]
    fn reopen_keeps_epoch_seq_and_last_id_so_cursors_stay_valid() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("s.jsonl");
        let mut log = SessionLog::create(&p, 3, None, vec![]).unwrap();
        log.append(vec![
            (Some(10), chunk("m", "a")),
            (Some(11), chunk("m", "b")),
        ])
        .unwrap();
        let cur = log.head();
        drop(log);
        let log = SessionLog::open(&p).unwrap();
        assert_eq!(log.epoch(), 3);
        assert_eq!(read_header_epoch(&p).unwrap(), 3);
        assert_eq!(log.head(), cur);
        assert_eq!(log.last_upstream_id(), Some(11));
        assert!(matches!(
            log.resume(Some(&honk_wire::Cursor { epoch: 3, seq: 1 })),
            Resume::Delta(e) if e.len() == 1
        ));
        assert!(matches!(
            log.resume(Some(&honk_wire::Cursor { epoch: 2, seq: 1 })),
            Resume::Reset(_)
        ));
    }

    #[test]
    fn partial_trailing_line_is_truncated_on_open() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("s.jsonl");
        let mut log = SessionLog::create(&p, 1, None, vec![]).unwrap();
        log.append(vec![(Some(1), chunk("m", "a"))]).unwrap();
        drop(log);
        use std::io::Write;
        std::fs::OpenOptions::new()
            .append(true)
            .open(&p)
            .unwrap()
            .write_all(b"{\"seq\":2,\"id\":2,\"fra")
            .unwrap();
        let mut log = SessionLog::open(&p).unwrap();
        assert_eq!(log.last_upstream_id(), Some(1));
        log.append(vec![(Some(2), chunk("m", "b"))]).unwrap(); // seq 2 reused, file stays parseable
        assert_eq!(SessionLog::open(&p).unwrap().head().seq, 2);
    }

    #[test]
    fn create_from_export_records_resume_point_and_new_epoch() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("s.jsonl");
        let log =
            SessionLog::create(&p, 7, Some(40), vec![(None, chunk("m", "committed"))]).unwrap();
        assert_eq!(
            (log.epoch(), log.last_upstream_id(), log.head().seq),
            (7, Some(40), 1)
        );
    }

    #[test]
    fn id_only_lines_advance_last_processed_id_but_not_seq() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("s.jsonl");
        let mut log = SessionLog::create(&p, 1, None, vec![]).unwrap();
        log.append(vec![(Some(5), chunk("m", "a"))]).unwrap();
        log.mark_processed(6).unwrap(); // e.g. a prompt reply
        drop(log);
        let log = SessionLog::open(&p).unwrap();
        assert_eq!(log.last_upstream_id(), Some(6));
        assert_eq!(log.head().seq, 1);
    }

    #[test]
    fn resume_edge_cases_reset_on_none_or_future_seq() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("s.jsonl");
        let mut log = SessionLog::create(&p, 5, None, vec![]).unwrap();
        log.append(vec![(Some(1), chunk("m", "a")), (Some(2), chunk("m", "b"))])
            .unwrap();
        assert_eq!(log.head().seq, 2);

        // None -> Reset(all)
        match log.resume(None) {
            Resume::Reset(all) => assert_eq!(all.len(), 2),
            Resume::Delta(_) => panic!("expected Reset on None"),
        }

        // seq > head -> Reset(all)
        match log.resume(Some(&honk_wire::Cursor { epoch: 5, seq: 99 })) {
            Resume::Reset(all) => assert_eq!(all.len(), 2),
            Resume::Delta(_) => panic!("expected Reset on seq > head"),
        }

        // seq == head -> Delta(empty)
        match log.resume(Some(&honk_wire::Cursor { epoch: 5, seq: 2 })) {
            Resume::Delta(delta) => assert_eq!(delta.len(), 0),
            Resume::Reset(_) => panic!("expected Delta on seq == head"),
        }
    }

    #[test]
    fn frames_are_stamped_with_epoch_and_seq() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("s.jsonl");
        let mut log = SessionLog::create(&p, 4, None, vec![(None, chunk("m", "init"))]).unwrap();
        assert_eq!(
            honk_wire::frame_cursor(&log.entries[0].frame()),
            Some(honk_wire::Cursor { epoch: 4, seq: 1 })
        );
        assert!(
            log.entries[0]
                .frame()
                .pointer("/params/_meta/honk/ts")
                .is_none(),
            "SessionLog::create must not stamp wall-clock ts on historical export frames"
        );

        let entries = log
            .append(vec![(Some(10), chunk("m", "appended"))])
            .unwrap();
        assert_eq!(
            honk_wire::frame_cursor(&entries[0]),
            Some(honk_wire::Cursor { epoch: 4, seq: 2 })
        );
        assert!(
            entries[0]
                .pointer("/params/_meta/honk/ts")
                .and_then(Value::as_u64)
                .is_some(),
            "SessionLog::append must stamp unix ts"
        );

        // Rewriting via SessionLog::create (e.g. undo/redo/rebuild) must preserve
        // existing ts on carried frames while leaving fresh export frames unstamped.
        let preserved_ts = entries[0]
            .pointer("/params/_meta/honk/ts")
            .and_then(Value::as_u64)
            .unwrap();
        let p2 = d.path().join("s2.jsonl");
        let log2 = SessionLog::create(
            &p2,
            5,
            None,
            vec![(None, chunk("m", "export")), (None, entries[0].clone())],
        )
        .unwrap();
        assert!(
            log2.entries[0]
                .frame()
                .pointer("/params/_meta/honk/ts")
                .is_none()
        );
        assert_eq!(
            log2.entries[1]
                .frame()
                .pointer("/params/_meta/honk/ts")
                .and_then(Value::as_u64),
            Some(preserved_ts)
        );
    }

    #[test]
    fn middle_corruption_refuses_to_open() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("sessions").join("s.jsonl");
        let mut log = SessionLog::create(&p, 1, None, vec![]).unwrap();
        log.append(vec![(Some(1), chunk("m", "a")), (Some(2), chunk("m", "b"))])
            .unwrap();
        drop(log);

        // Check permissions of parent (sessions) and file
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&p).unwrap().permissions().mode() & 0o777,
                0o600
            );
            assert_eq!(
                std::fs::metadata(p.parent().unwrap())
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o700
            );
        }

        // Corrupt middle line (line 1 of 2 entries)
        let contents = std::fs::read_to_string(&p).unwrap();
        let mut lines: Vec<&str> = contents.lines().collect();
        assert_eq!(lines.len(), 3);
        lines[1] = "{\"seq\":1,not-valid-json}";
        let corrupted_data = lines.join("\n") + "\n";
        std::fs::write(&p, corrupted_data).unwrap();

        let res = SessionLog::open(&p);
        assert!(res.is_err());
        let err = res.unwrap_err().to_string();
        assert!(
            err.contains("middle"),
            "expected middle corruption error, got: {err}"
        );
    }

    #[test]
    fn final_complete_unparseable_line_is_truncated() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("s.jsonl");
        let mut log = SessionLog::create(&p, 1, None, vec![]).unwrap();
        log.append(vec![(Some(1), chunk("m", "a"))]).unwrap();
        drop(log);
        use std::io::Write;
        std::fs::OpenOptions::new()
            .append(true)
            .open(&p)
            .unwrap()
            .write_all(b"{\"seq\":2,invalid}\n")
            .unwrap();
        let log = SessionLog::open(&p).unwrap();
        assert_eq!(log.head().seq, 1);
    }

    #[test]
    fn test_redo_sidecar_lifecycle() {
        let d = tempfile::tempdir().unwrap();
        let log_p = d.path().join("sessions").join("ses_test.jsonl");
        let sidecar_p = redo_sidecar_path(&log_p);
        assert_eq!(
            sidecar_p,
            d.path().join("sessions").join("ses_test.redo.jsonl")
        );

        // 1. Read nonexistent sidecar returns empty Vec
        let empty = read_redo_sidecar(&log_p).unwrap();
        assert!(empty.is_empty());

        // 2. Prepend first batch (tail from undo 1)
        let frame1 = serde_json::json!({
            "method": "session/update",
            "params": {"update": {"messageId": "msg_1"}}
        });
        prepend_redo_sidecar(&log_p, std::slice::from_ref(&frame1)).unwrap();
        assert!(sidecar_p.exists());
        let frames = read_redo_sidecar(&log_p).unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0], frame1);

        // 3. Prepend second batch (tail from undo 2: older frames go to the front)
        let frame0 = serde_json::json!({
            "method": "session/update",
            "params": {"update": {"messageId": "msg_0"}}
        });
        prepend_redo_sidecar(&log_p, std::slice::from_ref(&frame0)).unwrap();
        let frames2 = read_redo_sidecar(&log_p).unwrap();
        assert_eq!(frames2.len(), 2);
        assert_eq!(frames2[0], frame0); // oldest first
        assert_eq!(frames2[1], frame1);

        // 4. Overwrite via write_redo_sidecar (e.g. after partial redo)
        write_redo_sidecar(&log_p, std::slice::from_ref(&frame1)).unwrap();
        let frames3 = read_redo_sidecar(&log_p).unwrap();
        assert_eq!(frames3.len(), 1);
        assert_eq!(frames3[0], frame1);

        // 5. Delete sidecar
        delete_redo_sidecar(&log_p).unwrap();
        assert!(!sidecar_p.exists());

        // 6. Delete again is idempotent (does not error)
        delete_redo_sidecar(&log_p).unwrap();
    }

    fn user_chunk(msg_id: &str, text: &str) -> Value {
        crate::rpc::notification(
            "session/update",
            json!({
                "sessionId": "s",
                "update": {
                    "sessionUpdate": "user_message_chunk",
                    "messageId": msg_id,
                    "content": {
                        "type": "text",
                        "text": text,
                    }
                }
            }),
        )
    }

    #[test]
    fn log_header_upstream_meta_round_trip_and_legacy_compat() {
        let legacy: LogHeader = serde_json::from_str(r#"{"epoch":1,"resume_from":null}"#).unwrap();
        assert_eq!(legacy.epoch, 1);
        assert_eq!(legacy.resume_from, None);
        assert_eq!(legacy.upstream, UpstreamPageMeta::default());
        assert_eq!(
            serde_json::to_string(&legacy).unwrap(),
            r#"{"epoch":1,"resume_from":null}"#
        );

        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("paged.jsonl");
        let meta = UpstreamPageMeta {
            has_more: true,
            before: Some("42".into()),
            total_messages: Some(1200),
        };
        let log = SessionLog::create_with_meta(
            &p,
            3,
            Some(9),
            vec![(None, user_chunk("u1", "hi"))],
            meta.clone(),
        )
        .unwrap();
        assert_eq!(log.upstream_meta(), &meta);
        drop(log);

        let reopened = SessionLog::open(&p).unwrap();
        assert_eq!(reopened.upstream_meta(), &meta);
        assert_eq!(reopened.epoch(), 3);
        assert_eq!(reopened.resume_from(), Some(9));
    }

    #[test]
    fn tail_slice_turn_aligned_small_and_multi_turn() {
        // Small log: no split
        let small = vec![
            Entry::new(1, None, &user_chunk("u1", "hello")),
            Entry::new(2, None, &chunk("a1", "world")),
        ];
        let (s, before) = tail_slice_turn_aligned(&small, 10);
        assert_eq!(s.len(), 2);
        assert_eq!(before, None);

        // Multi-turn log with multi-chunk blocks and usage frames
        let entries = vec![
            Entry::new(1, None, &user_chunk("u1", "first")),
            Entry::new(2, None, &chunk("a1", "r1")),
            Entry::new(3, None, &usage_frame(100, 1000)),
            Entry::new(4, None, &user_chunk("u2", "sec")),
            Entry::new(5, None, &user_chunk("u2", "ond")),
            Entry::new(6, None, &chunk("a2", "p1")),
            Entry::new(7, None, &chunk("a2", "p2")),
            Entry::new(8, None, &usage_frame(200, 1000)),
        ];

        // limit_blocks = 1 sees a2, extends to include all chunks of u2
        let (tail, before) = tail_slice_turn_aligned(&entries, 1);
        assert_eq!(
            tail.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![4, 5, 6, 7, 8]
        );
        assert_eq!(before, Some(4));

        // Walk to start with zero gaps or duplicates
        let (prev, before2) = page_before_turn_aligned(&entries, before.unwrap(), 1);
        assert_eq!(
            prev.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(before2, None);

        let mut combined: Vec<u64> = prev.iter().map(|e| e.seq).collect();
        combined.extend(tail.iter().map(|e| e.seq));
        assert_eq!(combined, (1..=8).collect::<Vec<_>>());
    }

    #[test]
    fn tail_slice_turn_aligned_pathological_turn_cap_and_full_walk() {
        // One user message followed by 250 distinct assistant blocks (some multi-chunk).
        let mut entries = vec![Entry::new(1, None, &user_chunk("u0", "start"))];
        let mut seq = 2u64;
        for i in 0..250 {
            let id = format!("a{i}");
            entries.push(Entry::new(seq, None, &chunk(&id, "part1")));
            seq += 1;
            if i % 5 == 0 {
                entries.push(Entry::new(seq, None, &chunk(&id, "part2")));
                seq += 1;
            }
        }

        // With limit = 10, cap = 210 distinct blocks -> stops before u0 without splitting multi-chunk blocks.
        let (tail, before) = tail_slice_turn_aligned(&entries, 10);
        assert!(before.is_some());
        let first_tail_frame = tail[0].frame();
        let first_key = first_tail_frame
            .pointer("/params/update")
            .and_then(honk_wire::block_key)
            .unwrap();
        // Verify the block at the boundary was NOT split.
        let prev_entries = &entries[..entries.partition_point(|e| e.seq < before.unwrap())];
        let last_prev_key = prev_entries
            .last()
            .unwrap()
            .frame()
            .pointer("/params/update")
            .and_then(honk_wire::block_key);
        assert_ne!(Some(first_key), last_prev_key);

        // Count distinct blocks in tail == 210.
        let distinct: std::collections::HashSet<_> = tail
            .iter()
            .filter_map(|e| {
                e.frame()
                    .pointer("/params/update")
                    .and_then(honk_wire::block_key)
            })
            .collect();
        assert_eq!(distinct.len(), 210);

        // Walk remaining pages to start and verify exact coverage with zero gaps/duplicates.
        let mut pages: Vec<Vec<u64>> = vec![tail.iter().map(|e| e.seq).collect()];
        let mut cursor = before;
        while let Some(b) = cursor {
            let (p, next) = page_before_turn_aligned(&entries, b, 10);
            pages.push(p.iter().map(|e| e.seq).collect());
            cursor = next;
        }
        pages.reverse();
        let flat: Vec<u64> = pages.into_iter().flatten().collect();
        assert_eq!(flat, entries.iter().map(|e| e.seq).collect::<Vec<_>>());
    }
}
