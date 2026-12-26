use anyhow::Context;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt};
use serde_json::Value;
use std::collections::VecDeque;

/// One SSE event: its JSON payload and its `id:` field if this event set a new one.
#[derive(Debug, Clone, PartialEq)]
pub struct SseFrame {
    pub id: Option<u64>,
    pub data: Value,
}

const UTF8_BOM: [u8; 3] = [0xEF, 0xBB, 0xBF];
/// Shrink `SseParser::buf` after a multi-megabyte frame (such as `session/export`)
/// finishes draining so a long-lived SSE stream does not retain the peak allocation.
const BUF_SHRINK_THRESHOLD: usize = 1024 * 1024;
const BUF_SHRINK_TARGET: usize = 64 * 1024;

/// Incremental, linear-time Server-Sent Events parser.
///
/// Unlike `eventsource-stream 0.2.3`, which rescans its entire accumulated line
/// buffer from byte 0 on every incoming TCP chunk (O(N²) on multi-megabyte single-line
/// frames such as `_goose/unstable/session/export`), this parser tracks `scan_pos` so
/// each byte is scanned at most once.
struct SseParser {
    buf: Vec<u8>,
    /// Byte offset into `buf` where scanning for the next `\r`/`\n` should resume.
    scan_pos: usize,
    /// True if the previous line ended on `\r` and a leading `\n` on the next chunk
    /// should be ignored as the second half of a `\r\n` pair.
    skip_leading_lf: bool,
    /// True once the stream start has been checked for an optional UTF-8 BOM.
    bom_checked: bool,
    data: String,
    has_data: bool,
    last_event_id: String,
    previous_emitted_id: String,
    ready: VecDeque<anyhow::Result<SseFrame>>,
}

impl SseParser {
    fn new() -> Self {
        Self {
            buf: Vec::new(),
            scan_pos: 0,
            skip_leading_lf: false,
            bom_checked: false,
            data: String::new(),
            has_data: false,
            last_event_id: String::new(),
            previous_emitted_id: String::new(),
            ready: VecDeque::new(),
        }
    }

    fn push_bytes(&mut self, chunk: &[u8]) {
        if chunk.is_empty() {
            return;
        }
        let mut slice = chunk;
        if self.skip_leading_lf {
            self.skip_leading_lf = false;
            if let Some(rest) = slice.strip_prefix(b"\n") {
                slice = rest;
            }
        }
        if slice.is_empty() {
            return;
        }
        self.buf.extend_from_slice(slice);

        if !self.bom_checked {
            if self.buf.len() < UTF8_BOM.len() {
                if self.buf.as_slice() == &UTF8_BOM[..self.buf.len()] {
                    // Could still be a split UTF-8 BOM; wait for more bytes.
                    return;
                }
                self.bom_checked = true;
            } else {
                if self.buf.starts_with(&UTF8_BOM) {
                    self.buf.drain(..UTF8_BOM.len());
                }
                self.bom_checked = true;
            }
        }

        self.drain_lines();
    }

    fn drain_lines(&mut self) {
        let mut line_start = 0;
        let mut i = self.scan_pos;
        let len = self.buf.len();

        while i < len {
            let b = self.buf[i];
            if b == b'\n' || b == b'\r' {
                let line_end = i;
                let next_i = if b == b'\r' {
                    if i + 1 < len {
                        if self.buf[i + 1] == b'\n' {
                            i + 2
                        } else {
                            i + 1
                        }
                    } else {
                        self.skip_leading_lf = true;
                        i + 1
                    }
                } else {
                    i + 1
                };
                self.process_line_range(line_start, line_end);
                line_start = next_i;
                i = next_i;
            } else {
                i += 1;
            }
        }

        if line_start > 0 {
            if line_start >= len {
                self.buf.clear();
                self.scan_pos = 0;
                if self.buf.capacity() > BUF_SHRINK_THRESHOLD {
                    self.buf.shrink_to(BUF_SHRINK_TARGET);
                }
            } else {
                let remaining = len - line_start;
                self.buf.copy_within(line_start..len, 0);
                self.buf.truncate(remaining);
                self.scan_pos = remaining;
            }
        } else {
            self.scan_pos = len;
        }
    }

    fn process_line_range(&mut self, start: usize, end: usize) {
        if start == end {
            self.dispatch_event();
            return;
        }
        let line = match std::str::from_utf8(&self.buf[start..end]) {
            Ok(s) => s,
            Err(err) => {
                self.ready
                    .push_back(Err(anyhow::anyhow!("SSE stream UTF-8 error: {err}")));
                return;
            }
        };
        if line.starts_with(':') {
            return;
        }
        let (field, raw_value) = match line.find(':') {
            Some(colon) => {
                let after = &line[colon + 1..];
                let val = after.strip_prefix(' ').unwrap_or(after);
                (&line[..colon], val)
            }
            None => (line, ""),
        };
        match field {
            "data" => {
                if self.has_data {
                    self.data.push('\n');
                }
                self.data.push_str(raw_value);
                self.has_data = true;
            }
            "id" if !raw_value.contains('\0') => {
                self.last_event_id.clear();
                self.last_event_id.push_str(raw_value);
            }
            _ => {}
        }
    }

    fn dispatch_event(&mut self) {
        if !self.has_data {
            return;
        }
        self.has_data = false;
        let raw_data = std::mem::take(&mut self.data);
        let id = if self.last_event_id != self.previous_emitted_id {
            self.last_event_id.trim().parse().ok()
        } else {
            None
        };
        self.previous_emitted_id.clone_from(&self.last_event_id);

        let trimmed = raw_data.trim();
        if trimmed.is_empty() {
            return;
        }
        let res = serde_json::from_str::<Value>(trimmed)
            .with_context(|| {
                format!(
                    "failed to parse SSE data as JSON (length: {})",
                    trimmed.len()
                )
            })
            .map(|data| SseFrame { id, data });
        self.ready.push_back(res);
    }
}

/// Transforms a stream of bytes into a stream of parsed JSON [`Value`]s.
///
/// Skips events with empty or whitespace-only data (such as keepalives).
/// Returns an error item for non-JSON payloads or underlying stream errors.
pub fn sse_to_json_stream<S, E>(byte_stream: S) -> BoxStream<'static, anyhow::Result<Value>>
where
    S: Stream<Item = Result<Bytes, E>> + Send + 'static,
    E: std::error::Error + Send + Sync + 'static,
{
    sse_to_frames(byte_stream)
        .map(|r| r.map(|f| f.data))
        .boxed()
}

/// Like [`sse_to_json_stream`], but keeps each event's id (patched goose stamps one).
pub fn sse_to_frames<S, E>(byte_stream: S) -> BoxStream<'static, anyhow::Result<SseFrame>>
where
    S: Stream<Item = Result<Bytes, E>> + Send + 'static,
    E: std::error::Error + Send + Sync + 'static,
{
    futures::stream::unfold(
        (Box::pin(byte_stream), SseParser::new(), false),
        |(mut stream, mut parser, mut done)| async move {
            loop {
                if let Some(item) = parser.ready.pop_front() {
                    return Some((item, (stream, parser, done)));
                }
                if done {
                    return None;
                }
                match stream.next().await {
                    Some(Ok(bytes)) => {
                        parser.push_bytes(&bytes);
                    }
                    Some(Err(err)) => {
                        return Some((
                            Err(anyhow::anyhow!("SSE stream error: {err}")),
                            (stream, parser, done),
                        ));
                    }
                    None => {
                        done = true;
                        // Per SSE spec, an incomplete event without a trailing blank line
                        // at EOF is not dispatched.
                    }
                }
            }
        },
    )
    .boxed()
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use serde_json::json;

    #[tokio::test]
    async fn keepalive_only_yields_nothing() {
        let chunks: Vec<Result<Bytes, std::io::Error>> = vec![
            Ok(Bytes::from("data:\n\n")),
            Ok(Bytes::from("data:   \n\n")),
            Ok(Bytes::from(": keepalive comment\n\n")),
        ];
        let stream = futures::stream::iter(chunks);
        let mut json_stream = sse_to_json_stream(stream);

        let item = json_stream.next().await;
        assert!(item.is_none());
    }

    #[tokio::test]
    async fn one_json_frame_yields_value() {
        let chunks: Vec<Result<Bytes, std::io::Error>> =
            vec![Ok(Bytes::from("data: {\"key\":\"value\"}\n\n"))];
        let stream = futures::stream::iter(chunks);
        let mut json_stream = sse_to_json_stream(stream);

        let item = json_stream
            .next()
            .await
            .expect("expected one item")
            .expect("expected ok");
        assert_eq!(item, json!({"key": "value"}));
        assert!(json_stream.next().await.is_none());
    }

    #[tokio::test]
    async fn frame_split_across_two_chunks_yields_one_value() {
        let chunks: Vec<Result<Bytes, std::io::Error>> = vec![
            Ok(Bytes::from("data: {\"split\":")),
            Ok(Bytes::from(" true}\n\n")),
        ];
        let stream = futures::stream::iter(chunks);
        let mut json_stream = sse_to_json_stream(stream);

        let item = json_stream
            .next()
            .await
            .expect("expected one item")
            .expect("expected ok");
        assert_eq!(item, json!({"split": true}));
        assert!(json_stream.next().await.is_none());
    }

    #[tokio::test]
    async fn two_frames_in_one_chunk_yields_two_values() {
        let chunks: Vec<Result<Bytes, std::io::Error>> =
            vec![Ok(Bytes::from("data: {\"a\":1}\n\ndata: {\"b\":2}\n\n"))];
        let stream = futures::stream::iter(chunks);
        let mut json_stream = sse_to_json_stream(stream);

        let first = json_stream.next().await.expect("first item").expect("ok");
        let second = json_stream.next().await.expect("second item").expect("ok");
        assert_eq!(first, json!({"a": 1}));
        assert_eq!(second, json!({"b": 2}));
        assert!(json_stream.next().await.is_none());
    }

    #[tokio::test]
    async fn non_json_data_yields_error_not_panic() {
        let raw_payload = "super_secret_not_json";
        let chunks: Vec<Result<Bytes, std::io::Error>> =
            vec![Ok(Bytes::from(format!("data: {raw_payload}\n\n")))];
        let stream = futures::stream::iter(chunks);
        let mut json_stream = sse_to_json_stream(stream);

        let item = json_stream.next().await.expect("expected error item");
        let err = item.expect_err("expected error");
        let err_msg = err.to_string();
        assert!(
            err_msg.contains(&format!("length: {}", raw_payload.len())),
            "expected error to mention length {}, got: {err_msg}",
            raw_payload.len()
        );
        assert!(
            !err_msg.contains(raw_payload),
            "error should not leak raw data, got: {err_msg}"
        );
        assert!(json_stream.next().await.is_none());
    }

    #[tokio::test]
    async fn frame_ids_are_parsed_and_absent_ids_are_none() {
        let chunks: Vec<Result<Bytes, std::io::Error>> = vec![
            Ok(Bytes::from("data: {\"a\":1}\n\n")),
            Ok(Bytes::from("id: 7\ndata: {\"b\":2}\n\n")),
            Ok(Bytes::from("data:\n\n")),
        ];
        let frames: Vec<SseFrame> = sse_to_frames(futures::stream::iter(chunks))
            .map(|r| r.unwrap())
            .collect()
            .await;
        assert_eq!(
            frames,
            vec![
                SseFrame {
                    id: None,
                    data: json!({"a": 1})
                },
                SseFrame {
                    id: Some(7),
                    data: json!({"b": 2})
                },
            ]
        );
    }

    #[tokio::test]
    async fn an_inherited_id_is_not_reported_as_new() {
        let chunks: Vec<Result<Bytes, std::io::Error>> = vec![
            Ok(Bytes::from("id: 5\ndata: {\"a\":1}\n\n")),
            Ok(Bytes::from("data: {\"b\":2}\n\n")),
            Ok(Bytes::from("id: 6\ndata: {\"c\":3}\n\n")),
        ];
        let ids: Vec<Option<u64>> = sse_to_frames(futures::stream::iter(chunks))
            .map(|r| r.unwrap().id)
            .collect()
            .await;
        assert_eq!(ids, vec![Some(5), None, Some(6)]);
    }

    #[tokio::test]
    async fn crlf_split_across_chunks_and_split_bom() {
        let chunks: Vec<Result<Bytes, std::io::Error>> = vec![
            Ok(Bytes::from_static(&[0xEF])),
            Ok(Bytes::from_static(&[0xBB, 0xBF])),
            Ok(Bytes::from("id: 9\r")),
            Ok(Bytes::from("\ndata: {\"ok\":true}\r")),
            Ok(Bytes::from("\n\r")),
            Ok(Bytes::from("\n")),
        ];
        let frames: Vec<SseFrame> = sse_to_frames(futures::stream::iter(chunks))
            .map(|r| r.unwrap())
            .collect()
            .await;
        assert_eq!(
            frames,
            vec![SseFrame {
                id: Some(9),
                data: json!({"ok": true}),
            }]
        );
    }

    #[tokio::test]
    async fn multibyte_utf8_split_across_chunks() {
        let full = "data: {\"emoji\":\"🦀\"}\n\n".as_bytes();
        // Split right in the middle of the 4-byte UTF-8 sequence for '🦀'.
        let crab_pos = full.windows(4).position(|w| w == "🦀".as_bytes()).unwrap();
        let chunks: Vec<Result<Bytes, std::io::Error>> = vec![
            Ok(Bytes::copy_from_slice(&full[..crab_pos + 2])),
            Ok(Bytes::copy_from_slice(&full[crab_pos + 2..])),
        ];
        let frames: Vec<SseFrame> = sse_to_frames(futures::stream::iter(chunks))
            .map(|r| r.unwrap())
            .collect()
            .await;
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, json!({"emoji": "🦀"}));
    }

    #[tokio::test]
    async fn large_single_line_chunked_is_linear() {
        // 4 MB single-line SSE frame split into 4 KB chunks (~1000 chunks).
        // An O(N²) parser would rescan ~2 GB here; linear scanning stays well under 1s.
        let payload_len = 4 * 1024 * 1024;
        let mut frame = String::with_capacity(payload_len + 64);
        frame.push_str("data: {\"blob\":\"");
        frame.extend(std::iter::repeat_n('x', payload_len));
        frame.push_str("\"}\n\n");
        let bytes = frame.into_bytes();
        let chunks: Vec<Result<Bytes, std::io::Error>> = bytes
            .chunks(4096)
            .map(|c| Ok(Bytes::copy_from_slice(c)))
            .collect();

        let t0 = std::time::Instant::now();
        let frames: Vec<SseFrame> = sse_to_frames(futures::stream::iter(chunks))
            .map(|r| r.unwrap())
            .collect()
            .await;
        let elapsed = t0.elapsed();
        assert_eq!(frames.len(), 1);
        assert_eq!(
            frames[0]
                .data
                .get("blob")
                .and_then(Value::as_str)
                .map(str::len),
            Some(payload_len)
        );
        assert!(
            elapsed < std::time::Duration::from_secs(2),
            "4 MB chunked SSE line took {elapsed:?}, expected linear time"
        );
    }
}
