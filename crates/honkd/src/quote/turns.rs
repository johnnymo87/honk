//! Rebuilds a session's user and assistant blocks from its honkd log on disk, the way honk
//! chat's transcript does from the same frames (a chunk joins the block of its message id,
//! which keeps the position where that id first appeared), without loading the session into
//! goose. Thoughts and tool calls are not kept: no `/quote` form uses them.

use honk_wire::BlockKey;
use serde::Deserialize;
use serde_json::Value;
use serde_json::value::RawValue;
use std::collections::HashMap;
use std::io::BufRead;
use std::path::Path;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    User,
    Assistant,
}

/// One user or assistant message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Block {
    pub kind: Kind,
    /// Message id from `messageId` / `_meta.goose.messageId`.
    pub id: String,
    pub text: String,
    /// Unix seconds from goose's `_meta.goose.created` (first chunk that carries it).
    pub created: Option<i64>,
}

#[derive(Deserialize)]
struct Line<'a> {
    #[serde(default, borrow)]
    frame: Option<&'a RawValue>,
}

/// The blocks and upstream paging metadata of the log at `path`, read line by line
/// (the file is never held whole). The first line is the log header; a torn last line
/// (a write in progress) is skipped.
pub fn read_with_meta(path: &Path) -> std::io::Result<(Vec<Block>, crate::log::UpstreamPageMeta)> {
    let file = std::fs::File::open(path)?;
    let mut reader = std::io::BufReader::with_capacity(64 * 1024, file);
    let mut blocks = Builder::default();
    let mut meta = crate::log::UpstreamPageMeta::default();
    let mut line = String::new();
    let mut first = true;
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            break;
        }
        if std::mem::take(&mut first) {
            if let Ok(parsed) = serde_json::from_str::<crate::log::UpstreamPageMeta>(&line) {
                meta = parsed;
            }
            continue;
        }
        if !line.ends_with('\n') {
            continue;
        }
        // Most lines are tool calls, thoughts and run state: skip them without parsing.
        if !line.contains("_message_chunk\"") {
            continue;
        }
        let Ok(Line { frame: Some(raw) }) = serde_json::from_str::<Line>(&line) else {
            continue;
        };
        if let Ok(frame) = serde_json::from_str::<Value>(raw.get()) {
            blocks.apply(&frame);
        }
    }
    Ok((blocks.finish(), meta))
}

/// The blocks of the log at `path`, read line by line (the file is never held whole).
/// The first line is the log header; a torn last line (a write in progress) is skipped.
pub fn read(path: &Path) -> std::io::Result<Vec<Block>> {
    read_with_meta(path).map(|(b, _)| b)
}

/// Builds blocks directly from a parsed goose session export JSON page.
pub fn from_export_value(export_val: &Value, sid: &str) -> Vec<Block> {
    let mut blocks = Builder::default();
    for frame in honk_wire::export::to_updates(export_val, sid) {
        blocks.apply(&frame);
    }
    blocks.finish()
}

#[derive(Default)]
pub struct Builder {
    blocks: Vec<Block>,
    index: HashMap<BlockKey, usize>,
}

impl Builder {
    /// Applies one logged frame.
    pub fn apply(&mut self, frame: &Value) {
        if frame.get("method").and_then(Value::as_str) != Some("session/update") {
            return;
        }
        let Some(u) = frame.pointer("/params/update") else {
            return;
        };
        let key = match honk_wire::block_key(u) {
            Some(k @ (BlockKey::User(_) | BlockKey::Text(_))) => k,
            _ => return,
        };
        let (kind, id) = match &key {
            BlockKey::User(id) => (Kind::User, id.clone()),
            BlockKey::Text(id) => (Kind::Assistant, id.clone()),
            _ => unreachable!("checked"),
        };
        let idx = *self.index.entry(key).or_insert_with(|| {
            self.blocks.push(Block {
                kind,
                id,
                text: String::new(),
                created: None,
            });
            self.blocks.len() - 1
        });
        let b = &mut self.blocks[idx];
        if b.created.is_none() {
            b.created = u.pointer("/_meta/goose/created").and_then(Value::as_i64);
        }
        if let Some(t) = honk_wire::text_of(u) {
            b.text.push_str(t);
        }
    }

    pub fn finish(self) -> Vec<Block> {
        self.blocks
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::Write;

    fn chunk(kind: &str, id: &str, text: &str, created: Option<i64>) -> Value {
        let mut u = json!({ "sessionUpdate": kind, "messageId": id,
            "content": { "type": "text", "text": text } });
        if let Some(c) = created {
            u["_meta"] = json!({ "goose": { "created": c } });
        }
        json!({ "jsonrpc": "2.0", "method": "session/update",
            "params": { "sessionId": "s", "update": u } })
    }

    #[test]
    fn rebuilds_blocks_by_message_id_in_first_appearance_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.jsonl");
        let mut f = std::fs::File::create(&path).unwrap();
        writeln!(f, "{}", json!({ "epoch": 1, "resume_from": null })).unwrap();
        let frames = [
            chunk("user_message_chunk", "u1", "hel", None),
            chunk("user_message_chunk", "u1", "lo", None),
            json!({ "method": "session/update", "params": { "sessionId": "s", "update": {
                "sessionUpdate": "tool_call", "toolCallId": "t1", "title": "x" } } }),
            chunk("agent_message_chunk", "a1", "one ", Some(5)),
            chunk("agent_thought_chunk", "th", "hmm", Some(5)),
            chunk("agent_message_chunk", "a2", "two", Some(6)),
            chunk("agent_message_chunk", "a1", "more", Some(9)),
        ];
        for (i, fr) in frames.iter().enumerate() {
            writeln!(f, "{}", json!({ "seq": i + 1, "id": null, "frame": fr })).unwrap();
        }
        // A torn final line (an append in progress) is not read.
        write!(
            f,
            "{{\"seq\":9,\"frame\":{}",
            chunk("agent_message_chunk", "a3", "x", None)
        )
        .unwrap();
        drop(f);
        let blocks = read(&path).unwrap();
        assert_eq!(
            blocks,
            vec![
                Block {
                    kind: Kind::User,
                    id: "u1".into(),
                    text: "hello".into(),
                    created: None
                },
                Block {
                    kind: Kind::Assistant,
                    id: "a1".into(),
                    text: "one more".into(),
                    created: Some(5)
                },
                Block {
                    kind: Kind::Assistant,
                    id: "a2".into(),
                    text: "two".into(),
                    created: Some(6)
                },
            ]
        );
    }

    #[test]
    fn read_with_meta_extracts_paging_header_and_defaults_on_legacy() {
        let dir = tempfile::tempdir().unwrap();
        let paged = dir.path().join("paged.jsonl");
        let mut f = std::fs::File::create(&paged).unwrap();
        writeln!(
            f,
            "{}",
            json!({ "epoch": 2, "resume_from": 5, "has_more": true, "before": "120", "total_messages": 620 })
        )
        .unwrap();
        writeln!(
            f,
            "{}",
            json!({ "seq": 1, "id": null, "frame": chunk("user_message_chunk", "u1", "hi", None) })
        )
        .unwrap();
        drop(f);
        let (blocks, meta) = read_with_meta(&paged).unwrap();
        assert_eq!(blocks.len(), 1);
        assert_eq!(
            meta,
            crate::log::UpstreamPageMeta {
                has_more: true,
                before: Some("120".into()),
                total_messages: Some(620),
            }
        );

        let legacy = dir.path().join("legacy.jsonl");
        let mut f = std::fs::File::create(&legacy).unwrap();
        writeln!(f, "{}", json!({ "epoch": 1, "resume_from": null })).unwrap();
        drop(f);
        let (blocks, meta) = read_with_meta(&legacy).unwrap();
        assert!(blocks.is_empty());
        assert_eq!(meta, crate::log::UpstreamPageMeta::default());

        let corrupt = dir.path().join("corrupt.jsonl");
        std::fs::write(&corrupt, "not json\n").unwrap();
        let (blocks, meta) = read_with_meta(&corrupt).unwrap();
        assert!(blocks.is_empty());
        assert_eq!(meta, crate::log::UpstreamPageMeta::default());
    }

    #[test]
    fn from_export_value_converts_user_and_assistant_messages() {
        let export = json!({
            "conversation": [
                {
                    "id": "u1",
                    "role": "user",
                    "created": 100,
                    "content": [{ "type": "text", "text": "hello" }],
                    "metadata": { "userVisible": true, "agentVisible": true }
                },
                {
                    "id": "a1",
                    "role": "assistant",
                    "created": 105,
                    "content": [{ "type": "text", "text": "world" }],
                    "metadata": { "userVisible": true, "agentVisible": true }
                }
            ]
        });
        let blocks = from_export_value(&export, "ses_1");
        assert_eq!(
            blocks,
            vec![
                Block {
                    kind: Kind::User,
                    id: "u1".into(),
                    text: "hello".into(),
                    created: Some(100),
                },
                Block {
                    kind: Kind::Assistant,
                    id: "a1".into(),
                    text: "world".into(),
                    created: Some(105),
                },
            ]
        );
    }
}
