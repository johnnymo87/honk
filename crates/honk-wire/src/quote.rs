//! `_honk/quote` (honk-9qf.31.7): wire types shared by honkd (which picks and trims) and its
//! clients (honk chat's `/quote`, pigeon's Slack `/quote`). See docs/chat.md, `_honk/quote`.

use serde::{Deserialize, Serialize};

pub const METHOD: &str = "_honk/quote";
pub const CANCEL: &str = "_honk/quote/cancel";

/// Which replies to quote.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Pick {
    /// Every reply from your last prompt on, the reply to it included.
    Since,
    /// `Since`, counted from your previous prompt (the one before your last).
    Prev,
    /// The last `n` replies.
    Last { n: usize },
}

impl Pick {
    /// For notices: "since your last prompt", "the last 5 replies".
    pub fn describe(self) -> String {
        match self {
            Pick::Last { n: 1 } => "the last reply".into(),
            Pick::Last { n } => format!("the last {n} replies"),
            Pick::Since => "since your last prompt".into(),
            Pick::Prev => "since your previous prompt".into(),
        }
    }

    /// The untrimmed `/quote` command for the same replies.
    pub fn full_form(self) -> String {
        match self {
            Pick::Last { n } => format!("/quote full {n}"),
            Pick::Since => "/quote full".to_string(),
            Pick::Prev => "/quote full prev".to_string(),
        }
    }
}

/// `_honk/quote` params.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuoteReq {
    pub session_id: String,
    pub pick: Pick,
    /// Untrimmed: no model call.
    #[serde(default)]
    pub full: bool,
    /// session-tags tag for the model calls' spend; overrides the quoted session's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
    /// `_honk/quote/cancel {quoteId}` cancels the call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote_id: Option<String>,
    /// Optional free-text notes to guide selection (floor, not ceiling) and prefill answers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notes: Option<String>,
}

/// Why nothing was quoted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Empty {
    /// No turn has reply text.
    NoReplies,
    /// `Since`/`Prev` and no prompt of yours (and no replies to fall back to).
    NeverSpoke,
    /// No turn from the prompt counted from on has reply text yet.
    NothingSince,
    /// `Prev`, but only one prompt of yours (and nothing since it).
    OnePrompt,
    /// The model kept nothing.
    NothingKept,
}

/// One quoted reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuotedReply {
    /// The composer's `#` header line: `# MM-DD HH:MM (trigger)`, plus ` · <tag>` when
    /// trimmed or ` · untrimmed` for a reply still streaming in a trimmed quote.
    pub header: String,
    /// Kept runs of the reply's own lines, verbatim and unquoted, oldest first. honk chat
    /// puts a `# …` line between two passages.
    pub passages: Vec<Vec<String>>,
    /// Optional prefilled answers drawn from `req.notes`, parallel to `passages` (`None` when
    /// no note matched that passage). Omitted when no passage in this reply has a prefill.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prefills: Vec<Option<String>>,
    pub in_progress: bool,
}

/// `_honk/quote` result.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuoteReply {
    /// honk's first `#` line when trimmed (which model, how much it kept); null otherwise.
    pub summary: Option<String>,
    pub replies: Vec<QuotedReply>,
    pub notices: Vec<String>,
    pub warnings: Vec<String>,
    pub empty: Option<Empty>,
    /// The model that trimmed, if one did.
    pub model: Option<String>,
    /// Notes from `req.notes` that matched no kept passage, in original order. Never dropped.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unmatched_notes: Vec<String>,
}

/// `text` as quote lines: `> line`, and a bare `>` for a blank line.
pub fn quote_lines<'a>(lines: impl IntoIterator<Item = &'a str>) -> String {
    let mut out = String::new();
    for (i, line) in lines.into_iter().enumerate() {
        if i > 0 {
            out.push('\n');
        }
        if line.is_empty() {
            out.push('>');
        } else {
            out.push_str("> ");
            out.push_str(line);
        }
    }
    out
}

impl QuoteReply {
    /// True if this reply accounted for notes (at least one non-empty prefill or at least one
    /// unmatched note). Used by clients to detect an older honkd that ignored `req.notes`.
    pub fn has_notes_outcome(&self) -> bool {
        !self.unmatched_notes.is_empty()
            || self.replies.iter().any(|r| {
                r.prefills
                    .iter()
                    .any(|p| p.as_deref().is_some_and(|s| !s.trim().is_empty()))
            })
    }

    /// The text honk chat loads into its composer: the summary line, then each reply's header
    /// and its passages quoted (with any prefilled answer below its `> ` block and `# …`
    /// between passages), followed by any unmatched notes. Empty when nothing was quoted and
    /// there are no unmatched notes.
    pub fn composer_text(&self) -> String {
        let mut blocks: Vec<String> = Vec::new();
        if let Some(s) = &self.summary {
            blocks.push(s.clone());
        }
        for r in &self.replies {
            let mut body = String::new();
            let mut prev_had_prefill = false;
            for (i, p) in r.passages.iter().enumerate() {
                if i > 0 {
                    if prev_had_prefill {
                        body.push_str("\n\n# …\n");
                    } else {
                        body.push_str("\n# …\n");
                    }
                }
                body.push_str(&quote_lines(p.iter().map(String::as_str)));
                let prefill = r
                    .prefills
                    .get(i)
                    .and_then(Option::as_deref)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                if let Some(pf) = prefill {
                    body.push_str("\n\n");
                    body.push_str(pf);
                    prev_had_prefill = true;
                } else {
                    prev_had_prefill = false;
                }
            }
            blocks.push(format!("{}\n{body}", r.header));
        }
        if !self.unmatched_notes.is_empty() {
            let sep = if self.unmatched_notes.iter().any(|n| n.contains('\n')) {
                "\n\n"
            } else {
                "\n"
            };
            blocks.push(format!(
                "# unmatched notes\n{}",
                self.unmatched_notes.join(sep)
            ));
        }
        blocks.join("\n\n")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn request_parses_the_contract_shapes() {
        let r: QuoteReq = serde_json::from_value(json!({
            "sessionId": "s", "pick": {"kind": "last", "n": 5}, "full": true,
            "tag": "pigeon", "quoteId": "q", "notes": "ship v2"
        }))
        .unwrap();
        assert_eq!(r.pick, Pick::Last { n: 5 });
        assert!(r.full);
        assert_eq!(r.tag.as_deref(), Some("pigeon"));
        assert_eq!(r.notes.as_deref(), Some("ship v2"));
        let r: QuoteReq =
            serde_json::from_value(json!({"sessionId": "s", "pick": {"kind": "since"}})).unwrap();
        assert_eq!(
            (r.pick, r.full, r.tag, r.notes),
            (Pick::Since, false, None, None)
        );
        let r: QuoteReq =
            serde_json::from_value(json!({"sessionId": "s", "pick": {"kind": "prev"}})).unwrap();
        assert_eq!(r.pick, Pick::Prev);
    }

    #[test]
    fn reply_serializes_camel_case_and_snake_case_empty() {
        let r = QuoteReply {
            empty: Some(Empty::NothingSince),
            replies: vec![QuotedReply {
                header: "# h".into(),
                passages: vec![],
                prefills: vec![],
                in_progress: true,
            }],
            ..Default::default()
        };
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(v["empty"], "nothing_since");
        assert_eq!(v["replies"][0]["inProgress"], true);
        assert_eq!(v["summary"], serde_json::Value::Null);
        assert!(v["replies"][0].get("prefills").is_none());
        assert!(v.get("unmatchedNotes").is_none());

        let r2 = QuoteReply {
            replies: vec![QuotedReply {
                header: "# h".into(),
                passages: vec![vec!["a".into()], vec!["b".into()]],
                prefills: vec![Some("yes".into()), None],
                in_progress: false,
            }],
            unmatched_notes: vec!["leftover".into()],
            ..Default::default()
        };
        let v2 = serde_json::to_value(&r2).unwrap();
        assert_eq!(v2["replies"][0]["prefills"], json!(["yes", null]));
        assert_eq!(v2["unmatchedNotes"], json!(["leftover"]));
    }

    #[test]
    fn composer_text_joins_summary_replies_and_passages() {
        let r = QuoteReply {
            summary: Some("# honk: trimmed".into()),
            replies: vec![
                QuotedReply {
                    header: "# T1 (you) · ask".into(),
                    passages: vec![vec!["a".into(), "".into(), "b".into()], vec!["c".into()]],
                    prefills: vec![],
                    in_progress: false,
                },
                QuotedReply {
                    header: "# T2 (wake: x)".into(),
                    passages: vec![vec!["d".into()]],
                    prefills: vec![],
                    in_progress: false,
                },
            ],
            ..Default::default()
        };
        assert_eq!(
            r.composer_text(),
            "# honk: trimmed\n\n# T1 (you) · ask\n> a\n>\n> b\n# …\n> c\n\n# T2 (wake: x)\n> d"
        );
        assert_eq!(QuoteReply::default().composer_text(), "");
    }

    #[test]
    fn composer_text_renders_prefills_and_unmatched_notes() {
        let r = QuoteReply {
            summary: Some("# honk: trimmed".into()),
            replies: vec![QuotedReply {
                header: "# T1 (wake: x) · ask".into(),
                passages: vec![vec!["ship v2?".into()], vec!["bump timeout?".into()]],
                prefills: vec![Some("yes, go ahead".into()), None],
                in_progress: false,
            }],
            unmatched_notes: vec!["ask Sam about certs".into(), "check logs".into()],
            ..Default::default()
        };
        assert_eq!(
            r.composer_text(),
            "# honk: trimmed\n\n\
             # T1 (wake: x) · ask\n> ship v2?\n\nyes, go ahead\n\n# …\n> bump timeout?\n\n\
             # unmatched notes\nask Sam about certs\ncheck logs"
        );
        // Unmatched notes alone (e.g., NothingKept) still render.
        let only_notes = QuoteReply {
            unmatched_notes: vec!["line 1\n  cont".into(), "second".into()],
            ..Default::default()
        };
        assert_eq!(
            only_notes.composer_text(),
            "# unmatched notes\nline 1\n  cont\n\nsecond"
        );
    }
}
