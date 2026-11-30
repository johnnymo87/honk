//! `_honk/quote` (honk-9qf.31.7): wire types shared by honkd (which picks and trims) and its
//! clients (honk chat's `/quote`, pigeon's Slack `/quote`). See docs/chat.md, `_honk/quote`.

use serde::{Deserialize, Serialize};

pub const METHOD: &str = "_honk/quote";
pub const CANCEL: &str = "_honk/quote/cancel";

/// Which replies to quote.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Pick {
    /// Every reply from your last prompt on, the reply to it included.
    Since,
    /// `Since`, counted from your previous prompt (the one before your last).
    Prev,
    /// The last `n` replies.
    Last { n: usize },
    /// Every reply strictly after the turn containing assistant message `id` (or starting with
    /// that turn when `inclusive` is true, e.g. when the previous quote ended on an in-progress
    /// reply that may have grown since).
    After {
        id: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        inclusive: bool,
    },
}

impl Pick {
    /// For notices: "since your last prompt", "the last 5 replies", "since your last quote".
    pub fn describe(&self) -> String {
        match self {
            Pick::Last { n: 1 } => "the last reply".into(),
            Pick::Last { n } => format!("the last {n} replies"),
            Pick::Since => "since your last prompt".into(),
            Pick::Prev => "since your previous prompt".into(),
            Pick::After { .. } => "since your last quote".into(),
        }
    }

    /// The untrimmed `/quote` command for the same replies.
    pub fn full_form(&self) -> String {
        match self {
            Pick::Last { n } => format!("/quote full {n}"),
            Pick::Since => "/quote full".to_string(),
            Pick::Prev => "/quote full prev".to_string(),
            Pick::After { .. } => ":quote more full".to_string(),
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
    /// Eligible replies since your last prompt not covered by this pick. Omitted when 0 or when
    /// you have not prompted in the session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skipped_since_last_prompt: Option<usize>,
    /// Assistant message id of the newest reply picked (before trimming), so a follow-up
    /// `Pick::After { id }` can fetch only replies that arrived after this quote.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_reply_id: Option<String>,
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

    /// `#` notice line warning that earlier replies since your last prompt were not searched,
    /// shown next to `# unmatched notes` when trimming left at least one note unmatched and
    /// `skipped_since_last_prompt > 0`.
    fn skipped_hint(&self) -> Option<String> {
        if self.unmatched_notes.is_empty() {
            return None;
        }
        let trimmed = self.summary.is_some() || self.empty == Some(Empty::NothingKept);
        if !trimmed {
            return None;
        }
        let n = self.skipped_since_last_prompt.filter(|&n| n > 0)?;
        let (noun, verb) = if n == 1 {
            ("earlier reply", "was")
        } else {
            ("earlier replies", "were")
        };
        Some(format!(
            "# {n} {noun} since your last prompt {verb} not searched; try /quote"
        ))
    }

    /// The text honk chat loads into its composer: the summary line, then each reply's header
    /// and its passages quoted (with any prefilled answer below its `> ` block and `# …`
    /// between passages), followed by any unmatched notes (and a `#` hint when trimming left
    /// notes unmatched while skipping earlier replies since your last prompt). Empty when nothing
    /// was quoted and there are no unmatched notes.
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
            let mut block = String::from("# unmatched notes\n");
            if let Some(hint) = self.skipped_hint() {
                block.push_str(&hint);
                block.push('\n');
            }
            block.push_str(&self.unmatched_notes.join(sep));
            blocks.push(block);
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
        let r: QuoteReq = serde_json::from_value(json!({
            "sessionId": "s", "pick": {"kind": "after", "id": "msg_42"}
        }))
        .unwrap();
        assert_eq!(
            r.pick,
            Pick::After {
                id: "msg_42".into(),
                inclusive: false,
            }
        );
        assert_eq!(r.pick.describe(), "since your last quote");
        assert_eq!(r.pick.full_form(), ":quote more full");
        // `inclusive: false` is omitted when serializing; `inclusive: true` round-trips.
        let v = serde_json::to_value(&r).unwrap();
        assert!(v["pick"].get("inclusive").is_none());
        let r_inc: QuoteReq = serde_json::from_value(json!({
            "sessionId": "s", "pick": {"kind": "after", "id": "msg_42", "inclusive": true}
        }))
        .unwrap();
        assert_eq!(
            r_inc.pick,
            Pick::After {
                id: "msg_42".into(),
                inclusive: true,
            }
        );
        assert_eq!(
            serde_json::to_value(&r_inc).unwrap()["pick"]["inclusive"],
            true
        );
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
        assert!(v.get("skippedSinceLastPrompt").is_none());
        assert!(v.get("lastReplyId").is_none());

        let r2 = QuoteReply {
            replies: vec![QuotedReply {
                header: "# h".into(),
                passages: vec![vec!["a".into()], vec!["b".into()]],
                prefills: vec![Some("yes".into()), None],
                in_progress: false,
            }],
            unmatched_notes: vec!["leftover".into()],
            skipped_since_last_prompt: Some(8),
            last_reply_id: Some("msg_9".into()),
            ..Default::default()
        };
        let v2 = serde_json::to_value(&r2).unwrap();
        assert_eq!(v2["replies"][0]["prefills"], json!(["yes", null]));
        assert_eq!(v2["unmatchedNotes"], json!(["leftover"]));
        assert_eq!(v2["skippedSinceLastPrompt"], json!(8));
        assert_eq!(v2["lastReplyId"], json!("msg_9"));

        // Backward compatibility: older honkd omits `skippedSinceLastPrompt` and `lastReplyId`.
        let parsed: QuoteReply = serde_json::from_value(json!({
            "summary": null,
            "replies": [],
            "notices": [],
            "warnings": [],
            "empty": null,
            "model": null
        }))
        .unwrap();
        assert_eq!(parsed.skipped_since_last_prompt, None);
        assert_eq!(parsed.last_reply_id, None);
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

    #[test]
    fn composer_text_adds_skipped_hint_only_when_trimmed_unmatched_and_skipped() {
        // Trimmed + unmatched notes + skipped > 1 -> plural hint next to `# unmatched notes`.
        let plural = QuoteReply {
            summary: Some("# honk: trimmed".into()),
            replies: vec![QuotedReply {
                header: "# T1 (wake: x) · ask".into(),
                passages: vec![vec!["ship v2?".into()]],
                prefills: vec![],
                in_progress: false,
            }],
            unmatched_notes: vec!["note 1".into(), "note 2".into()],
            skipped_since_last_prompt: Some(8),
            ..Default::default()
        };
        assert_eq!(
            plural.composer_text(),
            "# honk: trimmed\n\n\
             # T1 (wake: x) · ask\n> ship v2?\n\n\
             # unmatched notes\n\
             # 8 earlier replies since your last prompt were not searched; try /quote\n\
             note 1\nnote 2"
        );

        // Singular (1 skipped).
        let singular = QuoteReply {
            summary: Some("# honk: trimmed".into()),
            unmatched_notes: vec!["note 1".into()],
            skipped_since_last_prompt: Some(1),
            ..Default::default()
        };
        assert_eq!(
            singular.composer_text(),
            "# honk: trimmed\n\n\
             # unmatched notes\n\
             # 1 earlier reply since your last prompt was not searched; try /quote\n\
             note 1"
        );

        // NothingKept + unmatched notes + skipped > 0 -> still shows hint.
        let nothing_kept = QuoteReply {
            empty: Some(Empty::NothingKept),
            unmatched_notes: vec!["note 1".into()],
            skipped_since_last_prompt: Some(5),
            ..Default::default()
        };
        assert_eq!(
            nothing_kept.composer_text(),
            "# unmatched notes\n\
             # 5 earlier replies since your last prompt were not searched; try /quote\n\
             note 1"
        );

        // No hint when skipped is None or 0.
        let zero = QuoteReply {
            summary: Some("# honk: trimmed".into()),
            unmatched_notes: vec!["note 1".into()],
            skipped_since_last_prompt: Some(0),
            ..Default::default()
        };
        assert!(!zero.composer_text().contains("not searched"));

        // No hint when there are no unmatched notes.
        let all_matched = QuoteReply {
            summary: Some("# honk: trimmed".into()),
            replies: vec![QuotedReply {
                header: "# T1 (wake: x) · ask".into(),
                passages: vec![vec!["ship v2?".into()]],
                prefills: vec![Some("yes".into())],
                in_progress: false,
            }],
            skipped_since_last_prompt: Some(8),
            ..Default::default()
        };
        assert!(!all_matched.composer_text().contains("not searched"));

        // No hint when untrimmed (e.g. `/quote full N -- <notes>` or trim failure).
        let untrimmed = QuoteReply {
            replies: vec![QuotedReply {
                header: "# T1 (wake: x)".into(),
                passages: vec![vec!["ship v2?".into()]],
                prefills: vec![],
                in_progress: false,
            }],
            unmatched_notes: vec!["note 1".into()],
            skipped_since_last_prompt: Some(8),
            ..Default::default()
        };
        assert!(!untrimmed.composer_text().contains("not searched"));
    }
}
