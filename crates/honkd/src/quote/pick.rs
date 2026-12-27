//! Which replies `/quote` takes (moved from honk chat, `crates/honk/src/tui/quote.rs`).
//!
//! A turn is a user block plus every block after it up to the next user block. Its reply is
//! the text of its assistant blocks (thoughts, tools and notices are left out). Turns with no
//! reply text do not count, so silent wake runs are skipped. The user block only labels the
//! turn: stall-watch wakes, swarm messages and Jonathan's own prompts are never quoted.
//!
//! `Last(N)` takes the last N such turns. `Since` takes every such turn from Jonathan's own
//! last prompt (`Trigger::You`) onward, the reply to that prompt included; `Prev` does the
//! same from the prompt before that one.
//! A `/compact` is not his prompt: stall-watch sends them too, and nothing tells the two apart.
//! See docs/plans/2026-11-19-quote-replies.md.

use super::time::{ResolvedTime, TimeZone};
use super::turns::{Block, Kind};
pub use honk_wire::quote::{Pick, quote_lines};
pub use honk_wire::{Trigger, classify};

/// Why nothing was quoted.
#[derive(Debug, PartialEq, Eq)]
pub enum Empty {
    /// No turn has reply text (or N was 0).
    NoReplies,
    /// `Since`, but the transcript has no prompt of yours.
    NeverSpoke,
    /// `Since` or `After`, but no turn after the anchor has reply text yet.
    NothingSince,
    /// `Time`, and there are replies in the transcript, but none at or after the requested time.
    /// Carries the formatted local time (`MM-DD HH:MM`) of the latest timestamped reply, if any.
    NothingSinceTime { latest: Option<String> },
    /// `Prev`, but the transcript has only one prompt of yours.
    OnePrompt,
    /// `After { id }`, but no turn in the transcript has an assistant block with `id`.
    AnchorNotFound,
}

/// The quoted replies and how many turns they cover.
#[derive(Debug, PartialEq, Eq)]
pub struct Quoted {
    pub text: String,
    pub count: usize,
    /// The picked replies, oldest first, unquoted (for `/quote`'s model trim, `super::trim`).
    pub replies: Vec<Reply>,
    /// `Since`: the text of the prompt counted from.
    pub your_prompt: Option<String>,
    /// `Time`: standalone notice when no reply fell in the requested minute and we started from
    /// the next reply after it (e.g. `"no reply at 00:00; starting from 00:07"`).
    pub time_notice: Option<String>,
}

/// One picked reply: its `# <time> (<label>)` header line and its text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reply {
    /// Message id of the first non-empty assistant block in this turn.
    pub id: String,
    pub header: String,
    pub text: String,
    /// The run is still writing it.
    pub in_progress: bool,
    /// Your prompt, when this is the reply to one (context for the trim, never quoted).
    pub your_prompt: Option<String>,
    /// Unix seconds from goose's `_meta.goose.created` (first non-empty assistant chunk).
    pub created: Option<i64>,
}

struct Turn {
    trigger: Trigger,
    is_compact: bool,
    prompt: String,
    reply: Vec<String>,
    reply_ids: Vec<String>,
    created: Option<i64>,
}

fn build_turns(blocks: &[Block]) -> Vec<Turn> {
    let mut turns: Vec<Turn> = Vec::new();
    for b in blocks {
        match b.kind {
            Kind::User => turns.push(Turn {
                trigger: classify(&b.text),
                is_compact: b.text.trim() == "/compact",
                prompt: b.text.clone(),
                reply: Vec::new(),
                reply_ids: Vec::new(),
                created: None,
            }),
            Kind::Assistant => {
                if turns.is_empty() {
                    turns.push(Turn {
                        trigger: Trigger::Start,
                        is_compact: false,
                        prompt: String::new(),
                        reply: Vec::new(),
                        reply_ids: Vec::new(),
                        created: None,
                    });
                }
                let turn = turns.last_mut().expect("non-empty");
                let text = b.text.trim();
                if !text.is_empty() {
                    if turn.created.is_none() {
                        turn.created = b.created;
                    }
                    turn.reply.push(text.to_string());
                    turn.reply_ids.push(b.id.clone());
                }
            }
        }
    }
    turns
}

/// Number of eligible replies from Jonathan's last non-`/compact` prompt onward, or `None` if
/// the transcript has no prompt of his.
pub fn count_since_last_prompt(blocks: &[Block]) -> Option<usize> {
    let turns = build_turns(blocks);
    let start = turns
        .iter()
        .rposition(|t| t.trigger == Trigger::You && !t.is_compact)?;
    Some(
        turns[start..]
            .iter()
            .filter(|t| !t.reply.is_empty() && !t.is_compact)
            .count(),
    )
}

/// Builds the quote of the turns `pick` selects, oldest first.
/// `running`: a run is active, so the last turn's reply may still be streaming.
/// `fmt_time` formats unix seconds for the header (injected so tests don't depend on the TZ).
pub fn build(
    blocks: &[Block],
    pick: &Pick,
    running: bool,
    fmt_time: impl Fn(i64) -> Option<String>,
) -> Result<Quoted, Empty> {
    build_with_time(
        blocks,
        pick,
        None,
        running,
        fmt_time,
        &super::time::SystemTz,
    )
}

/// Like [`build`], with an already-resolved cutoff and timezone for `Pick::Time`.
pub fn build_with_time(
    blocks: &[Block],
    pick: &Pick,
    resolved_time: Option<&ResolvedTime>,
    running: bool,
    fmt_time: impl Fn(i64) -> Option<String>,
    tz: &impl TimeZone,
) -> Result<Quoted, Empty> {
    let turns = build_turns(blocks);
    let last_idx = turns.len().checked_sub(1);
    let mut your_prompt = None;
    let mut time_notice = None;
    let (start, n, empty) = match pick {
        Pick::Last { n } => (0, *n, Empty::NoReplies),
        Pick::Since | Pick::Prev => {
            let back = usize::from(matches!(pick, Pick::Prev));
            let yours: Vec<usize> = turns
                .iter()
                .enumerate()
                .filter(|(_, t)| t.trigger == Trigger::You && !t.is_compact)
                .map(|(i, _)| i)
                .collect();
            if yours.is_empty() {
                return Err(Empty::NeverSpoke);
            }
            let Some(&start) = yours.iter().rev().nth(back) else {
                return Err(Empty::OnePrompt);
            };
            your_prompt = Some(turns[start].prompt.clone());
            (start, usize::MAX, Empty::NothingSince)
        }
        Pick::After { id, inclusive } => {
            let Some(pos) = turns
                .iter()
                .rposition(|t| t.reply_ids.iter().any(|rid| rid == id))
            else {
                return Err(Empty::AnchorNotFound);
            };
            let start = if *inclusive { pos } else { pos + 1 };
            (start, usize::MAX, Empty::NothingSince)
        }
        Pick::Time { .. } => {
            let resolved = resolved_time.expect("Pick::Time requires resolved_time");
            let all_eligible: Vec<(usize, &Turn)> = turns
                .iter()
                .enumerate()
                .filter(|(_, t)| !t.reply.is_empty() && !t.is_compact)
                .collect();
            if all_eligible.is_empty() {
                return Err(Empty::NoReplies);
            }
            let Some(pos) = all_eligible
                .iter()
                .position(|(_, t)| t.created.is_some_and(|c| c >= resolved.secs))
            else {
                let latest = all_eligible
                    .iter()
                    .filter_map(|(_, t)| t.created)
                    .max()
                    .and_then(&fmt_time);
                return Err(Empty::NothingSinceTime { latest });
            };
            let first_created = all_eligible[pos].1.created.expect("matched created");
            if let Some(actual_local) = tz.local_minute(first_created)
                && actual_local != resolved.local
            {
                let actual_str = if !resolved.had_date && actual_local.same_date(resolved.local) {
                    actual_local.format_hhmm()
                } else {
                    actual_local.format_header()
                };
                time_notice = Some(format!(
                    "no reply at {}; starting from {actual_str}",
                    resolved.display
                ));
            }
            (all_eligible[pos].0, usize::MAX, Empty::NoReplies)
        }
    };
    let eligible: Vec<(usize, &Turn)> = turns
        .iter()
        .enumerate()
        .skip(start)
        .filter(|(_, t)| !t.reply.is_empty() && !t.is_compact)
        .collect();
    let picked = &eligible[eligible.len().saturating_sub(n)..];
    if picked.is_empty() {
        return Err(empty);
    }

    let replies: Vec<Reply> = picked
        .iter()
        .map(|(idx, turn)| {
            let in_progress = running && Some(*idx) == last_idx;
            let mut label = turn.trigger.label();
            if in_progress {
                label.push_str(", in progress");
            }
            let mut header = String::from("# ");
            if let Some(time) = turn.created.and_then(&fmt_time) {
                header.push_str(&time);
                header.push(' ');
            }
            header.push_str(&format!("({label})"));
            Reply {
                id: turn.reply_ids[0].clone(),
                header,
                text: turn.reply.join("\n\n"),
                in_progress,
                your_prompt: (turn.trigger == Trigger::You && !turn.is_compact)
                    .then(|| turn.prompt.clone()),
                created: turn.created,
            }
        })
        .collect();
    let text = replies
        .iter()
        .map(|r| format!("{}\n{}", r.header, quote_lines(r.text.lines())))
        .collect::<Vec<_>>()
        .join("\n\n");
    Ok(Quoted {
        text,
        count: picked.len(),
        replies,
        your_prompt,
        time_notice,
    })
}

/// `MM-DD HH:MM` in the host's local time zone.
pub fn local_time(secs: i64) -> Option<String> {
    let t: libc::time_t = secs;
    // SAFETY: localtime_r writes only into `tm`, which we own; honkd never calls setenv.
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    let r = unsafe { libc::localtime_r(&t, &mut tm) };
    if r.is_null() {
        return None;
    }
    Some(format!(
        "{:02}-{:02} {:02}:{:02}",
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min
    ))
}

/// `YYYY-MM-DDTHH:MM:SSZ` in UTC (for structured logs).
pub fn utc_time(secs: i64) -> Option<String> {
    let t: libc::time_t = secs;
    // SAFETY: gmtime_r writes only into `tm`, which we own.
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    let r = unsafe { libc::gmtime_r(&t, &mut tm) };
    if r.is_null() {
        return None;
    }
    Some(format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn block_id(kind: Kind, id: &str, text: &str, created: Option<i64>) -> Block {
        Block {
            kind,
            id: id.into(),
            text: text.into(),
            created,
        }
    }
    fn block(kind: Kind, text: &str, created: Option<i64>) -> Block {
        let id = match (kind, created) {
            (Kind::User, _) => format!("u_{text}"),
            (Kind::Assistant, Some(c)) => format!("a_{c}_{text}"),
            (Kind::Assistant, None) => format!("a_{text}"),
        };
        block_id(kind, &id, text, created)
    }
    fn user(t: &str) -> Block {
        block(Kind::User, t, None)
    }
    fn ast(t: &str, c: i64) -> Block {
        block(Kind::Assistant, t, Some(c))
    }
    fn fmt(secs: i64) -> Option<String> {
        Some(format!("T{secs}"))
    }

    #[test]
    fn picks_last_n_replies_oldest_first_and_skips_silent_turns() {
        let blocks = vec![
            user("first prompt"),
            ast("old reply", 10),
            user("[sw wake run=r reason=heartbeat] quiet"),
            user("<swarm_message v=\"1\" from=\"ses_w\">\nresult"),
            ast("swarm reply", 30),
            user("[sw wake run=r reason=mail] mail"),
            ast("line 1\n\nline 3", 40),
        ];
        let q = build(&blocks, &Pick::Last { n: 2 }, false, fmt).unwrap();
        assert_eq!(q.count, 2);
        assert_eq!(
            q.text,
            "# T30 (swarm: ses_w)\n> swarm reply\n\n# T40 (wake: mail)\n> line 1\n>\n> line 3"
        );
    }

    #[test]
    fn joins_multiple_text_blocks_in_a_turn_and_excludes_user_text() {
        let blocks = vec![user("please do x"), ast("part one", 5), ast("part two", 6)];
        let q = build(&blocks, &Pick::Last { n: 3 }, false, fmt).unwrap();
        assert_eq!(q.count, 1);
        assert_eq!(q.text, "# T5 (you)\n> part one\n>\n> part two");
    }

    #[test]
    fn missing_created_omits_time_and_start_turn_is_labelled() {
        let blocks = vec![block(Kind::Assistant, "hello", None)];
        let q = build(&blocks, &Pick::Last { n: 1 }, false, fmt).unwrap();
        assert_eq!(q.text, "# (start)\n> hello");
    }

    #[test]
    fn compact_turns_skipped_and_running_marks_last() {
        let blocks = vec![
            user("hi"),
            ast("answer", 1),
            user("/compact"),
            ast("Compaction complete", 2),
            user("next"),
            ast("partial", 3),
        ];
        let q = build(&blocks, &Pick::Last { n: 5 }, true, fmt).unwrap();
        assert_eq!(q.count, 2);
        assert_eq!(
            q.text,
            "# T1 (you)\n> answer\n\n# T3 (you, in progress)\n> partial"
        );
    }

    #[test]
    fn running_does_not_mark_an_earlier_turn() {
        let blocks = vec![user("hi"), ast("done", 1), user("next")];
        let q = build(&blocks, &Pick::Last { n: 1 }, true, fmt).unwrap();
        assert_eq!(q.text, "# T1 (you)\n> done");
    }

    #[test]
    fn nothing_to_quote() {
        assert_eq!(
            build(&[], &Pick::Last { n: 3 }, false, fmt),
            Err(Empty::NoReplies)
        );
        assert_eq!(
            build(&[user("x"), user("y")], &Pick::Last { n: 3 }, false, fmt),
            Err(Empty::NoReplies)
        );
        assert_eq!(
            build(&[user("x"), ast("y", 1)], &Pick::Last { n: 0 }, false, fmt),
            Err(Empty::NoReplies)
        );
    }

    #[test]
    fn since_you_quotes_from_your_last_prompt_including_its_reply() {
        let blocks = vec![
            user("old prompt"),
            ast("old reply", 1),
            user("latest prompt"),
            ast("reply to you", 2),
            user("[sw wake run=r reason=mail] mail"),
            ast("wake reply", 3),
            user("<swarm_message v=\"1\" from=\"ses_w\">\nresult"),
            user("You are goose session x, resume"),
            ast("goose reply", 4),
        ];
        let q = since(&blocks, false).unwrap();
        assert_eq!(q.count, 3);
        assert_eq!(
            q.text,
            "# T2 (you)\n> reply to you\n\n# T3 (wake: mail)\n> wake reply\n\n# T4 (goose)\n> goose reply"
        );
    }

    #[test]
    fn since_you_has_no_cap() {
        let mut blocks = vec![user("me")];
        for i in 0..120 {
            blocks.push(user("[sw wake run=r reason=x] x"));
            blocks.push(ast(&format!("r{i}"), i));
        }
        let q = since(&blocks, false).unwrap();
        assert_eq!(q.count, 120);
        assert!(
            q.text.contains("> r0\n") && q.text.ends_with("> r119"),
            "{}",
            q.text
        );
        let q = build(&blocks, &Pick::Last { n: 500 }, false, fmt).unwrap();
        assert_eq!(q.count, 120);
    }

    #[test]
    fn since_you_compact_is_not_your_prompt() {
        let blocks = vec![
            user("me"),
            ast("a", 1),
            user("[sw wake run=r reason=x] x"),
            ast("w", 2),
            user("/compact"),
            ast("Compaction complete", 2),
            user("[sw wake run=r reason=x] x"),
            ast("b", 3),
        ];
        let q = since(&blocks, false).unwrap();
        assert_eq!(
            q.text,
            "# T1 (you)\n> a\n\n# T2 (wake: x)\n> w\n\n# T3 (wake: x)\n> b"
        );
    }

    #[test]
    fn since_you_edge_cases() {
        let wake_only = vec![user("[sw wake run=r reason=x] x"), ast("a", 1)];
        assert_eq!(since(&wake_only, false), Err(Empty::NeverSpoke));
        assert_eq!(since(&[ast("hello", 1)], false), Err(Empty::NeverSpoke));
        let waiting = vec![user("me"), ast("a", 1), user("again")];
        assert_eq!(since(&waiting, true), Err(Empty::NothingSince));
        let silent = vec![user("me"), user("[sw wake run=r reason=x] x")];
        assert_eq!(since(&silent, false), Err(Empty::NothingSince));
    }

    #[test]
    fn since_you_marks_the_running_turn() {
        let blocks = vec![user("me"), ast("partial", 1)];
        let q = since(&blocks, true).unwrap();
        assert_eq!(q.text, "# T1 (you, in progress)\n> partial");
    }

    #[test]
    fn since_prev_counts_from_the_prompt_before_your_last() {
        let blocks = vec![
            user("first"),
            ast("a", 1),
            user("[sw wake run=r reason=x] x"),
            ast("w", 2),
            user("/compact"),
            ast("c", 3),
            user("second"),
            ast("b", 4),
        ];
        let q = build(&blocks, &Pick::Prev, false, fmt).unwrap();
        assert_eq!(
            q.text,
            "# T1 (you)\n> a\n\n# T2 (wake: x)\n> w\n\n# T4 (you)\n> b"
        );
        assert_eq!(q.your_prompt.as_deref(), Some("first"));
        let one = vec![user("only"), ast("a", 1)];
        assert_eq!(build(&one, &Pick::Prev, false, fmt), Err(Empty::OnePrompt));
        assert_eq!(
            build(&[ast("a", 1)], &Pick::Prev, false, fmt),
            Err(Empty::NeverSpoke)
        );
    }

    fn since(blocks: &[Block], running: bool) -> Result<Quoted, Empty> {
        build(blocks, &Pick::Since, running, fmt)
    }

    #[test]
    fn after_picks_strictly_subsequent_replies_and_handles_edge_cases() {
        let blocks = vec![
            user("me"),
            block_id(Kind::Assistant, "a1", "first part", Some(1)),
            block_id(Kind::Assistant, "a1b", "second part", Some(2)),
            user("/compact"),
            block_id(Kind::Assistant, "ac", "Compaction complete", Some(3)),
            user("[sw wake run=r reason=heartbeat] quiet"),
            user("[sw wake run=r reason=mail] mail"),
            block_id(Kind::Assistant, "a2", "new mail", Some(4)),
            user("[sw wake run=r reason=ci] ci"),
            block_id(Kind::Assistant, "a3", "streaming", Some(5)),
        ];
        // After the first turn's id ("a1" or "a1b"), skips /compact and silent turns.
        let q = build(
            &blocks,
            &Pick::After {
                id: "a1".into(),
                inclusive: false,
            },
            true,
            fmt,
        )
        .unwrap();
        assert_eq!(q.count, 2);
        assert_eq!(q.replies[0].id, "a2");
        assert_eq!(q.replies[1].id, "a3");
        assert!(q.replies[1].in_progress);
        assert_eq!(
            q.text,
            "# T4 (wake: mail)\n> new mail\n\n# T5 (wake: ci, in progress)\n> streaming"
        );
        // Matching a later assistant block in the same turn works identically.
        let q2 = build(
            &blocks,
            &Pick::After {
                id: "a1b".into(),
                inclusive: false,
            },
            true,
            fmt,
        )
        .unwrap();
        assert_eq!(q2.text, q.text);

        // Nothing new after the newest reply.
        assert_eq!(
            build(
                &blocks,
                &Pick::After {
                    id: "a3".into(),
                    inclusive: false,
                },
                false,
                fmt
            ),
            Err(Empty::NothingSince)
        );

        // Inclusive anchor re-includes the turn itself (e.g. when the previous quote caught it
        // in progress and it later grew or added another assistant block in the same turn).
        let mut grown = blocks.clone();
        grown[9].text = "streaming finished".into();
        grown.push(block_id(Kind::Assistant, "a3b", "shall I merge?", Some(6)));
        let q_inc = build(
            &grown,
            &Pick::After {
                id: "a3".into(),
                inclusive: true,
            },
            false,
            fmt,
        )
        .unwrap();
        assert_eq!(q_inc.count, 1);
        assert_eq!(q_inc.replies[0].id, "a3");
        assert!(!q_inc.replies[0].in_progress);
        assert_eq!(
            q_inc.text,
            "# T5 (wake: ci)\n> streaming finished\n>\n> shall I merge?"
        );

        // Unknown anchor id.
        assert_eq!(
            build(
                &blocks,
                &Pick::After {
                    id: "missing".into(),
                    inclusive: false,
                },
                false,
                fmt
            ),
            Err(Empty::AnchorNotFound)
        );
    }

    #[test]
    fn local_time_has_expected_shape() {
        let s = local_time(1_795_121_237).unwrap();
        assert_eq!(s.len(), "11-19 14:32".len());
        assert_eq!(&s[2..3], "-");
        assert_eq!(&s[8..9], ":");
    }

    #[test]
    fn utc_time_formats_epoch_and_known_timestamp() {
        assert_eq!(utc_time(0).as_deref(), Some("1970-01-01T00:00:00Z"));
        assert_eq!(
            utc_time(1_795_121_237).as_deref(),
            Some("2026-11-19T20:47:17Z")
        );
    }

    #[test]
    fn count_since_last_prompt_matches_since_rules() {
        assert_eq!(count_since_last_prompt(&[]), None);
        let wake_only = vec![user("[sw wake run=r reason=x] x"), ast("a", 1)];
        assert_eq!(count_since_last_prompt(&wake_only), None);
        let waiting = vec![user("me"), ast("a", 1), user("again")];
        assert_eq!(count_since_last_prompt(&waiting), Some(0));
        let blocks = vec![
            user("old"),
            ast("old-r", 1),
            user("latest"),
            ast("r1", 2),
            user("/compact"),
            ast("Compaction complete", 3),
            user("[sw wake run=r reason=x] x"),
            ast("r2", 4),
            user("[sw wake run=r reason=x] quiet"),
            user("[sw wake run=r reason=x] y"),
            ast("r3", 5),
        ];
        assert_eq!(count_since_last_prompt(&blocks), Some(3));
    }
}
