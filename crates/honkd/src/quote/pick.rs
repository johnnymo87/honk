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

use super::posts::Post;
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

struct AssistantBlock {
    id: String,
    text: String,
    created: Option<i64>,
}

struct Turn {
    trigger: Trigger,
    is_compact: bool,
    prompt: String,
    user_created: Option<i64>,
    blocks: Vec<AssistantBlock>,
}

impl Turn {
    fn first_created(&self) -> Option<i64> {
        self.user_created
            .into_iter()
            .chain(self.blocks.iter().filter_map(|b| b.created))
            .min()
    }

    fn last_created(&self) -> Option<i64> {
        self.user_created
            .into_iter()
            .chain(self.blocks.iter().filter_map(|b| b.created))
            .max()
    }
}

fn build_turns(blocks: &[Block]) -> Vec<Turn> {
    let mut turns: Vec<Turn> = Vec::new();
    for b in blocks {
        match b.kind {
            Kind::User => turns.push(Turn {
                trigger: classify(&b.text),
                is_compact: b.text.trim() == "/compact",
                prompt: b.text.clone(),
                user_created: b.created,
                blocks: Vec::new(),
            }),
            Kind::Assistant => {
                if turns.is_empty() {
                    turns.push(Turn {
                        trigger: Trigger::Start,
                        is_compact: false,
                        prompt: String::new(),
                        user_created: None,
                        blocks: Vec::new(),
                    });
                }
                let turn = turns.last_mut().expect("non-empty");
                let text = b.text.trim();
                if !text.is_empty() {
                    turn.blocks.push(AssistantBlock {
                        id: b.id.clone(),
                        text: text.to_string(),
                        created: b.created,
                    });
                }
            }
        }
    }
    turns
}

/// Computes an effective start timestamp (unix seconds) for each turn so posts can be assigned
/// even when a turn's user block has no `_meta.goose.created` (e.g., pre-existing honkd logs
/// recorded before user-frame timestamping).
fn effective_turn_starts(turns: &[Turn]) -> Vec<Option<i64>> {
    let mut starts = Vec::with_capacity(turns.len());
    let mut prev_end: Option<i64> = None;
    for t in turns {
        let start = if let Some(u) = t.user_created {
            // A queued steer can carry a `created` timestamp earlier than the previous turn's
            // last assistant block; clamp to `prev_end` so posts from the earlier turn stay there.
            Some(prev_end.map_or(u, |pe| u.max(pe)))
        } else if let Some(pe) = prev_end {
            // The turn began after the previous turn's last known block; clamp to this turn's
            // own first block if it happened in the same second.
            let inferred = pe.saturating_add(1);
            Some(match t.first_created() {
                Some(fc) if fc < inferred => fc,
                _ => inferred,
            })
        } else {
            t.first_created()
        };
        starts.push(start);
        if let Some(le) = t.last_created() {
            prev_end = Some(prev_end.map_or(le, |p| p.max(le)));
        }
    }
    starts
}

/// Assigns each non-empty, unique-id post to its enclosing turn by delivery timestamp.
/// Posts earlier than every timestamped turn are attached to a `Trigger::Start` turn at index 0
/// (unless turn 0 itself has an untimestamped user block, in which case it may have started
/// before the post).
fn assign_posts_to_turns(turns: &mut Vec<Turn>, posts: &[Post]) -> Vec<Vec<Post>> {
    let mut seen_ids = std::collections::HashSet::new();
    let mut valid: Vec<Post> = posts
        .iter()
        .filter(|p| !p.text.trim().is_empty() && seen_ids.insert(p.id.as_str()))
        .cloned()
        .collect();
    if valid.is_empty() {
        return vec![Vec::new(); turns.len()];
    }
    valid.sort_by(|a, b| {
        a.created_at
            .cmp(&b.created_at)
            .then_with(|| a.id.cmp(&b.id))
    });

    let starts = effective_turn_starts(turns);
    let any_timestamped = starts.iter().any(Option::is_some);
    let mut per_turn: Vec<Vec<Post>> = vec![Vec::new(); turns.len()];
    let mut before_all: Vec<Post> = Vec::new();

    for post in valid {
        let secs = post.created_secs();
        if let Some(idx) = starts.iter().rposition(|s| s.is_some_and(|st| st <= secs)) {
            per_turn[idx].push(post);
        } else if !any_timestamped {
            if turns.is_empty() {
                before_all.push(post);
            } else {
                per_turn[turns.len() - 1].push(post);
            }
        } else if turns
            .first()
            .is_some_and(|t| t.trigger != Trigger::Start && t.user_created.is_none())
        {
            per_turn[0].push(post);
        } else {
            before_all.push(post);
        }
    }

    if !before_all.is_empty() {
        if turns.first().is_some_and(|t| t.trigger == Trigger::Start) {
            before_all.append(&mut per_turn[0]);
            per_turn[0] = before_all;
        } else {
            turns.insert(
                0,
                Turn {
                    trigger: Trigger::Start,
                    is_compact: false,
                    prompt: String::new(),
                    user_created: None,
                    blocks: Vec::new(),
                },
            );
            per_turn.insert(0, before_all);
        }
    }

    per_turn
}

struct EmitItem {
    turn_idx: usize,
    ids: Vec<String>,
    reply: Reply,
}

fn format_post_header(
    trigger: &Trigger,
    created_secs: i64,
    fmt_time: &impl Fn(i64) -> Option<String>,
) -> String {
    let label = match trigger {
        Trigger::Start => "post".to_string(),
        other => format!("post, {}", other.label()),
    };
    let mut header = String::from("# ");
    if let Some(time) = fmt_time(created_secs) {
        header.push_str(&time);
        header.push(' ');
    }
    header.push_str(&format!("({label})"));
    header
}

fn format_answer_header(
    trigger: &Trigger,
    created: Option<i64>,
    in_progress: bool,
    fmt_time: &impl Fn(i64) -> Option<String>,
) -> String {
    let mut label = trigger.label();
    if in_progress {
        label.push_str(", in progress");
    }
    let mut header = String::from("# ");
    if let Some(time) = created.and_then(fmt_time) {
        header.push_str(&time);
        header.push(' ');
    }
    header.push_str(&format!("({label})"));
    header
}

fn collect_items(
    turns: &[Turn],
    per_turn_posts: &[Vec<Post>],
    running: bool,
    fmt_time: &impl Fn(i64) -> Option<String>,
) -> Vec<EmitItem> {
    let last_idx = turns.len().checked_sub(1);
    let mut items = Vec::new();
    for (idx, (turn, posts)) in turns.iter().zip(per_turn_posts.iter()).enumerate() {
        let turn_in_progress = running && Some(idx) == last_idx;
        let has_answer = !turn.blocks.is_empty() && !turn.is_compact;
        let mut prompt_for_turn =
            (turn.trigger == Trigger::You && !turn.is_compact).then(|| turn.prompt.clone());

        if posts.is_empty() {
            if has_answer {
                let created = turn.blocks.iter().find_map(|b| b.created);
                let text = turn
                    .blocks
                    .iter()
                    .map(|b| b.text.as_str())
                    .collect::<Vec<_>>()
                    .join("\n\n");
                let ids: Vec<String> = turn.blocks.iter().map(|b| b.id.clone()).collect();
                items.push(EmitItem {
                    turn_idx: idx,
                    ids: ids.clone(),
                    reply: Reply {
                        id: ids[0].clone(),
                        header: format_answer_header(
                            &turn.trigger,
                            created,
                            turn_in_progress,
                            fmt_time,
                        ),
                        text,
                        in_progress: turn_in_progress,
                        your_prompt: prompt_for_turn.take(),
                        created,
                    },
                });
            }
            continue;
        }

        // If a delivered post in this turn has the exact same trimmed text as the turn's
        // completed assistant answer, emit it once (as the post) and keep the assistant's
        // message ids as aliases so `Pick::After` still resolves either id.
        let mut full_dedup_post_idx = None;
        if has_answer && !turn_in_progress {
            let full_answer = turn
                .blocks
                .iter()
                .map(|b| b.text.as_str())
                .collect::<Vec<_>>()
                .join("\n\n");
            let ans_trimmed = full_answer.trim();
            full_dedup_post_idx = posts.iter().position(|p| p.text.trim() == ans_trimmed);
        }

        if !has_answer || full_dedup_post_idx.is_some() {
            for (pi, p) in posts.iter().enumerate() {
                let secs = p.created_secs();
                let mut ids = vec![p.id.clone()];
                if full_dedup_post_idx == Some(pi) {
                    ids.extend(turn.blocks.iter().map(|b| b.id.clone()));
                }
                items.push(EmitItem {
                    turn_idx: idx,
                    ids,
                    reply: Reply {
                        id: p.id.clone(),
                        header: format_post_header(&turn.trigger, secs, fmt_time),
                        text: p.text.trim().to_string(),
                        in_progress: false,
                        your_prompt: prompt_for_turn.take(),
                        created: Some(secs),
                    },
                });
            }
            continue;
        }

        // Interleave assistant blocks and posts chronologically, splitting assistant text at post
        // boundaries so pre-post text, post, and closing answer appear in order and `:quote more`
        // anchored on a post still picks up closing text written after it.
        // Blocks with `created < post.created_secs()` precede that post; blocks with `created >=
        // post.created_secs()` (or no timestamp) follow it.
        let mut block_cursor = 0usize;
        let mut segs: Vec<Vec<&AssistantBlock>> = Vec::with_capacity(posts.len() + 1);
        for p in posts {
            let p_secs = p.created_secs();
            let start = block_cursor;
            while block_cursor < turn.blocks.len()
                && turn.blocks[block_cursor]
                    .created
                    .is_some_and(|c| c < p_secs)
            {
                block_cursor += 1;
            }
            segs.push(turn.blocks[start..block_cursor].iter().collect());
        }
        segs.push(turn.blocks[block_cursor..].iter().collect());

        // Per-segment dedup for completed turns (if one segment matches an adjacent post).
        let mut seg_dedup_to_post: Vec<Option<usize>> = vec![None; segs.len()];
        if !turn_in_progress {
            for (si, seg) in segs.iter().enumerate() {
                if seg.is_empty() {
                    continue;
                }
                let seg_text = seg
                    .iter()
                    .map(|b| b.text.as_str())
                    .collect::<Vec<_>>()
                    .join("\n\n");
                let trimmed = seg_text.trim();
                if let Some(pi) = posts.iter().position(|p| p.text.trim() == trimmed) {
                    seg_dedup_to_post[si] = Some(pi);
                }
            }
        }

        let last_seg_idx = segs.len() - 1;
        for (si, seg) in segs.iter().enumerate() {
            if !seg.is_empty() && seg_dedup_to_post[si].is_none() {
                let seg_in_progress = turn_in_progress && si == last_seg_idx;
                let created = seg.iter().find_map(|b| b.created);
                let text = seg
                    .iter()
                    .map(|b| b.text.as_str())
                    .collect::<Vec<_>>()
                    .join("\n\n");
                let ids: Vec<String> = seg.iter().map(|b| b.id.clone()).collect();
                items.push(EmitItem {
                    turn_idx: idx,
                    ids: ids.clone(),
                    reply: Reply {
                        id: ids[0].clone(),
                        header: format_answer_header(
                            &turn.trigger,
                            created,
                            seg_in_progress,
                            fmt_time,
                        ),
                        text,
                        in_progress: seg_in_progress,
                        your_prompt: prompt_for_turn.take(),
                        created,
                    },
                });
            }
            if let Some(p) = posts.get(si) {
                let secs = p.created_secs();
                let mut ids = vec![p.id.clone()];
                for (dsi, mapped) in seg_dedup_to_post.iter().enumerate() {
                    if *mapped == Some(si) {
                        ids.extend(segs[dsi].iter().map(|b| b.id.clone()));
                    }
                }
                items.push(EmitItem {
                    turn_idx: idx,
                    ids,
                    reply: Reply {
                        id: p.id.clone(),
                        header: format_post_header(&turn.trigger, secs, fmt_time),
                        text: p.text.trim().to_string(),
                        in_progress: false,
                        your_prompt: prompt_for_turn.take(),
                        created: Some(secs),
                    },
                });
            }
        }
    }
    items
}

/// Number of eligible replies (answers + delivered posts) from Jonathan's last non-`/compact`
/// prompt onward, or `None` if the transcript has no prompt of his.
pub fn count_since_last_prompt_with_posts(blocks: &[Block], posts: &[Post]) -> Option<usize> {
    let mut turns = build_turns(blocks);
    let per_turn_posts = assign_posts_to_turns(&mut turns, posts);
    let start = turns
        .iter()
        .rposition(|t| t.trigger == Trigger::You && !t.is_compact)?;
    let items = collect_items(&turns, &per_turn_posts, false, &|_| None);
    Some(items.iter().filter(|it| it.turn_idx >= start).count())
}

/// Number of eligible replies from Jonathan's last non-`/compact` prompt onward, or `None` if
/// the transcript has no prompt of his.
pub fn count_since_last_prompt(blocks: &[Block]) -> Option<usize> {
    count_since_last_prompt_with_posts(blocks, &[])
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
    build_with_posts(
        blocks,
        &[],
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
    build_with_posts(blocks, &[], pick, resolved_time, running, fmt_time, tz)
}

/// Like [`build_with_time`], also merging delivered `./sw say` posts in place by time.
pub fn build_with_posts(
    blocks: &[Block],
    posts: &[Post],
    pick: &Pick,
    resolved_time: Option<&ResolvedTime>,
    running: bool,
    fmt_time: impl Fn(i64) -> Option<String>,
    tz: &impl TimeZone,
) -> Result<Quoted, Empty> {
    let mut turns = build_turns(blocks);
    let per_turn_posts = assign_posts_to_turns(&mut turns, posts);
    let items = collect_items(&turns, &per_turn_posts, running, &fmt_time);

    let mut your_prompt = None;
    let mut time_notice = None;
    let picked: Vec<Reply> = match pick {
        Pick::Last { n } => {
            if *n == 0 || items.is_empty() {
                return Err(Empty::NoReplies);
            }
            let start = items.len().saturating_sub(*n);
            items.into_iter().skip(start).map(|it| it.reply).collect()
        }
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
            let Some(&start_turn) = yours.iter().rev().nth(back) else {
                return Err(Empty::OnePrompt);
            };
            your_prompt = Some(turns[start_turn].prompt.clone());
            let selected: Vec<Reply> = items
                .into_iter()
                .filter(|it| it.turn_idx >= start_turn)
                .map(|it| it.reply)
                .collect();
            if selected.is_empty() {
                return Err(Empty::NothingSince);
            }
            selected
        }
        Pick::After { id, inclusive } => {
            let Some(pos) = items
                .iter()
                .rposition(|it| it.ids.iter().any(|rid| rid == id))
            else {
                return Err(Empty::AnchorNotFound);
            };
            let start = if *inclusive { pos } else { pos + 1 };
            let selected: Vec<Reply> = items.into_iter().skip(start).map(|it| it.reply).collect();
            if selected.is_empty() {
                return Err(Empty::NothingSince);
            }
            selected
        }
        Pick::Time { .. } => {
            let resolved = resolved_time.expect("Pick::Time requires resolved_time");
            if items.is_empty() {
                return Err(Empty::NoReplies);
            }
            let Some(pos) = items
                .iter()
                .position(|it| it.reply.created.is_some_and(|c| c >= resolved.secs))
            else {
                let latest = items
                    .iter()
                    .filter_map(|it| it.reply.created)
                    .max()
                    .and_then(&fmt_time);
                return Err(Empty::NothingSinceTime { latest });
            };
            let first_created = items[pos].reply.created.expect("matched created");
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
            items.into_iter().skip(pos).map(|it| it.reply).collect()
        }
    };

    let count = picked.len();
    let text = picked
        .iter()
        .map(|r| format!("{}\n{}", r.header, quote_lines(r.text.lines())))
        .collect::<Vec<_>>()
        .join("\n\n");
    Ok(Quoted {
        text,
        count,
        replies: picked,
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

    fn user_at(t: &str, c: i64) -> Block {
        block(Kind::User, t, Some(c))
    }

    fn post(id: &str, text: &str, created_ms: i64) -> Post {
        Post {
            id: id.into(),
            text: text.into(),
            created_at: created_ms,
        }
    }

    #[test]
    fn posts_merge_into_turns_in_place_by_time_with_distinct_headers() {
        let blocks = vec![
            user_at("[sw wake run=r1 reason=mail] mail", 100),
            ast("I posted one thing to Jonathan.", 110),
            user_at("[sw wake run=r2 reason=silent] silent", 200),
        ];
        let posts = vec![
            post("post_0", "before first user", 50_000),
            post("post_1b", "second same-sec post", 105_500),
            post("post_1a", "first same-sec post", 105_100),
            post("post_after", "post after answer", 115_000),
            post("post_silent", "post in silent wake", 205_000),
        ];
        let q = build_with_posts(
            &blocks,
            &posts,
            &Pick::Last { n: 10 },
            None,
            false,
            fmt,
            &super::super::time::SystemTz,
        )
        .unwrap();
        let summary: Vec<(&str, &str, &str)> = q
            .replies
            .iter()
            .map(|r| (r.id.as_str(), r.header.as_str(), r.text.as_str()))
            .collect();
        assert_eq!(
            summary,
            vec![
                ("post_0", "# T50 (post)", "before first user"),
                (
                    "post_1a",
                    "# T105 (post, wake: mail)",
                    "first same-sec post"
                ),
                (
                    "post_1b",
                    "# T105 (post, wake: mail)",
                    "second same-sec post"
                ),
                (
                    "a_110_I posted one thing to Jonathan.",
                    "# T110 (wake: mail)",
                    "I posted one thing to Jonathan."
                ),
                (
                    "post_after",
                    "# T115 (post, wake: mail)",
                    "post after answer"
                ),
                (
                    "post_silent",
                    "# T205 (post, wake: silent)",
                    "post in silent wake"
                ),
            ]
        );
    }

    #[test]
    fn posts_work_with_since_prev_last_after_and_time() {
        let blocks = vec![
            user_at("first prompt", 100),
            ast("ans1", 110),
            user_at("second prompt", 200),
            ast("ans2", 210),
            user_at("[sw wake run=r reason=heartbeat] wake", 300),
            ast("closing note", 310),
        ];
        let posts = vec![
            post("post_1", "post under first prompt", 105_000),
            post("post_2", "post under second prompt", 205_000),
            post(
                "post_wake",
                "Deploy of widget-api finished cleanly",
                305_000,
            ),
        ];
        // Since: includes post_2 (carrying your_prompt), ans2, post_wake, closing note.
        let since = build_with_posts(
            &blocks,
            &posts,
            &Pick::Since,
            None,
            false,
            fmt,
            &super::super::time::SystemTz,
        )
        .unwrap();
        assert_eq!(since.count, 4);
        assert_eq!(since.replies[0].id, "post_2");
        assert_eq!(
            since.replies[0].your_prompt.as_deref(),
            Some("second prompt")
        );
        assert_eq!(since.replies[1].your_prompt, None);
        assert_eq!(since.replies[2].id, "post_wake");
        assert_eq!(since.replies[3].text, "closing note");
        assert_eq!(count_since_last_prompt_with_posts(&blocks, &posts), Some(4));

        // Prev: starts from first prompt -> all 6 items.
        let prev = build_with_posts(
            &blocks,
            &posts,
            &Pick::Prev,
            None,
            false,
            fmt,
            &super::super::time::SystemTz,
        )
        .unwrap();
        assert_eq!(prev.count, 6);
        assert_eq!(prev.replies[0].id, "post_1");

        // Last { n: 2 }: post_wake + closing note.
        let last2 = build_with_posts(
            &blocks,
            &posts,
            &Pick::Last { n: 2 },
            None,
            false,
            fmt,
            &super::super::time::SystemTz,
        )
        .unwrap();
        assert_eq!(last2.count, 2);
        assert_eq!(last2.replies[0].id, "post_wake");

        // After { id: "post_wake", inclusive: false } -> closing note only.
        let after = build_with_posts(
            &blocks,
            &posts,
            &Pick::After {
                id: "post_wake".into(),
                inclusive: false,
            },
            None,
            false,
            fmt,
            &super::super::time::SystemTz,
        )
        .unwrap();
        assert_eq!(after.count, 1);
        assert_eq!(after.replies[0].text, "closing note");

        // Time cutoff at 305 -> starts at post_wake.
        let resolved = super::super::time::ResolvedTime {
            secs: 305,
            local: super::super::time::LocalMinute {
                year: 1970,
                month: 1,
                day: 1,
                hour: 0,
                minute: 5,
            },
            had_date: false,
            display: "00:05".into(),
        };
        let by_time = build_with_posts(
            &blocks,
            &posts,
            &Pick::Time {
                from: "00:05".into(),
                to: None,
            },
            Some(&resolved),
            false,
            fmt,
            &super::super::time::SystemTz,
        )
        .unwrap();
        assert_eq!(by_time.count, 2);
        assert_eq!(by_time.replies[0].id, "post_wake");
    }

    #[test]
    fn posts_dedup_identical_text_and_never_mark_in_progress() {
        let blocks = vec![
            user_at("[sw wake run=r1 reason=mail] mail", 100),
            block_id(Kind::Assistant, "msg_dup", "same text\n", Some(110)),
            user_at("[sw wake run=r2 reason=live] live", 200),
            block_id(Kind::Assistant, "msg_live", "still streaming", Some(210)),
        ];
        let posts = vec![
            post("post_dup", "  same text ", 105_000),
            post("post_dup", "duplicate id ignored", 106_000),
            post("post_blank", "   \n ", 107_000),
            post("post_live", "still streaming", 205_000),
        ];

        // Completed turn dedups identical text to one item (keeping post), while running turn
        // keeps post (in_progress=false) AND streaming answer (in_progress=true).
        let q = build_with_posts(
            &blocks,
            &posts,
            &Pick::Last { n: 10 },
            None,
            true,
            fmt,
            &super::super::time::SystemTz,
        )
        .unwrap();
        assert_eq!(q.count, 3);
        assert_eq!(q.replies[0].id, "post_dup");
        assert_eq!(q.replies[0].header, "# T105 (post, wake: mail)");
        assert!(!q.replies[0].in_progress);
        assert_eq!(q.replies[1].id, "post_live");
        assert!(!q.replies[1].in_progress);
        assert_eq!(q.replies[2].id, "msg_live");
        assert!(q.replies[2].in_progress);

        // Pick::After using the deduped assistant message id still resolves to post_dup's slot.
        let after = build_with_posts(
            &blocks,
            &posts,
            &Pick::After {
                id: "msg_dup".into(),
                inclusive: false,
            },
            None,
            true,
            fmt,
            &super::super::time::SystemTz,
        )
        .unwrap();
        assert_eq!(after.count, 2);
        assert_eq!(after.replies[0].id, "post_live");
    }

    #[test]
    fn untimestamped_live_user_prompt_assigns_pre_text_post_to_its_own_turn() {
        // Reproduces live turns whose user block lacked `_meta.goose.created`:
        // old turn (100/110), then untimestamped human prompt, post at 205, answer at 210.
        let blocks = vec![
            user_at("[sw wake run=r0 reason=mail] earlier", 100),
            ast("old answer", 110),
            user("what is up?"), // created: None
            ast("final answer", 210),
        ];
        let posts = vec![post("post_live_1", "posted before text", 205_000)];

        let since = build_with_posts(
            &blocks,
            &posts,
            &Pick::Since,
            None,
            false,
            fmt,
            &super::super::time::SystemTz,
        )
        .unwrap();
        assert_eq!(since.count, 2);
        assert_eq!(since.replies[0].id, "post_live_1");
        assert_eq!(since.replies[0].header, "# T205 (post, you)");
        assert_eq!(since.replies[0].text, "posted before text");
        assert_eq!(since.replies[1].text, "final answer");

        // Same when the untimestamped turn has a post and no assistant text at all.
        let blocks_silent = vec![
            user_at("[sw wake run=r0 reason=mail] earlier", 100),
            ast("old answer", 110),
            user("what is up?"), // created: None, no assistant block
        ];
        let since_silent = build_with_posts(
            &blocks_silent,
            &posts,
            &Pick::Since,
            None,
            false,
            fmt,
            &super::super::time::SystemTz,
        )
        .unwrap();
        assert_eq!(since_silent.count, 1);
        assert_eq!(since_silent.replies[0].id, "post_live_1");
        assert_eq!(since_silent.replies[0].header, "# T205 (post, you)");
    }

    #[test]
    fn mid_turn_quote_after_post_does_not_skip_closing_answer_on_quote_more() {
        // Turn: pre-post text (110) -> post (120) -> mid-run /quote -> closing text (130) -> :quote more.
        let wake = user_at("[sw wake run=r1 reason=heartbeat] wake", 100);
        let pre = block_id(Kind::Assistant, "msg_pre", "Checking.", Some(110));
        let post_mid = post("post_mid", "Update posted", 120_000);

        // 1. Mid-turn quote while running (before closing text arrives).
        let mid = build_with_posts(
            &[wake.clone(), pre.clone()],
            std::slice::from_ref(&post_mid),
            &Pick::Last { n: 5 },
            None,
            true,
            fmt,
            &super::super::time::SystemTz,
        )
        .unwrap();
        assert_eq!(mid.count, 2);
        assert_eq!(mid.replies[0].id, "msg_pre");
        assert_eq!(mid.replies[0].text, "Checking.");
        assert_eq!(mid.replies[1].id, "post_mid");
        assert!(!mid.replies[1].in_progress);
        let anchor = mid.replies.last().unwrap().id.clone();
        assert_eq!(anchor, "post_mid");

        // 2. Closing text arrives at 130 (and test same-second 120 as well).
        for close_ts in [130, 120] {
            let close = block_id(
                Kind::Assistant,
                "msg_close",
                "CLOSING needs you",
                Some(close_ts),
            );
            let blocks = vec![wake.clone(), pre.clone(), close];

            // Completed full quote has all three in exact chronological order.
            let full = build_with_posts(
                &blocks,
                std::slice::from_ref(&post_mid),
                &Pick::Last { n: 5 },
                None,
                false,
                fmt,
                &super::super::time::SystemTz,
            )
            .unwrap();
            let texts: Vec<&str> = full.replies.iter().map(|r| r.text.as_str()).collect();
            assert_eq!(
                texts,
                vec!["Checking.", "Update posted", "CLOSING needs you"]
            );

            // :quote more anchored on post_mid returns the closing answer.
            let more = build_with_posts(
                &blocks,
                std::slice::from_ref(&post_mid),
                &Pick::After {
                    id: anchor.clone(),
                    inclusive: false,
                },
                None,
                false,
                fmt,
                &super::super::time::SystemTz,
            )
            .unwrap();
            assert_eq!(more.count, 1);
            assert_eq!(more.replies[0].id, "msg_close");
            assert_eq!(more.replies[0].text, "CLOSING needs you");
        }
    }

    #[test]
    fn queued_steer_with_early_timestamp_does_not_steal_earlier_turn_post() {
        // Wake at 90, text at 105, post at 110, closing text at 115, then a queued steer
        // stamped at 100 (before the post!) with reply at 120.
        let blocks = vec![
            user_at("[sw wake run=r1 reason=mail] wake", 90),
            block_id(Kind::Assistant, "msg_pre", "Checking.", Some(105)),
            block_id(Kind::Assistant, "msg_close", "Still needed.", Some(115)),
            user_at("queued steer", 100),
            block_id(Kind::Assistant, "msg_steer", "Steer reply.", Some(120)),
        ];
        let post_mid = post("post_mid", "Update posted", 110_000);

        let full = build_with_posts(
            &blocks,
            std::slice::from_ref(&post_mid),
            &Pick::Last { n: 10 },
            None,
            false,
            fmt,
            &super::super::time::SystemTz,
        )
        .unwrap();
        let summary: Vec<(&str, &str)> = full
            .replies
            .iter()
            .map(|r| (r.header.as_str(), r.text.as_str()))
            .collect();
        assert_eq!(
            summary,
            vec![
                ("# T105 (wake: mail)", "Checking."),
                ("# T110 (post, wake: mail)", "Update posted"),
                ("# T115 (wake: mail)", "Still needed."),
                ("# T120 (you)", "Steer reply."),
            ]
        );

        // :quote more anchored on post_mid must include both "Still needed." and "Steer reply.".
        let more = build_with_posts(
            &blocks,
            std::slice::from_ref(&post_mid),
            &Pick::After {
                id: "post_mid".into(),
                inclusive: false,
            },
            None,
            false,
            fmt,
            &super::super::time::SystemTz,
        )
        .unwrap();
        let more_texts: Vec<&str> = more.replies.iter().map(|r| r.text.as_str()).collect();
        assert_eq!(more_texts, vec!["Still needed.", "Steer reply."]);
    }
}
