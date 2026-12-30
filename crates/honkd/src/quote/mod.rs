//! `_honk/quote` (honk-9qf.31.7): `/quote`'s pick and trim, in honkd so that honk chat's
//! `/quote` and pigeon's Slack `/quote` run one implementation. honkd reads the session's
//! log on disk (an idle session is not loaded into goose), picks the replies ([`pick`]),
//! and has goose's default model trim them to what needs Jonathan ([`trim`], one
//! `_honk/oneshot` call per batch). Wire types: `honk_wire::quote`. See docs/chat.md.

pub mod pick;
pub mod posts;
pub mod time;
pub mod trim;
pub mod turns;

use honk_wire::quote::{Empty, Pick, QuoteReply, QuoteReq, QuotedReply};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::oneshot;

use crate::hub::Hub;

/// Replies a `Since` quote falls back to when the session has no prompt of yours.
pub const FALLBACK: usize = 3;
/// Trim answers remembered, one entry per distinct span (see [`AnswerCache`]).
const CACHE_ENTRIES: usize = 16;
/// Logs read at once by `_honk/quote` (each read holds the session's message text).
pub const MAX_CONCURRENT_READS: usize = 2;

/// The last good trim answers, by a hash of the prompts that produced them: quoting the same
/// replies again is free. Small and bounded.
#[derive(Default)]
pub struct AnswerCache {
    entries: VecDeque<(u64, Vec<trim::Answer>)>,
}

impl AnswerCache {
    pub fn get(&mut self, key: u64) -> Option<Vec<trim::Answer>> {
        let i = self.entries.iter().position(|(k, _)| *k == key)?;
        let e = self.entries.remove(i)?;
        let answers = e.1.clone();
        self.entries.push_back(e);
        Some(answers)
    }

    pub fn put(&mut self, key: u64, answers: Vec<trim::Answer>) {
        self.entries.retain(|(k, _)| *k != key);
        self.entries.push_back((key, answers));
        while self.entries.len() > CACHE_ENTRIES {
            self.entries.pop_front();
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum QuoteError {
    /// JSON-RPC -32602.
    BadRequest(String),
    /// JSON-RPC -32800.
    Cancelled,
    /// JSON-RPC -32603.
    Failed(String),
}

impl QuoteError {
    pub fn code(&self) -> i64 {
        match self {
            QuoteError::BadRequest(_) => -32602,
            QuoteError::Cancelled => -32800,
            QuoteError::Failed(_) => -32603,
        }
    }
    pub fn message(&self) -> String {
        match self {
            QuoteError::BadRequest(m) | QuoteError::Failed(m) => m.clone(),
            QuoteError::Cancelled => "cancelled".into(),
        }
    }
}

/// What a quote picked, before any model call.
#[derive(Debug)]
pub enum Step {
    /// The answer, no model needed.
    Done(QuoteReply),
    /// The picked replies need trimming.
    Trim(Pending),
}

/// A pick that needs the model: one prompt per batch.
#[derive(Debug)]
pub struct Pending {
    pub quoted: pick::Quoted,
    /// The pick actually used (a fallback may replace the one asked for).
    pub pick: Pick,
    /// `"<how they were picked>; "` or empty, for the notices.
    pub note: String,
    /// Standalone one-line notice for `Pick::Time` when no reply fell in the requested minute.
    pub time_notice: Option<String>,
    /// "3 replies since your last prompt", for the notices.
    pub what: String,
    /// Split notes from `req.notes` (empty when no notes were passed).
    pub notes: Vec<String>,
    /// Eligible replies since the user's last prompt not covered by this pick (when > 0).
    pub skipped_since_last_prompt: Option<usize>,
    pub batches: Vec<std::ops::Range<usize>>,
    pub prompts: Vec<String>,
    pub key: u64,
}

/// What a quote loaded, for notices: "3 replies since your last prompt", "the last 5 replies".
fn quoted_what(q: &pick::Quoted, pick: &Pick) -> String {
    match pick {
        Pick::Last { .. } => Pick::Last { n: q.count }.describe(),
        _ => {
            let noun = if q.count == 1 { "reply" } else { "replies" };
            format!("{} {noun} {}", q.count, pick.describe())
        }
    }
}

fn hash_of(text: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    text.hash(&mut h);
    h.finish()
}

/// Every line of every picked reply, as `/quote full` gives them.
fn untrimmed(q: &pick::Quoted) -> Vec<QuotedReply> {
    q.replies
        .iter()
        .map(|r| QuotedReply {
            header: r.header.clone(),
            passages: vec![r.text.lines().map(str::to_string).collect()],
            prefills: Vec::new(),
            in_progress: r.in_progress,
        })
        .collect()
}

fn empty(why: Empty, notice: String, unmatched_notes: Vec<String>) -> Step {
    Step::Done(QuoteReply {
        empty: Some(why),
        notices: vec![notice],
        unmatched_notes,
        ..Default::default()
    })
}

/// Telemetry from picking replies for `_honk/quote` structured logging (never sent on the wire).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PickStats {
    pub replies_picked: usize,
    pub first_created: Option<i64>,
    pub last_created: Option<i64>,
    pub skipped_since_last_prompt: Option<usize>,
    pub lines_total: usize,
    pub notes_count: usize,
}

/// Picks the replies (with honk chat's fallbacks) and decides whether the model is needed.
/// `running`: a run is active, so the last turn may still be streaming.
pub fn prepare(
    blocks: &[turns::Block],
    asked: Pick,
    full: bool,
    notes: Option<&str>,
    running: bool,
    batch_bytes: usize,
    fmt_time: impl Fn(i64) -> Option<String>,
) -> Step {
    prepare_with_stats(blocks, asked, full, notes, running, batch_bytes, fmt_time).0
}

/// Like [`prepare`], also returning [`PickStats`] for structured logging.
pub fn prepare_with_stats(
    blocks: &[turns::Block],
    asked: Pick,
    full: bool,
    notes: Option<&str>,
    running: bool,
    batch_bytes: usize,
    fmt_time: impl Fn(i64) -> Option<String>,
) -> (Step, PickStats) {
    prepare_with_stats_and_time(
        blocks,
        asked,
        None,
        full,
        notes,
        running,
        batch_bytes,
        fmt_time,
        &time::SystemTz,
    )
}

/// Like [`prepare_with_stats`], with an already-resolved cutoff and timezone for `Pick::Time`.
#[allow(clippy::too_many_arguments)]
pub fn prepare_with_stats_and_time(
    blocks: &[turns::Block],
    asked: Pick,
    resolved_time: Option<&time::ResolvedTime>,
    full: bool,
    notes: Option<&str>,
    running: bool,
    batch_bytes: usize,
    fmt_time: impl Fn(i64) -> Option<String>,
    tz: &impl time::TimeZone,
) -> (Step, PickStats) {
    prepare_with_posts(
        blocks,
        &[],
        asked,
        resolved_time,
        full,
        notes,
        running,
        batch_bytes,
        fmt_time,
        tz,
    )
}

/// Like [`prepare_with_stats_and_time`], also merging delivered `./sw say` posts.
#[allow(clippy::too_many_arguments)]
pub fn prepare_with_posts(
    blocks: &[turns::Block],
    posts: &[posts::Post],
    asked: Pick,
    resolved_time: Option<&time::ResolvedTime>,
    full: bool,
    notes: Option<&str>,
    running: bool,
    batch_bytes: usize,
    fmt_time: impl Fn(i64) -> Option<String>,
    tz: &impl time::TimeZone,
) -> (Step, PickStats) {
    let notes = notes.map(trim::split_notes).unwrap_or_default();
    let notes_count = notes.len();
    let is_after = matches!(asked, Pick::After { .. });
    let suppress_skipped = matches!(asked, Pick::After { .. } | Pick::Time { .. });
    let since_count = if suppress_skipped {
        None
    } else {
        pick::count_since_last_prompt_with_posts(blocks, posts)
    };
    let build =
        |p: &Pick| pick::build_with_posts(blocks, posts, p, resolved_time, running, &fmt_time, tz);
    let (result, used, note) = match build(&asked) {
        Err(pick::Empty::OnePrompt) => (
            build(&Pick::Since),
            Pick::Since,
            Some("only one prompt of yours in this session, so counting from it".to_string()),
        ),
        Err(pick::Empty::NeverSpoke) => {
            let fallback = Pick::Last { n: FALLBACK };
            let r = build(&fallback);
            let note = r.as_ref().ok().map(|q| {
                format!(
                    "no prompt of yours in this session, so the last {}",
                    q.count
                )
            });
            (r.map_err(|_| pick::Empty::NoReplies), fallback, note)
        }
        r => (r, asked.clone(), None),
    };
    let q = match result {
        Ok(q) => q,
        Err(pick::Empty::NothingSince) => {
            let yet = if running { " yet" } else { "" };
            let stats = PickStats {
                skipped_since_last_prompt: since_count,
                notes_count,
                ..Default::default()
            };
            let notice = if is_after {
                format!("no new replies {}{yet}", used.describe())
            } else {
                format!(
                    "no replies {}{yet}; /quote N quotes the last N replies",
                    used.describe()
                )
            };
            return (empty(Empty::NothingSince, notice, notes), stats);
        }
        Err(pick::Empty::NothingSinceTime { latest }) => {
            let stats = PickStats {
                notes_count,
                ..Default::default()
            };
            let asked_display = resolved_time
                .map(|r| r.display.as_str())
                .unwrap_or_else(|| match &asked {
                    Pick::Time { from, .. } => from.as_str(),
                    _ => "",
                });
            let notice = match latest {
                Some(t) => {
                    format!("no replies at or after {asked_display}; latest reply was at {t}")
                }
                None => format!("no replies at or after {asked_display}"),
            };
            return (empty(Empty::NothingSince, notice, notes), stats);
        }
        Err(pick::Empty::AnchorNotFound) => {
            let stats = PickStats {
                notes_count,
                ..Default::default()
            };
            return (
                empty(
                    Empty::NothingSince,
                    "last quoted reply is no longer in the transcript; run /quote to start fresh"
                        .into(),
                    notes,
                ),
                stats,
            );
        }
        Err(_) => {
            let stats = PickStats {
                skipped_since_last_prompt: since_count,
                notes_count,
                ..Default::default()
            };
            return (
                empty(Empty::NoReplies, "no replies to quote".into(), notes),
                stats,
            );
        }
    };
    let mut first_created: Option<i64> = None;
    let mut last_created: Option<i64> = None;
    for c in q.replies.iter().filter_map(|r| r.created) {
        first_created = Some(first_created.map_or(c, |m| m.min(c)));
        last_created = Some(last_created.map_or(c, |m| m.max(c)));
    }
    let stats = PickStats {
        replies_picked: q.count,
        first_created,
        last_created,
        skipped_since_last_prompt: since_count.map(|s| s.saturating_sub(q.count)),
        lines_total: q
            .replies
            .iter()
            .map(|r| trim::non_blank_lines(&r.text))
            .sum(),
        notes_count,
    };
    let skipped_wire = stats.skipped_since_last_prompt.filter(|&n| n > 0);
    let last_reply_id = q.replies.last().map(|r| r.id.clone());
    let note = note.or_else(|| match used {
        Pick::Last { n } if q.count < n => Some(format!("only {} replies to quote", q.count)),
        _ => None,
    });
    let what = quoted_what(&q, &used);
    let note = note.map(|n| format!("{n}; ")).unwrap_or_default();
    let time_notice = q.time_notice.clone();
    let done = |notice: String, unmatched_notes: Vec<String>| {
        let mut notices = Vec::with_capacity(2);
        if let Some(tn) = time_notice.clone() {
            notices.push(tn);
        }
        notices.push(notice);
        Step::Done(QuoteReply {
            replies: untrimmed(&q),
            notices,
            unmatched_notes,
            skipped_since_last_prompt: skipped_wire,
            last_reply_id: last_reply_id.clone(),
            ..Default::default()
        })
    };
    if full {
        return (
            done(format!("{note}quoted {what}, untrimmed"), notes),
            stats,
        );
    }
    if notes.is_empty() && q.text.len() <= trim::MIN_BYTES {
        let mut msg = format!("{note}quoted {what} in full: too short for trimming to help");
        if matches!(asked, Pick::Since) {
            msg.push_str(
                "; if you already replied, /quote N trims the last N replies and \
                 /quote prev counts from your previous prompt",
            );
        }
        return (done(msg, notes), stats);
    }
    let sent = trim::sendable(&q.replies);
    if sent.is_empty() {
        return (
            done(
                format!("{note}quoted {what}: still being written, untrimmed"),
                notes,
            ),
            stats,
        );
    }
    let batches = trim::batches(&sent, batch_bytes);
    let prompts = trim::batch_prompts(&sent, q.your_prompt.as_deref(), &batches, &notes);
    let key = hash_of(&prompts.join("\u{0}"));
    drop(sent);
    (
        Step::Trim(Pending {
            quoted: q,
            pick: used,
            note,
            time_notice,
            what,
            notes,
            skipped_since_last_prompt: skipped_wire,
            batches,
            prompts,
            key,
        }),
        stats,
    )
}

/// Whether every call answered with a usable selection (only then is the answer cached).
pub fn all_good(p: &Pending, answers: &[Result<trim::Answer, String>]) -> bool {
    let sent = trim::sendable(&p.quoted.replies);
    p.batches.iter().zip(answers).all(|(b, a)| {
        a.as_ref()
            .is_ok_and(|(text, _)| trim::parse(text, &sent[b.clone()], p.notes.len()).is_ok())
    })
}

/// The reply once every call has answered (one answer per batch). `cached`: the answers are
/// the remembered ones for the same replies.
pub fn finish(p: &Pending, answers: &[Result<trim::Answer, String>], cached: bool) -> QuoteReply {
    let full = p.pick.full_form();
    let calls = match p.batches.len() {
        1 => String::new(),
        n => format!(" in {n} model calls"),
    };
    let how = if cached {
        " (the same replies as last time: reused that answer)".to_string()
    } else {
        calls
    };
    let with_notes = if p.notes.is_empty() {
        ""
    } else {
        " with your notes"
    };
    let mut notices = Vec::with_capacity(2);
    if let Some(tn) = &p.time_notice {
        notices.push(tn.clone());
    }
    notices.push(format!(
        "{}trimmed {} to what needs you{with_notes}{how}",
        p.note, p.what
    ));
    let mut reply = QuoteReply {
        notices,
        skipped_since_last_prompt: p.skipped_since_last_prompt,
        last_reply_id: p.quoted.replies.last().map(|r| r.id.clone()),
        ..Default::default()
    };
    let sent = trim::sendable(&p.quoted.replies);
    match trim::merge(&sent, &p.batches, answers, p.notes.len()) {
        Ok(m) if m.kept.is_empty() && !p.quoted.replies.iter().any(|r| r.in_progress) => {
            reply.empty = Some(Empty::NothingKept);
            reply.model = m.model;
            reply.unmatched_notes = p.notes.clone();
            reply.notices.push(format!(
                "the model found nothing that needs you; {full} quotes them all"
            ));
        }
        Ok(trim::Merged {
            kept,
            model,
            failed,
        }) => {
            if let Some(why) = failed.first() {
                reply.warnings.push(format!(
                    "{} of {} trim calls failed ({why}); their replies are quoted in full",
                    failed.len(),
                    p.batches.len()
                ));
            }
            let (summary, replies, unmatched_notes) =
                trim::render(&p.quoted.replies, &kept, model.as_deref(), &p.notes);
            reply.summary = Some(summary);
            reply.replies = replies;
            reply.model = model;
            reply.unmatched_notes = unmatched_notes;
        }
        Err(why) => {
            reply.notices.clear();
            if let Some(tn) = &p.time_notice {
                reply.notices.push(tn.clone());
            }
            if !p.note.is_empty() {
                reply
                    .notices
                    .push(p.note.trim_end_matches("; ").to_string());
            }
            reply
                .warnings
                .push(format!("trim failed ({why}); quoted them all, untrimmed"));
            reply.replies = untrimmed(&p.quoted);
            reply.unmatched_notes = p.notes.clone();
        }
    }
    reply
}

/// The program a stall-watch coordinator works for, from its working directory
/// (`…/stall-watch/coord-sessions/<tag>-<ms>`). Coordinators are session-tagged
/// `stall-watcher-runs`, so a quote of one would otherwise be charged there.
pub fn coordinator_program(cwd: &str) -> Option<String> {
    let mut parts = std::path::Path::new(cwd)
        .components()
        .rev()
        .map(|c| c.as_os_str().to_str());
    let leaf = parts.next()??;
    if parts.next()? != Some("coord-sessions") || parts.next()? != Some("stall-watch") {
        return None;
    }
    let (tag, ms) = leaf.rsplit_once('-')?;
    (!tag.is_empty() && !ms.is_empty() && ms.bytes().all(|b| b.is_ascii_digit()))
        .then(|| tag.to_string())
}

fn count_complete_eligible_turns(blocks: &[turns::Block]) -> usize {
    let mut count = 0usize;
    let mut seen_user = false;
    let mut in_compact = false;
    let mut turn_counted = false;
    for b in blocks {
        match b.kind {
            turns::Kind::User => {
                seen_user = true;
                in_compact = b.text.trim() == "/compact";
                turn_counted = false;
            }
            turns::Kind::Assistant => {
                if seen_user && !in_compact && !turn_counted && !b.text.trim().is_empty() {
                    count += 1;
                    turn_counted = true;
                }
            }
        }
    }
    count
}

fn complete_eligible_count(blocks: &[turns::Block], posts: &[posts::Post]) -> usize {
    let Some(first_user_pos) = blocks.iter().position(|b| b.kind == turns::Kind::User) else {
        return 0;
    };
    let tail_blocks = &blocks[first_user_pos..];
    if posts.is_empty() {
        return count_complete_eligible_turns(tail_blocks);
    }
    let window_start = tail_blocks.iter().filter_map(|b| b.created).min();
    let window_posts: Vec<posts::Post> = posts
        .iter()
        .filter(|p| window_start.is_none_or(|ws| p.created_secs() >= ws))
        .cloned()
        .collect();
    pick::build_with_posts(
        tail_blocks,
        &window_posts,
        &Pick::Last { n: usize::MAX },
        None,
        false,
        |_| None,
        &time::SystemTz,
    )
    .map_or(0, |q| q.count)
}

fn filter_posts_to_window(
    posts: Vec<posts::Post>,
    blocks: &[turns::Block],
    has_more: bool,
) -> Vec<posts::Post> {
    if !has_more || posts.is_empty() {
        return posts;
    }
    let window_start = blocks.iter().filter_map(|b| b.created).min();
    posts
        .into_iter()
        .filter(|p| window_start.is_none_or(|ws| p.created_secs() >= ws))
        .collect()
}

fn pick_needs_older(
    blocks: &[turns::Block],
    posts: &[posts::Post],
    pick: &Pick,
    resolved_time: Option<&time::ResolvedTime>,
) -> bool {
    match pick {
        Pick::Since => !blocks.iter().any(|b| {
            b.kind == turns::Kind::User
                && honk_wire::is_human_prompt(&b.text)
                && b.text.trim() != "/compact"
        }),
        Pick::Prev => {
            blocks
                .iter()
                .filter(|b| {
                    b.kind == turns::Kind::User
                        && honk_wire::is_human_prompt(&b.text)
                        && b.text.trim() != "/compact"
                })
                .count()
                < 2
        }
        Pick::Last { n } => complete_eligible_count(blocks, posts) < *n,
        Pick::After { id, inclusive } => match blocks.iter().rposition(|b| b.id == *id) {
            Some(pos) => *inclusive && !blocks[..pos].iter().any(|b| b.kind == turns::Kind::User),
            None => match posts.iter().find(|p| p.id == *id) {
                Some(post) => {
                    let post_secs = post.created_secs();
                    let has_older = blocks
                        .iter()
                        .any(|b| b.created.is_some_and(|c| c < post_secs));
                    if !has_older {
                        return true;
                    }
                    *inclusive
                        && !blocks.iter().any(|b| {
                            b.kind == turns::Kind::User && b.created.is_some_and(|c| c <= post_secs)
                        })
                }
                None => true,
            },
        },
        Pick::Time { .. } => {
            let Some(resolved) = resolved_time else {
                return false;
            };
            // If no eligible reply is loaded yet, keep paging so an empty-reply tail doesn't
            // misreport "no replies to quote" instead of naming the latest earlier reply.
            if complete_eligible_count(blocks, posts) == 0 {
                return true;
            }
            // Need older pages until we see at least one block strictly older than `resolved.secs`
            // (so we didn't miss an earlier reply in the same minute or an earlier user block
            // labelling the first matching reply).
            let Some(first_older) = blocks
                .iter()
                .position(|b| b.created.is_some_and(|c| c < resolved.secs))
            else {
                return true;
            };
            blocks[..first_older].iter().any(|b| {
                b.kind == turns::Kind::Assistant && b.created.is_some_and(|c| c >= resolved.secs)
            })
        }
    }
}

/// A goose session id honkd may name a log file after.
fn valid_sid(sid: &str) -> bool {
    !sid.is_empty()
        && sid.len() <= 128
        && sid
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn pick_kind_and_n(pick: &Pick) -> (&'static str, Option<usize>) {
    match pick {
        Pick::Since => ("since", None),
        Pick::Prev => ("prev", None),
        Pick::Last { n } => ("last", Some(*n)),
        Pick::After { .. } => ("after", None),
        Pick::Time { .. } => ("time", None),
    }
}

fn empty_str(e: Empty) -> &'static str {
    match e {
        Empty::NoReplies => "no_replies",
        Empty::NeverSpoke => "never_spoke",
        Empty::NothingSince => "nothing_since",
        Empty::OnePrompt => "one_prompt",
        Empty::NothingKept => "nothing_kept",
    }
}

fn reply_non_blank_lines(reply: &QuoteReply) -> usize {
    reply
        .replies
        .iter()
        .flat_map(|r| r.passages.iter())
        .flat_map(|p| p.iter())
        .filter(|l| !l.trim().is_empty())
        .count()
}

struct QuoteLog {
    session_id: String,
    pick_kind: &'static str,
    pick_n: Option<usize>,
    full: bool,
    tag: Option<String>,
    quote_id: Option<String>,
    stats: PickStats,
    batches: usize,
    cached: bool,
    started: std::time::Instant,
}

impl QuoteLog {
    fn span(&self) -> (Option<String>, Option<String>, Option<i64>) {
        let start = self.stats.first_created.and_then(pick::utc_time);
        let end = self.stats.last_created.and_then(pick::utc_time);
        let secs = match (self.stats.first_created, self.stats.last_created) {
            (Some(a), Some(b)) => Some(b.saturating_sub(a)),
            _ => None,
        };
        (start, end, secs)
    }

    fn emit_ok(&self, reply: &QuoteReply) {
        let elapsed_ms = self.started.elapsed().as_millis() as u64;
        let (span_start, span_end, span_secs) = self.span();
        let replies_kept = reply.replies.len();
        let lines_kept = reply_non_blank_lines(reply);
        let passages: usize = reply.replies.iter().map(|r| r.passages.len()).sum();
        let prefilled: usize = reply
            .replies
            .iter()
            .flat_map(|r| r.prefills.iter())
            .filter(|p| p.as_deref().is_some_and(|s| !s.trim().is_empty()))
            .count();
        let unmatched = reply.unmatched_notes.len();
        let empty = reply.empty.map(empty_str);
        let warnings = (!reply.warnings.is_empty()).then(|| {
            let redactor = honk_upstream::Redactor::from_env();
            crate::turn::capped(redactor.redact_string(&reply.warnings.join("; ")))
        });
        tracing::info!(
            sessionId = %self.session_id,
            pick_kind = self.pick_kind,
            pick_n = self.pick_n,
            full = self.full,
            tag = self.tag.as_deref(),
            quoteId = self.quote_id.as_deref(),
            replies_picked = self.stats.replies_picked,
            replies_kept = replies_kept,
            span_start = span_start.as_deref(),
            span_end = span_end.as_deref(),
            span_secs = span_secs,
            skipped_since_last_prompt = self.stats.skipped_since_last_prompt,
            batches = self.batches,
            model = reply.model.as_deref(),
            elapsed_ms = elapsed_ms,
            lines_kept = lines_kept,
            lines_total = self.stats.lines_total,
            passages = passages,
            notes = self.stats.notes_count,
            prefilled = prefilled,
            unmatched = unmatched,
            cached = self.cached,
            empty = empty,
            warnings = warnings.as_deref(),
            "_honk/quote"
        );
    }

    fn emit_err(&self, err: &QuoteError) {
        let elapsed_ms = self.started.elapsed().as_millis() as u64;
        let (span_start, span_end, span_secs) = self.span();
        let redactor = honk_upstream::Redactor::from_env();
        let error_msg = crate::turn::capped(redactor.redact_string(&err.message()));
        tracing::warn!(
            sessionId = %self.session_id,
            pick_kind = self.pick_kind,
            pick_n = self.pick_n,
            full = self.full,
            tag = self.tag.as_deref(),
            quoteId = self.quote_id.as_deref(),
            replies_picked = self.stats.replies_picked,
            replies_kept = 0usize,
            span_start = span_start.as_deref(),
            span_end = span_end.as_deref(),
            span_secs = span_secs,
            skipped_since_last_prompt = self.stats.skipped_since_last_prompt,
            batches = self.batches,
            elapsed_ms = elapsed_ms,
            lines_kept = 0usize,
            lines_total = self.stats.lines_total,
            passages = 0usize,
            notes = self.stats.notes_count,
            prefilled = 0usize,
            unmatched = 0usize,
            cached = self.cached,
            error_code = err.code(),
            error = %error_msg,
            "_honk/quote"
        );
    }
}

/// Logs an invalid-params `_honk/quote` rejection from the RPC layer at WARN.
/// Never logs raw `params` or `notes`.
pub fn log_invalid_params(session_id: Option<&str>, quote_id: Option<&str>, err: &str) {
    let redactor = honk_upstream::Redactor::from_env();
    let error_msg = crate::turn::capped(redactor.redact_string(err));
    tracing::warn!(
        sessionId = session_id,
        quoteId = quote_id,
        error_code = -32602i64,
        error = %error_msg,
        "_honk/quote"
    );
}

impl Hub {
    /// `_honk/quote`. `cancel` firing, or its sender being dropped (the viewer went away),
    /// cancels every model call; each still cleans up its throwaway session.
    pub async fn quote(
        &self,
        req: QuoteReq,
        cancel: oneshot::Receiver<()>,
    ) -> Result<QuoteReply, QuoteError> {
        let (pick_kind, pick_n) = pick_kind_and_n(&req.pick);
        let mut log = QuoteLog {
            session_id: req.session_id.clone(),
            pick_kind,
            pick_n,
            full: req.full,
            tag: req
                .tag
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            quote_id: req.quote_id.clone(),
            stats: PickStats::default(),
            batches: 0,
            cached: false,
            started: std::time::Instant::now(),
        };
        let result = self.quote_inner(req, cancel, &mut log).await;
        match &result {
            Ok(reply) => log.emit_ok(reply),
            Err(err) => log.emit_err(err),
        }
        result
    }

    async fn quote_inner(
        &self,
        req: QuoteReq,
        mut cancel: oneshot::Receiver<()>,
        log: &mut QuoteLog,
    ) -> Result<QuoteReply, QuoteError> {
        let sid = req.session_id.clone();
        if !valid_sid(&sid) {
            return Err(QuoteError::BadRequest(format!("invalid sessionId {sid:?}")));
        }
        if matches!(req.pick, Pick::Last { n: 0 }) {
            return Err(QuoteError::BadRequest("pick.n must be at least 1".into()));
        }
        if matches!(&req.pick, Pick::After { id, .. } if id.trim().is_empty()) {
            return Err(QuoteError::BadRequest("pick.id must not be empty".into()));
        }
        let mut pick = req.pick;
        let resolved_time = match &mut pick {
            Pick::Time { from, to } => {
                if to.is_some() {
                    return Err(QuoteError::BadRequest(
                        "time ranges (pick.to) are not supported yet".into(),
                    ));
                }
                let resolved =
                    time::resolve_time_spec(from, time::now_unix_secs(), &time::SystemTz)
                        .map_err(QuoteError::BadRequest)?;
                *from = resolved.display.clone();
                Some(resolved)
            }
            _ => None,
        };
        if req
            .notes
            .as_ref()
            .is_some_and(|n| n.len() > trim::MAX_NOTES_BYTES)
        {
            return Err(QuoteError::BadRequest(format!(
                "notes exceeds {} bytes",
                trim::MAX_NOTES_BYTES
            )));
        }
        let path = self.state_dir.join("sessions").join(format!("{sid}.jsonl"));
        if !path.is_file() {
            return Err(QuoteError::BadRequest(format!(
                "unknown session {sid}: honkd has no log for it"
            )));
        }
        // Sampled on both sides of the read: a run that ends mid-read may have left its reply
        // cut off on disk, so any doubt marks the last reply in progress (never trimmed).
        let running_before = self.is_session_running(&sid);
        let (mut blocks, mut meta) = {
            let permit = self.quote_reads.clone().acquire_owned().await;
            // The permit moves into the read, so a cancelled quote still holds it until the
            // read is done and the bound on concurrent reads holds.
            let read = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                turns::read_with_meta(&path)
            });
            tokio::select! {
                r = read => r
                    .map_err(|e| QuoteError::Failed(format!("reading the log: {e}")))?
                    .map_err(|e| QuoteError::Failed(format!("reading the log: {e}")))?,
                _ = &mut cancel => return Err(QuoteError::Cancelled),
            }
        };
        let (posts, posts_warning) = match &self.quote_posts {
            Some(client) => {
                let fetched = tokio::select! {
                    r = client.fetch(&sid, None) => r,
                    _ = &mut cancel => return Err(QuoteError::Cancelled),
                };
                match fetched {
                    Ok(p) => (p, None),
                    Err(why) => {
                        tracing::warn!(sessionId = %sid, error = %why, "failed to fetch ./sw say posts from pigeon");
                        (
                            Vec::new(),
                            Some(format!(
                                "could not fetch ./sw say posts ({why}); quote includes transcript answers only"
                            )),
                        )
                    }
                }
            }
            None => (Vec::new(), None),
        };
        if let Some(w) = &posts_warning
            && matches!(&pick, Pick::After { id, .. } if id.starts_with("post_"))
        {
            let unmatched_notes = req
                .notes
                .as_deref()
                .map(trim::split_notes)
                .unwrap_or_default();
            log.stats.notes_count = unmatched_notes.len();
            return Ok(QuoteReply {
                empty: Some(Empty::NothingSince),
                notices: vec![
                    "last quoted reply was a ./sw say post and pigeon is unavailable; run /quote to start fresh"
                        .into(),
                ],
                warnings: vec![w.clone()],
                unmatched_notes,
                ..Default::default()
            });
        }
        while meta.has_more && pick_needs_older(&blocks, &posts, &pick, resolved_time.as_ref()) {
            let Some(before) = meta.before.clone() else {
                break;
            };
            let exp = tokio::select! {
                r = self.export_page(&sid, Some(crate::hub::INITIAL_EXPORT_MESSAGES), Some(&before)) => {
                    r.map_err(|e| QuoteError::Failed(format!("paging older history: {e:#}")))?
                }
                _ = &mut cancel => return Err(QuoteError::Cancelled),
            };
            let older_blocks = turns::from_export_value(&exp, &sid);
            meta = exp.upstream_meta();
            drop(exp);
            let mut prepended = {
                let existing_ids: std::collections::HashSet<&str> =
                    blocks.iter().map(|b| b.id.as_str()).collect();
                older_blocks
                    .into_iter()
                    .filter(|b| !existing_ids.contains(b.id.as_str()))
                    .collect::<Vec<_>>()
            };
            prepended.append(&mut blocks);
            blocks = prepended;
            if meta.before.as_deref() == Some(before.as_str()) {
                break;
            }
        }
        let posts = filter_posts_to_window(posts, &blocks, meta.has_more);
        let running = running_before || self.is_session_running(&sid);
        let (step, stats) = prepare_with_posts(
            &blocks,
            &posts,
            pick,
            resolved_time.as_ref(),
            req.full,
            req.notes.as_deref(),
            running,
            self.quote_batch_bytes,
            pick::local_time,
            &time::SystemTz,
        );
        drop(blocks);
        drop(posts);
        log.stats = stats;
        let attach_posts_warning = |mut reply: QuoteReply| {
            if let Some(w) = &posts_warning {
                reply.warnings.push(w.clone());
            }
            reply
        };
        let p = match step {
            Step::Done(reply) => return Ok(attach_posts_warning(reply)),
            Step::Trim(p) => p,
        };
        log.batches = p.batches.len();
        let tag = match &log.tag {
            Some(t) => Some(t.clone()),
            None => {
                let st = self.state.lock().await;
                let resolved = st
                    .sessions
                    .get(&sid)
                    .and_then(|h| coordinator_program(&h.cwd));
                log.tag = resolved.clone();
                resolved
            }
        };
        let cached = self.quote_cache.lock().ok().and_then(|mut c| c.get(p.key));
        if let Some(answers) = cached.filter(|a| a.len() == p.batches.len()) {
            log.cached = true;
            let answers: Vec<_> = answers.into_iter().map(Ok).collect();
            return Ok(attach_posts_warning(finish(&p, &answers, true)));
        }
        let system = if p.notes.is_empty() {
            trim::SYSTEM
        } else {
            trim::SYSTEM_WITH_NOTES
        };
        let gate = tokio::sync::Semaphore::new(trim::PARALLEL);
        let stop = AtomicBool::new(false);
        let mut cancels = Vec::new();
        let calls = p.prompts.iter().map(|prompt| {
            let (tx, rx) = oneshot::channel();
            cancels.push(tx);
            let one = crate::oneshot::OneshotReq {
                system: system.to_string(),
                prompt: prompt.clone(),
                effort: Some("low".into()),
                timeout: crate::oneshot::DEFAULT_TIMEOUT,
                tag_from: Some(sid.clone()),
                tag: tag.clone(),
            };
            let (gate, stop) = (&gate, &stop);
            async move {
                let _permit = gate.acquire().await;
                if stop.load(Ordering::SeqCst) {
                    return Err("cancelled".to_string());
                }
                match self.oneshot(one, rx).await {
                    Ok(a) => Ok((a.text, a.model)),
                    Err(crate::oneshot::OneshotError::Cancelled) => Err("cancelled".to_string()),
                    Err(crate::oneshot::OneshotError::Failed(why)) => Err(why),
                }
            }
        });
        let all = futures::future::join_all(calls.collect::<Vec<_>>());
        tokio::pin!(all);
        let answers = tokio::select! {
            a = &mut all => a,
            _ = &mut cancel => {
                stop.store(true, Ordering::SeqCst);
                for tx in cancels.drain(..) {
                    let _ = tx.send(());
                }
                // Let each call archive its throwaway session.
                let _ = all.await;
                return Err(QuoteError::Cancelled);
            }
        };
        if all_good(&p, &answers)
            && let Ok(mut c) = self.quote_cache.lock()
        {
            c.put(p.key, answers.iter().cloned().map(Result::unwrap).collect());
        }
        Ok(attach_posts_warning(finish(&p, &answers, false)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use turns::{Block, Kind};

    fn user(t: &str) -> Block {
        Block {
            kind: Kind::User,
            id: format!("u_{t}"),
            text: t.into(),
            created: None,
        }
    }
    fn ast(t: &str, c: i64) -> Block {
        Block {
            kind: Kind::Assistant,
            id: format!("a_{c}"),
            text: t.into(),
            created: Some(c),
        }
    }
    fn fmt(secs: i64) -> Option<String> {
        Some(format!("T{secs}"))
    }
    fn done(s: Step) -> QuoteReply {
        match s {
            Step::Done(r) => r,
            Step::Trim(p) => panic!("needs the model: {p:?}"),
        }
    }
    fn pending(s: Step) -> Pending {
        match s {
            Step::Trim(p) => p,
            Step::Done(r) => panic!("done: {r:?}"),
        }
    }
    /// Your prompt, then three long wake replies (well over `trim::MIN_BYTES`).
    fn long() -> Vec<Block> {
        let mut b = vec![user("what is left?")];
        for i in 0..3 {
            b.push(user("[sw wake run=r reason=mail] mail"));
            let text: Vec<String> = (0..40)
                .map(|j| format!("reply {i} line {j} with enough words to make it long"))
                .collect();
            b.push(ast(&text.join("\n"), i));
        }
        b
    }

    #[test]
    fn full_quotes_every_line_with_a_notice() {
        let blocks = vec![user("me"), ast("a\n\nb", 1)];
        let r = done(prepare(&blocks, Pick::Since, true, None, false, 100, fmt));
        assert_eq!(r.composer_text(), "# T1 (you)\n> a\n>\n> b");
        assert_eq!(
            r.notices,
            vec!["quoted 1 reply since your last prompt, untrimmed"]
        );
        assert_eq!((r.summary, r.empty, r.model), (None, None, None));
    }

    #[test]
    fn short_quotes_are_not_trimmed_and_point_at_n_and_prev() {
        let blocks = vec![user("me"), ast("a", 1)];
        let r = done(prepare(&blocks, Pick::Since, false, None, false, 100, fmt));
        assert_eq!(r.composer_text(), "# T1 (you)\n> a");
        assert!(r.notices[0].contains("too short for trimming"), "{r:?}");
        assert!(r.notices[0].contains("/quote prev"), "{r:?}");
        let r = done(prepare(
            &blocks,
            Pick::Last { n: 4 },
            false,
            None,
            false,
            100,
            fmt,
        ));
        assert_eq!(
            r.notices,
            vec![
                "only 1 replies to quote; quoted the last reply in full: too short for trimming to help"
            ]
        );
    }

    #[test]
    fn short_quotes_with_notes_still_trim_and_preserve_unmatched_on_fallbacks() {
        let blocks = vec![user("me"), ast("ship v2?\nother?", 1)];
        // Short reply WITH notes -> goes to model instead of short-circuiting.
        let p = pending(prepare(
            &blocks,
            Pick::Since,
            false,
            Some("yes ship\nleftover"),
            false,
            100_000,
            fmt,
        ));
        assert_eq!(p.notes, vec!["yes ship", "leftover"]);
        assert!(p.prompts[0].contains("N1: yes ship"));
        let r = finish(
            &p,
            &[Ok((
                r#"{"keep":[{"reply":1,"tag":"ask","passages":[{"lines":[[1,1]],"prefill":"yes, ship it","notes":[1]},{"lines":[[2,2]]}]}]}"#.into(),
                Some("m".into()),
            ))],
            false,
        );
        assert_eq!(
            r.replies[0].prefills,
            vec![Some("yes, ship it".to_string()), None]
        );
        assert_eq!(r.unmatched_notes, vec!["leftover".to_string()]);
        assert!(r.notices[0].contains("with your notes"), "{:?}", r.notices);

        // full: true with notes -> returns all notes in unmatched_notes.
        let r_full = done(prepare(
            &blocks,
            Pick::Since,
            true,
            Some("note a\nnote b"),
            false,
            100,
            fmt,
        ));
        assert_eq!(r_full.unmatched_notes, vec!["note a", "note b"]);

        // Empty with notes -> returns all notes in unmatched_notes.
        let r_empty = done(prepare(
            &[],
            Pick::Since,
            false,
            Some("note a"),
            false,
            100,
            fmt,
        ));
        assert_eq!(r_empty.empty, Some(Empty::NoReplies));
        assert_eq!(r_empty.unmatched_notes, vec!["note a"]);

        // NothingKept and total failure -> return all notes in unmatched_notes.
        let r_nk = finish(&p, &[Ok((r#"{"keep":[]}"#.into(), None))], false);
        assert_eq!(r_nk.empty, Some(Empty::NothingKept));
        assert_eq!(r_nk.unmatched_notes, vec!["yes ship", "leftover"]);
        let r_err = finish(&p, &[Err("timeout".into())], false);
        assert_eq!(r_err.unmatched_notes, vec!["yes ship", "leftover"]);
    }

    #[test]
    fn cache_key_differs_with_notes() {
        let blocks = long();
        let p_none = pending(prepare(
            &blocks,
            Pick::Since,
            false,
            None,
            false,
            100_000,
            fmt,
        ));
        let p_notes = pending(prepare(
            &blocks,
            Pick::Since,
            false,
            Some("ship it"),
            false,
            100_000,
            fmt,
        ));
        assert_ne!(p_none.key, p_notes.key);
    }

    #[test]
    fn empty_cases_and_fallbacks() {
        let r = done(prepare(&[], Pick::Since, false, None, false, 100, fmt));
        assert_eq!(r.empty, Some(Empty::NoReplies));
        assert_eq!(r.notices, vec!["no replies to quote"]);
        let waiting = vec![user("me"), ast("a", 1), user("again")];
        let r = done(prepare(&waiting, Pick::Since, false, None, true, 100, fmt));
        assert_eq!(r.empty, Some(Empty::NothingSince));
        assert_eq!(
            r.notices,
            vec!["no replies since your last prompt yet; /quote N quotes the last N replies"]
        );
        let wakes = vec![user("[sw wake run=r reason=x] x"), ast("a", 1)];
        let r = done(prepare(&wakes, Pick::Since, true, None, false, 100, fmt));
        assert!(
            r.notices[0].starts_with("no prompt of yours in this session, so the last 1; "),
            "{r:?}"
        );
        assert_eq!(r.composer_text(), "# T1 (wake: x)\n> a");
        let one = vec![user("only"), ast("a", 1)];
        let r = done(prepare(&one, Pick::Prev, true, None, false, 100, fmt));
        assert!(
            r.notices[0]
                .starts_with("only one prompt of yours in this session, so counting from it; "),
            "{r:?}"
        );
    }

    #[test]
    fn long_quotes_are_batched_and_finished_from_the_answers() {
        let p = pending(prepare(&long(), Pick::Since, false, None, false, 4500, fmt));
        assert_eq!(p.batches.len(), 2, "{:?}", p.batches);
        assert_eq!(p.prompts.len(), 2);
        assert!(p.prompts[0].starts_with("(Part 1 of 2"));
        let ok = |s: &str| Ok((s.to_string(), Some("m".to_string())));
        let answers = vec![
            ok(r#"{"keep":[{"reply":1,"lines":[[2,3]],"tag":"ask"}]}"#),
            Err("timeout".to_string()),
        ];
        assert!(!all_good(&p, &answers));
        let r = finish(&p, &answers, false);
        assert_eq!(r.model.as_deref(), Some("m"));
        assert_eq!(
            r.notices,
            vec!["trimmed 3 replies since your last prompt to what needs you in 2 model calls"]
        );
        assert_eq!(
            r.warnings,
            vec!["1 of 2 trim calls failed (timeout); their replies are quoted in full"]
        );
        let summary = r.summary.clone().unwrap();
        assert!(
            summary.starts_with("# honk: trimmed by m, kept 42 of 120 lines from 2 of 3 replies"),
            "{summary}"
        );
        assert_eq!(r.replies[0].header, "# T0 (wake: mail) · ask");
        assert_eq!(
            r.replies[0].passages,
            vec![vec![
                "reply 0 line 1 with enough words to make it long".to_string(),
                "reply 0 line 2 with enough words to make it long".to_string()
            ]]
        );
        assert_eq!(r.replies[1].passages[0].len(), 40);
    }

    #[test]
    fn finish_nothing_kept_and_total_failure() {
        let p = pending(prepare(
            &long(),
            Pick::Last { n: 2 },
            false,
            None,
            false,
            100_000,
            fmt,
        ));
        let r = finish(&p, &[Ok((r#"{"keep":[]}"#.into(), None))], false);
        assert_eq!(r.empty, Some(Empty::NothingKept));
        assert!(r.replies.is_empty());
        assert_eq!(
            r.notices[1],
            "the model found nothing that needs you; /quote full 2 quotes them all"
        );
        let r = finish(&p, &[Ok(("prose".into(), None))], false);
        assert_eq!(r.summary, None);
        assert_eq!(
            r.warnings,
            vec!["trim failed (the answer was not JSON); quoted them all, untrimmed"]
        );
        assert!(r.notices.is_empty(), "{r:?}");
        assert_eq!(r.replies.len(), 2);
        assert_eq!(r.replies[0].passages[0].len(), 40);
    }

    #[test]
    fn a_running_reply_is_appended_untrimmed() {
        let mut blocks = long();
        blocks.push(user("next?"));
        blocks.push(ast("partial", 9));
        let p = pending(prepare(
            &blocks,
            Pick::Last { n: 4 },
            false,
            None,
            true,
            100_000,
            fmt,
        ));
        let r = finish(
            &p,
            &[Ok((
                r#"{"keep":[{"reply":1,"lines":[[1,1]]}]}"#.into(),
                None,
            ))],
            false,
        );
        let last = r.replies.last().unwrap();
        assert_eq!(last.header, "# T9 (you, in progress) · untrimmed");
        assert!(last.in_progress);
        assert_eq!(last.passages, vec![vec!["partial".to_string()]]);
        // Kept nothing, but the running reply still comes back.
        let r = finish(&p, &[Ok((r#"{"keep":[]}"#.into(), None))], false);
        assert_eq!(r.empty, None);
        assert_eq!(r.replies.len(), 1);
    }

    #[test]
    fn cache_is_bounded_and_most_recent_wins() {
        let mut c = AnswerCache::default();
        for k in 0..20u64 {
            c.put(k, vec![(format!("{k}"), None)]);
        }
        assert!(c.get(0).is_none());
        assert_eq!(c.get(19).unwrap()[0].0, "19");
        assert_eq!(c.entries.len(), CACHE_ENTRIES);
    }

    #[test]
    fn coordinator_program_from_cwd() {
        assert_eq!(
            coordinator_program(
                "/home/dev/.local/state/stall-watch/coord-sessions/honk-1792619184012"
            ),
            Some("honk".into())
        );
        assert_eq!(
            coordinator_program(
                "/home/dev/.local/state/stall-watch/coord-sessions/baf-alerts-17916/"
            ),
            Some("baf-alerts".into())
        );
        assert_eq!(coordinator_program("/home/dev/projects/honk"), None);
        assert_eq!(
            coordinator_program("/x/stall-watch/coord-sessions/honk-12ab"),
            None
        );
        assert_eq!(coordinator_program("/x/other/coord-sessions/honk-12"), None);
    }

    #[test]
    fn sids_are_checked_before_naming_a_file() {
        assert!(valid_sid("20261124_56"));
        assert!(!valid_sid("../state"));
        assert!(!valid_sid(""));
        assert!(!valid_sid("a/b"));
    }

    #[test]
    fn prepare_with_stats_reports_span_lines_and_skipped_since_last_prompt() {
        let mut blocks = vec![user("old"), ast("old reply", 100), user("latest")];
        for i in 0..11 {
            blocks.push(user("[sw wake run=r reason=mail] mail"));
            blocks.push(ast(&format!("r{i} line 1\n\nr{i} line 2"), 1000 + i * 60));
        }
        // /quote 3 with 9 notes when 11 replies exist since the user's last prompt.
        let notes = (1..=9)
            .map(|i| format!("note {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let (_, stats) = prepare_with_stats(
            &blocks,
            Pick::Last { n: 3 },
            false,
            Some(&notes),
            false,
            100_000,
            fmt,
        );
        assert_eq!(stats.replies_picked, 3);
        assert_eq!(stats.skipped_since_last_prompt, Some(8));
        assert_eq!(stats.first_created, Some(1000 + 8 * 60));
        assert_eq!(stats.last_created, Some(1000 + 10 * 60));
        assert_eq!(stats.lines_total, 6);
        assert_eq!(stats.notes_count, 9);

        // Plain /quote covers all 11 replies -> 0 skipped.
        let (_, stats_since) =
            prepare_with_stats(&blocks, Pick::Since, true, None, false, 100_000, fmt);
        assert_eq!(stats_since.replies_picked, 11);
        assert_eq!(stats_since.skipped_since_last_prompt, Some(0));
        assert_eq!(stats_since.first_created, Some(1000));
        assert_eq!(stats_since.last_created, Some(1000 + 10 * 60));

        // Never spoke -> skipped_since_last_prompt is None.
        let wake_only = vec![user("[sw wake run=r reason=x] x"), ast("a\nb", 500)];
        let (_, stats_never) =
            prepare_with_stats(&wake_only, Pick::Since, true, None, false, 100_000, fmt);
        assert_eq!(stats_never.replies_picked, 1);
        assert_eq!(stats_never.skipped_since_last_prompt, None);
        assert_eq!(stats_never.lines_total, 2);
    }

    #[test]
    fn quote_reply_surfaces_skipped_since_last_prompt_only_when_positive() {
        let mut blocks = vec![user("old"), ast("old reply", 100), user("latest")];
        for i in 0..11 {
            blocks.push(user("[sw wake run=r reason=mail] mail"));
            blocks.push(ast(&format!("r{i} line 1\nr{i} line 2"), 1000 + i * 60));
        }

        // `/quote 3` with notes when 11 replies exist since last prompt -> 8 skipped.
        let p = pending(prepare(
            &blocks,
            Pick::Last { n: 3 },
            false,
            Some("note about reply 4"),
            false,
            100_000,
            fmt,
        ));
        assert_eq!(p.skipped_since_last_prompt, Some(8));
        let r = finish(
            &p,
            &[Ok((
                r#"{"keep":[{"reply":1,"tag":"ask","passages":[{"lines":[[1,1]]}]}]}"#.into(),
                Some("m".into()),
            ))],
            false,
        );
        assert_eq!(r.skipped_since_last_prompt, Some(8));
        assert!(
            r.composer_text().contains(
                "# unmatched notes\n\
                 # 8 earlier replies since your last prompt were not searched; try /quote\n\
                 note about reply 4"
            ),
            "{}",
            r.composer_text()
        );

        // NothingKept still preserves `skipped_since_last_prompt` and renders the hint.
        let r_nk = finish(
            &p,
            &[Ok((r#"{"keep":[]}"#.into(), Some("m".into())))],
            false,
        );
        assert_eq!(r_nk.skipped_since_last_prompt, Some(8));
        assert!(
            r_nk.composer_text().contains(
                "# 8 earlier replies since your last prompt were not searched; try /quote"
            ),
            "{}",
            r_nk.composer_text()
        );

        // Plain `/quote` (`Since`) and `/quote prev` (`Prev`) skip 0 -> omitted (`None`).
        let p_since = pending(prepare(
            &blocks,
            Pick::Since,
            false,
            Some("note"),
            false,
            100_000,
            fmt,
        ));
        assert_eq!(p_since.skipped_since_last_prompt, None);
        let r_since = finish(&p_since, &[Ok((r#"{"keep":[]}"#.into(), None))], false);
        assert_eq!(r_since.skipped_since_last_prompt, None);
        assert!(!r_since.composer_text().contains("not searched"));

        let p_prev = pending(prepare(
            &blocks,
            Pick::Prev,
            false,
            Some("note"),
            false,
            100_000,
            fmt,
        ));
        assert_eq!(p_prev.skipped_since_last_prompt, None);

        // `/quote full 3` carries `skipped_since_last_prompt: Some(8)` on the wire,
        // but `composer_text()` does not claim replies were "not searched".
        let r_full = done(prepare(
            &blocks,
            Pick::Last { n: 3 },
            true,
            Some("note"),
            false,
            100_000,
            fmt,
        ));
        assert_eq!(r_full.skipped_since_last_prompt, Some(8));
        assert!(!r_full.composer_text().contains("not searched"));
    }

    #[test]
    fn last_reply_id_tracks_newest_picked_reply_even_when_trimmed_or_nothing_kept() {
        let blocks = long(); // assistant ids: a_0, a_1, a_2
        let r_full = done(prepare(&blocks, Pick::Since, true, None, false, 100, fmt));
        assert_eq!(r_full.last_reply_id.as_deref(), Some("a_2"));

        // Trimmed keeping only reply 1 (a_0): last_reply_id is still a_2 (newest picked).
        let p = pending(prepare(
            &blocks,
            Pick::Since,
            false,
            None,
            false,
            100_000,
            fmt,
        ));
        let r_trim = finish(
            &p,
            &[Ok((
                r#"{"keep":[{"reply":1,"lines":[[1,1]],"tag":"ask"}]}"#.into(),
                Some("m".into()),
            ))],
            false,
        );
        assert_eq!(r_trim.replies.len(), 1);
        assert_eq!(r_trim.last_reply_id.as_deref(), Some("a_2"));

        // NothingKept still returns last_reply_id so `:quote more` skips already-reviewed turns.
        let r_nk = finish(&p, &[Ok((r#"{"keep":[]}"#.into(), None))], false);
        assert_eq!(r_nk.empty, Some(Empty::NothingKept));
        assert_eq!(r_nk.last_reply_id.as_deref(), Some("a_2"));

        // Total trim failure (fallback untrimmed) also returns last_reply_id.
        let r_err = finish(&p, &[Err("timeout".into())], false);
        assert_eq!(r_err.last_reply_id.as_deref(), Some("a_2"));
    }

    #[test]
    fn after_pick_fetches_new_replies_and_reports_empty_cleanly() {
        let mut blocks = vec![
            user("me"),
            ast("first", 1),
            user("[sw wake run=r reason=mail] mail"),
            ast("second", 2),
        ];
        // Nothing new after a_2 (idle and running).
        let (step, stats) = prepare_with_stats(
            &blocks,
            Pick::After {
                id: "a_2".into(),
                inclusive: false,
            },
            false,
            None,
            false,
            100_000,
            fmt,
        );
        let r_none = done(step);
        assert_eq!(r_none.empty, Some(Empty::NothingSince));
        assert_eq!(r_none.notices, vec!["no new replies since your last quote"]);
        assert_eq!(r_none.last_reply_id, None);
        assert_eq!(stats.skipped_since_last_prompt, None);

        let r_running = done(prepare(
            &blocks,
            Pick::After {
                id: "a_2".into(),
                inclusive: false,
            },
            false,
            None,
            true,
            100_000,
            fmt,
        ));
        assert_eq!(r_running.empty, Some(Empty::NothingSince));
        assert_eq!(
            r_running.notices,
            vec!["no new replies since your last quote yet"]
        );

        // Anchor missing from the transcript.
        let r_missing = done(prepare(
            &blocks,
            Pick::After {
                id: "gone".into(),
                inclusive: false,
            },
            false,
            None,
            false,
            100_000,
            fmt,
        ));
        assert_eq!(r_missing.empty, Some(Empty::NothingSince));
        assert_eq!(
            r_missing.notices,
            vec!["last quoted reply is no longer in the transcript; run /quote to start fresh"]
        );
        assert_eq!(r_missing.last_reply_id, None);

        // New reply arrives: picked with updated last_reply_id and no skipped_since_last_prompt.
        blocks.push(user("[sw wake run=r reason=ci] ci"));
        blocks.push(ast("third", 3));
        let (step, stats) = prepare_with_stats(
            &blocks,
            Pick::After {
                id: "a_2".into(),
                inclusive: false,
            },
            false,
            None,
            false,
            100_000,
            fmt,
        );
        let r_new = done(step);
        assert_eq!(r_new.composer_text(), "# T3 (wake: ci)\n> third");
        assert_eq!(r_new.last_reply_id.as_deref(), Some("a_3"));
        assert_eq!(r_new.skipped_since_last_prompt, None);
        assert_eq!(stats.skipped_since_last_prompt, None);
        assert!(
            r_new.notices[0].starts_with("quoted 1 reply since your last quote in full: too short"),
            "{:?}",
            r_new.notices
        );
        assert!(!r_new.notices[0].contains("/quote prev"));
    }

    #[test]
    fn pick_needs_older_checks_each_pick_variant() {
        let wake = user("[sw wake run=r reason=mail] mail");
        let compact = user("/compact");
        let human = user("please check");

        // Leading orphan assistant reply is not counted as a complete turn when paging.
        assert!(pick_needs_older(
            &[ast("orphan", 1)],
            &[],
            &Pick::Last { n: 1 },
            None
        ));
        assert!(pick_needs_older(
            std::slice::from_ref(&wake),
            &[],
            &Pick::Since,
            None
        ));
        assert!(pick_needs_older(
            &[compact.clone(), ast("Compaction complete", 1)],
            &[],
            &Pick::Since,
            None
        ));
        assert!(!pick_needs_older(
            std::slice::from_ref(&human),
            &[],
            &Pick::Since,
            None
        ));

        // Prev needs at least two non-/compact human prompts.
        assert!(pick_needs_older(
            &[human.clone(), compact.clone()],
            &[],
            &Pick::Prev,
            None
        ));
        assert!(!pick_needs_older(
            &[human.clone(), human.clone()],
            &[],
            &Pick::Prev,
            None
        ));

        // Last { n } counts complete eligible turns (skips /compact and multi-block replies count once).
        let blocks = vec![
            wake.clone(),
            ast("part 1", 1),
            ast("part 2", 2),
            compact.clone(),
            ast("Compaction complete", 3),
            human.clone(),
            ast("answer", 4),
        ];
        assert!(!pick_needs_older(&blocks, &[], &Pick::Last { n: 2 }, None));
        assert!(pick_needs_older(&blocks, &[], &Pick::Last { n: 3 }, None));

        // After { id } stops when the anchor block id is present (and for inclusive, has a preceding user block).
        assert!(!pick_needs_older(
            &blocks,
            &[],
            &Pick::After {
                id: "a_4".into(),
                inclusive: false
            },
            None
        ));
        assert!(!pick_needs_older(
            &blocks,
            &[],
            &Pick::After {
                id: "a_4".into(),
                inclusive: true
            },
            None
        ));
        assert!(pick_needs_older(
            &blocks,
            &[],
            &Pick::After {
                id: "a_missing".into(),
                inclusive: false
            },
            None
        ));
        // Mid-turn tail starting on an assistant block: inclusive needs the preceding user prompt,
        // whereas exclusive starts at the next turn and does not.
        let orphan_anchor = vec![ast("tail_first", 99), human.clone(), ast("later", 100)];
        assert!(pick_needs_older(
            &orphan_anchor,
            &[],
            &Pick::After {
                id: "a_99".into(),
                inclusive: true
            },
            None
        ));
        assert!(!pick_needs_older(
            &orphan_anchor,
            &[],
            &Pick::After {
                id: "a_99".into(),
                inclusive: false
            },
            None
        ));

        // Time { from } needs older pages until a block strictly older than the cutoff is loaded.
        let resolved_at = |secs: i64| time::ResolvedTime {
            secs,
            local: time::LocalMinute {
                year: 2026,
                month: 12,
                day: 27,
                hour: 0,
                minute: 7,
            },
            had_date: false,
            display: "00:07".into(),
        };
        let t_pick = Pick::Time {
            from: "00:07".into(),
            to: None,
        };
        // Oldest block is at secs=100; cutoff=100 still needs older (another reply in the same minute
        // or the user prompt for this turn could be on the previous page).
        let tail = vec![wake.clone(), ast("r1", 100), human.clone(), ast("r2", 200)];
        assert!(pick_needs_older(
            &tail,
            &[],
            &t_pick,
            Some(&resolved_at(100))
        ));
        assert!(pick_needs_older(
            &tail,
            &[],
            &t_pick,
            Some(&resolved_at(50))
        ));
        // Once we have a block at secs=100 < cutoff=150, no older page is needed.
        assert!(!pick_needs_older(
            &tail,
            &[],
            &t_pick,
            Some(&resolved_at(150))
        ));

        // Post anchor in After { id } pages until blocks reach strictly before post.created_secs().
        let p = posts::Post {
            id: "post_1".into(),
            text: "posted".into(),
            created_at: 150_000,
        };
        assert!(!pick_needs_older(
            &tail,
            std::slice::from_ref(&p),
            &Pick::After {
                id: "post_1".into(),
                inclusive: false
            },
            None
        ));
        let p_old = posts::Post {
            id: "post_old".into(),
            text: "older".into(),
            created_at: 50_000,
        };
        assert!(pick_needs_older(
            &tail,
            std::slice::from_ref(&p_old),
            &Pick::After {
                id: "post_old".into(),
                inclusive: false
            },
            None
        ));
    }

    #[test]
    fn time_pick_exact_inexact_empty_and_trim_paths() {
        use time::TimeZone as _;
        // Fixed UTC timezone for deterministic header/minute matching.
        struct UtcTz;
        impl time::TimeZone for UtcTz {
            fn local_minute(&self, secs: i64) -> Option<time::LocalMinute> {
                let mut tm: libc::tm = unsafe { std::mem::zeroed() };
                let t: libc::time_t = secs;
                if unsafe { libc::gmtime_r(&t, &mut tm) }.is_null() {
                    return None;
                }
                Some(time::LocalMinute {
                    year: tm.tm_year + 1900,
                    month: (tm.tm_mon + 1) as u8,
                    day: tm.tm_mday as u8,
                    hour: tm.tm_hour as u8,
                    minute: tm.tm_min as u8,
                })
            }
            fn resolve_local(&self, m: time::LocalMinute) -> Option<i64> {
                // Howard Hinnant civil-to-days.
                let y = i64::from(m.year) - i64::from(m.month <= 2);
                let era = y.div_euclid(400);
                let yoe = y.rem_euclid(400);
                let mp = i64::from(m.month) + if m.month > 2 { -3 } else { 9 };
                let doy = (153 * mp + 2) / 5 + i64::from(m.day) - 1;
                let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
                let days = era * 146_097 + doe - 719_468;
                Some(days * 86_400 + i64::from(m.hour) * 3600 + i64::from(m.minute) * 60)
            }
        }
        let tz = UtcTz;
        let fmt_utc = |secs: i64| tz.local_minute(secs).map(|m| m.format_header());
        // 2026-12-27 00:00:00 UTC = 1_798_329_600
        let base = tz
            .resolve_local(time::LocalMinute {
                year: 2026,
                month: 12,
                day: 27,
                hour: 0,
                minute: 0,
            })
            .unwrap();
        let now = base + 8 * 3600; // 08:00 UTC

        let blocks = vec![
            user("[sw wake run=r reason=early] early"),
            ast("before cutoff", base + 6 * 60 + 59), // 00:06:59
            user("[sw wake run=r reason=a] a"),
            ast("same minute 1", base + 7 * 60 + 5), // 00:07:05
            user("[sw wake run=r reason=b] b"),
            ast("same minute 2", base + 7 * 60 + 55), // 00:07:55
            user("i answered after!"),
            ast("after human answer", base + 15 * 60 + 10), // 00:15:10
        ];

        // 1. Exact minute match: includes BOTH replies in 00:07 AND the reply after Jonathan's prompt.
        let r_exact = time::resolve_time_spec("00:07", now, &tz).unwrap();
        let (step, stats) = prepare_with_stats_and_time(
            &blocks,
            Pick::Time {
                from: r_exact.display.clone(),
                to: None,
            },
            Some(&r_exact),
            true,
            None,
            false,
            100_000,
            fmt_utc,
            &tz,
        );
        let reply = done(step);
        assert_eq!(reply.empty, None);
        assert_eq!(reply.replies.len(), 3);
        assert_eq!(reply.replies[0].passages, vec![vec!["same minute 1"]]);
        assert_eq!(reply.replies[1].passages, vec![vec!["same minute 2"]]);
        assert_eq!(reply.replies[2].passages, vec![vec!["after human answer"]]);
        assert_eq!(
            reply.notices,
            vec!["quoted 3 replies since 00:07, untrimmed"]
        );
        assert_eq!(reply.skipped_since_last_prompt, None);
        assert_eq!(stats.skipped_since_last_prompt, None);
        assert!(reply.last_reply_id.is_some());

        // 2. Inexact minute match (bare time, same day): notice uses HH:MM.
        let r_inexact = time::resolve_time_spec("00:00", now, &tz).unwrap();
        let (step, _) = prepare_with_stats_and_time(
            &blocks,
            Pick::Time {
                from: r_inexact.display.clone(),
                to: None,
            },
            Some(&r_inexact),
            true,
            None,
            false,
            100_000,
            fmt_utc,
            &tz,
        );
        let reply = done(step);
        assert_eq!(reply.replies.len(), 4);
        assert_eq!(
            reply.notices,
            vec![
                "no reply at 00:00; starting from 00:06",
                "quoted 4 replies since 00:00, untrimmed",
            ]
        );

        // 3. Inexact minute match with explicit date: notice uses MM-DD HH:MM.
        let r_dt = time::resolve_time_spec("12-27 00:10", now, &tz).unwrap();
        let (step, _) = prepare_with_stats_and_time(
            &blocks,
            Pick::Time {
                from: r_dt.display.clone(),
                to: None,
            },
            Some(&r_dt),
            true,
            None,
            false,
            100_000,
            fmt_utc,
            &tz,
        );
        let reply = done(step);
        assert_eq!(reply.replies.len(), 1);
        assert_eq!(
            reply.notices,
            vec![
                "no reply at 12-27 00:10; starting from 12-27 00:15",
                "quoted 1 reply since 12-27 00:10, untrimmed",
            ]
        );

        // 4. Inexact notice survives trim failure as well as trim success.
        let long_text = "x".repeat(trim::MIN_BYTES + 100);
        let long_blocks = vec![user("u"), ast(&long_text, base + 15 * 60 + 10)];
        let (step, _) = prepare_with_stats_and_time(
            &long_blocks,
            Pick::Time {
                from: r_dt.display.clone(),
                to: None,
            },
            Some(&r_dt),
            false,
            None,
            false,
            100_000,
            fmt_utc,
            &tz,
        );
        let p = pending(step);
        let failed = finish(&p, &[Err("timeout".into())], false);
        assert_eq!(
            failed.notices,
            vec!["no reply at 12-27 00:10; starting from 12-27 00:15"]
        );
        assert!(failed.warnings[0].contains("trim failed"));

        // 5. No reply at or after cutoff: NothingSince naming latest reply's time.
        let r_late = time::resolve_time_spec("01:00", now, &tz).unwrap();
        let (step, _) = prepare_with_stats_and_time(
            &blocks,
            Pick::Time {
                from: r_late.display.clone(),
                to: None,
            },
            Some(&r_late),
            true,
            None,
            false,
            100_000,
            fmt_utc,
            &tz,
        );
        let reply = done(step);
        assert_eq!(reply.empty, Some(Empty::NothingSince));
        assert!(reply.replies.is_empty());
        assert_eq!(
            reply.notices,
            vec!["no replies at or after 01:00; latest reply was at 12-27 00:15"]
        );

        // 6. No replies at all in session: NoReplies.
        let (step, _) = prepare_with_stats_and_time(
            &[],
            Pick::Time {
                from: r_exact.display.clone(),
                to: None,
            },
            Some(&r_exact),
            true,
            None,
            false,
            100_000,
            fmt_utc,
            &tz,
        );
        let reply = done(step);
        assert_eq!(reply.empty, Some(Empty::NoReplies));
        assert_eq!(reply.notices, vec!["no replies to quote"]);
    }
}
