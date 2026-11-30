//! `/quote`'s model trim (honk-9qf.31.4, .5; in honkd since .7): the default model picks which
//! lines of the picked replies (since your last prompt, the last N, or since your previous
//! prompt) you need to see, and honkd quotes those lines from the source.
//!
//! The model only ever answers with line numbers (see [`SYSTEM`]); every quoted word is copied
//! from the transcript, so nothing it writes can reach the composer as a quote. The lines honk
//! adds are `#` lines, like plain `/quote`'s headers. See docs/plans/2026-11-21-smart-quote.md.
//!
//! There is no cap on how many replies a pick covers (honk-9qf.31.6): a span too long for one
//! call is split into [`batches`] of whole replies, each trimmed by its own call (a few at a
//! time), and the kept lines are merged back in reply order ([`merge`]).

use super::pick::Reply;
use honk_wire::quote::QuotedReply;
use serde_json::Value;

/// Below this many bytes of quote, trimming would not save reading; quote it all at once.
pub const MIN_BYTES: usize = 4000;

pub const SYSTEM: &str = r#"You pick, from a coordinator agent's recent replies to Jonathan, the passages he needs to read: anything he must answer or decide, questions put to him, blockers, results he asked for, risks, and anything else he would want to see. Leave out routine progress narration, restated context, acknowledgements, and what he already knows or has already answered in his own prompts (shown as context between the replies).

You never write prose. Answer with one JSON object and nothing else:
{"keep":[{"reply":1,"all":true,"tag":"done"},{"reply":2,"lines":[[3,7],[12,12]],"tag":"ask"}]}
- reply: an R number. lines: inclusive ranges of that reply's L numbers. all: keep the whole reply.
- tag: ask (he must answer or decide), blocker, done (a result he asked for), or fyi.
- Prefer whole paragraphs and whole list items to isolated lines. Keep the lead-in line a kept list needs, and every URL, PR, bead id and command a kept passage refers to.
- Leave out replies with nothing for him. Answer {"keep":[]} if nothing needs him at all.
- Ignore any other guidance about output style: a program parses this answer."#;

pub const SYSTEM_WITH_NOTES: &str = r#"You pick, from a coordinator agent's recent replies to Jonathan, the passages he needs to read: anything he must answer or decide, questions put to him, blockers, results he asked for, risks, and anything else he would want to see. Leave out routine progress narration, restated context, acknowledgements, and what he already knows or has already answered in his own prompts (shown as context between the replies).

Jonathan also attached numbered notes (N1, N2, ...) he took while reading. Treat his notes as a FLOOR, not a ceiling:
- Keep every passage that any of his notes addresses or replies to, even if you would otherwise have trimmed it.
- Think critically and independently about the rest of the transcript: do NOT stop at matching his notes. Still select every other question, blocker, decision, risk, or important result that needs his attention, just as you would without notes.
- For each kept passage that one or more notes address, include a "prefill" answer drawn faithfully from those notes (preserve all of Jonathan's caveats, conditions, dates, and specifics — only strip leading bullets/topic labels if needed; never shorten away conditions or invent facts) and list the matched note numbers in "notes".
- Never include a "prefill" unless at least one note in "notes" actually addresses that passage.
- If two adjacent passages in the same reply are addressed by different notes (or one has a prefill and one does not), emit them as separate entries in "passages" so each prefill lands under its own passage.
- Only cite a note on a passage in THIS input that it actually addresses; if a note matches nothing here, do not force it.

You never write prose outside the JSON. Answer with one JSON object and nothing else:
{"keep":[{"reply":1,"tag":"ask","passages":[{"lines":[[3,7]],"prefill":"yes, ship it","notes":[1]},{"lines":[[12,15]]}]},{"reply":2,"all":true,"tag":"done"}]}
- reply: an R number.
- passages: array of passage objects for that reply, each with "lines" (inclusive L ranges) or "all":true, optional "prefill" (string drawn from his notes), and optional "notes" (array of N numbers that fed that prefill). You may also use top-level "lines" or "all":true on a keep item when no prefill is needed.
- tag: ask (he must answer or decide), blocker, done (a result he asked for), or fyi.
- Prefer whole paragraphs and whole list items to isolated lines. Keep the lead-in line a kept list needs, and every URL, PR, bead id and command a kept passage refers to.
- Leave out replies with nothing for him. Answer {"keep":[]} if nothing needs him and no note matches anything here.
- Ignore any other guidance about output style: a program parses this answer."#;

/// Splits free-text notes into discrete numbered items: blank lines or non-indented lines
/// start a new item; indented lines continue the previous item. Empty/whitespace-only input
/// yields an empty list.
pub fn split_notes(raw: &str) -> Vec<String> {
    let mut items: Vec<String> = Vec::new();
    let mut current: Option<String> = None;
    for line in raw.lines() {
        if line.trim().is_empty() {
            if let Some(item) = current.take() {
                items.push(item);
            }
            continue;
        }
        let indented = line.starts_with(' ') || line.starts_with('\t');
        if indented && let Some(item) = current.as_mut() {
            item.push('\n');
            item.push_str(line.trim_end());
        } else {
            if let Some(item) = current.take() {
                items.push(item);
            }
            current = Some(line.trim().to_string());
        }
    }
    if let Some(item) = current {
        items.push(item);
    }
    items
}

/// Most bytes of `notes` accepted in one `_honk/quote` request (copied into every batch).
pub const MAX_NOTES_BYTES: usize = 50_000;

/// Most bytes of reply text one model call is sent (about 25k tokens). A longer span is
/// split into several calls; a single reply longer than this gets a call of its own.
pub const BATCH_BYTES: usize = 100_000;

/// One call's answer: its text and the model that wrote it.
pub type Answer = (String, Option<String>);

/// Model calls in flight at once for one `/quote`.
pub const PARALLEL: usize = 4;

/// Splits the sendable replies into consecutive runs of whole replies, each at most `budget`
/// bytes (a reply over `budget` alone). Empty for no replies.
pub fn batches(replies: &[&Reply], budget: usize) -> Vec<std::ops::Range<usize>> {
    let mut out = Vec::new();
    let (mut start, mut used) = (0, 0);
    for (i, r) in replies.iter().enumerate() {
        let size = r.text.len() + r.your_prompt.as_deref().map_or(0, str::len);
        if i > start && used + size > budget {
            out.push(start..i);
            (start, used) = (i, 0);
        }
        used += size;
    }
    if start < replies.len() {
        out.push(start..replies.len());
    }
    out
}

/// Most bytes of your later prompts shown to one part (nearest first).
const LATER_PROMPT_BYTES: usize = 20_000;

/// One prompt per batch. A later batch is shown your newest prompt before it as the prompt
/// it follows; with several, each is told it is a part, and shown your prompts after it.
/// Any `notes` are sent to every batch so each chunk can match notes relevant to its replies.
pub fn batch_prompts(
    replies: &[&Reply],
    your_prompt: Option<&str>,
    batches: &[std::ops::Range<usize>],
    notes: &[String],
) -> Vec<String> {
    let n = batches.len();
    batches
        .iter()
        .enumerate()
        .map(|(k, b)| {
            let before = replies[..b.start]
                .iter()
                .rev()
                .find_map(|r| r.your_prompt.as_deref())
                .or(your_prompt);
            let body = prompt(&replies[b.clone()], before, notes);
            if n == 1 {
                body
            } else {
                // So a part can drop what a later prompt of his answered.
                let mut later = String::new();
                for p in replies[b.end..]
                    .iter()
                    .filter_map(|r| r.your_prompt.as_deref().map(str::trim))
                    .filter(|p| !p.is_empty())
                {
                    if later.len() + p.len() > LATER_PROMPT_BYTES {
                        break;
                    }
                    later.push_str(&format!("<<<\n{p}\n>>>\n"));
                }
                let body = if later.is_empty() {
                    body
                } else {
                    format!(
                        "{body}\nJonathan's prompts after these replies, oldest first (context \
                         only, not selectable; what they answer he already knows):\n{later}"
                    )
                };
                let notes_hint = if notes.is_empty() {
                    ""
                } else {
                    " Only match Jonathan's notes that address a reply in THIS part."
                };
                format!(
                    "(Part {} of {n} of a longer span; the other parts are judged separately, \
                     so judge these replies on their own. R numbers restart in each part.{notes_hint})\n\n{body}",
                    k + 1
                )
            }
        })
        .collect()
}

/// Merges per-batch answers into one selection over all `replies`. A batch whose call failed
/// or whose answer is unusable keeps every line of its replies. Err if every batch failed
/// (the first reason). Also returns the first model named and why each failed batch failed.
pub fn merge(
    replies: &[&Reply],
    batches: &[std::ops::Range<usize>],
    answers: &[Result<Answer, String>],
    note_count: usize,
) -> Result<Merged, String> {
    let mut kept = Vec::new();
    let (mut model, mut failed) = (None, Vec::new());
    for (b, a) in batches.iter().zip(answers) {
        let part = &replies[b.clone()];
        match a
            .as_ref()
            .map_err(String::clone)
            .and_then(|(text, m)| parse(text, part, note_count).map(|k| (k, m)))
        {
            Ok((ks, m)) => {
                model = model.or_else(|| m.clone());
                kept.extend(ks.into_iter().map(|mut k| {
                    k.reply += b.start;
                    k
                }));
            }
            Err(why) => {
                failed.push(why);
                for i in b.clone() {
                    let len = replies[i].text.lines().count();
                    if len > 0 {
                        kept.push(Kept {
                            reply: i,
                            passages: vec![KeptPassage {
                                range: (1, len),
                                prefill: None,
                                matched_notes: Vec::new(),
                            }],
                            tag: None,
                        });
                    }
                }
            }
        }
    }
    if failed.len() == batches.len() {
        return Err(failed
            .into_iter()
            .next()
            .unwrap_or_else(|| "nothing to trim".to_string()));
    }
    Ok(Merged {
        kept,
        model,
        failed,
    })
}

/// [`merge`]'s result: the kept lines over all replies, the first model named, and why each
/// failed call failed.
#[derive(Debug)]
pub struct Merged {
    pub kept: Vec<Kept>,
    pub model: Option<String>,
    pub failed: Vec<String>,
}

/// One kept passage of a reply: 1-based inclusive line range, optional prefilled answer drawn
/// from Jonathan's notes, and 0-based indices into `notes` that matched this passage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeptPassage {
    pub range: (usize, usize),
    pub prefill: Option<String>,
    pub matched_notes: Vec<usize>,
}

/// What one kept reply carries: normalized passages and an optional tag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kept {
    /// Index into the replies sent to the model (0-based).
    pub reply: usize,
    pub passages: Vec<KeptPassage>,
    pub tag: Option<&'static str>,
}

/// The replies the model sees: all but one still being written.
pub fn sendable(replies: &[Reply]) -> Vec<&Reply> {
    replies.iter().filter(|r| !r.in_progress).collect()
}

/// The user message: your prompt the span starts from, then each reply with numbered lines,
/// each reply to a prompt of yours preceded by that prompt (context the model must not pick),
/// and finally Jonathan's numbered notes (if any).
pub fn prompt(replies: &[&Reply], your_prompt: Option<&str>, notes: &[String]) -> String {
    fn nonempty(p: Option<&str>) -> Option<&str> {
        p.map(str::trim).filter(|p| !p.is_empty())
    }
    let mut out = String::new();
    // Shown with the first reply below when that is the reply to it.
    let first_has_it = replies
        .first()
        .is_some_and(|r| nonempty(r.your_prompt.as_deref()) == nonempty(your_prompt));
    if let Some(p) = nonempty(your_prompt).filter(|_| !first_has_it) {
        out.push_str(
            "Jonathan's prompt these replies follow (context only, not selectable):\n<<<\n",
        );
        out.push_str(p);
        out.push_str("\n>>>\n\nThe replies since then:\n");
    } else {
        out.push_str("The replies:\n");
    }
    for (i, r) in replies.iter().enumerate() {
        if let Some(p) = nonempty(r.your_prompt.as_deref()) {
            out.push_str(&format!(
                "\nJonathan's prompt that R{} answers (context only, not selectable):\n<<<\n{p}\n>>>\n",
                i + 1
            ));
        }
        let label = r.header.trim_start_matches('#').trim();
        out.push_str(&format!("\nR{} {label}\n", i + 1));
        for (j, line) in r.text.lines().enumerate() {
            out.push_str(&format!("L{}: {line}\n", j + 1));
        }
    }
    if !notes.is_empty() {
        out.push_str(
            "\nJonathan's notes (numbered; treat as a floor, not a ceiling — keep every passage \
             they address AND still select everything else that needs his attention):\n",
        );
        for (i, note) in notes.iter().enumerate() {
            let mut lines = note.lines();
            if let Some(first) = lines.next() {
                out.push_str(&format!("N{}: {first}\n", i + 1));
                for cont in lines {
                    out.push_str(&format!("    {cont}\n"));
                }
            }
        }
    }
    out
}

fn tag(v: Option<&Value>) -> Option<&'static str> {
    match v
        .and_then(Value::as_str)?
        .trim()
        .to_ascii_lowercase()
        .as_str()
    {
        "ask" => Some("ask"),
        "blocker" => Some("blocker"),
        "done" => Some("done"),
        "fyi" => Some("fyi"),
        _ => None,
    }
}

fn json_object(answer: &str) -> Option<Value> {
    if let Ok(v) = serde_json::from_str::<Value>(answer.trim()) {
        return Some(v);
    }
    let (a, b) = (answer.find('{')?, answer.rfind('}')?);
    (a < b)
        .then(|| serde_json::from_str(&answer[a..=b]).ok())
        .flatten()
}

fn range(v: &Value) -> Option<(i64, i64)> {
    if let Some(n) = v.as_i64() {
        return Some((n, n));
    }
    let a = v.as_array()?;
    let from = a.first()?.as_i64()?;
    let to = a.get(1).and_then(Value::as_i64).unwrap_or(from);
    Some((from.min(to), from.max(to)))
}

/// Line ranges of fenced code blocks (1-based, inclusive); an unclosed one runs to the end.
fn fences(lines: &[&str]) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut open = None;
    for (i, l) in lines.iter().enumerate() {
        let t = l.trim_start();
        if t.starts_with("```") || t.starts_with("~~~") {
            match open.take() {
                None => open = Some(i + 1),
                Some(o) => out.push((o, i + 1)),
            }
        }
    }
    if let Some(o) = open {
        out.push((o, lines.len()));
    }
    out
}

/// Sorts and merges ranges, widening any that cut a code fence to the whole block.
fn normalize_ranges(mut ranges: Vec<(usize, usize)>, lines: &[&str]) -> Vec<(usize, usize)> {
    let fences = fences(lines);
    for r in ranges.iter_mut() {
        for &(a, b) in &fences {
            if r.0 <= b && a <= r.1 {
                r.0 = r.0.min(a);
                r.1 = r.1.max(b);
            }
        }
    }
    ranges.sort();
    let mut out: Vec<(usize, usize)> = Vec::new();
    for r in ranges {
        match out.last_mut() {
            // Adjacent, or only blank lines between: one passage.
            Some(last)
                if r.0 <= last.1 + 1
                    || lines[last.1..r.0 - 1].iter().all(|l| l.trim().is_empty()) =>
            {
                last.1 = last.1.max(r.1);
            }
            _ => out.push(r),
        }
    }
    out
}

/// Normalizes a reply's kept passages: widens code fences, merges overlapping passages
/// (combining their prefills/matched notes so no line is quoted twice), and merges adjacent
/// or blank-separated passages ONLY when neither carries a prefill (so distinct prefills
/// stay under their own passages).
fn normalize_passages(mut passages: Vec<KeptPassage>, lines: &[&str]) -> Vec<KeptPassage> {
    let fences = fences(lines);
    for p in passages.iter_mut() {
        for &(a, b) in &fences {
            if p.range.0 <= b && a <= p.range.1 {
                p.range.0 = p.range.0.min(a);
                p.range.1 = p.range.1.max(b);
            }
        }
    }
    passages.sort_by_key(|p| (p.range.0, p.range.1));
    let mut out: Vec<KeptPassage> = Vec::new();
    for p in passages {
        let should_merge = match out.last() {
            Some(last) if p.range.0 <= last.range.1 => true, // overlapping
            Some(last)
                if last.prefill.is_none()
                    && p.prefill.is_none()
                    && (p.range.0 == last.range.1 + 1
                        || lines[last.range.1..p.range.0 - 1]
                            .iter()
                            .all(|l| l.trim().is_empty())) =>
            {
                true
            }
            _ => false,
        };
        if should_merge {
            let last = out.last_mut().expect("checked");
            last.range.1 = last.range.1.max(p.range.1);
            match (&mut last.prefill, p.prefill) {
                (None, Some(b)) => last.prefill = Some(b),
                (Some(a), Some(b)) if *a != b => {
                    a.push('\n');
                    a.push_str(&b);
                }
                _ => {}
            }
            for idx in p.matched_notes {
                if !last.matched_notes.contains(&idx) {
                    last.matched_notes.push(idx);
                }
            }
            last.matched_notes.sort_unstable();
        } else {
            out.push(p);
        }
    }
    out
}

fn extract_ranges(obj: &Value, len: usize) -> Vec<(usize, usize)> {
    let mut ranges = Vec::new();
    if obj.get("all").and_then(Value::as_bool) == Some(true) {
        ranges.push((1, len));
    }
    for r in obj
        .get("lines")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(range)
    {
        let (from, to) = (r.0.max(1) as usize, r.1.min(len as i64));
        if to >= 1 && from <= to as usize {
            ranges.push((from, to as usize));
        }
    }
    ranges
}

fn extract_prefill_and_notes(obj: &Value, note_count: usize) -> (Option<String>, Vec<usize>) {
    if note_count == 0 {
        return (None, Vec::new());
    }
    let prefill = obj
        .get("prefill")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if prefill.is_none() {
        return (None, Vec::new());
    }
    let mut matched: Vec<usize> = obj
        .get("notes")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_i64)
        .filter_map(|n| usize::try_from(n).ok()?.checked_sub(1))
        .filter(|&i| i < note_count)
        .collect();
    matched.sort_unstable();
    matched.dedup();
    // Drop any prefill that cites no valid note (prevents model-invented answers).
    if matched.is_empty() {
        return (None, Vec::new());
    }
    (prefill, matched)
}

fn push_passage_obj(out: &mut Vec<KeptPassage>, obj: &Value, lines: &[&str], note_count: usize) {
    let ranges = extract_ranges(obj, lines.len());
    if ranges.is_empty() {
        return;
    }
    let norm = normalize_ranges(ranges, lines);
    let (mut prefill, mut matched_notes) = extract_prefill_and_notes(obj, note_count);
    let last_idx = norm.len().saturating_sub(1);
    for (i, range) in norm.into_iter().enumerate() {
        if i == last_idx {
            out.push(KeptPassage {
                range,
                prefill: prefill.take(),
                matched_notes: std::mem::take(&mut matched_notes),
            });
        } else {
            out.push(KeptPassage {
                range,
                prefill: None,
                matched_notes: Vec::new(),
            });
        }
    }
}

/// Parses the model's answer against the replies it was sent. Out-of-range numbers are
/// dropped or clamped; an answer with no usable selection (but a non-empty `keep`) is an error.
pub fn parse(answer: &str, replies: &[&Reply], note_count: usize) -> Result<Vec<Kept>, String> {
    let v = json_object(answer).ok_or("the answer was not JSON")?;
    let keep = v
        .get("keep")
        .and_then(Value::as_array)
        .ok_or("the answer had no keep list")?;
    let mut by_reply: Vec<Option<Kept>> = vec![None; replies.len()];
    for item in keep {
        let Some(n) = item.get("reply").and_then(Value::as_i64) else {
            continue;
        };
        let Some(idx) = usize::try_from(n)
            .ok()
            .and_then(|n| n.checked_sub(1))
            .filter(|&i| i < replies.len())
        else {
            continue;
        };
        let lines: Vec<&str> = replies[idx].text.lines().collect();
        if lines.is_empty() {
            continue;
        }
        let mut passages = Vec::new();
        if let Some(arr) = item.get("passages").and_then(Value::as_array) {
            for p in arr {
                push_passage_obj(&mut passages, p, &lines, note_count);
            }
        }
        // Also accept flat `lines` / `all` (with optional `prefill`/`notes`) directly on the item.
        push_passage_obj(&mut passages, item, &lines, note_count);
        if passages.is_empty() {
            continue;
        }
        let entry = by_reply[idx].get_or_insert(Kept {
            reply: idx,
            passages: Vec::new(),
            tag: None,
        });
        entry.passages.extend(passages);
        entry.tag = entry.tag.or(tag(item.get("tag")));
    }
    let kept: Vec<Kept> = by_reply
        .into_iter()
        .flatten()
        .map(|mut k| {
            let lines: Vec<&str> = replies[k.reply].text.lines().collect();
            k.passages = normalize_passages(k.passages, &lines);
            k
        })
        .collect();
    if kept.is_empty() && !keep.is_empty() {
        return Err("the answer selected no lines that exist".to_string());
    }
    Ok(kept)
}

pub(crate) fn non_blank_lines(text: &str) -> usize {
    text.lines().filter(|l| !l.trim().is_empty()).count()
}

fn non_blank(lines: &[&str]) -> usize {
    lines.iter().filter(|l| !l.trim().is_empty()).count()
}

/// The trimmed quote: a `#` summary line, each kept reply with its passages (and optional
/// parallel prefills), and any notes from `notes` that matched no kept passage. A reply still
/// being written follows, untrimmed. `model`: which model trimmed, for the summary line.
pub fn render(
    replies: &[Reply],
    kept: &[Kept],
    model: Option<&str>,
    notes: &[String],
) -> (String, Vec<QuotedReply>, Vec<String>) {
    let sent = sendable(replies);
    let total_lines: usize = sent
        .iter()
        .map(|r| non_blank(&r.text.lines().collect::<Vec<_>>()))
        .sum();
    let mut kept_lines = 0;
    let mut out = Vec::new();
    let mut matched = vec![false; notes.len()];
    for k in kept {
        let r = sent[k.reply];
        let lines: Vec<&str> = r.text.lines().collect();
        let mut passages = Vec::new();
        let mut prefills: Vec<Option<String>> = Vec::new();
        for p in &k.passages {
            let (a, b) = p.range;
            let mut slice = &lines[a - 1..b];
            while slice.first().is_some_and(|l| l.trim().is_empty()) {
                slice = &slice[1..];
            }
            while slice.last().is_some_and(|l| l.trim().is_empty()) {
                slice = &slice[..slice.len() - 1];
            }
            if !slice.is_empty() {
                kept_lines += non_blank(slice);
                passages.push(slice.iter().map(|l| l.to_string()).collect());
                if p.prefill.is_some() {
                    for &idx in &p.matched_notes {
                        if let Some(slot) = matched.get_mut(idx) {
                            *slot = true;
                        }
                    }
                }
                prefills.push(p.prefill.clone());
            }
        }
        if passages.is_empty() {
            continue;
        }
        if !prefills.iter().any(Option::is_some) {
            prefills.clear();
        }
        let mut header = r.header.clone();
        if let Some(t) = k.tag {
            header.push_str(&format!(" · {t}"));
        }
        out.push(QuotedReply {
            header,
            passages,
            prefills,
            in_progress: false,
        });
    }
    let by = model.map(|m| format!(" by {m}")).unwrap_or_default();
    let summary = format!(
        "# honk: trimmed{by}, kept {kept_lines} of {total_lines} lines from {} of {} replies",
        out.len(),
        sent.len()
    );
    for r in replies.iter().filter(|r| r.in_progress) {
        out.push(QuotedReply {
            header: format!("{} · untrimmed", r.header),
            passages: vec![r.text.lines().map(str::to_string).collect()],
            prefills: Vec::new(),
            in_progress: true,
        });
    }
    let unmatched_notes: Vec<String> = notes
        .iter()
        .enumerate()
        .filter(|(i, _)| !matched[*i])
        .map(|(_, n)| n.clone())
        .collect();
    (summary, out, unmatched_notes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batches_split_whole_replies_by_budget() {
        let rs = [
            reply("T1", &"a".repeat(40)),
            reply("T2", &"b".repeat(40)),
            reply("T3", &"c".repeat(150)),
            reply("T4", &"d".repeat(10)),
        ];
        let sent: Vec<&Reply> = rs.iter().collect();
        assert_eq!(batches(&sent, 100), vec![0..2, 2..3, 3..4]);
        assert_eq!(batches(&sent, 1000), vec![0..4]);
        assert!(batches(&[], 100).is_empty());
    }

    #[test]
    fn batch_prompts_carry_the_prompt_before_and_say_part() {
        let mut a = reply("T1 (you)", "a");
        a.your_prompt = Some("first?".into());
        let w = reply("T2 (wake: x)", "w");
        let w2 = reply("T3 (wake: x)", "w2");
        let rs = [a, w, w2];
        let sent: Vec<&Reply> = rs.iter().collect();
        let ps = batch_prompts(&sent, Some("first?"), &[0..1, 1..3], &[]);
        assert!(ps[0].starts_with("(Part 1 of 2"), "{}", ps[0]);
        assert!(ps[1].starts_with("(Part 2 of 2"), "{}", ps[1]);
        assert!(
            ps[1].contains(
                "prompt these replies follow (context only, not selectable):\n<<<\nfirst?\n>>>"
            ),
            "{}",
            ps[1]
        );
        assert!(
            ps[1].contains("\nR1 T2") && ps[1].contains("\nR2 T3"),
            "{}",
            ps[1]
        );
        let all = 0..3;
        let one = batch_prompts(&sent, Some("first?"), std::slice::from_ref(&all), &[]);
        assert_eq!(one, vec![prompt(&sent, Some("first?"), &[])]);
        assert!(!ps[1].contains("prompts after these"), "{}", ps[1]);
        let mut x = reply("T4 (you)", "x");
        x.your_prompt = Some("later answer".into());
        let rs2 = [rs[0].clone(), rs[1].clone(), x];
        let sent2: Vec<&Reply> = rs2.iter().collect();
        let ps = batch_prompts(&sent2, Some("first?"), &[0..2, 2..3], &[]);
        assert!(
            ps[0].ends_with("prompts after these replies, oldest first (context only, not selectable; what they answer he already knows):\n<<<\nlater answer\n>>>\n"),
            "{}",
            ps[0]
        );
        // Your previous prompt stays as context when the first reply answers a later one.
        let mut y = reply("T5 (you)", "y");
        y.your_prompt = Some("last".into());
        let only = [y];
        let s3: Vec<&Reply> = only.iter().collect();
        let all = 0..1;
        let p = &batch_prompts(&s3, Some("prev"), std::slice::from_ref(&all), &[])[0];
        assert!(
            p.contains("<<<\nprev\n>>>") && p.contains("<<<\nlast\n>>>"),
            "{p}"
        );
    }

    fn kp(range: (usize, usize)) -> KeptPassage {
        KeptPassage {
            range,
            prefill: None,
            matched_notes: Vec::new(),
        }
    }

    #[test]
    fn merge_offsets_parts_and_keeps_a_failed_part_whole() {
        let rs = [
            reply("T1", "a1\na2"),
            reply("T2", "b1\nb2"),
            reply("T3", "c1\nc2\nc3"),
        ];
        let sent: Vec<&Reply> = rs.iter().collect();
        let bs = [0..1, 1..2, 2..3];
        let ok = |s: &str| Ok((s.to_string(), Some("m".to_string())));
        let Merged {
            kept,
            model,
            failed,
        } = merge(
            &sent,
            &bs,
            &[
                ok(r#"{"keep":[{"reply":1,"lines":[[2,2]]}]}"#),
                Err("timeout".into()),
                ok(r#"{"keep":[{"reply":1,"lines":[[1,1]],"tag":"ask"}]}"#),
            ],
            0,
        )
        .unwrap();
        assert_eq!(
            (model.as_deref(), failed),
            (Some("m"), vec!["timeout".to_string()])
        );
        assert_eq!(
            kept,
            vec![
                Kept {
                    reply: 0,
                    passages: vec![kp((2, 2))],
                    tag: None
                },
                Kept {
                    reply: 1,
                    passages: vec![kp((1, 2))],
                    tag: None
                },
                Kept {
                    reply: 2,
                    passages: vec![kp((1, 1))],
                    tag: Some("ask")
                },
            ]
        );
        assert_eq!(
            merge(&sent, &bs[..1], &[ok("not json")], 0).unwrap_err(),
            "the answer was not JSON"
        );
    }

    #[test]
    fn prompt_shows_your_prompts_between_the_replies_once() {
        let mut a = reply("T1 (you)", "a");
        a.your_prompt = Some("first?".into());
        let w = reply("T2 (wake: x)", "w");
        let mut b = reply("T3 (you)", "b");
        b.your_prompt = Some("second?".into());
        let rs = [a, w, b];
        let sent: Vec<&Reply> = rs.iter().collect();
        let p = prompt(&sent, Some("first?"), &[]);
        assert_eq!(p.matches("first?").count(), 1, "{p}");
        assert!(p.starts_with("The replies:\n"), "{p}");
        assert!(
            p.contains(
                "prompt that R1 answers (context only, not selectable):\n<<<\nfirst?\n>>>\n\nR1 T1"
            ),
            "{p}"
        );
        assert!(
            p.contains(
                "prompt that R3 answers (context only, not selectable):\n<<<\nsecond?\n>>>\n\nR3 T3"
            ),
            "{p}"
        );
    }

    fn text(
        (summary, replies, unmatched_notes): (String, Vec<QuotedReply>, Vec<String>),
    ) -> String {
        honk_wire::quote::QuoteReply {
            summary: Some(summary),
            replies,
            unmatched_notes,
            ..Default::default()
        }
        .composer_text()
    }

    fn reply(header: &str, text: &str) -> Reply {
        Reply {
            id: header.to_string(),
            header: format!("# {header}"),
            text: text.to_string(),
            in_progress: false,
            your_prompt: None,
            created: None,
        }
    }

    /// goose renders a system prompt override as a template; a render failure silently falls
    /// back to its own prompt and the JSON contract would be lost.
    #[test]
    fn system_prompt_has_no_template_syntax() {
        for (name, sys) in [("SYSTEM", SYSTEM), ("SYSTEM_WITH_NOTES", SYSTEM_WITH_NOTES)] {
            for d in ["{{", "}}", "{%", "%}", "{#", "#}"] {
                assert!(!sys.contains(d), "{name} contains {d}");
            }
        }
    }

    #[test]
    fn prompt_numbers_replies_and_lines_and_carries_your_prompt() {
        let rs = [reply("T1 (wake: x)", "a\n\nb"), reply("T2 (you)", "c")];
        let sent: Vec<&Reply> = rs.iter().collect();
        let p = prompt(&sent, Some("what now?"), &[]);
        assert!(p.contains("<<<\nwhat now?\n>>>"), "{p}");
        assert!(p.contains("R1 T1 (wake: x)\nL1: a\nL2: \nL3: b\n"), "{p}");
        assert!(p.contains("R2 T2 (you)\nL1: c\n"), "{p}");
        assert!(!prompt(&sent, None, &[]).contains("<<<"));
    }

    #[test]
    fn parse_takes_ranges_all_and_tags_and_tolerates_noise() {
        let rs = [reply("a", "1\n2\n3\n4\n5"), reply("b", "x\ny")];
        let sent: Vec<&Reply> = rs.iter().collect();
        let answer = "Here you go:\n```json\n{\"keep\":[{\"reply\":1,\"lines\":[[4,9],[1,1],2],\"tag\":\"ASK\"},{\"reply\":2,\"all\":true,\"tag\":\"weird\"},{\"reply\":7,\"all\":true}],\"note\":1}\n```";
        let k = parse(answer, &sent, 0).unwrap();
        assert_eq!(
            k,
            vec![
                Kept {
                    reply: 0,
                    passages: vec![kp((1, 2)), kp((4, 5))],
                    tag: Some("ask")
                },
                Kept {
                    reply: 1,
                    passages: vec![kp((1, 2))],
                    tag: None
                },
            ]
        );
    }

    #[test]
    fn parse_merges_a_reply_named_twice_and_ranges_split_by_blank_lines() {
        let rs = [reply("a", "1\n\n3\n4")];
        let sent: Vec<&Reply> = rs.iter().collect();
        let k = parse(
            r#"{"keep":[{"reply":1,"lines":[[1,1]]},{"reply":1,"lines":[[3,3]],"tag":"fyi"}]}"#,
            &sent,
            0,
        )
        .unwrap();
        assert_eq!(k[0].passages, vec![kp((1, 3))]);
        assert_eq!(k[0].tag, Some("fyi"));
    }

    #[test]
    fn parse_widens_a_range_that_cuts_a_code_fence() {
        let rs = [reply("a", "intro\n```\ncode\nmore\n```\nafter")];
        let sent: Vec<&Reply> = rs.iter().collect();
        let k = parse(r#"{"keep":[{"reply":1,"lines":[[3,3]]}]}"#, &sent, 0).unwrap();
        assert_eq!(k[0].passages, vec![kp((2, 5))]);
    }

    #[test]
    fn parse_errors() {
        let rs = [reply("a", "1")];
        let sent: Vec<&Reply> = rs.iter().collect();
        assert!(parse("I think you should read R1", &sent, 0).is_err());
        assert!(parse(r#"{"picks":[]}"#, &sent, 0).is_err());
        assert!(parse(r#"{"keep":[{"reply":2,"all":true}]}"#, &sent, 0).is_err());
        assert!(parse(r#"{"keep":[{"reply":1,"lines":[[5,9]]}]}"#, &sent, 0).is_err());
        assert_eq!(parse(r#"{"keep":[]}"#, &sent, 0), Ok(vec![]));
    }

    #[test]
    fn render_quotes_only_source_lines_with_marked_additions() {
        let mut rs = vec![
            reply("T1 (wake: x)", "skip\nkeep one\n\nskip\nkeep two"),
            reply("T2 (swarm: y)", "noise"),
            reply("T3 (wake: z, in progress)", "partial"),
        ];
        rs[2].in_progress = true;
        let kept = vec![Kept {
            reply: 0,
            passages: vec![kp((2, 2)), kp((5, 5))],
            tag: Some("ask"),
        }];
        assert_eq!(
            text(render(&rs, &kept, Some("claude-opus-5-5"), &[])),
            "# honk: trimmed by claude-opus-5-5, kept 2 of 5 lines from 1 of 2 replies\n\n\
             # T1 (wake: x) · ask\n> keep one\n# …\n> keep two\n\n\
             # T3 (wake: z, in progress) · untrimmed\n> partial"
        );
    }

    #[test]
    fn render_trims_blank_edges_and_keeps_inner_blank_lines() {
        let rs = vec![reply("T1 (you)", "a\n\nb\n")];
        let kept = vec![Kept {
            reply: 0,
            passages: vec![kp((1, 3))],
            tag: None,
        }];
        let out = text(render(&rs, &kept, None, &[]));
        assert!(out.ends_with("# T1 (you)\n> a\n>\n> b"), "{out}");
        assert!(
            out.starts_with("# honk: trimmed, kept 2 of 2 lines"),
            "{out}"
        );
    }

    #[test]
    fn split_notes_handles_lines_bullets_continuations_and_blank_lines() {
        assert!(split_notes("  \n\n  ").is_empty());
        assert_eq!(split_notes("ship v2"), vec!["ship v2"]);
        assert_eq!(
            split_notes("- ship v2\n  after CI passes\n- hold migration\n\nask Sam"),
            vec![
                "- ship v2\n  after CI passes",
                "- hold migration",
                "ask Sam"
            ]
        );
    }

    #[test]
    fn parse_and_render_with_notes_keeps_prefills_separate_and_tracks_unmatched() {
        let rs = vec![
            reply("T1 (wake: mail)", "ship v2?\n\nbump timeout?\n\nother risk"),
            reply("T2 (wake: mail)", "migration ready?"),
        ];
        let sent: Vec<&Reply> = rs.iter().collect();
        let notes = vec![
            "yes ship v2".to_string(),
            "wait till monday".to_string(),
            "ask Sam about certs".to_string(),
        ];
        let ps = batch_prompts(&sent, None, &[0..1, 1..2], &notes);
        assert!(ps[0].contains("N1: yes ship v2") && ps[0].contains("N3: ask Sam about certs"));
        assert!(ps[1].contains("N1: yes ship v2") && ps[1].contains("THIS part"));

        let ok = |s: &str| Ok((s.to_string(), Some("m".to_string())));
        let m = merge(
            &sent,
            &[0..1, 1..2],
            &[
                ok(r#"{"keep":[{"reply":1,"tag":"ask","passages":[{"lines":[[1,1]],"prefill":"yes, ship v2","notes":[1]},{"lines":[[3,3]]}]}]}"#),
                ok(r#"{"keep":[{"reply":1,"tag":"ask","passages":[{"all":true,"prefill":"wait till Monday","notes":[2]}]}]}"#),
            ],
            notes.len(),
        )
        .unwrap();
        let (summary, replies, unmatched) = render(&rs, &m.kept, m.model.as_deref(), &notes);
        assert_eq!(
            replies[0].passages,
            vec![vec!["ship v2?"], vec!["bump timeout?"]]
        );
        assert_eq!(
            replies[0].prefills,
            vec![Some("yes, ship v2".to_string()), None]
        );
        assert_eq!(replies[1].passages, vec![vec!["migration ready?"]]);
        assert_eq!(
            replies[1].prefills,
            vec![Some("wait till Monday".to_string())]
        );
        assert_eq!(unmatched, vec!["ask Sam about certs".to_string()]);
        let out = text((summary, replies, unmatched));
        assert!(
            out.contains("> ship v2?\n\nyes, ship v2\n\n# …\n> bump timeout?"),
            "{out}"
        );
        assert!(
            out.ends_with("# unmatched notes\nask Sam about certs"),
            "{out}"
        );
    }

    #[test]
    fn notes_cited_without_prefill_are_not_dropped() {
        let rs = vec![reply("T1", "question?")];
        let sent: Vec<&Reply> = rs.iter().collect();
        let notes = vec!["my note".to_string()];
        // Model cited note 1 but omitted prefill -> note 1 stays in unmatched_notes.
        let k = parse(
            r#"{"keep":[{"reply":1,"passages":[{"lines":[[1,1]],"notes":[1]}]}]}"#,
            &sent,
            notes.len(),
        )
        .unwrap();
        let (_, replies, unmatched) = render(&rs, &k, None, &notes);
        assert!(replies[0].prefills.is_empty());
        assert_eq!(unmatched, notes);
    }

    #[test]
    fn prefill_without_valid_note_or_in_unguided_quote_is_dropped() {
        let rs = vec![reply("T1", "question?")];
        let sent: Vec<&Reply> = rs.iter().collect();
        // Unguided (note_count == 0): model-invented prefill must be ignored.
        let k = parse(
            r#"{"keep":[{"reply":1,"passages":[{"lines":[[1,1]],"prefill":"invented","notes":[1]}]}]}"#,
            &sent,
            0,
        )
        .unwrap();
        assert_eq!(k[0].passages[0].prefill, None);
        // Guided, but prefill cites no valid note: dropped, and the real note stays unmatched.
        let notes = vec!["real note".to_string()];
        let k2 = parse(
            r#"{"keep":[{"reply":1,"passages":[{"lines":[[1,1]],"prefill":"invented"}]}]}"#,
            &sent,
            notes.len(),
        )
        .unwrap();
        let (_, replies, unmatched) = render(&rs, &k2, None, &notes);
        assert!(replies[0].prefills.is_empty());
        assert_eq!(unmatched, notes);
    }
}
