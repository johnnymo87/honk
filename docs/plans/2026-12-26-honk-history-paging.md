# History Paging in honk & honkd (honk-9qf.67) Implementation Plan

> **For goose:** Execute this plan using `subagent-driven-development` (`delegate` with `source: "implementer"` per task, followed by `source: "spec-reviewer"`).

**Goal:** Page session history in `honk` (open with last ~200 turn-aligned blocks, auto-load older 200-block pages on scroll-up / `gg`, `:load-all`, full history for `/quote` and `:dump`, loaded window for `zU`/`zC`) backed by goose's `pagedExport: 1` tail/paged export in `honkd`.

**Architecture:**
- `honkd` detects goose's `pagedExport >= 1` capability from `control_init_result` (checking both `/agentCapabilities/_meta/goose/pagedExport` and `/_meta/goose/pagedExport`). When supported, `honkd` activates/rebuilds sessions using tail-only `_goose/unstable/session/export` (`limit: 500`), storing `has_more_upstream`, `upstream_before`, and `total_messages` in `SessionLog`'s `LogHeader` and using `clientPromptCount` from the tail response. When talking to older goose without `pagedExport`, `honkd` falls back transparently to full export while still paging to viewers.
- Paging-aware `honk` clients send `_meta.honk.tail_blocks: 200` on `session/load`. On Reset replay, `honkd` sends the last ~200 turn-aligned blocks from `SessionLog` and attaches `history: { hasMore, before, loadedBlocks }` to `_honk/replay_done`. Older pages are fetched via `_honk/history/page` with an opaque cursor (`log:<epoch>:<before_seq>` transitioning seamlessly to `upstream:<epoch>:<goose_before>`).
- `/quote` reads `SessionLog` plus its `UpstreamPageMeta`; if the tail does not satisfy the pick and `has_more_upstream` is true, `honkd` pages older messages from goose until satisfied. `:dump` in `honk` fetches all remaining pages via `_honk/history/page` into a temporary transcript so full history is dumped without permanently bloating live TUI RAM.

**Tech Stack:** Rust workspace (`honk-wire`, `honk-testgoose`, `honkd`, `honk`), tokio, serde_json, ratatui.

---

### Task 1: Wire Protocol Types & Constants (`crates/honk-wire`)

**Files:**
- Modify: `crates/honk-wire/src/lib.rs`
- Test: `crates/honk-wire/tests/wire.rs`

**Requirements:**
1. Add `pub const FEATURE_HISTORY_PAGING: &str = "history_paging";` alongside `FEATURE_RESUME_ONLY`.
2. Add `pub const HISTORY_PAGE: &str = "_honk/history/page";` to `pub mod method`.
3. Add `#[serde(default)] pub tail_blocks: Option<usize>` to `HonkMeta`.
4. Add wire structs (all `#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]`):
   - `HistoryState`: `#[serde(rename = "hasMore")] pub has_more: bool`, `#[serde(default, skip_serializing_if = "Option::is_none")] pub before: Option<String>`, `#[serde(default, rename = "loadedBlocks", skip_serializing_if = "Option::is_none")] pub loaded_blocks: Option<usize>`.
   - `HistoryPageReq`: `#[serde(rename = "sessionId")] pub session_id: String`, `pub before: String`, `#[serde(default, rename = "limitBlocks")] pub limit_blocks: Option<usize>`.
   - `HistoryPageReply`: `pub frames: Vec<Value>`, `#[serde(rename = "hasMore")] pub has_more: bool`, `#[serde(default, rename = "nextBefore", skip_serializing_if = "Option::is_none")] pub next_before: Option<String>`, `#[serde(default)] pub stale: bool`.
5. Add unit tests in `crates/honk-wire/tests/wire.rs` verifying serde round-trips and backward-compatible defaults (`tail_blocks: None` when absent, `stale: false` when absent).
6. Run `cargo test -p honk-wire` and commit.

---

### Task 2: `honk-testgoose` Paged Export Support (`crates/honk-testgoose`)

**Files:**
- Modify: `crates/honk-testgoose/src/fake.rs`
- Test: `crates/honk-testgoose/tests/fake.rs`

**Requirements:**
1. Add `paged_export_version: Mutex<Option<u64>>` (default `None`) and `export_requests: Mutex<Vec<Value>>` to `FakeState` in `crates/honk-testgoose/src/fake.rs`, with public helpers on `FakeGoose`: `set_paged_export_version(&self, v: Option<u64>)`, `export_requests(&self) -> Vec<Value>`.
2. In `initialize` handler: when `paged_export_version` is `Some(v)`, include `"pagedExport": v` in `agentCapabilities._meta.goose` (and `_meta.goose` on the initialize result).
3. In `_goose/unstable/session/export` handler:
   - Record the incoming `params` into `state.export_requests`.
   - When `paged_export_version` is `Some(v)` (`v >= 1`) and `params` has `limit` (usize >= 1):
     - Extract `conversation` array from `export_val`. Let `total = conversation.len()`.
     - Parse optional `before` string as a `usize` end-index cursor (`0..=total`); default `end = total`.
     - Compute `start = end.saturating_sub(limit)`.
     - Build a cloned `export_val` with `conversation = conversation[start..end]`.
     - `has_more = start > 0`; `next_before = has_more.then(|| start.to_string())`.
     - If `before` was omitted: compute `client_prompt_count = Some(honk_wire::export::client_prompts(&export_val).len())` on the FULL `export_val`. If `before` was present: omit `clientPromptCount`.
     - Return `{ "data": page_val.to_string(), "hasMore": has_more, "nextBefore": next_before (if Some), "totalMessages": total, "clientPromptCount": ... (if Some) }`.
   - Otherwise (unpatched or no `limit`), keep existing full-export behavior unchanged.
4. Add test in `crates/honk-testgoose/tests/fake.rs` verifying `initialize` advertises `pagedExport: 1`, tail fetch returns `hasMore`/`nextBefore`/`totalMessages`/`clientPromptCount`, and walking `before` cursors reconstructs the exact full conversation with zero gaps or duplicates and omits `clientPromptCount` on `before` pages.
5. Run `cargo test -p honk-testgoose` and commit.

---

### Task 3: `honkd` Paged Upstream Export, `SessionLog` Metadata & Full-History `/quote`

**Files:**
- Modify: `crates/honkd/src/log.rs`
- Modify: `crates/honkd/src/hub.rs`
- Modify: `crates/honkd/src/session.rs`
- Modify: `crates/honkd/src/quote/turns.rs`
- Modify: `crates/honkd/src/quote/mod.rs`

**Requirements:**
1. `crates/honkd/src/log.rs`:
   - Add `#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)] pub struct UpstreamPageMeta { #[serde(default)] pub has_more: bool, #[serde(default)] pub before: Option<String>, #[serde(default)] pub total_messages: Option<usize> }`.
   - Embed `#[serde(flatten, default)] pub upstream: UpstreamPageMeta` in `LogHeader`, store `upstream: UpstreamPageMeta` on `SessionLog` (default empty on `create`, add `create_with_meta` or optional param, preserve on `open`, expose `pub fn upstream_meta(&self) -> &UpstreamPageMeta`).
   - Add pure helper functions:
     - `pub fn tail_slice_turn_aligned(entries: &[Entry], limit_blocks: usize) -> (&[Entry], Option<u64>)` — returns `(slice, before_seq)` where `before_seq` is `Some(slice[0].seq)` if `slice` starts after `entries[0]`, else `None`. Walks backwards from end counting distinct `honk_wire::block_key`s until `>= limit_blocks`, then continues backwards to the nearest `BlockKey::User(_)` boundary (capped at `limit_blocks + 200` blocks so pathological turns don't defeat paging).
     - `pub fn page_before_turn_aligned(entries: &[Entry], before_seq: u64, limit_blocks: usize) -> (&[Entry], Option<u64>)` — same logic on the prefix of `entries` with `entry.seq < before_seq`.
   - Add unit tests in `crates/honkd/src/log.rs` covering `LogHeader` round-trip, backward compatibility with old headers, `tail_slice_turn_aligned`, and `page_before_turn_aligned` (including multi-chunk blocks, turn alignment, cap, and reaching start of log).
2. `crates/honkd/src/hub.rs`:
   - Add `pub const INITIAL_EXPORT_MESSAGES: usize = 500;`.
   - Add `pub fn supports_paged_export(&self) -> bool` checking `control_init_result` for `/agentCapabilities/_meta/goose/pagedExport` or `/_meta/goose/pagedExport` `>= 1`.
   - Add `honk_wire::FEATURE_HISTORY_PAGING` to `features` in `handle_initialize`.
   - Add `has_more: bool`, `next_before: Option<String>`, `total_messages: Option<usize>`, `client_prompt_count: Option<usize>` fields + getters on `Export` (including `pub fn upstream_meta(&self) -> crate::log::UpstreamPageMeta`).
   - Add `pub async fn export_page(&self, sid: &str, limit: Option<usize>, before: Option<&str>) -> anyhow::Result<Export>` and `pub async fn export_tail(&self, sid: &str, limit: usize) -> anyhow::Result<Export>` (passes `limit` only if `self.supports_paged_export()`, else full export). Keep `pub async fn export(&self, sid: &str)` calling `export_page(sid, None, None)`.
   - Update `activate_session_inner` to call `hub.export_tail(&sid_str, INITIAL_EXPORT_MESSAGES)`, compute `raw_client_prompts = export_val.client_prompt_count().unwrap_or_else(|| honk_wire::export::client_prompts(&export_val).len())`, and pass `export_val.upstream_meta()` into `create_new_generation_from_export`.
   - Update `turn_text` recovery in `hub.rs` (`~line 1207`) to try `export_tail(&info.session, INITIAL_EXPORT_MESSAGES)` and fall back to full `export(&info.session)` if `turn_text` is `None` and `exp.has_more()`.
3. `crates/honkd/src/session.rs`:
   - Update `create_new_generation_from_export` and `SessionMsg::Rebuilt` to carry `UpstreamPageMeta`.
   - Update `run_reactivation_task`, `start_rebuild`, `rebuild_from_export_sync` to use `export_tail(&sid, crate::hub::INITIAL_EXPORT_MESSAGES)`, `client_prompt_count()`, and `upstream_meta()`.
   - Update `handle_redo` tail check to use `export_tail(&self.sid, 5)`.
   - Update `handle_undo` to use `export_tail(&self.sid, crate::hub::INITIAL_EXPORT_MESSAGES)` and fall back to full `export(&self.sid)` if no kickoff user message is found and `exp.has_more()`.
   - Update `turn_text` recovery (`~line 2836`) to use `export_tail(&sid, crate::hub::INITIAL_EXPORT_MESSAGES)` with fallback to full `export(&sid)` if `text.is_none() && exp.has_more()`.
   - Update ambiguous inflight prompt checks (`~line 1500` and `~line 4001`) to use `export_tail` with `client_prompt_count` offset math, falling back to full `export` only if `n < total_prompts.saturating_sub(tail_prompts.len())`.
4. `crates/honkd/src/quote/turns.rs` & `crates/honkd/src/quote/mod.rs`:
   - Add `pub fn read_with_meta(path: &Path) -> std::io::Result<(Vec<Block>, crate::log::UpstreamPageMeta)>` (keep `read` delegating to it).
   - Add helper `pub fn from_export_value(export_val: &Value, sid: &str) -> Vec<Block>` that converts an export JSON value into `Vec<Block>` via `honk_wire::export::to_updates` + `Builder`.
   - In `quote_inner`: after reading `(mut blocks, mut meta)` from disk, check if `meta.has_more` and `blocks` does not yet satisfy `req.pick` (`Pick::Since`: needs >=1 human prompt; `Pick::Prev`: needs >=2 human prompts; `Pick::Last { n }`: needs >=`n` assistant replies; `Pick::After { id }`: needs block with `id`). While unsatisfied and `meta.has_more`, fetch older pages via `self.export_page(&sid, Some(crate::hub::INITIAL_EXPORT_MESSAGES), meta.before.as_deref())`, prepend their `Block`s (deduplicating by id), and update `meta`.
5. Run `cargo test -p honkd` and commit.

---

### Task 4: `honkd` Tail Replay on `session/load` & `_honk/history/page` RPC

**Files:**
- Modify: `crates/honkd/src/viewer.rs`
- Modify: `crates/honkd/src/session.rs`
- Create: `crates/honkd/tests/history_paging.rs`

**Requirements:**
1. In `crates/honkd/src/session.rs`:
   - Store `tail_blocks: Option<usize>` per viewer (e.g. `pub struct ViewerEntry { pub tx: ViewerTx, pub is_honk_aware: bool, pub tail_blocks: Option<usize> }`, or `(ViewerTx, bool, Option<usize>)`).
   - Add `tail_blocks: Option<usize>` to `SessionMsg::Attach`.
   - Add `SessionMsg::HistoryPage { viewer_id: ViewerId, viewer: ViewerTx, id: Value, before: String, limit_blocks: usize }`.
   - In `SessionMsg::Attach`:
     - On Reset: if `tail_blocks` is `Some(limit)` (`limit > 0`), slice entries with `crate::log::tail_slice_turn_aligned(entries, limit)`. Build `history: Option<honk_wire::HistoryState>`:
       - `before_seq` is `Some(seq)` -> `has_more: true, before: Some(format!("log:{}:{seq}", head.epoch))`
       - else if `self.log.upstream_meta().has_more` -> `has_more: true, before: self.log.upstream_meta().before.as_ref().map(|t| format!("upstream:{}:{t}", head.epoch))`
       - else -> `has_more: false, before: None`
       Include `"history": history` in `_honk/replay_done` params on Reset when `tail_blocks.is_some()` or `has_more` is true.
     - On Delta: do NOT include `"history"` in `_honk/replay_done` (preserves viewer's existing paging state).
   - In `fan_out_reset_and_replay`: build per-viewer replay honoring each viewer's `tail_blocks` (sharing full msgs for non-paging viewers, tail-sliced msgs + `history` for paging viewers).
   - Handle `SessionMsg::HistoryPage`:
     - Parse cursor prefix:
       - `log:<epoch>:<before_seq>`: if `epoch != head.epoch`, reply with `HistoryPageReply { frames: vec![], has_more: false, next_before: None, stale: true }`. Otherwise slice `page_before_turn_aligned(self.log.entries(), before_seq, limit_blocks)`, deserialize frames, compute `next_before` (`log:...`, or `upstream:...` if `has_more_upstream`, else `None`), reply with `HistoryPageReply`.
       - `upstream:<epoch>:<token>`: if `epoch != head.epoch`, reply with `stale: true`. Otherwise spawn a task calling `hub.export_page(&sid, Some(limit_blocks.max(200)), Some(&token))`, convert to frames via `honk_wire::export::to_updates(&exp, &sid)`, compute `next_before = exp.next_before().map(|t| format!("upstream:{epoch}:{t}"))`, and send the JSON-RPC response directly to `viewer`.
       - Invalid cursor format: reply with JSON-RPC `-32602` invalid params.
2. In `crates/honkd/src/viewer.rs`:
   - On `session/load`: extract `tail_blocks = honk_wire::honk_meta(&params).tail_blocks` and pass into `SessionMsg::Attach`.
   - Handle `method == Some(honk_wire::method::HISTORY_PAGE)`: parse `HistoryPageReq`, dispatch `SessionMsg::HistoryPage` via `dispatch_session_msg` (default `limit_blocks` to `200`, clamped to `1..=2000`).
3. Create `crates/honkd/tests/history_paging.rs` testing:
   - Tail replay on `session/load` with `tail_blocks` vs full replay without `tail_blocks`
   - `_honk/history/page` paginating `SessionLog` on unpatched goose
   - `_honk/history/page` seamless transition from `SessionLog` -> upstream goose with `pagedExport: 1` (verifying activation only called tail export, never full export!)
   - Stale epoch cursor returns `stale: true`
   - `/quote` returns full history even when `honkd` activated with tail-only export (`pagedExport: 1`)
4. Run `cargo test -p honkd` and commit.

---

### Task 5: `honk` Client Paging, Prepend, Banner, Scroll-Up / `gg` / `:load-all` / Full `:dump`

**Files:**
- Modify: `crates/honk/src/chat/core.rs`
- Modify: `crates/honk/src/chat/driver.rs`
- Modify: `crates/honk/src/chat/cmd.rs`
- Modify: `crates/honk/src/tui/transcript.rs`
- Modify: `crates/honk/src/tui/app.rs`

**Requirements:**
1. `crates/honk/src/chat/core.rs`:
   - Add `pub const DEFAULT_TAIL_BLOCKS: usize = 200;`.
   - In `attach_params()`: include `"tail_blocks": DEFAULT_TAIL_BLOCKS` under `_meta.honk` (both on initial attach and on reconnect alongside `after`).
2. `crates/honk/src/chat/driver.rs`:
   - Add `HistoryLoadKind` (`Scroll`, `JumpTop`, `LoadAll`).
   - Add `UiCommand` variants:
     - `LoadHistoryPage { before: String, limit_blocks: usize, kind: HistoryLoadKind }`
     - `LoadAllHistory { before: String }`
     - `DumpFullHistory { before: String }`
   - Add `UiEvent` variants:
     - `HistoryState(honk_wire::HistoryState)` (emitted when `_honk/replay_done` contains `params.history`)
     - `HistoryPageLoaded { frames: Vec<Value>, has_more: bool, next_before: Option<String>, stale: bool, kind: HistoryLoadKind }`
     - `HistoryLoadFailed(String)`
     - `DumpFullHistoryReady(Vec<Value>)` (older frames in chronological order for `:dump`)
   - In the driver loop:
     - Handle `UiCommand::LoadHistoryPage`: send `_honk/history/page` RPC, route response to `UiEvent::HistoryPageLoaded` (or `HistoryLoadFailed`).
     - Handle `UiCommand::LoadAllHistory`: loop `_honk/history/page` (`limitBlocks: 500`) until `!has_more || stale`, emitting `UiEvent::HistoryPageLoaded` per page (or batched) so the TUI updates smoothly.
     - Handle `UiCommand::DumpFullHistory`: loop `_honk/history/page` (`limitBlocks: 500`) until `!has_more || stale`, collecting all older pages in chronological order (oldest page first), then emit `UiEvent::DumpFullHistoryReady(all_older_frames)`.
3. `crates/honk/src/tui/transcript.rs`:
   - Add `pub fn prepend_frames(&mut self, frames: &[Value]) -> usize`:
     - Build a temporary `Transcript` (matching `self.color`, `thoughts_expanded`, `tools_expanded`, `json_expanded`), apply each `session/update` frame from `frames`.
     - Filter out any block whose `key` is already in `self.block_indices`.
     - Prepend the new older blocks to `self.blocks`, rebuild `self.block_indices`, invalidate `self.cached_prefix_sums = None`, and return `added_count`.
   - Add `pub fn on_blocks_prepended(&mut self, added_count: usize)` on `Viewport`: if `!self.follow`, `self.top_block = self.top_block.saturating_add(added_count)`.
   - Add `pub fn is_at_top(&self) -> bool` on `Viewport`: `!self.follow && self.top_block == 0 && self.top_row_in_block == 0`.
   - Add unit tests in `crates/honk/src/tui/transcript.rs` for `prepend_frames` (order, dedup, index integrity) and `Viewport::on_blocks_prepended`.
4. `crates/honk/src/tui/app.rs` & `crates/honk/src/chat/cmd.rs`:
   - Track `history_has_more: bool`, `history_before: Option<String>`, `history_loading: bool`, `pending_dump_older_frames: Option<Vec<Value>>` on `App` (reset on `_honk/reset`).
   - Update `UiEvent::HistoryState` handler to set `history_has_more` and `history_before` and clear `history_loading`.
   - Update `UiEvent::HistoryPageLoaded` handler: if `!stale`, call `let added = self.transcript.prepend_frames(&frames); self.viewport.on_blocks_prepended(added);`, update `history_has_more` / `history_before`, clear `history_loading` (unless more `LoadAll` pages follow), and if `kind == HistoryLoadKind::JumpTop` jump to `self.viewport.top(...)`.
   - Render top banner line when `history_has_more` and viewport is at top (or transcript fits on screen):
     - Idle: `─── ↑ older history available (scroll up / gg to load more, :load-all for all) ───`
     - Loading: `─── ⟳ loading older history… ───`
   - Scroll-up auto-load: when `Action::ScrollLines(d)` (`d < 0`), `Action::ScrollHalfPage(-1)`, or `Action::ScrollPage(-1)` leaves viewport at top (`top_block == 0 && top_row_in_block == 0`) and `history_has_more && !history_loading`, dispatch `UiCommand::LoadHistoryPage { before, limit_blocks: 200, kind: HistoryLoadKind::Scroll }`.
   - `Action::ScrollTop` (`gg`): if already at top (`!follow && top_block == 0 && top_row_in_block == 0`) and `history_has_more && !history_loading`, dispatch `UiCommand::LoadHistoryPage { before, limit_blocks: 200, kind: HistoryLoadKind::JumpTop }`. Otherwise call `self.viewport.top(...)`.
   - `:load-all` colon command: if `history_has_more && !history_loading`, dispatch `UiCommand::LoadAllHistory { before }`; else show info notice.
   - `:dump` colon command: if `history_has_more`, dispatch `UiCommand::DumpFullHistory { before }` and set a notice `"Loading full history for :dump…"`; when `UiEvent::DumpFullHistoryReady(older_frames)` arrives, store `pending_dump_older_frames = Some(older_frames)` and set `pending_dump = true`. When dumping in the event loop, if `pending_dump_older_frames` is `Some(frames)`, build a temporary `Transcript` from `frames` (filtering out blocks already in `app.transcript`), concatenate `older.to_markdown()` + `app.transcript.to_markdown()`, and open pager!
   - Update `/help` in `crates/honk/src/chat/cmd.rs` to mention `:load-all` if colon commands are listed.
   - Add unit tests in `crates/honk/src/tui/app.rs` for banner rendering, scroll-up auto-load, `gg` at top, `:load-all`, `:dump` with `history_has_more`, and `zU`/`zC` loaded-window behavior.
5. Run `cargo test -p honk` and commit.

---

### Task 6: Full Verification, Reviews, and PR

1. Run `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings`.
2. Dispatch `code-reviewer` (`source: "code-reviewer"`) and `adversarial-reviewer` (`source: "adversarial-reviewer"`) over `origin/main...HEAD`.
3. Fix any issues raised, re-verify, and open PR on `johnnymo87/honk`.
