# `dte-okx` — OKX v5 market-data adapter (PR 3b)

One [`OkxFeed`] = **one instrument** over one WS connection
(`books` + `trades` + `funding-rate` channels), mapped to
venue-agnostic `FeedItem`s (`dte-venue`) carrying `FeedEvent`s
(`dte-core`). This is the **SECOND venue** (cross-venue reference
price, `HTF_PLAN` I.2) and the multi-venue proof: the crate MIRRORS the
bybit adapter (PR 3a, `docs/bybit_adapter_design.md`) — same state
machine, `MonotonicNs` stamps, backpressure-with-liveness reader,
corpus, zero-panic parsing — with **zero changes** to
core/recfmt/replay. The only additive change outside this crate is
`crates/venue/src/reference.rs` (the reference-price combiner).

```
OkxFeed::connect(OkxConfig::new(SymbolId(2), "BTCUSDT-SWAP"))?
loop { if let Some(item) = feed.poll() { … } }     // never blocks
```

## Wire-reality deviations from the PR 3b task prose (all docs-verified)

The task prose predates the current OKX v5 docs. Everything below was
verified against `https://www.okx.com/docs-v5/en/` (extracted
2026-12-08) and then against **live production-public data** (see
«Live run» below):

| task prose said | wire/docs reality (implemented) |
|---|---|
| `books500` channel | **does not exist**. The snapshot+incremental channel with `action`/`seqId`/`checksum` semantics is **`books`** (400 depth levels, initial full snapshot + 100 ms aggregated updates). `books50-l2-tbt` is VIP4-gated (error 64003). The channel is a config knob (`book_channel`). |
| levels are `["sz","px","liqOrders","numOrders"]` — **size first** | **price FIRST, size SECOND**: `["8476.98","415","0","13"]` — docs: "8476.98 is the depth price, 415 is the quantity". The known-answer tests pin exact raw values (price `84_769_800`, size `415_000_000`) so a swapped mapping fails loudly; the live test additionally asserts `best_bid < best_ask` after applying. `liqOrders` (pos 2) is deprecated, always `"0"`. |
| `seqId` must be `last + 1`; `seqId > last+1` → gap | The docs' continuity contract is **`prevSeqId` chaining** — their own example labels `prevSeqId=10, seqId=15` a *normal* update (jumps are NOT gaps). Implemented: `prevSeqId == last` → apply (incl. jumps); `prevSeqId > last` → `Gap{last+1, seqId-1}` + apply; `prevSeqId < last` → stale drop; maintenance reset (docs exception 2: `prev==last, seqId<prev`) → rebase marker `Gap{0, seqId-1}` + re-anchor. `prevSeqId` absent → fallback to the task's plain `seqId+1` rule. |
| checksum mismatch → resubscribe; "XOR of digit strings" | The checksum is **CRC-32 (signed i32)** over the merged-book top-25 (`px:sz` tokens, bid_i/ask_i interleaved) — and OKX has **deprecated** it: the field rides the push **fixed at 0**. Implemented exactly per the docs recipe (`parse::books_checksum`, known-answer tests compute the expected value in-test) and wired to a session-local merged book: `checksum == 0` → skipped + counted (`checksums_skipped_zero`); nonzero verified → `checksums_verified`; mismatch → `checksum_failures` + **re-subscribe** (docs recipe) — never silent. |
| fundingRate decimal × 1e9 exact | OKX ships **up to 16 fractional digits** (`"0.0001875391284828"` in the docs example) — it cannot fit the core 1e-9 contract exactly. Implemented: deterministic **truncation toward zero** at 1e-9 (integer math, replay-safe; `"0.0001875391284828"` → `187_539`, `"0.0001"` → `100_000`). Empty `""` → counted no-op (`funding_empty`). |
| endpoint `wss://ws.okx.com:8443/...` | OKX retires port 8443 (live `event:"notice"`, code 64010). `WS_PROD = wss://ws.okx.com/ws/v5/public` (TLS 443), the current docs' canonical URL. |

No-testnet note: OKX public market data has no testnet — production
public is open read-only data. Demo/simulated trading endpoints
(`wspap.okx.com`, `x-simulated-trading`) are account-scoped and
irrelevant for public reads.

## Configuration (`OkxConfig`)

| field | default | meaning |
|---|---|---|
| `symbol` | — | our registry id, carried by `FeedItem::Gap` |
| `ws_inst_id` | — | venue instrument (`"BTCUSDT-SWAP"`) |
| `book_channel` | `"books"` | depth channel (see deviations table) |
| `ws_queue_capacity` | 4096 | bounded `sync_channel` between reader and `poll()` |
| `buffer_capacity` | 8192 | Buffering-phase update buffer (see Sync) |
| `ping_interval` | 20 s | application `{"op":"ping"}` cadence |
| `silence_timeout` | 30 s | no inbound frame → disconnect (OKX idles at ~30 s) |
| `backoff_initial` / `backoff_cap` | 1 s / 60 s | reconnect backoff (deterministic ±10 % jitter) |
| `checksum_levels` | 25 | docs checksum coverage (top-25 merged book) |
| `max_resubscribe_strikes` | 3 | re-subscribes without a fresh snapshot → full reconnect |
| `corpus_dir` / `corpus_max` | off / 200 | raw-frame dump for the fuzz corpus |
| `ws_url_override` | off | test hook (plain `ws://` local server) |

## State machine (per connection)

```text
 Disconnected ──connect──▶ Connecting ──subscribe ack──▶ Buffering
      ▲                                                     │
      │                              first books push (action:"snapshot")
      │                              = the sync path, EXPLICIT      ▼
      │                                                          Syncing ── replay buffered updates ──▶ Live
      ▲                                                                                                │
      └── silence/pong timeout, io error, OKX error event, strike exhaustion ◀── (backoff) ◀────────────┘
```

* **Buffering is brief on OKX** (the server pushes the snapshot itself —
  no REST race), but the state + bounded buffer are KEPT for the
  connect-race window (channel fan-out order is not contractually
  snapshot-first). Overflow = counter + loud re-subscribe (strikes ≥ 3
  → full reconnect).
* **Syncing**: emit `BookLarge(Replace)` with ALL levels, then replay
  buffered updates in arrival order (gap markers for covered windows,
  counted drops for stale ones).
* **Live**: gap policy per the deviations table; `action:"snapshot"`
  mid-Live → full Replace + resync (e.g. after our own re-subscribe).

## Wire mapping

| OKX field | ours | notes |
|---|---|---|
| books `seqId` | `BookDelta.seq` / `BookBatch.seq` | per-instrument monotonic |
| books `prevSeqId` | (continuity check) | docs anchor; `-1` on snapshots |
| books `checksum` | checksum policy | deprecated by OKX (fixed 0) — see above |
| books `ts` | `ts.exchange_ms` AND `ts.push_ms` | one timestamp (book-generation), documented |
| books level `[px, sz, liq, num]` | `BookUpdate::Set(qty)` | **px FIRST** (trap pinned by tests); `sz=="0"` → `Set(Qty::ZERO)` delete; absolute sizes |
| books `action` | snapshot vs update | OKX states it EXPLICITLY |
| — | `cross_seq = 0` | **OKX has no cross-stream sequence** (documented) |
| books empty `asks:[] bids:[]` push | counted keepalive | docs ~60 s idle shape, `seqId == prevSeqId`; no book event |
| trades entry `tradeId` | `Trade.trade_id` | numeric string → u64 (strict; drift = `BadField`) |
| trades `side` | `Trade.aggressor` | `"buy"`/`"sell"` = **taker** side → `Aggressor::Buy/Sell` |
| trades `ts` | `exchange_ms` AND `push_ms` | one timestamp (filled time), documented |
| funding `fundingRate` | `FundingSample.rate_e9` | decimal × 1e9, deterministic truncation (see deviations) |
| funding `ts` | `exchange_ms` AND `push_ms` | |
| funding `fundingTime`, `nextFundingRate`, … | — | no representable field; informational |
| `event:"notice"` | `ParsedMessage::Notice` | counted (`notice_events`), never an error |
| `event:"error"` | `ParsedMessage::ErrorEvent` | counted + session teardown → reconnect |

Prices/quantities are decimal **strings** parsed by
`Price`/`Qty::from_decimal` (exact integer math, excess precision =
error). JSON numbers for prices/sizes are rejected (f64 conversion
would break replay determinism).

### Book event sizing rule (1 WS message = 1 FeedEvent)

* ≤ 16 updates → inline `FeedEvent::Book` (hot path, heap-free);
* 17+ updates → **one** `FeedEvent::BookLarge(Box<BookBatch>)`;
* snapshots → always `BookLarge` with `SnapshotKind::Replace`.
  Live corpus note: 100 ms aggregated updates are usually BIG — the
  dumped corpus has updates of up to **436 levels** in one push, so the
  boxed path is the norm for `books`, not the exception.

## Timestamps

`ts_local` = **`MonotonicNs`** (unix anchor once, then
`anchor + Instant::elapsed` — NTP steps never distort latency deltas),
captured **immediately after the socket read, before any JSON parsing**
(stamp-then-parse; structurally enforced — the reader stamps the
`Message` before decode). This is the only clock allowed for
`local_ns`.

## Threading, backpressure with liveness

Identical to the bybit adapter (PR 3a README): one reader thread, one
**bounded** `sync_channel(4096)` (`channel()` is never used). Each
cycle ≤ 250 ms (the socket read timeout doubles as the idle tick):

1. **Liveness** — due `{"op":"ping"}` goes out; tungstenite
   auto-answers OKX's WS-level Ping frames (docs: server pings every
   20 s, expects a Pong frame within 60 s) and the reader flushes the
   queued Pong.
2. **Queue full?** → **skip the read entirely this cycle**: frames stay
   in the kernel socket buffer, the TCP receive window closes, OKX is
   throttled — data-preserving backpressure at the venue's own socket.
   Liveness writes still flow every cycle. The silence timer refreshes
   on full cycles and the pong-pending rule is suppressed
   (`SilenceWatch::check_throttled`).
3. **Queue not full** → blocking `ws.read()` (≤250 ms) → stamp →
   parse → map → `send()`.

Net: **zero internal drops** (`internal_drops` must stay 0 — enforced
by tests), TCP throttling upstream, ping/pong liveness during sustained
backpressure. Enforced end-to-end offline by
`tests/local_ws_reader.rs::backpressure_full_queue_no_drops_liveness`
(flood → ≥ 20 skip-read cycles with a stalled consumer → assert (i) no
drops, (ii) pings continued, (iii) ordered delivery after drain).

Reconnect: exponential backoff `initial × 2^n`, capped, ±10 % jitter
from a seeded xorshift (deterministic — a recorded session replays the
same schedule). Every **re**connect emits
`Reconnected{needs_snapshot: true}` and a full sync cycle.
`poll()` = non-blocking `try_recv`; `None` **strictly** means "queue
drained". `Drop` = shutdown flag + bounded 2 s join.

## Reference price (`dte_venue::reference`)

PR 3b's additive venue module (gate «reference price доступен»):
`ReferencePrice::update(venue, (bid, qty), (ask, qty), local_ns)` +
`reference_mid(local_now_ns, stale_after_ns)` — equal-weight integer
mean of the venue mids, `None` unless BOTH venues are fresh (no
partial averaging; any stale venue invalidates the whole reference).
Downstream inverse-variance weighting is Part II by design; the module
docs record that. Usage is exercised in
`tests/sync_state.rs::reference_price_seam_from_okx_top_of_book` (OKX
top-of-book → combiner) and live (`tests/live_okx.rs` feeds the
combiner from the applied book).

## Errors (never silent, never panic)

* Malformed JSON / schema drift → `malformed_messages` + skip (a
  partially-valid books message is refused whole).
* Zero `unwrap()`/`expect()` on any parsing path — enforced by
  `tests/fuzz_deterministic.rs` (~18k seeded inputs per run) and the
  cargo-fuzz scaffold (`fuzz/`, corpus = REAL production frames).

## Fuzz corpus

`crates/okx/fuzz/corpus/*.json` — raw WS frames dumped from the LIVE
production-public feed:

```bash
DTE_CORPUS_MAX=200 cargo test -p dte-okx --test live_okx dump_corpus -- --ignored --nocapture
```

Corpus composition (2026-12-08 run): 1 books snapshot (800 levels =
400 bids + 400 asks), 30 books updates (8–436 levels each), 164
trades, 1 funding-rate, 3 subscribe acks — 200 files, **100 % parse
clean** (`tests/real_corpus.rs`).

## Tests & gates

| gate (3b) | where |
|---|---|
| OKX↔FeedItem mapping (incl. **px-first trap**) | `tests/parser_known_answer.rs` (snapshot, update+delete, burst, trade, funding, keepalive) |
| snapshot-explicit state machine | `tests/sync_state.rs` + `src/session.rs` unit tests (replay order, stale drops, overflow restart, re-subscribe strikes) |
| seqId/prevSeqId gap discipline | `session.rs` tests (`docs_normal_jump_is_not_a_gap`, `missing_messages_declare_gap_then_converge`, `maintenance_reset_rebase_marker_and_reanchor`, `fallback_rule_when_prevseqid_absent`) + `parser_known_answer::known_answer_seq_gap_marker_then_converge` |
| checksum policy | `parser_known_answer::checksum_crafts_fixture_and_computes_expected_in_test` (expected computed in-test per the docs recipe; CRC-32 pinned against the published check value `0xCBF43926`) + session mismatch → Resubscribe tests |
| docs-verbatim wire shapes | `tests/wire_shapes.rs` |
| MonotonicNs stamps | `crates/venue` unit tests + stamp-then-parse asserted in `tests/local_ws_reader.rs` |
| ping/silence/backoff | `src/state.rs` unit tests + `reader_end_to_end_local_server` (WS Ping→Pong frame, op ping→pong, close→Disconnected) |
| backpressure w/ liveness | `tests/local_ws_reader.rs::backpressure_full_queue_no_drops_liveness` + `tests/queue_backpressure.rs` |
| zero-panic parser | `tests/fuzz_deterministic.rs` + `tests/real_corpus.rs` + `fuzz/` scaffold |
| **reference price available** | `crates/venue/src/reference.rs` unit tests + `sync_state::reference_price_seam_from_okx_top_of_book` |
| live prod e2e | `tests/live_okx.rs` (#[ignore], below) |
| parser budget | `benches/parse_map.rs` — measured **~23 µs** per 30-level books update (budget ≤ 250 µs) |

Offline suite: `cargo test -p dte-okx` (61 tests, seconds-fast; the
local-WS backpressure test takes ~10 s by design).

### Live/ignored tests (network; run manually)

```bash
# e2e: BTC-USDT-SWAP prod public, ≤112 s, structural + flow gates
cargo test -p dte-okx --test live_okx live_okx_stream -- --ignored --nocapture

# corpus dump: raw frames into fuzz/corpus/ (cap via DTE_CORPUS_MAX)
DTE_CORPUS_MAX=200 cargo test -p dte-okx --test live_okx dump_corpus -- --ignored --nocapture
```

Observed live (2026-12-08, `wss://ws.okx.com/ws/v5/public`):
reached `Live` in ~11 s — 100 book events, 164 trades, 1 funding
sample, 0 malformed, 0 gaps, 0 non-monotonic, 0 reconnects, all 100
book pushes carried the deprecated `checksum: 0` (skipped + counted).
Live log line (see «Live run» in the PR report for the full numbers).
