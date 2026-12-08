# `dte-bybit` — Bybit v5 market-data adapter (PR №3a)

One [`BybitFeed`] = **one symbol** over one WS connection
(`orderbook.50.{sym}` + `publicTrade.{sym}` + `tickers.{sym}`), mapped to
venue-agnostic `FeedItem`s (`dte-venue`) carrying `FeedEvent`s
(`dte-core`). Contract: `docs/bybit_adapter_design.md` (B1–B5),
`docs/venue.md` §5–8.

```
BybitFeed::connect(BybitConfig::new(SymbolId(1), "BTCUSDT", /*testnet=*/ true))?
loop { if let Some(item) = feed.poll() { … } }     // never blocks
```

Endpoints: testnet `wss://stream-testnet.bybit.com/v5/public/linear` +
`https://api-testnet.bybit.com`; production `wss://stream.bybit.com/v5/public/linear`
+ `https://api.bybit.com`. TLS via tungstenite/ureq **native-tls**
(schannel on Windows; certificate validation on by default).

## Configuration (`BybitConfig`)

| field | default | meaning |
|---|---|---|
| `symbol` | — | our registry id, carried by `FeedItem::Gap` |
| `ws_symbol` | — | venue symbol (`"BTCUSDT"`) |
| `testnet` | — | endpoint selector |
| `depth` | 50 | only 50 accepted in v1 (`orderbook.50` semantics) |
| `ws_queue_capacity` | 4096 | bounded `sync_channel` between reader and `poll()` |
| `buffer_capacity` | 8192 | Buffering-phase delta buffer (see Sync) |
| `ping_interval` | 20 s | application `{"op":"ping"}` cadence |
| `silence_timeout` | 30 s | no inbound frame → disconnect |
| `backoff_initial` / `backoff_cap` | 1 s / 60 s | reconnect backoff (deterministic ±10 % jitter) |
| `gap_resync_threshold` | 16 | Live u-window above which REST recovery triggers |
| `corpus_dir` / `corpus_max` | off / 200 | raw-frame dump for the fuzz corpus (B5) |
| `ws_url_override` | off | test hook (plain `ws://` local server) |

## State machine (per connection)

```text
 Disconnected ──connect──▶ Connecting ──subscribe──▶ Buffering
      ▲                                                   │
      │                                    WS snapshot (type:"snapshot")
      │                                    = PRIMARY sync path
      │                                                   ▼
      │                                                Syncing ── replay buffered u>snapshot.u ──▶ Live
      ▲                                                                                           │
      └── silence/pong timeout, io error, server close, throttled queue death ◀── (backoff) ◀─────┘
```

* **Buffering**: deltas arriving before the snapshot are kept in the
  bounded sync-buffer (order preserved). Overflow = data-quality counter
  `sync_buffer_overflows` + **loud restart** (re-subscribe → fresh
  snapshot). Never a silent drop.
* **Syncing**: emit `FeedEvent::BookLarge` with `SnapshotKind::Replace`
  carrying all snapshot levels, then replay buffered deltas with
  `u > snapshot.u` in arrival order. Deltas with `u ≤ snapshot.u` are
  dropped **with** `stale_buffered_deltas`. If the first replayed
  `u > snapshot.u + 1`, a `FeedItem::Gap` is emitted **before** those
  deltas → **Live**.
* **Live**: `u` must equal `last_u + 1`.
  * `u > last_u + 1` → `Gap{from_seq: last_u + 1, to_seq: u - 1}`
    (covered-range semantics per `venue/feed.rs`: missing = `[from, to]`
    inclusive, next seen = `to + 1`), delta still applied (Bybit L2 sizes
    are absolute — the book stays convergent). Counter `gaps_emitted`.
  * Gap window > `gap_resync_threshold` → additionally **REST recovery**:
    `GET /v5/market/orderbook?category=linear&symbol=X&limit=200`
    (`SnapshotSource` trait — `RestSnapshot` prod, mocks in tests) →
    emit `BookLarge(Replace)`, resync `last_u` (never rewind). Counters
    `rest_resyncs` / `rest_fetch_failures`; deltas covered by the fresh
    snapshot drop with `post_resync_stale_drops`.
  * `u ≤ last_u` → drop, counter `non_monotonic_u`.
  * `u == 1` → Bybit forced snapshot → restart the sync cycle
    (`forced_resyncs`, re-subscribe).

**Documented deviation from the B2 prose**: the design doc says a
parallel REST snapshot is fetched at startup. Wire reality (B5 corpus):
for `orderbook.50` the **first WS message after subscribe is
`type:"snapshot"`** — that frame is the PRIMARY sync path; the REST
snapshot is the FALLBACK/recovery path used for oversized Live gaps.
Both produce the same `BookLarge(Replace)`.

**Sequence anchoring** (wire reality): some WS orderbook snapshots carry
**no `u`/`seq` at all** (testnet corpus, `fuzz/corpus/`). Such a Replace
carries `seq = 0` / `cross_seq = 0` by contract, and the sequence
**anchors on the first delta** after it — no synthetic Gap marker is
emitted for that anchor step (`seq_unknown` in the session).

### Gap `from_seq` convention

`FeedItem::Gap` follows `venue/feed.rs` / `recfmt` wire semantics:
`from_seq` is the **first missing** sequence (= last seen + 1), `to_seq`
the last missing, next seen = `to_seq + 1`. (The task prose wrote
`from: snapshot.u` / `from_seq: last_u`; that is off-by-one against the
trait contract — the trait wins; see `tests/sync_state.rs`.)

## Wire mapping (B1)

| Bybit field | ours | notes |
|---|---|---|
| orderbook `u` | `BookDelta.seq` / `BookBatch.seq` | monotonicity enforced on-read |
| orderbook `seq` | `cross_seq` | cross-stream sequence |
| orderbook `cts` | `ts.exchange_ms` | matching engine; absent on some snapshots → `ts` |
| orderbook `ts` | `ts.push_ms` | feed publication |
| `data.u`, `data.seq` | same as above | **wire reality**: on the WS linear channel `u`/`seq` ride *inside* `data` (docs prose shows top level — both accepted) |
| publicTrade entry `T` | `Trade.ts.exchange_ms` | trade time, correlates with `cts` |
| publicTrade message `ts` | `Trade.ts.push_ms` | |
| publicTrade `i` | `Trade.trade_id` | decimal strings parse to u64; **UUID strings** (real linear shape) are FNV-1a 64-hashed deterministically |
| publicTrade `S` | `Trade.aggressor` | `Buy`/`Sell` |
| tickers `fundingRate` | `FundingSample.rate_e9` | exact decimal × 1e9 (`"0.00007357"` → 73 570); emitted **only when the field is present** (Bybit sends it rarely) |
| tickers `markPrice` + `indexPrice` | `RefPrice.mark_raw` / `index_raw` | both-or-none (1e-4 raw units); one-sided pushes are counted, never fabricated |
| tickers `nextFundingTime`, `cs` | — | no representable field; `cs` is informational |

Prices/quantities are decimal **strings** parsed by
`Price`/`Qty::from_decimal` (exact integer math, excess precision =
error). JSON numbers for prices/sizes are rejected (f64 conversion would
break replay determinism).

### Book event sizing rule (1 WS message = 1 FeedEvent)

* ≤ 16 updates (`MAX_UPDATES_PER_EVENT`) → inline `FeedEvent::Book` (hot
  path, heap-free).
* 17+ updates (Bybit L50 bursts reach 50+50) → **one**
  `FeedEvent::BookLarge(Box<BookBatch>)` with all updates,
  `snapshot = None`. Splitting into inline events would lose the 1:1
  message↔event mapping; the boxed slow path exists for exactly this.
* Snapshots (WS or REST) → always `BookLarge` with `SnapshotKind::Replace`
  (`recfmt` refuses Replace on inline events).

## Timestamps (B3)

`ts_local` = **`MonotonicNs`** (`dte_venue::timesync`): unix anchor taken
once, then `anchor + Instant::elapsed` — NTP steps never distort latency
deltas. Captured **immediately after the socket read, before any JSON
parsing** (stamp-then-parse; structurally enforced — the read seam
returns `(Message, i64)` and parsing takes the stamp as a plain
argument). This is the only clock allowed for `local_ns`.

## Threading, backpressure with liveness («Поток исполнения» + review addendum)

One reader thread per feed. The queue is **bounded**
(`std::sync::mpsc::sync_channel(4096)` — `channel()` is never used).
Each reader cycle is ≤ 250 ms wide (the socket read timeout doubles as
the idle tick):

1. **Liveness** — if the ping interval elapsed, write `{"op":"ping"}`;
   WS-level Ping frames are auto-answered by tungstenite (queued Pong,
   flushed by the next write / `flush()`).
2. **Queue full?** (`in_flight >= ws_queue_capacity`) → **skip the read
   entirely this cycle**: unread frames stay in the kernel socket buffer,
   the TCP receive window closes, Bybit is throttled — data-preserving
   backpressure at the venue's own socket. Liveness writes from (1) still
   flow every cycle, so the venue never sees us dead. The silence timer
   is refreshed on full cycles (data demonstrably *is* arriving — it is
   just queued in the kernel) and the pong-pending rule is suppressed
   (`SilenceWatch::check_throttled`): an unread pong is expected here,
   not evidence of death. Connection death in this mode surfaces through
   write failures or when the queue drains and normal checks resume.
3. **Queue not full** → blocking `ws.read()` (≤250 ms; `WouldBlock` /
   `TimedOut` = idle tick, not failure) → stamp `local_ns` → parse →
   map → `send()` (now only ever briefly parks on the in-flight race
   window).

Net: **zero internal drops** (counter `internal_drops` must stay 0 —
enforced by tests), TCP throttling upstream, ping/pong liveness during
sustained backpressure. Enforced end-to-end offline by
`tests/local_ws_reader.rs::backpressure_full_queue_no_drops_liveness`
(flood → ≥20 skip-read cycles with a stalled consumer → assert (i) no
events dropped, (ii) ping writes continued, (iii) everything delivered
in order after the drain).

Reconnect: exponential backoff `initial × 2^n`, capped, ±10 % jitter
from a **seeded xorshift** (constant + attempt — deterministic, so a
recorded session replays the same reconnect schedule). First successful
connect emits nothing special; every **re**connect emits
`FeedItem::Reconnected{needs_snapshot: true}` and a full sync cycle.
Session tear-downs (io error, server close, silence/pong timeout) emit
`Disconnected{ConnectionLost}` with the exact cause in the counters
(`silence_disconnects`, `transport_disconnects`).

`poll()` = non-blocking `try_recv`; `None` **strictly** means "queue
drained" — control plane rides `FeedItem` variants, never `None`.
`Drop` sets the shutdown flag (checked every cycle ≤ 250 ms) and joins
with a bounded 2 s wait before detaching.

## Errors (never silent, never panic)

* Malformed JSON / schema violations → `malformed_messages` counter +
  skip (a partially-valid orderbook message is refused whole — a
  half-applied delta would corrupt the book; the resulting gap is
  recovered by the gap policy).
* Unorderable delta (no `u`) → refused whole (`MissingField("u")`).
* REST failures → `rest_fetch_failures` (gap marker stays; throttling
  surfaces as `SnapshotError::Throttled`).
* Zero `unwrap()`/`expect()` on any parsing path — enforced by review +
  `tests/fuzz_deterministic.rs` (bounded deterministic campaign, ~18k
  seeded inputs: byte mutations of real fixtures, fully random bytes,
  semantic attacks) and by `crates/bybit/fuzz` (`cargo +nightly fuzz run
  bybit_parse -s none`, corpus = REAL dumped testnet messages).

## Fuzz corpus (B5)

`crates/bybit/fuzz/corpus/*.json` — raw WS frames + one raw REST body,
dumped by:

```bash
cargo test -p dte-bybit --test live_testnet dump_corpus -- --ignored --nocapture
# DTE_CORPUS_MAX=200 (default) caps the session; testnet only, ≤90 s.
```

The corpus seeds the fuzz target (see `fuzz/README.md`) and doubles as
the wire-shape ground truth (this README's "wire reality" notes come
from it).

## Tests & gates

| gate (3a) | where |
|---|---|
| B1 mapping u/seq/cts/ts | `tests/parser_known_answer.rs` (snapshot, delta, trade, ticker/funding, burst) + `tests/wire_shapes.rs` (real corpus shapes) |
| B2 state machine | `tests/sync_state.rs` (`sync_race_snapshot_dominates`, `sync_gap_marker_when_window_missed`, `forced_resync_on_u_one_delta`, overflow restart) |
| REST+WS race / gap policy | `tests/sync_state.rs` (`live_gap_small_window_marker_only`, `live_gap_big_window_triggers_rest_fallback`, `rest_failure_keeps_gap_marker_and_continues`) |
| B3 stamps | `crates/venue` `MonotonicNs` unit tests + stamp-then-parse asserted in `tests/local_ws_reader.rs` |
| B4 ping/silence/backoff | `src/state.rs` unit tests + `reader_end_to_end_local_server` (WS Ping→Pong, op ping→pong, close→Disconnected) |
| backpressure w/ liveness | `tests/local_ws_reader.rs::backpressure_full_queue_no_drops_liveness` + `tests/queue_backpressure.rs` |
| zero-panic parser | `tests/fuzz_deterministic.rs` + `tests/wire_shapes.rs` |
| live testnet e2e | `tests/live_testnet.rs` (#[ignore], see below) |
| parser budget | `benches/parse_map.rs` — measured ~8 µs per 30-update delta (budget ≤ 250 µs) |

Offline suite: `cargo test -p dte-bybit` (seconds-fast; the local-WS
backpressure test takes ~10 s by design).

### Live/ignored tests (network; run manually)

```bash
# e2e: two feeds (BTCUSDT+ETHUSDT), ≤112 s, structural + combined-flow gates
cargo test -p dte-bybit --test live_testnet live_testnet_stream -- --ignored --nocapture

# corpus dump: raw frames + REST body into fuzz/corpus/ (cap via DTE_CORPUS_MAX)
DTE_CORPUS_MAX=200 cargo test -p dte-bybit --test live_testnet dump_corpus -- --ignored --nocapture
```

Observed on testnet (2026-12-08): both feeds reach `Live`, snapshots
Replace with 100 levels, 0 malformed / 0 gaps / 0 non-monotonic over
~2 min; orderbook event rate is desert-dependent (BTCUSDT ranged 0.5–7
events/s across runs) — hence the two-feed combined gate.

## Bench

```bash
cargo bench -p dte-bybit --bench=parse_map
```

`parse_and_map_delta30` ≈ **8 µs** (budget ≤ 250 µs),
`parse_and_map_snapshot100` ≈ 24 µs, `parse_only_delta30` ≈ 8 µs.
