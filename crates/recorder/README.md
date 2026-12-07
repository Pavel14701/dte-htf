# dte-recorder — zero-loss market-data recorder (PR 2a)

Implementation of `docs/recorder_design.md` (wire decisions D1–D6,
recorder decisions R1–R8). **Wire bytes come exclusively from
`dte-recfmt`** — this crate owns policy (when to rotate, what to count),
never byte layout. `crates/replay` (PR 2b) owns validation on read.

## API overview

```rust
use dte_recorder::{Recorder, RecorderConfig, RecordInfo, RecorderQuality, RecorderStats};

let mut rec = Recorder::open(RecorderConfig::new(data_dir))?;   // runs crash recovery first
let info: RecordInfo = rec.record(&feed_item, now_unix_ns)?;    // Market / Gap / control items
let info = rec.record_backpressure(dropped, from_seq, to_seq, now_unix_ns)?; // R2
rec.flush()?;                                                   // chunk seal + BufWriter -> OS, no fsync
let quality: &RecorderQuality = rec.quality();
let stats: RecorderStats = rec.close()?;                        // fsync data + .idx
```

* `RecorderConfig::new(data_dir)` — production defaults: rotation 512 MB /
  1 h (`DEFAULT_MAX_FILE_BYTES`, `DEFAULT_MAX_FILE_DURATION_NS`), chunks of
  65 536 events, `.idx` stride = `recfmt::IDX_EVERY` (1024). All fields are
  public; tests use struct-literal overrides with tiny thresholds (R8).
  `open` validates loudly: `idx_every != IDX_EVERY`, zero/negative
  thresholds, `chunk_events` outside `1..=u32::MAX` are hard errors.
* `RecordInfo { file_seq, chunk_index, chunk_event_index, file_offset }` —
  per-event lineage (gate 15). `file_offset` counts from file start
  **including** the 24-byte `FileHeader` — the same coordinate system as
  `IdxEntry::file_offset`. Control-plane items write no record and return
  the *next write position*.
* `RecorderStats { quality, files, data_dir }` — final counters plus the
  archive ledger; `RecordInfo::file_seq` indexes into `files`.

## FeedItem → wire mapping

| `FeedItem` | wire record | notes |
|---|---|---|
| `Market(FeedEvent::Book)` | `WireEvent::Book` | inline hot path, zero-alloc |
| `Market(FeedEvent::BookLarge)` | `WireEvent::BookLarge` | `large_batch` flag (D3); costs only the boxed-batch construction clone (1..=3 allocs) |
| `Market(Trade/RefPrice/Funding)` | matching wire kind | seq-free on the wire |
| `Gap { symbol, from_seq, to_seq }` | `WireEvent::Gap { from_seq, to_seq }` | **exactly 1:1** (D6/gate 6). `symbol` must match the recorder's config symbol (loud error otherwise) — v0 is one archive per symbol |
| `Disconnected` / `Reconnected` / `Throttled` | **no wire record** | counters in `RecorderQuality` only — see below |
| `record_backpressure(...)` | `WireEvent::Backpressure { dropped_count, from_seq, to_seq }` | R2: "we dropped" ≠ venue Gap |

**Control-plane decision (v0):** `Disconnected`/`Reconnected`/`Throttled`
are recorded as `disconnects_seen`/`reconnects_seen`/`throttled_seen`
counters only. Rationale: sequence continuity is enforced on read by the
replay validator (gates 9/13 in PR 2b), so a connectivity blip needs no
wire record; writing one would fabricate seq-free noise in the stream.
The synchronous v0 recorder never drops internally; `record_backpressure`
exists for the runtime feed loop to report **its own** drops explicitly —
no silent holes of our production (R2). Gap and Backpressure markers carry
the caller's `now_unix_ns` as detection time (ms in `exchange_ms`/`push_ms`,
full ns in `local_ns`); `FeedItem`s carry no venue timestamps for them.

## Dedup (R1): on-read, never on-write

The recorder writes duplicates **as-is** (zero-loss on restart/replay) and
only counts them: a running tracker holds the last written seq; `Book` /
`BookLarge` events equal to it bump `duplicates_seen`. Gap/Backpressure
markers advance the tracker via `to_seq` **without** counting — the first
book event equal to a gap marker's `to_seq` is legitimately new. Real
dedup (10⁵ duplicates → 0 double-apply) is the replay validator's gate 8.

## File naming, rotation, chunking, `.idx`

```
{symbol:0>6}_{first_seq:0>20}_{created_unix_ms:0>19}.dte
{same base}.idx                       <- sidecar, `.dte` replaced by `.idx`
```

Every component is fixed-width zero-padded decimal, so **lexicographic
order == temporal order** (R7) — validators chain across file boundaries
by sorting names. Data files are created **lazily on their first record**
so the name carries that record's `first_seq`; the `.idx` sidecar is
written (and fsync'ed) at rotation and at close.

* Rotation (R3/R4): fires **after an event**, never mid-event, on size or
  age — whichever first. Age is measured from the file's first record's
  `now_unix_ns` (= `FileHeader.created_unix_ns`).
* Chunking (R5): exactly `chunk_events` per chunk; the **last** chunk of a
  file may be smaller. `ChunkHeader.event_count` is always exact;
  `crc32` covers the exact payload bytes written; `first_seq`/`last_seq`
  are the seq range observed in the chunk (a seq-free record — trade /
  ref / funding — inherits the stream position).
* `.idx` (D5): one `IdxEntry` per `IDX_EVERY`-event block, for the event
  that **starts** each block (`file_offset` is FileHeader-inclusive).
  Entries buffer in memory and flush at rotation/close; entry count is
  `ceil(events / 1024)`.

## I/O policy

`BufWriter` (64 KiB) per file; **no fsync per event**. Durability points:
rotation (data file fsync'ed **before** the next file can exist — this is
the ordering crash recovery relies on) and `close`. `flush()` only moves
bytes to the OS (useful to inspect a live file). Dropping a `Recorder`
without `close()` discards the buffered tail — exactly the situation
crash recovery is designed to clean up; always `close()`.

The event path is **zero-alloc in steady state**: one reusable chunk
buffer, one reusable `.idx` entry buffer, counters only. A `BookLarge`
record costs the boxed batch construction clone (1..=3 allocs), same
policy as `dte-core` (construction 1..=3, apply/write 0) — proven by
`tests/zero_alloc.rs` with the counting allocator, including CRC'd chunk
flushes inside the measured window.

## Crash recovery (R6) — run by `Recorder::open`

1. Scan `data_dir` for `*.dte`, sorted by name (lexicographic == temporal).
2. All files **but the last** are trusted (each was fsync'ed whole before
   the next file was created) and only spot-verified by a cheap chunk-header walk.
   Any structural damage there is a loud error — never auto-repair.
3. The **last** file is deep-verified chunk by chunk: CRC32 plus exact
   `event_count` vs actually decodable events. At the first bad chunk the
   file is **truncated to the last valid chunk boundary**; discarded bytes
   are counted into `RecorderQuality.truncated_tail_bytes` (explicit, never
   silent). Everything after the boundary is declared unwritten.
4. The sidecar `.idx` of the continuation file is always rebuilt
   authoritatively from the surviving prefix (it is a cache).
5. A file that never got a complete `FileHeader` (0 bytes … < 24 bytes —
   crash during create) is deleted as garbage and its bytes counted. A
   full-size header that fails to decode means foreign/exotic corruption —
   loud error, never deleted.
6. Appending continues in a **fresh chunk** of the last surviving file
   (seq tracker, chunk counter, `.idx` block boundaries and the rotation
   timer all continue from the verified prefix).

## Gate mapping

| Gate | What | Where |
|---|---|---|
| 5 | 24 h synthetic, 0 gaps / 0 drops | `tests/million.rs::one_million_events_integration` (scaled: 200k debug / 1M release via `cfg!(debug_assertions)`) + `tests/soak.rs::soak_24h` (full scale, ignored) |
| 6 | injected gap → inline `WireEvent::Gap` 1:1 | `tests/mapping.rs::gap_mapping_is_one_to_one` |
| 7 | Backpressure marker, 0 silent drops | `tests/mapping.rs::backpressure_marker_explicit` |
| 8 | dedup stats (on-read decision) | `tests/mapping.rs::duplicates_pass_through_with_stat` |
| 15 | lineage tick → (file, chunk, offset) | `tests/mapping.rs::lineage_maps_tick_to_location` + header lineage asserts in `tests/rotation.rs::forced_rotation_multi_file` |
| 16 | rotation, multi-file, valid `.idx` | `tests/rotation.rs::forced_rotation_multi_file` |
| 16b | time-based rotation | `tests/rotation.rs::time_based_rotation` |
| 17 | record latency ≤ 2 µs/event mean | `benches/record_bench.rs` (`record_event`, criterion) |
| R6 | crash recovery | `tests/recovery.rs` (4 tests) |

R-decision coverage: R1 (duplicates test), R2 (backpressure test), R3
(boundary-event asserts in rotation tests), R4 (both rotation tests),
R5 (exact `event_count` asserts inside `verify_file` everywhere), R6
(recovery tests), R7 (lexicographic==temporal asserts), R8 (small
thresholds in all rotation tests; 24 h soak is `#[ignore]`d).

## Tests

```sh
CARGO_TARGET_DIR=target-2a cargo test  -p dte-recorder          # default suite (seconds)
CARGO_TARGET_DIR=target-2a cargo clippy -p dte-recorder --all-targets -- -D warnings
CARGO_TARGET_DIR=target-2a cargo bench -p dte-recorder          # gate 17
```

`one_million_events_integration` always runs: 200 000 events in debug
builds, 1 000 000 in release (`cfg!(debug_assertions)` — documented
choice: CI gets the full pipeline quickly at debug scale and the gate-5
scale in release, with no env plumbing).

Ignored tests (nightly/staging):

```sh
# Full 24 h soak with production rotation thresholds (~hours of CPU in release):
DTE_SOAK_EVENTS=4320000 CARGO_TARGET_DIR=target-2a cargo test -p dte-recorder --release soak_24h -- --ignored --nocapture
# Soak-path smoke (~2 min):
DTE_SOAK_EVENTS=100000 CARGO_TARGET_DIR=target-2a cargo test -p dte-recorder --release soak_24h -- --ignored --nocapture
```
