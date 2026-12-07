# `dte-replay` — replay validator (PR 2b)

Validates recorder archives (wire-byte contract owned exclusively by
[`dte-recfmt`](../recfmt)) and produces a deterministic
[`ReplayReport`]. Contract: `docs/recorder_design.md` (D1–D6, R1–R8),
`docs/invariants.md` (D2/D4, W2, Z1–Z4), `docs/venue.md` §8.

## API

```rust
use std::path::PathBuf;
use dte_replay::{replay_files, replay_bytes, verify_idx_sidecar, ReplayConfig};

let files: Vec<PathBuf> = /* lexicographically sorted — recorder names sort temporally */;
let cfg = ReplayConfig::default();
let report = replay_files(&files, cfg)?;          // multi-file, checkpoints chain across files (R7)
let report = replay_bytes(&raw_bytes, cfg)?;      // one archive from memory (tests, fuzz)
let verified = verify_idx_sidecar(&data, &idx)?;  // gate 16 support: offsets verified
```

`ReplayReport` fields: per-file `FileReport`s (header lineage, chunks,
events, `crc_failures`, `event_count_mismatches`, `header_seq_mismatches`,
idx results, per-chunk `chunk_parser_versions`), `events_read`,
`ApplySummary`, `gaps`, `backpressures`, `seq_violations`
(+ uncapped total), `crossed_book_events`, `well_formed_violations`,
`structural_violations`, `checkpoint_chain`, `checkpoints`,
`final_book_hash` (smoke) and `latency_metrics_valid` (always `false`
in v0 — see "Latency honesty").

Two replays of the same files in the same order produce `PartialEq`-equal
reports — that equality *is* the determinism gate.

## Validation rules

| Check | Behavior on violation | Gate |
|---|---|---|
| `FileHeader` decode (magic/schema/endianness) | hard error, located | — |
| Chunk payload CRC32 + length (`verify_payload`) | `crc_failures += 1`, chunk **quarantined** — its events are never decoded or applied | #2 |
| `ChunkHeader::event_count` exactness (R5) | `event_count_mismatches += 1` (underrun or trailing bytes) | #5/#16 |
| `first_seq`/`last_seq` vs first/last seq-carrying event | `header_seq_mismatches += 1` | #15 lineage |
| Event decode inside a CRC-valid chunk | hard `ReplayError::EventDecode` — bytes are as written, so this is a writer bug, not guessable data | — |
| Sequence `== expected_next` | apply, advance | #9 |
| Gap / Backpressure marker | recorded, `expected_next = to_seq + 1`, **not** a violation | #6/#7 |
| Sequence regression (`< expected`, not the last applied) | `SeqViolation::Regression`, event **not applied** | #9 |
| Jump without marker | `SeqViolation::UndeclaredJump`, event applied, tracker resyncs | #9 |
| Duplicate seq (`== last applied`) | `summary.duplicates_seen += 1`, **skipped** — never double-applied | #8, R1 |
| Book crossed after an applied event (`is_crossed`) | `crossed_book_events += 1` — data quality | #10 |
| `check_well_formed` error | `well_formed_violations += 1` — data quality (invariants W2) | #10 |
| `check_structural` error | `structural_violations += 1` — corruption, **must stay 0** | #10 |
| Snapshot (any non-`None` kind, D4) | clear + apply (`snapshots_applied`); Replace completeness asserted via the structural check | #4 |
| `set_level`/`add_delta` outcomes | classified into `ApplySummary` — **never swallowed** (invariants A6) | #11 |
| `.idx` sidecar (`<data>.idx`, when `verify_idx`) | every offset must decode to the event with the recorded `first_seq`; a bad sidecar fails the replay loudly | #16 |

Trades/RefPrice/Funding/markers do not move the book and carry `seq = 0`
on the wire; they pass through without sequence rules.

## On-read dedup (R1, gate 8)

The recorder writes duplicates as-is; the validator dedups **on read**:
any event whose sequence equals the last applied sequence is counted in
`ApplySummary::duplicates_seen` and skipped before apply. Gate 8's
acceptance (`duplicates_counted_never_double_applied`) proves 10⁵
duplicates → `duplicates_seen == 100_000`, each sequence applied exactly
once, and a final book hash identical to a replay of the same stream
without duplicates. `SeqViolationKind::DuplicateApplied` is a tripwire:
the routing makes it unreachable, and it must stay 0.

## Chain contract (gates 13-synthetic, 9)

After every N-th decoded event (`ReplayConfig::checkpoint_every`,
default 1000 — the `dte-core` harness cadence) the book state is hashed
and folded into `checkpoint_chain` with the **same order-sensitive
splitmix fold** as `crates/core/tests/replay_determinism.rs`. Files chain
across boundaries (R7): pass lexicographically sorted paths. The chain
over ALL checkpoints is the gate; `final_book_hash` is a smoke check only
(it is blind to mid-stream divergence when the archive ends with a
`Replace` snapshot, design D4). Reordering the files changes the chain —
that is load-bearing, proven by `multi_file_chain_determinism`.

## Latency honesty (invariants D4)

`ReplayReport::latency_metrics_valid` is always `false` in v0 and the
validator computes no latency metrics: synthetic archives carry
`ts_local = 0` by design, and a "p99 = 0 ns" line would be a bug in the
report, not a speed record. Gate 17 record-side latency is the recorder's
bench; the replay-side budget is benchmarked here (see below).

## Benches (gate 17, replay side)

```bash
CARGO_TARGET_DIR=target-2b cargo bench -p dte-replay
```

* `replay_inline_event` — decode + apply one packed inline `Book` event;
  budget ≤ 500 ns/event mean.
* `replay_replace_snapshot` — decode + apply a 400-update `Replace`
  `BookLarge`; budget ≤ 25 µs.

## Tests (gate mapping)

| Test (in `tests/`) | Gate |
|---|---|
| `monotonic_seq_violations_detected` | #9 regression + undeclared jump; gap-covered jump is not a violation |
| `duplicates_counted_never_double_applied` | #8 10⁵ duplicates → 0 double-applies |
| `cross_book_injection_detected` | #10 crossed detected, structural stays 0 |
| `apply_summary_all_fields_aggregated` (+ `invalid_input_classified_not_swallowed`) | #11 every counter exact |
| `decode_apply_zero_alloc` | #12/#18 inline decode+apply = 0 allocs; `BookLarge` decode 1..=3; batch apply = 0 |
| `deterministic_fuzz_campaign` | #14 CI portion (bit flips / exhaustive truncation / header corruption, deterministic counts) |
| `multi_file_chain_determinism` | #13-synthetic (3 files, `PartialEq`-equal replays, independent fold, reorder changes chain) |
| `idx_sidecar_verification` | #16 support |
| `crc_and_count_mismatch_detected` | #2 replay side |
| `three_day_soak` (`#[ignore]`) | #13-synthetic at 3-day scale (~10M events, env-driven) |

Unit tests in `src/` cover the seq classifier, marker monotonicity and
the chain fold equivalence/order-sensitivity.

### Running the ignored soak

```bash
# Full nightly gate (~10M events, 8 files, minutes in debug — use --release):
CARGO_TARGET_DIR=target-2b cargo test -p dte-replay three_day_soak -- --ignored --release

# Quick check with a smaller stream:
DTE_SOAK_EVENTS=1000000 DTE_SOAK_FILES=4 \
  CARGO_TARGET_DIR=target-2b cargo test -p dte-replay three_day_soak -- --ignored
```

Env: `DTE_SOAK_EVENTS` (default 10 000 000), `DTE_SOAK_FILES`
(default 8), `DTE_SOAK_DIR` (base directory, defaults to the OS temp
dir). The soak writes a real 3-day-scale archive (65 536-event chunks,
Replace snapshots every 1000th event), replays it twice, asserts
bit-identical reports, clean counters and the checkpoint chain.

## Fuzz scaffold (gate 14, offline)

`fuzz/` is a **self-contained cargo-fuzz workspace** (own `[workspace]`
table — the root workspace and CI never build it). Targets:
`replay_decode`, `replay_archive`, `idx_decode`. Exact commands for the
24 h offline gate and the corpus policy (real Bybit recordings from
PR №3 onward) are in [`fuzz/README.md`](fuzz/README.md). The seconds-fast
CI portion of the campaign is `tests/fuzz_campaign.rs`.

## Zero-alloc policy (gates 12/18)

`decode_event` on inline events writes into `FixedVec` — zero heap
operations — and applying them to the book is allocation-free;
`BookLarge` decode pays the batch construction (1..=3 allocations) and
its apply is again zero. `tests/zero_alloc.rs` pins all three numbers
with the per-thread counting allocator.
