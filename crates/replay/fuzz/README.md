# cargo-fuzz scaffold — `dte-replay` (gate 14)

Self-contained fuzz workspace for the offline 24-hour fuzz gate
(`docs/recorder_design.md`, acceptance #14: "Fuzz parser — 24 h, corpus
from real Bybit messages — 0 crash").

This directory carries **its own `[workspace]` table** on purpose: the
root workspace and CI never build it (libfuzzer-sys requires nightly;
fuzzing is a manual, offline gate). The seconds-fast CI portion of the
campaign lives in `crates/replay/tests/fuzz_campaign.rs`.

## Targets

| Target           | Exercises                                                              |
|------------------|------------------------------------------------------------------------|
| `replay_decode`  | `dte_recfmt::decode_event` walk over arbitrary bytes (framing, counts, flags consistency) |
| `replay_archive` | `dte_replay::replay_bytes` — FileHeader/ChunkHeader framing, CRC gate, exact `event_count`, seq discipline, book application; plus a two-pass determinism self-check |
| `idx_decode`     | `IdxHeader::decode` + sequential `IdxEntry` decode (buffer-bounded)    |

All targets assert the same contract: **`Err` or a valid result — never a
panic, never an unbounded allocation** (recfmt checks `CountTooLarge`
before `Vec::with_capacity`).

## Exact commands for the offline 24 h gate

Requires a nightly toolchain with rustfmt component available to
cargo-fuzz; `-s none` selects no sanitizer (keeps the run portable,
including Windows hosts):

```bash
cd crates/replay/fuzz

# 24 h per target (the acceptance gate):
cargo +nightly fuzz run replay_decode  -s none -- -max_total_time=86400
cargo +nightly fuzz run replay_archive -s none -- -max_total_time=86400
cargo +nightly fuzz run idx_decode     -s none -- -max_total_time=86400

# Smoke check (seconds) — e.g. before pushing:
cargo +nightly fuzz run replay_decode  -s none -- -max_total_time=60
```

Any crash lands in `artifacts/` with the reproducing input; a crash is a
blocking PR event (parser must surface corruption as `DecodeError`, not
UB).

## Corpus seeds

```bash
mkdir -p corpus/replay_decode corpus/replay_archive corpus/idx_decode
```

Seed `corpus/` with real encodings, not synthetic noise:

* today: any recorder archive written by PR 2a (data files, `.idx`
  sidecars) and recfmt unit-test fixtures;
* **from PR №3 on: the corpus seeds come from real Bybit recordings** —
  drop a few real data files and sidecars into the corpus directories and
  re-run the 24 h gate. Until then the gate result is marked
  "synthetic corpus, real pending" in the same spirit as gate 13.

cargo-fuzz accumulates interesting inputs into `corpus/<target>/`
automatically; commit a curated subset (a few hundred files max) back
into the repo after long runs.
