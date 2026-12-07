//! `dte-replay` — replay validator (PR 2b, `docs/recorder_design.md`).
//!
//! Reads recorder archives — the wire-byte contract is owned **exclusively**
//! by [`dte_recfmt`], this crate only interprets it — and produces a
//! deterministic [`ReplayReport`]. One pass, one report, no hidden state:
//!
//! * **Integrity (gates 2/16):** per chunk, [`dte_recfmt::ChunkHeader`]
//!   `verify_payload` (CRC32 + length) runs first; a CRC failure
//!   quarantines the chunk (counted, never decoded — corrupted bytes must
//!   not reach the book). `ChunkHeader::event_count` is checked to be
//!   exact (design R5). An `.idx` sidecar is cross-checked offset by
//!   offset when present (`verify_idx` config).
//! * **Sequence discipline (gate 9, R1):** every event with `seq != 0`
//!   must extend the stream monotonically. A [`WireEvent::Gap`] /
//!   `Backpressure` marker covering the jump advances the tracker and is
//!   **not** a violation; a regression or an undeclared jump is recorded
//!   as a [`SeqViolation`]. Duplicate sequences (on-read dedup, R1) are
//!   counted in [`ApplySummary::duplicates_seen`] and **skipped** — a
//!   duplicate never reaches the book twice (gate 8: 10⁵ duplicates → 0
//!   double-applies).
//! * **Book quality (gate 10):** after every applied book event the
//!   validator distinguishes corruption from data quality:
//!   [`OrderBook::check_structural`] errors are structural violations and
//!   **must stay 0** for a valid archive; `check_well_formed` errors
//!   (crossed book) are data-quality events, counted per occurrence.
//! * **Aggregation (gate 11):** [`ApplySummary`] mirrors the determinism
//!   harness in `crates/core/tests/replay_determinism.rs` field-for-field;
//!   `Err` outcomes from `set_level`/`add_delta` are classified into
//!   counters, never swallowed (`docs/invariants.md` A6).
//! * **Determinism (gate 13):** checkpoints are per-N-event book-state
//!   hashes folded with the **same order-sensitive splitmix chain** as the
//!   `dte-core` harness. Files are processed in the order given by the
//!   caller — pass lexicographically sorted paths (recorder file names
//!   sort temporally); checkpoints chain **across file boundaries** (R7).
//!   The chain over ALL checkpoints is the gate; the final book hash is a
//!   smoke check only (it is blind to mid-stream divergence when the
//!   archive ends with a `Replace` snapshot, design D4).
//! * **Latency honesty (invariants D4):** synthetic archives carry
//!   `ts_local = 0`; the report flags [`ReplayReport::latency_metrics_valid`]
//!   `= false` in v0 and computes no latency metrics. Gate 17 latency on
//!   the record side is the recorder's bench; the replay-side budget is
//!   covered by this crate's criterion benches.
//!
//! Aggregation containers are plain structs and `Vec`s — no `HashMap` — so
//! a report is a pure function of the input bytes and the caller-supplied
//! file order (replay determinism, `HTF_PLAN` I.4).

#![warn(missing_docs)]

mod apply;
mod archive;
mod chain;
mod config;
mod error;
mod idx;
mod report;
mod seq;

pub use apply::{apply_raw_update, apply_wire_event, ApplySummary, RawUpdate};
pub use archive::{replay_bytes, replay_files};
pub use chain::{checkpoint_chain, DEFAULT_CHECKPOINT_EVERY};
pub use config::ReplayConfig;
pub use error::{IdxEntryReason, ReplayError};
pub use idx::{sidecar_idx_path, verify_idx_sidecar};
pub use report::{
    BackpressureRecord, FileReport, GapRecord, ReplayReport, SeqViolation, SeqViolationKind,
};
