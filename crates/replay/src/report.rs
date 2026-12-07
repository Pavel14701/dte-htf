//! Report types — the entire output of a replay pass. Plain structs and
//! `Vec`s only (no `HashMap`): a report is a pure function of the input
//! bytes and the caller-supplied file order, which is what makes
//! `PartialEq` between two runs meaningful (gate 13).

use std::path::PathBuf;

use dte_core::events::Ts;
use dte_recfmt::FileHeader;

use crate::apply::ApplySummary;

/// One inline sequence-gap marker observed in the stream (design D6:
/// "the venue skipped data" — recorded, never masked as silence).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GapRecord {
    /// Timestamps carried by the marker.
    pub ts: Ts,
    /// First missing sequence (covered range is inclusive).
    pub from_seq: u64,
    /// Last missing sequence; the tracker resumes at `to_seq + 1`.
    pub to_seq: u64,
    /// Position of the file in the caller's slice.
    pub file_seq: usize,
    /// Chunk index within that file (0-based).
    pub chunk_index: u64,
}

/// One recorder-side backpressure marker (design R2: "**we** dropped
/// data" — semantically distinct from [`GapRecord`], never merged).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BackpressureRecord {
    /// Timestamps carried by the marker.
    pub ts: Ts,
    /// How many events the recorder dropped.
    pub dropped_count: u64,
    /// First dropped sequence.
    pub from_seq: u64,
    /// Last dropped sequence; the tracker resumes at `to_seq + 1`.
    pub to_seq: u64,
    /// Position of the file in the caller's slice.
    pub file_seq: usize,
    /// Chunk index within that file (0-based).
    pub chunk_index: u64,
}

/// Kind of a sequence-discipline violation (gate 9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeqViolationKind {
    /// Sequence went backwards: `got < expected_next` and `got` is not the
    /// immediately-last applied sequence. The event is **not** applied
    /// (it would rewind the book); the tracker keeps its expected value so
    /// in-order events after it still validate.
    Regression,
    /// Sequence jumped forward past `expected_next` without a covering
    /// `Gap`/`Backpressure` marker. The event **is** applied (the data
    /// itself is not suspect, only the marker is missing) and the tracker
    /// resynchronizes to `got + 1`.
    UndeclaredJump,
    /// Tripwire: a duplicate sequence reached the book apply path despite
    /// dedup routing. Unreachable by construction — on-read dedup (R1)
    /// skips duplicates before apply — and **must stay 0**; it exists so a
    /// refactor that regresses the routing has a named violation to record
    /// (gate 8: 10⁵ duplicates → 0 double-applies).
    DuplicateApplied,
}

/// One sequence-discipline violation (gate 9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeqViolation {
    /// What kind of violation.
    pub kind: SeqViolationKind,
    /// Expected next sequence at the moment of observation (before any
    /// resynchronization).
    pub expected_next: u64,
    /// Sequence carried by the offending event.
    pub got: u64,
    /// Position of the file in the caller's slice.
    pub file_seq: usize,
}

/// Per-file validation summary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileReport {
    /// Path as given by the caller.
    pub path: PathBuf,
    /// Decoded file header (lineage: venue, symbol, parser/filter
    /// versions).
    pub header: FileHeader,
    /// Chunk headers walked (including CRC-quarantined chunks).
    pub chunks: u64,
    /// Events successfully decoded in this file.
    pub events: u64,
    /// Chunks whose payload failed CRC/length verification — quarantined,
    /// their events are never decoded or applied (gate 2, replay side).
    pub crc_failures: u64,
    /// Chunks where the actual decoded event count did not equal
    /// `ChunkHeader::event_count` exactly (underrun or trailing bytes;
    /// design R5: the count must be exact).
    pub event_count_mismatches: u64,
    /// Chunks whose declared `first_seq`/`last_seq` did not equal the
    /// first/last sequence-carrying event actually decoded in the chunk.
    pub header_seq_mismatches: u64,
    /// Entry count of the verified `.idx` sidecar; `None` when absent or
    /// when `verify_idx` is disabled.
    pub idx_entries: Option<u32>,
    /// Offsets of the sidecar that verified (decode succeeded and the
    /// event sequence matched `first_seq`); `None` under the same
    /// conditions as [`FileReport::idx_entries`].
    pub idx_offsets_verified: Option<u64>,
    /// `chunk_parser_version` of every chunk, in file order — chunk-level
    /// lineage (design D1: parser version may change within one file).
    pub chunk_parser_versions: Vec<u16>,
}

/// Full result of one replay pass. Deterministic: two replays of the same
/// files in the same order compare `==` bit-for-bit (gate 13).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayReport {
    /// One report per input file, in caller order.
    pub files: Vec<FileReport>,
    /// Total events decoded across all files (every decoded event counts,
    /// including duplicates, markers and skipped events — they advance the
    /// checkpoint cadence, exactly like the `dte-core` harness counts).
    pub events_read: u64,
    /// Aggregated apply outcomes (gate 11).
    pub summary: ApplySummary,
    /// Inline gap markers, in stream order.
    pub gaps: Vec<GapRecord>,
    /// Backpressure markers, in stream order.
    pub backpressures: Vec<BackpressureRecord>,
    /// Sequence-discipline violations, in stream order, up to the
    /// configured storage cap.
    pub seq_violations: Vec<SeqViolation>,
    /// Total sequence violations observed — equals
    /// `seq_violations.len()` unless the storage cap truncated the list.
    pub seq_violations_total: u64,
    /// Book events after which `OrderBook::is_crossed()` was true
    /// (bid ≥ ask). A data-quality event, not corruption (invariants W2).
    pub crossed_book_events: u64,
    /// `check_well_formed()` errors after applied book events (structural
    /// plus crossed-state — the semantic contract for a single venue).
    pub well_formed_violations: u64,
    /// `check_structural()` errors after applied book events. These are
    /// corruption (sortedness/qtys/totals broken) and **must stay 0** for
    /// any archive, hostile or not — the book guarantees them on its own
    /// ops; a non-zero value means decoded updates exposed a book bug.
    pub structural_violations: u64,
    /// Chain over ALL per-N-event book-state hashes — the same
    /// order-sensitive splitmix fold as the `dte-core` determinism
    /// harness. **This is the determinism gate** (gate 13); files chain
    /// across boundaries (R7).
    pub checkpoint_chain: u64,
    /// Number of checkpoints folded into the chain.
    pub checkpoints: u64,
    /// Final book state hash — smoke check only: it is blind to
    /// mid-stream divergence whenever the archive ends with a `Replace`
    /// snapshot (design D4: the last event wipes history). The gate is
    /// [`ReplayReport::checkpoint_chain`].
    pub final_book_hash: u64,
    /// Always `false` in v0. Latency metrics require real receive
    /// timestamps (`ts_local`); synthetic archives carry `ts_local = 0` by
    /// design (`docs/invariants.md` D4), so any latency number computed
    /// here would be a bug in the report, not a speed record. Replay does
    /// **not** compute latencies; gate 17 latency on the record side is
    /// the recorder's bench, and this crate's criterion benches cover the
    /// replay-side budget.
    pub latency_metrics_valid: bool,
}
