//! Per-event lineage and per-session data-quality counters.

use std::path::PathBuf;

/// Lineage of one recorded event: exactly where it landed on disk
/// (gate 15: tick → (file, chunk, offset)).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct RecordInfo {
    /// 0-based ordinal of the `.dte` file in the archive ledger (files
    /// sorted lexicographically == temporally, R7). Stable across restarts:
    /// recovery renumbers only when a file is discarded as garbage.
    pub file_seq: u64,
    /// 0-based chunk ordinal within that file.
    pub chunk_index: u64,
    /// 0-based event index within that chunk.
    pub chunk_event_index: u64,
    /// Absolute byte offset of the event in the file, `FileHeader` (24 B)
    /// included — the same coordinate system as `IdxEntry::file_offset`.
    pub file_offset: u64,
}

/// Data-quality and progress counters of one recorder session.
///
/// All counters are session-local (they continue across a crash-recovery
/// restart only for the restarted session, not across history).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecorderQuality {
    /// Total wire records written (books, trades, ref/funding samples,
    /// Gap and Backpressure markers — everything that landed on disk).
    pub events_written: u64,
    /// Inline `WireEvent::Book` records.
    pub inline_events: u64,
    /// `WireEvent::BookLarge` records (snapshots / bursts).
    pub large_batches: u64,
    /// Trade records.
    pub trades_written: u64,
    /// Reference-price records.
    pub ref_prices_written: u64,
    /// Funding records.
    pub funding_written: u64,
    /// Inline `WireEvent::Gap` markers (one per `FeedItem::Gap`, gate 6).
    pub gaps_written: u64,
    /// `WireEvent::Backpressure` markers written via
    /// [`crate::Recorder::record_backpressure`] (R2).
    pub backpressure_markers_written: u64,
    /// Duplicates observed by the R1 running seq tracker. **Dedup is
    /// on-read** (replay validator, PR 2b): duplicates are written as-is
    /// (zero-loss) and only counted here.
    pub duplicates_seen: u64,
    /// `FeedItem::Throttled` items seen — counter only, no wire record.
    pub throttled_seen: u64,
    /// `FeedItem::Disconnected` items seen — counter only, no wire record.
    pub disconnects_seen: u64,
    /// `FeedItem::Reconnected` items seen — counter only, no wire record.
    pub reconnects_seen: u64,
    /// Data-file bytes written **by this session** (FileHeader + chunk
    /// headers + payloads). `.idx` sidecar bytes are not counted.
    pub bytes_written: u64,
    /// Chunks flushed to disk (each one CRC-verified at flush time by
    /// recovery on restart).
    pub chunks_written: u64,
    /// Data files finalized (rotation or close).
    pub files_rotated: u64,
    /// Data bytes discarded by crash recovery at `open` (corrupt tail of
    /// the last file, R6 — explicit, never silent).
    pub truncated_tail_bytes: u64,
}

/// Final statistics returned by [`crate::Recorder::close`].
#[derive(Clone, Debug)]
pub struct RecorderStats {
    /// Final counter snapshot (same values as the last
    /// [`crate::Recorder::quality`] plus the close-time file finalization).
    pub quality: RecorderQuality,
    /// The complete archive ledger after close: every `.dte` file of this
    /// symbol in the data dir, in creation order (== lexicographic order).
    /// `RecordInfo::file_seq` indexes into this vector.
    pub files: Vec<PathBuf>,
    /// The configured data directory.
    pub data_dir: PathBuf,
}
