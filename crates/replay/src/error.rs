//! Error type — every refusal is loud and located (`docs/invariants.md` A6:
//! generators and validators must not swallow errors).

use std::fmt;
use std::path::PathBuf;

use dte_recfmt::DecodeError;

/// Why an index entry was rejected (gate 16 support).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdxEntryReason {
    /// Offset points into the `FileHeader` (or at 0) — cannot be an event.
    OffsetBelowHeader,
    /// Offset lies beyond the end of the data file.
    OffsetBeyondEnd {
        /// The recorded offset.
        offset: u64,
        /// Data-file size in bytes.
        file_len: u64,
    },
    /// `decode_event` at the recorded offset failed.
    Decode(DecodeError),
    /// The event at the offset decoded fine, but its sequence differs from
    /// the recorded `first_seq`.
    SeqMismatch {
        /// Sequence recorded in the index entry.
        recorded: u64,
        /// Sequence of the event actually found at the offset.
        decoded: u64,
    },
}

/// Why a replay refused to produce a report. Every variant carries its
/// location (file index in the caller's slice, chunk index, event index)
/// so a failing archive pinpoints its own corruption.
#[derive(Debug)]
pub enum ReplayError {
    /// Filesystem error while reading a data or index file.
    Io {
        /// The file that could not be read.
        path: PathBuf,
        /// Underlying OS error.
        source: std::io::Error,
    },
    /// `replay_files` was called with an empty slice — caller bug, not data.
    NoFiles,
    /// The file is shorter than a `FileHeader` — not an archive.
    ShortFile {
        /// Position of the file in the caller's slice.
        file_seq: usize,
        /// Bytes required.
        need: usize,
        /// Bytes available.
        have: usize,
    },
    /// The `FileHeader` decoded but was invalid (bad magic / schema /
    /// endianness).
    FileHeader {
        /// Position of the file in the caller's slice.
        file_seq: usize,
        /// Wire-format decode error.
        source: DecodeError,
    },
    /// The `ChunkHeader` decoded but was invalid.
    ChunkHeader {
        /// Position of the file in the caller's slice.
        file_seq: usize,
        /// Chunk index within the file (0-based).
        chunk_index: u64,
        /// Byte offset of the chunk header within the file.
        offset: u64,
        /// Wire-format decode error.
        source: DecodeError,
    },
    /// The file ends inside a chunk header or chunk payload. Archives are
    /// crash-truncated by the recorder (design R6) — a partial chunk here
    /// is corruption, not a recoverable tail.
    TruncatedChunk {
        /// Position of the file in the caller's slice.
        file_seq: usize,
        /// Chunk index within the file (0-based).
        chunk_index: u64,
        /// Bytes required.
        need: usize,
        /// Bytes available.
        have: usize,
    },
    /// An event inside a CRC-valid chunk failed to decode. The chunk CRC
    /// passed, so the bytes are as written — this is a writer bug (or a
    /// schema mismatch), surfaced loudly instead of guessed around.
    EventDecode {
        /// Position of the file in the caller's slice.
        file_seq: usize,
        /// Chunk index within the file (0-based).
        chunk_index: u64,
        /// Event index within the chunk (0-based).
        event_index: u32,
        /// Byte offset of the event within the chunk payload.
        offset_in_chunk: usize,
        /// Wire-format decode error.
        source: DecodeError,
    },
    /// The `.idx` header decoded but was invalid (bad magic / schema).
    IdxHeader {
        /// Path of the index file.
        idx_path: PathBuf,
        /// Wire-format decode error.
        source: DecodeError,
    },
    /// The `.idx` file size does not match `entry_count` exactly
    /// (truncated or trailing bytes).
    IdxSize {
        /// Path of the index file.
        idx_path: PathBuf,
        /// Expected size in bytes (header + entries).
        expected: u64,
        /// Actual size in bytes.
        actual: u64,
    },
    /// One index entry failed verification (gate 16 support).
    IdxEntry {
        /// Path of the index file.
        idx_path: PathBuf,
        /// 0-based index of the failing entry.
        entry_index: u32,
        /// Why the entry was rejected.
        reason: IdxEntryReason,
    },
}

impl fmt::Display for ReplayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReplayError::Io { path, source } => {
                write!(f, "io error reading {}: {}", path.display(), source)
            }
            ReplayError::NoFiles => write!(f, "replay_files called with no input files"),
            ReplayError::ShortFile { file_seq, need, have } => write!(
                f,
                "file #{file_seq}: shorter than a FileHeader (need {need} B, have {have} B)"
            ),
            ReplayError::FileHeader { file_seq, source } => {
                write!(f, "file #{file_seq}: bad FileHeader: {source:?}")
            }
            ReplayError::ChunkHeader {
                file_seq,
                chunk_index,
                offset,
                source,
            } => write!(
                f,
                "file #{file_seq} chunk {chunk_index} @ offset {offset}: bad ChunkHeader: {source:?}"
            ),
            ReplayError::TruncatedChunk {
                file_seq,
                chunk_index,
                need,
                have,
            } => write!(
                f,
                "file #{file_seq} chunk {chunk_index}: truncated (need {need} B, have {have} B)"
            ),
            ReplayError::EventDecode {
                file_seq,
                chunk_index,
                event_index,
                offset_in_chunk,
                source,
            } => write!(
                f,
                "file #{file_seq} chunk {chunk_index} event {event_index} @ {offset_in_chunk}: \
                 decode failed in CRC-valid chunk: {source:?}"
            ),
            ReplayError::IdxHeader { idx_path, source } => {
                write!(f, "idx {}: bad header: {source:?}", idx_path.display())
            }
            ReplayError::IdxSize {
                idx_path,
                expected,
                actual,
            } => write!(
                f,
                "idx {}: size mismatch (expected {expected} B, actual {actual} B)",
                idx_path.display()
            ),
            ReplayError::IdxEntry {
                idx_path,
                entry_index,
                reason,
            } => write!(f, "idx {} entry #{entry_index}: {reason:?}", idx_path.display()),
        }
    }
}

impl std::error::Error for ReplayError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ReplayError::Io { source, .. } => Some(source),
            _ => None,
        }
    }
}
