//! Error type for the simulator — every corruption class of the wire
//! format surfaces as a hard error (`docs/recorder_design.md` D2: corrupted
//! bytes must never silently become wrong events), and config/overflow
//! violations surface instead of wrapping.

use std::fmt;
use std::path::PathBuf;

use dte_recfmt::DecodeError;

/// Why a simulation run failed. `run_archive` / `run_synthetic` never
/// panic on bad input: they return `SimError`.
#[derive(Debug)]
pub enum SimError {
    /// `run_archive` was called with an empty file list (caller bug).
    NoFiles,
    /// `run_synthetic` was called with an empty scenario (caller bug).
    EmptyScenario,
    /// File could not be read.
    Io {
        /// File path.
        path: PathBuf,
        /// Underlying OS error.
        source: std::io::Error,
    },
    /// The 24 B `FileHeader` failed to decode (bad magic / schema /
    /// endianness / truncation).
    FileHeader {
        /// File path.
        path: PathBuf,
        /// Decode failure reason.
        source: DecodeError,
    },
    /// File ended inside a chunk header or before the declared payload end.
    TruncatedChunk {
        /// File path.
        path: PathBuf,
        /// Zero-based chunk index in the file.
        chunk_index: u32,
        /// Bytes required.
        need: usize,
        /// Bytes available.
        have: usize,
    },
    /// The 32 B `ChunkHeader` failed to decode.
    ChunkHeader {
        /// File path.
        path: PathBuf,
        /// Zero-based chunk index in the file.
        chunk_index: u32,
        /// Decode failure reason.
        source: DecodeError,
    },
    /// Chunk CRC32 mismatch (or payload length mismatch) — corruption gate.
    /// Hard error: the simulator refuses to run on corrupted data at all
    /// (stricter than the replay validator, which quarantines the chunk).
    CorruptedChunk {
        /// File path.
        path: PathBuf,
        /// Zero-based chunk index in the file.
        chunk_index: u32,
    },
    /// An event inside a CRC-valid payload failed to decode — the bytes are
    /// as written, so this is a writer bug, not guessable data.
    EventDecode {
        /// File path.
        path: PathBuf,
        /// Zero-based chunk index in the file.
        chunk_index: u32,
        /// Zero-based event index inside the chunk.
        event_index: u32,
        /// Byte offset of the event inside the chunk payload.
        offset_in_chunk: usize,
        /// Decode failure reason.
        source: DecodeError,
    },
    /// The chunk declared `event_count` events but the payload decoded to a
    /// different number (underrun or trailing bytes) — design R5 requires
    /// the count to be exact.
    EventCountMismatch {
        /// File path.
        path: PathBuf,
        /// Zero-based chunk index in the file.
        chunk_index: u32,
        /// Declared event count.
        declared: u32,
        /// Actually decoded event count.
        decoded: u32,
    },
    /// `SimConfig` invariant violated (zero denominator, non-positive
    /// interval, absurd latency bound). Checked before any event is run.
    BadConfig(&'static str),
    /// Checked i128 arithmetic overflowed while accounting money. Realistic
    /// venue-bounded values never reach this; if it fires, the strategy or
    /// config produces absurd magnitudes and the run refuses to report.
    Overflow(&'static str),
}

impl fmt::Display for SimError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SimError::NoFiles => write!(f, "run_archive called with no files"),
            SimError::EmptyScenario => write!(f, "run_synthetic called with an empty scenario"),
            SimError::Io { path, source } => write!(f, "io error on {}: {source}", path.display()),
            SimError::FileHeader { path, source } => {
                write!(
                    f,
                    "file header decode failed on {}: {source:?}",
                    path.display()
                )
            }
            SimError::TruncatedChunk {
                path,
                chunk_index,
                need,
                have,
            } => write!(
                f,
                "truncated chunk {chunk_index} in {} (need {need}, have {have})",
                path.display()
            ),
            SimError::ChunkHeader {
                path,
                chunk_index,
                source,
            } => write!(
                f,
                "chunk header decode failed at chunk {chunk_index} in {}: {source:?}",
                path.display()
            ),
            SimError::CorruptedChunk { path, chunk_index } => write!(
                f,
                "chunk CRC mismatch (corruption) at chunk {chunk_index} in {}",
                path.display()
            ),
            SimError::EventDecode {
                path,
                chunk_index,
                event_index,
                offset_in_chunk,
                source,
            } => write!(
                f,
                "event decode failed at chunk {chunk_index} event {event_index} \
                 (offset {offset_in_chunk}) in {}: {source:?}",
                path.display()
            ),
            SimError::EventCountMismatch {
                path,
                chunk_index,
                declared,
                decoded,
            } => write!(
                f,
                "chunk {chunk_index} in {} declared {declared} events, decoded {decoded}",
                path.display()
            ),
            SimError::BadConfig(reason) => write!(f, "invalid SimConfig: {reason}"),
            SimError::Overflow(what) => write!(f, "checked arithmetic overflow: {what}"),
        }
    }
}

impl std::error::Error for SimError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            SimError::Io { source, .. } => Some(source),
            _ => None,
        }
    }
}
