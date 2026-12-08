//! Archive walking for feature extraction — same framing discipline as
//! the replay validator (`crates/replay/src/archive.rs`):
//! `FileHeader` → per-chunk `ChunkHeader` → **CRC gate first** (a failed
//! chunk is quarantined: counted, its events are never decoded or
//! applied), then exactly `event_count` decoded events fed to a
//! [`FeatureExtractor`].
//!
//! Files are processed in the order given by the caller — pass
//! lexicographically sorted paths (recorder file names sort temporally).
//! Feature state (book, OFI accumulators, trade window) carries across
//! file boundaries: a multi-file archive is one logical stream.

use std::path::{Path, PathBuf};

use dte_recfmt::{decode_event, ChunkHeader, DecodeError, FileHeader};
use dte_recfmt::{WireEvent, CHUNK_HEADER_SIZE, FILE_HEADER_SIZE};

use crate::features::{FeatureConfig, FeatureExtractor, FeatureRow};

/// Data-quality counters of an extraction run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExtractStats {
    /// Files walked.
    pub files: u64,
    /// Chunks walked (CRC-valid or not).
    pub chunks: u64,
    /// CRC failures — quarantined chunks (events never decoded).
    pub crc_failures: u64,
    /// Chunks where decoded events ≠ declared count or trailing bytes.
    pub event_count_mismatches: u64,
    /// Events decoded and fed to the extractor.
    pub events_read: u64,
    /// Book updates refused by the extractor's book (overflow / invalid
    /// input) — data-quality fact, expected 0 on clean archives.
    pub apply_errors: u64,
}

/// Result of one extraction run.
#[derive(Clone, Debug, Default)]
pub struct ArchiveExtraction {
    /// Feature rows in stream order.
    pub rows: Vec<FeatureRow>,
    /// Data-quality counters.
    pub stats: ExtractStats,
}

/// Extraction failures — every corruption class surfaces, never guesses.
#[derive(Debug)]
pub enum ExtractError {
    /// File read failure.
    Io {
        /// Offending file.
        path: PathBuf,
        /// OS error.
        source: std::io::Error,
    },
    /// File header decode failure (bad magic / schema / truncation).
    FileHeader {
        /// Offending file.
        path: PathBuf,
        /// Decoder error.
        source: DecodeError,
    },
    /// Chunk header decode failure.
    ChunkHeader {
        /// Offending file.
        path: PathBuf,
        /// Chunk index in the file.
        chunk_index: u64,
        /// Byte offset of the chunk header.
        offset: u64,
        /// Decoder error.
        source: DecodeError,
    },
    /// File ended inside a chunk header or payload.
    TruncatedChunk {
        /// Offending file.
        path: PathBuf,
        /// Chunk index in the file.
        chunk_index: u64,
        /// Bytes required.
        need: usize,
        /// Bytes available.
        have: usize,
    },
    /// Event decode failure inside a CRC-valid chunk — the bytes are as
    /// written, so this is a writer bug, not guessable data.
    EventDecode {
        /// Offending file.
        path: PathBuf,
        /// Chunk index in the file.
        chunk_index: u64,
        /// Event index within the chunk.
        event_index: u32,
        /// Decoder error.
        source: DecodeError,
    },
}

impl core::fmt::Display for ExtractError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            ExtractError::Io { path, source } => write!(f, "{path:?}: {source}"),
            ExtractError::FileHeader { path, source } => {
                write!(f, "{path:?}: file header: {source:?}")
            }
            ExtractError::ChunkHeader {
                path,
                chunk_index,
                offset,
                source,
            } => write!(f, "{path:?}: chunk {chunk_index} @{offset}: {source:?}"),
            ExtractError::TruncatedChunk {
                path,
                chunk_index,
                need,
                have,
            } => write!(
                f,
                "{path:?}: chunk {chunk_index} truncated: need {need}, have {have}"
            ),
            ExtractError::EventDecode {
                path,
                chunk_index,
                event_index,
                source,
            } => write!(
                f,
                "{path:?}: chunk {chunk_index} event {event_index}: {source:?}"
            ),
        }
    }
}

impl std::error::Error for ExtractError {}

/// Walk recfmt archives (in caller order — sort paths lexicographically)
/// and extract feature rows. Feature state carries across files.
pub fn extract_archive(
    files: &[PathBuf],
    cfg: &FeatureConfig,
) -> Result<ArchiveExtraction, ExtractError> {
    let mut ex = FeatureExtractor::new();
    let mut rows = Vec::new();
    let mut stats = ExtractStats::default();
    for path in files {
        let data = std::fs::read(path).map_err(|source| ExtractError::Io {
            path: path.clone(),
            source,
        })?;
        walk_archive(&data, path, &mut ex, cfg, &mut stats, &mut rows)?;
    }
    Ok(ArchiveExtraction { rows, stats })
}

/// Walk one in-memory archive (single file). Same semantics and error
/// surface as [`extract_archive`] — the synthetic-archive tests drive
/// this directly.
pub fn walk_archive(
    data: &[u8],
    path: &Path,
    ex: &mut FeatureExtractor,
    cfg: &FeatureConfig,
    stats: &mut ExtractStats,
    out: &mut Vec<FeatureRow>,
) -> Result<(), ExtractError> {
    FileHeader::decode(data).map_err(|source| ExtractError::FileHeader {
        path: path.to_path_buf(),
        source,
    })?;
    stats.files += 1;

    let mut scratch = Vec::new();
    let mut pos = FILE_HEADER_SIZE;
    let mut chunk_index = 0u64;
    while pos < data.len() {
        let have = data.len() - pos;
        if have < CHUNK_HEADER_SIZE {
            return Err(ExtractError::TruncatedChunk {
                path: path.to_path_buf(),
                chunk_index,
                need: CHUNK_HEADER_SIZE,
                have,
            });
        }
        let chunk_header =
            ChunkHeader::decode(&data[pos..pos + CHUNK_HEADER_SIZE]).map_err(|source| {
                ExtractError::ChunkHeader {
                    path: path.to_path_buf(),
                    chunk_index,
                    offset: pos as u64,
                    source,
                }
            })?;
        let payload_start = pos + CHUNK_HEADER_SIZE;
        let payload_len = chunk_header.payload_len as usize;
        let avail = data.len() - payload_start;
        if avail < payload_len {
            return Err(ExtractError::TruncatedChunk {
                path: path.to_path_buf(),
                chunk_index,
                need: payload_len,
                have: avail,
            });
        }
        let payload = &data[payload_start..payload_start + payload_len];
        if chunk_header.verify_payload(payload) {
            // CRC valid — decode exactly `event_count` events (design R5).
            let mut off = 0usize;
            let mut decoded: u32 = 0;
            while decoded < chunk_header.event_count {
                if off >= payload.len() {
                    break; // underrun → counted mismatch below
                }
                let (ev, consumed) =
                    decode_event(&payload[off..]).map_err(|source| ExtractError::EventDecode {
                        path: path.to_path_buf(),
                        chunk_index,
                        event_index: decoded,
                        source,
                    })?;
                ex.on_event_into(&ev, cfg, &mut scratch);
                out.append(&mut scratch);
                stats.events_read += 1;
                off += consumed;
                decoded += 1;
            }
            if decoded != chunk_header.event_count || off != payload.len() {
                stats.event_count_mismatches += 1;
            }
        } else {
            // Corruption gate: a CRC failure quarantines the whole chunk —
            // counted loudly, never decoded (corrupted bytes must not
            // reach the feature state).
            stats.crc_failures += 1;
        }
        // The bounds check above proved payload_start + payload_len is a
        // valid position in `data`.
        pos = payload_start + payload_len;
        chunk_index += 1;
    }
    stats.chunks += chunk_index;
    stats.apply_errors += ex.apply_errors();
    Ok(())
}

/// Extract feature rows from an in-memory event list (tests, benches,
/// the synthetic harness). A fresh extractor is used; state does NOT
/// carry between calls.
#[must_use]
pub fn from_synthetic(events: &[WireEvent], cfg: &FeatureConfig) -> Vec<FeatureRow> {
    let mut ex = FeatureExtractor::new();
    let mut out = Vec::new();
    let mut scratch = Vec::new();
    for ev in events {
        ex.on_event_into(ev, cfg, &mut scratch);
        out.append(&mut scratch);
    }
    out
}
