//! Wire-archive reading (`docs/recorder_design.md`): `FileHeader` +
//! per-chunk `ChunkHeader` framing with the CRC gate as a **hard error**.
//!
//! Files are processed in the order given by the caller — pass
//! lexicographically sorted paths (recorder file names sort temporally,
//! design R7). Events are handed to the callback in strict stream order:
//! file order → chunk order → recorded event order. Gap/Backpressure
//! markers are control-plane only (no market data) and are skipped —
//! documented in the crate README; they are never silently converted into
//! market events.

use std::path::{Path, PathBuf};

use dte_recfmt::{decode_event, ChunkHeader, DecodeError, FileHeader, WireEvent};
use dte_recfmt::{CHUNK_HEADER_SIZE, FILE_HEADER_SIZE};

use crate::error::SimError;
use crate::strategy::SimEvent;

/// Stream every market event of every archive file (in caller order) into
/// `sink`. CRC failure, truncation, header/count mismatches and event
/// decode failures are hard errors — the simulator refuses to run on data
/// it cannot verify bit-for-bit.
pub(crate) fn for_each_event(
    files: &[PathBuf],
    mut sink: impl FnMut(SimEvent),
) -> Result<(), SimError> {
    for path in files {
        let data = std::fs::read(path).map_err(|source| SimError::Io {
            path: path.clone(),
            source,
        })?;
        walk_one_file(path, &data, &mut sink)?;
    }
    Ok(())
}

/// Decode and dispatch one archive file's events.
fn walk_one_file(
    path: &Path,
    data: &[u8],
    sink: &mut impl FnMut(SimEvent),
) -> Result<(), SimError> {
    let _header = FileHeader::decode(data).map_err(|source| match source {
        DecodeError::UnexpectedEof { need, have } => SimError::TruncatedChunk {
            path: path.to_path_buf(),
            chunk_index: 0,
            need,
            have,
        },
        other => SimError::FileHeader {
            path: path.to_path_buf(),
            source: other,
        },
    })?;

    let mut pos = FILE_HEADER_SIZE;
    let mut chunk_index = 0u32;
    while pos < data.len() {
        let have = data.len() - pos;
        if have < CHUNK_HEADER_SIZE {
            return Err(SimError::TruncatedChunk {
                path: path.to_path_buf(),
                chunk_index,
                need: CHUNK_HEADER_SIZE,
                have,
            });
        }
        let chunk_header =
            ChunkHeader::decode(&data[pos..pos + CHUNK_HEADER_SIZE]).map_err(|source| {
                SimError::ChunkHeader {
                    path: path.to_path_buf(),
                    chunk_index,
                    source,
                }
            })?;
        let payload_start = pos + CHUNK_HEADER_SIZE;
        let payload_len = chunk_header.payload_len as usize;
        let avail = data.len() - payload_start;
        if avail < payload_len {
            return Err(SimError::TruncatedChunk {
                path: path.to_path_buf(),
                chunk_index,
                need: payload_len,
                have: avail,
            });
        }
        let payload = &data[payload_start..payload_start + payload_len];
        // Corruption gate (acceptance #2 of PR №2, hard-error flavor):
        // length mismatch or CRC mismatch refuses the whole run — the
        // backtester must never produce fills from unverified bytes.
        if !chunk_header.verify_payload(payload) {
            return Err(SimError::CorruptedChunk {
                path: path.to_path_buf(),
                chunk_index,
            });
        }
        decode_chunk(payload, &chunk_header, path, chunk_index, sink)?;
        // The bounds check above proves this is a valid position.
        pos = payload_start + payload_len;
        chunk_index += 1;
    }
    Ok(())
}

/// Decode exactly `event_count` events from a CRC-valid payload; an
/// underrun (payload ends first) or overrun (trailing bytes) is a hard
/// error (design R5: the count must be exact).
fn decode_chunk(
    payload: &[u8],
    chunk_header: &ChunkHeader,
    path: &Path,
    chunk_index: u32,
    sink: &mut impl FnMut(SimEvent),
) -> Result<(), SimError> {
    let mut off = 0usize;
    let mut decoded = 0u32;
    while decoded < chunk_header.event_count {
        if off >= payload.len() {
            return Err(SimError::EventCountMismatch {
                path: path.to_path_buf(),
                chunk_index,
                declared: chunk_header.event_count,
                decoded,
            });
        }
        let (wire, consumed) =
            decode_event(&payload[off..]).map_err(|source| SimError::EventDecode {
                path: path.to_path_buf(),
                chunk_index,
                event_index: decoded,
                offset_in_chunk: off,
                source,
            })?;
        off += consumed;
        decoded += 1;
        if let Some(ev) = sim_event_from_wire(&wire) {
            sink(ev);
        }
    }
    if off != payload.len() {
        return Err(SimError::EventCountMismatch {
            path: path.to_path_buf(),
            chunk_index,
            declared: chunk_header.event_count,
            decoded,
        });
    }
    Ok(())
}

/// Project a wire event onto the strategy-visible event model. Control
/// markers (`Gap`, `Backpressure`) map to `None` and are skipped.
#[must_use]
pub(crate) fn sim_event_from_wire(w: &WireEvent) -> Option<SimEvent> {
    match w {
        WireEvent::Book(d) => Some(SimEvent::Book {
            ts_local_ns: d.ts.local_ns,
            seq: d.seq,
            snapshot: d.snapshot,
            updates: d.updates.iter().copied().collect(),
        }),
        WireEvent::BookLarge(b) => Some(SimEvent::Book {
            ts_local_ns: b.ts.local_ns,
            seq: b.seq,
            snapshot: b.snapshot,
            updates: b.updates.to_vec(),
        }),
        WireEvent::Trade(t) => Some(SimEvent::Trade {
            ts_local_ns: t.ts.local_ns,
            seq: 0, // trades carry no venue sequence on the wire
            price: t.price,
            qty: t.qty,
            aggressor: t.aggressor,
        }),
        WireEvent::RefPrice(r) => Some(SimEvent::RefPrice {
            ts_local_ns: r.ts.local_ns,
            seq: 0,
            mark_raw: r.mark_raw,
            index_raw: r.index_raw,
        }),
        WireEvent::Funding(f) => Some(SimEvent::Funding {
            ts_local_ns: f.ts.local_ns,
            seq: 0,
            rate_e9: f.rate_e9,
        }),
        WireEvent::Gap { .. } | WireEvent::Backpressure { .. } => None,
    }
}
