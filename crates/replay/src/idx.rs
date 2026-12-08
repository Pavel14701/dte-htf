//! `.idx` sidecar verification (gate 16 support).
//!
//! The index is a **cache, not data** (`docs/recorder_design.md` D5) —
//! losing it costs a linear rescan, never correctness. But a *silently
//! wrong* cache is worse than no cache, so when a sidecar is present and
//! `verify_idx` is on, every recorded offset is cross-checked: the event
//! at the offset must decode, and its sequence must equal the recorded
//! `first_seq`.

use std::fs;
use std::path::{Path, PathBuf};

use dte_recfmt::{decode_event, FILE_HEADER_SIZE};
use dte_recfmt::{IdxEntry, IdxHeader, IDX_ENTRY_SIZE, IDX_HEADER_SIZE};

use crate::error::{IdxEntryReason, ReplayError};
use crate::seq::event_seq;

/// Sidecar path convention — delegates to the single source of truth in
/// dte-recfmt (review finding #3: recorder used `set_extension` (foo.idx),
/// replay used `push(".idx")` (foo.dte.idx) — mismatch meant idx verify
/// silently skipped. Both crates now share this function.)
pub fn sidecar_idx_path(data_path: &Path) -> PathBuf {
    dte_recfmt::idx::sidecar_idx_path(data_path)
}

/// Verify the `.idx` sidecar of `data_path` against the data file.
/// Every entry's `file_offset` must decode to an event whose sequence
/// equals the entry's `first_seq`. Returns the number of verified offsets
/// (equals the header's `entry_count` on success — any failure is an
/// error, never a silent partial pass).
///
/// Entries must anchor on sequence-carrying events (`Book`/`BookLarge`):
/// kinds that encode `seq = 0` on the wire (Trade, RefPrice, Funding,
/// markers) cannot be matched against `first_seq`.
pub fn verify_idx_sidecar(data_path: &Path, idx_path: &Path) -> Result<u64, ReplayError> {
    let idx_bytes = fs::read(idx_path).map_err(|source| ReplayError::Io {
        path: idx_path.to_path_buf(),
        source,
    })?;
    let data = fs::read(data_path).map_err(|source| ReplayError::Io {
        path: data_path.to_path_buf(),
        source,
    })?;
    verify_idx_bytes(&data, &idx_bytes, idx_path).map(|(_, verified)| verified)
}

/// Byte-level verification core (shared by the public fn and the
/// per-file pass of [`crate::replay_files`]). Returns
/// `(entry_count, verified_offsets)`.
pub(crate) fn verify_idx_bytes(
    data: &[u8],
    idx_bytes: &[u8],
    idx_path: &Path,
) -> Result<(u32, u64), ReplayError> {
    let idx_path = idx_path.to_path_buf();
    let header = IdxHeader::decode(idx_bytes).map_err(|source| ReplayError::IdxHeader {
        idx_path: idx_path.clone(),
        source,
    })?;
    // u64 math: entry_count ≤ 2³², × 24 B cannot overflow u64.
    let expected = IDX_HEADER_SIZE as u64 + header.entry_count as u64 * IDX_ENTRY_SIZE as u64;
    let actual = idx_bytes.len() as u64;
    if actual != expected {
        return Err(ReplayError::IdxSize {
            idx_path,
            expected,
            actual,
        });
    }
    let mut verified = 0u64;
    for i in 0..header.entry_count {
        // Size equality proven above: every entry is fully in bounds.
        let off = IDX_HEADER_SIZE + i as usize * IDX_ENTRY_SIZE;
        let entry = IdxEntry::decode(&idx_bytes[off..off + IDX_ENTRY_SIZE])
            .expect("entry bounds proven by exact size check");
        let reason = verify_one_entry(data, &entry);
        if let Some(reason) = reason {
            return Err(ReplayError::IdxEntry {
                idx_path,
                entry_index: i,
                reason,
            });
        }
        verified += 1;
    }
    Ok((header.entry_count, verified))
}

/// Verify one entry; `None` = verified.
fn verify_one_entry(data: &[u8], entry: &IdxEntry) -> Option<IdxEntryReason> {
    if entry.file_offset < FILE_HEADER_SIZE as u64 {
        return Some(IdxEntryReason::OffsetBelowHeader);
    }
    if entry.file_offset > data.len() as u64 {
        return Some(IdxEntryReason::OffsetBeyondEnd {
            offset: entry.file_offset,
            file_len: data.len() as u64,
        });
    }
    let fo = entry.file_offset as usize; // proven in range above
    let (ev, _consumed) = match decode_event(&data[fo..]) {
        Ok(res) => res,
        Err(source) => return Some(IdxEntryReason::Decode(source)),
    };
    let decoded = event_seq(&ev);
    if decoded != entry.first_seq {
        return Some(IdxEntryReason::SeqMismatch {
            recorded: entry.first_seq,
            decoded,
        });
    }
    None
}
