//! `dte-recfmt` — recorder wire format (`docs/recorder_design.md`).
//!
//! The **only** crate allowed to define on-disk bytes. Everything here is
//! fixed-width little-endian with explicit padding — no `#[repr(C)]`
//! optimism, no compiler-inserted holes. Encoding is a pure integer
//! function of the event: the same event encodes to the same bytes on any
//! compiler/platform (replay determinism, `HTF_PLAN` I.4).
//!
//! Layout summary (see the design doc for rationale):
//! * [`FileHeader`] — 24 B at offset 0: magic, schema version, endianness,
//!   lineage (venue, symbol, parser/filter versions);
//! * [`ChunkHeader`] — 32 B before each chunk: seq bounds, event count,
//!   payload length, CRC32 (IEEE) of the payload;
//! * event: 44 B prefix (kind, flags, ts×3, seq×2) + kind payload.
//!   `flags` bits 0..1 = [`SnapshotKind`] (D4), bit 2 = large_batch (D3);
//!   `kind = Gap` is an **inline** control-plane marker (D6).

#![warn(missing_docs)]

pub mod crc;
pub mod event;
pub mod header;
pub mod idx;

pub use crc::crc32;
pub use event::{
    decode_event, encode_event, event_encoded_len, DecodeError, EncodeError, WireEvent, WireKind,
    EVENT_PREFIX_SIZE, MAX_LARGE_BATCH_DECODE, UPDATE_WIRE_SIZE,
};
pub use header::{
    ChunkHeader, FileHeader, CHUNK_HEADER_SIZE, FILE_HEADER_SIZE, MAGIC, SCHEMA_VERSION,
};
pub use idx::{
    IdxEntry, IdxHeader, IDX_ENTRY_SIZE, IDX_EVERY, IDX_HEADER_SIZE, IDX_MAGIC, IDX_SCHEMA_VERSION,
};

/// Wire-format `UpdateKind` tags (payload byte).
pub const UPDATE_KIND_SET: u8 = 0;
/// Wire tag for the incremental update kind.
pub const UPDATE_KIND_ADD: u8 = 1;

/// Wire `Side` tags (payload byte).
pub const SIDE_BID: u8 = 0;
/// Wire tag for asks.
pub const SIDE_ASK: u8 = 1;

/// `flags` bits 0..1 carry [`SnapshotKind`] as 0/1/2.
pub const SNAPSHOT_BITS_MASK: u8 = 0b11;
/// `flags` bit 2 = large_batch marker (design D3).
pub const FLAG_LARGE_BATCH: u8 = 1 << 2;

/// Map [`SnapshotKind`] to its two flag bits.
#[inline]
pub fn snapshot_bits(k: dte_core::events::SnapshotKind) -> u8 {
    match k {
        dte_core::events::SnapshotKind::None => 0,
        dte_core::events::SnapshotKind::Incremental => 1,
        dte_core::events::SnapshotKind::Replace => 2,
    }
}

/// Inverse of [`snapshot_bits`]; `Err` on unknown bits — corrupted flags
/// must surface, not silently become `None`.
#[inline]
pub fn snapshot_from_bits(bits: u8) -> Result<dte_core::events::SnapshotKind, DecodeError> {
    match bits {
        0 => Ok(dte_core::events::SnapshotKind::None),
        1 => Ok(dte_core::events::SnapshotKind::Incremental),
        2 => Ok(dte_core::events::SnapshotKind::Replace),
        _ => Err(DecodeError::UnknownSnapshotBits(bits)),
    }
}
