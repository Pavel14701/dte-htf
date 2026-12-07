//! File and chunk headers — lineage + integrity (`docs/recorder_design.md` D1).

use crate::crc::crc32;
use crate::{DecodeError, EncodeError};

/// File magic: `b"DTEH"`.
pub const MAGIC: [u8; 4] = *b"DTEH";
/// Current schema version. Breaking change → bump + migration note here.
pub const SCHEMA_VERSION: u16 = 1;
/// Fixed size of [`FileHeader`] on wire.
pub const FILE_HEADER_SIZE: usize = 24;
/// Fixed size of [`ChunkHeader`] on wire.
pub const CHUNK_HEADER_SIZE: usize = 32;

/// Endianness tag: 0 = little-endian (the only encoding we write).
pub const ENDIANNESS_LE: u8 = 0;

/// Per-file header — lineage lives here, not per-event (design D1:
/// +16–24 B/event × 10⁷ events/day would burn ~200 MB/day for nothing).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileHeader {
    /// Magic `DTEH` (validated on decode).
    pub magic: [u8; 4],
    /// Schema version.
    pub schema_version: u16,
    /// Endianness tag; only `ENDIANNESS_LE` (0) is valid.
    pub endianness: u8,
    /// Reserved flags; must be 0 in v1.
    pub flags: u8,
    /// File creation time (unix ns).
    pub created_unix_ns: i64,
    /// Venue id (see `dte_venue::VenueId` numbering).
    pub venue: u8,
    /// Symbol id (venue registry).
    pub symbol: u16,
    /// Parser version (venue adapter) — lineage.
    pub parser_version: u16,
    /// Filter version (data-quality filters) — lineage.
    pub filter_version: u16,
}

impl FileHeader {
    /// Header for a fresh file.
    pub fn new(
        created_unix_ns: i64,
        venue: u8,
        symbol: u16,
        parser_version: u16,
        filter_version: u16,
    ) -> FileHeader {
        FileHeader {
            magic: MAGIC,
            schema_version: SCHEMA_VERSION,
            endianness: ENDIANNESS_LE,
            flags: 0,
            created_unix_ns,
            venue,
            symbol,
            parser_version,
            filter_version,
        }
    }

    /// Encode into `out` (≥ [`FILE_HEADER_SIZE`]); returns bytes written.
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, EncodeError> {
        if out.len() < FILE_HEADER_SIZE {
            return Err(EncodeError::BufferTooSmall {
                need: FILE_HEADER_SIZE,
                have: out.len(),
            });
        }
        out[0..4].copy_from_slice(&self.magic);
        out[4..6].copy_from_slice(&self.schema_version.to_le_bytes());
        out[6] = self.endianness;
        out[7] = self.flags;
        out[8..16].copy_from_slice(&self.created_unix_ns.to_le_bytes());
        out[16] = self.venue;
        out[17..19].copy_from_slice(&self.symbol.to_le_bytes());
        out[19..21].copy_from_slice(&self.parser_version.to_le_bytes());
        out[21..23].copy_from_slice(&self.filter_version.to_le_bytes());
        out[23] = 0; // explicit pad — never compiler-chosen
        Ok(FILE_HEADER_SIZE)
    }

    /// Decode from `buf` (≥ [`FILE_HEADER_SIZE`]).
    pub fn decode(buf: &[u8]) -> Result<FileHeader, DecodeError> {
        if buf.len() < FILE_HEADER_SIZE {
            return Err(DecodeError::UnexpectedEof {
                need: FILE_HEADER_SIZE,
                have: buf.len(),
            });
        }
        let mut magic = [0u8; 4];
        magic.copy_from_slice(&buf[0..4]);
        if magic != MAGIC {
            return Err(DecodeError::BadMagic);
        }
        let schema_version = u16::from_le_bytes([buf[4], buf[5]]);
        if schema_version != SCHEMA_VERSION {
            return Err(DecodeError::UnsupportedSchema(schema_version));
        }
        let endianness = buf[6];
        if endianness != ENDIANNESS_LE {
            return Err(DecodeError::UnsupportedEndianness(endianness));
        }
        Ok(FileHeader {
            magic,
            schema_version,
            endianness,
            flags: buf[7],
            created_unix_ns: i64::from_le_bytes(buf[8..16].try_into().expect("8 bytes")),
            venue: buf[16],
            symbol: u16::from_le_bytes([buf[17], buf[18]]),
            parser_version: u16::from_le_bytes([buf[19], buf[20]]),
            filter_version: u16::from_le_bytes([buf[21], buf[22]]),
        })
    }
}

/// Per-chunk header — CRC + seq bounds + chunk-level lineage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChunkHeader {
    /// First event sequence in the chunk.
    pub first_seq: u64,
    /// Last event sequence in the chunk.
    pub last_seq: u64,
    /// Number of events in the chunk.
    pub event_count: u32,
    /// Parser version at chunk write time (may differ across chunks of one file).
    pub chunk_parser_version: u16,
    /// Reserved; must be 0.
    pub reserved: u16,
    /// Payload byte length (events only, header excluded).
    pub payload_len: u32,
    /// CRC32 (IEEE) of the payload.
    pub crc32: u32,
}

impl ChunkHeader {
    /// Encode into `out` (≥ [`CHUNK_HEADER_SIZE`]); returns bytes written.
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, EncodeError> {
        if out.len() < CHUNK_HEADER_SIZE {
            return Err(EncodeError::BufferTooSmall {
                need: CHUNK_HEADER_SIZE,
                have: out.len(),
            });
        }
        out[0..8].copy_from_slice(&self.first_seq.to_le_bytes());
        out[8..16].copy_from_slice(&self.last_seq.to_le_bytes());
        out[16..20].copy_from_slice(&self.event_count.to_le_bytes());
        out[20..22].copy_from_slice(&self.chunk_parser_version.to_le_bytes());
        out[22..24].copy_from_slice(&self.reserved.to_le_bytes());
        out[24..28].copy_from_slice(&self.payload_len.to_le_bytes());
        out[28..32].copy_from_slice(&self.crc32.to_le_bytes());
        Ok(CHUNK_HEADER_SIZE)
    }

    /// Decode from `buf` (≥ [`CHUNK_HEADER_SIZE`]).
    pub fn decode(buf: &[u8]) -> Result<ChunkHeader, DecodeError> {
        if buf.len() < CHUNK_HEADER_SIZE {
            return Err(DecodeError::UnexpectedEof {
                need: CHUNK_HEADER_SIZE,
                have: buf.len(),
            });
        }
        Ok(ChunkHeader {
            first_seq: u64::from_le_bytes(buf[0..8].try_into().expect("8 bytes")),
            last_seq: u64::from_le_bytes(buf[8..16].try_into().expect("8 bytes")),
            event_count: u32::from_le_bytes(buf[16..20].try_into().expect("4 bytes")),
            chunk_parser_version: u16::from_le_bytes([buf[20], buf[21]]),
            reserved: u16::from_le_bytes([buf[22], buf[23]]),
            payload_len: u32::from_le_bytes(buf[24..28].try_into().expect("4 bytes")),
            crc32: u32::from_le_bytes(buf[28..32].try_into().expect("4 bytes")),
        })
    }

    /// Verify the chunk payload against the recorded CRC — the corruption
    /// gate (acceptance #2: any bit flip must be caught).
    pub fn verify_payload(&self, payload: &[u8]) -> bool {
        payload.len() == self.payload_len as usize && crc32(payload) == self.crc32
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_sizes_are_pinned() {
        // Byte-length contract from the design doc — layout changes break
        // archives, so they must break this test first.
        assert_eq!(FILE_HEADER_SIZE, 24);
        assert_eq!(CHUNK_HEADER_SIZE, 32);
    }

    #[test]
    fn file_header_roundtrip_bit_identical() {
        let h = FileHeader::new(1_796_600_000_123_456_789, 1, 5, 42, 7);
        let mut buf = [0u8; FILE_HEADER_SIZE];
        let n = h.encode(&mut buf).unwrap();
        assert_eq!(n, FILE_HEADER_SIZE);
        let h2 = FileHeader::decode(&buf).unwrap();
        assert_eq!(h, h2);
        // Re-encode: bit-identical bytes.
        let mut buf2 = [0u8; FILE_HEADER_SIZE];
        h2.encode(&mut buf2).unwrap();
        assert_eq!(buf, buf2);
    }

    #[test]
    fn file_header_rejects_garbage() {
        let h = FileHeader::new(0, 1, 1, 1, 1);
        let mut buf = [0u8; FILE_HEADER_SIZE];
        h.encode(&mut buf).unwrap();
        // bad magic
        let mut bad = buf;
        bad[0] = b'X';
        assert_eq!(FileHeader::decode(&bad), Err(DecodeError::BadMagic));
        // wrong schema
        let mut bad = buf;
        bad[4] = 99;
        assert_eq!(
            FileHeader::decode(&bad),
            Err(DecodeError::UnsupportedSchema(99))
        );
        // wrong endianness
        let mut bad = buf;
        bad[6] = 1;
        assert_eq!(
            FileHeader::decode(&bad),
            Err(DecodeError::UnsupportedEndianness(1))
        );
        // truncated
        assert!(matches!(
            FileHeader::decode(&buf[..10]),
            Err(DecodeError::UnexpectedEof { .. })
        ));
    }

    #[test]
    fn chunk_header_roundtrip_and_crc_gate() {
        let payload: Vec<u8> = (0..1000u16).map(|i| (i % 253) as u8).collect();
        let ch = ChunkHeader {
            first_seq: 100,
            last_seq: 65_635,
            event_count: 65_536,
            chunk_parser_version: 3,
            reserved: 0,
            payload_len: payload.len() as u32,
            crc32: crate::crc32(&payload),
        };
        let mut buf = [0u8; CHUNK_HEADER_SIZE];
        ch.encode(&mut buf).unwrap();
        let ch2 = ChunkHeader::decode(&buf).unwrap();
        assert_eq!(ch, ch2);
        assert!(ch2.verify_payload(&payload));
        // Any single-bit flip must be detected (acceptance #2 spot check).
        let mut corrupted = payload.clone();
        corrupted[500] ^= 0b0000_0100;
        assert!(!ch2.verify_payload(&corrupted));
        // Length mismatch also fails.
        assert!(!ch2.verify_payload(&payload[..999]));
    }

    /// CRC scope proof (review flag #3): the CRC covers the **whole chunk
    /// payload**, not per-event. The payload here is a real multi-event
    /// chunk (mixed kinds, real encodings); a flip in the LAST event —
    /// far from the chunk header — must still be caught. Cost note
    /// (design D1): 4 B per 65 536-event chunk ≈ 1.5 KB/day, not
    /// 40 MB/day that per-event CRC would burn.
    #[test]
    fn chunk_crc_covers_full_multi_event_payload() {
        use crate::event::{
            decode_event, encode_event, event_encoded_len, WireEvent, EVENT_PREFIX_SIZE,
        };
        use dte_core::book::Side;
        use dte_core::events::{
            BookDelta, BookUpdate, FixedVec, FundingSample, SnapshotKind, Trade, Ts, UpdateKind,
            MAX_UPDATES_PER_EVENT,
        };
        use dte_core::fixed::{Price, Qty};

        let ts = Ts {
            exchange_ms: 1_796_600_000_000,
            push_ms: 0,
            local_ns: 0,
        };
        // Mixed-kind events: inline deltas + trades + funding + a gap.
        let mut payload: Vec<u8> = Vec::new();
        let mut lens = Vec::new();
        for i in 0..64u64 {
            let ev = match i % 4 {
                0 => {
                    let mut v: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
                    assert!(v.push(BookUpdate {
                        side: if i % 2 == 0 { Side::Bid } else { Side::Ask },
                        price: Price::from_raw(47_684_500 + i as i64).unwrap(),
                        kind: UpdateKind::Set(Qty::from_raw((100 + i) as i64).unwrap()),
                    }));
                    let e = WireEvent::Book(BookDelta {
                        ts,
                        seq: i + 1,
                        cross_seq: i + 1,
                        snapshot: SnapshotKind::None,
                        updates: v,
                    });
                    lens.push(event_encoded_len(&e));
                    e
                }
                1 => {
                    let e = WireEvent::Trade(Trade {
                        ts,
                        trade_id: i,
                        price: Price::from_raw(47_684_501 + i as i64).unwrap(),
                        qty: Qty::from_raw((i + 1) as i64).unwrap(),
                        aggressor: None,
                    });
                    lens.push(event_encoded_len(&e));
                    e
                }
                2 => {
                    let e = WireEvent::Funding(FundingSample {
                        ts,
                        rate_e9: 73_570,
                    });
                    lens.push(event_encoded_len(&e));
                    e
                }
                _ => {
                    let e = WireEvent::Gap {
                        ts,
                        from_seq: i,
                        to_seq: i + 10,
                    };
                    lens.push(event_encoded_len(&e));
                    e
                }
            };
            let mut buf = vec![0u8; event_encoded_len(&ev)];
            let n = encode_event(&ev, &mut buf).unwrap();
            assert_eq!(n, lens[lens.len() - 1]);
            payload.extend_from_slice(&buf[..n]);
        }
        // Chunk framing: no per-event CRC bytes — payload is exactly the
        // sum of event lengths (chunk-scope CRC, design D1).
        let ch = ChunkHeader {
            first_seq: 1,
            last_seq: 64,
            event_count: 64,
            chunk_parser_version: 1,
            reserved: 0,
            payload_len: payload.len() as u32,
            crc32: crate::crc32(&payload),
        };
        assert!(ch.verify_payload(&payload));
        // Flip one bit in the LAST event's payload (near the chunk end) and
        // one at an event boundary region — both detected.
        let last_start = payload.len() - lens[lens.len() - 1];
        for pos in [last_start + EVENT_PREFIX_SIZE, payload.len() - 1] {
            let mut corrupted = payload.clone();
            corrupted[pos] ^= 0b1000_0000;
            assert!(!ch.verify_payload(&corrupted), "flip at {pos} undetected");
        }
        // And the framing round-trips: all 64 events decode cleanly.
        let mut off = 0usize;
        let mut count = 0;
        while off < payload.len() {
            let (_, consumed) = decode_event(&payload[off..]).expect("decode within chunk");
            off += consumed;
            count += 1;
        }
        assert_eq!(count, 64);
        assert_eq!(off, payload.len());
    }
}
