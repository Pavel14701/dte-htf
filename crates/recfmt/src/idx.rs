//! Sidecar index format (`.idx`) — seek acceleration for replay
//! (`docs/recorder_design.md` D5 + R-decisions).
//!
//! The index is **not data** — losing it costs a linear rescan, never
//! correctness. Layout lives here (not in the recorder) so the byte
//! contract is tested once: `crates/recorder` only writes.
//!
//! One entry per [`IDX_EVERY`] events of the data file:
//! `entry[i]` = (file offset, first seq, exchange ms) of the event that
//! starts the i-th 1024-event block. Data-file offsets are u64 into the
//! file **including** its 24-byte `FileHeader`.

/// Index file magic: `b"DTEI"`.
pub const IDX_MAGIC: [u8; 4] = *b"DTEI";
/// Index schema version (independent from the data-file schema: the index
/// can be regenerated from data at any time — it is a cache, not source).
pub const IDX_SCHEMA_VERSION: u16 = 1;
/// Fixed size of [`IdxHeader`] on wire.
pub const IDX_HEADER_SIZE: usize = 16;
/// Fixed size of [`IdxEntry`] on wire.
pub const IDX_ENTRY_SIZE: usize = 24;
/// One index entry per this many data-file events (design D5).
pub const IDX_EVERY: u32 = 1024;

/// Sidecar index path convention (single source of truth — recorder AND
/// replay MUST use this function): `<data-path>.idx` next to the data file.
/// A `.dte` file `foo.dte` maps to `foo.dte.idx` (suffix append, not
/// extension replacement — distinguishes compound extensions cleanly).
pub fn sidecar_idx_path(data_path: &std::path::Path) -> std::path::PathBuf {
    let mut p = data_path.as_os_str().to_os_string();
    p.push(".idx");
    std::path::PathBuf::from(p)
}

/// Per-file index header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IdxHeader {
    /// Magic `DTEI` (validated on decode).
    pub magic: [u8; 4],
    /// Index schema version.
    pub schema_version: u16,
    /// Reserved; must be 0.
    pub reserved: u16,
    /// Number of [`IdxEntry`] records following the header.
    pub entry_count: u32,
}

impl IdxHeader {
    /// Header for a fresh index.
    pub fn new(entry_count: u32) -> IdxHeader {
        IdxHeader {
            magic: IDX_MAGIC,
            schema_version: IDX_SCHEMA_VERSION,
            reserved: 0,
            entry_count,
        }
    }

    /// Encode into `out` (≥ [`IDX_HEADER_SIZE`]); returns bytes written.
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, crate::EncodeError> {
        if out.len() < IDX_HEADER_SIZE {
            return Err(crate::EncodeError::BufferTooSmall {
                need: IDX_HEADER_SIZE,
                have: out.len(),
            });
        }
        out[0..4].copy_from_slice(&self.magic);
        out[4..6].copy_from_slice(&self.schema_version.to_le_bytes());
        out[6..8].copy_from_slice(&self.reserved.to_le_bytes());
        out[8..12].copy_from_slice(&self.entry_count.to_le_bytes());
        out[12..16].copy_from_slice(&[0u8; 4]); // explicit pad
        Ok(IDX_HEADER_SIZE)
    }

    /// Decode from `buf` (≥ [`IDX_HEADER_SIZE`]).
    pub fn decode(buf: &[u8]) -> Result<IdxHeader, crate::DecodeError> {
        if buf.len() < IDX_HEADER_SIZE {
            return Err(crate::DecodeError::UnexpectedEof {
                need: IDX_HEADER_SIZE,
                have: buf.len(),
            });
        }
        let mut magic = [0u8; 4];
        magic.copy_from_slice(&buf[0..4]);
        if magic != IDX_MAGIC {
            return Err(crate::DecodeError::BadMagic);
        }
        let schema_version = u16::from_le_bytes([buf[4], buf[5]]);
        if schema_version != IDX_SCHEMA_VERSION {
            return Err(crate::DecodeError::UnsupportedSchema(schema_version));
        }
        Ok(IdxHeader {
            magic,
            schema_version,
            reserved: u16::from_le_bytes([buf[6], buf[7]]),
            entry_count: u32::from_le_bytes(buf[8..12].try_into().expect("4 bytes")),
        })
    }
}

/// One index entry: where an event block starts in the data file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IdxEntry {
    /// Byte offset in the data file (FileHeader included).
    pub file_offset: u64,
    /// Sequence of the first event at `file_offset`.
    pub first_seq: u64,
    /// `ts_exchange` (ms) of that first event — time-based seek.
    pub exchange_ms: i64,
}

impl IdxEntry {
    /// Encode into `out` (≥ [`IDX_ENTRY_SIZE`]); returns bytes written.
    pub fn encode(&self, out: &mut [u8]) -> Result<usize, crate::EncodeError> {
        if out.len() < IDX_ENTRY_SIZE {
            return Err(crate::EncodeError::BufferTooSmall {
                need: IDX_ENTRY_SIZE,
                have: out.len(),
            });
        }
        out[0..8].copy_from_slice(&self.file_offset.to_le_bytes());
        out[8..16].copy_from_slice(&self.first_seq.to_le_bytes());
        out[16..24].copy_from_slice(&self.exchange_ms.to_le_bytes());
        Ok(IDX_ENTRY_SIZE)
    }

    /// Decode from `buf` (≥ [`IDX_ENTRY_SIZE`]).
    pub fn decode(buf: &[u8]) -> Result<IdxEntry, crate::DecodeError> {
        if buf.len() < IDX_ENTRY_SIZE {
            return Err(crate::DecodeError::UnexpectedEof {
                need: IDX_ENTRY_SIZE,
                have: buf.len(),
            });
        }
        Ok(IdxEntry {
            file_offset: u64::from_le_bytes(buf[0..8].try_into().expect("8 bytes")),
            first_seq: u64::from_le_bytes(buf[8..16].try_into().expect("8 bytes")),
            exchange_ms: i64::from_le_bytes(buf[16..24].try_into().expect("8 bytes")),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idx_sizes_are_pinned() {
        assert_eq!(IDX_HEADER_SIZE, 16);
        assert_eq!(IDX_ENTRY_SIZE, 24);
    }

    #[test]
    fn idx_header_roundtrip_bit_identical() {
        let h = IdxHeader::new(42);
        let mut buf = [0u8; IDX_HEADER_SIZE];
        let n = h.encode(&mut buf).unwrap();
        assert_eq!(n, IDX_HEADER_SIZE);
        let h2 = IdxHeader::decode(&buf).unwrap();
        assert_eq!(h, h2);
        let mut buf2 = [0u8; IDX_HEADER_SIZE];
        h2.encode(&mut buf2).unwrap();
        assert_eq!(buf, buf2);
        // bad magic / bad schema / truncated
        let mut bad = buf;
        bad[0] = b'X';
        assert_eq!(IdxHeader::decode(&bad), Err(crate::DecodeError::BadMagic));
        let mut bad = buf;
        bad[4] = 9;
        assert_eq!(
            IdxHeader::decode(&bad),
            Err(crate::DecodeError::UnsupportedSchema(9))
        );
        assert!(matches!(
            IdxHeader::decode(&buf[..8]),
            Err(crate::DecodeError::UnexpectedEof { .. })
        ));
    }

    #[test]
    fn idx_entry_roundtrip_and_sequential_layout() {
        let entries: Vec<IdxEntry> = (0..64u32)
            .map(|i| IdxEntry {
                file_offset: 24 + i as u64 * 1024 * 200, // FileHeader + i blocks
                first_seq: 1 + i as u64 * IDX_EVERY as u64,
                exchange_ms: 1_796_600_000_000 + i as i64 * 20_480,
            })
            .collect();
        let mut packed = vec![0u8; IDX_HEADER_SIZE + entries.len() * IDX_ENTRY_SIZE];
        let mut n = IdxHeader::new(entries.len() as u32)
            .encode(&mut packed)
            .unwrap();
        for e in &entries {
            n += e.encode(&mut packed[n..]).unwrap();
        }
        assert_eq!(n, packed.len());
        // Sequential decode: header + every entry, exact framing.
        let h = IdxHeader::decode(&packed).unwrap();
        assert_eq!(h.entry_count as usize, entries.len());
        let mut off = IDX_HEADER_SIZE;
        for e in &entries {
            let (d, c) = {
                let de = IdxEntry::decode(&packed[off..]).unwrap();
                (de, IDX_ENTRY_SIZE)
            };
            assert_eq!(&d, e);
            off += c;
        }
        assert_eq!(off, packed.len());
    }
}
