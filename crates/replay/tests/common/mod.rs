//! Shared test helper: a small deterministic **test-writer** built
//! directly on `dte-recfmt` encodings (the recorder itself is PR 2a).
//! Archives written here are byte-legal: real `FileHeader`/`ChunkHeader`
//! framing, real CRC32 payloads, exact event counts — exactly what the
//! replay validator expects from real recordings.
//!
//! Determinism policy: everything is integer-derived; no time, no entropy.
#![allow(dead_code)] // shared across several test binaries; not every helper is used in each

use std::fs;
use std::path::{Path, PathBuf};

use dte_core::book::Side;
use dte_core::events::{
    BookBatch, BookDelta, BookUpdate, FixedVec, FundingSample, RefPrice, SnapshotKind, Trade, Ts,
    UpdateKind, MAX_UPDATES_PER_EVENT,
};
use dte_core::fixed::{Price, Qty};
use dte_recfmt::{
    encode_event, event_encoded_len, ChunkHeader, FileHeader, IdxEntry, IdxHeader, WireEvent,
    IDX_ENTRY_SIZE, IDX_HEADER_SIZE,
};

/// One writer identity for all files of an archive (parser_version is a
/// lineage constant per writer, design D1).
pub const VENUE: u8 = 1;
pub const SYMBOL: u16 = 5;
pub const PARSER_VERSION: u16 = 42;
pub const FILTER_VERSION: u16 = 7;
pub const BASE_TS_MS: i64 = 1_796_600_000_000;
/// Mid price for well-formed content (bids strictly below, asks above).
pub const MID: i64 = 47_684_500;

/// Deterministic timestamp: `i` ms after the base, `ts_local = 0`
/// (synthetic determinism, invariants D4).
pub fn ts(i: i64) -> Ts {
    Ts {
        exchange_ms: BASE_TS_MS + i,
        push_ms: BASE_TS_MS + i,
        local_ns: 0,
    }
}

/// `Set` update (absolute; qty 0 = delete).
pub fn set(side: Side, price_raw: i64, qty_raw: i64) -> BookUpdate {
    BookUpdate {
        side,
        price: Price::from_raw(price_raw).expect("test price > 0"),
        kind: UpdateKind::Set(Qty::from_raw(qty_raw).expect("test qty >= 0")),
    }
}

/// `Add` update (incremental, non-negative delta — wire constraint).
pub fn add(side: Side, price_raw: i64, delta_raw: i64) -> BookUpdate {
    BookUpdate {
        side,
        price: Price::from_raw(price_raw).expect("test price > 0"),
        kind: UpdateKind::Add(Qty::from_raw(delta_raw).expect("test qty >= 0")),
    }
}

/// Inline `Book` event (≤ 16 updates).
pub fn book_inline(seq: u64, updates: &[BookUpdate]) -> WireEvent {
    let mut v: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
    for u in updates {
        assert!(v.push(*u), "inline window exceeded in test content");
    }
    WireEvent::Book(BookDelta {
        ts: ts(seq as i64),
        seq,
        cross_seq: seq,
        snapshot: SnapshotKind::None,
        updates: v,
    })
}

/// Large batch (`BookLarge`): Replace snapshots and bursts.
pub fn book_large(seq: u64, snapshot: SnapshotKind, updates: Vec<BookUpdate>) -> WireEvent {
    WireEvent::BookLarge(Box::new(BookBatch {
        ts: ts(seq as i64),
        seq,
        cross_seq: seq,
        snapshot,
        updates: updates.into_boxed_slice(),
    }))
}

/// Well-formed book updates at index `k` around the mid: one bid, one ask.
pub fn pair(k: i64, qty: i64) -> [BookUpdate; 2] {
    [
        set(Side::Bid, MID - 64 - k * 64, qty),
        set(Side::Ask, MID + 64 + k * 64, qty),
    ]
}

pub fn trade(price_raw: i64, qty_raw: i64) -> WireEvent {
    WireEvent::Trade(Trade {
        ts: ts(0),
        trade_id: price_raw as u64,
        price: Price::from_raw(price_raw).expect("test price > 0"),
        qty: Qty::from_raw(qty_raw).expect("test qty >= 0"),
        aggressor: None,
    })
}

pub fn funding() -> WireEvent {
    WireEvent::Funding(FundingSample {
        ts: ts(0),
        rate_e9: 73_570,
    })
}

pub fn ref_price() -> WireEvent {
    WireEvent::RefPrice(RefPrice {
        ts: ts(0),
        mark_raw: MID,
        index_raw: MID + 123,
    })
}

/// Gap marker: the venue skipped `[from_seq, to_seq]`.
pub fn gap(from_seq: u64, to_seq: u64) -> WireEvent {
    WireEvent::Gap {
        ts: ts(from_seq as i64),
        from_seq,
        to_seq,
    }
}

/// Backpressure marker: the recorder dropped `[from_seq, to_seq]`.
pub fn backpressure(dropped_count: u64, from_seq: u64, to_seq: u64) -> WireEvent {
    WireEvent::Backpressure {
        ts: ts(from_seq as i64),
        dropped_count,
        from_seq,
        to_seq,
    }
}

/// Wire sequence of an event (mirror of the tracker's rule).
pub fn wire_seq(ev: &WireEvent) -> u64 {
    match ev {
        WireEvent::Book(d) => d.seq,
        WireEvent::BookLarge(b) => b.seq,
        _ => 0,
    }
}

/// One chunk: its own `chunk_parser_version` (lineage flows per chunk,
/// design D1) and its events.
pub struct ChunkSpec {
    pub parser_version: u16,
    pub events: Vec<WireEvent>,
}

pub fn chunk(parser_version: u16, events: Vec<WireEvent>) -> ChunkSpec {
    ChunkSpec {
        parser_version,
        events,
    }
}

/// One file of an archive. `idx_every = Some(n)` also writes an `.idx`
/// sidecar with an entry every n events (anchored only on
/// sequence-carrying events — seq-less kinds cannot be matched against
/// `first_seq`).
pub struct FileSpec {
    pub created_unix_ns: i64,
    pub chunks: Vec<ChunkSpec>,
    pub idx_every: Option<u32>,
}

pub fn file(created_unix_ns: i64, chunks: Vec<ChunkSpec>) -> FileSpec {
    FileSpec {
        created_unix_ns,
        chunks,
        idx_every: None,
    }
}

/// Encode one event and append to `payload`; returns the event's absolute
/// offset in the data file given `bytes_before_payload`.
fn append_event(ev: &WireEvent, payload: &mut Vec<u8>, bytes_before_payload: usize) -> usize {
    let off = bytes_before_payload + payload.len();
    let mut buf = vec![0u8; event_encoded_len(ev)];
    let n = encode_event(ev, &mut buf).expect("encode into sized buffer");
    payload.extend_from_slice(&buf[..n]);
    off
}

/// Write an archive (data files + optional `.idx` sidecars) into `dir`.
/// Returns the data-file paths in the same order as `files`.
pub fn write_archive(dir: &Path, stem: &str, files: &[FileSpec]) -> Vec<PathBuf> {
    fs::create_dir_all(dir).expect("create test dir");
    let mut data_paths = Vec::with_capacity(files.len());
    for (fi, spec) in files.iter().enumerate() {
        let path = dir.join(format!("{stem}_{fi}.dte"));
        let mut out: Vec<u8> = Vec::new();
        let mut header = [0u8; dte_recfmt::FILE_HEADER_SIZE];
        let n = FileHeader::new(
            spec.created_unix_ns,
            VENUE,
            SYMBOL,
            PARSER_VERSION,
            FILTER_VERSION,
        )
        .encode(&mut header)
        .expect("file header into sized buffer");
        assert_eq!(n, dte_recfmt::FILE_HEADER_SIZE);
        out.extend_from_slice(&header);

        let mut idx_entries: Vec<IdxEntry> = Vec::new();
        let mut events_in_file: u64 = 0;
        for cs in &spec.chunks {
            let header_end = out.len() + dte_recfmt::CHUNK_HEADER_SIZE;
            let mut payload: Vec<u8> = Vec::new();
            let mut first_seq: Option<u64> = None;
            let mut last_seq: Option<u64> = None;
            for ev in &cs.events {
                let abs_off = append_event(ev, &mut payload, header_end);
                let s = wire_seq(ev);
                if s != 0 {
                    if first_seq.is_none() {
                        first_seq = Some(s);
                    }
                    last_seq = Some(s);
                    if spec
                        .idx_every
                        .is_some_and(|every| events_in_file % u64::from(every) == 0)
                    {
                        idx_entries.push(IdxEntry {
                            file_offset: abs_off as u64,
                            first_seq: s,
                            exchange_ms: ts(s as i64).exchange_ms,
                        });
                    }
                }
                events_in_file += 1;
            }
            let first_seq = first_seq.expect("test chunk must contain a seq-carrying event");
            let last_seq = last_seq.expect("test chunk must contain a seq-carrying event");
            let ch = ChunkHeader {
                first_seq,
                last_seq,
                event_count: cs.events.len() as u32,
                chunk_parser_version: cs.parser_version,
                reserved: 0,
                payload_len: payload.len() as u32,
                crc32: dte_recfmt::crc32(&payload),
            };
            let mut ch_buf = [0u8; dte_recfmt::CHUNK_HEADER_SIZE];
            let n = ch
                .encode(&mut ch_buf)
                .expect("chunk header into sized buffer");
            assert_eq!(n, dte_recfmt::CHUNK_HEADER_SIZE);
            out.extend_from_slice(&ch_buf);
            out.extend_from_slice(&payload);
        }
        fs::write(&path, &out).expect("write test data file");
        data_paths.push(path.clone());

        if spec.idx_every.is_some() {
            assert!(!idx_entries.is_empty(), "idx cadence must produce entries");
            let mut idx_out = vec![0u8; IDX_HEADER_SIZE + idx_entries.len() * IDX_ENTRY_SIZE];
            let mut n = IdxHeader::new(idx_entries.len() as u32)
                .encode(&mut idx_out)
                .expect("idx header into sized buffer");
            for e in &idx_entries {
                n += e
                    .encode(&mut idx_out[n..])
                    .expect("idx entry into sized buffer");
            }
            assert_eq!(n, idx_out.len());
            let idx_path = dte_replay::sidecar_idx_path(&path);
            fs::write(idx_path, &idx_out).expect("write test idx sidecar");
        }
    }
    data_paths
}

/// Pack a list of events into a chunk payload (no headers) — used by the
/// fuzz campaign and framing checks.
pub fn pack_events(events: &[WireEvent]) -> Vec<u8> {
    let mut payload = Vec::new();
    for ev in events {
        let mut buf = vec![0u8; event_encoded_len(ev)];
        let n = encode_event(ev, &mut buf).expect("encode into sized buffer");
        payload.extend_from_slice(&buf[..n]);
    }
    payload
}

/// Full archive bytes (FileHeader + one ChunkHeader + payload) for a
/// single-chunk archive — the fuzz campaign's base buffer.
pub fn pack_single_chunk_archive(
    created_unix_ns: i64,
    parser_version: u16,
    events: &[WireEvent],
) -> Vec<u8> {
    let payload = pack_events(events);
    let first_seq = events
        .iter()
        .map(wire_seq)
        .find(|&s| s != 0)
        .expect("seq event");
    let last_seq = events
        .iter()
        .map(wire_seq)
        .filter(|&s| s != 0)
        .next_back()
        .expect("seq event");
    let mut out: Vec<u8> = Vec::new();
    let mut header = [0u8; dte_recfmt::FILE_HEADER_SIZE];
    let n = FileHeader::new(
        created_unix_ns,
        VENUE,
        SYMBOL,
        PARSER_VERSION,
        FILTER_VERSION,
    )
    .encode(&mut header)
    .expect("file header into sized buffer");
    assert_eq!(n, dte_recfmt::FILE_HEADER_SIZE);
    out.extend_from_slice(&header);
    let ch = ChunkHeader {
        first_seq,
        last_seq,
        event_count: events.len() as u32,
        chunk_parser_version: parser_version,
        reserved: 0,
        payload_len: payload.len() as u32,
        crc32: dte_recfmt::crc32(&payload),
    };
    let mut ch_buf = [0u8; dte_recfmt::CHUNK_HEADER_SIZE];
    let n = ch
        .encode(&mut ch_buf)
        .expect("chunk header into sized buffer");
    assert_eq!(n, dte_recfmt::CHUNK_HEADER_SIZE);
    out.extend_from_slice(&ch_buf);
    out.extend_from_slice(&payload);
    out
}

/// Unique temp dir per test (tests run in parallel; name disambiguates).
pub fn test_dir(name: &str) -> PathBuf {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let uniq = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "dte_replay_{}_{}_{}",
        std::process::id(),
        name,
        uniq
    ))
}
