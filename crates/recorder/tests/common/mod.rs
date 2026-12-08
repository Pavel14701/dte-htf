//! Shared verification helpers for the `dte-recorder` integration tests.
//!
//! Deliberately **independent** of the recorder's own recovery code: these
//! functions walk archives from raw bytes using only `dte-recfmt`, so the
//! gates re-verify the wire contract rather than trusting recorder
//! internals.
#![allow(dead_code)]

use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use dte_recfmt::event::decode_event;
use dte_recfmt::{
    ChunkHeader, FileHeader, IdxEntry, IdxHeader, WireEvent, CHUNK_HEADER_SIZE, FILE_HEADER_SIZE,
    IDX_ENTRY_SIZE, IDX_HEADER_SIZE,
};

static TEMP_COUNTER: AtomicU32 = AtomicU32::new(0);

/// Fresh unique temp directory for one test (cleaned up by the caller).
pub fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "dte-recorder-{tag}-{}-{}",
        std::process::id(),
        TEMP_COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

/// All `*.dte` files in `dir`, sorted by name (== temporal order, R7).
pub fn list_dte_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .expect("read data dir")
        .map(|e| e.expect("dir entry").path())
        .filter(|p| p.is_file() && p.extension().is_some_and(|e| e == "dte"))
        .collect();
    files.sort_by(|a, b| a.file_name().cmp(&b.file_name()));
    files
}

/// Sidecar path for a data file (`.dte` replaced by `.idx`).
pub fn idx_path_of(data_path: &Path) -> PathBuf {
    let mut p = data_path.as_os_str().to_os_string();
    p.push(".idx");
    std::path::PathBuf::from(p)
}

/// One fully verified chunk.
pub struct ChunkInfo {
    /// The decoded chunk header (fields already cross-checked).
    pub header: ChunkHeader,
    /// Absolute file offset of the payload (header excluded).
    pub payload_offset: u64,
    /// `(absolute file offset, event)` for every event in the chunk.
    pub events: Vec<(u64, WireEvent)>,
}

/// A fully verified archive file.
pub struct FileSummary {
    /// Decoded file header.
    pub header: FileHeader,
    /// Path of the file.
    pub path: PathBuf,
    /// Byte length of the file.
    pub len: u64,
    /// Chunks in file order.
    pub chunks: Vec<ChunkInfo>,
}

impl FileSummary {
    /// Flattened `(chunk_index, index_in_chunk, offset, event)` over all
    /// events, in stream order.
    pub fn events(&self) -> impl Iterator<Item = (u64, u64, u64, &WireEvent)> {
        self.chunks.iter().enumerate().flat_map(|(ci, c)| {
            c.events
                .iter()
                .enumerate()
                .map(move |(ei, (off, ev))| (ci as u64, ei as u64, *off, ev))
        })
    }

    /// Total number of decoded events.
    pub fn total_events(&self) -> u64 {
        self.chunks.iter().map(|c| c.events.len() as u64).sum()
    }
}

/// Walk one `.dte` file from raw bytes and verify every contract gate:
/// magic/schema lineage, per-chunk CRC over the exact payload, **exact**
/// `event_count` vs decodable events, exact framing (bytes fully consumed,
/// no slack), and chunks tiling the file exactly.
pub fn verify_file(path: &Path) -> FileSummary {
    let bytes = fs::read(path).expect("read data file");
    let header = FileHeader::decode(&bytes).expect("FileHeader decodes");
    let mut pos = FILE_HEADER_SIZE;
    let mut chunks = Vec::new();
    while pos < bytes.len() {
        assert!(
            pos + CHUNK_HEADER_SIZE <= bytes.len(),
            "partial chunk header at {pos} in {}",
            path.display()
        );
        let ch =
            ChunkHeader::decode(&bytes[pos..pos + CHUNK_HEADER_SIZE]).expect("ChunkHeader decodes");
        let payload_offset = pos + CHUNK_HEADER_SIZE;
        let payload_end = payload_offset + ch.payload_len as usize;
        assert!(
            payload_end <= bytes.len(),
            "chunk payload past end of file in {}",
            path.display()
        );
        let payload = &bytes[payload_offset..payload_end];
        assert!(
            ch.verify_payload(payload),
            "CRC mismatch in chunk at {pos} of {}",
            path.display()
        );
        let mut off = 0usize;
        let mut events = Vec::new();
        while off < payload.len() {
            let (ev, consumed) = decode_event(&payload[off..]).expect("event decodes inside chunk");
            events.push((payload_offset as u64 + off as u64, ev));
            off += consumed;
        }
        assert_eq!(
            events.len() as u32,
            ch.event_count,
            "event_count != decodable events in {}",
            path.display()
        );
        assert_eq!(off, payload.len(), "framing slack in {}", path.display());
        chunks.push(ChunkInfo {
            header: ch,
            payload_offset: payload_offset as u64,
            events,
        });
        pos = payload_end;
    }
    assert_eq!(
        pos,
        bytes.len(),
        "chunks do not tile the file exactly: {}",
        path.display()
    );
    FileSummary {
        header,
        path: path.to_path_buf(),
        len: bytes.len() as u64,
        chunks,
    }
}

/// Read and decode a `.idx` sidecar (header + every entry, exact framing).
pub fn read_idx(idx_path: &Path) -> Vec<IdxEntry> {
    let bytes = fs::read(idx_path).expect("read idx file");
    let h = IdxHeader::decode(&bytes).expect("IdxHeader decodes");
    assert_eq!(
        h.entry_count as usize,
        (bytes.len() - IDX_HEADER_SIZE) / IDX_ENTRY_SIZE
    );
    let mut out = Vec::with_capacity(h.entry_count as usize);
    let mut off = IDX_HEADER_SIZE;
    for _ in 0..h.entry_count {
        out.push(IdxEntry::decode(&bytes[off..]).expect("IdxEntry decodes"));
        off += IDX_ENTRY_SIZE;
    }
    assert_eq!(off, bytes.len(), "idx framing slack");
    out
}

/// Sequence of a wire event (`None` for seq-free kinds).
pub fn event_seq(ev: &WireEvent) -> Option<u64> {
    match ev {
        WireEvent::Book(d) => Some(d.seq),
        WireEvent::BookLarge(b) => Some(b.seq),
        _ => None,
    }
}

/// Venue timestamps of a wire event.
pub fn event_ts(ev: &WireEvent) -> dte_core::events::Ts {
    match ev {
        WireEvent::Book(d) => d.ts,
        WireEvent::BookLarge(b) => b.ts,
        WireEvent::Trade(t) => t.ts,
        WireEvent::RefPrice(r) => r.ts,
        WireEvent::Funding(f) => f.ts,
        WireEvent::Gap { ts, .. } | WireEvent::Backpressure { ts, .. } => *ts,
    }
}

/// Read `len` bytes at absolute offset `pos` of an open file.
pub fn read_at(f: &mut File, pos: u64, buf: &mut [u8]) {
    f.seek(SeekFrom::Start(pos)).expect("seek");
    f.read_exact(buf).expect("read at offset");
}

/// Poll one synthetic market event and return it with the recorder clock
/// value derived from its venue timestamp (`now_unix_ns = exchange_ms × 1e6`).
pub fn synthetic_item(feed: &mut dte_venue::SyntheticFeed) -> (dte_venue::FeedItem, i64) {
    use dte_venue::VenueFeed;

    let item = feed.poll().expect("synthetic feed always yields");
    let now = match &item {
        dte_venue::FeedItem::Market(dte_core::events::FeedEvent::Book(d)) => {
            d.ts.exchange_ms * 1_000_000
        }
        dte_venue::FeedItem::Market(dte_core::events::FeedEvent::BookLarge(b)) => {
            b.ts.exchange_ms * 1_000_000
        }
        other => panic!("unexpected synthetic item: {other:?}"),
    };
    (item, now)
}
