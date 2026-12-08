//! Gate 10: synthetic archive → feature rows smoke test, including the
//! CRC-quarantine behavior on corrupted bytes.

use std::path::Path;

use dte_alpha::{label_rows, walk_archive, ExtractStats, FeatureConfig, FeatureExtractor};
use dte_recfmt::event::wire_from_feed;
use dte_recfmt::{
    crc32, encode_event, event_encoded_len, ChunkHeader, FileHeader, WireEvent, CHUNK_HEADER_SIZE,
    FILE_HEADER_SIZE, SCHEMA_VERSION,
};
use dte_venue::{FeedItem, SyntheticFeed, VenueFeed, VenueId};

/// `seq` of an event for chunk-header lineage (0 = no sequence identity).
fn event_seq(ev: &WireEvent) -> u64 {
    match ev {
        WireEvent::Book(d) => d.seq,
        WireEvent::BookLarge(b) => b.seq,
        _ => 0,
    }
}

/// Pack events into an in-memory recfmt archive: `DTEH` header + chunks of
/// `chunk_events` events with CRC'd payloads (same framing the recorder
/// writes).
fn build_archive(events: &[WireEvent], chunk_events: usize) -> Vec<u8> {
    let header = FileHeader::new(0, 1, 1, 1, SCHEMA_VERSION);
    let mut buf = vec![0u8; FILE_HEADER_SIZE];
    header.encode(&mut buf).expect("header fits");
    for chunk in events.chunks(chunk_events.max(1)) {
        let mut payload = Vec::new();
        let mut first_seq = 0u64;
        let mut last_seq = 0u64;
        let mut saw_seq = false;
        for ev in chunk {
            let mut eb = vec![0u8; event_encoded_len(ev)];
            let n = encode_event(ev, &mut eb).expect("event encodes");
            payload.extend_from_slice(&eb[..n]);
            let s = event_seq(ev);
            if s != 0 {
                if !saw_seq {
                    first_seq = s;
                    saw_seq = true;
                }
                last_seq = s;
            }
        }
        let ch = ChunkHeader {
            first_seq,
            last_seq,
            event_count: chunk.len() as u32,
            chunk_parser_version: 1,
            reserved: 0,
            payload_len: payload.len() as u32,
            crc32: crc32(&payload),
        };
        let mut cb = [0u8; CHUNK_HEADER_SIZE];
        ch.encode(&mut cb).expect("chunk header fits");
        buf.extend_from_slice(&cb);
        buf.extend_from_slice(&payload);
    }
    buf
}

fn synthetic_events(count: u64) -> Vec<WireEvent> {
    let mut feed = SyntheticFeed::new(VenueId(9), 42);
    let mut out = Vec::new();
    for _ in 0..count {
        match feed.poll().expect("feed yields") {
            FeedItem::Market(fe) => {
                out.push(wire_from_feed(&fe).expect("all feed events are wire-representable"));
            }
            other => panic!("unexpected feed item: {other:?}"),
        }
    }
    out
}

#[test]
fn extract_archive_smoke() {
    let cfg = FeatureConfig::default();
    let events = synthetic_events(2000); // includes the seq-1000 Replace snapshot
    let archive = build_archive(&events, 64);
    assert!(archive.len() > FILE_HEADER_SIZE + CHUNK_HEADER_SIZE);

    let mut ex = FeatureExtractor::new();
    let mut stats = ExtractStats::default();
    let mut rows = Vec::new();
    walk_archive(
        &archive,
        Path::new("<synthetic>"),
        &mut ex,
        &cfg,
        &mut stats,
        &mut rows,
    )
    .expect("synthetic archive walks cleanly");

    assert_eq!(stats.files, 1);
    assert_eq!(stats.events_read, 2000);
    assert_eq!(stats.crc_failures, 0, "CRC clean");
    assert_eq!(stats.event_count_mismatches, 0, "exact counts");
    assert_eq!(ex.apply_errors(), 0, "synthetic book never refuses");
    assert!(
        ex.last_funding_rate_e9().is_none(),
        "no funding in synthetic stream"
    );
    assert!(!rows.is_empty(), "feature rows extracted");
    assert!(ex.rows_emitted() == rows.len() as u64);

    // Labels are monotone in time: rows strictly increasing ts, labeled
    // rows (horizon 250 ms) also strictly increasing, labels present.
    for w in rows.windows(2) {
        assert!(
            w[1].ts_ms > w[0].ts_ms,
            "rows must be time-monotone: {} !< {}",
            w[0].ts_ms,
            w[1].ts_ms
        );
    }
    let labeled = label_rows(&rows, 250);
    assert!(!labeled.is_empty(), "rows have ≥250 ms futures");
    for w in labeled.windows(2) {
        assert!(w[1].ts_ms > w[0].ts_ms, "labeled rows monotone in time");
    }

    // Corruption gate: flip one payload byte in chunk 0 → the whole chunk
    // is quarantined (counted, never decoded/applied), the rest still
    // extracts.
    let mut corrupted = archive.clone();
    corrupted[FILE_HEADER_SIZE + CHUNK_HEADER_SIZE + 5] ^= 0b0001_0000;
    let mut ex2 = FeatureExtractor::new();
    let mut stats2 = ExtractStats::default();
    let mut rows2 = Vec::new();
    walk_archive(
        &corrupted,
        Path::new("<synthetic-corrupt>"),
        &mut ex2,
        &cfg,
        &mut stats2,
        &mut rows2,
    )
    .expect("corruption is a counted quarantine, not an error");
    assert_eq!(stats2.crc_failures, 1);
    assert_eq!(stats2.event_count_mismatches, 0);
    assert_eq!(
        stats2.events_read,
        2000 - 64,
        "exactly the quarantined chunk skipped"
    );
    assert!(
        rows2.len() < rows.len(),
        "corrupted chunk contributed no rows"
    );
    // Truncation inside the last chunk is a hard error, not a guess.
    let cut = &archive[..archive.len() - 3];
    let mut ex3 = FeatureExtractor::new();
    let mut stats3 = ExtractStats::default();
    let mut rows3 = Vec::new();
    assert!(walk_archive(
        cut,
        Path::new("<synthetic-truncated>"),
        &mut ex3,
        &cfg,
        &mut stats3,
        &mut rows3
    )
    .is_err());
}
