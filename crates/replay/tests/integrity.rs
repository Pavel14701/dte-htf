//! Chunk integrity gates (acceptance #2, replay side): CRC failures and
//! `event_count` mismatches are counted, never silent, and a CRC-failed
//! chunk is quarantined (its events never reach the book).

mod common;

use common::*;
use dte_replay::{replay_bytes, ReplayConfig, DEFAULT_CHECKPOINT_EVERY};

fn cfg() -> ReplayConfig {
    ReplayConfig {
        verify_idx: false,
        max_seq_regression_reported: 10_000,
        checkpoint_every: DEFAULT_CHECKPOINT_EVERY,
    }
}

fn two_chunk_archive() -> Vec<u8> {
    let chunk1: Vec<dte_recfmt::WireEvent> = (1..=5u64)
        .map(|s| book_inline(s, &pair(s as i64, 10 + s as i64)))
        .collect();
    let chunk2: Vec<dte_recfmt::WireEvent> = (6..=10u64)
        .map(|s| book_inline(s, &pair(s as i64, 10 + s as i64)))
        .collect();
    // Hand-assemble two chunks (the single-chunk helper only frames one).
    let mut out = Vec::new();
    let mut header = [0u8; dte_recfmt::FILE_HEADER_SIZE];
    let n = dte_recfmt::FileHeader::new(BASE_TS_MS, VENUE, SYMBOL, PARSER_VERSION, FILTER_VERSION)
        .encode(&mut header)
        .expect("file header");
    assert_eq!(n, dte_recfmt::FILE_HEADER_SIZE);
    out.extend_from_slice(&header);
    for events in [chunk1, chunk2] {
        let payload = pack_events(&events);
        let first = events.iter().map(wire_seq).find(|&s| s != 0).unwrap();
        let last = events
            .iter()
            .map(wire_seq)
            .filter(|&s| s != 0)
            .next_back()
            .unwrap();
        let ch = dte_recfmt::ChunkHeader {
            first_seq: first,
            last_seq: last,
            event_count: events.len() as u32,
            chunk_parser_version: 1,
            reserved: 0,
            payload_len: payload.len() as u32,
            crc32: dte_recfmt::crc32(&payload),
        };
        let mut ch_buf = [0u8; dte_recfmt::CHUNK_HEADER_SIZE];
        let n = ch.encode(&mut ch_buf).expect("chunk header");
        assert_eq!(n, dte_recfmt::CHUNK_HEADER_SIZE);
        out.extend_from_slice(&ch_buf);
        out.extend_from_slice(&payload);
    }
    out
}

#[test]
fn crc_and_count_mismatch_detected() {
    let cfg = cfg();

    // Baseline: clean archive.
    let base = two_chunk_archive();
    let clean = replay_bytes(&base, cfg).expect("clean archive replays");
    assert_eq!(clean.files[0].chunks, 2);
    assert_eq!(clean.files[0].crc_failures, 0);
    assert_eq!(clean.files[0].event_count_mismatches, 0);
    assert_eq!(clean.files[0].header_seq_mismatches, 0);
    assert_eq!(clean.events_read, 10);

    // (a) One flipped payload byte in chunk 1 → CRC failure; the chunk is
    // quarantined: only chunk 2's events are read and applied.
    let mut corrupted = base.clone();
    let payload_byte = 24 + 32 + 10; // well inside chunk 1's payload
    corrupted[payload_byte] ^= 0b0000_0100;
    let report = replay_bytes(&corrupted, cfg).expect("replay continues past bad CRC");
    assert_eq!(report.files[0].chunks, 2, "both chunk headers were walked");
    assert_eq!(report.files[0].crc_failures, 1);
    assert_eq!(report.events_read, 5, "chunk 1 quarantined, chunk 2 read");
    assert_eq!(report.files[0].events, 5);
    assert_eq!(report.files[0].event_count_mismatches, 0);
    assert_eq!(report.files[0].header_seq_mismatches, 0);
    // Chunk 2 applies on top of an empty book — still structurally sound.
    assert_eq!(report.structural_violations, 0);

    // (b) `event_count` declared LOWER than actual: 3 decoded, trailing
    // bytes → mismatch counted, chunk not quarantined.
    let mut short_count = base.clone();
    patch_event_count(&mut short_count, 0, 3);
    let report = replay_bytes(&short_count, cfg).expect("mismatched count still replays");
    assert_eq!(report.files[0].event_count_mismatches, 1);
    assert_eq!(report.files[0].crc_failures, 0);
    assert_eq!(
        report.events_read, 8,
        "3 events from chunk 1 + 5 from chunk 2"
    );

    // (c) `event_count` declared HIGHER than actual: payload ends first
    // (underrun) → mismatch counted.
    let mut long_count = base.clone();
    patch_event_count(&mut long_count, 0, 7);
    let report = replay_bytes(&long_count, cfg).expect("mismatched count still replays");
    assert_eq!(report.files[0].event_count_mismatches, 1);
    assert_eq!(report.events_read, 10, "all of chunk 1 + all of chunk 2");
}

/// Overwrite `ChunkHeader::event_count` (low u32 byte at header offset
/// 16) of chunk `index`. The chunk header itself carries no CRC, so the
/// patch survives verification — the validator must catch the mismatch
/// against the actual decoded count.
fn patch_event_count(data: &mut [u8], chunk_index: usize, new_count: u32) {
    let mut pos = dte_recfmt::FILE_HEADER_SIZE;
    for _ in 0..chunk_index {
        let payload_len = u32::from_le_bytes(
            data[pos + 24..pos + 28]
                .try_into()
                .expect("payload_len field"),
        ) as usize;
        pos += dte_recfmt::CHUNK_HEADER_SIZE + payload_len;
    }
    data[pos + 16..pos + 20].copy_from_slice(&new_count.to_le_bytes());
}
