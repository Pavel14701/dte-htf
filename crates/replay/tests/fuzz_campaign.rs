//! Deterministic bounded fuzz campaign (acceptance #14, CI-safe portion).
//!
//! The full 24 h fuzz gate runs offline with cargo-fuzz (see
//! `crates/replay/fuzz/README.md`, corpus seeds come from real Bybit
//! recordings once PR №3 lands). This test is the seconds-fast CI gate
//! over the same code paths, entirely deterministic (seeded xorshift):
//!
//! (a) seeded single-bit flips — every decode step must return `Err` or a
//!     valid event; **never panic**;
//! (b) exhaustive truncation — for EVERY prefix length of the packed
//!     buffer, the replay must either error cleanly or fully verify; a
//!     full verify is possible exactly at event boundaries;
//! (c) chunk-header corruption — flips of crc32 / event_count /
//!     first_seq / last_seq bytes are detected by their dedicated
//!     counters.
//!
//! All counts are asserted deterministic: the campaign runs twice and the
//! stats must compare equal.

mod common;

use std::collections::BTreeSet;

use common::*;
use dte_core::events::SnapshotKind;
use dte_replay::{replay_bytes, ReplayConfig, DEFAULT_CHECKPOINT_EVERY};

/// xorshift64* — fixed seed, integer-only (same PRNG family as the
/// determinism harness).
struct Xorshift(u64);

impl Xorshift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
}

fn cfg() -> ReplayConfig {
    ReplayConfig {
        verify_idx: false,
        max_seq_regression_reported: 10_000,
        checkpoint_every: DEFAULT_CHECKPOINT_EVERY,
    }
}

/// ~20-event mixed archive: inline deltas, a Replace BookLarge snapshot,
/// Trade/Funding/RefPrice, Gap and Backpressure markers.
fn base_events() -> Vec<dte_recfmt::WireEvent> {
    let mut events = Vec::new();
    for s in 1..=9u64 {
        events.push(book_inline(s, &pair(s as i64, 10 + s as i64)));
    }
    events.push(trade(MID, 100));
    events.push(funding());
    // Gap: the venue skipped 10..=50.
    events.push(gap(9, 50));
    for s in 51..=53u64 {
        events.push(book_inline(s, &pair(s as i64, 10 + s as i64)));
    }
    events.push(ref_price());
    // Replace snapshot as BookLarge (full-state, design D4).
    events.push(book_large(
        54,
        SnapshotKind::Replace,
        (0..12).flat_map(|i| pair(i, 20 + i).to_vec()).collect(),
    ));
    // Backpressure: the recorder dropped 55..=56.
    events.push(backpressure(2, 54, 56));
    for s in 57..=58u64 {
        events.push(book_inline(s, &pair(s as i64, 10 + s as i64)));
    }
    events
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
struct FuzzStats {
    bitflip_rounds: u64,
    bitflip_events_ok: u64,
    bitflip_walk_err: u64,
    bitflip_walk_clean: u64,
    trunc_prefixes: u64,
    trunc_replay_ok: u64,
    trunc_replay_err: u64,
    clean_prefixes: BTreeSet<usize>,
    crc_flip_rounds: u64,
    crc_flip_detected: u64,
    count_flip_rounds: u64,
    count_flip_detected: u64,
    seq_flip_rounds: u64,
    seq_flip_detected: u64,
}

/// Walk-decode a byte buffer front to back. Every step is `Ok(valid
/// event)` or `Err` — a panic fails the test. Returns
/// `(events_ok, errored, fully_consumed)`.
fn decode_walk(buf: &[u8]) -> (u64, bool, bool) {
    let mut off = 0usize;
    let mut events_ok = 0u64;
    while off < buf.len() {
        match dte_recfmt::decode_event(&buf[off..]) {
            Ok((_ev, consumed)) => {
                assert!(consumed > 0, "decode consumed zero bytes — infinite loop");
                off += consumed;
                events_ok += 1;
            }
            Err(_) => return (events_ok, true, false),
        }
    }
    (events_ok, false, true)
}

fn run_campaign(seed: u64) -> FuzzStats {
    let events = base_events();
    let archive = pack_single_chunk_archive(BASE_TS_MS, 1, &events);
    let payload_start = dte_recfmt::FILE_HEADER_SIZE + dte_recfmt::CHUNK_HEADER_SIZE;

    // Sanity: the pristine archive replays clean.
    let clean = replay_bytes(&archive, cfg()).expect("base archive replays");
    assert_eq!(clean.events_read, events.len() as u64);
    assert_eq!(clean.files[0].crc_failures, 0);
    assert_eq!(clean.structural_violations, 0);
    assert_eq!(clean.well_formed_violations, 0);
    assert_eq!(clean.seq_violations_total, 0);

    // (a) seeded single-bit flips ------------------------------------
    const BITFLIP_ROUNDS: u64 = 4096;
    let mut rng = Xorshift(seed);
    let mut stats = FuzzStats {
        bitflip_rounds: BITFLIP_ROUNDS,
        ..Default::default()
    };
    // Mutable copy: flips are applied and restored byte-by-byte.
    let mut payload: Vec<u8> = archive[payload_start..].to_vec();
    let total_bits = (payload.len() * 8) as u64;
    for _ in 0..BITFLIP_ROUNDS {
        let bit = rng.next() % total_bits;
        let byte = (bit / 8) as usize;
        let mask = 1u8 << (bit % 8);
        let orig = payload[byte];
        payload[byte] = orig ^ mask;
        let (events_ok, errored, fully_consumed) = decode_walk(&payload);
        stats.bitflip_events_ok += events_ok;
        if errored {
            stats.bitflip_walk_err += 1;
        } else {
            assert!(
                fully_consumed,
                "walk neither errored nor consumed the buffer"
            );
            stats.bitflip_walk_clean += 1;
        }
        payload[byte] = orig;
    }
    assert!(stats.bitflip_events_ok > 0, "flips must sometimes decode");
    assert!(stats.bitflip_walk_err > 0, "flips must sometimes be caught");

    // (b) exhaustive truncation ---------------------------------------
    // File level: every prefix either errors cleanly or fully verifies.
    // Full verify is possible exactly at two lengths: the complete
    // archive, and the FileHeader-only prefix (a valid EMPTY archive —
    // zero chunks). Any payload truncation breaks the declared
    // payload_len / CRC.
    for len in 0..=archive.len() {
        stats.trunc_prefixes += 1;
        match replay_bytes(&archive[..len], cfg()) {
            Ok(report) => {
                stats.trunc_replay_ok += 1;
                assert!(
                    len == archive.len() || len == dte_recfmt::FILE_HEADER_SIZE,
                    "full verify only at the complete archive or the empty-archive boundary"
                );
                if len == archive.len() {
                    assert_eq!(report.events_read, events.len() as u64);
                } else {
                    assert_eq!(report.events_read, 0, "empty archive reads no events");
                    assert_eq!(report.files[0].chunks, 0);
                }
            }
            Err(_) => stats.trunc_replay_err += 1,
        }
    }
    // Payload level (framing proof): a prefix walk fully consumes the
    // prefix exactly when the prefix length is a true event boundary —
    // truncating inside an event always surfaces a clean decode error
    // (declared counts exceed available bytes), never a silently
    // re-framed event.
    let mut boundary = 0usize;
    let boundaries: BTreeSet<usize> = events
        .iter()
        .map(|ev| {
            boundary += dte_recfmt::event_encoded_len(ev);
            boundary
        })
        .collect();
    for len in 0..=payload.len() {
        let (_ok, errored, fully_consumed) = decode_walk(&payload[..len]);
        if !errored {
            assert!(fully_consumed, "walk must end at exhaustion or error");
            stats.clean_prefixes.insert(len);
        }
    }
    let mut true_boundaries = boundaries;
    true_boundaries.insert(0); // the empty prefix is trivially clean
    true_boundaries.insert(payload.len());
    assert_eq!(
        stats.clean_prefixes, true_boundaries,
        "clean full-verify prefixes must be exactly the event boundaries"
    );

    // (c) chunk-header corruption --------------------------------------
    // crc32 field: every single-bit flip of all 32 bits must be caught.
    let crc_off = dte_recfmt::FILE_HEADER_SIZE + 28;
    for bit in 0..32u32 {
        let mut corrupted = archive.clone();
        corrupted[crc_off + (bit / 8) as usize] ^= 1 << (bit % 8);
        let report = replay_bytes(&corrupted, cfg()).expect("replay continues past bad CRC");
        stats.crc_flip_rounds += 1;
        if report.files[0].crc_failures == 1 {
            stats.crc_flip_detected += 1;
        }
    }
    // event_count field: a flip in any byte mismatches the actual count.
    let count_off = dte_recfmt::FILE_HEADER_SIZE + 16;
    for byte in 0..4usize {
        let mut corrupted = archive.clone();
        corrupted[count_off + byte] ^= 0b0000_0001;
        let report = replay_bytes(&corrupted, cfg()).expect("replay continues past count flip");
        stats.count_flip_rounds += 1;
        if report.files[0].event_count_mismatches == 1 {
            stats.count_flip_detected += 1;
        }
    }
    // first_seq / last_seq fields: flips must mismatch the decoded
    // events (bytes 0, 3, 7 — low, middle, high).
    let first_off = dte_recfmt::FILE_HEADER_SIZE;
    for byte in [0usize, 3, 7] {
        for field_off in [first_off, first_off + 8] {
            let mut corrupted = archive.clone();
            corrupted[field_off + byte] ^= 0b0000_0001;
            let report = replay_bytes(&corrupted, cfg()).expect("replay continues past seq flip");
            stats.seq_flip_rounds += 1;
            if report.files[0].header_seq_mismatches == 1 {
                stats.seq_flip_detected += 1;
            }
        }
    }
    stats
}

#[test]
fn deterministic_fuzz_campaign() {
    let run1 = run_campaign(0x5EED_5EED);
    let run2 = run_campaign(0x5EED_5EED); // identical seed — must be identical

    assert_eq!(run1, run2, "campaign must be fully deterministic");

    // Exact round counts.
    assert_eq!(run1.bitflip_rounds, 4096);
    assert_eq!(run1.crc_flip_rounds, 32);
    assert_eq!(run1.count_flip_rounds, 4);
    assert_eq!(run1.seq_flip_rounds, 6);
    // Every corruption was caught by its dedicated counter.
    assert_eq!(
        run1.crc_flip_detected, 32,
        "every crc32 bit flip must be caught"
    );
    assert_eq!(
        run1.count_flip_detected, 4,
        "every event_count flip must mismatch"
    );
    assert_eq!(
        run1.seq_flip_detected, 6,
        "every first_seq/last_seq flip must mismatch"
    );
    // Truncation: exhaustive, clean, full-verify only at the end.
    assert!(run1.trunc_replay_ok >= 1);
    assert_eq!(
        run1.trunc_prefixes,
        run1.trunc_replay_ok + run1.trunc_replay_err,
        "every prefix produced a verdict"
    );
    // Bit flips: each walk produced Ok-events or a clean error, never a
    // panic; plenty of both outcomes occur over 4096 rounds.
    assert_eq!(
        run1.bitflip_walk_err + run1.bitflip_walk_clean,
        run1.bitflip_rounds
    );
    assert!(run1.bitflip_walk_err > 100);
    assert!(run1.bitflip_events_ok > 10_000);
}
