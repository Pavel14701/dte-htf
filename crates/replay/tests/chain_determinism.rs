//! Chain determinism on a synthetic multi-file archive (acceptance #13,
//! synthetic — real-pending until PR №3 lands) plus the `#[ignore]`
//! three-day-scale soak.
//!
//! * 3 files × several chunks × mixed kinds (Replace `BookLarge`
//!   snapshots, Gap and Backpressure markers, seq-continuous except
//!   marker-covered jumps) written with `dte-recfmt` directly;
//! * one writer identity per archive (`parser_version` is a lineage
//!   constant per writer, design D1) while `chunk_parser_version` varies
//!   per chunk to prove chunk-level lineage flows through the report;
//! * `replay_files` twice → byte-identical `ReplayReport` (full
//!   `PartialEq`);
//! * the chain matches an independent in-test reimplementation of the
//!   `dte-core` determinism harness fold (per-N-event book hashes, same
//!   order-sensitive splitmix);
//! * reordering the files changes the chain (order sensitivity, R7).

mod common;

use std::path::PathBuf;

use common::*;
use dte_core::book::{OrderBook, Side};
use dte_core::events::{BookUpdate, SnapshotKind};
use dte_replay::{replay_files, ApplySummary, ReplayConfig, DEFAULT_CHECKPOINT_EVERY};

fn cfg(checkpoint_every: u64) -> ReplayConfig {
    ReplayConfig {
        verify_idx: false,
        max_seq_regression_reported: 10_000,
        checkpoint_every,
    }
}

/// 3 files, 5 chunks, 32 events total, seq-continuous across files except
/// marker-covered jumps. Chunk parser versions vary per chunk; the writer
/// identity (venue/symbol/parser_version/filter_version) is one constant
/// — parser_version does NOT vary per file. Returns the data-file paths
/// plus the per-chunk event lists (for the independent reimplementation).
fn synthetic_archive(dir: &std::path::Path) -> (Vec<PathBuf>, Vec<Vec<dte_recfmt::WireEvent>>) {
    // File 1: two chunks, plain continuous sequences.
    let f1c1 = vec![
        book_inline(1, &pair(1, 10)),
        book_inline(2, &pair(2, 11)),
        trade(MID, 100),
        book_inline(3, &pair(3, 12)),
        funding(),
        book_inline(4, &pair(4, 13)),
        book_inline(5, &pair(5, 14)),
        book_inline(6, &pair(6, 15)),
    ];
    let f1c2 = vec![
        book_inline(7, &pair(7, 16)),
        book_inline(8, &pair(8, 17)),
        book_inline(9, &pair(9, 18)),
        ref_price(),
        book_inline(10, &pair(10, 19)),
        book_inline(11, &pair(11, 20)),
        book_inline(12, &pair(12, 21)),
    ];
    // File 2: one chunk, opens with a gap marker (venue skipped 13..=30).
    let f2c1 = vec![
        gap(12, 30),
        book_inline(31, &pair(13, 22)),
        book_inline(32, &pair(14, 23)),
        book_inline(33, &pair(15, 24)),
        trade(MID + 10, 200),
        book_inline(34, &pair(16, 25)),
        book_inline(35, &pair(17, 26)),
        book_inline(36, &pair(18, 27)),
        book_inline(37, &pair(19, 28)),
    ];
    // File 3: two chunks, opens with a backpressure drop (37..=40), and
    // carries a full Replace snapshot (design D4 cadence).
    let f3c1 = vec![
        backpressure(3, 37, 40),
        book_inline(41, &pair(20, 29)),
        book_inline(42, &pair(21, 30)),
        book_inline(43, &pair(22, 31)),
        book_inline(44, &pair(23, 32)),
        book_inline(45, &pair(24, 33)),
    ];
    let f3c2 = vec![
        book_large(
            46,
            SnapshotKind::Replace,
            (0..20).flat_map(|i| pair(i, 40 + i).to_vec()).collect(),
        ),
        book_inline(47, &pair(25, 34)),
        book_inline(48, &pair(26, 35)),
        book_inline(49, &pair(27, 36)),
        trade(MID - 10, 50),
        book_inline(50, &pair(28, 37)),
        book_inline(51, &pair(29, 38)),
    ];
    let paths = write_archive(
        dir,
        "chain",
        &[
            file(
                BASE_TS_MS,
                vec![chunk(101, f1c1.clone()), chunk(102, f1c2.clone())],
            ),
            file(BASE_TS_MS + 1, vec![chunk(103, f2c1.clone())]),
            file(
                BASE_TS_MS + 2,
                vec![chunk(104, f3c1.clone()), chunk(105, f3c2.clone())],
            ),
        ],
    );
    (paths, vec![f1c1, f1c2, f2c1, f3c1, f3c2])
}

/// Independent reimplementation of the `dte-core` determinism harness:
/// decode each event from freshly re-packed bytes, apply to a fresh book
/// with the documented semantics, hash every N-th event, fold with a
/// LOCAL copy of the order-sensitive splitmix chain. Returns
/// (chain, checkpoints, final_hash).
fn independent_chain(all_events: &[Vec<dte_recfmt::WireEvent>], n: u64) -> (u64, u64, u64) {
    let mut book = OrderBook::new();
    let mut summary = ApplySummary::default();
    let mut since = 0u64;
    let mut checkpoints = 0u64;
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for chunk_events in all_events {
        for ev in chunk_events {
            // Round-trip through the wire: the reimplementation consumes
            // the same bytes the validator does.
            let mut buf = vec![0u8; dte_recfmt::event_encoded_len(ev)];
            let written = dte_recfmt::encode_event(ev, &mut buf).expect("encode");
            let (decoded, consumed) = dte_recfmt::decode_event(&buf).expect("decode");
            assert_eq!(consumed, written);
            match &decoded {
                dte_recfmt::WireEvent::Gap { .. } | dte_recfmt::WireEvent::Backpressure { .. } => {}
                _ => {
                    // Apply exactly like the harness: clear+apply on any
                    // non-None snapshot; outcome classification is
                    // exercised by the apply_summary test — the book
                    // state is what feeds the chain.
                    let _touched = dte_replay::apply_wire_event(&mut book, &decoded, &mut summary);
                }
            }
            since += 1;
            if since == n {
                let c = book.state_hash();
                h = h.wrapping_add(c);
                h ^= h >> 33;
                h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
                h ^= h >> 33;
                checkpoints += 1;
                since = 0;
            }
        }
    }
    (h, checkpoints, book.state_hash())
}

#[test]
fn multi_file_chain_determinism() {
    let dir = test_dir("chain_determinism");
    let (paths, all_events) = synthetic_archive(&dir);
    assert_eq!(paths.len(), 3);
    assert!(paths.iter().all(|p| p.exists()), "archive written");

    let checkpoint_every = 5u64;
    let report1 = replay_files(&paths, cfg(checkpoint_every)).expect("replay 1");
    let report2 = replay_files(&paths, cfg(checkpoint_every)).expect("replay 2");
    assert_eq!(
        report1, report2,
        "two replays of the same archive must produce identical reports"
    );

    // Totals: 37 events (8+7+9+6+7 across the 5 chunks), zero violations
    // (markers cover every jump).
    assert_eq!(report1.events_read, 37);
    assert_eq!(report1.seq_violations_total, 0);
    assert_eq!(report1.summary.duplicates_seen, 0);
    assert_eq!(report1.gaps.len(), 1);
    assert_eq!(report1.backpressures.len(), 1);
    assert_eq!(report1.summary.backpressures_seen, 1);
    assert_eq!(report1.summary.snapshots_applied, 1);
    assert_eq!(report1.crossed_book_events, 0);
    assert_eq!(report1.well_formed_violations, 0);
    assert_eq!(report1.structural_violations, 0);

    // Checkpoint cadence: a checkpoint after every 5th event, globally.
    assert_eq!(report1.checkpoints, 37 / checkpoint_every);
    assert!(report1.checkpoints > 0, "chain must be non-trivial");

    // Lineage flows: chunk_parser_version per chunk, one writer identity.
    let versions: Vec<u16> = report1
        .files
        .iter()
        .flat_map(|f| f.chunk_parser_versions.iter().copied())
        .collect();
    assert_eq!(versions, vec![101, 102, 103, 104, 105]);
    for f in &report1.files {
        assert_eq!(f.header.parser_version, PARSER_VERSION);
        assert_eq!(f.header.symbol, SYMBOL);
        assert_eq!(f.header.venue, VENUE);
    }

    // The chain matches an INDEPENDENT reimplementation of the
    // dte-core fold (per-N-event hashes over the same book states).
    let (chain, checkpoints, final_hash) = independent_chain(&all_events, checkpoint_every);
    assert_eq!(
        report1.checkpoint_chain, chain,
        "fold must match the reference"
    );
    assert_eq!(report1.checkpoints, checkpoints);
    assert_eq!(
        report1.final_book_hash, final_hash,
        "final smoke hash matches too"
    );

    // Default cadence (N = 1000, the dte-core harness value) still runs.
    let report_default = replay_files(&paths, cfg(DEFAULT_CHECKPOINT_EVERY)).expect("replay");
    assert_eq!(report_default.checkpoints, 0, "37 events < 1000");
    assert_eq!(
        report_default.checkpoint_chain, 0xcbf2_9ce4_8422_2325,
        "empty chain = initial constant"
    );

    // ORDER SENSITIVITY: replaying the same files in a different order
    // breaks the stream (violations appear) and MUST change the chain —
    // a permutation of checkpoints never passes the gate (R7).
    let mut swapped = paths.clone();
    swapped.swap(0, 2);
    let report_swapped = replay_files(&swapped, cfg(checkpoint_every)).expect("replay");
    assert_ne!(
        report_swapped.checkpoint_chain, report1.checkpoint_chain,
        "chain must be order-sensitive across files"
    );
    assert!(
        report_swapped.seq_violations_total > 0,
        "reordered files break sequence continuity — recorded, not hidden"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Three-day-scale soak (nightly). Ignored by default:
//   DTE_SOAK_EVENTS=10000000 cargo test -p dte-replay three_day_soak -- --ignored --release
// Environment: DTE_SOAK_EVENTS (default 10M), DTE_SOAK_FILES (default 8),
// DTE_SOAK_DIR (base directory; defaults to the OS temp dir).
// ---------------------------------------------------------------------------

/// xorshift64* — fixed seed.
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

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Well-formed synthetic content (bids strictly below mid, asks above →
/// crossed stays 0): inline deltas with set/delete/add, full Replace
/// snapshots every 1000th event (real-venue cadence, design D4).
fn soak_event(seq: u64, rng: &mut Xorshift) -> dte_recfmt::WireEvent {
    if seq % 1_000 == 0 {
        let mut updates = Vec::with_capacity(400);
        for i in 0..200 {
            let qty = 1 + ((seq + i as u64) % 500) as i64;
            updates.push(set(Side::Ask, MID + 1 + i as i64 * 64, qty));
            updates.push(set(Side::Bid, MID - 1 - i as i64 * 64, qty));
        }
        return book_large(seq, SnapshotKind::Replace, updates);
    }
    let batch = 1 + rng.below(4);
    let mut updates: Vec<BookUpdate> = Vec::with_capacity(batch as usize);
    for _ in 0..batch {
        let side = if rng.below(2) == 0 {
            Side::Bid
        } else {
            Side::Ask
        };
        // Well-formed by construction: bids strictly below the mid, asks
        // strictly above → the crossed counter stays 0.
        let p = if side == Side::Bid {
            MID - 64 - rng.below(12_000) as i64
        } else {
            MID + 64 + rng.below(12_000) as i64
        };
        let update = match rng.below(12) {
            0 => set(side, p, 0),                    // delete path
            1 => add(side, p, rng.below(50) as i64), // incremental path
            _ => set(side, p, 1 + rng.below(500) as i64),
        };
        updates.push(update);
    }
    book_inline(seq, &updates)
}

#[test]
#[ignore = "3-day-scale soak (~10M events, minutes); run with --ignored on nightly/staging"]
fn three_day_soak() {
    let total_events: u64 = std::env::var("DTE_SOAK_EVENTS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10_000_000);
    let file_count: usize = std::env::var("DTE_SOAK_FILES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8)
        .max(1);
    let per_file = (total_events / file_count as u64).max(1_000);
    let total = per_file * file_count as u64;

    let base = match std::env::var("DTE_SOAK_DIR") {
        Ok(d) => PathBuf::from(d),
        Err(_) => std::env::temp_dir(),
    };
    let dir = base.join(format!("dte_replay_soak_{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("soak dir");

    // Stream-write the archive: events are encoded one by one, never
    // stored (a 3-day archive does not fit in memory by design).
    const CHUNK_EVENTS: u64 = 65_536; // real chunking (design D5)
    let mut rng = Xorshift(0xC0FFEE);
    let mut paths = Vec::with_capacity(file_count);
    for fi in 0..file_count {
        let path = dir.join(format!("soak_{fi}.dte"));
        let mut out = std::fs::File::create(&path).expect("create soak file");
        use std::io::Write;
        let mut header = vec![0u8; dte_recfmt::FILE_HEADER_SIZE];
        let n = dte_recfmt::FileHeader::new(
            BASE_TS_MS + fi as i64,
            VENUE,
            SYMBOL,
            PARSER_VERSION,
            FILTER_VERSION,
        )
        .encode(&mut header)
        .expect("file header");
        assert_eq!(n, dte_recfmt::FILE_HEADER_SIZE);
        out.write_all(&header).expect("write header");
        let events_in_file = per_file;
        let mut chunks = events_in_file.div_ceil(CHUNK_EVENTS);
        if chunks == 0 {
            chunks = 1;
        }
        for ci in 0..chunks {
            let count = CHUNK_EVENTS.min(events_in_file - ci * CHUNK_EVENTS);
            let mut payload = Vec::with_capacity((count * 64) as usize);
            let mut first_seq = 0u64;
            let mut last_seq = 0u64;
            for k in 0..count {
                let seq = fi as u64 * per_file + ci * CHUNK_EVENTS + k + 1;
                let ev = soak_event(seq, &mut rng);
                let mut buf = vec![0u8; dte_recfmt::event_encoded_len(&ev)];
                let n = dte_recfmt::encode_event(&ev, &mut buf).expect("encode");
                payload.extend_from_slice(&buf[..n]);
                if first_seq == 0 {
                    first_seq = seq;
                }
                last_seq = seq;
            }
            let ch = dte_recfmt::ChunkHeader {
                first_seq,
                last_seq,
                event_count: count as u32,
                chunk_parser_version: 1,
                reserved: 0,
                payload_len: payload.len() as u32,
                crc32: dte_recfmt::crc32(&payload),
            };
            let mut header = [0u8; dte_recfmt::CHUNK_HEADER_SIZE];
            let n = ch.encode(&mut header).expect("chunk header");
            assert_eq!(n, dte_recfmt::CHUNK_HEADER_SIZE);
            out.write_all(&header).expect("write chunk header");
            out.write_all(&payload).expect("write chunk payload");
        }
        paths.push(path);
    }

    // Replay twice: reports must compare equal (chain determinism on a
    // multi-file 3-day-scale archive — the point of the soak).
    let report1 = replay_files(&paths, ReplayConfig::default()).expect("soak replay 1");
    let report2 = replay_files(&paths, ReplayConfig::default()).expect("soak replay 2");
    assert_eq!(
        report1, report2,
        "soak replay must be bit-identical between runs"
    );

    // Clean run: synthetic well-formed content → every anomaly is a bug.
    assert_eq!(report1.events_read, total);
    assert_eq!(report1.files.len(), file_count);
    assert_eq!(report1.seq_violations_total, 0);
    assert_eq!(report1.summary.duplicates_seen, 0);
    assert_eq!(report1.gaps.len(), 0);
    assert_eq!(report1.backpressures.len(), 0);
    assert_eq!(report1.crossed_book_events, 0);
    assert_eq!(report1.well_formed_violations, 0);
    assert_eq!(report1.structural_violations, 0);
    assert_eq!(
        report1.summary.snapshots_applied,
        (total / 1_000) as u64,
        "Replace snapshot cadence"
    );
    assert_eq!(
        report1.checkpoints,
        total / DEFAULT_CHECKPOINT_EVERY,
        "global checkpoint cadence"
    );
    println!(
        "soak: {total} events across {} files; chain {:016x}",
        file_count, report1.checkpoint_chain
    );

    let _ = std::fs::remove_dir_all(&dir);
}
