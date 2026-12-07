//! End-to-end: `dte-recorder` writes a synthetic multi-file archive
//! (forced rotation + injected Gap + Backpressure + a duplicate), then
//! `dte-replay` validates it. The two sides were built independently
//! (parallel subagents) — this test is the integration contract:
//! recorder-side counters must agree with the replay report exactly.

use dte_recorder::{Recorder, RecorderConfig};
use dte_replay::{replay_files, ReplayConfig};
use dte_venue::feed::{FeedItem, SymbolId, VenueFeed, VenueId};
use dte_venue::SyntheticFeed;

const SYMBOL: u16 = 1;
const TOTAL_EVENTS: u64 = 5000;

/// Streams `TOTAL_EVENTS` synthetic market events through the recorder
/// with three injected anomalies:
/// * a venue Gap covering 1501..=1505 (covered-range semantics),
/// * a duplicate record at 2500 (recorder passes it through, replay deds),
/// * a recorder Backpressure covering 3501..=3503.
fn write_archive(dir: &std::path::Path) -> dte_recorder::RecorderStats {
    let mut cfg = RecorderConfig::new(dir.to_path_buf());
    cfg.venue = VenueId::BYBIT.0;
    cfg.symbol = SYMBOL;
    cfg.parser_version = 3;
    cfg.filter_version = 1;
    cfg.max_file_bytes = 32 * 1024; // forced rotation → multi-file archive
    cfg.max_file_duration_ns = i64::MAX; // size-only rotation keeps the run deterministic
    let mut rec = Recorder::open(cfg).expect("recorder open");

    let mut feed = SyntheticFeed::new(VenueId::BYBIT, 0x00C0_FFEE);
    let mut now: i64 = 1_796_600_000_000_000_000;
    let step_ns: i64 = 20_000_000; // Bybit L50 cadence

    let mut i: u64 = 1;
    while i <= TOTAL_EVENTS {
        let item = feed.poll().expect("synthetic feed is live");
        // SyntheticFeed seq == poll counter == i.
        debug_assert_eq!(seq_of(&item), i);

        if i == 1500 {
            rec.record(&item, now).expect("record 1500");
            // Venue gap: missing 1501..=1505, next seen = 1506
            // (covered-range semantics — venue/feed.rs).
            rec.record(
                &FeedItem::Gap {
                    symbol: SymbolId(SYMBOL),
                    from_seq: 1501,
                    to_seq: 1505,
                },
                now,
            )
            .expect("record gap");
            for _ in 1501..=1505 {
                let _ = feed.poll().expect("discard covered events");
            }
            i = 1506;
            now += step_ns;
            continue;
        }
        if i == 2500 {
            rec.record(&item, now).expect("record 2500");
            rec.record(&item, now).expect("record 2500 duplicate");
            i += 1;
            now += step_ns;
            continue;
        }
        if i == 3500 {
            rec.record(&item, now).expect("record 3500");
            // Our own drop: 3501..=3503 lost upstream, marker instead.
            rec.record_backpressure(3, 3501, 3503, now)
                .expect("record backpressure");
            for _ in 3501..=3503 {
                let _ = feed.poll().expect("discard dropped events");
            }
            i = 3504;
            now += step_ns;
            continue;
        }
        rec.record(&item, now).expect("record market event");
        i += 1;
        now += step_ns;
    }
    rec.close().expect("recorder close")
}

fn seq_of(item: &FeedItem) -> u64 {
    match item {
        FeedItem::Market(dte_core::events::FeedEvent::Book(d)) => d.seq,
        FeedItem::Market(dte_core::events::FeedEvent::BookLarge(b)) => b.seq,
        _ => 0,
    }
}

#[test]
fn recorder_to_replay_end_to_end() {
    let dir = std::env::temp_dir().join(format!("dte_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);

    let stats = write_archive(&dir);

    // Recorder-side sanity: all three anomalies actually written.
    // Ledger math: 5000 polled market events − 5 gap-discarded − 3
    // backpressure-discarded + 1 duplicate + 2 markers = 4995.
    let q = &stats.quality;
    assert_eq!(
        q.events_written,
        TOTAL_EVENTS - 5 - 3 + 1 + 2,
        "market − discarded + duplicate + markers"
    );
    assert_eq!(q.gaps_written, 1);
    assert_eq!(q.backpressure_markers_written, 1);
    assert_eq!(q.duplicates_seen, 1);
    assert!(q.files_rotated >= 1, "forced rotation must produce >1 file");
    assert_eq!(q.truncated_tail_bytes, 0, "clean run: nothing to recover");

    // Replay the exact ledger the recorder closed with.
    let cfg = ReplayConfig {
        verify_idx: true,
        ..ReplayConfig::default()
    };
    let report = replay_files(&stats.files, cfg).expect("replay succeeds");

    // Counter agreement across the two independently built crates.
    assert_eq!(report.files.len(), stats.files.len(), "file ledger matches");
    assert_eq!(report.events_read, q.events_written, "event ledger matches");
    assert_eq!(report.gaps.len(), 1, "exactly one gap");
    assert_eq!(report.gaps[0].from_seq, 1501);
    assert_eq!(report.gaps[0].to_seq, 1505);
    assert_eq!(report.backpressures.len(), 1, "exactly one backpressure");
    assert_eq!(report.backpressures[0].dropped_count, 3);
    assert_eq!(report.backpressures[0].from_seq, 3501);
    assert_eq!(report.backpressures[0].to_seq, 3503);
    assert_eq!(
        report.summary.duplicates_seen, 1,
        "duplicate counted once on read, never double-applied"
    );
    assert_eq!(report.summary.backpressures_seen, 1);
    // Marker-covered jumps are legitimate: zero violations.
    assert_eq!(report.seq_violations_total, 0, "no seq violations");
    assert!(report.seq_violations.is_empty());
    assert_eq!(report.structural_violations, 0, "no structural corruption");
    assert_eq!(report.well_formed_violations, 0, "no crossed book");
    assert_eq!(report.crossed_book_events, 0);
    // Lineage flows: every file carries the recorder identity.
    for fr in &report.files {
        assert_eq!(fr.header.venue, VenueId::BYBIT.0);
        assert_eq!(fr.header.symbol, SYMBOL);
        assert_eq!(fr.header.parser_version, 3);
        assert_eq!(fr.header.filter_version, 1);
        assert_eq!(fr.crc_failures, 0);
        assert_eq!(fr.event_count_mismatches, 0);
    }
    assert!(report.checkpoints > 0, "chain has checkpoints");
    assert!(
        !report.latency_metrics_valid,
        "synthetic: no latency metrics"
    );

    // Determinism: replaying the same archive twice yields an identical
    // report, and the checkpoint chain is stable.
    let report2 = replay_files(
        &stats.files,
        ReplayConfig {
            verify_idx: true,
            ..ReplayConfig::default()
        },
    )
    .expect("replay succeeds again");
    assert_eq!(report, report2, "replay is deterministic");
    assert_eq!(report.checkpoint_chain, report2.checkpoint_chain);

    let _ = std::fs::remove_dir_all(&dir);
}
