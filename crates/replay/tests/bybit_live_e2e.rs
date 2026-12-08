//! End-to-end on LIVE Bybit testnet data: `dte-bybit` feed → `dte-recorder`
//! → `dte-replay`. The final integration contract of PR №3a: real wire
//! JSON, real sequencing, real desert — recorded and validated by the
//! independently built pipeline.
//!
//! `#[ignore]` (network + ~2 min); run:
//! ```sh
//! CARGO_TARGET_DIR=target-3a cargo test -p dte-replay --test bybit_live_e2e -- --ignored --nocapture
//! ```

use dte_bybit::{BybitConfig, BybitFeed};
use dte_core::events::FeedEvent;
use dte_recorder::{Recorder, RecorderConfig};
use dte_replay::{replay_files, ReplayConfig};
use dte_venue::feed::{VenueFeed, VenueId};

#[test]
#[ignore = "live network test: Bybit testnet, ~2 minutes"]
fn bybit_to_recorder_to_replay_live() {
    let dir = std::env::temp_dir().join(format!("dte_bybit_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);

    // --- Feed: live testnet BTCUSDT, corpus dump on ---
    let mut fcfg = BybitConfig::new(dte_venue::feed::SymbolId(1), "BTCUSDT", true);
    fcfg.corpus_dir = Some(dir.join("corpus"));
    fcfg.corpus_max = 150;
    let mut feed = BybitFeed::connect(fcfg).expect("testnet connect");

    // --- Recorder: small files to force rotation on real data ---
    let mut rcfg = RecorderConfig::new(dir.join("archive"));
    rcfg.venue = VenueId::BYBIT.0;
    rcfg.symbol = 1;
    rcfg.parser_version = 1;
    rcfg.filter_version = 1;
    rcfg.max_file_bytes = 64 * 1024;
    rcfg.max_file_duration_ns = i64::MAX;
    let mut rec = Recorder::open(rcfg).expect("recorder open");

    // --- Collect: up to 120 s, until 60 recorded events ---
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    let mut recorded = 0u64;
    let mut reached_live = false;
    let mut saw_replace = false;
    while recorded < 60 && std::time::Instant::now() < deadline {
        reached_live |= feed.state() == dte_bybit::AdapterState::Live;
        match feed.poll() {
            Some(item) => {
                if let Some(FeedEvent::BookLarge(b)) = match &item {
                    dte_venue::feed::FeedItem::Market(ev) => Some(ev),
                    _ => None,
                } {
                    if b.snapshot != dte_core::events::SnapshotKind::None {
                        saw_replace = true;
                    }
                }
                let now_ns = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .expect("unix time")
                    .as_nanos() as i64;
                rec.record(&item, now_ns).expect("record");
                recorded += 1;
            }
            None => std::thread::sleep(std::time::Duration::from_millis(20)),
        }
    }
    let counters = feed.counters();
    let stats = rec.close().expect("recorder close");
    drop(feed);

    println!(
        "collected={recorded} reached_live={reached_live} saw_replace={saw_replace} \
         files={} malformed={} internal_drops={}",
        stats.files.len(),
        counters.malformed_messages,
        counters.internal_drops,
    );

    // Desert-tolerant assertions (testnet may be sparse — review addendum 2).
    assert!(recorded >= 20, "desert too dry even for 120 s: {recorded}");
    assert!(reached_live, "adapter must reach Live within the window");
    assert!(saw_replace, "a Replace snapshot must have been recorded");
    assert_eq!(counters.internal_drops, 0, "no internal drops allowed");

    // --- Replay: the independently built validator judges the archive ---
    // checkpoint_every=50: a 60-event desert run must still exercise the
    // chain over REAL data (gate 13b groundwork) — the 1000 default would
    // never fire here and leave the chain at its seed constant.
    let cfg = ReplayConfig {
        verify_idx: true,
        checkpoint_every: 50,
        ..ReplayConfig::default()
    };
    let report = replay_files(&stats.files, cfg).expect("replay succeeds");
    assert_eq!(report.files.len(), stats.files.len());
    assert_eq!(report.events_read, stats.quality.events_written);
    assert_eq!(report.seq_violations_total, 0, "u-mapping must be exact");
    assert_eq!(report.structural_violations, 0);
    // Cross-book from venue-native data is a data-quality event, not a
    // failure of the pipeline — but on a Replace-anchored book it should
    // not storm; desert-tolerant ceiling.
    assert!(
        report.well_formed_violations as u64 <= recorded / 4,
        "crossed storm: {} / {recorded}",
        report.well_formed_violations
    );
    for fr in &report.files {
        assert_eq!(fr.crc_failures, 0);
        assert_eq!(fr.event_count_mismatches, 0);
        assert_eq!(fr.header.parser_version, 1);
    }
    println!(
        "replay: events={} gaps={} backpressures={} dup={} crossed={} chain={:x}",
        report.events_read,
        report.gaps.len(),
        report.backpressures.len(),
        report.summary.duplicates_seen,
        report.crossed_book_events,
        report.checkpoint_chain
    );

    // Determinism on real data: identical report on the second pass.
    let report2 = replay_files(
        &stats.files,
        ReplayConfig {
            verify_idx: true,
            checkpoint_every: 50,
            ..ReplayConfig::default()
        },
    )
    .expect("replay succeeds again");
    assert_eq!(report, report2, "replay of a real archive is deterministic");

    let _ = std::fs::remove_dir_all(&dir);
}
