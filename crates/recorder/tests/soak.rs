//! `soak_24h` — long-running soak (design R8: nightly/staging only,
//! `#[ignore]`d in the default suite).
//!
//! Drives a synthetic feed through the recorder with **production
//! thresholds** (512 MB / 1 h rotation, 65 536-event chunks), deriving the
//! clock from venue timestamps (20 ms tick → ~180k events per hourly file,
//! ~24 files per 24 h), then verifies the whole archive.
//!
//! Event count comes from `DTE_SOAK_EVENTS` (default 4 320 000 ≈ 24 h of
//! the synthetic feed at full speed; CPU-bound, not wall-clock-bound).
//!
//! Runbook:
//! ```sh
//! # full 24 h soak (release):
//! DTE_SOAK_EVENTS=4320000 CARGO_TARGET_DIR=target-2a cargo test -p dte-recorder --release soak_24h -- --ignored --nocapture
//! # smoke the soak path (~2 min):
//! DTE_SOAK_EVENTS=100000 CARGO_TARGET_DIR=target-2a cargo test -p dte-recorder --release soak_24h -- --ignored --nocapture
//! ```

mod common;

use std::fs;

use common::{idx_path_of, list_dte_files, read_idx, synthetic_item, temp_dir, verify_file};
use dte_recorder::{Recorder, RecorderConfig};
use dte_venue::{SyntheticFeed, VenueId};

fn soak_events() -> u64 {
    std::env::var("DTE_SOAK_EVENTS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4_320_000)
}

#[test]
#[ignore] // nightly/staging: hours of CPU in release at the default count — see runbook above
fn soak_24h() {
    let events = soak_events();
    let dir = temp_dir("soak");
    // Production thresholds on purpose: this exercises natural rotation.
    let mut rec = Recorder::open(RecorderConfig::new(dir.clone())).expect("open");
    let mut feed = SyntheticFeed::new(VenueId(1), 0xC0FFEE);

    println!("soak: recording {events} events into {}", dir.display());
    let started = std::time::Instant::now();
    for i in 0..events {
        let (item, now) = synthetic_item(&mut feed);
        rec.record(&item, now).expect("record");
        if (i + 1) % 1_000_000 == 0 {
            println!(
                "soak: {}/{} events, {} files, {:.1}s",
                i + 1,
                events,
                rec.quality().files_rotated,
                started.elapsed().as_secs_f32()
            );
        }
    }
    let stats = rec.close().expect("close");
    println!(
        "soak: done in {:.1}s — {} files, {} chunks, {} bytes",
        started.elapsed().as_secs_f32(),
        stats.files.len(),
        stats.quality.chunks_written,
        stats.quality.bytes_written
    );

    // Full-archive verification, file by file.
    let files = list_dte_files(&dir);
    assert_eq!(files.len(), stats.files.len());
    let mut seq_expected = 1u64;
    for path in &files {
        let s = verify_file(path);
        for (_, _, _, ev) in s.events() {
            assert_eq!(
                common::event_seq(ev),
                Some(seq_expected),
                "continuity at {seq_expected}"
            );
            seq_expected += 1;
        }
        let entries = read_idx(&idx_path_of(path));
        assert_eq!(
            entries.len() as u64,
            s.total_events().div_ceil(dte_recfmt::IDX_EVERY as u64)
        );
    }
    assert_eq!(seq_expected, events + 1);
    assert_eq!(stats.quality.events_written, events);
    // Time-based rotation at 20 ms/event: 1 h = 3.6e12 ns / 2e7 ns ≈ 180k events.
    assert!(
        stats.files.len() >= (events / 180_000).max(1) as usize,
        "expected hourly rotation, got {} files for {events} events",
        stats.files.len()
    );

    let _ = fs::remove_dir_all(&dir);
}
