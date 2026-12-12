//! Rotation gates (16, 16b): forced size rotation across multiple files
//! and time-based rotation.

mod common;

use std::fs;

use common::{
    idx_path_of, list_dte_files, read_idx, synthetic_item, temp_dir, verify_file, FileSummary,
};
use dte_recfmt::{FILE_HEADER_SIZE, IDX_EVERY};
use dte_recorder::{Recorder, RecorderConfig};
use dte_venue::{SyntheticFeed, VenueId};

/// Gate 16: size-forced rotation across ≥ 3 files. Asserts lexicographic
/// order == temporal order, seq continuity across files, per-file lineage,
/// full chunk verification everywhere and `.idx` entries that land exactly
/// on event starts.
#[test]
fn forced_rotation_multi_file() {
    let dir = temp_dir("forced-rotation");
    let cfg = RecorderConfig {
        // ~1.4k synthetic events per file (mix of ~62 B deltas and 7.2 KB
        // snapshots) → each file holds > 1024 events so `.idx` is exercised.
        max_file_bytes: 96 * 1024,
        max_file_duration_ns: i64::MAX / 2, // time trigger never fires
        chunk_events: 256,                  // multiple chunks per file too
        ..RecorderConfig::new(dir.clone())
    };
    let (venue, symbol, parser, filter) = (
        cfg.venue,
        cfg.symbol,
        cfg.parser_version,
        cfg.filter_version,
    );
    let mut rec = Recorder::open(cfg).expect("open");
    let mut feed = SyntheticFeed::new(VenueId(1), 42);

    const EVENTS: u64 = 5_000;
    let mut first_now_per_file: Vec<i64> = Vec::new();
    for _ in 0..EVENTS {
        let (item, now) = synthetic_item(&mut feed);
        let info = rec.record(&item, now).expect("record");
        if info.file_seq as usize == first_now_per_file.len() {
            // This record lazily opened a fresh file — its `now` is the
            // FileHeader creation time.
            first_now_per_file.push(now);
        }
    }
    let stats = rec.close().expect("close");
    assert!(
        stats.files.len() >= 3,
        "expected >= 3 files, got {}",
        stats.files.len()
    );
    assert_eq!(first_now_per_file.len(), stats.files.len());

    // Lexicographic order == temporal order: sorted names, strictly
    // increasing first_seq and creation time along that order.
    let files = list_dte_files(&dir);
    assert_eq!(files.len(), stats.files.len());
    let summaries: Vec<FileSummary> = files.iter().map(|p| verify_file(p)).collect();
    for w in summaries.windows(2) {
        assert!(w[0].header.created_unix_ns < w[1].header.created_unix_ns);
        let last_seq = w[0].chunks.last().expect("non-empty file").header.last_seq;
        assert!(
            last_seq
                < w[1]
                    .chunks
                    .first()
                    .expect("non-empty file")
                    .header
                    .first_seq
        );
    }

    // Per-file FileHeader lineage (gate 15) + `.idx` verification (D5).
    for (file_seq, s) in summaries.iter().enumerate() {
        assert_eq!(s.header.venue, venue);
        assert_eq!(s.header.symbol, symbol);
        assert_eq!(s.header.parser_version, parser);
        assert_eq!(s.header.filter_version, filter);
        assert_eq!(s.header.created_unix_ns, first_now_per_file[file_seq]);
        // Every chunk verifies (done inside verify_file) and respects the
        // chunk_events cap: last chunk may be smaller, none bigger.
        for c in &s.chunks {
            assert!(c.header.event_count as usize <= 256);
            assert!(c.header.event_count > 0);
            assert!(c.header.first_seq <= c.header.last_seq);
        }

        // `.idx`: entry per block start, offsets land exactly on event
        // starts and decode to the recorded first_seq / exchange_ms.
        let entries = read_idx(&idx_path_of(&s.path));
        let total = s.total_events();
        assert_eq!(
            entries.len() as u64,
            total.div_ceil(IDX_EVERY as u64),
            "entry count for file {file_seq}"
        );
        let data = fs::read(&s.path).expect("read data file for idx check");
        for (i, e) in entries.iter().enumerate() {
            assert!(
                i as u64 * (IDX_EVERY as u64) < total,
                "entry {i} inside file"
            );
            let (ev, _consumed) = dte_recfmt::decode_event(&data[e.file_offset as usize..])
                .expect("idx offset decodes");
            assert_eq!(
                common::event_seq(&ev),
                Some(e.first_seq),
                "idx seq for entry {i}"
            );
            assert_eq!(
                common::event_ts(&ev).exchange_ms,
                e.exchange_ms,
                "idx exchange_ms for entry {i}"
            );
            assert!(e.file_offset >= FILE_HEADER_SIZE as u64);
        }
    }

    // Full-archive seq continuity: concatenated seqs == 1..=EVENTS.
    let mut expected = 1u64;
    for s in &summaries {
        for (_, _, _, ev) in s.events() {
            assert_eq!(
                common::event_seq(ev),
                Some(expected),
                "continuity at {expected}"
            );
            expected += 1;
        }
    }
    assert_eq!(expected, EVENTS + 1);

    // Nothing lost: recorder counters agree with the archive on disk.
    assert_eq!(stats.quality.events_written, EVENTS);
    assert_eq!(
        stats.quality.large_batches,
        EVENTS / 1_000,
        "synthetic Replace snapshot cadence"
    );
    assert_eq!(stats.quality.files_rotated as usize, stats.files.len());
    let bytes_on_disk: u64 = summaries.iter().map(|s| s.len).sum();
    assert_eq!(stats.quality.bytes_written, bytes_on_disk);

    let _ = fs::remove_dir_all(&dir);
}

/// Gate 16b: time-based rotation fires despite huge size budget.
#[test]
fn time_based_rotation() {
    let dir = temp_dir("time-rotation");
    let cfg = RecorderConfig {
        max_file_bytes: 1 << 40,          // size never triggers
        max_file_duration_ns: 50_000_000, // 50 ms
        chunk_events: 8,
        ..RecorderConfig::new(dir.clone())
    };
    let mut rec = Recorder::open(cfg).expect("open");
    let mut feed = SyntheticFeed::new(VenueId(1), 7);

    // Synthetic events are 20 ms apart; threshold 50 ms → the event at
    // +60 ms crosses it and is still written to the current file; rotation
    // happens on the event boundary *after* it (R3). The NEXT record opens
    // the new file, so creation times are +0/+80/+160 ms and the split is
    // [4, 4, 2] events.
    let mut infos = Vec::new();
    let mut t0 = 0i64;
    for i in 0..10 {
        let (item, now) = synthetic_item(&mut feed);
        if i == 0 {
            t0 = now;
        }
        infos.push(rec.record(&item, now).expect("record"));
    }
    let stats = rec.close().expect("close");

    let files = list_dte_files(&dir);
    assert_eq!(files.len(), 3, "two rotations expected");
    let a = verify_file(&files[0]);
    let b = verify_file(&files[1]);
    let c = verify_file(&files[2]);
    assert_eq!(a.total_events(), 4, "events until the boundary event");
    assert_eq!(b.total_events(), 4);
    assert_eq!(c.total_events(), 2);
    assert_eq!(a.header.created_unix_ns, t0);
    assert_eq!(b.header.created_unix_ns, t0 + 80_000_000);
    assert_eq!(c.header.created_unix_ns, t0 + 160_000_000);
    // RecordInfo lineage follows the splits.
    for info in &infos[..4] {
        assert_eq!(info.file_seq, 0);
    }
    for info in &infos[4..8] {
        assert_eq!(info.file_seq, 1);
        assert_eq!(info.chunk_index, 0);
    }
    for info in &infos[8..] {
        assert_eq!(info.file_seq, 2);
    }
    assert_eq!(stats.quality.files_rotated, 3);
    // Cross-file continuity: concatenated seqs == 1..=10.
    let mut expected = 1u64;
    for s in [&a, &b, &c] {
        for (_, _, _, ev) in s.events() {
            assert_eq!(common::event_seq(ev), Some(expected));
            expected += 1;
        }
    }
    assert_eq!(expected, 11);
    let _ = fs::remove_dir_all(&dir);
}

/// Review R5.2: resume-after-idle must run the duration rotation check
/// BEFORE the first append. Recovery seeds the last file as active with
/// its ORIGINAL `created_unix_ns`; the wire format has no EOF marker, so
/// a graceful close still resumes into that file. The first record after
/// a long gap must therefore rotate first and land in a FRESH file —
/// the old code buffered the event into the stale seed file and only
/// then rotated, flushing the tick into the expired file.
#[test]
fn resume_after_idle_rotates_before_first_append() {
    let dir = temp_dir("resume-idle-rotation");
    let cfg = RecorderConfig {
        max_file_bytes: 1 << 40,          // size never triggers
        max_file_duration_ns: 50_000_000, // 50 ms
        chunk_events: 8,
        ..RecorderConfig::new(dir.clone())
    };
    // Session 1: one event at t0, graceful close. No EOF marker exists,
    // so recovery will seed file #0 for continued appending.
    let mut rec = Recorder::open(cfg.clone()).expect("open");
    let mut feed = SyntheticFeed::new(VenueId(1), 11);
    let (item, t0) = synthetic_item(&mut feed);
    rec.record(&item, t0).expect("record");
    rec.close().expect("close");

    // Session 2: reopen + a record 200 ms later — 4× the file duration
    // past file #0's creation. The duration check must fire first.
    let mut rec = Recorder::open(cfg).expect("reopen");
    let (item, _) = synthetic_item(&mut feed);
    let info = rec
        .record(&item, t0 + 200_000_000)
        .expect("record after idle");
    assert_eq!(
        info.file_seq, 1,
        "first post-idle record must land in a fresh file"
    );
    rec.close().expect("close");

    let files = list_dte_files(&dir);
    assert_eq!(files.len(), 2, "stale seed file must have rotated");
    assert_eq!(
        verify_file(&files[0]).total_events(),
        1,
        "session-1 record stays in file #0"
    );
    assert_eq!(
        verify_file(&files[1]).total_events(),
        1,
        "post-idle record in file #1"
    );
    let _ = fs::remove_dir_all(&dir);
}
