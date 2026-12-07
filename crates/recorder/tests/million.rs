//! Gate 5, scaled to CI reality: the full synthetic pipeline through the
//! recorder with full-archive replay verification (every chunk CRC +
//! exact counts + total events + zero gaps).
//!
//! Size policy (documented choice): the event count is a compile-time
//! constant — **200 000 events in debug builds, 1 000 000 in release** —
//! via `cfg!(debug_assertions)`. The test always runs (never ignored), so
//! CI gets the full pipeline in debug quickly and the gate-5 scale in
//! release/nightly without env plumbing:
//! `CARGO_TARGET_DIR=target-2a cargo test -p dte-recorder --release one_million`
//!
//! Throughput itself is gate 17's job (criterion bench); this test gates
//! correctness at volume.

mod common;

use std::fs;

use common::{idx_path_of, list_dte_files, read_idx, synthetic_item, temp_dir, verify_file};
use dte_recfmt::{IDX_ENTRY_SIZE, IDX_EVERY, IDX_HEADER_SIZE};
use dte_recorder::{Recorder, RecorderConfig};
use dte_venue::{SyntheticFeed, VenueId};

#[test]
fn one_million_events_integration() {
    let events = if cfg!(debug_assertions) {
        200_000
    } else {
        1_000_000
    };
    let dir = temp_dir("million");
    let mut rec = Recorder::open(RecorderConfig::new(dir.clone())).expect("open");
    let mut feed = SyntheticFeed::new(VenueId(1), 20_260_107);

    for _ in 0..events {
        let (item, now) = synthetic_item(&mut feed);
        rec.record(&item, now).expect("record");
    }
    let stats = rec.close().expect("close");

    // Full-archive replay verification: every file, every chunk.
    let files = list_dte_files(&dir);
    assert!(!files.is_empty());
    let mut seq_expected = 1u64;
    let mut bytes_on_disk = 0u64;
    let mut chunks_on_disk = 0u64;
    for path in &files {
        let s = verify_file(path); // CRC + exact event_count + framing everywhere
        bytes_on_disk += s.len;
        chunks_on_disk += s.chunks.len() as u64;
        let total = s.total_events();
        let mut in_file = 0u64;
        for (_, _, _, ev) in s.events() {
            match ev {
                dte_recfmt::WireEvent::Book(_) | dte_recfmt::WireEvent::BookLarge(_) => {}
                other => panic!("unexpected synthetic record: {other:?}"),
            }
            // Zero gaps: synthetic seq is dense 1..=events.
            assert_eq!(
                common::event_seq(ev),
                Some(seq_expected),
                "continuity broken at {seq_expected}"
            );
            seq_expected += 1;
            in_file += 1;
        }
        assert_eq!(total, in_file, "chunk counts sum to the file's events");

        // `.idx` valid at scale: block starts decode to the right seq.
        let entries = read_idx(&idx_path_of(path));
        assert_eq!(entries.len() as u64, total.div_ceil(IDX_EVERY as u64));
        let data = fs::read(path).expect("read data file");
        for e in &entries {
            let (ev, _) = dte_recfmt::decode_event(&data[e.file_offset as usize..])
                .expect("idx offset decodes");
            assert_eq!(common::event_seq(&ev), Some(e.first_seq));
        }
        assert_eq!(
            IDX_HEADER_SIZE + entries.len() * IDX_ENTRY_SIZE,
            fs::metadata(idx_path_of(path)).expect("idx meta").len() as usize
        );
    }
    assert_eq!(seq_expected, events + 1, "no event lost, none invented");

    // Recorder counters agree with the archive.
    assert_eq!(stats.quality.events_written, events);
    assert_eq!(stats.quality.inline_events, events - events / 1_000);
    assert_eq!(stats.quality.large_batches, events / 1_000);
    assert_eq!(stats.quality.chunks_written, chunks_on_disk);
    assert_eq!(stats.quality.files_rotated as usize, files.len());
    assert_eq!(stats.quality.bytes_written, bytes_on_disk);
    assert_eq!(stats.quality.duplicates_seen, 0);
    assert_eq!(
        stats.quality.gaps_written, 0,
        "synthetic feed has no gaps: 0 пропусков"
    );

    let _ = fs::remove_dir_all(&dir);
}
