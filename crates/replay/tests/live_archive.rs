//! Replay a REAL recorded archive (PR 3c): point `DTE_ARCHIVE_DIR` at a
//! directory produced by `record_live` (containing `sym1/`, `sym2/`, …)
//! and run the full validator + chain determinism on production data.
//!
//! ```sh
//! DTE_ARCHIVE_DIR=data/smoke cargo test -p dte-replay --test live_archive -- --ignored --nocapture
//! ```
//!
//! This is the gate 13b harness: the 24 h production run feeds the same
//! test with `DTE_ARCHIVE_DIR=data/live`.

use dte_replay::{replay_files, ReplayConfig};

#[test]
#[ignore = "set DTE_ARCHIVE_DIR to a record_live output directory"]
fn live_archive_replay_and_chain() {
    let root = std::path::PathBuf::from(
        std::env::var("DTE_ARCHIVE_DIR").expect("DTE_ARCHIVE_DIR must point at a record_live dir"),
    );
    let mut any = false;
    for sym_dir in std::fs::read_dir(&root)
        .expect("archive root readable")
        .flatten()
        .filter(|e| e.path().is_dir())
    {
        let mut files: Vec<std::path::PathBuf> = std::fs::read_dir(sym_dir.path())
            .expect("sym dir readable")
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("dte"))
            .collect();
        files.sort();
        if files.is_empty() {
            continue;
        }
        any = true;
        let cfg = ReplayConfig {
            verify_idx: true,
            checkpoint_every: 1000,
            ..ReplayConfig::default()
        };
        let r1 = replay_files(&files, cfg).expect("replay 1");
        let r2 = replay_files(&files, cfg).expect("replay 2");
        println!(
            "{:?}: files={} events={} gaps={} bp={} dup={} crossed={} chain={:x}",
            sym_dir.file_name(),
            r1.files.len(),
            r1.events_read,
            r1.gaps.len(),
            r1.backpressures.len(),
            r1.summary.duplicates_seen,
            r1.crossed_book_events,
            r1.checkpoint_chain
        );
        assert_eq!(r1, r2, "chain determinism on real archive");
        assert_eq!(r1.seq_violations_total, 0, "u-mapping exact on real data");
        assert_eq!(r1.structural_violations, 0, "book never corrupts");
        for fr in &r1.files {
            assert_eq!(fr.crc_failures, 0, "archive CRC must be clean");
            assert_eq!(fr.event_count_mismatches, 0);
        }
    }
    assert!(
        any,
        "no .dte files under {root:?} — is this a record_live dir?"
    );
}
