//! Sequence-discipline gates: monotonic seq (acceptance #9) and on-read
//! dedup (acceptance #8 / design R1).

mod common;

use common::*;
use dte_core::book::Side;
use dte_replay::{
    replay_bytes, replay_files, ReplayConfig, SeqViolationKind, DEFAULT_CHECKPOINT_EVERY,
};

fn cfg() -> ReplayConfig {
    ReplayConfig {
        verify_idx: false,
        max_seq_regression_reported: 10_000,
        checkpoint_every: DEFAULT_CHECKPOINT_EVERY,
    }
}

/// Gate 9: regression and undeclared jump detected with exact kinds and
/// values; a Gap-covered jump is NOT a violation and `expected_next`
/// advances to `to_seq + 1`; a Backpressure marker advances likewise.
#[test]
fn monotonic_seq_violations_detected() {
    let events = vec![
        book_inline(1, &pair(1, 10)),
        book_inline(2, &pair(2, 11)),
        book_inline(3, &pair(3, 12)),
        book_inline(4, &pair(4, 13)),
        book_inline(5, &pair(5, 14)),
        // REGRESSION: expected 6, got 4 (not the last applied 5).
        book_inline(4, &[set(Side::Bid, MID - 64 - 8 * 64, 1)]),
        // In-order event after the regression still validates.
        book_inline(6, &pair(6, 15)),
        // UNDECLARED JUMP: expected 7, got 12.
        book_inline(12, &[set(Side::Bid, MID - 64 - 9 * 64, 1)]),
        // Gap marker covers 13..=20 → expected_next becomes 21; not a violation.
        gap(12, 20),
        book_inline(21, &pair(10, 16)),
        book_inline(22, &pair(11, 17)),
        // Backpressure marker covers 23..=25 → expected_next becomes 26.
        backpressure(3, 23, 25),
        book_inline(26, &pair(12, 18)),
    ];
    let dir = test_dir("monotonic_seq");
    let files = write_archive(&dir, "seq", &[file(BASE_TS_MS, vec![chunk(1, events)])]);
    let report = replay_files(&files, cfg()).expect("archive replays");

    assert_eq!(
        report.seq_violations,
        vec![
            dte_replay::SeqViolation {
                kind: SeqViolationKind::Regression,
                expected_next: 6,
                got: 4,
                file_seq: 0,
            },
            dte_replay::SeqViolation {
                kind: SeqViolationKind::UndeclaredJump,
                expected_next: 7,
                got: 12,
                file_seq: 0,
            },
        ],
        "exactly two violations, exact kinds and values"
    );
    assert_eq!(report.seq_violations_total, 2);
    assert_eq!(report.summary.duplicates_seen, 0);

    // Markers recorded, not treated as violations.
    assert_eq!(report.gaps.len(), 1);
    assert_eq!(report.gaps[0].from_seq, 12);
    assert_eq!(report.gaps[0].to_seq, 20);
    assert_eq!(report.gaps[0].file_seq, 0);
    assert_eq!(report.gaps[0].chunk_index, 0);
    assert_eq!(report.backpressures.len(), 1);
    assert_eq!(report.backpressures[0].dropped_count, 3);
    assert_eq!(report.summary.backpressures_seen, 1);

    // The regressed event was NOT applied (its 2 updates are missing).
    // Applied updates: events 1–5 (pair → 2 each = 10) + e7 pair (2) +
    // e8 single (1) + e10 pair (2) + e11 pair (2) + e13 pair (2) = 19.
    assert_eq!(report.summary.applied, 19);
    assert_eq!(report.events_read, 13);

    // Well-formed content: no crosses, no structural damage.
    assert_eq!(report.crossed_book_events, 0);
    assert_eq!(report.well_formed_violations, 0);
    assert_eq!(report.structural_violations, 0);

    // Cleanup best-effort.
    let _ = std::fs::remove_dir_all(&dir);
}

/// Gate 8 (design R1): 10⁵ duplicate events → `duplicates_seen == 10⁵`,
/// each sequence applied exactly once, book state identical to a replay
/// of the same stream without the duplicates.
#[test]
fn duplicates_counted_never_double_applied() {
    // Reference stream: sequences 1..=11.
    let mut reference = Vec::new();
    for s in 1..=11u64 {
        reference.push(book_inline(s, &pair((s % 20) as i64, 10 + s as i64)));
    }
    // Duplicate stream: the same events, then 100k re-sends of event 10,
    // then event 11.
    let dup_event = book_inline(10, &pair(10, 20));
    let mut with_dups: Vec<dte_recfmt::WireEvent> = Vec::with_capacity(100_012);
    for s in 1..=10u64 {
        with_dups.push(book_inline(s, &pair((s % 20) as i64, 10 + s as i64)));
    }
    for _ in 0..100_000 {
        with_dups.push(dup_event.clone());
    }
    with_dups.push(book_inline(11, &pair(11, 21)));

    let cfg = cfg();
    // Both runs go through framed single-chunk archives (real framing).
    let framed_ref = pack_single_chunk_archive(BASE_TS_MS, 1, &reference);
    let framed_dups = pack_single_chunk_archive(BASE_TS_MS, 1, &with_dups);
    let report_no_dups = replay_bytes(&framed_ref, cfg).expect("reference replays");
    let report_dups = replay_bytes(&framed_dups, cfg).expect("duplicate stream replays");

    assert_eq!(report_dups.summary.duplicates_seen, 100_000);
    assert_eq!(
        report_dups.summary.applied, report_no_dups.summary.applied,
        "each sequence applied exactly once"
    );
    assert_eq!(
        report_dups.final_book_hash, report_no_dups.final_book_hash,
        "book trajectory identical: duplicates never touched the book"
    );
    assert_eq!(
        report_dups.seq_violations_total, 0,
        "duplicates are counted in the summary, not reported as violations"
    );
    // The tripwire for double-applies must stay silent.
    assert!(!report_dups
        .seq_violations
        .iter()
        .any(|v| v.kind == SeqViolationKind::DuplicateApplied));
    assert_eq!(report_dups.events_read, 100_011);
    assert_eq!(report_no_dups.events_read, 11);
    assert_eq!(report_dups.structural_violations, 0);
    // Snapshots never used in this content.
    assert_eq!(report_dups.summary.snapshots_applied, 0);
    assert_eq!(
        report_dups.summary.overflow + report_dups.summary.invalid,
        0
    );
}
