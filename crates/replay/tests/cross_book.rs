//! Cross-book detection (acceptance #10) with the structural vs
//! well-formed split (invariants W2): a crossed book is a data-quality
//! event; structural invariants must hold on ANY op sequence.

mod common;

use common::*;
use dte_core::book::Side;
use dte_replay::{replay_bytes, ReplayConfig, DEFAULT_CHECKPOINT_EVERY};

fn cfg() -> ReplayConfig {
    ReplayConfig {
        verify_idx: false,
        max_seq_regression_reported: 10_000,
        checkpoint_every: DEFAULT_CHECKPOINT_EVERY,
    }
}

/// Inject events that cross the book (bid ≥ ask): each crossing event is
/// counted in `crossed_book_events` and flagged by `check_well_formed`,
/// while `check_structural` stays clean — corruption and data quality are
/// different things, and that is exactly why the split exists.
#[test]
fn cross_book_injection_detected() {
    let events = vec![
        // Well-formed start.
        book_inline(
            1,
            &[set(Side::Bid, MID - 100, 5), set(Side::Ask, MID + 100, 5)],
        ),
        // INJECTION 1: best bid (MID + 250) ≥ best ask (MID + 100) → crossed.
        book_inline(2, &[set(Side::Bid, MID + 250, 3)]),
        // Recover: DELETE the crossing level — adding a worse bid would
        // leave the crossed best bid intact.
        book_inline(3, &[set(Side::Bid, MID + 250, 0)]),
        // INJECTION 2: locked book — bid == ask counts as crossed (≥).
        book_inline(4, &[set(Side::Ask, MID - 100, 1)]),
        // Recover again: delete the locked ask level.
        book_inline(5, &[set(Side::Ask, MID - 100, 0)]),
    ];
    let framed = pack_single_chunk_archive(BASE_TS_MS, 1, &events);
    let report = replay_bytes(&framed, cfg()).expect("archive replays");

    assert_eq!(report.crossed_book_events, 2, "events 2 and 4 cross/lock");
    assert_eq!(
        report.well_formed_violations, 2,
        "check_well_formed flags exactly the crossing events"
    );
    assert_eq!(
        report.structural_violations, 0,
        "per-side structure is intact throughout — NOT corruption"
    );
    assert_eq!(report.events_read, 5);
    assert_eq!(
        report.summary.applied, 6,
        "one update per event, two for event 1"
    );
    // seq discipline unaffected.
    assert_eq!(report.seq_violations_total, 0);
    assert_eq!(report.summary.duplicates_seen, 0);
}
