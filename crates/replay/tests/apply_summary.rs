//! ApplySummary aggregation (acceptance #11): every counter exercised
//! with an exact expected value, nothing swallowed. The wire decode
//! validates prices/quantities *before* apply, so `invalid` is reachable
//! only at the shared raw-update classifier (venue-native negative
//! deltas) — documented and exercised here explicitly.

mod common;

use common::*;
use dte_core::book::{OrderBook, Side};
use dte_core::events::SnapshotKind;
use dte_replay::{
    apply_raw_update, replay_bytes, ApplySummary, RawUpdate, ReplayConfig, DEFAULT_CHECKPOINT_EVERY,
};

fn cfg() -> ReplayConfig {
    ReplayConfig {
        verify_idx: false,
        max_seq_regression_reported: 10_000,
        checkpoint_every: DEFAULT_CHECKPOINT_EVERY,
    }
}

#[test]
fn apply_summary_all_fields_aggregated() {
    // Fill the ask window to MAX_LEVELS first (199 fills + the MID+500
    // level from event 1 = 200), then push one update beyond it →
    // IgnoredTruncated.
    let mut fill_asks = Vec::new();
    for i in 0..dte_core::book::MAX_LEVELS - 1 {
        fill_asks.push(set(Side::Ask, MID + 1_000 + i as i64, 1));
    }
    let events = vec![
        // Normal + benign noop deletes of unknown levels.
        book_inline(
            1,
            &[
                set(Side::Bid, MID - 100, 5),
                set(Side::Ask, MID + 500, 5),
                set(Side::Bid, MID - 50, 0), // unknown → noop_delete_unknown
                set(Side::Ask, MID + 900, 0), // unknown → noop_delete_unknown
            ],
        ),
        // Overflow: two huge qty levels overflow the checked total
        // (update 1 lands — the existing level's qty is swapped out
        // first; update 2 pushes the bid-side total past i64::MAX).
        book_inline(
            2,
            &[
                set(Side::Bid, MID - 100, i64::MAX / 2),
                set(Side::Bid, MID - 200, i64::MAX / 2 + 10), // total would wrap → Overflow
            ],
        ),
        // Burst fills the whole ask window (200 levels) → applied.
        book_large(3, SnapshotKind::None, fill_asks),
        // Out-of-window price (worse than the worst tracked ask) →
        // IgnoredTruncated, side marked truncated.
        book_inline(4, &[set(Side::Ask, MID + 500_000, 1)]),
        // Replace snapshot: clear + apply (snapshots_applied), full-state
        // semantics per design D4.
        book_large(
            5,
            SnapshotKind::Replace,
            vec![set(Side::Bid, MID - 64, 7), set(Side::Ask, MID + 64, 7)],
        ),
    ];
    let framed = pack_single_chunk_archive(BASE_TS_MS, 1, &events);
    let report = replay_bytes(&framed, cfg()).expect("archive replays");
    let s = report.summary;

    assert_eq!(
        s.applied,
        2 + 1 + (dte_core::book::MAX_LEVELS as u64 - 1) + 2,
        "2 (e1) + 1 huge bid set (e2) + window fills (e3) + 2 (e5)"
    );
    assert_eq!(s.noop_delete_unknown, 2);
    assert_eq!(
        s.overflow, 1,
        "checked total accumulation refused the 2nd huge level"
    );
    assert_eq!(
        s.invalid, 0,
        "wire decode rejects negative qty before apply"
    );
    assert_eq!(s.ignored_truncated, 1);
    assert_eq!(
        s.snapshots_applied, 1,
        "the Replace snapshot cleared + applied"
    );
    assert_eq!(s.duplicates_seen, 0);
    assert_eq!(s.backpressures_seen, 0);
    assert_eq!(report.events_read, 5);
    // Content is well-formed apart from nothing: no crosses, no structural
    // damage; the truncated flag is part of the state, not a violation.
    assert_eq!(report.crossed_book_events, 0);
    assert_eq!(report.well_formed_violations, 0);
    assert_eq!(report.structural_violations, 0);
}

/// The `InvalidInput` branch of the shared classifier: wire decode
/// validates `Price > 0` and `Qty >= 0` before apply, so negative venue
/// deltas (add semantics allow them) reach the book only through
/// [`RawUpdate::AddDelta`] — the same code path the wire uses.
#[test]
fn invalid_input_classified_not_swallowed() {
    let mut book = OrderBook::new();
    let mut summary = ApplySummary::default();

    apply_raw_update(
        &mut book,
        Side::Bid,
        MID - 100,
        RawUpdate::Set(5),
        &mut summary,
    );
    assert_eq!(summary.applied, 1);

    // Negative delta beyond the level's qty → new qty < 0 → InvalidInput.
    apply_raw_update(
        &mut book,
        Side::Bid,
        MID - 100,
        RawUpdate::AddDelta(-7),
        &mut summary,
    );
    assert_eq!(summary.invalid, 1);
    // State untouched by the refused op.
    assert_eq!(book.bids().level(0), Some((MID - 100, 5)));

    // Delta to exactly zero removes the level (applied).
    apply_raw_update(
        &mut book,
        Side::Bid,
        MID - 100,
        RawUpdate::AddDelta(-5),
        &mut summary,
    );
    assert_eq!(
        summary.applied, 2,
        "Removal counts as applied (harness semantics)"
    );
    assert!(book.bids().is_empty());

    // Non-positive price through the raw path → InvalidInput.
    apply_raw_update(&mut book, Side::Bid, 0, RawUpdate::Set(1), &mut summary);
    assert_eq!(summary.invalid, 2);

    // Benign negative delta on an unknown level → noop.
    apply_raw_update(
        &mut book,
        Side::Bid,
        MID - 300,
        RawUpdate::AddDelta(-1),
        &mut summary,
    );
    assert_eq!(summary.noop_delete_unknown, 1);
}
