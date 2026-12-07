//! Book-application semantics — mirrors the determinism harness in
//! `crates/core/tests/replay_determinism.rs` field-for-field (acceptance
//! #11): every `set_level`/`add_delta` outcome is classified into a
//! counter, never swallowed (`docs/invariants.md` A6).
//!
//! Snapshot receiver rule (wire-format design D4): any non-`None`
//! [`SnapshotKind`] clears the book first (clear + apply) — the receiver
//! action is identical for `Incremental` and `Replace`; the validation
//! contract differs (after a `Replace` the archive's caller may assert
//! completeness — the replay validator runs `check_structural` after every
//! applied book event, and depth is never fabricated).

use dte_core::book::{ApplyOutcome, BookError, OrderBook, Side};
use dte_core::events::{BookUpdate, SnapshotKind, UpdateKind};
use dte_recfmt::WireEvent;

/// Per-replay anomaly counters. Field-for-field the same aggregation the
/// `dte-core` replay-determinism harness performs, plus the replay-only
/// counters (`duplicates_seen`, `backpressures_seen`). The generated
/// streams of well-formed archives keep `overflow`/`invalid` at zero;
/// non-zero values are data-quality facts, not errors to hide.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct ApplySummary {
    /// Updates that mutated the book (insert / update / remove / window
    /// slide).
    pub applied: u64,
    /// Snapshot applications (book cleared before applying — any
    /// non-`None` [`SnapshotKind`]).
    pub snapshots_applied: u64,
    /// `Err(Overflow)` — checked accumulation refused the op; the book
    /// stayed intact.
    pub overflow: u64,
    /// `Err(InvalidInput)` — price ≤ 0 / qty < 0 / negative result reached
    /// the apply layer.
    pub invalid: u64,
    /// Benign: delete (`Set(0)` / `Add(≤0)`) of a level we do not track.
    pub noop_delete_unknown: u64,
    /// Update beyond the tracked window while it was full; the side was
    /// marked truncated — we never fabricate depth.
    pub ignored_truncated: u64,
    /// Duplicate sequences observed and skipped by on-read dedup (R1):
    /// counted, never double-applied (gate 8).
    pub duplicates_seen: u64,
    /// Backpressure markers observed (design R2).
    pub backpressures_seen: u64,
}

/// One book update expressed in raw `i64` units. The wire path only ever
/// produces non-negative values (recfmt decode validates `Price > 0` and
/// `Qty >= 0` before apply), but the classifier is shared with callers
/// that hold venue-native deltas — which is exactly where
/// `InvalidInput` (negative result / non-positive price) is reachable.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum RawUpdate {
    /// Absolute set; `qty_raw == 0` deletes the level.
    Set(i64),
    /// Incremental delta; a negative delta decreasing below zero is
    /// classified `InvalidInput` by the book.
    AddDelta(i64),
}

/// Apply one raw update and classify the outcome into `summary`. Mirrors
/// the harness match exactly: benign outcomes
/// (`IgnoredTruncated`/`NoopDeleteUnknown`) get their own counters, all
/// other `Ok` outcomes count as applied, `Err` outcomes classify into
/// `overflow`/`invalid` — the book state is untouched on `Err`, and
/// nothing is swallowed.
pub fn apply_raw_update(
    book: &mut OrderBook,
    side: Side,
    price_raw: i64,
    update: RawUpdate,
    summary: &mut ApplySummary,
) {
    let res = match update {
        RawUpdate::Set(q) => book.set_level(side, price_raw, q),
        RawUpdate::AddDelta(d) => book.add_delta(side, price_raw, d),
    };
    match res {
        Ok(ApplyOutcome::IgnoredTruncated) => summary.ignored_truncated += 1,
        Ok(ApplyOutcome::NoopDeleteUnknown) => summary.noop_delete_unknown += 1,
        Ok(_) => summary.applied += 1,
        Err(BookError::Overflow) => summary.overflow += 1,
        Err(BookError::InvalidInput) => summary.invalid += 1,
    }
}

/// Apply one decoded wire event to the book. Returns `true` when the event
/// was a book event that reached the apply path (inline `Book` or
/// `BookLarge`); non-book kinds (Trade/RefPrice/Funding/markers) do not
/// move the book and return `false` — the caller skips cross/structural
/// checks for them.
///
/// The update loop is the hot path of gate 18: for inline events it runs
/// on pre-built values with zero heap operations; `BookLarge` payloads
/// were allocated once at decode (the construction cost), their apply is
/// allocation-free.
pub fn apply_wire_event(book: &mut OrderBook, ev: &WireEvent, summary: &mut ApplySummary) -> bool {
    let updates: &[BookUpdate] = match ev {
        WireEvent::Book(d) => {
            if d.snapshot != SnapshotKind::None {
                book.clear();
                summary.snapshots_applied += 1;
            }
            d.updates.as_slice()
        }
        WireEvent::BookLarge(b) => {
            if b.snapshot != SnapshotKind::None {
                book.clear();
                summary.snapshots_applied += 1;
            }
            &b.updates
        }
        _ => return false,
    };
    for u in updates {
        let update = match u.kind {
            UpdateKind::Set(q) => RawUpdate::Set(q.raw()),
            UpdateKind::Add(q) => RawUpdate::AddDelta(q.raw()),
        };
        apply_raw_update(book, u.side, u.price.raw(), update, summary);
    }
    true
}
