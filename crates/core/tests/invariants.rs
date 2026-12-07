//! Property-based invariants (`HTF_PLAN` acceptance I: «proptest инварианты 10⁵ кейсов»).
//!
//! Two families of properties:
//! * **structural** — hold for *arbitrary* op sequences (the book is a dumb
//!   container; it must never corrupt itself);
//! * **semantic** — hold for *well-formed venue streams* (bids below the
//!   mid region, asks above): no cross-book. A real single-venue L2 feed is
//!   well-formed by venue contract; crossing data is a data-quality event
//!   the replay validator detects via `is_crossed()` (acceptance: «кросс-книга 0»
//!   = validator finds 0 crosses in replayed venue data).
//!
//! Run locally for the full gate:
//! ```sh
//! DTE_PROPTEST_CASES=100000 cargo test -p dte-core --test invariants
//! ```
//! CI runs the default (256) on every push and the 10⁵ gate nightly.

use dte_core::book::{ApplyOutcome, BookError, Side, MAX_LEVELS};
use dte_core::OrderBook;
use proptest::prelude::*;

/// Case count configurable via env (CI nightly sets 100000).
fn cases() -> u32 {
    std::env::var("DTE_PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(256)
}

#[derive(Debug, Clone)]
enum Op {
    Set(Side, i64, i64),
    Add(Side, i64, i64),
    Clear,
}

fn side_strategy() -> impl Strategy<Value = Side> {
    prop_oneof![Just(Side::Bid), Just(Side::Ask)]
}

/// Arbitrary prices anywhere in the fixed-point range. Includes a small
/// share of **huge quantities** (~i64::MAX/2): corrupted/anomalous venue
/// values must surface as `Err(Overflow)`, never corrupt state.
fn arbitrary_ops() -> impl Strategy<Value = Vec<Op>> {
    let op = prop_oneof![
        4 => (side_strategy(), 1i64..4096, 0i64..1024).prop_map(|(s, p, q)| Op::Set(s, p, q)),
        4 => (side_strategy(), 1i64..4096, -1024i64..1024).prop_map(|(s, p, d)| Op::Add(s, p, d)),
        1 => (side_strategy(), 1i64..4096, (i64::MAX / 2 - 1024)..=(i64::MAX / 2))
            .prop_map(|(s, p, q)| Op::Set(s, p, q)),
        1 => (side_strategy(), 1i64..4096, (i64::MAX / 2 - 1024)..=(i64::MAX / 2))
            .prop_map(|(s, p, d)| Op::Add(s, p, d)),
        1 => Just(Op::Clear),
    ];
    proptest::collection::vec(op, 1..512)
}

/// Well-formed venue stream: a mid splits the world; bid prices stay below
/// it, ask prices at/above it. This is what a consistent single-symbol feed
/// produces (venue enforces bid < ask in its own book).
fn wellformed_ops() -> impl Strategy<Value = (i64, Vec<Op>)> {
    (512i64..3584, 1usize..512).prop_flat_map(|(m, n)| {
        (
            Just(m),
            proptest::collection::vec(
                prop_oneof![
                    // bid absolute set: price strictly below mid
                    (1i64..m, 0i64..1024).prop_map(|(p, q)| Op::Set(Side::Bid, p, q)),
                    // ask absolute set: price at/above mid
                    (m..4096i64, 0i64..1024).prop_map(|(p, q)| Op::Set(Side::Ask, p, q)),
                    // bid incremental (incl. zero/negative deltas)
                    (1i64..m, -1024i64..1024).prop_map(|(p, d)| Op::Add(Side::Bid, p, d)),
                    // ask incremental
                    (m..4096i64, -1024i64..1024).prop_map(|(p, d)| Op::Add(Side::Ask, p, d)),
                    // snapshot clear (reconnect path)
                    Just(Op::Clear),
                ],
                n,
            ),
        )
    })
}

fn apply(op: &Op, book: &mut OrderBook) {
    let res = match *op {
        Op::Set(side, p, q) => book.set_level(side, p, q),
        Op::Add(side, p, d) => book.add_delta(side, p, d),
        Op::Clear => {
            book.clear();
            Ok(ApplyOutcome::Removed)
        }
    };
    // InvalidInput only reachable for price ≤ 0 / qty < 0 — excluded by
    // strategy. **Overflow is a legitimate outcome** for huge quantities:
    // the op is rejected, state must stay intact (structural check below).
    match res {
        Ok(_) | Err(BookError::InvalidInput) | Err(BookError::Overflow) => {}
    }
}

fn check_structure(book: &OrderBook) -> Result<(), proptest::test_runner::TestCaseError> {
    book.check_structural()
        .map_err(|e| proptest::test_runner::TestCaseError::fail(format!("structure: {e}")))?;
    prop_assert!(book.bids().len() <= MAX_LEVELS);
    prop_assert!(book.asks().len() <= MAX_LEVELS);
    prop_assert!(book.bids().total_qty() >= 0);
    prop_assert!(book.asks().total_qty() >= 0);
    Ok(())
}

proptest! {
    #![proptest_config(proptest::test_runner::Config {
        cases: cases(),
        max_shrink_iters: 10_000,
        ..proptest::test_runner::Config::default()
    })]

    /// Structural invariants under arbitrary (even hostile) op sequences.
    #[test]
    fn structure_survives_arbitrary_sequences(ops in arbitrary_ops()) {
        let mut book = OrderBook::new();
        for op in &ops {
            apply(op, &mut book);
            check_structure(&book)?;
        }
    }

    /// Incremental totals always equal the recomputed sums.
    #[test]
    fn total_qty_matches_recompute(ops in arbitrary_ops()) {
        let mut book = OrderBook::new();
        for op in &ops {
            apply(op, &mut book);
            let recomputed_bids: i64 = (0..book.bids().len()).map(|i| book.bids().level(i).unwrap().1).sum();
            let recomputed_asks: i64 = (0..book.asks().len()).map(|i| book.asks().level(i).unwrap().1).sum();
            prop_assert_eq!(book.bids().total_qty(), recomputed_bids);
            prop_assert_eq!(book.asks().total_qty(), recomputed_asks);
        }
    }

    /// Determinism: same op sequence → same state hash, always.
    #[test]
    fn determinism_same_ops_same_hash(ops in arbitrary_ops()) {
        let mut a = OrderBook::new();
        let mut b = OrderBook::new();
        for op in &ops {
            apply(op, &mut a);
            apply(op, &mut b);
        }
        prop_assert_eq!(a.state_hash(), b.state_hash());
    }

    /// Well-formed venue stream never produces a crossed book.
    #[test]
    fn wellformed_stream_never_crosses((m, ops) in wellformed_ops()) {
        let mut book = OrderBook::new();
        for op in &ops {
            apply(op, &mut book);
            check_structure(&book)?;
            prop_assert!(!book.is_crossed(), "crossed book on well-formed stream (mid={m})");
        }
    }

    /// Clear resets everything.
    #[test]
    fn clear_resets_everything(ops in arbitrary_ops()) {
        let mut book = OrderBook::new();
        for op in &ops {
            apply(op, &mut book);
        }
        book.clear();
        prop_assert!(book.bids().is_empty());
        prop_assert!(book.asks().is_empty());
        prop_assert!(!book.bids().truncated());
        prop_assert!(!book.asks().truncated());
        prop_assert_eq!(book.bids().total_qty(), 0);
        prop_assert_eq!(book.asks().total_qty(), 0);
        book.check_well_formed().unwrap();
    }
}
