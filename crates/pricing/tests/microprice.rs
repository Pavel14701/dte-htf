//! P6 gates — P1 microprice + P2 fair value.
//!
//! * `microprice_bounded_proptest` — bid ≤ MP ≤ ask over random books
//!   (default 256 cases locally; the 10⁵ gate: `DTE_PROPTEST_CASES=100000`,
//!   mirroring `dte-core` invariants / CI nightly);
//! * `microprice_known_answer` — crafted 3-level book, exact MP values;
//! * `fair_value_shifts_with_signal` — fair = MP + α·signal known answers,
//!   including fair outside `[bid, ask]` (fair is not a quote).
//!
//! Full-depth gate run:
//! ```sh
//! DTE_PROPTEST_CASES=100000 cargo test -p dte-pricing --test microprice
//! ```

use dte_core::book::Side;
use dte_core::OrderBook;
use dte_pricing::{compute_fair, compute_microprice, FairValueConfig, MicropriceConfig};
use proptest::prelude::*;

/// Case count configurable via env (CI nightly sets 100000, mirroring
/// `dte-core` invariants).
fn cases() -> u32 {
    std::env::var("DTE_PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(256)
}

/// Random book spec: top bid in a sane range, `ask0 = bid0 + delta` with
/// delta ∈ [−200, 200] — negative ⇒ crossed (must yield `None`), zero ⇒
/// locked, positive ⇒ well-formed. Per-side level gaps are random and
/// level counts 0..6, so one-sided depth (level present on one side only)
/// and fully one-sided books are exercised heavily. A plain-data spec
/// (not the book itself) because proptest needs `Debug` for shrinking and
/// `OrderBook` deliberately has none.
#[derive(Debug, Clone)]
struct BookSpec {
    bid0: i64,
    delta: i64,
    n_bids: usize,
    n_asks: usize,
    gaps_b: Vec<i64>,
    gaps_a: Vec<i64>,
}

fn book_strategy() -> impl Strategy<Value = BookSpec> {
    (
        1000i64..500_000,
        -200i64..200,
        0usize..6,
        0usize..6,
        prop::collection::vec(1i64..60, 0..6),
        prop::collection::vec(1i64..60, 0..6),
    )
        .prop_map(|(bid0, delta, n_bids, n_asks, gaps_b, gaps_a)| BookSpec {
            bid0,
            delta,
            n_bids,
            n_asks,
            gaps_b,
            gaps_a,
        })
}

/// Materialize a spec into a book: level 0 at the top, deeper levels
/// spaced by the per-side gaps.
fn build(spec: &BookSpec) -> OrderBook {
    let mut b = OrderBook::new();
    let mut pb = spec.bid0;
    for i in 0..spec.n_bids.min(spec.gaps_b.len()) {
        b.set_level(Side::Bid, pb, 1 + (i as i64 % 97)).unwrap();
        pb -= spec.gaps_b[i];
    }
    let mut pa = spec.bid0 + spec.delta;
    for i in 0..spec.n_asks.min(spec.gaps_a.len()) {
        b.set_level(Side::Ask, pa, 1 + (i as i64 % 97)).unwrap();
        pa += spec.gaps_a[i];
    }
    b
}

fn config_strategy() -> impl Strategy<Value = MicropriceConfig> {
    prop_oneof![
        6 => (1usize..8usize, 0.0f64..3.0).prop_map(|(levels, decay)| MicropriceConfig {
            levels,
            decay,
        }),
        1 => Just(MicropriceConfig {
            levels: 1,
            decay: 0.0,
        }),
        1 => Just(MicropriceConfig::default()),
    ]
}

proptest! {
    #![proptest_config(proptest::test_runner::Config {
        cases: cases(),
        max_shrink_iters: 10_000,
        ..proptest::test_runner::Config::default()
    })]

    /// P6 gate: `bid ≤ MP ≤ ask` for every two-sided non-crossed book;
    /// crossed and one-sided books are refused (`None`); the reported
    /// tops match the book.
    #[test]
    fn microprice_bounded_proptest(spec in book_strategy(), cfg in config_strategy()) {
        let book = build(&spec);
        let mp = compute_microprice(&book, &cfg);
        match (book.best_bid(), book.best_ask()) {
            (Some(bp), Some(ap)) if bp.raw() <= ap.raw() => {
                prop_assert!(mp.is_some(), "two-sided non-crossed book must price");
                let mp = mp.unwrap();
                prop_assert_eq!(mp.bid_raw, bp.raw(), "bid_raw must be the book's best bid");
                prop_assert_eq!(mp.ask_raw, ap.raw(), "ask_raw must be the book's best ask");
                prop_assert!(
                    mp.bid_raw <= mp.value_raw && mp.value_raw <= mp.ask_raw,
                    "MP {} outside [{}, {}] (levels={}, decay={})",
                    mp.value_raw,
                    mp.bid_raw,
                    mp.ask_raw,
                    cfg.levels,
                    cfg.decay
                );
            }
            _ => prop_assert!(mp.is_none(), "crossed/one-sided book must be refused"),
        }
    }
}

/// Crafted books, decay = ln 2 ⇒ weights {1, 1/2, 1/4} — exact rational
/// expected values (no float ambiguity in the known answers).
#[test]
fn microprice_known_answer() {
    const LN2: f64 = core::f64::consts::LN_2;
    let cfg = MicropriceConfig {
        levels: 3,
        decay: LN2,
    };
    let bids = [(1000i64, 5i64), (950, 7), (900, 9)];
    let asks = [(1060i64, 6i64), (1130, 8), (1210, 10)];

    // --- full 3+3 book: level mids 1030 / 1040 / 1055 --------------------
    // Σw·mid_x2 = 1·2060 + 0.5·2080 + 0.25·2110 = 3627.5; / 1.75 = 2072.857
    // MP = 1036.43 → 1036
    let mut b = OrderBook::new();
    for &(p, q) in bids.iter() {
        b.set_level(Side::Bid, p, q).unwrap();
    }
    for &(p, q) in asks.iter() {
        b.set_level(Side::Ask, p, q).unwrap();
    }
    let mp = compute_microprice(&b, &cfg).expect("two-sided book");
    assert_eq!(mp.bid_raw, 1000);
    assert_eq!(mp.ask_raw, 1060);
    assert_eq!(mp.value_raw, 1036);

    // --- thin ask side: missing ask levels approximated as bid + spread --
    // spread = 60; level mids: 1030, 950+30 = 980, 900+30 = 930
    // Σw·mid_x2 = 2060 + 0.5·1960 + 0.25·1860 = 3505; / 1.75 = 2002.857
    // MP = 1001.43 → 1001 (inside [1000, 1060] — approximation stays in band)
    let mut thin_asks = OrderBook::new();
    for &(p, q) in bids.iter() {
        thin_asks.set_level(Side::Bid, p, q).unwrap();
    }
    thin_asks.set_level(Side::Ask, 1060, 6).unwrap();
    let mp = compute_microprice(&thin_asks, &cfg).expect("two-sided book");
    assert_eq!(mp.value_raw, 1001);

    // --- thin bid side: deep ask mids exceed the top band → the clamp
    // binds (documented degenerate case; invariant stays unconditional) ---
    // level mids: 1030, 1070+30 = 1100, 1150+30 = 1180 → raw MP 1071.43
    // > ask 1060 → clamped onto 1060.
    let mut thin_bids = OrderBook::new();
    thin_bids.set_level(Side::Bid, 1000, 5).unwrap();
    for &(p, q) in asks.iter() {
        thin_bids.set_level(Side::Ask, p, q).unwrap();
    }
    let mp = compute_microprice(&thin_bids, &cfg).expect("two-sided book");
    assert_eq!(mp.value_raw, 1060, "clamp pins MP onto best ask");

    // --- levels = 1 collapses onto the L1 mid exactly --------------------
    let cfg1 = MicropriceConfig {
        levels: 1,
        decay: LN2,
    };
    let mp = compute_microprice(&b, &cfg1).expect("two-sided book");
    assert_eq!(mp.value_raw, (1000 + 1060) / 2);
}

/// P2 known answer: fair = MP + α·signal_raw; fair may leave [bid, ask].
#[test]
fn fair_value_shifts_with_signal() {
    // MP = 1036 book from the known-answer gate (bid 1000 / ask 1060).
    let mut b = OrderBook::new();
    for &(p, q) in [(1000i64, 5i64), (950, 7), (900, 9)].iter() {
        b.set_level(Side::Bid, p, q).unwrap();
    }
    for &(p, q) in [(1060i64, 6i64), (1130, 8), (1210, 10)].iter() {
        b.set_level(Side::Ask, p, q).unwrap();
    }
    let mp = compute_microprice(
        &b,
        &MicropriceConfig {
            levels: 3,
            decay: core::f64::consts::LN_2,
        },
    )
    .expect("two-sided book");
    assert_eq!(mp.value_raw, 1036);

    // positive signal, α = 0.5 → fair = 1036 + 100 = 1136, ABOVE the ask:
    // fair value is not a quote (contract invariant §P2).
    let cfg = FairValueConfig { alpha: 0.5 };
    let fair = compute_fair(&mp, 200.0, &cfg);
    assert_eq!(fair, 1136);
    assert!(fair > mp.value_raw);
    assert!(fair > mp.ask_raw, "fair may sit outside [bid, ask]");

    // negative signal pushes fair below the bid.
    let fair = compute_fair(&mp, -200.0, &cfg);
    assert_eq!(fair, 936);
    assert!(fair < mp.value_raw);
    assert!(fair < mp.bid_raw);

    // zero signal → fair == MP exactly; negative α flips the direction.
    assert_eq!(compute_fair(&mp, 0.0, &cfg), 1036);
    let neg = FairValueConfig { alpha: -0.5 };
    assert_eq!(compute_fair(&mp, 200.0, &neg), 936);
}
