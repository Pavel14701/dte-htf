//! Gate — property test for the first-line order gate: for *any* inputs
//! `check_place` returns a well-formed `LimitCheck` (passed ⇔ no reason)
//! whose verdict matches an independently recomputed oracle (same fixed
//! precedence), is deterministic across repeated calls, and never panics.
//!
//! Full-depth run: `DTE_PROPTEST_CASES=100000 cargo test -p dte-risk
//! --test limits_proptest`

use dte_risk::{check_place, LimitCheck, LimitViolation, PositionLimits};
use proptest::prelude::*;

fn cases() -> u32 {
    std::env::var("DTE_PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(256)
}

/// Independent oracle: recomputes the three conditions in the documented
/// precedence and returns the expected verdict.
fn oracle(
    pos: i64,
    qty: i64,
    price: i64,
    limits: &PositionLimits,
    open_orders: u32,
) -> Option<LimitViolation> {
    let new_pos = pos as i128 + qty as i128;
    if new_pos.abs() > limits.max_position_raw as i128 {
        return Some(LimitViolation::PositionExceeded);
    }
    let notional = (qty as i128).abs() * price as i128;
    if notional > limits.max_notional_raw as i128 * 1_000_000 {
        return Some(LimitViolation::NotionalExceeded);
    }
    if open_orders >= limits.max_orders_per_symbol {
        return Some(LimitViolation::MaxOrders);
    }
    None
}

proptest! {
    #![proptest_config(proptest::test_runner::Config {
        cases: cases(),
        max_shrink_iters: 10_000,
        ..proptest::test_runner::Config::default()
    })]

    /// Gate: the gate verdict is well-formed, deterministic, and matches
    /// the oracle for arbitrary (hostile included) inputs.
    #[test]
    fn limit_check_proptest(
        pos in -1_000_000_000i64..=1_000_000_000,        // ±1000 BTC
        qty in -1_000_000_000i64..=1_000_000_000,
        price in 0i64..=100_000_000_000_000,             // up to $1e10
        max_pos in 0i64..=1_000_000_000,
        max_notional_raw in 0i64..=10_000_000_000_000,   // up to $1e9
        max_orders in 0u32..=600,
        open_orders in 0u32..=1_000,
    ) {
        let limits = PositionLimits {
            max_position_raw: max_pos,
            max_notional_raw,
            max_orders_per_symbol: max_orders,
            ..PositionLimits::default()
        };
        let check = check_place(pos, qty, price, &limits, open_orders);

        // Well-formed: passed ⇔ reason None.
        prop_assert_eq!(check.passed, check.reason.is_none());
        if check.passed {
            prop_assert_eq!(check, LimitCheck::PASS);
        }

        // Deterministic: identical inputs → identical verdict.
        let again = check_place(pos, qty, price, &limits, open_orders);
        prop_assert_eq!(check, again);

        // Oracle agreement (fixed precedence, integer-exact).
        prop_assert_eq!(check.reason, oracle(pos, qty, price, &limits, open_orders));

        // A passing check must satisfy every individual condition.
        if check.passed {
            prop_assert!((pos as i128 + qty as i128).abs() <= max_pos as i128);
            prop_assert!((qty as i128).abs() * price as i128 <= max_notional_raw as i128 * 1_000_000);
            prop_assert!(open_orders < max_orders);
        }
    }
}
