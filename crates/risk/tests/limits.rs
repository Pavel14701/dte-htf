//! Gates — first-line limits (Этап III.3.1): position cap, per-order
//! notional cap. Check precedence and reducing-order semantics are
//! pinned by the inline unit tests in `src/limits.rs`.

use dte_risk::{check_place, LimitCheck, LimitViolation, PositionLimits};

/// BTC price $47,684.50 in raw fixed units (price scale 1e-4).
const PRICE_RAW: i64 = 476_845_000;

/// Gate: at the position cap an *adding* order is rejected with
/// `PositionExceeded` — on both the long and the short side. A reducing
/// order at the cap must pass (a risk gate never blocks de-risking).
#[test]
fn position_limit_blocks_at_cap() {
    let limits = PositionLimits::default(); // max_position_raw = 20_000 (0.02 BTC)

    // Long at cap, +0.001 BTC → 0.021 BTC > cap.
    let long_add = check_place(20_000, 1_000, PRICE_RAW, &limits, 0);
    assert!(!long_add.passed);
    assert_eq!(long_add.reason, Some(LimitViolation::PositionExceeded));

    // Short at cap, another sell → |−21_000| > cap.
    let short_add = check_place(-20_000, -1_000, PRICE_RAW, &limits, 0);
    assert_eq!(short_add.reason, Some(LimitViolation::PositionExceeded));

    // Boundary: exactly at the cap is allowed (cap is inclusive).
    assert_eq!(
        check_place(19_000, 1_000, PRICE_RAW, &limits, 0),
        LimitCheck::PASS
    );

    // At cap, reducing → pass.
    assert_eq!(
        check_place(20_000, -1_000, PRICE_RAW, &limits, 0),
        LimitCheck::PASS
    );

    // A tiny custom cap (0) rejects any position-opening order.
    let zero = PositionLimits {
        max_position_raw: 0,
        ..PositionLimits::default()
    };
    assert_eq!(
        check_place(0, 1, PRICE_RAW, &zero, 0).reason,
        Some(LimitViolation::PositionExceeded)
    );
}

/// Gate: an order whose notional `|qty| · price` exceeds
/// `max_notional_usd` is rejected with `NotionalExceeded`; the boundary
/// is inclusive (notional == cap passes).
#[test]
fn notional_limit_works() {
    // Per-order cap $100_000 → USDT × 1e-4. Position cap raised to 10
    // BTC so only the notional check is exercised in this gate.
    let limits = PositionLimits {
        max_notional_usd: 1_000_000_000,
        max_position_raw: 10_000_000,
        ..PositionLimits::default()
    };

    // 2.1 BTC @ $47_684.5 = $100_137.45 > $100_000 → reject.
    let over = check_place(0, 2_100_000, PRICE_RAW, &limits, 0);
    assert!(!over.passed);
    assert_eq!(over.reason, Some(LimitViolation::NotionalExceeded));

    // 2.0 BTC @ $47_684.5 = $95_369.00 ≤ cap → pass.
    assert_eq!(
        check_place(0, 2_000_000, PRICE_RAW, &limits, 0),
        LimitCheck::PASS
    );

    // Exact boundary: 1 BTC @ PRICE_RAW has notional 1_000_000 ·
    // 476_845_000 = 4.76845e14 (1e-10 USDT), i.e. exactly $47_684.50 →
    // cap 476_845_000 (USDT × 1e-4) bridges to the same integer. Equal
    // passes. (Position cap raised to 2 BTC so only the notional check
    // is exercised.)
    let eq_cap = PositionLimits {
        max_notional_usd: 476_845_000,
        max_position_raw: 2_000_000,
        ..PositionLimits::default()
    };
    assert_eq!(
        check_place(0, 1_000_000, PRICE_RAW, &eq_cap, 0),
        LimitCheck::PASS
    );
    // One raw unit (1e-10 USDT) over the exact cap → reject.
    let over_by_one = PositionLimits {
        max_notional_usd: 476_844_999,
        max_position_raw: 2_000_000,
        ..PositionLimits::default()
    };
    assert_eq!(
        check_place(0, 1_000_000, PRICE_RAW, &over_by_one, 0).reason,
        Some(LimitViolation::NotionalExceeded)
    );

    // The notional check is order-side agnostic (|qty|).
    assert_eq!(
        check_place(0, -2_100_000, PRICE_RAW, &limits, 0).reason,
        Some(LimitViolation::NotionalExceeded)
    );
}
