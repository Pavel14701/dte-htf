//! Gates — cross-venue exposure (Этап III.3.4). Notional figures use the
//! crate-wide 1e-10 USDT raw domain.

use dte_risk::{correlation_stress, ExposureTracker};

/// Gate: two venues are tracked independently and the combined notional
/// is the sum; iteration order is sorted venue-name (deterministic).
#[test]
fn exposure_tracks_multiple_venues() {
    let mut t = ExposureTracker::new();
    assert!(t.is_empty());

    // Bybit: 3 orders, long $40k. Okx: 2 orders, long $20k.
    // ($1 = 1e10 raw units in the 1e-10 USDT domain.)
    t.record_order("bybit", 1_000);
    t.record_notional("bybit", 400_000_000_000, 1_100);
    t.record_order("okx", 1_200);
    t.record_notional("okx", 200_000_000_000, 1_300);
    t.record_order("bybit", 1_400);
    t.record_notional("bybit", 100_000_000_000, 1_500); // +$10k add
    t.record_order("okx", 1_600);
    t.record_order("okx", 1_700);
    t.record_notional("okx", -50_000_000_000, 1_800); // -$5k partial trim

    assert_eq!(t.len(), 2);

    let bybit = t.venue("bybit").unwrap();
    assert_eq!(bybit.notional_raw, 500_000_000_000); // $50k
    assert_eq!(bybit.orders, 2);
    assert_eq!(bybit.last_update_ns, 1_500);

    let okx = t.venue("okx").unwrap();
    assert_eq!(okx.notional_raw, 150_000_000_000); // $15k
    assert_eq!(okx.orders, 3);
    assert_eq!(okx.last_update_ns, 1_800);

    // Combined = $65k; order count = 5.
    assert_eq!(t.total_exposure(), 650_000_000_000);
    assert_eq!(t.total_orders(), 5);

    // Deterministic sorted iteration: "bybit" < "okx".
    let names: Vec<&str> = t.venues().map(|(n, _)| n).collect();
    assert_eq!(names, vec!["bybit", "okx"]);

    // Cross-venue correlation stress on the same book: gross $65k vs net
    // $65k here (both long) — but a hedged variant (short on okx) shows
    // the ρ→1 scenario the limits must respect.
    let positions: Vec<i128> = t.venues().map(|(_, v)| v.notional_raw).collect();
    let stress = correlation_stress(&positions);
    assert_eq!(stress.net_notional_raw, 650_000_000_000);
    assert_eq!(stress.gross_notional_raw, 650_000_000_000);

    let mut hedged = t.clone();
    hedged.record_notional("okx", -450_000_000_000, 2_000); // okx → -$30k
    let positions: Vec<i128> = hedged.venues().map(|(_, v)| v.notional_raw).collect();
    let stress = correlation_stress(&positions);
    assert_eq!(stress.net_notional_raw, 200_000_000_000);
    assert_eq!(stress.gross_notional_raw, 800_000_000_000);
    assert_eq!(hedged.total_exposure(), 200_000_000_000);
}
