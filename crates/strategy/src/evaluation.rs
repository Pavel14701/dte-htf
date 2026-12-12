//! Evaluation report (Этап II.5): per-regime breakdown + capacity proxy.
//!
//! Consumes the strategy's fill log (each fill tagged with its regime at
//! fill time) and produces the II.5 metrics: per-regime PnL, fills count,
//! capacity proxy (PnL vs notional), max drawdown. No new algorithms —
//! aggregation of existing SimReport data.

use std::collections::BTreeMap;

use dte_core::{PRICE_SCALE, QTY_SCALE};

use crate::config::Regime;

/// Raw-notional → quote-currency divisor: `PRICE_SCALE × QTY_SCALE` =
/// 1e10. Ties to the fixed-point boundary documented in `dte-core::fixed`
/// (price scale 1e-4, qty scale 1e-6): `price_raw / PRICE_SCALE` is the
/// USDT price, `qty_raw / QTY_SCALE` the coin qty, so the raw product
/// `price_raw × qty_raw` divides by the scales' product to yield USDT.
/// Exactly representable in `f64` (1e10 < 2^53).
const NOTIONAL_SCALE: f64 = (PRICE_SCALE * QTY_SCALE) as f64;

/// One fill tagged with its regime at fill time.
#[derive(Clone, Debug)]
pub struct TaggedFill {
    /// Sim time (ns).
    pub ts_ns: i64,
    /// Regime active at fill.
    pub regime: Regime,
    /// Fill side: true = buy, false = sell.
    pub is_buy: bool,
    /// Fill price (raw units).
    pub price_raw: i64,
    /// Fill qty (raw units).
    pub qty_raw: i64,
    /// Fee for this fill (raw quote units).
    pub fee_raw: i128,
}

/// Per-regime aggregated metrics.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RegimeStats {
    /// Fills in this regime.
    pub fills: u64,
    /// Signed cash flow (buy −, sell +) in raw quote units.
    pub cash_flow_raw: f64,
    /// Total fees in raw quote units.
    pub fees_raw: f64,
}

/// Capacity proxy: PnL per fill at different notional scales.
#[derive(Clone, Debug, PartialEq)]
pub struct CapacityPoint {
    /// Notional multiplier (1× = actual recorded size).
    pub scale: f64,
    /// Total PnL at this scale (raw quote units, f64 for reporting only).
    pub pnl: f64,
    /// Fee at this scale (fees scale linearly with notional).
    pub fees: f64,
}

/// Unified evaluation report (Этап II.5).
#[derive(Clone, Debug, Default)]
pub struct EvaluationReport {
    /// Per-regime breakdown.
    pub regimes: BTreeMap<String, RegimeStats>,
    /// Capacity curve (scale 0.5×, 1×, 2×, 5×).
    pub capacity: Vec<CapacityPoint>,
    /// Max drawdown from the equity curve (raw quote units).
    pub max_drawdown_raw: f64,
    /// Total fills.
    pub total_fills: u64,
}

/// Build the evaluation report from tagged fills + equity curve.
///
/// * `fills` — tagged fills (the strategy must tag each fill with its regime).
/// * `equity_curve` — (ts_ns, equity_raw) samples from SimReport.
/// * `capacity_scales` — notional multipliers for the capacity curve.
pub fn evaluate(
    fills: &[TaggedFill],
    equity_curve: &[(i64, i128)],
    capacity_scales: &[f64],
) -> EvaluationReport {
    let mut report = EvaluationReport {
        total_fills: fills.len() as u64,
        ..Default::default()
    };

    // Per-regime breakdown
    for f in fills {
        let key = format!("{:?}", f.regime);
        let entry = report.regimes.entry(key).or_default();
        entry.fills += 1;
        let sign = if f.is_buy { -1.0 } else { 1.0 };
        entry.cash_flow_raw += sign * f.price_raw as f64 * f.qty_raw as f64 / NOTIONAL_SCALE;
        entry.fees_raw += f.fee_raw as f64 / NOTIONAL_SCALE;
    }

    // Capacity: fees scale linearly with notional; PnL scales sub-linearly
    // (adverse selection grows with size) — v0 uses linear approximation.
    for &scale in capacity_scales {
        let total_cash: f64 = fills
            .iter()
            .map(|f| {
                let sign = if f.is_buy { -1.0 } else { 1.0 };
                sign * f.price_raw as f64 * f.qty_raw as f64 * scale / NOTIONAL_SCALE
            })
            .sum();
        let total_fees: f64 = fills
            .iter()
            .map(|f| f.fee_raw as f64 * scale / NOTIONAL_SCALE)
            .sum();
        report.capacity.push(CapacityPoint {
            scale,
            pnl: total_cash - total_fees,
            fees: total_fees,
        });
    }

    // Max drawdown from equity curve
    let mut peak = 0i128;
    for &(_, eq) in equity_curve {
        if eq > peak {
            peak = eq;
        }
        let dd = peak - eq;
        if dd as f64 > report.max_drawdown_raw {
            report.max_drawdown_raw = dd as f64;
        }
    }

    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Regime;

    #[test]
    fn per_regime_breakdown_counts_fills() {
        let fills = vec![
            TaggedFill {
                ts_ns: 0,
                regime: Regime::QuoteBid,
                is_buy: true,
                price_raw: 47_000_000,
                qty_raw: 5_000,
                fee_raw: 47_000,
            },
            TaggedFill {
                ts_ns: 1_000_000,
                regime: Regime::QuoteBid,
                is_buy: true,
                price_raw: 47_001_000,
                qty_raw: 5_000,
                fee_raw: 47_001,
            },
            TaggedFill {
                ts_ns: 2_000_000,
                regime: Regime::Flatten,
                is_buy: false,
                price_raw: 47_002_000,
                qty_raw: 10_000,
                fee_raw: 94_002,
            },
        ];
        let report = evaluate(&fills, &[], &[1.0]);
        assert_eq!(report.total_fills, 3);
        assert_eq!(report.regimes.len(), 2);
        let bid = report.regimes.get("QuoteBid").unwrap();
        assert_eq!(bid.fills, 2);
        let flat = report.regimes.get("Flatten").unwrap();
        assert_eq!(flat.fills, 1);
    }

    #[test]
    fn capacity_scales_linearly() {
        let fills = vec![TaggedFill {
            ts_ns: 0,
            regime: Regime::QuoteBoth,
            is_buy: false,
            price_raw: 1_000_000,
            qty_raw: 1_000,
            fee_raw: 10_000,
        }];
        let report = evaluate(&fills, &[], &[0.5, 1.0, 2.0]);
        assert_eq!(report.capacity.len(), 3);
        // Linear: pnl at 2× = 2× pnl at 1×
        let p1 = report.capacity[1].pnl;
        let p2 = report.capacity[2].pnl;
        assert!((p2 / p1 - 2.0).abs() < 0.01, "p1={p1} p2={p2}");
    }

    #[test]
    fn max_drawdown_tracked() {
        let curve: Vec<(i64, i128)> = vec![
            (0, 1000),
            (1, 1100),
            (2, 900), // drawdown 200 from peak 1100
            (3, 950),
        ];
        let report = evaluate(&[], &curve, &[1.0]);
        assert_eq!(report.max_drawdown_raw, 200.0);
    }

    #[test]
    fn notional_scale_matches_the_fixed_point_boundary() {
        // The report is in quote-currency units: price_raw/PRICE_SCALE =
        // USDT price, qty_raw/QTY_SCALE = coin qty, so the raw notional
        // divides by PRICE_SCALE × QTY_SCALE. 47_000_000 raw = 4700 USDT,
        // 5_000 raw = 0.005 coin → a buy is −23.5 USDT cash flow; a fee of
        // 2_350_000_000 raw quote = 0.235 USDT.
        let fills = vec![TaggedFill {
            ts_ns: 0,
            regime: Regime::QuoteBid,
            is_buy: true,
            price_raw: 47_000_000,
            qty_raw: 5_000,
            fee_raw: 2_350_000_000,
        }];
        let report = evaluate(&fills, &[], &[1.0]);
        let bid = report.regimes.get("QuoteBid").unwrap();
        assert!(
            (bid.cash_flow_raw - -23.5).abs() < 1e-9,
            "buy cash flow must be −(4700 × 0.005) USDT, got {}",
            bid.cash_flow_raw
        );
        assert!(
            (bid.fees_raw - 0.235).abs() < 1e-9,
            "fee must be 0.235 USDT, got {}",
            bid.fees_raw
        );
        // The capacity row carries the same conversion.
        let point = &report.capacity[0];
        assert!((point.pnl - (-23.5 - 0.235)).abs() < 1e-9);
    }
}
