//! Pure quote/sizing math (S2 order sizing, S4 self-trade prevention).
//!
//! Integer domain throughout (raw fixed units; prices 1e-4, qty 1e-6).
//! Floats appear only as already-computed signal values handed in here —
//! never produced.

use dte_pricing::{compute_fair, glft_quotes, FairValueConfig, GlftConfig, Microprice};

use crate::config::StrategyConfig;

/// Quantize a size to whole [`StrategyConfig::lot_step_raw`] lots by
/// truncation (S2: `qty = (qty / lot) × lot`); a size below one lot (or a
/// negative input) quantizes to 0 = "skip this quote".
///
/// A non-positive `lot_step_raw` is treated as pass-through (the engine
/// additionally floors the config at 1; see
/// [`StrategyConfig::lot_floor_raw`]).
#[must_use]
pub fn quantize_qty(qty_raw: i64, lot_step_raw: i64) -> i64 {
    if qty_raw <= 0 {
        return 0;
    }
    if lot_step_raw <= 1 {
        return qty_raw;
    }
    (qty_raw / lot_step_raw) * lot_step_raw
}

/// Normal quoting size (S2): `min(qty_per_quote, cap − |position|)`,
/// quantized to whole lots. Returns 0 when there is no room left (the cap
/// stops quoting) or the remainder is below one lot.
#[must_use]
pub fn quote_qty(position_raw: i64, cfg: &StrategyConfig) -> i64 {
    let room = i128::from(cfg.position_cap_raw) - i128::from(position_raw.abs());
    let room = i64::try_from(room.max(0)).unwrap_or(0);
    let qty = cfg.qty_per_quote_raw.min(room).max(0);
    quantize_qty(qty, cfg.lot_floor_raw())
}

/// P(Fill)-scaled quote size (Stage I): `quantize(base_qty × scale)`.
///
/// Order of operations is pinned: the float scale multiplies the base size
/// **before** lot quantization, so the placed size is
/// `lots(scale × base)` — not `scale × lots(base)` (the two differ by up
/// to one lot; scaling first keeps the effective fill-probability weight
/// of the truncation residue negligible for large quotes). Conversion
/// order inside the product: `scale` is clamped into `[0, 1]` (a
/// non-finite scale degrades to 0 = skip — nothing defensible comes from
/// a poisoned factor), the float product is rounded to the nearest whole
/// raw unit (pricing-crate float→raw convention), then the ordinary lot
/// truncation applies — a scaled remainder below one lot quantizes to 0
/// and the caller skips the quote (the existing 0-skip rule).
#[must_use]
pub fn scaled_quote_qty(base_qty_raw: i64, scale: f64, lot_step_raw: i64) -> i64 {
    if base_qty_raw <= 0 {
        return 0;
    }
    let s = if scale.is_finite() {
        scale.clamp(0.0, 1.0)
    } else {
        0.0
    };
    // `base × s ≤ base ≤ i64::MAX` (s ≤ 1) and the product is ≥ 0, so the
    // saturating float→i64 cast cannot clip a legitimate value.
    let scaled = (base_qty_raw as f64 * s).round() as i64;
    quantize_qty(scaled.max(0), lot_step_raw)
}

/// Reduce-only size for [`crate::Regime::Flatten`]:
/// `min(qty_per_quote, |position|)` quantized to whole lots — by
/// construction the order can only shrink the position, never open one.
#[must_use]
pub fn reduce_qty(position_raw: i64, cfg: &StrategyConfig) -> i64 {
    let qty = cfg.qty_per_quote_raw.min(position_raw.abs()).max(0);
    quantize_qty(qty, cfg.lot_floor_raw())
}

/// Two-sided quote pair around the signal-shifted fair value (S4).
///
/// Pipeline (pricing crate P2 + P3):
/// 1. `fair = compute_fair(mp, signal_raw)` — microprice fused with the
///    model signal (the engine has already applied α at signal
///    computation, so the fusion α here is 1.0);
/// 2. `glft = glft_quotes(fair, position, sigma, cfg)` — risk-based
///    half-distances with inventory skew;
/// 3. the config half-spread `delta_eff_raw` (already multiplied by the
///    adverse-selection multiplier when Shield is active) acts as the
///    **minimum** half-distance floor: `bid = min(glft.bid, fair − δ)`,
///    `ask = max(glft.ask, fair + δ)`.
///
/// Both half-distances are ≥ 1 raw unit and strictly on their own side of
/// `fair`, so `bid < ask` holds **structurally** for any signal/position
/// combination (the only float input, `signal_raw`, shifts both quotes
/// together through `fair`; it cannot invert them). The `None` return is
/// reserved for a degenerate config (`delta_eff_raw < 1`) — the pinned
/// "if the pair would cross, skip quoting this cycle" guard.
#[must_use]
pub fn two_sided_quotes(
    mp: &Microprice,
    signal_raw: f64,
    position_raw: i64,
    delta_eff_raw: i64,
    sigma: f64,
    glft_cfg: &GlftConfig,
) -> Option<(i64, i64)> {
    if delta_eff_raw < 1 {
        return None; // degenerate half-spread: no structurally safe pair
    }
    let fair = compute_fair(mp, signal_raw, &FairValueConfig { alpha: 1.0 });
    let q = glft_quotes(fair, position_raw, sigma, glft_cfg);
    // i128 keeps fair ± δ exact even at the i64 bounds; results are
    // saturated back into valid price range like the pricing crate does.
    let bid = (i128::from(fair) - i128::from(delta_eff_raw)).min(i128::from(q.bid_raw));
    let ask = (i128::from(fair) + i128::from(delta_eff_raw)).max(i128::from(q.ask_raw));
    let bid = bid.clamp(1, i128::from(i64::MAX)) as i64;
    let ask = ask.clamp(1, i128::from(i64::MAX)) as i64;
    if bid >= ask {
        return None; // STP structural guard (unreachable for δ ≥ 1; pinned)
    }
    Some((bid, ask))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantization_truncates_and_skips_sub_lot() {
        assert_eq!(quantize_qty(5_555, 100), 5_500);
        assert_eq!(quantize_qty(5_000, 100), 5_000);
        assert_eq!(quantize_qty(99, 100), 0);
        assert_eq!(quantize_qty(0, 100), 0);
        assert_eq!(quantize_qty(-5, 100), 0);
        assert_eq!(quantize_qty(150, 1), 150, "lot 1 is pass-through");
    }

    #[test]
    fn quote_qty_shrinks_with_inventory_and_skips_at_cap() {
        let cfg = StrategyConfig::default();
        assert_eq!(quote_qty(0, &cfg), 5_000);
        assert_eq!(quote_qty(18_000, &cfg), 2_000, "cap − |pos| binds");
        assert_eq!(quote_qty(19_950, &cfg), 0, "remainder below one lot");
        assert_eq!(quote_qty(20_000, &cfg), 0, "at cap: no quoting");
        assert_eq!(quote_qty(-18_000, &cfg), 2_000, "symmetric on shorts");
        assert_eq!(quote_qty(25_000, &cfg), 0, "beyond cap: no quoting");
    }

    #[test]
    fn scaled_quote_qty_scales_before_lot_truncation() {
        // scale applied BEFORE quantization: 5000 × 0.2 = 1000 (10 lots).
        assert_eq!(scaled_quote_qty(5_000, 0.2, 100), 1_000);
        // Upper clamp: scale 1.0 (or above) reproduces the base exactly.
        assert_eq!(scaled_quote_qty(5_000, 1.0, 100), 5_000);
        assert_eq!(scaled_quote_qty(5_000, 1e9, 100), 5_000);
        // Truncation of a scaled remainder: 5000 × 0.23 = 1150 → 1100.
        assert_eq!(scaled_quote_qty(5_000, 0.23, 100), 1_100);
        // Sub-lot scaled size quantizes to 0 (the caller skips).
        assert_eq!(scaled_quote_qty(5_000, 0.01, 100), 0);
        // Non-finite scale degrades to skip; non-positive base likewise.
        assert_eq!(scaled_quote_qty(5_000, f64::NAN, 100), 0);
        assert_eq!(scaled_quote_qty(5_000, f64::INFINITY, 100), 0);
        assert_eq!(scaled_quote_qty(0, 0.5, 100), 0);
        assert_eq!(scaled_quote_qty(-5, 0.5, 100), 0);
    }

    #[test]
    fn reduce_qty_never_exceeds_the_position() {
        let cfg = StrategyConfig::default();
        assert_eq!(reduce_qty(25_000, &cfg), 5_000);
        assert_eq!(reduce_qty(150, &cfg), 100, "truncated to whole lots");
        assert_eq!(reduce_qty(-3_000, &cfg), 3_000);
        assert_eq!(reduce_qty(0, &cfg), 0);
    }

    #[test]
    fn two_sided_quotes_straddle_fair_with_delta_floor() {
        let mp = Microprice {
            value_raw: 50_000_000,
            bid_raw: 49_999_900,
            ask_raw: 50_000_100,
        };
        let glft = GlftConfig::default();
        let (bid, ask) = two_sided_quotes(&mp, 0.0, 0, 500, 0.0, &glft).expect("valid pair");
        assert_eq!(bid, 50_000_000 - 500);
        assert_eq!(ask, 50_000_000 + 500);
    }

    #[test]
    fn degenerate_delta_is_refused_not_crossed() {
        let mp = Microprice {
            value_raw: 50_000_000,
            bid_raw: 49_999_900,
            ask_raw: 50_000_100,
        };
        assert_eq!(
            two_sided_quotes(&mp, 0.0, 0, 0, 0.0, &GlftConfig::default()),
            None
        );
        assert_eq!(
            two_sided_quotes(&mp, 0.0, 0, -500, 0.0, &GlftConfig::default()),
            None
        );
    }
}
