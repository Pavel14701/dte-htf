//! P2 — signal fusion into fair value (`docs/pricing_design.md` §P2).
//!
//! ```text
//! FairValue = MP + α · signal_raw
//! ```
//!
//! * `signal_raw` is the model's predicted price move in **raw units** —
//!   the dte-alpha [`RidgeModel::predict`] output (a fraction of mid)
//!   scaled by the current mid, exactly as the α-gate harness does:
//!   `signal_raw = model.predict(&features) * mid_raw`.
//! * `α` ([`FairValueConfig::alpha`]) is calibrated on the archive — it is
//!   a config parameter, never hardcoded (contract §P2).
//! * Fair value is **not** a quote: it may sit outside `[bid, ask]`; the
//!   GLFT layer (§P3) turns it into quotes.
//!
//! **Numeric boundary (pinned):** `MP` and the result are `i64` raw; `α`
//! and `signal_raw` are model-domain floats. The float product is rounded
//! to whole raw units before it touches the integer price, the addition is
//! `i128`-checked, and the result is saturated into `[1, i64::MAX]`
//! (a fair value is a price — non-positive is invalid). Non-finite
//! `signal_raw` saturates per Rust's float→int cast rules (NaN → 0, ±inf →
//! clamp bounds); callers pass finite signals in practice.

use crate::microprice::Microprice;

/// Fair-value configuration (§P2).
#[derive(Copy, Clone, Debug, PartialEq)]
pub struct FairValueConfig {
    /// Signal multiplier, calibrated on the archive (contract: «α — конфиг
    /// (калибруется на архиве), не хардкод»). Default 1.0 = identity
    /// scaling; the archive calibration owns the production value.
    pub alpha: f64,
}

impl Default for FairValueConfig {
    fn default() -> FairValueConfig {
        FairValueConfig { alpha: 1.0 }
    }
}

/// Fuse the microprice with the model signal: `MP + α · signal_raw` (§P2).
///
/// `signal_raw` is in raw price units (predicted move). The result is an
/// `i64` raw price; it may lie outside `[mp.bid_raw, mp.ask_raw]` — fair
/// value is not a quote (contract invariant).
#[must_use]
pub fn compute_fair(mp: &Microprice, signal_raw: f64, cfg: &FairValueConfig) -> i64 {
    // Round the float term to whole raw units, then bound it so the i128
    // add below cannot overflow even for ±inf signals (saturating cast).
    let delta = (cfg.alpha * signal_raw)
        .round()
        .clamp(-(i64::MAX as f64), i64::MAX as f64) as i128;
    let fair = i128::from(mp.value_raw) + delta;
    fair.clamp(1, i64::MAX as i128) as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mp(v: i64) -> Microprice {
        Microprice {
            value_raw: v,
            bid_raw: v - 10,
            ask_raw: v + 10,
        }
    }

    #[test]
    fn fair_is_mp_plus_rounded_alpha_signal() {
        let cfg = FairValueConfig { alpha: 0.5 };
        assert_eq!(compute_fair(&mp(1000), 200.0, &cfg), 1100);
        // fractional product rounds to nearest raw unit
        assert_eq!(compute_fair(&mp(1000), 201.0, &cfg), 1101); // 100.5 → 101
        assert_eq!(compute_fair(&mp(1000), -200.0, &cfg), 900);
        assert_eq!(compute_fair(&mp(1000), 0.0, &cfg), 1000);
    }

    #[test]
    fn non_finite_signal_saturates_never_panics() {
        let cfg = FairValueConfig::default();
        assert_eq!(compute_fair(&mp(1000), f64::NAN, &cfg), 1000); // NaN → 0
        assert_eq!(compute_fair(&mp(1000), f64::INFINITY, &cfg), i64::MAX);
        assert_eq!(compute_fair(&mp(1000), f64::NEG_INFINITY, &cfg), 1);
    }

    #[test]
    fn fair_stays_a_valid_price() {
        let cfg = FairValueConfig { alpha: 1e9 };
        assert_eq!(compute_fair(&mp(1), -1.0e18, &cfg), 1);
        assert_eq!(compute_fair(&mp(1), 1.0e18, &cfg), i64::MAX);
    }
}
