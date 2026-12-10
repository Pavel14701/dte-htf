//! P4 — parametric P(Fill) model (`docs/pricing_design.md` §P4).
//!
//! ```text
//! P(fill) = exp(−k · |distance_ticks|)
//! ```
//!
//! * `distance_ticks = |quote_price − best_price| / tick_size` — distance
//!   of our quote from the touch, in ticks (computed by the caller; this
//!   module takes the tick distance directly).
//! * `k` is calibrated on the archive (queue depletion vs quote distance,
//!   contract §P4). The v0 API is size-independent; the size-conditional
//!   linear penalty («P уменьшается с размером») applies at the caller.
//!
//! Guarantees (pinned P6 gates): `P ∈ [0, 1]`, `P(0) = 1` exactly,
//! non-increasing in distance — enforced for **any** input, including
//! hostile ones (`k < 0` clamps to 0; non-finite distance/k never reach
//! `exp` as NaN; see [`p_fill`]).

/// P(Fill) configuration (§P4).
#[derive(Copy, Clone, Debug, PartialEq)]
pub struct PFillConfig {
    /// Decay per tick of distance, calibrated on the archive (default 0.5
    /// per the contract: «k — калибруется … config default 0.5»).
    pub k_decay: f64,
}

impl Default for PFillConfig {
    fn default() -> PFillConfig {
        PFillConfig { k_decay: 0.5 }
    }
}

/// Fill probability at `distance_ticks` from the touch with decay `k`.
///
/// Total function: `k < 0` is clamped to 0 (a negative decay would make P
/// grow with distance — a config error, and the monotonicity gate forbids
/// it); `k = +∞` gives the step function `P(0)=1, P(d>0)=0`; a non-finite
/// distance returns 0 (no meaningful proximity → no fill). For valid
/// inputs `P = exp(−k·|d|)` exactly, `P(0) = 1.0` for every finite or
/// infinite `k ≥ 0`.
#[must_use]
pub fn p_fill(distance_ticks: f64, k: f64) -> f64 {
    if !distance_ticks.is_finite() {
        return 0.0;
    }
    let k = if k.is_finite() {
        k.max(0.0)
    } else {
        f64::INFINITY
    };
    if k == 0.0 {
        return 1.0;
    }
    if k.is_infinite() {
        return if distance_ticks == 0.0 { 1.0 } else { 0.0 };
    }
    // −k·|d| ≤ 0 and finite → exp ∈ (0, 1]; the clamp is documentation.
    (-k * distance_ticks.abs()).exp().clamp(0.0, 1.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_values_default_k() {
        // k = 0.5: P(0)=1, P(1 tick)=exp(-0.5)≈0.6065, P(4 ticks)≈0.1353
        assert_eq!(p_fill(0.0, 0.5), 1.0);
        assert!((p_fill(1.0, 0.5) - (-0.5f64).exp()).abs() < 1e-15);
        assert!((p_fill(4.0, 0.5) - (-2.0f64).exp()).abs() < 1e-15);
        assert_eq!(p_fill(f64::INFINITY, 0.5), 0.0);
    }

    #[test]
    fn hostile_inputs_stay_bounded_and_monotone() {
        assert_eq!(p_fill(2.0, -3.0), 1.0, "negative k clamps to 0 → P=1");
        assert_eq!(p_fill(0.0, f64::NAN), 1.0, "k=inf at d=0 → P(0)=1");
        assert_eq!(p_fill(1.0, f64::NAN), 0.0);
        assert_eq!(p_fill(f64::NAN, 0.5), 0.0);
        assert_eq!(p_fill(1.0, f64::INFINITY), 0.0);
        assert!(p_fill(1e308, 1.0) == 0.0);
    }
}
