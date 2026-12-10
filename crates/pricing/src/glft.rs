//! P3 — GLFT optimal quotes (`docs/pricing_design.md` §P3).
//!
//! Guéant–Lehalle–Fernandez-Tang model, v0 closed form. With `γ` = risk
//! aversion, `σ²` = EWMA variance of mid returns (caller-maintained, fed
//! in per event), `q` = position (raw qty, long > 0), `Q` = position cap,
//! `λ` = fill intensity from the P(Fill) model:
//!
//! ```text
//! skew   = γ·σ²
//! t      = 1/λ                      // fill-intensity term (doc: A ∝ 1/λ)
//! r      = FairValue − skew·q/Q / 2 // reservation price (inventory skew)
//! w      = skew·(1 + |q/Q|) + t     // half-width from the reservation
//! P_bid  = r − w ,  P_ask = r + w
//! ```
//!
//! Distances from fair value therefore are
//! `fair − P_bid = skew·(1 + |q/Q| + q/(2Q)) + t` and
//! `P_ask − fair = skew·(1 + |q/Q| − q/(2Q)) + t`, which gives the pinned
//! monotonicity gates:
//! * **in |position|** — both half-distances grow with `|q|` (P6:
//!   «δ растёт с |position|»); a long position additionally pushes the bid
//!   farther than the ask («bid уходит вниз при длинной позиции — желание
//!   продать»), a short mirrors it;
//! * **in γ** — both grow with `γ` (the intensity term does not depend on
//!   γ in v0, so `∂δ/∂γ = σ²·c > 0`; the doc's `A/γ` form would break this
//!   pinned gate — see README deviations);
//! * `P_bid < FairValue < P_ask` always: each half-distance is floored at
//!   1 raw unit.
//!
//! **Numeric boundary (pinned):** fair/position/quotes are integers
//! (`i64` raw; `i128` for the fair ± delta arithmetic); γ, σ², λ are model
//! floats. Inputs are sanitized deterministically (documented on
//! [`glft_quotes`]) so the function is total: no NaN/inf can reach the
//! integer domain.

/// Fill-intensity term `A` proportionality constant: `A = 1/λ` (doc §P3:
/// «A ∝ 1/λ, где λ = fill intensity»); v0 fixes the constant of
/// proportionality at 1 (calibration refines γ and λ, not A).
const A_OVER_LAMBDA: f64 = 1.0;

/// Minimum quote half-distance from fair value in raw units — pins the
/// strict straddle `P_bid < FairValue < P_ask` even for degenerate
/// (zero-volatility, zero-intensity) inputs.
const MIN_DELTA_RAW: f64 = 1.0;

/// GLFT configuration (§P3).
#[derive(Copy, Clone, Debug, PartialEq)]
pub struct GlftConfig {
    /// Risk aversion γ, calibrated on the archive (units: raw price per
    /// unit of return variance). Default is a placeholder — calibrate.
    pub gamma: f64,
    /// Fallback EWMA variance of per-ms mid returns, used when the caller
    /// passes an invalid `sigma` (negative / non-finite). Default 0 = "no
    /// prior estimate" (quotes collapse to the intensity floor until the
    /// caller feeds a variance).
    pub sigma_ewma_ms: f64,
    /// Position cap Q_max in raw qty units (long/short symmetric).
    /// Default mirrors the α-gate harness cap; calibrate per symbol.
    pub q_max_raw: i64,
    /// Fill intensity λ of the P(Fill) model (expected fills per unit
    /// time at the touch). Default 1.0 placeholder.
    pub fill_intensity: f64,
}

impl Default for GlftConfig {
    fn default() -> GlftConfig {
        GlftConfig {
            gamma: 1.0,
            sigma_ewma_ms: 0.0,
            q_max_raw: 20_000,
            fill_intensity: 1.0,
        }
    }
}

/// Resulting two-sided quotes around fair value (raw price units).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct GlftQuotes {
    /// Bid quote: strictly below fair (≥ 1 raw unit distance).
    pub bid_raw: i64,
    /// Ask quote: strictly above fair (≥ 1 raw unit distance).
    pub ask_raw: i64,
}

/// Compute GLFT quotes for the current fair value / position / variance.
///
/// `sigma` is the caller-updated EWMA variance of mid returns for this
/// event (see [`EwmaVariance`]); when it is negative or non-finite the
/// config fallback `sigma_ewma_ms` is used, else 0.
///
/// Deterministic sanitization (total function, never panics):
/// * `position / q_max` is clamped to `[-1, 1]` (positions beyond the cap
///   saturate the skew; `q_max ≤ 0` disables inventory skew);
/// * invalid `γ` (non-finite, ≤ 0) disables the risk term;
/// * invalid `λ` (non-finite, ≤ 0) disables the intensity term;
/// * both half-distances are floored at [`MIN_DELTA_RAW`] and the final
///   prices are saturated into `[1, i64::MAX]`.
#[must_use]
pub fn glft_quotes(fair_raw: i64, position_raw: i64, sigma: f64, cfg: &GlftConfig) -> GlftQuotes {
    let gamma = if cfg.gamma.is_finite() && cfg.gamma > 0.0 {
        cfg.gamma
    } else {
        0.0
    };
    let sigma2 = if sigma.is_finite() && sigma >= 0.0 {
        sigma
    } else if cfg.sigma_ewma_ms.is_finite() && cfg.sigma_ewma_ms >= 0.0 {
        cfg.sigma_ewma_ms
    } else {
        0.0
    };
    let lambda = if cfg.fill_intensity.is_finite() && cfg.fill_intensity > 0.0 {
        cfg.fill_intensity
    } else {
        0.0
    };
    let q_max = cfg.q_max_raw as f64;
    let q_frac = if q_max > 0.0 && cfg.q_max_raw > 0 {
        (position_raw as f64 / q_max).clamp(-1.0, 1.0)
    } else {
        0.0
    };

    let skew = gamma * sigma2; // ≥ 0 (both factors sanitized)
    let intensity = if lambda > 0.0 {
        A_OVER_LAMBDA / lambda
    } else {
        0.0
    };
    // Half-width from the reservation + inventory skew split evenly.
    // f64::max (not clamp): NaN-safe — a NaN width floors to MIN_DELTA.
    let width = skew * (1.0 + q_frac.abs()) + intensity;
    let d_bid = (width + skew * q_frac * 0.5).max(MIN_DELTA_RAW); // fair − bid
    let d_ask = (width - skew * q_frac * 0.5).max(MIN_DELTA_RAW); // ask − fair

    let d_bid_i = d_bid.round() as i64; // saturating cast: inf → i64::MAX
    let d_ask_i = d_ask.round() as i64;
    let bid = (i128::from(fair_raw) - i128::from(d_bid_i)).clamp(1, i128::from(i64::MAX)) as i64;
    let ask = (i128::from(fair_raw) + i128::from(d_ask_i)).clamp(1, i128::from(i64::MAX)) as i64;
    GlftQuotes {
        bid_raw: bid,
        ask_raw: ask,
    }
}

/// Caller-side EWMA variance of mid returns — the canonical updater for
/// the `sigma` argument of [`glft_quotes`] (contract: «σ² — EWMA variance
/// of mid returns … updated externally by caller each event»).
///
/// Feed the per-event mid return `x = (mid_t − mid_{t−1}) / mid_{t−1}`;
/// the estimate updates as `var ← (1−α)·var + α·x²` with `α ∈ (0, 1]` the
/// per-update decay (e.g. `α = 1 − exp(−ln2 / half_life_events)`).
/// Deterministic pure-`f64` state; the first update initializes `var` to
/// `x²` (no burn-in bias toward 0).
#[derive(Copy, Clone, Debug, PartialEq)]
pub struct EwmaVariance {
    alpha: f64,
    var: f64,
    initialized: bool,
}

impl EwmaVariance {
    /// Create an updater with per-update decay `alpha ∈ (0, 1]`. Panics on
    /// out-of-range alpha (caller config bug — fail loud, not silent).
    #[must_use]
    pub fn new(alpha: f64) -> EwmaVariance {
        assert!(
            alpha > 0.0 && alpha <= 1.0 && alpha.is_finite(),
            "EwmaVariance alpha must be in (0, 1]"
        );
        EwmaVariance {
            alpha,
            var: 0.0,
            initialized: false,
        }
    }

    /// Feed one mid return; returns the updated variance estimate.
    /// Non-finite returns are ignored (data-quality anomaly — the estimate
    /// stays at its last value).
    pub fn update(&mut self, x: f64) -> f64 {
        if !x.is_finite() {
            return self.var;
        }
        if !self.initialized {
            self.initialized = true;
            self.var = x * x;
        } else {
            self.var = (1.0 - self.alpha) * self.var + self.alpha * x * x;
        }
        self.var
    }

    /// Current variance estimate (0 before the first update).
    #[must_use]
    pub const fn value(&self) -> f64 {
        self.var
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quotes_straddle_fair_at_zero_position() {
        let cfg = GlftConfig::default();
        let q = glft_quotes(1_000_000, 0, 0.01, &cfg);
        assert!(q.bid_raw < 1_000_000);
        assert!(q.ask_raw > 1_000_000);
        // exact: width = γ·σ²·(1+0) + 1/λ = 0.01 + 1 = 1.01 → 1 raw per side
        assert_eq!(q.bid_raw, 1_000_000 - 1);
        assert_eq!(q.ask_raw, 1_000_000 + 1);
    }

    #[test]
    fn inventory_skew_direction_known_answer() {
        let cfg = GlftConfig {
            gamma: 100.0,
            sigma_ewma_ms: 0.0,
            q_max_raw: 20_000,
            fill_intensity: 1.0,
        };
        // long half-cap: q_frac = +0.5 → skew = 100·0.01 = 1
        // width = 1·1.5 + 1 = 2.5; d_bid = 2.5 + 0.25 = 2.75 → 3; d_ask = 2.5 − 0.25 = 2.25 → 2
        let q = glft_quotes(1_000_000, 10_000, 0.01, &cfg);
        assert_eq!(q.bid_raw, 1_000_000 - 3);
        assert_eq!(q.ask_raw, 1_000_000 + 2);
        // short half-cap mirrors: bid closer, ask farther
        let q = glft_quotes(1_000_000, -10_000, 0.01, &cfg);
        assert_eq!(q.bid_raw, 1_000_000 - 2);
        assert_eq!(q.ask_raw, 1_000_000 + 3);
    }

    #[test]
    fn degenerate_inputs_still_straddle_strictly() {
        let cfg = GlftConfig::default();
        for sigma in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0] {
            let q = glft_quotes(500_000, 0, sigma, &cfg);
            assert!(q.bid_raw < 500_000 && q.ask_raw > 500_000, "sigma={sigma}");
        }
        let bad = GlftConfig {
            gamma: 0.0,
            fill_intensity: 0.0,
            ..GlftConfig::default()
        };
        let q = glft_quotes(500_000, 19_999, 0.5, &bad);
        assert_eq!(q.bid_raw, 499_999);
        assert_eq!(q.ask_raw, 500_001);
    }

    #[test]
    fn ewma_variance_stream() {
        // f64 exactness: 0.1² = 0.010000000000000002 — compare with a
        // tolerance, not bit equality.
        let mut ev = EwmaVariance::new(0.5);
        assert_eq!(ev.value(), 0.0);
        let v1 = ev.update(0.1); // init: r²
        assert!((v1 - 0.01).abs() < 1e-17, "init var {v1}");
        let v2 = ev.update(0.1); // (1−α)·v1 + α·r²
        assert!((v2 - 0.01).abs() < 1e-17, "steady var {v2}");
        assert_eq!(ev.update(f64::NAN), v2); // non-finite ignored
        let v3 = ev.update(0.0); // (1−α)·v2
        assert!((v3 - 0.005).abs() < 1e-17, "decay var {v3}");
    }

    #[test]
    #[should_panic(expected = "alpha must be in (0, 1]")]
    fn ewma_variance_rejects_bad_alpha() {
        let _ = EwmaVariance::new(0.0);
    }
}
