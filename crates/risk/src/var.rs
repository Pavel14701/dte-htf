//! VaR-lite — historical Value-at-Risk / Expected Shortfall on a rolling
//! per-interval return series (`HTF_PLAN` III.3.3/III.3.4).
//!
//! **Float boundary (deliberate, same convention as the backtester's
//! `sharpe_x1000`):** statistics over returns do not need exactness —
//! returns are `f64` ratios; money itself never flows through this
//! module. Nothing here converts back into prices/positions.
//!
//! ## Definitions (pinned)
//!
//! With `n` stored returns sorted ascending, tail mass `α = 1 −
//! confidence`, nearest-rank quantile index `k = min(max(⌈α·n⌉, 1), n)`:
//!
//! * `VaR  = − q_k`  where `q_k` is the k-th smallest return — the loss
//!   threshold as a **positive fraction** (negative value means the tail
//!   at this confidence is a *gain*);
//! * `CVaR = − mean({ r : r ≤ q_k })` — expected shortfall: the average
//!   of every return at or below the VaR quantile (ties included), so
//!   `CVaR ≥ VaR` holds by construction (`cvar_always_ge_var`).
//!
//! A non-finite or out-of-range `confidence` (config corruption) makes
//! both return `0.0` — no risk number is fabricated from a broken
//! config. Non-finite returns pushed in are ignored (data corruption
//! must not poison the percentile); `NaN` never enters the sorted cache.
//!
//! Determinism: sorted-insert cache, plain IEEE `f64` in a fixed order.

/// Rolling historical VaR/CVaR over per-interval returns.
///
/// Keeps both the insertion-order series (`returns`) and a sorted cache
/// so [`VaRlite::var`] / [`VaRlite::cvar`] are O(tail) instead of
/// re-sorting per call; [`VaRlite::push_return`] is O(n) (binary search
/// plus a `Vec::insert` memmove). Intraday windows hold thousands of
/// samples, so both costs are microseconds.
#[derive(Clone, Debug)]
pub struct VaRlite {
    returns: Vec<f64>,
    /// Sorted ascending mirror of `returns` (invariant maintained on
    /// every push).
    sorted: Vec<f64>,
    confidence: f64,
}

impl VaRlite {
    /// New tracker at the given confidence level (e.g. `0.95`).
    pub fn new(confidence: f64) -> VaRlite {
        VaRlite {
            returns: Vec::new(),
            sorted: Vec::new(),
            confidence,
        }
    }

    /// Record one per-interval return `r = Δequity / equity_prev`.
    /// Non-finite values are ignored (see [module docs](self)).
    pub fn push_return(&mut self, r: f64) {
        if !r.is_finite() {
            return;
        }
        let idx = self.sorted.partition_point(|&x| x < r);
        self.sorted.insert(idx, r);
        self.returns.push(r);
    }

    /// Number of stored returns.
    #[inline]
    pub fn len(&self) -> usize {
        self.returns.len()
    }

    /// Whether no returns are stored.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.returns.is_empty()
    }

    /// Configured confidence level.
    #[inline]
    pub const fn confidence(&self) -> f64 {
        self.confidence
    }

    /// Historical VaR at the configured confidence, as a positive loss
    /// fraction (`0.02` = a 2% per-interval loss threshold). `0.0` when
    /// empty or the confidence is invalid (see [module docs](self)).
    pub fn var(&self) -> f64 {
        let Some(q) = self.quantile() else {
            return 0.0;
        };
        -q
    }

    /// Historical CVaR (expected shortfall) at the configured
    /// confidence: negated mean of all returns at or below the VaR
    /// quantile. Always `>=` [`VaRlite::var`] for a valid confidence;
    /// `0.0` under the same degenerate conditions.
    pub fn cvar(&self) -> f64 {
        let Some(q) = self.quantile() else {
            return 0.0;
        };
        // Every stored return ≤ q sits in the sorted prefix; `q` itself
        // is in it, so the prefix is never empty here.
        let cnt = self.sorted.partition_point(|&x| x <= q);
        let sum: f64 = self.sorted[..cnt].iter().sum();
        -(sum / cnt as f64)
    }

    /// Nearest-rank `(1 − confidence)`-quantile of the sorted returns,
    /// or `None` when undefined (empty series / invalid confidence).
    fn quantile(&self) -> Option<f64> {
        let n = self.sorted.len();
        let c = self.confidence;
        if n == 0 || !c.is_finite() || c <= 0.0 || c >= 1.0 {
            return None;
        }
        let rank = (((1.0 - c) * n as f64).ceil() as usize).clamp(1, n);
        Some(self.sorted[rank - 1])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn var_empty_or_broken_config_is_zero() {
        let mut v = VaRlite::new(0.95);
        assert_eq!(v.var(), 0.0);
        assert_eq!(v.cvar(), 0.0);
        v.push_return(f64::NAN);
        v.push_return(f64::INFINITY);
        assert_eq!(v.len(), 0, "non-finite returns must not be stored");
        // Confidence outside (0, 1) → no risk number fabricated.
        let v = VaRlite::new(1.0);
        assert_eq!(v.var(), 0.0);
        let v = VaRlite::new(f64::NAN);
        assert_eq!(v.cvar(), 0.0);
    }

    #[test]
    fn push_maintains_sorted_cache() {
        let mut v = VaRlite::new(0.95);
        for r in [0.01, -0.02, 0.005, -0.03125, 0.0] {
            v.push_return(r);
        }
        // var()/cvar() must see the same quantile no matter the push order.
        let mut w = VaRlite::new(0.95);
        for r in [-0.03125, -0.02, 0.0, 0.005, 0.01].into_iter().rev() {
            w.push_return(r);
        }
        assert_eq!(v.var(), w.var());
        assert_eq!(v.cvar(), w.cvar());
    }
}
