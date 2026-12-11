//! VaR-lite — historical Value-at-Risk / Expected Shortfall on a rolling
//! per-interval return series (`HTF_PLAN` III.3.3/III.3.4).
//!
//! **Float boundary (deliberate, same convention as the backtester's
//! `sharpe_x1000`):** statistics over returns do not need exactness —
//! returns are `f64` ratios; money itself never flows through this
//! module. Nothing here converts back into prices/positions.
//!
//! ## Bounded window (24/7 hazard)
//!
//! Only the latest [`VaRlite::max_samples`] returns are kept (`push_return`
//! evicts the oldest once full — a ring over insertion order plus its
//! sorted mirror), so a permanently running process cannot grow memory or
//! dilute the tail with stale regimes. Default window: 86 400 = one day of
//! per-second returns. `max_samples == 0` stores nothing (a zero window
//! fabricates no risk number).
//!
//! ## Definitions (pinned)
//!
//! With `n = len()` (capped at `max_samples`) stored returns sorted
//! ascending, tail mass `α = 1 − confidence`, nearest-rank quantile index
//! `k = min(max(⌈α·n⌉, 1), n)`:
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

/// Default window: 86 400 returns = one day of per-second samples.
pub const DEFAULT_MAX_SAMPLES: usize = 86_400;

/// Rolling historical VaR/CVaR over a **bounded window** of per-interval
/// returns (latest [`VaRlite::max_samples`] samples; oldest evicted once
/// full — memory is O(max_samples), never unbounded).
///
/// Keeps both the insertion-order window (`returns`, ring semantics via
/// `VecDeque`) and a sorted mirror so [`VaRlite::var`] / [`VaRlite::cvar`]
/// are O(tail) instead of re-sorting per call. Complexity, documented
/// choice: [`VaRlite::push_return`] is O(n) — binary search plus a
/// `Vec::insert` memmove into the sorted mirror, plus one memmove removal
/// on eviction when the window is full. An incremental order-statistics
/// tree would push updates to O(log n) but complicates the pinned
/// nearest-rank/ties semantics; intraday windows hold thousands of
/// samples, so both costs are microseconds.
#[derive(Clone, Debug)]
pub struct VaRlite {
    /// Live window in push order (`front` = oldest, evicted first).
    returns: std::collections::VecDeque<f64>,
    /// Sorted ascending mirror of `returns` (invariant maintained on
    /// every push and every eviction).
    sorted: Vec<f64>,
    confidence: f64,
    /// Window capacity: pushes beyond this evict the oldest sample.
    max_samples: usize,
}

impl Default for VaRlite {
    /// Default tracker: 95 % confidence over the default one-day window.
    fn default() -> VaRlite {
        VaRlite::new(0.95)
    }
}

impl VaRlite {
    /// New tracker at the given confidence level (e.g. `0.95`) over the
    /// default window ([`DEFAULT_MAX_SAMPLES`]).
    pub fn new(confidence: f64) -> VaRlite {
        VaRlite::with_max_samples(confidence, DEFAULT_MAX_SAMPLES)
    }

    /// New tracker at the given confidence level over a window of
    /// `max_samples` latest returns (`0` = store nothing).
    pub fn with_max_samples(confidence: f64, max_samples: usize) -> VaRlite {
        VaRlite {
            returns: std::collections::VecDeque::new(),
            sorted: Vec::new(),
            confidence,
            max_samples,
        }
    }

    /// Record one per-interval return `r = Δequity / equity_prev`. When
    /// the window is full the oldest return is evicted first, so `len()`
    /// never exceeds [`VaRlite::max_samples`]. Non-finite values are
    /// ignored (see [module docs](self)).
    pub fn push_return(&mut self, r: f64) {
        if !r.is_finite() || self.max_samples == 0 {
            return;
        }
        if self.returns.len() >= self.max_samples {
            // Evict the oldest sample (FIFO) from both mirrors. Any
            // equal-value occurrence is equivalent for multiset
            // statistics; `partition_point` picks the first
            // deterministically.
            let oldest = self.returns.pop_front().expect("len >= max >= 1");
            let idx = self.sorted.partition_point(|&x| x < oldest);
            self.sorted.remove(idx);
        }
        let idx = self.sorted.partition_point(|&x| x < r);
        self.sorted.insert(idx, r);
        self.returns.push_back(r);
    }

    /// Number of stored returns (never above [`VaRlite::max_samples`]).
    #[inline]
    pub fn len(&self) -> usize {
        self.returns.len()
    }

    /// Whether no returns are stored.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.returns.is_empty()
    }

    /// Window capacity: the oldest return is evicted once this many are
    /// stored.
    #[inline]
    pub const fn max_samples(&self) -> usize {
        self.max_samples
    }

    /// Configured confidence level.
    #[inline]
    pub const fn confidence(&self) -> f64 {
        self.confidence
    }

    /// Historical VaR at the configured confidence, as a positive loss
    /// fraction (`0.02` = a 2% per-interval loss threshold). Computed on
    /// the stored window (latest `max_samples` returns) only. `0.0` when
    /// empty or the confidence is invalid (see [module docs](self)).
    pub fn var(&self) -> f64 {
        let Some(q) = self.quantile() else {
            return 0.0;
        };
        -q
    }

    /// Historical CVaR (expected shortfall) at the configured
    /// confidence: negated mean of all windowed returns at or below the
    /// VaR quantile. Always `>=` [`VaRlite::var`] for a valid confidence;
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

    #[test]
    fn default_tracker_pinned() {
        let v = VaRlite::default();
        assert_eq!(v.confidence(), 0.95);
        assert_eq!(v.max_samples(), DEFAULT_MAX_SAMPLES);
        assert!(v.is_empty());
    }
}
