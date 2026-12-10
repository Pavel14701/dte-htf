//! P5 — adverse-selection correction (`docs/pricing_design.md` §P5).
//!
//! After each fill the strategy records the mark-out
//! `markout = (mid_{t+Δ} − fill_price) · side_sign` with `Δ` = 250 ms
//! (caller-measured; this module stores the series). The quotes widen by
//! `adverse_multiplier` while the **mean mark-out over the latest
//! `window` fills** is below `multiplier_threshold` (default 0):
//!
//! ```text
//! multiplier = adverse_multiplier  if mean(markouts_last_M) < 0
//!            = 1.0                 otherwise
//! ```
//!
//! The rolling window **is** the hysteresis (contract: «возвращается к 1.0
//! только если mean_markout > 0 на последних M fills»): isolated positive
//! mark-outs do not flip the multiplier back — the mean over the whole
//! latest-M window must cross the threshold, so the state is sticky under
//! noise. The caller multiplies the GLFT half-distances by
//! [`AdverseState::multiplier`] (1.0 = neutral, default adverse 1.5).
//!
//! `f64` domain throughout: mark-outs are model-domain values (price
//! deltas consumed by a threshold comparison), not ledger money — the
//! money boundary stays in the backtester's `i128` notional domain.

use std::collections::VecDeque;

/// Adverse-selection correction configuration (§P5).
#[derive(Copy, Clone, Debug, PartialEq)]
pub struct AdverseCorrection {
    /// Rolling window `M`: number of latest fills the mean mark-out is
    /// taken over (default 50 per the contract).
    pub window: usize,
    /// Mean-markout threshold below which adverse selection is detected
    /// (default 0 — any negative mean widens).
    pub multiplier_threshold: f64,
    /// Width multiplier applied to the GLFT half-distances while adverse
    /// (default 1.5 per the contract).
    pub adverse_multiplier: f64,
}

impl Default for AdverseCorrection {
    fn default() -> AdverseCorrection {
        AdverseCorrection {
            window: 50,
            multiplier_threshold: 0.0,
            adverse_multiplier: 1.5,
        }
    }
}

/// Rolling mark-out state (one per instrument).
#[derive(Clone, Debug)]
pub struct AdverseState {
    /// Latest mark-outs, oldest first (kept at `cfg.window` length).
    pub markouts: VecDeque<f64>,
    /// Correction configuration this state runs under.
    pub cfg: AdverseCorrection,
}

impl AdverseState {
    /// New state with the given configuration.
    #[must_use]
    pub fn new(cfg: AdverseCorrection) -> AdverseState {
        AdverseState {
            markouts: VecDeque::new(),
            cfg,
        }
    }

    /// Record one fill's mark-out. Non-finite values are ignored (a
    /// corrupted measurement must not poison the mean). The deque is
    /// trimmed to the configured window here, so `multiplier` is always
    /// the mean over the latest `M` fills.
    pub fn record_fill_markout(&mut self, markout: f64) {
        if !markout.is_finite() {
            return;
        }
        self.markouts.push_back(markout);
        let window = self.cfg.window.max(1);
        while self.markouts.len() > window {
            self.markouts.pop_front();
        }
    }

    /// Mean mark-out over the recorded (latest ≤ M) fills; `None` before
    /// the first valid fill.
    #[must_use]
    pub fn mean_markout(&self) -> Option<f64> {
        if self.markouts.is_empty() {
            return None;
        }
        let n = self.markouts.len() as f64;
        Some(self.markouts.iter().sum::<f64>() / n)
    }

    /// Current quote-width multiplier: `adverse_multiplier` while the
    /// latest-window mean mark-out is below `multiplier_threshold`, else
    /// 1.0 (neutral). 1.0 before any fill.
    #[must_use]
    pub fn multiplier(&self) -> f64 {
        match self.mean_markout() {
            Some(mean) if mean < self.cfg.multiplier_threshold => self.cfg.adverse_multiplier,
            _ => 1.0,
        }
    }
}

impl Default for AdverseState {
    fn default() -> AdverseState {
        AdverseState::new(AdverseCorrection::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn window_trims_to_configured_length() {
        let mut st = AdverseState::new(AdverseCorrection {
            window: 3,
            ..AdverseCorrection::default()
        });
        for v in [1.0, 2.0, 3.0, 4.0, 5.0] {
            st.record_fill_markout(v);
        }
        assert_eq!(st.markouts.len(), 3);
        // only the latest 3 count: mean(3,4,5) = 4
        assert_eq!(st.mean_markout(), Some(4.0));
    }

    #[test]
    fn non_finite_markouts_are_ignored() {
        let mut st = AdverseState::default();
        st.record_fill_markout(f64::NAN);
        st.record_fill_markout(f64::INFINITY);
        assert_eq!(st.mean_markout(), None);
        assert_eq!(st.multiplier(), 1.0);
        st.record_fill_markout(-1.0);
        assert_eq!(st.mean_markout(), Some(-1.0));
    }

    #[test]
    fn neutral_multiplier_before_any_fill() {
        let st = AdverseState::default();
        assert_eq!(st.multiplier(), 1.0);
    }

    #[test]
    fn custom_threshold_and_multiplier() {
        let mut st = AdverseState::new(AdverseCorrection {
            window: 10,
            multiplier_threshold: -0.5,
            adverse_multiplier: 2.0,
        });
        st.record_fill_markout(-0.4); // mean above the (negative) threshold → neutral
        assert_eq!(st.multiplier(), 1.0);
        st.record_fill_markout(-0.6); // mean −0.5 < −0.5? no: equal → neutral
        assert_eq!(st.multiplier(), 1.0);
        st.record_fill_markout(-0.6); // mean −0.533… < −0.5 → adverse
        assert_eq!(st.multiplier(), 2.0);
    }
}
