//! Strategy configuration and the quoting state machine regimes
//! (`docs/strategy_design.md` S1, S3).

/// Quoting regime of [`crate::SignalStrategy`] (S1 state machine).
///
/// ```text
///        signal≠0 / fill                fill / signal decay
/// Flat ────────────────► QuoteBid/Ask ──► QuoteBoth ──► (|pos| > cap) Flatten ──► Flat
///        (hysteresis-      (one side       (two sides                    (reduce-only,
///         gated)           at the touch)   at fair ± δ)                   pos = 0 → Flat)
///                                   ▲
///                   mean markout<0  │  mean markout>0
///              (any quote regime) ──┴──► Shield (δ × shield_multiplier)
/// ```
///
/// Transitions are evaluated **only on Book events** (requote cadence) and
/// are gated by [`StrategyConfig::min_requote_events`] hysteresis. Trades
/// update position/PnL bookkeeping (the simulator owns the ledger) but never
/// trigger a transition.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Default)]
pub enum Regime {
    /// No position and no directional signal: do nothing (cancel leftovers).
    #[default]
    Flat,
    /// `signal_raw > +threshold` and `pos ≤ 0`: quote the bid side only, at
    /// the best bid (join the touch); cancel any ask.
    QuoteBid,
    /// `signal_raw < −threshold` and `pos ≥ 0`: quote the ask side only, at
    /// the best ask; cancel any bid.
    QuoteAsk,
    /// Position open, no usable directional view (`|signal| ≤ threshold` or
    /// the direction is blocked by the position gate): quote both sides at
    /// `fair ± δ` (naive-MM path, inventory managed by S2 sizing).
    QuoteBoth,
    /// Adverse selection detected (`AdverseState` mean mark-out < 0):
    /// two-sided quoting with the half-spread widened by
    /// [`StrategyConfig::shield_multiplier`]. Lifts when the mean mark-out
    /// over the latest window crosses back above the threshold.
    Shield,
    /// `|pos| > position_cap`: opposite-side only, reduce-only sizing
    /// (`min(qty_per_quote, |pos|)`). Returns to [`Regime::Flat`] at
    /// `pos = 0`.
    Flatten,
}

/// Strategy configuration (S1–S3; defaults mirror the α-gate harness).
///
/// All money/qty fields are integers (raw fixed units: price scale 1e-4,
/// qty scale 1e-6). Floats appear only in the signal/model domain
/// (`signal_threshold_raw`, `alpha`, `shield_multiplier`) — the documented
/// numeric boundary: floats are decision parameters, integers are money.
#[derive(Copy, Clone, Debug, PartialEq)]
pub struct StrategyConfig {
    /// Quote half-spread in raw price units around the fair anchor
    /// (default 500 = half a tick on a 100-raw-tick instrument).
    pub delta_raw: i64,
    /// Absolute inventory cap in raw qty units; `|pos| > cap` forces
    /// [`Regime::Flatten`] (default 20_000 = 0.02 BTC).
    pub position_cap_raw: i64,
    /// Nominal per-quote size in raw qty units, further capped by the
    /// remaining inventory room (default 5_000 = 0.005 BTC).
    pub qty_per_quote_raw: i64,
    /// Direction threshold on `signal_raw` (raw price units): above `+t`
    /// → bid side, below `−t` → ask side, else both sides (default 100.0
    /// = one tick of predicted move).
    pub signal_threshold_raw: f64,
    /// Signal multiplier α applied at signal computation:
    /// `signal_raw = predict × mid_raw × α` (default 1.0).
    pub alpha: f64,
    /// Adverse-selection half-spread multiplier while the mean mark-out is
    /// negative (default 1.5 per the contract).
    pub shield_multiplier: f64,
    /// Adverse mark-out rolling window M — the mean over the latest M
    /// fills drives Shield entry/exit (default 50).
    pub adverse_window: usize,
    /// Hysteresis: minimum book events between regime switches (default 5;
    /// prevents flapping).
    pub min_requote_events: u64,
    /// Size quantization step in raw qty units (default 100 = 0.0001 BTC).
    /// Sizes are truncated to whole lots; a size below one lot is skipped.
    pub lot_step_raw: i64,
}

impl Default for StrategyConfig {
    fn default() -> StrategyConfig {
        StrategyConfig {
            delta_raw: 500,
            position_cap_raw: 20_000,
            qty_per_quote_raw: 5_000,
            signal_threshold_raw: 100.0,
            alpha: 1.0,
            shield_multiplier: 1.5,
            adverse_window: 50,
            min_requote_events: 5,
            lot_step_raw: 100,
        }
    }
}

impl StrategyConfig {
    /// Defensive floors for the derived quantities used by the engine:
    /// the effective half-spread is at least 1 raw unit (a zero/negative
    /// `delta_raw` would otherwise be able to produce a crossed pair) and
    /// the lot step is at least 1. Config bugs degrade to the floor instead
    /// of panicking in the event loop.
    #[must_use]
    pub fn delta_floor_raw(&self) -> i64 {
        self.delta_raw.max(1)
    }

    /// [`Self::lot_step_raw`] floored at 1 (see [`Self::delta_floor_raw`]).
    #[must_use]
    pub fn lot_floor_raw(&self) -> i64 {
        self.lot_step_raw.max(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_the_contract() {
        let c = StrategyConfig::default();
        assert_eq!(c.delta_raw, 500);
        assert_eq!(c.position_cap_raw, 20_000);
        assert_eq!(c.qty_per_quote_raw, 5_000);
        assert_eq!(c.signal_threshold_raw, 100.0);
        assert_eq!(c.alpha, 1.0);
        assert_eq!(c.shield_multiplier, 1.5);
        assert_eq!(c.adverse_window, 50);
        assert_eq!(c.min_requote_events, 5);
        assert_eq!(c.lot_step_raw, 100);
    }

    #[test]
    fn floors_are_total() {
        let c = StrategyConfig {
            delta_raw: 0,
            lot_step_raw: -7,
            ..StrategyConfig::default()
        };
        assert_eq!(c.delta_floor_raw(), 1);
        assert_eq!(c.lot_floor_raw(), 1);
    }
}
