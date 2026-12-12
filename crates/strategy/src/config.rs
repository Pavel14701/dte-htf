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

/// P(Fill)-scaled quote sizing (Stage I integration of the calibrated
/// logistic fill model, `docs/pricing_design.md` §P4 / PR №6 stage D/I).
///
/// When enabled **and** a [`PFillModel`](dte_pricing::PFillModel) is
/// attached to the engine (builder `SignalStrategy::with_pfill_model`),
/// every quote placement predicts the fill probability `p` from the
/// 6 gate-harness features and scales the base size by
/// `clamp(p / p_ref, size_floor, 1.0)` where `p_ref` is the rolling median
/// of recently predicted probabilities (a relative baseline — the sizing
/// reacts to p *relative to the recent regime*, not in absolute terms).
/// The scale is applied to the base size **before** lot quantization.
///
/// `enabled` defaults to **false** (plan-pinned): the feature ships dark
/// until calibration is promoted; with the flag off (or no model
/// attached) the engine's behavior is bit-identical to the pre-existing
/// sizing — no feature tracking, no model calls, no size changes.
#[derive(Copy, Clone, Debug, PartialEq)]
pub struct PfillSizingConfig {
    /// Master switch (default **false**, plan-pinned). When false the
    /// engine ignores an attached model entirely and sizes quotes exactly
    /// as before (bit-identical control).
    pub enabled: bool,
    /// Lower clamp of the scale factor (default 0.2): a fill probability
    /// far below the rolling reference shrinks the quote to at most 20% of
    /// the base size — never to zero (a sub-lot scaled size still skips
    /// through the normal lot quantization, the existing 0-skip rule).
    /// Defensive clamps at use site: NaN/±inf degrade to the 0.2 default,
    /// values outside `[0, 1]` are clamped into it.
    pub size_floor: f64,
    /// Rolling window (sim ms) of the `p_ref` median: predicted
    /// probabilities older than this are evicted (default 900_000 =
    /// 15 min). Defensive floor at use site: values < 1 are treated as 1.
    pub p_ref_window_ms: i64,
    /// `p_ref` value during warmup — used until at least 8 samples are in
    /// the window (default 0.5, the neutral prior; the constant is
    /// documented on the engine). Defensive clamps at use site: NaN/±inf
    /// degrade to 0.5, values outside `[0, 1]` are clamped.
    pub p_ref_warmup: f64,
    /// Toxic-flow avoidance (TFA) engine rule (default **false**,
    /// plan-pinned — ships dark like `enabled`). Independent of `enabled`:
    /// when true **and** a [`PFillModel`](dte_pricing::PFillModel) is
    /// attached, each book event applies the reviewer's rule
    /// «P(Fill) > 0.8 но mark_out < 0 → отменить до филла» at the
    /// production-strategy level. A side is **triggered** when the
    /// engine's adverse-correction state is toxic (`AdverseState` mean
    /// mark-out < 0 — the P5 rolling window that also drives Shield) AND
    /// one of its RESTING orders predicts a fill probability above 0.8 at
    /// its own price. A triggered side is cancelled before it can fill and
    /// stays latched dark — no re-placement — **until the adverse state
    /// clears** (the P5 lift rule; the existing Shield machinery owns the
    /// regime, the rule only masks the wanted-quote slot). Nothing resting
    /// on a side → nothing to do for it. The reduce-only Flatten side is
    /// never triggered nor suppressed (risk reduction is not throttled).
    /// With the flag off, behavior is bit-identical to the legacy engine.
    pub pfill_tfa_enabled: bool,
}

impl Default for PfillSizingConfig {
    fn default() -> PfillSizingConfig {
        PfillSizingConfig {
            enabled: false,
            size_floor: 0.2,
            p_ref_window_ms: 900_000,
            p_ref_warmup: 0.5,
            pfill_tfa_enabled: false,
        }
    }
}

/// Strategy configuration (S1–S3; defaults mirror the α-gate harness).
///
/// All money/qty fields are integers (raw fixed units: price scale 1e-4,
/// qty scale 1e-6). Floats appear only in the signal/model domain
/// (`signal_threshold_raw`, `alpha`, `shield_multiplier`, and the
/// P(Fill)-sizing parameters) — the documented numeric boundary: floats
/// are decision parameters, integers are money.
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
    /// P(Fill)-scaled sizing parameters (Stage I; all disabled by
    /// default — see [`PfillSizingConfig`]).
    pub pfill_sizing: PfillSizingConfig,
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
            pfill_sizing: PfillSizingConfig::default(),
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
        // P(Fill)-sizing: ships dark (plan-pinned flag default false).
        let p = c.pfill_sizing;
        assert!(!p.enabled);
        assert_eq!(p.size_floor, 0.2);
        assert_eq!(p.p_ref_window_ms, 900_000);
        assert_eq!(p.p_ref_warmup, 0.5);
        // TFA engine rule: ships dark too (independent of `enabled`).
        assert!(!p.pfill_tfa_enabled);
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
