//! Simulation report — fills, rejects, economics, equity curve, Sharpe
//! (`docs/truth_engine_design.md` §1.4/§1.5).
//!
//! Units and boundaries (the single place where floats are allowed):
//! * money accumulators (`realized_pnl_raw`, `fees_total_raw`,
//!   `funding_total_raw`) are **i128 notional_raw** = 1e-10 quote units;
//! * the equity curve is kept in the **x2 mid domain**
//!   (`equity_x2 = realized_x2 − 2·fees − 2·funding + pos·mid_x2 −
//!   open_cost_x2`; `realized_x2` is already doubled, fees/funding are
//!   x1-raw) so a half-tick mid never loses information; it is
//!   halved only at display time;
//! * [`sharpe_x1000`] is the ONLY float computation in the crate — returns
//!   are `f64` diffs of integer equity samples, mean/std are `f64`, the
//!   result is rounded to `sharpe · 1000` as `i64`. This boundary is
//!   deliberate: statistics over returns do not need exactness, money does.

use dte_core::book::Side;

/// One resting-order fill, in stream order.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct FillRecord {
    /// Sim time of the depleting trade (ns).
    pub ts_ns: i64,
    /// Order id that was filled.
    pub order_id: u64,
    /// Order side (a fill on a resting Bid order = we bought).
    pub side: Side,
    /// Fill price (raw fixed units).
    pub price_raw: i64,
    /// Filled quantity (raw fixed units).
    pub qty_raw: i64,
    /// Exact maker fee for this fill (1e-10 quote units, >= 0; half-up).
    pub fee_raw_quote: i128,
    /// Foreign queue ahead of the order at the moment of the fill — the
    /// calibration anchor for adverse-selection analysis (`HTF_PLAN` II.1
    /// mark-out / queue fields).
    pub q_ahead_at_fill: i64,
}

/// Why an action was rejected.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum RejectReason {
    /// Post-only order whose price crossed the book at materialization
    /// (buy >= best ask, or sell <= best bid, opposite side non-empty).
    PostOnly,
    /// The per-second action budget (`SimConfig::max_actions_per_sec`) was
    /// exhausted in the current sim-time window.
    RateLimited,
    /// Strategy contract violation at materialization: `price_raw <= 0` or
    /// `qty_raw <= 0` on a `PlaceLimit`. Surfaces loudly instead of panicking.
    Invalid,
}

/// One rejected action, in materialization order.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct RejectRecord {
    /// Sim time of the materialization (ns).
    pub ts_ns: i64,
    /// Rejection reason.
    pub reason: RejectReason,
}

/// Final report of one simulation run. `PartialEq` is deliberate: the
/// determinism gate (`determinism_same_archive_same_fills`) asserts two
/// runs of the same input produce **equal reports**, field for field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimReport {
    /// Every fill, in stream order.
    pub fills: Vec<FillRecord>,
    /// Every reject, in materialization order.
    pub rejects: Vec<RejectRecord>,
    /// Orders removed by a materialized cancel that found them resting
    /// (including cancels of not-yet-materialized places and `CancelAll`).
    pub cancelled: u64,
    /// Cancels that materialized after their order was already fully
    /// filled — the visible outcome of the cancel-vs-fill race.
    pub cancel_after_fill: u64,
    /// Funding boundaries that fired on a non-zero position.
    pub funding_events: u64,
    /// Realized PnL (i128, 1e-10 quote units). Internally accumulated in
    /// the x2 mid domain; halved (truncating toward zero) at report time.
    pub realized_pnl_raw: i128,
    /// Sum of fees paid (i128, 1e-10 quote units, >= 0).
    pub fees_total_raw: i128,
    /// Signed funding paid (i128, 1e-10 quote units): **positive = we
    /// paid** (long position with positive rate pays), negative = received.
    pub funding_total_raw: i128,
    /// Final position (base coin raw units, signed).
    pub final_position_raw: i64,
    /// Equity samples `(sim_time_ns, equity_x2)` on the epoch-aligned
    /// `return_interval_ms` grid plus one final sample at the last event.
    /// `equity_x2 = realized_x2 − 2·(fees + funding) + unrealized_x2` —
    /// the x2 mid domain (`realized_x2` already doubled; fees/funding are
    /// x1 raw; halve for quote units).
    pub equity_curve: Vec<(i64, i128)>,
    /// Annualized Sharpe × 1000 (rounded). Formula and float boundary:
    /// [`sharpe_x1000`]. 0 when there are fewer than two returns or the
    /// return standard deviation is zero (including constant equity).
    pub sharpe_x1000: i64,
}

impl SimReport {
    /// FNV-1a 64-bit chain over every fill record, field by field, in
    /// stream order. The determinism anchor of a run: same archive +
    /// strategy + config → identical digest, bit-for-bit, on every
    /// compiler/platform (style of the `dte-core` checkpoint chain).
    #[must_use]
    pub fn fills_digest(&self) -> u64 {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for f in &self.fills {
            h = mix_u64(h, f.ts_ns as u64);
            h = mix_u64(h, f.order_id);
            h = mix_u64(h, f.side as u64);
            h = mix_u64(h, f.price_raw as u64);
            h = mix_u64(h, f.qty_raw as u64);
            h = mix_i128(h, f.fee_raw_quote);
            h = mix_u64(h, f.q_ahead_at_fill as u64);
        }
        h
    }
}

/// FNV-1a fold of one `u64` (little-endian bytes) into the chain.
#[must_use]
pub(crate) fn mix_u64(mut h: u64, v: u64) -> u64 {
    for shift in (0..64).step_by(8) {
        h ^= (v >> shift) as u8 as u64;
        h = h.wrapping_mul(0x0100_0000_01b3); // FNV-1a 64-bit prime
    }
    h
}

/// FNV-1a fold of one `i128` as two little-endian `u64` halves.
#[must_use]
pub(crate) fn mix_i128(h: u64, v: i128) -> u64 {
    let h = mix_u64(h, v as u64);
    mix_u64(h, (v >> 64) as u64)
}

/// Number of milliseconds in a (365-day) year.
const MS_PER_YEAR: f64 = 365.0 * 24.0 * 3_600.0 * 1_000.0; // 31_536_000_000

/// Annualized Sharpe of an equity curve, reported as `round(sharpe·1000)`.
///
/// **The formula (fixed contract, `docs/truth_engine_design.md` §1.4):**
///
/// 1. Sample equity on the `return_interval_ms` grid (see
///    `SimReport::equity_curve`).
/// 2. Per-interval returns are **absolute PnL diffs** `r_i = E_i − E_{i−1}`
///    (raw quote units → `f64`), NOT relative returns `(E_i −
///    E_{i−1}) / E_{i−1}`. This is the only `f64` arithmetic in the crate.
///    The absolute convention is deliberate: relative returns explode on a
///    tiny equity base — a +$0.01 change on a $0.01 base is a +100%
///    "return" that poisons the std (the start of a run, where fees dip
///    equity near/below zero, is exactly where this bites).
/// 3. `sharpe = mean(r) / std(r) · sqrt(periods_per_year)` with
///    `periods_per_year = 31_536_000_000 / return_interval_ms`
///    (365·24·3600·1000 ms per year), `std` = sample standard deviation
///    (n−1 denominator, n >= 2).
/// 4. `std == 0` → `0` (a constant equity — or any constant-return series —
///    carries no evidence of risk-adjusted skill; dividing by zero would
///    fabricate infinity). Same for `n < 2` returns and non-finite results.
/// 5. `sharpe_x1000 = round(sharpe · 1000)` as `i64` (saturating cast).
#[must_use]
pub fn sharpe_x1000(curve: &[(i64, i128)], return_interval_ms: i64) -> i64 {
    if return_interval_ms <= 0 || curve.len() < 2 {
        return 0;
    }
    let mut sum = 0.0f64;
    let mut count = 0usize;
    let mut returns: Vec<f64> = Vec::with_capacity(curve.len());
    // Absolute PnL diffs (raw quote units → f64), NOT relative returns.
    // Relative returns (Δ/E_{i-1}) explode when equity ≈ 0 (start of test,
    // fees dipping below zero): a +$0.01 change on $0.01 base yields a
    // +100% return that poisons the std. Gate harness (gate_ridge_oos.rs)
    // uses the same absolute-diff convention.
    for window in curve.windows(2) {
        let r = (window[1].1 - window[0].1) as f64;
        returns.push(r);
        sum += r;
        count += 1;
    }
    if count < 2 {
        return 0;
    }
    let mean = sum / count as f64;
    let mut var_acc = 0.0f64;
    for &r in &returns {
        let d = r - mean;
        var_acc += d * d;
    }
    let std = (var_acc / (count - 1) as f64).sqrt();
    if std == 0.0 {
        return 0;
    }
    let periods_per_year = MS_PER_YEAR / return_interval_ms as f64;
    let sharpe = mean / std * periods_per_year.sqrt();
    if !sharpe.is_finite() {
        return 0;
    }
    let scaled = sharpe * 1000.0;
    scaled.round() as i64
}
