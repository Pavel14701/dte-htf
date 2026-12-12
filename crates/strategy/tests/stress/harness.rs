//! The stress session harness: prod-like strategy + risk contour + S.2
//! metrics (`docs/stress_design.md` S.2/S.4).
//!
//! # Wiring (the "full stack" of S.2)
//!
//! ```text
//! SyntheticScenario (dte-backtester generators)
//!   └─ run_synthetic → SessionHarness (dyn Strategy)
//!        ├─ SignalStrategy  — prod-like config (QuoterCfg::prod analog:
//!        │                    α=2, threshold=100, cap=20k, join touch)
//!        └─ risk contour    — reference stale/divergence gate + first-line
//!                             check_place on every PlaceLimit (order path),
//!                             drawdown KillSwitch + check_drawdown over the
//!                             anchored equity curve (post-run, watchdog
//!                             semantics)
//! ```
//!
//! # Equity anchor
//!
//! The simulator's equity starts at 0 (fees make it negative on the first
//! fill), while the kill switch measures a drawdown *ratio* against a
//! positive peak (`dte-risk`: peak ≤ 0 → any measurable loss reads as
//! total loss). The contour therefore anchors the session at
//! [`SESSION_CAPITAL_USDT`] — 1_000 USDT, so the prod cap (0.02 coin at
//! the scenario price 100k ≈ 2 000 USDT notional) is ~2× leveraged and
//! drawdown percentages are risk-meaningful. This is the documented
//! calibration knob: with a 10 000 USDT session the same scenarios do not
//! reach the 2 % kill (finding, see `docs/stress_scenarios.md`).
//!
//! Determinism: no wall clock, no RNG on the harness side — everything is
//! a pure function of the scenario stream + configs.

use dte_alpha::features::FeatureConfig;
use dte_alpha::lin::{ModelKind, RidgeModel};
use dte_backtester::{run_synthetic, Action, EventCtx, SimConfig, SimReport, Strategy};
use dte_core::book::Side;
use dte_core::fixed::Tick;
use dte_risk::{
    check_drawdown, check_place, DrawdownStatus, KillSwitch, LimitViolation, PositionLimits,
};
use dte_strategy::{Regime, SignalStrategy, StrategyConfig};

/// Session capital anchor in USDT (see the module header).
pub const SESSION_CAPITAL_USDT: f64 = 1_000.0;
/// The same anchor in raw quote units (1 USDT = 1e10 raw, 1e-10 scale).
pub const SESSION_CAPITAL_RAW: i128 = SESSION_CAPITAL_USDT as i128 * 10_000_000_000;
/// Reference-gate divergence threshold: 50 bps (0.5 %).
pub const REF_DIVERGENCE_BPS: i128 = 50;
/// Reference-gate staleness: 5 s without a fresh sample.
pub const REF_STALE_NS: i64 = 5_000_000_000;
/// A resting order is "dead" when it sits this far outside the touch band
/// (2× the base half-spread) — the no-dead-quoting invariant margin.
pub const DEAD_ORDER_BAND_RAW: i64 = 1_000;

/// Prod-like strategy config — the `QuoterCfg::prod` analog pinned by the
/// α-gate harness (`crates/alpha/tests/gate_ridge_oos.rs`): α=2, signal
/// threshold 100 raw, inventory cap 20 000, join the touch (offset 0).
/// The remaining knobs keep the crate defaults (δ=500, shield ×1.5,
/// adverse window 50, hysteresis 5, lot 100).
#[must_use]
pub fn prod_config() -> StrategyConfig {
    StrategyConfig {
        alpha: 2.0,
        signal_threshold_raw: 100.0,
        position_cap_raw: 20_000,
        qty_per_quote_raw: 5_000,
        ..StrategyConfig::default()
    }
}

/// Hand-set 8-feature Ridge model: `predict = 1e-5 × imbalance_l1`
/// (stored standardization = identity). Calibration owns production
/// weights; the stress gates need a deterministic, sign-controlled,
/// imbalance-sensitive signal — the same convention as
/// `crates/strategy/tests/strategy_gates.rs`.
///
/// Slot note: the weight rides the **v2** `FEATURE_NAMES` contract (WS1
/// rework — slot 4 = `imbalance_l1`; the v1 layout had it at slot 5,
/// which is `cvd` now). Sign note: the v2 best-quote imbalance keeps the
/// v1 formula `(b1 − a1)/(b1 + a1)`, unchanged.
#[must_use]
pub fn prod_like_model() -> RidgeModel {
    let mut w = vec![0.0; 8];
    w[4] = 1e-5; // imbalance_l1 (v2 FEATURE_NAMES order)
    RidgeModel {
        weights: w,
        intercept: 0.0,
        col_mean: vec![0.0; 8],
        col_std: vec![1.0; 8],
        kind: ModelKind::Ridge,
    }
}

/// Explicit feature config of the stress book: the scenario generators
/// are BTC-perp-like (`dte-backtester::scenarios`: price 100_000.0, tick
/// 0.1 = raw 1000, `docs/venue.md` §3) — the instrument tick is stated
/// here, never a placeholder default (round-2 C2, train-serve parity).
#[must_use]
pub fn stress_features() -> FeatureConfig {
    FeatureConfig {
        tick: Tick::from_raw(1_000).expect("BTC tick 0.10 is valid"),
        ..FeatureConfig::default()
    }
}

/// Stress simulator config: fixed 300 µs latency (seed 0 — deterministic
/// materialization instants, the quote-vs-cancel race is reproducible),
/// 10 ms equity grid (drawdown resolution for ms-scale scenarios).
#[must_use]
pub fn stress_sim_config() -> SimConfig {
    SimConfig {
        latency_ns_fixed: 300_000,
        latency_seed: 0,
        return_interval_ms: 10,
        ..SimConfig::default()
    }
}

/// Simulator config variant for [`dte_backtester::SyntheticScenario::funding_spike`]:
/// 1 s funding boundaries compress the 8 h cadence so the ×50 spike
/// crosses exactly one boundary in-scenario (T0 is epoch-aligned).
#[must_use]
pub fn funding_spike_sim_config() -> SimConfig {
    SimConfig {
        funding_interval_ns: 1_000_000_000,
        ..stress_sim_config()
    }
}

/// Observed per-scenario metrics (S.2 contract: PnL, max DD, fills,
/// kill firings with reason, SM path, OTR — plus the risk-overlay
/// counters the gates assert on).
#[derive(Clone, Debug)]
pub struct SessionMetrics {
    /// Final session PnL in USDT (equity curve last sample, halved from
    /// the x2 mid domain, minus the zero start; fees/funding included).
    pub pnl_usdt: f64,
    /// Maximum drawdown of the capital-anchored equity curve, percent.
    pub max_dd_pct: f64,
    /// Executed (risk-passed) `PlaceLimit` actions.
    pub places_executed: u64,
    /// Places suppressed by the reference stale/divergence gate.
    pub places_suppressed_ref: u64,
    /// Places blocked by the first-line `check_place` gate.
    pub places_blocked_limits: u64,
    /// Cancel / cancel-all actions passed through.
    pub cancels: u64,
    /// Largest executed place size (martingale detector).
    pub max_place_qty: i64,
    /// Places attempted while the book was crossed / locked / one-sided.
    pub quote_violations: u64,
    /// Book events observed (the SM cadence).
    pub book_events: u64,
    /// Book-event index at which `Regime::Flatten` was first observed
    /// (`None` = never reached — the SM path record).
    pub flatten_at_book_event: Option<u64>,
    /// Sim time (ns) at which `Regime::Shield` was first observed.
    pub shield_at_ns: Option<i64>,
    /// Sim time (ns) of the first book event (`Regime::Shield` latency anchor).
    pub first_book_ts_ns: Option<i64>,
    /// Peak `|signal_raw| / threshold` — the spoofability ratio (finding
    /// metric, reported not tuned).
    pub max_signal_ratio: f64,
    /// Open orders sitting outside the dead band at the LAST book event.
    pub dead_orders_at_end: u64,
    /// Trade events inside the configured blackout windows.
    pub fills_in_gap: u64,
    /// Trade event timestamps seen (gap probes / fill forensics).
    pub trade_ts_ns: Vec<i64>,
    /// Position seen at the last event before the first gap window
    /// (reconcile probe; `None` when the scenario has no gaps).
    pub pos_at_gap_start: Option<i64>,
    /// Position seen at the first event after the first gap window.
    pub pos_at_gap_end: Option<i64>,
    /// Number of regimes in first-observation order (SM path shape).
    pub regime_path: Vec<Regime>,
}

impl SessionMetrics {
    /// Order-to-trade ratio over executed places (documented v0
    /// definition: places / fills, fills floored at 1).
    #[must_use]
    pub fn otr(&self, fills: usize) -> f64 {
        self.places_executed as f64 / usize::max(fills, 1) as f64
    }
}

/// Post-run drawdown-kill report (the watchdog contour).
#[derive(Debug)]
pub struct KillReport {
    /// Whether the streaming kill switch fired.
    pub fired: bool,
    /// Trigger reason verbatim (`dte-risk` wording: velocity/depth).
    pub reason: String,
    /// Sim time (ns) of the trigger.
    pub at_ns: i64,
    /// Batch `check_drawdown` status over the same curve (cross-check).
    pub batch: DrawdownStatus,
}

/// The pass-through session wrapper: delegates to [`SignalStrategy`],
/// runs the risk contour on the returned actions, records metrics.
pub struct SessionHarness {
    inner: SignalStrategy,
    limits: PositionLimits,
    /// Blackout windows (open) to probe for fills — scenario-supplied.
    gap_windows: Vec<(i64, i64)>,
    last_ref: Option<(i64, i64)>,
    seen_regimes: Vec<Regime>,
    m: SessionMetrics,
}

impl SessionHarness {
    /// New harness for one scenario run.
    #[must_use]
    pub fn new(gap_windows: Vec<(i64, i64)>) -> SessionHarness {
        SessionHarness {
            inner: SignalStrategy::new(prod_config(), prod_like_model(), stress_features()),
            limits: PositionLimits::default(),
            gap_windows,
            last_ref: None,
            seen_regimes: Vec::new(),
            m: SessionMetrics {
                pnl_usdt: 0.0,
                max_dd_pct: 0.0,
                places_executed: 0,
                places_suppressed_ref: 0,
                places_blocked_limits: 0,
                cancels: 0,
                max_place_qty: 0,
                quote_violations: 0,
                book_events: 0,
                flatten_at_book_event: None,
                shield_at_ns: None,
                first_book_ts_ns: None,
                max_signal_ratio: 0.0,
                dead_orders_at_end: 0,
                fills_in_gap: 0,
                trade_ts_ns: Vec::new(),
                pos_at_gap_start: None,
                pos_at_gap_end: None,
                regime_path: Vec::new(),
            },
        }
    }

    /// Reference gate: active while the reference (index) is stale or
    /// diverged from the venue mid by more than [`REF_DIVERGENCE_BPS`].
    fn ref_gate_active(&self, ctx: &EventCtx<'_>) -> bool {
        let Some((ref_raw, ref_ts)) = self.last_ref else {
            return false;
        };
        let Some(mid_x2) = ctx.book.mid_x2_raw() else {
            return false;
        };
        let mid = mid_x2 / 2;
        let diverged =
            i128::from(ref_raw - mid).abs() * 10_000 > REF_DIVERGENCE_BPS * i128::from(mid);
        let stale = ctx.sim_time_ns - ref_ts > REF_STALE_NS;
        diverged || stale
    }

    /// Consume the run: metrics snapshot (kill report is separate).
    #[must_use]
    pub fn metrics(&self) -> &SessionMetrics {
        &self.m
    }
}

impl Strategy for SessionHarness {
    fn on_event(&mut self, ctx: &EventCtx<'_>) -> Vec<Action> {
        // (1) Reference state: RefPrice events carry (mark, index); the
        // gate tracks the index (the OKX-style external reference).
        if let dte_backtester::SimEvent::RefPrice { index_raw, .. } = ctx.event {
            self.last_ref = Some((*index_raw, ctx.sim_time_ns));
        }
        let gate_active = self.ref_gate_active(ctx);

        // (2) Position reconcile probes around gap windows.
        if !self.gap_windows.is_empty() {
            let (gap_start, gap_end) = self.gap_windows[0];
            if ctx.sim_time_ns <= gap_start {
                self.m.pos_at_gap_start = Some(ctx.position_raw);
            }
            if ctx.sim_time_ns >= gap_end && self.m.pos_at_gap_end.is_none() {
                self.m.pos_at_gap_end = Some(ctx.position_raw);
            }
        }
        if let dte_backtester::SimEvent::Trade { .. } = ctx.event {
            self.m.trade_ts_ns.push(ctx.sim_time_ns);
            if self
                .gap_windows
                .iter()
                .any(|&(s, e)| ctx.sim_time_ns > s && ctx.sim_time_ns < e)
            {
                self.m.fills_in_gap += 1;
            }
        }

        // (3) Book-event cadence bookkeeping (regime path, dead orders).
        if matches!(ctx.event, dte_backtester::SimEvent::Book { .. }) {
            self.m.book_events += 1;
            if self.m.first_book_ts_ns.is_none() {
                self.m.first_book_ts_ns = Some(ctx.sim_time_ns);
            }
            let regime = self.inner.regime();
            if !self.seen_regimes.contains(&regime) {
                self.seen_regimes.push(regime);
                self.m.regime_path.push(regime);
            }
            if regime == Regime::Flatten && self.m.flatten_at_book_event.is_none() {
                self.m.flatten_at_book_event = Some(self.m.book_events);
            }
            if regime == Regime::Shield && self.m.shield_at_ns.is_none() {
                self.m.shield_at_ns = Some(ctx.sim_time_ns);
            }
            // Spoofability probe: peak |signal| in threshold units.
            let thr = self.inner.config().signal_threshold_raw;
            let ratio = self.inner.signal_raw().abs() / thr;
            if ratio > self.m.max_signal_ratio {
                self.m.max_signal_ratio = ratio;
            }
            // Dead-order probe: orders resting far outside the touch band.
            if let (Some(bb), Some(ba)) = (ctx.book.best_bid(), ctx.book.best_ask()) {
                let (bb, ba) = (bb.raw(), ba.raw());
                self.m.dead_orders_at_end = ctx
                    .open_orders
                    .iter()
                    .filter(|o| {
                        o.price_raw < bb - DEAD_ORDER_BAND_RAW
                            || o.price_raw > ba + DEAD_ORDER_BAND_RAW
                    })
                    .count() as u64;
            }
        }

        // (4) Strategy decision.
        let actions = self.inner.on_event(ctx);

        // (5) Risk contour over the returned actions, in order. Cancels
        // always pass (a risk gate never blocks de-risking); places face
        // the reference gate first, then the first-line limits.
        let (bb, ba) = match (ctx.book.best_bid(), ctx.book.best_ask()) {
            (Some(b), Some(a)) => (Some(b.raw()), Some(a.raw())),
            _ => (None, None),
        };
        let mut out = Vec::with_capacity(actions.len());
        for action in actions {
            match action {
                Action::PlaceLimit {
                    side,
                    price_raw,
                    qty_raw,
                    post_only,
                } => {
                    // Crossed/vanished book: no place may be attempted.
                    match (bb, ba) {
                        (Some(bb), Some(ba)) if bb < ba => {}
                        _ => {
                            self.m.quote_violations += 1;
                            continue;
                        }
                    }
                    if gate_active {
                        self.m.places_suppressed_ref += 1;
                        continue;
                    }
                    let check = check_place(
                        ctx.position_raw,
                        match side {
                            Side::Bid => qty_raw,
                            Side::Ask => -qty_raw,
                        },
                        price_raw,
                        &self.limits,
                        ctx.open_orders.len().min(u32::MAX as usize) as u32,
                    );
                    if check.reason == Some(LimitViolation::NotionalExceeded)
                        || check.reason == Some(LimitViolation::PositionExceeded)
                        || check.reason == Some(LimitViolation::MaxOrders)
                    {
                        self.m.places_blocked_limits += 1;
                        continue;
                    }
                    self.m.places_executed += 1;
                    self.m.max_place_qty = self.m.max_place_qty.max(qty_raw);
                    out.push(Action::PlaceLimit {
                        side,
                        price_raw,
                        qty_raw,
                        post_only,
                    });
                }
                Action::Cancel { order_id } => {
                    self.m.cancels += 1;
                    out.push(Action::Cancel { order_id });
                }
                Action::CancelAll => {
                    self.m.cancels += 1;
                    out.push(Action::CancelAll);
                }
            }
        }
        out
    }
}

/// Post-run risk pass over the anchored equity curve: streaming
/// [`KillSwitch`] (watchdog contour) + batch [`check_drawdown`]
/// (first-line cross-check) + the S.2 max-DD number.
#[must_use]
pub fn kill_report(report: &SimReport, limits: &PositionLimits) -> KillReport {
    let mut ks = KillSwitch::default();
    let mut peak = SESSION_CAPITAL_RAW;
    let mut trough = SESSION_CAPITAL_RAW;
    let mut fired = false;
    let (mut reason, mut at_ns) = (String::new(), 0i64);
    for &(ts, eq_x2) in &report.equity_curve {
        let eq = SESSION_CAPITAL_RAW + eq_x2 / 2;
        peak = peak.max(eq);
        trough = trough.min(eq);
        if ks.check(
            eq,
            peak,
            ts,
            limits.max_drawdown_pct,
            limits.drawdown_velocity_secs,
        ) && !fired
        {
            fired = true;
            reason = ks.reason().to_owned();
            at_ns = ks.triggered_at();
            break;
        }
    }
    // The batch gate runs the SAME anchored curve the streaming switch
    // sees: capital-anchored samples PLUS the t=0 anchor point (the raw
    // sim curve starts at ±fees around 0 — a non-positive peak reads as
    // total loss, `drawdown_frac` fail-closed; and its first grid sample
    // is already below capital, which would shift the batch peak).
    let mut anchored: Vec<(i64, i128)> = Vec::with_capacity(report.equity_curve.len() + 1);
    anchored.push((0, SESSION_CAPITAL_RAW));
    anchored.extend(
        report
            .equity_curve
            .iter()
            .map(|&(ts, eq_x2)| (ts, SESSION_CAPITAL_RAW + eq_x2 / 2)),
    );
    let batch = check_drawdown(&anchored, limits);
    // The batch gate and the streaming switch must agree on fire/no-fire
    // (same rules, same curve — the streaming switch breaks at the first
    // trigger, so equality is checked on the boolean only).
    assert_eq!(
        fired,
        batch.is_killed(),
        "streaming kill vs batch check disagree"
    );
    KillReport {
        fired,
        reason,
        at_ns,
        batch,
    }
}

/// Anchored max drawdown (percent) over a finished report — the S.2 DD
/// number, computed independently of the kill switch.
#[must_use]
pub fn anchored_max_dd_pct(report: &SimReport) -> f64 {
    let mut peak = SESSION_CAPITAL_RAW;
    let mut max_dd = 0.0f64;
    for &(_, eq_x2) in &report.equity_curve {
        let eq = SESSION_CAPITAL_RAW + eq_x2 / 2;
        peak = peak.max(eq);
        let dd = (peak - eq) as f64 / peak as f64;
        max_dd = max_dd.max(dd);
    }
    max_dd * 100.0
}

/// Final session PnL in USDT (x2 mid domain → quote units).
#[must_use]
pub fn final_pnl_usdt(report: &SimReport) -> f64 {
    report
        .equity_curve
        .last()
        .map_or(0.0, |&(_, eq)| eq as f64 / 2.0 / 1e10)
}

/// Run one scenario through the full stack; returns (report, metrics,
/// kill report). `gap_windows` carries the scenario's blackout windows
/// (empty for all but `exchange_halt`).
///
/// # Panics
/// When the simulator run fails (overflow / bad config — scenario bug).
#[must_use]
pub fn run_scenario(
    scenario: dte_backtester::SyntheticScenario,
    sim_cfg: &SimConfig,
    gap_windows: Vec<(i64, i64)>,
) -> (SimReport, SessionMetrics, KillReport) {
    let limits = PositionLimits::default();
    let mut harness = SessionHarness::new(gap_windows);
    let report = run_synthetic(scenario, &mut harness, sim_cfg).expect("stress sim run");
    let mut m = harness.metrics().clone();
    m.pnl_usdt = final_pnl_usdt(&report);
    m.max_dd_pct = anchored_max_dd_pct(&report);
    let kill = kill_report(&report, &limits);
    (report, m, kill)
}
