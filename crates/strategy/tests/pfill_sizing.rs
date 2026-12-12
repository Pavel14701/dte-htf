//! Stage I gates — P(Fill)-scaled quote sizing
//! ([`StrategyConfig::pfill_sizing`] + `SignalStrategy::with_pfill_model`).
//!
//! Driven through the real [`Strategy::on_event`] seam with the same
//! deterministic driver pattern as `strategy_gates.rs` (position updates
//! before the strategy call on trades; resting-order views materialized
//! from returned actions), plus end-to-end `run_synthetic` replay for the
//! digest-level control identity.
//!
//! | gate | contract |
//! |---|---|
//! | `flag_off_with_model_matches_no_model_control` | flag OFF + model attached → bit-identical fills digest AND equity curve to a run without the model; enabled + constant p = 1.0 (scale saturates) is a third identical digest |
//! | `enabled_full_confidence_sizes_at_base` | constant p = 1.0 → scale clamps at 1.0 → qty = base quote size, never above; cap-room respected |
//! | `enabled_min_confidence_sizes_at_floor` | constant p ≈ 0.0067 → warmup p_ref = 0.5 → scale = `size_floor` = 0.2 → qty = floor(0.2 × base); never 0-skip; median adapts a constant-p regime back to full size after ≥ 8 samples (documented relative semantics) |
//! | `sub_lot_scaled_size_skips` | floor × base below one lot quantizes to 0 → the placement skips (existing 0-skip rule) |
//! | `rolling_median_follows_high_then_low` | p high → qty = base; p drops → scaled qty decreases and **stabilizes at the floor** (median p_ref stays high; 15-min window never evicts in-run) |
//! | `rolling_median_recovers_after_valley` | p recovers high after the low valley → scale unclamps → qty returns to base (adaptation both directions) |
//! | `enabled_run_is_deterministic` | same inputs → identical fills digest + equity curve across replays |

use dte_alpha::features::FeatureConfig;
use dte_alpha::lin::{ModelKind, RidgeModel};
use dte_backtester::{
    run_synthetic, Action, EventCtx, OpenOrderView, SimConfig, SimEvent, Strategy,
    SyntheticScenario,
};
use dte_core::book::Side;
use dte_core::events::{Aggressor, BookUpdate, SnapshotKind, UpdateKind};
use dte_core::fixed::{Price, Qty, Tick};
use dte_pricing::PFillModel;
use dte_strategy::config::PfillSizingConfig;
use dte_strategy::{Regime, SignalStrategy, StrategyConfig};

/// Base sim time (epoch ns, workspace synthetic base).
const T0: i64 = 1_796_600_000_000_000_000;
/// One ms in ns.
const MS: i64 = 1_000_000;
/// Book center (5000.0) and the ladder tick (0.01) in raw units.
const MID: i64 = 50_000_000;
const TICK: i64 = 100;

/// Feature config matching the gate books: ETH-class ladder (tick 0.01 =
/// raw 100, `docs/venue.md` §3). The engine takes the feature config
/// explicitly (round-2 C2 — no silent default), so the driver pins the
/// instrument class of its own books here.
fn eth_features() -> FeatureConfig {
    FeatureConfig {
        tick: Tick::from_raw(TICK).expect("ETH tick 0.01 is valid"),
        ..FeatureConfig::default()
    }
}
/// Bid-side top quantity of the signal-heavy book (raw qty, 1e-6 scale).
const BID_HEAVY_QTY: i64 = 900_000;
const ASK_HEAVY_QTY: i64 = 100_000;

/// Hand-set 8-feature Ridge SIGNAL model: `predict = weight × imbalance_l1`
/// (stored standardization = identity) — drives the QuoteBid regime
/// deterministically (same trick as `strategy_gates.rs`).
fn imb_model(weight: f64) -> RidgeModel {
    RidgeModel {
        weights: vec![0.0, 0.0, 0.0, 0.0, weight, 0.0, 0.0, 0.0],
        intercept: 0.0,
        col_mean: vec![0.0; 8],
        col_std: vec![1.0; 8],
        kind: ModelKind::Ridge,
    }
}

/// Hand-built 6-feature LOGISTIC P(Fill) model with identity
/// standardization: `score = intercept + Σ w_j·x_j` over the gate-harness
/// feature order `[distance, q_ahead, size, spread, trade_rate,
/// depletion]`. All-zero weights + intercept c ⇒ constant
/// `p = sigmoid(c)` for every feature row.
fn const_p_model(logit: f64) -> PFillModel {
    PFillModel::from_model(RidgeModel {
        weights: vec![0.0; 6],
        intercept: logit,
        col_mean: vec![0.0; 6],
        col_std: vec![1.0; 6],
        kind: ModelKind::Logistic,
    })
    .expect("logistic kind")
}

/// Trade-rate-driven logistic P(Fill): `score = −5 + 2 × trade_rate`.
/// A quiet book (trade_rate = 0) predicts `sigmoid(−5) ≈ 0.0067` (low);
/// a traded book (rate ≥ 7) saturates at p = 1.0 (high) — the model
/// responds to real stream state, so one fixed model can drive a p
/// trajectory high → low → high across a run.
fn trade_rate_model() -> PFillModel {
    PFillModel::from_model(RidgeModel {
        weights: vec![0.0, 0.0, 0.0, 0.0, 2.0, 0.0],
        intercept: -5.0,
        col_mean: vec![0.0; 6],
        col_std: vec![1.0; 6],
        kind: ModelKind::Logistic,
    })
    .expect("logistic kind")
}

fn pfill_enabled() -> StrategyConfig {
    StrategyConfig {
        pfill_sizing: PfillSizingConfig {
            enabled: true,
            ..PfillSizingConfig::default()
        },
        ..StrategyConfig::default()
    }
}

fn set_u(side: Side, price_raw: i64, qty_raw: i64) -> BookUpdate {
    BookUpdate {
        side,
        price: Price::from_raw(price_raw).expect("valid price"),
        kind: UpdateKind::Set(Qty::from_raw(qty_raw).expect("valid qty")),
    }
}

fn bid_heavy() -> Vec<BookUpdate> {
    vec![
        set_u(Side::Bid, MID - TICK, BID_HEAVY_QTY),
        set_u(Side::Ask, MID + TICK, ASK_HEAVY_QTY),
    ]
}

/// (side, price_raw, qty_raw) of every place in the action batch.
fn places(actions: &[Action]) -> Vec<(Side, i64, i64)> {
    actions
        .iter()
        .filter_map(|a| match *a {
            Action::PlaceLimit {
                side,
                price_raw,
                qty_raw,
                ..
            } => Some((side, price_raw, qty_raw)),
            _ => None,
        })
        .collect()
}

/// Deterministic strategy driver over the `on_event` seam (mirrors
/// `strategy_gates.rs`; the trade events used here print AWAY from our
/// resting bid, so `new_pos` stays unchanged and the position/sizing room
/// is held constant while the trade-rate feature moves).
struct Driver {
    strat: SignalStrategy,
    book: dte_core::OrderBook,
    pos: i64,
    ts: i64,
    seq: u64,
    next_id: u64,
    step_ns: i64,
    open: Vec<OpenOrderView>,
}

impl Driver {
    fn new(
        cfg: StrategyConfig,
        signal: RidgeModel,
        pfill: Option<PFillModel>,
        step_ns: i64,
    ) -> Driver {
        Driver {
            strat: SignalStrategy::new(cfg, signal, eth_features()).with_pfill_model(pfill),
            book: dte_core::OrderBook::new(),
            pos: 0,
            ts: T0,
            seq: 0,
            next_id: 1,
            step_ns,
            open: Vec::new(),
        }
    }

    fn book_event(&mut self, updates: Vec<BookUpdate>) -> Vec<Action> {
        self.seq += 1;
        self.ts += self.step_ns;
        dte_strategy::apply_book_to(&mut self.book, SnapshotKind::None, &updates);
        let ev = SimEvent::Book {
            ts_local_ns: self.ts,
            seq: self.seq,
            snapshot: SnapshotKind::None,
            updates,
        };
        self.call(&ev)
    }

    /// One public trade that does NOT interact with our resting bid
    /// (prints at the ask touch; `new_pos` keeps the position).
    fn trade_event(&mut self, price_raw: i64, qty_raw: i64, new_pos: i64) -> Vec<Action> {
        self.seq += 1;
        self.ts += self.step_ns;
        self.pos = new_pos;
        let ev = SimEvent::Trade {
            ts_local_ns: self.ts,
            seq: self.seq,
            price: Price::from_raw(price_raw).expect("valid price"),
            qty: Qty::from_raw(qty_raw).expect("valid qty"),
            aggressor: Some(Aggressor::Buy),
        };
        self.call(&ev)
    }

    fn call(&mut self, ev: &SimEvent) -> Vec<Action> {
        let ctx = EventCtx {
            event: ev,
            book: &self.book,
            position_raw: self.pos,
            open_orders: &self.open,
            sim_time_ns: self.ts,
            next_order_id: self.next_id,
        };
        let actions = self.strat.on_event(&ctx);
        self.materialize(&actions);
        actions
    }

    fn materialize(&mut self, actions: &[Action]) {
        for a in actions {
            match *a {
                Action::PlaceLimit {
                    side,
                    price_raw,
                    qty_raw,
                    ..
                } => {
                    self.open.push(OpenOrderView {
                        order_id: self.next_id,
                        side,
                        price_raw,
                        remaining_qty_raw: qty_raw,
                        q_ahead: 0,
                        placed_at_ns: self.ts,
                    });
                    self.next_id += 1;
                }
                Action::Cancel { order_id } => {
                    self.open.retain(|o| o.order_id != order_id);
                }
                Action::CancelAll => self.open.clear(),
            }
        }
    }

    /// Remaining qty of the resting bid (panics if absent).
    fn resting_bid_qty(&self) -> i64 {
        self.open
            .iter()
            .find(|o| o.side == Side::Bid)
            .unwrap_or_else(|| panic!("no resting bid"))
            .remaining_qty_raw
    }
}

/// One quiet book event (bid-heavy ladder, no trades).
fn quiet_book(d: &mut Driver) -> Vec<Action> {
    d.book_event(bid_heavy())
}

/// One book event WITH a fresh trade in the window (the trade prints at
/// the ask touch — away from our resting bid — so nothing fills).
fn traded_book(d: &mut Driver) -> Vec<Action> {
    d.trade_event(MID + TICK, 1_000, d.pos);
    d.book_event(bid_heavy())
}

/// Warm the trade-rate window so the first placement already sees a
/// traded book (`trade_rate ≈ n → p = 1.0`).
fn warm_traded_window(d: &mut Driver, n: usize) {
    for _ in 0..n {
        d.trade_event(MID + TICK, 1_000, d.pos);
    }
}

// ---------------------------------------------------------------------------
// Gate 1 — flag OFF + model attached is a bit-identical control.
// ---------------------------------------------------------------------------

#[test]
fn flag_off_with_model_matches_no_model_control() {
    let scenario = round_trip_scenario();
    let sim_cfg = SimConfig {
        latency_seed: 0,
        ..SimConfig::default()
    };
    let run = |pfill: Option<PFillModel>, enabled: bool| {
        let cfg = StrategyConfig {
            pfill_sizing: PfillSizingConfig {
                enabled,
                ..PfillSizingConfig::default()
            },
            ..StrategyConfig::default()
        };
        let mut strat =
            SignalStrategy::new(cfg, imb_model(2e-4), eth_features()).with_pfill_model(pfill);
        run_synthetic(scenario.clone(), &mut strat, &sim_cfg).expect("sim run")
    };
    // (a) legacy: no model attached, flag off.
    let base = run(None, false);
    // (b) control: model attached, flag OFF (the default).
    let flag_off = run(Some(const_p_model(10.0)), false);
    // (c) bonus control: flag ON but constant p = 1.0 → scale saturates at
    // 1.0 → identical sizes → identical actions → identical report.
    let flag_on_p1 = run(Some(const_p_model(10.0)), true);

    assert_eq!(base.fills.len(), 2, "round trip: one fill per side");
    assert_eq!(
        base.fills_digest(),
        flag_off.fills_digest(),
        "flag OFF + model must be a bit-identical control (fills)"
    );
    assert_eq!(
        base.fills_digest(),
        flag_on_p1.fills_digest(),
        "enabled + p == 1.0 saturates the scale → identical fills"
    );
    assert_eq!(
        base.equity_curve, flag_off.equity_curve,
        "bit-identical equity curve (flag OFF control)"
    );
    assert_eq!(
        base.equity_curve, flag_on_p1.equity_curve,
        "bit-identical equity curve (p = 1.0 saturation)"
    );
}

/// The shared round-trip scenario: bid-heavy phase (fill the bid), flip
/// ask-heavy (fill the ask), settle neutral — mirrors the
/// `strategy_gates.rs` end-to-end gate.
fn round_trip_scenario() -> SyntheticScenario {
    let mut s = SyntheticScenario::new();
    let mut seq = 1u64;
    let mut ts = T0;
    fn step(seq: &mut u64, ts: &mut i64) {
        *seq += 1;
        *ts += MS;
    }
    for _ in 0..6 {
        s.push_book(
            ts,
            seq,
            SnapshotKind::None,
            vec![
                set_u(Side::Bid, MID - TICK, BID_HEAVY_QTY),
                set_u(Side::Ask, MID + TICK, ASK_HEAVY_QTY),
            ],
        );
        step(&mut seq, &mut ts);
    }
    s.push_trade(ts, seq, MID - TICK, 1_000_000, Some(Aggressor::Sell));
    step(&mut seq, &mut ts);
    for _ in 0..6 {
        s.push_book(
            ts,
            seq,
            SnapshotKind::None,
            vec![
                set_u(Side::Bid, MID - TICK, ASK_HEAVY_QTY),
                set_u(Side::Ask, MID + TICK, BID_HEAVY_QTY),
            ],
        );
        step(&mut seq, &mut ts);
    }
    s.push_trade(ts, seq, MID + TICK, 1_000_000, Some(Aggressor::Buy));
    step(&mut seq, &mut ts);
    for _ in 0..8 {
        s.push_book(
            ts,
            seq,
            SnapshotKind::None,
            vec![
                set_u(Side::Bid, MID - TICK, 300_000),
                set_u(Side::Ask, MID + TICK, 300_000),
            ],
        );
        step(&mut seq, &mut ts);
    }
    s
}

// ---------------------------------------------------------------------------
// Gate 2 — p = 1.0: scale saturates at 1.0, size = base, cap respected.
// ---------------------------------------------------------------------------

#[test]
fn enabled_full_confidence_sizes_at_base() {
    let step = 50 * MS;
    let mut d = Driver::new(
        pfill_enabled(),
        imb_model(2e-4),
        Some(const_p_model(10.0)), // p = 1.0 exactly (sigmoid clamp)
        step,
    );
    let a = quiet_book(&mut d);
    assert_eq!(d.strat.regime(), Regime::QuoteBid);
    assert_eq!(
        places(&a),
        vec![(Side::Bid, MID - TICK, 5_000)],
        "scale 1 → base size"
    );
    for _ in 0..12 {
        let a = quiet_book(&mut d);
        for (_, _, qty) in places(&a) {
            assert_eq!(qty, 5_000, "scale saturated at 1 → exactly the base size");
        }
        assert_eq!(d.resting_bid_qty(), 5_000, "never above the base size");
    }
    // Cap-room binds before the pfill scale does.
    d.pos = -18_000;
    let a = quiet_book(&mut d);
    assert_eq!(
        places(&a),
        vec![(Side::Bid, MID - TICK, 2_000)],
        "cap − |pos| respected"
    );
    d.pos = -19_950; // sub-lot room: no placement at any confidence
    let a = quiet_book(&mut d);
    assert!(places(&a).is_empty(), "no room → no placement");
}

// ---------------------------------------------------------------------------
// Gate 3 — low p: warmup p_ref = 0.5 → scale floors at 0.2 → 1000;
// after ≥ 8 window samples the median adapts the constant-p regime back
// to full size (documented relative-baseline semantics).
// ---------------------------------------------------------------------------

#[test]
fn enabled_min_confidence_sizes_at_floor() {
    let step = 50 * MS;
    let mut d = Driver::new(
        pfill_enabled(),
        imb_model(2e-4),
        Some(const_p_model(-5.0)), // p = sigmoid(−5) ≈ 0.0067
        step,
    );
    // Warmup: p_ref = 0.5 (fewer than 8 window samples) → scale =
    // clamp(0.0067 / 0.5, 0.2, 1.0) = 0.2 → 0.2 × 5_000 = 1_000
    // (lot-quantized exactly). Event 1 places it.
    let a = quiet_book(&mut d);
    assert_eq!(
        places(&a),
        vec![(Side::Bid, MID - TICK, 1_000)],
        "floor(0.2 × 5000) = 1000, never 0"
    );
    // Events 2..7: the same intent (floor × base unchanged) is KEPT, not
    // re-placed — but the quote stays at the floor size throughout.
    for _ in 0..6 {
        let a = quiet_book(&mut d);
        assert!(places(&a).is_empty(), "stable intent → keep, no re-place");
        assert_eq!(d.resting_bid_qty(), 1_000, "floor size held during warmup");
    }
    // 8th book event: the window now holds ≥ 8 samples (the event's own
    // prediction is recorded before the reference is read) → median
    // p_ref = p → scale = 1.0 → back to the base size (relative sizing by
    // design: a stable regime is quoted at full size).
    let a = quiet_book(&mut d);
    assert_eq!(
        places(&a),
        vec![(Side::Bid, MID - TICK, 5_000)],
        "median adapts to a constant-p regime"
    );
}

// ---------------------------------------------------------------------------
// Gate 4 — a scaled size below one lot quantizes to 0 → the placement is
// skipped (the existing 0-skip rule), not a zero-size order.
// ---------------------------------------------------------------------------

#[test]
fn sub_lot_scaled_size_skips() {
    let step = 50 * MS;
    let cfg = StrategyConfig {
        qty_per_quote_raw: 400, // base 400; floor 0.2 → 80 < lot 100
        ..pfill_enabled()
    };
    let mut d = Driver::new(cfg, imb_model(2e-4), Some(const_p_model(-5.0)), step);
    for _ in 0..6 {
        let a = quiet_book(&mut d);
        assert!(
            places(&a).is_empty(),
            "floor × base below one lot must skip, got {:?}",
            places(&a)
        );
    }
}

// ---------------------------------------------------------------------------
// Gate 5 — rolling median adaptation, high → low: p high quotes the base
// size; p dropping floors the scaled size, which then STABILIZES at the
// floor (the 15-min default window never evicts the high samples in-run).
// ---------------------------------------------------------------------------

#[test]
fn rolling_median_follows_high_then_low() {
    let step = 50 * MS;
    let mut d = Driver::new(
        pfill_enabled(),
        imb_model(2e-4),
        Some(trade_rate_model()),
        step,
    );

    // Phase 1 — traded book (trade_rate ≈ 10 → score 15 → p = 1.0):
    // the first event places the base size; the identical intents after
    // it are kept, so every RE-quote of the phase stays at the base size.
    warm_traded_window(&mut d, 10);
    let a = traded_book(&mut d);
    assert_eq!(
        places(&a),
        vec![(Side::Bid, MID - TICK, 5_000)],
        "high-p phase places the base size"
    );
    for _ in 0..11 {
        let a = traded_book(&mut d);
        for (_, _, qty) in places(&a) {
            assert_eq!(qty, 5_000, "high-p phase quotes the base size");
        }
        assert_eq!(
            d.resting_bid_qty(),
            5_000,
            "base size held while p stays high"
        );
    }

    // Phase 2 — the trades age out (> 1000 ms quiet): trade_rate → 0,
    // p → sigmoid(−5) ≈ 0.0067 while p_ref (rolling median over the
    // still-high window) stays high → scale floors at 0.2 → the quoted
    // size decays to exactly 1000 and then rests there (no more
    // placements once the resting order matches the floor size).
    let mut saw_floor_reached = false;
    for _ in 0..40 {
        let a = quiet_book(&mut d);
        for (_, _, qty) in places(&a) {
            assert!(qty > 0 && qty % 100 == 0, "valid lot size {qty}");
            assert!(qty <= 5_000, "never above base, got {qty}");
            if qty == 1_000 {
                saw_floor_reached = true;
            } else {
                assert!(qty > 1_000, "decay passes through sizes above the floor");
                saw_floor_reached = false; // still decaying after a requote
            }
        }
    }
    assert!(saw_floor_reached, "scaled size must reach the 0.2 floor");
    assert_eq!(
        d.resting_bid_qty(),
        1_000,
        "stabilized at floor(0.2 × base)"
    );
    // Stabilized: further quiet book events do not re-place.
    let a = quiet_book(&mut d);
    assert!(places(&a).is_empty(), "no churn at the stable floor size");
}

// ---------------------------------------------------------------------------
// Gate 6 — adaptation the other way: after the low valley (size at the
// floor), p recovering to 1.0 unclamps the scale → the size returns to
// the base. (A pure low→high run cannot show an INCREASE from a stable
// low baseline: once the median adapts down to a constant p, scale = 1 by
// design — the recoverable signal is a drop below a still-high baseline.)
// ---------------------------------------------------------------------------

#[test]
fn rolling_median_recovers_after_valley() {
    let step = 50 * MS;
    let mut d = Driver::new(
        pfill_enabled(),
        imb_model(2e-4),
        Some(trade_rate_model()),
        step,
    );

    warm_traded_window(&mut d, 10);
    for _ in 0..12 {
        traded_book(&mut d);
    }
    // Valley: quiet book until the size rests at the 1000 floor.
    for _ in 0..40 {
        quiet_book(&mut d);
    }
    assert_eq!(
        d.resting_bid_qty(),
        1_000,
        "precondition: parked at the floor"
    );

    // Recovery: trades return (trade_rate ≥ 7 → p = 1.0); p_ref (median
    // of the mixed window) is still far below p → scale clamps at 1.0 →
    // the base size is placed again.
    warm_traded_window(&mut d, 10);
    let a = traded_book(&mut d);
    assert_eq!(
        places(&a),
        vec![(Side::Bid, MID - TICK, 5_000)],
        "recovered p unclamps the scale back to the base size"
    );
    assert_eq!(d.resting_bid_qty(), 5_000);
}

// ---------------------------------------------------------------------------
// Gate 7 — determinism: the ENABLED (actively scaling) run replays
// bit-identically.
// ---------------------------------------------------------------------------

#[test]
fn enabled_run_is_deterministic() {
    let scenario = round_trip_scenario();
    let sim_cfg = SimConfig {
        latency_seed: 0,
        ..SimConfig::default()
    };
    let replay = || {
        let mut strat = SignalStrategy::new(pfill_enabled(), imb_model(2e-4), eth_features())
            .with_pfill_model(Some(const_p_model(-5.0)));
        run_synthetic(scenario.clone(), &mut strat, &sim_cfg).expect("sim run")
    };
    let a = replay();
    let b = replay();
    assert_eq!(a.fills_digest(), b.fills_digest(), "identical fills digest");
    assert_eq!(a.equity_curve, b.equity_curve, "identical equity curve");
    assert_eq!(a.final_position_raw, b.final_position_raw);
}
