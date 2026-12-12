//! S6 gates — the named test table of `docs/strategy_design.md`.
//!
//! Gates are driven through the real [`Strategy::on_event`] seam with a
//! deterministic driver that mirrors the simulator's semantics (position
//! updates before the strategy call on trade events; resting-order views
//! materialized from returned actions). Regime observations use the
//! public `SignalStrategy::regime()` getter.
//!
//! | gate | contract |
//! |---|---|
//! | `regime_transitions` | S1 full cycle Flat → QuoteBid → fill → QuoteBoth → Flatten → Flat |
//! | `direction_follows_signal` | S3 signal sign drives the quoted side |
//! | `inventory_cap_stops_quoting` | S2 `cap − |pos|` ≤ 0 → no place on that side |
//! | `shield_widens_spread` | P5 adverse mean mark-out < 0 → δ × 1.5 → back at mean > 0 |
//! | `hysteresis_no_flapping` | S1 ≥ `min_requote_events` book events between switches |
//! | `stp_never_crosses` | S4 `bid < ask` for any signal/position (proptest) |
//! | `sizing_respects_cap` | S2 size = `min(qty_per_quote, cap − |pos|)` |
//! | `quantization_by_lot` | S2 truncation to whole lots (5_555 → 5_500) |
//! | `flatten_reduces_only` | S1 Flatten quotes the opposite side only, size ≤ \|pos\| |
//! | `signal_reversal_cancels` | S1 flip → old order cancelled, opposite side placed |
//! | `markout_anchors_at_our_resting_price_not_the_print` | round-2 C3: maker mark-out anchors at OUR order price, not the public print |
//! | `spread_feature_uses_the_explicit_instrument_tick` | round-2 C2: the engine consumes the explicit `FeatureConfig` tick, never a built-in default |
//! | `ewma_sigma_is_dt_normalized_across_sampling_rates` | round-2 N4: per-ms σ² basis — identical across 10 ms / 100 ms sampling of the same path |
//! | `book_update_burst_does_not_shrink_sigma` | round-2 N4: 10× update-frequency burst does not collapse σ² |

use dte_alpha::features::FeatureConfig;
use dte_alpha::lin::{ModelKind, RidgeModel};
use dte_backtester::{
    run_synthetic, set_update, Action, EventCtx, OpenOrderView, SimConfig, SimEvent, Strategy,
    SyntheticScenario,
};
use dte_core::book::Side;
use dte_core::events::{Aggressor, BookUpdate, SnapshotKind, UpdateKind};
use dte_core::fixed::{Price, Qty, Tick};
use dte_core::OrderBook;
use dte_pricing::{GlftConfig, Microprice};
use dte_strategy::{
    quantize_qty, quote_qty, reduce_qty, two_sided_quotes, Regime, SignalStrategy, StrategyConfig,
};
use proptest::prelude::*;

/// Base sim time (epoch ns, workspace synthetic base).
const T0: i64 = 1_796_600_000_000_000_000;
/// One ms in ns — the default driver event step.
const MS: i64 = 1_000_000;
/// Book center (5000.0) and the ladder tick (0.01) in raw units.
const MID: i64 = 50_000_000;
const TICK: i64 = 100;
/// Book top-of-level quantities for signal-heavy books (raw qty, 1e-6 scale).
const BID_HEAVY_QTY: i64 = 900_000;
const ASK_HEAVY_QTY: i64 = 100_000;
const BALANCED_QTY: i64 = 300_000;

/// Hand-set 8-feature Ridge model: `predict = weight × imbalance_l1`
/// (stored standardization = identity). Calibration owns real weights;
/// the tests only need a deterministic, sign-controlled signal.
fn imb_model(weight: f64) -> RidgeModel {
    RidgeModel {
        weights: vec![0.0, 0.0, 0.0, 0.0, weight, 0.0, 0.0, 0.0],
        intercept: 0.0,
        col_mean: vec![0.0; 8],
        col_std: vec![1.0; 8],
        kind: ModelKind::Ridge,
    }
}

/// Zero model — signal stays exactly 0.0 (naive-MM path only).
fn zero_model() -> RidgeModel {
    imb_model(0.0)
}

/// Feature config matching the gate books: the ladders below are
/// ETH-class (tick 0.01 = raw 100, `docs/venue.md` §3). The engine takes
/// the feature config explicitly (round-2 C2 — no silent default), so the
/// driver pins the instrument class of its own books here.
fn eth_features() -> FeatureConfig {
    FeatureConfig {
        tick: Tick::from_raw(TICK).expect("ETH tick 0.01 is valid"),
        ..FeatureConfig::default()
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

fn ask_heavy() -> Vec<BookUpdate> {
    vec![
        set_u(Side::Bid, MID - TICK, ASK_HEAVY_QTY),
        set_u(Side::Ask, MID + TICK, BID_HEAVY_QTY),
    ]
}

fn balanced() -> Vec<BookUpdate> {
    vec![
        set_u(Side::Bid, MID - TICK, BALANCED_QTY),
        set_u(Side::Ask, MID + TICK, BALANCED_QTY),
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

fn cancels(actions: &[Action]) -> Vec<u64> {
    actions
        .iter()
        .filter_map(|a| match *a {
            Action::Cancel { order_id } => Some(order_id),
            _ => None,
        })
        .collect()
}

/// Deterministic strategy driver over the `on_event` seam.
struct Driver {
    strat: SignalStrategy,
    book: OrderBook,
    pos: i64,
    ts: i64,
    seq: u64,
    next_id: u64,
    step_ns: i64,
    open: Vec<OpenOrderView>,
}

impl Driver {
    fn new(cfg: StrategyConfig, model: RidgeModel) -> Driver {
        Driver::with_step(cfg, model, MS)
    }

    /// `step_ns` controls the sim-time advance per event (the mark-out
    /// horizon is 250 ms of sim time — bigger steps age it faster).
    fn with_step(cfg: StrategyConfig, model: RidgeModel, step_ns: i64) -> Driver {
        Driver::with_features(cfg, model, eth_features(), step_ns)
    }

    /// Full constructor with an explicit feature config (round-2 C2: the
    /// instrument tick is a caller decision — tests that deviate from the
    /// ETH-class ladder books must say so).
    fn with_features(
        cfg: StrategyConfig,
        model: RidgeModel,
        features: FeatureConfig,
        step_ns: i64,
    ) -> Driver {
        Driver {
            strat: SignalStrategy::new(cfg, model, features),
            book: OrderBook::new(),
            pos: 0,
            ts: T0,
            seq: 0,
            next_id: 1,
            step_ns,
            open: Vec::new(),
        }
    }

    /// Feed one delta book event (updates applied to the driver's book
    /// first, mirroring the simulator's pipeline order).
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

    /// Feed a Replace re-book: the book is wiped and rebuilt around the
    /// given top (used to re-center the mid for mark-out scenarios).
    fn rebook(&mut self, bid_raw: i64, bid_qty: i64, ask_raw: i64, ask_qty: i64) -> Vec<Action> {
        self.seq += 1;
        self.ts += self.step_ns;
        self.book.clear();
        self.book
            .set_level(Side::Bid, bid_raw, bid_qty)
            .expect("valid bid level");
        self.book
            .set_level(Side::Ask, ask_raw, ask_qty)
            .expect("valid ask level");
        let ev = SimEvent::Book {
            ts_local_ns: self.ts,
            seq: self.seq,
            snapshot: SnapshotKind::Replace,
            updates: vec![
                set_u(Side::Bid, bid_raw, bid_qty),
                set_u(Side::Ask, ask_raw, ask_qty),
            ],
        };
        self.call(&ev)
    }

    /// Feed one public trade. `new_pos` is the post-fill position the
    /// simulator would report (fills happen before the strategy call).
    fn trade_event(
        &mut self,
        price_raw: i64,
        qty_raw: i64,
        aggressor: Aggressor,
        new_pos: i64,
    ) -> Vec<Action> {
        self.seq += 1;
        self.ts += self.step_ns;
        self.pos = new_pos;
        let ev = SimEvent::Trade {
            ts_local_ns: self.ts,
            seq: self.seq,
            price: Price::from_raw(price_raw).expect("valid price"),
            qty: Qty::from_raw(qty_raw).expect("valid qty"),
            aggressor: Some(aggressor),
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

    /// Mirror the simulator's place/cancel materialization into the
    /// open-order view (constant latency, no rejects — prices used by the
    /// gates are post-only-safe by construction).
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

    /// Prices of the resting (bid, ask) pair; panics if either side is
    /// missing.
    fn resting_pair(&self) -> (i64, i64) {
        let bid = self
            .open
            .iter()
            .find(|o| o.side == Side::Bid)
            .unwrap_or_else(|| panic!("no resting bid"))
            .price_raw;
        let ask = self
            .open
            .iter()
            .find(|o| o.side == Side::Ask)
            .unwrap_or_else(|| panic!("no resting ask"))
            .price_raw;
        (bid, ask)
    }
}

/// Feed `feed` until `target` regime is observed; returns the switching
/// event's actions. Bounded by `max_events` (hysteresis ≤ 6 events at the
/// default config).
fn drive_until<F: FnMut(&mut Driver) -> Vec<Action>>(
    d: &mut Driver,
    mut feed: F,
    target: Regime,
    max_events: usize,
) -> Vec<Action> {
    for _ in 0..max_events {
        let actions = feed(d);
        if d.strat.regime() == target {
            return actions;
        }
    }
    panic!("regime {target:?} not reached within {max_events} book events");
}

// ---------------------------------------------------------------------------
// Gate 1 — S1 full cycle.
// ---------------------------------------------------------------------------

#[test]
fn regime_transitions() {
    let mut d = Driver::new(StrategyConfig::default(), imb_model(2e-4));

    // Flat: no position, no signal → no actions, no orders.
    let a = d.book_event(balanced());
    assert_eq!(d.strat.regime(), Regime::Flat);
    assert!(a.is_empty(), "Flat does nothing, got {a:?}");
    assert!(d.open.is_empty());

    // Flat → QuoteBid on signal > +threshold: bid only, at the best bid.
    let a = d.book_event(bid_heavy());
    assert_eq!(d.strat.regime(), Regime::QuoteBid);
    assert_eq!(
        places(&a),
        vec![(Side::Bid, MID - TICK, 5_000)],
        "bid at the touch, nominal size"
    );

    // Fill → long 5_000. Trades never trigger transitions by themselves.
    let a = d.trade_event(MID - TICK, 5_000, Aggressor::Sell, 5_000);
    assert!(a.is_empty(), "trades are internal bookkeeping only");
    assert_eq!(
        d.strat.regime(),
        Regime::QuoteBid,
        "no transition on a trade"
    );

    // → QuoteBoth: two-sided around the fair anchor. The directional
    // signal is clamped to ±threshold on this path (no-directional-view
    // regime), so fair = mid + 100 and quotes sit at mid ± (δ − 100 shift).
    let a = drive_until(&mut d, |d| d.book_event(bid_heavy()), Regime::QuoteBoth, 10);
    assert_eq!(d.strat.regime(), Regime::QuoteBoth);
    let expected_bid = MID + 100 - 500;
    let expected_ask = MID + 100 + 500;
    let mut pair = places(&a);
    pair.sort_by_key(|(side, _, _)| matches!(side, Side::Ask));
    assert_eq!(
        pair,
        vec![
            (Side::Bid, expected_bid, 5_000),
            (Side::Ask, expected_ask, 5_000)
        ],
        "two-sided quotes at fair ± δ"
    );

    // Over the cap → Flatten: reduce-only ask at the touch, never a bid.
    let a = d.trade_event(MID + TICK, 20_000, Aggressor::Buy, 25_000);
    assert!(a.is_empty());
    let a = drive_until(&mut d, |d| d.book_event(balanced()), Regime::Flatten, 10);
    assert_eq!(places(&a), vec![(Side::Ask, MID + TICK, 5_000)]);

    // Position back to zero → Flat: leftovers cancelled, nothing placed.
    let a = d.trade_event(MID + TICK, 25_000, Aggressor::Buy, 0);
    assert!(a.is_empty());
    let a = drive_until(&mut d, |d| d.book_event(balanced()), Regime::Flat, 10);
    assert!(
        a.iter().all(|x| matches!(x, Action::Cancel { .. })),
        "Flat only cancels, got {a:?}"
    );
    assert!(places(&a).is_empty());
    assert!(d.open.is_empty(), "no resting orders in Flat");
}

// ---------------------------------------------------------------------------
// Gate 2 — S3 direction follows the signal sign.
// ---------------------------------------------------------------------------

#[test]
fn direction_follows_signal() {
    // signal > 0 → bid only.
    let mut d = Driver::new(StrategyConfig::default(), imb_model(2e-4));
    let a = d.book_event(bid_heavy());
    assert_eq!(d.strat.regime(), Regime::QuoteBid);
    assert_eq!(places(&a), vec![(Side::Bid, MID - TICK, 5_000)]);

    // signal < 0 → ask only; the stale bid is cancelled, no new bid.
    let a = drive_until(&mut d, |d| d.book_event(ask_heavy()), Regime::QuoteAsk, 10);
    assert_eq!(d.strat.regime(), Regime::QuoteAsk);
    let placed = places(&a);
    assert_eq!(placed, vec![(Side::Ask, MID + TICK, 5_000)]);
    let cancelled = cancels(&a);
    assert_eq!(
        cancelled.len(),
        1,
        "exactly the old bid is cancelled, got {cancelled:?}"
    );
    assert_eq!(cancelled[0], 1, "the bid from the QuoteBid cycle");
}

// ---------------------------------------------------------------------------
// Gate 3 — S2 the cap stops quoting.
// ---------------------------------------------------------------------------

#[test]
fn inventory_cap_stops_quoting() {
    let mut d = Driver::new(StrategyConfig::default(), imb_model(2e-4));
    d.pos = -20_000; // short at the cap; a strong bid signal stays active

    let a = d.book_event(bid_heavy());
    assert_eq!(
        d.strat.regime(),
        Regime::QuoteBid,
        "regime is signal-driven"
    );
    assert!(
        places(&a).is_empty(),
        "cap − |pos| = 0 must stop placements, got {:?}",
        places(&a)
    );
    // Stable across requotes: still no placements while at the cap.
    for _ in 0..3 {
        let a = d.book_event(bid_heavy());
        assert!(places(&a).is_empty());
    }
    // One tick of room re-enables the (reduced) quote.
    d.pos = -19_900;
    let a = d.book_event(bid_heavy());
    assert_eq!(places(&a), vec![(Side::Bid, MID - TICK, 100)]);
}

// ---------------------------------------------------------------------------
// Gate 4 — P5 adverse selection widens the spread, then recovers.
// ---------------------------------------------------------------------------

#[test]
fn shield_widens_spread() {
    let cfg = StrategyConfig {
        adverse_window: 2,
        ..StrategyConfig::default()
    };
    let step = 50 * MS; // 250 ms mark-out horizon = 5 events
    let mut d = Driver::with_step(cfg, zero_model(), step);
    d.pos = 5_000; // inventory → QuoteBoth (two-sided path)

    let low_mid = MID - 1_600;

    // Normal width: fair = mid (zero signal, balanced book) → δ = 500.
    drive_until(&mut d, |d| d.book_event(balanced()), Regime::QuoteBoth, 6);
    let (bid, ask) = d.resting_pair();
    assert_eq!(ask - bid, 1_000, "neutral width = 2 × δ");
    assert!(!d.strat.is_adverse());

    // Adverse fill: buy at the touch, mid drops 1_500 below it.
    let a = d.trade_event(MID - TICK, 5_000, Aggressor::Sell, 10_000);
    assert!(a.is_empty());
    drive_until(
        &mut d,
        |d| d.rebook(low_mid - TICK, 300, low_mid + TICK, 300),
        Regime::Shield,
        12,
    );
    assert!(d.strat.is_adverse(), "mean mark-out below 0 → adverse");
    assert!(d.strat.adverse_mean_markout().unwrap() < 0.0);
    let (bid, ask) = d.resting_pair();
    assert_eq!(ask - bid, 1_500, "Shield width = 2 × δ × 1.5");

    // Recovery: buy at the bottom, mid bounces back above the fill.
    let a = d.trade_event(low_mid - TICK, 5_000, Aggressor::Sell, 15_000);
    assert!(a.is_empty());
    drive_until(
        &mut d,
        |d| d.rebook(MID - TICK, 300, MID + TICK, 300),
        Regime::QuoteBoth,
        14,
    );
    assert!(!d.strat.is_adverse(), "positive mean mark-out lifts Shield");
    assert!(d.strat.adverse_mean_markout().unwrap() > 0.0);
    let (bid, ask) = d.resting_pair();
    assert_eq!(ask - bid, 1_000, "width back to 2 × δ");
}

// ---------------------------------------------------------------------------
// Gate 5 — S1 hysteresis.
// ---------------------------------------------------------------------------

#[test]
fn hysteresis_no_flapping() {
    let min_events = StrategyConfig::default().min_requote_events as usize; // 5
    let mut d = Driver::new(StrategyConfig::default(), imb_model(2e-4));

    // The desired regime flips EVERY event; hysteresis must stretch the
    // actual switches far apart.
    let mut regime_at = Vec::new();
    for k in 0..30 {
        let updates = if k % 2 == 0 { bid_heavy() } else { ask_heavy() };
        d.book_event(updates);
        regime_at.push(d.strat.regime());
    }

    let mut switches = Vec::new();
    for (k, window) in regime_at.windows(2).enumerate() {
        if window[0] != window[1] {
            switches.push(k + 2); // 1-based index of the event AFTER the change
        }
    }
    assert!(
        switches.len() >= 3,
        "alternating signal must keep switching, got {switches:?}"
    );
    for w in switches.windows(2) {
        assert!(
            w[1] - w[0] > min_events,
            "switches at events {} and {}: fewer than {min_events} book events apart",
            w[0],
            w[1]
        );
    }
}

// ---------------------------------------------------------------------------
// Gate 6 — S4 STP proptest + engine-level sweep.
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]
    #[test]
    fn stp_never_crosses(
        signal_raw in -1e17f64..1e17,
        position_raw in -40_000i64..40_000,
        delta_eff_raw in 1i64..10_000,
        sigma in -1.0f64..1.0,
        mp_value in 1_000i64..100_000_000,
    ) {
        let mp = Microprice {
            value_raw: mp_value,
            bid_raw: mp_value - 10,
            ask_raw: mp_value + 10,
        };
        let glft = GlftConfig {
            q_max_raw: 20_000,
            ..GlftConfig::default()
        };
        match two_sided_quotes(&mp, signal_raw, position_raw, delta_eff_raw, sigma, &glft) {
            Some((bid, ask)) => {
                prop_assert!(bid < ask, "crossed pair bid {bid} ask {ask}");
                prop_assert!(bid >= 1, "a quote is a price");
                prop_assert!(ask >= 1);
            }
            None => {
                prop_assert!(delta_eff_raw < 1, "refusal only for degenerate δ");
            }
        }
    }
}

/// Engine-level companion sweep: every two-sided quoting cycle of the
/// state machine places a strictly non-crossing pair (both within one
/// action batch and across resting views).
#[test]
fn stp_engine_sweep() {
    let signals = [
        -1.0e9f64, -5_000.0, -150.0, -99.0, 0.0, 99.0, 150.0, 5_000.0, 1.0e9,
    ];
    let positions = [-30_000i64, -20_000, -5_000, 0, 5_000, 20_000, 30_000];
    for &signal_weight in &signals {
        for &pos in &positions {
            let mut d = Driver::new(StrategyConfig::default(), imb_model(signal_weight));
            d.pos = pos;
            for _ in 0..8 {
                let a = d.book_event(bid_heavy());
                assert_non_crossing(&places(&a), signal_weight, pos);
                let resting: Vec<(Side, i64, i64)> = d
                    .open
                    .iter()
                    .map(|o| (o.side, o.price_raw, o.remaining_qty_raw))
                    .collect();
                assert_non_crossing(&resting, signal_weight, pos);
            }
        }
    }
}

fn assert_non_crossing(pair: &[(Side, i64, i64)], signal_weight: f64, pos: i64) {
    let bid = pair.iter().find(|(s, _, _)| *s == Side::Bid);
    let ask = pair.iter().find(|(s, _, _)| *s == Side::Ask);
    if let (Some((_, bp, _)), Some((_, ap, _))) = (bid, ask) {
        assert!(
            bp < ap,
            "crossed pair bid {bp} ask {ap} (weight {signal_weight}, pos {pos})"
        );
    }
    for (_, p, q) in pair {
        assert!(*p > 0 && *q > 0, "valid order inputs only");
    }
}

// ---------------------------------------------------------------------------
// Gate 7 — S2 sizing near the cap.
// ---------------------------------------------------------------------------

#[test]
fn sizing_respects_cap() {
    assert_eq!(quote_qty(-18_000, &StrategyConfig::default()), 2_000);

    let mut d = Driver::new(StrategyConfig::default(), imb_model(2e-4));
    d.pos = -18_000; // room = 2_000 < qty_per_quote
    let a = d.book_event(bid_heavy());
    assert_eq!(d.strat.regime(), Regime::QuoteBid);
    assert_eq!(places(&a), vec![(Side::Bid, MID - TICK, 2_000)]);

    // Room below one lot → the quote is skipped entirely.
    d.pos = -19_950;
    let a = d.book_event(bid_heavy());
    assert!(places(&a).is_empty(), "sub-lot remainder must not place");
    assert_eq!(cancels(&a), vec![1], "the oversized resting bid is pulled");
    assert!(d.open.is_empty());
}

// ---------------------------------------------------------------------------
// Gate 8 — S2 lot quantization.
// ---------------------------------------------------------------------------

#[test]
fn quantization_by_lot() {
    // The contract example: truncation to whole lots.
    assert_eq!(quantize_qty(5_555, 100), 5_500);
    assert_eq!(quantize_qty(99, 100), 0);

    // Engine path: nominal size 5_555 places exactly 5_500.
    let cfg = StrategyConfig {
        qty_per_quote_raw: 5_555,
        ..StrategyConfig::default()
    };
    let mut d = Driver::new(cfg, imb_model(2e-4));
    let a = d.book_event(bid_heavy());
    assert_eq!(d.strat.regime(), Regime::QuoteBid);
    assert_eq!(places(&a), vec![(Side::Bid, MID - TICK, 5_500)]);
}

// ---------------------------------------------------------------------------
// Gate 9 — S1 Flatten is reduce-only.
// ---------------------------------------------------------------------------

#[test]
fn flatten_reduces_only() {
    // Long beyond the cap: ask side only, size ≤ |pos| — cannot open risk.
    let mut d = Driver::new(StrategyConfig::default(), imb_model(2e-4));
    d.pos = 25_000;
    let a = d.book_event(bid_heavy());
    assert_eq!(
        d.strat.regime(),
        Regime::Flatten,
        "Flatten outranks any directional signal"
    );
    assert_eq!(places(&a), vec![(Side::Ask, MID + TICK, 5_000)]);

    // Short beyond the cap mirrors.
    let mut d = Driver::new(StrategyConfig::default(), imb_model(-2e-4));
    d.pos = -25_000;
    let a = d.book_event(ask_heavy());
    assert_eq!(d.strat.regime(), Regime::Flatten);
    assert_eq!(places(&a), vec![(Side::Bid, MID - TICK, 5_000)]);

    // Sub-lot reduce remainder: with a small cap the reduce size can fall
    // below one lot — nothing is placed (a sub-lot reduce would not move
    // the position anyway).
    assert_eq!(reduce_qty(150, &StrategyConfig::default()), 100);
    let cfg = StrategyConfig {
        position_cap_raw: 50,
        ..StrategyConfig::default()
    };
    let mut d = Driver::new(cfg, zero_model());
    d.pos = 60; // |pos| > cap 50 → Flatten; reduce = 60 → quantizes to 0
    let a = d.book_event(balanced());
    assert_eq!(d.strat.regime(), Regime::Flatten);
    assert!(places(&a).is_empty(), "sub-lot reduce must not place");
}

// ---------------------------------------------------------------------------
// Gate 10 — S1 signal reversal cancels the stale side.
// ---------------------------------------------------------------------------

#[test]
fn signal_reversal_cancels() {
    let mut d = Driver::new(StrategyConfig::default(), imb_model(2e-4));
    let a = d.book_event(bid_heavy());
    assert_eq!(d.strat.regime(), Regime::QuoteBid);
    assert_eq!(places(&a), vec![(Side::Bid, MID - TICK, 5_000)]);
    assert_eq!(d.open.len(), 1, "one resting bid");
    assert_eq!(d.open[0].order_id, 1);

    // Flip: QuoteAsk cancels the resting bid and quotes the ask.
    let a = drive_until(&mut d, |d| d.book_event(ask_heavy()), Regime::QuoteAsk, 10);
    assert_eq!(cancels(&a), vec![1], "old bid cancelled by id");
    assert_eq!(places(&a), vec![(Side::Ask, MID + TICK, 5_000)]);
    assert!(d.open.iter().all(|o| o.side == Side::Ask));
}

// ---------------------------------------------------------------------------
// Extra: end-to-end through the real simulator (fills, cancels, races).
// ---------------------------------------------------------------------------

#[test]
fn end_to_end_synthetic_round_trip() {
    // A bid-heavy book flips to ask-heavy mid-run; the strategy fills on
    // the bid, flips to QuoteAsk and fills on the ask → flat again.
    let mut s = SyntheticScenario::new();
    let mut seq = 1u64;
    let mut ts = T0;
    fn step(seq: &mut u64, ts: &mut i64) {
        *seq += 1;
        *ts += MS;
    }

    // Book phase 1: bid-heavy (signal > +thr) → QuoteBid, bid at the touch.
    for _ in 0..6 {
        s.push_book(
            ts,
            seq,
            SnapshotKind::None,
            vec![
                set_update(Side::Bid, MID - TICK, BID_HEAVY_QTY),
                set_update(Side::Ask, MID + TICK, ASK_HEAVY_QTY),
            ],
        );
        step(&mut seq, &mut ts);
    }
    // Print through the level: fills our resting 5_000 bid.
    s.push_trade(ts, seq, MID - TICK, 1_000_000, Some(Aggressor::Sell));
    step(&mut seq, &mut ts);

    // Book phase 2: ask-heavy (signal < −thr, pos ≥ 0) → QuoteAsk.
    for _ in 0..6 {
        s.push_book(
            ts,
            seq,
            SnapshotKind::None,
            vec![
                set_update(Side::Bid, MID - TICK, ASK_HEAVY_QTY),
                set_update(Side::Ask, MID + TICK, BID_HEAVY_QTY),
            ],
        );
        step(&mut seq, &mut ts);
    }
    // Print through the level: fills our resting 5_000 ask → flat.
    s.push_trade(ts, seq, MID + TICK, 1_000_000, Some(Aggressor::Buy));
    step(&mut seq, &mut ts);

    // Settle on a neutral book (Flat, leftovers cancelled).
    for _ in 0..8 {
        s.push_book(
            ts,
            seq,
            SnapshotKind::None,
            vec![
                set_update(Side::Bid, MID - TICK, BALANCED_QTY),
                set_update(Side::Ask, MID + TICK, BALANCED_QTY),
            ],
        );
        step(&mut seq, &mut ts);
    }

    let cfg = SimConfig {
        latency_seed: 0, // constant 50 µs latency: prints always find the resting order
        ..SimConfig::default()
    };
    let run = |scenario: &SyntheticScenario| {
        let mut strat =
            SignalStrategy::new(StrategyConfig::default(), imb_model(2e-4), eth_features());
        run_synthetic(scenario.clone(), &mut strat, &cfg).expect("sim run")
    };
    let report = run(&s);
    let report2 = run(&s);

    assert_eq!(
        report.fills.len(),
        2,
        "one fill per side, got {:?}",
        report.fills
    );
    assert_eq!(report.fills[0].price_raw, MID - TICK);
    assert_eq!(report.fills[1].price_raw, MID + TICK);
    assert_eq!(report.final_position_raw, 0, "round trip returns to flat");
    assert_eq!(
        report.fills_digest(),
        report2.fills_digest(),
        "bit-for-bit determinism"
    );
}

// ---------------------------------------------------------------------------
// Round-2 C3 — mark-out anchoring: a POST-ONLY maker fill executes at OUR
// order price, so the adverse-selection mark-out must anchor there, not at
// the public print (the print can slip past our level: slippage through it,
// multi-level sweeps, aggressor-side prints on deeper levels). The fill
// FACT itself stays the position delta — only the anchor changes.
// ---------------------------------------------------------------------------

#[test]
fn markout_anchors_at_our_resting_price_not_the_print() {
    let cfg = StrategyConfig {
        adverse_window: 1,
        ..StrategyConfig::default()
    };
    // 300 ms steps: the event after the fill is past the 250 ms mark-out
    // horizon, so the measurement happens on the very next book event.
    let mut d = Driver::with_step(cfg, imb_model(2e-4), 300 * MS);

    // QuoteBid: resting bid at MID − TICK.
    d.book_event(bid_heavy());
    assert_eq!(d.open.len(), 1, "one resting bid");

    // The venue prints 1 tick THROUGH our bid (sell print at MID − 2·TICK)
    // and fills our 5_000 bid AT OUR PRICE — the strategy sees the fill as
    // a +5_000 position delta on that trade event.
    d.trade_event(MID - 2 * TICK, 1_000_000, Aggressor::Sell, 5_000);

    // Book back at MID: the due mark-out samples mid = MID.
    d.book_event(balanced());

    let mean = d
        .strat
        .adverse_mean_markout()
        .expect("one mark-out recorded");
    // Anchored at OUR resting bid: (MID − (MID − TICK)) × (+1) = +TICK.
    // The print-anchored bug would read (MID − (MID − 2·TICK)) = +2·TICK.
    assert!(
        (mean - TICK as f64).abs() < 1e-9,
        "mark-out must anchor at our resting bid price (MID − TICK), got {mean}, want {TICK}"
    );
}

// ---------------------------------------------------------------------------
// Round-2 C2 — the feature config is EXPLICIT (train-serve skew guard):
// the engine consumes the caller's instrument tick, never a built-in
// default (docs/venue.md §3: BTC tick 0.10 = raw 1000, ETH 0.01 = raw 100
// — a silent default skews every tick-denominated quantity 10×).
// ---------------------------------------------------------------------------

#[test]
fn spread_feature_uses_the_explicit_instrument_tick() {
    // BTC-class ladder: tick 1000, top-of-book spread 10_000 raw = 10
    // ticks (a raw-100 default would read 100 ticks).
    const BTC_TICK: i64 = 1_000;
    let btc_features = FeatureConfig {
        tick: Tick::from_raw(BTC_TICK).expect("BTC tick 0.10 is valid"),
        ..FeatureConfig::default()
    };
    // Model reads ONLY spread_ticks: predict = w × spread_ticks. With the
    // explicit tick: spread_ticks = 10 → signal = 20 (inside ±threshold →
    // QuoteBoth, mirrored into the quotes). With a 10× skewed tick the
    // signal reads 400 → clamps to +threshold = 100 in the two-sided path
    // → the resting bid moves 80 raw units away. Same book, different
    // orders — exactly the train-serve skew a hidden default produces.
    let mut weights = vec![0.0; 8];
    weights[7] = 4e-8; // spread_ticks column (FEATURE_NAMES order)
    let spread_model = RidgeModel {
        weights,
        intercept: 0.0,
        col_mean: vec![0.0; 8],
        col_std: vec![1.0; 8],
        kind: ModelKind::Ridge,
    };
    let mut d = Driver::with_features(StrategyConfig::default(), spread_model, btc_features, MS);
    d.pos = 5_000; // inventory → the two-sided QuoteBoth path

    let a = d.book_event(vec![
        set_u(Side::Bid, MID - 5 * BTC_TICK, BALANCED_QTY),
        set_u(Side::Ask, MID + 5 * BTC_TICK, BALANCED_QTY),
    ]);
    assert_eq!(d.strat.regime(), Regime::QuoteBoth);
    // Correct tick: signal 20 → fair = mid + 20 → bid = mid + 20 − δ(500).
    // Tick-100 skew: signal clamped to 100 → bid = mid + 100 − 500.
    let bid = places(&a)
        .iter()
        .find(|(s, _, _)| *s == Side::Bid)
        .map(|&(_, p, _)| p)
        .expect("QuoteBoth places the bid");
    assert_eq!(
        bid,
        MID + 20 - 500,
        "spread feature must divide by the EXPLICIT instrument tick"
    );
}

// ---------------------------------------------------------------------------
// Round-2 N4 — the GLFT σ² EWMA is Δt-normalized onto the per-ms basis the
// `sigma_ewma_ms` config name pins. Raw per-event mid returns shrink ∝ √Δt
// on a diffusion path, so feeding them un-normalized made σ² collapse when
// book-update frequency spiked — narrowing the quotes exactly during high
// activity (backwards).
// ---------------------------------------------------------------------------

/// Feed `n` alternating-mid book events (Replace re-books around
/// `mid ± amp`, half-width `TICK`) at the driver's current step.
fn feed_oscillation(d: &mut Driver, mid: i64, amp: i64, n: usize) {
    for k in 0..n {
        let a = if k % 2 == 0 { amp } else { -amp };
        d.rebook(mid + a - TICK, 300, mid + a + TICK, 300);
    }
}

#[test]
fn ewma_sigma_is_dt_normalized_across_sampling_rates() {
    // The SAME per-ms diffusion path (identical per-ms mid volatility)
    // sampled at 10 ms vs 100 ms steps: the per-event return scales ∝ √Δt,
    // so after ÷√Δt normalization both EWMA streams converge to the same
    // per-ms variance. On the raw per-event feed the two estimates differ
    // by exactly the sampling ratio (10×) — the old behavior.
    let amp10 = 1_000i64;
    // 100 ms sampling of the same per-ms path: amplitude × √10.
    let amp100 = (amp10 as f64 * 10f64.sqrt()).round() as i64;
    let mut fast = Driver::with_step(StrategyConfig::default(), zero_model(), 10 * MS);
    let mut slow = Driver::with_step(StrategyConfig::default(), zero_model(), 100 * MS);
    feed_oscillation(&mut fast, MID, amp10, 1000);
    feed_oscillation(&mut slow, MID, amp100, 1000);

    let v_fast = fast.strat.sigma_ewma();
    let v_slow = slow.strat.sigma_ewma();
    assert!(
        v_fast > 0.0 && v_slow > 0.0,
        "oscillating path drives σ² > 0"
    );
    assert!(
        (v_fast - v_slow).abs() <= 1e-3 * v_fast,
        "per-ms σ² must match across sampling rates: 10 ms={v_fast:e} vs 100 ms={v_slow:e}"
    );
}

#[test]
fn book_update_burst_does_not_shrink_sigma() {
    // Calm book sampled every 100 ms, then a 10× update-frequency burst
    // carrying the SAME per-ms path (per-event amplitude ÷ √10). σ² must
    // hold through the burst; the old per-event feed decays toward
    // (1/√10)² ≈ 1/10 of the baseline — quotes narrowing mid-burst.
    let amp_base = 1_000i64;
    let mut d = Driver::with_step(StrategyConfig::default(), zero_model(), 100 * MS);
    feed_oscillation(&mut d, MID, amp_base, 1000);
    let sigma_base = d.strat.sigma_ewma();
    assert!(sigma_base > 0.0, "baseline phase drives σ² > 0");

    // Burst: 10 ms steps, per-event amplitude ÷ √10.
    d.step_ns = 10 * MS;
    let amp_burst = (amp_base as f64 / 10f64.sqrt()).round() as i64;
    feed_oscillation(&mut d, MID, amp_burst, 1000);

    let ratio = d.strat.sigma_ewma() / sigma_base;
    assert!(
        ratio >= 0.9,
        "a 10× update-frequency burst must not shrink σ² (ratio {ratio})"
    );
    assert!(
        ratio <= 1.1,
        "the burst carries the same per-ms volatility — σ² must not grow either (ratio {ratio})"
    );
}
