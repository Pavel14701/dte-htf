//! [`SignalStrategy`] — the Этап II.4 strategy engine.
//!
//! One struct owns the whole pipeline the design contract assigns to the
//! strategy: streaming feature extraction (dte-alpha [`FeatureExtractor`],
//! fed the simulator's `SimEvent` stream via the [`wire_from_sim`]
//! projection), the Ridge signal (S3), pricing-crate quote construction
//! (P1 microprice → P2 fair fusion → P3 GLFT with the config half-spread
//! floor), the adverse-selection correction (P5) and the S1 regime state
//! machine with its hysteresis.
//!
//! **Numeric boundary (pinned):** prices/positions/quantities are `i64`
//! raw; floats are confined to the signal/model domain (`predict` output,
//! α, thresholds, mark-outs, EWMA variance) exactly where the pricing and
//! alpha crates put them. Every float→price conversion is rounded into a
//! whole raw unit inside [`crate::quote::two_sided_quotes`] /
//! `delta_eff_raw`.
//!
//! **Determinism:** state is `Vec`/`VecDeque`/arrays only; every decision
//! is a pure function of the events seen so far. No wall clock: the
//! mark-out horizon is measured in sim time (`EventCtx::sim_time_ns`).

use std::collections::VecDeque;

use dte_alpha::features::{FeatureConfig, FeatureExtractor, FeatureRow, N_FEATURES};
// `N_FEATURES` is referenced by the doc contract only (the model shape);
// keep the lint honest without a dummy use:
const _: () = assert!(N_FEATURES == 8, "the S3 contract pins 8 features");
use dte_alpha::lin::RidgeModel;
use dte_backtester::{Action, EventCtx, OpenOrderView, SimEvent, Strategy};
use dte_core::book::Side;
use dte_core::events::{
    BookBatch, BookDelta, FundingSample, RefPrice, SnapshotKind, Trade, Ts, UpdateKind,
    MAX_UPDATES_PER_EVENT,
};
use dte_core::{BookUpdate, FixedVec, OrderBook};
use dte_pricing::{
    compute_microprice, AdverseCorrection, AdverseState, EwmaVariance, GlftConfig, MicropriceConfig,
};
use dte_recfmt::WireEvent;

use crate::config::{Regime, StrategyConfig};
use crate::quote::{quote_qty, reduce_qty, two_sided_quotes};

/// Side indexes into the `[Option<QuoteIntent>; 2]` wanted-quote slots.
const BID: usize = 0;
/// Side indexes into the `[Option<QuoteIntent>; 2]` wanted-quote slots.
const ASK: usize = 1;

/// Mark-out horizon Δ: the mid is sampled this many ns after the fill
/// (`markout = (mid_{t+Δ} − fill_price) · side_sign`, pricing §P5 — the
/// 250 ms contract horizon). Sim-time based, never wall-clock.
pub const MARKOUT_HORIZON_NS: i64 = 250_000_000;

/// Per-update decay of the EWMA variance estimate fed to GLFT
/// (`α = 1 − exp(−ln2 / 64)` — 64-event half-life). A model parameter,
/// not money — float by contract.
const EWMA_ALPHA: f64 = 0.010_765_802_850_244_633;

/// One fill awaiting its mark-out measurement (FIFO by due time).
#[derive(Copy, Clone, Debug)]
struct PendingMarkout {
    /// Execution price (raw).
    fill_price_raw: i64,
    /// `+1.0` bought / `−1.0` sold.
    side_sign: f64,
    /// Sim time (ns) at which `mid_{t+Δ}` may be sampled.
    due_ns: i64,
}

/// Desired resting order for one side of the current cycle.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
struct QuoteIntent {
    /// Limit price (raw).
    price_raw: i64,
    /// Size (raw, lot-quantized, > 0).
    qty_raw: i64,
}

/// The signal-driven quoting strategy (`docs/strategy_design.md` S1–S5).
///
/// Implement [`Strategy`]; feed it to `dte_backtester::run_archive` /
/// `run_synthetic`, or drive [`Strategy::on_event`] directly. The model
/// must be trained on the 8 dte-alpha features ([`N_FEATURES`],
/// [`dte_alpha::features::FEATURE_NAMES`] order) — `predict` asserts the
/// shape.
pub struct SignalStrategy {
    cfg: StrategyConfig,
    model: RidgeModel,
    extractor: FeatureExtractor,
    feat_cfg: FeatureConfig,
    adverse: AdverseState,
    ewma: EwmaVariance,
    micro_cfg: MicropriceConfig,
    glft_cfg: GlftConfig,
    regime: Regime,
    /// Book events since the last regime switch; initialized **primed**
    /// (`= min_requote_events`) so the first decision is not
    /// hysteresis-blocked — the hysteresis exists to stop flapping
    /// *between* switches, not to deafen the start.
    book_events_since_switch: u64,
    /// Latest `signal × mid_raw × α` (raw price units; 0.0 before the
    /// first feature row).
    signal_raw: f64,
    /// Previous row mid (price units) — the EWMA return input.
    prev_mid: Option<f64>,
    /// Position seen at the previous event (fill detection).
    last_pos_raw: i64,
    pending: VecDeque<PendingMarkout>,
    /// Reused extractor output buffer (one row per book event at most).
    rows: Vec<FeatureRow>,
}

impl core::fmt::Debug for SignalStrategy {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SignalStrategy")
            .field("cfg", &self.cfg)
            .field("regime", &self.regime)
            .field("signal_raw", &self.signal_raw)
            .field("book_events_since_switch", &self.book_events_since_switch)
            .field("pending_markouts", &self.pending.len())
            .finish_non_exhaustive()
    }
}

impl SignalStrategy {
    /// Build the strategy over `model` (8-feature dte-alpha [`RidgeModel`]).
    #[must_use]
    pub fn new(cfg: StrategyConfig, model: RidgeModel) -> SignalStrategy {
        let adverse_cfg = AdverseCorrection {
            window: cfg.adverse_window.max(1),
            // Strictly-negative mean widens; the mean crossing back above 0
            // lifts Shield (the rolling window IS the hysteresis, P5).
            multiplier_threshold: 0.0,
            adverse_multiplier: cfg.shield_multiplier,
        };
        let glft_cfg = GlftConfig {
            // γ / λ keep the pricing-crate placeholder defaults (calibration
            // owns the production values); the cap mirrors the inventory cap
            // so GLFT saturates exactly where Flatten takes over.
            q_max_raw: cfg.position_cap_raw,
            ..GlftConfig::default()
        };
        SignalStrategy {
            book_events_since_switch: cfg.min_requote_events,
            adverse: AdverseState::new(adverse_cfg),
            glft_cfg,
            cfg,
            model,
            extractor: FeatureExtractor::new(),
            feat_cfg: FeatureConfig::default(),
            ewma: EwmaVariance::new(EWMA_ALPHA),
            micro_cfg: MicropriceConfig::default(),
            regime: Regime::Flat,
            signal_raw: 0.0,
            prev_mid: None,
            last_pos_raw: 0,
            pending: VecDeque::new(),
            rows: Vec::with_capacity(1),
        }
    }

    /// Current regime (S1).
    #[must_use]
    pub const fn regime(&self) -> Regime {
        self.regime
    }

    /// Latest signal in raw price units (`predict × mid_raw × α`; 0.0
    /// before the first feature row).
    #[must_use]
    pub const fn signal_raw(&self) -> f64 {
        self.signal_raw
    }

    /// Book events since the last regime switch (hysteresis counter).
    #[must_use]
    pub const fn book_events_since_switch(&self) -> u64 {
        self.book_events_since_switch
    }

    /// Mean mark-out over the latest window (`None` before the first
    /// recorded fill mark-out).
    #[must_use]
    pub fn adverse_mean_markout(&self) -> Option<f64> {
        self.adverse.mean_markout()
    }

    /// Whether the adverse-selection widening is active
    /// (`AdverseState::multiplier() > 1.0` ⇔ mean mark-out < 0).
    #[must_use]
    pub fn is_adverse(&self) -> bool {
        self.adverse.multiplier() > 1.0
    }

    /// Configuration this strategy runs under.
    #[must_use]
    pub const fn config(&self) -> &StrategyConfig {
        &self.cfg
    }

    /// Record one fill's mark-out directly — test/orchestrator seam; the
    /// engine itself records via the deferred `mid_{t+Δ}` sampling inside
    /// [`Strategy::on_event`].
    pub fn record_fill_markout(&mut self, markout: f64) {
        self.adverse.record_fill_markout(markout);
    }

    /// S1 regime selection for the current book event (before hysteresis).
    /// Priority order: Flatten (risk) → Shield (adverse) → directional
    /// QuoteBid/QuoteAsk (position-gated) → QuoteBoth (inventory managed)
    /// → Flat (nothing).
    fn desired_regime(&self, position_raw: i64) -> Regime {
        if position_raw.abs() > self.cfg.position_cap_raw {
            return Regime::Flatten;
        }
        if self.is_adverse() {
            return Regime::Shield;
        }
        if self.signal_raw > self.cfg.signal_threshold_raw && position_raw <= 0 {
            return Regime::QuoteBid;
        }
        if self.signal_raw < -self.cfg.signal_threshold_raw && position_raw >= 0 {
            return Regime::QuoteAsk;
        }
        if position_raw != 0 {
            return Regime::QuoteBoth;
        }
        Regime::Flat
    }

    /// Update the signal / EWMA state from one emitted feature row.
    fn absorb_row(&mut self, row: &FeatureRow, mid_x2_raw: i64) {
        let feats = row.feature_vector();
        // Model output: predicted 250 ms mid return as a FRACTION of mid.
        let signal = self.model.predict(&feats);
        // S3: fraction × price_raw × α = predicted move in raw units.
        let mid_raw = mid_x2_raw as f64 / 2.0;
        self.signal_raw = signal * mid_raw * self.cfg.alpha;
        // GLFT σ²: EWMA variance of per-event mid returns.
        let ret = match self.prev_mid {
            Some(prev) if prev > 0.0 => (row.mid - prev) / prev,
            _ => 0.0,
        };
        self.prev_mid = Some(row.mid);
        let _ = self.ewma.update(ret);
    }

    /// Sample matured mark-outs against the current mid (P5: the caller
    /// measures `mid_{t+Δ}`; here Δ = [`MARKOUT_HORIZON_NS`] in sim time).
    /// A fill whose measurement time arrives on a book without a mid stays
    /// pending until a mid exists (never fabricated, never dropped).
    fn drain_markouts(&mut self, ctx: &EventCtx<'_>) {
        loop {
            let Some(&head) = self.pending.front() else {
                break;
            };
            if ctx.sim_time_ns < head.due_ns {
                break;
            }
            let Some(mid_x2) = ctx.book.mid_x2_raw() else {
                break; // no mid yet — the measurement waits, never guessed
            };
            self.pending.pop_front();
            let mid_raw = (mid_x2 / 2) as f64;
            let markout = (mid_raw - head.fill_price_raw as f64) * head.side_sign;
            self.adverse.record_fill_markout(markout);
        }
    }

    /// Quote requests for the current regime, or `None` when the book has
    /// no safe two-sided top (one-sided / locked / crossed → STP: skip
    /// quoting, cancel leftovers). Slot 0 = bid, slot 1 = ask.
    fn wanted_quotes(&self, ctx: &EventCtx<'_>) -> Option<[Option<QuoteIntent>; 2]> {
        let (Some(best_bid), Some(best_ask)) = (ctx.book.best_bid(), ctx.book.best_ask()) else {
            return None;
        };
        let bb = best_bid.raw();
        let ba = best_ask.raw();
        if bb >= ba {
            return None; // locked/crossed book: post-only would reject — skip
        }
        let pos = ctx.position_raw;
        let qty = quote_qty(pos, &self.cfg);
        let mut wanted: [Option<QuoteIntent>; 2] = [None, None];
        match self.regime {
            Regime::Flat => {}
            Regime::QuoteBid => {
                if qty > 0 {
                    wanted[BID] = Some(QuoteIntent {
                        price_raw: bb,
                        qty_raw: qty,
                    });
                }
            }
            Regime::QuoteAsk => {
                if qty > 0 {
                    wanted[ASK] = Some(QuoteIntent {
                        price_raw: ba,
                        qty_raw: qty,
                    });
                }
            }
            Regime::QuoteBoth | Regime::Shield => {
                // Shield widens the half-spread via the adverse multiplier
                // (1.0 when neutral); rounding keeps raw-unit exactness.
                let mult = self.adverse.multiplier();
                let delta_eff = ((self.cfg.delta_floor_raw() as f64) * mult)
                    .round()
                    .max(1.0) as i64;
                // S3: this is the no-directional-view path — the fused
                // fair shift is clamped to ±threshold (a view beyond the
                // threshold routes to QuoteBid/QuoteAsk; here it must not
                // drag a two-sided pair across the book).
                let thr = self.cfg.signal_threshold_raw;
                let mm_signal = self.signal_raw.clamp(-thr, thr);
                let quotes = compute_microprice(ctx.book, &self.micro_cfg).and_then(|mp| {
                    two_sided_quotes(
                        &mp,
                        mm_signal,
                        pos,
                        delta_eff,
                        self.ewma.value(),
                        &self.glft_cfg,
                    )
                });
                let Some((bid, ask)) = quotes else {
                    return Some(wanted); // STP skip cycle: cancels only
                };
                if qty > 0 {
                    wanted[BID] = Some(QuoteIntent {
                        price_raw: bid,
                        qty_raw: qty,
                    });
                    wanted[ASK] = Some(QuoteIntent {
                        price_raw: ask,
                        qty_raw: qty,
                    });
                }
            }
            Regime::Flatten => {
                // Opposite side only, reduce-only size, at the touch.
                let reduce = reduce_qty(pos, &self.cfg);
                if reduce > 0 {
                    if pos > 0 {
                        wanted[ASK] = Some(QuoteIntent {
                            price_raw: ba,
                            qty_raw: reduce,
                        });
                    } else {
                        wanted[BID] = Some(QuoteIntent {
                            price_raw: bb,
                            qty_raw: reduce,
                        });
                    }
                }
            }
        }
        Some(wanted)
    }
}

/// Reconcile resting orders with the requested quotes (deterministic):
/// per side — cancel every order that does not exactly match the wanted
/// `(price, remaining)`; keep the first exact match (queue priority is
/// preserved across requotes); place a fresh post-only order when no
/// match rests. `None` / zero-size requests cancel the whole side.
fn manage_orders(open: &[OpenOrderView], wanted: &[Option<QuoteIntent>; 2]) -> Vec<Action> {
    let mut actions = Vec::new();
    for (side, idx) in [(Side::Bid, BID), (Side::Ask, ASK)] {
        let on_side: Vec<&OpenOrderView> = open.iter().filter(|o| o.side == side).collect();
        match wanted[idx] {
            Some(intent) if intent.qty_raw > 0 && intent.price_raw > 0 => {
                let keep = on_side
                    .iter()
                    .find(|o| {
                        o.price_raw == intent.price_raw && o.remaining_qty_raw == intent.qty_raw
                    })
                    .copied();
                for o in on_side {
                    if Some(o) != keep {
                        actions.push(Action::Cancel {
                            order_id: o.order_id,
                        });
                    }
                }
                if keep.is_none() {
                    actions.push(Action::PlaceLimit {
                        side,
                        price_raw: intent.price_raw,
                        qty_raw: intent.qty_raw,
                        post_only: true,
                    });
                }
            }
            _ => {
                for o in on_side {
                    actions.push(Action::Cancel {
                        order_id: o.order_id,
                    });
                }
            }
        }
    }
    actions
}

/// Project one simulator event onto the wire model the feature extractor
/// consumes (`dte-recfmt`).
///
/// Timestamp mapping (documented boundary): the extractor's OFI decay and
/// trade-rate windows run on exchange ms; the simulator stream carries
/// `ts_local` ns only, so `exchange_ms = push_ms = ts_local_ns / 1e6`
/// (deterministic floor). Venue sequences carry over; `cross_seq` is not
/// represented in `SimEvent` and projects to 0. Batches larger than the
/// inline window take the `BookLarge` slow path, mirroring the recorder.
#[must_use]
pub fn wire_from_sim(ev: &SimEvent) -> WireEvent {
    let ms = ev.ts_local_ns().div_euclid(1_000_000);
    let ts = Ts {
        exchange_ms: ms,
        push_ms: ms,
        local_ns: ev.ts_local_ns(),
    };
    match ev {
        SimEvent::Book {
            seq,
            snapshot,
            updates,
            ..
        } => {
            if updates.len() <= MAX_UPDATES_PER_EVENT {
                let mut fixed: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
                for u in updates {
                    let _ = fixed.push(*u);
                }
                WireEvent::Book(BookDelta {
                    ts,
                    seq: *seq,
                    cross_seq: 0,
                    snapshot: *snapshot,
                    updates: fixed,
                })
            } else {
                WireEvent::BookLarge(Box::new(BookBatch {
                    ts,
                    seq: *seq,
                    cross_seq: 0,
                    snapshot: *snapshot,
                    updates: updates.clone().into_boxed_slice(),
                }))
            }
        }
        SimEvent::Trade {
            seq,
            price,
            qty,
            aggressor,
            ..
        } => WireEvent::Trade(Trade {
            ts,
            trade_id: *seq,
            price: *price,
            qty: *qty,
            aggressor: *aggressor,
        }),
        SimEvent::Funding { rate_e9, .. } => WireEvent::Funding(FundingSample {
            ts,
            rate_e9: *rate_e9,
        }),
        SimEvent::RefPrice {
            mark_raw,
            index_raw,
            ..
        } => WireEvent::RefPrice(RefPrice {
            ts,
            mark_raw: *mark_raw,
            index_raw: *index_raw,
        }),
    }
}

/// Apply one `SimEvent::Book` batch to `book` with the simulator's
/// receiver semantics (any non-`None` snapshot = clear + apply, `Set`
/// absolute, `Add` delta, 0 = delete). Shared by tests and the bench
/// driver; the strategy itself only ever reads the book.
pub fn apply_book_to(book: &mut OrderBook, snapshot: SnapshotKind, updates: &[BookUpdate]) {
    if snapshot != SnapshotKind::None {
        book.clear();
    }
    for u in updates {
        let res = match u.kind {
            UpdateKind::Set(q) => book.set_level(u.side, u.price.raw(), q.raw()),
            UpdateKind::Add(q) => book.add_delta(u.side, u.price.raw(), q.raw()),
        };
        let _ = res; // data anomalies mirror the simulator: state unchanged
    }
}

impl Strategy for SignalStrategy {
    fn on_event(&mut self, ctx: &EventCtx<'_>) -> Vec<Action> {
        // (1) Features: every event kind updates extractor state (book
        // events emit ≤ 1 row; trades refresh the trade-rate window).
        let wire = wire_from_sim(ctx.event);
        self.extractor
            .on_event_into(&wire, &self.feat_cfg, &mut self.rows);

        // (2) Adverse correction: sample due mark-outs against this
        // event's mid (sim-time horizon, FIFO order).
        self.drain_markouts(ctx);

        // (3) Fill detection: the simulator moves position only on trade
        // events, so a position delta here is exactly this event's fill.
        if let SimEvent::Trade { price, .. } = ctx.event {
            let fill = ctx.position_raw - self.last_pos_raw;
            if fill != 0 {
                self.pending.push_back(PendingMarkout {
                    fill_price_raw: price.raw(),
                    side_sign: if fill > 0 { 1.0 } else { -1.0 },
                    due_ns: ctx.sim_time_ns.saturating_add(MARKOUT_HORIZON_NS),
                });
            }
        }
        self.last_pos_raw = ctx.position_raw;

        // Trades update position/mark-out state internally but never
        // trigger transitions or requotes (requote cadence = book events).
        if !matches!(ctx.event, SimEvent::Book { .. }) {
            return Vec::new();
        }

        // (4) Signal + regime (transitions happen only on book events).
        // Hysteresis: the switch is allowed only when at least
        // `min_requote_events` book events passed since the last switch
        // (`elapsed` is the counter BEFORE this event; the counter starts
        // primed so the very first decision is not blocked).
        let elapsed = self.book_events_since_switch;
        self.book_events_since_switch = self.book_events_since_switch.saturating_add(1);
        let row = self.rows.last().copied();
        if let (Some(row), Some(mid_x2)) = (row, ctx.book.mid_x2_raw()) {
            self.absorb_row(&row, mid_x2);
        }
        let desired = self.desired_regime(ctx.position_raw);
        if desired != self.regime && elapsed >= self.cfg.min_requote_events {
            self.regime = desired;
            self.book_events_since_switch = 0;
        }

        // (5) Requote within the current regime. After a Replace snapshot
        // the venue book was wiped under any resting orders — they are
        // stale views and the price-mismatch path below cancels/replaces
        // them through the normal cadence.
        match self.wanted_quotes(ctx) {
            Some(wanted) => manage_orders(ctx.open_orders, &wanted),
            None => ctx
                .open_orders
                .iter()
                .map(|o| Action::Cancel {
                    order_id: o.order_id,
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dte_core::events::Aggressor;
    use dte_core::fixed::{Price, Qty};

    fn upd(side: Side, price_raw: i64, qty_raw: i64) -> BookUpdate {
        BookUpdate {
            side,
            price: Price::from_raw(price_raw).expect("valid price"),
            kind: UpdateKind::Set(Qty::from_raw(qty_raw).expect("valid qty")),
        }
    }

    #[test]
    fn wire_conversion_inline_book_and_trade() {
        let ev = SimEvent::Book {
            ts_local_ns: 1_796_600_123_456_789,
            seq: 42,
            snapshot: SnapshotKind::None,
            updates: vec![upd(Side::Bid, 100, 5), upd(Side::Ask, 200, 7)],
        };
        let wire = wire_from_sim(&ev);
        let WireEvent::Book(d) = &wire else {
            panic!("inline batch must map to WireEvent::Book, got {wire:?}");
        };
        assert_eq!(d.seq, 42);
        assert_eq!(d.ts.exchange_ms, 1_796_600_123);
        assert_eq!(d.ts.local_ns, 1_796_600_123_456_789);
        assert_eq!(d.updates.len(), 2);

        let trade = SimEvent::Trade {
            ts_local_ns: 1_000_000_001,
            seq: 7,
            price: Price::from_raw(50_000_000).unwrap(),
            qty: Qty::from_raw(1_000).unwrap(),
            aggressor: Some(Aggressor::Buy),
        };
        let WireEvent::Trade(t) = wire_from_sim(&trade) else {
            panic!("trade must map to WireEvent::Trade");
        };
        assert_eq!(t.trade_id, 7);
        assert_eq!(t.price.raw(), 50_000_000);
        assert_eq!(t.aggressor, Some(Aggressor::Buy));
    }

    #[test]
    fn wire_conversion_large_batch() {
        let updates: Vec<BookUpdate> = (0..20)
            .map(|k| upd(Side::Bid, 1_000 - k * 10, 100))
            .collect();
        let ev = SimEvent::Book {
            ts_local_ns: 2_000_000,
            seq: 1,
            snapshot: SnapshotKind::Replace,
            updates,
        };
        let wire = wire_from_sim(&ev);
        let WireEvent::BookLarge(b) = &wire else {
            panic!("20 updates must take the BookLarge path");
        };
        assert_eq!(b.updates.len(), 20);
        assert_eq!(b.snapshot, SnapshotKind::Replace);
    }

    #[test]
    fn apply_book_to_mirrors_receiver_semantics() {
        let mut book = OrderBook::new();
        apply_book_to(
            &mut book,
            SnapshotKind::None,
            &[upd(Side::Bid, 99, 10), upd(Side::Ask, 101, 10)],
        );
        assert_eq!(book.mid_x2_raw(), Some(200));
        // Replace clears, then applies.
        apply_book_to(
            &mut book,
            SnapshotKind::Replace,
            &[upd(Side::Bid, 50, 3), upd(Side::Ask, 52, 4)],
        );
        assert_eq!(book.best_bid().map(|p| p.raw()), Some(50));
        assert_eq!(book.best_ask().map(|p| p.raw()), Some(52));
        // Zero set deletes.
        apply_book_to(&mut book, SnapshotKind::None, &[upd(Side::Ask, 52, 0)]);
        assert_eq!(book.best_ask(), None);
    }
}
