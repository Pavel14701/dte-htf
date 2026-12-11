//! The simulator engine (`docs/truth_engine_design.md` §1.1–§1.4).
//!
//! Per-event pipeline, in fixed order:
//! 1. **stream apply** — book updates go through the same receiver
//!    semantics as `dte-replay` (`Replace`/any non-`None` snapshot =
//!    clear + apply; `Set` absolute; `Add` delta; qty 0 → delete), with
//!    queue-position hooks on every level delete / re-create; trades
//!    deplete resting queues FIFO;
//! 2. **time-ordered side effects** — funding boundaries in
//!    `(prev_event, this_event]` and delayed actions whose
//!    `materialize_at_ns <= sim_time` run merged in time order (boundary
//!    first on ties);
//! 3. **strategy call** — `on_event` with a context that structurally
//!    cannot look ahead;
//! 4. **enqueue** — returned actions enter the DelayedActionQueue with
//!    `materialize_at = sim_time + LatencyModel::sample(counter)`;
//! 5. **equity sampling** on the `return_interval_ms` grid.
//!
//! Determinism: all simulator state lives in `Vec`s with a fixed ordering
//! discipline (placement order == fill order; queue key
//! `(materialize_at_ns, counter)`); money math is `i128`; the only float
//! in the entire crate is the documented Sharpe finalizer.

use std::path::PathBuf;

use dte_core::book::{OrderBook, Side};
use dte_core::events::{Aggressor, BookUpdate, SnapshotKind, UpdateKind};

use crate::archive;
use crate::config::SimConfig;
use crate::economics::{fee_raw_quote, PositionAccounting, ERR_PNL_OVERFLOW};
use crate::error::SimError;
use crate::queue::{DelayedActionQueue, PendingAction, QueueEntry};
use crate::report::{sharpe_x1000, FillRecord, RejectReason, RejectRecord, SimReport};
use crate::strategy::{Action, EventCtx, OpenOrderView, SimEvent, Strategy};
use crate::synthetic::SyntheticScenario;

/// One second in ns — the rate-limit window.
const RL_WINDOW_NS: i64 = 1_000_000_000;
/// Funding payment divisor: `pos * mid_x2 * rate_e9 / (2 · 1e9)` — the
/// `2` cancels the x2 mid domain, `1e9` the rate's fixed-point scale.
const FUNDING_DEN: i128 = 2_000_000_000;

/// Run the simulator over recorder archives. Files are replayed **in the
/// order given** — pass lexicographically sorted paths (recorder names
/// sort temporally). One stream = one symbol (wire contract D4: one file
/// per symbol); do not mix symbols in one call.
///
/// Archive corruption (CRC mismatch, truncation, count mismatch, decode
/// failure) is a hard error — no fills are ever produced from unverified
/// bytes.
///
/// # Errors
/// [`SimError`] on I/O failure, archive corruption, bad config or checked
/// arithmetic overflow.
pub fn run_archive(
    files: &[PathBuf],
    strategy: &mut dyn Strategy,
    cfg: &SimConfig,
) -> Result<SimReport, SimError> {
    if files.is_empty() {
        return Err(SimError::NoFiles);
    }
    cfg.validate()?;
    let mut sim = Simulator::new(*cfg);
    archive::for_each_event(files, |ev| sim.step(&ev, strategy))?;
    sim.finish()
}

/// Run the simulator over a synthetic scenario (see
/// [`SyntheticScenario`]: builder + `flash_crash()` / `burst()` /
/// `quiet()` presets). Same engine, same semantics as [`run_archive`].
///
/// # Errors
/// [`SimError::EmptyScenario`] on an empty scenario; [`SimError`] on bad
/// config or checked arithmetic overflow.
pub fn run_synthetic(
    scenario: SyntheticScenario,
    strategy: &mut dyn Strategy,
    cfg: &SimConfig,
) -> Result<SimReport, SimError> {
    if scenario.is_empty() {
        return Err(SimError::EmptyScenario);
    }
    cfg.validate()?;
    let mut sim = Simulator::new(*cfg);
    for ev in scenario.events() {
        sim.step(ev, strategy);
    }
    sim.finish()
}

/// Lifecycle of one order. `Queued` covers ids assigned at enqueue whose
/// place has not materialized yet. The full status timeline lives in
/// `Simulator::id_status` (indexed by `id - 1`, append-only, never
/// iterated — O(1) late-cancel resolution), while `Simulator::resting`
/// holds only the currently resting records in placement order.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum OrderStatus {
    /// Id assigned, place action still in the DelayedActionQueue.
    Queued,
    /// Resting in a book queue.
    Resting,
    /// Fully filled by trades.
    Filled,
    /// Removed by a materialized cancel while resting (or pre-cancelled
    /// while queued).
    Cancelled,
    /// A cancel materialized after the order was already fully filled
    /// (the race outcome; counted in `SimReport::cancel_after_fill`).
    CancelledAfterFill,
    /// Rejected at materialization (post-only / rate limit / invalid).
    Rejected,
}

/// One currently resting order. The `resting` Vec is placement ordered —
/// iteration order IS the FIFO fill order.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
struct OrderRecord {
    order_id: u64,
    side: Side,
    price_raw: i64,
    remaining: i64,
    q_ahead: i64,
    placed_at_ns: i64,
}

/// The simulator state machine. Constructed per run by [`run_archive`] /
/// [`run_synthetic`].
struct Simulator {
    cfg: SimConfig,
    book: OrderBook,
    /// Currently resting orders in placement order (the FIFO fill order).
    /// Terminal records are dropped — their outcome lives in `id_status`.
    resting: Vec<OrderRecord>,
    /// Status per assigned order id, indexed by `id - 1`. Append-only,
    /// never iterated (determinism-safe), O(1) lookup for late cancels.
    id_status: Vec<OrderStatus>,
    queue: DelayedActionQueue,
    /// Reused open-order view buffer for `EventCtx::open_orders` (no
    /// per-event allocation).
    oo_view: Vec<OpenOrderView>,
    /// Next order id (ids start at 1; 0 is "no order").
    next_order_id: u64,
    /// Global enqueue counter — latency sample key and FIFO tie-break.
    action_counter: u64,
    sim_time_ns: i64,
    /// Rate-limit window bookkeeping (fixed `sim_time / 1e9` windows).
    rl_window_idx: i64,
    rl_window_count: u32,
    /// Funding boundary cursor (next epoch-aligned boundary to apply).
    next_funding_ns: Option<i64>,
    /// Equity grid cursor (next grid sample point).
    next_equity_ns: Option<i64>,
    acct: PositionAccounting,
    fees_total_raw: i128,
    funding_total_raw: i128,
    funding_events: u64,
    cancelled: u64,
    cancel_after_fill: u64,
    fills: Vec<FillRecord>,
    rejects: Vec<RejectRecord>,
    /// Last funding rate seen in the stream ("last seen" rule).
    last_funding_rate_e9: Option<i64>,
    /// Last live `mid_x2_raw` (marks equity; `None` until both sides exist).
    last_mid_x2: Option<i64>,
    equity_curve: Vec<(i64, i128)>,
    /// First hard error aborts event processing (run refuses to report).
    err: Option<SimError>,
}

impl Simulator {
    fn new(cfg: SimConfig) -> Simulator {
        Simulator {
            cfg,
            book: OrderBook::new(),
            resting: Vec::new(),
            id_status: Vec::new(),
            queue: DelayedActionQueue::new(),
            oo_view: Vec::new(),
            next_order_id: 1,
            action_counter: 0,
            sim_time_ns: 0,
            rl_window_idx: 0,
            rl_window_count: 0,
            next_funding_ns: None,
            next_equity_ns: None,
            acct: PositionAccounting::default(),
            fees_total_raw: 0,
            funding_total_raw: 0,
            funding_events: 0,
            cancelled: 0,
            cancel_after_fill: 0,
            fills: Vec::new(),
            rejects: Vec::new(),
            last_funding_rate_e9: None,
            last_mid_x2: None,
            equity_curve: Vec::new(),
            err: None,
        }
    }

    /// Record the first hard error; further processing is skipped.
    fn fail(&mut self, e: SimError) {
        if self.err.is_none() {
            self.err = Some(e);
        }
    }

    /// Map an accounting overflow reason onto the run error.
    fn fail_reason(&mut self, reason: &'static str) {
        self.fail(SimError::Overflow(reason));
    }

    /// Feed one stream event through the pipeline.
    fn step(&mut self, ev: &SimEvent, strategy: &mut dyn Strategy) {
        if self.err.is_some() {
            return;
        }
        self.sim_time_ns = ev.ts_local_ns();

        // (1) stream apply — book state and queue hooks first.
        match ev {
            SimEvent::Book {
                snapshot, updates, ..
            } => {
                // Receiver rule (design D4): any non-None snapshot clears
                // the book first. The wipe zeroes every resting order's
                // q_ahead; re-created levels re-assign it below.
                if *snapshot != SnapshotKind::None {
                    self.book.clear();
                    for o in &mut self.resting {
                        o.q_ahead = 0;
                    }
                }
                for u in updates {
                    self.apply_update(u);
                }
                if let Some(m) = self.book.mid_x2_raw() {
                    self.last_mid_x2 = Some(m);
                }
            }
            SimEvent::Trade {
                price,
                qty,
                aggressor,
                ..
            } => {
                self.deplete(price.raw(), qty.raw(), *aggressor);
            }
            SimEvent::Funding { .. } | SimEvent::RefPrice { .. } => {}
        }

        // (2) time-ordered side effects: funding boundaries and delayed
        // actions merged by materialization time (boundary first on ties).
        self.run_timed_effects();

        // (3) record the event's funding rate AFTER boundaries: a boundary
        // inside this event's interval uses the rate "last seen" strictly
        // before it (README rules table).
        if let SimEvent::Funding { rate_e9, .. } = ev {
            self.last_funding_rate_e9 = Some(*rate_e9);
        }

        if self.err.is_some() {
            return;
        }

        // (4) strategy call — the context borrows only current state.
        let actions = {
            self.refresh_open_view();
            let ctx = EventCtx {
                event: ev,
                book: &self.book,
                position_raw: self.acct.pos_raw,
                open_orders: &self.oo_view,
                sim_time_ns: self.sim_time_ns,
                next_order_id: self.next_order_id,
            };
            strategy.on_event(&ctx)
        };

        // (5) enqueue returned actions with sampled latency.
        for action in actions {
            self.enqueue(action);
        }

        // (6) equity sampling on the return-interval grid.
        self.sample_equity();
    }

    /// Apply one book update with the queue-position hook: level delete →
    /// our q_ahead = 0; level re-create → priority reset to the new venue
    /// qty. Apply failures (invalid input / overflow) leave the book
    /// untouched, so the hook then sees `old == new` and is a no-op —
    /// data anomalies surface through `dte-core`'s outcomes, never wrap.
    fn apply_update(&mut self, u: &BookUpdate) {
        let price_raw = u.price.raw();
        let old_qty = level_qty(&self.book, u.side, price_raw);
        let res = match u.kind {
            UpdateKind::Set(q) => self.book.set_level(u.side, price_raw, q.raw()),
            UpdateKind::Add(q) => self.book.add_delta(u.side, price_raw, q.raw()),
        };
        if let Err(e) = res {
            // Counted anomaly: state unchanged. v0 keeps the report shape
            // fixed, so anomalies are not carried into `SimReport`; the
            // book's own outcome enumeration is the honest record.
            debug_assert!(
                matches!(
                    e,
                    dte_core::BookError::InvalidInput | dte_core::BookError::Overflow
                ),
                "unexpected book error"
            );
            return;
        }
        let new_qty = level_qty(&self.book, u.side, price_raw);
        self.queue_hook(u.side, price_raw, old_qty, new_qty);
    }

    /// Queue-position hook on one level transition.
    fn queue_hook(
        &mut self,
        side: Side,
        price_raw: i64,
        old_qty: Option<i64>,
        new_qty: Option<i64>,
    ) {
        let old_q = old_qty.unwrap_or(0);
        let new_q = new_qty.unwrap_or(0);
        if old_q > 0 && new_q == 0 {
            // Level deleted while we rest: everything ahead of us is gone —
            // we are front of the (empty) level.
            for o in &mut self.resting {
                if o.side == side && o.price_raw == price_raw {
                    o.q_ahead = 0;
                }
            }
        } else if old_q == 0 && new_q > 0 {
            // Level (re-)created: priority reset — every resting order at
            // this price now sits behind the new venue qty, keeping FIFO
            // among themselves (each also behind our earlier orders:
            // q_ahead = new venue qty + prefix of our remaining).
            let mut prefix: i64 = 0;
            for o in &mut self.resting {
                if o.side == side && o.price_raw == price_raw {
                    o.q_ahead = new_q + prefix;
                    prefix += o.remaining;
                }
            }
        }
        // old > 0 && new > 0 (decrease): mass cancels of OTHER participants
        // shrank the level without a trade — volume we rest behind has
        // vanished, so clamp our q_ahead to the new level size (FIFO among
        // our own orders is preserved: each is clamped independently).
        // old > 0 && new > 0 && new >= old (increase): no priority
        // information — late joiners go to the back, keep q_ahead.
        if old_q > new_q {
            for o in &mut self.resting {
                if o.side == side && o.price_raw == price_raw && o.q_ahead > new_q {
                    o.q_ahead = new_q;
                }
            }
        }
    }

    /// FIFO queue depletion by a public trade. `Aggressor::Buy` depletes
    /// ASK queues (sellers got hit), `Aggressor::Sell` depletes BID queues;
    /// `None` depletes nothing (cannot know the side — honesty rule).
    fn deplete(&mut self, trade_price_raw: i64, trade_qty_raw: i64, aggressor: Option<Aggressor>) {
        let Some(agg) = aggressor else { return };
        let depleted_side = match agg {
            Aggressor::Buy => Side::Ask,
            Aggressor::Sell => Side::Bid,
        };
        let mut q_left = trade_qty_raw;
        let mut pending_fills: Vec<(u64, Side, i64, i64, i64)> = Vec::new();
        let mut fully_filled_ids: Vec<u64> = Vec::new();
        for o in &mut self.resting {
            if q_left == 0 {
                break;
            }
            if o.side != depleted_side || o.price_raw != trade_price_raw {
                continue;
            }
            // The exact depletion formula (design §1.3), applied per order
            // in placement order with the running remainder of the trade:
            // this order absorbs min(q_ahead, q_left) of the queue plus its
            // fill; whatever remains passes to orders placed after it.
            let q_ahead_at_fill = o.q_ahead;
            // NOTE: written as `(a - b).max(0)`, not `saturating_sub`: the
            // local toolchain lowers `saturating_sub` to a plain
            // subtraction (verified with standalone rustc probes; see the
            // crate README). Inputs are non-negative venue quantities, so
            // `a - b` cannot overflow i64 and `.max(0)` is exactly the
            // saturating semantics the design formula requires.
            let take = (q_left - o.q_ahead).max(0);
            let fill = take.min(o.remaining);
            o.q_ahead = (o.q_ahead - q_left).max(0);
            if fill > 0 {
                o.remaining -= fill;
                if o.remaining == 0 {
                    fully_filled_ids.push(o.order_id);
                }
                pending_fills.push((o.order_id, o.side, trade_price_raw, fill, q_ahead_at_fill));
            }
            q_left = take - fill;
        }
        // Retire fully filled orders, preserving FIFO order of the rest.
        if !fully_filled_ids.is_empty() {
            for id in &fully_filled_ids {
                self.set_status(*id, OrderStatus::Filled);
            }
            let ids = &fully_filled_ids;
            self.resting.retain(|o| !ids.contains(&o.order_id));
        }
        for (order_id, side, price_raw, fill, q_ahead_at_fill) in pending_fills {
            self.record_fill(order_id, side, price_raw, fill, q_ahead_at_fill);
        }
    }

    /// Transition one order's lifecycle status (`id_status` is indexed by
    /// `id - 1`; ids are assigned sequentially from 1).
    fn set_status(&mut self, order_id: u64, status: OrderStatus) {
        let idx = (order_id - 1) as usize;
        if idx < self.id_status.len() {
            self.id_status[idx] = status;
        }
    }

    /// Book one fill: maker fee, position, realized PnL, fills log.
    fn record_fill(
        &mut self,
        order_id: u64,
        side: Side,
        price_raw: i64,
        fill_qty: i64,
        q_ahead_at_fill: i64,
    ) {
        let notional = (price_raw as i128) * (fill_qty as i128);
        let fee = fee_raw_quote(notional, self.cfg.fee_maker.0, self.cfg.fee_maker.1);
        self.fees_total_raw += fee;
        // A resting Bid order filled by a sell print = we bought.
        let signed_qty = match side {
            Side::Bid => fill_qty,
            Side::Ask => -fill_qty,
        };
        if let Err(reason) = self.acct.apply_fill(signed_qty, price_raw) {
            self.fail_reason(reason);
            return;
        }
        self.fills.push(FillRecord {
            ts_ns: self.sim_time_ns,
            order_id,
            side,
            price_raw,
            qty_raw: fill_qty,
            fee_raw_quote: fee,
            q_ahead_at_fill,
        });
    }

    /// Funding boundaries in `(prev, now]` and due queue entries, merged
    /// in time order (boundary first on ties — exchange-side events are
    /// considered to precede our own messages at the same ns).
    fn run_timed_effects(&mut self) {
        if self.next_funding_ns.is_none() {
            // Initialize the epoch-aligned grid just past the first event
            // (checked: a grid point beyond i64 ns disables funding).
            let step = self.cfg.funding_interval_ns;
            self.next_funding_ns = self
                .sim_time_ns
                .div_euclid(step)
                .checked_add(1)
                .and_then(|k| k.checked_mul(step));
        }
        enum Next {
            Boundary(i64),
            Action,
        }
        loop {
            let head = self.queue.head_time();
            let boundary = self.next_funding_ns;
            let next = match (boundary, head) {
                (Some(b), Some(h)) if b <= h && b <= self.sim_time_ns => Next::Boundary(b),
                (Some(b), None) if b <= self.sim_time_ns => Next::Boundary(b),
                (_, Some(h)) if h <= self.sim_time_ns => Next::Action,
                _ => break,
            };
            match next {
                Next::Boundary(b) => {
                    self.apply_funding_at(b);
                    let step = self.cfg.funding_interval_ns;
                    match b.checked_add(step) {
                        Some(nb) => self.next_funding_ns = Some(nb),
                        None => {
                            // Grid point beyond i64 ns: no further funding
                            // can ever be represented — stop cleanly.
                            self.next_funding_ns = None;
                        }
                    }
                    if self.err.is_some() {
                        return;
                    }
                }
                Next::Action => {
                    let Some(entry) = self.queue.pop_head() else {
                        break;
                    };
                    self.materialize(&entry);
                    if self.err.is_some() {
                        return;
                    }
                }
            }
        }
    }

    /// Apply one funding boundary: `payment = pos · mid_x2 · rate_e9 / 2e9`
    /// (x2 mid domain cancels the factor 2; 1e9 cancels the rate scale).
    /// Long with positive rate pays (payment > 0 → `funding_total_raw`
    /// grows). Boundaries on a flat position are not counted in
    /// `funding_events` (nothing was applied).
    fn apply_funding_at(&mut self, _boundary_ns: i64) {
        if self.acct.pos_raw == 0 {
            return;
        }
        let Some(mid_x2) = self.last_mid_x2 else {
            return; // no mark yet — cannot price the notional; skip (README)
        };
        let rate = self
            .last_funding_rate_e9
            .unwrap_or(self.cfg.fallback_funding_rate_e9);
        let payment = (self.acct.pos_raw as i128)
            .checked_mul(mid_x2 as i128)
            .and_then(|v| v.checked_mul(rate as i128))
            .map(|v| v / FUNDING_DEN);
        match payment {
            Some(p) => self.funding_total_raw += p,
            None => {
                self.fail_reason(ERR_PNL_OVERFLOW);
                return;
            }
        }
        self.funding_events += 1;
    }

    /// Consume one rate-limit slot; `false` → the action is rejected as
    /// `RateLimited`. Fixed windows `sim_time_ns / 1e9`.
    fn rate_limit_allow(&mut self) -> bool {
        let idx = self.sim_time_ns.div_euclid(RL_WINDOW_NS);
        if idx != self.rl_window_idx {
            self.rl_window_idx = idx;
            self.rl_window_count = 0;
        }
        if self.rl_window_count >= self.cfg.max_actions_per_sec {
            return false;
        }
        self.rl_window_count += 1;
        true
    }

    /// Record a terminal (never-resting) order outcome and optionally its
    /// reject. Terminal records are not retained — `id_status` carries the
    /// lifecycle for late cancels.
    fn push_terminal_order(
        &mut self,
        order_id: u64,
        status: OrderStatus,
        reject: Option<RejectReason>,
    ) {
        self.set_status(order_id, status);
        if let Some(reason) = reject {
            self.rejects.push(RejectRecord {
                ts_ns: self.sim_time_ns,
                reason,
            });
        }
    }

    /// Mutate simulator state for one materialized action.
    fn materialize(&mut self, entry: &QueueEntry) {
        // Rate limit first: a throttled action never reaches the venue.
        if !self.rate_limit_allow() {
            if let PendingAction::Place { order_id, .. } = entry.action {
                self.push_terminal_order(
                    order_id,
                    OrderStatus::Rejected,
                    Some(RejectReason::RateLimited),
                );
            } else {
                self.rejects.push(RejectRecord {
                    ts_ns: self.sim_time_ns,
                    reason: RejectReason::RateLimited,
                });
            }
            return;
        }
        match entry.action {
            PendingAction::Place {
                order_id,
                side,
                price_raw,
                qty_raw,
                post_only,
            } => self.materialize_place(
                order_id,
                side,
                price_raw,
                qty_raw,
                post_only,
                entry.cancelled_before_materialize,
            ),
            PendingAction::Cancel { order_id } => {
                self.materialize_cancel(order_id, entry.counter);
            }
            PendingAction::CancelAll => {
                if entry.cancelled_before_materialize {
                    // A cancel-all raced against another cancel-all: the
                    // queued one has nothing left to cancel; no-ops.
                    return;
                }
                self.queue.pre_cancel_all_places(entry.counter);
                self.cancelled += self.resting.len() as u64;
                let drained: Vec<u64> = self.resting.drain(..).map(|o| o.order_id).collect();
                for id in drained {
                    self.set_status(id, OrderStatus::Cancelled);
                }
            }
        }
    }

    /// Materialize one `PlaceLimit` (design §1.3): pre-cancelled → counted
    /// cancelled; invalid input or post-only cross → reject; otherwise the
    /// order rests with `q_ahead = venue level qty + our earlier orders at
    /// the same price` (our own orders never appear in the venue feed).
    fn materialize_place(
        &mut self,
        order_id: u64,
        side: Side,
        price_raw: i64,
        qty_raw: i64,
        post_only: bool,
        cancelled_before_materialize: bool,
    ) {
        if cancelled_before_materialize {
            self.push_terminal_order(order_id, OrderStatus::Cancelled, None);
            self.cancelled += 1;
            return;
        }
        if price_raw <= 0 || qty_raw <= 0 {
            self.push_terminal_order(order_id, OrderStatus::Rejected, Some(RejectReason::Invalid));
            return;
        }
        if post_only && self.would_cross(side, price_raw) {
            self.push_terminal_order(
                order_id,
                OrderStatus::Rejected,
                Some(RejectReason::PostOnly),
            );
            return;
        }
        // Queue position: the venue level's foreign qty, plus every resting
        // order we placed at this price before this one (they are invisible
        // to the feed but physically ahead in the FIFO).
        let mut q_ahead = level_qty(&self.book, side, price_raw).unwrap_or(0);
        for o in &self.resting {
            if o.side == side && o.price_raw == price_raw {
                q_ahead += o.remaining;
            }
        }
        self.set_status(order_id, OrderStatus::Resting);
        self.resting.push(OrderRecord {
            order_id,
            side,
            price_raw,
            remaining: qty_raw,
            q_ahead,
            placed_at_ns: self.sim_time_ns,
        });
    }

    /// Post-only cross test at materialization: buy crosses when the best
    /// ask exists and `price >= best_ask`; sell crosses when the best bid
    /// exists and `price <= best_bid`. Empty opposite side never crosses.
    fn would_cross(&self, side: Side, price_raw: i64) -> bool {
        match side {
            Side::Bid => self.book.best_ask().is_some_and(|a| price_raw >= a.raw()),
            Side::Ask => self.book.best_bid().is_some_and(|b| price_raw <= b.raw()),
        }
    }

    /// Materialize one `Cancel` (design §1.3 race table):
    /// * beats a queued place (enqueued earlier, materializes later) → that
    ///   place is pre-cancelled (never rests);
    /// * order resting → removed (`cancelled`);
    /// * order fully filled → `cancel_after_fill` (the visible race loss);
    /// * queued (place materializes later / same batch) or already
    ///   cancelled / rejected / unknown id → no-op.
    fn materialize_cancel(&mut self, order_id: u64, cancel_counter: u64) {
        if self.queue.pre_cancel_place(order_id, cancel_counter) {
            return;
        }
        let status = match order_id {
            0 => None,
            id => self.id_status.get((id - 1) as usize).copied(),
        };
        match status {
            Some(OrderStatus::Resting) => {
                let Some(pos) = self.resting.iter().position(|o| o.order_id == order_id) else {
                    return; // inconsistent: Resting but not in the vec
                };
                self.resting.remove(pos);
                self.set_status(order_id, OrderStatus::Cancelled);
                self.cancelled += 1;
            }
            Some(OrderStatus::Filled) => {
                self.set_status(order_id, OrderStatus::CancelledAfterFill);
                self.cancel_after_fill += 1;
            }
            _ => {}
        }
    }

    /// Enqueue one strategy action: assign ids (burned on rejects), sample
    /// the latency per global action counter, insert into the queue.
    fn enqueue(&mut self, action: Action) {
        let counter = self.action_counter;
        self.action_counter += 1;
        let latency = self.cfg.latency_model().sample(counter);
        // Explicit clamp instead of `saturating_add` (toolchain caveat
        // above): latency is config-bounded, so the clamp is unreachable
        // for validated configs and deterministic otherwise.
        let materialize_at = self.sim_time_ns.checked_add(latency).unwrap_or(i64::MAX);
        let pending = match action {
            Action::PlaceLimit {
                side,
                price_raw,
                qty_raw,
                post_only,
            } => {
                let order_id = self.next_order_id;
                self.next_order_id = self.next_order_id.wrapping_add(1); // ids never reused
                                                                         // Lifecycle slot for the id: assigned at enqueue, so a
                                                                         // cancel materializing before the place finds `Queued`.
                self.id_status.push(OrderStatus::Queued);
                PendingAction::Place {
                    order_id,
                    side,
                    price_raw,
                    qty_raw,
                    post_only,
                }
            }
            Action::Cancel { order_id } => PendingAction::Cancel { order_id },
            Action::CancelAll => PendingAction::CancelAll,
        };
        self.queue.push(materialize_at, counter, pending);
    }

    /// Rebuild the strategy-visible open-order snapshot (placement order).
    fn refresh_open_view(&mut self) {
        self.oo_view.clear();
        self.oo_view
            .extend(self.resting.iter().map(|o| OpenOrderView {
                order_id: o.order_id,
                side: o.side,
                price_raw: o.price_raw,
                remaining_qty_raw: o.remaining,
                q_ahead: o.q_ahead,
                placed_at_ns: o.placed_at_ns,
            }));
    }

    /// Current equity, x2 mid domain:
    /// `realized_x2 − 2·fees − 2·funding + pos·mid_x2 − open_cost_x2`.
    /// `realized_x2` is already stored in the x2 domain (`economics.rs`),
    /// so only the x1-raw fee/funding accumulators are doubled here. A
    /// missing mark contributes no unrealized PnL (never fabricated).
    fn equity_x2(&self) -> i128 {
        let unrealized = self.acct.unrealized_x2(self.last_mid_x2);
        self.acct.realized_x2 - 2 * self.fees_total_raw - 2 * self.funding_total_raw + unrealized
    }

    /// Push grid samples for all grid points `<= sim_time` (a step
    /// function: points between events carry the equity of the last event).
    fn sample_equity(&mut self) {
        let step = self.cfg.return_interval_ms * 1_000_000;
        if self.next_equity_ns.is_none() {
            self.next_equity_ns = self
                .sim_time_ns
                .div_euclid(step)
                .checked_add(1)
                .and_then(|k| k.checked_mul(step));
        }
        while let Some(next) = self.next_equity_ns {
            if next > self.sim_time_ns {
                break;
            }
            let eq = self.equity_x2();
            self.equity_curve.push((next, eq));
            match next.checked_add(step) {
                Some(n) => self.next_equity_ns = Some(n),
                None => {
                    self.next_equity_ns = None; // grid exhausted; no more samples
                }
            }
        }
    }

    /// Assemble the report (also the final equity sample at the last event
    /// time, when the grid did not land exactly there).
    fn finish(mut self) -> Result<SimReport, SimError> {
        if let Some(e) = self.err {
            return Err(e);
        }
        if self.equity_curve.last().map(|(t, _)| *t) != Some(self.sim_time_ns) {
            let eq = self.equity_x2();
            self.equity_curve.push((self.sim_time_ns, eq));
        }
        let sharpe = sharpe_x1000(&self.equity_curve, self.cfg.return_interval_ms);
        Ok(SimReport {
            fills: self.fills,
            rejects: self.rejects,
            cancelled: self.cancelled,
            cancel_after_fill: self.cancel_after_fill,
            funding_events: self.funding_events,
            // x2 → x1: truncating division; documented in `SimReport`.
            realized_pnl_raw: self.acct.realized_x2 / 2,
            fees_total_raw: self.fees_total_raw,
            funding_total_raw: self.funding_total_raw,
            final_position_raw: self.acct.pos_raw,
            equity_curve: self.equity_curve,
            sharpe_x1000: sharpe,
        })
    }
}

/// Venue level qty at `(side, price_raw)` via binary search over the
/// best-first sorted side (bids descending, asks ascending); `None` when
/// the level is absent (qty 0 / not tracked).
#[must_use]
fn level_qty(book: &OrderBook, side: Side, price_raw: i64) -> Option<i64> {
    let s = match side {
        Side::Bid => book.bids(),
        Side::Ask => book.asks(),
    };
    let (mut lo, mut hi) = (0usize, s.len());
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let (p, q) = s.level(mid)?;
        if p == price_raw {
            return Some(q);
        }
        // Target better than probed price → target lies to the left.
        let target_is_better = match side {
            Side::Bid => price_raw > p,
            Side::Ask => price_raw < p,
        };
        if target_is_better {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    None
}
