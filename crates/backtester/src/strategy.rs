//! The strategy seam (`docs/truth_engine_design.md` §1.2).
//!
//! Look-ahead is impossible **structurally**: [`EventCtx`] carries only the
//! current event, the current book state, the current position, the current
//! open-order view, and the current sim time. There is no history buffer,
//! no future buffer, no peek API — a strategy cannot see anything the
//! simulator has not fed it yet (gate `lookahead_impossible` pins this by
//! exhaustively destructuring the context at compile time).
//!
//! `dyn Strategy` is allowed **in this crate only**: the backtester is an
//! offline tool, not the live hot path (`HTF_PLAN` III.1 forbids `dyn`
//! dispatch in `crates/live-runner`; the simulator's per-event work is
//! orders of magnitude above the dispatch cost, and criterion
//! `sim_replay_thousand` measures the real number).

use dte_core::book::{OrderBook, Side};
use dte_core::events::{Aggressor, BookUpdate, SnapshotKind};
use dte_core::fixed::{Price, Qty};

/// One strategy-visible stream event. This is the simulator's projection
/// of the wire format: book events (delta or Replace snapshot), trades
/// (with aggressor side), funding-rate samples and reference-price samples.
/// Control-plane wire markers (`Gap`, `Backpressure`) are **not** visible —
/// they carry no market data; the simulator skips them (documented in the
/// README).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SimEvent {
    /// Book change: `SnapshotKind::Replace` means "clear the book, then
    /// apply" (receiver semantics identical to `dte-replay`); any other
    /// kind applies on top of the current state. Updates are absolute
    /// `Set` (qty 0 = delete) or incremental `Add`.
    Book {
        /// Sim time: `ts_local` of the wire event.
        ts_local_ns: i64,
        /// Venue sequence (0 for seq-less kinds).
        seq: u64,
        /// Snapshot semantics of this batch.
        snapshot: SnapshotKind,
        /// The level updates, in stream order.
        updates: Vec<BookUpdate>,
    },
    /// Public trade.
    Trade {
        /// Sim time: `ts_local` of the wire event.
        ts_local_ns: i64,
        /// Sequence (0: trades carry no venue sequence on the wire).
        seq: u64,
        /// Execution price.
        price: Price,
        /// Executed quantity.
        qty: Qty,
        /// Aggressor side, when the venue marks it. `None` → the
        /// simulator depletes **no** queue (it cannot know which side was
        /// hit — documented honesty rule, see README).
        aggressor: Option<Aggressor>,
    },
    /// Funding-rate sample (1e-9 fixed). Becomes the rate applied at the
    /// next funding boundary ("last seen rate" rule).
    Funding {
        /// Sim time: `ts_local` of the wire event.
        ts_local_ns: i64,
        /// Sequence (0 on the wire).
        seq: u64,
        /// Funding rate in 1e-9 fixed units.
        rate_e9: i64,
    },
    /// Reference / mark / index price sample. Visible to strategies that
    /// use it; the simulator itself marks equity at the book mid.
    RefPrice {
        /// Sim time: `ts_local` of the wire event.
        ts_local_ns: i64,
        /// Sequence (0 on the wire).
        seq: u64,
        /// Mark price (raw fixed units).
        mark_raw: i64,
        /// Index price (raw fixed units).
        index_raw: i64,
    },
}

impl SimEvent {
    /// Sim time of this event (`ts_local_ns`).
    #[inline]
    #[must_use]
    pub const fn ts_local_ns(&self) -> i64 {
        match self {
            SimEvent::Book { ts_local_ns, .. }
            | SimEvent::Trade { ts_local_ns, .. }
            | SimEvent::Funding { ts_local_ns, .. }
            | SimEvent::RefPrice { ts_local_ns, .. } => *ts_local_ns,
        }
    }

    /// Venue sequence of this event (0 for seq-less kinds).
    #[inline]
    #[must_use]
    pub const fn seq(&self) -> u64 {
        match self {
            SimEvent::Book { seq, .. }
            | SimEvent::Trade { seq, .. }
            | SimEvent::Funding { seq, .. }
            | SimEvent::RefPrice { seq, .. } => *seq,
        }
    }
}

/// Read-only view of one resting order, as handed to the strategy. A
/// snapshot of the order state as of the current event (after all
/// materializations of this event).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct OpenOrderView {
    /// Simulator-assigned order id (also the cancel key).
    pub order_id: u64,
    /// Side of the book the order rests on.
    pub side: Side,
    /// Limit price (raw fixed units).
    pub price_raw: i64,
    /// Unfilled quantity (raw fixed units).
    pub remaining_qty_raw: i64,
    /// Estimated foreign queue ahead of this order (see the queue-model
    /// rules in the README — includes our own earlier orders at the same
    /// price).
    pub q_ahead: i64,
    /// Sim time (ns) at which the place action materialized.
    pub placed_at_ns: i64,
}

/// Everything a strategy may look at for one event. Exhaustive struct —
/// adding or removing a field is a **breaking change to the honesty gate**
/// (`lookahead_impossible` destructures all fields and will fail to
/// compile).
pub struct EventCtx<'a> {
    /// The event that triggered this call.
    pub event: &'a SimEvent,
    /// Current book state (after this event's updates were applied).
    pub book: &'a OrderBook,
    /// Our position (base coin, raw qty scale; signed: long > 0).
    pub position_raw: i64,
    /// Resting orders in placement order.
    pub open_orders: &'a [OpenOrderView],
    /// Monotone sim time in ns (== `event.ts_local_ns`).
    pub sim_time_ns: i64,
    /// The id the simulator will assign to the next `Action::PlaceLimit`
    /// this call returns (ids increment by 1 per place; a strategy can
    /// derive ids for multiple places: `n, n+1, ...`). Burned on rejects.
    pub next_order_id: u64,
}

/// What a strategy may do. Actions are **not applied immediately**: they
/// enter the DelayedActionQueue and materialize after the sampled latency
/// (`docs/truth_engine_design.md` §1.2 — the cancel-vs-fill race exists
/// exactly because of this).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Place a limit order. `price_raw > 0`, `qty_raw > 0` (violations are
    /// rejected with `RejectReason::Invalid`, never panic).
    PlaceLimit {
        /// Book side.
        side: Side,
        /// Limit price (raw fixed units).
        price_raw: i64,
        /// Quantity (raw fixed units).
        qty_raw: i64,
        /// Post-only: if the price would cross the book at materialization
        /// time (buy >= best ask / sell <= best bid), the order is
        /// rejected with `RejectReason::PostOnly`.
        post_only: bool,
    },
    /// Cancel one order by id. Ids unknown, already cancelled or already
    /// fully filled are handled per the cancel-state table in the README
    /// (`cancel_after_fill` counts cancels that lose the race).
    Cancel {
        /// Target order id.
        order_id: u64,
    },
    /// Cancel every resting order (counts as one materialized action for
    /// the rate limiter; each order removed increments `cancelled`).
    CancelAll,
}

/// The strategy trait — one method, called once per stream event in strict
/// stream order. Offline-tool exception: implemented as `dyn` in the
/// simulator loop (documented rationale in the module header).
pub trait Strategy {
    /// React to one event. Returned actions are enqueued with sampled
    /// latency and materialize at a later sim time. The return value must
    /// be deterministic given the ctx (same input → same actions), or the
    /// determinism contract of the whole simulator breaks.
    fn on_event(&mut self, ctx: &EventCtx<'_>) -> Vec<Action>;
}
