//! DelayedActionQueue (`docs/truth_engine_design.md` §1.2) — actions
//! returned by the strategy materialize only after the sampled latency,
//! which is what makes the cancel-vs-fill race real.

use dte_core::book::Side;

/// A queued action awaiting materialization.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PendingAction {
    /// Place a limit order; the id was assigned at enqueue time (so the
    /// strategy could learn it via `EventCtx::next_order_id`).
    Place {
        order_id: u64,
        side: Side,
        price_raw: i64,
        qty_raw: i64,
        post_only: bool,
    },
    /// Cancel one order.
    Cancel { order_id: u64 },
    /// Cancel all resting orders.
    CancelAll,
}

/// One queue entry. Ordering key: `(materialize_at_ns, counter)` — ties on
/// materialization time break FIFO by the global enqueue counter
/// (deterministic, Vec-based; no HashMap anywhere).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct QueueEntry {
    /// Sim time (ns) at which the action mutates simulator state.
    pub materialize_at_ns: i64,
    /// Global enqueue index (FIFO tie-break, also the latency sample key).
    pub counter: u64,
    /// The action.
    pub action: PendingAction,
    /// Set when a materialized `Cancel`/`CancelAll` arrives **before** this
    /// place materializes: the place then records the order as cancelled
    /// without it ever resting (venue never saw it live).
    pub cancelled_before_materialize: bool,
}

/// Vec-based priority queue kept sorted by the ordering key at insert
/// (binary-search insert; offline tool — the shift cost is irrelevant and
/// the ordering contract stays trivial to audit). The prefix
/// `materialize_at_ns <= sim_time` drains in exactly key order.
pub(crate) struct DelayedActionQueue {
    entries: Vec<QueueEntry>,
}

impl DelayedActionQueue {
    /// Empty queue.
    pub(crate) fn new() -> DelayedActionQueue {
        DelayedActionQueue {
            entries: Vec::new(),
        }
    }

    /// Insert one entry, keeping `(materialize_at_ns, counter)` order.
    /// Counters are globally increasing, so for equal times the insert
    /// lands **after** every earlier-counter entry — FIFO ties.
    pub(crate) fn push(&mut self, materialize_at_ns: i64, counter: u64, action: PendingAction) {
        let key = (materialize_at_ns, counter);
        let pos = self
            .entries
            .partition_point(|e| (e.materialize_at_ns, e.counter) < key);
        self.entries.insert(
            pos,
            QueueEntry {
                materialize_at_ns,
                counter,
                action,
                cancelled_before_materialize: false,
            },
        );
    }

    /// Materialization time of the earliest entry (`None` when empty).
    pub(crate) fn head_time(&self) -> Option<i64> {
        self.entries.first().map(|e| e.materialize_at_ns)
    }

    /// Remove and return the earliest entry (key order).
    pub(crate) fn pop_head(&mut self) -> Option<QueueEntry> {
        if self.entries.is_empty() {
            None
        } else {
            Some(self.entries.remove(0))
        }
    }

    /// Mark a not-yet-materialized place as pre-cancelled (a materialized
    /// cancel beat it). Only places enqueued **before** the cancel
    /// (`counter < before_counter`) are hit: the venue processes messages
    /// in arrival order — a cancel cannot remove an order that arrives
    /// after it (e.g. places returned by the same strategy call as the
    /// cancel). Ids are unique, so at most one entry matches.
    /// Returns whether a queued place was hit.
    pub(crate) fn pre_cancel_place(&mut self, order_id: u64, before_counter: u64) -> bool {
        let mut hit = false;
        for e in &mut self.entries {
            if e.counter < before_counter
                && matches!(e.action, PendingAction::Place { order_id: id, .. } if id == order_id)
            {
                e.cancelled_before_materialize = true;
                hit = true;
            }
        }
        hit
    }

    /// Mark every queued place enqueued before this `CancelAll`
    /// pre-cancelled (same arrival-order rule).
    pub(crate) fn pre_cancel_all_places(&mut self, before_counter: u64) {
        for e in &mut self.entries {
            if e.counter < before_counter && matches!(e.action, PendingAction::Place { .. }) {
                e.cancelled_before_materialize = true;
            }
        }
    }
}
