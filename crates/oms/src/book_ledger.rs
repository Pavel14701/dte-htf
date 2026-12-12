//! The order ledger — authoritative local view of every order we sent.
//!
//! * **Monotone ids**: `order_id` starts at 1 and increments by 1 per
//!   accepted place; the ledger is the id authority.
//! * **Idempotency**: the `clOrdId → order_id` index guarantees no two
//!   orders share a `clOrdId` («нет двух активных с одним clOrdId»); a
//!   duplicate place is [`OmsError::DuplicateClOrdId`] and is *counted*.
//! * **Linear transitions**: see [`crate::order`] for the full table;
//!   anything off-table is [`OmsError::InvalidTransition`] and is counted.
//! * **Race glue**: a fill on a `PendingCancel` order wins («cancel
//!   отправлен → fill → cancel ack»); the trailing cancel ack then
//!   returns [`OmsError::AlreadyFilled`] — counted, never fatal, and the
//!   position never moves through it.
//! * **Checked accumulation before mutation**: an overfill is rejected
//!   with state fully intact (same discipline as `dte-core` book apply).
//! * **Determinism**: `BTreeMap` only; every iteration is ascending
//!   `order_id`. No `HashMap`, no floats, no `unsafe`.
//! * **Bounded retention**: [`OrderLedger::total_open`] is an incremental
//!   O(1) counter (kept exact at every transition and re-checked by
//!   [`OrderLedger::check_invariants`]); [`OrderLedger::gc`] evicts old
//!   terminal orders — with their index entries — so long runs do not
//!   grow without bound. Open orders are never evicted.
//!
//! Counters ([`LedgerStats`]) make race outcomes observable without
//! treating them as failures — «cancel after fill counts, not errors».

use std::collections::BTreeMap;

use crate::error::OmsError;
use crate::order::{Order, OrderStatus};

/// Monotone counters for everything the ledger did — including the race
/// outcomes that are *not* caller errors. `Copy` snapshot via
/// [`OrderLedger::stats`].
#[derive(Copy, Clone, PartialEq, Eq, Debug, Default)]
pub struct LedgerStats {
    /// Accepted places.
    pub placed: u64,
    /// Successful `PendingNew → New` acks.
    pub acks: u64,
    /// Successful partial-fill applications (`on_partial_fill`).
    pub partial_fills: u64,
    /// Successful `on_fill` completions (remaining qty filled at once).
    pub fills: u64,
    /// Successful `on_cancel` applications (requests and acks together).
    pub cancels: u64,
    /// Successful rejections.
    pub rejects: u64,
    /// Places rejected with [`OmsError::DuplicateClOrdId`].
    pub duplicate_clordid: u64,
    /// Race outcomes returning [`OmsError::AlreadyFilled`] (a cancel or
    /// duplicate terminal fill that lost against a fill).
    pub already_filled: u64,
    /// Race/protocol outcomes returning [`OmsError::InvalidTransition`].
    pub invalid_transitions: u64,
}

impl LedgerStats {
    /// Every accepted place plus every counted duplicate attempt — a
    /// send-retry storm must show up here and nowhere else.
    #[inline]
    pub fn accepted_or_duplicate_places(&self) -> u64 {
        self.placed + self.duplicate_clordid
    }
}

/// Authoritative local order ledger. See the module docs for the rules.
#[derive(Clone, Debug)]
pub struct OrderLedger {
    /// All orders by internal id (ascending iteration = determinism).
    orders: BTreeMap<u64, Order>,
    /// `clOrdId → order_id` — the idempotency index.
    clordid_index: BTreeMap<String, u64>,
    /// Rejection reason per rejected order (kept for post-mortems).
    reject_reasons: BTreeMap<u64, String>,
    /// Next internal id to hand out (ids start at 1; 0 = unassigned).
    next_order_id: u64,
    /// Incremental count of open (non-terminal) orders — `total_open()`
    /// is O(1). Maintained at every status transition and re-checked
    /// against the scan by [`OrderLedger::check_invariants`].
    open_count: usize,
    /// Counters.
    stats: LedgerStats,
}

impl OrderLedger {
    /// Empty ledger; the first placed order gets `order_id == 1`.
    pub fn new() -> OrderLedger {
        OrderLedger {
            orders: BTreeMap::new(),
            clordid_index: BTreeMap::new(),
            reject_reasons: BTreeMap::new(),
            next_order_id: 1,
            open_count: 0,
            stats: LedgerStats::default(),
        }
    }

    /// Number of tracked orders (open + terminal).
    #[inline]
    pub fn len(&self) -> usize {
        self.orders.len()
    }

    /// Whether nothing was ever accepted.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.orders.is_empty()
    }

    /// Snapshot of the counters.
    #[inline]
    pub const fn stats(&self) -> LedgerStats {
        self.stats
    }

    /// Order by internal id, if tracked.
    #[inline]
    pub fn get(&self, order_id: u64) -> Option<&Order> {
        self.orders.get(&order_id)
    }

    /// Order by `clOrdId` (idempotency lookup), if tracked.
    #[inline]
    pub fn find_by_clordid(&self, client_order_id: &str) -> Option<&Order> {
        self.clordid_index
            .get(client_order_id)
            .and_then(|id| self.orders.get(id))
    }

    /// Internal id behind a `clOrdId`, if tracked.
    #[inline]
    pub fn id_by_clordid(&self, client_order_id: &str) -> Option<u64> {
        self.clordid_index.get(client_order_id).copied()
    }

    /// Stored rejection reason for a rejected order, if any.
    #[inline]
    pub fn reject_reason(&self, order_id: u64) -> Option<&str> {
        self.reject_reasons.get(&order_id).map(String::as_str)
    }

    /// Deterministic iteration over all orders (ascending `order_id`).
    pub fn iter(&self) -> impl Iterator<Item = &Order> {
        self.orders.values()
    }

    /// All open (non-terminal) orders, ascending `order_id`.
    pub fn open_orders(&self) -> Vec<&Order> {
        self.orders
            .values()
            .filter(|o| o.status.is_open())
            .collect()
    }

    /// Count of open (non-terminal) orders. **Cancel-all gate**: this is
    /// «≠ 0, пока не подтверждено» — `PendingCancel` still counts until
    /// the venue confirms `Cancelled`.
    ///
    /// O(1): an incremental counter maintained at every transition (and
    /// verified against the scan by [`OrderLedger::check_invariants`] and
    /// the property gate) — long-run safe to poll per event.
    #[inline]
    pub const fn total_open(&self) -> usize {
        self.open_count
    }

    /// Internal id the **next** accepted [`OrderLedger::place`] will hand
    /// out (monotone from 1; never recycled — [`OrderLedger::gc`] frees
    /// records but not ids). This is the seam the runner publishes to a
    /// strategy as "the id the next place will receive"
    /// (`dte-backtester::EventCtx::next_order_id`): a strategy can derive
    /// ids for several places as `n, n+1, …`; ids are burned on rejects.
    #[inline]
    pub const fn next_order_id(&self) -> u64 {
        self.next_order_id
    }

    /// Bounded retention (review R2.1): evict **terminal** orders created
    /// before `cutoff_ns`, together with their `clOrdId` index entries and
    /// stored reject reasons. Returns the number of evicted orders.
    ///
    /// * Open orders are **never** evicted — the cancel-all gate and
    ///   reconciliation need them, however old they are.
    /// * The cutoff is measured against [`Order::created_at_ns`] — the
    ///   only monotone local timestamp the ledger records — so callers
    ///   typically pass `now − retain_window`: an order is retained while
    ///   `created_at_ns ≥ now − window`. A window must therefore exceed
    ///   the worst-case order residence for "recently terminal" to mean
    ///   what it says.
    /// * Ids are never recycled: `next_order_id()` is untouched.
    ///
    /// # Idempotency-window tradeoff (documented, deliberate)
    /// Evicting an order frees its `clOrdId`: a later send that reuses the
    /// evicted id is re-accepted as a *new* order — the ledger no longer
    /// remembers it (see also [`crate::IdempotencyGuard::gc`], which must
    /// run with the same cutoff). This is the standard retention tradeoff:
    /// the venue enforces `orderLinkId` uniqueness for its own live
    /// orders, so a duplicate is still refused by the venue. Keep the
    /// window comfortably above the send-retry horizon plus the
    /// reconciliation period. GC is an explicit offline maintenance step —
    /// call it from periodic maintenance, never mid-flight between an
    /// event and its ack.
    pub fn gc(&mut self, cutoff_ns: i64) -> usize {
        let doomed: Vec<u64> = self
            .orders
            .values()
            .filter(|o| o.status.is_terminal() && o.created_at_ns < cutoff_ns)
            .map(|o| o.order_id)
            .collect();
        for id in &doomed {
            if let Some(o) = self.orders.remove(id) {
                self.clordid_index.remove(&o.client_order_id);
                self.reject_reasons.remove(id);
            }
        }
        doomed.len()
    }

    /// Structural invariants (hold for **any** event sequence, hostile
    /// included): fill bounds, per-status fill consistency, index
    /// integrity, monotone ids. The proptest gate calls this after every
    /// operation.
    pub fn check_invariants(&self) -> Result<(), &'static str> {
        if self.next_order_id == 0 {
            return Err("next_order_id must stay > 0 (0 = unassigned)");
        }
        for (id, o) in &self.orders {
            if *id == 0 || *id >= self.next_order_id {
                return Err("order id outside the assigned monotone range");
            }
            if o.order_id != *id {
                return Err("keyed id differs from record id");
            }
            if o.client_order_id.is_empty() {
                return Err("empty clOrdId in ledger");
            }
            if o.qty_raw <= 0 || o.price_raw <= 0 {
                return Err("non-positive price/qty in ledger");
            }
            if o.filled_qty_raw < 0 || o.filled_qty_raw > o.qty_raw {
                return Err("filled qty out of bounds");
            }
            match o.status {
                OrderStatus::PendingNew | OrderStatus::New => {
                    if o.filled_qty_raw != 0 {
                        return Err("fill landed without PartialFill transition");
                    }
                }
                OrderStatus::PartialFill => {
                    if o.filled_qty_raw == 0 || o.remaining_qty_raw() == 0 {
                        return Err("PartialFill with empty or full fill");
                    }
                }
                OrderStatus::Filled => {
                    if o.remaining_qty_raw() != 0 {
                        return Err("Filled with remaining qty");
                    }
                }
                OrderStatus::PendingCancel | OrderStatus::Cancelled => {
                    if o.remaining_qty_raw() == 0 {
                        return Err("cancel confirmed on a fully filled order");
                    }
                }
                OrderStatus::Rejected => {
                    if !self.reject_reasons.contains_key(id) {
                        return Err("rejected order without stored reason");
                    }
                }
            }
        }
        if self.orders.len() != self.clordid_index.len() {
            return Err("clOrdId index size differs from order set");
        }
        if self.open_count != self.orders.values().filter(|o| o.status.is_open()).count() {
            return Err("incremental open-order counter diverged from the scan");
        }
        for (clordid, id) in &self.clordid_index {
            match self.orders.get(id) {
                None => return Err("clOrdId index points nowhere"),
                Some(o) => {
                    if o.client_order_id != *clordid {
                        return Err("clOrdId index points at a foreign order");
                    }
                }
            }
        }
        Ok(())
    }

    /// Place a fresh order. Validates shape (`clOrdId` non-empty, price >
    /// 0, qty > 0, zero pre-filled, `PendingNew` entry status), enforces
    /// `clOrdId` uniqueness, assigns the next monotone `order_id`
    /// (overwriting whatever the record carried) and indexes the order.
    ///
    /// The returned id is the only handle venue acks/fills/cancels need;
    /// the `clOrdId` stays the idempotency key end to end.
    pub fn place(&mut self, mut order: Order) -> Result<u64, OmsError> {
        if order.client_order_id.is_empty() {
            return Err(OmsError::InvalidOrder("client_order_id must be non-empty"));
        }
        if order.price_raw <= 0 {
            return Err(OmsError::InvalidOrder("price must be > 0"));
        }
        if order.qty_raw <= 0 {
            return Err(OmsError::InvalidOrder("qty must be > 0"));
        }
        if order.filled_qty_raw != 0 {
            return Err(OmsError::InvalidOrder("a placed order starts unfilled"));
        }
        if order.status != OrderStatus::PendingNew {
            return Err(OmsError::InvalidOrder(
                "placed orders must enter as PendingNew",
            ));
        }
        if self.clordid_index.contains_key(&order.client_order_id) {
            self.stats.duplicate_clordid += 1;
            return Err(OmsError::DuplicateClOrdId);
        }
        let id = self.next_order_id;
        self.next_order_id = id
            .checked_add(1)
            .ok_or(OmsError::InvalidOrder("order id space exhausted"))?;
        order.order_id = id;
        self.clordid_index.insert(order.client_order_id.clone(), id);
        self.orders.insert(id, order);
        self.stats.placed += 1;
        self.open_count += 1; // a placed order starts PendingNew (open)
        Ok(id)
    }

    /// Venue ack: `PendingNew → New`.
    pub fn on_ack(&mut self, order_id: u64) -> Result<(), OmsError> {
        let from = self.status_of(order_id)?;
        if from != OrderStatus::PendingNew {
            return Err(self.invalid(from, "ack"));
        }
        let o = self.orders.get_mut(&order_id).expect("checked above");
        o.status = OrderStatus::New;
        self.stats.acks += 1;
        Ok(())
    }

    /// One fill event of `qty_raw`. Accumulates `filled_qty`; when it
    /// reaches `qty`, the order closes as `Filled` (a full fill observed
    /// as a single event is still "sum of fills" — one summand).
    ///
    /// Legal from `New`, `PartialFill` and `PendingCancel` (the fill
    /// wins the cancel race), **and from `PendingNew`**: on crypto
    /// venues the private-WS fill for an aggressive order can arrive
    /// before (or without) the `New` ack — venue event ordering is not
    /// ack-first (review R2.2). The position is still the sum of fills,
    /// and cancel-after-fill holds through this edge; a *late* ack on the
    /// now-partially-filled order is the loud anomaly
    /// ([`OmsError::InvalidTransition`]). A fill on a terminal order is
    /// [`OmsError::InvalidTransition`] (or the counted
    /// [`OmsError::AlreadyFilled`] for duplicate terminal fills). A fill
    /// past the remaining qty is [`OmsError::Overfill`] — nothing
    /// mutates.
    pub fn on_partial_fill(&mut self, order_id: u64, qty_raw: i64) -> Result<(), OmsError> {
        let from = self.status_of(order_id)?;
        if qty_raw <= 0 {
            return Err(OmsError::InvalidOrder("fill qty must be > 0"));
        }
        match from {
            OrderStatus::PendingNew
            | OrderStatus::New
            | OrderStatus::PartialFill
            | OrderStatus::PendingCancel => {}
            OrderStatus::Filled => return Err(self.already_filled()),
            _ => return Err(self.invalid(from, "fill")),
        }
        let o = self.orders.get_mut(&order_id).expect("checked above");
        // Checked accumulation BEFORE mutation — state stays intact on error.
        let filled = o
            .filled_qty_raw
            .checked_add(qty_raw)
            .ok_or(OmsError::Overfill {
                filled: o.filled_qty_raw,
                requested: qty_raw,
                remaining: o.remaining_qty_raw(),
            })?;
        if filled > o.qty_raw {
            return Err(OmsError::Overfill {
                filled: o.filled_qty_raw,
                requested: qty_raw,
                remaining: o.remaining_qty_raw(),
            });
        }
        o.filled_qty_raw = filled;
        o.status = if filled == o.qty_raw {
            self.open_count -= 1; // every legal source status is open
            OrderStatus::Filled
        } else {
            OrderStatus::PartialFill
        };
        self.stats.partial_fills += 1;
        Ok(())
    }

    /// Complete the remaining quantity at once (`PartialFill → Filled`).
    ///
    /// Illegal from `New`/`PendingNew` — there is no `New → Filled`
    /// shortcut; a full fill is observed as a fill event via
    /// [`OrderLedger::on_partial_fill`]. From `PendingCancel` the fill
    /// wins the race. From `Filled` this is a duplicate terminal fill:
    /// [`OmsError::AlreadyFilled`], counted.
    pub fn on_fill(&mut self, order_id: u64) -> Result<(), OmsError> {
        let from = self.status_of(order_id)?;
        match from {
            OrderStatus::PartialFill | OrderStatus::PendingCancel => {}
            OrderStatus::Filled => return Err(self.already_filled()),
            _ => return Err(self.invalid(from, "fill")),
        }
        let o = self.orders.get_mut(&order_id).expect("checked above");
        o.filled_qty_raw = o.qty_raw;
        o.status = OrderStatus::Filled;
        self.open_count -= 1; // PartialFill/PendingCancel were open
        self.stats.fills += 1;
        Ok(())
    }

    /// Cancel event. Two-phase glue:
    ///
    /// * `New` / `PartialFill` → `PendingCancel` (request recorded; the
    ///   order stays open — «cancel-all ≠ 0, пока не подтверждено»);
    /// * `PendingCancel` → `Cancelled` (venue ack);
    /// * `PendingNew` → `Cancelled` (the cancel beat the ack);
    /// * `Filled` → [`OmsError::AlreadyFilled`] — **counted, not an
    ///   error in practice**: the fill stands, the position is correct.
    pub fn on_cancel(&mut self, order_id: u64) -> Result<(), OmsError> {
        let from = self.status_of(order_id)?;
        let to = match from {
            OrderStatus::New | OrderStatus::PartialFill => OrderStatus::PendingCancel,
            OrderStatus::PendingCancel | OrderStatus::PendingNew => OrderStatus::Cancelled,
            OrderStatus::Filled => return Err(self.already_filled()),
            _ => return Err(self.invalid(from, "cancel")),
        };
        let o = self.orders.get_mut(&order_id).expect("checked above");
        o.status = to;
        if to == OrderStatus::Cancelled {
            self.open_count -= 1; // PendingNew/PendingCancel were open
        }
        self.stats.cancels += 1;
        Ok(())
    }

    /// Venue reject. Legal from every **active** state — pre-trade
    /// (`PendingNew`) and post-trade (margin etc. after ack,
    /// `HTF_PLAN` III.2). A terminal order cannot be rejected (nothing is
    /// working anymore) — that is [`OmsError::InvalidTransition`].
    /// `reason` is stored verbatim for post-mortems.
    pub fn on_reject(&mut self, order_id: u64, reason: &str) -> Result<(), OmsError> {
        let from = self.status_of(order_id)?;
        if from.is_terminal() {
            return Err(self.invalid(from, "reject"));
        }
        let o = self.orders.get_mut(&order_id).expect("checked above");
        o.status = OrderStatus::Rejected;
        self.open_count -= 1; // every legal source status is open
        self.reject_reasons.insert(order_id, reason.to_string());
        self.stats.rejects += 1;
        Ok(())
    }

    /// Read status without holding the borrow (returns `UnknownOrder` for
    /// untracked ids).
    fn status_of(&self, order_id: u64) -> Result<OrderStatus, OmsError> {
        self.orders
            .get(&order_id)
            .map(|o| o.status)
            .ok_or(OmsError::UnknownOrder)
    }

    /// Counted `InvalidTransition` error constructor.
    fn invalid(&mut self, from: OrderStatus, op: &'static str) -> OmsError {
        self.stats.invalid_transitions += 1;
        OmsError::InvalidTransition { from, op }
    }

    /// Counted `AlreadyFilled` error constructor.
    fn already_filled(&mut self) -> OmsError {
        self.stats.already_filled += 1;
        OmsError::AlreadyFilled
    }
}

impl Default for OrderLedger {
    fn default() -> Self {
        OrderLedger::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dte_core::book::Side;

    const PRICE: i64 = 47_684_500; // 4768.45 @ 1e-4
    const QTY: i64 = 1_000; // 0.001 @ 1e-6

    fn ledger_with_ack() -> (OrderLedger, u64) {
        let mut led = OrderLedger::new();
        let id = led
            .place(Order::new("lifecycle-1", Side::Bid, PRICE, QTY, 1))
            .expect("place");
        led.on_ack(id).expect("ack");
        (led, id)
    }

    // 1. place → `PendingNew`, ack → `New`.
    #[test]
    fn place_and_ack_lifecycle() {
        let mut led = OrderLedger::new();
        assert!(led.is_empty());
        let id = led
            .place(Order::new("ord-1", Side::Bid, PRICE, QTY, 7))
            .expect("place");
        assert_eq!(id, 1, "ids start at 1 and are monotone");
        let o = led.get(id).expect("tracked");
        assert_eq!(o.status, OrderStatus::PendingNew);
        assert_eq!(o.client_order_id, "ord-1");
        assert_eq!(o.filled_qty_raw, 0);
        assert_eq!(led.total_open(), 1);
        assert_eq!(led.find_by_clordid("ord-1").map(|o| o.order_id), Some(id));
        led.on_ack(id).expect("ack");
        assert_eq!(led.get(id).unwrap().status, OrderStatus::New);
        let st = led.stats();
        assert_eq!((st.placed, st.acks), (1, 1));
        // second place gets the next id even after the ack
        let id2 = led
            .place(Order::new("ord-2", Side::Ask, PRICE, QTY, 8))
            .expect("place");
        assert_eq!(id2, 2);
        assert_eq!(led.total_open(), 2);
    }

    // 2. Two partial fills accumulate; the order stays open at `PartialFill`.
    #[test]
    fn partial_fill_accumulates() {
        let (mut led, id) = ledger_with_ack();
        led.on_partial_fill(id, 400).expect("fill 1");
        assert_eq!(led.get(id).unwrap().status, OrderStatus::PartialFill);
        led.on_partial_fill(id, 300).expect("fill 2");
        let o = led.get(id).unwrap();
        assert_eq!(o.status, OrderStatus::PartialFill);
        assert_eq!(o.filled_qty_raw, 700);
        assert_eq!(o.remaining_qty_raw(), 300);
        assert_eq!(led.total_open(), 1, "partial fills keep the order open");
        assert_eq!(led.stats().partial_fills, 2);
    }

    // 3. Accumulating to `qty` closes the order as `Filled`; `on_fill`
    // completes the remainder after a partial. No `New → Filled` shortcut.
    #[test]
    fn full_fill_transitions_to_filled() {
        // route A: partials accumulate to exactly qty
        let (mut led, id) = ledger_with_ack();
        led.on_partial_fill(id, 400).unwrap();
        led.on_partial_fill(id, 600).unwrap();
        let o = led.get(id).unwrap();
        assert_eq!(o.status, OrderStatus::Filled);
        assert_eq!(o.filled_qty_raw, QTY);
        assert_eq!(o.remaining_qty_raw(), 0);
        assert_eq!(led.total_open(), 0);

        // route B: partial then on_fill completes the rest
        let (mut led, id) = ledger_with_ack();
        led.on_partial_fill(id, 100).unwrap();
        led.on_fill(id).unwrap();
        let o = led.get(id).unwrap();
        assert_eq!(o.status, OrderStatus::Filled);
        assert_eq!(o.filled_qty_raw, QTY);
        assert_eq!(led.stats().fills, 1);
        assert_eq!(led.total_open(), 0);

        // route C is illegal: on_fill straight from New
        let (mut led, id) = ledger_with_ack();
        assert!(matches!(
            led.on_fill(id),
            Err(OmsError::InvalidTransition {
                from: OrderStatus::New,
                op: "fill"
            })
        ));
        assert_eq!(led.get(id).unwrap().status, OrderStatus::New);
    }

    // 4. Cancel after a partial: `New → PartialFill → PendingCancel →
    // Cancelled`, the partial `filled_qty` is preserved.
    #[test]
    fn cancel_after_partial() {
        let (mut led, id) = ledger_with_ack();
        led.on_partial_fill(id, 400).unwrap();
        led.on_cancel(id).expect("cancel request");
        assert_eq!(led.get(id).unwrap().status, OrderStatus::PendingCancel);
        assert_eq!(
            led.total_open(),
            1,
            "cancel-all gate: PendingCancel still open"
        );
        led.on_cancel(id).expect("cancel ack");
        let o = led.get(id).unwrap();
        assert_eq!(o.status, OrderStatus::Cancelled);
        assert_eq!(o.filled_qty_raw, 400, "partial fill survives the cancel");
        assert_eq!(o.remaining_qty_raw(), 600);
        assert!(o.status.is_terminal());
        assert_eq!(led.total_open(), 0);
        assert_eq!(led.stats().cancels, 2);
    }

    // 5. Cancel on a `Filled` order → `AlreadyFilled`, counted, never
    // fatal; the position does not move.
    #[test]
    fn cancel_after_fill_counts_not_errors() {
        let (mut led, id) = ledger_with_ack();
        led.on_partial_fill(id, QTY).unwrap();
        assert_eq!(led.get(id).unwrap().status, OrderStatus::Filled);
        let position_before = led.get(id).unwrap().filled_qty_raw;
        assert_eq!(led.on_cancel(id), Err(OmsError::AlreadyFilled));
        let st = led.stats();
        assert_eq!(st.already_filled, 1, "the lost cancel is counted");
        assert_eq!(st.cancels, 0, "a lost cancel is NOT a cancel");
        let o = led.get(id).unwrap();
        assert_eq!(o.status, OrderStatus::Filled, "order untouched");
        assert_eq!(o.filled_qty_raw, position_before, "position unchanged");
        // a second lost cancel counts again
        assert_eq!(led.on_cancel(id), Err(OmsError::AlreadyFilled));
        assert_eq!(led.stats().already_filled, 2);
    }

    // 6. Same `clOrdId` twice → `DuplicateClOrdId`; the first order is
    // untouched and no second order exists.
    #[test]
    fn duplicate_clordid_rejected() {
        let mut led = OrderLedger::new();
        let id = led
            .place(Order::new("dup-1", Side::Bid, PRICE, QTY, 1))
            .expect("first place");
        assert_eq!(
            led.place(Order::new("dup-1", Side::Ask, PRICE + 100, 500, 2)),
            Err(OmsError::DuplicateClOrdId)
        );
        assert_eq!(led.stats().duplicate_clordid, 1);
        assert_eq!(led.len(), 1, "no phantom order");
        assert_eq!(
            led.stats().accepted_or_duplicate_places(),
            2,
            "both attempts are accounted for"
        );
        let o = led.get(id).unwrap();
        assert_eq!(o.side, Side::Bid, "original order untouched");
        assert_eq!(o.price_raw, PRICE);
        assert_eq!(o.status, OrderStatus::PendingNew);
    }

    // 8. Off-table transitions → `InvalidTransition`, counted, state kept.
    #[test]
    fn invalid_transition_rejected() {
        let (mut led, id) = ledger_with_ack();
        led.on_cancel(id).unwrap();
        led.on_cancel(id).unwrap(); // PendingCancel → Cancelled
                                    // the task's canonical case: Cancelled → New must not happen
        assert_eq!(
            led.on_ack(id),
            Err(OmsError::InvalidTransition {
                from: OrderStatus::Cancelled,
                op: "ack"
            })
        );
        assert_eq!(led.stats().invalid_transitions, 1);
        // fills and rejects on terminal orders are equally loud
        assert!(matches!(
            led.on_partial_fill(id, 100),
            Err(OmsError::InvalidTransition {
                from: OrderStatus::Cancelled,
                ..
            })
        ));
        assert!(matches!(
            led.on_reject(id, "margin"),
            Err(OmsError::InvalidTransition {
                from: OrderStatus::Cancelled,
                ..
            })
        ));
        // second ack on an already-acked order
        let (mut led2, id2) = ledger_with_ack();
        assert_eq!(
            led2.on_ack(id2),
            Err(OmsError::InvalidTransition {
                from: OrderStatus::New,
                op: "ack"
            })
        );
        assert_eq!(led2.stats().invalid_transitions, 1);
        // state survived all of it
        assert_eq!(led.get(id).unwrap().status, OrderStatus::Cancelled);
        led.check_invariants().expect("invariants hold");
    }

    // Extra: an overfill is rejected before mutation — state intact.
    #[test]
    fn overfill_rejected_state_intact() {
        let (mut led, id) = ledger_with_ack();
        led.on_partial_fill(id, 400).unwrap();
        assert_eq!(
            led.on_partial_fill(id, 700),
            Err(OmsError::Overfill {
                filled: 400,
                requested: 700,
                remaining: 600
            })
        );
        let o = led.get(id).unwrap();
        assert_eq!(o.status, OrderStatus::PartialFill);
        assert_eq!(o.filled_qty_raw, 400);
        led.check_invariants().unwrap();
        // zero/negative fill quantities are caller bugs, not venue events
        assert_eq!(
            led.on_partial_fill(id, 0),
            Err(OmsError::InvalidOrder("fill qty must be > 0"))
        );
        assert_eq!(
            led.on_partial_fill(id, -1),
            Err(OmsError::InvalidOrder("fill qty must be > 0"))
        );
        assert_eq!(led.get(id).unwrap().filled_qty_raw, 400);
    }

    // Extra: HTF_PLAN III.2 race — cancel sent → fill → cancel ack.
    // The fill wins, the trailing ack loses as `AlreadyFilled`.
    #[test]
    fn cancel_fill_race_glues_correctly() {
        let (mut led, id) = ledger_with_ack();
        led.on_cancel(id).expect("cancel sent (PendingCancel)");
        assert_eq!(led.total_open(), 1, "PendingCancel still counts as open");
        led.on_partial_fill(id, 250)
            .expect("fill beats the in-flight cancel");
        assert_eq!(led.get(id).unwrap().status, OrderStatus::PartialFill);
        assert_eq!(led.total_open(), 1);
        led.on_partial_fill(id, QTY - 250).expect("fill completes");
        assert_eq!(led.get(id).unwrap().status, OrderStatus::Filled);
        assert_eq!(led.total_open(), 0, "Filled left the open set");
        // the cancel ack arrives late: lost the race — counted, position intact
        assert_eq!(led.on_cancel(id), Err(OmsError::AlreadyFilled));
        assert_eq!(led.stats().already_filled, 1);
        assert_eq!(led.get(id).unwrap().filled_qty_raw, QTY);
        led.check_invariants().unwrap();
    }

    // Extra: post-trade reject after ack (margin, HTF_PLAN III.2) and
    // the reject vocabulary.
    #[test]
    fn reject_paths_active_states_only() {
        let (mut led, id) = ledger_with_ack();
        led.on_partial_fill(id, 100).unwrap();
        led.on_reject(id, "margin check failed")
            .expect("post-trade reject");
        let o = led.get(id).unwrap();
        assert_eq!(o.status, OrderStatus::Rejected);
        assert_eq!(o.filled_qty_raw, 100, "fills before the reject stand");
        assert_eq!(led.reject_reason(id), Some("margin check failed"));
        assert_eq!(led.total_open(), 0);
        // pre-trade reject from PendingNew
        let mut led2 = OrderLedger::new();
        let id2 = led2
            .place(Order::new("rej-2", Side::Ask, PRICE, QTY, 1))
            .unwrap();
        led2.on_reject(id2, "insufficient balance").unwrap();
        assert_eq!(led2.get(id2).unwrap().status, OrderStatus::Rejected);
        assert_eq!(led2.reject_reason(id2), Some("insufficient balance"));
        // reject on terminal is invalid
        assert!(matches!(
            led.on_reject(id, "again"),
            Err(OmsError::InvalidTransition {
                from: OrderStatus::Rejected,
                ..
            })
        ));
        led.check_invariants().unwrap();
    }

    // Extra: shape validation before any mutation; unknown ids everywhere.
    #[test]
    fn place_rejects_invalid_orders_and_unknown_ids() {
        let mut led = OrderLedger::new();
        assert_eq!(
            led.place(Order::new("", Side::Bid, PRICE, QTY, 1)),
            Err(OmsError::InvalidOrder("client_order_id must be non-empty"))
        );
        assert_eq!(
            led.place(Order::new("p", Side::Bid, 0, QTY, 1)),
            Err(OmsError::InvalidOrder("price must be > 0"))
        );
        assert_eq!(
            led.place(Order::new("p", Side::Bid, PRICE, -1, 1)),
            Err(OmsError::InvalidOrder("qty must be > 0"))
        );
        let mut prefilled = Order::new("p", Side::Bid, PRICE, QTY, 1);
        prefilled.filled_qty_raw = 1;
        assert_eq!(
            led.place(prefilled),
            Err(OmsError::InvalidOrder("a placed order starts unfilled"))
        );
        let mut acked = Order::new("p", Side::Bid, PRICE, QTY, 1);
        acked.status = OrderStatus::New;
        assert_eq!(
            led.place(acked),
            Err(OmsError::InvalidOrder(
                "placed orders must enter as PendingNew"
            ))
        );
        assert!(led.is_empty(), "nothing mutated on validation failure");
        // unknown ids on every event type
        assert_eq!(led.on_ack(9), Err(OmsError::UnknownOrder));
        assert_eq!(led.on_partial_fill(9, 1), Err(OmsError::UnknownOrder));
        assert_eq!(led.on_fill(9), Err(OmsError::UnknownOrder));
        assert_eq!(led.on_cancel(9), Err(OmsError::UnknownOrder));
        assert_eq!(led.on_reject(9, "x"), Err(OmsError::UnknownOrder));
        assert_eq!(led.get(9), None);
        assert_eq!(led.id_by_clordid("nope"), None);
        assert_eq!(led.find_by_clordid("nope"), None);
    }

    // Extra: the invariant checker catches hand-corrupted records
    // (unit tests see private fields).
    #[test]
    fn check_invariants_catches_corruption() {
        let (led, _id) = ledger_with_ack();
        led.check_invariants().expect("healthy ledger");
        // counters are snapshots, not structure — mutating them must not
        // trip the structural checker
        let mut corrupt = led.clone();
        corrupt.stats.placed = 99;
        corrupt
            .check_invariants()
            .expect("stats are not structural");
        // a ghost index entry pointing at a foreign clOrdId
        let mut bad = led.clone();
        bad.clordid_index.insert("ghost".to_string(), 1);
        assert!(bad.check_invariants().is_err());
        // an id outside the assigned monotone range
        let mut bad2 = led.clone();
        bad2.next_order_id = 1;
        assert!(bad2.check_invariants().is_err());
        // a drifted incremental open-order counter
        let mut bad3 = led.clone();
        bad3.open_count += 1;
        assert!(bad3.check_invariants().is_err());
    }

    // R2.2: crypto-venue ordering — a WS fill for an aggressive order can
    // arrive before (or without) the `New` ack, so `PendingNew →
    // PartialFill/Filled` must be accepted. Everything else stays linear:
    // position = sum of fills and cancel-after-fill still hold through the
    // new edge, a late ack is a loud anomaly, and the `on_fill` no-
    // shortcut rule is unchanged.
    #[test]
    fn fill_before_ack_venue_ordering() {
        let mut led = OrderLedger::new();
        let id = led
            .place(Order::new("fba-1", Side::Bid, PRICE, QTY, 1))
            .expect("place");
        led.on_partial_fill(id, 400)
            .expect("fill before the ack must be accepted (venue ordering)");
        let o = led.get(id).unwrap();
        assert_eq!(o.status, OrderStatus::PartialFill);
        assert_eq!(o.filled_qty_raw, 400);
        assert_eq!(led.total_open(), 1);
        led.check_invariants().unwrap();
        // a late ack cannot rewind a partially filled order: loud anomaly
        assert!(matches!(
            led.on_ack(id),
            Err(OmsError::InvalidTransition {
                from: OrderStatus::PartialFill,
                op: "ack"
            })
        ));
        // cancel-after-fill through the new edge: pre-ack fill → cancel
        // request → ack; the partial fill is preserved
        led.on_cancel(id).expect("cancel request");
        assert_eq!(led.get(id).unwrap().status, OrderStatus::PendingCancel);
        assert_eq!(led.total_open(), 1, "PendingCancel still open");
        led.on_cancel(id).expect("cancel ack");
        let o = led.get(id).unwrap();
        assert_eq!(o.status, OrderStatus::Cancelled);
        assert_eq!(o.filled_qty_raw, 400, "pre-ack fill survives the cancel");
        assert_eq!(led.total_open(), 0);
        led.check_invariants().unwrap();

        // a full fill straight off PendingNew (one event = one summand)
        let mut led2 = OrderLedger::new();
        let id2 = led2
            .place(Order::new("fba-2", Side::Ask, PRICE, QTY, 1))
            .unwrap();
        led2.on_partial_fill(id2, QTY)
            .expect("full fill before ack");
        assert_eq!(led2.get(id2).unwrap().status, OrderStatus::Filled);
        assert_eq!(led2.total_open(), 0);
        // the `on_fill` shortcut stays closed from PendingNew too
        let mut led3 = OrderLedger::new();
        let id3 = led3
            .place(Order::new("fba-3", Side::Bid, PRICE, QTY, 1))
            .unwrap();
        assert!(matches!(
            led3.on_fill(id3),
            Err(OmsError::InvalidTransition {
                from: OrderStatus::PendingNew,
                op: "fill"
            })
        ));
        assert_eq!(led3.get(id3).unwrap().filled_qty_raw, 0);
        led2.check_invariants().unwrap();
        led3.check_invariants().unwrap();
    }

    // R2.1a: `total_open` is an O(1) incremental counter maintained at
    // every transition — it must always agree with the scan (checked in
    // `check_invariants` after every event; the proptest re-checks it).
    #[test]
    fn open_counter_tracks_transitions() {
        let mut led = OrderLedger::new();
        assert_eq!(led.total_open(), 0);
        let id1 = led
            .place(Order::new("oc-1", Side::Bid, PRICE, QTY, 1))
            .expect("place");
        assert_eq!(led.total_open(), 1);
        let id2 = led
            .place(Order::new("oc-2", Side::Ask, PRICE, QTY, 2))
            .expect("place");
        assert_eq!(led.total_open(), 2);
        led.on_ack(id1).expect("ack"); // open → open
        assert_eq!(led.total_open(), 2);
        led.on_partial_fill(id1, 400).expect("partial"); // open → open
        assert_eq!(led.total_open(), 2);
        led.on_partial_fill(id1, QTY - 400).expect("complete"); // → Filled
        assert_eq!(led.total_open(), 1);
        led.on_ack(id2).expect("ack");
        led.on_cancel(id2).expect("cancel request"); // PendingCancel: open
        assert_eq!(led.total_open(), 1);
        led.on_cancel(id2).expect("cancel ack"); // → Cancelled
        assert_eq!(led.total_open(), 0);
        // reject path decrements from every active state (PendingNew here)
        let id3 = led
            .place(Order::new("oc-3", Side::Bid, PRICE, QTY, 3))
            .expect("place");
        assert_eq!(led.total_open(), 1);
        led.on_reject(id3, "counter test").expect("reject");
        assert_eq!(led.total_open(), 0);
        // PendingNew → Filled (R2.2 edge) decrements as well
        let id4 = led
            .place(Order::new("oc-4", Side::Bid, PRICE, QTY, 4))
            .expect("place");
        assert_eq!(led.total_open(), 1);
        led.on_partial_fill(id4, QTY).expect("fill before ack");
        assert_eq!(led.total_open(), 0);
        // failed events never move the counter
        assert_eq!(led.on_cancel(id4), Err(OmsError::AlreadyFilled));
        assert_eq!(led.on_partial_fill(id4, 1), Err(OmsError::AlreadyFilled));
        assert!(matches!(
            led.on_ack(id4),
            Err(OmsError::InvalidTransition {
                from: OrderStatus::Filled,
                op: "ack"
            })
        ));
        assert_eq!(led.total_open(), 0);
        led.check_invariants().unwrap();
    }

    // R2.1b: bounded retention — `gc(cutoff)` evicts only terminal orders
    // created before the cutoff, together with their `clOrdId` index
    // entries and stored reject reasons. Open orders and recent terminals
    // stay; the open counter stays exact across gc; ids are never reused;
    // an evicted `clOrdId` becomes re-placeable (the documented
    // idempotency-window tradeoff — the venue dedups too).
    #[test]
    fn gc_evicts_only_old_terminal_orders() {
        let mut led = OrderLedger::new();
        // t=1: one order that fills (terminal), one that rests (open)
        let filled_old = led
            .place(Order::new("gc-old-filled", Side::Bid, PRICE, QTY, 1))
            .expect("place");
        led.on_ack(filled_old).expect("ack");
        led.on_partial_fill(filled_old, QTY).expect("fill");
        let open_old = led
            .place(Order::new("gc-old-open", Side::Ask, PRICE, QTY, 1))
            .expect("place");
        led.on_ack(open_old).expect("ack");
        // t=100: a recent terminal and a recent reject
        let filled_new = led
            .place(Order::new("gc-new-filled", Side::Bid, PRICE, QTY, 100))
            .expect("place");
        led.on_ack(filled_new).expect("ack");
        led.on_partial_fill(filled_new, QTY).expect("fill");
        let rejected_new = led
            .place(Order::new("gc-new-rejected", Side::Ask, PRICE, QTY, 100))
            .expect("place");
        led.on_reject(rejected_new, "gc test reason")
            .expect("reject");

        assert_eq!(led.len(), 4);
        assert_eq!(led.total_open(), 1, "only the resting order is open");

        // cutoff 50: evicts exactly the old filled order
        assert_eq!(led.gc(50), 1);
        assert_eq!(led.get(filled_old), None, "old terminal evicted");
        assert_eq!(
            led.find_by_clordid("gc-old-filled"),
            None,
            "clOrdId index entry evicted with the order"
        );
        assert_eq!(
            led.get(open_old).map(|o| o.status),
            Some(OrderStatus::New),
            "open orders are never evicted, however old"
        );
        assert!(led.get(filled_new).is_some(), "recent terminal survives");
        assert!(led.get(rejected_new).is_some(), "recent reject survives");
        assert_eq!(led.total_open(), 1, "counter untouched by gc");
        led.check_invariants().unwrap();

        // cutoff 200: the remaining terminals go, the open order stays
        assert_eq!(led.gc(200), 2);
        assert_eq!(led.len(), 1);
        assert_eq!(led.get(open_old).map(|o| o.order_id), Some(open_old));
        assert_eq!(led.total_open(), 1);
        // the reject reason went with the rejected order
        assert_eq!(led.reject_reason(rejected_new), None);
        led.check_invariants().unwrap();

        // ids are never reused after gc; the evicted clOrdId is
        // re-placeable — the documented idempotency-window tradeoff
        let reused = led
            .place(Order::new("gc-old-filled", Side::Bid, PRICE, QTY, 300))
            .expect("evicted clOrdId is re-placeable after gc");
        assert_eq!(reused, 5, "next monotone id — gc never recycles ids");
        assert_eq!(led.total_open(), 2);
        // no-op gcs
        assert_eq!(led.gc(1_000), 0);
        assert_eq!(OrderLedger::new().gc(10), 0);
        led.check_invariants().unwrap();
    }

    // R4.1: `next_order_id()` is the id the NEXT accepted place will
    // receive — the seam the runner publishes to strategies
    // (`EventCtx::next_order_id`).
    #[test]
    fn next_order_id_is_the_next_place_id() {
        let mut led = OrderLedger::new();
        assert_eq!(led.next_order_id(), 1, "ids start at 1");
        let id = led
            .place(Order::new("nid-1", Side::Bid, PRICE, QTY, 1))
            .expect("place");
        assert_eq!(id, 1);
        assert_eq!(led.next_order_id(), 2);
        let id2 = led
            .place(Order::new("nid-2", Side::Ask, PRICE, QTY, 2))
            .expect("place");
        assert_eq!(id2, 2);
        assert_eq!(led.next_order_id(), 3);
        // rejected shapes hand out no id
        assert!(led.place(Order::new("", Side::Bid, PRICE, QTY, 3)).is_err());
        assert_eq!(led.next_order_id(), 3);
        // gc frees records but never recycles ids
        led.on_ack(id).unwrap();
        led.on_partial_fill(id, QTY).unwrap(); // Filled
        assert_eq!(led.gc(10), 1);
        assert_eq!(led.get(id), None);
        assert_eq!(led.next_order_id(), 3);
        assert_eq!(
            led.place(Order::new("nid-3", Side::Bid, PRICE, QTY, 3))
                .unwrap(),
            3
        );
        assert_eq!(led.next_order_id(), 4);
    }
}
