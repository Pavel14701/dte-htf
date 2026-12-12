//! The order record and its status vocabulary.
//!
//! [`Order`] is a plain fixed-point record: `price_raw` / `qty_raw` are
//! `i64` in `dte-core::fixed` scales (price 1e-4, qty 1e-6) — no floats.
//! [`OrderStatus`] is the *vocabulary*; the transition rules live in
//! [`crate::book_ledger::OrderLedger`] (the only component allowed to
//! mutate an order), and are strictly linear:
//!
//! | from | `on_ack` | fill event | `on_cancel` | `on_reject` |
//! |---|---|---|---|---|
//! | `PendingNew` | → `New` | → `PartialFill` / `Filled`* (venue ordering, R2.2) | → `Cancelled` | → `Rejected` |
//! | `New` | invalid | → `PartialFill` / `Filled`* | → `PendingCancel` | → `Rejected` |
//! | `PartialFill` | invalid | → `PartialFill` / `Filled`* or `on_fill` → `Filled` | → `PendingCancel` | → `Rejected` |
//! | `PendingCancel` | invalid | → `PartialFill` / `Filled`* (fill wins the race) | → `Cancelled` (ack) | → `Rejected` |
//! | `Filled` | invalid | invalid / `AlreadyFilled` | `AlreadyFilled` (counted) | invalid |
//! | `Cancelled` | invalid | invalid | invalid | invalid |
//! | `Rejected` | invalid | invalid | invalid | invalid |
//!
//! \* via `on_partial_fill(q)`: accumulation reaches `qty` ⇒ `Filled`.
//! The `PendingNew` fill edge encodes the **venue-ordering assumption**
//! (review R2.2): on crypto venues the private-WS fill of an aggressive
//! order can arrive before (or without) the `New` ack, so a fill must not
//! be dropped just because no ack has been seen. A *late* ack after such
//! a fill is an [`OmsError::InvalidTransition`] (the order can never go
//! back to the zero-filled `New`).
//!
//! There is **no `New → Filled` shortcut** (and none from `PendingNew`):
//! `on_fill` on a `New`/`PendingNew` order is an
//! [`OmsError::InvalidTransition`] — a full fill must be observed as a
//! fill event (`on_partial_fill(qty)`), keeping "position = sum of fills"
//! literal.

use dte_core::book::Side;

/// Lifecycle status of one order. Linear machine — see the module table.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum OrderStatus {
    /// Sent, no venue ack yet (the send may still time out and be retried
    /// with the same `clOrdId`).
    PendingNew,
    /// Venue acked; resting or marketable, zero filled.
    New,
    /// One or more fills landed, `0 < filled < qty`.
    PartialFill,
    /// `filled == qty` — terminal. Cancels from here lose the race and are
    /// counted ([`OmsError::AlreadyFilled`]).
    Filled,
    /// Cancel request in flight, ack not yet seen. Still counts as open
    /// («cancel-all ≠ 0, пока не подтверждено») and a fill can still win.
    PendingCancel,
    /// Venue confirmed the cancel — terminal, `filled < qty` preserved.
    Cancelled,
    /// Venue rejected — terminal. Covers pre-trade rejects (`PendingNew`)
    /// and post-trade rejects, e.g. margin after ack (`HTF_PLAN` III.2).
    Rejected,
}

impl OrderStatus {
    /// Terminal: no further event is legal (every event on a terminal
    /// order is either [`OmsError::InvalidTransition`] or the counted
    /// [`OmsError::AlreadyFilled`] race outcome).
    #[inline]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            OrderStatus::Filled | OrderStatus::Cancelled | OrderStatus::Rejected
        )
    }

    /// Open (non-terminal): counts toward `total_open()` / cancel-all gate.
    #[inline]
    pub const fn is_open(self) -> bool {
        !self.is_terminal()
    }

    /// Canonical venue-neutral name (also used in mismatch reports).
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            OrderStatus::PendingNew => "PendingNew",
            OrderStatus::New => "New",
            OrderStatus::PartialFill => "PartiallyFilled",
            OrderStatus::Filled => "Filled",
            OrderStatus::PendingCancel => "PendingCancel",
            OrderStatus::Cancelled => "Cancelled",
            OrderStatus::Rejected => "Rejected",
        }
    }
}

impl core::fmt::Display for OrderStatus {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One order — the ledger's record of a single venue order.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Order {
    /// Internal id, assigned by the [`crate::book_ledger::OrderLedger`]
    /// (monotone, starts at 1). Whatever value the caller set on a placed
    /// [`Order::new`] record is overwritten — the ledger is the id
    /// authority.
    pub order_id: u64,
    /// Client order id — the idempotency key. Two orders with the same
    /// `clOrdId` can never coexist (duplicate ⇒ [`OmsError::DuplicateClOrdId`]).
    pub client_order_id: String,
    /// Book side.
    pub side: Side,
    /// Limit price, fixed-point raw (`dte-core::fixed`, scale 1e-4). `> 0`.
    pub price_raw: i64,
    /// Total order quantity, fixed-point raw (scale 1e-6). `> 0`.
    pub qty_raw: i64,
    /// Accumulated fill quantity. Invariant: `0 ≤ filled ≤ qty`; `Filled`
    /// ⇔ `filled == qty`.
    pub filled_qty_raw: i64,
    /// Current lifecycle status.
    pub status: OrderStatus,
    /// Creation timestamp (ns, venue or local clock — the ledger does not
    /// interpret it; monotonic local time keeps replay deterministic).
    pub created_at_ns: i64,
}

impl Order {
    /// A fresh order: `PendingNew`, zero filled, `order_id` unset (the
    /// ledger assigns it on [`crate::book_ledger::OrderLedger::place`]).
    pub fn new(
        client_order_id: impl Into<String>,
        side: Side,
        price_raw: i64,
        qty_raw: i64,
        created_at_ns: i64,
    ) -> Order {
        Order {
            order_id: 0,
            client_order_id: client_order_id.into(),
            side,
            price_raw,
            qty_raw,
            filled_qty_raw: 0,
            status: OrderStatus::PendingNew,
            created_at_ns,
        }
    }

    /// `qty - filled`: what is still working. Always `> 0` while open.
    #[inline]
    pub const fn remaining_qty_raw(&self) -> i64 {
        self.qty_raw - self.filled_qty_raw
    }

    /// Whether the order still counts as open (non-terminal status).
    #[inline]
    pub const fn is_open(&self) -> bool {
        self.status.is_open()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_partitions_open_terminal() {
        let all = [
            OrderStatus::PendingNew,
            OrderStatus::New,
            OrderStatus::PartialFill,
            OrderStatus::Filled,
            OrderStatus::PendingCancel,
            OrderStatus::Cancelled,
            OrderStatus::Rejected,
        ];
        let mut open = 0;
        for s in all {
            assert_eq!(s.is_terminal(), !s.is_open());
            if s.is_open() {
                open += 1;
            }
        }
        assert_eq!(open, 4); // PendingNew, New, PartialFill, PendingCancel
                             // canonical names are distinct and round-trip through Display
        for (i, s) in all.iter().enumerate() {
            for t in all.iter().skip(i + 1) {
                assert_ne!(s.as_str(), t.as_str());
            }
            assert_eq!(format!("{s}"), s.as_str());
        }
    }

    #[test]
    fn new_order_defaults_and_remaining() {
        let o = Order::new("cl-1", Side::Ask, 12_345, 678, 42);
        assert_eq!(o.order_id, 0);
        assert_eq!(o.status, OrderStatus::PendingNew);
        assert_eq!(o.filled_qty_raw, 0);
        assert_eq!(o.remaining_qty_raw(), 678);
        assert!(o.is_open());
    }
}
