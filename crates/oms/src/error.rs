//! OMS error taxonomy (`HTF_PLAN` III.2).
//!
//! Errors are the *contract* for the races the plan calls out:
//!
//! * [`OmsError::DuplicateClOrdId`] — a place arrived for a `clOrdId` the
//!   ledger already tracks. Duplicate orders are the #1 cause of unintended
//!   position (send-timeout retry without idempotency), so this surfaces as
//!   a distinct, counted error — never as a silent second order.
//! * [`OmsError::InvalidTransition`] — a venue event that does not fit the
//!   linear status machine (e.g. `ack` on an already-cancelled order). This
//!   is a protocol/data anomaly and must be loud.
//! * [`OmsError::AlreadyFilled`] — a cancel (or duplicate terminal fill)
//!   raced against a fill and lost. **Not fatal in practice** — the fill
//!   stands, the position is already correct — so the ledger counts it in
//!   [`crate::book_ledger::LedgerStats`] and the caller may ignore it.
//! * [`OmsError::Overfill`] — an acked fill quantity would push
//!   `filled_qty` past `qty`. The ledger rejects *before* mutating
//!   (checked-math-before-mutation, same discipline as `dte-core` book
//!   apply), so state stays intact on error.

use core::fmt;

use crate::order::OrderStatus;

/// Why an OMS operation was rejected.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum OmsError {
    /// A `place` used a `clOrdId` that already exists in the ledger.
    /// Idempotency key collision — the original order stands untouched.
    DuplicateClOrdId,
    /// The `order_id` is not tracked by this ledger.
    UnknownOrder,
    /// The event does not fit the linear status machine. `from` is the
    /// status the order was in; `op` names the event (`"ack"`, `"fill"`,
    /// `"cancel"`, `"reject"`, `"place"`).
    InvalidTransition {
        /// Status the order was in when the event arrived.
        from: OrderStatus,
        /// Static name of the attempted event.
        op: &'static str,
    },
    /// A cancel (or terminal duplicate fill) raced against a fill and lost:
    /// the order is already fully filled. Counted, not fatal — the position
    /// is already correct.
    AlreadyFilled,
    /// `filled_qty + fill_qty` would exceed `qty`. Nothing was mutated.
    Overfill {
        /// Quantity already filled before the event.
        filled: i64,
        /// Quantity the event tried to add.
        requested: i64,
        /// Quantity still open before the event (`qty - filled`).
        remaining: i64,
    },
    /// Structurally invalid input (empty `clOrdId`, non-positive
    /// price/qty, non-zero pre-filled qty, wrong entry status, …).
    /// Checked before any mutation.
    InvalidOrder(&'static str),
}

impl fmt::Display for OmsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OmsError::DuplicateClOrdId => {
                write!(f, "duplicate clOrdId (idempotency key collision)")
            }
            OmsError::UnknownOrder => write!(f, "unknown order id"),
            OmsError::InvalidTransition { from, op } => {
                write!(f, "invalid transition: {op} on {from} order")
            }
            OmsError::AlreadyFilled => write!(f, "order already filled (event lost the race)"),
            OmsError::Overfill {
                filled,
                requested,
                remaining,
            } => write!(
                f,
                "overfill: filled {filled} + requested {requested} > remaining {remaining}"
            ),
            OmsError::InvalidOrder(why) => write!(f, "invalid order: {why}"),
        }
    }
}

impl std::error::Error for OmsError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_display_is_distinct() {
        let errs = [
            OmsError::DuplicateClOrdId,
            OmsError::UnknownOrder,
            OmsError::InvalidTransition {
                from: OrderStatus::New,
                op: "ack",
            },
            OmsError::AlreadyFilled,
            OmsError::Overfill {
                filled: 3,
                requested: 5,
                remaining: 2,
            },
            OmsError::InvalidOrder("qty must be > 0"),
        ];
        for (i, a) in errs.iter().enumerate() {
            for b in errs.iter().skip(i + 1) {
                assert_ne!(format!("{a}"), format!("{b}"));
            }
        }
    }
}
