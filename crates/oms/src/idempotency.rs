//! Pre-send idempotency guard (`HTF_PLAN` III.2: «таймаут отправки →
//! безопасный повтор с тем же clOrdId»).
//!
//! Two layers of idempotency, deliberately distinct:
//!
//! 1. **This guard** runs *before* the venue send: `check_and_insert`
//!    reserves a `clOrdId`. A send-timeout retry sees `false` and must
//!    reuse the original order instead of placing a second one — the #1
//!    cause of unintended position. It can also run on the strategy side
//!    where no ledger exists yet.
//! 2. **The ledger** ([`crate::book_ledger::OrderLedger`]) runs *on
//!    ingest*: even if a send bypasses the guard, the ledger's
//!    `clOrdId` index makes a duplicate place an
//!    [`crate::OmsError::DuplicateClOrdId`], never a second order.
//!
//! Determinism: `BTreeSet`, iteration-free; insert cost is `O(log n)`.

use std::collections::BTreeSet;

/// Set of `clOrdId`s already sent (or being sent). `true` from
/// [`IdempotencyGuard::check_and_insert`] means "this call owns the
/// send"; `false` means "already used — do not place again".
#[derive(Clone, Debug, Default)]
pub struct IdempotencyGuard {
    seen: BTreeSet<String>,
}

impl IdempotencyGuard {
    /// Empty guard.
    pub fn new() -> IdempotencyGuard {
        IdempotencyGuard {
            seen: BTreeSet::new(),
        }
    }

    /// Atomically check-and-reserve `clOrdId`.
    ///
    /// * `true` — first use: the id is now reserved; go ahead and send.
    /// * `false` — duplicate: the id was reserved before (in-flight send,
    ///   lost ack, or retry after timeout); reusing it would create a
    ///   second live order. Do not place; wait for the original order's
    ///   outcome or reconcile.
    pub fn check_and_insert(&mut self, clordid: &str) -> bool {
        self.seen.insert(clordid.to_string())
    }

    /// Whether the id was already reserved (read-only probe).
    #[inline]
    pub fn seen(&self, clordid: &str) -> bool {
        self.seen.contains(clordid)
    }

    /// Number of reserved ids.
    #[inline]
    pub fn len(&self) -> usize {
        self.seen.len()
    }

    /// Whether nothing is reserved.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.seen.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // 7. Same `clOrdId` twice → `false` (duplicate), different ids pass.
    #[test]
    fn idempotency_guard_detects_duplicates() {
        let mut g = IdempotencyGuard::new();
        assert!(g.is_empty());
        assert!(g.check_and_insert("ord-1"), "first use owns the send");
        assert!(
            !g.check_and_insert("ord-1"),
            "timeout retry must NOT re-place"
        );
        assert!(g.check_and_insert("ord-2"));
        assert!(!g.check_and_insert("ord-2"));
        assert!(g.seen("ord-1"));
        assert!(!g.seen("ord-3"));
        assert_eq!(g.len(), 2);
        assert!(!g.is_empty());
        // reservation survives many retries (deterministic, monotone)
        for _ in 0..10 {
            assert!(!g.check_and_insert("ord-1"));
        }
        assert_eq!(g.len(), 2);
    }

    // Extra: guard + ledger compose — a retry that slips past the guard
    // still cannot create a second order.
    #[test]
    fn guard_and_ledger_layers_compose() {
        use crate::book_ledger::OrderLedger;
        use crate::order::{Order, OrderStatus};
        use dte_core::book::Side;

        let mut guard = IdempotencyGuard::new();
        let mut ledger = OrderLedger::new();
        let clordid = "compose-1";

        // first attempt: guard passes, order placed, send "times out"
        assert!(guard.check_and_insert(clordid));
        let id = ledger
            .place(Order::new(clordid, Side::Bid, 100, 10, 1))
            .expect("first place");
        // ack never arrived; the sender retries with the SAME clOrdId:
        assert!(!guard.check_and_insert(clordid), "guard blocks the re-send");
        assert_eq!(
            ledger.place(Order::new(clordid, Side::Bid, 100, 10, 2)),
            Err(crate::error::OmsError::DuplicateClOrdId),
            "ledger blocks it too"
        );
        // the venue eventually acks the ORIGINAL order — exactly one live order
        ledger.on_ack(id).unwrap();
        assert_eq!(ledger.total_open(), 1);
        assert_eq!(
            ledger.find_by_clordid(clordid).unwrap().status,
            OrderStatus::New
        );
    }
}
