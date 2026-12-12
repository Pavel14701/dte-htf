//! Pre-send idempotency guard (`HTF_PLAN` III.2: «таймаут отправки →
//! безопасный повтор с тем же clOrdId»).
//!
//! Two layers of idempotency, deliberately distinct:
//!
//! 1. **This guard** runs *before* the venue send: [`IdempotencyGuard::
//!    check_and_insert`] reserves a `clOrdId`. A send-timeout retry sees
//!    `false` and must reuse the original order instead of placing a
//!    second one — the #1 cause of unintended position. It can also run
//!    on the strategy side where no ledger exists yet.
//! 2. **The ledger** ([`crate::book_ledger::OrderLedger`]) runs *on
//!    ingest*: even if a send bypasses the guard, the ledger's
//!    `clOrdId` index makes a duplicate place an
//!    [`crate::OmsError::DuplicateClOrdId`], never a second order.
//!
//! Determinism: `BTreeMap`, iteration-free decision path; insert cost is
//! `O(log n)`. Reservations carry the caller's monotone timestamp so
//! [`IdempotencyGuard::gc`] can bound retention (review R2.1) — the guard
//! never interprets the clock, it only stores and compares stamps.

use std::collections::BTreeMap;

/// Set of `clOrdId`s already sent (or being sent), each with the
/// reservation stamp (ns; caller's monotone clock). `true` from
/// [`IdempotencyGuard::check_and_insert`] means "this call owns the
/// send"; `false` means "already used — do not place again".
#[derive(Clone, Debug, Default)]
pub struct IdempotencyGuard {
    seen: BTreeMap<String, i64>,
}

impl IdempotencyGuard {
    /// Empty guard.
    pub fn new() -> IdempotencyGuard {
        IdempotencyGuard {
            seen: BTreeMap::new(),
        }
    }

    /// Atomically check-and-reserve `clOrdId` at `stamp_ns` (the caller's
    /// monotone clock, typically the current event time).
    ///
    /// * `true` — first use: the id is now reserved; go ahead and send.
    /// * `false` — duplicate: the id was reserved before (in-flight send,
    ///   lost ack, or retry after timeout); reusing it would create a
    ///   second live order. Do not place; wait for the original order's
    ///   outcome or reconcile. The reservation stamp is *refreshed* on a
    ///   duplicate (recent activity must not be gc'able), but the set of
    ///   reserved ids is unchanged.
    pub fn check_and_insert(&mut self, clordid: &str, stamp_ns: i64) -> bool {
        self.seen.insert(clordid.to_string(), stamp_ns).is_none()
    }

    /// Release a reservation **that never became an order** (a later gate
    /// refused the placement after this guard accepted it — e.g. a risk
    /// block: nothing was sent, so a retry with the same id must stay
    /// possible). Returns `true` when a reservation was removed. Never
    /// call it after the venue send: a sent order keeps its reservation.
    pub fn release(&mut self, clordid: &str) -> bool {
        self.seen.remove(clordid).is_some()
    }

    /// Whether the id was already reserved (read-only probe).
    #[inline]
    pub fn seen(&self, clordid: &str) -> bool {
        self.seen.contains_key(clordid)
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

    /// Bounded retention (review R2.1): drop reservations stamped before
    /// `cutoff_ns` (callers pass `now − retain_window`). Returns the
    /// number of evicted ids.
    ///
    /// # Idempotency-window tradeoff (documented, deliberate)
    /// After eviction the id is free again: a retried send that reuses it
    /// is re-accepted as a first use and can create a second live order
    /// unless something else deduplicates. That something is the venue
    /// itself — `orderLinkId` uniqueness is enforced for the venue's own
    /// live orders — which is what makes expiry-while-resting the
    /// *standard* retention tradeoff. Keep the window comfortably above
    /// the send-timeout/retry horizon plus the reconciliation period, and
    /// run [`crate::book_ledger::OrderLedger::gc`] with the same cutoff so
    /// the guard and the ledger forget in lockstep.
    pub fn gc(&mut self, cutoff_ns: i64) -> usize {
        let before = self.seen.len();
        self.seen.retain(|_, stamp| *stamp >= cutoff_ns);
        before - self.seen.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // 7. Same `clOrdId` twice → `false` (duplicate), different ids pass;
    // the duplicate refreshes the stamp but never grows the set.
    #[test]
    fn idempotency_guard_detects_duplicates() {
        let mut g = IdempotencyGuard::new();
        assert!(g.is_empty());
        assert!(g.check_and_insert("ord-1", 1), "first use owns the send");
        assert!(
            !g.check_and_insert("ord-1", 2),
            "timeout retry must NOT re-place"
        );
        assert!(g.check_and_insert("ord-2", 1));
        assert!(!g.check_and_insert("ord-2", 2));
        assert!(g.seen("ord-1"));
        assert!(!g.seen("ord-3"));
        assert_eq!(g.len(), 2);
        assert!(!g.is_empty());
        // reservation survives many retries (deterministic, monotone)
        for s in 10..20 {
            assert!(!g.check_and_insert("ord-1", s));
        }
        assert_eq!(g.len(), 2);
    }

    // R2.1c: bounded retention — gc(cutoff) drops only old stamps; fresh
    // reservations (and refreshed duplicates) survive; release() removes
    // exactly one reservation and only one.
    #[test]
    fn guard_gc_and_release() {
        let mut g = IdempotencyGuard::new();
        assert!(g.check_and_insert("old-1", 10));
        assert!(g.check_and_insert("old-2", 20));
        assert!(g.check_and_insert("fresh", 100));
        // refresh "old-2" — recent activity must not be evictable
        assert!(!g.check_and_insert("old-2", 90));
        assert_eq!(g.gc(50), 1, "only old-1 (stamp 10) is behind the cutoff");
        assert!(!g.seen("old-1"), "evicted");
        assert!(g.seen("old-2"), "refreshed duplicate survived");
        assert!(g.seen("fresh"));
        assert_eq!(g.len(), 2);
        // release removes exactly the named reservation
        assert!(g.release("old-2"));
        assert!(!g.seen("old-2"));
        assert!(!g.release("old-2"), "second release is a no-op");
        assert_eq!(g.len(), 1);
        // full expiry + empty-guard gc
        assert_eq!(g.gc(1_000), 1);
        assert!(g.is_empty());
        assert_eq!(g.gc(2_000), 0);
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
        assert!(guard.check_and_insert(clordid, 1));
        let id = ledger
            .place(Order::new(clordid, Side::Bid, 100, 10, 1))
            .expect("first place");
        // ack never arrived; the sender retries with the SAME clOrdId:
        assert!(
            !guard.check_and_insert(clordid, 2),
            "guard blocks the re-send"
        );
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
        // guard + ledger gc in lockstep: same cutoff. The guard forgets
        // the stamp (1 < 50) but the ledger keeps the OPEN order — the
        // layers are independent and the ledger stays the ingest
        // authority (open orders are never evicted).
        assert_eq!(guard.gc(50), 1);
        assert_eq!(ledger.gc(50), 0, "open orders are never evicted");
        assert!(
            !guard.seen(clordid),
            "the resting order's reservation expired (documented tradeoff)"
        );
        assert_eq!(
            ledger.place(Order::new(clordid, Side::Bid, 100, 10, 3)),
            Err(crate::error::OmsError::DuplicateClOrdId),
            "ledger still tracks the open order the guard forgot"
        );
        // once the order goes terminal, the same cutoff frees the key —
        // the documented re-acceptance tradeoff (the venue dedups too)
        ledger.on_cancel(id).unwrap(); // New → PendingCancel
        ledger.on_cancel(id).unwrap(); // PendingCancel → Cancelled
        assert_eq!(ledger.gc(50), 1);
        assert_eq!(
            ledger.place(Order::new(clordid, Side::Bid, 100, 10, 3)),
            Ok(2),
            "evicted terminal key is re-placeable"
        );
    }
}
