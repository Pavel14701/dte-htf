//! Local-vs-venue reconciliation (`HTF_PLAN` III.2).
//!
//! Protocol: periodically pull the venue's **open-order snapshot**
//! (`venue_orders: (order_id, venue_status)` pairs) and diff it against
//! the local ledger. Every difference lands in
//! [`Reconciliation::mismatches`] with a classification:
//!
//! * [`MismatchKind::MissingVenue`] — locally open, absent from the
//!   venue snapshot. Our cancel/fill ack may have been lost, or the venue
//!   lost the order. **Action: resync** (query the single order); do not
//!   assume it is gone — «cancel-all ≠ 0, пока не подтверждено».
//! * [`MismatchKind::MissingLocal`] — the venue works an order we do not
//!   know. Foreign order (another process, a manual trade, a stale
//!   ledger). **Action: alert**; cancel or adopt per ops policy.
//! * [`MismatchKind::StatusDivergence`] — both sides know the order but
//!   disagree: the venue reports a terminal state while we hold it open
//!   (missed fill/cancel event), our terminal order still sits in the
//!   venue open list, an unrecognized status word arrived, or two
//!   different *open* states (`New` locally vs `PartiallyFilled` on the
//!   venue = missed fill event). **Action: resync the single order.**
//!
//! Consistency rules (what does *not* count as a mismatch):
//! * `PendingCancel` locally matches **any** venue open state — the
//!   cancel is in flight, the venue may still report `New` /
//!   `PartiallyFilled`.
//! * Terminal local orders that are absent from the venue open snapshot
//!   are *expected* (they are not open on the venue either).
//!
//! Determinism: venue ids are folded into a `BTreeMap`; mismatches are
//! reported in ascending `order_id` order. The venue status word is
//! normalized (case, `_`/`-` separators) and mapped through
//! [`venue_status_of`], covering Bybit ("Cancelled", "PartiallyFilled")
//! and OKX ("canceled", "partially_filled") spellings.

use std::collections::BTreeMap;

use crate::book_ledger::OrderLedger;
use crate::order::OrderStatus;

/// What kind of disagreement a [`Mismatch`] describes.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum MismatchKind {
    /// The venue works an order absent from the local ledger.
    MissingLocal,
    /// Locally open, but the venue snapshot does not contain it.
    MissingVenue,
    /// Both sides know the order, statuses disagree.
    StatusDivergence,
}

/// One disagreement between local and venue state.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Mismatch {
    /// Classification.
    pub kind: MismatchKind,
    /// Order id (internal id == venue-echoed id in this model).
    pub order_id: u64,
    /// Local status; `None` when the ledger does not know the order
    /// (`MissingLocal`).
    pub local_status: Option<OrderStatus>,
    /// Venue status word; `None` when the venue snapshot lacks the order
    /// (`MissingVenue`).
    pub venue_status: Option<String>,
}

impl core::fmt::Display for Mismatch {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(
            f,
            "{:?}({}: local={:?}, venue={:?})",
            self.kind, self.order_id, self.local_status, self.venue_status
        )
    }
}

/// Result of one reconciliation pass.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Reconciliation {
    /// Locally open orders at snapshot time.
    pub local_open: u64,
    /// Venue open orders at snapshot time (unique ids).
    pub venue_open: u64,
    /// All differences, ascending `order_id`.
    pub mismatches: Vec<Mismatch>,
}

impl Reconciliation {
    /// `true` when local and venue agree completely (no mismatches).
    /// Note: counts may still differ (`PendingCancel` matches any venue
    /// open state) — `mismatches` is the authority.
    #[inline]
    pub fn is_clean(&self) -> bool {
        self.mismatches.is_empty()
    }
}

/// Map a venue status word to the local [`OrderStatus`] it corresponds
/// to. `None` = unrecognized vocabulary (itself a divergence signal).
///
/// Accepted (after case/separator normalization): `PendingNew`,
/// `Created`, `Pending`, `Untriggered` → [`OrderStatus::PendingNew`];
/// `New`, `Open`, `Live` → [`OrderStatus::New`]; `PartiallyFilled`,
/// `PartialFill`, `Partial` → [`OrderStatus::PartialFill`]; `Filled` →
/// [`OrderStatus::Filled`]; `PendingCancel`, `Cancelling`, `Canceling`,
/// `CancelPending` → [`OrderStatus::PendingCancel`]; `Cancelled`,
/// `Canceled` (both spellings) → [`OrderStatus::Cancelled`]; `Rejected`
/// → [`OrderStatus::Rejected`].
pub fn venue_status_of(status: &str) -> Option<OrderStatus> {
    let norm: String = status
        .chars()
        .filter(|c| *c != '_' && *c != '-' && *c != ' ')
        .map(|c| c.to_ascii_lowercase())
        .collect();
    match norm.as_str() {
        "pendingnew" | "created" | "pending" | "untriggered" => Some(OrderStatus::PendingNew),
        "new" | "open" | "live" => Some(OrderStatus::New),
        "partiallyfilled" | "partialfill" | "partial" => Some(OrderStatus::PartialFill),
        "filled" => Some(OrderStatus::Filled),
        "pendingcancel" | "cancelling" | "canceling" | "cancelpending" => {
            Some(OrderStatus::PendingCancel)
        }
        "cancelled" | "canceled" => Some(OrderStatus::Cancelled),
        "rejected" => Some(OrderStatus::Rejected),
        _ => None,
    }
}

/// Reconcile the local ledger against a venue open-order snapshot.
///
/// `venue_orders` maps order ids to the venue's status word for each of
/// its *open* orders. Duplicate ids in the input fold (last wins) — the
/// snapshot is a set semantically. Output is deterministic: mismatches
/// sorted by ascending order id.
pub fn reconcile(local: &OrderLedger, venue_orders: &[(u64, String)]) -> Reconciliation {
    let mut mismatches = Vec::new();
    let mut venue: BTreeMap<u64, &str> = BTreeMap::new();
    for (id, status) in venue_orders {
        venue.insert(*id, status.as_str());
    }

    // Venue side: every venue-open order must exist locally, be open, and
    // carry a compatible status.
    for (id, venue_status) in &venue {
        match local.get(*id) {
            None => mismatches.push(Mismatch {
                kind: MismatchKind::MissingLocal,
                order_id: *id,
                local_status: None,
                venue_status: Some((*venue_status).to_string()),
            }),
            Some(o) => {
                let consistent = if o.status.is_terminal() {
                    // We closed it; the venue still lists it open.
                    false
                } else {
                    match venue_status_of(venue_status) {
                        // Unknown vocabulary or a terminal word for an
                        // order the venue still lists open: divergence.
                        None => false,
                        Some(v) if v.is_terminal() => false,
                        // Cancel in flight: venue may report any open state.
                        Some(_) if o.status == OrderStatus::PendingCancel => true,
                        Some(v) => v == o.status,
                    }
                };
                if !consistent {
                    mismatches.push(Mismatch {
                        kind: MismatchKind::StatusDivergence,
                        order_id: *id,
                        local_status: Some(o.status),
                        venue_status: Some((*venue_status).to_string()),
                    });
                }
            }
        }
    }

    // Local side: every locally-open order must appear in the venue snapshot.
    for o in local.open_orders() {
        if !venue.contains_key(&o.order_id) {
            mismatches.push(Mismatch {
                kind: MismatchKind::MissingVenue,
                order_id: o.order_id,
                local_status: Some(o.status),
                venue_status: None,
            });
        }
    }

    // `open_orders()` and `venue` are both ascending by id; the local-side
    // pass can only append lower ids after higher venue-side ids when the
    // sets differ, so sort to keep a strict ascending contract.
    mismatches.sort_by_key(|m| m.order_id);

    Reconciliation {
        local_open: local.total_open() as u64,
        venue_open: venue.len() as u64,
        mismatches,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::book_ledger::OrderLedger;
    use crate::order::Order;
    use dte_core::book::Side;

    const PRICE: i64 = 47_684_500;
    const QTY: i64 = 1_000;

    fn place_and_ack(led: &mut OrderLedger, clordid: &str) -> u64 {
        let id = led
            .place(Order::new(clordid, Side::Bid, PRICE, QTY, 1))
            .expect("place");
        led.on_ack(id).expect("ack");
        id
    }

    // 9. Local has 2 open, venue shows 1 → the missing one is listed;
    // unknown venue orders and status divergence are classified too.
    #[test]
    fn reconcile_detects_mismatches() {
        let mut led = OrderLedger::new();
        let id1 = place_and_ack(&mut led, "rec-1");
        let id2 = place_and_ack(&mut led, "rec-2");
        // venue snapshot: only rec-1, still New; plus a foreign order
        let venue = vec![
            (id1, "New".to_string()),
            (999_999, "Filled".to_string()), // venue works an order we never placed
        ];
        let rec = reconcile(&led, &venue);
        assert_eq!(rec.local_open, 2);
        assert_eq!(rec.venue_open, 2);
        assert!(!rec.is_clean());
        assert_eq!(rec.mismatches.len(), 2);
        // missing from venue (id2 absent), ascending id order
        assert_eq!(rec.mismatches[0].kind, MismatchKind::MissingVenue);
        assert_eq!(rec.mismatches[0].order_id, id2);
        assert_eq!(rec.mismatches[0].local_status, Some(OrderStatus::New));
        assert_eq!(rec.mismatches[0].venue_status, None);
        // unknown to local (foreign venue order)
        assert_eq!(rec.mismatches[1].kind, MismatchKind::MissingLocal);
        assert_eq!(rec.mismatches[1].order_id, 999_999);
        assert_eq!(rec.mismatches[1].local_status, None);
        assert_eq!(rec.mismatches[1].venue_status.as_deref(), Some("Filled"));

        // status divergence: venue partially filled rec-1, we missed the event
        let rec = reconcile(&led, &[(id1, "PartiallyFilled".to_string())]);
        assert_eq!(rec.mismatches.len(), 2); // divergence + rec-2 still missing
        assert_eq!(rec.mismatches[0].kind, MismatchKind::StatusDivergence);
        assert_eq!(rec.mismatches[0].local_status, Some(OrderStatus::New));
        assert_eq!(
            rec.mismatches[0].venue_status.as_deref(),
            Some("PartiallyFilled")
        );

        // divergence: venue closed rec-1 (filled) while we hold it open
        let rec = reconcile(&led, &[(id1, "Filled".to_string())]);
        assert_eq!(rec.mismatches[0].kind, MismatchKind::StatusDivergence);

        // divergence: unknown venue vocabulary
        let rec = reconcile(&led, &[(id1, "triggered".to_string())]);
        assert_eq!(rec.mismatches[0].kind, MismatchKind::StatusDivergence);

        // divergence: our terminal order still sits in the venue open list
        led.on_cancel(id1).unwrap();
        led.on_cancel(id1).unwrap(); // Cancelled
        let rec = reconcile(&led, &[(id1, "New".to_string())]);
        assert_eq!(rec.mismatches[0].kind, MismatchKind::StatusDivergence);
        assert_eq!(rec.mismatches[0].local_status, Some(OrderStatus::Cancelled));
    }

    // 10. Matching states (including a `PendingCancel` in flight against
    // a venue `New`) → clean reconciliation, 0 mismatches.
    #[test]
    fn reconcile_clean_when_matching() {
        let mut led = OrderLedger::new();
        let id1 = place_and_ack(&mut led, "clean-1");
        let id2 = place_and_ack(&mut led, "clean-2");
        let id3 = place_and_ack(&mut led, "clean-3");
        led.on_partial_fill(id1, 300).unwrap(); // local PartialFill
        led.on_cancel(id3).unwrap(); // cancel in flight (PendingCancel)
        let venue = vec![
            (id1, "PartiallyFilled".to_string()),
            (id2, "New".to_string()),
            (id3, "New".to_string()), // venue has not acked the cancel yet
        ];
        let rec = reconcile(&led, &venue);
        assert!(rec.is_clean(), "unexpected: {:?}", rec.mismatches);
        assert_eq!(rec.mismatches.len(), 0);
        assert_eq!(rec.local_open, 3);
        assert_eq!(rec.venue_open, 3);
        // Bybit vs OKX spelling must not matter
        let venue_okx = vec![
            (id1, "partially_filled".to_string()),
            (id2, "live".to_string()),
            (id3, "created".to_string()),
        ];
        let rec = reconcile(&led, &venue_okx);
        assert!(rec.is_clean());
        // venue vocabulary table itself
        assert_eq!(venue_status_of("Cancelled"), Some(OrderStatus::Cancelled));
        assert_eq!(venue_status_of("Canceled"), Some(OrderStatus::Cancelled));
        assert_eq!(venue_status_of("canceled"), Some(OrderStatus::Cancelled));
        assert_eq!(
            venue_status_of("PartiallyFilled"),
            Some(OrderStatus::PartialFill)
        );
        assert_eq!(venue_status_of("Created"), Some(OrderStatus::PendingNew));
        assert_eq!(venue_status_of("Rejected"), Some(OrderStatus::Rejected));
        assert_eq!(venue_status_of("banana"), None);
    }
}
