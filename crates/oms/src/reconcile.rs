//! Local-vs-venue reconciliation (`HTF_PLAN` III.2).
//!
//! Protocol: periodically pull the venue's **open-order snapshot** — one
//! [`VenueOrderReport`] per venue-open order, carrying **our `clOrdId`**
//! (Bybit: `orderLinkId`) echoed back plus the venue's own string orderId
//! — and diff it against the local ledger. Matching is keyed by the
//! `clOrdId` (review R2.3): the ledger's internal `order_id: u64` is
//! private to this process and the venue never echoes it, while the venue
//! issues its own string `orderId` we never chose — the only shared key
//! end to end is the `clOrdId` we generated. The venue's own id rides
//! along as ancillary data in mismatches (post-mortems), never as a match
//! key. Every difference lands in [`Reconciliation::mismatches`] with a
//! classification:
//!
//! * [`MismatchKind::MissingVenue`] — locally open, but no venue report
//!   carries its `clOrdId`. Our cancel/fill ack may have been lost, or
//!   the venue lost the order. **Action: resync** (query the single
//!   order); do not assume it is gone — «cancel-all ≠ 0, пока не
//!   подтверждено».
//! * [`MismatchKind::MissingLocal`] — a venue report whose `clOrdId` is
//!   unknown to the ledger (foreign order: another process, a manual
//!   trade, a stale/gc'd ledger) **or absent** — a report without an
//!   echoed `clOrdId` cannot be matched and is reported, never silently
//!   skipped. **Action: alert**; cancel or adopt per ops policy.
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
//! Determinism: reports are folded into a `BTreeMap` keyed by `clOrdId`
//! (duplicates fold last-wins — the snapshot is a set semantically);
//! mismatches are reported sorted by internal `order_id`, then
//! `clOrdId`. The venue status word is normalized (case, `_`/`-`
//! separators) and mapped through [`venue_status_of`], covering Bybit
//! ("Cancelled", "PartiallyFilled") and OKX ("canceled",
//! "partially_filled") spellings.

use std::collections::BTreeMap;

use crate::book_ledger::OrderLedger;
use crate::order::OrderStatus;

/// What kind of disagreement a [`Mismatch`] describes.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum MismatchKind {
    /// The venue works an order absent from the local ledger (unknown or
    /// missing `clOrdId` echo).
    MissingLocal,
    /// Locally open, but the venue snapshot does not contain it.
    MissingVenue,
    /// Both sides know the order, statuses disagree.
    StatusDivergence,
}

/// One venue open-order report — the reconciliation input row.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct VenueOrderReport {
    /// Our `clOrdId` (Bybit `orderLinkId`) echoed by the venue. Empty when
    /// the venue did not echo one: the report cannot be matched and lands
    /// in [`Reconciliation::mismatches`] as [`MismatchKind::MissingLocal`]
    /// (no silent skip).
    pub cl_ord_id: String,
    /// The venue's own string orderId — ancillary data surfaced in
    /// mismatches for post-mortems; **never** a match key.
    pub venue_order_id: String,
    /// Venue status word (normalized via [`venue_status_of`]).
    pub venue_status: String,
}

impl VenueOrderReport {
    /// A report carrying only the echo and the status word (the venue's
    /// own id unknown/unused).
    pub fn new(cl_ord_id: impl Into<String>, venue_status: impl Into<String>) -> VenueOrderReport {
        VenueOrderReport {
            cl_ord_id: cl_ord_id.into(),
            venue_order_id: String::new(),
            venue_status: venue_status.into(),
        }
    }
}

/// One disagreement between local and venue state.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Mismatch {
    /// Classification.
    pub kind: MismatchKind,
    /// Internal ledger id of the matched order; `0` for a venue report
    /// that could not be tied to a local order ([`MismatchKind::
    /// MissingLocal`]) — the internal id space is private and venues
    /// never echo it.
    pub order_id: u64,
    /// The `clOrdId` on the mismatched row: the venue echo (venue-side
    /// rows) or the local id ([`MismatchKind::MissingVenue`]); `None`
    /// when the venue report carried no echo at all.
    pub cl_ord_id: Option<String>,
    /// The venue's own orderId when the report carried one; `None` for
    /// locally-driven rows.
    pub venue_order_id: Option<String>,
    /// Local status; `None` when the ledger does not know the order
    /// ([`MismatchKind::MissingLocal`]).
    pub local_status: Option<OrderStatus>,
    /// Venue status word; `None` when the venue snapshot lacks the order
    /// ([`MismatchKind::MissingVenue`]).
    pub venue_status: Option<String>,
}

impl core::fmt::Display for Mismatch {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(
            f,
            "{:?}(id {}, clOrdId {:?}, venue id {:?}: local={:?}, venue={:?})",
            self.kind,
            self.order_id,
            self.cl_ord_id,
            self.venue_order_id,
            self.local_status,
            self.venue_status
        )
    }
}

/// Result of one reconciliation pass.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Reconciliation {
    /// Locally open orders at snapshot time.
    pub local_open: u64,
    /// Venue open orders at snapshot time (distinct reports).
    pub venue_open: u64,
    /// All differences, ascending `order_id` (then `clOrdId`).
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

/// Reconcile the local ledger against a venue open-order snapshot, keyed
/// by the echoed `clOrdId` (review R2.3).
///
/// Reports fold by `clOrdId` (last wins); reports with an empty echo
/// cannot be keyed and are each reported as [`MismatchKind::MissingLocal`].
/// Output is deterministic: mismatches sorted by ascending internal order
/// id, then `clOrdId`.
pub fn reconcile(local: &OrderLedger, venue_orders: &[VenueOrderReport]) -> Reconciliation {
    let mut mismatches = Vec::new();
    // Echo-keyed fold (last wins) + a count of key-less reports.
    let mut venue: BTreeMap<&str, &VenueOrderReport> = BTreeMap::new();
    let mut keyless = 0usize;
    for report in venue_orders {
        if report.cl_ord_id.is_empty() {
            keyless += 1;
            mismatches.push(Mismatch {
                kind: MismatchKind::MissingLocal,
                order_id: 0,
                cl_ord_id: None,
                venue_order_id: Some(report.venue_order_id.clone()),
                local_status: None,
                venue_status: Some(report.venue_status.clone()),
            });
        } else {
            venue.insert(report.cl_ord_id.as_str(), report);
        }
    }

    // Venue side: every echoed order must exist locally, be open, and
    // carry a compatible status.
    for (clordid, report) in &venue {
        let consistent = match local.find_by_clordid(clordid) {
            None => {
                mismatches.push(Mismatch {
                    kind: MismatchKind::MissingLocal,
                    order_id: 0,
                    cl_ord_id: Some((*clordid).to_string()),
                    venue_order_id: Some(report.venue_order_id.clone()),
                    local_status: None,
                    venue_status: Some(report.venue_status.clone()),
                });
                continue;
            }
            Some(o) => {
                if o.status.is_terminal() {
                    // We closed it; the venue still lists it open.
                    false
                } else {
                    match venue_status_of(&report.venue_status) {
                        // Unknown vocabulary or a terminal word for an
                        // order the venue still lists open: divergence.
                        None => false,
                        Some(v) if v.is_terminal() => false,
                        // Cancel in flight: venue may report any open state.
                        Some(_) if o.status == OrderStatus::PendingCancel => true,
                        Some(v) => v == o.status,
                    }
                }
            }
        };
        if !consistent {
            let o = local.find_by_clordid(clordid).expect("matched above");
            mismatches.push(Mismatch {
                kind: MismatchKind::StatusDivergence,
                order_id: o.order_id,
                cl_ord_id: Some((*clordid).to_string()),
                venue_order_id: Some(report.venue_order_id.clone()),
                local_status: Some(o.status),
                venue_status: Some(report.venue_status.clone()),
            });
        }
    }

    // Local side: every locally-open order must appear in the venue echo.
    for o in local.open_orders() {
        if !venue.contains_key(o.client_order_id.as_str()) {
            mismatches.push(Mismatch {
                kind: MismatchKind::MissingVenue,
                order_id: o.order_id,
                cl_ord_id: Some(o.client_order_id.clone()),
                venue_order_id: None,
                local_status: Some(o.status),
                venue_status: None,
            });
        }
    }

    // Deterministic order: ascending internal id, then clOrdId (the
    // venue-side pass walks ids in clOrdId order; the local-side pass in
    // ledger-id order — the two need not interleave sorted).
    mismatches.sort_by(|a, b| {
        a.order_id
            .cmp(&b.order_id)
            .then(a.cl_ord_id.cmp(&b.cl_ord_id))
    });

    Reconciliation {
        local_open: local.total_open() as u64,
        venue_open: (venue.len() + keyless) as u64,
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

    // 9 (R2.3): venue reports keyed by echoed clOrdId — correct matches
    // and mismatches; the venue's own orderId rides along as ancillary
    // data only.
    #[test]
    fn reconcile_by_clordid() {
        let mut led = OrderLedger::new();
        let _id1 = place_and_ack(&mut led, "rec-1");
        let id2 = place_and_ack(&mut led, "rec-2");
        // venue snapshot: only rec-1 echoed, still New; plus a foreign order
        let venue = vec![
            VenueOrderReport {
                cl_ord_id: "rec-1".to_string(),
                venue_order_id: "V-77".to_string(),
                venue_status: "New".to_string(),
            },
            VenueOrderReport {
                cl_ord_id: "foreign".to_string(),
                venue_order_id: "V-99".to_string(),
                venue_status: "Filled".to_string(),
            },
        ];
        let rec = reconcile(&led, &venue);
        assert_eq!(rec.local_open, 2);
        assert_eq!(rec.venue_open, 2);
        assert!(!rec.is_clean());
        assert_eq!(rec.mismatches.len(), 2);
        // sort contract: ascending internal id — id-0 (unmatched venue
        // rows) come first, then known-id rows
        // unknown to local (foreign venue order) → MissingLocal, and the
        // internal id is *not* guessed from the venue id
        assert_eq!(rec.mismatches[0].kind, MismatchKind::MissingLocal);
        assert_eq!(rec.mismatches[0].order_id, 0);
        assert_eq!(rec.mismatches[0].cl_ord_id.as_deref(), Some("foreign"));
        assert_eq!(rec.mismatches[0].venue_order_id.as_deref(), Some("V-99"));
        assert_eq!(rec.mismatches[0].local_status, None);
        assert_eq!(rec.mismatches[0].venue_status.as_deref(), Some("Filled"));
        // missing from venue (rec-2 not echoed)
        assert_eq!(rec.mismatches[1].kind, MismatchKind::MissingVenue);
        assert_eq!(rec.mismatches[1].order_id, id2);
        assert_eq!(rec.mismatches[1].cl_ord_id.as_deref(), Some("rec-2"));
        assert_eq!(rec.mismatches[1].venue_order_id, None);
        assert_eq!(rec.mismatches[1].local_status, Some(OrderStatus::New));
        assert_eq!(rec.mismatches[1].venue_status, None);

        // matched rows carry the internal id resolved via clordid_index
        let mut led2 = OrderLedger::new();
        let m1 = place_and_ack(&mut led2, "div-1");
        let m2 = place_and_ack(&mut led2, "div-2");
        let venue = vec![
            VenueOrderReport::new("div-1", "PartiallyFilled"), // missed fill event
            VenueOrderReport::new("div-2", "New"),
        ];
        let rec = reconcile(&led2, &venue);
        assert_eq!(rec.mismatches.len(), 1);
        assert_eq!(rec.mismatches[0].kind, MismatchKind::StatusDivergence);
        assert_eq!(rec.mismatches[0].order_id, m1, "resolved via clordid_index");
        assert_eq!(rec.mismatches[0].local_status, Some(OrderStatus::New));
        assert_eq!(
            rec.mismatches[0].venue_status.as_deref(),
            Some("PartiallyFilled")
        );
        let _ = m2;

        // divergence: venue closed div-1 (filled) while we hold it open
        let venue = vec![VenueOrderReport::new("div-1", "Filled")];
        let rec = reconcile(&led2, &venue);
        assert_eq!(rec.mismatches[0].kind, MismatchKind::StatusDivergence);

        // divergence: unknown venue vocabulary
        let venue = vec![VenueOrderReport::new("div-1", "triggered")];
        let rec = reconcile(&led2, &venue);
        assert_eq!(rec.mismatches[0].kind, MismatchKind::StatusDivergence);

        // divergence: our terminal order still sits in the venue open list
        led2.on_cancel(m1).unwrap();
        led2.on_cancel(m1).unwrap(); // Cancelled
        let venue = vec![VenueOrderReport::new("div-1", "New")];
        let rec = reconcile(&led2, &venue);
        assert_eq!(rec.mismatches[0].kind, MismatchKind::StatusDivergence);
        assert_eq!(rec.mismatches[0].local_status, Some(OrderStatus::Cancelled));
    }

    // 9b (R2.3): a report with NO echoed clOrdId cannot be matched — it
    // is reported as MissingLocal (never a silent skip), with the venue's
    // own id preserved for post-mortem; the rest of the pass is unaffected.
    #[test]
    fn report_without_clordid_is_unmatched() {
        let mut led = OrderLedger::new();
        let id1 = place_and_ack(&mut led, "rec-a");
        let venue = vec![
            VenueOrderReport {
                cl_ord_id: String::new(),
                venue_order_id: "V-1".to_string(),
                venue_status: "New".to_string(),
            },
            VenueOrderReport::new("rec-a", "New"), // matches
        ];
        let rec = reconcile(&led, &venue);
        assert_eq!(rec.venue_open, 2, "key-less reports still count as open");
        assert_eq!(rec.mismatches.len(), 1);
        assert_eq!(rec.mismatches[0].kind, MismatchKind::MissingLocal);
        assert_eq!(rec.mismatches[0].order_id, 0);
        assert_eq!(rec.mismatches[0].cl_ord_id, None, "no echo — no guess");
        assert_eq!(rec.mismatches[0].venue_order_id.as_deref(), Some("V-1"));
        // and the locally-open order whose echo matches stays clean
        assert_eq!(rec.mismatches[0].venue_status.as_deref(), Some("New"));
        let rec = reconcile(&led, &[VenueOrderReport::new("rec-a", "New")]);
        assert!(rec.is_clean());
        assert_eq!(rec.local_open, 1);
        let _ = id1;
    }

    // 10. Matching states (including a `PendingCancel` in flight against
    // a venue `New`) → clean reconciliation, 0 mismatches.
    #[test]
    fn reconcile_clean_when_matching() {
        let mut led = OrderLedger::new();
        let id1 = place_and_ack(&mut led, "clean-1");
        let _id2 = place_and_ack(&mut led, "clean-2");
        let id3 = place_and_ack(&mut led, "clean-3");
        led.on_partial_fill(id1, 300).unwrap(); // local PartialFill
        led.on_cancel(id3).unwrap(); // cancel in flight (PendingCancel)
        let venue = vec![
            VenueOrderReport::new("clean-1", "PartiallyFilled"),
            VenueOrderReport::new("clean-2", "New"),
            VenueOrderReport::new("clean-3", "New"), // venue has not acked the cancel yet
        ];
        let rec = reconcile(&led, &venue);
        assert!(rec.is_clean(), "unexpected: {:?}", rec.mismatches);
        assert_eq!(rec.mismatches.len(), 0);
        assert_eq!(rec.local_open, 3);
        assert_eq!(rec.venue_open, 3);
        // Bybit vs OKX spelling must not matter
        let venue_okx = vec![
            VenueOrderReport::new("clean-1", "partially_filled"),
            VenueOrderReport::new("clean-2", "live"),
            VenueOrderReport::new("clean-3", "created"),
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

    // Extra: duplicate echoes fold last-wins; empty local ledger makes
    // every echo MissingLocal; Display renders all fields.
    #[test]
    fn fold_and_display() {
        let mut led = OrderLedger::new();
        place_and_ack(&mut led, "fold-1");
        led.on_cancel(led.id_by_clordid("fold-1").unwrap()).unwrap();
        led.on_cancel(led.id_by_clordid("fold-1").unwrap()).unwrap(); // Cancelled — not open, no MissingVenue side
        let venue = vec![
            VenueOrderReport::new("fold-1", "New"),
            VenueOrderReport::new("fold-1", "Live"), // duplicate echo: last wins
        ];
        let rec = reconcile(&led, &venue);
        assert_eq!(rec.venue_open, 1, "echoes fold (snapshot is a set)");
        assert_eq!(rec.mismatches.len(), 1, "terminal local + venue-open");
        assert_eq!(rec.mismatches[0].venue_status.as_deref(), Some("Live"));

        let empty = OrderLedger::new();
        let rec = reconcile(
            &empty,
            &[
                VenueOrderReport::new("x", "New"),
                VenueOrderReport::new("y", "Open"),
            ],
        );
        assert_eq!(rec.mismatches.len(), 2);
        assert!(rec
            .mismatches
            .iter()
            .all(|m| m.kind == MismatchKind::MissingLocal));
        // ascending clOrdId among id-0 rows
        assert_eq!(rec.mismatches[0].cl_ord_id.as_deref(), Some("x"));
        let rendered = format!("{}", rec.mismatches[0]);
        assert!(
            rendered.contains("x"),
            "Display carries the echo: {rendered}"
        );
        assert!(rendered.contains("MissingLocal"));
    }
}
