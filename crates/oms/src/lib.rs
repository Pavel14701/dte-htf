//! `dte-oms` — order management system (`HTF_PLAN` III.2).
//!
//! The OMS is the **authoritative local record** of every order we sent:
//! what we believe each venue holds on our behalf, and what has been
//! filled. It is a *ledger*, not an execution engine — it never talks to
//! the network; adapters feed venue events in, strategies read state out.
//!
//! Contents:
//! * [`order`] — the [`Order`] record and the [`OrderStatus`] vocabulary;
//! * [`book_ledger`] — [`OrderLedger`]: monotone ids, `clOrdId` index
//!   (idempotency), linear status transitions, incremental partial fills,
//!   counted race outcomes, structural invariants;
//! * [`idempotency`] — [`IdempotencyGuard`]: pre-send duplicate rejection
//!   (send timeout → safe retry with the same `clOrdId`);
//! * [`reconcile`] — periodic local-vs-venue comparison with mismatch
//!   classification (`MissingLocal` / `MissingVenue` / `StatusDivergence`);
//! * [`error`] — the [`OmsError`] taxonomy.
//!
//! Design rules (mirroring the workspace kernel):
//! * integer math only — `price_raw` / `qty_raw` are fixed-point `i64`
//!   (`dte-core::fixed` scales), fill accumulation is checked, overfill
//!   surfaces as an error instead of wrapping;
//! * deterministic containers — `BTreeMap`/`BTreeSet` only, iteration
//!   order is ascending `order_id` / `clOrdId`; no `HashMap` anywhere;
//! * safe Rust — `#![deny(unsafe_code)]`;
//! * errors are the contract for races: a cancel that lost against a fill
//!   returns [`OmsError::AlreadyFilled`] and is **counted, not fatal**
//!   («cancel отправлен → fill → cancel ack — корректная склейка»).
//!
//! Status machine (the only legal transitions — everything else is an
//! [`OmsError::InvalidTransition`]):
//!
//! ```text
//! PendingNew → New → PartialFill → Filled
//!     │    │     │        │
//!     │    │     └─→ PendingCancel ─→ Cancelled      (cancel request, then ack)
//!     │    └──────────────┴─ fills may land on PendingNew too (R2.2: the
//!     │                     venue's fill can beat the ack — venue ordering)
//!     └─→ Cancelled                                   (cancel beat the ack)
//!     (any active state) → Rejected                   (incl. post-trade rejects)
//! ```
//!
//! The `PendingNew` fill edge is the documented **venue-ordering
//! assumption** (review R2.2): on crypto venues the private-WS fill of an
//! aggressive order can arrive before (or without) the `New` ack. The
//! position stays the sum of fills; a late ack on the partially filled
//! order is a loud [`OmsError::InvalidTransition`]. There is still **no**
//! `New → Filled` / `PendingNew → Filled` shortcut via `on_fill`.
//!
//! A fill on an order with `PendingCancel` **wins the race** — the order
//! becomes `PartialFill`/`Filled` and the later cancel ack surfaces as
//! [`OmsError::AlreadyFilled`]. The position (sum of fills) never changes
//! through a lost cancel.
//!
//! STP note: self-trade-prevention mode is a strategy-level concern
//! (`HTF_PLAN` II.4.12); the OMS records whatever fills the venue reports
//! (including STP-matched ones) and keeps the accounting exact.
//!
//! ```
//! use dte_core::book::Side;
//! use dte_oms::{IdempotencyGuard, Order, OrderLedger, OrderStatus};
//!
//! let mut ledger = OrderLedger::new();
//! let mut guard = IdempotencyGuard::new();
//! let clordid = "ord-1";
//!
//! // Send-time idempotency: a timeout retry reuses the same clOrdId
//! // (the stamp is the caller's monotone ns clock, for retention gc).
//! if guard.check_and_insert(clordid, 1) {
//!     let id = ledger
//!         .place(Order::new(clordid, Side::Bid, 47_684_500, 1_000, 1))
//!         .unwrap();
//!     ledger.on_ack(id).unwrap();
//!     ledger.on_partial_fill(id, 400).unwrap();
//!     assert_eq!(ledger.get(id).unwrap().status, OrderStatus::PartialFill);
//!     assert_eq!(ledger.get(id).unwrap().remaining_qty_raw(), 600);
//! }
//! ```

#![warn(missing_docs)]
#![deny(unsafe_code)]

pub mod book_ledger;
pub mod error;
pub mod idempotency;
pub mod order;
pub mod reconcile;

pub use book_ledger::{LedgerStats, OrderLedger};
pub use error::OmsError;
pub use idempotency::IdempotencyGuard;
pub use order::{Order, OrderStatus};
pub use reconcile::{
    reconcile, venue_status_of, Mismatch, MismatchKind, Reconciliation, VenueOrderReport,
};
