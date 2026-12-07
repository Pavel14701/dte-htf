//! `dte-core` — the deterministic kernel (`HTF_PLAN` Этап I.3).
//!
//! Contents:
//! * [`fixed`] — fixed-point `Price`/`Qty`/`Tick` (i64) with an exact
//!   decimal-string parser (no floats anywhere — replay is bit-for-bit);
//! * [`book`] — flat-array L2 order book, zero-qty delete, truncated-depth
//!   handling, incremental invariants, `state_hash` determinism anchor;
//! * [`events`] — venue-agnostic event model: inline hot-path deltas +
//!   explicit boxed slow path for snapshots/bursts;
//! * [`alloc`] — counting allocator for the zero-alloc CI gate.
//!
//! Hard rules enforced by review + tests: no `HashMap`/`BTreeMap` on the hot
//! path, no heap allocation on the hot path, no `dyn` dispatch on the hot
//! path, no floats in decision-relevant math, checked arithmetic on every
//! accumulation (`total_qty` included — corruption must surface as
//! `BookError::Overflow`, never wrap).
//!
//! **The kernel is safe Rust**: `#![deny(unsafe_code)]` crate-wide, with the
//! single scoped exception of the counting allocator.

#![warn(missing_docs)]
#![deny(unsafe_code)]
#![forbid(unsafe_op_in_unsafe_fn)]

#[allow(unsafe_code)]
pub mod alloc;
pub mod book;
pub mod events;
pub mod fixed;

pub use book::{ApplyOutcome, BookError, OrderBook, Side, MAX_LEVELS};
pub use events::{
    Aggressor, BookBatch, BookDelta, BookUpdate, FeedEvent, FixedVec, FundingSample, RefPrice,
    Trade, Ts, UpdateKind, MAX_UPDATES_PER_EVENT,
};
pub use fixed::{parse_fixed, FixedError, Price, Qty, Tick, PRICE_SCALE, QTY_SCALE};
