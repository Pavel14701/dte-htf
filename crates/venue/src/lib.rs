//! `dte-venue` — venue abstraction (`HTF_PLAN` I.2).
//!
//! Architectural rule: strategies and `dte-core` are generic over
//! [`VenueFeed`], never over a concrete exchange. Each venue is a separate
//! crate (or module) implementing the trait; monomorphization keeps the hot
//! path `dyn`-free.

#![warn(missing_docs)]

pub mod feed;
pub mod reference;
pub mod synthetic;
pub mod timesync;

pub use feed::{DisconnectReason, FeedItem, SymbolId, VenueFeed, VenueId, MAX_REFERENCE_VENUES};
pub use reference::{ReferenceMid, ReferencePrice, ReferenceQuote};
pub use synthetic::SyntheticFeed;
pub use timesync::{SourceId, SyncState, TimeSyncManager, MAX_SYNC_SOURCES};
