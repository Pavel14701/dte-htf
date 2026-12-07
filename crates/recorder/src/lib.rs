//! `dte-recorder` — the zero-loss market-data recorder (PR 2a,
//! `docs/recorder_design.md`, decisions R1–R8).
//!
//! One [`Recorder`] writes one symbol's archive directory: `.dte` data
//! files with per-file lineage headers, 65 536-event CRC'd chunks, and
//! `.idx` seek sidecars. Wire bytes come **exclusively** from
//! `dte-recfmt` — this crate owns policy (when to rotate, what to count),
//! never byte layout.
//!
//! FeedItem → wire mapping:
//!
//! | `FeedItem` | wire record | note |
//! |---|---|---|
//! | `Market(FeedEvent::Book)` | `WireEvent::Book` | inline, hot path |
//! | `Market(FeedEvent::BookLarge)` | `WireEvent::BookLarge` | snapshots/bursts, `large_batch` flag |
//! | `Market(Trade/RefPrice/Funding)` | matching wire kind | |
//! | `Gap { from, to }` | `WireEvent::Gap` | inline marker, 1:1 (D6) |
//! | `Disconnected`/`Reconnected`/`Throttled` | — (counters only) | continuity is enforced on read |
//!
//! plus [`Recorder::record_backpressure`] → `WireEvent::Backpressure`
//! (R2: "we dropped" ≠ venue `Gap`; a drop is never silent).
//!
//! Rotation is always on event boundaries (R3), by size or age — whichever
//! first (R4); file names sort lexicographically == temporally (R7).
//! `open` runs crash recovery: a corrupt tail of the last file is
//! truncated to the last valid chunk boundary and counted (R6), the stale
//! `.idx` is rebuilt, appending continues in a fresh chunk.
//!
//! I/O policy: `BufWriter`, no fsync per event; fsync at rotation and
//! close. Steady-state `record()` performs zero heap allocations
//! (counting-allocator gated); `BookLarge` records cost only the boxed
//! batch construction (1..=3 allocs), same policy as `dte-core`.
//!
//! See `crates/recorder/README.md` for the full contract, gate mapping
//! and ignored-test runbooks.

#![warn(missing_docs)]

pub mod config;
mod naming;
mod quality;
mod recorder;
mod recover;

pub use config::RecorderConfig;
pub use quality::{RecordInfo, RecorderQuality, RecorderStats};
pub use recorder::Recorder;
