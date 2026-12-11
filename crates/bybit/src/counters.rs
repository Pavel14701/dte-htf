//! Data-quality counters and the reader/controller shared cell.
//!
//! Contract (`docs/bybit_adapter_design.md`): parse failures and sequence
//! anomalies are **never silent** — every anomaly class increments exactly
//! one counter here, observable from the feed controller
//! ([`BybitFeed::counters`](crate::BybitFeed::counters)). `internal_drops`
//! is the proof-of-no-drop counter: the reader never discards a parsed
//! event (a full queue blocks the reader → TCP backpressure), so it must
//! stay 0; if any future code path ever discarded data internally, it
//! would have to increment this and fail the tests.

use std::sync::{Arc, Mutex};

use crate::state::AdapterState;

/// Every anomaly/event class the adapter tracks (all monotonic, u64).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// Raw WS text frames received.
    pub ws_frames: u64,
    /// Non-text (binary) WS frames — protocol anomaly on Bybit, counted,
    /// never silently ignored.
    pub unexpected_frames: u64,
    /// Parse failures (malformed JSON / schema violation) — message
    /// skipped, counted, never a panic.
    pub malformed_messages: u64,
    /// Subscribe acks with `success: false` (session torn down after).
    pub subscribe_failures: u64,
    /// Successful subscribe acks.
    pub subscribe_acks: u64,
    /// WS orderbook snapshots received (primary sync path).
    pub ws_snapshots: u64,
    /// REST snapshot recovery fetches attempted (Live gap > threshold).
    pub rest_resyncs: u64,
    /// REST snapshot fetches that failed (gap marker stays; loud).
    pub rest_fetch_failures: u64,
    /// Buffered deltas dropped because they predate the applied snapshot
    /// (`u <= snapshot.u`).
    pub stale_buffered_deltas: u64,
    /// Deltas dropped as non-monotonic in Live (`u <= last_u`).
    pub non_monotonic_u: u64,
    /// Deltas dropped right after a REST resync because the fresh snapshot
    /// already covers them (`u <= rest.u`).
    ///
    /// Reserved since R1 (async REST recovery): the fetch no longer blocks
    /// the reader inside the gap window, so deltas arriving during the
    /// window are applied (the delivered Replace supersedes them) instead
    /// of being dropped — nothing increments this today. Kept for counter
    /// surface stability.
    pub post_resync_stale_drops: u64,
    /// `FeedItem::Gap` markers emitted (Buffering replay + Live windows).
    pub gaps_emitted: u64,
    /// Sync-cycle restarts caused by `u == 1` (Bybit forced snapshot).
    pub forced_resyncs: u64,
    /// Sync-buffer overflows (restart the cycle + re-subscribe, loud).
    pub sync_buffer_overflows: u64,
    /// Application pings sent.
    pub pings_sent: u64,
    /// Silence/pong timeouts that tore a session down.
    pub silence_disconnects: u64,
    /// Sessions torn down by transport errors (io / server close) —
    /// distinct from silence (different diagnostics, same
    /// `Disconnected{ConnectionLost}` mapping).
    pub transport_disconnects: u64,
    /// Successful WS connects after the first (reconnects).
    pub reconnects: u64,
    /// Failed connect attempts (before any session).
    pub connect_failures: u64,
    /// Book updates applied through book events (mapping sanity).
    pub book_updates: u64,
    /// Trade events emitted.
    pub trades_received: u64,
    /// Tickers messages received (any shape; with or without funding /
    /// price fields — the no-op counter for pushes with neither).
    pub ticker_updates_seen: u64,
    /// `FeedEvent::RefPrice` samples emitted from tickers.
    pub ref_prices_emitted: u64,
    /// `FeedEvent::Funding` samples emitted (only on `fundingRate` field).
    pub funding_emitted: u64,
    /// Proof-of-no-drop: must stay 0 (see module docs).
    pub internal_drops: u64,
}

/// Adapter state + counters shared between the reader thread and the
/// controller (`state()`/`counters()` accessors).
#[derive(Debug, Default)]
pub struct Shared {
    /// Current connection/sync lifecycle state.
    pub state: AdapterState,
    /// Data-quality counters.
    pub counters: Counters,
}

/// Arc'd shared cell type.
pub type SharedCell = Arc<Mutex<Shared>>;

/// Snapshot the shared cell into `(state, counters)`; poison-tolerant (a
/// panicked reader must not take the controller down with it).
pub fn read_shared(shared: &SharedCell) -> (AdapterState, Counters) {
    let g = shared.lock().unwrap_or_else(|e| e.into_inner());
    (g.state, g.counters)
}

/// Update the shared cell; poison-tolerant.
pub fn write_shared<F: FnOnce(&mut Shared)>(shared: &SharedCell, f: F) {
    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
    f(&mut g);
}
