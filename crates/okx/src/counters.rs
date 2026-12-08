//! Data-quality counters and the reader/controller shared cell.
//!
//! Contract (mirror of the bybit adapter): parse failures and sequence
//! anomalies are **never silent** — every anomaly class increments exactly
//! one counter here, observable from the feed controller
//! ([`crate::OkxFeed::counters`]). `internal_drops` is the
//! proof-of-no-drop counter: the reader never discards a parsed event (a
//! full queue blocks reads → TCP backpressure), so it must stay 0; if any
//! future code path ever discarded data internally, it would have to
//! increment this and fail the tests.

use std::sync::{Arc, Mutex};

use crate::state::AdapterState;

/// Every anomaly/event class the adapter tracks (all monotonic, u64).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// Raw WS text frames received.
    pub ws_frames: u64,
    /// Non-text (binary) WS frames — protocol anomaly on the JSON public
    /// channels, counted, never silently ignored.
    pub unexpected_frames: u64,
    /// Parse failures (malformed JSON / schema violation) — message
    /// skipped, counted, never a panic.
    pub malformed_messages: u64,
    /// Successful subscribe acks (`event:"subscribe"`).
    pub subscribe_acks: u64,
    /// Subscribe acks refused / errors naming our subscription.
    pub subscribe_failures: u64,
    /// `event:"error"` frames received (session torn down after).
    pub error_events: u64,
    /// `event:"notice"` frames received — informational venue
    /// announcements (e.g. port-retirement code 64010). No action.
    pub notice_events: u64,
    /// Books pushes with `action:"snapshot"` (the primary sync path).
    pub ws_snapshots: u64,
    /// Book levels applied through book events (mapping sanity).
    pub book_updates: u64,
    /// Empty-levels books pushes (the OKX ~60 s keepalive shape:
    /// `asks:[]`, `bids:[]`, `seqId == prevSeqId`) — counted, not emitted
    /// (no book information; liveness is handled by the silence watch).
    pub book_keepalives: u64,
    /// Buffered updates dropped because they predate the applied snapshot
    /// (sequence at/below it).
    pub stale_buffered_updates: u64,
    /// Updates dropped as non-monotonic in Live (`prevSeqId < last_seq`,
    /// or `seqId <= last_seq` on the fallback path).
    pub non_monotonic_seqid: u64,
    /// `FeedItem::Gap` markers emitted (Buffering replay + Live windows).
    pub seq_gaps: u64,
    /// Sync-cycle restarts caused by buffer overflow (re-subscribe, loud).
    pub sync_buffer_overflows: u64,
    /// Re-subscribes sent (checksum failure / overflow restart).
    pub resubscribes: u64,
    /// Books pushes carrying a checksum != 0 (nonzero = the checksum is
    /// actually usable; the current wire deprecates it to a fixed 0).
    pub checksums_seen: u64,
    /// Books pushes carrying the deprecated fixed `checksum: 0` —
    /// verification skipped (docs: use seqId/prevSeqId continuity).
    pub checksums_skipped_zero: u64,
    /// Checksums verified OK against the session's local merged book.
    pub checksums_verified: u64,
    /// Checksum mismatches (docs recipe: counter + re-subscribe for a
    /// fresh snapshot). Must stay 0 unless OKX ships a checksum bug or we
    /// drift from the documented CRC32 recipe.
    pub checksum_failures: u64,
    /// Defensive clears of the checksum book state (size guard tripped —
    /// schema anomaly upstream; verification degrades until the next
    /// snapshot). Bounded-growth proof: the map can never exceed the
    /// venue's own level count between snapshots + this guard.
    pub book_state_clears: u64,
    /// Application pings sent (`{"op":"ping"}`).
    pub pings_sent: u64,
    /// Silence/pong timeouts that tore a session down.
    pub silence_disconnects: u64,
    /// Sessions torn down by transport errors (io / server close / OKX
    /// error event) — distinct from silence, same
    /// `Disconnected{ConnectionLost}` mapping.
    pub transport_disconnects: u64,
    /// Successful WS connects after the first (reconnects).
    pub reconnects: u64,
    /// Failed connect attempts (before any session).
    pub connect_failures: u64,
    /// Trade events emitted.
    pub trades_received: u64,
    /// `FeedEvent::Funding` samples emitted (non-empty `fundingRate`).
    pub funding_emitted: u64,
    /// Funding-rate pushes with an empty `fundingRate` (documented wire
    /// state, e.g. `nextFundingRate:""` style gaps in the current cycle).
    pub funding_empty: u64,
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
