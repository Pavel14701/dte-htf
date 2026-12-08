//! VenueFeed trait — the multi-venue seam (`HTF_PLAN` I.2).

use dte_core::FeedEvent;

/// Venue identifier. Stable small integer so it can ride inside events and
/// fixed-size arrays (no string compare on the hot path).
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct VenueId(pub u8);

impl VenueId {
    /// Primary venue (Bybit) — see `docs/venue.md`.
    pub const BYBIT: VenueId = VenueId(1);
    /// Reference/second venue, assigned in PR №3 (OKX — PR 3b).
    pub const REFERENCE: VenueId = VenueId(2);
}

/// Venue slots tracked by the cross-venue reference-price combiner
/// (`reference::ReferencePrice`, PR 3b). Two venues = primary + reference
/// (`HTF_PLAN` I.2 fair-value input, v1).
pub const MAX_REFERENCE_VENUES: usize = 2;

/// Symbol identifier within a venue registry. Mapping id ↔ venue-specific
/// symbol string lives in the adapter config, never in the hot path.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct SymbolId(pub u16);

/// Why the connection dropped (`FeedItem::Disconnected`).
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum DisconnectReason {
    /// WebSocket closed or heartbeat timed out.
    ConnectionLost,
    /// Venue asked us to reconnect (e.g., 429 backoff exhausted).
    ReconnectRequested,
    /// Sequence state unrecoverable — adapter needs a REST snapshot.
    ResyncRequired,
}

/// One polled item: market data **or** control-plane signal.
///
/// Control-plane variants are the seam the recorder and the runtime need
/// (`HTF_PLAN` I.1: «backpressure = gap-маркер, никакого молчаливого дропа»):
/// a `None` from [`VenueFeed::poll`] strictly means "queue drained", so a
/// WS drop or a sequence gap can never masquerade as an empty queue.
///
/// Symbol scoping: [`FeedItem::Gap`] carries `symbol` — it is the only
/// strictly per-symbol control event (each symbol's sequence gaps
/// independently; the resync target must be unambiguous in a multi-symbol
/// adapter, PR №3). `Disconnected`/`Reconnected`/`Throttled` are
/// connection-level: the poller context (which feed object it came from)
/// identifies the connection, so they stay symbol-free.
///
/// `allow(large_enum_variant)` mirrors `FeedEvent`: the inline market
/// payload is the hot path; boxing it would allocate per tick.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedItem {
    /// Hot path: market data event.
    Market(FeedEvent),
    /// Sequence gap detected on `symbol`: the covered (missing) range is
    /// `[from_seq, to_seq]` **inclusive**, and the next seen event must be
    /// `to_seq + 1` — identical payload semantics to the wire
    /// `WireEvent::Gap` and the Backpressure marker, so the recorder maps
    /// it 1:1 and the replay tracker resumes deterministically. The
    /// replay-validator / recorder must mark the gap and resync — never
    /// silently continue.
    Gap {
        /// Symbol whose sequence gapped.
        symbol: SymbolId,
        /// First missing sequence (last seen = `from_seq - 1`).
        from_seq: u64,
        /// Last missing sequence (next seen = `to_seq + 1`).
        to_seq: u64,
    },
    /// Connection dropped; the adapter reconnects on its own.
    Disconnected {
        /// Why the connection dropped.
        reason: DisconnectReason,
    },
    /// Reconnected. `needs_snapshot = true` → deltas are not trusted until
    /// a REST snapshot was applied.
    Reconnected {
        /// Whether deltas require a REST snapshot first.
        needs_snapshot: bool,
    },
    /// Rate-limit backpressure (`retCode 10006` etc.); the runtime must
    /// slow the loop / the recorder must buffer — drop = gap marker.
    Throttled {
        /// Venue-suggested backoff.
        retry_after_ms: u32,
    },
}

/// Hard compile-time ceiling on the control-plane item size — **both** the
/// bare enum and `Option<FeedItem>` (what `poll()` actually returns;
/// `Option` of a multi-variant enum typically adds a discriminant word —
/// niche optimization does not apply here). Regression guard.
const _: () = assert!(
    core::mem::size_of::<FeedItem>() <= 700,
    "FeedItem inline size regressed — FeedEvent ceiling is 640 B"
);
const _: () = assert!(
    core::mem::size_of::<Option<FeedItem>>() <= core::mem::size_of::<FeedItem>() + 8,
    "Option<FeedItem> grew more than one discriminant word over FeedItem"
);

/// Poll-style market feed.
///
/// Contract:
/// * [`VenueFeed::poll`] returns `None` **only** when the queue is drained
///   (non-blocking hot loop); it must never spin or sleep — that is the
///   runtime's job;
/// * market events carry `ts_local` set **inside** the adapter at receive
///   time;
/// * the trait is object-safety-free by intent: consumers are generic over
///   `F: VenueFeed` and monomorphize (no `dyn` on the hot path, II.2.4);
/// * a venue adapter translates raw wire data into [`FeedEvent`] and enforces
///   venue semantics (absolute vs delta) — `dte-core` stays venue-agnostic;
/// * control-plane state (disconnects, gaps, throttling) is expressed
///   through [`FeedItem`] variants, never through `None`.
pub trait VenueFeed {
    /// Venue this feed delivers.
    fn venue(&self) -> VenueId;

    /// Poll the next item; `None` = queue drained (no event right now).
    fn poll(&mut self) -> Option<FeedItem>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn item_sizes_documented() {
        // Documented layout: FeedItem = 568 B (inline Market(FeedEvent)
        // variant dominates; FeedEvent = 568 with the 16-update window),
        // Option adds one discriminant word. Const asserts above enforce
        // the ceiling; this test pins the arithmetic for future readers.
        assert_eq!(core::mem::size_of::<FeedItem>(), 568);
        assert!(core::mem::size_of::<Option<FeedItem>>() <= 576);
    }
}
