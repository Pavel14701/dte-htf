//! Connection/sync lifecycle state: [`AdapterState`] and the adapter's
//! reconnect-backoff wrapper. The silence/ping watchdog
//! ([`SilenceWatch`]) and the backoff algorithm itself are shared with
//! the bybit adapter via `dte-venue` (review K2 — deduplicated; the
//! per-venue jitter seed constant is pinned HERE, so both adapters'
//! reconnect schedules stay independently reproducible).
//!
//! State machine, per connection lifecycle:
//!
//! ```text
//! Disconnected ──connect ok──▶ Connecting ──subscribe ack──▶ Buffering
//!      ▲                                                        │
//!      │                              first books push (action:"snapshot")
//!      │                              — OKX tells us EXPLICITLY     ▼
//!      ▼                                                       Syncing
//!   (socket lost / silence / pong timeout / error event /           │ replay
//!    buf-overflow strikes exhausted)                                ▼
//!                                                                Live ──▶ (gaps, checksum, resub)
//! ```
//!
//! Buffering is normally **brief** on OKX: the server pushes the full
//! snapshot itself (no REST race), so the window only covers updates that
//! slip in between the subscribe ack and the snapshot push. The state and
//! the bounded buffer are kept anyway — the connect-race is real (channel
//! fan-out order is not contractually snapshot-first) and the buffer
//! keeps that window honest and bounded.

use std::time::Duration;

pub use dte_venue::backoff;
pub use dte_venue::silence::{SilenceWatch, WatchVerdict};

/// Adapter lifecycle state, tracked per connection; observable via
/// [`OkxFeed::state`](crate::OkxFeed::state).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum AdapterState {
    /// No connection (initial / between reconnect attempts).
    #[default]
    Disconnected,
    /// TCP+TLS+WS handshake in progress (subscribe sent right after).
    Connecting,
    /// Connected, subscribed; book updates arriving before the explicit
    /// snapshot are buffered (bounded, order preserved).
    Buffering,
    /// Snapshot received: Replace emitted, buffered updates replayed in
    /// order. Transient.
    Syncing,
    /// Steady state: updates applied directly; `seqId` discontinuities
    /// declared via `FeedItem::Gap`, checksum failures → re-subscribe.
    Live,
}

impl AdapterState {
    /// Name for logs/metrics.
    pub const fn name(self) -> &'static str {
        match self {
            AdapterState::Disconnected => "Disconnected",
            AdapterState::Connecting => "Connecting",
            AdapterState::Buffering => "Buffering",
            AdapterState::Syncing => "Syncing",
            AdapterState::Live => "Live",
        }
    }
}

/// Action the session asks of the reader thread.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SessionAction {
    /// Nothing to do.
    None,
    /// Re-send the subscribe frame (checksum-failure recovery per the OKX
    /// docs — a fresh snapshot follows; also the buffer-overflow restart).
    Resubscribe,
    /// Tear the session down (OKX `event:"error"`, subscribe refused, or
    /// re-subscribe strikes exhausted) → reader emits
    /// `Disconnected{ConnectionLost}` and reconnects with backoff.
    TearDown,
}

/// Fixed xorshift seed base for the deterministic jitter PRNG (no
/// wall-clock entropy — reconnect schedules are reproducible in replay).
/// Kept per-venue (bybit pins a different constant): exact reconnect
/// schedules stay identical to the pre-K2 inline implementation.
const JITTER_SEED_BASE: u64 = 0x5017_CAFE_9E53_1D1D;

/// Reconnect backoff: `initial × 2^attempt`, capped at `cap`, with
/// deterministic ±10 % jitter — the shared `dte-venue` algorithm seeded
/// with this adapter's constant (K2).
pub fn backoff_delay(initial: Duration, cap: Duration, attempt: u32) -> Duration {
    backoff::backoff_delay(JITTER_SEED_BASE, initial, cap, attempt)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_names_stable() {
        assert_eq!(AdapterState::default(), AdapterState::Disconnected);
        assert_eq!(AdapterState::Live.name(), "Live");
        assert_eq!(AdapterState::Buffering.name(), "Buffering");
    }

    #[test]
    fn backoff_wrapper_pins_the_venue_seed() {
        // The wrapper delegates to the shared algorithm with the okx
        // seed base — exact draws stay identical to the pre-K2 inline
        // implementation (same seed, same mix, same contract).
        let d = backoff_delay(Duration::from_secs(1), Duration::from_secs(60), 3);
        assert_eq!(
            d,
            dte_venue::backoff::backoff_delay(
                0x5017_CAFE_9E53_1D1D,
                Duration::from_secs(1),
                Duration::from_secs(60),
                3
            )
        );
        assert!(d > Duration::ZERO);
    }
}
