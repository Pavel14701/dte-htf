//! Connection/sync lifecycle state (B2/B4): [`AdapterState`] and the
//! adapter's reconnect-backoff wrapper. The silence/ping watchdog
//! ([`SilenceWatch`]) and the backoff algorithm itself are shared with
//! the okx adapter via `dte-venue` (review K2 — deduplicated; the
//! per-venue jitter seed constant is pinned HERE, so both adapters'
//! reconnect schedules stay independently reproducible).
//!
//! State machine (B2), per connection lifecycle:
//!
//! ```text
//! Disconnected ──connect ok──▶ Connecting ──subscribe sent──▶ Buffering
//!      ▲                                                        │
//!      │                                     WS snapshot (type:"snapshot")
//!      │                                                        ▼
//!      ▼                                                     Syncing
//!   (socket lost / silence / pong timeout / buf-overflow restart) │ replay
//!                                                                 ▼
//!                                                              Live ──▶ (gaps, u==1)
//! ```

use std::time::Duration;

pub use dte_venue::backoff;
pub use dte_venue::silence::{SilenceWatch, WatchVerdict};

/// Adapter lifecycle state, tracked per connection; observable via
/// [`BybitFeed::state`](crate::BybitFeed::state).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum AdapterState {
    /// No connection (initial / between reconnect attempts).
    #[default]
    Disconnected,
    /// TCP+TLS+WS handshake in progress (subscribe sent right after).
    Connecting,
    /// Connected, subscribed; deltas arriving before the snapshot are
    /// buffered (bounded, order preserved).
    Buffering,
    /// Snapshot received: Replace emitted, buffered deltas with
    /// `u > snapshot.u` replayed in order. Transient.
    Syncing,
    /// Steady state: deltas applied directly; u-gaps declared via
    /// `FeedItem::Gap`, big gaps recovered via the REST snapshot.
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
    /// Re-send the subscribe frame (sync-cycle restart after buffer
    /// overflow or a `u == 1` forced resync; Bybit pushes a fresh
    /// snapshot on re-subscribe).
    Resubscribe,
}

/// Fixed xorshift seed base for the deterministic jitter PRNG (B4: no
/// wall-clock entropy — reconnect schedules are reproducible in replay).
/// Kept per-venue (okx pins a different constant): exact reconnect
/// schedules stay identical to the pre-K2 inline implementation.
const JITTER_SEED_BASE: u64 = 0xD1B5_A1A5_9E53_1D1D;

/// Reconnect backoff (B4): `initial × 2^attempt`, capped at `cap`, with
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
    }

    #[test]
    fn backoff_wrapper_pins_the_venue_seed() {
        // The wrapper delegates to the shared algorithm with the bybit
        // seed base — exact draws stay identical to the pre-K2 inline
        // implementation (same seed, same mix, same contract).
        let d = backoff_delay(Duration::from_secs(1), Duration::from_secs(60), 3);
        assert_eq!(
            d,
            dte_venue::backoff::backoff_delay(
                0xD1B5_A1A5_9E53_1D1D,
                Duration::from_secs(1),
                Duration::from_secs(60),
                3
            )
        );
        assert!(d > Duration::ZERO);
    }
}
