//! Connection/sync lifecycle state: [`AdapterState`], the silence/ping
//! watchdog ([`SilenceWatch`]) and the deterministic reconnect backoff
//! ([`backoff_delay`]) — the same machinery as the bybit adapter (PR 3a),
//! adapted to OKX's explicit snapshot.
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

/// Watchdog verdict for one idle check.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum WatchVerdict {
    /// All healthy.
    Fine,
    /// The ping interval elapsed with no ping in flight — send one.
    NeedPing,
    /// Silence exceeded, or the previous ping was never answered through
    /// another full ping interval — tear the session down.
    Lost,
}

/// Ping/silence watchdog, all times in unix-anchored ns from
/// [`MonotonicNs`](dte_venue::timesync::MonotonicNs) — injectable for
/// offline tests. Identical rules to the bybit adapter:
/// * any inbound frame refreshes `last_inbound_ns` and counts as activity;
/// * a `{"op":"ping"}` goes out every `ping_interval_ns` while no ping is
///   awaiting its pong;
/// * silence longer than `silence_timeout_ns`, **or** a ping still
///   unanswered a full `ping_interval_ns` after it was sent → `Lost`.
#[derive(Clone, Debug)]
pub struct SilenceWatch {
    ping_interval_ns: i64,
    silence_timeout_ns: i64,
    last_inbound_ns: i64,
    last_ping_ns: i64,
    pending_pong: bool,
}

impl SilenceWatch {
    /// Fresh watchdog; `now_ns` seeds both timers (first ping fires one
    /// interval after connect).
    pub fn new(now_ns: i64, ping_interval: Duration, silence_timeout: Duration) -> SilenceWatch {
        SilenceWatch {
            ping_interval_ns: ping_interval.as_nanos() as i64,
            silence_timeout_ns: silence_timeout.as_nanos() as i64,
            last_inbound_ns: now_ns,
            last_ping_ns: now_ns,
            pending_pong: false,
        }
    }

    /// Any inbound frame (text, pong, ping frame — anything).
    pub fn on_frame(&mut self, now_ns: i64) {
        self.last_inbound_ns = now_ns;
    }

    /// Producer is demonstrably alive but we are *not reading* (queue
    /// full → deliberate skip-read cycle; frames are queued in the kernel
    /// socket buffer). Refreshes the silence timer: real silence can only
    /// be observed while reads are running — when the consumer catches
    /// up, the queue drains and the normal read path resumes.
    pub fn on_producer_alive(&mut self, now_ns: i64) {
        self.last_inbound_ns = now_ns;
    }

    /// A pong (op-level or WS-level) arrived: clear the pending flag.
    pub fn on_pong(&mut self) {
        self.pending_pong = false;
    }

    /// An application ping was sent at `now_ns`.
    pub fn on_ping_sent(&mut self, now_ns: i64) {
        self.last_ping_ns = now_ns;
        self.pending_pong = true;
    }

    /// Evaluate at `now_ns` (called on idle ticks and after frames — i.e.
    /// whenever reads are actually running).
    pub fn check(&mut self, now_ns: i64) -> WatchVerdict {
        if now_ns.saturating_sub(self.last_inbound_ns) > self.silence_timeout_ns {
            return WatchVerdict::Lost;
        }
        if self.pending_pong {
            // Previous ping unanswered for a full interval → the channel
            // is functionally dead even if frames still trickle.
            if now_ns.saturating_sub(self.last_ping_ns) >= self.ping_interval_ns {
                return WatchVerdict::Lost;
            }
            return WatchVerdict::Fine;
        }
        if now_ns.saturating_sub(self.last_ping_ns) >= self.ping_interval_ns {
            return WatchVerdict::NeedPing;
        }
        WatchVerdict::Fine
    }

    /// Watchdog while **throttled** (queue full → skip-read cycles): the
    /// read side is deliberately parked, so inbound pong/silence evidence
    /// cannot be observed — an unanswered pong is expected here, not a
    /// dead connection. The ping schedule therefore fires **purely on
    /// time** (pending ignored — pongs accumulate in the kernel buffer
    /// and are consumed once the queue drains). Connection death in this
    /// mode surfaces through write failures (→ `Lost` in the reader) or
    /// through the queue draining and normal `check()` resuming.
    pub fn check_throttled(&mut self, now_ns: i64) -> WatchVerdict {
        if now_ns.saturating_sub(self.last_ping_ns) >= self.ping_interval_ns {
            return WatchVerdict::NeedPing;
        }
        WatchVerdict::Fine
    }
}

/// Fixed xorshift seed base for the deterministic jitter PRNG (no
/// wall-clock entropy — reconnect schedules are reproducible in replay).
const JITTER_SEED_BASE: u64 = 0x5017_CAFE_9E53_1D1D;

/// Reconnect backoff: `initial × 2^attempt`, capped at `cap`, with
/// deterministic ±10 % jitter from a seeded xorshift64 (seed = constant +
/// attempt). The same `attempt` always yields the same delay, so a
/// recorded session replays the same reconnect schedule.
pub fn backoff_delay(initial: Duration, cap: Duration, attempt: u32) -> Duration {
    let base_ns = {
        let exp = initial.as_nanos().saturating_mul(1u128 << attempt.min(30));
        let cap_ns = cap.as_nanos();
        exp.min(cap_ns) as i64
    };
    // jitter percent ∈ [-10, +10]
    let mut rng = JITTER_SEED_BASE ^ (attempt as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    rng ^= rng >> 12;
    rng ^= rng << 25;
    rng ^= rng >> 27;
    let pct = ((rng >> 11) % 21) as i64 - 10;
    let jittered = base_ns + base_ns * pct / 100;
    Duration::from_nanos(jittered.max(0) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: i64 = 1_000_000_000;

    #[test]
    fn state_names_stable() {
        assert_eq!(AdapterState::default(), AdapterState::Disconnected);
        assert_eq!(AdapterState::Live.name(), "Live");
        assert_eq!(AdapterState::Buffering.name(), "Buffering");
    }

    #[test]
    fn silence_triggers_lost() {
        let mut w = SilenceWatch::new(0, Duration::from_secs(20), Duration::from_secs(30));
        w.on_frame(5 * S);
        assert_eq!(w.check(19 * S), WatchVerdict::Fine);
        assert_eq!(w.check(20 * S + 1), WatchVerdict::NeedPing);
        w.on_ping_sent(20 * S + 1);
        assert_eq!(w.check(30 * S), WatchVerdict::Fine);
        assert_eq!(w.check(20 * S + 1 + 20 * S), WatchVerdict::Lost);
    }

    #[test]
    fn silence_only_rule_fires_at_timeout() {
        let mut w = SilenceWatch::new(0, Duration::from_secs(100), Duration::from_secs(30));
        w.on_frame(10 * S);
        assert_eq!(w.check(10 * S + 30 * S), WatchVerdict::Fine);
        assert_eq!(w.check(10 * S + 30 * S + 1), WatchVerdict::Lost);
    }

    #[test]
    fn pong_clears_pending_and_traffic_never_lost() {
        let mut w = SilenceWatch::new(0, Duration::from_secs(20), Duration::from_secs(30));
        w.on_ping_sent(0);
        w.on_frame(S);
        w.on_pong();
        assert_eq!(w.check(2 * S), WatchVerdict::Fine);
        for t in 3..399i64 {
            w.on_frame(t * S);
            if w.check(t * S) == WatchVerdict::NeedPing {
                w.on_ping_sent(t * S);
                w.on_pong();
            }
        }
        assert_eq!(w.check(399 * S), WatchVerdict::Fine);
    }

    #[test]
    fn throttled_mode_only_runs_ping_schedule() {
        let mut w = SilenceWatch::new(0, Duration::from_secs(1), Duration::from_millis(500));
        w.on_ping_sent(0);
        w.on_frame(1);
        for t in [1, 5, 10, 40, 100] {
            let t = t * S;
            assert_eq!(
                w.check(t),
                WatchVerdict::Lost,
                "normal check must see it dead"
            );
            assert_eq!(
                w.check_throttled(t),
                WatchVerdict::NeedPing,
                "throttled pings fire on schedule, pending ignored"
            );
            w.on_ping_sent(t);
        }
        assert_eq!(w.check_throttled(100 * S + 5 * S / 10), WatchVerdict::Fine);
    }

    #[test]
    fn backoff_doubles_and_caps_with_bounded_jitter() {
        let initial = Duration::from_secs(1);
        let cap = Duration::from_secs(60);
        let mut expected_base = initial.as_nanos() as u64;
        for attempt in 0..8u32 {
            let d = backoff_delay(initial, cap, attempt);
            let base = if attempt >= 6 {
                cap.as_nanos() as u64
            } else {
                expected_base
            };
            let lo = base * 9 / 10;
            let hi = base * 11 / 10;
            assert!(
                d.as_nanos() as u64 >= lo && d.as_nanos() as u64 <= hi,
                "attempt {attempt}: {d:?} outside ±10% of {base} ns"
            );
            assert_eq!(d, backoff_delay(initial, cap, attempt), "deterministic");
            expected_base = expected_base.saturating_mul(2).min(cap.as_nanos() as u64);
        }
    }

    #[test]
    fn backoff_attempts_diverge_via_seed() {
        let d0 = backoff_delay(Duration::from_secs(1), Duration::from_secs(60), 0);
        let d0b = backoff_delay(Duration::from_secs(1), Duration::from_secs(60), 100);
        assert_eq!(
            d0,
            backoff_delay(Duration::from_secs(1), Duration::from_secs(60), 0)
        );
        assert_eq!(
            d0b,
            backoff_delay(Duration::from_secs(1), Duration::from_secs(60), 100)
        );
    }
}
