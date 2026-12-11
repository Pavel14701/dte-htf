//! Ping/silence watchdog shared by the venue adapters (review K2: the
//! bybit and okx readers carried byte-identical copies — one
//! implementation here, both adapters re-export it).
//!
//! All times are unix-anchored ns from
//! [`MonotonicNs`](crate::timesync::MonotonicNs) — injectable for offline
//! tests. Rules:
//! * any inbound frame refreshes `last_inbound_ns` and counts as activity;
//! * a `{"op":"ping"}` goes out every `ping_interval_ns` while no ping is
//!   awaiting its pong;
//! * silence longer than `silence_timeout_ns`, **or** a ping still
//!   unanswered a full `ping_interval_ns` after it was sent → `Lost`.

use std::time::Duration;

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

/// Ping/silence watchdog (B4).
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

#[cfg(test)]
mod tests {
    use super::*;

    const S: i64 = 1_000_000_000;

    #[test]
    fn silence_triggers_lost() {
        let mut w = SilenceWatch::new(0, Duration::from_secs(20), Duration::from_secs(30));
        w.on_frame(5 * S);
        assert_eq!(w.check(19 * S), WatchVerdict::Fine);
        // ping interval elapsed → send ping
        assert_eq!(w.check(20 * S + 1), WatchVerdict::NeedPing);
        w.on_ping_sent(20 * S + 1);
        // pending pong but still inside its grace interval; silence 15 s < 30 s
        assert_eq!(w.check(30 * S), WatchVerdict::Fine);
        // ping unanswered a full interval → lost
        assert_eq!(w.check(20 * S + 1 + 20 * S), WatchVerdict::Lost);
    }

    #[test]
    fn silence_only_rule_fires_at_timeout() {
        // Ping interval (100 s) longer than the silence timeout (30 s) so
        // the NeedPing path never interferes — this isolates the silence
        // rule: any inbound frame inside the window, Lost just past it.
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
        // Steady traffic: answer every ping due, silence never fires even
        // over many intervals.
        for t in 3..399i64 {
            w.on_frame(t * S);
            if w.check(t * S) == WatchVerdict::NeedPing {
                w.on_ping_sent(t * S);
                w.on_pong();
            }
        }
        // Inside the interval since the last ping, right after a frame.
        assert_eq!(w.check(399 * S), WatchVerdict::Fine);
    }

    #[test]
    fn throttled_mode_only_runs_ping_schedule() {
        // During full-queue cycles the read side is parked: an unanswered
        // pong (pending across many intervals) and stale inbound evidence
        // must NOT declare the connection lost — the reader keeps writing
        // pings on schedule until the queue drains and normal checks
        // resume.
        let mut w = SilenceWatch::new(0, Duration::from_secs(1), Duration::from_millis(500));
        w.on_ping_sent(0);
        w.on_frame(1);
        // Would be Lost under normal checks (pong pending 10× interval,
        // silence 40× timeout); throttled mode stays alive and keeps
        // firing pings on schedule.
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
            w.on_ping_sent(t); // the reader sends them
        }
        assert_eq!(w.check_throttled(100 * S + 5 * S / 10), WatchVerdict::Fine);
    }
}
