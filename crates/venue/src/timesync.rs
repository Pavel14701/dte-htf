//! Time-sync manager v0 (`HTF_PLAN` I.1/I.2: NTP/PTP offset + межпотоковый
//! clock skew мониторинг).
//!
//! v0 scope: in-process registry of clock sources (chrony on the VPS reports
//! offset to the poller; feed adapters record per-stream skew). Alarm policy
//! is fixed and **latching**: |offset| beyond `alarm_threshold_ns` flips the
//! source to `Degraded` and the latch survives good samples until an explicit
//! [`TimeSyncManager::ack_alarm`] (human/runbook action). [`SyncState`]
//! returned by [`TimeSyncManager::record_offset`] is the **effective** state
//! — `Degraded` while latched — so a caller branching on it can never
//! silently continue degrading.
//!
//! Arithmetic is **saturating** throughout: a garbage sample from chronyc
//! must clamp, not panic (`i64::MIN.abs()` would panic even in release) or
//! wrap. Staging deployment (Linux VPS): chrony with `rtcsync` disabled,
//! hardware timestamping where available; this manager consumes
//! `chronyc tracking` offsets every second.

/// Number of trackable clock sources (venue feeds + system clock) — small
/// fixed array, no heap. `SourceId` must be `< MAX_SYNC_SOURCES`; out-of-range
/// ids are a **programmer bug** and panic in **both** profiles (a silent
/// modulo-fold would make two sources share state — the exact class of
/// quiet corruption this kernel forbids).
pub const MAX_SYNC_SOURCES: usize = 8;

/// Clock source handle. Valid range: `0..MAX_SYNC_SOURCES`.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct SourceId(pub u8);

impl SourceId {
    /// System clock driven by chrony/PTP.
    pub const SYSTEM: SourceId = SourceId(0);
    /// Bybit market-data WS stream.
    pub const BYBIT_FEED: SourceId = SourceId(1);
    /// Reference venue feed (PR №3).
    pub const REFERENCE_FEED: SourceId = SourceId(2);
}

/// Health of one clock source — **effective** state, i.e. what the strategy
/// runtime should act on right now.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum SyncState {
    /// |offset| ≤ warn threshold **and** no latched alarm.
    Healthy,
    /// warn < |offset| ≤ alarm threshold (no latch yet).
    Warn,
    /// |offset| > alarm threshold, **or** a previously latched alarm has not
    /// been acknowledged yet.
    Degraded,
}

/// Offset record for one source.
#[derive(Copy, Clone, Debug, Default)]
struct SourceState {
    /// Last reported offset (source − local), ns. `None` before the first
    /// sample (tracked by `seen`).
    last_offset_ns: i64,
    /// EWMA of offset, ns (α = 1/16, saturating integer arithmetic).
    ewma_offset_ns: i64,
    /// Whether we have seen a sample.
    seen: bool,
    /// Alarm latch: cleared only by an explicit acknowledge.
    latched_alarm: bool,
}

/// Registry + alarm logic. Copy-free, fixed arrays.
pub struct TimeSyncManager {
    sources: [SourceState; MAX_SYNC_SOURCES],
    warn_threshold_ns: i64,
    alarm_threshold_ns: i64,
}

impl TimeSyncManager {
    /// Manager with fixed thresholds (defaults per `docs/budgets.md` §3:
    /// warn 100 µs, alarm 1 ms).
    pub fn new() -> TimeSyncManager {
        TimeSyncManager {
            sources: [SourceState::default(); MAX_SYNC_SOURCES],
            warn_threshold_ns: 100_000,
            alarm_threshold_ns: 1_000_000,
        }
    }

    /// Overridden thresholds (tests / stricter ops config).
    pub fn with_thresholds(warn_ns: i64, alarm_ns: i64) -> TimeSyncManager {
        TimeSyncManager {
            sources: [SourceState::default(); MAX_SYNC_SOURCES],
            warn_threshold_ns: warn_ns,
            alarm_threshold_ns: alarm_ns,
        }
    }

    /// Record a fresh offset sample; returns the **effective** state for the
    /// strategy runtime: `Degraded` while the alarm latch is set, even on a
    /// clean sample — flapping stays visible until [`ack_alarm`](Self::ack_alarm).
    pub fn record_offset(&mut self, source: SourceId, offset_ns: i64) -> SyncState {
        let idx = self.idx(source);
        let s = &mut self.sources[idx];
        // Saturating EWMA: new = old + (x - old) / 16. A garbage sample
        // (i64::MAX from a broken chronyc) clamps instead of wrapping.
        if s.seen {
            let delta = offset_ns.saturating_sub(s.ewma_offset_ns);
            s.ewma_offset_ns = s.ewma_offset_ns.saturating_add(delta / 16);
        } else {
            s.ewma_offset_ns = offset_ns;
            s.seen = true;
        }
        s.last_offset_ns = offset_ns;
        let abs = offset_ns.saturating_abs();
        if abs > self.alarm_threshold_ns {
            s.latched_alarm = true;
        }
        // Effective state: latch dominates everything.
        if s.latched_alarm {
            SyncState::Degraded
        } else if abs > self.warn_threshold_ns {
            SyncState::Warn
        } else {
            SyncState::Healthy
        }
    }

    /// Current latched alarm for a source.
    pub fn is_latched(&self, source: SourceId) -> bool {
        self.sources[self.idx(source)].latched_alarm
    }

    /// Clear the latch after a human/runbook action.
    pub fn ack_alarm(&mut self, source: SourceId) {
        self.sources[self.idx(source)].latched_alarm = false;
    }

    /// Last raw offset of a source; `None` before the first sample —
    /// callers must not confuse "no data" with "offset 0".
    pub fn last_offset(&self, source: SourceId) -> Option<i64> {
        let s = &self.sources[self.idx(source)];
        if s.seen {
            Some(s.last_offset_ns)
        } else {
            None
        }
    }

    /// |EWMA offset(a) − EWMA offset(b)| — межисточниковый skew (I.1).
    /// Two feeds whose offsets diverge imply relative skew even when both
    /// look healthy against the system clock. Saturating: garbage EWMA
    /// values clamp instead of wrapping through zero.
    pub fn skew_between(&self, a: SourceId, b: SourceId) -> i64 {
        let sa = self.sources[self.idx(a)].ewma_offset_ns;
        let sb = self.sources[self.idx(b)].ewma_offset_ns;
        sa.saturating_sub(sb).saturating_abs()
    }

    /// Any source latched? (Single cheap poll for the runtime loop.)
    pub fn any_latched(&self) -> bool {
        self.sources.iter().any(|s| s.latched_alarm)
    }

    /// Indexed slot for a source. Out-of-range ids are a **programmer bug,
    /// not data** — checked in **both** profiles: a silent modulo-fold in
    /// release would make two sources share state. Call frequency is ~1/s
    /// (chrony poller), not hot path; the failure branch is `#[cold]`. If
    /// `SourceId` ever starts arriving from config/network, this must
    /// become a validated constructor — panic on config input = downtime.
    #[inline]
    fn idx(&self, source: SourceId) -> usize {
        let raw = source.0 as usize;
        if raw >= MAX_SYNC_SOURCES {
            source_out_of_range(raw);
        }
        raw
    }
}

impl Default for TimeSyncManager {
    fn default() -> Self {
        TimeSyncManager::new()
    }
}

/// Cold failure path for an out-of-range [`SourceId`] — keeps the hot
/// `idx` branch tiny and documents intent: this fires on a programmer
/// error, never on runtime data.
#[cold]
#[inline(never)]
fn source_out_of_range(raw: usize) -> ! {
    panic!(
        "SourceId {raw} out of range (0..{MAX_SYNC_SOURCES}) — programmer error, not data: two sources would silently share state"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn effective_state_degrades_until_ack() {
        let mut m = TimeSyncManager::with_thresholds(100_000, 1_000_000);
        assert_eq!(
            m.record_offset(SourceId::BYBIT_FEED, 5_000),
            SyncState::Healthy
        );
        assert_eq!(
            m.record_offset(SourceId::BYBIT_FEED, 300_000),
            SyncState::Warn
        );
        assert_eq!(
            m.record_offset(SourceId::BYBIT_FEED, 2_000_000),
            SyncState::Degraded
        );
        assert!(m.is_latched(SourceId::BYBIT_FEED));
        // Effective state stays Degraded on a clean sample while latched —
        // a caller branching on the return value cannot silently continue.
        assert_eq!(
            m.record_offset(SourceId::BYBIT_FEED, 0),
            SyncState::Degraded
        );
        assert!(m.is_latched(SourceId::BYBIT_FEED));
        m.ack_alarm(SourceId::BYBIT_FEED);
        assert!(!m.is_latched(SourceId::BYBIT_FEED));
        assert_eq!(m.record_offset(SourceId::BYBIT_FEED, 0), SyncState::Healthy);
        assert!(!m.any_latched());
    }

    #[test]
    fn skew_between_sources() {
        let mut m = TimeSyncManager::new();
        m.record_offset(SourceId::BYBIT_FEED, 500_000);
        m.record_offset(SourceId::REFERENCE_FEED, -700_000);
        // EWMA converges toward the first sample; skew must exceed 0 and be
        // bounded by |a|+|b|.
        let skew = m.skew_between(SourceId::BYBIT_FEED, SourceId::REFERENCE_FEED);
        assert!(skew > 0);
        assert!(skew <= 1_200_000);
    }

    #[test]
    fn garbage_samples_saturate_not_panic() {
        let mut m = TimeSyncManager::new();
        // i64::MIN: plain .abs() would panic even in release.
        assert_eq!(
            m.record_offset(SourceId::BYBIT_FEED, i64::MIN),
            SyncState::Degraded
        );
        // Saturating EWMA keeps subsequent math finite.
        assert_eq!(
            m.record_offset(SourceId::BYBIT_FEED, i64::MAX),
            SyncState::Degraded
        );
        assert!(m.skew_between(SourceId::BYBIT_FEED, SourceId::SYSTEM) < i64::MAX);
    }

    #[test]
    fn last_offset_distinguishes_no_sample_from_zero() {
        let mut m = TimeSyncManager::new();
        assert_eq!(m.last_offset(SourceId::REFERENCE_FEED), None);
        m.record_offset(SourceId::REFERENCE_FEED, 42);
        assert_eq!(m.last_offset(SourceId::REFERENCE_FEED), Some(42));
    }

    #[test]
    #[should_panic(expected = "out of range")]
    fn out_of_range_source_id_panics_in_both_profiles() {
        // Programmer bug, not data: must be loud in release too —
        // the checked paths are only honest if corruption cannot hide.
        let mut m = TimeSyncManager::new();
        m.record_offset(SourceId(255), 0);
    }
}
