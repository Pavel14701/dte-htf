//! Drawdown kill switch — the independent second risk line
//! (`HTF_PLAN` III.3.2).
//!
//! Streaming counterpart of [`crate::limits::check_drawdown`]: the same
//! two rules (depth from peak, drawdown velocity inside a sliding
//! window), fed one sample per call by the watchdog/supervisor process.
//!
//! Semantics:
//! * **depth kill** — `drawdown_frac(equity_now, peak) >= threshold`;
//! * **velocity kill** — the drawdown fraction *grew* by at least the
//!   threshold within `velocity_secs` ("-2% за 30 секунд → стоп, даже
//!   если дневной лимит не достигнут"). A bounded history of recent
//!   `(ts, drawdown)` samples is kept internally; velocity is checked
//!   before depth at each call (when both fire at once the velocity
//!   diagnosis is the more urgent one).
//!
//! Once triggered the switch is **idempotent**: every further
//! [`KillSwitch::check`] returns `true` and the original reason/time are
//! preserved until an explicit [`KillSwitch::reset`] (the watchdog uses
//! this to keep flatten-and-pause state across restarts of the trading
//! loop).
//!
//! **Allocation boundary**: this type is the second line of defense
//! (watchdog contour), *not* the order path — the reason `String` and
//! the history deque allocate on push. The first-line order gate
//! ([`crate::limits::check_place`]) is allocation-free.
//!
//! **Determinism**: no wall-clock — time comes in as `now_ns` from the
//! caller (sim time in backtests, exchange/monotonic clock in live).
//! All float ops are plain IEEE `f64` in a fixed order.

use std::collections::VecDeque;

use crate::limits::{drawdown_frac, threshold_frac};

/// Number of history samples kept for the velocity window. The window is
/// bounded by *time* (`velocity_secs`); this cap only bounds memory for
/// absurdly high call rates (a watchdog calls at Hz, not MHz). Oldest
/// samples are dropped first — velocity detection stays conservative
/// (fewer baselines ⇒ fewer velocity triggers, never more).
const HISTORY_CAP: usize = 4096;

/// Idempotent drawdown kill switch (depth + velocity).
#[derive(Clone, Debug, Default)]
pub struct KillSwitch {
    triggered: bool,
    trigger_reason: String,
    triggered_at: i64,
    /// Recent `(ts_ns, drawdown_frac)` samples inside the velocity window.
    history: VecDeque<(i64, f64)>,
}

impl KillSwitch {
    /// Feed one equity sample. Returns `true` when the switch is (or has
    /// just been) triggered.
    ///
    /// `equity_peak` is the caller-tracked running peak (the basis the
    /// drawdown is measured against); pass the same basis every call.
    /// A new equity high simply yields drawdown 0. `max_dd_pct` is in
    /// percent; a non-finite/negative threshold is fail-closed (normalizes
    /// to "any drawdown kills"). The velocity window is inclusive:
    /// samples exactly `velocity_secs` old still count.
    pub fn check(
        &mut self,
        equity_now: i128,
        equity_peak: i128,
        now_ns: i64,
        max_dd_pct: f64,
        velocity_secs: u64,
    ) -> bool {
        if self.triggered {
            return true; // idempotent: state frozen at trigger time
        }
        let thresh = threshold_frac(max_dd_pct);
        let window_ns = (velocity_secs as i128).saturating_mul(1_000_000_000);
        let dd = drawdown_frac(equity_now, equity_peak);

        // Age out samples that left the velocity window.
        while let Some(&(old_ts, _)) = self.history.front() {
            if now_ns as i128 - old_ts as i128 > window_ns {
                self.history.pop_front();
            } else {
                break;
            }
        }
        // Velocity first (see module docs): growth from the smallest
        // drawdown inside the window. Linear scan of the bounded history
        // (HISTORY_CAP entries, watchdog-rate calls) — front is the
        // *oldest* sample, not the minimum, so scanning is required.
        let mut baseline: Option<(i64, f64)> = None;
        for &(ts, d) in &self.history {
            if baseline.is_none_or(|(_, min_d)| d < min_d) {
                baseline = Some((ts, d));
            }
        }
        if let Some((base_ts, min_dd)) = baseline {
            if dd - min_dd >= thresh {
                self.trigger(
                    now_ns,
                    format!(
                        "drawdown velocity: dd grew by {:.4}% within {:.3}s (limit {:.4}%)",
                        (dd - min_dd) * 100.0,
                        (now_ns - base_ts) as f64 / 1e9,
                        if max_dd_pct.is_finite() {
                            max_dd_pct
                        } else {
                            0.0
                        },
                    ),
                );
                return true;
            }
        }
        // Depth: drawdown from the running peak at/over the threshold.
        if dd >= thresh {
            self.trigger(
                now_ns,
                format!(
                    "drawdown depth: {:.4}% from peak (limit {:.4}%)",
                    dd * 100.0,
                    if max_dd_pct.is_finite() {
                        max_dd_pct
                    } else {
                        0.0
                    },
                ),
            );
            return true;
        }
        // Record the sample as a future velocity baseline (linear scan is
        // fine: the window holds at most HISTORY_CAP entries and the
        // watchdog calls at low rate).
        self.history.push_back((now_ns, dd));
        if self.history.len() > HISTORY_CAP {
            self.history.pop_front();
        }
        false
    }

    /// Freeze the switch in the triggered state.
    fn trigger(&mut self, now_ns: i64, reason: String) {
        self.triggered = true;
        self.trigger_reason = reason;
        self.triggered_at = now_ns;
        self.history.clear();
    }

    /// Whether the switch has fired and not been reset.
    #[inline]
    pub const fn is_triggered(&self) -> bool {
        self.triggered
    }

    /// Human-readable trigger reason; empty while not triggered.
    pub fn reason(&self) -> &str {
        &self.trigger_reason
    }

    /// Sim/exchange time (ns) of the trigger; 0 while not triggered.
    pub const fn triggered_at(&self) -> i64 {
        self.triggered_at
    }

    /// Clear the triggered state and history. The weekly fire drill
    /// (`HTF_PLAN` III.3.2) exercises exactly this path.
    pub fn reset(&mut self) {
        self.triggered = false;
        self.trigger_reason.clear();
        self.triggered_at = 0;
        self.history.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kill_switch_idempotent_after_trigger() {
        let mut ks = KillSwitch::default();
        assert!(ks.check(500_000, 1_000_000, 0, 2.0, 30));
        assert!(ks.is_triggered());
        let (reason, at) = (ks.reason().to_owned(), ks.triggered_at());
        // Every further check stays triggered, reason/time frozen — even
        // with equity fully recovered (only reset() may clear it).
        assert!(ks.check(1_000_000, 1_000_000, 60_000_000_000, 2.0, 30));
        assert_eq!(ks.reason(), reason);
        assert_eq!(ks.triggered_at(), at);
    }

    #[test]
    fn healthy_samples_do_not_trigger() {
        let mut ks = KillSwitch::default();
        // 0.5% slow drift, an hour apart — under both depth and velocity.
        assert!(!ks.check(1_000_000, 1_000_000, 0, 2.0, 30));
        assert!(!ks.check(997_000, 1_000_000, 3_600_000_000_000, 2.0, 30));
        assert!(!ks.check(995_000, 1_000_000, 7_200_000_000_000, 2.0, 30));
        assert!(ks.reason().is_empty());
    }

    #[test]
    fn velocity_uses_min_drawdown_baseline_not_front() {
        // One 30 s window: dd 0.5% at t=0, recovery to 0.1% at t=10 s
        // (front ≠ minimum), crash to 2.3% at t=20 s → the growth must
        // be measured from the 0.1% baseline (2.2 pts ≥ 2 → velocity).
        let mut ks = KillSwitch::default();
        assert!(!ks.check(995_000, 1_000_000, 0, 2.0, 30));
        assert!(!ks.check(999_000, 1_000_000, 10_000_000_000, 2.0, 30));
        assert!(ks.check(977_000, 1_000_000, 20_000_000_000, 2.0, 30));
        assert!(ks.reason().contains("velocity"), "reason: {}", ks.reason());
        // Elapsed in the reason is measured to the min-dd baseline.
        assert!(ks.reason().contains("10.000s"), "reason: {}", ks.reason());
    }
}
