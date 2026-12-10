//! Gates — drawdown kill switch (Этап III.3.2): depth kill, velocity
//! kill, reset. Equity figures are unit-less i128 (any caller domain
//! works — ratios are scale-invariant, including the backtester's x2-mid
//! domain).

use dte_risk::{check_drawdown, DrawdownStatus, KillSwitch, PositionLimits};

const DD_PCT: f64 = 2.0;
const VELOCITY_SECS: u64 = 30;
const NS: i128 = 1_000_000_000;
const PEAK: i128 = 1_000_000;

/// Gate: equity drops exactly 2% from the peak *slowly* (hours apart) →
/// kill. The velocity window (30 s) never sees a 2-point growth, so the
/// diagnosis is the depth kill.
#[test]
fn drawdown_kill_at_threshold() {
    // -0.5%, -1.0%, -2.0% at one-hour steps.
    let curve = [
        (0i64, PEAK),
        (3_600 * NS as i64, 995_000),
        (7_200 * NS as i64, 990_000),
        (10_800 * NS as i64, 980_000),
    ];
    let limits = PositionLimits::default();
    let status = check_drawdown(&curve, &limits);
    assert_eq!(
        status,
        DrawdownStatus::DepthKilled {
            peak_raw: PEAK,
            equity_raw: 980_000,
            drawdown_pct: 2.0
        }
    );
    assert!(status.is_killed());

    // Just under the threshold stays healthy.
    let near = check_drawdown(&[(0, PEAK), (3_600 * NS as i64, 980_001)], &limits);
    assert!(!near.is_killed());

    // Same event, streaming form: the KillSwitch fires exactly on the
    // -2% sample (inclusive threshold comparison).
    let mut ks = KillSwitch::default();
    assert!(!ks.check(PEAK, PEAK, 0, DD_PCT, VELOCITY_SECS));
    assert!(!ks.check(995_000, PEAK, 3_600 * NS as i64, DD_PCT, VELOCITY_SECS));
    assert!(!ks.check(990_000, PEAK, 7_200 * NS as i64, DD_PCT, VELOCITY_SECS));
    assert!(ks.check(980_000, PEAK, 10_800 * NS as i64, DD_PCT, VELOCITY_SECS));
    assert!(ks.is_triggered());
    assert!(ks.reason().contains("depth"), "reason: {}", ks.reason());
    assert_eq!(ks.triggered_at(), 10_800 * NS as i64);

    // A fraction deeper would already have fired on the previous sample
    // (979_900 = -2.01% at t=10_801s would trigger; shown unreachable
    // here because the switch latched at t=10_800s — idempotence).
}

/// Gate: the drawdown grows by ≥2 percentage points *within* the 30 s
/// velocity window → kill, even though the daily/absolute limit story is
/// about speed, not depth. Reported as `VelocityKilled`.
#[test]
fn drawdown_velocity_kill() {
    // -0.05% at t=15 s, then a crash to -2.6% at t=30 s: the window
    // [0 s, 30 s] (inclusive) contains the baseline dd=0, growth 2.6 pts.
    let curve = [
        (0i64, PEAK),
        (15 * NS as i64, 999_500),
        (30 * NS as i64, 974_000),
    ];
    let status = check_drawdown(&curve, &PositionLimits::default());
    assert_eq!(
        status,
        DrawdownStatus::VelocityKilled {
            window_drawdown_pct: 2.6,
            window_secs: 30.0
        }
    );

    // Slow bleed reaching a *larger* depth does NOT velocity-kill: -1%
    // per hour four times in a row → depth diagnosis only.
    let slow = [
        (0i64, PEAK),
        (3_600 * NS as i64, 990_000),
        (7_200 * NS as i64, 980_000),
        (10_800 * NS as i64, 970_000),
    ];
    let status = check_drawdown(&slow, &PositionLimits::default());
    assert!(matches!(status, DrawdownStatus::DepthKilled { .. }));

    // Boundary: a growth of exactly the threshold within the window also
    // kills (inclusive comparison), and a window exactly velocity_secs
    // old still counts as "within".
    let mut exact = vec![(0i64, PEAK), (30 * NS as i64, 980_000)]; // 2.0 pts in 30 s
    let status = check_drawdown(&exact, &PositionLimits::default());
    assert!(matches!(status, DrawdownStatus::VelocityKilled { .. }));

    // One nanosecond past the window the baseline has aged out → the
    // same depth now reports as DepthKilled (slow-crash classification).
    exact[1] = (30 * NS as i64 + 1, 980_000);
    let status = check_drawdown(&exact, &PositionLimits::default());
    assert!(matches!(status, DrawdownStatus::DepthKilled { .. }));

    // Streaming form: same crash through KillSwitch::check.
    let mut ks = KillSwitch::default();
    assert!(!ks.check(PEAK, PEAK, 0, DD_PCT, VELOCITY_SECS));
    assert!(!ks.check(999_500, PEAK, 15 * NS as i64, DD_PCT, VELOCITY_SECS));
    assert!(ks.check(974_000, PEAK, 30 * NS as i64, DD_PCT, VELOCITY_SECS));
    assert!(ks.reason().contains("velocity"), "reason: {}", ks.reason());
}

/// Gate: `reset()` clears the triggered state, reason and trigger time;
/// the switch can then trigger again (weekly fire drill path,
/// HTF_PLAN III.3.2).
#[test]
fn kill_switch_reset() {
    let mut ks = KillSwitch::default();
    assert!(!ks.is_triggered());
    assert_eq!(ks.reason(), "");

    // Trigger a deep drawdown.
    assert!(ks.check(500_000, PEAK, 42, DD_PCT, VELOCITY_SECS));
    assert!(ks.is_triggered());
    assert!(!ks.reason().is_empty());
    assert_eq!(ks.triggered_at(), 42);

    // reset() clears everything.
    ks.reset();
    assert!(!ks.is_triggered());
    assert_eq!(ks.reason(), "");
    assert_eq!(ks.triggered_at(), 0);

    // After reset the switch works normally: healthy sample → false,
    // then it can fire again with a *fresh* reason/time.
    assert!(!ks.check(PEAK, PEAK, 100, DD_PCT, VELOCITY_SECS));
    assert!(ks.check(970_000, PEAK, 130, DD_PCT, VELOCITY_SECS));
    assert!(ks.is_triggered());
    assert_eq!(ks.triggered_at(), 130);
}
