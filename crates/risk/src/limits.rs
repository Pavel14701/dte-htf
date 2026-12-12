//! Order-path position limits — the first risk line (`HTF_PLAN` III.3.1).
//!
//! Two entry points:
//! * [`check_place`] — synchronous gate in the order path. Pure integer
//!   arithmetic (`i128` intermediates, no overflow possible for `i64`
//!   inputs: `i64::MAX² = 2¹²⁶ < i128::MAX`), zero allocation, no hidden
//!   state — deterministic by construction and safe to call per order.
//! * [`check_drawdown`] — batch gate over an equity curve (as produced by
//!   `dte-backtester`'s [`SimReport`](https://docs.rs/dte-backtester)
//!   `equity_curve: Vec<(ts_ns, equity)>`, x2-mid domain included — the
//!   drawdown *ratio* is invariant to a constant scale of both axes).
//!
//! ## Units
//!
//! * `pos_raw` / `qty_raw` — base coin, raw fixed units (scale 1e-6,
//!   `dte-core::fixed::QTY_SCALE`). `qty_raw` is **signed**: positive =
//!   buy, negative = sell (a reducing order therefore always passes the
//!   position check — a risk gate must never block a de-risking flow).
//! * `price_raw` — quote currency, raw fixed units (scale 1e-4).
//! * `max_notional_raw` — raw fixed-point notional (1e-4 USDT scale; renamed from max_notional_raw per review K4: the name claimed USD but the value is raw). The per-order
//!   notional `|qty|·price` lives at scale 1e-10 USDT (1e-6 · 1e-4);
//!   the limit is bridged with an exact `×10⁶` integer multiply.
//! * equity samples — `i128`, caller's domain (`SimReport` uses x2-mid);
//!   only the ratio enters the kill decision.
//!
//! ## Check order (fixed precedence, deterministic)
//!
//! 1. [`LimitViolation::PositionExceeded`] — `|pos + qty| > max_position_raw`;
//! 2. [`LimitViolation::NotionalExceeded`] — `|qty|·price > max_notional_raw`;
//! 3. [`LimitViolation::MaxOrders`] — `open_orders ≥ max_orders_per_symbol`
//!    (Bybit caps active orders at 500/symbol, `docs/venue.md` §5).
//!
//! [`LimitViolation::DrawdownKilled`] and [`LimitViolation::RateLimited`]
//! are produced upstream (kill switch / send token bucket) and exist here
//! so a single [`LimitCheck`] type flows through the whole order path.

use core::fmt;

/// Position / order limits for one symbol (Этап III.3.1).
///
/// `Default` carries the project contract values (`docs/budgets.md`,
/// `docs/venue.md`, `HTF_PLAN` III.3.2) — see the crate README table.
#[derive(Copy, Clone, Debug, PartialEq)]
pub struct PositionLimits {
    /// Max `|position|` in base-coin raw units (0.02 BTC = `20_000`).
    pub max_position_raw: i64,
    /// Max notional per order, USDT × 1e-4 (price scale).
    pub max_notional_raw: i64,
    /// Max active orders per symbol (Bybit: 500, `docs/venue.md` §5).
    pub max_orders_per_symbol: u32,
    /// Drawdown kill threshold, percent from peak equity (2.0 = -2%).
    pub max_drawdown_pct: f64,
    /// Drawdown velocity window in seconds: a drawdown that *grows* by
    /// `max_drawdown_pct` percentage points inside this window kills
    /// regardless of the absolute depth (HTF_PLAN III.3.2: "-2% за 30
    /// секунд → стоп").
    pub drawdown_velocity_secs: u64,
}

impl Default for PositionLimits {
    fn default() -> Self {
        PositionLimits {
            max_position_raw: 20_000,      // 0.02 BTC at qty scale 1e-6
            max_notional_raw: 500_000_000, // $50k/order (on-exchange cap, venue.md §10)
            max_orders_per_symbol: 500,    // Bybit active-order cap, venue.md §5
            max_drawdown_pct: 2.0,         // HTF_PLAN III.3.2
            drawdown_velocity_secs: 30,    // HTF_PLAN III.3.2
        }
    }
}

/// Why a check failed. Unit variants on purpose: the runner maps them to
/// reject records / alerts one-to-one.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum LimitViolation {
    /// `|pos + qty|` would exceed `max_position_raw`.
    PositionExceeded,
    /// `|qty| · price` would exceed `max_notional_raw`.
    NotionalExceeded,
    /// Equity drawdown (depth or velocity) breached the kill threshold.
    DrawdownKilled,
    /// Open-order count at the venue cap — a new order would exceed it.
    MaxOrders,
    /// Send-rate token bucket empty (upstream check, same enum for the
    /// whole order path).
    RateLimited,
}

impl fmt::Display for LimitViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            LimitViolation::PositionExceeded => "position limit exceeded",
            LimitViolation::NotionalExceeded => "order notional exceeded",
            LimitViolation::DrawdownKilled => "drawdown kill switch",
            LimitViolation::MaxOrders => "max open orders reached",
            LimitViolation::RateLimited => "order send rate limited",
        };
        f.write_str(s)
    }
}

/// Result of one limit check. `passed == true` always carries
/// `reason == None`; `passed == false` always carries `Some(violation)`
/// (pinned by `limit_check_proptest`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct LimitCheck {
    /// Whether the action may proceed.
    pub passed: bool,
    /// Violation reason, `None` exactly when `passed`.
    pub reason: Option<LimitViolation>,
}

impl LimitCheck {
    /// The check-free pass (const: usable in `const`/`static` contexts).
    pub const PASS: LimitCheck = LimitCheck {
        passed: true,
        reason: None,
    };

    /// A failed check with the given reason.
    #[inline]
    pub const fn fail(reason: LimitViolation) -> LimitCheck {
        LimitCheck {
            passed: false,
            reason: Some(reason),
        }
    }
}

/// First-line order gate (`HTF_PLAN` III.3.1): max position, max notional
/// per order, max open orders. See the [module docs](self) for units and
/// the fixed check precedence.
///
/// Precondition: `price_raw >= 0` (a non-positive price is a strategy
/// contract violation rejected upstream, not a risk-limit matter).
#[inline]
#[must_use]
pub fn check_place(
    pos_raw: i64,
    qty_raw: i64,
    price_raw: i64,
    limits: &PositionLimits,
    open_orders: u32,
) -> LimitCheck {
    // Position: signed qty — a reducing order always passes. i128
    // intermediate: `i64 + i64` cannot overflow.
    let new_pos = pos_raw as i128 + qty_raw as i128;
    if new_pos.abs() > limits.max_position_raw as i128 {
        return LimitCheck::fail(LimitViolation::PositionExceeded);
    }
    // Per-order notional at 1e-10 USDT; limit bridged exactly ×10⁶
    // (USDT × 1e-4 → 1e-10 USDT). |i64| · |i64| < 2¹²⁶ — no overflow.
    let notional = (qty_raw as i128).abs() * price_raw as i128;
    let notional_cap = limits.max_notional_raw as i128 * 1_000_000;
    if notional > notional_cap {
        return LimitCheck::fail(LimitViolation::NotionalExceeded);
    }
    // Open orders: placing one more must stay within the venue cap.
    if open_orders >= limits.max_orders_per_symbol {
        return LimitCheck::fail(LimitViolation::MaxOrders);
    }
    LimitCheck::PASS
}

/// Outcome of a batch drawdown check over an equity curve.
#[derive(Copy, Clone, Debug, PartialEq)]
pub enum DrawdownStatus {
    /// No kill threshold was reached anywhere in the curve.
    Healthy {
        /// Highest equity seen (caller's domain, raw units).
        peak_raw: i128,
        /// Largest drawdown from the running peak, in percent.
        drawdown_pct: f64,
    },
    /// Depth kill: drawdown from the running peak reached
    /// `max_drawdown_pct` *slowly* (no velocity-window growth matched).
    DepthKilled {
        /// Peak the drawdown is measured against.
        peak_raw: i128,
        /// Equity at the kill sample.
        equity_raw: i128,
        /// Drawdown at the kill sample, percent from the peak.
        drawdown_pct: f64,
    },
    /// Velocity kill (`HTF_PLAN` III.3.2): drawdown *grew* by at least
    /// `max_drawdown_pct` percentage points within
    /// `drawdown_velocity_secs` — stop even if the absolute daily limit
    /// has not been reached.
    VelocityKilled {
        /// Drawdown growth inside the window, percentage points.
        window_drawdown_pct: f64,
        /// Elapsed time from the window baseline to the kill sample, seconds.
        window_secs: f64,
    },
}

impl DrawdownStatus {
    /// True for both kill variants.
    #[inline]
    pub const fn is_killed(&self) -> bool {
        matches!(
            self,
            DrawdownStatus::DepthKilled { .. } | DrawdownStatus::VelocityKilled { .. }
        )
    }
}

impl fmt::Display for DrawdownStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DrawdownStatus::Healthy {
                drawdown_pct,
                peak_raw,
            } => write!(f, "healthy: dd {drawdown_pct:.4}% (peak {peak_raw})"),
            DrawdownStatus::DepthKilled {
                drawdown_pct,
                equity_raw,
                ..
            } => write!(f, "depth kill: dd {drawdown_pct:.4}% (equity {equity_raw})"),
            DrawdownStatus::VelocityKilled {
                window_drawdown_pct,
                window_secs,
            } => write!(
                f,
                "velocity kill: dd grew {window_drawdown_pct:.4}% in {window_secs:.3}s"
            ),
        }
    }
}

/// Drawdown from the running peak as a fraction in `[0, ∞)` (can exceed 1
/// when equity goes negative against a positive peak).
///
/// Comparison basis: the threshold is divided out of percent **before**
/// comparing (`frac >= pct/100`), so a curve sitting exactly at the
/// configured threshold kills without depending on how `×100` rounds.
/// A non-positive peak cannot express a loss ratio: equity above it is
/// "no measurable drawdown" (`0`), equity below it is total loss (`1`).
pub(crate) fn drawdown_frac(equity: i128, peak: i128) -> f64 {
    if equity >= peak {
        return 0.0;
    }
    if peak <= 0 {
        return 1.0;
    }
    (peak - equity) as f64 / peak as f64
}

/// Normalized kill threshold as a fraction. Fail-closed: a non-finite or
/// negative `max_drawdown_pct` (config corruption) normalizes to `0` —
/// any drawdown at all kills — never to "no limit".
pub(crate) fn threshold_frac(max_drawdown_pct: f64) -> f64 {
    if max_drawdown_pct.is_finite() && max_drawdown_pct > 0.0 {
        max_drawdown_pct / 100.0
    } else {
        0.0
    }
}

/// Batch drawdown gate over an equity curve (`ts_ns` non-decreasing —
/// the `dte-backtester` `SimReport::equity_curve` contract).
///
/// Rules (both from `HTF_PLAN` III.3.2, evaluated per sample left to
/// right, first violation wins):
///
/// * **depth** — `drawdown_frac(t) >= max_drawdown_pct/100` from the
///   running peak: catches a *slow bleed* (e.g. -2% over hours);
/// * **velocity** — `drawdown_frac(t) − min(drawdown_frac in
///   [t − velocity_secs, t]) >= max_drawdown_pct/100`: catches a *fast
///   crash* (-2% within 30 s) even when the absolute daily limit is far
///   away. Velocity is checked first at each sample: when both fire at
///   the same sample the velocity diagnosis (urgency) is the more
///   informative one; a slow bleed never matches the velocity window and
///   reports as depth.
///
/// `drawdown_velocity_secs == 0` disables the velocity rule (the window
/// degenerates to the single current sample); the depth rule still
/// applies. The sliding window minimum is O(n) (monotonic deque), so the
/// whole check is O(n) over the curve.
#[must_use]
pub fn check_drawdown(equity_curve: &[(i64, i128)], limits: &PositionLimits) -> DrawdownStatus {
    let thresh = threshold_frac(limits.max_drawdown_pct);
    let window_ns = (limits.drawdown_velocity_secs as i128).saturating_mul(1_000_000_000);
    let mut peak = i128::MIN;
    let mut max_dd_frac = 0.0f64;
    // Monotonic deque of (ts_ns, dd_frac) — front = minimum dd inside the
    // velocity window.
    let mut window: std::collections::VecDeque<(i64, f64)> = std::collections::VecDeque::new();

    for &(ts_ns, equity) in equity_curve {
        if equity > peak {
            peak = equity;
        }
        let dd = drawdown_frac(equity, peak);
        if dd > max_dd_frac {
            max_dd_frac = dd;
        }
        // Evict samples that fell out of the velocity window (inclusive
        // boundary: `now − ts <= window` still counts).
        while let Some(&(old_ts, _)) = window.front() {
            if ts_ns as i128 - old_ts as i128 > window_ns {
                window.pop_front();
            } else {
                break;
            }
        }
        // Velocity first at this sample (see module docs for precedence).
        if let Some(&(base_ts, min_dd)) = window.front() {
            let growth = dd - min_dd;
            if growth >= thresh {
                return DrawdownStatus::VelocityKilled {
                    window_drawdown_pct: growth * 100.0,
                    window_secs: (ts_ns - base_ts) as f64 / 1e9,
                };
            }
        }
        // Depth at this sample.
        if dd >= thresh {
            return DrawdownStatus::DepthKilled {
                peak_raw: peak,
                equity_raw: equity,
                drawdown_pct: dd * 100.0,
            };
        }
        // The current sample becomes a window baseline for later samples
        // (not for itself): maintain the ascending invariant of the
        // min-deque — front is always the window's minimum dd.
        while let Some(&(_, back_dd)) = window.back() {
            if back_dd >= dd {
                window.pop_back();
            } else {
                break;
            }
        }
        window.push_back((ts_ns, dd));
    }

    DrawdownStatus::Healthy {
        peak_raw: if peak == i128::MIN { 0 } else { peak },
        drawdown_pct: max_dd_frac * 100.0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn check_place_allows_within_limits_and_reducing_at_cap() {
        let limits = PositionLimits::default();
        // Normal small order passes.
        assert_eq!(
            check_place(0, 1_000, 476_845_000, &limits, 3),
            LimitCheck::PASS
        );
        // Long at cap: adding blocked, reducing always allowed.
        assert_eq!(
            check_place(20_000, 1_000, 476_845_000, &limits, 3).reason,
            Some(LimitViolation::PositionExceeded)
        );
        assert_eq!(
            check_place(20_000, -5_000, 476_845_000, &limits, 3),
            LimitCheck::PASS
        );
        // Short at cap: symmetric.
        assert_eq!(
            check_place(-20_000, -1_000, 476_845_000, &limits, 3).reason,
            Some(LimitViolation::PositionExceeded)
        );
    }

    #[test]
    fn check_place_precedence_position_first() {
        let limits = PositionLimits::default();
        // Violates both position and notional → position reported.
        let c = check_place(19_500, 10_000_000, 476_845_000, &limits, 499);
        assert_eq!(c.reason, Some(LimitViolation::PositionExceeded));
        // Notional before MaxOrders: 0.01 BTC stays under the position
        // cap, but at a $47.68B price the notional ($476.8M) breaches the
        // cap and the book is already at 500 open orders → notional
        // reported first.
        let c = check_place(0, 10_000, 476_845_000_000, &limits, 500);
        assert_eq!(c.reason, Some(LimitViolation::NotionalExceeded));
    }

    #[test]
    fn check_place_max_orders_boundary() {
        let limits = PositionLimits::default();
        // 499 open, cap 500 → the 500th order is allowed.
        assert_eq!(
            check_place(0, 1_000, 476_845_000, &limits, 499),
            LimitCheck::PASS
        );
        // 500 open → one more would exceed the venue cap.
        assert_eq!(
            check_place(0, 1_000, 476_845_000, &limits, 500).reason,
            Some(LimitViolation::MaxOrders)
        );
    }

    #[test]
    fn drawdown_status_healthy_on_trivial_curves() {
        let limits = PositionLimits::default();
        let empty = check_drawdown(&[], &limits);
        assert!(!empty.is_killed());
        let single = check_drawdown(&[(0, 1_000_000)], &limits);
        assert!(!single.is_killed());
        // New highs reset the drawdown.
        let rising = check_drawdown(&[(0, 1_000_000), (1_000_000_000, 1_010_000)], &limits);
        assert_eq!(
            rising,
            DrawdownStatus::Healthy {
                peak_raw: 1_010_000,
                drawdown_pct: 0.0
            }
        );
    }

    #[test]
    fn fail_closed_on_corrupt_threshold() {
        // NaN / negative threshold normalizes to "any drawdown kills".
        let limits = PositionLimits {
            max_drawdown_pct: f64::NAN,
            ..PositionLimits::default()
        };
        let status = check_drawdown(&[(0, 1_000_000), (1, 999_999)], &limits);
        assert!(status.is_killed());
        let mut ks = crate::kill::KillSwitch::default();
        assert!(ks.check(999_999, 1_000_000, 0, f64::NAN, 30));
    }
}
