//! `dte-risk` — risk limits and kill switches (Этап III.3).
//!
//! Эшелонированный риск: the first line lives *in the order path*, the
//! second line lives in an independent watchdog, and the statistics
//! (VaR/stress/exposure) feed dashboards and limit calibration.
//!
//! Module map:
//!
//! * [`limits`] — first line: `check_place` (position / per-order
//!   notional / open-order-count gate, pure integer math, zero alloc)
//!   and `check_drawdown` (batch depth + velocity kill over an equity
//!   curve, O(n) sliding-window minimum);
//! * [`kill`] — second line: idempotent streaming `KillSwitch` (depth
//!   from peak + drawdown velocity, "-2% за 30 секунд → стоп"),
//!   resettable for the weekly fire drill;
//! * [`var`] — VaR-lite: historical VaR / CVaR (expected shortfall) on a
//!   bounded rolling window of per-interval returns (latest
//!   `max_samples`, default one day of per-second samples);
//! * [`exposure`] — cross-venue notional/order tracker (`BTreeMap`,
//!   sorted iteration ⇒ deterministic reports);
//! * [`stress`] — correlation stress: net vs gross (ρ → 1) notional and
//!   the concentration ratio.
//!
//! **Numeric domain boundary (pinned):** money is integer — positions /
//! quantities are `i64` raw (qty scale 1e-6), prices `i64` raw (price
//! scale 1e-4), notional-scale arithmetic and equity are `i128` (1e-10
//! USDT), all saturating/checked so a limit check can never overflow.
//! Floats appear only where the contract puts them: drawdown fractions,
//! VaR/CVaR percentiles and the concentration ratio — statistics and
//! thresholds, never money itself. Non-finite config values fail closed
//! (a corrupt threshold kills, it never disables).
//!
//! **Determinism:** no wall-clock (time comes in as `now_ns` from the
//! caller — sim time in backtests), no `HashMap` (the exposure tracker
//! iterates a sorted `BTreeMap`), float ops are plain IEEE `f64` in a
//! fixed order — same inputs, same outputs, every platform.
//!
//! Validation: the named gates live in `tests/` —
//! `position_limit_blocks_at_cap`, `notional_limit_works`,
//! `drawdown_kill_at_threshold`, `drawdown_velocity_kill`,
//! `kill_switch_reset`, `var_known_answer`, `cvar_always_ge_var`,
//! `window_eviction_keeps_latest_n`,
//! `exposure_tracks_multiple_venues`, `limit_check_proptest`.
//! Full-depth proptest run: `DTE_PROPTEST_CASES=100000 cargo test -p
//! dte-risk`. See `README.md` for the limits table, formulas and runner
//! integration.

#![warn(missing_docs)]
#![forbid(unsafe_code)]

pub mod exposure;
pub mod kill;
pub mod limits;
pub mod stress;
pub mod var;

pub use exposure::{ExposureTracker, VenueExposure};
pub use kill::KillSwitch;
pub use limits::{
    check_drawdown, check_place, DrawdownStatus, LimitCheck, LimitViolation, PositionLimits,
};
pub use stress::{correlation_stress, CorrelationStress};
pub use var::VaRlite;
