//! Stress gates (`docs/stress_design.md` S.2/S.4, Этап III.3.3) — test
//! target root.
//!
//! Module map:
//! * [`harness`] — the session harness: prod-like [`SignalStrategy`] in
//!   a pass-through wrapper that carries the risk contour (reference
//!   stale-gate, order-path limits) and records the S.2 metrics, plus
//!   the post-run drawdown kill report (watchdog semantics);
//! * [`gates`] — the seven named scenario gates + the S.4 kill-coverage
//!   aggregate, one honest results line per scenario;
//! * [`monte_carlo`] — the S.3 parameter Monte Carlo over the
//!   flash-crash family (CVaR₅ / P(ruin)).

mod gates;
mod harness;
mod monte_carlo;
