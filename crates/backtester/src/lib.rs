//! `dte-backtester` — the honest HFT simulator (PR 4,
//! `docs/truth_engine_design.md` §1, `HTF_PLAN` II.1).
//!
//! # What this is
//!
//! An offline backtest engine that replays **wire-format archives**
//! (`dte-recfmt`, recorded by `record_live`) — or synthetic scenarios —
//! through a [`Strategy`], and reports fills, rejects, fees, funding and
//! equity with **bit-for-bit determinism**: the same archive + strategy +
//! [`SimConfig`] produce the same [`SimReport::fills_digest`] on every
//! run, compiler and platform.
//!
//! # Architecture (design §1.2, fixed contract)
//!
//! * [`Strategy::on_event`] sees one [`SimEvent`] at a time inside an
//!   [`EventCtx`] — the current event, the current [`OrderBook`], the
//!   current position, the open-order snapshot, the current sim time and
//!   the next order id. Nothing else: look-ahead is structurally
//!   impossible (no history, no future buffer, no peek API).
//! * Returned [`Action`]s do **not** take effect immediately: they enter a
//!   DelayedActionQueue and materialize after a latency sampled by
//!   [`LatencyModel::sample`] — a pure function of the config and the
//!   global action counter (order-dependent like real life, no global
//!   mutable RNG).
//! * Matching is a FIFO queue-position model (design §1.3): orders rest
//!   behind the venue level's foreign qty, trades deplete queues in
//!   placement order, level deletes grant priority, level re-creates reset
//!   it, cancels race fills, post-only crossing orders and throttled
//!   actions are rejected. The full rule table lives in the crate README.
//! * Economics are exact `i128` integer math (`economics::fee_raw_quote`):
//!   fees as exact fractions, funding at epoch-aligned boundaries on the
//!   last seen stream rate. The only float in the crate is the documented
//!   Sharpe finalizer ([`sharpe_x1000`]).
//!
//! # Entry points
//!
//! * [`run_archive`] — replay recorder files (CRC-verified; corruption is
//!   a hard error). One call = one symbol = one logical stream.
//! * [`run_synthetic`] — replay a [`SyntheticScenario`] (builder +
//!   `flash_crash()` / `burst()` / `quiet()` presets) through the same
//!   engine.
//!
//! # Deliberate exceptions from the live hot-path rules
//!
//! * `dyn Strategy` — allowed HERE only: the simulator is an offline tool,
//!   not `crates/live-runner`; the per-event matching work dominates the
//!   dispatch cost and the bench (`sim_replay_thousand`) measures the real
//!   number.
//! * Heap allocation per event — same rationale (the engine materializes
//!   `SimEvent`s with `Vec` payloads; zero-alloc gates live in `dte-core`
//!   for the live replay path).

#![warn(missing_docs)]

pub(crate) mod archive;
pub mod config;
pub mod economics;
pub mod error;
pub mod latency;
mod queue;
pub mod report;
pub mod scenarios;
pub(crate) mod sim;
pub mod strategy;
pub mod synthetic;

pub use config::SimConfig;
pub use economics::fee_raw_quote;
pub use error::SimError;
pub use latency::LatencyModel;
pub use report::{sharpe_x1000, FillRecord, RejectReason, RejectRecord, SimReport};
pub use scenarios::{CrashParams, MC_BASE_SEED};
pub use sim::{run_archive, run_synthetic};
pub use strategy::{Action, EventCtx, OpenOrderView, SimEvent, Strategy};
pub use synthetic::{add_update, set_update, SyntheticScenario};
