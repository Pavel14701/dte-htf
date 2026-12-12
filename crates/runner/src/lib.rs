//! `dte-runner` — the live/paper pipeline runner (Этап III,
//! `docs/runner_design.md`).
//!
//! The ONLY crate that imports every other crate in the workspace and ties
//! them into one event loop:
//!
//! ```text
//! BybitFeed (reader thread) ── poll() ──► FeedItem
//!     │                                     │
//!     │ project to SimEvent (backtester seam)
//!     ▼                                     ▼
//! FeatureExtractor → RidgeModel → SignalStrategy   Recorder (archive first)
//!     (observability)     (strategy owns     │
//!                          its own copy)     ▼
//!                                     RiskCheck (check_place + KillSwitch)
//!                                             │
//!                                             ▼
//!                                     OrderLedger (paper fills simulated)
//! ```
//!
//! * [`pipeline::Pipeline`] — one [`VenueFeed`](dte_venue::VenueFeed)-backed
//!   event source per symbol, drained each [`pipeline::Pipeline::poll_cycle`];
//! * [`pipeline::RunMode::Paper`] (v0 default) — orders live in the OMS
//!   ledger only, fills are simulated from public trades (simplified queue
//!   model), nothing is ever sent to a venue;
//! * [`pipeline::RunMode::Live`] — real placements; **not implemented in
//!   v0** (construction fails loudly, post-gate work);
//! * [`watchdog_client`] — the second risk line's runner-side channel
//!   (`docs/watchdog_design.md` W.2/W.4): heartbeat thread + bounded
//!   command inbox for the `dte-watchdog` process; **OFF by default**
//!   (`--watchdog-addr`), bit-identical behavior without it.
//!
//! Numeric boundary (pinned across the workspace): prices/quantities are
//! `i64` raw fixed units (price 1e-4, qty 1e-6), notional/equity are
//! `i128` (1e-10 USDT); floats exist only in the signal/model/statistics
//! domain (predict output, α, thresholds, drawdown fractions).

#![warn(missing_docs)]

pub mod pipeline;
pub mod watchdog_client;

pub use pipeline::{
    load_model_file, zero_signal_model, NoOpStrategy, Pipeline, PipelineConfig, PipelineError,
    PipelineStats, RunMode, ScriptedSource, STOP_FILE_NAME, WATCHDOG_ACK_FILE_NAME,
};
pub use watchdog_client::{HealthSnapshot, WatchdogClient, COMMAND_QUEUE_CAP};
