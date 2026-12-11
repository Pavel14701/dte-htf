//! `dte-strategy` — strategy engine (Этап II.4, `docs/strategy_design.md`).
//!
//! The signal-driven quoting strategy over the backtester seam
//! (`docs/truth_engine_design.md` §1.2):
//!
//! * [`config`] — the S1 [`config::Regime`] state machine
//!   (Flat / QuoteBid / QuoteAsk / QuoteBoth / Shield / Flatten) and
//!   [`config::StrategyConfig`];
//! * [`quote`] — pure S2 sizing (`min(qty_per_quote, cap − |pos|)`, lot
//!   quantization, Stage-I P(Fill)-scaled sizing) and S4
//!   self-trade-prevention quote pairs (`bid < fair < ask`, structurally,
//!   for any signal/position);
//! * [`engine`] — [`engine::SignalStrategy`]: embeds dte-alpha
//!   [`FeatureExtractor`] + [`RidgeModel`](dte_alpha::lin::RidgeModel)
//!   (S3: `signal_raw = predict × mid_raw × α`), the dte-pricing stack
//!   (P1 microprice → P2 fair fusion → P3 GLFT quotes with the config
//!   half-spread floor, P5 adverse-selection widening) and the S1
//!   hysteresis-gated regime transitions on book events.
//!
//! Numeric boundary (pinned): prices/positions/quantities are `i64` raw
//! fixed units; floats exist only in the signal/model domain (predict
//! output, α, thresholds, mark-outs, σ²) — the same boundary the alpha
//! and pricing crates pin. Deterministic: `Vec`/`VecDeque` state only, no
//! `HashMap`, no wall clock (mark-out horizon in sim time).
//!
//! Gate table (S6): the named tests live in `tests/strategy_gates.rs`;
//! the mapping is in the crate README.

#![warn(missing_docs)]
#![forbid(unsafe_code)]

pub mod config;
pub mod engine;
pub mod quote;

pub use config::{Regime, StrategyConfig};
pub use engine::{apply_book_to, wire_from_sim, SignalStrategy, MARKOUT_HORIZON_NS};

pub mod evaluation;
pub use evaluation::{evaluate, CapacityPoint, EvaluationReport, RegimeStats, TaggedFill};
pub use quote::{quantize_qty, quote_qty, reduce_qty, scaled_quote_qty, two_sided_quotes};
