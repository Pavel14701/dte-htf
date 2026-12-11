//! `dte-pricing` — pricing engine (PR 10, `docs/pricing_design.md`).
//!
//! One crate, five components, all linked through fair value:
//!
//! * [`microprice`] — P1: multi-level microprice with exponential depth
//!   decay; the bounded `bid ≤ MP ≤ ask` anchor for everything downstream;
//! * [`fair_value`] — P2: signal fusion `Fair = MP + α·signal_raw` (α from
//!   archive calibration, signal from dte-alpha [`RidgeModel`](https://docs.rs/dte-alpha) predict);
//! * [`glft`] — P3: Guéant–Lehalle–Fernandez-Tang closed-form quotes plus
//!   the caller-side [`glft::EwmaVariance`] for the σ² estimate;
//! * [`pfill`] — P4: the calibrated logistic P(Fill) (`PFillModel`, P6
//!   gate PASS: ECE 0.0342) with the parametric exp-decay
//!   `P(fill) = exp(−k·|distance_ticks|)` as fallback;
//! * [`adverse`] — P5: rolling mark-out window → quote-width multiplier
//!   (adverse selection widening with hysteresis).
//!
//! **Numeric domain boundary (pinned by the design contract):** money is
//! integer — prices/positions are `i64` raw (price scale 1e-4, qty scale
//! 1e-6, dte-core `fixed`), notional-scale arithmetic uses `i128`. Floats
//! appear only where the contract puts them: model parameters (γ, σ², α,
//! k, decay weights) and P(Fill)/mark-out values. Every float→price
//! conversion is rounded to whole raw units and saturated into the valid
//! price range; the microprice is additionally clamped into
//! `[best_bid, best_ask]` so the bounded invariant is unconditional.
//!
//! **Determinism:** no `HashMap`/`BTreeMap` anywhere (arrays + `VecDeque`
//! only), float ops are plain IEEE `f64` in a fixed order, archive gates
//! walk files in sorted order — same inputs, bit-identical outputs.
//!
//! Validation (P6): the named gates live in `tests/` — proptest
//! invariants (`microprice_bounded_proptest`, `glft_monotone_in_position_proptest`,
//! `pfill_monotone_decreasing_proptest`, `pfill_bounds_proptest`),
//! known-answer tests, adverse-selection synthetic tests, and two
//! archive gates (`archive_microprice_ic`, `archive_glft_stability`)
//! enabled by `DTE_ARCHIVE_DIR`. See `README.md` for the gate mapping.

#![warn(missing_docs)]
#![forbid(unsafe_code)]

pub mod adverse;
pub mod fair_value;
pub mod glft;
pub mod microprice;
pub mod pfill;

pub use adverse::{AdverseCorrection, AdverseState};
pub use fair_value::{compute_fair, FairValueConfig};
pub use glft::{glft_quotes, EwmaVariance, GlftConfig, GlftQuotes};
pub use microprice::{compute_microprice, Microprice, MicropriceConfig};
pub use pfill::{p_fill, PFillConfig, PFillModel};
