//! `dte-alpha` — feature/ML stack (PR 5, `docs/truth_engine_design.md` §2;
//! **rework workstream 1**: queue/toxicity feature set v2, Huber base,
//! cross-day OOS).
//!
//! Contents:
//! * [`features`] — streaming [`features::FeatureExtractor`] fed by wire
//!   events (maintains its own `dte-core::OrderBook`): the **v2 (rework)
//!   slot contract** ([`features::FEATURE_NAMES`], fixed `[f64; 8]` for
//!   WS2/WS3) — raw volume-decayed Cont–Kukanov–Stoikov OFI ×4 (standard
//!   CKS sign: buy pressure positive), CVD with volume-milestone decay,
//!   raw best-quote imbalance, trade rate, spread in ticks — plus the
//!   market-toxicity mark-out accessor
//!   ([`features::FeatureExtractor::toxicity_markout`], a public-tape
//!   proxy, NOT own-fill) and closed-form label construction
//!   ([`features::label_rows`]) with purge semantics;
//! * [`lin`] — dense linear algebra on `Vec<f64>`: **Huber IRLS robust
//!   regression — the rework base model** ([`lin::RidgeModel::fit_huber`]
//!   and the pinned-default convenience [`lin::RidgeModel::fit_huber_default`],
//!   δ carried in [`lin::ModelKind::Huber`]), closed-form Ridge (LEGACY
//!   baseline kept for comparison — the directional gate it served did
//!   not survive the honest simulator), ElasticNet coordinate descent,
//!   L2 logistic regression
//!   ([`lin::RidgeModel::fit_logistic`] plus the sample-weighted variant
//!   [`lin::RidgeModel::fit_logistic_weighted`] for balanced class
//!   weighting — `predict` stays the log-odds
//!   LINEAR SCORE; probability = [`lin::sigmoid`](lin::sigmoid(score)) at
//!   the call site, exp-free Padé surrogate), and a self-contained
//!   serializer/deserializer for [`lin::RidgeModel`] (no external deps —
//!   train-serve skew impossible: predict re-uses the *stored*
//!   standardization);
//! * [`validation`] — Purged Walk-Forward fold construction
//!   ([`validation::purged_walk_forward`]) and the rework's
//!   **cross-day OOS** scheme ([`validation::cross_day_walk_forward`] —
//!   test windows grouped by UTC day, training on all prior days, same
//!   purge/embargo rule), Deflated Sharpe Ratio (Bailey–López de Prado),
//!   PBO via CSCV, circular block bootstrap p-value, Pearson information
//!   coefficient;
//! * [`bars`] — trade-tape OHLCV bars (ADR-0007 G1): UTC-aligned buckets
//!   on the exchange timestamp, integer end to end, no synthetic bars,
//!   gap / stream-end flags ([`bars::BarAggregator`], [`bars::roll_up`]);
//! * [`extract_archive`] — recfmt archive walking (CRC gate, exact event
//!   counts) producing feature rows; `from_synthetic` for tests/benches.
//!
//! **Numeric domain boundary (fixed 2026-12-08):** this crate never touches
//! money or PnL — it produces dimensionless signals, model weights and
//! statistics. Internal feature state is integer (`i64` raw qty/price
//! units) wherever the math is exact; `f64` appears only where the spec
//! requires it (exponential decay, standardization, model fitting) and in
//! the output matrix. Money remains the backtester's `i128` notional
//! domain, by construction unreachable from here.
//!
//! **Determinism:** seeded xorshift64\* only (no `rand`), no `HashMap`
//! iteration order dependence (only `Vec`/`VecDeque`/arrays), `f64::total_cmp`
//! for float ordering. The same inputs produce bit-identical outputs on
//! every platform.
//!
//! The rework gate lives downstream of this crate: the queue/toxicity
//! signal fitted with the Huber base must survive the honest simulator
//! OOS (`cross_day_walk_forward` folds). Everything here is the
//! measurement machinery for that gate.

#![warn(missing_docs)]
#![forbid(unsafe_code)]

pub mod bars;
pub mod extract_archive;
pub mod features;
pub mod lin;
pub mod validation;

pub use bars::{roll_up, Bar, BarAggregator, BarClose};
pub use extract_archive::{
    extract_archive, from_synthetic, walk_archive, ArchiveExtraction, ExtractError, ExtractStats,
};
pub use features::{
    label_rows, FeatureConfig, FeatureExtractor, FeatureRow, LabeledRow, FEATURE_NAMES, N_FEATURES,
};
pub use lin::{
    elastic_net, ridge_solve, sigmoid, ModelError, ModelKind, RidgeModel, HUBER_DEFAULT_SWEEPS,
    HUBER_DEFAULT_TOL, HUBER_DELTA_FLOOR, MAX_MODEL_FEATURES,
};
pub use validation::{
    block_bootstrap_pvalue, cross_day_walk_forward, dsr, dsr_with_moments, logit_sr, norm_cdf,
    norm_ppf, pbo_cscv, pbo_cscv_diag, pearson_ic, purged_walk_forward, PboDiag, WfConfig, WfFold,
};
