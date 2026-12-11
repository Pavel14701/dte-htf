//! `dte-alpha` — feature/ML stack (PR 5, `docs/truth_engine_design.md` §2).
//!
//! Contents:
//! * [`features`] — streaming [`features::FeatureExtractor`] fed by wire
//!   events (maintains its own `dte-core::OrderBook`): Cont–Kukanov–Stoikov
//!   OFI with exponential decay, L1/L3 imbalance, trade rate, spread in
//!   ticks, plus closed-form label construction
//!   ([`features::label_rows`]) with purge semantics;
//! * [`lin`] — dense linear algebra on `Vec<f64>`: closed-form Ridge
//!   (standardized columns, Gaussian elimination with partial pivoting),
//!   ElasticNet coordinate descent, Huber IRLS robust regression
//!   ([`lin::RidgeModel::fit_huber`], δ carried in
//!   [`lin::ModelKind::Huber`]), L2 logistic regression
//!   ([`lin::RidgeModel::fit_logistic`] plus the sample-weighted variant
//!   [`lin::RidgeModel::fit_logistic_weighted`] for balanced class
//!   weighting — `predict` stays the log-odds
//!   LINEAR SCORE; probability = [`lin::sigmoid`](lin::sigmoid(score)) at
//!   the call site, exp-free Padé surrogate), and a self-contained
//!   serializer/deserializer for [`lin::RidgeModel`] (no external deps —
//!   train-serve skew impossible: predict re-uses the *stored*
//!   standardization);
//! * [`validation`] — Purged Walk-Forward fold construction, Deflated
//!   Sharpe Ratio (Bailey–López de Prado), PBO via CSCV, circular block
//!   bootstrap p-value, Pearson information coefficient;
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
//! The project gate lives downstream of this crate: *Ridge Sharpe OOS > 0
//! after fees* (`docs/truth_engine_design.md` §2.4). Everything here is the
//! measurement machinery for that gate.

#![warn(missing_docs)]
#![forbid(unsafe_code)]

pub mod extract_archive;
pub mod features;
pub mod lin;
pub mod validation;

pub use extract_archive::{
    extract_archive, from_synthetic, walk_archive, ArchiveExtraction, ExtractError, ExtractStats,
};
pub use features::{
    label_rows, FeatureConfig, FeatureExtractor, FeatureRow, LabeledRow, FEATURE_NAMES, N_FEATURES,
};
pub use lin::{
    elastic_net, ridge_solve, sigmoid, ModelError, ModelKind, RidgeModel, HUBER_DELTA_FLOOR,
    MAX_MODEL_FEATURES,
};
pub use validation::{
    block_bootstrap_pvalue, dsr, dsr_with_moments, logit_sr, norm_cdf, norm_ppf, pbo_cscv,
    pbo_cscv_diag, pearson_ic, purged_walk_forward, PboDiag, WfConfig, WfFold,
};
