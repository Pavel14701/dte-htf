//! Dense linear algebra on `Vec<f64>` — closed-form models in pure Rust
//! (`docs/truth_engine_design.md` §2.2, no external deps).
//!
//! **Conventions (fixed by the design contract):**
//! * Columns are **standardized** before fitting (mean 0, std 1; a
//!   constant column keeps std = 1 so its weight decouples). Mean/std are
//!   part of the model — [`RidgeModel::predict`] re-uses the *stored*
//!   standardization, so train-serve skew is impossible by construction.
//! * `lambda` is on the standardized scale (per the contract §2.2).
//! * Weights returned by [`ridge_solve`]/[`elastic_net`] live in the
//!   **standardized space** (coefficients per standardized column, fitted
//!   to *centered* `y`). [`RidgeModel::intercept`] = `mean(y)` —
//!   prediction is `intercept + Σ w_j·(x_j − mean_j)/std_j`, i.e. the
//!   column means are absorbed by the stored standardization itself
//!   (callers wanting raw-scale coefficients use `w_j / col_std_j`).
//!
//! **Numerics (p ≤ 16 by design):** the normal equations are solved by
//! Gaussian elimination with **partial pivoting** (largest-|pivot| row
//! swap) — necessary because `XᵀX` is squares-conditioned and can be
//! near-singular under collinear features even though `+λI` makes it
//! positive definite. If the best pivot magnitude still falls below
//! `PIVOT_EPS = 1e-12` (degenerate direction, e.g. a duplicated column at
//! `λ = 0`), the pivot is substituted with `±PIVOT_EPS`: the solve stays
//! total, deterministic and effectively zeroes that direction (a
//! Tikhonov-style fallback), instead of panicking or returning NaN.
//!
//! **Model families:** [`ModelKind`] spans Ridge (closed form; LEGACY
//! baseline kept for comparison — the directional gate it served did not
//! survive the honest simulator), ElasticNet (coordinate descent), Huber
//! (IRLS robust regression — **the rework base model**;
//! [`RidgeModel::fit_huber`] plus the pinned-default convenience
//! [`RidgeModel::fit_huber_default`]) and Logistic (L2-regularized
//! Newton–Raphson on binary targets, [`RidgeModel::fit_logistic`]).
//! [`RidgeModel::predict`]
//! returns a **linear score for every kind** — for Logistic that score is
//! the log-odds and the probability is `sigmoid(score)` applied at the
//! call site, so the fraction-of-mid consumers are untouched. [`sigmoid`]
//! itself never calls `exp`/`ln`/`pow` (plan invariant II.2.4): it is a
//! hard-clamped `[3/3]` Padé rational surrogate gated by accuracy and
//! monotonicity tests in `tests/models.rs` (reference values via
//! `f64::exp` exist in tests only).

/// **Contract constant** — floor for the Huber threshold δ. On degenerate
/// data (e.g. constant `y`) every residual is zero, the MAD-based scale is
/// 0 and δ would collapse to 0, making the robust weights `δ/|r_i|` turn
/// `0/0` (NaN) or diverge; the floor keeps every IRLS sweep total and
/// deterministic (proved by `huber_degenerate_zero_residuals_delta_floor`).
pub const HUBER_DELTA_FLOOR: f64 = 1e-4;
/// **Rework-base design default** — IRLS sweep budget of
/// [`RidgeModel::fit_huber_default`] (the rework gate's Huber fit).
pub const HUBER_DEFAULT_SWEEPS: usize = 25;
/// **Rework-base design default** — convergence tolerance (‖Δw‖₂ between
/// sweeps) of [`RidgeModel::fit_huber_default`].
pub const HUBER_DEFAULT_TOL: f64 = 1e-9;

/// Consistency factor `1/Φ⁻¹(0.75)`: `1.4826 × MAD ≈ σ` for Gaussian
/// residuals, making the derived Huber threshold scale-equivariant.
const HUBER_MAD_TO_SIGMA: f64 = 1.4826;

/// `sigmoid` hard-clamp half-width: outside `|x| ≤ 8` the true logistic
/// is within 3.4e-4 of the clamp value, so the rational core is replaced
/// by the exact limit (no `exp` anywhere — plan invariant II.2.4).
const SIGMOID_CLAMP: f64 = 8.0;
/// Padé core numerator/denominator coefficients ([`sigmoid`] docs give the
/// derivation); `Q(t) ≥ 1 > 0` on the whole clamped domain `t = x² ∈
/// [0, 64]`.
const SIGMOID_P0: f64 = 0.25;
const SIGMOID_P1: f64 = 5.0 / 624.0;
const SIGMOID_P2: f64 = 1.0 / 22880.0;
const SIGMOID_P3: f64 = 1.0 / 34594560.0;
const SIGMOID_Q0: f64 = 1.0;
const SIGMOID_Q1: f64 = 3.0 / 26.0;
const SIGMOID_Q2: f64 = 5.0 / 3432.0;
const SIGMOID_Q3: f64 = 1.0 / 308880.0;

/// Design ceiling on model features (contract §2.2: p ≤ 16).
pub const MAX_MODEL_FEATURES: usize = 16;
/// Smallest acceptable pivot magnitude; below it the elimination
/// substitutes the guard value (see the numerics note in the module docs).
const PIVOT_EPS: f64 = 1e-12;
/// Numeric floor for standardization std (constant columns keep 1.0).
const STD_EPS: f64 = 1e-12;

/// Model family stored in [`RidgeModel::kind`] (serialization discriminator).
///
/// For EVERY variant [`RidgeModel::predict`] returns a **linear score**
/// (see [`RidgeModel`]); for [`ModelKind::Logistic`] that score is the
/// log-odds and the probability is [`sigmoid`](crate::lin::sigmoid(score))
/// applied at the call site.
#[derive(Copy, Clone, Debug, PartialEq)]
pub enum ModelKind {
    /// Closed-form Ridge (Gaussian elimination on normal equations).
    Ridge,
    /// ElasticNet coordinate descent.
    ElasticNet,
    /// Huber IRLS robust regression. Carries the fitted Huber threshold δ
    /// (residual scale at which the quadratic loss switches to linear);
    /// it round-trips through the model's `"delta"` JSON key but does not
    /// affect `predict`.
    Huber {
        /// Fitted threshold: caller-supplied or
        /// `max(1.4826·MAD, [`HUBER_DELTA_FLOOR`])` — finite by
        /// construction (see `fit_huber`).
        delta: f64,
    },
    /// L2-regularized logistic regression (Newton–Raphson on binary
    /// targets). `predict` returns the **log-odds linear score**, NOT a
    /// probability — probability = `sigmoid(score)`, applied by the
    /// caller (fraction-of-mid consumers are untouched).
    Logistic,
}

// `Eq` is implemented manually rather than derived because the `Huber`
// variant carries an `f64`. Sound by the construction invariant above:
// every reachable `delta` is finite — `fit_huber` floors it at
// `HUBER_DELTA_FLOOR` and `from_json` refuses non-finite floats
// (`ModelError::NonFinite`) — so the reflexivity guarantee `Eq` adds over
// `PartialEq` always holds for reachable values.
impl Eq for ModelKind {}

impl ModelKind {
    /// Wire token in the serialized model.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            ModelKind::Ridge => "ridge",
            ModelKind::ElasticNet => "elastic_net",
            ModelKind::Huber { .. } => "huber",
            ModelKind::Logistic => "logistic",
        }
    }

    /// From the wire token; `None` on unknown. The `"huber"` token alone
    /// cannot carry the fitted δ, so the placeholder
    /// `Huber { delta: 0.0 }` is returned for kind identification only —
    /// [`RidgeModel::from_json`] re-hydrates the real δ from the model's
    /// `"delta"` key.
    #[must_use]
    pub fn from_token(s: &str) -> Option<ModelKind> {
        match s {
            "ridge" => Some(ModelKind::Ridge),
            "elastic_net" => Some(ModelKind::ElasticNet),
            "huber" => Some(ModelKind::Huber { delta: 0.0 }),
            "logistic" => Some(ModelKind::Logistic),
            _ => None,
        }
    }
}

/// Model persistence / shape errors (no external error crates).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModelError {
    /// A weight/statistic is not finite — serialization refuses to write
    /// JSON that other parsers would silently mangle.
    NonFinite,
    /// The text is not a model produced by [`RidgeModel::to_json`].
    BadFormat(&'static str),
    /// Array lengths disagree with the declared `p`.
    ShapeMismatch,
}

impl core::fmt::Display for ModelError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            ModelError::NonFinite => write!(f, "non-finite model value"),
            ModelError::BadFormat(why) => write!(f, "bad model JSON: {why}"),
            ModelError::ShapeMismatch => write!(f, "model arrays disagree with declared p"),
        }
    }
}

impl std::error::Error for ModelError {}

/// A fitted linear model with its **stored standardization**.
///
/// Prediction is `intercept + Σ w_j · (x_j − mean_j) / std_j` — the exact
/// transformation training used, so inference cannot drift from research.
///
/// **`predict` is a LINEAR SCORE for every [`ModelKind`].** For
/// [`ModelKind::Logistic`] the score is the log-odds: probability =
/// `sigmoid(score)` (see [`sigmoid`]) applied at the call site. Nothing
/// downstream of this crate changes — the fraction-of-mid consumers
/// treat the output the same way for all kinds.
#[derive(Clone, Debug, PartialEq)]
pub struct RidgeModel {
    /// Standardized-space weights (one per feature).
    pub weights: Vec<f64>,
    /// Intercept in original `y` units.
    pub intercept: f64,
    /// Per-column training means (used by predict).
    pub col_mean: Vec<f64>,
    /// Per-column training stds (used by predict; 1.0 for constant cols).
    pub col_std: Vec<f64>,
    /// Model family.
    pub kind: ModelKind,
}

impl RidgeModel {
    /// Fit Ridge in closed form: `w = (X̃ᵀX̃ + λI)⁻¹ X̃ᵀỹ`.
    ///
    /// Panics (documented contract) when `x.len() != n·p` or `y.len() != n`,
    /// `p == 0` or `p > [`MAX_MODEL_FEATURES`]`, or `n == 0`.
    #[must_use]
    pub fn fit_ridge(x: &[f64], y: &[f64], n: usize, p: usize, lambda: f64) -> RidgeModel {
        let (weights, col_mean, col_std, y_mean) = fit_common(x, y, n, p, |xs, ys| {
            let mut a = vec![0.0; p * p];
            gram(xs, n, p, &mut a);
            for j in 0..p {
                a[j * p + j] += lambda.max(0.0);
            }
            let mut b = vec![0.0; p];
            xty(xs, ys, n, p, &mut b);
            solve_dense(&mut a, &mut b, p)
        });
        // Predict re-standardizes with the stored means/stds, so the
        // intercept in original y units is exactly mean(y).
        RidgeModel {
            weights,
            intercept: y_mean,
            col_mean,
            col_std,
            kind: ModelKind::Ridge,
        }
    }

    /// Fit ElasticNet by coordinate descent on standardized columns:
    /// `min (1/2n)‖ỹ − X̃w‖² + λ·(α‖w‖₁ + (1−α)/2·‖w‖²)`.
    ///
    /// Cycles over coordinates until the largest weight move is below `tol`
    /// or `max_iter` epochs elapse; starts from zero weights
    /// (deterministic). "Warm restarts" at the orchestrator level are calls
    /// with a refined `λ` — no iteration state is carried.
    /// Panics under the same contract as [`RidgeModel::fit_ridge`].
    // 8-arg signature is pinned by the design contract (§2.2) and mirrors
    // sklearn's ElasticNet parameter block — splitting it into a params
    // struct would break the documented API.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn fit_elastic_net(
        x: &[f64],
        y: &[f64],
        n: usize,
        p: usize,
        alpha: f64,
        lambda: f64,
        max_iter: usize,
        tol: f64,
    ) -> RidgeModel {
        let (weights, col_mean, col_std, y_mean) = fit_common(x, y, n, p, |xs, ys| {
            coordinate_descent(xs, ys, n, p, alpha, lambda, max_iter, tol)
        });
        // Same convention as fit_ridge: predict re-standardizes.
        RidgeModel {
            weights,
            intercept: y_mean,
            col_mean,
            col_std,
            kind: ModelKind::ElasticNet,
        }
    }

    /// Fit a Huber M-estimator by iteratively reweighted least squares
    /// (IRLS) on standardized columns: observations with
    /// `|residual| > δ` have their influence linearly capped (`δ/|r|`),
    /// so heavy outliers drag the fit far less than under quadratic loss
    /// (Ridge). `predict` is the ordinary linear score; the fitted δ is
    /// carried in [`ModelKind::Huber`] and round-trips through JSON.
    ///
    /// **Huber is the rework base model** (the only positive post-fix
    /// pool in the honest-simulator gate); Ridge
    /// ([`RidgeModel::fit_ridge`]) is a legacy baseline kept for
    /// comparison. Callers wanting the pinned rework defaults use
    /// [`RidgeModel::fit_huber_default`].
    ///
    /// * `delta = None` (recommended) derives δ from the data:
    ///   `max(1.4826·MAD(residuals of the initial Ridge fit),
    ///   [`HUBER_DELTA_FLOOR`])`. The `1e-4` floor is a **contract
    ///   constant**: on all-zero-residual degenerate data (constant `y`,
    ///   i.e. a perfect initial fit) the MAD is 0 and δ would collapse to
    ///   0, making the robust weights `δ/|r_i|` divide `0/0` (NaN) or
    ///   diverge — the floor keeps every IRLS sweep total and
    ///   deterministic. A caller-supplied `delta` is floored identically
    ///   (non-finite input falls back to the floor).
    /// * Each sweep: residuals → sample weights `w_i = 1` if `|r_i| ≤ δ`
    ///   else `δ/|r_i|` → robust location update (intercept := weighted
    ///   mean of `y`; a plain `mean(y)` intercept cannot absorb the
    ///   outlier shift and would poison the sweep — see
    ///   `huber_robust_to_outliers_vs_ridge`) → weighted Ridge solve
    ///   (every standardized row AND `y` entry scaled by `√w_i`, then the
    ///   exact closed-form machinery) → early exit when
    ///   `‖w_new − w_old‖₂ < tol`, hard capped at `max_iter` sweeps
    ///   (design default: 25).
    /// * At all-unit weights the location update is exactly `mean(y)` and
    ///   the solve is bit-identical to [`RidgeModel::fit_ridge`] — so on
    ///   noiseless data (every residual ≤ δ) Huber IS Ridge, bit-for-bit.
    /// * Deterministic and single-threaded — the same inputs produce
    ///   bit-identical weights; the final `predict` path stays alloc-free.
    ///
    /// Panics under the same contract as [`RidgeModel::fit_ridge`].
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn fit_huber(
        x: &[f64],
        y: &[f64],
        n: usize,
        p: usize,
        lambda: f64,
        delta: Option<f64>,
        max_iter: usize,
        tol: f64,
    ) -> RidgeModel {
        assert_fit_shape(x, y, n, p);
        let lambda = lambda.max(0.0);
        let (xs, col_mean, col_std) = standardize_columns(x, n, p);
        let y_mean = y.iter().sum::<f64>() / n as f64;

        // Initial (unweighted) Ridge fit: intercept = mean(y).
        let ones = vec![1.0; n];
        let ys0: Vec<f64> = y.iter().map(|&v| v - y_mean).collect();
        let mut weights = weighted_ridge(&xs, &ys0, n, p, lambda, &ones);
        let mut intercept = y_mean;

        // δ: caller-supplied (floored) or derived from the initial Ridge
        // residuals via the MAD consistency constant.
        let delta = match delta {
            Some(d) if d.is_finite() => d.max(HUBER_DELTA_FLOOR),
            Some(_) => HUBER_DELTA_FLOOR, // NaN/±inf: documented fallback
            None => {
                let mut r: Vec<f64> = (0..n)
                    .map(|i| y[i] - intercept - dot_row(&xs, &weights, i, p))
                    .collect();
                let med = median(r.clone());
                for v in r.iter_mut() {
                    *v = (*v - med).abs();
                }
                (HUBER_MAD_TO_SIGMA * median(r)).max(HUBER_DELTA_FLOOR)
            }
        };

        // IRLS sweeps (hard cap `max_iter`, early exit on ‖Δw‖₂ < tol).
        for _ in 0..max_iter {
            let mut sw = vec![1.0; n];
            for i in 0..n {
                let r = (y[i] - intercept - dot_row(&xs, &weights, i, p)).abs();
                if r > delta {
                    // δ ≥ HUBER_DELTA_FLOOR > 0 and r > δ ⇒ r > 0: no 0/0.
                    sw[i] = delta / r;
                }
            }
            // Robust location update: the intercept is the weighted mean
            // of y (Σ sw > 0 always — every sw is strictly positive).
            let mut wsum = 0.0;
            let mut bsum = 0.0;
            for i in 0..n {
                wsum += sw[i];
                bsum += sw[i] * y[i];
            }
            let b_new = bsum / wsum;
            let yc: Vec<f64> = (0..n).map(|i| y[i] - b_new).collect();
            let w_new = weighted_ridge(&xs, &yc, n, p, lambda, &sw);
            let shift = w_new
                .iter()
                .zip(weights.iter())
                .map(|(a, b)| (a - b) * (a - b))
                .sum::<f64>()
                .sqrt();
            weights = w_new;
            intercept = b_new;
            if shift < tol {
                break;
            }
        }

        RidgeModel {
            weights,
            intercept,
            col_mean,
            col_std,
            kind: ModelKind::Huber { delta },
        }
    }

    /// Fit Huber with the **rework-base defaults** — the one-arg-simple
    /// form the rework gate uses:
    ///
    /// * δ auto-derived from the initial Ridge residuals:
    ///   `max(1.4826·MAD, [`HUBER_DELTA_FLOOR`])` (the `delta = None`
    ///   path of [`RidgeModel::fit_huber`]),
    /// * [`HUBER_DEFAULT_SWEEPS`] = 25 IRLS sweeps (hard cap),
    /// * [`HUBER_DEFAULT_TOL`] = 1e-9 convergence tolerance.
    ///
    /// Huber is the **rework base model** (the only positive post-fix
    /// pool in the honest-simulator gate); Ridge is a legacy baseline kept
    /// for comparison. Deterministic and single-threaded like `fit_huber`;
    /// panics under the same shape contract.
    #[must_use]
    pub fn fit_huber_default(x: &[f64], y: &[f64], n: usize, p: usize, lambda: f64) -> RidgeModel {
        Self::fit_huber(
            x,
            y,
            n,
            p,
            lambda,
            None,
            HUBER_DEFAULT_SWEEPS,
            HUBER_DEFAULT_TOL,
        )
    }

    /// Fit L2-regularized logistic regression by Newton–Raphson on binary
    /// targets `y01 ∈ {0, 1}` (f64 values; anything else panics —
    /// documented contract). Uniform per-sample weights — the exact
    /// delegate of [`RidgeModel::fit_logistic_weighted`] with
    /// `wᵢ = 1.0` (bit-identical by construction: multiplication by 1.0
    /// is exact in IEEE-754, so the accumulation terms are unchanged).
    ///
    /// **`predict` for [`ModelKind::Logistic`] returns the LINEAR SCORE
    /// (log-odds), NOT a probability.** Probability = `sigmoid(score)`
    /// (see [`sigmoid`]) applied at the call site — the fraction-of-mid
    /// consumers of [`RidgeModel::predict`] are untouched by construction.
    ///
    /// * Design: parameters `[w_0..w_{p−1}, b]` in the standardized space,
    ///   started at zero. Per sweep, gradient
    ///   `g_j = Σᵢ(μᵢ − yᵢ)·x̃ᵢⱼ + λ·w_j`, `g_b = Σᵢ(μᵢ − yᵢ)` (the
    ///   intercept is NOT regularized) and Hessian `H = X̃ᵀWX̃ +
    ///   diag(λ,…,λ, 0)` with `W = diag(μᵢ(1−μᵢ))` — **λ stays in the
    ///   Hessian**: it is the stabilizer that keeps the Newton system
    ///   positive definite, not just a gradient term.
    /// * Early stop on `‖g‖₂ < tol` (gradient tolerance, independent of
    ///   the iteration budget; design default `max_iter = 50`).
    /// * **Rollback guard:** after EVERY Newton update all weights and the
    ///   intercept are checked for NaN/±inf; on detection the update is
    ///   DISCARDED, the solver keeps the previous valid iterate and stops.
    ///   (Saturated or collinear designs can drive `μᵢ(1−μᵢ) → 0`, voiding
    ///   Hessian rows/directions; the guard is what guarantees the model
    ///   never carries a non-finite parameter.)
    /// * Deterministic and single-threaded; no randomness anywhere.
    ///
    /// Panics under the same contract as [`RidgeModel::fit_ridge`], plus
    /// on non-binary `y01` values.
    #[must_use]
    pub fn fit_logistic(
        x: &[f64],
        y01: &[f64],
        n: usize,
        p: usize,
        lambda: f64,
        max_iter: usize,
        tol: f64,
    ) -> RidgeModel {
        let ones = vec![1.0; n];
        Self::fit_logistic_weighted(x, y01, &ones, n, p, lambda, max_iter, tol)
    }

    /// Sample-weighted variant of [`RidgeModel::fit_logistic`]: per-sample
    /// weights `w_i ≥ 0` multiply the per-sample log-likelihood terms, i.e.
    /// the weighted negative log-likelihood
    /// `−Σᵢ wᵢ·[yᵢ·ln μᵢ + (1−yᵢ)·ln(1−μᵢ)] + λ‖w‖²/2` is minimized by the
    /// same L2-regularized Newton–Raphson. Gradient and Hessian accumulate
    /// `wᵢ·(μᵢ − yᵢ)·x̃ᵢⱼ` and `wᵢ·μᵢ(1−μᵢ)·x̃ᵢⱼx̃ᵢₖ` — the same effect as
    /// the Huber-IRLS √w row-scaling pattern
    /// ([`RidgeModel::fit_huber`]'s `weighted_ridge`), applied here inside
    /// the Newton accumulation. The intended consumer is **balanced class
    /// weighting** for imbalanced calibration datasets (`w_pos = N/(2·n_pos)`,
    /// `w_neg = N/(2·n_neg)`), e.g. the P(Fill) gate.
    ///
    /// * All-at-1.0 weights reproduce [`RidgeModel::fit_logistic`]
    ///   **bit-for-bit** (multiplication by 1.0 is exact — pinned by the
    ///   `fit_logistic_weighted_uniform_is_bit_identical` test).
    /// * Weights are NOT renormalized: the objective scales with
    ///   `Σᵢ wᵢ`, so `λ` acts on the same standardized scale regardless of
    ///   the weight scale (balanced weights keep `Σᵢ wᵢ = N` exactly, so
    ///   `λ` keeps its unweighted meaning).
    /// * Same machinery as [`RidgeModel::fit_logistic`]: zero-start,
    ///   unregularized intercept, gradient-norm early stop, per-update
    ///   NaN/±inf rollback guard, deterministic single-threaded sweep.
    ///
    /// Panics under the [`RidgeModel::fit_logistic`] contract, plus when
    /// `w.len() != n` or any `wᵢ` is negative or non-finite (a negative
    /// weight breaks the concavity of the weighted log-likelihood and can
    /// void the Hessian's positive definiteness; NaN would poison the
    /// iterates — both surface loudly instead of silently).
    // 8-arg signature mirrors [`RidgeModel::fit_logistic`] / `fit_huber` /
    // `fit_elastic_net` (the pinned §2.2 fit-contract shape); splitting it
    // into a params struct would break the documented API.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn fit_logistic_weighted(
        x: &[f64],
        y01: &[f64],
        w: &[f64],
        n: usize,
        p: usize,
        lambda: f64,
        max_iter: usize,
        tol: f64,
    ) -> RidgeModel {
        assert_fit_shape(x, y01, n, p);
        assert_eq!(w.len(), n, "w length must equal n");
        for (i, &wi) in w.iter().enumerate() {
            assert!(
                wi.is_finite() && wi >= 0.0,
                "w[{i}] = {wi} must be finite and non-negative"
            );
        }
        for (i, &v) in y01.iter().enumerate() {
            assert!(
                v == 0.0 || v == 1.0,
                "y01[{i}] = {v} is not binary (0.0/1.0)"
            );
        }
        let lambda = lambda.max(0.0);
        let (xs, col_mean, col_std) = standardize_columns(x, n, p);

        // Parameters: p standardized-space weights + intercept (the
        // intercept column is the implicit constant 1 and is unregularized).
        let m = p + 1;
        let mut theta = vec![0.0; m];
        for _ in 0..max_iter {
            let mut g = vec![0.0; m];
            let mut h = vec![0.0; m * m];
            for i in 0..n {
                let score = dot_row(&xs, &theta, i, p) + theta[p];
                let mu = sigmoid(score);
                let wi = w[i];
                let var = wi * (mu * (1.0 - mu));
                let resid = wi * (mu - y01[i]);
                for j in 0..m {
                    let xij = if j < p { xs[i * p + j] } else { 1.0 };
                    g[j] += resid * xij;
                    for k in 0..m {
                        let xik = if k < p { xs[i * p + k] } else { 1.0 };
                        h[j * m + k] += var * xij * xik;
                    }
                }
            }
            for j in 0..p {
                g[j] += lambda * theta[j]; // gradient L2 term (features only)
                h[j * m + j] += lambda; // Hessian L2 term — THE stabilizer
            }
            // Early stop on the gradient norm (before stepping again).
            if g.iter().map(|v| v * v).sum::<f64>().sqrt() < tol {
                break;
            }
            // Newton step: solve H·Δ = −g.
            let mut rhs: Vec<f64> = g.iter().map(|v| -v).collect();
            let step = solve_dense(&mut h, &mut rhs, m);
            let candidate: Vec<f64> = theta.iter().zip(step.iter()).map(|(t, s)| t + s).collect();
            // KNOWN TRAP: saturated/collinear designs can make the Newton
            // update non-finite — roll back to the previous valid iterate
            // and stop (never return NaN/inf parameters).
            if candidate.iter().all(|v| v.is_finite()) {
                theta = candidate;
            } else {
                break;
            }
        }
        let mut weights = theta;
        let intercept = weights.pop().unwrap_or(0.0); // len p+1 by construction
        RidgeModel {
            weights,
            intercept,
            col_mean,
            col_std,
            kind: ModelKind::Logistic,
        }
    }

    /// Predict one row using the STORED standardization (§2.2: the same
    /// code path training used — skew impossible by construction).
    ///
    /// Panics when `x_row.len() != weights.len()` (caller shape bug — the
    /// model is p-dimensional; silent truncation would be a wrong answer).
    #[must_use]
    pub fn predict(&self, x_row: &[f64]) -> f64 {
        assert_eq!(
            x_row.len(),
            self.weights.len(),
            "predict: feature count mismatch"
        );
        let mut acc = self.intercept;
        for (j, &xj) in x_row.iter().enumerate() {
            acc += ((xj - self.col_mean[j]) / self.col_std[j]) * self.weights[j];
        }
        acc
    }

    /// Serialize the model — minimal deterministic JSON written by this
    /// crate and parsed only by [`RidgeModel::from_json`] (serde is not a
    /// dependency by design; the format is pinned by round-trip tests).
    /// Floats use Rust's shortest round-trip `Display`; non-finite values
    /// are refused ([`ModelError::NonFinite`]). The `"delta"` field is
    /// emitted strictly for [`ModelKind::Huber`] (wire counterpart of the
    /// kind-specific validation in [`RidgeModel::from_json`]).
    pub fn to_json(&self) -> Result<String, ModelError> {
        let delta_field = match self.kind {
            ModelKind::Huber { delta } => format!("\"delta\":{},", fmt_f64(delta)?),
            _ => String::new(),
        };
        Ok(format!(
            "{{\"kind\":\"{}\",{}\"p\":{},\"intercept\":{},\"col_mean\":{},\"col_std\":{},\"weights\":{}}}",
            self.kind.as_str(),
            delta_field,
            self.weights.len(),
            fmt_f64(self.intercept)?,
            fmt_f64_slice(&self.col_mean)?,
            fmt_f64_slice(&self.col_std)?,
            fmt_f64_slice(&self.weights)?,
        ))
    }

    /// Parse a model written by [`RidgeModel::to_json`]. Refuses anything
    /// the writer could not have produced (shape mismatches, unknown kind,
    /// non-finite floats, trailing garbage). Kind-specific field
    /// validation: the `"delta"` key is REQUIRED for `kind=huber` and
    /// rejected on every other kind, independent of key order.
    pub fn from_json(s: &str) -> Result<RidgeModel, ModelError> {
        let mut p = JsonParser::new(s);
        p.expect_byte(b'{')?;
        let mut kind_token: Option<String> = None;
        let mut delta: Option<f64> = None;
        let mut p_declared: Option<usize> = None;
        let mut intercept = None;
        let mut col_mean: Option<Vec<f64>> = None;
        let mut col_std: Option<Vec<f64>> = None;
        let mut weights: Option<Vec<f64>> = None;
        loop {
            let key = p.parse_string()?;
            p.expect_byte(b':')?;
            match key.as_str() {
                "kind" => kind_token = Some(p.parse_string()?),
                "delta" => delta = Some(p.parse_f64()?),
                "p" => {
                    let v = p.parse_f64()?;
                    if v.fract() != 0.0 || v < 1.0 || v > MAX_MODEL_FEATURES as f64 {
                        return Err(ModelError::BadFormat("p out of range"));
                    }
                    p_declared = Some(v as usize);
                }
                "intercept" => intercept = Some(p.parse_f64()?),
                "col_mean" => col_mean = Some(p.parse_f64_array()?),
                "col_std" => col_std = Some(p.parse_f64_array()?),
                "weights" => weights = Some(p.parse_f64_array()?),
                _ => return Err(ModelError::BadFormat("unknown key")),
            }
            match p.next_byte()? {
                b',' => {
                    p.pos += 1;
                }
                b'}' => {
                    p.pos += 1;
                    break;
                }
                _ => return Err(ModelError::BadFormat("expected ',' or '}'")),
            }
        }
        p.expect_end()?;
        let weights = weights.ok_or(ModelError::BadFormat("missing weights"))?;
        let col_mean = col_mean.ok_or(ModelError::BadFormat("missing col_mean"))?;
        let col_std = col_std.ok_or(ModelError::BadFormat("missing col_std"))?;
        let intercept = intercept.ok_or(ModelError::BadFormat("missing intercept"))?;
        let kind_token = kind_token.ok_or(ModelError::BadFormat("missing kind"))?;
        let p_declared = p_declared.ok_or(ModelError::BadFormat("missing p"))?;
        // Kind assembly with kind-specific field presence validation (the
        // `"delta"` key belongs to huber ONLY — checked for every order of
        // the JSON keys).
        let kind = match kind_token.as_str() {
            "huber" => {
                let d = delta.ok_or(ModelError::BadFormat("huber model missing \"delta\""))?;
                ModelKind::Huber { delta: d }
            }
            _ if delta.is_some() => {
                return Err(ModelError::BadFormat(
                    "\"delta\" is only valid for kind=huber",
                ))
            }
            "ridge" => ModelKind::Ridge,
            "elastic_net" => ModelKind::ElasticNet,
            "logistic" => ModelKind::Logistic,
            _ => return Err(ModelError::BadFormat("unknown kind token")),
        };
        if weights.len() != col_mean.len() || weights.len() != col_std.len() {
            return Err(ModelError::ShapeMismatch);
        }
        if weights.len() != p_declared {
            return Err(ModelError::ShapeMismatch);
        }
        Ok(RidgeModel {
            weights,
            intercept,
            col_mean,
            col_std,
            kind,
        })
    }
}

/// Format one finite float (shortest round-trip) or refuse non-finite.
fn fmt_f64(v: f64) -> Result<String, ModelError> {
    if v.is_finite() {
        Ok(format!("{v}"))
    } else {
        Err(ModelError::NonFinite)
    }
}

/// Format a `[f64]` as a JSON array of finite floats.
fn fmt_f64_slice(v: &[f64]) -> Result<String, ModelError> {
    let mut s = String::from("[");
    for (i, x) in v.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        s.push_str(&fmt_f64(*x)?);
    }
    s.push(']');
    Ok(s)
}

/// Minimal JSON scanner for the exact shape [`RidgeModel::to_json`] writes.
struct JsonParser<'a> {
    b: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn new(s: &'a str) -> JsonParser<'a> {
        JsonParser {
            b: s.as_bytes(),
            pos: 0,
        }
    }

    fn skip_ws(&mut self) {
        while self.pos < self.b.len() && matches!(self.b[self.pos], b' ' | b'\t' | b'\n' | b'\r') {
            self.pos += 1;
        }
    }

    fn next_byte(&mut self) -> Result<u8, ModelError> {
        self.skip_ws();
        self.b
            .get(self.pos)
            .copied()
            .ok_or(ModelError::BadFormat("unexpected end"))
    }

    fn expect_byte(&mut self, c: u8) -> Result<(), ModelError> {
        let got = self.next_byte()?;
        if got != c {
            return Err(ModelError::BadFormat("unexpected character"));
        }
        self.pos += 1;
        Ok(())
    }

    /// All bytes consumed (ignoring trailing whitespace)?
    fn expect_end(&mut self) -> Result<(), ModelError> {
        self.skip_ws();
        if self.pos == self.b.len() {
            Ok(())
        } else {
            Err(ModelError::BadFormat("trailing bytes after model"))
        }
    }

    /// Parse a quoted string (no escapes — the writer never emits them).
    fn parse_string(&mut self) -> Result<String, ModelError> {
        self.expect_byte(b'"')?;
        let start = self.pos;
        while self.pos < self.b.len() && self.b[self.pos] != b'"' {
            self.pos += 1;
        }
        if self.pos >= self.b.len() {
            return Err(ModelError::BadFormat("unterminated string"));
        }
        let s = core::str::from_utf8(&self.b[start..self.pos])
            .map_err(|_| ModelError::BadFormat("non-utf8 string"))?
            .to_owned();
        self.pos += 1; // closing quote
        Ok(s)
    }

    /// Parse one number token (JSON number subset) and require finiteness.
    fn parse_f64(&mut self) -> Result<f64, ModelError> {
        self.skip_ws();
        let start = self.pos;
        while self.pos < self.b.len()
            && matches!(
                self.b[self.pos],
                b'0'..=b'9' | b'+' | b'-' | b'.' | b'e' | b'E'
            )
        {
            self.pos += 1;
        }
        if self.pos == start {
            return Err(ModelError::BadFormat("expected a number"));
        }
        let tok = core::str::from_utf8(&self.b[start..self.pos])
            .map_err(|_| ModelError::BadFormat("non-utf8 number"))?;
        let v: f64 = tok
            .parse()
            .map_err(|_| ModelError::BadFormat("bad number"))?;
        if !v.is_finite() {
            return Err(ModelError::NonFinite);
        }
        Ok(v)
    }

    /// Parse `[f64, f64, ...]` (possibly empty).
    fn parse_f64_array(&mut self) -> Result<Vec<f64>, ModelError> {
        self.expect_byte(b'[')?;
        let mut out = Vec::new();
        if self.next_byte()? == b']' {
            self.pos += 1;
            return Ok(out);
        }
        loop {
            out.push(self.parse_f64()?);
            match self.next_byte()? {
                b',' => self.pos += 1,
                b']' => {
                    self.pos += 1;
                    return Ok(out);
                }
                _ => return Err(ModelError::BadFormat("expected ',' or ']' in array")),
            }
        }
    }
}

/// Shared shape contract (documented panics): `x` row-major n×p, `y`
/// length n, `1 ≤ p ≤ [`MAX_MODEL_FEATURES`]`, `n ≥ 1`.
fn assert_fit_shape(x: &[f64], y: &[f64], n: usize, p: usize) {
    assert_eq!(x.len(), n * p, "x must be row-major n×p");
    assert_eq!(y.len(), n, "y length must equal n");
    assert!(p >= 1, "at least one feature required");
    assert!(
        p <= MAX_MODEL_FEATURES,
        "p exceeds the design ceiling (MAX_MODEL_FEATURES)"
    );
    assert!(n >= 1, "at least one observation required");
}

/// Shared fitting path: validate shapes, standardize, delegate the solver;
/// returns (weights, col_mean, col_std, mean(y)).
fn fit_common(
    x: &[f64],
    y: &[f64],
    n: usize,
    p: usize,
    solve: impl FnOnce(&[f64], &[f64]) -> Vec<f64>,
) -> (Vec<f64>, Vec<f64>, Vec<f64>, f64) {
    assert_fit_shape(x, y, n, p);
    let (xs, col_mean, col_std) = standardize_columns(x, n, p);
    let y_mean = y.iter().sum::<f64>() / n as f64;
    let ys: Vec<f64> = y.iter().map(|&v| v - y_mean).collect();
    let weights = solve(&xs, &ys);
    (weights, col_mean, col_std, y_mean)
}

/// Standardize columns: returns (X̃ row-major, means, stds).
/// A column with std ≤ `STD_EPS` (constant) keeps std = 1.0.
fn standardize_columns(x: &[f64], n: usize, p: usize) -> (Vec<f64>, Vec<f64>, Vec<f64>) {
    let mut col_mean = vec![0.0; p];
    for i in 0..n {
        for (j, m) in col_mean.iter_mut().enumerate() {
            *m += x[i * p + j];
        }
    }
    for m in &mut col_mean {
        *m /= n as f64;
    }
    let mut col_std = vec![0.0; p];
    for i in 0..n {
        for (j, s) in col_std.iter_mut().enumerate() {
            let d = x[i * p + j] - col_mean[j];
            *s += d * d;
        }
    }
    for s in &mut col_std {
        let v = (*s / n as f64).sqrt();
        *s = if v > STD_EPS { v } else { 1.0 };
    }
    let mut xs = vec![0.0; n * p];
    for i in 0..n {
        for j in 0..p {
            xs[i * p + j] = (x[i * p + j] - col_mean[j]) / col_std[j];
        }
    }
    (xs, col_mean, col_std)
}

/// `a += X̃ᵀX̃` (row-major p×p, symmetric).
fn gram(xs: &[f64], n: usize, p: usize, a: &mut [f64]) {
    for i in 0..n {
        for j in 0..p {
            let xij = xs[i * p + j];
            if xij == 0.0 {
                continue;
            }
            for k in j..p {
                let v = xij * xs[i * p + k];
                a[j * p + k] += v;
                if k != j {
                    a[k * p + j] += v;
                }
            }
        }
    }
}

/// `b += X̃ᵀys`.
fn xty(xs: &[f64], ys: &[f64], n: usize, p: usize, b: &mut [f64]) {
    for i in 0..n {
        let yi = ys[i];
        for j in 0..p {
            b[j] += xs[i * p + j] * yi;
        }
    }
}

/// Gaussian elimination with partial pivoting on `a` (p×p row-major,
/// destroyed) and `b` (length p, becomes the solution). Tiny-pivot guard:
/// see the module numerics note.
fn solve_dense(a: &mut [f64], b: &mut [f64], p: usize) -> Vec<f64> {
    for col in 0..p {
        // Partial pivot: largest |a[row][col]| for row ≥ col.
        let mut best = col;
        let mut best_abs = a[col * p + col].abs();
        for row in col + 1..p {
            let v = a[row * p + col].abs();
            if v > best_abs {
                best_abs = v;
                best = row;
            }
        }
        if best != col {
            for k in 0..p {
                a.swap(col * p + k, best * p + k);
            }
            b.swap(col, best);
        }
        // Degenerate direction: substitute the guard pivot (deterministic
        // fallback, effectively zeroes this direction).
        let pivot = a[col * p + col];
        let pivot = if pivot.abs() < PIVOT_EPS {
            PIVOT_EPS.copysign(pivot)
        } else {
            pivot
        };
        a[col * p + col] = pivot;
        // Eliminate below.
        for row in col + 1..p {
            let factor = a[row * p + col] / pivot;
            if factor == 0.0 {
                continue;
            }
            a[row * p + col] = 0.0;
            for k in col + 1..p {
                a[row * p + k] -= factor * a[col * p + k];
            }
            b[row] -= factor * b[col];
        }
    }
    // Back substitution.
    let mut out = vec![0.0; p];
    for row in (0..p).rev() {
        let mut s = b[row];
        for k in row + 1..p {
            s -= a[row * p + k] * out[k];
        }
        let pivot = a[row * p + row];
        let pivot = if pivot.abs() < PIVOT_EPS {
            PIVOT_EPS.copysign(pivot)
        } else {
            pivot
        };
        out[row] = s / pivot;
    }
    out
}

/// Coordinate descent on standardized data; returns the weights.
/// 8 positional args mirror the public pinned signature (see
/// [`elastic_net`]); internal helper keeps the same shape for symmetry.
#[allow(clippy::too_many_arguments)]
fn coordinate_descent(
    xs: &[f64],
    ys: &[f64],
    n: usize,
    p: usize,
    alpha: f64,
    lambda: f64,
    max_iter: usize,
    tol: f64,
) -> Vec<f64> {
    let alpha = alpha.clamp(0.0, 1.0);
    let lambda = lambda.max(0.0);
    // Column norms z_j = mean(x̃_j²) (≈ 1 after standardization; computed
    // for robustness, never assumed).
    let mut z = vec![0.0; p];
    for i in 0..n {
        for j in 0..p {
            z[j] += xs[i * p + j] * xs[i * p + j];
        }
    }
    for v in &mut z {
        *v /= n as f64;
    }
    // Residual r = ỹ − X̃w, maintained incrementally (w starts at 0).
    let mut r: Vec<f64> = ys.to_vec();
    let mut w = vec![0.0; p];
    for _ in 0..max_iter {
        let mut max_delta = 0.0f64;
        for j in 0..p {
            // ρ_j = mean(x̃_j · (r + x̃_j·w_j)) — partial residual.
            let mut rho = 0.0;
            for i in 0..n {
                rho += xs[i * p + j] * (r[i] + xs[i * p + j] * w[j]);
            }
            rho /= n as f64;
            let l1 = lambda * alpha;
            let w_new = soft_threshold(rho, l1) / (z[j] + lambda * (1.0 - alpha));
            let delta = w_new - w[j];
            if delta != 0.0 {
                for i in 0..n {
                    r[i] -= xs[i * p + j] * delta;
                }
                max_delta = max_delta.max(delta.abs());
            }
            w[j] = w_new;
        }
        if max_delta < tol {
            break;
        }
    }
    w
}

/// Soft-threshold operator `S(ρ, t) = sign(ρ)·max(|ρ| − t, 0)`.
fn soft_threshold(rho: f64, t: f64) -> f64 {
    if rho > t {
        rho - t
    } else if rho < -t {
        rho + t
    } else {
        0.0
    }
}

/// Logistic function `σ(x) = 1/(1 + e^(−x))` — **contains no
/// `exp`/`ln`/`pow`** (plan invariant II.2.4): a Padé rational surrogate
/// on `|x| ≤ SIGMOID_CLAMP = 8`, HARD-CLAMPED outside (`x > 8 → 1.0`,
/// `x < −8 → 0.0`).
///
/// Construction: with `t = x²`, `σ(x) = 1/2 + x·P(t)/Q(t)` where `P/Q` is
/// the exact `[3/3]` Padé approximant (in `t`) of the odd part
/// `(σ(x) − 1/2)/x = tanh(x/2)/(2x)`:
/// `P = 1/4 + (5/624)·t + (1/22880)·t² + (1/34594560)·t³`,
/// `Q = 1 + (3/26)·t + (5/3432)·t² + (1/308880)·t³`.
/// Lower orders ([2/2]) overshoot the 1e-6 band (max err 1.1e-5 at
/// |x| = 4); [3/3] is the smallest passing order. Verified by tests in
/// `tests/models.rs` (references via `f64::exp` live in TESTS ONLY):
/// * `|σ_pade − σ_true| ≤ 1e-6` on `|x| ≤ 4` (measured max ≈ 5.6e-9,
///   at |x| = 4) and `≤ 1e-4` on `4 < |x| ≤ 8` (measured max ≈ 7.5e-6);
/// * non-decreasing on a dense 1e-3-step grid over `[−8, 8]` — `Q ≥ 1 >
///   0` on the whole clamped domain `t ∈ [0, 64]`, so the rational core
///   cannot wiggle;
/// * `σ(0) = 0.5` exactly and `σ(−x) = 1 − σ(x)` by construction (the
///   correction term is odd).
///
/// NaN input propagates (both clamps are false; the core keeps NaN).
#[must_use]
pub fn sigmoid(x: f64) -> f64 {
    if x > SIGMOID_CLAMP {
        return 1.0;
    }
    if x < -SIGMOID_CLAMP {
        return 0.0;
    }
    let t = x * x;
    let num = SIGMOID_P0 + t * (SIGMOID_P1 + t * (SIGMOID_P2 + t * SIGMOID_P3));
    let den = SIGMOID_Q0 + t * (SIGMOID_Q1 + t * (SIGMOID_Q2 + t * SIGMOID_Q3));
    0.5 + x * num / den
}

/// Row `i` of `xs` (row-major n×p) dotted with `w` (p ≤ 16).
fn dot_row(xs: &[f64], w: &[f64], i: usize, p: usize) -> f64 {
    let mut s = 0.0;
    for j in 0..p {
        s += xs[i * p + j] * w[j];
    }
    s
}

/// Closed-form Ridge on (optionally row-weighted) standardized data:
/// every standardized row AND `y` entry is scaled by `√sw[i]`, then the
/// `gram`/`xty`/`solve_dense` machinery runs exactly as in
/// [`RidgeModel::fit_ridge`]. `sw.len() == n`; an all-1.0 slice reproduces
/// the unweighted solve bit-for-bit (√1 = 1 is exact).
fn weighted_ridge(xs: &[f64], ys: &[f64], n: usize, p: usize, lambda: f64, sw: &[f64]) -> Vec<f64> {
    let mut xw = vec![0.0; n * p];
    let mut yw = vec![0.0; n];
    for i in 0..n {
        let s = sw[i].sqrt();
        for j in 0..p {
            xw[i * p + j] = xs[i * p + j] * s;
        }
        yw[i] = ys[i] * s;
    }
    let mut a = vec![0.0; p * p];
    gram(&xw, n, p, &mut a);
    for j in 0..p {
        a[j * p + j] += lambda.max(0.0);
    }
    let mut b = vec![0.0; p];
    xty(&xw, &yw, n, p, &mut b);
    solve_dense(&mut a, &mut b, p)
}

/// Median of a sample (consumed): average of the two central order
/// statistics for even length. `total_cmp` keeps the sort total and
/// platform-independent (determinism contract).
fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    let m = v.len() / 2;
    if v.len() % 2 == 1 {
        v[m]
    } else {
        (v[m - 1] + v[m]) / 2.0
    }
}

/// Closed-form Ridge on raw (unstandardized-by-caller) data.
///
/// Returns standardized-space weights: the function computes the column
/// mean/std itself; callers that keep a [`RidgeModel`] should prefer
/// [`RidgeModel::fit_ridge`] (which also stores them). `n` observations ×
/// `p` features (row-major `x`); `λ` on the standardized scale. See the
/// module docs for the numerics contract (partial pivoting, tiny-pivot
/// guard). Panics on shape mismatches, `p = 0` or `p > 16`.
#[must_use]
pub fn ridge_solve(x: &[f64], y: &[f64], n: usize, p: usize, lambda: f64) -> Vec<f64> {
    let (weights, _, _, _) = fit_common(x, y, n, p, |xs, ys| {
        let mut a = vec![0.0; p * p];
        gram(xs, n, p, &mut a);
        for j in 0..p {
            a[j * p + j] += lambda.max(0.0);
        }
        let mut b = vec![0.0; p];
        xty(xs, ys, n, p, &mut b);
        solve_dense(&mut a, &mut b, p)
    });
    weights
}

/// ElasticNet coordinate descent on raw (unstandardized-by-caller) data.
/// Returns standardized-space weights (see [`ridge_solve`]); the model
/// wrapper is [`RidgeModel::fit_elastic_net`]. `alpha` = L1 share (0 =
/// pure L2, 1 = pure LASSO), `lambda` ≥ 0 on the standardized scale.
// 8-arg signature pinned by the design contract (§2.2).
#[allow(clippy::too_many_arguments)]
#[must_use]
pub fn elastic_net(
    x: &[f64],
    y: &[f64],
    n: usize,
    p: usize,
    alpha: f64,
    lambda: f64,
    max_iter: usize,
    tol: f64,
) -> Vec<f64> {
    let (weights, _, _, _) = fit_common(x, y, n, p, |xs, ys| {
        coordinate_descent(xs, ys, n, p, alpha, lambda, max_iter, tol)
    });
    weights
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn soft_threshold_known_values() {
        assert_eq!(soft_threshold(3.0, 1.0), 2.0);
        assert_eq!(soft_threshold(-3.0, 1.0), -2.0);
        assert_eq!(soft_threshold(0.5, 1.0), 0.0);
        assert_eq!(soft_threshold(-0.5, 1.0), 0.0);
    }

    #[test]
    fn solve_dense_3x3_partial_pivot() {
        // Deliberately ill-ordered diagonal to force row swaps.
        // System: [[0,1,2],[3,-1,4],[5,6,0.5]]·x = [8, 13, 18.5] → x = [1,2,3].
        let mut a = vec![0.0, 1.0, 2.0, 3.0, -1.0, 4.0, 5.0, 6.0, 0.5];
        let mut b = vec![8.0, 13.0, 18.5];
        let x = solve_dense(&mut a, &mut b, 3);
        assert!((x[0] - 1.0).abs() < 1e-12);
        assert!((x[1] - 2.0).abs() < 1e-12);
        assert!((x[2] - 3.0).abs() < 1e-12);
    }

    #[test]
    fn from_json_rejects_trailing_bytes() {
        let m = RidgeModel::fit_ridge(&[1.0, 2.0, 3.0], &[1.0, 2.0, 3.0], 3, 1, 0.0);
        let s = m.to_json().unwrap();
        let mut junk = s.clone();
        junk.push_str("garbage");
        assert_eq!(
            RidgeModel::from_json(&junk),
            Err(ModelError::BadFormat("trailing bytes after model"))
        );
        // Trailing whitespace is fine.
        assert!(RidgeModel::from_json(&(s + "\n")).is_ok());
    }
}
