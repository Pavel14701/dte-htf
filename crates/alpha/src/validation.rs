//! Validation statistics (`docs/truth_engine_design.md` §2.3).
//!
//! * [`purged_walk_forward`] — sliding train/test folds with the pinned
//!   purge rule; no shuffling anywhere.
//! * [`cross_day_walk_forward`] — cross-day OOS folds (rework scheme):
//!   test windows grouped by UTC calendar day, training on ALL rows
//!   strictly before the test day (same purge/embargo rule); no sliding
//!   window across day boundaries.
//! * [`dsr`] / [`dsr_with_moments`] — Deflated Sharpe Ratio
//!   (Bailey & López de Prado 2014, "The Deflated Sharpe Ratio", Journal
//!   of Portfolio Management) with the eN-try SR-benchmark correction.
//! * [`pbo_cscv`] — Probability of Backtest Overfitting via
//!   Combinatorially-Symmetric Cross-Validation (Bailey, Borwein,
//!   López de Prado & Zhu, "Pseudo-Mathematics and Financial
//!   Charlatanism", Notices of the AMS 61(5), 2014 / JCD 2017).
//! * [`block_bootstrap_pvalue`] — circular block bootstrap one-sided
//!   p-value on the strategy-minus-baseline difference series.
//! * [`pearson_ic`] — information coefficient IC(feature, label).
//! * [`brier_score`] / [`log_loss`] / [`reliability_bins`] / [`ece`] /
//!   [`roc_auc`] / [`precision_recall_at`] — probabilistic classification
//!   metrics on predicted probabilities vs binary outcomes: Brier score,
//!   clamped log-loss, equal-width reliability bins, Expected Calibration
//!   Error (the numeric P6 gate: ECE < 0.05 for P(Fill) calibration),
//!   rank-based ROC AUC (Mann–Whitney U), and precision/recall at a
//!   threshold.
//!
//! All functions are pure and deterministic (seeded xorshift64* where
//! randomness is needed; `f64::total_cmp` for float ordering).

use core::f64::consts::{E, SQRT_2};

/// Euler–Mascheroni constant γ (no `std` constant exists; the
/// `approx_constant` lint is silenced for this deliberate literal).
#[allow(clippy::approx_constant)]
const EULER_GAMMA: f64 = 0.577_215_664_901_532_9;

/// Walk-forward configuration (sliding windows, contract §2.3).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct WfConfig {
    /// Training window size in rows (slides forward).
    pub train_rows: usize,
    /// Test window size in rows (= fold step).
    pub test_rows: usize,
    /// Embargo (ms) subtracted from the test window start for the purge
    /// rule; protects against serial correlation across the boundary.
    pub embargo_ms: i64,
    /// Label horizon (ms): forward returns of training rows near the test
    /// start would overlap the test window — purged together with embargo.
    pub label_horizon_ms: i64,
}

/// One walk-forward fold: index sets into the labeled-row slice
/// (row order is time order — folds are never shuffled).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WfFold {
    /// Training row indices (already purged).
    pub train_idx: Vec<usize>,
    /// Test row indices (contiguous range `step..step+test_rows`).
    pub test_idx: Vec<usize>,
}

/// Build purged walk-forward folds over labeled rows (§2.3).
///
/// Sliding scheme (pinned): test window = `k·test_rows .. (k+1)·test_rows`;
/// training = the `train_rows` rows immediately BEFORE the test window,
/// minus the purge. **Purge formula**: a training row `i` is excluded iff
///
/// ```text
/// test_start_ts − row_i.ts < embargo_ms + label_horizon_ms
/// ```
///
/// i.e. a row whose label window (ts + horizon) can reach into the test
/// period (plus the embargo buffer) never trains a model evaluated on
/// that period. A row exactly `embargo + horizon` away IS kept (the rule
/// is a strict `<`). NO shuffling anywhere; folds with an empty purged
/// training set are skipped (nothing to fit).
#[must_use]
pub fn purged_walk_forward(rows: &[crate::features::LabeledRow], cfg: WfConfig) -> Vec<WfFold> {
    let mut folds = Vec::new();
    if cfg.test_rows == 0 {
        return folds;
    }
    let purge = cfg.embargo_ms.max(0) + cfg.label_horizon_ms.max(0);
    let mut start = 0usize;
    while start + cfg.test_rows <= rows.len() {
        let train_start = start.saturating_sub(cfg.train_rows);
        let test_start_ts = rows[start].ts_ms;
        let train_idx: Vec<usize> = (train_start..start)
            .filter(|&i| test_start_ts.saturating_sub(rows[i].ts_ms) >= purge)
            .collect();
        if !train_idx.is_empty() {
            folds.push(WfFold {
                train_idx,
                test_idx: (start..start + cfg.test_rows).collect(),
            });
        }
        start += cfg.test_rows;
    }
    folds
}

/// Build **cross-day walk-forward** folds over labeled rows (rework OOS
/// scheme): the test windows are grouped by the UTC calendar day of the
/// row timestamp, and each fold for day `D` trains on ALL rows strictly
/// before day-`D` start (no sliding window across the day boundary —
/// nothing after day-`D` start can ever train a model tested on day `D`).
/// For a 3-day archive: train d1 → test d2, train d1+d2 → test d3.
///
/// * Days are identified by `ts_ms.div_euclid(86_400_000)` (UTC epoch day
///   of `ts_ms`); a "day" exists only where rows exist. Folds come in
///   ascending day order; test indices are the day's rows in row order.
/// * **Purge/embargo (same rule as [`purged_walk_forward`]):** a training
///   row `i` is excluded iff
///   `day_D_start_ts − rows[i].ts_ms < embargo_ms + label_horizon_ms`
///   (strict `<` — a row exactly `embargo + horizon` before the day start
///   IS kept). The rule genuinely bites at day boundaries: a late
///   previous-day row (23:59:59.999) can sit inside the purge window of
///   the next day's start and is dropped.
/// * `train_rows` caps the purged training set to the most recent
///   `train_rows` rows before the day start; **0 = unlimited** (the
///   cross-day default — all rows strictly before day start, per the
///   rework plan).
/// * `test_rows` caps the day's test set to its FIRST `test_rows` rows;
///   **0 = the whole day** (the cross-day default). It is a cap, not a
///   minimum: a day with fewer rows tests on the whole day.
/// * Folds with an EMPTY purged training set are skipped (nothing to
///   fit) — same rule as [`purged_walk_forward`]; the archive's first day
///   is skipped by this rule automatically.
///
/// Deterministic: pure function of the (sorted, non-decreasing `ts_ms`)
/// input; folds are never shuffled. Debug-asserts the sortedness
/// contract shared with [`label_rows`](crate::features::label_rows).
#[must_use]
pub fn cross_day_walk_forward(
    labeled: &[crate::features::LabeledRow],
    train_rows: usize,
    test_rows: usize,
    embargo_ms: i64,
    label_horizon_ms: i64,
) -> Vec<WfFold> {
    let mut folds = Vec::new();
    if labeled.is_empty() {
        return folds;
    }
    const DAY_MS: i64 = 86_400_000;
    let purge = embargo_ms.max(0) + label_horizon_ms.max(0);
    let mut start = 0usize;
    while start < labeled.len() {
        debug_assert!(
            start == 0 || labeled[start - 1].ts_ms <= labeled[start].ts_ms,
            "rows must be sorted by ts_ms non-decreasing"
        );
        let day = labeled[start].ts_ms.div_euclid(DAY_MS);
        let day_start_ts = day * DAY_MS;
        let mut end = start;
        while end < labeled.len() && labeled[end].ts_ms.div_euclid(DAY_MS) == day {
            end += 1;
        }
        // Test set: the day's rows (capped to the first `test_rows` when
        // requested). Never empty — the day block is non-empty by
        // construction and `test_rows` is a cap, not a minimum.
        let test_end = if test_rows == 0 {
            end
        } else {
            (start + test_rows).min(end)
        };
        // Train candidates: ALL rows strictly before day-D start. Rows in
        // `[0, start)` belong to earlier days (sorted input), so their ts
        // is `< day_start_ts` by construction — no later-day row can leak
        // into an earlier fold.
        let mut train_idx: Vec<usize> = (0..start)
            .filter(|&i| day_start_ts.saturating_sub(labeled[i].ts_ms) >= purge)
            .collect();
        if train_rows > 0 && train_idx.len() > train_rows {
            let keep_from = train_idx.len() - train_rows;
            train_idx = train_idx[keep_from..].to_vec();
        }
        if !train_idx.is_empty() {
            folds.push(WfFold {
                train_idx,
                test_idx: (start..test_end).collect(),
            });
        }
        start = end;
    }
    folds
}

/// Standard normal CDF `Φ(x)` via the erf approximation
/// (Abramowitz & Stegun 7.1.26, |err| ≤ 1.5e-7).
#[must_use]
pub fn norm_cdf(x: f64) -> f64 {
    0.5 * (1.0 + erf(x / SQRT_2))
}

/// `erf(x)` — Abramowitz & Stegun 7.1.26 rational approximation
/// (`erf(x) ≈ 1 − P(t)·e^{−x²}`, `t = 1/(1 + 0.3275911·|x|)`).
#[must_use]
pub fn erf(x: f64) -> f64 {
    let sign = if x < 0.0 { -1.0 } else { 1.0 };
    let ax = x.abs();
    let t = 1.0 / (1.0 + 0.327_591_1 * ax);
    let poly = t
        * (0.254_829_592
            + t * (-0.284_496_736
                + t * (1.421_413_741 + t * (-1.453_152_027 + t * 1.061_405_429))));
    sign * (1.0 - poly * (-ax * ax).exp())
}

/// Standard normal inverse CDF `Φ⁻¹(p)` — Beasley–Springer–Moro
/// (Moro 1995), relative error < 1e-8 over the practical domain;
/// `p` is clamped into `(1e-12, 1−1e-12)`.
#[must_use]
#[allow(clippy::excessive_nesting)] // Horner schemes are flat arithmetic
pub fn norm_ppf(p: f64) -> f64 {
    let a = [
        -3.969_683_028_665_376e1,
        2.209_460_984_245_205e2,
        -2.759_285_104_469_687e2,
        1.383_577_518_672_69e2,
        -3.066_479_806_614_716e1,
        2.506_628_277_459_239,
    ];
    let b = [
        -5.447_609_879_822_406e1,
        1.615_858_368_580_409e2,
        -1.556_989_798_598_866e2,
        6.680_131_188_771_972e1,
        -1.328_068_155_288_572e1,
    ];
    let c = [
        -7.784_894_002_430_293e-3,
        -3.223_964_580_411_365e-1,
        -2.400_757_271_938_778,
        -2.549_732_539_343_734,
        4.374_664_141_464_968,
        2.938_163_982_698_783,
    ];
    let d = [
        7.784_695_709_041_462e-3,
        0.322_467_129_070_039_8,
        2.445_134_137_142_996,
        3.754_408_661_907_416,
    ];
    let p_low = 0.024_25;
    let p = p.clamp(1e-12, 1.0 - 1e-12);
    if p < p_low {
        // Lower region.
        let q = (-2.0 * p.ln()).sqrt();
        (((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5])
            / ((((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1.0)
    } else if p <= 1.0 - p_low {
        // Central region.
        let q = p - 0.5;
        let r = q * q;
        (((((a[0] * r + a[1]) * r + a[2]) * r + a[3]) * r + a[4]) * r + a[5]) * q
            / (((((b[0] * r + b[1]) * r + b[2]) * r + b[3]) * r + b[4]) * r + 1.0)
    } else {
        // Upper region.
        let q = (-2.0 * (1.0 - p).ln()).sqrt();
        -(((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5])
            / ((((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1.0)
    }
}

/// Logit of a Sharpe ratio, `ln((1+SR)/(1−SR))`, with SR clipped into
/// `±(1 − 1e-9)` — the CSCV λ input (see [`pbo_cscv`]); clipping keeps
/// the logit finite when a half-window SR estimate reaches ±1+.
#[must_use]
pub fn logit_sr(sr: f64) -> f64 {
    let s = sr.clamp(-(1.0 - 1e-9), 1.0 - 1e-9);
    ((1.0 + s) / (1.0 - s)).ln()
}

/// Deflated Sharpe Ratio with default normal moments
/// (`skew = 0`, `kurt = 3`).
///
/// * `sr_mean` — the candidate strategy's SR estimate.
/// * `sr_variance_across_trials` — variance of SR estimates across the
///   `trials` configurations tried (the "trial" population).
/// * `trials` — number of configurations tried (eN-try correction; 1
///   disables it, SR₀ = 0).
/// * `n_obs` — observations behind `sr_mean`.
#[must_use]
pub fn dsr(sr_mean: f64, sr_variance_across_trials: f64, trials: u32, n_obs: u32) -> f64 {
    dsr_with_moments(sr_mean, sr_variance_across_trials, 0.0, 3.0, trials, n_obs)
}

/// Deflated Sharpe Ratio, Bailey & López de Prado (2014):
///
/// ```text
/// SR₀  = sqrt(V[SR across trials]) · ((1−γ)·Φ⁻¹(1−1/N) + γ·Φ⁻¹(1−1/(N·e)))
/// DSR  = Φ( (SR − SR₀)·sqrt(T−1)
///           / sqrt(1 − γ₃·SR + ((γ₄−3)/4)·SR²) )
/// ```
///
/// with γ = Euler–Mascheroni, N = `trials`, T = `n_obs`, γ₃ = `skew`,
/// γ₄ = `kurt` (RAW kurtosis, 3 = normal; the formula uses the excess
/// `(γ₄−3)/4`). The denominator is floored at `1e-12` (a degenerate
/// moment set cannot produce NaN). `trials ≤ 1` → SR₀ = 0 (PSR limit);
/// `n_obs = 1` → sqrt(0) = 0 → DSR = 0.5 unless the argument is signed.
#[must_use]
pub fn dsr_with_moments(
    sr_mean: f64,
    sr_variance_across_trials: f64,
    skew: f64,
    kurt: f64,
    trials: u32,
    n_obs: u32,
) -> f64 {
    let sr0 = if trials <= 1 {
        0.0
    } else {
        let n = trials as f64;
        let z1 = norm_ppf(1.0 - 1.0 / n);
        let z2 = norm_ppf(1.0 - 1.0 / (n * E));
        sr_variance_across_trials.max(0.0).sqrt() * ((1.0 - EULER_GAMMA) * z1 + EULER_GAMMA * z2)
    };
    let denom = (1.0 - skew * sr_mean + (kurt - 3.0) / 4.0 * sr_mean * sr_mean)
        .max(1e-12)
        .sqrt();
    let num = (sr_mean - sr0) * (n_obs.saturating_sub(1) as f64).sqrt();
    norm_cdf(num / denom)
}

/// Diagnostic companions of [`pbo_cscv`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PboDiag {
    /// Probability of backtest overfitting (see [`pbo_cscv`]).
    pub pbo: f64,
    /// Median over combinations of
    /// `λ = logit(SR_test) − logit(SR_train)` of the in-sample-best
    /// strategy (López de Prado's performance-degradation diagnostic:
    /// median λ < 0 is the classic overfitting smell).
    pub median_lambda_is_best: f64,
}

/// PBO via CSCV (Bailey–Borwein–López de Prado–Zhu). Returns just the
/// PBO; [`pbo_cscv_diag`] additionally reports the median λ of the
/// in-sample-best strategy.
///
/// `returns_matrix[s]` is strategy `s`'s per-observation return series;
/// all columns must have equal length `T`.
///
/// Procedure (pinned): split `T = S·(T/S)` into `S = n_partitions` even
/// row blocks (tail truncated); for every `C(S, S/2)` combination, train
/// half vs complement test half; per strategy compute train/test SR
/// (non-annualized `mean/std`, zero-variance window → SR = 0) and the
/// logit λ = `ln((1+SR_test)/(1−SR_test)) − ln((1+SR_train)/(1−SR_train))`.
/// The **in-sample best** strategy (`argmax SR_train`, ties → lowest
/// index) is counted a failure when its rank among strategies ordered by
/// λ falls in the worse half (0-based position ≥ `N/2`; ties broken by
/// ascending strategy index). PBO = failures / combinations.
///
/// Constraints (panic on violation, documented contract): ≥ 2 strategies,
/// `2 ≤ S ≤ 16` and even, non-equal column lengths.
pub fn pbo_cscv(returns_matrix: &[Vec<f64>], n_partitions: usize) -> f64 {
    pbo_cscv_diag(returns_matrix, n_partitions).pbo
}

/// [`pbo_cscv`] with the λ diagnostic.
pub fn pbo_cscv_diag(returns_matrix: &[Vec<f64>], n_partitions: usize) -> PboDiag {
    let n_strategies = returns_matrix.len();
    assert!(n_strategies >= 2, "CSCV needs at least 2 strategies");
    let t_total = returns_matrix[0].len();
    assert!(
        returns_matrix.iter().all(|c| c.len() == t_total),
        "CSCV columns must have equal length"
    );
    assert!(
        (2..=16).contains(&n_partitions) && n_partitions % 2 == 0,
        "n_partitions must be even and in 2..=16"
    );
    let part = t_total / n_partitions;
    assert!(part >= 1, "T smaller than n_partitions");
    let used = part * n_partitions;
    let half = n_partitions / 2;

    let mut combinations = 0u64;
    let mut failures = 0u64;
    let mut lambda_best: Vec<f64> = Vec::new();

    for mask in 0..(1u64 << n_partitions) {
        if mask.count_ones() as usize != half {
            continue;
        }
        combinations += 1;
        let mut sr_train = vec![0.0; n_strategies];
        let mut sr_test = vec![0.0; n_strategies];
        for (s, col) in returns_matrix.iter().enumerate() {
            sr_train[s] = sharpe_over_partition_set(col, mask, part, used);
            sr_test[s] = sharpe_over_partition_set(col, !mask, part, used);
        }
        // In-sample best (ties → lowest index).
        let mut best = 0usize;
        for s in 1..n_strategies {
            if sr_train[s] > sr_train[best] {
                best = s;
            }
        }
        // 0-based rank of `best` among strategies ordered by test SR
        // descending, ties by ascending index (deterministic).
        let mut rank = 0usize;
        for s in 0..n_strategies {
            if s == best {
                continue;
            }
            if sr_test[s] > sr_test[best] || (sr_test[s] == sr_test[best] && s < best) {
                rank += 1;
            }
        }
        if rank >= n_strategies / 2 {
            failures += 1;
        }
        lambda_best.push(logit_sr(sr_test[best]) - logit_sr(sr_train[best]));
    }

    PboDiag {
        pbo: failures as f64 / combinations as f64,
        median_lambda_is_best: median(&mut lambda_best),
    }
}

/// Non-annualized SR (mean/std, population std) over the rows of the
/// partition set `mask`; a zero-variance window → SR = 0.
fn sharpe_over_partition_set(col: &[f64], mask: u64, part: usize, used: usize) -> f64 {
    let mut n = 0u64;
    let mut sum = 0.0;
    let mut sum_sq = 0.0;
    for p in 0..(used / part) {
        if mask & (1 << p) == 0 {
            continue;
        }
        for &v in &col[p * part..(p + 1) * part] {
            sum += v;
            sum_sq += v * v;
            n += 1;
        }
    }
    if n == 0 {
        return 0.0;
    }
    let mean = sum / n as f64;
    let var = (sum_sq / n as f64 - mean * mean).max(0.0);
    if var <= 1e-24 {
        return 0.0;
    }
    mean / var.sqrt()
}

/// Median of a slice (sorts internally; even count → mean of the two
/// central values). Uses `total_cmp` — deterministic with NaNs absent.
fn median(v: &mut [f64]) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(f64::total_cmp);
    let mid = v.len() / 2;
    if v.len() % 2 == 1 {
        v[mid]
    } else {
        (v[mid - 1] + v[mid]) / 2.0
    }
}

/// One-sided p-value that strategy A ≤ baseline B, via a **circular block
/// bootstrap** on the difference series `d_t = a_t − b_t`
/// (contract §2.3: block bootstrap on strategy−baseline).
///
/// Each iteration resamples `d` in blocks of `block_len` (circular wrap,
/// deterministic seeded xorshift64\*), computes the resampled mean, and
/// the returned p-value is the **mid-p** estimate
/// `P(mean\* < 0) + 0.5·P(mean\* = 0)` — the 0.5 tie weight is what makes
/// identical series (all-zero difference) score exactly 0.5 rather than
/// the degenerate 0 or 1. Small p ⇒ A is NOT ≤ B, i.e. A strictly better.
///
/// Panics when `returns_a.len() != returns_b.len()` or either is empty.
#[must_use]
pub fn block_bootstrap_pvalue(
    returns_a: &[f64],
    returns_b: &[f64],
    block_len: usize,
    iters: u32,
    seed: u64,
) -> f64 {
    assert_eq!(returns_a.len(), returns_b.len(), "series length mismatch");
    assert!(!returns_a.is_empty(), "empty series");
    let n = returns_a.len();
    let block = block_len.max(1).min(n);
    let mut d = Vec::with_capacity(n);
    for (a, b) in returns_a.iter().zip(returns_b.iter()) {
        d.push(a - b);
    }
    let mut rng = Xorshift::new(seed);
    let mut below = 0u64;
    let mut equal = 0u64;
    for _ in 0..iters {
        let mut sum = 0.0;
        let mut remaining = n;
        while remaining > 0 {
            let start = rng.below(n as u64) as usize;
            let len = block.min(remaining);
            for k in 0..len {
                sum += d[(start + k) % n];
            }
            remaining -= len;
        }
        let m = sum / n as f64;
        if m < 0.0 {
            below += 1;
        } else if m == 0.0 {
            equal += 1;
        }
    }
    (below as f64 + 0.5 * equal as f64) / iters as f64
}

/// Pearson information coefficient IC(feature, label) — the per-horizon
/// metric of contract §2.3. `None` when fewer than 2 pairs or either
/// side has zero variance.
#[must_use]
pub fn pearson_ic(x: &[f64], y: &[f64]) -> Option<f64> {
    assert_eq!(x.len(), y.len(), "IC series length mismatch");
    let n = x.len();
    if n < 2 {
        return None;
    }
    let mx = x.iter().sum::<f64>() / n as f64;
    let my = y.iter().sum::<f64>() / n as f64;
    let mut cov = 0.0;
    let mut vx = 0.0;
    let mut vy = 0.0;
    for i in 0..n {
        let dx = x[i] - mx;
        let dy = y[i] - my;
        cov += dx * dy;
        vx += dx * dx;
        vy += dy * dy;
    }
    if vx <= 0.0 || vy <= 0.0 {
        return None;
    }
    Some(cov / (vx * vy).sqrt())
}

/// Clamp floor/ceiling applied to each predicted probability in
/// [`log_loss`] BEFORE taking `ln` — keeps the loss finite (no `−inf`,
/// no NaN) when a prediction saturates at 0 or 1.
const LOG_LOSS_EPS: f64 = 1e-15;

/// One equal-width reliability bin (see [`reliability_bins`]).
///
/// Bins partition `[0, 1]` into `n_bins` equal-width intervals
/// (`[b/w, (b+1)/w)` with the last bin closed at 1.0). An **empty** bin
/// (`count == 0`) carries `mean_p = freq_y = 0.0` — callers must skip
/// empty bins when drawing a reliability diagram or recomputing ECE.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ReliabilityBin {
    /// Mean predicted probability in the bin (0.0 when the bin is empty).
    pub mean_p: f64,
    /// Empirical frequency of the positive class in the bin (0.0 when
    /// the bin is empty).
    pub freq_y: f64,
    /// Number of observations in the bin (0 for an empty bin).
    pub count: usize,
}

/// Shared input validation for the probabilistic classification metrics:
/// equal slice lengths, non-empty, every `p ∈ [0, 1]` (NaN rejected by
/// the range check), every outcome exactly 0 or 1.
///
/// Convention for this module: contract violations **panic** (same style
/// as [`block_bootstrap_pvalue`] / [`pbo_cscv`]) — these metrics are gate
/// arithmetic, and a silently wrong number is worse than a loud crash.
fn validate_prob_labels(p: &[f64], y01: &[u8]) {
    assert_eq!(p.len(), y01.len(), "probability/outcome length mismatch");
    assert!(!p.is_empty(), "empty probability slice");
    for (i, &v) in p.iter().enumerate() {
        assert!((0.0..=1.0).contains(&v), "p[{i}] = {v} outside [0, 1]");
    }
    for (i, &y) in y01.iter().enumerate() {
        assert!(y == 0 || y == 1, "y01[{i}] = {y} not binary");
    }
}

/// Brier score — mean squared error of probabilistic predictions:
/// `(1/N)·Σ (pᵢ − yᵢ)²`. In `[0, 1]`; 0 for perfect predictions, 1 for
/// the perfect anti-predictions, `base_rate·(1 − base_rate)` for the
/// constant base-rate predictor (which is why Brier alone cannot detect
/// class-imbalance blindness — see [`roc_auc`]).
///
/// # Panics
/// Panics unless lengths match, the slices are non-empty, every
/// `p ∈ [0, 1]`, and every `y ∈ {0, 1}` (see [`validate_prob_labels`]).
#[must_use]
pub fn brier_score(p: &[f64], y01: &[u8]) -> f64 {
    validate_prob_labels(p, y01);
    let mut sum = 0.0;
    for (i, &v) in p.iter().enumerate() {
        let d = v - y01[i] as f64;
        sum += d * d;
    }
    sum / p.len() as f64
}

/// Log-loss (binary cross-entropy):
/// `(1/N)·Σ −[yᵢ·ln pᵢ + (1−yᵢ)·ln(1−pᵢ)]`.
///
/// Each `pᵢ` is clamped into `[1e-15, 1 − 1e-15]` **before** the
/// logarithm (`p = 1.0` with `y = 1` must score ≈ 0, not `−inf`).
/// Lower is better; the uniform predictor `p = 0.5` scores exactly
/// `ln 2 ≈ 0.6931`.
///
/// # Panics
/// Panics under the [`validate_prob_labels`] contract (same lengths,
/// non-empty, `p ∈ [0, 1]`, `y ∈ {0, 1}`).
#[must_use]
pub fn log_loss(p: &[f64], y01: &[u8]) -> f64 {
    validate_prob_labels(p, y01);
    let mut sum = 0.0;
    for (i, &v) in p.iter().enumerate() {
        let pc = v.clamp(LOG_LOSS_EPS, 1.0 - LOG_LOSS_EPS);
        let y = y01[i] as f64;
        sum -= y * pc.ln() + (1.0 - y) * (1.0 - pc).ln();
    }
    sum / p.len() as f64
}

/// Equal-width reliability bins on `[0, 1]` for calibration diagnostics.
///
/// Exactly the binning used by [`ece`] (both delegate to the private
/// [`equal_width_bins`] helper, so the two can never diverge). Bin `b`
/// collects observations with `p ∈ [b/w, (b+1)/w)`, `w = 1/n_bins`;
/// `p = 1.0` falls into the last bin. Returns exactly `n_bins` entries;
/// empty bins have `count == 0` and `mean_p = freq_y = 0.0` (skip them
/// when plotting — a 0/0 point is meaningless, not "perfectly
/// calibrated at 0").
///
/// # Panics
/// Panics under the [`validate_prob_labels`] contract, or when
/// `n_bins` is outside `1..=10_000` (the sanity bound keeps the
/// accumulator allocation finite).
#[must_use]
pub fn reliability_bins(p: &[f64], y01: &[u8], n_bins: usize) -> Vec<ReliabilityBin> {
    equal_width_bins(p, y01, n_bins)
}

/// Expected Calibration Error (equal-width bins):
/// `Σ_b (n_b/N)·|mean_p(b) − freq_y(b)|` over **non-empty** bins.
///
/// This is the numeric P6 gate for P(Fill) calibration (target < 0.05):
/// a perfectly calibrated model scores 0.0, a systematically biased one
/// scores its average absolute bias. Shares its binning with
/// [`reliability_bins`] via [`equal_width_bins`].
///
/// # Panics
/// Same contract as [`reliability_bins`] (input validation plus
/// `n_bins ∈ 1..=10_000`).
#[must_use]
pub fn ece(p: &[f64], y01: &[u8], n_bins: usize) -> f64 {
    let bins = equal_width_bins(p, y01, n_bins);
    let n_total = p.len() as f64;
    bins.iter()
        .filter(|b| b.count > 0)
        .map(|b| (b.count as f64 / n_total) * (b.mean_p - b.freq_y).abs())
        .sum()
}

/// Rank-based ROC AUC via the Mann–Whitney U statistic:
///
/// ```text
/// AUC = (Σ mid-ranks(pᵢ : yᵢ=1) − n_pos·(n_pos+1)/2) / (n_pos·n_neg)
/// ```
///
/// which equals the trapezoidal area under the empirical ROC curve.
/// **Tie handling (pinned)**: probabilities tied *across classes* are
/// assigned their average (mid-)rank — i.e. each cross-class tie
/// contributes 0.5 — so heavy tie blocks yield a defined, stable value
/// (all predictions identical ⇒ AUC exactly 0.5). Within-class ties are
/// irrelevant to the statistic.
///
/// The sanity metric against class-imbalance blindness: a constant
/// base-rate predictor gets a respectable Brier score but AUC exactly
/// 0.5 (no ranking signal), which matters when fills ≪ cancels.
///
/// # Panics
/// Panics under the [`validate_prob_labels`] contract, when either
/// class is absent (AUC undefined with `n_pos = 0` or `n_neg = 0`), or
/// when the slices are empty.
#[must_use]
pub fn roc_auc(p: &[f64], y01: &[u8]) -> f64 {
    validate_prob_labels(p, y01);
    let n_pos = y01.iter().filter(|&&y| y == 1).count();
    let n_neg = y01.len() - n_pos;
    assert!(
        n_pos > 0 && n_neg > 0,
        "AUC undefined: need both classes (n_pos = {n_pos}, n_neg = {n_neg})"
    );
    // Sorted order by p (total_cmp — deterministic, NaN already rejected).
    let mut idx: Vec<usize> = (0..p.len()).collect();
    idx.sort_by(|&i, &j| p[i].total_cmp(&p[j]));
    // Mid-ranks: a run of equal values occupying sorted positions
    // [s, e) (0-based) gets the average of the 1-based ranks s+1..=e,
    // i.e. (s + e + 1) / 2.
    let mut ranks = vec![0.0f64; p.len()];
    let mut start = 0usize;
    while start < idx.len() {
        let mut end = start + 1;
        while end < idx.len() && p[idx[end]] == p[idx[start]] {
            end += 1;
        }
        let mid_rank = (start + end + 1) as f64 / 2.0;
        for &i in &idx[start..end] {
            ranks[i] = mid_rank;
        }
        start = end;
    }
    let rank_sum_pos: f64 = (0..y01.len())
        .filter(|&i| y01[i] == 1)
        .map(|i| ranks[i])
        .sum();
    let u = rank_sum_pos - n_pos as f64 * (n_pos as f64 + 1.0) / 2.0;
    u / (n_pos * n_neg) as f64
}

/// Precision and recall of the positive class at a decision threshold:
/// predicted positive iff `pᵢ ≥ threshold` (the ≥ is pinned — a
/// threshold equal to a score includes that score).
///
/// Degenerate conventions (both pinned, mirroring the usual
/// `zero_division = 0` treatment):
/// * no predicted positives (`pᵢ < threshold` for all i) → precision 0.0;
/// * no actual positives (all `yᵢ = 0`) → recall 0.0.
///
/// Returns `(precision, recall)`.
///
/// # Panics
/// Panics under the [`validate_prob_labels`] contract, or when
/// `threshold` is outside `[0, 1]`.
#[must_use]
pub fn precision_recall_at(p: &[f64], y01: &[u8], threshold: f64) -> (f64, f64) {
    validate_prob_labels(p, y01);
    assert!(
        (0.0..=1.0).contains(&threshold),
        "threshold {threshold} outside [0, 1]"
    );
    let mut true_pos = 0usize;
    let mut predicted_pos = 0usize;
    let mut actual_pos = 0usize;
    for (i, &v) in p.iter().enumerate() {
        if v >= threshold {
            predicted_pos += 1;
            if y01[i] == 1 {
                true_pos += 1;
            }
        }
    }
    for &y in y01 {
        actual_pos += y as usize;
    }
    let precision = if predicted_pos == 0 {
        0.0
    } else {
        true_pos as f64 / predicted_pos as f64
    };
    let recall = if actual_pos == 0 {
        0.0
    } else {
        true_pos as f64 / actual_pos as f64
    };
    (precision, recall)
}

/// Shared equal-width binning core of [`reliability_bins`] and [`ece`] —
/// the single place where the bin index formula lives, so the diagram
/// and the gate number can never disagree.
///
/// Bin index of `p`: `min(floor(p · n_bins), n_bins − 1)` (the clamp
/// routes `p = 1.0` into the last bin; floor of an in-range product
/// cannot exceed `n_bins`). Accumulation is in input order —
/// deterministic, no reordering anywhere.
fn equal_width_bins(p: &[f64], y01: &[u8], n_bins: usize) -> Vec<ReliabilityBin> {
    validate_prob_labels(p, y01);
    assert!(
        (1..=10_000).contains(&n_bins),
        "n_bins must be in 1..=10_000, got {n_bins}"
    );
    let mut sum_p = vec![0.0; n_bins];
    let mut positives = vec![0usize; n_bins];
    let mut counts = vec![0usize; n_bins];
    for (i, &v) in p.iter().enumerate() {
        let b = ((v * n_bins as f64) as usize).min(n_bins - 1);
        sum_p[b] += v;
        positives[b] += y01[i] as usize;
        counts[b] += 1;
    }
    (0..n_bins)
        .map(|b| {
            if counts[b] == 0 {
                ReliabilityBin {
                    mean_p: 0.0,
                    freq_y: 0.0,
                    count: 0,
                }
            } else {
                let c = counts[b] as f64;
                ReliabilityBin {
                    mean_p: sum_p[b] / c,
                    freq_y: positives[b] as f64 / c,
                    count: counts[b],
                }
            }
        })
        .collect()
}

/// xorshift64\* PRNG — seeded, integer-only, portable, deterministic
/// (same pattern as `crates/venue/src/synthetic.rs`; no `rand` dep).
struct Xorshift(u64);

impl Xorshift {
    fn new(seed: u64) -> Xorshift {
        // An all-zero state is a fixed point — substitute a nonzero root.
        Xorshift(if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        })
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}
