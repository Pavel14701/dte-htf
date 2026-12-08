//! Validation statistics (`docs/truth_engine_design.md` §2.3).
//!
//! * [`purged_walk_forward`] — sliding train/test folds with the pinned
//!   purge rule; no shuffling anywhere.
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
