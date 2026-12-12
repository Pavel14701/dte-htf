//! Known-answer tests for the validation statistics (gates 6, 7, 8 of
//! the PR 5 test plan): DSR normal CDF + monotonicity, PBO synthetic
//! extremes, bootstrap extremes; plus the rework's cross-day walk-forward
//! fold construction (day-boundary folds, purge at day boundaries, no
//! cross-day leakage).

use dte_alpha::{
    block_bootstrap_pvalue, cross_day_walk_forward, dsr, logit_sr, norm_cdf, norm_ppf, pbo_cscv,
    pbo_cscv_diag, pearson_ic, LabeledRow,
};

/// Deterministic standard-ish noise: uniform [−1, 1] from xorshift64*.
struct Xorshift(u64);

impl Xorshift {
    fn new(seed: u64) -> Xorshift {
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
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    fn noise(&mut self) -> f64 {
        // Symmetric iid uniform in [−1, 1]. NOTE: a 12-draw Irwin–Hall sum
        // from ONE xorshift stream is NOT usable — consecutive xorshift64*
        // outputs summed over windows are measurably anti-persistent
        // (verified: E[half-mean × half-mean] ≈ −2.7e-2 instead of ~0),
        // which fabricates fake mean reversion and corrupts CSCV/bars.
        // Single draws pass the half-mean independence check (~1e-4).
        self.unit() * 2.0 - 1.0
    }
}

/// Gate 6: Φ known values + DSR monotone in mean SR, decreasing in trials.
#[test]
fn dsr_known_values() {
    assert!(
        (norm_cdf(0.0) - 0.5).abs() < 1e-8,
        "Φ(0) = 0.5 (erf approximation: got {})",
        norm_cdf(0.0)
    );
    let phi196 = norm_cdf(1.96);
    assert!(
        (phi196 - 0.975_002_104_9).abs() < 1e-4,
        "Φ(1.96) ≈ 0.975: got {phi196}"
    );
    assert!(norm_cdf(-3.0) < 0.002, "left tail");
    assert!((norm_cdf(1.0) - 0.841_344_7).abs() < 1e-4);
    // Φ symmetric: Φ(−x) = 1 − Φ(x).
    let x = 0.7;
    assert!((norm_cdf(-x) - (1.0 - norm_cdf(x))).abs() < 1e-12);

    // Inverse CDF (Moro): known quantiles.
    assert!(norm_ppf(0.5).abs() < 1e-12, "Φ⁻¹(0.5) = 0");
    let z975 = norm_ppf(0.975);
    assert!((z975 - 1.959_964).abs() < 1e-5, "Φ⁻¹(0.975): got {z975}");
    assert!((norm_ppf(0.9) - 1.281_551_6).abs() < 1e-5);
    // Round trip through the approximate CDF.
    for q in [0.1, 0.3, 0.5, 0.7, 0.9, 0.975] {
        let z = norm_ppf(q);
        assert!((norm_cdf(z) - q).abs() < 1e-5, "round trip at {q}");
    }

    // DSR strictly monotone in the mean SR.
    let d_small = dsr(0.05, 0.1, 10, 500);
    let d_mid = dsr(0.2, 0.1, 10, 500);
    let d_big = dsr(0.8, 0.1, 10, 500);
    assert!(d_small < d_mid && d_mid < d_big, "DSR monotone in SR");
    assert!(
        d_small < 0.001 && d_big >= 0.999,
        "DSR saturates as a probability"
    );
    // DSR decreases in the number of trials (higher deflation bar).
    let t1 = dsr(0.3, 0.1, 1, 500);
    let t10 = dsr(0.3, 0.1, 10, 500);
    let t1000 = dsr(0.3, 0.1, 1000, 500);
    assert!(t1 > t10 && t10 > t1000, "DSR decreasing in trials");
    // trials = 1 disables the eN-try correction (PSR limit, SR₀ = 0):
    // SR > 0 with T large → DSR > 0.5.
    assert!(t1 > 0.99);
    // Sanity logit: logit(0) = 0, monotone, clipping finite at ±1.
    assert_eq!(logit_sr(0.0), 0.0);
    assert!(logit_sr(0.5) > logit_sr(0.2));
    assert!(logit_sr(2.0).is_finite() && logit_sr(-5.0).is_finite());
    assert!(
        (logit_sr(2.0) - logit_sr(1.0 - 1e-9)).abs() < 1e-6,
        "clip at 1"
    );
}

/// Gate 7: PBO synthetic extremes (seeded, deterministic).
/// * overfit noise (OOS = exact negation of IS — the pure-overfitting
///   archetype) → PBO = 1.0;
/// * genuine persistent alpha among noise → PBO ≈ 0;
/// * plain iid noise sits high (selection bias dominates).
#[test]
fn pbo_synthetic_extremes() {
    // (a) Adversarial overfit: 5 columns; second half = −first half. With
    // S = 2 the train/test halves are exact mirrors in both combinations,
    // so the in-sample best is always the out-of-sample WORST.
    let t = 1000;
    let half = t / 2;
    let mut rng = Xorshift::new(2024);
    let mut overfit: Vec<Vec<f64>> = (0..5).map(|_| Vec::with_capacity(t)).collect();
    for _ in 0..half {
        for col in &mut overfit {
            col.push(rng.noise());
        }
    }
    for col in &mut overfit {
        let mirrored: Vec<f64> = col[..half].iter().map(|&v| -v).collect();
        col.extend(mirrored);
    }
    let d = pbo_cscv_diag(&overfit, 2);
    assert!(d.pbo > 0.6, "mirror-overfit PBO: got {}", d.pbo);
    assert_eq!(d.pbo, 1.0, "both C(2,1) combinations fail by construction");
    assert!(
        d.median_lambda_is_best < 0.0,
        "degradation diagnostic negative for a pure overfit: {}",
        d.median_lambda_is_best
    );

    // (b) Genuine persistent alpha: one column with constant drift 0.3
    // over the whole sample; four pure-noise competitors. The in-sample
    // best is the alpha column in (almost) every combination and its OOS
    // rank stays top → PBO ≈ 0.
    let mut alpha: Vec<Vec<f64>> = (0..5).map(|_| Vec::with_capacity(t)).collect();
    let mut rng2 = Xorshift::new(777);
    for _ in 0..t {
        let noise: Vec<f64> = (0..4).map(|_| rng2.noise()).collect();
        alpha[0].push(0.3 + rng2.noise());
        for (s, v) in noise.iter().enumerate() {
            alpha[s + 1].push(*v);
        }
    }
    let pbo_alpha = pbo_cscv(&alpha, 10);
    assert!(pbo_alpha < 0.2, "true-alpha PBO: got {pbo_alpha}");

    // (c) Plain iid noise across 5 strategies: the in-sample argmax has no
    // persistent edge, so it lands between the two regimes — the seeded
    // measurement sits well below the adversarial mirror and above the
    // true-alpha matrix (CSCV orders the three regimes correctly).
    let mut pure: Vec<Vec<f64>> = (0..5).map(|_| Vec::with_capacity(t)).collect();
    let mut rng3 = Xorshift::new(31);
    for _ in 0..t {
        for col in &mut pure {
            col.push(rng3.noise());
        }
    }
    let d_pure = pbo_cscv_diag(&pure, 10);
    assert!(
        (0.05..0.95).contains(&d_pure.pbo),
        "pure-noise PBO in the interior: got {}",
        d_pure.pbo
    );
    assert!(
        pbo_alpha < d_pure.pbo && d_pure.pbo < d.pbo,
        "regime ordering alpha({pbo_alpha}) < noise({}) < overfit({})",
        d_pure.pbo,
        d.pbo
    );
    assert!(d_pure.median_lambda_is_best < 0.0, "noise degrades IS-best");
}

/// Gate 8: bootstrap extremes — strictly better by construction →
/// p < 0.05; identical series → p ≈ 0.5 in [0.3, 0.7].
#[test]
fn bootstrap_extremes() {
    let n = 500;
    let mut rng = Xorshift::new(5);
    let base: Vec<f64> = (0..n).map(|_| rng.noise()).collect();
    // Strictly better: A = B + 0.5 (deterministic positive shift).
    let better_a: Vec<f64> = base.iter().map(|&v| v + 0.5).collect();
    let p = block_bootstrap_pvalue(&better_a, &base, 20, 2000, 123);
    assert!(p < 0.05, "shifted-up A must beat B: p = {p}");

    // Identical series: difference ≡ 0 → mid-p exactly 0.5.
    let same: Vec<f64> = base.clone();
    let p_same = block_bootstrap_pvalue(&same, &base, 20, 2000, 123);
    assert!(
        (0.3..=0.7).contains(&p_same),
        "identical series p = {p_same}"
    );
    assert!((p_same - 0.5).abs() < 1e-12, "mid-p convention pins 0.5");

    // Reverse: A = B − 0.5 → p ≈ 1 (A is never above B).
    let worse_a: Vec<f64> = base.iter().map(|&v| v - 0.5).collect();
    let p_worse = block_bootstrap_pvalue(&worse_a, &base, 20, 2000, 123);
    assert!(p_worse > 0.95, "shifted-down A: p = {p_worse}");

    // Determinism: same seed → identical p.
    let p_again = block_bootstrap_pvalue(&better_a, &base, 20, 2000, 123);
    assert_eq!(p, p_again);
}

/// Companion metric sanity: pearson_ic known values.
#[test]
fn pearson_ic_known_values() {
    let x: Vec<f64> = (0..100).map(|i| i as f64).collect();
    let y_pos: Vec<f64> = x.iter().map(|&v| 2.0 * v + 1.0).collect();
    let ic = pearson_ic(&x, &y_pos).expect("positive variance");
    assert!((ic - 1.0).abs() < 1e-12);
    let y_neg: Vec<f64> = x.iter().map(|&v| -3.0 * v).collect();
    let ic_neg = pearson_ic(&x, &y_neg).expect("negative variance");
    assert!((ic_neg + 1.0).abs() < 1e-12);
    let constant = vec![2.0; 100];
    assert_eq!(pearson_ic(&x, &constant), None, "zero variance → None");
    assert_eq!(pearson_ic(&[1.0], &[1.0]), None, "n < 2 → None");
}

// ---------------------------------------------------------------------------
// Cross-day walk-forward (rework OOS scheme): test windows grouped by UTC
// calendar day, training on ALL rows strictly before the test day, same
// purge/embargo rule as purged_walk_forward.
// ---------------------------------------------------------------------------

/// One UTC day in ms (the fold-day unit of `cross_day_walk_forward`).
const DAY_MS: i64 = 86_400_000;

/// Synthetic labeled row at `ts` (mid constant — fold indices are what is
/// asserted, never labels).
fn lrow(ts: i64) -> LabeledRow {
    LabeledRow {
        ts_ms: ts,
        mid: 100.0,
        features: [0.0; 8],
        label: 0.0,
    }
}

/// 3 synthetic days × 10 rows/day at 1 s spacing, day boundaries exactly
/// at UTC midnight: d1 = day 0, d2 = day 1, d3 = day 2 of the epoch.
fn three_day_rows() -> Vec<LabeledRow> {
    let mut rows = Vec::new();
    for day in 0..3i64 {
        for k in 0..10i64 {
            rows.push(lrow(day * DAY_MS + k * 1000));
        }
    }
    rows
}

/// The pinned 3-day scheme: train d1 → test d2, train d1+d2 → test d3;
/// fold boundaries exactly at day starts; day 1 never tests (empty
/// training set); deterministic (two calls agree).
#[test]
fn cross_day_three_day_archive_folds() {
    let rows = three_day_rows();
    let folds = cross_day_walk_forward(&rows, 0, 0, 50, 250);
    assert_eq!(folds.len(), 2, "3 days → exactly 2 folds (d2, d3 tested)");

    // Fold 0: train d1 (indices 0..10) → test d2 (indices 10..20).
    assert_eq!(folds[0].train_idx, (0..10).collect::<Vec<usize>>());
    assert_eq!(folds[0].test_idx, (10..20).collect::<Vec<usize>>());
    // Fold 1: train d1+d2 (indices 0..20) → test d3 (indices 20..30).
    assert_eq!(folds[1].train_idx, (0..20).collect::<Vec<usize>>());
    assert_eq!(folds[1].test_idx, (20..30).collect::<Vec<usize>>());

    // Fold boundaries exactly at day starts: each fold's first test row is
    // the day's first row (ts multiple of DAY_MS).
    for fold in &folds {
        let first_ts = rows[fold.test_idx[0]].ts_ms;
        assert_eq!(
            first_ts % DAY_MS,
            0,
            "test window starts exactly at a UTC day start"
        );
    }
    // Determinism: pure function of the input.
    assert_eq!(folds, cross_day_walk_forward(&rows, 0, 0, 50, 250));
}

/// The purge rule genuinely bites at day boundaries: late previous-day
/// rows inside `embargo + horizon` of the next day's start are EXCLUDED;
/// a row exactly `embargo + horizon` away IS kept (strict `<` rule, same
/// as purged_walk_forward).
#[test]
fn cross_day_purge_respected_at_day_boundary() {
    // Day 1 (day 0): 10 base rows + three late rows 500 ms / exactly
    // 300 ms / 100 ms before day-2 start (indices 10, 11, 12).
    let mut rows = Vec::new();
    for k in 0..10i64 {
        rows.push(lrow(k * 1000));
    }
    rows.push(lrow(DAY_MS - 500));
    rows.push(lrow(DAY_MS - 300));
    rows.push(lrow(DAY_MS - 100));
    // Day 2: 10 rows.
    for k in 0..10i64 {
        rows.push(lrow(DAY_MS + k * 1000));
    }
    // embargo 50 + horizon 250 → purge = 300 ms.
    let folds = cross_day_walk_forward(&rows, 0, 0, 50, 250);
    assert_eq!(folds.len(), 1);
    let train = &folds[0].train_idx;
    // All base rows kept (huge gaps).
    assert_eq!(*train.first().unwrap(), 0);
    assert!(train.contains(&9));
    // 500 ms and exactly 300 ms before the day start → KEPT (≥ rule).
    assert!(train.contains(&10), "500 ms-away row kept");
    assert!(train.contains(&11), "row exactly embargo+horizon away kept");
    // 100 ms before the day start → EXCLUDED (label window reaches into
    // the test day).
    assert!(!train.contains(&12), "100 ms-away row must be purged");
    assert_eq!(train.len(), 12, "13 candidates minus the one purged row");
    assert_eq!(*train.last().unwrap(), 11);

    // Day 3 would train on everything (all gaps ≥ hours) — sanity: add a
    // day-3 and check the late day-1 rows are all back in the pool.
    let mut three = rows;
    for k in 0..2i64 {
        three.push(lrow(2 * DAY_MS + k * 1000));
    }
    let folds3 = cross_day_walk_forward(&three, 0, 0, 50, 250);
    assert_eq!(folds3.len(), 2);
    assert!(
        folds3[1].train_idx.contains(&10)
            && folds3[1].train_idx.contains(&11)
            && folds3[1].train_idx.contains(&12),
        "late day-1 rows are far from day-3 start — all kept"
    );
    assert_eq!(
        folds3[1].train_idx.len(),
        23,
        "13 day-1 rows + 10 day-2 rows train the d3 fold"
    );
}

/// No leakage: for EVERY fold, every training row is strictly before the
/// test day's start (no later-day row trains an earlier fold) and every
/// test row belongs to ONE calendar day; training indices strictly
/// precede test indices.
#[test]
fn cross_day_no_later_day_leakage() {
    let rows = three_day_rows();
    let folds = cross_day_walk_forward(&rows, 0, 0, 50, 250);
    for fold in &folds {
        let day_start = rows[fold.test_idx[0]].ts_ms - rows[fold.test_idx[0]].ts_ms % DAY_MS;
        for &i in &fold.train_idx {
            assert!(
                rows[i].ts_ms < day_start,
                "train row {} (ts {}) is not before the test day start {day_start}",
                i,
                rows[i].ts_ms
            );
        }
        for &i in &fold.test_idx {
            assert!(
                rows[i].ts_ms.div_euclid(DAY_MS) == day_start.div_euclid(DAY_MS),
                "test row {i} leaves the test day"
            );
        }
        assert!(
            fold.train_idx.iter().all(|&i| !fold.test_idx.contains(&i)),
            "train/test sets are disjoint"
        );
        assert!(
            fold.train_idx
                .iter()
                .all(|&i| fold.test_idx.first().unwrap() > &i),
            "training strictly precedes testing (no shuffle)"
        );
    }
}

/// `test_rows` caps each day's test window to its FIRST `test_rows` rows
/// (0 = the whole day; a cap, not a minimum — a short day tests whole).
#[test]
fn cross_day_test_rows_cap() {
    let rows = three_day_rows();
    let folds = cross_day_walk_forward(&rows, 0, 4, 50, 250);
    assert_eq!(folds.len(), 2);
    assert_eq!(folds[0].test_idx, (10..14).collect::<Vec<usize>>());
    assert_eq!(folds[1].test_idx, (20..24).collect::<Vec<usize>>());
    // Training is untouched by the test cap.
    assert_eq!(folds[0].train_idx, (0..10).collect::<Vec<usize>>());
    assert_eq!(folds[1].train_idx, (0..20).collect::<Vec<usize>>());
}

/// `train_rows` caps the training set to the most recent `train_rows`
/// purged rows before the day start (0 = unlimited, the cross-day
/// default).
#[test]
fn cross_day_train_rows_cap() {
    let rows = three_day_rows();
    let folds = cross_day_walk_forward(&rows, 5, 0, 50, 250);
    assert_eq!(folds.len(), 2);
    assert_eq!(
        folds[0].train_idx,
        (5..10).collect::<Vec<usize>>(),
        "the LAST 5 day-1 rows train the d2 fold"
    );
    assert_eq!(
        folds[1].train_idx,
        (15..20).collect::<Vec<usize>>(),
        "the LAST 5 rows before day-3 start train the d3 fold"
    );
}

/// The archive's first day never tests (its would-be training set is
/// empty → the fold is skipped, same rule as purged_walk_forward); a
/// single-day archive produces no folds at all.
#[test]
fn cross_day_first_day_never_tests() {
    let single: Vec<LabeledRow> = (0..10).map(|k| lrow(k * 1000)).collect();
    assert!(
        cross_day_walk_forward(&single, 0, 0, 50, 250).is_empty(),
        "one day → no folds (nothing to train on)"
    );
    let mut two = single;
    for k in 0..10i64 {
        two.push(lrow(DAY_MS + k * 1000));
    }
    let folds = cross_day_walk_forward(&two, 0, 0, 50, 250);
    assert_eq!(folds.len(), 1, "two days → one fold (d1 trains, d2 tests)");
    assert_eq!(folds[0].train_idx, (0..10).collect::<Vec<usize>>());
    assert_eq!(folds[0].test_idx, (10..20).collect::<Vec<usize>>());
    // Empty input is total (no panic, no folds).
    assert!(cross_day_walk_forward(&[], 0, 0, 50, 250).is_empty());
}
