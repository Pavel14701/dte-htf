//! Known-answer tests for the validation statistics (gates 6, 7, 8 of
//! the PR 5 test plan): DSR normal CDF + monotonicity, PBO synthetic
//! extremes, bootstrap extremes.

use dte_alpha::{
    block_bootstrap_pvalue, dsr, logit_sr, norm_cdf, norm_ppf, pbo_cscv, pbo_cscv_diag, pearson_ic,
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
