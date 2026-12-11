//! Known-answer tests for the probabilistic classification metrics
//! (`dte_alpha::validation`): Brier score, clamped log-loss, reliability
//! bins / ECE (the numeric P6 calibration gate), rank ROC AUC
//! (Mann–Whitney U with mid-rank ties), precision/recall at threshold.
//!
//! Access goes through the module path — these items are deliberately
//! NOT re-exported at the crate root. Every expected value below is
//! hand-computable by inspection of a tiny case; the seeded xorshift64*
//! (local copy of the crate pattern — no `rand` dep) only feeds the
//! synthetic calibrated-vs-uncalibrated and class-imbalance scenarios.

use dte_alpha::validation::{
    brier_score, ece, log_loss, precision_recall_at, reliability_bins, roc_auc, ReliabilityBin,
};
use std::f64::consts::LN_2;

/// Deterministic uniform [0, 1) draws: local copy of the crate's
/// xorshift64* pattern (seeded, integer-only, portable — no `rand`).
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
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    /// Binary outcome with positive probability `rate`.
    fn bernoulli(&mut self, rate: f64) -> u8 {
        if self.unit() < rate {
            1
        } else {
            0
        }
    }
}

/// Brier score known answers: tiny hand-computed case, the [0, 1]
/// extremes, and the constant-base-rate regime.
#[test]
fn brier_known_answers() {
    // (0.8−1)² + (0.4−0)² + (0.7−1)² + (0.2−0)² = 0.04+0.16+0.09+0.04
    //   = 0.33 → /4 = 0.0825.
    let b = brier_score(&[0.8, 0.4, 0.7, 0.2], &[1, 0, 1, 0]);
    assert!((b - 0.0825).abs() < 1e-12, "brier tiny case: got {b}");

    // Extremes: perfect → 0, perfect anti-prediction → 1.
    assert_eq!(brier_score(&[1.0, 0.0], &[1, 0]), 0.0);
    assert_eq!(brier_score(&[0.0, 1.0], &[1, 0]), 1.0);

    // Constant p = base rate scores the base-rate variance — respectable
    // even with zero skill (the trap that makes AUC necessary below).
    let p_const = vec![0.3; 100];
    let y: Vec<u8> = (0..100).map(|i| ((i * 7 + 3) % 10 < 3) as u8).collect();
    let b_const = brier_score(&p_const, &y);
    let rate = y.iter().sum::<u8>() as f64 / 100.0;
    assert!((b_const - rate * (1.0 - rate)).abs() < 1e-12);
    assert!(
        b_const < 0.25,
        "constant predictor Brier looks fine: {b_const}"
    );
}

/// Log-loss known answers, including the clamp edge cases pinned by
/// review: saturated p must stay finite (no −inf / NaN).
#[test]
fn log_loss_known_answers_and_clamp_edges() {
    // p = 1.0, y = 1: clamped to 1 − 1e-15 → loss ≈ 1e-15, NOT −inf/NaN.
    let perfect = log_loss(&[1.0], &[1]);
    assert!(
        perfect.is_finite() && perfect.abs() < 1e-12,
        "got {perfect}"
    );

    // p = 1e-15, y = 1: large but finite (= −ln 1e-15 = 15·ln 10).
    let extreme = log_loss(&[1e-15], &[1]);
    assert!(extreme.is_finite(), "clamp must keep p=1e-15 finite");
    assert!(
        (extreme - (1e-15f64).ln().abs()).abs() < 1e-9,
        "got {extreme}"
    );
    assert!(extreme > 30.0, "expected ≈ 34.54, got {extreme}");

    // Mirror edge: p = 1.0 with y = 0 — large but finite through
    // ln(1 − (1 − 1e-15)).
    let wrong_confident = log_loss(&[1.0], &[0]);
    assert!(wrong_confident.is_finite() && wrong_confident > 1.0);

    // Uniform p = 0.5 scores exactly ln 2 regardless of the outcome.
    assert_eq!(log_loss(&[0.5, 0.5, 0.5, 0.5], &[1, 1, 1, 0]), LN_2);
    assert_eq!(log_loss(&[0.5, 0.5], &[0, 0]), LN_2);

    // Mixed case: −[ln 0.8 + ln 0.6] / 2 ≈ 0.366985.
    let mixed = log_loss(&[0.8, 0.4], &[1, 0]);
    let expected = (-0.8f64.ln() - 0.6f64.ln()) / 2.0;
    assert!(
        (mixed - expected).abs() < 1e-15,
        "mixed log-loss: got {mixed}, want {expected}"
    );
}

/// Reliability bins: occupancy, means/frequencies, empty-bin convention
/// (count 0 with mean_p = freq_y = 0.0), the p = 1.0 last-bin clamp,
/// and the n_bins = 1 degenerate layout.
#[test]
fn reliability_bins_known_answers() {
    // p=0.0 → bin 0; p=0.5,0.5,1.0 → bin 1 (1.0 clamps into the last
    // bin). Bin 1: mean_p = 2/3, freq = 2/3, count 3.
    let bins = reliability_bins(&[0.0, 0.5, 0.5, 1.0], &[0, 1, 0, 1], 2);
    assert_eq!(bins.len(), 2);
    assert_eq!(
        bins[0],
        ReliabilityBin {
            mean_p: 0.0,
            freq_y: 0.0,
            count: 1
        }
    );
    assert_eq!(
        bins[1],
        ReliabilityBin {
            mean_p: 2.0 / 3.0,
            freq_y: 2.0 / 3.0,
            count: 3
        }
    );

    // All p in one bin: only bin 0 occupied; bins 1..=9 carry the
    // documented empty-bin convention (count 0, 0.0 / 0.0).
    let bins = reliability_bins(&[0.05, 0.05, 0.05], &[1, 0, 0], 10);
    assert_eq!(bins.len(), 10);
    assert_eq!(bins[0].count, 3);
    assert!((bins[0].mean_p - 0.05).abs() < 1e-15);
    assert!((bins[0].freq_y - 1.0 / 3.0).abs() < 1e-15);
    for b in &bins[1..] {
        assert_eq!(
            *b,
            ReliabilityBin {
                mean_p: 0.0,
                freq_y: 0.0,
                count: 0
            }
        );
    }

    // p = 1.0 falls into the LAST bin, never past it.
    let bins = reliability_bins(&[1.0, 1.0], &[1, 0], 4);
    assert_eq!(
        bins[3],
        ReliabilityBin {
            mean_p: 1.0,
            freq_y: 0.5,
            count: 2
        }
    );
    for b in &bins[..3] {
        assert_eq!(b.count, 0);
    }

    // Interior empty bins: p = 0.0, 1.0 with 5 bins leaves 1..=3 empty.
    let bins = reliability_bins(&[0.0, 1.0], &[0, 1], 5);
    assert_eq!(bins[0].count, 1);
    assert_eq!(bins[4].count, 1);
    assert!(bins[1..4].iter().all(|b| b.count == 0));

    // n_bins = 1: one bin holding the overall mean p and base rate.
    let bins = reliability_bins(&[0.2, 0.6, 0.8], &[1, 0, 1], 1);
    assert_eq!(bins.len(), 1);
    assert!((bins[0].mean_p - 1.6 / 3.0).abs() < 1e-15);
    assert!((bins[0].freq_y - 2.0 / 3.0).abs() < 1e-15);
}

/// ECE known answers, all bit-exact by construction (powers of two).
#[test]
fn ece_known_answers_exact() {
    // Perfectly calibrated tiny case: bin {0.25×4, one y=1} →
    // |0.25 − 0.25| = 0; bin {0.75×4, three y=1} → 0. ECE == 0.0.
    let p = [0.25, 0.25, 0.25, 0.25, 0.75, 0.75, 0.75, 0.75];
    let y = [1u8, 0, 0, 0, 1, 1, 1, 0];
    assert_eq!(ece(&p, &y, 4), 0.0);

    // Swap the predictions between the bins: each bin's gap is now
    // exactly 0.5, weight 0.5 each → ECE == 0.5. Hence calibrated (0.0)
    // < miscalibrated (0.5), deterministically and exactly.
    let p_shifted = [0.75, 0.75, 0.75, 0.75, 0.25, 0.25, 0.25, 0.25];
    assert_eq!(ece(&p_shifted, &y, 4), 0.5);

    // Two-point case: |0.25 − 0| · 0.5 + |0.75 − 1| · 0.5 = 0.25.
    assert_eq!(ece(&[0.25, 0.75], &[0, 1], 4), 0.25);

    // Endpoints matching their bins exactly → 0.
    assert_eq!(ece(&[0.0, 1.0], &[0, 1], 2), 0.0);

    // ECE recomputed from reliability_bins matches bit-for-bit (shared
    // binning helper — can never diverge).
    let bins = reliability_bins(&p, &y, 4);
    let manual: f64 = bins
        .iter()
        .filter(|b| b.count > 0)
        .map(|b| (b.count as f64 / 8.0) * (b.mean_p - b.freq_y).abs())
        .sum();
    assert_eq!(manual, ece(&p, &y, 4));
}

/// Synthetic calibrated-vs-uncalibrated scenario (seeded, deterministic):
/// a predictor that quotes the true base rate 0.3 lands under the P6
/// gate (< 0.05); a constant 0.8 predictor on the same outcomes does not.
#[test]
fn ece_calibrated_below_gate_uncalibrated_fails() {
    let n = 4000;
    let mut rng = Xorshift::new(2026);
    let y: Vec<u8> = (0..n).map(|_| rng.bernoulli(0.3)).collect();
    let p_cal: Vec<f64> = vec![0.3; n];
    let p_shifted: Vec<f64> = vec![0.8; n];

    let ece_cal = ece(&p_cal, &y, 10);
    let ece_shifted = ece(&p_shifted, &y, 10);

    // Calibrated: the single non-empty bin has mean_p = 0.3 and the
    // empirical frequency within ~2 sd of 0.3 → passes the P6 gate.
    assert!(
        ece_cal < 0.05,
        "calibrated ECE must clear the gate: {ece_cal}"
    );
    // Shifted: mean_p = 0.8 vs freq ≈ 0.3 → |gap| ≈ 0.5, far over.
    assert!(
        ece_shifted > 0.3,
        "shifted ECE must blow the gate: {ece_shifted}"
    );
    assert!(
        ece_shifted > ece_cal + 0.2,
        "ece(calibrated) = {ece_cal} must beat ece(shifted) = {ece_shifted}"
    );
}

/// ROC AUC known answers: perfect/anti ordering, a mixed hand-computed
/// case, and the pinned tie handling (mid-ranks across classes).
#[test]
fn roc_auc_known_answers_and_ties() {
    // Perfect ordering → 1.0; perfect anti-ordering → 0.0.
    assert_eq!(roc_auc(&[0.1, 0.2, 0.3, 0.4], &[0, 0, 1, 1]), 1.0);
    assert_eq!(roc_auc(&[0.1, 0.2, 0.3, 0.4], &[1, 1, 0, 0]), 0.0);

    // Mixed: only the (0.35 vs 0.4) pair is mis-ranked → 3/4 wins.
    assert_eq!(roc_auc(&[0.1, 0.4, 0.35, 0.8], &[0, 0, 1, 1]), 0.75);

    // Cross-class tie (both 0.3s): each tie counts 0.5 →
    // (0.1 beats nothing; 0.3 ties 0.3, loses 0.9) → 0.5/4 = 0.125.
    assert_eq!(roc_auc(&[0.1, 0.3, 0.3, 0.9], &[1, 0, 1, 0]), 0.125);

    // Heavy tie blocks: {0.2, 0.2} vs {0.8, 0.8} with one positive each
    // → every pair splits → exactly 0.5, a defined stable value.
    assert_eq!(roc_auc(&[0.2, 0.2, 0.8, 0.8], &[0, 1, 0, 1]), 0.5);

    // Degenerate all-tied: mid-rank for everyone → exactly 0.5.
    assert_eq!(roc_auc(&[0.5; 6], &[1, 0, 1, 0, 0, 1]), 0.5);
}

/// The class-imbalance sanity trap (pinned by review): a constant
/// base-rate predictor gets a fine-looking Brier score but AUC exactly
/// 0.5 — AUC is what detects ranking skill at 5% positive rate.
#[test]
fn roc_auc_detects_imbalance_blindness_that_brier_hides() {
    let n = 1000;
    let mut rng = Xorshift::new(42);
    let y: Vec<u8> = (0..n).map(|_| rng.bernoulli(0.05)).collect();
    let n_pos = y.iter().filter(|&&v| v == 1).count();
    assert!(n_pos > 0 && n_pos < n, "seed must produce both classes");

    // Blind predictor: everyone gets the base rate.
    let p_blind = vec![0.05; n];
    let brier_blind = brier_score(&p_blind, &y);
    assert!(brier_blind < 0.1, "Brier looks fine: {brier_blind}");
    assert_eq!(roc_auc(&p_blind, &y), 0.5, "zero ranking signal");

    // Informing predictor: ranks outcomes correctly despite noise.
    let mut rng2 = Xorshift::new(7);
    let p_informed: Vec<f64> = y
        .iter()
        .map(|&yi| (yi as f64) * 0.8 + rng2.unit() * 0.05)
        .collect();
    let auc_informed = roc_auc(&p_informed, &y);
    assert!(
        auc_informed > 0.95,
        "informed AUC far above chance: {auc_informed}"
    );
}

/// Precision/recall at threshold: hand-computed case, the inclusive `≥`
/// boundary, and the pinned degenerate conventions (0.0 for the empty
/// predicted-positive and empty actual-positive sets).
#[test]
fn precision_recall_known_answers() {
    // threshold 0.5 keeps {0.9, 0.6}: TP=1 → precision 1/2; actuals=2,
    // TP=1 → recall 1/2.
    let p = [0.9, 0.6, 0.4, 0.2];
    let y = [1u8, 0, 1, 0];
    assert_eq!(precision_recall_at(&p, &y, 0.5), (0.5, 0.5));

    // threshold 0.0 predicts everything: precision = base rate, recall 1.
    assert_eq!(precision_recall_at(&p, &y, 0.0), (0.5, 1.0));

    // threshold 1.0 with no p ≥ 1.0 → no predicted positives →
    // precision 0.0 (pinned convention), recall 0.0.
    assert_eq!(precision_recall_at(&p, &y, 1.0), (0.0, 0.0));

    // threshold 1.0 WITH a saturated p = 1.0 (≥ is inclusive).
    assert_eq!(precision_recall_at(&[1.0, 0.3], &[1, 1], 1.0), (1.0, 0.5));

    // All-negative actuals: recall 0.0 by the pinned convention even
    // with predicted positives.
    assert_eq!(precision_recall_at(&[0.9, 0.1], &[0, 0], 0.5), (0.0, 0.0));

    // Recall is monotone non-decreasing as the threshold lowers.
    let p_desc: Vec<f64> = (0..20).map(|i| 1.0 - i as f64 * 0.05).collect();
    let y: Vec<u8> = (0..20).map(|i| (i % 3 == 0) as u8).collect();
    let mut prev_recall = 0.0;
    for thr in [1.0, 0.9, 0.7, 0.5, 0.3, 0.1] {
        let (_, recall) = precision_recall_at(&p_desc, &y, thr);
        assert!(recall >= prev_recall, "recall must not shrink at {thr}");
        prev_recall = recall;
    }
}

/// Determinism: identical inputs → bit-identical outputs for every
/// metric (pure functions, fixed iteration order, total_cmp sorting).
#[test]
fn metrics_are_bit_identical_across_calls() {
    let n = 500;
    let mut rng = Xorshift::new(99);
    let p: Vec<f64> = (0..n).map(|_| rng.unit()).collect();
    let y: Vec<u8> = (0..n).map(|_| rng.bernoulli(0.3)).collect();

    for run in 0..2 {
        let _ = run;
        assert_eq!(brier_score(&p, &y), brier_score(&p, &y));
        assert_eq!(log_loss(&p, &y), log_loss(&p, &y));
        assert_eq!(ece(&p, &y, 10), ece(&p, &y, 10));
        assert_eq!(ece(&p, &y, 1), ece(&p, &y, 1));
        assert_eq!(roc_auc(&p, &y), roc_auc(&p, &y));
        assert_eq!(
            precision_recall_at(&p, &y, 0.5),
            precision_recall_at(&p, &y, 0.5)
        );
        assert_eq!(reliability_bins(&p, &y, 10), reliability_bins(&p, &y, 10));
    }
}

// --- Contract-violation panics (the module's error convention) ---

#[test]
#[should_panic(expected = "length mismatch")]
fn panics_on_length_mismatch() {
    let _ = brier_score(&[0.5, 0.5], &[1]);
}

#[test]
#[should_panic(expected = "outside [0, 1]")]
fn panics_on_p_above_one() {
    let _ = log_loss(&[1.1], &[1]);
}

#[test]
#[should_panic(expected = "outside [0, 1]")]
fn panics_on_negative_p() {
    let _ = ece(&[-0.1, 0.5], &[1, 0], 2);
}

#[test]
#[should_panic(expected = "outside [0, 1]")]
fn panics_on_nan_p() {
    let _ = roc_auc(&[f64::NAN, 0.5], &[1, 0]);
}

#[test]
#[should_panic(expected = "not binary")]
fn panics_on_non_binary_y() {
    let _ = brier_score(&[0.5, 0.5], &[1, 2]);
}

#[test]
#[should_panic(expected = "empty probability slice")]
fn panics_on_empty_slices() {
    let _ = log_loss(&[], &[]);
}

#[test]
#[should_panic(expected = "n_bins must be in 1..=10_000")]
fn panics_on_zero_bins() {
    let _ = reliability_bins(&[0.5], &[1], 0);
}

#[test]
#[should_panic(expected = "n_bins must be in 1..=10_000")]
fn panics_on_absurd_bins() {
    let _ = ece(&[0.5], &[1], 10_001);
}

#[test]
#[should_panic(expected = "AUC undefined")]
fn panics_on_single_class_auc() {
    let _ = roc_auc(&[0.2, 0.8], &[1, 1]);
}

#[test]
#[should_panic(expected = "threshold")]
fn panics_on_threshold_out_of_range() {
    let _ = precision_recall_at(&[0.5], &[1], 1.5);
}
