//! Known-answer tests for the closed-form models and model persistence
//! (gates 4, 5, 9 of the PR 5 test plan).

use dte_alpha::{
    elastic_net, ridge_solve, sigmoid, ModelKind, RidgeModel, HUBER_DELTA_FLOOR,
    MAX_MODEL_FEATURES, N_FEATURES,
};

/// Deterministic uniform sample in [−1, 1] from xorshift64* (no `rand`).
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
        ((self.next() >> 11) as f64 / (1u64 << 53) as f64) * 2.0 - 1.0
    }
}

/// Gate 4: exact recovery of `y = 2x₁ − x₂ + 1` from noiseless data —
/// standardized-space round trip must land within 1e-9.
#[test]
fn ridge_known_answer_exact() {
    let n = 64;
    let p = 2;
    let mut x = Vec::with_capacity(n * p);
    let mut y = Vec::with_capacity(n);
    let mut rng = Xorshift::new(0xABCD);
    for i in 0..n {
        let x1 = rng.unit() * 10.0 + i as f64;
        let x2 = rng.unit() * 5.0 - (i % 7) as f64;
        x.push(x1);
        x.push(x2);
        y.push(2.0 * x1 - x2 + 1.0);
    }
    // λ = 0: the noiseless system is exactly solvable.
    let w = ridge_solve(&x, &y, n, p, 0.0);
    assert_eq!(w.len(), 2);
    // Recover original-scale coefficients from the standardized solution:
    // slope_j = w_j / std_j; intercept = mean(y) − Σ w_j·mean_j/std_j.
    let mean = |v: &[f64]| v.iter().sum::<f64>() / v.len() as f64;
    let std = |v: &[f64]| {
        let m = mean(v);
        (v.iter().map(|&t| (t - m) * (t - m)).sum::<f64>() / v.len() as f64).sqrt()
    };
    let x1s: Vec<f64> = x.iter().step_by(2).copied().collect();
    let x2s: Vec<f64> = x.iter().skip(1).step_by(2).copied().collect();
    let (s1, s2) = (std(&x1s), std(&x2s));
    let (mm1, mm2, my) = (mean(&x1s), mean(&x2s), mean(&y));
    let slope1 = w[0] / s1;
    let slope2 = w[1] / s2;
    let intercept = my - w[0] * mm1 / s1 - w[1] * mm2 / s2;
    assert!((slope1 - 2.0).abs() < 1e-9, "slope1: got {slope1}, want 2");
    assert!((slope2 + 1.0).abs() < 1e-9, "slope2: got {slope2}, want −1");
    assert!((intercept - 1.0).abs() < 1e-9, "intercept: got {intercept}");

    // Same through the model wrapper: predictions reproduce y within 1e-9
    // (the stored standardization round-trips).
    let model = RidgeModel::fit_ridge(&x, &y, n, p, 0.0);
    assert_eq!(model.kind, ModelKind::Ridge);
    for i in 0..n {
        let pred = model.predict(&x[i * p..i * p + p]);
        assert!(
            (pred - y[i]).abs() < 1e-9,
            "row {i}: pred {pred} vs y {}",
            y[i]
        );
    }

    // Constant column: standardized to exact zeros → exactly zero weight,
    // prediction stays exact through the remaining column.
    let mut xc = Vec::with_capacity(n * 2);
    let mut yc = Vec::with_capacity(n);
    let mut rng2 = Xorshift::new(99);
    for i in 0..n {
        let x1 = rng2.unit() * 20.0 - 10.0 + i as f64 * 0.25;
        xc.push(x1);
        xc.push(7.5);
        yc.push(2.0 * x1 + 1.0);
    }
    let wc = ridge_solve(&xc, &yc, n, 2, 0.0);
    assert_eq!(wc[1], 0.0, "constant column gets exactly zero weight");
    let model_c = RidgeModel::fit_ridge(&xc, &yc, n, 2, 0.0);
    for i in 0..n {
        let pred = model_c.predict(&xc[i * 2..i * 2 + 2]);
        assert!((pred - yc[i]).abs() < 1e-9);
    }
}

/// Gate 5: sparse recovery — y built from 2 of 5 columns (the other 3 are
/// pure noise), high-λ LASSO share zeroes the noise columns.
#[test]
fn elastic_net_sparse_recovery() {
    let n = 1000;
    let p = 5;
    let mut rng = Xorshift::new(42);
    let mut x = Vec::with_capacity(n * p);
    let mut y = Vec::with_capacity(n);
    for _ in 0..n {
        let cols = [rng.unit(), rng.unit(), rng.unit(), rng.unit(), rng.unit()];
        // Informative: columns 0 and 2 only; 1/3/4 are pure noise.
        y.push(3.0 * cols[0] - 2.0 * cols[2]);
        x.extend_from_slice(&cols);
    }
    // λ = 1 ≫ |corr(x_noise, y)| scale at n = 1000 → soft-threshold zeroes
    // the noise columns; informative ones survive the shrinkage.
    let w = elastic_net(&x, &y, n, p, 1.0, 1.0, 2000, 1e-10);
    assert_eq!(w.len(), 5);
    for j in [1usize, 3, 4] {
        assert!(w[j].abs() < 0.05, "noise column {j} survived: w = {}", w[j]);
    }
    assert!(w[0] > 0.5, "informative col 0 shrunk away: {}", w[0]);
    assert!(w[2] < -0.1, "informative col 2 shrunk away: {}", w[2]);

    // The model wrapper reproduces the same weights + a valid prediction.
    let model = RidgeModel::fit_elastic_net(&x, &y, n, p, 1.0, 1.0, 2000, 1e-10);
    assert_eq!(model.weights.len(), p);
    assert_eq!(model.kind, ModelKind::ElasticNet);
    let pred = model.predict(&x[0..p]);
    assert!(pred.is_finite());
    // α = 0 → pure ridge behavior: no sparsity pressure, every weight is
    // strictly nonzero (soft-threshold degenerates to identity).
    let w_ridge = elastic_net(&x, &y, n, p, 0.0, 0.01, 500, 1e-12);
    assert!(
        w_ridge.iter().all(|&v| v != 0.0),
        "ridge keeps all columns: {w_ridge:?}"
    );
}

/// Gate 9: model JSON round trip — weights serialize/deserialize and
/// predictions are IDENTICAL (bit-for-bit) on 100 rows.
#[test]
fn model_json_roundtrip() {
    let n = 100;
    let p = N_FEATURES.min(MAX_MODEL_FEATURES); // full 8-feature design row
    let mut rng = Xorshift::new(7);
    let mut x = Vec::with_capacity(n * p);
    let mut y = Vec::with_capacity(n);
    for _ in 0..n {
        let mut row = [0.0; N_FEATURES];
        for v in row.iter_mut().take(p) {
            *v = rng.unit() * 100.0;
        }
        x.extend_from_slice(&row[..p]);
        y.push(0.3 * row[0] - 1.7 * row[2] + 0.05 * row[5] + 2.0);
    }
    for (kind, model) in [
        ("ridge", RidgeModel::fit_ridge(&x, &y, n, p, 0.7)),
        (
            "elastic_net",
            RidgeModel::fit_elastic_net(&x, &y, n, p, 0.4, 0.2, 300, 1e-12),
        ),
    ] {
        let json = model.to_json().expect("finite model serializes");
        assert!(json.contains(&format!("\"kind\":\"{kind}\"")));
        let back = RidgeModel::from_json(&json).expect("parses back");
        assert_eq!(back, model, "model equality after round trip");
        for i in 0..n {
            let a = model.predict(&x[i * p..i * p + p]);
            let b = back.predict(&x[i * p..i * p + p]);
            assert_eq!(a, b, "bit-identical predictions, row {i}");
        }
    }

    // Refusals: unknown key, truncated JSON, non-finite float, bad shape.
    let good = RidgeModel::fit_ridge(&x, &y, n, p, 1.0).to_json().unwrap();
    assert!(RidgeModel::from_json(&good.replace("col_std", "colScale")).is_err());
    assert!(RidgeModel::from_json(&good.replace('}', "")).is_err());
    // "1e999" parses to +inf in f64 — the parser must refuse NonFinite.
    let inf_model = "{\"kind\":\"ridge\",\"p\":1,\"intercept\":1e999,\
                     \"col_mean\":[0.0],\"col_std\":[1.0],\"weights\":[1.0]}";
    assert_eq!(
        RidgeModel::from_json(inf_model),
        Err(dte_alpha::ModelError::NonFinite)
    );
    assert!(RidgeModel::from_json("{\"kind\":\"ridge\",\"p\":3}").is_err());
}

// ---------------------------------------------------------------------------
// WS1 additions: Padé sigmoid, Huber IRLS, logistic Newton–Raphson, JSON
// delta strictness. The three gates above stay untouched as the control.
// ---------------------------------------------------------------------------

/// Reference logistic via `f64::exp` — allowed HERE (tests only), never in
/// the implementation (plan invariant II.2.4).
fn true_sigmoid(x: f64) -> f64 {
    1.0 / (1.0 + f64::exp(-x))
}

/// Original-scale (slope₁, slope₂, intercept) of a 2-feature model from
/// its stored standardization: `slope_j = w_j / std_j`,
/// `intercept₀ = intercept − Σ w_j·mean_j/std_j`.
fn raw_coefficients_2f(model: &RidgeModel, x1s: &[f64], x2s: &[f64]) -> (f64, f64, f64) {
    let mean = |v: &[f64]| v.iter().sum::<f64>() / v.len() as f64;
    let std = |v: &[f64]| {
        let m = mean(v);
        (v.iter().map(|&t| (t - m) * (t - m)).sum::<f64>() / v.len() as f64).sqrt()
    };
    let (s1, s2) = (std(x1s), std(x2s));
    let (m1, m2) = (mean(x1s), mean(x2s));
    let slope1 = model.weights[0] / s1;
    let slope2 = model.weights[1] / s2;
    let intercept = model.intercept - model.weights[0] * m1 / s1 - model.weights[1] * m2 / s2;
    (slope1, slope2, intercept)
}

/// Padé sigmoid accuracy gate: ≤ 1e-6 vs the `f64::exp` reference on
/// |x| ≤ 4 and ≤ 1e-4 on 4 < |x| ≤ 8, swept on a 1e-3-step grid plus exact
/// reference points; structural properties (σ(0) = 0.5, antisymmetry,
/// hard clamp outside the band).
#[test]
fn sigmoid_matches_exp_reference() {
    assert_eq!(sigmoid(0.0), 0.5);
    assert_eq!(sigmoid(80.0), 1.0);
    assert_eq!(sigmoid(-80.0), 0.0);
    assert_eq!(sigmoid(8.5), 1.0, "hard clamp above the band");
    assert_eq!(sigmoid(-8.5), 0.0, "hard clamp below the band");
    assert_eq!(sigmoid(f64::INFINITY), 1.0);
    assert_eq!(sigmoid(f64::NEG_INFINITY), 0.0);

    // Antisymmetry σ(−x) = 1 − σ(x) is structural (odd correction term).
    let mut x = -8.0;
    while x <= 8.0 {
        let s = sigmoid(x);
        assert!(
            (sigmoid(-x) - (1.0 - s)).abs() < 1e-15,
            "antisymmetry violated at x = {x}"
        );
        x += 0.037;
    }

    // Dense tolerance sweep against the exp reference.
    let (mut max4, mut max8) = (0.0f64, 0.0f64);
    for i in 0..=16000usize {
        let x = -8.0 + 1e-3 * i as f64;
        let err = (sigmoid(x) - true_sigmoid(x)).abs();
        if x.abs() <= 4.0 {
            max4 = max4.max(err);
        } else {
            max8 = max8.max(err);
        }
    }
    assert!(max4 <= 1e-6, "max Padé error on |x| ≤ 4: {max4:e} > 1e-6");
    assert!(
        max8 <= 1e-4,
        "max Padé error on 4 < |x| ≤ 8: {max8:e} > 1e-4"
    );

    // Exact reference points (computed via f64::exp at test time).
    for &x in &[-8.0, -4.0, -2.0, -1.0, -0.5, 0.5, 1.0, 2.0, 4.0, 8.0] {
        let got = sigmoid(x);
        let want = true_sigmoid(x);
        let bound = if x.abs() <= 4.0 { 1e-6 } else { 1e-4 };
        assert!(
            (got - want).abs() <= bound,
            "x = {x}: got {got}, want {want} (bound {bound})"
        );
    }
}

/// Padé sigmoid monotonicity: non-decreasing over the dense 1e-3-step grid
/// on [−8, 8] (plan contract — must NOT be weakened; [2/2]-order wiggles
/// were rejected in favor of the [3/3] core).
#[test]
fn sigmoid_monotone_dense_grid() {
    let mut prev = sigmoid(-8.0);
    for i in 0..=16000usize {
        let x = -8.0 + 1e-3 * i as f64;
        let s = sigmoid(x);
        assert!(s >= prev, "sigmoid decreased at x = {x}: {prev} -> {s}");
        prev = s;
    }
}

/// Huber exact recovery: the same noiseless design as the Ridge KAT with
/// δ derived from (zero) residuals — the MAD collapses to 0, the contract
/// floor keeps every IRLS weight at 1, and the fit lands exactly on the
/// closed-form OLS solution: slopes/intercept within 1e-9 and predictions
/// reproducing y.
#[test]
fn huber_known_answer_exact() {
    let n = 64;
    let p = 2;
    let mut x = Vec::with_capacity(n * p);
    let mut y = Vec::with_capacity(n);
    let mut rng = Xorshift::new(0xABCD); // same seed as ridge_known_answer_exact
    for i in 0..n {
        let x1 = rng.unit() * 10.0 + i as f64;
        let x2 = rng.unit() * 5.0 - (i % 7) as f64;
        x.push(x1);
        x.push(x2);
        y.push(2.0 * x1 - x2 + 1.0);
    }
    let x1s: Vec<f64> = x.iter().step_by(2).copied().collect();
    let x2s: Vec<f64> = x.iter().skip(1).step_by(2).copied().collect();

    // δ = None: residuals are rounding noise ⇒ MAD ≈ 0 ⇒ the floor fires.
    let model = RidgeModel::fit_huber(&x, &y, n, p, 0.0, None, 25, 1e-12);
    assert_eq!(
        model.kind,
        ModelKind::Huber {
            delta: HUBER_DELTA_FLOOR
        },
        "derived δ must be exactly the contract floor on noiseless data"
    );
    let (slope1, slope2, intercept) = raw_coefficients_2f(&model, &x1s, &x2s);
    assert!((slope1 - 2.0).abs() < 1e-9, "slope1: got {slope1}, want 2");
    assert!((slope2 + 1.0).abs() < 1e-9, "slope2: got {slope2}, want −1");
    assert!((intercept - 1.0).abs() < 1e-9, "intercept: got {intercept}");
    // All-zero robustness weights (|r| ≤ δ everywhere) ⇒ bit-identical to
    // the plain closed-form Ridge solution.
    let ridge = RidgeModel::fit_ridge(&x, &y, n, p, 0.0);
    assert_eq!(model.weights, ridge.weights, "IRLS collapsed onto OLS");
    for i in 0..n {
        let pred = model.predict(&x[i * p..i * p + p]);
        assert!(
            (pred - y[i]).abs() < 1e-9,
            "row {i}: pred {pred} vs {}",
            y[i]
        );
    }

    // Explicit large δ exercises the caller-supplied path with identical
    // OLS recovery (all sample weights stay 1).
    let model2 = RidgeModel::fit_huber(&x, &y, n, p, 0.0, Some(1.0e6), 25, 1e-12);
    assert_eq!(
        model2.kind,
        ModelKind::Huber { delta: 1.0e6 },
        "caller-supplied finite δ is kept (above the floor)"
    );
    assert_eq!(model2.weights, ridge.weights);
}

/// Huber robustness: same design, ~12% of rows contaminated with heavy,
/// x₁-correlated outliers in y (leverage — a constant shift would be
/// absorbed by the intercept and never test the slopes). Distance of the
/// standardized weights to the truth (`w*_j = slope_j·std_j`) must be far
/// smaller for Huber than Ridge — both distances asserted.
#[test]
fn huber_robust_to_outliers_vs_ridge() {
    let n = 250;
    let p = 2;
    let mut x = Vec::with_capacity(n * p);
    let mut y = Vec::with_capacity(n);
    let mut rng = Xorshift::new(4242);
    for i in 0..n {
        let x1 = rng.unit() * 10.0 + i as f64 * 0.1;
        let x2 = rng.unit() * 5.0 - (i % 5) as f64;
        x.push(x1);
        x.push(x2);
        y.push(2.0 * x1 - x2 + 1.0 + rng.unit() * 0.2);
    }
    // Heavy leverage contamination: every 8th row gets a +60 shift that
    // scales with x₁, dragging the least-squares SLOPE (not just the
    // intercept).
    let contaminated = (0..n).step_by(8).count();
    for k in (0..n).step_by(8) {
        y[k] += 60.0 + 10.0 * x[k * p];
    }
    assert_eq!(contaminated, 32, "12.8% contamination by construction");

    let ridge = RidgeModel::fit_ridge(&x, &y, n, p, 1.0);
    let huber = RidgeModel::fit_huber(&x, &y, n, p, 1.0, None, 25, 1e-10);
    let ModelKind::Huber { delta } = huber.kind else {
        panic!("expected huber kind");
    };
    assert!(
        delta.is_finite() && delta >= HUBER_DELTA_FLOOR,
        "derived δ must be finite and floored: {delta}"
    );
    // Truth in standardized space: w*_j = slope_j·std_j (predict structure
    // intercept + Σ w_j·(x−mean)/std must encode y = 2x₁ − x₂ + 1).
    let x1s: Vec<f64> = x.iter().step_by(2).copied().collect();
    let x2s: Vec<f64> = x.iter().skip(1).step_by(2).copied().collect();
    let mean = |v: &[f64]| v.iter().sum::<f64>() / v.len() as f64;
    let std = |v: &[f64]| {
        let m = mean(v);
        (v.iter().map(|&t| (t - m) * (t - m)).sum::<f64>() / v.len() as f64).sqrt()
    };
    let (s1, s2) = (std(&x1s), std(&x2s));
    let w_true = [2.0 * s1, -s2];
    let dist = |m: &RidgeModel| {
        ((m.weights[0] - w_true[0]).powi(2) + (m.weights[1] - w_true[1]).powi(2)).sqrt()
    };
    let d_ridge = dist(&ridge);
    let d_huber = dist(&huber);
    assert!(
        d_ridge > 1.0,
        "ridge should be visibly dragged by the leverage outliers: {d_ridge}"
    );
    assert!(d_huber < 0.5, "huber should stay near the truth: {d_huber}");
    assert!(
        d_huber < d_ridge,
        "huber distance {d_huber} must beat ridge distance {d_ridge}"
    );
}

/// Huber degenerate case: constant y ⇒ every residual exactly 0 ⇒
/// MAD = 0 ⇒ δ collapses to the contract floor. The floor is what keeps
/// the IRLS sweep total (no `δ/0`, no NaN) and converges immediately.
#[test]
fn huber_degenerate_zero_residuals_delta_floor() {
    let n = 64;
    let p = 2;
    let mut x = Vec::with_capacity(n * p);
    let mut rng = Xorshift::new(77);
    for _ in 0..n {
        x.push(rng.unit() * 4.0);
        x.push(rng.unit() * 3.0 - 1.0);
    }
    let y = vec![3.0; n];
    let model = RidgeModel::fit_huber(&x, &y, n, p, 1.0, None, 25, 1e-12);
    assert_eq!(
        model.kind,
        ModelKind::Huber {
            delta: HUBER_DELTA_FLOOR
        },
        "all-zero residuals must drive δ to the contract floor"
    );
    assert!(
        model.weights.iter().all(|w| w.is_finite()),
        "weights must stay finite: {:?}",
        model.weights
    );
    assert!(model.intercept.is_finite());
    // The fit reproduces the constant exactly (zero weights, intercept 3).
    for i in 0..n {
        assert_eq!(model.predict(&x[i * p..i * p + p]), 3.0, "row {i}");
    }
}

/// Logistic direction recovery: labels from `1.5·x₁ − x₂ + 0.4·noise`.
/// Class overlap keeps the MLE interior so Newton converges on the
/// gradient norm (proved by bit-identical models under a larger iteration
/// cap); weight signs must match the direction and `sigmoid(score)` must
/// order the classes.
#[test]
fn logistic_separable_direction() {
    let n = 300;
    let p = 2;
    let mut x = Vec::with_capacity(n * p);
    let mut y01 = Vec::with_capacity(n);
    let mut rng = Xorshift::new(2024);
    for _ in 0..n {
        let x1 = rng.unit() * 4.0;
        let x2 = rng.unit() * 4.0;
        x.push(x1);
        x.push(x2);
        let score_true = 1.5 * x1 - x2 + 0.4 * rng.unit();
        y01.push(if score_true > 0.0 { 1.0 } else { 0.0 });
    }
    let model = RidgeModel::fit_logistic(&x, &y01, n, p, 0.05, 50, 1e-10);
    assert_eq!(model.kind, ModelKind::Logistic);
    assert!(
        model.weights.iter().all(|w| w.is_finite()) && model.intercept.is_finite(),
        "logistic parameters must be finite: {:?}",
        model.weights
    );
    assert!(model.weights[0] > 0.0, "w[0] sign: {}", model.weights[0]);
    assert!(model.weights[1] < 0.0, "w[1] sign: {}", model.weights[1]);
    // Converged on ‖g‖ < tol: a larger cap must not move a single bit.
    let more = RidgeModel::fit_logistic(&x, &y01, n, p, 0.05, 80, 1e-10);
    assert_eq!(model, more, "gradient convergence must precede the cap");

    // Probabilities via sigmoid(score) are well-ordered: higher score ⇒
    // higher probability, and the classes separate on average.
    let mut mean_pos = 0.0;
    let mut mean_neg = 0.0;
    let (mut n_pos, mut n_neg) = (0usize, 0usize);
    let mut correct = 0usize;
    for i in 0..n {
        let s = model.predict(&x[i * p..i * p + p]);
        let prob = sigmoid(s);
        assert!(
            (0.0..=1.0).contains(&prob),
            "probability out of range: {prob}"
        );
        if y01[i] == 1.0 {
            mean_pos += prob;
            n_pos += 1;
            if s > 0.0 {
                correct += 1;
            }
        } else {
            mean_neg += prob;
            n_neg += 1;
            if s <= 0.0 {
                correct += 1;
            }
        }
    }
    mean_pos /= n_pos as f64;
    mean_neg /= n_neg as f64;
    assert!(
        mean_pos - mean_neg > 0.3,
        "class probability separation too small: {mean_pos} vs {mean_neg}"
    );
    assert!(
        correct > 4 * n / 5,
        "direction recovery weaker than 80%: {correct}/{n}"
    );
}

/// The known Newton trap: near-duplicate columns (ρ ≈ 1) make the weighted
/// Hessian nearly singular and a Newton step can overflow. The rollback
/// guard must keep every returned parameter finite, and the result must be
/// identical under a larger iteration cap (deterministic stop).
#[test]
fn logistic_correlated_columns_rollback_keeps_finite() {
    let n = 400;
    let p = 3;
    let mut x = Vec::with_capacity(n * p);
    let mut y01 = Vec::with_capacity(n);
    let mut rng = Xorshift::new(999);
    for _ in 0..n {
        let x0 = rng.unit() * 2.0;
        let x1 = x0 + 0.005 * rng.unit(); // near-duplicate of x0 (ρ ≈ 1)
        let x2 = rng.unit() * 2.0 - 0.5 * x0;
        x.push(x0);
        x.push(x1);
        x.push(x2);
        y01.push(if 0.8 * x0 + 0.2 * rng.unit() > 0.0 {
            1.0
        } else {
            0.0
        });
    }
    // Weak λ (1e-3) leaves the Hessian stabilizer almost off — the exact
    // regime where the naive Newton update can explode.
    let model = RidgeModel::fit_logistic(&x, &y01, n, p, 1e-3, 50, 1e-12);
    assert_eq!(model.kind, ModelKind::Logistic);
    assert!(
        model.weights.iter().all(|w| w.is_finite()),
        "weights must be finite after rollback: {:?}",
        model.weights
    );
    assert!(
        model.intercept.is_finite(),
        "intercept must be finite after rollback: {}",
        model.intercept
    );
    // The stop (rollback or gradient convergence) is cap-independent.
    let more = RidgeModel::fit_logistic(&x, &y01, n, p, 1e-3, 200, 1e-12);
    assert_eq!(model, more, "stop reason must not depend on the cap");
    // Every prediction stays a finite linear score.
    for i in 0..n {
        assert!(
            model.predict(&x[i * p..i * p + p]).is_finite(),
            "row {i} produced a non-finite score"
        );
    }
}

/// JSON round trip extended to ALL FOUR kinds: parse-back model equality
/// plus bit-identical predictions; `"delta"` appears exactly on the huber
/// wire format and round-trips bit-identically.
#[test]
fn model_json_roundtrip_four_kinds() {
    let n = 100;
    let p = N_FEATURES.min(MAX_MODEL_FEATURES); // full 8-feature design row
    let mut rng = Xorshift::new(7);
    let mut x = Vec::with_capacity(n * p);
    let mut y = Vec::with_capacity(n);
    let mut y01 = Vec::with_capacity(n);
    for _ in 0..n {
        let mut row = [0.0; N_FEATURES];
        for v in row.iter_mut().take(p) {
            *v = rng.unit() * 100.0;
        }
        x.extend_from_slice(&row[..p]);
        let lin = 0.3 * row[0] - 1.7 * row[2] + 0.05 * row[5] + 2.0;
        y.push(lin);
        y01.push(if lin > 2.0 { 1.0 } else { 0.0 });
    }
    let cases = [
        ("ridge", RidgeModel::fit_ridge(&x, &y, n, p, 0.7)),
        (
            "elastic_net",
            RidgeModel::fit_elastic_net(&x, &y, n, p, 0.4, 0.2, 300, 1e-12),
        ),
        (
            "huber",
            RidgeModel::fit_huber(&x, &y, n, p, 0.7, None, 25, 1e-12),
        ),
        (
            "logistic",
            RidgeModel::fit_logistic(&x, &y01, n, p, 0.3, 50, 1e-12),
        ),
    ];
    for (kind, model) in cases {
        let json = model.to_json().expect("finite model serializes");
        assert!(json.contains(&format!("\"kind\":\"{kind}\"")));
        assert_eq!(
            json.contains("\"delta\":"),
            kind == "huber",
            "delta field must appear exactly on huber wire format"
        );
        let back = RidgeModel::from_json(&json).expect("parses back");
        assert_eq!(back, model, "model equality after round trip ({kind})");
        for i in 0..n {
            let a = model.predict(&x[i * p..i * p + p]);
            let b = back.predict(&x[i * p..i * p + p]);
            assert_eq!(a, b, "bit-identical predictions ({kind}), row {i}");
        }
    }
}

/// `"delta"` strictness: REQUIRED for kind=huber (any key order), rejected
/// as a bad-format key for ridge/elastic_net/logistic, non-finite delta
/// refused.
#[test]
fn json_delta_strictly_huber() {
    let n = 20;
    let p = 2;
    let mut rng = Xorshift::new(31);
    let mut x = Vec::with_capacity(n * p);
    let mut y = Vec::with_capacity(n);
    let mut y01 = Vec::with_capacity(n);
    for _ in 0..n {
        let a = rng.unit() * 5.0;
        let b = rng.unit() * 5.0 - 2.0;
        x.push(a);
        x.push(b);
        let lin = a - 0.5 * b;
        y.push(lin + 1.0);
        y01.push(if lin > 0.0 { 1.0 } else { 0.0 });
    }
    let ridge_json = RidgeModel::fit_ridge(&x, &y, n, p, 0.5).to_json().unwrap();
    let en_json = RidgeModel::fit_elastic_net(&x, &y, n, p, 0.5, 0.2, 100, 1e-12)
        .to_json()
        .unwrap();
    let logistic_json = RidgeModel::fit_logistic(&x, &y01, n, p, 0.2, 50, 1e-12)
        .to_json()
        .unwrap();
    let huber_json = RidgeModel::fit_huber(&x, &y, n, p, 0.5, None, 25, 1e-12)
        .to_json()
        .unwrap();

    // Injecting "delta" into a non-huber model must be rejected regardless
    // of where it lands relative to "kind".
    for json in [&ridge_json, &en_json, &logistic_json] {
        let poisoned = json.replace("\"p\":", "\"delta\":1.5,\"p\":");
        assert_eq!(
            RidgeModel::from_json(&poisoned),
            Err(dte_alpha::ModelError::BadFormat(
                "\"delta\" is only valid for kind=huber"
            )),
            "delta on non-huber kind must be rejected: {json}"
        );
    }

    // A huber model WITHOUT its delta field must be refused.
    let d_start = huber_json.find("\"delta\":").expect("huber json has delta");
    let d_end = huber_json[d_start..].find(',').expect("delta field ends");
    let stripped = format!(
        "{}{}",
        &huber_json[..d_start],
        &huber_json[d_start + d_end + 1..]
    );
    assert_eq!(
        RidgeModel::from_json(&stripped),
        Err(dte_alpha::ModelError::BadFormat(
            "huber model missing \"delta\""
        ))
    );

    // delta BEFORE kind (order independence) parses to the same model.
    let huber = RidgeModel::from_json(&huber_json).expect("huber json parses");
    let ModelKind::Huber { delta } = huber.kind else {
        panic!("expected huber kind");
    };
    // `stripped` is kind-first without the delta field; re-insert delta
    // ahead of "kind".
    let manual = format!("{{\"delta\":{delta},{}", &stripped[1..]);
    assert_eq!(RidgeModel::from_json(&manual), Ok(huber));

    // Non-finite delta refused by the parser's finiteness gate.
    let inf_delta = huber_json.replace(&format!("\"delta\":{delta}"), "\"delta\":1e999");
    assert_eq!(
        RidgeModel::from_json(&inf_delta),
        Err(dte_alpha::ModelError::NonFinite)
    );
}
