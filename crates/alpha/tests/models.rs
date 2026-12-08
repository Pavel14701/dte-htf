//! Known-answer tests for the closed-form models and model persistence
//! (gates 4, 5, 9 of the PR 5 test plan).

use dte_alpha::{elastic_net, ridge_solve, ModelKind, RidgeModel, MAX_MODEL_FEATURES, N_FEATURES};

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
