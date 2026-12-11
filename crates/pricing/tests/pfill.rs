//! P6 gates — P4 P(Fill).
//!
//! * `pfill_monotone_decreasing_proptest` — P non-increasing in distance,
//!   `P(0) = 1.0` exactly;
//! * `pfill_bounds_proptest` — `P ∈ [0, 1]` for any (incl. hostile) input.
//! * Stage I additions: the calibrated [`PFillModel`] wrapper —
//!   monotone non-decreasing proba in the linear score (grid), `[0, 1]`
//!   bounds incl. hostile rows, non-Logistic kinds rejected.
//!
//! Full-depth run: `DTE_PROPTEST_CASES=100000 cargo test -p dte-pricing --test pfill`

use dte_alpha::lin::{ModelKind, RidgeModel};
use dte_pricing::{p_fill, PFillConfig, PFillModel};
use proptest::prelude::*;

fn cases() -> u32 {
    std::env::var("DTE_PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(256)
}

proptest! {
    #![proptest_config(proptest::test_runner::Config {
        cases: cases(),
        max_shrink_iters: 10_000,
        ..proptest::test_runner::Config::default()
    })]

    /// P6 gate: P decreases with distance (non-strict: k = 0 gives the
    /// constant P = 1) and P(0) = 1 exactly for every k ≥ 0.
    #[test]
    fn pfill_monotone_decreasing_proptest(
        d1 in 0.0f64..1e6,
        d2 in 0.0f64..1e6,
        k in 0.0f64..10.0,
    ) {
        let (near, far) = if d1 <= d2 { (d1, d2) } else { (d2, d1) };
        let p_near = p_fill(near, k);
        let p_far = p_fill(far, k);
        prop_assert!(p_near >= p_far, "P not monotone: P({near})={p_near} < P({far})={p_far}");
        prop_assert_eq!(p_fill(0.0, k), 1.0);
        // strict decay is observable when the difference exceeds the f64
        // resolution of exp AND P(near) has not already underflowed to 0
        // (exp(−k·near) > 0 requires k·near ≲ 700)
        if k * (far - near) > 1e-6 && k * near < 700.0 {
            prop_assert!(p_far < p_near, "P must strictly decay: k·Δ = {}", k * (far - near));
        }
    }

    /// P6 gate: P ∈ [0, 1] and finite for arbitrary distances and ks —
    /// including negatives, zeros, infinities and NaN.
    #[test]
    fn pfill_bounds_proptest(
        d in -1e300f64..1e300,
        k in -10.0f64..10.0,
        hostile in prop::bool::ANY,
    ) {
        let (d, k) = if hostile {
            // exercise the guard rails explicitly
            (f64::NAN, f64::INFINITY)
        } else {
            (d, k)
        };
        let p = p_fill(d, k);
        prop_assert!(p.is_finite(), "P must be finite, got {p}");
        prop_assert!((0.0..=1.0).contains(&p), "P {p} outside [0, 1] (d={d}, k={k})");
    }
}

/// Default config carries the contract's k = 0.5.
#[test]
fn pfill_config_default_is_contract_value() {
    assert_eq!(PFillConfig::default().k_decay, 0.5);
    // reference curve at the default k
    assert_eq!(p_fill(0.0, PFillConfig::default().k_decay), 1.0);
    assert!((p_fill(2.0, 0.5) - (-1.0f64).exp()).abs() < 1e-15);
}

// ---------------------------------------------------------------------------
// Stage I — the calibrated PFillModel wrapper.
// ---------------------------------------------------------------------------

/// Hand-built logistic model with identity standardization: `score = c +
/// Σ w_j·x_j` (the stored mean/std pass the row through untouched).
fn logistic_model(weights: &[f64], intercept: f64) -> RidgeModel {
    RidgeModel {
        weights: weights.to_vec(),
        intercept,
        col_mean: vec![0.0; weights.len()],
        col_std: vec![1.0; weights.len()],
        kind: ModelKind::Logistic,
    }
}

/// Monotone gate: proba is non-decreasing in the linear score over a
/// dense grid (flat plateaus included — sigmoid hard-clamps at |score| > 8).
#[test]
fn pfill_model_proba_monotone_non_decreasing_in_score() {
    let m = PFillModel::from_model(logistic_model(&[1.0, 0.5], -0.25)).expect("logistic");
    let grid: Vec<f64> = (-120..=120).map(|k| k as f64 * 0.25).collect();
    let mut prev = -1.0;
    for s in &grid {
        let p = m.predict_proba(&[*s, 0.0]);
        assert!(p >= prev, "proba decreased at score {s}: {p} < {prev}");
        prev = p;
    }
    // With w = 1 the score equals the first coordinate exactly — the grid
    // must cover the sigmoid's full dynamic range (both plateaus).
    assert_eq!(prev, 1.0, "high-score plateau saturates at exactly 1.0");
    assert_eq!(
        m.predict_proba(&[-100.0, 0.0]),
        0.0,
        "low-score plateau saturates at exactly 0.0"
    );
}

/// Bounds gate: `P ∈ [0, 1]` for arbitrary rows — including extreme and
/// hostile (NaN/inf feature) inputs; a non-finite score degrades to 0.0.
#[test]
fn pfill_model_proba_bounded_and_hostile_total() {
    let m = PFillModel::from_model(logistic_model(&[2.0, -1.0, 0.5], 0.75)).expect("logistic");
    for s in [-1e6, -1e3, -30.0, -8.1, 0.0, 8.1, 30.0, 1e3, 1e6] {
        let p = m.predict_proba(&[s, 0.0, s]);
        assert!((0.0..=1.0).contains(&p), "p {p} out of [0,1] at {s}");
        assert!(p.is_finite());
    }
    // Hostile rows: NaN / inf features propagate through the linear score
    // — the wrapper's defensive clamp must degrade them to 0.0, never NaN.
    assert_eq!(m.predict_proba(&[f64::NAN, 0.0, 1.0]), 0.0);
    assert_eq!(
        m.predict_proba(&[f64::INFINITY, 0.0, 1.0]),
        1.0,
        "+inf score saturates"
    );
    assert_eq!(m.predict_proba(&[f64::NEG_INFINITY, 0.0, 1.0]), 0.0);
}

/// The wrapper refuses every non-Logistic kind: their `predict` output is
/// a plain regression score, not a log-odds.
#[test]
fn pfill_model_rejects_wrong_kind() {
    let ridge = RidgeModel {
        weights: vec![1.0],
        intercept: 0.0,
        col_mean: vec![0.0],
        col_std: vec![1.0],
        kind: ModelKind::Ridge,
    };
    let enet = RidgeModel {
        kind: ModelKind::ElasticNet,
        ..ridge.clone()
    };
    let huber = RidgeModel {
        kind: ModelKind::Huber { delta: 0.1 },
        ..ridge.clone()
    };
    for m in [ridge, enet, huber] {
        assert!(
            PFillModel::from_model(m).is_err(),
            "non-logistic kind must be rejected"
        );
    }
    // The Logistic kind itself round-trips through the pinned JSON format;
    // the stored intercept already carries the Platt correction (doc
    // convention) — serialization must preserve the calibrated proba.
    let m = logistic_model(&[0.5, 1.5], -2.3485);
    let pm = PFillModel::from_model(m.clone()).expect("logistic");
    let rt = RidgeModel::from_json(&m.to_json().expect("serialize")).expect("round-trip");
    let pm_rt = PFillModel::from_model(rt).expect("logistic after round-trip");
    for x in [-3.0, -0.5, 0.0, 1.25, 6.0] {
        assert_eq!(pm.predict_proba(&[x, 1.0]), pm_rt.predict_proba(&[x, 1.0]));
    }
}
