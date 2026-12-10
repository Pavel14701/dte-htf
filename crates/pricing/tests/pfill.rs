//! P6 gates — P4 P(Fill).
//!
//! * `pfill_monotone_decreasing_proptest` — P non-increasing in distance,
//!   `P(0) = 1.0` exactly;
//! * `pfill_bounds_proptest` — `P ∈ [0, 1]` for any (incl. hostile) input.
//!
//! Full-depth run: `DTE_PROPTEST_CASES=100000 cargo test -p dte-pricing --test pfill`

use dte_pricing::{p_fill, PFillConfig};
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
