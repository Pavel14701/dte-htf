//! Gates — VaR-lite (Этап III.3.3): known-answer percentile and the
//! CVaR ≥ VaR invariant. All answer values are dyadic fractions
//! (k/2ⁿ) so the f64 assertions are exact, not approximate.

use dte_risk::VaRlite;

/// Ten per-interval returns, all exactly representable in f64
/// (dyadic fractions, 1/128 granularity).
const RETURNS: [f64; 10] = [
    0.03125,  // +3.125%
    -0.03125, // -3.125%
    0.0078125, -0.0234375, // -3/128
    0.015625, -0.046875, // worst, -6/128
    0.0234375, -0.015625, 0.0, -0.0078125,
];

fn series(confidence: f64) -> VaRlite {
    let mut v = VaRlite::new(confidence);
    for &r in &RETURNS {
        v.push_return(r);
    }
    v
}

/// Gate: known returns → known VaR percentile (nearest-rank definition:
/// k = ⌈(1−c)·n⌉, VaR = −(k-th smallest return)).
#[test]
fn var_known_answer() {
    let v = series(0.9);
    assert_eq!(v.len(), 10);

    // c = 0.9 → α = 0.1 → k = ⌈1⌉ = 1 → 1st smallest = −0.046875.
    assert_eq!(v.var(), 0.046875);
    // CVaR: only one return ≤ the quantile → equals VaR.
    assert_eq!(v.cvar(), 0.046875);

    // Push order must not matter.
    let mut shuffled = VaRlite::new(0.9);
    for &r in RETURNS.iter().rev() {
        shuffled.push_return(r);
    }
    assert_eq!(shuffled.var(), 0.046875);
    assert_eq!(shuffled.cvar(), v.cvar());

    // c = 0.8 → α = 0.2 → k = ⌈2⌉ = 2 → 2nd smallest = −0.03125.
    let v08 = series(0.8);
    assert_eq!(v08.var(), 0.03125);
    // CVaR: mean of {−0.046875, −0.03125} = −0.0390625 → 0.0390625.
    assert_eq!(v08.cvar(), 0.0390625);

    // c = 0.99 → α = 0.01 → k = ⌈0.1⌉ = 1 → same as c = 0.9 here.
    let v99 = series(0.99);
    assert_eq!(v99.var(), 0.046875);

    // Single return: VaR = |that return| at any valid confidence.
    let mut one = VaRlite::new(0.95);
    one.push_return(-0.015625);
    assert_eq!(one.var(), 0.015625);
    assert_eq!(one.cvar(), 0.015625);

    // A gain-only series has a *negative* VaR at 0.9 (the 10% tail is
    // still a gain): the value documents "no loss threshold reached".
    let mut gains = VaRlite::new(0.9);
    gains.push_return(0.001);
    gains.push_return(0.002);
    gains.push_return(0.003);
    assert_eq!(gains.var(), -0.001);

    // All-zero returns (constant equity): VaR 0, CVaR 0.
    let mut flat = VaRlite::new(0.95);
    for _ in 0..20 {
        flat.push_return(0.0);
    }
    assert_eq!(flat.var(), 0.0);
    assert_eq!(flat.cvar(), 0.0);
}

/// Gate: CVaR ≥ VaR holds for every (series, confidence) probed — the
/// tail mean cannot be above the tail threshold. Deterministic xorshift
/// sweep (no rand dependency, no wall-clock, no HashMap order).
#[test]
fn cvar_always_ge_var() {
    // xorshift64* — deterministic across runs and platforms.
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next_r = move || {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        let z = state.wrapping_mul(0x2545_F491_4F6C_DD1D);
        // f64 in [-1, 1), granularity 2⁻⁵³.
        ((z >> 11) as f64) / (1u64 << 53) as f64 * 2.0 - 1.0
    };

    let confidences = [0.9, 0.95, 0.99];
    for case in 0..200u32 {
        let n = 1 + (case % 400) as usize; // series length 1..=400
        let mut v = VaRlite::new(confidences[(case % 3) as usize]);
        for _ in 0..n {
            v.push_return(next_r());
        }
        let (var, cvar) = (v.var(), v.cvar());
        // 1e-12 covers the f64 rounding of the tail mean: in real
        // arithmetic mean(≤ q) ≤ q exactly, so CVaR ≥ VaR holds up to
        // the last-ulp summation error.
        assert!(
            cvar + 1e-12 >= var,
            "case {case}: CVaR {cvar} < VaR {var} (n={n})"
        );
        assert!(var.is_finite() && cvar.is_finite());
    }
}
