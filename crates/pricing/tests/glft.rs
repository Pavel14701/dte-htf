//! P6 gates — P3 GLFT quotes.
//!
//! * `glft_monotone_in_position_proptest` — both half-distances from fair
//!   grow with |position| (and the skew keeps the long/short direction);
//! * `glft_monotone_in_gamma` — higher γ ⇒ wider spread.
//!
//! Full-depth run: `DTE_PROPTEST_CASES=100000 cargo test -p dte-pricing --test glft`

use dte_pricing::{glft_quotes, GlftConfig};
use proptest::prelude::*;

fn cases() -> u32 {
    std::env::var("DTE_PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(256)
}

/// Quotes with the distances from fair, in whole raw units.
fn distances(fair: i64, pos: i64, sigma: f64, cfg: &GlftConfig) -> (i64, i64) {
    let q = glft_quotes(fair, pos, sigma, cfg);
    (fair - q.bid_raw, q.ask_raw - fair)
}

proptest! {
    #![proptest_config(proptest::test_runner::Config {
        cases: cases(),
        max_shrink_iters: 10_000,
        ..proptest::test_runner::Config::default()
    })]

    /// P6 gate: δ grows with |position| on BOTH sides (strictly, given the
    /// generated γ·σ² > 0 and widths above the rounding floor), plus the
    /// strict straddle `bid < fair < ask` and the inventory-skew direction.
    #[test]
    fn glft_monotone_in_position_proptest(
        fair in 10_000i64..1_000_000_000,
        gamma in 1.0f64..1000.0,
        sigma2 in 0.001f64..1.0,
        lambda in 0.1f64..100.0,
        q_max in 1i64..100_000,
        pa in -200_000i64..200_000,
        pb in -200_000i64..200_000,
    ) {
        let cfg = GlftConfig {
            gamma,
            sigma_ewma_ms: 0.0,
            q_max_raw: q_max,
            fill_intensity: lambda,
        };
        // straddle holds at every position (incl. beyond the cap)
        for pos in [pa, pb, 0] {
            let q = glft_quotes(fair, pos, sigma2, &cfg);
            prop_assert!(q.bid_raw < fair, "bid {} ≥ fair {fair} at pos {pos}", q.bid_raw);
            prop_assert!(q.ask_raw > fair, "ask {} ≤ fair {fair} at pos {pos}", q.ask_raw);
        }
        // monotone in |position| within a sign branch (the half-distances
        // are skew-shifted per side, so opposite signs at equal |p| are
        // not comparable — that case is covered by the direction check
        // below): sort the two draws by |p|, distances grow.
        let (p_lo, p_hi) = if pa.abs() <= pb.abs() { (pa, pb) } else { (pb, pa) };
        let same_branch =
            p_lo == 0 || p_hi == 0 || (p_lo > 0) == (p_hi > 0);
        if same_branch {
            let (d_bid_lo, d_ask_lo) = distances(fair, p_lo, sigma2, &cfg);
            let (d_bid_hi, d_ask_hi) = distances(fair, p_hi, sigma2, &cfg);
            prop_assert!(
                d_bid_lo <= d_bid_hi && d_ask_lo <= d_ask_hi,
                "distances not monotone in |position|: \
                 bid {d_bid_lo}→{d_bid_hi}, ask {d_ask_lo}→{d_ask_hi} \
                 (|p| {}→{}, γ={gamma}, σ²={sigma2})",
                p_lo.abs(),
                p_hi.abs()
            );
        }
        // inventory-skew direction: long ⇒ bid pushed farther than ask,
        // short ⇒ mirror (skew = γ·σ² > 0 by the strategy ranges)
        if pa == pb {
            return Ok(());
        }
        let (d_bid, d_ask) = distances(fair, pa, sigma2, &cfg);
        if pa > 0 {
            prop_assert!(d_bid >= d_ask, "long position must push bid farther (p={pa})");
        } else if pa < 0 {
            prop_assert!(d_ask >= d_bid, "short position must push ask farther (p={pa})");
        }
    }
}

/// Higher γ ⇒ wider spread (P6: «δ растёт … с risk aversion»), fixed
/// σ²/λ/position; the intensity term is γ-independent in v0 so the
/// monotonicity is exact.
#[test]
fn glft_monotone_in_gamma() {
    let cfg_base = GlftConfig {
        gamma: 1.0,
        sigma_ewma_ms: 0.0,
        q_max_raw: 20_000,
        fill_intensity: 1.0,
    };
    let fair = 47_000_000i64;
    let sigma2 = 1.0f64; // skew = γ directly; widths exceed the rounding floor from γ ≥ 1
    let gammas = [0.001f64, 0.01, 0.1, 1.0, 10.0, 100.0, 1000.0];
    for pos in [0i64, 10_000, -10_000] {
        let mut prev = (0i64, 0i64);
        for (i, &g) in gammas.iter().enumerate() {
            let cfg = GlftConfig {
                gamma: g,
                ..cfg_base
            };
            let d = distances(fair, pos, sigma2, &cfg);
            assert!(
                d.0 >= prev.0 && d.1 >= prev.1,
                "gamma {} (pos {pos}): distances {d:?} not ≥ previous {prev:?}",
                gammas[i]
            );
            if i > 0 && g >= 1.0 {
                // skew term (γ·σ² ≥ 1 raw) dominates the rounding floor
                assert!(
                    d.0 > prev.0 && d.1 > prev.1,
                    "gamma {g}: expected strict growth over {prev:?}, got {d:?}"
                );
            }
            prev = d;
        }
    }
    // the skew direction survives the gamma sweep: long ⇒ bid farther
    let cfg = GlftConfig {
        gamma: 100.0,
        ..cfg_base
    };
    let long = distances(fair, 10_000, sigma2, &cfg);
    let short = distances(fair, -10_000, sigma2, &cfg);
    assert!(long.0 > long.1);
    assert!(short.1 > short.0);
}
