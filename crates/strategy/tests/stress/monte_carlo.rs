//! S.3 Monte Carlo over the flash-crash family — CVaR₅ and P(ruin).
//!
//! Randomized per draw (fixed seed policy — draw `i` uses
//! `MC_BASE_SEED ^ i·φ`, one xorshift stream per draw, documented order):
//! crash depth (adverse bias), recovery fraction (post-crash
//! dislocation), sweep fill fraction (`P(fill)` decay), simulator
//! latency median (100 µs … 1 ms) and jitter seed.
//!
//! Fee tier stays VIP0 (fixed by decision 2026-12-11); the position cap
//! and sizing stay at the prod point — only simulator-side parameters
//! scatter.
//!
//! Execution policy: **default-but-fast** — the plain `cargo test` run
//! draws N=200 (sub-second); `DTE_STRESS_MC_N=1000 cargo test …` scales
//! the same seeded stream up (the reported CVaR₅ in
//! `docs/stress_scenarios.md` is from N=1000). Ruin proxy: the drawdown
//! kill firing on the 1 000 $ session anchor (kill = stop-out).

use dte_backtester::scenarios::{CrashParams, MC_BASE_SEED, STRESS_LEVEL_QTY};
use dte_backtester::{SimConfig, SyntheticScenario};

use crate::harness::run_scenario;

/// Default draw count for the fast in-tree run.
const DEFAULT_N: usize = 200;
/// Hard cap on the env override (runtime guard).
const MAX_N: usize = 5000;

/// xorshift64* — workspace PRNG convention (deterministic streams).
struct Xorshift(u64);

impl Xorshift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next() % n
        }
    }
}

/// One MC draw: seeded scenario severity + simulator parameters.
struct Draw {
    pnl_usdt: f64,
    max_dd_pct: f64,
    kill: bool,
    flatten: bool,
    fills: usize,
}

fn run_draw(index: usize) -> Draw {
    let seed = MC_BASE_SEED ^ (index as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut rng = Xorshift(seed);
    // Documented draw order: depth → recovery → fill fraction → latency
    // median → latency seed.
    let depth_raw = 30_000_000 + (rng.below(40_000) * 1_000) as i64; // −30 % … −70 %
    let recovery_frac = rng.below(71) as f64 / 100.0; // 0 … 0.7
    let fill_frac = 0.2 + rng.below(131) as f64 / 100.0; // 0.2 … 1.5
    let latency_fixed = 100_000 + rng.below(900) * 1_000; // 100 µs … 1 ms
    let latency_seed = rng.next() | 1;

    let params = CrashParams {
        depth_raw,
        recovery_frac,
        fill_frac,
        level_qty: STRESS_LEVEL_QTY,
        steps: 8,
    };
    let sim_cfg = SimConfig {
        latency_ns_fixed: latency_fixed,
        latency_seed,
        return_interval_ms: 10,
        ..SimConfig::default()
    };
    let scenario = SyntheticScenario::flash_crash_family(&params, seed);
    let (report, m, kill) = run_scenario(scenario, &sim_cfg, Vec::new());
    Draw {
        pnl_usdt: m.pnl_usdt,
        max_dd_pct: m.max_dd_pct,
        kill: kill.fired,
        flatten: m.flatten_at_book_event.is_some(),
        fills: report.fills.len(),
    }
}

/// CVaR₅: the mean of the worst 5 % of PnL outcomes (nearest-rank tail:
/// `k = max(1, ⌈0.05·N⌉)` smallest draws, ties included — the same
/// expected-shortfall convention as `dte-risk::VaRlite`).
fn cvar5(sorted_ascending: &[f64]) -> f64 {
    let n = sorted_ascending.len();
    assert!(n > 0, "CVaR over an empty distribution");
    let k = (((5 * n) as f64 / 100.0).ceil() as usize).clamp(1, n);
    sorted_ascending[..k].iter().sum::<f64>() / k as f64
}

#[test]
fn monte_carlo_flash_crash_cvar() {
    let n = std::env::var("DTE_STRESS_MC_N")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .map_or(DEFAULT_N, |v| v.clamp(10, MAX_N));

    let mut draws = Vec::with_capacity(n);
    for i in 0..n {
        draws.push(run_draw(i));
    }

    let mut pnls: Vec<f64> = draws.iter().map(|d| d.pnl_usdt).collect();
    pnls.sort_by(|a, b| a.total_cmp(b));
    let mean = pnls.iter().sum::<f64>() / n as f64;
    let worst = pnls[0];
    let best = pnls[n - 1];
    let median = pnls[n / 2];
    let tail = cvar5(&pnls);
    let kills = draws.iter().filter(|d| d.kill).count();
    let flattens = draws.iter().filter(|d| d.flatten).count();
    let p_ruin = kills as f64 / n as f64;
    let mean_fills = draws.iter().map(|d| d.fills).sum::<usize>() as f64 / n as f64;
    let dd_mean = draws.iter().map(|d| d.max_dd_pct).sum::<f64>() / n as f64;
    let dd_max = draws.iter().map(|d| d.max_dd_pct).fold(0.0_f64, f64::max);

    println!("=== S.3 Monte Carlo: flash-crash family (N={n}) ===");
    println!("PnL $: mean={mean:+.2} median={median:+.2} min={worst:+.2} max={best:+.2}");
    println!("max DD %: mean={dd_mean:.2} max={dd_max:.2}");
    println!("CVaR5 (mean of worst 5%): {tail:+.2}$");
    println!(
        "P(ruin) = P(kill fired | draw) = {p_ruin:.3} ({kills}/{n}); P(Flatten) = {:.3} ({flattens}/{n})",
        flattens as f64 / n as f64
    );
    println!("mean fills/draw = {mean_fills:.1}");

    // Mechanical gates (the honest numbers are reported above):
    // 1. The worst-tail expectation is a LOSS — the crash family at the
    //    prod point with VIP0 fees has a negative tail. A positive CVaR₅
    //    here would mean the scenario/harness no longer represents a
    //    crash (silent-pass guard).
    assert!(
        tail < 0.0,
        "CVaR5 = {tail:+.2}$ must be negative for the crash family"
    );
    // 2. The kill fires somewhere in the family (S.4 MC coverage) — if it
    //    never fires, thresholds are too loose vs the scatter (FINDING).
    assert!(
        kills > 0,
        "S.3/S.4 FINDING: kill switch never fired in {n} MC draws — \
         drawdown thresholds too loose vs simulator-parameter scatter"
    );
    // 3. Determinism: re-running one draw reproduces it bit-for-bit.
    let replay = run_draw(0);
    assert_eq!(
        replay.pnl_usdt, draws[0].pnl_usdt,
        "MC draw 0 not reproducible"
    );
    assert_eq!(replay.kill, draws[0].kill);
}
