//! Hot-path cost of the risk layer. `check_place` runs per order in the
//! order path (budget: nanoseconds, allocation-free); `kill_switch_stream`
//! runs per watchdog sample (Hz contour); `var_cvar_2k` and
//! `exposure_total_16` are slow-contour/dashboard computations.

use criterion::{black_box, criterion_group, criterion_main, Criterion};
use dte_risk::{check_place, ExposureTracker, KillSwitch, PositionLimits, VaRlite};

fn bench_risk(c: &mut Criterion) {
    let mut g = c.benchmark_group("risk");
    let limits = PositionLimits::default();
    let price = 476_845_000i64; // $47,684.50

    // Order-path gate, passing order (the common case).
    g.bench_function("check_place_pass", |b| {
        b.iter(|| black_box(check_place(5_000, 1_000, price, black_box(&limits), 42)))
    });

    // Order-path gate, rejecting order (position cap exceeded).
    g.bench_function("check_place_reject", |b| {
        b.iter(|| black_box(check_place(19_900, 1_000, price, black_box(&limits), 42)))
    });

    // Streaming kill switch: 1 s sample cadence inside a 30 s window.
    let mut ks = KillSwitch::default();
    g.bench_function("kill_switch_stream", |b| {
        let mut t = 0i64;
        b.iter(|| {
            t += 1_000_000_000;
            black_box(ks.check(
                black_box(999_000),
                black_box(1_000_000),
                black_box(t),
                black_box(2.0),
                black_box(30),
            ))
        })
    });

    // Historical VaR + CVaR over a 2000-return intraday window
    // (deterministic xorshift-mixed returns in ±1%).
    let mut v = VaRlite::new(0.95);
    for i in 0..2000u32 {
        let h = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let r = ((h >> 40) as f64 / 16_777_216.0) * 2.0 - 1.0;
        v.push_return(r / 100.0);
    }
    g.bench_function("var_cvar_2k", |b| {
        b.iter(|| (black_box(v.var()), black_box(v.cvar())))
    });

    // Combined exposure across 16 venues (dashboard refresh).
    let mut t = ExposureTracker::new();
    for i in 0..16 {
        let name = format!("venue-{i:02}");
        t.record_notional(&name, 100_000_000_000 + i as i128, 0);
    }
    g.bench_function("exposure_total_16", |b| {
        b.iter(|| black_box(t.total_exposure()))
    });

    g.finish();
}

criterion_group!(benches, bench_risk);
criterion_main!(benches);
