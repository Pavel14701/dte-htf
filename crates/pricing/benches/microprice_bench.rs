//! Hot-path benchmark (PR 10): `compute_microprice` on a full 200-level
//! book — the per-book-event pricing cost a live MM pays on top of feature
//! extraction. `microprice_compute` is the pinned gate (default config,
//! 5 levels); `microprice_compute_full_depth` measures the worst case
//! where the config consumes the whole tracked window.

use criterion::{black_box, criterion_group, criterion_main, Criterion};
use dte_core::book::{Side, MAX_LEVELS};
use dte_core::OrderBook;
use dte_pricing::{compute_microprice, MicropriceConfig};

/// Warm book: full window both sides, 200 levels each (same shape as the
/// `dte-core` book bench).
fn warm_book() -> OrderBook {
    let mut b = OrderBook::new();
    for i in 0..MAX_LEVELS {
        let off = ((i + 1) * 100) as i64;
        b.set_level(Side::Bid, 47_000_000 - off, 100 + i as i64)
            .unwrap();
        b.set_level(Side::Ask, 47_000_001 + off, 100 + i as i64)
            .unwrap();
    }
    b
}

fn bench_microprice(c: &mut Criterion) {
    let book = warm_book();
    let mut g = c.benchmark_group("microprice");

    g.bench_function("microprice_compute", |b| {
        // Pinned gate: default config (5 decayed levels) on a 200-level book.
        let cfg = MicropriceConfig::default();
        b.iter(|| black_box(compute_microprice(black_box(&book), &cfg)))
    });

    g.bench_function("microprice_compute_full_depth", |b| {
        // Worst case: all 200 levels of each side enter the weighted mean.
        let cfg = MicropriceConfig {
            levels: MAX_LEVELS,
            decay: 0.05,
        };
        b.iter(|| black_box(compute_microprice(black_box(&book), &cfg)))
    });

    g.finish();
}

criterion_group!(benches, bench_microprice);
criterion_main!(benches);
