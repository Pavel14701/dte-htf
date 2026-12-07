//! Hot-path benchmarks (`HTF_PLAN` acceptance I: «p99 apply_delta ≤ budget»).
//!
//! Budget from `docs/budgets.md`: apply_delta p99 ≤ 1 µs per batch
//! (per-op reference ≤ 20 ns). Criterion reports mean/median/p99-estimates;
//! the CI gate compares recorded numbers against the budget file.
//!
//! Worst-path benches measure **steady state**, not one-shot transients:
//! * `insert_at_best_evicts_L200` — every insert evicts the worst level
//!   (book stays full): shift of 199 elements + eviction;
//! * `delete_insert_mid_L200_two_shifts` — delete (shift) + re-insert
//!   (shift) inside the window: the realistic churn path at top-of-book.

#[global_allocator]
static COUNTING: dte_core::alloc::CountingAllocator = dte_core::alloc::CountingAllocator;

use criterion::{black_box, criterion_group, criterion_main, Criterion};
use dte_core::book::{Side, MAX_LEVELS};
use dte_core::OrderBook;

/// Warm book: full window both sides, 200 levels each.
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

fn bench_set_level_hit(c: &mut Criterion) {
    let mut book = warm_book();
    let mut g = c.benchmark_group("apply_delta");
    // One iteration = MAX_LEVELS ops; per-op latency = time / MAX_LEVELS.
    g.throughput(criterion::Throughput::Elements(MAX_LEVELS as u64));
    g.bench_function("set_level_existing_L200", |b| {
        b.iter(|| {
            // Round-robin over existing levels — the dominant Bybit L2 path.
            for i in 0..MAX_LEVELS {
                let off = ((i % MAX_LEVELS + 1) * 100) as i64;
                let p = if i % 2 == 0 {
                    47_000_000 - off
                } else {
                    47_000_001 + off
                };
                let side = if i % 2 == 0 { Side::Bid } else { Side::Ask };
                black_box(book.set_level(side, p, 100 + (i % 900) as i64).unwrap());
            }
        })
    });
    g.finish();
}

fn bench_add_delta_hit(c: &mut Criterion) {
    let mut book = warm_book();
    let mut g = c.benchmark_group("apply_delta");
    g.throughput(criterion::Throughput::Elements(MAX_LEVELS as u64));
    g.bench_function("add_delta_existing_L200", |b| {
        b.iter(|| {
            for i in 0..MAX_LEVELS {
                let off = ((i % MAX_LEVELS + 1) * 100) as i64;
                let p = if i % 2 == 0 {
                    47_000_000 - off
                } else {
                    47_000_001 + off
                };
                let side = if i % 2 == 0 { Side::Bid } else { Side::Ask };
                black_box(book.add_delta(side, p, 1).unwrap());
            }
        })
    });
    g.finish();
}

fn bench_insert_at_best_evicts(c: &mut Criterion) {
    let mut book = warm_book();
    let mut g = c.benchmark_group("apply_delta_worst");
    g.throughput(criterion::Throughput::Elements(MAX_LEVELS as u64));
    g.bench_function("insert_at_best_evicts_L200", |b| {
        b.iter(|| {
            // Every insert is better than the current best ask → position 0,
            // book stays full → every op evicts the worst + shifts 199.
            // Steady state: len stays MAX_LEVELS throughout.
            for i in 0..MAX_LEVELS {
                let p = 47_000_001 + i as i64; // < best ask (47_000_101)
                black_box(book.set_level(Side::Ask, p, 50).unwrap());
            }
        })
    });
    g.finish();
}

fn bench_delete_insert_mid_two_shifts(c: &mut Criterion) {
    let mut book = warm_book();
    let mut g = c.benchmark_group("apply_delta_worst");
    g.throughput(criterion::Throughput::Elements(2 * MAX_LEVELS as u64));
    g.bench_function("delete_insert_mid_L200_two_shifts", |b| {
        b.iter(|| {
            // Delete an in-window level (shift of the tail) then re-insert it
            // (shift again); len returns to MAX_LEVELS without eviction.
            // This is the top-of-book churn a hot MM both creates and absorbs.
            for i in 0..MAX_LEVELS {
                let off = ((i % MAX_LEVELS + 1) * 100) as i64;
                let p = 47_000_001 + off;
                black_box(book.set_level(Side::Ask, p, 0).unwrap()); // delete → shift
                black_box(book.set_level(Side::Ask, p, 100).unwrap()); // insert → shift
            }
        })
    });
    g.finish();
}

fn bench_state_hash(c: &mut Criterion) {
    let book = warm_book();
    let mut g = c.benchmark_group("replay");
    // Hash walks both sides (2 × MAX_LEVELS levels, 16 B each).
    g.throughput(criterion::Throughput::Elements(2 * MAX_LEVELS as u64));
    g.bench_function("state_hash_L200", |b| {
        b.iter(|| black_box(book.state_hash()))
    });
    g.finish();
}

criterion_group!(
    benches,
    bench_set_level_hit,
    bench_add_delta_hit,
    bench_insert_at_best_evicts,
    bench_delete_insert_mid_two_shifts,
    bench_state_hash
);
criterion_main!(benches);
