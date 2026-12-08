//! Parser/mapping benchmarks (`docs/budgets.md` gate: the adapter's
//! parse+map budget is ≤ 250 µs per WS message; expected ~µs).
//!
//! Measured on the realistic 30-update BTCUSDT delta fixture
//! (`tests/fixtures/orderbook_delta_30.json`), plus the 50-level snapshot
//! (the Replace slow path) for scale:
//! * `parse_and_map_delta30` — full parse + Live-state mapping (the
//!   steady-state per-message work);
//! * `parse_only_delta30` — decode only (mapping cost isolated);
//! * `parse_and_map_snapshot100` — snapshot Replace through `BookLarge`.

#[global_allocator]
static COUNTING: dte_core::alloc::CountingAllocator = dte_core::alloc::CountingAllocator;

use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};

use dte_bybit::config::BybitConfig;
use dte_bybit::parse::parse_frame;
use dte_bybit::session::Session;
use dte_venue::SymbolId;

fn live_session() -> Session {
    // Session pre-driven to Live with the snapshot fixture, so the bench
    // measures the steady-state delta path.
    let cfg = BybitConfig::new(SymbolId(1), "BTCUSDT", true);
    let mut s = Session::new(&cfg, None);
    let snap = parse_frame(include_str!("../tests/fixtures/orderbook_snapshot.json"))
        .expect("snapshot fixture parses");
    let _ = s.handle_message(snap, 0);
    s
}

fn bench_parse_and_map(c: &mut Criterion) {
    let delta = include_str!("../tests/fixtures/orderbook_delta_30.json");
    let snap = include_str!("../tests/fixtures/orderbook_snapshot.json");

    let mut g = c.benchmark_group("bybit_parse");
    g.throughput(Throughput::Elements(1));

    let mut session = live_session();
    g.bench_function("parse_and_map_delta30", |b| {
        b.iter(|| {
            let pm = parse_frame(delta).expect("fixture parses");
            let (items, _) = session.handle_message(pm, 0);
            black_box(items);
        })
    });

    g.bench_function("parse_only_delta30", |b| {
        b.iter(|| {
            let pm = parse_frame(black_box(delta)).expect("fixture parses");
            black_box(pm);
        })
    });

    let mut session_snap = Session::new(&BybitConfig::new(SymbolId(1), "BTCUSDT", true), None);
    g.bench_function("parse_and_map_snapshot100", |b| {
        b.iter(|| {
            let pm = parse_frame(snap).expect("fixture parses");
            let (items, _) = session_snap.handle_message(pm, 0);
            black_box(items);
        })
    });

    g.finish();
}

criterion_group!(benches, bench_parse_and_map);
criterion_main!(benches);
