//! Parser/mapping benchmark (`docs/budgets.md` gate: the adapter's
//! parse+map budget is ≤ 250 µs per WS message; expected ~µs).
//!
//! Measured on the realistic ~30-level BTC-USDT-SWAP books update fixture
//! (`tests/fixtures/books_update_30.json` — the 100 ms aggregated
//! incremental shape), plus the snapshot Replace path for scale:
//! * `parse_and_map_books_batch` — full parse + Live-state mapping of the
//!   30-level update (the steady-state per-message work);
//! * `parse_only_books_batch` — decode only (mapping cost isolated);
//! * `parse_and_map_books_snapshot` — snapshot Replace through `BookLarge`.

#[global_allocator]
static COUNTING: dte_core::alloc::CountingAllocator = dte_core::alloc::CountingAllocator;

use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};

use dte_okx::config::OkxConfig;
use dte_okx::parse::parse_frame;
use dte_okx::session::Session;
use dte_venue::SymbolId;

fn bench_parse_and_map(c: &mut Criterion) {
    let upd = include_str!("../tests/fixtures/books_update_30.json");
    let snap = include_str!("../tests/fixtures/books_snapshot.json");

    let mut g = c.benchmark_group("okx_parse");
    g.throughput(Throughput::Elements(1));

    // Steady-state: session pre-driven to Live; each iteration re-writes
    // the fixture's seqId/prevSeqId forward so the mapping performs the
    // FULL chained-apply work every time (a static seq would degrade into
    // a counted stale-drop after the first iteration).
    let cfg = OkxConfig::new(SymbolId(1), "BTC-USDT-SWAP");
    let mut session = Session::new(&cfg);
    let snap_pm = parse_frame(snap).expect("snapshot fixture parses");
    let _ = session.handle_message(snap_pm, 0);
    let mut seq_off: u64 = 0;
    g.bench_function("parse_and_map_books_batch", |b| {
        b.iter(|| {
            let mut pm = parse_frame(black_box(upd)).expect("fixture parses");
            seq_off = seq_off.wrapping_add(1);
            if let dte_okx::ParsedMessage::Books(books) = &mut pm {
                books.seq_id = books.seq_id.wrapping_add(seq_off);
                if let Some(prev @ 0..) = books.prev_seq_id.as_mut() {
                    *prev = books.seq_id as i64 - 1;
                }
            }
            let (items, _) = session.handle_message(pm, 0);
            black_box(items);
        })
    });

    g.bench_function("parse_only_books_batch", |b| {
        b.iter(|| {
            let pm = parse_frame(black_box(upd)).expect("fixture parses");
            black_box(pm);
        })
    });

    let mut session_snap = Session::new(&cfg);
    g.bench_function("parse_and_map_books_snapshot", |b| {
        b.iter(|| {
            let pm = parse_frame(black_box(snap)).expect("fixture parses");
            let (items, _) = session_snap.handle_message(pm, 0);
            black_box(items);
        })
    });

    g.finish();
}

criterion_group!(benches, bench_parse_and_map);
criterion_main!(benches);
