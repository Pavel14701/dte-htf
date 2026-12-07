//! Replay hot-path benchmarks (gate 17, replay side).
//!
//! Budgets (`docs/budgets.md`, replay side of the zero-loss pipeline):
//! * `replay_inline_event` — decode one packed inline `Book` event + apply
//!   it to a warm book. Budget: mean ≤ 500 ns/event.
//! * `replay_replace_snapshot` — decode a packed 400-update `Replace`
//!   `BookLarge` + clear + apply all 400 updates. Budget: mean ≤ 25 µs.
//!
//! The measured loop is decode → apply only; cross/structural checks are
//! a validation-time concern, not the hot-path budget. The counting
//! allocator is installed for parity with the other workspace benches
//! (alloc gates themselves live in `tests/zero_alloc.rs`).

#[global_allocator]
static COUNTING: dte_core::alloc::CountingAllocator = dte_core::alloc::CountingAllocator;

use std::hint::black_box;

use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use dte_core::book::Side;
use dte_core::events::{
    BookBatch, BookDelta, BookUpdate, FixedVec, SnapshotKind, Ts, UpdateKind, MAX_UPDATES_PER_EVENT,
};
use dte_core::fixed::{Price, Qty};
use dte_core::OrderBook;
use dte_recfmt::{decode_event, encode_event, event_encoded_len, WireEvent};
use dte_replay::{apply_wire_event, ApplySummary};

const MID: i64 = 47_684_500;

fn ts(ms: i64) -> Ts {
    Ts {
        exchange_ms: 1_796_600_000_000 + ms,
        push_ms: 1_796_600_000_000 + ms,
        local_ns: 0,
    }
}

fn set(side: Side, price_raw: i64, qty_raw: i64) -> BookUpdate {
    BookUpdate {
        side,
        price: Price::from_raw(price_raw).expect("bench price > 0"),
        kind: UpdateKind::Set(Qty::from_raw(qty_raw).expect("bench qty >= 0")),
    }
}

fn pack(ev: &WireEvent) -> Vec<u8> {
    let mut buf = vec![0u8; event_encoded_len(ev)];
    let n = encode_event(ev, &mut buf).expect("encode into sized buffer");
    assert_eq!(n, buf.len());
    buf
}

/// Inline delta touching four tracked levels of the warm book.
fn inline_event() -> WireEvent {
    let mut updates: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
    assert!(updates.push(set(Side::Bid, MID - 100, 42)));
    assert!(updates.push(set(Side::Ask, MID + 100, 43)));
    assert!(updates.push(set(Side::Bid, MID - 200, 44)));
    assert!(updates.push(set(Side::Ask, MID + 200, 45)));
    WireEvent::Book(BookDelta {
        ts: ts(1),
        seq: 1,
        cross_seq: 1,
        snapshot: SnapshotKind::None,
        updates,
    })
}

/// 400-update full-state Replace snapshot (200 levels per side), the
/// real-venue snapshot shape (design D4).
fn replace_snapshot() -> WireEvent {
    let mut updates = Vec::with_capacity(400);
    for i in 0..200 {
        let qty = 1 + (i as i64 % 500);
        updates.push(set(Side::Ask, MID + 1 + i as i64 * 64, qty));
        updates.push(set(Side::Bid, MID - 1 - i as i64 * 64, qty));
    }
    WireEvent::BookLarge(Box::new(BookBatch {
        ts: ts(2),
        seq: 2,
        cross_seq: 2,
        snapshot: SnapshotKind::Replace,
        updates: updates.into_boxed_slice(),
    }))
}

fn bench_replay_inline_event(c: &mut Criterion) {
    let buf = pack(&inline_event());
    let mut book = warm_book();
    let mut summary = ApplySummary::default();
    let mut g = c.benchmark_group("replay");
    g.throughput(Throughput::Elements(1));
    g.bench_function("replay_inline_event", |b| {
        b.iter(|| {
            let (ev, consumed) = decode_event(black_box(&buf)).expect("valid packed event");
            black_box(consumed);
            let applied = apply_wire_event(black_box(&mut book), &ev, &mut summary);
            black_box((applied, summary.applied));
        })
    });
    g.finish();
}

fn bench_replay_replace_snapshot(c: &mut Criterion) {
    let buf = pack(&replace_snapshot());
    let mut book = OrderBook::new();
    let mut summary = ApplySummary::default();
    let mut g = c.benchmark_group("replay");
    g.throughput(Throughput::Elements(400));
    g.bench_function("replay_replace_snapshot", |b| {
        b.iter(|| {
            let (ev, consumed) = decode_event(black_box(&buf)).expect("valid packed snapshot");
            black_box(consumed);
            let applied = apply_wire_event(black_box(&mut book), &ev, &mut summary);
            black_box((applied, summary.applied));
        })
    });
    g.finish();
}

/// Full tracked window on both sides — inline updates land on existing
/// levels (the dominant L2 path).
fn warm_book() -> OrderBook {
    let mut b = OrderBook::new();
    for i in 0..dte_core::book::MAX_LEVELS {
        let off = ((i + 1) * 100) as i64;
        b.set_level(Side::Bid, MID - off, 100 + i as i64).unwrap();
        b.set_level(Side::Ask, MID + off, 100 + i as i64).unwrap();
    }
    b
}

criterion_group!(
    benches,
    bench_replay_inline_event,
    bench_replay_replace_snapshot
);
criterion_main!(benches);
