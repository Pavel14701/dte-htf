//! Feature-extraction hot-path benchmark (PR 5): 100 000 deterministic
//! mixed events (inline book deltas + public trades) through a warm
//! [`FeatureExtractor`]. The measured loop is the live decision path —
//! decode already happened (events arrive as `WireEvent`), so the number
//! isolates extraction: book apply, OFI decay/accumulation, imbalance,
//! trade window, row materialization.

use std::hint::black_box;

use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use dte_alpha::{FeatureConfig, FeatureExtractor};
use dte_core::book::Side;
use dte_core::events::{
    Aggressor, BookDelta, BookUpdate, FixedVec, SnapshotKind, Trade, Ts, UpdateKind,
    MAX_UPDATES_PER_EVENT,
};
use dte_core::fixed::{Price, Qty};
use dte_recfmt::WireEvent;

const MID: i64 = 47_684_500; // raw price units (1e-4)
const TICK: i64 = 100; // 0.01 in raw units
const STREAM_LEN: u64 = 100_000;

/// xorshift64\* — deterministic bench stream (no `rand`).
struct Xorshift(u64);

impl Xorshift {
    fn new(seed: u64) -> Xorshift {
        Xorshift(if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        })
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
}

fn ts(ms: i64) -> Ts {
    Ts {
        exchange_ms: ms,
        push_ms: ms,
        local_ns: 0,
    }
}

fn build_stream() -> Vec<WireEvent> {
    let mut rng = Xorshift::new(20_261_208);
    let mut events = Vec::with_capacity(STREAM_LEN as usize);
    let mut seq = 1u64;
    let mut mid = MID;
    let mut t = 1_796_600_000_000i64;
    for i in 0..STREAM_LEN {
        if i % 50 == 49 {
            // Public trade at the current mid (aggressor alternating).
            events.push(WireEvent::Trade(Trade {
                ts: ts(t),
                trade_id: i,
                price: Price::from_raw(mid).expect("bench price > 0"),
                qty: Qty::from_raw(1 + (rng.next() % 100) as i64).expect("bench qty fits"),
                aggressor: if i % 100 == 49 {
                    Some(Aggressor::Buy)
                } else {
                    Some(Aggressor::Sell)
                },
            }));
        } else {
            // Random-walk the mid, quote fresh best levels both sides with
            // walked quantities, touch one deeper level per event.
            let walk = (rng.next() % 5) as i64 - 2;
            mid = (mid + walk * TICK).clamp(MID - 50 * TICK, MID + 50 * TICK);
            let mut updates: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
            let qb = 100 + (rng.next() % 900) as i64;
            let qa = 100 + (rng.next() % 900) as i64;
            assert!(updates.push(BookUpdate {
                side: Side::Bid,
                price: Price::from_raw(mid - TICK).expect("bench price > 0"),
                kind: UpdateKind::Set(Qty::from_raw(qb).expect("qty fits")),
            }));
            assert!(updates.push(BookUpdate {
                side: Side::Ask,
                price: Price::from_raw(mid + TICK).expect("bench price > 0"),
                kind: UpdateKind::Set(Qty::from_raw(qa).expect("qty fits")),
            }));
            let deeper = 1 + (rng.next() % 5) as i64;
            assert!(updates.push(BookUpdate {
                side: if rng.next() % 2 == 0 {
                    Side::Bid
                } else {
                    Side::Ask
                },
                price: Price::from_raw(mid + (TICK * (1 + deeper))).expect("bench price > 0"),
                kind: UpdateKind::Set(
                    Qty::from_raw(50 + (rng.next() % 400) as i64).expect("qty fits")
                ),
            }));
            events.push(WireEvent::Book(BookDelta {
                ts: ts(t),
                seq,
                cross_seq: seq,
                snapshot: SnapshotKind::None,
                updates,
            }));
            seq += 1;
        }
        t += 2; // 2 ms per event — OFI windows see real decay
    }
    events
}

fn bench_features_stream_100k(g: &mut Criterion) {
    let events = build_stream();
    let cfg = FeatureConfig::default();
    let mut group = g.benchmark_group("features");
    group.throughput(Throughput::Elements(STREAM_LEN));
    group.bench_function("features_stream_100k", |b| {
        // Warm extractor: steady-state per-event cost (the live decision
        // path never starts from an empty book either).
        let mut ex = FeatureExtractor::new();
        let mut out = Vec::with_capacity(1);
        b.iter(|| {
            for ev in black_box(&events) {
                ex.on_event_into(black_box(ev), &cfg, &mut out);
            }
            black_box((ex.rows_emitted(), ex.apply_errors()));
        })
    });
    group.finish();
}

criterion_group!(benches, bench_features_stream_100k);
criterion_main!(benches);
