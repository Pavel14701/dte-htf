//! `strategy_on_event` — one Book event through the full strategy
//! pipeline: feature extraction (OFI/imbalance/trade-rate state) → Ridge
//! predict → S1 regime decision → quote construction (microprice + fair
//! fusion + GLFT + adverse multiplier) → order management.
//!
//! The driver mirrors the simulator's receiver semantics (Replace-style
//! snapshot clear, `Set` absolute) while holding the position constant
//! inside the quoting band, so every iteration exercises the two-sided
//! quoting path end to end. The counting allocator is installed for
//! parity with the other workspace benches (alloc gates themselves live
//! in `dte-core/tests/zero_alloc.rs`; an offline strategy may allocate).

#[global_allocator]
static COUNTING: dte_core::alloc::CountingAllocator = dte_core::alloc::CountingAllocator;

use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use dte_alpha::features::FeatureConfig;
use dte_alpha::lin::{ModelKind, RidgeModel};
use dte_backtester::{EventCtx, SimEvent, Strategy};
use dte_core::book::Side;
use dte_core::events::{Aggressor, SnapshotKind};
use dte_core::events::{BookUpdate, UpdateKind};
use dte_core::fixed::{Price, Qty, Tick};
use dte_strategy::{apply_book_to, SignalStrategy, StrategyConfig};

/// Events per run (the bench name's contract).
const EVENTS: usize = 1000;

/// Base sim time: epoch ns (matches the workspace synthetic base).
const T0_NS: i64 = 1_796_600_000_000_000_000;
/// One ms in ns — the event cadence.
const MS_NS: i64 = 1_000_000;
/// Book center (raw price, 5000.0) and the ladder tick.
const MID_RAW: i64 = 50_000_000;
const TICK_RAW: i64 = 100;

/// xorshift64* — same PRNG convention as the workspace benches
/// (integer-only, portable, deterministic).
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
        self.next() % n
    }
}

fn set_update(side: Side, price_raw: i64, qty_raw: i64) -> BookUpdate {
    BookUpdate {
        side,
        price: Price::from_raw(price_raw).expect("valid price"),
        kind: UpdateKind::Set(Qty::from_raw(qty_raw).expect("valid qty")),
    }
}

/// Deterministic 1000-event stream: book churn (1–3 level updates per
/// event, side-disciplined around the ladder) plus alternating prints —
/// imbalanced depth makes the model signal cross the direction threshold
/// regularly, so QuoteBid / QuoteAsk / QuoteBoth / Shield all occur.
fn build_stream() -> Vec<SimEvent> {
    let mut rng = Xorshift(0xD7E_0004);
    let mut events = Vec::with_capacity(EVENTS);
    let mut seq = 1u64;
    events.push(SimEvent::Book {
        ts_local_ns: T0_NS,
        seq,
        snapshot: SnapshotKind::None,
        updates: (1..=5i64)
            .flat_map(|k| {
                [
                    set_update(Side::Bid, MID_RAW - k * TICK_RAW, 200 - k * 10),
                    set_update(Side::Ask, MID_RAW + k * TICK_RAW, 200 - k * 10),
                ]
            })
            .collect(),
    });
    for i in 0..(EVENTS - 1) as i64 {
        let ts = T0_NS + (i + 1) * MS_NS;
        seq += 1;
        if rng.below(10) == 0 {
            // Print into a best quote (drives trade-rate + fill paths).
            let (price, agg) = if i % 2 == 0 {
                (MID_RAW + TICK_RAW, Aggressor::Buy)
            } else {
                (MID_RAW - TICK_RAW, Aggressor::Sell)
            };
            events.push(SimEvent::Trade {
                ts_local_ns: ts,
                seq,
                price: Price::from_raw(price).expect("valid price"),
                qty: Qty::from_raw(10 + rng.below(200) as i64).expect("valid qty"),
                aggressor: Some(agg),
            });
        } else {
            // Book churn: skew the top-level ratio over time (imbalance
            // swings ±) with occasional deletes.
            let skew = ((i / 40) % 2 == 0) as i64;
            let bid_qty = 100 + skew * 150 + rng.below(50) as i64;
            let ask_qty = 100 + (1 - skew) * 150 + rng.below(50) as i64;
            let mut updates = vec![
                set_update(Side::Bid, MID_RAW - TICK_RAW, bid_qty),
                set_update(Side::Ask, MID_RAW + TICK_RAW, ask_qty),
            ];
            if rng.below(6) == 0 {
                let level = 2 + rng.below(3) as i64;
                updates.push(set_update(Side::Bid, MID_RAW - level * TICK_RAW, 0));
                updates.push(set_update(Side::Ask, MID_RAW + level * TICK_RAW, 40));
            }
            events.push(SimEvent::Book {
                ts_local_ns: ts,
                seq,
                snapshot: SnapshotKind::None,
                updates,
            });
        }
    }
    events
}

/// A hand-set 8-feature Ridge model with trained-like standardization and
/// non-trivial weights on the imbalance/OFI columns — inference cost is
/// identical to a calibrated model; calibration owns the real numbers.
fn bench_model() -> RidgeModel {
    RidgeModel {
        weights: vec![
            3.2e-5, 1.1e-5, -4.0e-6, 1.5e-6, 8.0e-5, 2.2e-5, -1.3e-7, 2.0e-6,
        ],
        intercept: 1.2e-5,
        col_mean: vec![0.4, 0.9, 4.0, 16.0, 0.02, 0.03, 2.5, 1.05],
        col_std: vec![1.1, 1.6, 3.9, 9.4, 0.35, 0.28, 2.2, 0.55],
        kind: ModelKind::Ridge,
    }
}

fn bench(c: &mut Criterion) {
    let events = build_stream();
    // Explicit feature config of the bench ladder (round-2 C2): the
    // stream books use `TICK_RAW` spacing — the instrument tick is
    // stated, never a placeholder default.
    let features = FeatureConfig {
        tick: Tick::from_raw(TICK_RAW).expect("bench tick is valid"),
        ..FeatureConfig::default()
    };
    let mut group = c.benchmark_group("strategy");
    group.throughput(Throughput::Elements(EVENTS as u64));
    group.bench_function("strategy_on_event", |b| {
        b.iter(|| {
            let mut strat =
                SignalStrategy::new(StrategyConfig::default(), bench_model(), features.clone());
            let mut book = dte_core::OrderBook::new();
            // Constant mid-band inventory keeps the two-sided quoting
            // path (QuoteBoth / Shield) hot for every iteration.
            let position_raw: i64 = 6_000;
            let open_orders: [dte_backtester::OpenOrderView; 0] = [];
            let mut next_id: u64 = 1;
            for ev in &events {
                if let SimEvent::Book {
                    snapshot, updates, ..
                } = ev
                {
                    apply_book_to(&mut book, *snapshot, updates);
                }
                let ctx = EventCtx {
                    event: ev,
                    book: &book,
                    position_raw,
                    open_orders: &open_orders,
                    sim_time_ns: ev.ts_local_ns(),
                    next_order_id: next_id,
                };
                let actions = strat.on_event(&ctx);
                next_id = next_id.wrapping_add(actions.len() as u64);
                black_box(actions);
            }
        })
    });
    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
