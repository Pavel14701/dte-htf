//! `sim_replay_thousand` — 1000 synthetic events through the full
//! simulator loop (builder → engine → report) with a trivial quoting
//! strategy.
//!
//! Measures the honest end-to-end cost per event: book apply + queue
//! hooks + DelayedActionQueue materialization + strategy `dyn` dispatch +
//! economics + equity sampling. The counting allocator is installed for
//! parity with the other workspace benches (alloc gates themselves live in
//! `dte-core/tests/zero_alloc.rs`; the backtester is an offline tool and
//! is allowed to allocate).

#[global_allocator]
static COUNTING: dte_core::alloc::CountingAllocator = dte_core::alloc::CountingAllocator;

use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use dte_core::book::Side;
use dte_core::events::{Aggressor, SnapshotKind};

use dte_backtester::{
    run_synthetic, set_update, Action, EventCtx, SimConfig, Strategy, SyntheticScenario,
};

/// Events per run (the bench name's contract).
const EVENTS: usize = 1000;

/// xorshift64* — same PRNG convention as the workspace determinism
/// harnesses (integer-only, portable).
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

/// Deterministic 1000-event mixed stream: book churn around 5000.0
/// (absolute sets + zero-deletes on both sides, side-disciplined so the
/// book stays well-formed), alternating prints into the best quotes,
/// occasional funding samples.
fn build_thousand() -> SyntheticScenario {
    let mut rng = Xorshift(0xD7E_0001);
    let mut s = SyntheticScenario::with_capacity(EVENTS);
    let t0 = 1_796_600_000_000_000_000i64;
    let ms = 1_000_000i64;
    let mid = 50_000_000i64;
    let tick = 100i64;
    let mut seq = 1u64;
    // Seed a two-sided book: 5 levels per side.
    s.push_book(
        t0,
        seq,
        SnapshotKind::None,
        (1..=5i64)
            .flat_map(|k| {
                [
                    set_update(Side::Bid, mid - k * tick, 200 - k * 10),
                    set_update(Side::Ask, mid + k * tick, 200 - k * 10),
                ]
            })
            .collect(),
    );
    seq += 1;
    for i in 0..(EVENTS - 1) as i64 {
        let ts = t0 + (i + 1) * ms;
        match rng.below(10) {
            0 => {
                s.push_funding(ts, seq, 50_000 + rng.below(100_000) as i64);
            }
            1 | 2 => {
                // Print into the current best quote (alternate aggressor).
                let (price, agg) = if i % 2 == 0 {
                    (mid + tick, Aggressor::Buy)
                } else {
                    (mid - tick, Aggressor::Sell)
                };
                s.push_trade(ts, seq, price, 10 + rng.below(200) as i64, Some(agg));
            }
            _ => {
                // Book churn: 1-4 updates, side-disciplined (bids strictly
                // below the ask ladder, asks strictly above the bid ladder
                // — a well-formed feed never crosses, invariant W1).
                let mut updates = Vec::new();
                let n = 1 + rng.below(4) as usize;
                for _ in 0..n {
                    let bid_side = rng.below(2) == 0;
                    let side = if bid_side { Side::Bid } else { Side::Ask };
                    let offset = tick * (1 + rng.below(5) as i64);
                    let price = if bid_side { mid - offset } else { mid + offset };
                    match rng.below(8) {
                        0 => updates.push(set_update(side, price, 0)), // delete
                        _ => updates.push(set_update(side, price, 10 + rng.below(300) as i64)),
                    }
                }
                s.push_book(ts, seq, SnapshotKind::None, updates);
            }
        }
        seq += 1;
    }
    s
}

/// Trivial quoting strategy: requote both sides one tick around the mid on
/// every book event (cancel-all + two post-only places); ignore other
/// events. Deliberately dumb — the bench measures the engine, not alpha.
struct TrivialQuoter;

const TICK: i64 = 100;

impl Strategy for TrivialQuoter {
    fn on_event(&mut self, ctx: &EventCtx<'_>) -> Vec<Action> {
        let dte_backtester::SimEvent::Book { .. } = ctx.event else {
            return Vec::new();
        };
        let Some(mid_x2) = ctx.book.mid_x2_raw() else {
            return Vec::new();
        };
        let mid = mid_x2 / 2;
        if mid <= TICK * 2 {
            return Vec::new();
        }
        vec![
            Action::CancelAll,
            Action::PlaceLimit {
                side: Side::Bid,
                price_raw: mid - TICK,
                qty_raw: 1_000,
                post_only: true,
            },
            Action::PlaceLimit {
                side: Side::Ask,
                price_raw: mid + TICK,
                qty_raw: 1_000,
                post_only: true,
            },
        ]
    }
}

fn bench(c: &mut Criterion) {
    let scenario = build_thousand();
    assert_eq!(scenario.len(), EVENTS);
    let mut group = c.benchmark_group("backtester");
    group.throughput(Throughput::Elements(EVENTS as u64));
    group.bench_function("sim_replay_thousand", |b| {
        b.iter(|| {
            let mut strat = TrivialQuoter;
            let report =
                run_synthetic(scenario.clone(), &mut strat, &SimConfig::default()).expect("run");
            black_box(report.fills_digest());
        })
    });
    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
