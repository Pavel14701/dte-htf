//! `order_ledger` — per-event cost of the OMS ledger at realistic depth.
//!
//! Three probes:
//! * `place_ack_partial_fill_cycle` — one full order lifecycle (place →
//!   ack → partial → complete) including `clOrdId` indexing; the ledger
//!   is rebuilt whenever it grows past a cap so insert stays O(log n)
//!   and the measurement does not turn into a memory benchmark;
//! * `open_orders_scan_1000` — the cancel-all gate read
//!   («cancel-all ≠ 0, пока не подтверждено») over 1000 open orders
//!   (O(1) incremental counter, R2.1 — kept next to the scan for
//!   comparison);
//! * `reconcile_1000_vs_901` — venue snapshot diff keyed by echoed
//!   `clOrdId` (R2.3) with one missing-venue and one missing-local row.
//!
//! The ledger is an offline/order-path structure (it allocates — Strings,
//! Vecs — by design); no zero-alloc gate applies here, the numbers just
//! have to stay comfortably under the event budget of the runner.

use criterion::{black_box, criterion_group, criterion_main, Criterion};
use dte_core::book::Side;
use dte_oms::{reconcile, Order, OrderLedger, VenueOrderReport};

/// xorshift64* — workspace PRNG convention (integer-only, portable).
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

/// A ledger holding `n` open (acked, unfilled) orders.
fn seeded(seed: u64, n: usize) -> OrderLedger {
    let mut led = OrderLedger::new();
    for i in 0..n {
        let id = led
            .place(Order::new(
                format!("seed-{seed}-{i}"),
                if i % 2 == 0 { Side::Bid } else { Side::Ask },
                47_684_500 + i as i64,
                1_000,
                i as i64,
            ))
            .expect("seed place");
        led.on_ack(id).expect("seed ack");
    }
    led
}

/// Growth cap before the bench ledger is rebuilt (keeps O(log n) honest).
const CAP: usize = 4_096;

fn bench_lifecycle(c: &mut Criterion) {
    c.bench_function("oms/ledger/place_ack_partial_fill_cycle", |b| {
        let mut led = seeded(1, 256);
        let mut rng = Xorshift(0xD7E_0001);
        let mut seq: u64 = 0;
        b.iter(|| {
            if led.len() > CAP {
                led = seeded(2, 256);
            }
            seq += 1;
            let clordid = format!("bench-{seq}");
            let id = led
                .place(Order::new(
                    clordid,
                    if rng.below(2) == 0 {
                        Side::Bid
                    } else {
                        Side::Ask
                    },
                    47_684_500 + rng.below(100) as i64,
                    1_000,
                    seq as i64,
                ))
                .expect("bench place");
            led.on_ack(id).expect("bench ack");
            led.on_partial_fill(id, 400).expect("bench partial");
            led.on_fill(id).expect("bench complete");
            black_box(led.stats());
        });
    });
}

fn bench_open_orders(c: &mut Criterion) {
    let led = seeded(3, 1_000);
    c.bench_function("oms/ledger/open_orders_scan_1000", |b| {
        b.iter(|| black_box(led.open_orders().len()) + black_box(led.total_open()));
    });
}

fn bench_reconcile(c: &mut Criterion) {
    let led = seeded(4, 1_000);
    // venue echoes 900 of our 1000 clOrdIds (100 missing-venue) plus one
    // foreign order (one missing-local); rows carry the venue's own
    // string orderId as ancillary data (R2.3 input shape)
    let mut venue: Vec<VenueOrderReport> = led
        .open_orders()
        .into_iter()
        .take(900)
        .map(|o| VenueOrderReport {
            cl_ord_id: o.client_order_id.clone(),
            venue_order_id: format!("V-{}", o.order_id),
            venue_status: "New".to_string(),
        })
        .collect();
    venue.push(VenueOrderReport {
        cl_ord_id: "foreign-999999".to_string(),
        venue_order_id: "V-999999".to_string(),
        venue_status: "Filled".to_string(),
    });
    c.bench_function("oms/ledger/reconcile_1000_vs_901", |b| {
        b.iter(|| {
            let rec = reconcile(black_box(&led), black_box(&venue));
            black_box(rec.mismatches.len())
        });
    });
}

criterion_group!(benches, bench_lifecycle, bench_open_orders, bench_reconcile);
criterion_main!(benches);
