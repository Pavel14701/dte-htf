//! Feed-poll benchmarks (`docs/budgets.md`: poll budget).
//!
//! `FeedItem` is ~648 B and moved (not copied) out of `poll()` — that move
//! is real hot-path work the budget must cover explicitly, or PR №3's real
//! adapter will show latency nobody budgeted for. Measured here:
//! * `poll_synthetic` — poll alone (move out of the feed);
//! * `poll_and_apply` — poll + apply inline delta to the book (the
//!   feed→book steady loop the runtime actually runs).

#[global_allocator]
static COUNTING: dte_core::alloc::CountingAllocator = dte_core::alloc::CountingAllocator;

use criterion::{black_box, criterion_group, criterion_main, Criterion};
use dte_core::events::{FeedEvent, SnapshotKind, UpdateKind};
use dte_core::OrderBook;
use dte_venue::feed::{VenueFeed, VenueId};
use dte_venue::{FeedItem, SyntheticFeed};

fn bench_poll(c: &mut Criterion) {
    let mut feed = SyntheticFeed::new(VenueId::BYBIT, 42);
    let mut g = c.benchmark_group("feed");
    g.throughput(criterion::Throughput::Elements(1));
    g.bench_function("poll_synthetic", |b| {
        b.iter(|| {
            let item = feed.poll();
            black_box(item.expect("synthetic feed is always live"));
        })
    });
    g.finish();
}

fn bench_poll_and_apply(c: &mut Criterion) {
    let mut feed = SyntheticFeed::new(VenueId::BYBIT, 42);
    let mut book = OrderBook::new();
    let mut g = c.benchmark_group("feed");
    g.throughput(criterion::Throughput::Elements(1));
    g.bench_function("poll_and_apply_inline", |b| {
        b.iter(
            || match feed.poll().expect("synthetic feed is always live") {
                FeedItem::Market(FeedEvent::Book(d)) => {
                    if d.snapshot != SnapshotKind::None {
                        book.clear();
                    }
                    for u in d.updates.iter() {
                        let p = u.price.raw();
                        match u.kind {
                            UpdateKind::Set(q) => {
                                black_box(book.set_level(u.side, p, q.raw()).unwrap());
                            }
                            UpdateKind::Add(q) => {
                                black_box(book.add_delta(u.side, p, q.raw()).unwrap());
                            }
                        }
                    }
                }
                _ => panic!("synthetic feed yields inline book deltas only"),
            },
        )
    });
    g.finish();
}

criterion_group!(benches, bench_poll, bench_poll_and_apply);
criterion_main!(benches);
