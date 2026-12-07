//! Recorder write-path benchmark (gate 17, `docs/budgets.md`: record
//! ≤ 2 µs/event mean = encode + buffered I/O + counters).
//!
//! Steady-state [`Recorder::record`] of inline 16-update `Book` events
//! (334 B on wire — the full inline window, worst common case) into a
//! temp-dir buffered recorder with the **production config** (65 536-event
//! chunks, 1 MiB `BufWriter`): measures encode, chunk assembly, CRC'd
//! chunk flushes and counters. Rotation never fires during the bench
//! (512 MB / 1 h thresholds, constant clock).
//!
//! One criterion iteration spans **exactly one chunk cycle** (65 536
//! records → exactly one chunk flush), so every sample carries the same
//! flush amortization and the reported mean is stable. Budget check:
//! `mean_ns / 65 536` ≤ 2 000 ns/event.

#[global_allocator]
static COUNTING: dte_core::alloc::CountingAllocator = dte_core::alloc::CountingAllocator;

use criterion::{black_box, criterion_group, criterion_main, Criterion};
use dte_core::book::Side;
use dte_core::events::{
    BookDelta, BookUpdate, FeedEvent, FixedVec, SnapshotKind, Ts, UpdateKind, MAX_UPDATES_PER_EVENT,
};
use dte_core::fixed::{Price, Qty};
use dte_recorder::{Recorder, RecorderConfig};
use dte_venue::FeedItem;

/// Fixed clock: far enough in the future that `now - created` never hits
/// the 1 h rotation threshold during the bench.
const NOW_NS: i64 = 1_796_600_000_000_000_000;

/// Events per criterion iteration = events per chunk (production value).
const CHUNK_EVENTS: u64 = 65_536;

/// One full-window inline delta — the L2 hot path.
fn book_event(seq: u64) -> FeedItem {
    let mut updates: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
    for k in 0..MAX_UPDATES_PER_EVENT {
        assert!(updates.push(BookUpdate {
            side: if k % 2 == 0 { Side::Bid } else { Side::Ask },
            price: Price::from_raw(47_684_500 + k as i64 * 100).expect("price > 0"),
            kind: UpdateKind::Set(Qty::from_raw(100 + k as i64).expect("qty fits")),
        }));
    }
    FeedItem::Market(FeedEvent::Book(BookDelta {
        ts: Ts {
            exchange_ms: 1_796_600_000_000 + (seq as i64) * 20,
            push_ms: 0,
            local_ns: 0,
        },
        seq,
        cross_seq: seq,
        snapshot: SnapshotKind::None,
        updates,
    }))
}

fn bench_record_event(c: &mut Criterion) {
    let dir = std::env::temp_dir().join(format!("dte-recorder-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut rec = Recorder::open(RecorderConfig::new(dir.clone())).expect("open recorder");

    // Warm every lazy buffer before measuring (first-touch allocations of
    // chunk_buf / idx_buf / BufWriter must not pollute the measurement).
    let mut seq = 0u64;
    for _ in 0..2 * CHUNK_EVENTS {
        seq += 1;
        rec.record(&book_event(seq), NOW_NS).expect("warm record");
    }

    // One iteration = exactly one chunk cycle (65 536 records → exactly
    // one CRC'd chunk flush). This keeps every sample's flush amortization
    // identical — per-event mean = iteration time / CHUNK_EVENTS — instead
    // of the bimodal distribution one-event iterations produce when a
    // sample happens to straddle a ~22 MB flush.
    c.bench_function("record_event", |b| {
        b.iter(|| {
            for _ in 0..CHUNK_EVENTS {
                seq += 1;
                let info = rec.record(black_box(&book_event(seq)), NOW_NS);
                black_box(info.expect("record"));
            }
        })
    });

    rec.close().expect("close recorder");
    let _ = std::fs::remove_dir_all(&dir);
}

criterion_group!(benches, bench_record_event);
criterion_main!(benches);
