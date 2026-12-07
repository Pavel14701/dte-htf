//! Zero-alloc gate for the recorder write path (style follows
//! `dte-core/tests/zero_alloc.rs`: counting allocator, per-thread
//! measurement windows — immune to sibling test threads).
//!
//! Policy (same split as dte-core): construction may allocate, the
//! write/apply path may not. Steady-state `record()` of inline events must
//! measure **0**; a `BookLarge` record costs only the boxed-batch
//! construction clone (1..=3) — the chunk buffer is pre-reserved so no
//! regrowth sneaks in.

#[global_allocator]
static COUNTING: dte_core::alloc::CountingAllocator = dte_core::alloc::CountingAllocator;

mod common;

use common::temp_dir;
use dte_core::alloc::CountingAllocator;
use dte_core::book::Side;
use dte_core::events::{
    BookBatch, BookDelta, BookUpdate, FeedEvent, FixedVec, SnapshotKind, Ts, UpdateKind,
    MAX_UPDATES_PER_EVENT,
};
use dte_core::fixed::{Price, Qty};
use dte_recorder::{Recorder, RecorderConfig};
use dte_venue::FeedItem;

/// Fixed clock (no time-based rotation during the window).
const NOW_NS: i64 = 1_796_600_000_000_000_000;

fn book(seq: u64) -> FeedItem {
    let mut v: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
    assert!(v.push(BookUpdate {
        side: Side::Bid,
        price: Price::from_raw(47_684_500 + seq as i64 % 1_000).expect("price > 0"),
        kind: UpdateKind::Set(Qty::from_raw(100).expect("qty fits")),
    }));
    FeedItem::Market(FeedEvent::Book(BookDelta {
        ts: Ts {
            exchange_ms: 1_796_600_000_000 + (seq as i64) * 20,
            push_ms: 0,
            local_ns: 0,
        },
        seq,
        cross_seq: seq,
        snapshot: SnapshotKind::None,
        updates: v,
    }))
}

fn snapshot(seq: u64, levels: usize) -> FeedItem {
    // Allocates outside the measurement window (construction is allowed to).
    FeedItem::Market(FeedEvent::BookLarge(Box::new(BookBatch {
        ts: Ts {
            exchange_ms: 1_796_600_000_000 + (seq as i64) * 20,
            push_ms: 0,
            local_ns: 0,
        },
        seq,
        cross_seq: seq,
        snapshot: SnapshotKind::Replace,
        updates: (0..levels)
            .map(|i| BookUpdate {
                side: Side::Ask,
                price: Price::from_raw(47_684_500 + i as i64).expect("price > 0"),
                kind: UpdateKind::Set(Qty::from_raw(i as i64 + 1).expect("qty fits")),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice(),
    })))
}

#[test]
fn zero_alloc_steady_state_record() {
    let dir = temp_dir("zero-alloc");
    let cfg = RecorderConfig {
        // Small chunks so several CRC'd chunk flushes happen inside the
        // measured window — the flush path (crc32 + BufWriter spill +
        // buffer clear) must also be allocation-free.
        chunk_events: 4096,
        ..RecorderConfig::new(dir.clone())
    };
    let mut rec = Recorder::open(cfg).expect("open");

    // Warm every lazy buffer outside the window: chunk_buf, idx_buf,
    // BufWriter, plus one BookLarge so the large path's buffer headroom
    // is already reserved.
    for i in 1..=200u64 {
        rec.record(&book(i), NOW_NS).expect("warm");
    }
    rec.record(&snapshot(201, 400), NOW_NS).expect("warm large");

    // Steady state: 10k inline records across several chunk flushes —
    // must measure zero heap operations.
    CountingAllocator::begin_measure();
    let mut checksum = 0u64;
    for i in 202..=10_201u64 {
        let info = rec.record(&book(i), NOW_NS).expect("record");
        checksum ^= info.file_offset;
    }
    let measured = CountingAllocator::end_measure();
    assert_eq!(
        measured, 0,
        "steady-state record() allocated {measured} times"
    );
    std::hint::black_box(checksum);

    // Slow path: one BookLarge record — only the boxed batch construction
    // (clone in wire_from_feed: boxed slice + box) may allocate; ≤ 3.
    let large = snapshot(10_202, 400);
    CountingAllocator::begin_measure();
    let info = rec.record(&large, NOW_NS).expect("record large");
    std::hint::black_box(&info);
    let measured = CountingAllocator::end_measure();
    assert!(
        (1..=3).contains(&measured),
        "BookLarge record: expected 1..=3 allocs (boxed slice + box), got {measured}"
    );

    rec.close().expect("close");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn counting_gate_is_alive() {
    // Control: the per-thread counter actually counts (a gate that always
    // reports zero is worse than no gate).
    CountingAllocator::begin_measure();
    let v: Vec<u64> = (0..100).collect();
    std::hint::black_box(&v);
    let measured = CountingAllocator::end_measure();
    assert!(
        measured > 0,
        "counting allocator sees nothing — gate is broken"
    );
}
