//! Zero-alloc gate (`HTF_PLAN` I.3 acceptance: «Аллокации в apply_delta — 0»).
//!
//! This binary installs the counting allocator and asserts that book
//! application on a warm book performs **zero** heap operations.
//!
//! Measurement is per-thread (`begin_measure`/`end_measure`), so these tests
//! are immune to parallel test-harness threads allocating concurrently.

#[global_allocator]
static COUNTING: dte_core::alloc::CountingAllocator = dte_core::alloc::CountingAllocator;

use dte_core::alloc::CountingAllocator;
use dte_core::book::{Side, MAX_LEVELS};
use dte_core::events::MAX_UPDATES_PER_EVENT;
use dte_core::OrderBook;

/// Populate a warm book: full window on both sides.
fn warm_book() -> OrderBook {
    let mut b = OrderBook::new();
    for i in 0..MAX_LEVELS {
        let p = ((i + 1) * 100) as i64;
        b.set_level(Side::Bid, 47_000_000 - p, 100 + i as i64)
            .unwrap();
        b.set_level(Side::Ask, 47_000_001 + p, 100 + i as i64)
            .unwrap();
    }
    b
}

#[test]
fn apply_delta_allocates_zero_on_warm_book() {
    let mut book = warm_book();

    CountingAllocator::begin_measure();
    let steady = 10_000;
    let mut checksum = 0u64;
    for i in 0..steady {
        let side = if i % 2 == 0 { Side::Bid } else { Side::Ask };
        let slot = (i % MAX_LEVELS) as i64;
        let p = if side == Side::Bid {
            47_000_000 - (slot + 1) * 100
        } else {
            47_000_001 + (slot + 1) * 100
        };
        // Absolute set: the Bybit L2 path.
        book.set_level(side, p, 100 + slot).unwrap();
        // Incremental add: the venue-delta path.
        book.add_delta(side, p, 1).unwrap();
        checksum = checksum.wrapping_add(book.state_hash());
    }
    let measured = CountingAllocator::end_measure();
    assert_eq!(measured, 0, "hot path allocated {measured} times");
    // Checksum prevents the optimizer from eliding the whole loop.
    std::hint::black_box(checksum);
}

#[test]
fn event_construction_allocates_zero() {
    use dte_core::events::{BookDelta, BookUpdate, FixedVec, SnapshotKind, Ts, UpdateKind};
    use dte_core::fixed::{Price, Qty};

    CountingAllocator::begin_measure();
    for i in 0..10_000 {
        let mut v: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
        for k in 0..MAX_UPDATES_PER_EVENT {
            assert!(
                v.push(BookUpdate {
                    side: if k % 2 == 0 { Side::Bid } else { Side::Ask },
                    price: Price::from_raw(47_684_500 + k as i64 * 100).unwrap(),
                    kind: UpdateKind::Set(Qty::from_raw(100 + (i + k) as i64).unwrap()),
                }),
                "fits"
            );
        }
        let ev = BookDelta {
            ts: Ts {
                exchange_ms: 1_796_600_000_000 + i as i64,
                push_ms: 0,
                local_ns: 0,
            },
            seq: i as u64,
            cross_seq: i as u64,
            snapshot: SnapshotKind::None,
            updates: v,
        };
        std::hint::black_box(&ev);
    }
    let measured = CountingAllocator::end_measure();
    assert_eq!(measured, 0, "event construction allocated {measured} times");
}

#[test]
fn booklarge_construction_allocates_a_few() {
    // Slow path (snapshots / bursts): `BookLarge` owns a `Box` — its
    // construction MUST allocate. EXPECTED_ALLOCS: 2 today (boxed level
    // slice + boxed batch), but the exact count is an implementation
    // detail: if `BookBatch` changes storage (e.g. `Vec` = 1 alloc), the
    // test must not fail for the wrong reason. What the gate actually
    // enforces:
    //   * >= 1 — construction allocates (counting gate alive, slow path
    //     honest about its cost);
    //   * <= 3 — no hidden allocation snowball crept into the slow path.
    // The zero on the hot path is asserted separately by
    // `apply_booklarge_is_zero_alloc` below.
    use dte_core::events::{BookBatch, BookUpdate, FeedEvent, SnapshotKind, Ts, UpdateKind};
    use dte_core::fixed::{Price, Qty};

    CountingAllocator::begin_measure();
    let updates: Vec<BookUpdate> = (0..100)
        .map(|i| BookUpdate {
            side: Side::Ask,
            price: Price::from_raw(47_684_500 + i as i64 * 100).unwrap(),
            kind: UpdateKind::Set(Qty::from_raw(100 + i as i64).unwrap()),
        })
        .collect();
    let ev = FeedEvent::BookLarge(Box::new(BookBatch {
        ts: Ts {
            exchange_ms: 1_796_600_000_000,
            push_ms: 0,
            local_ns: 0,
        },
        seq: 1,
        cross_seq: 1,
        snapshot: SnapshotKind::Replace,
        updates: updates.into_boxed_slice(),
    }));
    std::hint::black_box(&ev);
    let measured = CountingAllocator::end_measure();
    assert!(
        (1..=3).contains(&measured),
        "BookLarge construction: expected 1..=3 allocs (today: 2 = slice + box), got {measured}"
    );
}

#[test]
fn apply_booklarge_is_zero_alloc() {
    // Applying a PRE-BUILT large batch (snapshot) to the book must not
    // allocate: the Box was paid at construction; apply = clear + sets.
    use dte_core::events::{BookBatch, BookUpdate, FeedEvent, SnapshotKind, Ts, UpdateKind};
    use dte_core::fixed::{Price, Qty};

    let ev = FeedEvent::BookLarge(Box::new(BookBatch {
        ts: Ts {
            exchange_ms: 1_796_600_000_000,
            push_ms: 0,
            local_ns: 0,
        },
        seq: 1,
        cross_seq: 1,
        snapshot: SnapshotKind::Replace,
        updates: (0..100)
            .map(|i| BookUpdate {
                side: Side::Ask,
                price: Price::from_raw(47_684_500 + i as i64 * 100).unwrap(),
                kind: UpdateKind::Set(Qty::from_raw(100 + i as i64).unwrap()),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice(),
    }));
    let mut book = OrderBook::new();

    CountingAllocator::begin_measure();
    match &ev {
        FeedEvent::BookLarge(b) => {
            if b.snapshot != SnapshotKind::None {
                book.clear();
            }
            for u in b.updates.iter() {
                match u.kind {
                    UpdateKind::Set(q) => {
                        book.set_level(u.side, u.price.raw(), q.raw()).unwrap();
                    }
                    UpdateKind::Add(q) => {
                        book.add_delta(u.side, u.price.raw(), q.raw()).unwrap();
                    }
                }
            }
        }
        _ => panic!("expected BookLarge"),
    }
    let measured = CountingAllocator::end_measure();
    assert_eq!(measured, 0, "apply(BookLarge) allocated {measured} times");
    assert_eq!(book.asks().len(), 100);
}

#[test]
fn vec_does_allocate_control() {
    // Control: the per-thread counter actually counts (guards against a
    // broken gate that always reports zero).
    CountingAllocator::begin_measure();
    let v: Vec<u64> = (0..100).collect();
    std::hint::black_box(&v);
    let measured = CountingAllocator::end_measure();
    assert!(
        measured > 0,
        "counting allocator sees nothing — gate is broken"
    );
}
