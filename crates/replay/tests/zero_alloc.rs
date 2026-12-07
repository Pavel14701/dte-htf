//! Zero-alloc replay gate (acceptance #12/#18, decode/apply split):
//! * decode of INLINE events + apply to a warm book = **0 allocations**;
//! * `BookLarge` decode = 1..=3 allocations (batch construction only);
//! * apply of the pre-built/decoded batch = **0 allocations**.
//!
//! Per-thread measurement (`begin_measure`/`end_measure`), immune to the
//! parallel test harness (same style as `crates/core/tests/zero_alloc.rs`).

#[global_allocator]
static COUNTING: dte_core::alloc::CountingAllocator = dte_core::alloc::CountingAllocator;

mod common;

use std::hint::black_box;

use common::*;
use dte_core::alloc::CountingAllocator;
use dte_core::book::{Side, MAX_LEVELS};
use dte_core::events::{BookDelta, FixedVec, SnapshotKind, MAX_UPDATES_PER_EVENT};
use dte_replay::{apply_wire_event, ApplySummary};

/// Inline event with 4 updates on tracked levels.
fn inline_event(seq: u64) -> dte_recfmt::WireEvent {
    let mut v: FixedVec<dte_core::events::BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
    assert!(v.push(set(Side::Bid, MID - 100 - (seq % 50) as i64 * 64, 42)));
    assert!(v.push(set(Side::Ask, MID + 100 + (seq % 50) as i64 * 64, 43)));
    assert!(v.push(set(Side::Bid, MID - 101 - (seq % 50) as i64 * 64, 44)));
    assert!(v.push(set(Side::Ask, MID + 101 + (seq % 50) as i64 * 64, 45)));
    dte_recfmt::WireEvent::Book(BookDelta {
        ts: ts(seq as i64),
        seq,
        cross_seq: seq,
        snapshot: SnapshotKind::None,
        updates: v,
    })
}

/// 400-update Replace snapshot (real-venue shape, design D4).
fn replace_snapshot(seq: u64) -> dte_recfmt::WireEvent {
    let mut updates = Vec::with_capacity(400);
    for i in 0..200 {
        let qty = 1 + ((seq + i as u64) % 500) as i64;
        updates.push(set(Side::Ask, MID + 1 + i as i64 * 64, qty));
        updates.push(set(Side::Bid, MID - 1 - i as i64 * 64, qty));
    }
    book_large(seq, SnapshotKind::Replace, updates)
}

/// Full tracked window on both sides so applies hit existing levels.
fn warm_book() -> dte_core::OrderBook {
    let mut b = dte_core::OrderBook::new();
    for i in 0..MAX_LEVELS {
        let off = ((i + 1) * 100) as i64;
        b.set_level(Side::Bid, MID - off, 100 + i as i64).unwrap();
        b.set_level(Side::Ask, MID + off, 100 + i as i64).unwrap();
    }
    b
}

#[test]
fn decode_apply_zero_alloc() {
    // -- (a) inline decode + apply: 0 allocations --------------------
    const INLINE_EVENTS: u64 = 500;
    let mut packed = Vec::new();
    let mut offsets = Vec::new();
    for s in 1..=INLINE_EVENTS {
        offsets.push(packed.len());
        let ev = inline_event(s);
        let mut buf = vec![0u8; dte_recfmt::event_encoded_len(&ev)];
        let n = dte_recfmt::encode_event(&ev, &mut buf).unwrap();
        packed.extend_from_slice(&buf[..n]);
    }

    let mut book = warm_book();
    let mut summary = ApplySummary::default();
    CountingAllocator::begin_measure();
    for (k, &off) in offsets.iter().enumerate() {
        let (ev, consumed) = dte_recfmt::decode_event(&packed[off..]).expect("valid frame");
        // Framing is exact: decode consumes exactly up to the next event.
        let expected = if k + 1 < offsets.len() {
            offsets[k + 1] - off
        } else {
            packed.len() - off
        };
        assert_eq!(consumed, expected);
        let applied = apply_wire_event(&mut book, &ev, &mut summary);
        black_box((applied, summary.applied));
    }
    let inline_allocs = CountingAllocator::end_measure();
    assert_eq!(
        inline_allocs, 0,
        "inline decode+apply allocated {inline_allocs} times — hot path regressed"
    );

    // -- (b) BookLarge decode: construction only, 1..=3 allocations --
    let snapshot = replace_snapshot(1_000);
    let mut buf = vec![0u8; dte_recfmt::event_encoded_len(&snapshot)];
    let n = dte_recfmt::encode_event(&snapshot, &mut buf).unwrap();
    assert_eq!(n, buf.len());

    CountingAllocator::begin_measure();
    let (decoded, consumed) = dte_recfmt::decode_event(black_box(&buf)).expect("valid snapshot");
    let _ = black_box(consumed);
    let large_decode_allocs = CountingAllocator::end_measure();
    assert!(
        (1..=3).contains(&large_decode_allocs),
        "BookLarge decode: expected 1..=3 allocs (construction), got {large_decode_allocs}"
    );

    // -- (c) apply of the decoded batch: 0 allocations ----------------
    CountingAllocator::begin_measure();
    let applied = apply_wire_event(&mut book, &decoded, &mut summary);
    black_box((applied, summary.applied));
    let large_apply_allocs = CountingAllocator::end_measure();
    assert_eq!(
        large_apply_allocs, 0,
        "apply(BookLarge) allocated {large_apply_allocs} times"
    );
    // The Replace actually landed.
    assert_eq!(summary.snapshots_applied, 1);
    assert_eq!(book.bids().len(), 200);
    assert_eq!(book.asks().len(), 200);

    // -- control: the gate is alive -----------------------------------
    CountingAllocator::begin_measure();
    let v: Vec<u64> = (0..100).collect();
    black_box(&v);
    let control = CountingAllocator::end_measure();
    assert!(
        control > 0,
        "counting allocator sees nothing — gate is broken"
    );
}
