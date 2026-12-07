//! Deterministic synthetic feed — benches, tests, and the replay
//! determinism harness before real archives exist (PR №2 replaces the data
//! source, not the harness).
//!
//! Contract notes:
//! * `ts_local = 0` **by design** — synthetic determinism; real adapters set
//!   it from the receive timestamp. Latency math on synthetic traces is
//!   meaningless by construction (see `docs/invariants.md` D4).
//! * **Snapshot semantics are uniform with real venues** (wire-format
//!   design D4, `docs/recorder_design.md`): every 1000th event is a
//!   `SnapshotKind::Replace` full-state snapshot carried by
//!   `FeedEvent::BookLarge` (200 levels × 2 sides). No synthetic-only
//!   "clear + partial patch" — the replay harness exercises the same
//!   `Replace` code path real Bybit snapshots will.

use dte_core::book::Side;
use dte_core::events::{
    BookBatch, BookDelta, BookUpdate, FeedEvent, FixedVec, SnapshotKind, Ts, UpdateKind,
};
use dte_core::fixed::{Price, Qty};
use dte_core::MAX_UPDATES_PER_EVENT;

use crate::feed::{FeedItem, VenueFeed, VenueId};

/// Levels per side in a synthetic Replace snapshot (Bybit L50 keeps 50;
/// 200 = our tracked window — the harness exercises the full window).
const SNAPSHOT_LEVELS_PER_SIDE: usize = 200;

/// xorshift64* PRNG, fixed seed — integer-only, portable, deterministic.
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

/// Generates a realistic mix: absolute sets, zero-deletes, occasional adds,
/// periodic full Replace snapshots, timestamps advancing by 20 ms (Bybit
/// L50 cadence).
pub struct SyntheticFeed {
    venue: VenueId,
    rng: Xorshift,
    seq: u64,
    tick_ms: i64,
    events_produced: u64,
}

impl SyntheticFeed {
    /// New feed with a fixed seed and 20 ms tick.
    pub fn new(venue: VenueId, seed: u64) -> SyntheticFeed {
        SyntheticFeed {
            venue,
            rng: Xorshift(seed),
            seq: 0,
            tick_ms: 20,
            events_produced: 0,
        }
    }

    /// Total events emitted so far (test bookkeeping).
    pub fn events_produced(&self) -> u64 {
        self.events_produced
    }

    fn ts_for(&self, seq: u64) -> Ts {
        let t = (seq as i64).wrapping_mul(self.tick_ms);
        Ts {
            exchange_ms: 1_796_600_000_000 + t,
            push_ms: 1_796_600_000_000 + t,
            // Synthetic determinism: no real receive time (see module docs).
            local_ns: 0,
        }
    }

    fn gen_book_delta(&mut self, seq: u64) -> BookDelta {
        let mut updates: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
        let batch = 1 + self.rng.below(8) as usize;
        for _ in 0..batch {
            let side = if self.rng.below(2) == 0 {
                Side::Bid
            } else {
                Side::Ask
            };
            // **Side discipline** (invariant W1 — a real venue never sends
            // crossing L2 updates): bid deltas stay strictly below the
            // spread, ask deltas strictly above. After a Replace snapshot
            // the best quotes sit at mid∓1, so each side keeps to its own
            // half of the ±12_737 window; without this the random mix
            // crosses the book on nearly every post-snapshot delta.
            let price_raw = match side {
                Side::Bid => 47_684_500 - 2 - (self.rng.below(12_736) as i64),
                Side::Ask => 47_684_500 + 2 + (self.rng.below(12_736) as i64),
            };
            let kind = match self.rng.below(12) {
                0 => UpdateKind::Set(Qty::ZERO),
                1 => UpdateKind::Add(
                    // Generator invariant: below(200) always fits Qty — a
                    // failure here is a generator bug and must panic loudly,
                    // not silently coerce (unwrap_or_default would poison
                    // the determinism harness with wrong data).
                    Qty::from_raw(self.rng.below(200) as i64)
                        .expect("generator invariant: qty fits"),
                ),
                _ => UpdateKind::Set(
                    Qty::from_raw(1 + self.rng.below(500) as i64)
                        .expect("generator invariant: qty fits"),
                ),
            };
            // Generator invariant: price_raw ≥ 47_684_500 - 6_400 > 0.
            let price = Price::from_raw(price_raw).expect("generator invariant: price > 0");
            if !updates.push(BookUpdate { side, price, kind }) {
                break;
            }
        }
        BookDelta {
            ts: self.ts_for(seq),
            seq,
            cross_seq: seq,
            snapshot: SnapshotKind::None,
            updates,
        }
    }

    /// Full-state Replace snapshot: every tracked level of both sides,
    /// deterministic pattern derived from `seq` (prices span the whole
    /// delta range so subsequent inline deltas land inside the window).
    fn gen_replace_snapshot(&self, seq: u64) -> BookBatch {
        let mut updates = Vec::with_capacity(SNAPSHOT_LEVELS_PER_SIDE * 2);
        for i in 0..SNAPSHOT_LEVELS_PER_SIDE {
            let qty = 1 + ((seq.wrapping_add(i as u64)) % 500) as i64;
            // asks ascending: mid+1 .. mid+12_737
            updates.push(BookUpdate {
                side: Side::Ask,
                price: Price::from_raw(47_684_500 + 1 + i as i64 * 64)
                    .expect("generator invariant: price > 0"),
                kind: UpdateKind::Set(Qty::from_raw(qty).expect("generator invariant: qty fits")),
            });
            // bids descending: mid-1 .. mid-12_737
            updates.push(BookUpdate {
                side: Side::Bid,
                price: Price::from_raw(47_684_500 - 1 - i as i64 * 64)
                    .expect("generator invariant: price > 0"),
                kind: UpdateKind::Set(Qty::from_raw(qty).expect("generator invariant: qty fits")),
            });
        }
        BookBatch {
            ts: self.ts_for(seq),
            seq,
            cross_seq: seq,
            snapshot: SnapshotKind::Replace,
            updates: updates.into_boxed_slice(),
        }
    }
}

impl VenueFeed for SyntheticFeed {
    fn venue(&self) -> VenueId {
        self.venue
    }

    fn poll(&mut self) -> Option<FeedItem> {
        // Synthetic feed is always live: one market event per poll, every
        // 1000th = full Replace snapshot (uniform with real venues, D4).
        // Control plane (gap/disconnect/throttle) appears only in real
        // adapters — fault injection lands with PR №2 recorder paths.
        self.seq += 1;
        let ev = if self.seq % 1_000 == 0 {
            FeedEvent::BookLarge(Box::new(self.gen_replace_snapshot(self.seq)))
        } else {
            FeedEvent::Book(self.gen_book_delta(self.seq))
        };
        self.events_produced += 1;
        Some(FeedItem::Market(ev))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feed::VenueId;

    #[test]
    fn synthetic_feed_is_deterministic_per_seed() {
        let mut a = SyntheticFeed::new(VenueId(9), 42);
        let mut b = SyntheticFeed::new(VenueId(9), 42);
        for _ in 0..3_000 {
            let ea = a.poll().unwrap();
            let eb = b.poll().unwrap();
            assert_eq!(ea, eb);
        }
        assert_eq!(a.events_produced(), b.events_produced());
    }

    #[test]
    fn different_seeds_diverge() {
        let mut a = SyntheticFeed::new(VenueId(9), 42);
        let mut b = SyntheticFeed::new(VenueId(9), 43);
        let mut diverged = false;
        for _ in 0..1_000 {
            if a.poll().unwrap() != b.poll().unwrap() {
                diverged = true;
                break;
            }
        }
        assert!(diverged);
    }

    #[test]
    fn snapshots_are_full_replace_booklarge() {
        let mut f = SyntheticFeed::new(VenueId(9), 7);
        for i in 1..=1_000u64 {
            let item = f.poll().unwrap();
            match item {
                FeedItem::Market(FeedEvent::BookLarge(b)) => {
                    assert_eq!(i, 1_000, "first BookLarge must be the 1000th event");
                    assert_eq!(b.snapshot, SnapshotKind::Replace);
                    assert_eq!(b.updates.len(), SNAPSHOT_LEVELS_PER_SIDE * 2);
                    return;
                }
                FeedItem::Market(FeedEvent::Book(d)) => {
                    assert_eq!(d.snapshot, SnapshotKind::None);
                }
                other => panic!("unexpected item: {other:?}"),
            }
        }
        panic!("no Replace snapshot within 1000 events");
    }
}
