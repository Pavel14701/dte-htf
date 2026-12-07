//! Venue-agnostic market event model (`HTF_PLAN` I.2/I.3).
//!
//! Everything the recorder (I.1), the replay validator, the feature
//! pipeline (II.2) and strategies consume lives here — adding a new venue
//! must not change these types.
//!
//! **Size policy (fixed 2026-12-07):** the inline hot-path delta window is
//! [`MAX_UPDATES_PER_EVENT`] = 16 updates (~576 B per [`FeedEvent`]) — it
//! covers typical L2 deltas (1–5 levels; bursts to 16). Batches beyond the
//! window — **full snapshots (always: L50 snapshot = 100 levels) and rare
//! burst deltas** — take the explicit [`FeedEvent::BookLarge`] slow path
//! (`Box<BookBatch>`, may allocate in the adapter). Never a silent drop:
//! the recorder tags the event `large_batch` in lineage and data-quality
//! metrics. A compile-time ceiling on `size_of::<FeedEvent>` guards
//! regression.
//!
//! Timestamp semantics (fixed in `docs/venue.md` §8):
//! * `exchange_ms` — matching-engine time (`cts` on Bybit), `ts_exchange`;
//! * `push_ms` — feed-generation time (`ts` on Bybit), `ts_push`;
//! * `local_ns` — receive timestamp on our NIC, `ts_local`.

use crate::book::Side;
use crate::fixed::{Price, Qty};

/// Inline window for the hot-path delta event. 16 × 32 B `BookUpdate` ≈
/// 512 B payload — typical L2 deltas fit; snapshots/bursts go to
/// [`FeedEvent::BookLarge`].
pub const MAX_UPDATES_PER_EVENT: usize = 16;

/// Hard compile-time ceiling on the inline event size (regression guard;
/// current: ~576 B).
const _: () = assert!(
    core::mem::size_of::<FeedEvent>() <= 640,
    "FeedEvent inline size regressed — shrink the update window or move payload to BookBatch"
);

/// Fixed-capacity vector — stack storage, no heap, no growth.
/// `push` on a full vector returns `Err(())`; the caller records a
/// data-quality event (batch bigger than schema allows), never drops silently.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FixedVec<T: Copy + Default, const N: usize> {
    data: [T; N],
    len: usize,
}

impl<T: Copy + Default, const N: usize> FixedVec<T, N> {
    /// Empty vector.
    pub fn new() -> Self {
        FixedVec {
            data: [T::default(); N],
            len: 0,
        }
    }

    /// Append; `false` when full (caller records a data-quality event —
    /// batch bigger than schema allows — never drops silently).
    #[inline]
    pub fn push(&mut self, v: T) -> bool {
        if self.len == N {
            return false;
        }
        self.data[self.len] = v;
        self.len += 1;
        true
    }

    /// Current length.
    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Whether empty.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Contiguous view of the live prefix.
    #[inline]
    pub fn as_slice(&self) -> &[T] {
        &self.data[..self.len]
    }

    /// Iterate live elements.
    pub fn iter(&self) -> core::slice::Iter<'_, T> {
        self.as_slice().iter()
    }

    /// Remove all elements.
    pub fn clear(&mut self) {
        self.len = 0;
    }
}

impl<T: Copy + Default, const N: usize> Default for FixedVec<T, N> {
    fn default() -> Self {
        FixedVec::new()
    }
}

impl<T: Copy + Default, const N: usize> IntoIterator for FixedVec<T, N> {
    type Item = T;
    type IntoIter = core::iter::Take<core::array::IntoIter<T, N>>;
    fn into_iter(self) -> Self::IntoIter {
        self.data.into_iter().take(self.len)
    }
}

/// One level update inside a delta/snapshot.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Default)]
pub struct BookUpdate {
    /// Affected side.
    pub side: Side,
    /// Level price.
    pub price: Price,
    /// Absolute new size (`Set`) or increment (`Add`).
    pub kind: UpdateKind,
}

/// Update semantics — "absolute vs delta строго по спеке биржи" (I.3).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum UpdateKind {
    /// Level becomes exactly this qty (0 = delete). Bybit L2 deltas.
    Set(Qty),
    /// Qty changes by this delta (result ≤ 0 = delete).
    Add(Qty),
}

impl Default for UpdateKind {
    fn default() -> Self {
        UpdateKind::Set(Qty::ZERO)
    }
}

/// Triple timestamp + sequence, attached to every feed event.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Default)]
pub struct Ts {
    /// Matching-engine time, ms (`ts_exchange`).
    pub exchange_ms: i64,
    /// Feed publication time, ms (`ts_push`).
    pub push_ms: i64,
    /// Local receive time, ns (`ts_local`).
    pub local_ns: i64,
}

/// Snapshot semantics — fixed by the PR №2 wire-format design
/// (`docs/recorder_design.md`, D4). Receiver action is the same for both
/// kinds (clear + apply); the difference is the **validation contract**:
/// after `Replace` the local book must equal the venue's full state, so
/// the replay-validator may assert completeness; after `Incremental` it
/// may not.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Default)]
pub enum SnapshotKind {
    /// Regular delta — apply on top of the current book.
    #[default]
    None,
    /// Clear + partial patch (synthetic harness legacy; a real venue never
    /// sends this — distinguishable on the wire for replay honesty).
    Incremental,
    /// Payload is the **complete** book state (real Bybit snapshots).
    /// Always carried by `FeedEvent::BookLarge` (full depth > inline window).
    Replace,
}

/// Book delta batch for one symbol — inline hot-path variant
/// (`updates.len() <= MAX_UPDATES_PER_EVENT`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Default)]
pub struct BookDelta {
    /// Timestamps.
    pub ts: Ts,
    /// Venue sequence number (`u` on Bybit); `1` = forced snapshot.
    pub seq: u64,
    /// Cross-stream sequence (`seq` on Bybit) for gap detection across
    /// depth levels; `0` when the venue does not provide it.
    pub cross_seq: u64,
    /// Snapshot semantics (receiver clears the book for any non-`None`).
    pub snapshot: SnapshotKind,
    /// The updates.
    pub updates: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT>,
}

/// Large batch — exceeds the inline window. Always used for **full
/// snapshots** (`SnapshotKind::Replace`; Bybit L50 snapshot = 100 levels)
/// and occasionally for burst deltas. Slow path: `Box<[BookUpdate]>` may
/// allocate in the adapter; deterministic replay still holds (pure function
/// of the sequence).
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct BookBatch {
    /// Timestamps.
    pub ts: Ts,
    /// Venue sequence number.
    pub seq: u64,
    /// Cross-stream sequence; `0` when absent.
    pub cross_seq: u64,
    /// Snapshot semantics (receiver clears the book for any non-`None`).
    pub snapshot: SnapshotKind,
    /// Full payload — snapshots carry every tracked level.
    pub updates: Box<[BookUpdate]>,
}

/// Aggressor side of a public trade; `None` when the venue does not mark it.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Aggressor {
    /// Buyer was taker.
    Buy,
    /// Seller was taker.
    Sell,
}

/// Public trade (aggTrades on Bybit).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Trade {
    /// Timestamps.
    pub ts: Ts,
    /// Venue trade id (dedup key on reconnect).
    pub trade_id: u64,
    /// Execution price.
    pub price: Price,
    /// Executed qty.
    pub qty: Qty,
    /// Aggressor side, if marked.
    pub aggressor: Option<Aggressor>,
}

/// Reference / index / mark price sample (futures — `docs/venue.md` §4).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Default)]
pub struct RefPrice {
    /// Timestamps.
    pub ts: Ts,
    /// Mark price (raw fixed units).
    pub mark_raw: i64,
    /// Index price (raw fixed units).
    pub index_raw: i64,
}

/// Funding-rate state at a funding boundary or predicted sample.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Default)]
pub struct FundingSample {
    /// Timestamps.
    pub ts: Ts,
    /// Funding rate in 1e-9 fixed units (venue sends decimals like 0.00007357).
    pub rate_e9: i64,
}

/// One polled feed event.
///
/// Not `Copy` (the `BookLarge` variant owns a `Box`) — events are **moved**
/// from the feed into the book/strategy, never duplicated; the inline
/// `Book` variant stays heap-free. Size ceiling asserted at compile time.
///
/// `allow(large_enum_variant)` is deliberate: the 568 B `Book` variant IS
/// the hot path payload; boxing it would allocate on every tick.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedEvent {
    /// Inline book delta (`<= MAX_UPDATES_PER_EVENT` updates) — hot path.
    Book(BookDelta),
    /// Large batch: full snapshot or burst delta (boxed slow path).
    BookLarge(Box<BookBatch>),
    /// Public trade.
    Trade(Trade),
    /// Reference/mark price update.
    RefPrice(RefPrice),
    /// Funding sample.
    Funding(FundingSample),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixed::Price;

    #[test]
    fn fixed_vec_push_and_limits() {
        let mut v: FixedVec<u32, 4> = FixedVec::new();
        for i in 0..4u32 {
            assert!(v.push(i), "must fit");
        }
        assert!(!v.push(4), "must be full");
        assert_eq!(v.len(), 4);
        assert_eq!(v.as_slice(), &[0, 1, 2, 3]);
        let collected: Vec<u32> = v.iter().copied().collect();
        assert_eq!(collected, vec![0, 1, 2, 3]);
    }

    #[test]
    fn event_defaults_are_valid() {
        let d = BookDelta::default();
        assert!(d.updates.is_empty());
        assert_eq!(d.snapshot, SnapshotKind::None);
        let u = BookUpdate::default();
        assert_eq!(u.price, Price::ZERO);
        assert_eq!(u.kind, UpdateKind::Set(Qty::ZERO));
    }

    #[test]
    fn inline_size_ceiling_and_large_path() {
        // Documented layout math (see module docs): window 16 × 32 B + header.
        assert_eq!(core::mem::size_of::<BookUpdate>(), 32);
        assert!(core::mem::size_of::<FeedEvent>() <= 640);
        // BookLarge carries arbitrary-size payloads without inflating FeedEvent.
        let batch = BookBatch {
            updates: (0..100)
                .map(|i| BookUpdate {
                    side: crate::book::Side::Bid,
                    price: Price::from_raw(100 + i).unwrap(),
                    kind: UpdateKind::Set(Qty::from_raw(1).unwrap()),
                })
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            ..Default::default()
        };
        assert_eq!(batch.updates.len(), 100);
        let ev = FeedEvent::BookLarge(Box::new(batch));
        assert_eq!(
            core::mem::size_of_val(&ev),
            core::mem::size_of::<FeedEvent>()
        );
        match ev {
            FeedEvent::BookLarge(b) => assert_eq!(b.updates.len(), 100),
            _ => panic!("wrong variant"),
        }
    }
}
