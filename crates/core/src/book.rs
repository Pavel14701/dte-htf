//! Flat L2 order book (`HTF_PLAN` I.3).
//!
//! * Each side is a **fixed array** kept sorted best-first: bids descending,
//!   asks ascending. Binary search insert/update/remove, `copy_within` shifts.
//!   No `HashMap`/`BTreeMap` on the hot path (runtime rule, III.1).
//! * Absolute (`Set`) and incremental (`Add`) update semantics are distinct
//!   operations — "absolute vs delta строго по спеке биржи". Bybit L2 deltas
//!   are absolute (`Set`); the adapter decides.
//! * `Set`/`Add` of zero (or add crossing zero) removes the level —
//!   "zero-qty = delete".
//! * **Truncated depth**: when the tracked window is full and an update
//!   concerns a price beyond the worst tracked level, the update is ignored
//!   and the side is marked truncated — we never fabricate depth we have not
//!   seen. `state_hash` includes the flag, so a truncated book and a full
//!   non-truncated book never collide.
//! * Determinism: integer-only ops, arrays only, no iteration-order
//!   dependence. [`OrderBook::state_hash`] is a pure function of the event
//!   sequence — the replay determinism gate hashes book state after every
//!   N events and compares bit-for-bit across runs/toolchains (I.4).

use crate::fixed::{Price, Qty};

/// Tracked depth per side (Bybit L200 stream fits exactly).
pub const MAX_LEVELS: usize = 200;

/// Book side.
#[derive(Copy, Clone, PartialEq, Eq, Debug, Default)]
pub enum Side {
    /// Buy side.
    #[default]
    Bid,
    /// Sell side.
    Ask,
}

impl Side {
    /// Opposite side.
    #[inline]
    pub const fn opposite(self) -> Side {
        match self {
            Side::Bid => Side::Ask,
            Side::Ask => Side::Bid,
        }
    }
}

/// Why an apply was rejected.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum BookError {
    /// Price ≤ 0 or qty < 0 — venue schema violation, surfaces loudly.
    InvalidInput,
    /// Checked integer overflow while applying a delta — data anomaly.
    Overflow,
}

/// Per-update outcome; aggregated by the recorder into data-quality metrics
/// (I.1: inter-arrival, cancel share, truncation share).
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum ApplyOutcome {
    /// New level entered the tracked window.
    Inserted,
    /// Existing level changed size (absolute or delta).
    Updated,
    /// Level removed (zero qty).
    Removed,
    /// Delete of a level we do not track — benign no-op.
    NoopDeleteUnknown,
    /// Update beyond the tracked window while full; side marked truncated.
    IgnoredTruncated,
    /// Insert evicted the worst tracked level (window slide).
    InsertedDroppedWorst,
}

/// One side of the book: fixed-capacity, best-first sorted array.
///
/// **Field-addition contract** (`docs/invariants.md` D1): every field MUST
/// participate in [`BookSide::state_hash`] AND get a mutation line in the
/// unit test `state_hash_covers_all_fields` in the same PR — the hash is
/// the replay determinism anchor; a field missing from either silently
/// weakens «bit-identical replay».
#[derive(Clone)]
pub struct BookSide {
    prices: [i64; MAX_LEVELS],
    qtys: [i64; MAX_LEVELS],
    len: usize,
    total_qty: i64,
    truncated: bool,
    is_bid: bool,
}

impl BookSide {
    /// Empty side for `side`.
    pub fn new(side: Side) -> BookSide {
        BookSide {
            prices: [0; MAX_LEVELS],
            qtys: [0; MAX_LEVELS],
            len: 0,
            total_qty: 0,
            truncated: false,
            is_bid: side == Side::Bid,
        }
    }

    /// Whether this side is bids.
    #[inline]
    pub const fn is_bid(&self) -> bool {
        self.is_bid
    }

    /// Number of tracked levels.
    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Whether no levels are tracked.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// True if updates outside the tracked window have been observed.
    #[inline]
    pub const fn truncated(&self) -> bool {
        self.truncated
    }

    /// Sum of tracked quantities (maintained incrementally, verified by
    /// `check_invariants`).
    #[inline]
    pub const fn total_qty(&self) -> i64 {
        self.total_qty
    }

    /// Best price (index 0) and its qty.
    #[inline]
    pub fn best(&self) -> Option<(i64, i64)> {
        if self.len == 0 {
            None
        } else {
            Some((self.prices[0], self.qtys[0]))
        }
    }

    /// `i`-th level (0 = best), if present.
    #[inline]
    pub fn level(&self, i: usize) -> Option<(i64, i64)> {
        if i < self.len {
            Some((self.prices[i], self.qtys[i]))
        } else {
            None
        }
    }

    /// Wipes all levels (used before a snapshot replay).
    pub fn clear(&mut self) {
        self.len = 0;
        self.total_qty = 0;
        self.truncated = false;
    }

    /// Ordering direction: bids want descending, asks ascending.
    #[inline]
    fn better(a: i64, b: i64, is_bid: bool) -> bool {
        if is_bid {
            a > b
        } else {
            a < b
        }
    }

    /// Binary search: `Ok(i)` exact hit, `Err(i)` insertion point that keeps
    /// best-first order.
    fn find(&self, price: i64) -> Result<usize, usize> {
        let mut lo = 0usize;
        let mut hi = self.len;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let p = self.prices[mid];
            // exact match?
            if p == price {
                return Ok(mid);
            }
            if Self::better(p, price, self.is_bid) {
                // p is better than target: target lies to the right
                lo = mid + 1;
            } else {
                // target is better than p: lies to the left
                hi = mid;
            }
        }
        Err(lo)
    }

    /// Absolute update: set `price` level to exactly `qty` (0 = delete).
    pub fn set_level(&mut self, price: i64, qty: i64) -> Result<ApplyOutcome, BookError> {
        if price <= 0 || qty < 0 {
            return Err(BookError::InvalidInput);
        }
        if qty == 0 {
            if let Ok(i) = self.find(price) {
                self.remove_at(i)?;
                return Ok(ApplyOutcome::Removed);
            }
            return Ok(ApplyOutcome::NoopDeleteUnknown);
        }
        match self.find(price) {
            Ok(i) => {
                // Checked math BEFORE mutation — state stays intact on error.
                let new_total = self
                    .total_qty
                    .checked_add(qty)
                    .and_then(|v| v.checked_sub(self.qtys[i]))
                    .ok_or(BookError::Overflow)?;
                self.total_qty = new_total;
                self.qtys[i] = qty;
                Ok(ApplyOutcome::Updated)
            }
            Err(pos) => self.insert_at(pos, price, qty),
        }
    }

    /// Incremental update: add `delta` to `price` level; result ≤ 0 removes.
    /// A positive delta on an unknown level inserts it (delta streams carry
    /// the full view of tracked depth).
    pub fn add_delta(&mut self, price: i64, delta: i64) -> Result<ApplyOutcome, BookError> {
        if price <= 0 {
            return Err(BookError::InvalidInput);
        }
        match self.find(price) {
            Ok(i) => {
                let new_qty = self.qtys[i].checked_add(delta).ok_or(BookError::Overflow)?;
                if new_qty < 0 {
                    return Err(BookError::InvalidInput);
                }
                if new_qty == 0 {
                    self.remove_at(i)?;
                    return Ok(ApplyOutcome::Removed);
                }
                let new_total = self
                    .total_qty
                    .checked_add(new_qty)
                    .and_then(|v| v.checked_sub(self.qtys[i]))
                    .ok_or(BookError::Overflow)?;
                self.total_qty = new_total;
                self.qtys[i] = new_qty;
                Ok(ApplyOutcome::Updated)
            }
            Err(pos) => {
                if delta <= 0 {
                    return Ok(ApplyOutcome::NoopDeleteUnknown);
                }
                self.insert_at(pos, price, delta)
            }
        }
    }

    /// Insert at sorted position `pos`, respecting the tracked window.
    fn insert_at(&mut self, pos: usize, price: i64, qty: i64) -> Result<ApplyOutcome, BookError> {
        let evict = self.len == MAX_LEVELS;
        if evict {
            let worst = self.prices[self.len - 1];
            // Worse than (or equal to) the worst tracked level → outside view.
            if !Self::better(price, worst, self.is_bid) {
                self.truncated = true;
                return Ok(ApplyOutcome::IgnoredTruncated);
            }
        }
        // Checked math BEFORE any mutation — state stays intact on error.
        // Eviction: subtract the evicted level, add the new one, in one
        // checked chain; plain insert: add only.
        let new_total = if evict {
            self.total_qty
                .checked_sub(self.qtys[self.len - 1])
                .and_then(|v| v.checked_add(qty))
                .ok_or(BookError::Overflow)?
        } else {
            self.total_qty.checked_add(qty).ok_or(BookError::Overflow)?
        };
        if evict {
            // Slide the window: evict worst, free a slot at the end.
            self.len -= 1;
            self.truncated = true;
            // `pos` cannot be beyond the old end after eviction (price is
            // better than worst), so shifting below is always valid.
        }
        debug_assert!(pos <= self.len, "insert position out of window");
        if pos < self.len {
            self.prices.copy_within(pos..self.len, pos + 1);
            self.qtys.copy_within(pos..self.len, pos + 1);
        }
        self.prices[pos] = price;
        self.qtys[pos] = qty;
        self.len += 1;
        self.total_qty = new_total;
        Ok(if evict {
            ApplyOutcome::InsertedDroppedWorst
        } else {
            ApplyOutcome::Inserted
        })
    }

    /// Remove level at index `i`, shifting the tail left.
    fn remove_at(&mut self, i: usize) -> Result<(), BookError> {
        debug_assert!(i < self.len);
        let new_total = self
            .total_qty
            .checked_sub(self.qtys[i])
            .ok_or(BookError::Overflow)?;
        if i + 1 < self.len {
            self.prices.copy_within(i + 1..self.len, i);
            self.qtys.copy_within(i + 1..self.len, i);
        }
        self.len -= 1;
        self.total_qty = new_total;
        Ok(())
    }

    /// Structural invariants: sorted best-first, positive qtys, incremental
    /// total equals recomputed total.
    pub fn check_invariants(&self) -> Result<(), &'static str> {
        let mut sum = 0i64;
        for i in 0..self.len {
            if self.qtys[i] <= 0 {
                return Err("non-positive qty in book");
            }
            if i + 1 < self.len {
                if Self::better(self.prices[i + 1], self.prices[i], self.is_bid) {
                    return Err("levels out of order");
                }
                if self.prices[i] == self.prices[i + 1] {
                    return Err("duplicate price level");
                }
            }
            sum = sum
                .checked_add(self.qtys[i])
                .ok_or("total qty overflow in recompute")?;
        }
        if sum != self.total_qty {
            return Err("incremental total does not match recomputed sum");
        }
        Ok(())
    }

    /// FNV-1a over structure: side flag, len, (price, qty) pairs, total,
    /// truncated flag. Pure function of content — the determinism anchor.
    /// **Every field of `BookSide` participates** — enforced by the unit
    /// test `state_hash_covers_all_fields` below; a new field without a
    /// hash line fails that test.
    pub fn state_hash(&self, mut h: u64) -> u64 {
        h = hash_u64(h, self.is_bid as u64);
        h = hash_u64(h, self.len as u64);
        for i in 0..self.len {
            h = hash_u64(h, self.prices[i] as u64);
            h = hash_u64(h, self.qtys[i] as u64);
        }
        h = hash_u64(h, self.total_qty as u64);
        h = hash_u64(h, self.truncated as u64);
        h
    }
}

#[inline]
fn hash_u64(mut h: u64, v: u64) -> u64 {
    for shift in (0..64).step_by(8) {
        h ^= (v >> shift) as u8 as u64;
        h = h.wrapping_mul(0x0100_0000_01b3); // FNV-1a 64-bit prime
    }
    h
}

/// L2 top-of-book-window container for one symbol.
#[derive(Clone)]
pub struct OrderBook {
    bids: BookSide,
    asks: BookSide,
}

impl OrderBook {
    /// Empty book.
    pub fn new() -> OrderBook {
        OrderBook {
            bids: BookSide::new(Side::Bid),
            asks: BookSide::new(Side::Ask),
        }
    }

    /// Bid side.
    #[inline]
    pub fn bids(&self) -> &BookSide {
        &self.bids
    }

    /// Ask side.
    #[inline]
    pub fn asks(&self) -> &BookSide {
        &self.asks
    }

    /// Reset both sides (snapshot replay / reconnect).
    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
    }

    /// Absolute set (`price_raw` in fixed units, `qty_raw` in fixed units).
    #[inline]
    pub fn set_level(
        &mut self,
        side: Side,
        price_raw: i64,
        qty_raw: i64,
    ) -> Result<ApplyOutcome, BookError> {
        match side {
            Side::Bid => self.bids.set_level(price_raw, qty_raw),
            Side::Ask => self.asks.set_level(price_raw, qty_raw),
        }
    }

    /// Incremental add.
    #[inline]
    pub fn add_delta(
        &mut self,
        side: Side,
        price_raw: i64,
        delta_raw: i64,
    ) -> Result<ApplyOutcome, BookError> {
        match side {
            Side::Bid => self.bids.add_delta(price_raw, delta_raw),
            Side::Ask => self.asks.add_delta(price_raw, delta_raw),
        }
    }

    /// Typed helpers used by event application.
    #[inline]
    pub fn apply_set(
        &mut self,
        side: Side,
        price: Price,
        qty: Qty,
    ) -> Result<ApplyOutcome, BookError> {
        self.set_level(side, price.raw(), qty.raw())
    }

    /// Typed delta application.
    #[inline]
    pub fn apply_add(
        &mut self,
        side: Side,
        price: Price,
        delta: Qty,
    ) -> Result<ApplyOutcome, BookError> {
        self.add_delta(side, price.raw(), delta.raw())
    }

    /// Best bid price.
    #[inline]
    pub fn best_bid(&self) -> Option<Price> {
        self.bids.best().map(|(p, _)| Price::from_raw_valid(p))
    }

    /// Best bid qty.
    #[inline]
    pub fn best_bid_qty(&self) -> Option<Qty> {
        self.bids.best().map(|(_, q)| Qty::from_raw_valid(q))
    }

    /// Best ask price.
    #[inline]
    pub fn best_ask(&self) -> Option<Price> {
        self.asks.best().map(|(p, _)| Price::from_raw_valid(p))
    }

    /// Best ask qty.
    #[inline]
    pub fn best_ask_qty(&self) -> Option<Qty> {
        self.asks.best().map(|(_, q)| Qty::from_raw_valid(q))
    }

    /// `bid_raw + ask_raw` when both sides are live (halve at the caller to
    /// stay in integers — mid can be a half-tick). Checked: a corrupted feed
    /// must surface as `None`, never wrap.
    #[inline]
    pub fn mid_x2_raw(&self) -> Option<i64> {
        self.best_bid()?.raw().checked_add(self.best_ask()?.raw())
    }

    /// Crossed/locked book: `best_bid >= best_ask` while both exist.
    /// Acceptance criterion "кросс-книга 0" counts these.
    #[inline]
    pub fn is_crossed(&self) -> bool {
        match (self.best_bid(), self.best_ask()) {
            (Some(b), Some(a)) => b.raw() >= a.raw(),
            _ => false,
        }
    }

    /// Structural invariants only: per-side sortedness, positive qtys,
    /// incremental totals. Holds for **any** op sequence — including hostile
    /// ones. Does **not** judge cross-side semantics.
    pub fn check_structural(&self) -> Result<(), &'static str> {
        self.bids.check_invariants()?;
        self.asks.check_invariants()?;
        Ok(())
    }

    /// Structural + well-formed single-venue semantics (`!is_crossed`).
    /// Use in the replay validator / adapters where a well-formed feed is
    /// the contract; a transient cross during snapshot-replace is a
    /// data-quality event, not a structural corruption.
    pub fn check_well_formed(&self) -> Result<(), &'static str> {
        self.check_structural()?;
        if self.is_crossed() {
            return Err("crossed book");
        }
        Ok(())
    }

    /// Chain hash over both sides; pure in the event sequence.
    pub fn state_hash(&self) -> u64 {
        let h = self.bids.state_hash(0xcbf2_9ce4_8422_2325);
        self.asks.state_hash(h)
    }
}

impl Default for OrderBook {
    fn default() -> Self {
        OrderBook::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: i64 = 100; // 1 tick = 0.01 (ETH-like) in price raw units

    #[test]
    fn set_and_remove_levels() {
        let mut b = OrderBook::new();
        assert_eq!(
            b.set_level(Side::Ask, 10 * T, 5).unwrap(),
            ApplyOutcome::Inserted
        );
        assert_eq!(
            b.set_level(Side::Ask, 11 * T, 7).unwrap(),
            ApplyOutcome::Inserted
        );
        assert_eq!(
            b.set_level(Side::Bid, 9 * T, 3).unwrap(),
            ApplyOutcome::Inserted
        );
        assert_eq!(b.best_ask().unwrap().raw(), 10 * T);
        assert_eq!(b.best_bid().unwrap().raw(), 9 * T);
        assert_eq!(b.asks().total_qty(), 12);
        // zero-qty = delete
        assert_eq!(
            b.set_level(Side::Ask, 10 * T, 0).unwrap(),
            ApplyOutcome::Removed
        );
        assert_eq!(b.best_ask().unwrap().raw(), 11 * T);
        // delete of unknown is a benign noop
        assert_eq!(
            b.set_level(Side::Ask, T, 0).unwrap(),
            ApplyOutcome::NoopDeleteUnknown
        );
        b.check_well_formed().unwrap();
    }

    #[test]
    fn absolute_update_overwrites() {
        let mut b = OrderBook::new();
        b.set_level(Side::Bid, 9 * T, 3).unwrap();
        b.set_level(Side::Bid, 9 * T, 10).unwrap();
        assert_eq!(b.best_bid_qty().unwrap().raw(), 10);
        assert_eq!(b.bids().total_qty(), 10);
        b.check_well_formed().unwrap();
    }

    #[test]
    fn add_delta_inserts_and_removes() {
        let mut b = OrderBook::new();
        b.add_delta(Side::Bid, 9 * T, 3).unwrap();
        b.add_delta(Side::Bid, 9 * T, 2).unwrap();
        assert_eq!(b.best_bid_qty().unwrap().raw(), 5);
        b.add_delta(Side::Bid, 9 * T, -5).unwrap();
        assert!(b.bids().is_empty());
        // negative result on unknown level is a noop, on known is an error
        assert_eq!(
            b.add_delta(Side::Bid, 9 * T, -1).unwrap(),
            ApplyOutcome::NoopDeleteUnknown
        );
        b.add_delta(Side::Bid, 9 * T, 1).unwrap();
        assert!(b.add_delta(Side::Bid, 9 * T, -2).is_err());
        b.check_well_formed().unwrap();
    }

    #[test]
    fn sorted_order_best_first() {
        let mut b = OrderBook::new();
        // Separate ranges: asks 11..19, bids 2..9 — a well-formed feed never crosses.
        for p in [15, 12, 17, 11, 19] {
            b.set_level(Side::Ask, p * T, 1).unwrap();
        }
        for p in [9, 4, 7, 2, 6] {
            b.set_level(Side::Bid, p * T, 1).unwrap();
        }
        let asks: Vec<i64> = (0..b.asks().len())
            .map(|i| b.asks().level(i).unwrap().0)
            .collect();
        let bids: Vec<i64> = (0..b.bids().len())
            .map(|i| b.bids().level(i).unwrap().0)
            .collect();
        assert_eq!(
            asks,
            vec![11, 12, 15, 17, 19]
                .into_iter()
                .map(|p| p * T)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            bids,
            vec![9, 7, 6, 4, 2]
                .into_iter()
                .map(|p| p * T)
                .collect::<Vec<_>>()
        );
        assert!(!b.is_crossed());
        b.check_well_formed().unwrap();
    }

    #[test]
    fn truncation_and_window_slide() {
        let mut b = OrderBook::new();
        for i in 0..MAX_LEVELS {
            b.set_level(Side::Ask, (i + 1) as i64 * T, 1).unwrap();
        }
        assert_eq!(b.asks().len(), MAX_LEVELS);
        assert!(!b.asks().truncated());
        // worse than worst → ignored, truncated flag set
        let worst = b.asks().level(MAX_LEVELS - 1).unwrap().0;
        assert_eq!(
            b.set_level(Side::Ask, worst + T, 1).unwrap(),
            ApplyOutcome::IgnoredTruncated
        );
        assert!(b.asks().truncated());
        // better than worst → window slides, worst evicted
        assert_eq!(
            b.set_level(Side::Ask, T / 2, 1).unwrap(),
            ApplyOutcome::InsertedDroppedWorst
        );
        assert_eq!(b.best_ask().unwrap().raw(), T / 2);
        assert_eq!(b.asks().len(), MAX_LEVELS);
        b.check_well_formed().unwrap();
    }

    #[test]
    fn invalid_inputs() {
        let mut b = OrderBook::new();
        assert_eq!(b.set_level(Side::Bid, 0, 1), Err(BookError::InvalidInput));
        assert_eq!(b.set_level(Side::Bid, T, -1), Err(BookError::InvalidInput));
        assert_eq!(b.add_delta(Side::Bid, -1, 1), Err(BookError::InvalidInput));
    }

    #[test]
    fn total_qty_overflow_surfaces_as_error_and_keeps_state() {
        let mut b = OrderBook::new();
        let huge = i64::MAX - 1;
        b.set_level(Side::Bid, T, huge).unwrap();
        // Second level would push total past i64::MAX → explicit Overflow.
        assert_eq!(
            b.set_level(Side::Bid, 2 * T, huge),
            Err(BookError::Overflow)
        );
        // State intact after the failed op (checked math mutates last).
        assert_eq!(b.bids().level(0), Some((T, huge)));
        assert_eq!(b.bids().len(), 1);
        assert_eq!(b.bids().total_qty(), huge);
        b.check_structural().unwrap();

        // Eviction path: full window with large totals, overflow on evict-insert.
        let mut full = OrderBook::new();
        let q = i64::MAX / 4;
        for i in 0..MAX_LEVELS {
            let qty = match i {
                1 | 2 => q, // two large levels: total ≈ MAX/2 + small fillers
                _ => 1,
            };
            full.set_level(Side::Ask, (i + 1) as i64 * T, qty).unwrap();
        }
        full.check_structural().unwrap();
        // Sanity: insert at best evicts the 1-qty worst and adds 1 — fits.
        let best = full.asks().level(0).unwrap().0;
        assert_eq!(
            full.set_level(Side::Ask, best - 1, 1).unwrap(),
            ApplyOutcome::InsertedDroppedWorst
        );
        full.check_structural().unwrap();
        // Overflowing evict-insert: checked chain fails, state intact.
        let best2 = full.asks().level(0).unwrap().0;
        assert_eq!(
            full.set_level(Side::Ask, best2 - 1, i64::MAX - 1),
            Err(BookError::Overflow)
        );
        full.check_structural().unwrap();
    }

    #[test]
    fn mid_x2_checked_not_wrapping() {
        let mut b = OrderBook::new();
        // Both sides near i64::MAX raw prices → checked add returns None, not wrap.
        b.set_level(Side::Bid, i64::MAX - 3, 1).unwrap();
        b.set_level(Side::Ask, i64::MAX - 1, 1).unwrap();
        assert_eq!(b.mid_x2_raw(), None);
        // Normal case still exact.
        let mut n = OrderBook::new();
        n.set_level(Side::Bid, 9 * T, 1).unwrap();
        n.set_level(Side::Ask, 11 * T, 1).unwrap();
        assert_eq!(n.mid_x2_raw(), Some(20 * T));
    }

    #[test]
    fn state_hash_reflects_changes() {
        let mut a = OrderBook::new();
        let mut c = OrderBook::new();
        a.set_level(Side::Bid, 9 * T, 3).unwrap();
        c.set_level(Side::Bid, 9 * T, 3).unwrap();
        assert_eq!(a.state_hash(), c.state_hash());
        c.set_level(Side::Bid, 9 * T, 4).unwrap();
        assert_ne!(a.state_hash(), c.state_hash());
        // truncation flag participates in the hash
        for i in 0..MAX_LEVELS {
            a.set_level(Side::Ask, (i + 1) as i64 * T, 1).unwrap();
        }
        assert_ne!(a.state_hash(), c.state_hash());
    }

    /// AUTHORITATIVE hash-coverage guard (`docs/invariants.md` D1).
    ///
    /// Mutates **every** `BookSide` field directly (unit tests see private
    /// fields) and asserts `state_hash` changes each time. The public-API
    /// variant in `tests/replay_determinism.rs` only exercises behavior —
    /// it CANNOT catch a freshly added field missed in the hash; this test
    /// can, provided it is extended when a field is added. Contract: new
    /// `BookSide`/`OrderBook` field ⇒ add a mutation line here in the same
    /// PR, or «bit-identical replay» becomes a lie.
    #[test]
    fn state_hash_covers_all_fields() {
        fn base_book() -> OrderBook {
            let mut b = OrderBook::new();
            b.set_level(Side::Bid, 900, 5).unwrap();
            b.set_level(Side::Bid, 800, 6).unwrap();
            b.set_level(Side::Ask, 1100, 7).unwrap();
            b.set_level(Side::Ask, 1200, 8).unwrap();
            b
        }
        fn hash_with(f: impl FnOnce(&mut OrderBook)) -> u64 {
            let mut b = base_book();
            f(&mut b);
            b.state_hash()
        }
        let base = hash_with(|_| {});

        // bids.prices / bids.qtys / bids.len / bids.total_qty / bids.truncated
        assert_ne!(base, hash_with(|b| b.bids.prices[0] += 1), "bids.prices");
        assert_ne!(base, hash_with(|b| b.bids.qtys[0] += 1), "bids.qtys");
        assert_ne!(base, hash_with(|b| b.bids.len = 1), "bids.len");
        assert_ne!(base, hash_with(|b| b.bids.total_qty += 7), "bids.total_qty");
        assert_ne!(
            base,
            hash_with(|b| b.bids.truncated = true),
            "bids.truncated"
        );
        // asks.* — the mirror side
        assert_ne!(base, hash_with(|b| b.asks.prices[0] += 1), "asks.prices");
        assert_ne!(base, hash_with(|b| b.asks.qtys[0] += 1), "asks.qtys");
        assert_ne!(base, hash_with(|b| b.asks.len = 1), "asks.len");
        assert_ne!(base, hash_with(|b| b.asks.total_qty += 7), "asks.total_qty");
        assert_ne!(
            base,
            hash_with(|b| b.asks.truncated = true),
            "asks.truncated"
        );
        // is_bid direction flag (side identity participates)
        assert_ne!(base, hash_with(|b| b.bids.is_bid = false), "is_bid");
    }
}
