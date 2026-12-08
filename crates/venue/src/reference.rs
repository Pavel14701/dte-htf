//! Cross-venue reference price (PR 3b, gate «reference price доступен»,
//! `HTF_PLAN` I.2 fair-value input).
//!
//! v1 semantics — deliberately simple and documented:
//! * per venue the input is the best bid/ask quote of the venue's local
//!   book (top of book), stamped with the adapter's [`MonotonicNs`] local
//!   receive time;
//! * venue mid = `(bid + ask) / 2`, **integer floor** at raw fixed scale
//!   (checked arithmetic — a corrupt quote clamps into `None`, never
//!   wraps);
//! * [`ReferencePrice::reference_mid`] returns the **equal-weight mean of
//!   the venue mids** only while **every** tracked venue quote is fresh
//!   (`local_now_ns - local_ns <= stale_after_ns`); any stale or missing
//!   venue → `None` (the strategy must never average over a hole);
//! * staleness is measured on the **local** monotonic clock only —
//!   exchange timestamps never gate freshness (venues stamp at different
//!   cadences; mixing clocks would silently widen the gate).
//!
//! Downstream weighting (inverse-variance, `HTF_PLAN` II) is intentionally
//! **not** here: v1 keeps the combiner simple, deterministic and testable;
//! the struct is the seam the strategy runtime consumes.

use dte_core::fixed::{Price, Qty};

use crate::feed::{VenueId, MAX_REFERENCE_VENUES};

/// One venue's latest top-of-book quote as consumed by the reference
/// combiner.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct ReferenceQuote {
    /// Best bid.
    pub bid: Price,
    /// Best bid size (context for weighting in Part II; unused by the v1
    /// equal-weight combiner).
    pub bid_qty: Qty,
    /// Best ask.
    pub ask: Price,
    /// Best ask size.
    pub ask_qty: Qty,
    /// Local monotonic receive stamp, ns (`Ts::local_ns` semantics).
    pub local_ns: i64,
    /// Exchange book-generation time, ms (`0` when the caller does not
    /// supply one — see [`ReferencePrice::update_with_exchange`]).
    pub ts_exchange_ms: i64,
}

/// The combined reference mid over the tracked venues.
///
/// `per_venue_mid_raw` is ordered by ascending [`VenueId`] — deterministic
/// for replay/logs.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct ReferenceMid {
    /// Equal-weight integer mean of the venue mids (raw fixed units).
    pub combined_raw: i64,
    /// How many venues were combined (== [`MAX_REFERENCE_VENUES`]; the
    /// combiner refuses partial venue sets).
    pub venues: u8,
    /// `(venue, mid_raw)` per contributing venue, ascending venue id.
    pub per_venue_mid_raw: [(VenueId, i64); MAX_REFERENCE_VENUES],
}

/// Latest top-of-book per venue + the equal-weight reference mid.
///
/// Tracks up to [`MAX_REFERENCE_VENUES`] venues in fixed slots (no heap).
/// A venue update replaces its own slot; a venue beyond the tracked set
/// replaces the **stalest** slot (documented v1 policy: the two most
/// recently updated venues are the tracked set).
#[derive(Clone, Debug, Default)]
pub struct ReferencePrice {
    slots: [Option<(VenueId, ReferenceQuote)>; MAX_REFERENCE_VENUES],
}

impl ReferencePrice {
    /// Empty combiner.
    pub fn new() -> ReferencePrice {
        ReferencePrice {
            slots: [None, None],
        }
    }

    /// Feed one venue's top-of-book quote (stamped with the caller's
    /// monotonic local time). Same-venue updates replace; the quote is
    /// taken verbatim (the adapter owns bid/ask selection).
    pub fn update(&mut self, venue: VenueId, bid: (Price, Qty), ask: (Price, Qty), local_ns: i64) {
        self.update_with_exchange(venue, bid, ask, local_ns, 0);
    }

    /// [`Self::update`] plus the venue's book-generation time — the seam
    /// the OKX/Bybit adapters use when the books push carries its own
    /// `ts` (stored for latency accounting, never used for staleness).
    pub fn update_with_exchange(
        &mut self,
        venue: VenueId,
        bid: (Price, Qty),
        ask: (Price, Qty),
        local_ns: i64,
        ts_exchange_ms: i64,
    ) {
        let quote = ReferenceQuote {
            bid: bid.0,
            bid_qty: bid.1,
            ask: ask.0,
            ask_qty: ask.1,
            local_ns,
            ts_exchange_ms,
        };
        // Same venue → replace its slot.
        for slot in &mut self.slots {
            if matches!(slot, Some((v, _)) if *v == venue) {
                *slot = Some((venue, quote));
                return;
            }
        }
        // New venue → first empty slot…
        for slot in &mut self.slots {
            if slot.is_none() {
                *slot = Some((venue, quote));
                return;
            }
        }
        // …or evict the stalest slot (v1 tracks the two freshest venues).
        let oldest = self
            .slots
            .iter()
            .enumerate()
            .min_by_key(|(_, s)| s.map(|(_, q)| q.local_ns).unwrap_or(i64::MIN))
            .map(|(i, _)| i)
            .unwrap_or(0);
        self.slots[oldest] = Some((venue, quote));
    }

    /// Latest quote observed for `venue`.
    pub fn quote(&self, venue: VenueId) -> Option<ReferenceQuote> {
        self.slots
            .iter()
            .find_map(|s| matches!(s, Some((v, _)) if *v == venue).then(|| s.unwrap().1))
    }

    /// Equal-weight reference mid over **all** tracked venues.
    ///
    /// `None` unless exactly [`MAX_REFERENCE_VENUES`] venues are known and
    /// every one of them is fresh at `local_now_ns` (any stale venue makes
    /// the whole reference unusable — averaging over a hole would silently
    /// bias the fair value). Arithmetic is checked: a corrupt quote yields
    /// `None`, never a wrap.
    pub fn reference_mid(&self, local_now_ns: i64, stale_after_ns: i64) -> Option<ReferenceMid> {
        // Gather live slots (venue asc).
        let mut live: [(VenueId, ReferenceQuote); MAX_REFERENCE_VENUES] =
            [(VenueId(0), ReferenceQuote::EMPTY); MAX_REFERENCE_VENUES];
        let mut n = 0usize;
        for (v, q) in self.slots.iter().flatten() {
            live[n] = (*v, *q);
            n += 1;
        }
        if n < MAX_REFERENCE_VENUES {
            return None; // incomplete venue set — refuse, never average
        }
        live[..n].sort_by_key(|(v, _)| v.0);

        let mut mids = [(VenueId(0), 0i64); MAX_REFERENCE_VENUES];
        for i in 0..n {
            let (v, q) = live[i];
            if local_now_ns.saturating_sub(q.local_ns) > stale_after_ns {
                return None; // any stale venue invalidates the reference
            }
            let spread = q.ask.raw().checked_sub(q.bid.raw())?;
            if spread < 0 {
                return None; // crossed book — corrupt quote, refuse
            }
            // Integer floor mid: bid + (spread)/2 at raw scale, checked.
            let mid = q.bid.raw().checked_add(spread / 2)?;
            mids[i] = (v, mid);
        }
        let mut sum: i64 = 0;
        for (_, m) in &mids {
            sum = sum.checked_add(*m)?;
        }
        Some(ReferenceMid {
            combined_raw: sum / MAX_REFERENCE_VENUES as i64,
            venues: n as u8,
            per_venue_mid_raw: mids,
        })
    }

    /// Newest local_ns among tracked quotes (`None` before the first
    /// update) — observability for data-quality metrics.
    pub fn last_update_ns(&self) -> Option<i64> {
        self.slots.iter().flatten().map(|(_, q)| q.local_ns).max()
    }
}

impl ReferenceQuote {
    /// Placeholder for the fixed-size scratch array in
    /// [`ReferencePrice::reference_mid`] (never observable).
    const EMPTY: ReferenceQuote = ReferenceQuote {
        bid: Price::ZERO,
        bid_qty: Qty::ZERO,
        ask: Price::ZERO,
        ask_qty: Qty::ZERO,
        local_ns: 0,
        ts_exchange_ms: 0,
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(raw: i64) -> Price {
        Price::from_raw(raw).expect("price > 0")
    }

    fn q(raw: i64) -> Qty {
        Qty::from_raw(raw).expect("qty >= 0")
    }

    #[test]
    fn two_venues_combine_equal_weight() {
        let mut rp = ReferencePrice::new();
        let bybit = VenueId::BYBIT;
        let okx = VenueId::REFERENCE;
        // Bybit: bid 100.00, ask 100.02 → mid 100.01 = 1_000_010 raw.
        rp.update(bybit, (p(1_000_000), q(1)), (p(1_000_200), q(2)), 1000);
        // OKX: bid 200.00, ask 200.04 → mid 200.02 = 2_000_200 raw.
        rp.update(okx, (p(2_000_000), q(3)), (p(2_000_400), q(4)), 1001);

        let mid = rp.reference_mid(1002, 10_000).expect("both fresh");
        assert_eq!(mid.venues, 2);
        // Ascending venue id order: BYBIT(1) then REFERENCE(2).
        assert_eq!(mid.per_venue_mid_raw[0], (bybit, 1_000_100));
        assert_eq!(mid.per_venue_mid_raw[1], (okx, 2_000_200));
        // Equal-weight mean, integer floor: (1_000_100 + 2_000_200)/2.
        assert_eq!(mid.combined_raw, 1_500_150);
    }

    #[test]
    fn one_stale_venue_invalidates_whole_reference() {
        let mut rp = ReferencePrice::new();
        rp.update(
            VenueId::BYBIT,
            (p(1_000_000), q(1)),
            (p(1_000_200), q(1)),
            1000,
        );
        rp.update(
            VenueId::REFERENCE,
            (p(2_000_000), q(1)),
            (p(2_000_200), q(1)),
            1000,
        );
        let stale_after = 5_000;
        assert!(rp.reference_mid(6_000, stale_after).is_some());
        // Bybit goes silent past the threshold: the reference is refused
        // entirely (no partial averaging).
        assert!(rp.reference_mid(6_001, stale_after).is_none());
        // Refreshing only Bybit does NOT restore it — OKX is now stale too.
        rp.update(
            VenueId::BYBIT,
            (p(1_000_100), q(1)),
            (p(1_000_300), q(1)),
            6_002,
        );
        assert!(rp.reference_mid(6_003, stale_after).is_none());
        // Refreshing OKX as well restores the reference.
        rp.update(
            VenueId::REFERENCE,
            (p(2_000_100), q(1)),
            (p(2_000_300), q(1)),
            6_004,
        );
        let mid = rp
            .reference_mid(6_005, stale_after)
            .expect("both fresh again");
        assert_eq!(mid.per_venue_mid_raw[0].1, 1_000_200);
        assert_eq!(mid.per_venue_mid_raw[1].1, 2_000_200);
    }

    #[test]
    fn same_venue_update_replaces_not_appends() {
        let mut rp = ReferencePrice::new();
        rp.update(
            VenueId::BYBIT,
            (p(1_000_000), q(1)),
            (p(1_000_200), q(1)),
            1000,
        );
        rp.update(
            VenueId::BYBIT,
            (p(1_000_000), q(9)),
            (p(1_000_200), q(9)),
            2000,
        );
        // Only one BYBIT slot, holding the latest quote.
        let qt = rp.quote(VenueId::BYBIT).expect("quote kept");
        assert_eq!(qt.bid_qty, q(9));
        assert_eq!(qt.local_ns, 2000);
        // Second slot still empty → no reference yet.
        assert!(rp.reference_mid(3000, 10_000).is_none());
        assert_eq!(rp.last_update_ns(), Some(2000));
    }

    #[test]
    fn incomplete_venue_set_refuses() {
        let mut rp = ReferencePrice::new();
        assert!(rp.reference_mid(0, 1_000).is_none());
        rp.update(
            VenueId::BYBIT,
            (p(1_000_000), q(1)),
            (p(1_000_200), q(1)),
            0,
        );
        assert!(rp.reference_mid(0, 1_000).is_none());
    }

    #[test]
    fn third_venue_evicts_stalest_slot() {
        let mut rp = ReferencePrice::new();
        rp.update(VenueId(1), (p(1_000_000), q(1)), (p(1_000_200), q(1)), 1000);
        rp.update(VenueId(2), (p(2_000_000), q(1)), (p(2_000_200), q(1)), 2000);
        // Venue 3 arrives: venue 1 (older stamp) is evicted.
        rp.update(VenueId(3), (p(3_000_000), q(1)), (p(3_000_200), q(1)), 3000);
        assert!(rp.quote(VenueId(1)).is_none());
        assert!(rp.quote(VenueId(2)).is_some());
        assert!(rp.quote(VenueId(3)).is_some());
        let mid = rp.reference_mid(3001, 10_000).expect("two fresh venues");
        assert_eq!(mid.per_venue_mid_raw[0], (VenueId(2), 2_000_100));
        assert_eq!(mid.per_venue_mid_raw[1], (VenueId(3), 3_000_100));
        assert_eq!(mid.combined_raw, 2_500_100);
    }

    #[test]
    fn crossed_or_corrupt_quote_refuses_not_panics() {
        let mut rp = ReferencePrice::new();
        // Crossed book (ask < bid) on one venue → None for the reference.
        rp.update(
            VenueId::BYBIT,
            (p(2_000_000), q(1)),
            (p(1_000_000), q(1)),
            0,
        );
        rp.update(
            VenueId::REFERENCE,
            (p(2_000_000), q(1)),
            (p(2_000_200), q(1)),
            0,
        );
        assert!(rp.reference_mid(1, 10_000).is_none());
        // Extreme magnitudes: checked math clamps to None, no wrap.
        let mut rp = ReferencePrice::new();
        let max = Price::from_raw(i64::MAX).unwrap_or(Price::ZERO);
        rp.update(VenueId::BYBIT, (max, q(0)), (max, q(0)), 0);
        rp.update(VenueId::REFERENCE, (max, q(0)), (max, q(0)), 0);
        // bid + spread/2 at i64::MAX: checked — either Some(sane) or None,
        // never a wrapped negative mid.
        if let Some(m) = rp.reference_mid(1, 10_000) {
            assert!(m.combined_raw > 0);
        }
    }

    #[test]
    fn update_with_exchange_keeps_wire_ts() {
        let mut rp = ReferencePrice::new();
        rp.update_with_exchange(
            VenueId::REFERENCE,
            (p(1_000_000), q(1)),
            (p(1_000_200), q(1)),
            42,
            1_796_600_000_123,
        );
        let qt = rp.quote(VenueId::REFERENCE).expect("quote");
        assert_eq!(qt.ts_exchange_ms, 1_796_600_000_123);
        assert_eq!(qt.local_ns, 42);
    }
}
