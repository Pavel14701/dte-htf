//! Cross-venue exposure tracking (`HTF_PLAN` III.3.4: "Exposure по
//! инструментам / биржам / контурам").
//!
//! A plain reporting/slow-contour accumulator — deliberately a
//! [`BTreeMap`]: iteration is in sorted venue-name order, so every report
//! and total is bit-for-bit deterministic (the hot path never touches
//! this type; the crate-wide no-`HashMap` rule is about *iteration-order
//! nondeterminism*, which sorted iteration does not have).
//!
//! Units are caller-decided and passed through verbatim; the rest of the
//! crate uses **1e-10 USDT** raw notional (price scale 1e-4 × qty scale
//! 1e-6), which is what [`ExposureTracker::total_exposure`] sums with
//! saturating arithmetic — a sum overflow must degrade to a huge number
//! that trips downstream limits, never panic or wrap negative.

use std::collections::BTreeMap;

/// Per-venue exposure snapshot.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct VenueExposure {
    /// Signed notional accumulator (long positive, short negative; the
    /// *gross* figure across venues is what matters when correlations go
    /// to 1 — see [`crate::stress`]).
    pub notional_raw: i128,
    /// Orders sent against this venue (monotonic counter).
    pub orders: u32,
    /// Last update, caller-supplied ns time (no wall-clock here).
    pub last_update_ns: i64,
}

/// Cross-venue exposure tracker.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExposureTracker {
    venues: BTreeMap<String, VenueExposure>,
}

impl ExposureTracker {
    /// Empty tracker.
    pub fn new() -> ExposureTracker {
        ExposureTracker::default()
    }

    /// Add a signed notional delta for `venue` (a fill, a mark-to-market
    /// update, or a flatten — negative delta). Creates the venue entry on
    /// first touch. Saturating: overflow cannot wrap. Allocates the key
    /// on first touch of a new venue only (slow contour, never the order
    /// path).
    pub fn record_notional(&mut self, venue: &str, delta_raw: i128, now_ns: i64) {
        let e = self.venues.entry(venue.to_owned()).or_default();
        e.notional_raw = e.notional_raw.saturating_add(delta_raw);
        e.last_update_ns = now_ns;
    }

    /// Count one order sent to `venue` (allocates on first touch of a
    /// new venue only).
    pub fn record_order(&mut self, venue: &str, now_ns: i64) {
        let e = self.venues.entry(venue.to_owned()).or_default();
        e.orders = e.orders.saturating_add(1);
        e.last_update_ns = now_ns;
    }

    /// Snapshot of one venue, `None` if never touched.
    pub fn venue(&self, name: &str) -> Option<&VenueExposure> {
        self.venues.get(name)
    }

    /// All venues with exposure, sorted by name (deterministic order).
    pub fn venues(&self) -> impl Iterator<Item = (&str, &VenueExposure)> {
        self.venues.iter().map(|(k, v)| (k.as_str(), v))
    }

    /// Number of tracked venues.
    pub fn len(&self) -> usize {
        self.venues.len()
    }

    /// Whether nothing is tracked.
    pub fn is_empty(&self) -> bool {
        self.venues.is_empty()
    }

    /// Combined signed notional across all venues (saturating sum).
    /// Note the sign convention: a hedged book (`+X` here, `−X` there)
    /// sums to 0 — under correlation stress that hedge is *assumed* to
    /// fail; `crate::stress::correlation_stress` prices that scenario.
    pub fn total_exposure(&self) -> i128 {
        let mut total = 0i128;
        for v in self.venues.values() {
            total = total.saturating_add(v.notional_raw);
        }
        total
    }

    /// Total order count across venues (saturating sum).
    pub fn total_orders(&self) -> u32 {
        let mut total = 0u32;
        for v in self.venues.values() {
            total = total.saturating_add(v.orders);
        }
        total
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flatten_reduces_notional_and_orders_accumulate() {
        let mut t = ExposureTracker::new();
        t.record_order("bybit", 100);
        t.record_order("bybit", 110);
        t.record_notional("bybit", 400_000_000_000, 120); // +$40k
        t.record_order("bybit", 130);
        t.record_notional("bybit", -400_000_000_000, 140); // flatten
        let bybit = t.venue("bybit").unwrap();
        assert_eq!(bybit.notional_raw, 0);
        assert_eq!(bybit.orders, 3);
        assert_eq!(bybit.last_update_ns, 140);
        assert!(t.venue("okx").is_none());
        assert_eq!(t.total_exposure(), 0);
        assert_eq!(t.total_orders(), 3);
    }

    #[test]
    fn saturating_sum_never_wraps() {
        let mut t = ExposureTracker::new();
        t.record_notional("a", i128::MAX, 0);
        t.record_notional("b", 1_000, 0);
        assert_eq!(t.total_exposure(), i128::MAX, "overflow saturates high");
        let mut t = ExposureTracker::new();
        t.record_notional("a", i128::MIN, 0);
        t.record_notional("b", -1_000, 0);
        assert_eq!(t.total_exposure(), i128::MIN, "overflow saturates low");
    }
}
