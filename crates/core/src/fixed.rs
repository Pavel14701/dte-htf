//! Fixed-point monetary primitives (`HTF_PLAN` I.3).
//!
//! All prices and quantities are `i64` with a fixed scale — no floats on the
//! hot path. Venue decimals arrive as strings; [`parse_fixed`] converts them
//! exactly (integer arithmetic only), which is what makes replay
//! bit-for-bit deterministic: the same input string always yields the same
//! raw value on every compiler and platform.
//!
//! Scales chosen for Bybit linear perps (`docs/venue.md` §3) with headroom:
//! * price 1e-4 — covers BTCUSDT tick 0.10 and ETHUSDT tick 0.01, and
//!   leaves room for finer ticks on future venues;
//! * qty 1e-6 — covers BTCUSDT step 0.001 and ETHUSDT step 0.01.

use core::fmt;

/// Price scale: raw unit = 1e-4 of quote currency (0.0001 USDT).
pub const PRICE_SCALE: i64 = 10_000;
/// Quantity scale: raw unit = 1e-6 of base coin (µBTC / µETH).
pub const QTY_SCALE: i64 = 1_000_000;

/// Number of decimal digits encoded by `PRICE_SCALE`.
pub const PRICE_FRAC_DIGITS: u32 = 4;
/// Number of decimal digits encoded by `QTY_SCALE`.
pub const QTY_FRAC_DIGITS: u32 = 6;

/// A parse/overflow error. Carries a static reason; venue code logs it with
/// context (symbol, field, raw string) as a data-quality event.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub struct FixedError(pub &'static str);

impl fmt::Display for FixedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "fixed-point error: {}", self.0)
    }
}

/// Exact decimal-string → i64 conversion at scale `10^frac_digits`.
///
/// Rules:
/// * optional leading `-`;
/// * `int[.frac]`, ASCII digits only (no exponent, no sign inside, no spaces —
///   anything else is a venue-schema anomaly and must surface as an error);
/// * more fractional digits than `frac_digits` is an **error**, not a
///   truncation — silent truncation corrupts replay determinism;
/// * overflow returns [`FixedError`].
pub fn parse_fixed(s: &str, frac_digits: u32) -> Result<i64, FixedError> {
    let b = s.as_bytes();
    let mut i = 0usize;
    let mut neg = false;
    if i < b.len() && b[i] == b'-' {
        neg = true;
        i += 1;
    }
    if i >= b.len() {
        return Err(FixedError("empty or sign-only input"));
    }
    let mut acc: i64 = 0;
    let mut in_frac = false;
    let mut frac_seen: u32 = 0;
    while i < b.len() {
        let c = b[i];
        if c == b'.' {
            if in_frac {
                return Err(FixedError("second decimal point"));
            }
            in_frac = true;
            i += 1;
            continue;
        }
        if !c.is_ascii_digit() {
            return Err(FixedError("non-ASCII-digit character"));
        }
        let d = (c - b'0') as i64;
        if in_frac {
            frac_seen += 1;
            if frac_seen > frac_digits {
                return Err(FixedError("more fractional digits than scale"));
            }
        }
        acc = acc
            .checked_mul(10)
            .and_then(|v| v.checked_add(d))
            .ok_or(FixedError("overflow"))?;
        i += 1;
    }
    for _ in frac_seen..frac_digits {
        acc = acc.checked_mul(10).ok_or(FixedError("overflow"))?;
    }
    Ok(if neg { -acc } else { acc })
}

/// Price, stored as `i64` in units of 1e-4 quote currency.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
pub struct Price(i64);

impl Price {
    /// Sentinel zero (invalid as a live price; used as `Default`).
    pub const ZERO: Price = Price(0);

    /// Wrap a raw value. Valid prices are strictly positive.
    #[inline]
    pub fn from_raw(raw: i64) -> Result<Price, FixedError> {
        if raw <= 0 {
            return Err(FixedError("price must be > 0"));
        }
        Ok(Price(raw))
    }

    /// Exact conversion from a venue decimal string ("47684.5").
    #[inline]
    pub fn from_decimal(s: &str) -> Result<Price, FixedError> {
        Price::from_raw(parse_fixed(s, PRICE_FRAC_DIGITS)?)
    }

    /// Raw scaled integer.
    #[inline]
    pub const fn raw(self) -> i64 {
        self.0
    }

    /// Wrap without validation — crate-internal hot path only. **Trusts the
    /// caller**: the invariant `raw > 0` is enforced at insert time
    /// (`set_level`/`add_delta` validate); debug builds additionally assert
    /// the precondition, release does not (hot path).
    #[inline]
    pub(crate) fn from_raw_valid(raw: i64) -> Price {
        debug_assert!(raw > 0, "book returned non-positive price");
        Price(raw)
    }

    /// Research/adapters only — never on the hot path.
    #[inline]
    pub fn to_f64(self) -> f64 {
        self.0 as f64 / PRICE_SCALE as f64
    }

    /// Checked addition; error on i64 overflow (result stays > 0 by the
    /// `from_raw` check).
    #[inline]
    pub fn checked_add(self, other: Price) -> Result<Price, FixedError> {
        Price::from_raw(
            self.0
                .checked_add(other.0)
                .ok_or(FixedError("price add overflow"))?,
        )
    }

    /// Checked subtraction; error on underflow (negative price invalid).
    #[inline]
    pub fn checked_sub(self, other: Price) -> Result<Price, FixedError> {
        Price::from_raw(
            self.0
                .checked_sub(other.0)
                .ok_or(FixedError("price sub overflow/negative"))?,
        )
    }

    /// Raw notional product in **1e-10 quote units** (price scale 1e-4 ×
    /// qty scale 1e-6) — `i128` intermediate (i64::MAX × i64::MAX fits
    /// comfortably; overflow cannot occur for venue-bounded values).
    /// **This is NOT USDT**: for a quote-currency notional, divide by
    /// 1e10 at the display/reporting boundary only; never on the hot path.
    #[inline]
    pub fn notional_raw(self, qty: Qty) -> i128 {
        self.0 as i128 * qty.raw() as i128
    }

    /// Price value in whole ticks of `tick`, rounding down.
    #[inline]
    pub fn ticks_of(self, tick: Tick) -> i64 {
        self.0 / tick.raw()
    }
}

/// Quantity, stored as `i64` in units of 1e-6 base coin.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
pub struct Qty(i64);

impl Qty {
    /// Zero quantity.
    pub const ZERO: Qty = Qty(0);

    /// Wrap a raw value. Quantities are non-negative.
    #[inline]
    pub fn from_raw(raw: i64) -> Result<Qty, FixedError> {
        if raw < 0 {
            return Err(FixedError("qty must be >= 0"));
        }
        Ok(Qty(raw))
    }

    /// Exact conversion from a venue decimal string ("0.001").
    #[inline]
    pub fn from_decimal(s: &str) -> Result<Qty, FixedError> {
        Qty::from_raw(parse_fixed(s, QTY_FRAC_DIGITS)?)
    }

    /// Raw scaled integer.
    #[inline]
    pub const fn raw(self) -> i64 {
        self.0
    }

    /// Wrap without validation — crate-internal hot path only. **Trusts the
    /// caller**: the invariant `raw ≥ 0` is enforced at insert time; debug
    /// builds additionally assert the precondition, release does not.
    #[inline]
    pub(crate) fn from_raw_valid(raw: i64) -> Qty {
        debug_assert!(raw >= 0, "book returned negative qty");
        Qty(raw)
    }

    /// Research/adapters only.
    #[inline]
    pub fn to_f64(self) -> f64 {
        self.0 as f64 / QTY_SCALE as f64
    }

    /// Whether the quantity is zero.
    #[inline]
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    /// Checked addition; error on i64 overflow.
    #[inline]
    pub fn checked_add(self, other: Qty) -> Result<Qty, FixedError> {
        self.0
            .checked_add(other.0)
            .map(Qty)
            .ok_or(FixedError("qty add overflow"))
    }

    /// `self - other`; errors on underflow — quantities are non-negative by
    /// domain (a book never holds negative qty), so a negative result is a
    /// contract violation, not a value.
    #[inline]
    pub fn checked_sub(self, other: Qty) -> Result<Qty, FixedError> {
        let r = self
            .0
            .checked_sub(other.0)
            .ok_or(FixedError("qty sub overflow"))?;
        if r < 0 {
            return Err(FixedError("qty sub underflow (negative qty)"));
        }
        Ok(Qty(r))
    }
}

/// Tick size of an instrument (validated > 0). Metadata for alignment
/// checks and ladder spacing — the book itself stores raw prices and does
/// not depend on tick. Venue tick changes arrive as config updates
/// (dynamic tick, `HTF_PLAN` I.3).
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Tick(i64);

impl Tick {
    /// Wrap a raw tick (> 0).
    #[inline]
    pub fn from_raw(raw: i64) -> Result<Tick, FixedError> {
        if raw <= 0 {
            return Err(FixedError("tick must be > 0"));
        }
        Ok(Tick(raw))
    }

    /// Build from a decimal string ("0.10").
    #[inline]
    pub fn from_decimal(s: &str) -> Result<Tick, FixedError> {
        Tick::from_raw(parse_fixed(s, PRICE_FRAC_DIGITS)?)
    }

    /// Raw scaled integer.
    #[inline]
    pub const fn raw(self) -> i64 {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_exact() {
        assert_eq!(
            parse_fixed("47684.5", PRICE_FRAC_DIGITS).unwrap(),
            476_845_000
        );
        assert_eq!(
            parse_fixed("47684.50", PRICE_FRAC_DIGITS).unwrap(),
            476_845_000
        );
        assert_eq!(parse_fixed("0.001", QTY_FRAC_DIGITS).unwrap(), 1_000);
        assert_eq!(parse_fixed("-1.25", 2).unwrap(), -125);
        assert_eq!(
            parse_fixed("1461.13", PRICE_FRAC_DIGITS).unwrap(),
            14_611_300
        );
        assert_eq!(parse_fixed("42", 2).unwrap(), 4_200);
    }

    #[test]
    fn parse_rejects() {
        assert!(parse_fixed("", 2).is_err());
        assert!(parse_fixed("-", 2).is_err());
        assert!(parse_fixed("1.2.3", 2).is_err());
        assert!(parse_fixed("1e5", 2).is_err());
        assert!(parse_fixed(" 1", 2).is_err());
        assert!(parse_fixed("0.001", 2).is_err()); // excess precision = error, not truncation
        assert!(parse_fixed("99999999999999999999", 2).is_err());
    }

    #[test]
    fn price_qty_roundtrip_and_errors() {
        let p = Price::from_decimal("47684.50").unwrap();
        assert_eq!(p.raw(), 476_845_000);
        assert!(Price::from_decimal("0").is_err());
        assert!(Price::from_decimal("-1").is_err());
        let q = Qty::from_decimal("0.001").unwrap();
        assert_eq!(q.raw(), 1_000);
        assert!(Qty::from_decimal("-0.5").is_err());
        // notional: 47684.5 * 0.001 = 47.6845 => raw 1e-4 * 1e-6 = 1e-10 scale
        assert_eq!(p.notional_raw(q), 476_845_000i128 * 1_000);
        assert!(q.checked_sub(Qty::from_raw(2_000).unwrap()).is_err());
    }

    #[test]
    fn tick_helpers() {
        let t = Tick::from_decimal("0.10").unwrap();
        let p = Price::from_decimal("47684.50").unwrap();
        assert_eq!(p.ticks_of(t), 476_845);
        assert!(Tick::from_raw(0).is_err());
    }
}
