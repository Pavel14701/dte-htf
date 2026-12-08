//! Exact money math (`docs/truth_engine_design.md` §1.4).
//!
//! Everything here is `i128` integer arithmetic in the `notional_raw`
//! domain (price scale 1e-4 × qty scale 1e-6 = 1e-10 quote units — see
//! `dte_core::fixed::Price::notional_raw`). **No floats.** Floats appear
//! only in the Sharpe finalizer (`report::sharpe_x1000`) — the single
//! documented boundary.

/// Exact fee for a notional, rounded half-up (away from zero on the
/// magnitude; fees are always a cost, so the result is >= 0).
///
/// `fee_raw_quote = |notional_raw| * num / den` — the division is exact
/// when `den` divides the product, otherwise the remainder `r` rounds up
/// when `2*r >= den`. Config validation guarantees `den > 0, num >= 0`.
///
/// Known answer: `fee_raw_quote(5_000_000_000_000, 2, 10_000) == 1_000_000_000`
/// (500 USDT notional at 0.02% = 0.1 USDT, in 1e-10 quote units).
#[must_use]
pub fn fee_raw_quote(notional_raw: i128, num: i64, den: i64) -> i128 {
    debug_assert!(den > 0, "fee denominator validated > 0 by SimConfig");
    debug_assert!(num >= 0, "fee numerator validated >= 0 by SimConfig");
    let n = notional_raw.abs().checked_mul(num as i128);
    match n {
        Some(n) => (n + (den as i128) / 2) / den as i128,
        // Config validation bounds sane inputs far below this; a
        // pathological strategy could still overflow the pre-multiply —
        // saturate deterministically (the caller's checked accounting
        // chain reports the overflow through `SimError::Overflow` when the
        // totals themselves stop fitting).
        None => i128::MAX,
    }
}

/// Average-cost position accounting in the **x2 notional domain**
/// (`2 * price_raw * qty_raw`), so equity can be marked against
/// `mid_x2_raw` without ever halving to a half-tick. See the README:
/// equity is kept in x2 units internally and halved once, at report time.
///
/// Realized PnL attribution: on a reducing fill, the closed share of the
/// open cost is `open_cost_x2 * closed_qty / |position|` — multiply-then-
/// divide in `i128`, truncating. The per-fill attribution error is < 2
/// raw notional units per closed unit of position (bounded by the
/// truncation of one division); deterministic and negligible at the 1e-10
/// quote scale. A position flip re-seeds the open cost exactly (the
/// truncation residue of the closing leg, < `|pos| * 2` units, is dropped
/// deterministically).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PositionAccounting {
    /// Signed position (base coin raw units; long > 0).
    pub pos_raw: i64,
    /// Signed cost basis of the open position, in x2 notional units
    /// (long: +2·Σ N of opening fills; short: −2·Σ N).
    pub open_cost_x2: i128,
    /// Accumulated realized PnL, x2 notional units.
    pub realized_x2: i128,
}

/// Static reason strings for the overflow error — carried into
/// `SimError::Overflow`.
pub(crate) const ERR_POS_OVERFLOW: &str = "position qty overflow";
pub(crate) const ERR_NOTIONAL_OVERFLOW: &str = "fill notional overflow";
pub(crate) const ERR_PNL_OVERFLOW: &str = "realized pnl overflow";

impl PositionAccounting {
    /// Apply one fill: `signed_qty` > 0 = buy (increase/flip to long),
    /// < 0 = sell. `price_raw` is the fill price.
    ///
    /// # Errors
    /// `SimError` reason strings on checked-overflow — the caller aborts
    /// the run rather than report wrapped numbers.
    pub(crate) fn apply_fill(
        &mut self,
        signed_qty: i64,
        price_raw: i64,
    ) -> Result<(), &'static str> {
        if signed_qty == 0 {
            return Ok(());
        }
        let qty_abs = signed_qty.unsigned_abs() as i128;
        let n_x2 = (price_raw as i128)
            .checked_mul(qty_abs)
            .and_then(|v| v.checked_mul(2))
            .ok_or(ERR_NOTIONAL_OVERFLOW)?;

        let opening = self.pos_raw == 0 || (self.pos_raw > 0) == (signed_qty > 0);
        if opening {
            self.pos_raw = self
                .pos_raw
                .checked_add(signed_qty)
                .ok_or(ERR_POS_OVERFLOW)?;
            let cost_delta = if signed_qty > 0 { n_x2 } else { -n_x2 };
            self.open_cost_x2 = self
                .open_cost_x2
                .checked_add(cost_delta)
                .ok_or(ERR_PNL_OVERFLOW)?;
            return Ok(());
        }

        // Reducing or flipping.
        let pos_abs = self.pos_raw.unsigned_abs() as i128;
        let close_qty = qty_abs.min(pos_abs);
        // Proportional share of the open cost being closed (truncating
        // division — documented error bound in the struct docs).
        let cost_share = self
            .open_cost_x2
            .checked_mul(close_qty)
            .ok_or(ERR_PNL_OVERFLOW)?
            / pos_abs;
        // Proceeds of the CLOSED portion only (the remainder of the fill,
        // if any, opens the flipped position at this price).
        let closed_n_x2 = (price_raw as i128)
            .checked_mul(close_qty)
            .and_then(|v| v.checked_mul(2))
            .ok_or(ERR_NOTIONAL_OVERFLOW)?;
        // Long: exit proceeds − entry cost share.
        // Short (cost share is negative): entry proceeds − exit cost.
        let closed_pnl = if self.pos_raw > 0 {
            closed_n_x2.checked_sub(cost_share)
        } else {
            (-cost_share).checked_sub(closed_n_x2)
        }
        .ok_or(ERR_PNL_OVERFLOW)?;
        self.realized_x2 = self
            .realized_x2
            .checked_add(closed_pnl)
            .ok_or(ERR_PNL_OVERFLOW)?;
        self.open_cost_x2 -= cost_share;
        let pos_before = self.pos_raw;
        self.pos_raw = self
            .pos_raw
            .checked_add(signed_qty)
            .ok_or(ERR_POS_OVERFLOW)?;

        // Flip: the old side is fully closed; the leftover opens the
        // opposite side at the fill price. Re-seed the cost exactly.
        if self.pos_raw != 0 && (self.pos_raw > 0) != (pos_before > 0) {
            let leftover = qty_abs - close_qty;
            let new_cost = (price_raw as i128)
                .checked_mul(leftover)
                .and_then(|v| v.checked_mul(2))
                .ok_or(ERR_NOTIONAL_OVERFLOW)?;
            self.open_cost_x2 = if self.pos_raw > 0 {
                new_cost
            } else {
                -new_cost
            };
        }
        Ok(())
    }

    /// Unrealized PnL at a mark, x2 domain: `pos * mid_x2 - open_cost_x2`.
    /// `None` mark → 0 (no fabrication).
    #[must_use]
    pub(crate) fn unrealized_x2(&self, mid_x2: Option<i64>) -> i128 {
        match mid_x2 {
            Some(mx2) => self.pos_raw as i128 * mx2 as i128 - self.open_cost_x2,
            None => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fee_exact_and_half_up() {
        // Exact: 500 USDT notional * 0.02% = 0.1 USDT.
        assert_eq!(fee_raw_quote(5_000_000_000_000, 2, 10_000), 1_000_000_000);
        // 1.9998 → half-up 2 (truncation would give 1).
        assert_eq!(fee_raw_quote(9_999, 2, 10_000), 2);
        assert_eq!(fee_raw_quote(9_998, 2, 10_000), 2);
        // Exactly 0.5 → rounds up.
        assert_eq!(fee_raw_quote(2_500, 2, 10_000), 1);
        // 0.4998 → rounds down.
        assert_eq!(fee_raw_quote(2_499, 2, 10_000), 0);
        assert_eq!(fee_raw_quote(0, 2, 10_000), 0);
    }

    #[test]
    fn accounting_open_close_roundtrip() {
        let mut a = PositionAccounting::default();
        a.apply_fill(1_000_000, 100_000).unwrap(); // buy 1.0 @ 10.0
        assert_eq!(a.pos_raw, 1_000_000);
        assert_eq!(a.open_cost_x2, 200_000_000_000); // 2*1e5*1e6
        a.apply_fill(-1_000_000, 102_000).unwrap(); // sell 1.0 @ 10.2
        assert_eq!(a.pos_raw, 0);
        assert_eq!(a.realized_x2, 4_000_000_000); // 0.2 USDT *2, x2 domain
        assert_eq!(a.open_cost_x2, 0);
    }

    #[test]
    fn accounting_flip_reseeds_cost() {
        let mut a = PositionAccounting::default();
        a.apply_fill(1_000_000, 100_000).unwrap(); // long 1.0 @ 10.0
        a.apply_fill(-2_500_000, 90_000).unwrap(); // flip to short 1.5 @ 9.0
        assert_eq!(a.pos_raw, -1_500_000);
        // Realized: closed 1.0 from 10.0 to 9.0 = -0.1 USDT (x2: -2e10... raw:
        // 2*(90_000*1_000_000) - 2*(100_000*1_000_000) = -2e10).
        assert_eq!(a.realized_x2, -20_000_000_000);
        assert_eq!(a.open_cost_x2, -270_000_000_000); // short 1.5 @ 9.0
                                                      // Close the short at 8.8: +0.3 USDT (x2: +6e9).
        a.apply_fill(1_500_000, 88_000).unwrap();
        assert_eq!(a.pos_raw, 0);
        assert_eq!(a.realized_x2, -14_000_000_000);
    }
}
