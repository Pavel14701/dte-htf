//! P1 — multi-level Microprice (`docs/pricing_design.md` §P1).
//!
//! Volume-weighted fair price with exponential decay over depth:
//!
//! ```text
//! MP = Σᵢ wᵢ · (P_bid,i + P_ask,i) / 2 ,   wᵢ = exp(−i·decay) ,  Σwᵢ = 1
//! ```
//!
//! * `N = MicropriceConfig::levels` (default 5), decay (default 1.0).
//! * Level `i` with one side missing uses the other side's price at that
//!   level ± the **current top spread** as an approximation (the contract's
//!   «использовать price другой стороны + текущий spread»); a level where
//!   **neither** side exists is skipped — depth is never fabricated.
//! * One-sided or crossed books have no meaningful microprice:
//!   [`compute_microprice`] returns `None` (a crossed top is a data-quality
//!   anomaly — refuse to price it, never guess).
//!
//! **Numeric boundary (pinned):** prices are `i64` raw (scale 1e-4); level
//! sums use `i128`; the only float on the price path is the weight vector
//! `exp(−i·decay)` — a model parameter like γ/α/k, irrational by nature.
//! The weighted mean is accumulated in `f64` and the result is rounded to
//! `i64` raw and **clamped into `[best_bid, best_ask]`**. The clamp makes
//! the invariant `bid ≤ MP ≤ ask` unconditional: it only binds when
//! one-sided depth exceeds the spread (skewed thin books) where level mids
//! fall outside the top band; for ordinary books MP is strictly inside and
//! the clamp is a no-op. Overflow cannot occur: level sums fit `i128`, the
//! f64 accumulator stays far below its range for any `i64`-bounded book.

use dte_core::book::MAX_LEVELS;
use dte_core::OrderBook;

/// Microprice configuration (`docs/pricing_design.md` §P1).
#[derive(Copy, Clone, Debug, PartialEq)]
pub struct MicropriceConfig {
    /// Number of book levels per side entering the weighted mean (default 5).
    pub levels: usize,
    /// Depth decay: level weight `exp(−i·decay)` (default 1.0 — weight
    /// halves by ~level; 0.0 = all levels equal; larger = top-heavy).
    pub decay: f64,
}

impl Default for MicropriceConfig {
    fn default() -> MicropriceConfig {
        MicropriceConfig {
            levels: 5,
            decay: 1.0,
        }
    }
}

/// Microprice of one book snapshot.
///
/// `bid_raw` / `ask_raw` are the book's best bid/ask at computation time
/// (the invariant `bid_raw ≤ value_raw ≤ ask_raw` always holds — see the
/// P6 gate `microprice_bounded_proptest`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Microprice {
    /// Microprice in raw price units (scale 1e-4), rounded and clamped
    /// into `[bid_raw, ask_raw]`.
    pub value_raw: i64,
    /// Best bid at snapshot time (raw).
    pub bid_raw: i64,
    /// Best ask at snapshot time (raw).
    pub ask_raw: i64,
}

/// Compute the multi-level microprice of `book` (§P1).
///
/// Returns `None` when the book has no two-sided top (one side empty) or
/// is crossed (`best_bid > best_ask`), or the config produces no usable
/// weights (`levels == 0`, non-finite decay). A locked book
/// (`best_bid == best_ask`) is valid: MP collapses onto the lock price.
#[must_use]
pub fn compute_microprice(book: &OrderBook, cfg: &MicropriceConfig) -> Option<Microprice> {
    let bid0 = book.best_bid()?.raw();
    let ask0 = book.best_ask()?.raw();
    if bid0 > ask0 {
        return None; // crossed book: data-quality anomaly, refuse to price
    }
    if cfg.levels == 0 {
        return None;
    }
    let spread = ask0 - bid0; // ≥ 0 by the cross check above
    let n = cfg.levels.min(MAX_LEVELS);

    // Weighted mean of level midpoints, in the x2 (integer-halving) domain.
    let mut w_sum = 0.0f64;
    let mut acc_x2 = 0.0f64;
    for i in 0..n {
        let b = book.bids().level(i);
        let a = book.asks().level(i);
        // Level midpoint ×2 in i128 (each side ≤ i64::MAX).
        let mid_x2: i128 = match (b, a) {
            (Some((bp, _)), Some((ap, _))) => i128::from(bp) + i128::from(ap),
            (Some((bp, _)), None) => 2 * i128::from(bp) + i128::from(spread),
            (None, Some((ap, _))) => 2 * i128::from(ap) - i128::from(spread),
            (None, None) => continue, // no depth at this level — skip, don't fabricate
        };
        let w = (-(i as f64) * cfg.decay).exp();
        w_sum += w;
        acc_x2 += w * mid_x2 as f64;
    }
    if !w_sum.is_finite() || w_sum <= 0.0 || !acc_x2.is_finite() {
        return None; // NaN/inf decay or weights — refuse, never guess
    }
    let mp_x2 = acc_x2 / w_sum;
    // Round to raw units and clamp into the top band: the invariant
    // bid ≤ MP ≤ ask is unconditional (see module docs).
    let mp = (mp_x2 / 2.0).round();
    let mp = if mp.is_finite() {
        mp.clamp(bid0 as f64, ask0 as f64) as i64
    } else {
        return None;
    };
    Some(Microprice {
        value_raw: mp,
        bid_raw: bid0,
        ask_raw: ask0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use dte_core::book::Side;

    fn book(levels: &[(Side, i64, i64)]) -> OrderBook {
        let mut b = OrderBook::new();
        for &(s, p, q) in levels {
            b.set_level(s, p, q).unwrap();
        }
        b
    }

    #[test]
    fn one_sided_and_empty_books_return_none() {
        let cfg = MicropriceConfig::default();
        assert_eq!(compute_microprice(&OrderBook::new(), &cfg), None);
        let only_bids = book(&[(Side::Bid, 1000, 5), (Side::Bid, 990, 5)]);
        assert_eq!(compute_microprice(&only_bids, &cfg), None);
        let only_asks = book(&[(Side::Ask, 1010, 5)]);
        assert_eq!(compute_microprice(&only_asks, &cfg), None);
    }

    #[test]
    fn crossed_book_returns_none_locked_book_collapses_to_lock() {
        let cfg = MicropriceConfig::default();
        let crossed = book(&[(Side::Bid, 1010, 5), (Side::Ask, 1000, 5)]);
        assert_eq!(compute_microprice(&crossed, &cfg), None);
        let mut locked = book(&[(Side::Bid, 1000, 5), (Side::Ask, 1000, 5)]);
        let mp = compute_microprice(&locked, &cfg).unwrap();
        assert_eq!(mp.value_raw, 1000);
        assert_eq!(mp.bid_raw, 1000);
        assert_eq!(mp.ask_raw, 1000);
        // Locked with deeper one-sided depth: level mids leave the top band,
        // the clamp pins MP onto the lock (documented degenerate case).
        locked.set_level(Side::Bid, 900, 5).unwrap();
        let mp = compute_microprice(&locked, &cfg).unwrap();
        assert_eq!(mp.value_raw, 1000, "clamp binds onto the locked top");
    }

    #[test]
    fn zero_levels_config_returns_none() {
        let cfg = MicropriceConfig {
            levels: 0,
            ..MicropriceConfig::default()
        };
        let b = book(&[(Side::Bid, 1000, 5), (Side::Ask, 1010, 5)]);
        assert_eq!(compute_microprice(&b, &cfg), None);
    }

    #[test]
    fn levels_beyond_book_depth_are_skipped_not_fabricated() {
        // 1 level per side, config asks for 5: MP must equal the L1 mid.
        let cfg = MicropriceConfig::default();
        let b = book(&[(Side::Bid, 1000, 5), (Side::Ask, 1100, 5)]);
        let mp = compute_microprice(&b, &cfg).unwrap();
        assert_eq!(mp.value_raw, 1050);
    }
}
