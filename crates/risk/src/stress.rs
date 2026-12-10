//! Correlation stress — the ρ → 1 scenario (`HTF_PLAN` III.3.3:
//! "при стрессе корреляции → 1; лимиты должны учитывать, что
//! «независимые» позиции становятся одной").
//!
//! The only float here is the reported concentration *ratio* (a display
//! statistic); the notionals themselves stay exact `i128`.
//!
//! ## Definitions
//!
//! For signed position notionals `n₁..nₘ` (1e-10 USDT raw):
//!
//! * **net**   = `|Σ nᵢ|` — today's book, hedges counted;
//! * **gross** = `Σ |nᵢ|` — the stressed book: when correlations go to 1
//!   every position loses together and a hedge provides no protection,
//!   so the worst-case exposure is the sum of absolute notionals.
//!
//! Limits should be validated against **gross**, not net.

/// Result of a correlation-stress pass over a set of signed notionals.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CorrelationStress {
    /// `|Σ nᵢ|` — hedged (net) exposure, raw notional units.
    pub net_notional_raw: i128,
    /// `Σ |nᵢ|` — stressed (gross) exposure when ρ = 1, raw notional units.
    pub gross_notional_raw: i128,
}

impl CorrelationStress {
    /// `gross / net` as `f64` (float boundary: a display statistic, never
    /// fed back into money math). `1.0` = fully one-directional book,
    /// `∞` = fully hedged book (`net == 0`) whose protection disappears
    /// under stress — exactly the case this module exists to flag.
    pub fn concentration_ratio(&self) -> f64 {
        if self.net_notional_raw == 0 {
            if self.gross_notional_raw == 0 {
                return 1.0; // flat book: nothing to stress
            }
            return f64::INFINITY;
        }
        self.gross_notional_raw as f64 / self.net_notional_raw as f64
    }
}

/// Correlation stress over signed position notionals (any order;
/// saturating arithmetic — an overflow degrades to a huge gross figure
/// that trips limits, never panics).
#[must_use]
pub fn correlation_stress(positions_notional_raw: &[i128]) -> CorrelationStress {
    let mut net = 0i128;
    let mut gross = 0i128;
    for &n in positions_notional_raw {
        net = net.saturating_add(n);
        gross = gross.saturating_add(n.abs());
    }
    CorrelationStress {
        net_notional_raw: net.abs(),
        gross_notional_raw: gross,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stress_known_answer_correlation_one() {
        // Long $100k on venue A, short $80k on venue B (1e-10 USDT raw).
        let s = correlation_stress(&[100_000_000_000, -80_000_000_000]);
        assert_eq!(s.net_notional_raw, 20_000_000_000);
        assert_eq!(s.gross_notional_raw, 180_000_000_000);
        assert_eq!(s.concentration_ratio(), 9.0);
    }

    #[test]
    fn stress_hedged_book_has_infinite_ratio() {
        let s = correlation_stress(&[50_000_000_000, -50_000_000_000]);
        assert_eq!(s.net_notional_raw, 0);
        assert_eq!(s.gross_notional_raw, 100_000_000_000);
        assert_eq!(s.concentration_ratio(), f64::INFINITY);
    }

    #[test]
    fn stress_flat_and_single_position() {
        // Empty book: ratio defined as 1.
        assert_eq!(correlation_stress(&[]).concentration_ratio(), 1.0);
        // Single position: gross == net, ratio 1.
        let s = correlation_stress(&[1_250_000_000]);
        assert_eq!(s.gross_notional_raw, 1_250_000_000);
        assert_eq!(s.net_notional_raw, 1_250_000_000);
        assert_eq!(s.concentration_ratio(), 1.0);
    }
}
