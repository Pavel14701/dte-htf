//! Deterministic latency sampling (`docs/truth_engine_design.md` §1.2).
//!
//! Contract:
//! * `sample(action_counter) -> i64 ns` is a **pure function** of
//!   `(fixed_ns, seed, action_counter)` — no global mutable RNG, no OS
//!   entropy, no wall clock. Two runs with the same action sequence sample
//!   the same latencies bit-for-bit.
//! * The counter is the global enqueue index, so the latency of an action
//!   depends on *when it was enqueued relative to other actions* —
//!   order-dependent like real life (reordering actions changes their
//!   latencies).
//! * `seed == 0` → constant `fixed_ns` (v0 default comparisons; also what
//!   tests use when they need exact materialization instants).
//! * `seed != 0` → jittered mode: `latency ∈ [1, fixed_ns]`, uniform over
//!   the xorshift output modulo `fixed_ns`.

/// Latency model — seeded xorshift64* over the action counter.
///
/// The sampler is stateless: the counter itself is the stream position.
/// This is what makes the DelayedActionQueue reproducible without any
/// mutable global RNG (`HTF_PLAN` II.1: deterministic seed for
/// reproducibility).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct LatencyModel {
    fixed_ns: u64,
    seed: u64,
}

/// Golden-ratio mixing constant (splitted into the seed so that nearby
/// counters produce well-separated streams).
const COUNTER_MIX: u64 = 0x9E37_79B9_7F4A_7C15;

/// xorshift64* multiplier (same constant as `dte-core`'s determinism
/// harness — one PRNG convention across the workspace).
const XSOR_MULTIPLIER: u64 = 0x2545_F491_4F6C_DD1D;

impl LatencyModel {
    /// Build a model from the config fields.
    #[must_use]
    pub fn new(fixed_ns: u64, seed: u64) -> LatencyModel {
        LatencyModel { fixed_ns, seed }
    }

    /// Sample the latency for the action with global enqueue index
    /// `action_counter`.
    ///
    /// * `seed == 0` → exactly `fixed_ns` ns.
    /// * `seed != 0` → `1 + (xorshift(seed ^ counter·φ) % fixed_ns)` ns,
    ///   i.e. uniform in `[1, fixed_ns]` (`fixed_ns == 0` degrades to 1 ns
    ///   so the jittered mode always advances past the enqueueing event).
    #[must_use]
    pub fn sample(&self, action_counter: u64) -> i64 {
        if self.seed == 0 {
            // Constant mode; the config validation bounds fixed_ns to i64.
            return self.fixed_ns.min(i64::MAX as u64) as i64;
        }
        let mut x = self.seed ^ action_counter.wrapping_mul(COUNTER_MIX);
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        let r = x.wrapping_mul(XSOR_MULTIPLIER);
        let span = self.fixed_ns.max(1);
        (1 + (r % span)) as i64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seed_zero_is_constant() {
        let m = LatencyModel::new(50_000, 0);
        assert_eq!(m.sample(0), 50_000);
        assert_eq!(m.sample(7), 50_000);
    }

    #[test]
    fn jittered_mode_is_deterministic_and_bounded() {
        let m = LatencyModel::new(50_000, 0xD7E);
        for c in 0..1000u64 {
            let l = m.sample(c);
            assert!((1..=50_000).contains(&l), "latency {l} out of range");
            assert_eq!(l, m.sample(c), "sample must be a pure function");
        }
    }

    #[test]
    fn order_dependence_counter_changes_latency() {
        let m = LatencyModel::new(50_000, 0xD7E);
        // Not a proof of injectivity, but the sequence must not be constant.
        let a = m.sample(1);
        let b = m.sample(2);
        assert_ne!(a, b, "jittered samples for distinct counters collide");
    }
}
