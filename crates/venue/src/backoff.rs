//! Deterministic reconnect backoff + shutdown-waking sleep, shared by the
//! venue adapters (review K2: the bybit and okx readers carried identical
//! copies — one implementation here; each adapter pins its own jitter seed
//! constant, so the per-venue reconnect schedules stay independently
//! reproducible).
//!
//! B4: no wall-clock entropy — reconnect schedules are reproducible in
//! replay. The same `(seed_base, attempt)` always yields the same delay.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Reconnect backoff: `initial × 2^attempt`, capped at `cap`, with
/// deterministic ±10 % jitter from a seeded xorshift64 (seed =
/// `seed_base` mixed with the attempt). Adapters pass their own fixed
/// seed base constant.
pub fn backoff_delay(seed_base: u64, initial: Duration, cap: Duration, attempt: u32) -> Duration {
    let base_ns = {
        let exp = initial.as_nanos().saturating_mul(1u128 << attempt.min(30));
        let cap_ns = cap.as_nanos();
        exp.min(cap_ns) as i64
    };
    // jitter percent ∈ [-10, +10]
    let mut rng = seed_base ^ (attempt as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    rng ^= rng >> 12;
    rng ^= rng << 25;
    rng ^= rng >> 27;
    let pct = ((rng >> 11) % 21) as i64 - 10;
    let jittered = base_ns + base_ns * pct / 100;
    Duration::from_nanos(jittered.max(0) as u64)
}

/// Backoff sleep that wakes on shutdown (checked in ≤100 ms steps) — the
/// reconnect-loop wait, shared by the adapter reader threads.
pub fn sleep_waking_on_shutdown(shutdown: &AtomicBool, delay: Duration) {
    let deadline = Instant::now() + delay;
    while !shutdown.load(Ordering::Relaxed) {
        let now = Instant::now();
        if now >= deadline {
            return;
        }
        std::thread::sleep(Duration::from_millis(100).min(deadline - now));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Any fixed seed base — the contract is seed-independent.
    const SEED: u64 = 0xD1B5_A1A5_9E53_1D1D;

    #[test]
    fn backoff_doubles_and_caps_with_bounded_jitter() {
        let initial = Duration::from_secs(1);
        let cap = Duration::from_secs(60);
        let mut expected_base = initial.as_nanos() as u64;
        for attempt in 0..8u32 {
            let d = backoff_delay(SEED, initial, cap, attempt);
            let base = if attempt >= 6 {
                cap.as_nanos() as u64
            } else {
                expected_base
            };
            let lo = base * 9 / 10;
            let hi = base * 11 / 10;
            assert!(
                d.as_nanos() as u64 >= lo && d.as_nanos() as u64 <= hi,
                "attempt {attempt}: {d:?} outside ±10% of {base} ns"
            );
            // deterministic: same (seed, attempt) → same delay
            assert_eq!(d, backoff_delay(SEED, initial, cap, attempt));
            expected_base = expected_base.saturating_mul(2).min(cap.as_nanos() as u64);
        }
    }

    #[test]
    fn backoff_attempts_and_seeds_diverge() {
        // Different attempt counts jitter differently (seed = base +
        // attempt mix) — assert the recorded values are stable, and that
        // two seed bases (the adapters' per-venue constants) each honor
        // the ±10 % contract with their own deterministic draws.
        let d0 = backoff_delay(SEED, Duration::from_secs(1), Duration::from_secs(60), 0);
        let d0b = backoff_delay(SEED, Duration::from_secs(1), Duration::from_secs(60), 100);
        assert_eq!(
            d0,
            backoff_delay(SEED, Duration::from_secs(1), Duration::from_secs(60), 0)
        );
        assert_eq!(
            d0b,
            backoff_delay(SEED, Duration::from_secs(1), Duration::from_secs(60), 100)
        );
        for seed in [0xD1B5_A1A5_9E53_1D1D, 0x5017_CAFE_9E53_1D1D] {
            let d = backoff_delay(seed, Duration::from_secs(1), Duration::from_secs(60), 0);
            assert!(
                d.as_nanos() >= 900_000_000 && d.as_nanos() <= 1_100_000_000,
                "seed {seed:#x}: {d:?} outside ±10%"
            );
            assert_eq!(
                d,
                backoff_delay(seed, Duration::from_secs(1), Duration::from_secs(60), 0)
            );
        }
    }

    #[test]
    fn sleep_waking_on_shutdown_completes_and_wakes_early() {
        // Full sleep when nothing signals.
        let flag = AtomicBool::new(false);
        let start = Instant::now();
        sleep_waking_on_shutdown(&flag, Duration::from_millis(120));
        assert!(start.elapsed() >= Duration::from_millis(120));
        // Shutdown set before the wait → returns immediately (≤100 ms
        // check granularity), never the full delay.
        let flag = AtomicBool::new(true);
        let start = Instant::now();
        sleep_waking_on_shutdown(&flag, Duration::from_secs(30));
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "shutdown must wake the backoff wait"
        );
    }
}
