//! Checkpoint chain — the replay determinism gate (gate 13).
//!
//! Same fold as `crates/core/tests/replay_determinism.rs::checkpoint_chain`
//! (splitmix-style finalizer per step; integer-only — identical on every
//! compiler/platform). The gate is the chain over **ALL** checkpoints: the
//! final hash alone is blind to mid-stream divergence whenever the archive
//! ends with a `Replace` snapshot (design D4).
//!
//! **Order-sensitive by construction**: the running state passes through
//! the splitmix finalizer between checkpoints, so `mix(h₀+c₁)+c₂ ≠
//! mix(h₀+c₂)+c₁` — a permutation of checkpoints (e.g. files replayed out
//! of order) must NOT pass the gate. Replay folds checkpoints across file
//! boundaries (R7), which is what makes multi-file archives gateable.

/// Default events-per-checkpoint, uniform with the `dte-core` harness.
pub const DEFAULT_CHECKPOINT_EVERY: u64 = 1000;

/// Initial chain state (FNV offset basis, as in the `dte-core` harness).
pub(crate) const CHAIN_INIT: u64 = 0xcbf2_9ce4_8422_2325;

/// One fold step — shared by the incremental replay path and the batch
/// reference implementation below, so they cannot diverge.
#[inline]
pub(crate) fn chain_step(h: u64, checkpoint: u64) -> u64 {
    let mut h = h.wrapping_add(checkpoint);
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h
}

/// Deterministic, order-sensitive fold over all checkpoint hashes.
/// Reference implementation of the incremental folding done during
/// replay — the two are equal by construction ([`chain_step`] is shared).
pub fn checkpoint_chain(checkpoints: &[u64]) -> u64 {
    let mut h = CHAIN_INIT;
    for &c in checkpoints {
        h = chain_step(h, c);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Incremental folding must equal the batch reference fold.
    #[test]
    fn incremental_matches_batch_fold() {
        let checkpoints: Vec<u64> = (0..300u64).map(|i| 0x1_0000_0000 + i * 13).collect();
        let mut h = CHAIN_INIT;
        for &c in &checkpoints {
            h = chain_step(h, c);
        }
        assert_eq!(h, checkpoint_chain(&checkpoints));
        // Empty chain = the initial constant.
        assert_eq!(checkpoint_chain(&[]), CHAIN_INIT);
    }

    /// Order sensitivity — adjacent transposition and a mid-stream swap
    /// (mirror of `dte-core`'s `chain_order_matters`).
    #[test]
    fn chain_order_matters() {
        assert_ne!(
            checkpoint_chain(&[1, 2, 3, 4]),
            checkpoint_chain(&[1, 3, 2, 4]),
            "chain must be order-sensitive (adjacent swap)"
        );
        let base: Vec<u64> = (0..200u64).map(|i| 0x1_0000_0000 + i * 7).collect();
        let mut swapped = base.clone();
        swapped.swap(50, 51);
        assert_ne!(
            checkpoint_chain(&base),
            checkpoint_chain(&swapped),
            "chain must be order-sensitive (mid-stream swap)"
        );
    }
}
