//! Replay configuration.

use crate::chain::DEFAULT_CHECKPOINT_EVERY;

/// Replay validator configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplayConfig {
    /// Cross-check the `.idx` sidecar (`<data-path>.idx`) when it exists:
    /// every recorded offset must decode to the event whose sequence is the
    /// recorded `first_seq` (gate 16 support). A failing sidecar fails the
    /// replay loudly — the index is a cache, but a silently wrong cache is
    /// worse than no cache. Set `false` to skip index validation entirely.
    pub verify_idx: bool,
    /// Cap on the number of [`crate::SeqViolation`] records **stored** in
    /// the report; violations beyond the cap are still counted in
    /// [`crate::ReplayReport::seq_violations_total`] but not retained
    /// (a hostile archive must not grow the report without bound).
    pub max_seq_regression_reported: usize,
    /// Events per book-state checkpoint (default
    /// [`crate::DEFAULT_CHECKPOINT_EVERY`] = 1000, the cadence of the
    /// `dte-core` determinism harness). `0` disables checkpointing; the
    /// chain then stays at its initial constant.
    pub checkpoint_every: u64,
}

impl Default for ReplayConfig {
    fn default() -> Self {
        ReplayConfig {
            verify_idx: true,
            max_seq_regression_reported: 10_000,
            checkpoint_every: DEFAULT_CHECKPOINT_EVERY,
        }
    }
}
