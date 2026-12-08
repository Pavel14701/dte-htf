//! Simulator configuration — fees, funding, latency, throttling, Sharpe
//! sampling (`docs/truth_engine_design.md` §1.4).

use crate::error::SimError;
use crate::latency::LatencyModel;

/// Funding interval default: 8 hours in ns (perpetual funding cadence).
pub const DEFAULT_FUNDING_INTERVAL_NS: i64 = 28_800_000_000_000;

/// Simulation configuration. Every field is a plain integer — the whole
/// config is `Copy`, so each run owns an immutable snapshot (no shared
/// mutable state, no ambiguity about what a run was parameterized by).
///
/// Money contract: fee fractions are exact `(numerator, denominator)` pairs
/// applied in `i128` (see `economics::fee_raw_quote`); no floats anywhere
/// except the documented Sharpe computation in [`crate::report::sharpe_x1000`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct SimConfig {
    /// Maker fee as an exact fraction `(num, den)` — per fill:
    /// `fee = |notional_raw| * num / den` (half-up). Default `(2, 10_000)`
    /// = 0.02% (Bybit VIP0 maker). `den` must be > 0, `num` >= 0.
    pub fee_maker: (i64, i64),
    /// Taker fee as an exact fraction `(num, den)`. Default `(55, 100_000)`
    /// = 0.055% (Bybit VIP0 taker). **Reserved in v0**: every fill in the
    /// v0 queue model comes from a resting order (maker); there is no
    /// immediate-taker execution path yet, so this fraction is validated
    /// but not applied. See the crate README ("known v0 simplifications").
    pub fee_taker: (i64, i64),
    /// Funding boundary interval in ns (epoch-aligned grid: boundaries at
    /// `k * funding_interval_ns`). Default: 8 h.
    pub funding_interval_ns: i64,
    /// Funding rate (1e-9 fixed) used for boundaries that fire before any
    /// `Funding` event was seen in the stream. Default 0 = no funding until
    /// the archive carries a rate.
    pub fallback_funding_rate_e9: i64,
    /// Latency model bound in ns. With `latency_seed == 0` every action
    /// materializes after exactly this many ns (deterministic constant).
    /// With `latency_seed != 0` the sampled latency is uniform in
    /// `[1, latency_ns_fixed]` via seeded xorshift (see [`LatencyModel`]).
    pub latency_ns_fixed: u64,
    /// Latency sampling seed. `0` = constant-latency mode; any other value
    /// seeds the per-action-counter xorshift (order-dependent, like real
    /// life). Default `0xD7E` — jittered mode.
    pub latency_seed: u64,
    /// Rate limit: at most this many **materialized** actions per sim-time
    /// second (window = `sim_time_ns / 1e9`, fixed windows). Excess actions
    /// are rejected with `RejectReason::RateLimited`. `0` blocks every
    /// action. Default 1_000_000 — effectively off for honest quoting.
    pub max_actions_per_sec: u32,
    /// Equity sampling interval for the Sharpe computation, in ms (default
    /// 1000). Grid points are epoch-aligned multiples of
    /// `return_interval_ms * 1_000_000` ns. Must be > 0.
    pub return_interval_ms: i64,
}

impl Default for SimConfig {
    fn default() -> Self {
        SimConfig {
            fee_maker: (2, 10_000),
            fee_taker: (55, 100_000),
            funding_interval_ns: DEFAULT_FUNDING_INTERVAL_NS,
            fallback_funding_rate_e9: 0,
            latency_ns_fixed: 50_000,
            latency_seed: 0xD7E,
            max_actions_per_sec: 1_000_000,
            return_interval_ms: 1000,
        }
    }
}

impl SimConfig {
    /// Build the latency model implied by this config.
    #[must_use]
    pub fn latency_model(&self) -> LatencyModel {
        LatencyModel::new(self.latency_ns_fixed, self.latency_seed)
    }

    /// Validate invariants that would otherwise corrupt the accounting
    /// silently (zero denominator, non-positive intervals, latency bound
    /// that cannot be represented in sim-time `i64` ns). Called once at the
    /// start of every run.
    ///
    /// # Errors
    /// Returns [`SimError::BadConfig`] with a static reason on the first
    /// violated invariant.
    pub fn validate(&self) -> Result<(), SimError> {
        if self.fee_maker.1 <= 0 || self.fee_taker.1 <= 0 {
            return Err(SimError::BadConfig("fee denominator must be > 0"));
        }
        if self.fee_maker.0 < 0 || self.fee_taker.0 < 0 {
            return Err(SimError::BadConfig("fee numerator must be >= 0"));
        }
        if self.funding_interval_ns <= 0 {
            return Err(SimError::BadConfig("funding_interval_ns must be > 0"));
        }
        if self.return_interval_ms <= 0 {
            return Err(SimError::BadConfig("return_interval_ms must be > 0"));
        }
        if self.return_interval_ms > i64::MAX / 1_000_000 {
            return Err(SimError::BadConfig(
                "return_interval_ms * 1_000_000 overflows i64 ns",
            ));
        }
        if self.latency_ns_fixed > i64::MAX as u64 {
            return Err(SimError::BadConfig(
                "latency_ns_fixed does not fit in i64 ns",
            ));
        }
        Ok(())
    }
}
