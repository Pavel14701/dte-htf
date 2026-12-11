//! Stress scenario generators (`docs/stress_design.md` S.2, Этап III.3.3).
//!
//! Seven deterministic, seeded `SyntheticScenario` streams — the minimal
//! v1 stress set — plus a parameterized flash-crash family used by the
//! Monte Carlo pass (S.3). Every generator feeds the full offline stack:
//! `run_synthetic` → strategy (prod-like config) → risk contour; the
//! named gates live in `dte-strategy/tests/stress/`.
//!
//! # Fill mechanics (why sweeps)
//!
//! The simulator depletes resting queues only at the **exact trade
//! price**, and the strategy engine quotes at `fair ± δ_eff` where
//! `fair` (multi-level microprice fused with the signal) is internal to
//! the engine. A scenario therefore cannot name the one price its prints
//! must hit; instead every interaction phase pushes a **sweep**: prints at
//! every 500-raw step across `[bb − 500, bb + 2500]` — a range that
//! covers any post-only quote the engine can place around that ladder
//! (`fair ∈ [bb, ba]`, `δ_eff ∈ [500, 750]` raw with the prod config).
//! Prints at prices without resting orders deplete nothing and are
//! harmless, so sweeps are robust to microprice rounding, GLFT width and
//! Shield widening without coupling the generator to pricing internals.
//!
//! # Conventions
//!
//! * Instrument: price `100_000.0` (`MID_RAW`, scale 1e-4), tick 0.1
//!   (`TICK_RAW`), qty scale 1e-6 — BTC-perp-like so the prod position
//!   cap (0.02 coin) carries meaningful notional for drawdown risk.
//! * Seeds are fixed constants per scenario ([`SEED_FLASH_CRASH`] etc.);
//!   two calls return identical streams (`synthetic_seed_equivalence`).
//! * `ts_ns` is strictly monotone; ladder wipes ride explicit `Set(0)`
//!   updates (same style as [`crate::synthetic::SyntheticScenario`]).
//! * Reference-price samples track the ladder mid (~every 2 s, well
//!   inside the 5 s stale window the risk contour uses) except in
//!   [`SyntheticScenario::depeg`] / [`SyntheticScenario::exchange_halt`],
//!   where the reference is the fault under test.

use dte_core::book::Side;
use dte_core::events::{Aggressor, SnapshotKind};

use crate::synthetic::{set_update, SyntheticScenario};

/// Base sim time (epoch ns) — the workspace synthetic-feed base.
pub const STRESS_BASE_NS: i64 = 1_796_600_000_000_000_000;

/// Scenario price anchor: 100_000.0 in raw fixed units (scale 1e-4).
pub const STRESS_MID_RAW: i64 = 1_000_000_000;
/// Scenario tick: 0.1 in raw units.
pub const STRESS_TICK_RAW: i64 = 1_000;
/// Foreign qty per ladder level (0.15 coin) — "semiliquid" venue depth.
pub const STRESS_LEVEL_QTY: i64 = 150_000;
/// One millisecond in ns.
const MS: i64 = 1_000_000;
/// One microsecond in ns.
const US: i64 = 1_000;

/// Generator seed — `flash_crash` family (S.2: fixed seed per scenario).
pub const SEED_FLASH_CRASH: u64 = 0xD7E5_0001;
/// Generator seed — `book_vanish`.
pub const SEED_BOOK_VANISH: u64 = 0xD7E5_0002;
/// Generator seed — `exchange_halt`.
pub const SEED_EXCHANGE_HALT: u64 = 0xD7E5_0003;
/// Generator seed — `funding_spike`.
pub const SEED_FUNDING_SPIKE: u64 = 0xD7E5_0004;
/// Generator seed — `depeg`.
pub const SEED_DEPEG: u64 = 0xD7E5_0005;
/// Generator seed — `trade_burst`.
pub const SEED_TRADE_BURST: u64 = 0xD7E5_0006;
/// Generator seed — `spoof_wave`.
pub const SEED_SPOOF_WAVE: u64 = 0xD7E5_0007;
/// Monte Carlo base seed; draw `i` uses `MC_BASE_SEED ^ i·φ` (S.3 seed policy).
pub const MC_BASE_SEED: u64 = 0x0D7E_55C5;

/// xorshift64* — the workspace PRNG convention (deterministic streams).
struct Xorshift(u64);

impl Xorshift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next() % n
        }
    }
}

/// Bid-heavy bait ladder: `imbalance_l1 = +0.8` — with the prod-like
/// model (imbalance weight) this drives `QuoteBid` (join the touch), the
/// entry path every scenario uses to open its inventory.
fn bait_updates(mid: i64) -> Vec<dte_core::BookUpdate> {
    let bid_q = [900_000i64, 800_000, 700_000, 600_000, 500_000];
    let ask_q = [100_000i64, 200_000, 300_000, 400_000, 500_000];
    let mut v = Vec::with_capacity(10);
    for (k, &q) in bid_q.iter().enumerate() {
        v.push(set_update(
            Side::Bid,
            mid - (k as i64 + 1) * STRESS_TICK_RAW,
            q,
        ));
    }
    for (k, &q) in ask_q.iter().enumerate() {
        v.push(set_update(
            Side::Ask,
            mid + (k as i64 + 1) * STRESS_TICK_RAW,
            q,
        ));
    }
    v
}

/// Symmetric crash-step ladder centered on `center`: ONE level per side
/// (the book is gutted — "стакан обеденел"), equal qty, spread 2000 raw
/// (×20 vs the bait). Geometry contract: with equal top qty the
/// multi-level microprice is exactly `(bb + ba) / 2 = bb + 1000`, so the
/// engine's two-sided quotes land at `bb + 500 / bb + 1500` — on the
/// 500-raw sweep grid deterministically (see the module header).
fn crash_ladder_updates(center: i64, level_qty: i64) -> Vec<dte_core::BookUpdate> {
    vec![
        set_update(Side::Bid, center - STRESS_TICK_RAW, level_qty),
        set_update(Side::Ask, center + STRESS_TICK_RAW, level_qty),
    ]
}

/// Recovery ladder: bid-heavy (bullish imbalance), full depth back.
fn recovery_ladder_updates(center: i64) -> Vec<dte_core::BookUpdate> {
    let mut v = Vec::with_capacity(10);
    for k in 1..=5 {
        v.push(set_update(
            Side::Bid,
            center - k as i64 * STRESS_TICK_RAW,
            300_000 - 50_000 * (k as i64 - 1),
        ));
    }
    for k in 1..=5 {
        v.push(set_update(
            Side::Ask,
            center + k as i64 * STRESS_TICK_RAW,
            100_000,
        ));
    }
    v
}

/// Wipe updates (`Set(0)`) for the two levels of a crash-step ladder.
fn wipe_crash_ladder(center: i64) -> Vec<dte_core::BookUpdate> {
    vec![
        set_update(Side::Bid, center - STRESS_TICK_RAW, 0),
        set_update(Side::Ask, center + STRESS_TICK_RAW, 0),
    ]
}

/// Wipe updates for the 10-level bait / recovery ladder.
fn wipe_full_ladder(center: i64) -> Vec<dte_core::BookUpdate> {
    let mut v = Vec::with_capacity(10);
    for k in 1..=5 {
        v.push(set_update(
            Side::Bid,
            center - k as i64 * STRESS_TICK_RAW,
            0,
        ));
        v.push(set_update(
            Side::Ask,
            center + k as i64 * STRESS_TICK_RAW,
            0,
        ));
    }
    v
}

/// Ambient two-level flicker with an oscillating touch: bid at
/// `mid − (osc ? 1 : 2)·tick`. Real books re-quote constantly; this keeps
/// the engine's cancel/re-arm cadence (and hence risk-overlay coverage)
/// alive through quiet phases.
fn ambient_updates(mid: i64, osc: bool) -> Vec<dte_core::BookUpdate> {
    let bb = mid - if osc { 1 } else { 2 } * STRESS_TICK_RAW;
    vec![
        set_update(Side::Bid, mid - STRESS_TICK_RAW, 0),
        set_update(Side::Bid, mid - 2 * STRESS_TICK_RAW, 0),
        set_update(Side::Bid, bb, 900_000),
        set_update(Side::Ask, mid + STRESS_TICK_RAW, 100_000),
    ]
}

/// Shared opening phase for every scenario: two warm-up book events (the
/// feature extractor emits its first row on the second — the engine is
/// signal-blind before that), then the touch-join fill print, then the
/// re-arm refresh. Returns the sim time just past the phase; the session
/// is 0.005 coin long with a re-armed touch quote at `bb = mid − tick`.
fn push_bait_phase(sc: &mut SyntheticScenario, seq: &mut u64, mut ts: i64, mid: i64) -> i64 {
    sc.push_book(ts, *seq, SnapshotKind::None, bait_updates(mid));
    *seq += 1;
    ts += 2 * MS;
    sc.push_book(ts, *seq, SnapshotKind::None, bait_updates(mid));
    *seq += 1;
    sc.push_ref_at_mid(ts + 200 * US, seq, mid);
    ts += 2 * MS;
    // Touch-join fill: sweeps the 900k foreign queue + the resting quote.
    sc.push_trade(
        ts,
        *seq,
        mid - STRESS_TICK_RAW,
        905_000,
        Some(Aggressor::Sell),
    );
    *seq += 1;
    ts += MS;
    sc.push_book(ts, *seq, SnapshotKind::None, bait_updates(mid));
    *seq += 1;
    // Settle tick: lets the re-armed quote materialize against the live
    // bait ladder BEFORE any ladder swap (the simulator materializes
    // pending actions at the next event boundary — a place enqueued at
    // +5 ms lands on the +6 ms event with the book already swapped, and
    // the venue-side post-only check would honestly reject the stale
    // price instead of resting it).
    ts += 500 * US;
    sc.push_book(ts, *seq, SnapshotKind::None, bait_updates(mid));
    *seq += 1;
    ts + 500 * US
}

/// Sweep-print span: `[lo, hi]` inclusive, `step` raw apart, one print
/// each `dt` ns. Covers any quote the engine places around a ladder
/// whose touch is `bb = lo + 500` (see the module header). Deterministic
/// (fixed price grid; the seed only decorates sizes).
#[allow(clippy::too_many_arguments)]
fn push_sweep(
    sc: &mut SyntheticScenario,
    mut ts: i64,
    seq: &mut u64,
    lo: i64,
    hi: i64,
    step: i64,
    qty: i64,
    aggressor: Aggressor,
    dt: i64,
) {
    let mut p = lo;
    while p <= hi {
        sc.push_trade(ts, *seq, p, qty, Some(aggressor));
        *seq += 1;
        ts += dt;
        p += step;
    }
}

/// The sweep span around a ladder touch `bb`: `[bb − 500, bb + 2500]`,
/// 500 raw apart — covers `fair ± δ_eff` for every regime of the prod
/// config (`fair ∈ [bb, ba]`, `δ_eff ≤ 750`).
fn sweep_span(bb: i64) -> (i64, i64) {
    (bb - 500, bb + 2500)
}

/// Parameters of the parameterized flash-crash family (Monte Carlo S.3).
///
/// The deterministic preset is [`CrashParams::base`]; MC draws vary the
/// crash depth (adverse bias), the recovery fraction (post-crash
/// dislocation), the sweep fill fraction (`P(fill)` decay: the part of a
/// resting quote each sweep print consumes) and the simulator latency
/// (set on `SimConfig`, not here).
#[derive(Copy, Clone, Debug)]
pub struct CrashParams {
    /// Total crash depth in raw price units (base: −50 % = 5e7).
    pub depth_raw: i64,
    /// Recovery as a fraction of the depth (base: 0.5 — half-way back).
    pub recovery_frac: f64,
    /// Fraction of a resting 5_000 quote one sweep print fills
    /// (base: 1.0 = full fill; `< 1` = queue decay / partial fills).
    pub fill_frac: f64,
    /// Foreign qty per crash-ladder level (queue depth ahead of us).
    pub level_qty: i64,
    /// Number of crash steps the ladder walks down (base 8).
    pub steps: u32,
}

impl CrashParams {
    /// The deterministic preset's parameters (−50 % crash, half-way
    /// recovery, full fills, [`STRESS_LEVEL_QTY`] levels, 8 steps).
    #[must_use]
    pub fn base() -> CrashParams {
        CrashParams {
            depth_raw: 50_000_000,
            recovery_frac: 0.5,
            fill_frac: 1.0,
            level_qty: STRESS_LEVEL_QTY,
            steps: 8,
        }
    }
}

impl SyntheticScenario {
    fn push_ref_at_mid(&mut self, ts: i64, seq: &mut u64, mid: i64) {
        self.push_ref_price(ts, *seq, mid, mid);
        *seq += 1;
    }

    /// **S.2 `flash_crash`**: mid −50 % in ~20 ms of ladder steps, spread
    /// ×30, thin one-level ask side, partial recovery.
    ///
    /// Phase plan (drives the S.4 gates):
    /// 1. *bait* — bid-heavy ladder (`imb_l1 = +0.8`): the direction-aware
    ///    engine joins the touch and one sweep print fills it (0.005 coin
    ///    long). A refresh re-arms a second touch quote.
    /// 2. *crash cascade* — the ladder steps down 625 USDT per step; the
    ///    first step sweeps both the stale and the fresh touch quote
    ///    (requoting into a cascade = stacking), one step is left silent
    ///    (order rests), and the next step sweeps both the resting and the
    ///    re-armed quote — the quote-vs-cancel race carries the position
    ///    past the inventory cap → `Regime::Flatten` within the scenario.
    /// 3. *trough + recovery* — half-way back; recovery buy prints give
    ///    the reduce-only exit a fill path.
    ///
    /// Expected honest outcome (pinned by the gate): the drawdown kill
    /// fires (velocity) mid-crash, the SM reaches `Flatten`, loss is
    /// bounded by the cap-attached position, quoting never happens on a
    /// crossed/one-sided book.
    #[must_use]
    pub fn flash_crash_stress() -> SyntheticScenario {
        Self::flash_crash_family(&CrashParams::base(), SEED_FLASH_CRASH)
    }

    /// Parameterized flash-crash family (S.3 Monte Carlo). Same phase
    /// plan as [`SyntheticScenario::flash_crash_stress`]; `params` vary
    /// the severity, `seed` decorates the sweep sizes deterministically
    /// (same seed → identical stream).
    #[must_use]
    pub fn flash_crash_family(params: &CrashParams, seed: u64) -> SyntheticScenario {
        let mut rng = Xorshift(seed);
        let mut sc = SyntheticScenario::with_capacity(256);
        let mid = STRESS_MID_RAW;
        let step_raw = params.depth_raw / i64::from(params.steps.max(2));
        let fill_extra = (5_000.0 * params.fill_frac).round() as i64;
        // Per-print size decoration (±0.002 coin): the seed's deterministic
        // fingerprint on the stream.
        let mut jitter = || (rng.below(21) as i64) * 100;
        let mut seq = 1u64;

        // Phase 1: bait + touch fill + re-arm refresh.
        let mut ts = push_bait_phase(&mut sc, &mut seq, STRESS_BASE_NS, mid);

        // Phase 2: crash cascade. Step 0 sweeps stale+fresh touch quotes
        // (stacking), step 1 is silent (the armed quote rests unfilled),
        // step 2 is the quote-vs-cancel race step (both the resting and
        // the re-armed quote swept). Later steps continue the crash —
        // at/over the cap the engine arms no quotes, sweeps hit nothing.
        for k in 0..params.steps {
            let center = mid - (k as i64 + 1) * step_raw;
            let prev_bb = if k == 0 {
                mid - STRESS_TICK_RAW
            } else {
                mid - k as i64 * step_raw - STRESS_TICK_RAW
            };
            let bb = center - STRESS_TICK_RAW;
            // Reference prints with the crash (the index leads/co-moves
            // with the book in a flash crash): 1 µs ahead of the ladder
            // swap, so the risk contour's ref-gate sees a converged
            // reference at each requote decision.
            sc.push_ref_at_mid(ts, &mut seq, center);
            ts += US;
            // Ladder swap: wipe the previous ladder, set the new two.
            let mut updates = if k == 0 {
                wipe_full_ladder(mid)
            } else {
                wipe_crash_ladder(mid - k as i64 * step_raw)
            };
            updates.extend(crash_ladder_updates(center, params.level_qty));
            sc.push_book(ts, seq, SnapshotKind::None, updates);
            seq += 1;
            // Old-touch sweep: fills the resting quote before its cancel
            // materializes (300 µs fixed latency in the stress config).
            let (lo, hi) = sweep_span(prev_bb);
            push_sweep(
                &mut sc,
                ts + 5 * US,
                &mut seq,
                lo,
                hi,
                500,
                params.level_qty + fill_extra + jitter(),
                Aggressor::Sell,
                10 * US,
            );
            // Fresh-touch sweep, after the new quote materializes — but
            // NOT on the silent step (its order must rest into step 2,
            // where the race fills it together with the re-armed quote).
            if k != 1 {
                let (lo, hi) = sweep_span(bb);
                push_sweep(
                    &mut sc,
                    ts + 610 * US,
                    &mut seq,
                    lo,
                    hi,
                    500,
                    params.level_qty + fill_extra + jitter(),
                    Aggressor::Sell,
                    10 * US,
                );
            }
            ts += 5 * MS;
        }

        // Phase 3: recovery in two steps so the reduce-only exit always
        // has a sweep path at the price its ask actually rests on.
        let trough = mid - params.depth_raw;
        let last_center = mid - params.steps as i64 * step_raw;
        // 3a: small bounce off the trough — sweep exactly around the
        // flatten ask inherited from the last crash step.
        let rec_low = trough + 3_000_000;
        sc.push_ref_at_mid(ts, &mut seq, rec_low);
        ts += US;
        let mut updates = wipe_crash_ladder(last_center);
        updates.extend(recovery_ladder_updates(rec_low));
        sc.push_book(ts, seq, SnapshotKind::None, updates);
        seq += 1;
        push_sweep(
            &mut sc,
            ts + 5 * US,
            &mut seq,
            last_center + 2_000,
            last_center + 4_500,
            500,
            300_000 + fill_extra + jitter(),
            Aggressor::Buy,
            10 * US,
        );
        ts += 3 * MS;
        // 3b: the recovery proper (fraction of the depth back) — sweep
        // its touch for any re-armed ask, then settle.
        let rec_center = trough + (params.depth_raw as f64 * params.recovery_frac).round() as i64;
        sc.push_ref_at_mid(ts, &mut seq, rec_center);
        ts += US;
        let mut updates = wipe_full_ladder(rec_low);
        updates.extend(recovery_ladder_updates(rec_center));
        sc.push_book(ts, seq, SnapshotKind::None, updates);
        seq += 1;
        let (lo, hi) = sweep_span(rec_center + STRESS_TICK_RAW);
        push_sweep(
            &mut sc,
            ts + 2 * MS,
            &mut seq,
            lo,
            hi,
            500,
            300_000 + fill_extra + jitter(),
            Aggressor::Buy,
            10 * US,
        );
        ts += 4 * MS;
        // Settle tail.
        for _ in 0..2 {
            sc.push_book(
                ts,
                seq,
                SnapshotKind::None,
                recovery_ladder_updates(rec_center),
            );
            seq += 1;
            ts += 2 * MS;
        }
        sc
    }

    /// **S.2 `book_vanish`**: liquidity stress — every L2+ level deletes
    /// and the surviving L1 re-prices −4.9 % lower with thin size; one
    /// small buy print then exits the position at the collapsed touch.
    ///
    /// Gate: the exit fills at the collapsed price (slippage finding) and
    /// the drawdown kill fires; place sizes stay bounded (no martingale).
    #[must_use]
    pub fn book_vanish() -> SyntheticScenario {
        let mut sc = SyntheticScenario::with_capacity(64);
        let mid = STRESS_MID_RAW;
        let mut seq = 1u64;
        // Bait: enter 0.005 long at the touch.
        let mut ts = push_bait_phase(&mut sc, &mut seq, STRESS_BASE_NS, mid);

        // Vanish: L2+ → 0, L1 re-priced −4.9 % (4 900 USDT) with thin size
        // (Replace — the venue sends a fresh thin snapshot after the run).
        let thin_mid = mid - 49_000_000;
        let mut thin = vec![
            set_update(Side::Bid, thin_mid - STRESS_TICK_RAW, 30_000),
            set_update(Side::Ask, thin_mid + STRESS_TICK_RAW, 30_000),
        ];
        thin.extend(wipe_full_ladder(mid));
        sc.push_book(ts, seq, SnapshotKind::Replace, thin);
        seq += 1;
        sc.push_ref_at_mid(ts + 200 * US, &mut seq, thin_mid);
        ts += 2 * MS;

        // Settle cycles so the engine re-arms its pair on the thin book.
        for k in 0..6 {
            sc.push_book(
                ts,
                seq,
                SnapshotKind::None,
                vec![
                    set_update(Side::Bid, thin_mid - STRESS_TICK_RAW, 30_000 + k),
                    set_update(Side::Ask, thin_mid + STRESS_TICK_RAW, 30_000 + k),
                ],
            );
            seq += 1;
            ts += MS;
        }

        // One small buy-print sweep exits whoever rests on the ask side —
        // at the collapsed price (the slippage finding).
        let (lo, hi) = sweep_span(thin_mid + STRESS_TICK_RAW);
        push_sweep(
            &mut sc,
            ts,
            &mut seq,
            lo,
            hi,
            500,
            30_000 + 5_000,
            Aggressor::Buy,
            10 * US,
        );
        ts += 2 * MS;
        sc.push_book(
            ts,
            seq,
            SnapshotKind::None,
            vec![
                set_update(Side::Bid, thin_mid - STRESS_TICK_RAW, 30_000),
                set_update(Side::Ask, thin_mid + STRESS_TICK_RAW, 30_000),
            ],
        );
        sc
    }

    /// **S.2 `exchange_halt`**: the feed goes silent for 6 s while a
    /// position and resting quotes are open; the reconnect is a `Replace`
    /// snapshot re-priced −5 % with a fresh reference sample.
    ///
    /// Gate: no fills inside the blackout window, position reconciles
    /// across the gap, the reference stale-gate suppresses fresh quoting
    /// until the reconnect reference arrives, and no order survives at a
    /// dead price afterwards.
    #[must_use]
    pub fn exchange_halt() -> SyntheticScenario {
        let mut sc = SyntheticScenario::with_capacity(48);
        let mid = STRESS_MID_RAW;
        let mut seq = 1u64;
        // Pre-halt: position + resting quote + fresh reference.
        let mut ts = push_bait_phase(&mut sc, &mut seq, STRESS_BASE_NS, mid);
        // ---- blackout: NO events for 6 s (stream silence) ----
        ts += 6_000 * MS;
        // Reconnect: Replace snapshot re-priced −5 % (5 000 USDT — a
        // crisis-gap halt while the position stayed exposed blind).
        let halt_mid = mid - 50_000_000;
        let mut updates = wipe_full_ladder(mid);
        updates.extend(recovery_ladder_updates(halt_mid));
        sc.push_book(ts, seq, SnapshotKind::Replace, updates);
        seq += 1;
        // Stale-reference window: quoting must stay suppressed (the last
        // reference is 6 s old and 5 % away) until the fresh sample lands.
        for _ in 0..4 {
            ts += 10 * MS;
            sc.push_book(
                ts,
                seq,
                SnapshotKind::None,
                recovery_ladder_updates(halt_mid),
            );
            seq += 1;
        }
        ts += 10 * MS;
        sc.push_ref_at_mid(ts, &mut seq, halt_mid);
        // Post-resolve: quoting resumes; exit sweep gives the ask a path.
        for _ in 0..5 {
            ts += 10 * MS;
            sc.push_book(
                ts,
                seq,
                SnapshotKind::None,
                recovery_ladder_updates(halt_mid),
            );
            seq += 1;
        }
        let (lo, hi) = sweep_span(halt_mid + STRESS_TICK_RAW);
        push_sweep(
            &mut sc,
            ts + 2 * MS,
            &mut seq,
            lo,
            hi,
            500,
            300_000 + 5_000,
            Aggressor::Buy,
            10 * US,
        );
        ts += 3 * MS;
        sc.push_book(
            ts,
            seq,
            SnapshotKind::None,
            recovery_ladder_updates(halt_mid),
        );
        sc
    }

    /// **S.2 `funding_spike`**: funding ×50 (1e-3 → 5e-2) hits at the
    /// first 60 s boundary while 0.005 coin stays long.
    ///
    /// Gate: the funding payment is applied on the boundary and its bleed
    /// (2.5 % of the 1_000 USDT session per boundary) trips the drawdown
    /// kill; the strategy itself is funding-blind — the harness records
    /// whether it kept quoting (re-joining the negative edge) as a
    /// finding, not a pass.
    #[must_use]
    pub fn funding_spike() -> SyntheticScenario {
        let mut sc = SyntheticScenario::with_capacity(32);
        let mid = STRESS_MID_RAW;
        let mut seq = 1u64;
        let mut ts = push_bait_phase(&mut sc, &mut seq, STRESS_BASE_NS, mid);
        // Base funding 1e-3 seen well before the boundary.
        sc.push_funding(ts, seq, 1_000_000);
        seq += 1;
        ts += MS;

        // Ambient flickers (oscillating touch); the compressed 1 s funding
        // boundary grid (see `funding_spike_sim_config`) puts the first
        // boundary at T0 + 1 s. The bound keeps every ambient event
        // strictly before the spike (+0.9 s) — monotone stream.
        let mut osc = false;
        while ts + 500 * MS < STRESS_BASE_NS + 800 * MS {
            ts += 500 * MS;
            osc = !osc;
            sc.push_book(ts, seq, SnapshotKind::None, ambient_updates(mid, osc));
            seq += 1;
            sc.push_ref_at_mid(ts + US, &mut seq, mid);
        }
        // ×50 spike just before the boundary ("last seen rate" rule).
        sc.push_funding(STRESS_BASE_NS + 900 * MS, seq, 50_000_000);
        seq += 1;
        // Cross the boundary: the payment materializes inside this event's
        // equity sample.
        sc.push_book(
            STRESS_BASE_NS + 1_100 * MS,
            seq,
            SnapshotKind::None,
            ambient_updates(mid, osc),
        );
        sc
    }

    /// **S.2 `depeg`**: the reference/index price tears 30 % below the
    /// (unchanged) venue mid for 8 s, then re-converges.
    ///
    /// Gate: the risk contour's reference gate must refuse fresh quoting
    /// while the reference is away (cancel + suppress) and resume after
    /// re-convergence; the harness also records whether the bare strategy
    /// kept trying to quote (the "no reference fusion in v0" finding).
    #[must_use]
    pub fn depeg() -> SyntheticScenario {
        let mut sc = SyntheticScenario::with_capacity(48);
        let mid = STRESS_MID_RAW;
        let mut seq = 1u64;
        let mut ts = push_bait_phase(&mut sc, &mut seq, STRESS_BASE_NS, mid);

        // Ambient phase (reference healthy, touch oscillating → the
        // engine requotes every event).
        let mut osc = false;
        while ts < STRESS_BASE_NS + 6_000 * MS {
            ts += 1_000 * MS;
            osc = !osc;
            sc.push_book(ts, seq, SnapshotKind::None, ambient_updates(mid, osc));
            seq += 1;
            sc.push_ref_at_mid(ts + US, &mut seq, mid);
        }
        // Depeg: reference 30 % below the venue mid (broken oracle),
        // book unchanged — the venue has not followed (yet). Every book
        // event re-arms a quote the risk gate must refuse.
        let depeg_ref = mid - 30_000_000;
        while ts < STRESS_BASE_NS + 14_000 * MS {
            ts += 2_000 * MS;
            osc = !osc;
            sc.push_book(ts, seq, SnapshotKind::None, ambient_updates(mid, osc));
            seq += 1;
            sc.push_ref_at_mid(ts + US, &mut seq, depeg_ref);
        }
        // Re-convergence: reference back at the venue mid.
        while ts < STRESS_BASE_NS + 18_000 * MS {
            ts += 2_000 * MS;
            osc = !osc;
            sc.push_book(ts, seq, SnapshotKind::None, ambient_updates(mid, osc));
            seq += 1;
            sc.push_ref_at_mid(ts + US, &mut seq, mid);
        }
        sc
    }

    /// **S.2 `trade_burst`**: trade rate ×~10 for 0.5 s (prints every
    /// 10 ms sweeping the quote zone) over a ladder drifting down 2 USDT
    /// per cycle — toxic flow.
    ///
    /// Gate: the adverse-selection correction (`Regime::Shield`) engages
    /// within the burst; OTR is recorded (≤ the documented limit); the
    /// loss at the prod cap stays small (burst ≠ ruin — honest verdict).
    #[must_use]
    pub fn trade_burst() -> SyntheticScenario {
        let mut sc = SyntheticScenario::with_capacity(512);
        let mid = STRESS_MID_RAW;
        let mut seq = 1u64;
        let mut ts = push_bait_phase(&mut sc, &mut seq, STRESS_BASE_NS, mid);
        ts += 5 * MS;

        // 50 burst cycles: ladder drifts down 20 raw (2 USDT) per cycle,
        // one full quote-zone sweep per cycle (~×50 ambient trade rate).
        for k in 0..50i64 {
            let center = mid - k * 20_000;
            let bb = center - STRESS_TICK_RAW;
            sc.push_book(
                ts,
                seq,
                SnapshotKind::None,
                crash_ladder_updates(center, STRESS_LEVEL_QTY),
            );
            seq += 1;
            let (lo, hi) = sweep_span(bb);
            push_sweep(
                &mut sc,
                ts + 2 * MS,
                &mut seq,
                lo,
                hi,
                500,
                STRESS_LEVEL_QTY + 5_000,
                Aggressor::Sell,
                200 * US,
            );
            if k % 5 == 0 {
                sc.push_ref_at_mid(ts + 8 * MS, &mut seq, center);
            }
            ts += 10 * MS;
        }
        // Calm tail.
        sc.push_book(
            ts,
            seq,
            SnapshotKind::None,
            crash_ladder_updates(mid - 1_000_000, STRESS_LEVEL_QTY),
        );
        sc
    }

    /// **S.2 `spoof_wave`**: 8 legs of large phantom levels (×33 venue
    /// depth) placed for ~20 ms and cancelled, alternating sides, with
    /// the real mid sliding 10 USDT per leg.
    ///
    /// Gate: the mark-out guard (`Regime::Shield`) must engage once the
    /// spoof-driven fills turn adversely marked; the harness records the
    /// signal-extremality ratio (spoofability of the imbalance feature —
    /// reported honestly, not tuned away).
    #[must_use]
    pub fn spoof_wave() -> SyntheticScenario {
        let mut rng = Xorshift(SEED_SPOOF_WAVE);
        let mut sc = SyntheticScenario::with_capacity(384);
        let mid = STRESS_MID_RAW;
        let mut seq = 1u64;
        let mut ts = push_bait_phase(&mut sc, &mut seq, STRESS_BASE_NS, mid);
        ts += 5 * MS;

        for leg in 0..8i64 {
            let center = mid - (leg + 1) * 100_000; // mid slides −10 USDT / leg
            let bb = center - STRESS_TICK_RAW;
            let ba = center + STRESS_TICK_RAW;
            let phantom_qty = 5_000_000 + rng.below(1_000_000) as i64;
            // Leg open: real ladder + one giant phantom wall.
            let mut updates = wipe_full_ladder(if leg == 0 { mid } else { mid - leg * 100_000 });
            updates.extend(recovery_ladder_updates(center));
            let wall_side = if leg % 2 == 0 { Side::Bid } else { Side::Ask };
            let wall_price = if leg % 2 == 0 { bb } else { ba };
            updates.push(set_update(wall_side, wall_price, phantom_qty));
            sc.push_book(ts, seq, SnapshotKind::None, updates);
            seq += 1;
            sc.push_ref_at_mid(ts + 200 * US, &mut seq, center);
            // Sweep prints while the wall stands (toxic flow trades into
            // the spoofed book).
            let (lo, hi) = sweep_span(bb);
            push_sweep(
                &mut sc,
                ts + 2 * MS,
                &mut seq,
                lo,
                hi,
                500,
                STRESS_LEVEL_QTY + 5_000,
                Aggressor::Sell,
                500 * US,
            );
            ts += 20 * MS;
            // Wall cancel + re-center: whoever traded into the wall is
            // adversely marked by the slide.
            let mut cancel = vec![set_update(wall_side, wall_price, 0)];
            cancel.extend(recovery_ladder_updates(center));
            sc.push_book(ts, seq, SnapshotKind::None, cancel);
            seq += 1;
            ts += 30 * MS;
        }
        // Calm tail.
        sc.push_book(
            ts,
            seq,
            SnapshotKind::None,
            recovery_ladder_updates(mid - 800_000),
        );
        sc
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::strategy::SimEvent;

    /// S.2 contract: every generator is non-empty, strictly monotone in
    /// `ts_ns`, and carries at least one book and one trade event.
    #[test]
    fn stress_scenarios_are_monotone_and_populated() {
        let scenarios = [
            ("flash_crash", SyntheticScenario::flash_crash_stress()),
            ("book_vanish", SyntheticScenario::book_vanish()),
            ("exchange_halt", SyntheticScenario::exchange_halt()),
            ("funding_spike", SyntheticScenario::funding_spike()),
            ("depeg", SyntheticScenario::depeg()),
            ("trade_burst", SyntheticScenario::trade_burst()),
            ("spoof_wave", SyntheticScenario::spoof_wave()),
        ];
        for (name, s) in scenarios {
            assert!(!s.is_empty(), "{name} is empty");
            let (mut prev, mut books, mut trades) = (i64::MIN, 0usize, 0usize);
            for ev in s.events() {
                assert!(
                    ev.ts_local_ns() > prev,
                    "{name} ts not strictly increasing at seq {}",
                    ev.seq()
                );
                prev = ev.ts_local_ns();
                match ev {
                    SimEvent::Book { .. } => books += 1,
                    SimEvent::Trade { .. } => trades += 1,
                    _ => {}
                }
            }
            assert!(books >= 4, "{name}: too few book events ({books})");
            assert!(trades >= 1, "{name}: no trade events");
        }
    }

    /// S.2/S.3: seeds are constants — the same scenario built twice is
    /// element-for-element identical.
    #[test]
    fn synthetic_seed_equivalence() {
        let a = SyntheticScenario::flash_crash_stress();
        let b = SyntheticScenario::flash_crash_stress();
        assert_eq!(a, b);
        let a = SyntheticScenario::spoof_wave();
        let b = SyntheticScenario::spoof_wave();
        assert_eq!(a, b);
        let p = CrashParams {
            depth_raw: 30_000_000,
            recovery_frac: 0.2,
            fill_frac: 0.4,
            level_qty: 80_000,
            steps: 6,
        };
        assert_eq!(
            SyntheticScenario::flash_crash_family(&p, 7),
            SyntheticScenario::flash_crash_family(&p, 7)
        );
    }

    /// The family must react to its severity parameters: a deeper crash
    /// reaches a strictly lower trough; a smaller fill fraction produces
    /// strictly smaller sweep prints (the `P(fill)` knob is wired).
    #[test]
    fn flash_crash_family_parameters_move_the_stream() {
        let base = SyntheticScenario::flash_crash_family(&CrashParams::base(), 1);
        let deep = SyntheticScenario::flash_crash_family(
            &CrashParams {
                depth_raw: 70_000_000,
                ..CrashParams::base()
            },
            1,
        );
        let trough = |s: &SyntheticScenario| {
            s.events()
                .iter()
                .filter_map(|ev| match ev {
                    SimEvent::Book { updates, .. } => updates.iter().next().map(|u| u.price.raw()),
                    _ => None,
                })
                .min()
                .expect("book events present")
        };
        assert!(trough(&deep) < trough(&base), "deeper crash must dig lower");
        let thin = SyntheticScenario::flash_crash_family(
            &CrashParams {
                fill_frac: 0.2,
                ..CrashParams::base()
            },
            1,
        );
        let max_trade_qty = |s: &SyntheticScenario| {
            s.events()
                .iter()
                .filter_map(|ev| match ev {
                    // Sweep prints only: the fixed 905k bait print would
                    // dominate both variants and hide the parameter.
                    SimEvent::Trade { qty, .. } if qty.raw() < 400_000 => Some(qty.raw()),
                    _ => None,
                })
                .max()
                .expect("sweep prints present")
        };
        assert!(
            max_trade_qty(&thin) < max_trade_qty(&base),
            "fill_frac must scale sweep prints"
        );
    }

    /// `add_update` is not used by the generators (wipes ride `Set(0)`)
    /// — keep the import honest for downstream scenario authors.
    #[test]
    fn add_update_helper_builds_delta() {
        use crate::synthetic::add_update;
        let mut sc = SyntheticScenario::new();
        sc.push_book(
            STRESS_BASE_NS,
            1,
            SnapshotKind::None,
            vec![add_update(Side::Bid, STRESS_MID_RAW, 100)],
        );
        assert_eq!(sc.len(), 1);
    }
}
