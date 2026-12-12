//! [`SignalStrategy`] — the Этап II.4 strategy engine.
//!
//! One struct owns the whole pipeline the design contract assigns to the
//! strategy: streaming feature extraction (dte-alpha [`FeatureExtractor`],
//! fed the simulator's `SimEvent` stream via the [`wire_from_sim`]
//! projection), the Ridge signal (S3), pricing-crate quote construction
//! (P1 microprice → P2 fair fusion → P3 GLFT with the config half-spread
//! floor), the adverse-selection correction (P5) and the S1 regime state
//! machine with its hysteresis.
//!
//! **Numeric boundary (pinned):** prices/positions/quantities are `i64`
//! raw; floats are confined to the signal/model domain (`predict` output,
//! α, thresholds, mark-outs, EWMA variance) exactly where the pricing and
//! alpha crates put them. Every float→price conversion is rounded into a
//! whole raw unit inside [`crate::quote::two_sided_quotes`] /
//! `delta_eff_raw`.
//!
//! **Determinism:** state is `Vec`/`VecDeque`/arrays only; every decision
//! is a pure function of the events seen so far. No wall clock: the
//! mark-out horizon is measured in sim time (`EventCtx::sim_time_ns`).
//!
//! **Stage I — P(Fill)-scaled sizing (dark by default):** when
//! [`StrategyConfig::pfill_sizing`] is enabled **and** the calibrated
//! [`PFillModel`] is attached (builder
//! [`SignalStrategy::with_pfill_model`]), each quote placement predicts
//! the fill probability from the 6 gate-harness features
//! (`[distance_ticks, q_ahead_lots, size_lots, spread_ticks, trade_rate,
//! queue_depletion_rate]`, same semantics as the P6 calibration harness —
//! see [`dte_pricing::PFillModel`]) and scales the base size by
//! `clamp(p / p_ref, size_floor, 1.0)` with `p_ref` = rolling median of
//! recent predictions over `p_ref_window_ms` (warmup value 0.5 until ≥
//! [`PFILL_WARMUP_SAMPLES`] = 8 samples). Scale applies BEFORE lot
//! quantization ([`scaled_quote_qty`]); a scaled size of 0 skips the
//! placement (the existing 0-skip rule); the reduce-only Flatten path is
//! never scaled (risk reduction is not throttled by fill probability).
//! With the flag off or no model attached, every code path is
//! **bit-identical** to the legacy sizing: all P(Fill) tracking
//! (touch-level history, prediction window) is guarded behind the active
//! flag and costs one branch per book event.
//!
//! **Stage II — the TFA engine rule (toxic flow avoidance):** when
//! [`StrategyConfig::pfill_sizing`] `pfill_tfa_enabled` is set **and** the
//! model is attached, every book event additionally applies the reviewer's
//! rule «P(Fill) > 0.8 но mark_out < 0 → отменить до филла»:
//!
//! 1. **Trigger** — the adverse-correction state is toxic
//!    ([`SignalStrategy::is_adverse`]: the REUSED P5 `AdverseState`, mean
//!    mark-out < 0 — the same state that drives [`Regime::Shield`]) **and**
//!    a RESTING order on the side predicts a fill probability above
//!    [`PFILL_TFA_P_THRESHOLD`] at its own price (the SAME 6-feature
//!    semantics as the sizing path, [`SignalStrategy::pfill_features_at`]).
//!    No resting order on a side → nothing to do for that side.
//! 2. **Cancel before fill** — the triggered side's wanted-quote slot is
//!    dropped, so `manage_orders` cancels every resting order on that side
//!    through the normal cadence and places nothing.
//! 3. **Skip re-placing until the adverse state clears** — the side stays
//!    latched dark (a per-side flag) for as long as the adverse state is
//!    toxic, whether or not anything rests; the moment the P5 mean crosses
//!    back (the Shield lift rule) every latch resets and the side quotes
//!    again through the normal regime path.
//!
//! No new state machine: the toxic test and its release ARE the existing
//! Shield state (the rolling P5 window is the hysteresis), and the regime
//! transitions into/out of Shield stay with the `min_requote_events`
//! machinery — the overlay only masks wanted-quote slots, it never forces
//! a regime switch. The [`Regime::Flatten`] reduce-only side is exempt on
//! both ends (never evaluated, never suppressed): risk reduction is not
//! throttled by fill probability — the same principle as the sizing path.
//!
//! **Known consequence (MEASURED — see `tests/dd_measurement.rs` for the
//! full A/B readout):** the P5 window is fill-driven with no time decay,
//! so once BOTH sides are latched no fill can refresh the mean — a toxic
//! mean then stays toxic and the engine stays dark for the rest of the
//! run (the sim-quoter variant documents the same property). Worse, the
//! latch freezes the engine WITH whatever inventory it holds: on the 6 h
//! sym1 window the ON run cut toxic fills (2 vs 4, fees halved) yet its
//! MaxDD DOUBLED (16.94 vs 8.10 USDT) — the open 0.005 BTC long kept
//! losing mark-to-market while the OFF run kept trading and ended flat.
//! The latch converts fill risk into inventory risk; on the measured
//! window inventory risk dominated. Candidate owner follow-ups (design
//! changes outside this workstream): flatten-on-latch, a time-decayed
//! toxicity window, or per-side inventory-aware release.
//! [`SignalStrategy::tfa_triggers`] and [`SignalStrategy::tfa_suppressed`]
//! expose the latch for A/B readouts. This is the production-strategy
//! variant of the rule (WS2 implements the sim-quoter variant, which is
//! mark-out-triggered with a time-boxed cooldown and does NOT use the
//! P(Fill) conjunct). With the flag off the overlay costs one branch per
//! book event and nothing else.

use std::collections::VecDeque;

use dte_alpha::features::{FeatureConfig, FeatureExtractor, FeatureRow, N_FEATURES};
// `N_FEATURES` is referenced by the doc contract only (the model shape);
// keep the lint honest without a dummy use:
const _: () = assert!(N_FEATURES == 8, "the S3 contract pins 8 features");
use dte_alpha::lin::RidgeModel;
use dte_backtester::{Action, EventCtx, OpenOrderView, SimEvent, Strategy};
use dte_core::book::Side;
use dte_core::events::{
    BookBatch, BookDelta, FundingSample, RefPrice, SnapshotKind, Trade, Ts, UpdateKind,
    MAX_UPDATES_PER_EVENT,
};
use dte_core::{BookUpdate, FixedVec, OrderBook};
use dte_pricing::{
    compute_microprice, AdverseCorrection, AdverseState, EwmaVariance, GlftConfig,
    MicropriceConfig, PFillModel,
};
use dte_recfmt::WireEvent;

use crate::config::{Regime, StrategyConfig};
use crate::quote::{quote_qty, reduce_qty, scaled_quote_qty, two_sided_quotes};

/// Side indexes into the `[Option<QuoteIntent>; 2]` wanted-quote slots.
const BID: usize = 0;
/// Side indexes into the `[Option<QuoteIntent>; 2]` wanted-quote slots.
const ASK: usize = 1;

/// Mark-out horizon Δ: the mid is sampled this many ns after the fill
/// (`markout = (mid_{t+Δ} − fill_price) · side_sign`, pricing §P5 — the
/// 250 ms contract horizon). Sim-time based, never wall-clock.
pub const MARKOUT_HORIZON_NS: i64 = 250_000_000;

/// Per-update decay of the EWMA variance estimate fed to GLFT
/// (`α = 1 − exp(−ln2 / 64)` — 64-event half-life). A model parameter,
/// not money — float by contract.
const EWMA_ALPHA: f64 = 0.010_765_802_850_244_633;

/// P(Fill) sizing: rolling-median warmup — `p_ref` keeps its neutral
/// prior ([`StrategyConfig::pfill_sizing`] `p_ref_warmup`, default 0.5)
/// until at least this many predictions are in the window (documented
/// Stage I constant: 8 placements).
const PFILL_WARMUP_SAMPLES: usize = 8;
/// P(Fill) sizing: trailing window (ms) of the queue-depletion-rate
/// feature — `(level qty now − level qty N ms ago) / elapsed ms` over the
/// last 250 ms of book events (the P6 gate-harness spec).
const PFILL_DEPLETION_WINDOW_MS: i64 = 250;
/// P(Fill) sizing: hard capacity cap of the touch-level history (the
/// "oldest available sample" lookup rule keeps the depletion feature
/// total under truncation at extreme book-event rates; gate-harness
/// parity).
const PFILL_LEVEL_HIST_CAP: usize = 1 << 16;
/// P(Fill) sizing: gate-harness scale divisor for queue depth and order
/// size — both enter the feature vector as **raw/1000** (a 0.005-coin
/// quote → 5.0, a 1M-raw level → 1000.0).
const PFILL_QTY_SCALE: f64 = 1000.0;
/// TFA rule fill-probability threshold (Stage II, plan-pinned): the
/// reviewer's rule «P(Fill) > 0.8 но mark_out < 0 → отменить до филла» —
/// a resting side whose predicted fill probability exceeds this while the
/// adverse state is toxic is pulled before it can fill. A pinned engine
/// constant (like [`MARKOUT_HORIZON_NS`]), not a config knob: the rule's
/// only operator surface is its on/off flag
/// (`PfillSizingConfig::pfill_tfa_enabled`).
const PFILL_TFA_P_THRESHOLD: f64 = 0.8;

/// One book-event snapshot of the two touch levels for the
/// queue-depletion-rate feature (P6 gate-harness semantics: ONE entry per
/// book event keeps the placement-time lookup a single linear scan over
/// the trailing window — the touch prices move, so per-level deques would
/// leak keys; a level's (ts, qty) history is recovered by price match).
#[derive(Clone, Copy, Debug)]
struct TouchSample {
    /// Sim-local ms (monotone; both window ends use this axis).
    ts_ms: i64,
    /// Best bid (price, qty), zeros when the side is empty.
    bid_px: i64,
    bid_qty: i64,
    /// Best ask (price, qty), zeros when the side is empty.
    ask_px: i64,
    ask_qty: i64,
}

/// One fill awaiting its mark-out measurement (FIFO by due time).
#[derive(Copy, Clone, Debug)]
struct PendingMarkout {
    /// Execution price (raw) — OUR resting order's price (the strategy
    /// trades post-only limits; a maker fill executes at our limit, see
    /// [`SignalStrategy::attribute_fill_price`]).
    fill_price_raw: i64,
    /// `+1.0` bought / `−1.0` sold.
    side_sign: f64,
    /// Sim time (ns) at which `mid_{t+Δ}` may be sampled.
    due_ns: i64,
}

/// One mirrored resting order (fill-attribution identity): the pre-event
/// truth for the position-delta diff, because `EventCtx::open_orders` is
/// post-materialization — an order this event fully filled is already
/// gone from the view when the strategy sees the fill.
#[derive(Copy, Clone, Debug)]
struct MirroredOrder {
    order_id: u64,
    side: Side,
    price_raw: i64,
    /// Remaining qty at mirror time (the shrink-detection baseline).
    remaining_qty_raw: i64,
}

/// Desired resting order for one side of the current cycle.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
struct QuoteIntent {
    /// Limit price (raw).
    price_raw: i64,
    /// Size (raw, lot-quantized, > 0).
    qty_raw: i64,
}

/// The signal-driven quoting strategy (`docs/strategy_design.md` S1–S5).
///
/// Implement [`Strategy`]; feed it to `dte_backtester::run_archive` /
/// `run_synthetic`, or drive [`Strategy::on_event`] directly. The model
/// must be trained on the 8 dte-alpha features ([`N_FEATURES`],
/// [`dte_alpha::features::FEATURE_NAMES`] order) — `predict` asserts the
/// shape.
pub struct SignalStrategy {
    cfg: StrategyConfig,
    model: RidgeModel,
    extractor: FeatureExtractor,
    feat_cfg: FeatureConfig,
    adverse: AdverseState,
    ewma: EwmaVariance,
    micro_cfg: MicropriceConfig,
    glft_cfg: GlftConfig,
    regime: Regime,
    /// Book events since the last regime switch; initialized **primed**
    /// (`= min_requote_events`) so the first decision is not
    /// hysteresis-blocked — the hysteresis exists to stop flapping
    /// *between* switches, not to deafen the start.
    book_events_since_switch: u64,
    /// Latest `signal × mid_raw × α` (raw price units; 0.0 before the
    /// first feature row).
    signal_raw: f64,
    /// Previous row mid (price units) — the EWMA return input.
    prev_mid: Option<f64>,
    /// Previous emitted-row ts (exchange ms) — the EWMA Δt normalizer.
    prev_row_ts_ms: Option<i64>,
    /// Position seen at the previous event (fill detection).
    last_pos_raw: i64,
    /// Resting-order mirror as of the END of the last processed event
    /// (refreshed from `ctx.open_orders` on every event; the fill
    /// attribution diff's pre-event side — see [`MirroredOrder`]).
    resting_mirror: Vec<MirroredOrder>,
    pending: VecDeque<PendingMarkout>,
    /// Reused extractor output buffer (one row per book event at most).
    rows: Vec<FeatureRow>,
    /// Calibrated P(Fill) model — attached via the [`with_pfill_model`]
    /// builder (default `None`); only consulted when a config flag asks
    /// for it (`pfill_sizing.enabled` for sizing, `pfill_tfa_enabled`
    /// for the Stage II rule).
    pfill_model: Option<PFillModel>,
    /// Touch-level history for the depletion-rate feature (one sample per
    /// book event). Maintained ONLY while a P(Fill) consumer (sizing or
    /// the TFA rule) is active.
    pfill_level_hist: VecDeque<TouchSample>,
    /// Rolling `(ts_ms, p)` window of placement predictions for the
    /// `p_ref` median. Maintained ONLY while P(Fill) sizing is active.
    pfill_p_window: VecDeque<(i64, f64)>,
    /// [`Self::pfill_p_window`]'s values as a sorted-by-`(p, id)` mirror —
    /// the median read is O(1) order-statistic indexing, push/evict are
    /// O(log n) search + O(n) shift (memmove-speed, no comparisons). The
    /// naive alternative — `sort_by(total_cmp)` over the whole window per
    /// placement — is O(n log n) ON EVERY BOOK EVENT once the strategy
    /// requotes per event (the archive profile), i.e. minutes per replay
    /// hour; the mirror keeps the values EXACTLY the order statistics of
    /// the same multiset (ties broken by the unique id — the k-th
    /// smallest VALUE is tie-permutation invariant), so every median is
    /// bit-identical to the sort-based computation.
    pfill_p_sorted: Vec<(u64, f64)>,
    /// Id of the OLDEST entry in [`Self::pfill_p_window`] (ids assigned in
    /// push order; the deque is FIFO, so the front's id is always this).
    pfill_p_front_id: u64,
    /// Id of the NEXT window entry (monotone — never reused).
    pfill_p_next_id: u64,
    /// Stage II TFA per-side latch: `[bid, ask]`, `true` = the side was
    /// pulled by the rule and must not be re-placed while the adverse
    /// state stays toxic (see the module doc). Stays `[false; 2]` unless
    /// the TFA flag is set AND a model is attached.
    tfa_suppressed: [bool; 2],
    /// Stage II TFA: number of times the rule pulled a side (one per
    /// trigger — a side latches once per toxic episode). Observability
    /// only; never read by the decision path.
    tfa_triggers: u64,
}

impl core::fmt::Debug for SignalStrategy {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SignalStrategy")
            .field("cfg", &self.cfg)
            .field("regime", &self.regime)
            .field("signal_raw", &self.signal_raw)
            .field("book_events_since_switch", &self.book_events_since_switch)
            .field("pending_markouts", &self.pending.len())
            .finish_non_exhaustive()
    }
}

impl SignalStrategy {
    /// Build the strategy over `model` (8-feature dte-alpha [`RidgeModel`])
    /// with the **explicit** feature config `feature_cfg` — the instrument
    /// tick and window layout the streaming extractor consumes.
    ///
    /// Train-serve parity by construction: the SAME [`FeatureConfig`] must
    /// have produced the model's training rows (the extractor passes the
    /// config on every call, research and live share one code path). There
    /// is deliberately **no default**: a silent default tick (ETH-class
    /// 0.01 = raw 100) skews `spread_ticks` 10× on a BTC-class instrument
    /// (tick 0.10 = raw 1000, `docs/venue.md` §3) and misplaces every
    /// tick-denominated quantity downstream.
    #[must_use]
    pub fn new(
        cfg: StrategyConfig,
        model: RidgeModel,
        feature_cfg: FeatureConfig,
    ) -> SignalStrategy {
        let adverse_cfg = AdverseCorrection {
            window: cfg.adverse_window.max(1),
            // Strictly-negative mean widens; the mean crossing back above 0
            // lifts Shield (the rolling window IS the hysteresis, P5).
            multiplier_threshold: 0.0,
            adverse_multiplier: cfg.shield_multiplier,
        };
        let glft_cfg = GlftConfig {
            // γ / λ keep the pricing-crate placeholder defaults (calibration
            // owns the production values); the cap mirrors the inventory cap
            // so GLFT saturates exactly where Flatten takes over.
            q_max_raw: cfg.position_cap_raw,
            ..GlftConfig::default()
        };
        SignalStrategy {
            book_events_since_switch: cfg.min_requote_events,
            adverse: AdverseState::new(adverse_cfg),
            glft_cfg,
            cfg,
            model,
            extractor: FeatureExtractor::new(),
            feat_cfg: feature_cfg,
            ewma: EwmaVariance::new(EWMA_ALPHA),
            micro_cfg: MicropriceConfig::default(),
            regime: Regime::Flat,
            signal_raw: 0.0,
            prev_mid: None,
            prev_row_ts_ms: None,
            last_pos_raw: 0,
            resting_mirror: Vec::new(),
            pending: VecDeque::new(),
            rows: Vec::with_capacity(1),
            pfill_model: None,
            pfill_level_hist: VecDeque::new(),
            pfill_p_window: VecDeque::new(),
            pfill_p_sorted: Vec::new(),
            pfill_p_front_id: 0,
            pfill_p_next_id: 0,
            tfa_suppressed: [false; 2],
            tfa_triggers: 0,
        }
    }

    /// Attach the calibrated P(Fill) model (Stage I / Stage II). `None`
    /// (the default) or both config flags (`pfill_sizing.enabled`,
    /// `pfill_sizing.pfill_tfa_enabled`) at `false` leave the engine
    /// bit-identical to the legacy sizing. Chain after [`new`]:
    /// `SignalStrategy::new(cfg, model, feature_cfg).with_pfill_model(Some(pfill))`.
    #[must_use]
    pub fn with_pfill_model(mut self, model: Option<PFillModel>) -> SignalStrategy {
        self.pfill_model = model;
        self
    }

    /// Current regime (S1).
    #[must_use]
    pub const fn regime(&self) -> Regime {
        self.regime
    }

    /// Latest signal in raw price units (`predict × mid_raw × α`; 0.0
    /// before the first feature row).
    #[must_use]
    pub const fn signal_raw(&self) -> f64 {
        self.signal_raw
    }

    /// Book events since the last regime switch (hysteresis counter).
    #[must_use]
    pub const fn book_events_since_switch(&self) -> u64 {
        self.book_events_since_switch
    }

    /// Mean mark-out over the latest window (`None` before the first
    /// recorded fill mark-out).
    #[must_use]
    pub fn adverse_mean_markout(&self) -> Option<f64> {
        self.adverse.mean_markout()
    }

    /// Current EWMA variance estimate fed to GLFT (per-ms mid-return
    /// basis, see the σ² update in [`Strategy::on_event`]) —
    /// calibration/observability seam.
    #[must_use]
    pub const fn sigma_ewma(&self) -> f64 {
        self.ewma.value()
    }

    /// Whether the adverse-selection widening is active
    /// (`AdverseState::multiplier() > 1.0` ⇔ mean mark-out < 0).
    #[must_use]
    pub fn is_adverse(&self) -> bool {
        self.adverse.multiplier() > 1.0
    }

    /// Stage II TFA per-side latch state `[bid, ask]` — `true` = the side
    /// was pulled by the toxic-flow rule and is not re-placed while the
    /// adverse state stays toxic (observability seam for A/B readouts;
    /// `[false; 2]` whenever the rule is inactive).
    #[must_use]
    pub const fn tfa_suppressed(&self) -> [bool; 2] {
        self.tfa_suppressed
    }

    /// Stage II TFA: how many times the rule pulled a side (one per
    /// trigger; a side latches once per toxic episode). Observability
    /// only — never read by the decision path.
    #[must_use]
    pub const fn tfa_triggers(&self) -> u64 {
        self.tfa_triggers
    }

    /// Configuration this strategy runs under.
    #[must_use]
    pub const fn config(&self) -> &StrategyConfig {
        &self.cfg
    }

    /// Record one fill's mark-out directly — test/orchestrator seam; the
    /// engine itself records via the deferred `mid_{t+Δ}` sampling inside
    /// [`Strategy::on_event`].
    pub fn record_fill_markout(&mut self, markout: f64) {
        self.adverse.record_fill_markout(markout);
    }

    /// S1 regime selection for the current book event (before hysteresis).
    /// Priority order: Flatten (risk) → Shield (adverse) → directional
    /// QuoteBid/QuoteAsk (position-gated) → QuoteBoth (inventory managed)
    /// → Flat (nothing).
    fn desired_regime(&self, position_raw: i64) -> Regime {
        if position_raw.abs() > self.cfg.position_cap_raw {
            return Regime::Flatten;
        }
        if self.is_adverse() {
            return Regime::Shield;
        }
        if self.signal_raw > self.cfg.signal_threshold_raw && position_raw <= 0 {
            return Regime::QuoteBid;
        }
        if self.signal_raw < -self.cfg.signal_threshold_raw && position_raw >= 0 {
            return Regime::QuoteAsk;
        }
        if position_raw != 0 {
            return Regime::QuoteBoth;
        }
        Regime::Flat
    }

    /// Update the signal / EWMA state from one emitted feature row.
    fn absorb_row(&mut self, row: &FeatureRow, mid_x2_raw: i64) {
        let feats = row.feature_vector();
        // Model output: predicted 250 ms mid return as a FRACTION of mid.
        let signal = self.model.predict(&feats);
        // S3: fraction × price_raw × α = predicted move in raw units.
        let mid_raw = mid_x2_raw as f64 / 2.0;
        self.signal_raw = signal * mid_raw * self.cfg.alpha;
        // GLFT σ²: EWMA variance of mid returns, Δt-normalized onto the
        // **per-ms basis** the GLFT config name `sigma_ewma_ms` pins.
        // Raw per-event returns shrink ∝ √Δt on a diffusion path, so an
        // update-frequency burst (same market vol, more book events) would
        // collapse σ² and narrow the quotes exactly during high activity —
        // backwards. Dividing by √Δt_ms puts every update on the per-ms
        // basis: σ² ≈ Var[1-ms mid return]; `glft_quotes` consumes the
        // same return² units as before, only the basis is now pinned.
        // (Decay stays per-update — a model parameter, `EWMA_ALPHA`.) Δt ≤
        // 0 (same-ms rows / non-monotone ts) clamps to 1 ms — a same-ms
        // return IS a 1-ms path sample; deterministic and total.
        let ret = match self.prev_mid {
            Some(prev) if prev > 0.0 => (row.mid - prev) / prev,
            _ => 0.0,
        };
        let dt_ms = match self.prev_row_ts_ms {
            Some(prev_ts) => (row.ts_ms - prev_ts).max(1),
            None => 1,
        };
        self.prev_mid = Some(row.mid);
        self.prev_row_ts_ms = Some(row.ts_ms);
        let _ = self.ewma.update(ret / (dt_ms as f64).sqrt());
    }

    /// Sample matured mark-outs against the current mid (P5: the caller
    /// measures `mid_{t+Δ}`; here Δ = [`MARKOUT_HORIZON_NS`] in sim time).
    /// A fill whose measurement time arrives on a book without a mid stays
    /// pending until a mid exists (never fabricated, never dropped).
    fn drain_markouts(&mut self, ctx: &EventCtx<'_>) {
        loop {
            let Some(&head) = self.pending.front() else {
                break;
            };
            if ctx.sim_time_ns < head.due_ns {
                break;
            }
            let Some(mid_x2) = ctx.book.mid_x2_raw() else {
                break; // no mid yet — the measurement waits, never guessed
            };
            self.pending.pop_front();
            let mid_raw = (mid_x2 / 2) as f64;
            let markout = (mid_raw - head.fill_price_raw as f64) * head.side_sign;
            self.adverse.record_fill_markout(markout);
        }
    }

    // --- Mark-out anchoring: fill-price attribution (round-2 C3). -------
    // The strategy trades POST-ONLY limits: a maker fill executes at OUR
    // order price, not the public print — the print can slip past our
    // level (slippage through it, multi-level sweeps, aggressor prints on
    // deeper levels). The fill FACT is the position delta on a trade
    // event; only the PRICE anchor is attributed here.

    /// Price to anchor a detected own fill's mark-out at.
    ///
    /// `fill_side` — the side of our resting orders implicated by the
    /// position delta direction (buy fill → Bid, sell fill → Ask);
    /// `trade_price_raw` — the public print; `current` — the open-order
    /// view as of this event (post-materialization: fully filled orders
    /// are already retired from it, which is why the pre-event
    /// [`Self::resting_mirror`] diff is needed at all).
    ///
    /// Attribution rules, in order (documented contract):
    /// 1. **Print-price match (FIFO)** — the earliest tracked resting
    ///    order on the fill side priced exactly at the public print. The
    ///    venue depletion model fills exactly the orders resting at the
    ///    print price, so every simulator-driven run anchors here — at
    ///    our own order price, which coincides with the print.
    /// 2. **Fill-consumed order (FIFO)** — otherwise the earliest tracked
    ///    order on the fill side that this event consumed: it vanished
    ///    from the current view (full fill) or its remaining qty shrank
    ///    (partial fill). Multi-level partial fills attribute FIFO at the
    ///    touch — venue sweeps consume the earliest-placed order first,
    ///    and one per-event net position delta records ONE mark-out whose
    ///    anchor is that first consumed order.
    /// 3. **Best-touch fallback** — otherwise the best resting order on
    ///    the fill side (a buy anchors at the highest resting bid, a sell
    ///    at the lowest resting ask): covers drivers that keep filled
    ///    orders in the view, and prints that filled us while resting
    ///    elsewhere on the side.
    /// 4. **`None`** — nothing tracked on the fill side (an externally
    ///    managed fill, e.g. after a strategy restart): the caller falls
    ///    back to the public print — the documented last resort, and the
    ///    only case where the legacy anchor survives.
    fn attribute_fill_price(
        &self,
        fill_side: Side,
        trade_price_raw: i64,
        current: &[OpenOrderView],
    ) -> Option<i64> {
        // Tracked candidates on the fill side, in placement order: the
        // mirror (pre-event view) first; orders placed since (new ids)
        // join at the back — placement order == id order in the sim.
        let mut tracked: Vec<(MirroredOrder, Option<i64>)> = self
            .resting_mirror
            .iter()
            .filter(|o| o.side == fill_side)
            .map(|&o| (o, Some(o.remaining_qty_raw)))
            .collect();
        for o in current.iter().filter(|o| o.side == fill_side) {
            if !tracked.iter().any(|(m, _)| m.order_id == o.order_id) {
                // No pre-event baseline → shrink detection inapplicable
                // (`None`); only the print-price rule can match it.
                tracked.push((
                    MirroredOrder {
                        order_id: o.order_id,
                        side: o.side,
                        price_raw: o.price_raw,
                        remaining_qty_raw: o.remaining_qty_raw,
                    },
                    None,
                ));
            }
        }
        // Rule 1 — print-price match (FIFO).
        if let Some(&(m, _)) = tracked
            .iter()
            .find(|&(m, _)| m.price_raw == trade_price_raw)
        {
            return Some(m.price_raw);
        }
        // Rule 2 — consumed by this event: vanished or shrunk (FIFO).
        // A mirror order that merely vanished could also have been
        // cancelled, but rule 2 is only reachable when rule 1 missed —
        // outside the sim's depletion model, where FIFO-at-the-touch is
        // the documented best-effort rule.
        for (m, pre_remaining) in &tracked {
            let consumed = match current.iter().find(|o| o.order_id == m.order_id) {
                None => pre_remaining.is_some(),
                Some(o) => pre_remaining.is_some_and(|pre| o.remaining_qty_raw < pre),
            };
            if consumed {
                return Some(m.price_raw);
            }
        }
        // Rule 3 — best touch on the fill side.
        let prices = current
            .iter()
            .filter(|o| o.side == fill_side)
            .map(|o| o.price_raw);
        match fill_side {
            Side::Bid => prices.max(),
            Side::Ask => prices.min(),
        }
    }

    /// Refresh the resting-order mirror from the current view (the
    /// post-materialization truth of this event; actions returned now
    /// enter the view — and the mirror — when they materialize later).
    fn refresh_resting_mirror(&mut self, current: &[OpenOrderView]) {
        self.resting_mirror = current
            .iter()
            .map(|o| MirroredOrder {
                order_id: o.order_id,
                side: o.side,
                price_raw: o.price_raw,
                remaining_qty_raw: o.remaining_qty_raw,
            })
            .collect();
    }

    // --- Stage I: P(Fill)-scaled sizing (active only when the config
    // flag is set AND a model is attached; every method below is a no-op
    // otherwise and the tracking state stays empty). --------------------

    /// P(Fill) sizing is live only when BOTH the config flag is set and a
    /// validated model is attached — the flag alone must not change any
    /// behavior (bit-identical control requirement).
    fn pfill_active(&self) -> bool {
        self.cfg.pfill_sizing.enabled && self.pfill_model.is_some()
    }

    /// TFA engine rule (Stage II) is live when ITS flag is set and a
    /// validated model is attached — deliberately independent of the
    /// sizing master switch (`enabled`): the cancel-before-fill rule does
    /// not need the size scaling to be active, and vice versa. Both flags
    /// off (or no model) → the engine is bit-identical to the legacy one.
    fn tfa_active(&self) -> bool {
        self.cfg.pfill_sizing.pfill_tfa_enabled && self.pfill_model.is_some()
    }

    /// Any P(Fill) tracking (touch-level history for the depletion-rate
    /// feature) is maintained while EITHER feature is live — both consume
    /// the same 6-feature semantics, so both need the same history.
    fn pfill_tracked(&self) -> bool {
        self.pfill_active() || self.tfa_active()
    }

    /// Push one touch-level sample and prune the trailing
    /// [`PFILL_DEPLETION_WINDOW_MS`] window (one entry per book event; the
    /// deque stays window-sized because every book event prunes — a future
    /// lookup's reference time is `t − window` with `t > now`, so samples
    /// older than `now − window` can never be selected again). Capacity
    /// guard mirrors the gate harness's `P6_LEVEL_HIST_CAP`.
    fn record_touch_snapshot(&mut self, ctx: &EventCtx<'_>) {
        let now_ms = ctx.sim_time_ns.div_euclid(1_000_000);
        self.pfill_level_hist.push_back(TouchSample {
            ts_ms: now_ms,
            bid_px: ctx.book.best_bid().map_or(0, |p| p.raw()),
            bid_qty: ctx.book.best_bid_qty().map_or(0, |q| q.raw()),
            ask_px: ctx.book.best_ask().map_or(0, |p| p.raw()),
            ask_qty: ctx.book.best_ask_qty().map_or(0, |q| q.raw()),
        });
        while self
            .pfill_level_hist
            .front()
            .is_some_and(|s| s.ts_ms < now_ms - PFILL_DEPLETION_WINDOW_MS)
        {
            self.pfill_level_hist.pop_front();
        }
        while self.pfill_level_hist.len() > PFILL_LEVEL_HIST_CAP {
            self.pfill_level_hist.pop_front();
        }
    }

    /// Queue depletion rate of the level at `(side, price_raw)` over the
    /// trailing [`PFILL_DEPLETION_WINDOW_MS`], raw qty per ms. `q_now` is
    /// the decision-time level qty (the `book_level_qty` lookup, the same
    /// term the q_ahead proxy uses). Reference-sample selection — the
    /// documented gate-harness fallback rules:
    /// 1. the LAST touch-history sample at/before `now − window` matching
    ///    the price — the level's state "N ms ago";
    /// 2. else the OLDEST matching sample inside the window (the level was
    ///    not the touch that far back — the touch moved onto this price
    ///    recently);
    /// 3. else (the price never was the touch in the window — deeper
    ///    offsets than touch-joining configs) the neutral rate 0.0.
    fn depletion_rate(&self, side: Side, price_raw: i64, now_ms: i64, q_now: i64) -> f64 {
        let t_ref = now_ms - PFILL_DEPLETION_WINDOW_MS;
        let mut qty_then: Option<(i64, i64)> = None; // rule 1 — last match wins
        let mut oldest_in_window: Option<(i64, i64)> = None; // rule 2 — first match kept
        for s in &self.pfill_level_hist {
            let (px, qty) = match side {
                Side::Bid => (s.bid_px, s.bid_qty),
                Side::Ask => (s.ask_px, s.ask_qty),
            };
            if px != price_raw {
                continue;
            }
            if s.ts_ms <= t_ref {
                qty_then = Some((s.ts_ms, qty));
            } else if oldest_in_window.is_none() {
                oldest_in_window = Some((s.ts_ms, qty));
            }
        }
        let (ts_then, q_then) = match (qty_then, oldest_in_window) {
            (Some(v), _) => v,
            (None, Some(v)) => v,
            (None, None) => return 0.0,
        };
        let elapsed_ms = now_ms - ts_then;
        if elapsed_ms <= 0 {
            return 0.0; // only possible for the just-recorded decision sample
        }
        (q_now - q_then) as f64 / elapsed_ms as f64
    }

    /// The 6 gate-harness features at `(side, price_raw)` for an order of
    /// `size_raw` — the ONE feature-semantics definition shared by both
    /// P(Fill) consumers: the placement-time sizing path and the Stage II
    /// TFA resting-side check (feature order documented on
    /// [`dte_pricing::PFillModel`]). `exclude_order_id` — a resting order
    /// whose remaining qty must NOT count into the q_ahead proxy: the
    /// sizing path passes `None` (the candidate order is not resting yet,
    /// so every resting same-price order is ahead of it — the legacy
    /// expression, unchanged), the TFA check passes the evaluated order's
    /// own id (its remaining qty is not queue ahead of it). At most one
    /// order per side rests in practice — [`manage_orders`] keeps a single
    /// exact match per side — so excluding the evaluated order leaves
    /// exactly the queue ahead of it.
    fn pfill_features_at(
        &self,
        ctx: &EventCtx<'_>,
        side: Side,
        price_raw: i64,
        size_raw: i64,
        exclude_order_id: Option<u64>,
    ) -> [f64; 6] {
        let now_ms = ctx.sim_time_ns.div_euclid(1_000_000);
        let tick_raw = self.feat_cfg.tick.raw() as f64;
        let touch_raw = match side {
            Side::Bid => ctx.book.best_bid(),
            Side::Ask => ctx.book.best_ask(),
        };
        let distance_ticks = match touch_raw {
            Some(t) => (price_raw - t.raw()).abs() as f64 / tick_raw,
            None => 0.0, // defensive: a placed side always has a touch
        };
        // q_ahead proxy — the simulator's `materialize_place` rule
        // evaluated at decision time: venue qty at our level + our own
        // earlier resting orders at the same price (minus any excluded
        // order — see the parameter doc).
        let venue_qty = book_level_qty(ctx.book, side, price_raw);
        let mut q_ahead = venue_qty;
        for o in ctx.open_orders.iter().filter(|o| {
            o.side == side && o.price_raw == price_raw && Some(o.order_id) != exclude_order_id
        }) {
            q_ahead = q_ahead.saturating_add(o.remaining_qty_raw);
        }
        // Depletion tracks the VENUE level (our own orders are not part of
        // the venue feed) — equal to q_ahead for touch-joining configs.
        let depletion_rate = self.depletion_rate(side, price_raw, now_ms, venue_qty);
        // Spread / trade rate: the extractor row this decision used.
        let (spread_ticks, trade_rate) = match self.rows.last() {
            Some(r) => (r.spread_ticks, r.trade_rate),
            None => (0.0, 0.0), // defensive default (no emitted row yet)
        };
        [
            distance_ticks,
            q_ahead as f64 / PFILL_QTY_SCALE,
            size_raw as f64 / PFILL_QTY_SCALE,
            spread_ticks,
            trade_rate,
            depletion_rate,
        ]
    }

    /// Predict P(fill) for one placement (gate-harness 6-feature row —
    /// feature semantics documented on [`dte_pricing::PFillModel`]) and
    /// record it into the rolling `p_ref` window (evicting entries older
    /// than `p_ref_window_ms`). Caller must ensure [`pfill_active`].
    fn pfill_predict_at(
        &mut self,
        ctx: &EventCtx<'_>,
        side: Side,
        price_raw: i64,
        size_raw: i64,
    ) -> f64 {
        let features = self.pfill_features_at(ctx, side, price_raw, size_raw, None);
        let p = self
            .pfill_model
            .as_ref()
            .expect("pfill_active implies a model")
            .predict_proba(&features);
        // Rolling p_ref window: record, then evict older than the window.
        let now_ms = ctx.sim_time_ns.div_euclid(1_000_000);
        let id = self.pfill_p_next_id;
        self.pfill_p_next_id += 1;
        self.pfill_p_window.push_back((now_ms, p));
        // Sorted-mirror insert: key `(p, id)` is unique (ids never reused)
        // and orders exactly like `sort_by(total_cmp)` up to tie order —
        // order statistics are tie-permutation invariant, so the median
        // below is bit-identical to the sort-based one.
        let pos = self
            .pfill_p_sorted
            .partition_point(|&(sid, sp)| (sp, sid) < (p, id));
        self.pfill_p_sorted.insert(pos, (id, p));
        let horizon = now_ms.saturating_sub(self.cfg.pfill_sizing.p_ref_window_ms.max(1));
        while self
            .pfill_p_window
            .front()
            .is_some_and(|&(ts, _)| ts < horizon)
        {
            let (_, front_p) = self.pfill_p_window.pop_front().expect("front checked");
            let front_id = self.pfill_p_front_id;
            self.pfill_p_front_id += 1;
            let pos = self
                .pfill_p_sorted
                .partition_point(|&(sid, sp)| (sp, sid) < (front_p, front_id));
            debug_assert_eq!(
                self.pfill_p_sorted.get(pos),
                Some(&(front_id, front_p)),
                "sorted mirror and window must stay in 1:1 correspondence"
            );
            self.pfill_p_sorted.remove(pos);
        }
        p
    }

    /// Scale factor for one placement: `clamp(p / p_ref, size_floor, 1.0)`
    /// where `p_ref` is the median of the rolling prediction window — read
    /// as order statistics off the sorted mirror
    /// ([`Self::pfill_p_sorted`], O(1); see the field doc for why the
    /// mirror, and why the values are bit-identical to a per-call sort) —
    /// with the neutral warmup value until [`PFILL_WARMUP_SAMPLES`]
    /// samples are in. Config fields are defensively sanitized (NaN/±inf
    /// `size_floor` degrades to the 0.2 default, out-of-range values clamp
    /// into `[0, 1]`; same for the warmup). A degenerate reference (`p_ref
    /// ≤ 0` — every recent prediction was exactly 0) carries no relative
    /// signal → unscaled (factor 1.0).
    fn pfill_scale(&self, p: f64) -> f64 {
        let pc = &self.cfg.pfill_sizing;
        let floor = if pc.size_floor.is_finite() {
            pc.size_floor
        } else {
            0.2
        };
        let floor = floor.clamp(0.0, 1.0);
        let warmup = if pc.p_ref_warmup.is_finite() {
            pc.p_ref_warmup
        } else {
            0.5
        };
        let warmup = warmup.clamp(0.0, 1.0);
        let p_ref = if self.pfill_p_sorted.len() >= PFILL_WARMUP_SAMPLES {
            // Rolling median over the SAME multiset a `sort_by(total_cmp)`
            // would produce (the mirror is sorted by `(p, id)`; the k-th
            // smallest VALUE does not depend on tie order). The even case
            // averages the two central order statistics.
            let n = self.pfill_p_sorted.len();
            let mid = n / 2;
            if n % 2 == 1 {
                self.pfill_p_sorted[mid].1
            } else {
                (self.pfill_p_sorted[mid - 1].1 + self.pfill_p_sorted[mid].1) / 2.0
            }
        } else {
            warmup
        };
        if p_ref.is_finite() && p_ref > 0.0 {
            (p / p_ref).clamp(floor, 1.0)
        } else {
            1.0
        }
    }

    /// Place-time size for one side. Legacy pass-through (the base size,
    /// already lot-quantized by [`quote_qty`]) when P(Fill) sizing is
    /// inactive — bit-identical to the pre-Stage-I engine. Active path:
    /// predict `p` at `(side, price)`, scale = `clamp(p / p_ref, floor,
    /// 1.0)`, `quantize(base × scale)`; a scaled size of 0 skips the
    /// placement exactly like the legacy 0-skip (the side is left empty →
    /// its leftovers cancel through the normal cadence).
    fn place_qty(&mut self, ctx: &EventCtx<'_>, side: Side, price_raw: i64, base_qty: i64) -> i64 {
        if !self.pfill_active() {
            return base_qty;
        }
        if base_qty <= 0 {
            return 0; // no inventory room: no placement, no window sample
        }
        let p = self.pfill_predict_at(ctx, side, price_raw, base_qty);
        let scale = self.pfill_scale(p);
        scaled_quote_qty(base_qty, scale, self.cfg.lot_floor_raw())
    }

    // --- Stage II: TFA engine rule (toxic flow avoidance) — the
    // reviewer's «P(Fill) > 0.8 но mark_out < 0 → отменить до филла» at
    // the production-strategy level (WS2 implements the sim-quoter
    // variant). Active only when the TFA flag is set AND a model is
    // attached ([`tfa_active`]). The toxic gate REUSES the P5
    // [`AdverseState`] (`is_adverse` ⇔ mean mark-out < 0 — the state that
    // drives Shield; its rolling window IS the documented hysteresis), so
    // there is no second toxicity detector and no bypass of the Shield
    // machinery: the rule only latches wanted-quote slots off. ----------

    /// Stage II TFA state update — once per book event, before the quote
    /// decision (the requote cadence regime transitions are evaluated on).
    /// Caller must ensure [`tfa_active`].
    ///
    /// * **Adverse state cleared** (the P5 lift rule) → every latch
    ///   resets; re-placement resumes through the normal regime path.
    /// * **Adverse state toxic** → each not-yet-latched side on which a
    ///   RESTING order's predicted fill probability exceeds
    ///   [`PFILL_TFA_P_THRESHOLD`] latches ([`tfa_side_high_p`]; one
    ///   counted trigger per side per toxic episode). A side with nothing
    ///   resting is left alone: there is nothing to pull.
    /// * [`Regime::Flatten`] never latches a side — its reduce-only order
    ///   is risk reduction (it does still honor a latch set earlier).
    fn tfa_update(&mut self, ctx: &EventCtx<'_>) {
        if !self.is_adverse() {
            self.tfa_suppressed = [false; 2];
            return;
        }
        if self.regime == Regime::Flatten {
            return;
        }
        for (side, idx) in [(Side::Bid, BID), (Side::Ask, ASK)] {
            if self.tfa_suppressed[idx] || !self.tfa_side_high_p(ctx, side) {
                continue;
            }
            self.tfa_suppressed[idx] = true;
            self.tfa_triggers += 1;
        }
    }

    /// Whether some RESTING order on `side` predicts a fill probability
    /// above [`PFILL_TFA_P_THRESHOLD`] at its own price — the P(Fill) half
    /// of the reviewer's rule, on the SAME 6-feature semantics as the
    /// sizing path ([`pfill_features_at`]; the order is excluded from its
    /// own q_ahead, and its remaining qty is the size feature). `false`
    /// when nothing rests on the side. Caller must ensure [`tfa_active`].
    fn tfa_side_high_p(&self, ctx: &EventCtx<'_>, side: Side) -> bool {
        let model = self
            .pfill_model
            .as_ref()
            .expect("tfa_active implies a model");
        ctx.open_orders.iter().filter(|o| o.side == side).any(|o| {
            let features = self.pfill_features_at(
                ctx,
                side,
                o.price_raw,
                o.remaining_qty_raw,
                Some(o.order_id),
            );
            model.predict_proba(&features) > PFILL_TFA_P_THRESHOLD
        })
    }

    /// Quote requests for the current regime, or `None` when the book has
    /// no safe two-sided top (one-sided / locked / crossed → STP: skip
    /// quoting, cancel leftovers). Slot 0 = bid, slot 1 = ask.
    ///
    /// Takes `&mut self`: the active P(Fill) path records predictions and
    /// touch history (Stage I).
    fn wanted_quotes(&mut self, ctx: &EventCtx<'_>) -> Option<[Option<QuoteIntent>; 2]> {
        let (Some(best_bid), Some(best_ask)) = (ctx.book.best_bid(), ctx.book.best_ask()) else {
            return None;
        };
        let bb = best_bid.raw();
        let ba = best_ask.raw();
        if bb >= ba {
            return None; // locked/crossed book: post-only would reject — skip
        }
        let pos = ctx.position_raw;
        let qty = quote_qty(pos, &self.cfg);
        let mut wanted: [Option<QuoteIntent>; 2] = [None, None];
        match self.regime {
            Regime::Flat => {}
            Regime::QuoteBid => {
                if qty > 0 {
                    let bid_qty = self.place_qty(ctx, Side::Bid, bb, qty);
                    if bid_qty > 0 {
                        wanted[BID] = Some(QuoteIntent {
                            price_raw: bb,
                            qty_raw: bid_qty,
                        });
                    }
                }
            }
            Regime::QuoteAsk => {
                if qty > 0 {
                    let ask_qty = self.place_qty(ctx, Side::Ask, ba, qty);
                    if ask_qty > 0 {
                        wanted[ASK] = Some(QuoteIntent {
                            price_raw: ba,
                            qty_raw: ask_qty,
                        });
                    }
                }
            }
            Regime::QuoteBoth | Regime::Shield => {
                // Shield widens the half-spread via the adverse multiplier
                // (1.0 when neutral); rounding keeps raw-unit exactness.
                let mult = self.adverse.multiplier();
                let delta_eff = ((self.cfg.delta_floor_raw() as f64) * mult)
                    .round()
                    .max(1.0) as i64;
                // S3: this is the no-directional-view path — the fused
                // fair shift is clamped to ±threshold (a view beyond the
                // threshold routes to QuoteBid/QuoteAsk; here it must not
                // drag a two-sided pair across the book).
                let thr = self.cfg.signal_threshold_raw;
                let mm_signal = self.signal_raw.clamp(-thr, thr);
                let quotes = compute_microprice(ctx.book, &self.micro_cfg).and_then(|mp| {
                    two_sided_quotes(
                        &mp,
                        mm_signal,
                        pos,
                        delta_eff,
                        self.ewma.value(),
                        &self.glft_cfg,
                    )
                });
                let Some((bid, ask)) = quotes else {
                    return Some(wanted); // STP skip cycle: cancels only
                };
                if qty > 0 {
                    // Each side is a separate placement with its own
                    // price → its own predicted p (both recorded into the
                    // p_ref window when P(Fill) sizing is active).
                    let bid_qty = self.place_qty(ctx, Side::Bid, bid, qty);
                    let ask_qty = self.place_qty(ctx, Side::Ask, ask, qty);
                    if bid_qty > 0 {
                        wanted[BID] = Some(QuoteIntent {
                            price_raw: bid,
                            qty_raw: bid_qty,
                        });
                    }
                    if ask_qty > 0 {
                        wanted[ASK] = Some(QuoteIntent {
                            price_raw: ask,
                            qty_raw: ask_qty,
                        });
                    }
                }
            }
            Regime::Flatten => {
                // Opposite side only, reduce-only size, at the touch.
                // Deliberately NOT P(Fill)-scaled: flattening is risk
                // reduction — shrinking it on a low fill probability
                // would throttle the de-risking exit.
                let reduce = reduce_qty(pos, &self.cfg);
                if reduce > 0 {
                    if pos > 0 {
                        wanted[ASK] = Some(QuoteIntent {
                            price_raw: ba,
                            qty_raw: reduce,
                        });
                    } else {
                        wanted[BID] = Some(QuoteIntent {
                            price_raw: bb,
                            qty_raw: reduce,
                        });
                    }
                }
            }
        }
        // Stage II TFA overlay: a latched side quotes nothing —
        // wanted[idx] = None makes `manage_orders` cancel every resting
        // order on the side (the "cancel before fill" half) and place
        // nothing (the "skip re-placing" half) through the normal cadence.
        // The latch itself is owned by [`tfa_update`]: it sets while the
        // adverse state is toxic and resets when that state clears (the P5
        // lift rule) — the regime switch into/out of Shield stays with the
        // existing min_requote_events hysteresis, nothing is forced.
        // Flatten is exempt: the reduce-only exit is risk reduction,
        // never throttled by fill probability (the sizing-path principle).
        if self.tfa_active() && self.regime != Regime::Flatten {
            for idx in [BID, ASK] {
                if self.tfa_suppressed[idx] {
                    wanted[idx] = None;
                }
            }
        }
        Some(wanted)
    }
}

/// Venue level qty at `(side, price_raw)` — the exact
/// `crates/backtester/src/sim.rs::level_qty` binary-search semantic
/// (best-first sorted side), with an absent level mapped to 0 (the sim's
/// `unwrap_or(0)`). This is the "venue qty at our price level" term of
/// the place-time q_ahead proxy and the "level qty now" term of the
/// depletion rate — shared semantics with the P6 gate harness.
fn book_level_qty(book: &OrderBook, side: Side, price_raw: i64) -> i64 {
    let s = match side {
        Side::Bid => book.bids(),
        Side::Ask => book.asks(),
    };
    let (mut lo, mut hi) = (0usize, s.len());
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let Some((p, q)) = s.level(mid) else {
            return 0;
        };
        if p == price_raw {
            return q;
        }
        // Target better than probed price → target lies to the left.
        let target_is_better = match side {
            Side::Bid => price_raw > p,
            Side::Ask => price_raw < p,
        };
        if target_is_better {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    0
}

/// Reconcile resting orders with the requested quotes (deterministic):
/// per side — cancel every order that does not exactly match the wanted
/// `(price, remaining)`; keep the first exact match (queue priority is
/// preserved across requotes); place a fresh post-only order when no
/// match rests. `None` / zero-size requests cancel the whole side.
fn manage_orders(open: &[OpenOrderView], wanted: &[Option<QuoteIntent>; 2]) -> Vec<Action> {
    let mut actions = Vec::new();
    for (side, idx) in [(Side::Bid, BID), (Side::Ask, ASK)] {
        let on_side: Vec<&OpenOrderView> = open.iter().filter(|o| o.side == side).collect();
        match wanted[idx] {
            Some(intent) if intent.qty_raw > 0 && intent.price_raw > 0 => {
                let keep = on_side
                    .iter()
                    .find(|o| {
                        o.price_raw == intent.price_raw && o.remaining_qty_raw == intent.qty_raw
                    })
                    .copied();
                for o in on_side {
                    if Some(o) != keep {
                        actions.push(Action::Cancel {
                            order_id: o.order_id,
                        });
                    }
                }
                if keep.is_none() {
                    actions.push(Action::PlaceLimit {
                        side,
                        price_raw: intent.price_raw,
                        qty_raw: intent.qty_raw,
                        post_only: true,
                    });
                }
            }
            _ => {
                for o in on_side {
                    actions.push(Action::Cancel {
                        order_id: o.order_id,
                    });
                }
            }
        }
    }
    actions
}

/// Project one simulator event onto the wire model the feature extractor
/// consumes (`dte-recfmt`).
///
/// Timestamp mapping (documented boundary): the extractor's OFI decay and
/// trade-rate windows run on exchange ms; the simulator stream carries
/// `ts_local` ns only, so `exchange_ms = push_ms = ts_local_ns / 1e6`
/// (deterministic floor). Venue sequences carry over; `cross_seq` is not
/// represented in `SimEvent` and projects to 0. Batches larger than the
/// inline window take the `BookLarge` slow path, mirroring the recorder.
#[must_use]
pub fn wire_from_sim(ev: &SimEvent) -> WireEvent {
    let ms = ev.ts_local_ns().div_euclid(1_000_000);
    let ts = Ts {
        exchange_ms: ms,
        push_ms: ms,
        local_ns: ev.ts_local_ns(),
    };
    match ev {
        SimEvent::Book {
            seq,
            snapshot,
            updates,
            ..
        } => {
            if updates.len() <= MAX_UPDATES_PER_EVENT {
                let mut fixed: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
                for u in updates {
                    let _ = fixed.push(*u);
                }
                WireEvent::Book(BookDelta {
                    ts,
                    seq: *seq,
                    cross_seq: 0,
                    snapshot: *snapshot,
                    updates: fixed,
                })
            } else {
                WireEvent::BookLarge(Box::new(BookBatch {
                    ts,
                    seq: *seq,
                    cross_seq: 0,
                    snapshot: *snapshot,
                    updates: updates.clone().into_boxed_slice(),
                }))
            }
        }
        SimEvent::Trade {
            seq,
            price,
            qty,
            aggressor,
            ..
        } => WireEvent::Trade(Trade {
            ts,
            trade_id: *seq,
            price: *price,
            qty: *qty,
            aggressor: *aggressor,
        }),
        SimEvent::Funding { rate_e9, .. } => WireEvent::Funding(FundingSample {
            ts,
            rate_e9: *rate_e9,
        }),
        SimEvent::RefPrice {
            mark_raw,
            index_raw,
            ..
        } => WireEvent::RefPrice(RefPrice {
            ts,
            mark_raw: *mark_raw,
            index_raw: *index_raw,
        }),
    }
}

/// Apply one `SimEvent::Book` batch to `book` with the simulator's
/// receiver semantics (any non-`None` snapshot = clear + apply, `Set`
/// absolute, `Add` delta, 0 = delete). Shared by tests and the bench
/// driver; the strategy itself only ever reads the book.
pub fn apply_book_to(book: &mut OrderBook, snapshot: SnapshotKind, updates: &[BookUpdate]) {
    if snapshot != SnapshotKind::None {
        book.clear();
    }
    for u in updates {
        let res = match u.kind {
            UpdateKind::Set(q) => book.set_level(u.side, u.price.raw(), q.raw()),
            UpdateKind::Add(q) => book.add_delta(u.side, u.price.raw(), q.raw()),
        };
        let _ = res; // data anomalies mirror the simulator: state unchanged
    }
}

impl Strategy for SignalStrategy {
    fn on_event(&mut self, ctx: &EventCtx<'_>) -> Vec<Action> {
        // (1) Features: every event kind updates extractor state (book
        // events emit ≤ 1 row; trades refresh the trade-rate window).
        let wire = wire_from_sim(ctx.event);
        self.extractor
            .on_event_into(&wire, &self.feat_cfg, &mut self.rows);

        // (2) Adverse correction: sample due mark-outs against this
        // event's mid (sim-time horizon, FIFO order).
        self.drain_markouts(ctx);

        // (3) Fill detection: the simulator moves position only on trade
        // events, so a position delta here is exactly this event's fill.
        // The PRICE anchor is attributed to OUR resting order (post-only
        // maker fills execute at our limit — see [`attribute_fill_price`]);
        // the public print is the documented last-resort anchor only when
        // nothing is tracked on the fill side.
        if let SimEvent::Trade { price, .. } = ctx.event {
            let fill = ctx.position_raw - self.last_pos_raw;
            if fill != 0 {
                let fill_side = if fill > 0 { Side::Bid } else { Side::Ask };
                let fill_price_raw = self
                    .attribute_fill_price(fill_side, price.raw(), ctx.open_orders)
                    .unwrap_or_else(|| price.raw());
                self.pending.push_back(PendingMarkout {
                    fill_price_raw,
                    side_sign: if fill > 0 { 1.0 } else { -1.0 },
                    due_ns: ctx.sim_time_ns.saturating_add(MARKOUT_HORIZON_NS),
                });
            }
        }
        self.last_pos_raw = ctx.position_raw;
        // Mirror refresh: after the attribution diff consumed the pre-event
        // view, on EVERY event (fills are trade events and return below).
        self.refresh_resting_mirror(ctx.open_orders);

        // Trades update position/mark-out state internally but never
        // trigger transitions or requotes (requote cadence = book events).
        if !matches!(ctx.event, SimEvent::Book { .. }) {
            return Vec::new();
        }

        // (4) Signal + regime (transitions happen only on book events).
        // Hysteresis: the switch is allowed only when at least
        // `min_requote_events` book events passed since the last switch
        // (`elapsed` is the counter BEFORE this event; the counter starts
        // primed so the very first decision is not blocked).
        let elapsed = self.book_events_since_switch;
        self.book_events_since_switch = self.book_events_since_switch.saturating_add(1);
        let row = self.rows.last().copied();
        if let (Some(row), Some(mid_x2)) = (row, ctx.book.mid_x2_raw()) {
            self.absorb_row(&row, mid_x2);
        }
        let desired = self.desired_regime(ctx.position_raw);
        if desired != self.regime && elapsed >= self.cfg.min_requote_events {
            self.regime = desired;
            self.book_events_since_switch = 0;
        }

        // (5) Requote within the current regime. After a Replace snapshot
        // the venue book was wiped under any resting orders — they are
        // stale views and the price-mismatch path below cancels/replaces
        // them through the normal cadence.
        // P(Fill) tracking (depletion-rate history): one touch snapshot
        // per book event, ONLY while a P(Fill) consumer is active (sizing
        // or the Stage II TFA rule — both share the feature semantics; one
        // branch of cost otherwise — the bit-identical control guarantee).
        if self.pfill_tracked() {
            self.record_touch_snapshot(ctx);
        }
        // Stage II TFA latch update — after the touch snapshot (the
        // resting-order features read it) and before the quote decision
        // that honors the latches. One branch when the rule is off.
        if self.tfa_active() {
            self.tfa_update(ctx);
        }
        match self.wanted_quotes(ctx) {
            Some(wanted) => manage_orders(ctx.open_orders, &wanted),
            None => ctx
                .open_orders
                .iter()
                .map(|o| Action::Cancel {
                    order_id: o.order_id,
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dte_core::events::Aggressor;
    use dte_core::fixed::{Price, Qty};

    fn upd(side: Side, price_raw: i64, qty_raw: i64) -> BookUpdate {
        BookUpdate {
            side,
            price: Price::from_raw(price_raw).expect("valid price"),
            kind: UpdateKind::Set(Qty::from_raw(qty_raw).expect("valid qty")),
        }
    }

    #[test]
    fn wire_conversion_inline_book_and_trade() {
        let ev = SimEvent::Book {
            ts_local_ns: 1_796_600_123_456_789,
            seq: 42,
            snapshot: SnapshotKind::None,
            updates: vec![upd(Side::Bid, 100, 5), upd(Side::Ask, 200, 7)],
        };
        let wire = wire_from_sim(&ev);
        let WireEvent::Book(d) = &wire else {
            panic!("inline batch must map to WireEvent::Book, got {wire:?}");
        };
        assert_eq!(d.seq, 42);
        assert_eq!(d.ts.exchange_ms, 1_796_600_123);
        assert_eq!(d.ts.local_ns, 1_796_600_123_456_789);
        assert_eq!(d.updates.len(), 2);

        let trade = SimEvent::Trade {
            ts_local_ns: 1_000_000_001,
            seq: 7,
            price: Price::from_raw(50_000_000).unwrap(),
            qty: Qty::from_raw(1_000).unwrap(),
            aggressor: Some(Aggressor::Buy),
        };
        let WireEvent::Trade(t) = wire_from_sim(&trade) else {
            panic!("trade must map to WireEvent::Trade");
        };
        assert_eq!(t.trade_id, 7);
        assert_eq!(t.price.raw(), 50_000_000);
        assert_eq!(t.aggressor, Some(Aggressor::Buy));
    }

    #[test]
    fn wire_conversion_large_batch() {
        let updates: Vec<BookUpdate> = (0..20)
            .map(|k| upd(Side::Bid, 1_000 - k * 10, 100))
            .collect();
        let ev = SimEvent::Book {
            ts_local_ns: 2_000_000,
            seq: 1,
            snapshot: SnapshotKind::Replace,
            updates,
        };
        let wire = wire_from_sim(&ev);
        let WireEvent::BookLarge(b) = &wire else {
            panic!("20 updates must take the BookLarge path");
        };
        assert_eq!(b.updates.len(), 20);
        assert_eq!(b.snapshot, SnapshotKind::Replace);
    }

    #[test]
    fn apply_book_to_mirrors_receiver_semantics() {
        let mut book = OrderBook::new();
        apply_book_to(
            &mut book,
            SnapshotKind::None,
            &[upd(Side::Bid, 99, 10), upd(Side::Ask, 101, 10)],
        );
        assert_eq!(book.mid_x2_raw(), Some(200));
        // Replace clears, then applies.
        apply_book_to(
            &mut book,
            SnapshotKind::Replace,
            &[upd(Side::Bid, 50, 3), upd(Side::Ask, 52, 4)],
        );
        assert_eq!(book.best_bid().map(|p| p.raw()), Some(50));
        assert_eq!(book.best_ask().map(|p| p.raw()), Some(52));
        // Zero set deletes.
        apply_book_to(&mut book, SnapshotKind::None, &[upd(Side::Ask, 52, 0)]);
        assert_eq!(book.best_ask(), None);
    }
}
