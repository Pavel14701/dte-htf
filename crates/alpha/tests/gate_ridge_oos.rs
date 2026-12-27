//! PROJECT GATE (PR №5, HTF_PLAN II.5): Ridge signals, real PROD archive,
//! honest simulator, Sharpe OOS **after fees**.
//!
//! Pipeline per symbol (wire contract D4: one stream = one symbol):
//! real archive (data/frozen_v07/sym1..3) → features (alpha) → purged
//! walk-forward folds → per-fold Ridge models → the SAME archive through
//! the backtester with a signal-quoter that only quotes inside OOS test
//! windows → per-second PnL series. The per-symbol series are pooled
//! across symbols (portfolio view) for Sharpe/DSR/PBO/bootstrap vs the
//! α = 0 baseline.
//!
//! Mechanical asserts: exact ledger match, no structurally impossible
//! numbers. The ALPHA VERDICT is reported — plan rule: Sharpe OOS ≤ 0
//! after fees → STOP, do not proceed.
//!
//! ```sh
//! DTE_ARCHIVE_DIR=<data/frozen_v07 abs path> cargo test -p dte-alpha \
//!   --test gate_ridge_oos -- --ignored --release --nocapture
//! ```
//!
//! The sibling test [`gate_pbo_cscv_sweep`] reuses this harness for the
//! honest multi-config CSCV PBO (plan II.2.3: ≥ 5–10 configs; acceptance
//! caveat №2: the old PBO = 0.9 on 3 configs was noise). The sibling test
//! [`gate_huber_vs_ridge`] (Stage G, plan II.2.9 step 2) reuses the same
//! harness to compare per-fold **Huber** M-estimator fits against the
//! committed Ridge fits on a max-drawdown gate (PRINTED verdict, never
//! asserted).
//!
//! # REWORK CAMPAIGN CONTRACT (Workstream 2, 2026-12-12) — measure-and-print
//!
//! The directional edge did NOT survive the honest simulator (v4 FAIL,
//! pooled −1.546); the campaign rebuilds the feature stack (WS1:
//! FeatureRow v2 — raw volume-decayed OFI, CVD slot, no EMA) and measures
//! a queue/toxicity-based approach (WS2, this file). Two campaign rules
//! bind this harness:
//!
//! 1. **POSITION-NEUTRAL CAPTURE SHARPE is the primary metric.** The SIM
//!    HONESTY decomposition showed a trending window lets ANY
//!    inventory-taking strategy ride trend drift into a raw Sharpe that
//!    is not skill (sym1: +22.98 USD PnL vs +24.44 USD drift on a
//!    terminal short — trend-dominated). Every Sharpe print in this file
//!    therefore carries a CAPTURE Sharpe next to it:
//!    `capture_t = Δequity_t − position_{t−1}·Δmid_t` (see
//!    [`capture_series`]). capture ≪ raw ⇒ the run was riding the trend.
//! 2. **Controls are env-pinned per campaign, not hard-coded.** The
//!    committed post-fix control numbers (597 fills / −1.546 Sharpe) died
//!    when WS1 landed FeatureRow v2, and every sim-path number measured
//!    before the H5 fix (2026-12-12, next point) with them — exactly as
//!    the contract expects. The pinned control asserts read the
//!    CURRENT-campaign control from `DTE_CONTROL_JSON` (flat JSON:
//!    `{"fills":3732,"sharpe":-33.338,"sharpe_trunc":-35.046}`, keys:
//!    `fills` = pooled α2 fill records; `sharpe` = pooled α2 raw Sharpe
//!    under the MAIN-gate pooling — the per-symbol per-second series
//!    CONCATENATED at full length (`gate_ridge_oos_after_fees`,
//!    `gate_huber_vs_ridge`); `sharpe_trunc` = the same run under the
//!    TFA-gate pooling — every symbol truncated to the shortest series
//!    before concatenating (`gate_tfa_ab`, `gate_feature_ablation`). Both
//!    at 3-dp print precision. Neither is a time-aligned portfolio sum;
//!    the main gate prints that one as a diagnostic). When the env var
//!    is absent the pin is SKIPPED with a loud print — measure-and-print
//!    mode: measure, print, re-pin per campaign via the env var.
//! 3. **H5 (2026-12-12): the quoter sees the real book.** The harness used
//!    to feed the quoter's extractor through a private sim→wire copy that
//!    truncated every book batch to the 16-update inline window: the
//!    quoter of every economic gate never saw the venue book (99.99 %
//!    crossed rows on sym1). It now feeds through the PRODUCTION
//!    converter (`dte_strategy::wire_from_sim`) under a hard per-event
//!    assert, and every sim gate asserts `rows_crossed == 0`. All
//!    sim-path numbers measured before the fix are void.
//!
//! CURRENT campaign pin, measured 2026-12-12 on `data/frozen_v07` with
//! the H5/H6-fixed harness (set alongside the archive dir):
//!
//! ```sh
//! DTE_ARCHIVE_DIR="C:/Users/Pashtet/Desktop/dte-htf/data/frozen_v07" \
//!   DTE_CONTROL_JSON='{"fills":3732,"sharpe":-33.338,"sharpe_trunc":-35.046}' \
//!   cargo test --release -j 2 -p dte-alpha --test gate_ridge_oos -- --ignored --nocapture
//! ```
//! (run from the workspace root; NEVER `data/live` — a recorder is
//! writing to it, the gate reads the FROZEN snapshot `data/frozen_v07`).

use dte_alpha::extract_archive::extract_archive;
use dte_alpha::features::{label_rows, FeatureConfig, FeatureExtractor, FeatureRow, LabeledRow};
use dte_alpha::lin::sigmoid;
use dte_alpha::lin::RidgeModel;
use dte_alpha::validation::{
    block_bootstrap_pvalue, pbo_cscv, pearson_ic, purged_walk_forward, WfConfig, WfFold,
};
use dte_alpha::validation::{
    brier_score, ece, log_loss, precision_recall_at, reliability_bins, roc_auc, ReliabilityBin,
};
use dte_backtester::{Action, SimConfig, SimEvent, Strategy};
use dte_core::book::Side;
use dte_core::events::SnapshotKind;
use dte_core::fixed::PRICE_SCALE;
use dte_pricing::p_fill;
use dte_recfmt::WireEvent;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::PathBuf;

const QTY_PER_QUOTE_RAW: i64 = 5_000; // 0.005 coin (qty scale 1e-6)
const POSITION_CAP_RAW: i64 = 20_000; // 0.02 coin

// --- Stage D (P6): P(Fill) dataset + calibration gate constants ---

/// Trailing window (ms) of the `queue_depletion_rate` feature:
/// `(level qty now − level qty N ms ago) / elapsed ms` over the last
/// 250 ms of book events (plan stage D spec).
const P6_DEPLETION_WINDOW_MS: i64 = 250;
/// Hard capacity cap on the retained touch-level history (fallback safety
/// at extreme book-event rates; the "oldest available sample" lookup rule
/// keeps the depletion feature total under truncation).
const P6_LEVEL_HIST_CAP: usize = 1 << 16;
/// P6 logistic L2 λ on the standardized scale. Must be > 0 here: the prod
/// α2 dataset contains constant features (`distance_ticks` ≡ 0 at offset 0,
/// `size_raw/1000` ≡ 5.0) whose standardized columns are exactly 0 — their
/// Hessian rows vanish and only λ keeps those Newton directions positive
/// definite (the weights then collapse to 0). 1e-2 is the smallest
/// conventional order that stabilizes the degenerate directions while
/// leaving the informative coefficients effectively unshrunk (the varying
/// features' Hessian diagonal is ≈ n·E[x̃²] ≫ 1e-2; balanced weights keep
/// Σwᵢ = N, so λ retains its unweighted scale meaning).
const P6_LOGISTIC_LAMBDA: f64 = 1e-2;
/// Design default iteration budget (§2.2 logistic contract).
const P6_LOGISTIC_MAX_ITER: usize = 50;
/// Gradient-norm early-stop tolerance (same convention as the Stage-G
/// Huber fits: tight, deterministic convergence).
const P6_LOGISTIC_TOL: f64 = 1e-9;
/// Baseline decay constant k — `dte_pricing::PFillConfig::default()` (§P4
/// contract default 0.5). The baseline column evaluates the authoritative
/// production `p_fill(distance_ticks, k)`; the dev-dependency pins the
/// exact production implementation (no reimplementation drift).
const P6_BASELINE_K: f64 = 0.5;
/// P6 gate threshold on ECE (equal-width 10 bins), plan stage D.
const P6_ECE_GATE: f64 = 0.05;
/// Platt recalibration share: the time-sorted train-side records are split
/// 75/25 — the FIRST 75% (train-fit) fit the weighted logistic, the LAST
/// 25% (train-calib) recalibrate the intercept only (unweighted labels).
/// Fit < calib < test in time on every symbol.
const P6_TRAIN_FIT_SHARE: (usize, usize) = (3, 4);
/// 1-D Newton budget for the Platt intercept correction.
const P6_NEWTON_MAX_ITER: usize = 50;
/// Convergence rule: stop when `|Σᵢ(σ(zᵢ+c) − yᵢ)| < tol`.
const P6_NEWTON_G_TOL: f64 = 1e-10;
/// Guarded-step floor for the (non-negative) BCE Hessian `Σ σ(1−σ)` — see
/// [`platt_intercept_newton`].
const P6_NEWTON_H_GUARD: f64 = 1e-12;

/// Per-symbol archive layout: (directory under `DTE_ARCHIVE_DIR`, tick in
/// raw price units, price scale 1e-4). Ticks inferred from the archives
/// themselves (minimum positive spread probe = GCD of raw spreads):
/// BTCUSDT 0.10, ETHUSDT 0.01, SOLUSDT 0.01. Each symbol runs the full
/// pipeline separately; per-second OOS series are pooled portfolio-style.
const SYMBOLS: [(&str, i64); 3] = [("sym1", 1000), ("sym2", 100), ("sym3", 100)];

/// One fold's OOS spec: (test_start_ms, test_end_ms, model). The Ridge and
/// Huber sets from [`extract_and_fit`] share this shape (both are the same
/// `RidgeModel` type, only `kind` differs — identical linear `predict`).
type FoldSpecs = Vec<(i64, i64, RidgeModel)>;

// --- REWORK WS2: campaign control contract (env-pinned controls) -----------

/// Per-campaign control numbers for the pinned harness-identity checks (see
/// the file-header "REWORK CAMPAIGN CONTRACT"). The rework campaign
/// rebuilds the feature stack, so every committed control number changes;
/// a control is re-pinned per campaign via the `DTE_CONTROL_JSON` env var
/// — a flat JSON object, currently
/// `{"fills":3732,"sharpe":-33.338,"sharpe_trunc":-35.046}` (keys: `fills`
/// = pooled α2 fill records; `sharpe` = pooled α2 raw Sharpe under the
/// main-gate pooling; `sharpe_trunc` = the same run under the TFA-gate
/// pooling — the two conventions disagree, see the file header). When the
/// env var is absent the pin is SKIPPED with a loud print —
/// measure-and-print mode: the harness measures and prints the numbers;
/// the campaign lead re-pins them by exporting the env var.
struct ControlPin {
    fills: Option<f64>,
    sharpe: Option<f64>,
    sharpe_trunc: Option<f64>,
}

/// Extract one numeric key from the flat control JSON — a hand parser (the
/// workspace adds no dependencies; the documented format is a flat object
/// of `"key": number` pairs, so a linear key scan + number scan is total).
/// `None` on a missing/invalid key.
fn control_json_num(src: &str, key: &str) -> Option<f64> {
    let pat = format!("\"{key}\"");
    let kpos = src.find(&pat)?;
    let rest = &src[kpos + pat.len()..];
    let colon = rest.find(':')?;
    let rest = &rest[colon + 1..];
    let start = rest.find(|c: char| c.is_ascii_digit() || c == '-' || c == '+')?;
    let end = rest[start..]
        .find(|c: char| !(c.is_ascii_digit() || matches!(c, '-' | '+' | '.' | 'e' | 'E')))
        .map_or(rest.len(), |i| start + i);
    rest[start..end].trim().parse::<f64>().ok()
}

/// Read [`ControlPin`] from `DTE_CONTROL_JSON`; a loud measure-and-print
/// notice when the variable is absent (or carries neither key).
fn control_pin() -> ControlPin {
    match std::env::var("DTE_CONTROL_JSON") {
        Ok(src) => {
            let pin = ControlPin {
                fills: control_json_num(&src, "fills"),
                sharpe: control_json_num(&src, "sharpe"),
                sharpe_trunc: control_json_num(&src, "sharpe_trunc"),
            };
            if pin.fills.is_none() && pin.sharpe.is_none() && pin.sharpe_trunc.is_none() {
                println!(
                    "CONTROL PIN NOT PARSEABLE (DTE_CONTROL_JSON={src:?}) — measure-and-print mode: control asserts SKIPPED"
                );
            }
            pin
        }
        Err(_) => {
            println!(
                "CONTROL PIN NOT SET (DTE_CONTROL_JSON absent) — measure-and-print mode: the pooled α2 control asserts are SKIPPED; \
                 re-pin per campaign with e.g. DTE_CONTROL_JSON='{{\"fills\":3732,\"sharpe\":-33.338,\"sharpe_trunc\":-35.046}}'"
            );
            ControlPin {
                fills: None,
                sharpe: None,
                sharpe_trunc: None,
            }
        }
    }
}

impl ControlPin {
    /// Pin the pooled α2 fill records to `control.fills` (no-op when unset).
    fn assert_fills(&self, actual: usize, what: &str) {
        if let Some(f) = self.fills {
            assert_eq!(
                actual, f as usize,
                "control [{what}]: pooled α2 fill records changed (pinned {f})"
            );
        }
    }

    /// Pin the pooled α2 Sharpe to `control.sharpe` at the 3-dp print
    /// precision the committed asserts used (no-op when unset).
    fn assert_sharpe(&self, actual: f64, what: &str) {
        if let Some(s) = self.sharpe {
            assert!(
                (actual - s).abs() < 5e-4,
                "control [{what}]: pooled α2 Sharpe {s} pinned, got {actual}"
            );
        }
    }

    /// The same pin under the TFA-gate pooling convention (every symbol
    /// truncated to the shortest series before concatenating).
    fn assert_sharpe_trunc(&self, actual: f64, what: &str) {
        if let Some(s) = self.sharpe_trunc {
            assert!(
                (actual - s).abs() < 5e-4,
                "control [{what}]: pooled α2 Sharpe (truncate-to-shortest pooling) {s} pinned, got {actual}"
            );
        }
    }
}

// --- REWORK WS2: Toxic Flow Avoidance (TFA) v1 configuration constants -----

/// TFA v1: rolling window size M — the mean of the LAST M own-fill mark-outs
/// (signed by side) is the toxicity statistic. Full window required before a
/// trigger (no partial-window means: early-run noise must not trip the
/// overlay). Default 20.
const TFA_MARKOUT_WINDOW: usize = 20;
/// TFA v1: mark-out horizon Δ — the mid is sampled at
/// `fill_ts + Δ` in sim time (the quoter sees book events; a due sample
/// waits for the next event with a two-sided book, never fabricated).
/// 100 ms per the rework spec (the strategy engine's P5 markout uses the
/// 250 ms contract horizon; TFA v1 wants the faster toxicity read).
const TFA_MARKOUT_HORIZON_MS: i64 = 100;
/// TFA v1: cooldown (sim time) with no new placements after a toxic-window
/// trigger. Default 2000 ms.
const TFA_COOLDOWN_MS: i64 = 2000;

/// Signal → quote geometry: fair = mid + alpha·signal·delta_raw; both
/// quotes straddle fair at ±DELTA_TICKS. alpha = 0 reproduces the naive
/// symmetric baseline exactly.
///
/// Decision-parameter surface swept by the PBO/CSCV harness
/// ([`gate_pbo_cscv_sweep`]): trigger sensitivity (`alpha` — the
/// directional trigger fires above `threshold_raw / alpha`), the neutral
/// band half-width (`threshold_raw`), the inventory cap
/// (`position_cap_raw`) and the passive quote offset from the touch
/// (`quote_offset_ticks`, 0 = join the touch). [`QuoterCfg::prod`] is the
/// pinned production point of the `gate_ridge_oos_after_fees` gate.
///
/// # TFA v1 — Toxic Flow Avoidance (rework Workstream 2)
///
/// `tfa_markout_threshold = Some(t)` arms the quoter's OWN fill mark-out
/// monitor (`None` = OFF — the default, and the only path the committed
/// control gates exercise: the OFF path is bit-identical to the
/// pre-TFA harness). When armed, after every own fill at `price_raw` the
/// quoter samples the book mid at `fill_ts + tfa_markout_horizon_ms` sim
/// time (PendingMarkout FIFO pattern, cf. `crates/strategy/src/engine.rs`
/// — lightweight re-implementation in the quoter) and records the SIGNED
/// mark-out `(mid_{t+Δ} − fill_price) · side_sign` into a rolling window
/// of the last `tfa_markout_window` samples. The trigger is evaluated
/// when a mark-out ARRIVES (edge — on the first book event at/after it):
/// window FULL and mean < `tfa_markout_threshold` (negative = toxic: our
/// fills are being picked off) ⇒ the quoter CANCELS all resting orders
/// and enters a `tfa_cooldown_ms` (sim time) window with no new
/// placements; latency stragglers (places materializing after the
/// trigger) keep being cancelled on each book event during the cooldown.
/// After the cooldown the quoter RESUMES quoting; the rolling window is
/// STILL ACTIVE (not reset) — the next mark-out to arrive is evaluated
/// against the retained history, so persistent toxicity re-triggers (a
/// circuit breaker, not a one-way switch). The trigger is deliberately
/// edge- not level-evaluated: no fills can happen while shut, so a level
/// rule on the frozen window would chain cooldowns forever and "resume"
/// would never happen.
///
/// This is the reviewer's "mark_out < 0 → cancel BEFORE fill" rule, v1
/// markout-TRIGGERED (the cancel can only follow the first toxic fills —
/// it protects the REST of the run). The full conjunct — trigger only when
/// additionally P(Fill) > 0.8 so the cancel lands before the fill — is a
/// CROSS-DAY follow-up: P(Fill) must be fitted on day 1 and applied to day
/// 2 OOS (the same-archive P(Fill) model of `gate_pfill_calibration` would
/// leak); documented here as the v2 design, deliberately not implemented
/// in v1.
#[derive(Clone)]
struct QuoterCfg {
    alpha: f64,
    threshold_raw: f64,
    position_cap_raw: i64,
    quote_offset_ticks: f64,
    /// TFA toxicity threshold on the rolling mean mark-out (price raw
    /// units); `None` = TFA OFF (default — control-path identity).
    tfa_markout_threshold: Option<f64>,
    /// TFA rolling window size M (full window required to trigger).
    tfa_markout_window: usize,
    /// TFA mark-out horizon Δ in sim ms (mid sampled at fill_ts + Δ).
    tfa_markout_horizon_ms: i64,
    /// TFA cooldown duration in sim ms (no new placements).
    tfa_cooldown_ms: i64,
}

impl QuoterCfg {
    /// Production config: trigger scale 100 raw, cap 0.02 coin, join the
    /// touch (offset 0) — bit-identical to the pre-sweep harness behavior.
    /// TFA OFF (the committed control path; arm a clone for the A/B arm —
    /// see [`gate_tfa_ab`]).
    fn prod(alpha: f64) -> Self {
        Self {
            alpha,
            threshold_raw: 100.0,
            position_cap_raw: POSITION_CAP_RAW,
            quote_offset_ticks: 0.0,
            tfa_markout_threshold: None,
            tfa_markout_window: TFA_MARKOUT_WINDOW,
            tfa_markout_horizon_ms: TFA_MARKOUT_HORIZON_MS,
            tfa_cooldown_ms: TFA_COOLDOWN_MS,
        }
    }
}

struct SignalQuoter {
    cfg: QuoterCfg,
    extractor: FeatureExtractor,
    fcfg: FeatureConfig,
    folds: Vec<(i64, i64, RidgeModel)>, // test_start_ms, test_end_ms, model
    /// Decision-path feature projection (feature ablation): the FeatureRow
    /// v2 slots the fold models were fitted on, in design-matrix order.
    /// The identity `0..8` (the default — every control gate) hands
    /// `predict` the untouched vector, bit-identical to the pre-ablation
    /// quoter; the EMPTY set feeds the constant 0.0 to the intercept-only
    /// fits ([`predict_kept`]).
    feat_keep: Vec<usize>,
    last_row: Option<FeatureRow>,
    order_seq: u64,
    /// Telemetry for the gate harness: pipeline stage counters.
    pub tele: std::sync::Arc<Tele>,
    // --- Stage D (P6) side-band placement tracking (never read by the
    // decision path; identical actions to the pre-instrumentation quoter) ---
    /// Log index by predicted order id (ids assigned per PlaceLimit in
    /// action order; see `log_placement`).
    place_idx: HashMap<u64, usize>,
    /// Open-order ids seen at the PREVIOUS `on_event` call — the
    /// "resting during this event's stream-apply step" snapshot used for
    /// touch marking and disappearance detection (see `track_lifecycle`).
    prev_resting: Vec<u64>,
    /// Trailing book-touch level history for the depletion-rate feature
    /// (one sample per book event; see `record_touch_snapshot`).
    level_hist: VecDeque<TouchSample>,
    // --- REWORK WS2: TFA v1 state (all of it dead when
    // `cfg.tfa_markout_threshold` is None — the OFF path never touches it) ---
    /// Own fills awaiting their +Δ mark-out sample (FIFO by due time —
    /// the `crates/strategy/src/engine.rs` `PendingMarkout` pattern).
    tfa_pending: VecDeque<TfaPendingMarkout>,
    /// Rolling window of the last M own-fill mark-outs (signed by side).
    tfa_window: VecDeque<f64>,
    /// Cooldown end (sim ns) while a toxic window has the quoter shut;
    /// `None` = quoting normally.
    tfa_cooldown_until: Option<i64>,
    /// Trigger ARMED by a mark-out arrival that left the full window
    /// toxic; consumed by the next book-cadence gate call (which then
    /// cancels + cools down). Edge flag — see the [`QuoterCfg`] TFA doc.
    tfa_trigger: bool,
    /// Position seen at the previous `on_event` — the own-fill detector:
    /// the position delta across the inter-call boundary is exactly this
    /// event's stream-apply fills (cancels/places never move position).
    tfa_prev_position: Option<i64>,
}

/// Stage D (P6): one post-only placement logged at DECISION time (the
/// moment `Action::PlaceLimit` is returned — before latency, queueing and
/// materialization). The outcome flags (`was_touched` / `ever_resting` /
/// `gone`) are updated in place by the side-band tracker while the order
/// lives; the final 3-class taxonomy is resolved against
/// `SimReport::fills` by order id after the run.
#[derive(Clone, Debug)]
pub struct PlaceLog {
    /// Simulator order id predicted at decision time
    /// (`ctx.next_order_id` + k for the k-th place of this call; ids are
    /// consumed per PlaceLimit in action order and burned on rejects).
    pub order_id: u64,
    /// Decision time on the extractor row axis (sim-local ms — the same
    /// axis the fold windows are matched on inside the sim).
    pub ts_ms: i64,
    /// Index of the OOS fold window whose model produced the signal
    /// (per-symbol index; the OOS train/test split key).
    pub fold_idx: usize,
    /// Book side of the order.
    pub side: Side,
    /// Limit price (raw fixed units).
    pub price_raw: i64,
    /// Order size (raw fixed units).
    pub qty_raw: i64,
    /// `|our price − our-side touch| / tick` at decision time (§P4
    /// queue-position proxy; ≡ 0 for the prod offset-0 config).
    pub distance_ticks: f64,
    /// Queue ahead at place time, RAW units: venue qty at our price level
    /// (book binary search — the `sim.rs::level_qty` semantic) + our own
    /// earlier resting orders at the same price (the exact
    /// `materialize_place` rule evaluated at decision time).
    pub q_ahead_proxy_raw: i64,
    /// Order size as placed (raw; = [`QTY_PER_QUOTE_RAW`]).
    pub size_raw: i64,
    /// Extractor spread (fractional ticks) the decision used.
    pub spread_ticks: f64,
    /// Extractor trade rate the decision used.
    pub trade_rate: f64,
    /// AUDIT INSTRUMENTATION (side-band, additive — leakage audit
    /// `gate_pfill_audit`): sim-local ms of the placement DECISION event
    /// (`ctx.sim_time_ns`). The feature-row axis is [`PlaceLog::ts_ms`]
    /// (the last extractor row); every feature's information window ends
    /// at or before this instant (the depletion window is
    /// `[decision − 250 ms, decision]` — see `depletion_rate`), and the
    /// lifecycle labels can only resolve from events processed strictly
    /// after it (see `track_lifecycle`). Never read by the decision path;
    /// quoting behavior stays bit-identical (control asserts in both
    /// `gate_pfill_calibration` and `gate_pfill_audit` pin the fill
    /// records).
    pub decision_ts_ms: i64,
    /// Queue depletion rate of our price level, raw qty per ms, over the
    /// trailing 250 ms window (see `depletion_rate`).
    pub depletion_rate: f64,
    /// ≥1 qualifying trade observed while the order rested (updated
    /// in place during the run).
    pub was_touched: bool,
    /// The place materialized into a resting order (seen in
    /// `open_orders` at least once).
    pub ever_resting: bool,
    /// The order left the resting set before the archive ended
    /// (filled or cancelled — resolved by the fills join).
    pub gone: bool,
}

/// One own fill awaiting its mark-out measurement (TFA v1 — the
/// `engine.rs::PendingMarkout` FIFO pattern, lightweight in the quoter).
#[derive(Copy, Clone, Debug)]
struct TfaPendingMarkout {
    /// OUR resting order's price at the fill (post-only fills execute at
    /// our limit — the sim only depletes orders at the trade price).
    fill_price_raw: i64,
    /// `+1.0` bought / `−1.0` sold — the mark-out sign convention of the
    /// strategy engine (`markout = (mid_{t+Δ} − fill_price) · side_sign`).
    side_sign: f64,
    /// Sim time (ns) at which `mid_{t+Δ}` may be sampled.
    due_ns: i64,
}

impl PlaceLog {
    /// P6 feature row (6 columns, plan stage D order):
    /// `[distance_ticks, q_ahead_proxy_raw/1000, size_raw/1000,
    /// spread_ticks, trade_rate, depletion_rate]`. Scaling: queue depth
    /// and order size are raw/1000 (0.005-coin quote → 5.0; a 1M-raw
    /// level → 1000.0) — documented scale, standardization makes the
    /// absolute choice irrelevant to the fit.
    #[must_use]
    pub fn features(&self) -> [f64; 6] {
        [
            self.distance_ticks,
            self.q_ahead_proxy_raw as f64 / 1000.0,
            self.size_raw as f64 / 1000.0,
            self.spread_ticks,
            self.trade_rate,
            self.depletion_rate,
        ]
    }
}

/// One book-event snapshot of the two touch levels (Stage D depletion
/// feature). ONE entry per book event keeps the placement-time lookup a
/// single linear scan over the trailing window with zero per-level
/// bookkeeping (the touch prices move; per-level deques would leak keys).
#[derive(Clone, Copy, Debug)]
struct TouchSample {
    /// Sim-local ms (monotone; the depletion window is axis-agnostic as
    /// long as both ends use this axis).
    ts_ms: i64,
    /// Best bid (price, qty), zeros when the side is empty.
    bid_px: i64,
    bid_qty: i64,
    /// Best ask (price, qty), zeros when the side is empty.
    ask_px: i64,
    ask_qty: i64,
}

#[derive(Default)]
pub struct Tele {
    pub rows: std::sync::atomic::AtomicI64,
    pub fold_hits: std::sync::atomic::AtomicI64,
    pub book_events: std::sync::atomic::AtomicI64,
    pub actions: std::sync::atomic::AtomicI64,
    pub places: std::sync::atomic::AtomicI64,
    /// Stage D (P6): place-time log of EVERY post-only placement, in
    /// decision order. The simulator is single-threaded — the Mutex only
    /// bridges the `&mut dyn Strategy` borrow into the post-run readout.
    pub places_log: std::sync::Mutex<Vec<PlaceLog>>,
    /// TFA v1: own-fill mark-outs recorded into the rolling window.
    pub tfa_markouts: std::sync::atomic::AtomicI64,
    /// TFA v1: cooldown ENTRIES (each trigger, fresh or chained
    /// re-trigger after a cooldown, counts once).
    pub tfa_cooldowns: std::sync::atomic::AtomicI64,
    /// TFA v1: raw bits of the LAST rolling-window mean (f64
    /// round-tripped via `to_bits`/`from_bits`; valid iff
    /// `tfa_markouts > 0` — the single-threaded strategy is the only
    /// writer, the test harness the only reader).
    pub tfa_last_mean_bits: std::sync::atomic::AtomicU64,
    /// H5 guard: feature rows the quoter's extractor emitted on a CROSSED
    /// book (`spread_ticks < 0`). Row-level diagnostic of the feed; must
    /// stay 0 on a healthy archive (asserted after every sim pass).
    pub rows_crossed: std::sync::atomic::AtomicU64,
    /// Feature ablation direction census — decision calls (fold hits) by
    /// the sides the rule wants, at the prod α2 thresholds, WITH position:
    /// `[bid only, ask only, both, none]` (the OFF-band inventory-reducing
    /// side counts as "wanted"; `fold_hits` is their sum).
    pub dir_bid_only: std::sync::atomic::AtomicI64,
    /// See [`Tele::dir_bid_only`].
    pub dir_ask_only: std::sync::atomic::AtomicI64,
    /// See [`Tele::dir_bid_only`].
    pub dir_both: std::sync::atomic::AtomicI64,
    /// See [`Tele::dir_bid_only`].
    pub dir_none: std::sync::atomic::AtomicI64,
}

/// H5 feed-parity guard, run after every simulator pass (HARNESS BUG H5,
/// 2026-12-12): the quoter's extractor must have emitted exactly the
/// offline row count (`n_rows` = `extract_archive(..).rows.len()` on the
/// same files) and not a single row on a crossed book. The harness's
/// former private sim→wire copy truncated book batches to the inline
/// window, which broke both at once (rows lost on large batches; 99.99 %
/// crossed rows on sym1). `n_rows` strictly equals the sim count only
/// when the offline extractor suppressed nothing after a Gap marker (the
/// simulator does not see Gap markers) — a mismatch names both counts.
fn assert_h5_feed_parity(tele: &Tele, n_rows: usize, what: &str) {
    use std::sync::atomic::Ordering::Relaxed;
    let rows = tele.rows.load(Relaxed) as usize;
    let crossed = tele.rows_crossed.load(Relaxed);
    assert_eq!(
        rows, n_rows,
        "H5 feed parity [{what}]: the quoter's extractor emitted {rows} rows, the offline extraction {n_rows}"
    );
    assert_eq!(
        crossed, 0,
        "H5 feed parity [{what}]: {crossed} feature rows on a crossed book"
    );
}

impl SignalQuoter {
    fn new(cfg: QuoterCfg, fcfg: FeatureConfig, folds: Vec<(i64, i64, RidgeModel)>) -> Self {
        Self {
            cfg,
            extractor: FeatureExtractor::new(),
            fcfg,
            folds,
            feat_keep: (0..ABL_N).collect(),
            last_row: None,
            order_seq: 0,
            tele: std::sync::Arc::new(Tele::default()),
            place_idx: HashMap::new(),
            prev_resting: Vec::new(),
            level_hist: VecDeque::new(),
            tfa_pending: VecDeque::new(),
            tfa_window: VecDeque::new(),
            tfa_cooldown_until: None,
            tfa_trigger: false,
            tfa_prev_position: None,
        }
    }

    fn fold_model(&self, ts_ms: i64) -> Option<&RidgeModel> {
        self.folds
            .iter()
            .find(|(s, e, _)| ts_ms >= *s && ts_ms < *e)
            .map(|(_, _, m)| m)
    }

    /// Feature ablation: decide on the KEEP-set projection `keep` (in
    /// design-matrix order) instead of the full vector. Consuming builder
    /// — every control gate leaves the default identity projection.
    fn with_feature_keep(mut self, keep: Vec<usize>) -> Self {
        self.feat_keep = keep;
        self
    }

    /// Sim → wire through the PRODUCTION converter
    /// (`crates/strategy/src/engine.rs::wire_from_sim`): the inline
    /// `Book` delta when the batch fits the 16-update window, `BookLarge`
    /// otherwise — never truncated. (H5, 2026-12-12: the harness's former
    /// private copy pushed every update into the inline window and
    /// silently dropped the 17th and later ones, so the quoter's extractor
    /// never saw the real book.)
    fn sim_to_wire(ev: &SimEvent) -> Option<WireEvent> {
        Some(dte_strategy::wire_from_sim(ev))
    }
}

impl Strategy for SignalQuoter {
    fn on_event(&mut self, ctx: &dte_backtester::EventCtx<'_>) -> Vec<Action> {
        // REWORK WS2 / TFA v1 prelude (armed configs only): detect this
        // event's own fills and drain matured mark-outs BEFORE the
        // lifecycle tracker refreshes its previous-resting snapshot (the
        // fill-price attribution reads that snapshot). Side-band state:
        // when TFA is OFF this block never runs — bit-identical OFF path.
        if self.cfg.tfa_markout_threshold.is_some() {
            self.tfa_prelude(ctx);
        }
        // Feed the feature extractor the same bytes the offline extraction
        // saw (train-serve parity by construction) — through the
        // PRODUCTION sim→wire converter (H5, see `sim_to_wire`), under a
        // hard per-event guard: a book batch must arrive with EVERY update.
        if let Some(ev) = Self::sim_to_wire(ctx.event) {
            if let SimEvent::Book { updates, .. } = ctx.event {
                let fed = match &ev {
                    WireEvent::Book(d) => d.updates.len(),
                    WireEvent::BookLarge(b) => b.updates.len(),
                    other => panic!("book event must map to a book wire event, got {other:?}"),
                };
                assert_eq!(
                    fed,
                    updates.len(),
                    "H5 regression: the quoter's extractor feed lost book updates"
                );
            }
            for row in self.extractor.on_event(&ev, &self.fcfg) {
                if row.spread_ticks < 0.0 {
                    self.tele
                        .rows_crossed
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                self.last_row = Some(row);
                self.tele
                    .rows
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        // Stage D (P6) side-band: per-order lifecycle tracking for the
        // outcome taxonomy — must see EVERY event type (trades mark
        // touches; any event can remove an order). Pure side-band: the
        // decision path below never reads this state.
        self.track_lifecycle(ctx);
        if !matches!(ctx.event, SimEvent::Book { .. }) {
            return vec![]; // requote on book cadence only
        }
        use std::sync::atomic::Ordering as O;
        if matches!(ctx.event, SimEvent::Book { .. }) {
            self.tele.book_events.fetch_add(1, O::Relaxed);
        }
        // Stage D (P6): touch-level history sample — the venue book state
        // changes only on book events (trades deplete OUR queues, not the
        // venue book), so book-cadence sampling is exact. Recorded BEFORE
        // the placement decision, so the decision-time level is part of
        // its own history.
        self.record_touch_snapshot(ctx);
        // REWORK WS2 / TFA v1 book gate (armed configs only): a toxic
        // rolling mark-out window, or an active cooldown, replaces the
        // decision path with cancel-only (no new placements). Placed
        // BEFORE the feature-row destructure so the gate's mutable state
        // never overlaps the borrowed row; the trigger/cooldown rules are
        // stream-wide, not window-scoped. OFF path: never called —
        // bit-identical to the pre-TFA harness.
        if self.cfg.tfa_markout_threshold.is_some() {
            if let Some(actions) = self.tfa_book_gate(ctx) {
                return actions;
            }
        }
        let (Some(row), Some(mid_x2)) = (self.last_row.as_ref(), ctx.book.mid_x2_raw()) else {
            return vec![];
        };
        let mid_raw = mid_x2 / 2;
        let Some(model) = self.fold_model(row.ts_ms) else {
            // Outside OOS windows: stay flat (all fills are OOS by design).
            return vec![];
        };
        self.tele.fold_hits.fetch_add(1, O::Relaxed);
        // Direction-aware MM (gate iteration #2): the model predicts the
        // 250 ms mid return as a FRACTION. Scale it by the current price
        // (fraction × price_raw = predicted move in raw units), then quote
        // ONLY the side the market is expected to move toward (inventory
        // cap bounds the exposure). A neutral prediction quotes both sides
        // (naive MM reference path).
        let x = row.feature_vector();
        // The ONE projection shared with the offline L1 metrics: identity
        // for every control gate (the untouched vector).
        let signal = predict_kept(model, &x, &self.feat_keep); // fraction of mid
        let signal_raw = signal * mid_raw as f64; // predicted move, raw units
        let threshold_raw = self.cfg.threshold_raw;
        let bid_orders: Vec<_> = ctx
            .open_orders
            .iter()
            .filter(|o| o.side == Side::Bid)
            .collect();
        let ask_orders: Vec<_> = ctx
            .open_orders
            .iter()
            .filter(|o| o.side == Side::Ask)
            .collect();
        let mut actions = Vec::new();
        self.tele.actions.fetch_add(1, O::Relaxed);
        let effective_threshold = threshold_raw / self.cfg.alpha.max(0.25);
        let cap_raw = self.cfg.position_cap_raw;
        let want_bid = ctx.position_raw < cap_raw
            && (signal_raw > effective_threshold
                || (signal_raw.abs() <= threshold_raw && ctx.position_raw < 0));
        let want_ask = ctx.position_raw > -cap_raw
            && (signal_raw < -effective_threshold
                || (signal_raw.abs() <= threshold_raw && ctx.position_raw > 0));
        // Direction census (feature ablation readout; a counter, never
        // read by the decision path).
        match (want_bid, want_ask) {
            (true, false) => {
                self.tele.dir_bid_only.fetch_add(1, O::Relaxed);
            }
            (false, true) => {
                self.tele.dir_ask_only.fetch_add(1, O::Relaxed);
            }
            (true, true) => {
                self.tele.dir_both.fetch_add(1, O::Relaxed);
            }
            (false, false) => {
                self.tele.dir_none.fetch_add(1, O::Relaxed);
            }
        }
        for o in &bid_orders {
            if !want_bid {
                actions.push(Action::Cancel {
                    order_id: o.order_id,
                });
            }
        }
        for o in &ask_orders {
            if !want_ask {
                actions.push(Action::Cancel {
                    order_id: o.order_id,
                });
            }
        }
        let bid_price = ctx.book.best_bid().map(|p| p.raw());
        let ask_price = ctx.book.best_ask().map(|p| p.raw());
        // Passive offset from the touch (0 = join the touch, the prod
        // point). One tick per configured offset unit.
        let offset_raw = (self.cfg.quote_offset_ticks * self.fcfg.tick.raw() as f64) as i64;
        // Stage D (P6): the simulator consumes one order id per
        // PlaceLimit in action order (sim.rs `enqueue`); this call
        // returns at most one bid then one ask place — the predicted ids
        // key the outcome join against `SimReport::fills`.
        let mut next_place_id = ctx.next_order_id;
        if want_bid && bid_orders.is_empty() {
            if let Some(px) = bid_price {
                self.order_seq += 1;
                self.tele.places.fetch_add(1, O::Relaxed);
                let predicted_id = next_place_id;
                next_place_id += 1;
                let place_price = px - offset_raw;
                self.log_placement(ctx, Side::Bid, place_price, QTY_PER_QUOTE_RAW, predicted_id);
                actions.push(Action::PlaceLimit {
                    side: Side::Bid,
                    price_raw: place_price,
                    qty_raw: QTY_PER_QUOTE_RAW,
                    post_only: true,
                });
            }
        }
        if want_ask && ask_orders.is_empty() {
            if let Some(px) = ask_price {
                self.order_seq += 1;
                self.tele.places.fetch_add(1, O::Relaxed);
                // Consumes the id after the bid place (if it emitted) —
                // this is the last place of the call, no increment needed.
                let predicted_id = next_place_id;
                let place_price = px + offset_raw;
                self.log_placement(ctx, Side::Ask, place_price, QTY_PER_QUOTE_RAW, predicted_id);
                actions.push(Action::PlaceLimit {
                    side: Side::Ask,
                    price_raw: place_price,
                    qty_raw: QTY_PER_QUOTE_RAW,
                    post_only: true,
                });
            }
        }
        actions
    }
}

impl SignalQuoter {
    // --- Stage D (P6) side-band instrumentation -------------------------
    // Everything below is measurement-only: it never reads tracked state
    // in the decision path and returns nothing, so quoting behavior is
    // bit-identical to the pre-instrumentation quoter (pinned by the
    // control numbers asserted in `gate_pfill_calibration`).

    /// Per-order lifecycle tracking (Stage D, P6 taxonomy).
    ///
    /// Simulator step order per event (sim.rs `step`): (1) stream apply —
    /// book updates and trade queue depletion; (2) delayed-action
    /// materialization (places/cancels); (4) strategy call. Therefore the
    /// PREVIOUS call's `open_orders` snapshot is exactly the set of orders
    /// resting during THIS event's stream-apply step, and:
    /// * **Touch rule (conservative, per plan):** a resting BID at price P
    ///   is touched when a trade prints at ≤ P while the order rests
    ///   (ASK: trade ≥ P). The filling trade itself prints at exactly the
    ///   order price, so every filled order is trivially "touched" —
    ///   irrelevant, FILLED takes precedence in the taxonomy.
    /// * An order present in the previous snapshot but absent from the
    ///   current `open_orders` left the resting set between the two calls:
    ///   fully filled by this event's trade, or its cancel materialized
    ///   here. FILLED vs CANCELLED is resolved post-run against
    ///   `SimReport::fills` by order id (partial fills included — any
    ///   fill record makes the order FILLED).
    fn track_lifecycle(&mut self, ctx: &dte_backtester::EventCtx<'_>) {
        let current: Vec<u64> = ctx.open_orders.iter().map(|o| o.order_id).collect();
        let trade_px = match ctx.event {
            SimEvent::Trade { price, .. } => Some(price.raw()),
            _ => None,
        };
        let Ok(mut log) = self.tele.places_log.lock() else {
            return; // poisoned: a preceding panic unwinds the test anyway
        };
        for o in ctx.open_orders {
            if let Some(&idx) = self.place_idx.get(&o.order_id) {
                log[idx].ever_resting = true;
            }
        }
        for id in &self.prev_resting {
            let Some(&idx) = self.place_idx.get(id) else {
                continue;
            };
            if let Some(tp) = trade_px {
                let rec = &mut log[idx];
                let touched = match rec.side {
                    Side::Bid => tp <= rec.price_raw,
                    Side::Ask => tp >= rec.price_raw,
                };
                rec.was_touched |= touched;
            }
            if !current.contains(id) {
                log[idx].gone = true;
            }
        }
        drop(log);
        self.prev_resting = current;
    }

    /// Push one touch-level sample and prune the trailing
    /// [`P6_DEPLETION_WINDOW_MS`] window. One entry per book event; the
    /// deque stays window-sized because every book event prunes (a future
    /// lookup's reference time is `t − window` with `t > now`, so samples
    /// older than `now − window` can never be selected again).
    fn record_touch_snapshot(&mut self, ctx: &dte_backtester::EventCtx<'_>) {
        let now_ms = ctx.sim_time_ns / 1_000_000;
        self.level_hist.push_back(TouchSample {
            ts_ms: now_ms,
            bid_px: ctx.book.best_bid().map(|p| p.raw()).unwrap_or(0),
            bid_qty: ctx.book.best_bid_qty().map(|q| q.raw()).unwrap_or(0),
            ask_px: ctx.book.best_ask().map(|p| p.raw()).unwrap_or(0),
            ask_qty: ctx.book.best_ask_qty().map(|q| q.raw()).unwrap_or(0),
        });
        while self
            .level_hist
            .front()
            .is_some_and(|s| s.ts_ms < now_ms - P6_DEPLETION_WINDOW_MS)
        {
            self.level_hist.pop_front();
        }
        // Pathological-rate guard (see P6_LEVEL_HIST_CAP): truncation is
        // safe because the lookup falls back to the oldest retained sample.
        while self.level_hist.len() > P6_LEVEL_HIST_CAP {
            self.level_hist.pop_front();
        }
    }

    /// Queue depletion rate of the level at `(side, price_raw)` over the
    /// trailing [`P6_DEPLETION_WINDOW_MS`], raw qty per ms. `q_now` is the
    /// decision-time level qty (the caller reads it from `ctx.book` — the
    /// same [`book_level_qty`] lookup the q_ahead proxy uses). Reference
    /// sample selection (documented fallback rule of the plan spec):
    /// 1. the LAST touch-history sample at/before `now − window` matching
    ///    the price — the level's state "N ms ago";
    /// 2. else the OLDEST matching sample inside the window (the level did
    ///    not exist as the touch that far back — e.g. the touch moved onto
    ///    this price recently);
    /// 3. else (the price never was the touch in the window — deeper
    ///    offsets than the prod config) the neutral rate 0.0.
    fn depletion_rate(&self, side: Side, price_raw: i64, now_ms: i64, q_now: i64) -> f64 {
        let t_ref = now_ms - P6_DEPLETION_WINDOW_MS;
        let mut qty_then: Option<(i64, i64)> = None; // (ts, qty) — rule 1, overwritten to the last match
        let mut oldest_in_window: Option<(i64, i64)> = None; // rule 2 — first match kept
        for s in &self.level_hist {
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

    /// Log one post-only placement at decision time (feature semantics in
    /// [`PlaceLog`]). The predicted order id must equal the id the
    /// simulator will assign to this place: ids are consumed per
    /// PlaceLimit in action order, and this call emits at most one bid
    /// then one ask place.
    fn log_placement(
        &mut self,
        ctx: &dte_backtester::EventCtx<'_>,
        side: Side,
        price_raw: i64,
        qty_raw: i64,
        predicted_id: u64,
    ) {
        let now_ms = ctx.sim_time_ns / 1_000_000;
        let tick_raw = self.fcfg.tick.raw() as f64;
        let touch_raw = match side {
            Side::Bid => ctx.book.best_bid().map(|p| p.raw()),
            Side::Ask => ctx.book.best_ask().map(|p| p.raw()),
        };
        let distance_ticks = match touch_raw {
            Some(t) => (price_raw - t).abs() as f64 / tick_raw,
            None => 0.0, // no touch to measure against (unreachable for a placed side)
        };
        // q_ahead proxy — the exact `materialize_place` rule (sim.rs):
        // venue level qty + our own earlier resting orders at the same
        // price, evaluated at decision time (this order is not resting
        // yet, so it correctly excludes itself).
        let venue_qty = book_level_qty(ctx.book, side, price_raw);
        let mut q_ahead = venue_qty;
        for o in ctx
            .open_orders
            .iter()
            .filter(|o| o.side == side && o.price_raw == price_raw)
        {
            q_ahead += o.remaining_qty_raw;
        }
        // Depletion tracks the VENUE level (our own orders are not part of
        // the venue feed) — equal to q_ahead under the prod config, which
        // only places on an empty side.
        let depletion_rate = self.depletion_rate(side, price_raw, now_ms, venue_qty);
        let (spread_ticks, trade_rate, row_ts) = match self.last_row.as_ref() {
            Some(r) => (r.spread_ticks, r.trade_rate, r.ts_ms),
            // Unreachable: a placement requires a fold-model hit, which
            // requires a feature row. Defensive defaults keep the log total.
            None => (0.0, 0.0, now_ms),
        };
        let fold_idx = self
            .folds
            .iter()
            .position(|(s, e, _)| row_ts >= *s && row_ts < *e)
            .unwrap_or(usize::MAX); // same first-match predicate as `fold_model`
        if let Ok(mut log) = self.tele.places_log.lock() {
            log.push(PlaceLog {
                order_id: predicted_id,
                ts_ms: row_ts,
                fold_idx,
                side,
                price_raw,
                qty_raw,
                distance_ticks,
                q_ahead_proxy_raw: q_ahead,
                size_raw: qty_raw,
                spread_ticks,
                trade_rate,
                decision_ts_ms: now_ms,
                depletion_rate,
                was_touched: false,
                ever_resting: false,
                gone: false,
            });
            self.place_idx.insert(predicted_id, log.len() - 1);
        }
    }

    // --- REWORK WS2: TFA v1 (Toxic Flow Avoidance) ----------------------
    // Arm-only code paths (`cfg.tfa_markout_threshold.is_some()`): the
    // OFF path never calls any of this (control-gate identity). The
    // mark-out mechanics mirror `crates/strategy/src/engine.rs`
    // (`PendingMarkout` FIFO + `drain_markouts`), lightweight in the
    // quoter; the fill DETECTION uses the gate-harness's own side-band
    // idiom (position delta across the inter-call boundary + the
    // previous-call resting snapshot for price attribution).

    /// Detect this event's own fills and drain matured mark-outs. Called
    /// FIRST in `on_event` (armed only), so:
    /// * `self.prev_resting` still holds the PREVIOUS call's
    ///   `open_orders` — exactly the orders resting during this event's
    ///   stream-apply step (the same idiom `track_lifecycle` relies on);
    /// * `ctx.book` is this event's post-apply book for the mark-out
    ///   mid sample.
    ///
    /// Fill detection: the position delta across the inter-call boundary
    /// is exactly this event's stream-apply fills (places/cancels never
    /// move position; the sim fills only during stream apply). At most
    /// ONE resting order per side exists (a place only when the side is
    /// empty), and one trade event prints at ONE price — the sim depletes
    /// only orders at that price — so a single event never fills both
    /// sides: the delta's sign always pins the filled side, and that
    /// side's single resting order pins the fill price exactly (post-only
    /// fills execute at our limit).
    fn tfa_prelude(&mut self, ctx: &dte_backtester::EventCtx<'_>) {
        // (1) own-fill detection.
        let prev = self.tfa_prev_position.replace(ctx.position_raw);
        if let Some(prev_pos) = prev {
            let delta = ctx.position_raw - prev_pos;
            if delta != 0 {
                let side = if delta > 0 { Side::Bid } else { Side::Ask };
                if let Some(price_raw) = self.tfa_fill_price(side) {
                    self.tfa_pending.push_back(TfaPendingMarkout {
                        fill_price_raw: price_raw,
                        side_sign: if delta > 0 { 1.0 } else { -1.0 },
                        due_ns: ctx.sim_time_ns + self.cfg.tfa_markout_horizon_ms * 1_000_000,
                    });
                }
                // No attributable resting order (unreachable under the
                // one-order-per-side geometry): the fill is skipped —
                // count it via the markout counter NOT advancing rather
                // than guessing a price.
            }
        }
        // (2) drain matured mark-outs against the current book mid (the
        // `engine.rs::drain_markouts` semantics: a due sample on a book
        // without a mid stays pending, never fabricated).
        let mut matured = false;
        loop {
            let Some(&head) = self.tfa_pending.front() else {
                break;
            };
            if ctx.sim_time_ns < head.due_ns {
                break;
            }
            let Some(mid_x2) = ctx.book.mid_x2_raw() else {
                break;
            };
            self.tfa_pending.pop_front();
            let mid_raw = (mid_x2 / 2) as f64;
            let markout = (mid_raw - head.fill_price_raw as f64) * head.side_sign;
            self.tfa_window.push_back(markout);
            while self.tfa_window.len() > self.cfg.tfa_markout_window {
                self.tfa_window.pop_front();
            }
            self.tele
                .tfa_markouts
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if let Some(mean) = self.tfa_window_mean() {
                self.tele
                    .tfa_last_mean_bits
                    .store(mean.to_bits(), std::sync::atomic::Ordering::Relaxed);
            }
            matured = true;
        }
        // (3) EDGE trigger: armed only when new window data arrived on
        // THIS event and the full window is toxic.
        if matured && self.tfa_toxic() {
            self.tfa_trigger = true;
        }
    }

    /// Price of our resting order on `side` during this event's
    /// stream-apply step: the PREVIOUS call's resting snapshot
    /// (`prev_resting`, still un-refreshed at prelude time) joined
    /// through `place_idx` into the decision-time place log. Exact under
    /// the one-resting-order-per-side geometry.
    fn tfa_fill_price(&self, side: Side) -> Option<i64> {
        let log = self.tele.places_log.lock().ok()?;
        self.prev_resting.iter().find_map(|id| {
            let &idx = self.place_idx.get(id)?;
            let rec = log.get(idx)?;
            (rec.side == side).then_some(rec.price_raw)
        })
    }

    /// Mean of the rolling mark-out window (`None` when empty — the
    /// post-run readout uses this; the trigger path requires a FULL
    /// window before consulting the mean).
    fn tfa_window_mean(&self) -> Option<f64> {
        let n = self.tfa_window.len();
        if n == 0 {
            None
        } else {
            Some(self.tfa_window.iter().sum::<f64>() / n as f64)
        }
    }

    /// Toxicity rule v1: the window is FULL (`tfa_markout_window`
    /// samples) AND its mean is below the threshold (negative = our
    /// fills are being picked off).
    fn tfa_toxic(&self) -> bool {
        let Some(thr) = self.cfg.tfa_markout_threshold else {
            return false;
        };
        self.tfa_window.len() >= self.cfg.tfa_markout_window
            && self.tfa_window_mean().is_some_and(|mean| mean < thr)
    }

    /// Enter a cooldown at `now`: record the deadline, count the entry,
    /// and cancel every resting order (the trigger action).
    fn tfa_enter_cooldown(&mut self, ctx: &dte_backtester::EventCtx<'_>) -> Vec<Action> {
        self.tfa_cooldown_until = Some(ctx.sim_time_ns + self.cfg.tfa_cooldown_ms * 1_000_000);
        self.tele
            .tfa_cooldowns
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        ctx.open_orders
            .iter()
            .map(|o| Action::Cancel {
                order_id: o.order_id,
            })
            .collect()
    }

    /// Book-cadence TFA gate (armed only): `Some(actions)` replaces the
    /// decision path with cancel-only — an active cooldown (no new
    /// placements; latency stragglers keep being cancelled), or a just-
    /// fired toxic trigger (cancel everything + enter the cooldown).
    ///
    /// Trigger semantics (see the [`QuoterCfg`] TFA doc): the trigger is
    /// EDGE-armed by `tfa_prelude` exactly when a mark-out arrival leaves
    /// the full window toxic, and consumed here. At cooldown expiry the
    /// quoter RESUMES normal quoting with the window retained — no
    /// level re-evaluation of the frozen window (it cannot change while
    /// shut, so a level rule would chain cooldowns forever); the next
    /// mark-out to arrive is evaluated against the retained history.
    /// `None` = proceed with the normal decision path.
    fn tfa_book_gate(&mut self, ctx: &dte_backtester::EventCtx<'_>) -> Option<Vec<Action>> {
        if let Some(until) = self.tfa_cooldown_until {
            if ctx.sim_time_ns < until {
                // Still cooling: keep cancelling latency stragglers
                // (places enqueued before the trigger), place nothing.
                return Some(
                    ctx.open_orders
                        .iter()
                        .map(|o| Action::Cancel {
                            order_id: o.order_id,
                        })
                        .collect(),
                );
            }
            // Cooldown expired: clear it; the window is NOT re-evaluated
            // here (edge semantics) — fall through to the armed-trigger
            // check, then normal quoting.
            self.tfa_cooldown_until = None;
        }
        if self.tfa_trigger {
            self.tfa_trigger = false;
            return Some(self.tfa_enter_cooldown(ctx));
        }
        None
    }
}

/// Venue level qty at `(side, price_raw)` — the exact
/// `crates/backtester/src/sim.rs::level_qty` binary-search semantic
/// (best-first sorted side), with an absent level mapped to 0 (the sim's
/// `unwrap_or(0)`). This is the "venue qty at our price level" term of the
/// place-time q_ahead proxy and the "level qty now" term of the depletion
/// rate.
fn book_level_qty(book: &dte_core::book::OrderBook, side: Side, price_raw: i64) -> i64 {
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

/// No-op strategy: identical archive, zero quoting (determinism + archive
/// sanity reference).
struct Flat;
impl Strategy for Flat {
    fn on_event(&mut self, _ctx: &dte_backtester::EventCtx<'_>) -> Vec<Action> {
        vec![]
    }
}

/// An inter-row silence longer than this (ms) is a no-data gap (a
/// recorder outage inside an OOS window) — see [`active_windows`].
const NO_DATA_GAP_MS: i64 = 60_000;

/// Split fold windows at no-data gaps (HARNESS BUG H6, 2026-12-12).
///
/// `sim::sample_equity` emits a flat sample for EVERY grid second up to
/// the sim time, including seconds with no archive data. A recorder
/// outage inside one fold window therefore lands in the per-second OOS
/// series as a block of exact zeros (on `frozen_v07`: a 47-hour outage =
/// 62 % of every symbol's samples), and the annualized Sharpe of the
/// diluted series is understated by ≈ √(active share) — ×0.62 for sym1.
/// Crypto trades 24/7 and the silence is OUR data gap, not a market
/// closure: the honest scale is the ACTIVE second.
///
/// For each `(s, e)` the rows with `ts ∈ [s, e)` are walked in time
/// order; every silence `> NO_DATA_GAP_MS` cuts the window into
/// `[seg_start, last_row_ts + 1000)` and resumes at the grid second
/// containing the next row. Windows without a gap come back unchanged.
/// The per-second pair set then contains only seconds that carry data
/// (up to silences shorter than the threshold). Every gate builds its
/// series windows through this function.
fn active_windows(windows: &[(i64, i64)], mid_rows: &[(i64, f64)]) -> Vec<(i64, i64)> {
    let mut out = Vec::with_capacity(windows.len());
    for &(s, e) in windows {
        let from = mid_rows.partition_point(|r| r.0 < s);
        let to = mid_rows.partition_point(|r| r.0 < e);
        let Some(mut seg_start) = mid_rows.get(from).filter(|_| from < to).map(|r| r.0.min(s))
        else {
            continue; // no rows inside — nothing to measure
        };
        let mut prev_ts = mid_rows[from].0;
        for &(ts, _) in &mid_rows[from..to] {
            if ts - prev_ts > NO_DATA_GAP_MS {
                out.push((seg_start, prev_ts + 1000));
                seg_start = ts - ts.rem_euclid(1000); // grid second of the first row back
            }
            prev_ts = ts;
        }
        out.push((seg_start, e));
    }
    out
}

#[test]
fn active_windows_cut_at_no_data_gaps_and_leave_clean_windows_alone() {
    // 1 s cadence, a 2-hour outage in the middle of one window.
    let mut rows: Vec<(i64, f64)> = (0..3600).map(|s| (s * 1000, 100.0)).collect();
    rows.extend((10_800..14_400).map(|s| (s * 1000, 100.0)));
    // A clean window: unchanged, bit for bit.
    assert_eq!(
        active_windows(&[(0, 3_600_000)], &rows),
        vec![(0, 3_600_000)]
    );
    // The straddling window: two segments, the outage excluded.
    let got = active_windows(&[(0, 14_400_000)], &rows);
    assert_eq!(
        got,
        vec![(0, 3_600_000), (10_800_000, 14_400_000)],
        "segments: [start, last row + 1 s) and [grid second of the first row back, end)"
    );
    // A short silence (30 s) is not a gap.
    let mut quiet: Vec<(i64, f64)> = (0..100).map(|s| (s * 1000, 1.0)).collect();
    quiet.extend((130..200).map(|s| (s * 1000, 1.0)));
    assert_eq!(active_windows(&[(0, 200_000)], &quiet), vec![(0, 200_000)]);
    // Windows without rows vanish; several windows stay independent.
    assert!(active_windows(&[(5_000_000, 6_000_000)], &rows).is_empty());
    assert_eq!(
        active_windows(&[(0, 1_000_000), (12_000_000, 12_500_000)], &rows),
        vec![(0, 1_000_000), (12_000_000, 12_500_000)]
    );
}

/// Per-second equity diffs with their exact sample boundaries
/// `(t0_ns, t1_ns, Δequity)` from the simulator's equity curve
/// (mark-to-mid, sampled per `return_interval_ms`), restricted to the OOS
/// quoting windows. The identical pair set [`per_second_pnl`] consumes —
/// refactored out so the CAPTURE series ([`capture_series`]) is aligned
/// index-for-index with the raw series by construction. Equity is kept in
/// the x2-mid raw domain — halved here (scale-free for Sharpe).
fn per_second_samples(
    report: &dte_backtester::SimReport,
    windows: &[(i64, i64)],
) -> Vec<(i64, i64, f64)> {
    let mut out = Vec::new();
    for (s_ms, e_ms) in windows {
        let s_ns = s_ms * 1_000_000;
        let e_ns = e_ms * 1_000_000;
        let samples: Vec<(i64, i128)> = report
            .equity_curve
            .iter()
            .filter(|(ns, _)| *ns >= s_ns && *ns < e_ns)
            .cloned()
            .collect();
        for pair in samples.windows(2) {
            out.push((pair[0].0, pair[1].0, (pair[1].1 - pair[0].1) as f64 / 2.0));
        }
    }
    out
}

/// Per-second PnL series from the simulator's equity curve — the
/// Δequity column of [`per_second_samples`] (identical selection and
/// arithmetic to the pre-capture implementation, pinned by the control
/// asserts).
fn per_second_pnl(report: &dte_backtester::SimReport, windows: &[(i64, i64)]) -> Vec<f64> {
    per_second_samples(report, windows)
        .into_iter()
        .map(|(_, _, deq)| deq)
        .collect()
}

/// Signed fill quantity in position units (a fill on a resting Bid order =
/// we bought, +).
fn signed_fill_qty(f: &dte_backtester::FillRecord) -> i64 {
    match f.side {
        Side::Bid => f.qty_raw,
        Side::Ask => -f.qty_raw,
    }
}

/// First mid-series entry at-or-after exchange-ms `t_ex` (the "first mid
/// of each second" boundary convention of the capture metric: the earliest
/// observed mid of the new second). `None` = no row at/after `t_ex`
/// (archive tail) — the caller counts the miss instead of guessing.
fn mid_at(rows: &[(i64, f64)], t_ex: i64) -> Option<f64> {
    let i = rows.partition_point(|(ts, _)| *ts < t_ex);
    rows.get(i).map(|(_, m)| *m)
}

/// POSITION-NEUTRAL CAPTURE SERIES (rework Workstream 2 PRIMARY METRIC).
///
/// `capture_t = Δequity_t − position_{t−1} · Δmid_t`: the per-second
/// equity change minus the mid move the position held INTO the second
/// rode — the queue/spread capture the strategy actually earned, with the
/// accidental TREND DRIFT of held inventory subtracted. Raw Sharpe of an
/// inventory strategy on a trending window conflates the two (SIM
/// HONESTY decomposition: sym1 +22.98 USD PnL vs +24.44 USD trend drift
/// on a terminal short); capture ≪ raw ⇒ the run was riding the trend.
///
/// Constructions (all documented approximations):
/// * **Position** is reconstructed EXACTLY from the fill records
///   (post-pass): `position(t) = Σ signed qty of fills with ts ≤ t`
///   (i64 raw qty; fills are in stream order). Fills INSIDE second t are
///   treated as not held during t (v1 convention: their intra-second
///   mark-to-market stays in capture — it is the holding leg of a fill,
///   not queue capture).
/// * **Δmid** is the mid move between the pair's second boundaries, the
///   "first mid of each second" convention ([`mid_at`]: the first
///   extraction-row mid at/after each boundary). The per-second mid
///   series comes from the OFFLINE extraction rows (exchange ts + the
///   constant archive offset → the sim axis the equity grid lives on) —
///   so boundary mids are sampled up to one book-event gap after the
///   exact grid instant, and a boundary with no row at/after it (archive
///   tail) zeroes that pair's drift term. Both effects are counted and
///   returned as `misses` (over `pairs`).
/// * **Units**: everything in raw quote (1e-10 USDT). Δequity is halved
///   from the x2 domain (same as [`per_second_pnl`]); the drift term is
///   `position_raw · Δmid_raw` where `Δmid_raw = Δmid_usdt · PRICE_SCALE`
///   (raw qty × raw price = 1e-6 coin · 1e-4 USDT = 1e-10 USDT exactly).
///
/// Returns `(capture series, mid-miss count, pair count)` — aligned
/// index-for-index with [`per_second_pnl`] on the same inputs by
/// construction (same window filter, same pairing).
fn capture_series(
    report: &dte_backtester::SimReport,
    windows: &[(i64, i64)],
    mid_rows: &[(i64, f64)],
    offset_ms: i64,
) -> (Vec<f64>, usize, usize) {
    let mut out = Vec::new();
    let mut fill_i = 0usize; // monotone cursor: boundaries are non-decreasing across windows
    let mut pos = 0i64;
    let (mut misses, mut pairs) = (0usize, 0usize);
    for (s_ms, e_ms) in windows {
        let s_ns = s_ms * 1_000_000;
        let e_ns = e_ms * 1_000_000;
        let samples: Vec<(i64, i128)> = report
            .equity_curve
            .iter()
            .filter(|(ns, _)| *ns >= s_ns && *ns < e_ns)
            .cloned()
            .collect();
        for pair in samples.windows(2) {
            let (t0, eq0) = (pair[0].0, pair[0].1);
            let (t1, eq1) = (pair[1].0, pair[1].1);
            // Position held INTO the second: fills up to AND INCLUDING t0.
            while fill_i < report.fills.len() && report.fills[fill_i].ts_ns <= t0 {
                pos += signed_fill_qty(&report.fills[fill_i]);
                fill_i += 1;
            }
            let deq = (eq1 - eq0) as f64 / 2.0;
            pairs += 1;
            let drift = match (
                mid_at(mid_rows, t0 / 1_000_000 - offset_ms),
                mid_at(mid_rows, t1 / 1_000_000 - offset_ms),
            ) {
                (Some(m0), Some(m1)) => pos as f64 * (m1 - m0) * PRICE_SCALE as f64,
                _ => {
                    misses += 1;
                    0.0
                }
            };
            out.push(deq - drift);
        }
    }
    (out, misses, pairs)
}

fn sharpe(series: &[f64]) -> f64 {
    let n = series.len() as f64;
    if n < 2.0 {
        return 0.0;
    }
    let mean = series.iter().sum::<f64>() / n;
    let var = series.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / (n - 1.0);
    if var <= 0.0 {
        return 0.0;
    }
    // annualization: seconds per year / interval 1 s, documented
    mean / var.sqrt() * (31_536_000.0_f64).sqrt()
}

/// TIME-ALIGNED PORTFOLIO SERIES (harness diagnostic, 2026-12-12): the
/// per-second PnL of several symbols SUMMED at the same sample boundary —
/// what the strategies would earn together. The gates' "pooled" series
/// CONCATENATE instead (one symbol's seconds never line up with the next
/// one's), so their Sharpe is a mixture, not a portfolio Sharpe; the main
/// gate prints this one next to them. The input is the same pair multiset
/// the concatenated series is built from; a boundary missing from a
/// symbol contributes 0 (it was not quoting there).
fn aligned_sum(parts: &[Vec<(i64, f64)>]) -> Vec<(i64, f64)> {
    let mut sum: BTreeMap<i64, f64> = BTreeMap::new();
    for part in parts {
        for &(t, v) in part {
            *sum.entry(t).or_insert(0.0) += v;
        }
    }
    sum.into_iter().collect()
}

#[test]
fn aligned_sum_adds_the_same_second_across_symbols() {
    let a = vec![(0, 1.0), (1_000, 2.0), (1_000, 0.5)];
    let b = vec![(1_000, 3.0), (2_000, 5.0)];
    // Boundary-sorted; a boundary only one symbol has keeps its value; a
    // repeated boundary inside one symbol adds up (same pair multiset rule).
    assert_eq!(
        aligned_sum(&[a, b]),
        vec![(0, 1.0), (1_000, 5.5), (2_000, 5.0)]
    );
    assert!(aligned_sum(&[]).is_empty());
}

fn run_with_flat(
    files: &[PathBuf],
    sim_cfg: &dte_backtester::SimConfig,
) -> dte_backtester::SimReport {
    let mut s = Flat;
    dte_backtester::run_archive(files, &mut s, sim_cfg).expect("baseline sim")
}

/// Time-domain offset: first archive event's local_ns (ms) minus its
/// exchange_ms. Read O(1) from the first chunk — no full replay
/// (review finding #19: the old full-sim calibration doubled gate runtime).
fn cal_offset_ms(files: &[PathBuf]) -> i64 {
    use dte_recfmt::{decode_event, ChunkHeader, FileHeader, CHUNK_HEADER_SIZE, FILE_HEADER_SIZE};
    let data = std::fs::read(&files[0]).expect("archive readable for calibration");
    FileHeader::decode(&data).expect("header");
    let pos = FILE_HEADER_SIZE;
    let ch = ChunkHeader::decode(&data[pos..pos + CHUNK_HEADER_SIZE]).expect("chunk header");
    let payload = &data[pos + CHUNK_HEADER_SIZE..pos + CHUNK_HEADER_SIZE + ch.payload_len as usize];
    let (ev, _) = decode_event(payload).expect("first event");
    match &ev {
        WireEvent::Book(d) => d.ts.local_ns / 1_000_000 - d.ts.exchange_ms,
        _ => 0,
    }
}

/// Sorted `.dte` file list of one symbol directory under the archive root.
fn sym_files(root: &std::path::Path, sym_dir: &str) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(root.join(sym_dir))
        .unwrap_or_else(|e| panic!("archive {sym_dir} readable: {e}"))
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("dte"))
        .collect();
    files.sort();
    assert!(!files.is_empty(), "archive {sym_dir}: no .dte files");
    files
}

/// One symbol's shared pipeline stage: extraction → labels → purged
/// walk-forward folds → per-fold Ridge models. Returns the OOS fold specs
/// (test-start ms, test-end ms, model) **twice** — Ridge first (Stage G,
/// bit-compatibility: the Ridge construction order/values are untouched, so
/// the committed `gate_ridge_oos_after_fees` control numbers stay
/// bit-identical), then the Huber M-estimator set on the SAME design
/// matrices (`fit_huber(..., lambda 1.0, delta None → auto 1.4826·MAD,
/// 25 IRLS sweeps, tol 1e-9)`) — plus the labeled-row count, the
/// feature-row count (the H5 feed-parity reference of every sim pass),
/// the raw event count, and the full-archive per-row `(exchange ts_ms,
/// mid)` series the CAPTURE Sharpe's per-second mid boundaries
/// binary-search ([`capture_series`]; ts-sorted by construction —
/// asserted). `t0` is the sweep clock for the progress line.
fn extract_and_fit(
    files: &[PathBuf],
    tick_raw: i64,
    horizon_ms: i64,
    wf: WfConfig,
    t0: std::time::Instant,
) -> (FoldSpecs, FoldSpecs, usize, usize, u64, Vec<(i64, f64)>) {
    // (Ridge — committed control path, Huber — Stage G, labeled rows,
    // feature rows, events, mid series)
    let fcfg = sym_fcfg(tick_raw);
    let extraction = extract_archive(files, &fcfg).expect("archive extraction");
    println!(
        "  extraction: {} events, {} rows, DQ {:?}, t={:?}",
        extraction.stats.events_read,
        extraction.rows.len(),
        (
            extraction.stats.crc_failures,
            extraction.stats.event_count_mismatches,
            extraction.stats.apply_errors
        ),
        t0.elapsed()
    );
    assert_eq!(extraction.stats.crc_failures, 0);
    let mid_rows: Vec<(i64, f64)> = extraction.rows.iter().map(|r| (r.ts_ms, r.mid)).collect();
    assert!(
        mid_rows.windows(2).all(|w| w[0].0 <= w[1].0),
        "mid series must be ts-nondecreasing (partition-point contract)"
    );
    let labeled = label_rows(&extraction.rows, horizon_ms);
    assert!(labeled.len() > 10_000, "too few labeled rows for the gate");
    let n_labeled = labeled.len();
    let n_rows = extraction.rows.len();
    let events_read = extraction.stats.events_read;
    drop(extraction); // free the unlabeled row matrix before the sim passes

    let folds = purged_walk_forward(&labeled, wf);
    let mut fold_specs: FoldSpecs = Vec::new();
    let mut huber_specs: FoldSpecs = Vec::new();
    for fold in &folds {
        let mut x = Vec::new();
        let mut y = Vec::new();
        for &i in &fold.train_idx {
            let row = &labeled[i];
            x.extend_from_slice(&row.features);
            y.push(row.label);
        }
        let n = fold.train_idx.len();
        let model = RidgeModel::fit_ridge(&x, &y, n, dte_alpha::features::N_FEATURES, 1.0);
        let s = labeled[fold.test_idx[0]].ts_ms;
        let e = labeled[*fold.test_idx.last().unwrap()].ts_ms + horizon_ms;
        fold_specs.push((s, e, model));
        // STAGE G: Huber M-estimator on the SAME design matrix (identical
        // x, y, n) — δ auto-derived from the initial Ridge residuals
        // (1.4826·MAD, 1e-4 floor), 25 IRLS sweeps, tol 1e-9. Fits are
        // single-threaded pure functions, so inserting this after the
        // Ridge fit cannot change the Ridge coefficients.
        let huber = RidgeModel::fit_huber(
            &x,
            &y,
            n,
            dte_alpha::features::N_FEATURES,
            1.0,
            None,
            25,
            1e-9,
        );
        huber_specs.push((s, e, huber));
        // Mechanical determinism probe (fold 0 only): refit both models on
        // the same inputs and require bit-identical results — no RNG
        // anywhere in either fit path.
        if fold_specs.len() == 1 {
            assert_eq!(
                RidgeModel::fit_ridge(&x, &y, n, dte_alpha::features::N_FEATURES, 1.0),
                fold_specs[0].2,
                "ridge refit must be bit-identical"
            );
            assert_eq!(
                RidgeModel::fit_huber(
                    &x,
                    &y,
                    n,
                    dte_alpha::features::N_FEATURES,
                    1.0,
                    None,
                    25,
                    1e-9
                ),
                huber_specs[0].2,
                "huber refit must be bit-identical"
            );
        }
    }
    assert!(!fold_specs.is_empty(), "no OOS folds");
    assert_eq!(huber_specs.len(), fold_specs.len());
    (
        fold_specs,
        huber_specs,
        n_labeled,
        n_rows,
        events_read,
        mid_rows,
    )
}

#[test]
#[ignore = "PROJECT GATE — needs real archive: DTE_ARCHIVE_DIR=<frozen_v07 abs path>"]
fn gate_ridge_oos_after_fees() {
    let t0 = std::time::Instant::now();
    let root = std::path::PathBuf::from(
        std::env::var("DTE_ARCHIVE_DIR").unwrap_or_else(|_| "data/frozen_v07".into()),
    );
    let horizon_ms = 250;
    let wf = WfConfig {
        train_rows: 60_000,
        test_rows: 10_000,
        embargo_ms: 500,
        label_horizon_ms: horizon_ms,
    };
    let sim_cfg = SimConfig::default();

    // Pooled (portfolio) per-second OOS series across symbols; per-symbol
    // truncation to the shortest of the compared series keeps pooled
    // columns aligned.
    let mut pooled_a2: Vec<f64> = Vec::new();
    let mut pooled_a1: Vec<f64> = Vec::new();
    let mut pooled_base: Vec<f64> = Vec::new();
    let mut pooled_free: Vec<f64> = Vec::new();
    // REWORK WS2: pooled position-neutral CAPTURE series (primary metric).
    let mut pooled_cap_a2: Vec<f64> = Vec::new();
    let mut pooled_cap_a1: Vec<f64> = Vec::new();
    let mut pooled_cap_base: Vec<f64> = Vec::new();
    let mut pooled_cap_free: Vec<f64> = Vec::new();
    // Time-aligned portfolio parts (diagnostic — see [`aligned_sum`]).
    let mut port_raw_parts: Vec<Vec<(i64, f64)>> = Vec::new();
    let mut port_cap_parts: Vec<Vec<(i64, f64)>> = Vec::new();
    let (mut fills_a2, mut fills_a1) = (0usize, 0usize);
    let (mut fees_a2, mut fees_a1) = (0i128, 0i128);
    let mut digest_pairs: Vec<(u64, u64)> = Vec::new(); // (α1, α2) per symbol
    let mut total_events = 0u64;
    let mut total_labeled = 0usize;
    let mut total_folds = 0usize;

    for (sym_dir, tick_raw) in SYMBOLS {
        println!("=== {sym_dir} ===");
        let files = sym_files(&root, sym_dir);
        // Stage G: the Huber spec set is built by the shared harness but
        // this committed control gate stays Ridge-only (bit-compatibility).
        let (fold_specs, _huber_specs, n_labeled, n_rows, events, mid_rows) =
            extract_and_fit(&files, tick_raw, horizon_ms, wf, t0);
        total_events += events;
        total_labeled += n_labeled;
        total_folds += fold_specs.len();
        let windows: Vec<(i64, i64)> = fold_specs.iter().map(|(s, e, _)| (*s, *e)).collect();
        let windows = active_windows(&windows, &mid_rows);
        println!(
            "  folds: {} ({} rows/fold), t={:?}",
            fold_specs.len(),
            wf.test_rows,
            t0.elapsed()
        );

        let mk = |alpha: f64, shift_ms: i64| {
            SignalQuoter::new(
                QuoterCfg::prod(alpha),
                sym_fcfg(tick_raw),
                fold_specs
                    .iter()
                    .map(|(s, e, m)| (s + shift_ms, e + shift_ms, m.clone()))
                    .collect(),
            )
        };
        let run_with =
            |strategy: SignalQuoter| -> (dte_backtester::SimReport, std::sync::Arc<Tele>) {
                let mut s = strategy;
                let report =
                    dte_backtester::run_archive(&files, &mut s, &sim_cfg).expect("sim runs");
                let tele = s.tele.clone();
                (report, tele)
            };

        // Time-domain calibration: offline (exchange) vs sim (local) axes
        // differ by a constant offset, computed O(1) from the first archive
        // event's dual timestamps (review finding #19).
        let offset_ms = cal_offset_ms(&files);
        println!("  time-domain offset: {offset_ms} ms (exchange → sim/local)");

        let (rep_alpha2, tele2) = run_with(mk(2.0, offset_ms));
        println!(
            "  tele α2: rows={} book_events={} fold_hits={} actions={} places={} rows_crossed={}",
            tele2.rows.load(std::sync::atomic::Ordering::Relaxed),
            tele2.book_events.load(std::sync::atomic::Ordering::Relaxed),
            tele2.fold_hits.load(std::sync::atomic::Ordering::Relaxed),
            tele2.actions.load(std::sync::atomic::Ordering::Relaxed),
            tele2.places.load(std::sync::atomic::Ordering::Relaxed),
            tele2
                .rows_crossed
                .load(std::sync::atomic::Ordering::Relaxed),
        );
        assert_h5_feed_parity(&tele2, n_rows, &format!("{sym_dir} α2"));
        let (rep_alpha1, tele1) = run_with(mk(1.0, offset_ms));
        assert_h5_feed_parity(&tele1, n_rows, &format!("{sym_dir} α1"));
        let rep_base = run_with_flat(&files, &sim_cfg);
        assert_eq!(rep_base.fills.len(), 0, "baseline must not fill");

        // --- per-second series inside OOS windows ---
        let series_alpha2 = per_second_pnl(&rep_alpha2, &windows);
        let series_alpha1 = per_second_pnl(&rep_alpha1, &windows);
        let series_base = per_second_pnl(&rep_base, &windows);

        // REWORK WS2: position-neutral CAPTURE series (primary metric) —
        // aligned index-for-index with the raw series by construction.
        let (cap_alpha2, miss_a2, pairs_a2) =
            capture_series(&rep_alpha2, &windows, &mid_rows, offset_ms);
        let (cap_alpha1, miss_a1, pairs_a1) =
            capture_series(&rep_alpha1, &windows, &mid_rows, offset_ms);
        let (cap_base, miss_base, pairs_base) =
            capture_series(&rep_base, &windows, &mid_rows, offset_ms);
        assert_eq!(
            cap_alpha2.len(),
            series_alpha2.len(),
            "capture/raw alignment"
        );
        assert_eq!(
            cap_alpha1.len(),
            series_alpha1.len(),
            "capture/raw alignment"
        );
        assert_eq!(cap_base.len(), series_base.len(), "capture/raw alignment");
        // Baseline pipeline sanity: no fills ⇒ position ≡ 0 ⇒ capture is
        // the raw series bit-for-bit (zero drift either way).
        assert!(
            cap_base.iter().zip(&series_base).all(|(c, r)| c == r),
            "baseline capture must equal raw (no fills)"
        );

        let s2 = sharpe(&series_alpha2);
        let s1 = sharpe(&series_alpha1);
        let s0 = sharpe(&series_base);
        // CAPTURE (primary): Sharpe + maxDD of the position-neutral series.
        let (cs2, cdd2) = (sharpe(&cap_alpha2), max_drawdown(&cap_alpha2));
        let (cs1, cdd1) = (sharpe(&cap_alpha1), max_drawdown(&cap_alpha1));

        // Fee-drag decomposition (plan III.7.1 sensitivity): identical run
        // at MM-program fees (maker 0 / taker 0). If the alpha exists but
        // VIP0 fees eat it, this is the documented Stage-0 conclusion.
        let zero_fee_cfg = SimConfig {
            fee_maker: (0, 1),
            fee_taker: (0, 1),
            ..sim_cfg
        };
        let mut s_free = mk(2.0, offset_ms);
        let rep_a2_free =
            dte_backtester::run_archive(&files, &mut s_free, &zero_fee_cfg).expect("zero-fee sim");
        assert_h5_feed_parity(&s_free.tele, n_rows, &format!("{sym_dir} α2 zero-fee"));
        let series_free = per_second_pnl(&rep_a2_free, &windows);
        let s_free = sharpe(&series_free);
        let (cap_free, _miss_free, _pairs_free) =
            capture_series(&rep_a2_free, &windows, &mid_rows, offset_ms);
        assert_eq!(cap_free.len(), series_free.len(), "capture/raw alignment");
        let cs_free = sharpe(&cap_free);

        // Time-aligned portfolio parts (diagnostic): every pair's sample
        // boundary, to SUM the symbols per second after the loop.
        let stamps_a2: Vec<i64> = per_second_samples(&rep_alpha2, &windows)
            .iter()
            .map(|s| s.0)
            .collect();
        assert_eq!(stamps_a2.len(), series_alpha2.len(), "stamp/raw alignment");
        port_raw_parts.push(
            stamps_a2
                .iter()
                .zip(&series_alpha2)
                .map(|(&t, &v)| (t, v))
                .collect(),
        );
        port_cap_parts.push(
            stamps_a2
                .iter()
                .zip(&cap_alpha2)
                .map(|(&t, &v)| (t, v))
                .collect(),
        );

        // REWORK WS2 primary-metric prints: raw AND capture Sharpe (+ capture
        // maxDD) per run; capture ≪ raw ⇒ the run was riding the trend.
        // Drift share = 1 − mean(capture)/mean(raw) (≈0 neutral; ≈1 pure
        // drift; undefined/printed as "-" when the raw mean is ~0).
        let drift_share = |raw: &[f64], cap: &[f64]| -> String {
            let (mr, mc) = (raw.iter().sum::<f64>(), cap.iter().sum::<f64>());
            if mr.abs() < 1e-9 {
                "-".to_string()
            } else {
                format!("{:.2}", 1.0 - mc / mr)
            }
        };
        println!(
            "  a2: raw sharpe={s2:.3} CAPTURE sharpe={cs2:.3} capture maxDD={:.4}$ drift-share={} fills={}",
            cdd2 / RAW_QUOTE_PER_USDT,
            drift_share(&series_alpha2, &cap_alpha2),
            rep_alpha2.fills.len(),
        );
        println!(
            "  a1: raw sharpe={s1:.3} CAPTURE sharpe={cs1:.3} capture maxDD={:.4}$ drift-share={} fills={}; base: sharpe={s0:.3} fills={} (base capture ≡ raw: no fills)",
            cdd1 / RAW_QUOTE_PER_USDT,
            drift_share(&series_alpha1, &cap_alpha1),
            rep_alpha1.fills.len(),
            rep_base.fills.len()
        );
        println!(
            "  fees: a2={} a1={}; ZERO-FEE a2 diagnostic: fills={} raw sharpe={s_free:.3} CAPTURE sharpe={cs_free:.3}; t={:?}",
            rep_alpha2.fees_total_raw,
            rep_alpha1.fees_total_raw,
            rep_a2_free.fills.len(),
            t0.elapsed()
        );
        println!(
            "  capture mid coverage: a2 {}/{} pairs resolved ({} carried/missing), a1 {}/{}, base {}/{}",
            pairs_a2 - miss_a2,
            pairs_a2,
            miss_a2,
            pairs_a1 - miss_a1,
            pairs_a1,
            pairs_base - miss_base,
            pairs_base,
        );

        fills_a2 += rep_alpha2.fills.len();
        fills_a1 += rep_alpha1.fills.len();
        fees_a2 += rep_alpha2.fees_total_raw;
        fees_a1 += rep_alpha1.fees_total_raw;
        digest_pairs.push((rep_alpha1.fills_digest(), rep_alpha2.fills_digest()));

        // Pool with per-symbol alignment (truncate to the shortest of the
        // compared series; the zero-fee diagnostic pool is truncated to
        // the same length for the pooled fee-drag number). Capture series
        // pool with the SAME truncation (same pair count by assertion).
        let n = series_alpha2
            .len()
            .min(series_alpha1.len())
            .min(series_base.len())
            .min(series_free.len());
        pooled_a2.extend_from_slice(&series_alpha2[..n]);
        pooled_a1.extend_from_slice(&series_alpha1[..n]);
        pooled_base.extend_from_slice(&series_base[..n]);
        pooled_free.extend_from_slice(&series_free[..n]);
        pooled_cap_a2.extend_from_slice(&cap_alpha2[..n]);
        pooled_cap_a1.extend_from_slice(&cap_alpha1[..n]);
        pooled_cap_base.extend_from_slice(&cap_base[..n]);
        pooled_cap_free.extend_from_slice(&cap_free[..n]);
    }

    // --- pooled (3-symbol portfolio) statistics ---
    let s2 = sharpe(&pooled_a2);
    let s1 = sharpe(&pooled_a1);
    let s0 = sharpe(&pooled_base);
    // REWORK WS2: pooled CAPTURE statistics (primary metric).
    let cs2 = sharpe(&pooled_cap_a2);
    let cs1 = sharpe(&pooled_cap_a1);
    let cdd2 = max_drawdown(&pooled_cap_a2);
    let cdd1 = max_drawdown(&pooled_cap_a1);
    let p_value = block_bootstrap_pvalue(&pooled_a2, &pooled_base, 60, 2000, 0xD7E);
    // PBO across the three tried configs (NOISY at 3 — the honest
    // multi-config CSCV PBO is gate_pbo_cscv_sweep's job).
    let min_len = pooled_a2.len().min(pooled_a1.len()).min(pooled_base.len());
    let matrix = vec![
        pooled_a2[..min_len].to_vec(),
        pooled_a1[..min_len].to_vec(),
        pooled_base[..min_len].to_vec(),
    ];
    let pbo = pbo_cscv(&matrix, 6);

    println!("=== PROJECT GATE (Ridge OOS, after fees, pooled 3 symbols) ===");
    println!(
        "archive: {total_events} events, {total_labeled} labeled rows, {total_folds} folds, t={:?}",
        t0.elapsed()
    );
    println!(
        "alpha=2.0: raw sharpe={s2:.3} CAPTURE sharpe={cs2:.3} capture maxDD={:.4}$  fills={fills_a2}  fees={fees_a2}",
        cdd2 / RAW_QUOTE_PER_USDT
    );
    println!(
        "alpha=1.0: raw sharpe={s1:.3} CAPTURE sharpe={cs1:.3} capture maxDD={:.4}$  fills={fills_a1}  fees={fees_a1}",
        cdd1 / RAW_QUOTE_PER_USDT
    );
    println!("baseline : sharpe={s0:.3}  fills=0 (capture ≡ raw: zero position, zero drift)");
    println!(
        "ZERO-FEE pooled diagnostic: raw sharpe={:.3} CAPTURE sharpe={:.3}",
        sharpe(&pooled_free),
        sharpe(&pooled_cap_free)
    );
    // Time-aligned portfolio DIAGNOSTIC: the pooled numbers above
    // concatenate the symbols' series; these sum them per second instead.
    let port_raw: Vec<f64> = aligned_sum(&port_raw_parts)
        .into_iter()
        .map(|p| p.1)
        .collect();
    let port_cap: Vec<f64> = aligned_sum(&port_cap_parts)
        .into_iter()
        .map(|p| p.1)
        .collect();
    println!(
        "TIME-ALIGNED portfolio diagnostic (per-second SUM of the symbols over {} seconds — a different series from the pooled one above): raw sharpe={:.3} CAPTURE sharpe={:.3} capture maxDD={:.4}$ total raw PnL={:.2}$ (fees {:.2}$)",
        port_raw.len(),
        sharpe(&port_raw),
        sharpe(&port_cap),
        max_drawdown(&port_cap) / RAW_QUOTE_PER_USDT,
        port_raw.iter().sum::<f64>() / RAW_QUOTE_PER_USDT,
        fees_a2 as f64 / RAW_QUOTE_PER_USDT
    );
    println!("bootstrap p(α2 ≤ base) = {p_value:.4}");
    println!("PBO(3 configs, noisy) = {pbo:.3}");
    // REWORK WS2 primary readout: the position-neutral capture verdict
    // (PRINTED, the campaign's key number; raw Sharpe stays for the
    // trend-drift comparison — capture ≪ raw ⇒ trend-dominated).
    let cap_verdict = if cs2 > 0.0 {
        "capture positive — queue/spread capture survives trend removal"
    } else {
        "capture non-positive — no position-neutral edge (rework verdict)"
    };
    println!("CAPTURE VERDICT (primary, pooled α2): {cap_verdict}");

    // Plan II.5 verdict: positive OOS Sharpe after fees AND bootstrap
    // significance.
    let verdict = s2 > 0.0 && p_value < 0.05;
    println!(
        "GATE VERDICT: {}",
        if verdict {
            "PASS — alpha significant after fees"
        } else if s2 > 0.0 {
            "INCONCLUSIVE — positive Sharpe, not yet significant"
        } else {
            "FAIL — negative Sharpe after fees; rework features"
        }
    );

    // Mechanical asserts (alpha verdict is reported, not asserted — the
    // plan says a FAIL means stop and rework, not a broken pipeline).
    assert!(fills_a2 >= 10, "too few fills — quoting never engaged");
    assert!(fills_a1 >= 10);
    // Signal must MOVE the quotes: different α → different fills on at
    // least one symbol.
    assert!(
        digest_pairs.iter().any(|(d1, d2)| d1 != d2),
        "α must change behavior"
    );
    assert_eq!(pooled_a2.len(), pooled_base.len());
}

/// `FeatureConfig` for one symbol's tick.
fn sym_fcfg(tick_raw: i64) -> FeatureConfig {
    FeatureConfig {
        tick: dte_core::Tick::from_raw(tick_raw).unwrap(),
        ..FeatureConfig::default()
    }
}

/// CSCV/PBO sweep table: `(name, alpha, threshold_raw, position_cap_raw,
/// quote_offset_ticks)`. Spans the decision-parameter surface around the
/// production point `prod_a2`: trigger sensitivity α ∈ {1, 2, 4} (the
/// directional trigger fires above `threshold_raw / α`), trigger/neutral
/// band scale ∈ {50, 100, 200} raw, inventory cap ∈ {20k, 40k} raw, and
/// passive quote offset ∈ {0, 1} tick. All entries share ONE
/// extraction/labeling/fold-fit pass per symbol (models are
/// config-independent); each config costs exactly one simulator pass per
/// symbol.
const SWEEP_CONFIGS: [(&str, f64, f64, i64, f64); 9] = [
    ("prod_a2", 2.0, 100.0, 20_000, 0.0),
    ("a1", 1.0, 100.0, 20_000, 0.0),
    ("a4", 4.0, 100.0, 20_000, 0.0),
    ("a2_thr50", 2.0, 50.0, 20_000, 0.0),
    ("a2_thr200", 2.0, 200.0, 20_000, 0.0),
    ("a1_thr200", 1.0, 200.0, 20_000, 0.0),
    ("a4_thr50", 4.0, 50.0, 20_000, 0.0),
    ("a2_cap2x", 2.0, 100.0, 40_000, 0.0),
    ("a2_off1tick", 2.0, 100.0, 20_000, 1.0),
];

/// PROJECT GATE supplement (plan II.2.3, acceptance caveat №2): honest
/// CSCV PBO over the 9-config sweep (+ the α = 0 baseline column) on the
/// FULL PROD archive (all symbols pooled portfolio-style), with
/// per-config Sharpe after fees and block bootstrap p-values.
///
/// Plan criterion: PBO < 0.3 ⇒ the selected-config edge survives
/// multiple-testing correction. The alpha verdict is REPORTED, never
/// asserted; mechanical asserts cover only pipeline sanity (same rules as
/// [`gate_ridge_oos_after_fees`]).
///
/// ```sh
/// DTE_ARCHIVE_DIR=<frozen_v07 abs path> cargo test -p dte-alpha \
///   --test gate_ridge_oos gate_pbo_cscv_sweep -- --ignored --release --nocapture
/// ```
#[test]
#[ignore = "PBO/CSCV sweep — needs real archive: DTE_ARCHIVE_DIR=<frozen_v07 abs path>"]
fn gate_pbo_cscv_sweep() {
    let t0 = std::time::Instant::now();
    let root = std::path::PathBuf::from(
        std::env::var("DTE_ARCHIVE_DIR").unwrap_or_else(|_| "data/frozen_v07".into()),
    );
    let horizon_ms = 250;
    let wf = WfConfig {
        train_rows: 60_000,
        test_rows: 10_000,
        embargo_ms: 500,
        label_horizon_ms: horizon_ms,
    };
    let sim_cfg = SimConfig::default();
    let n_cfgs = SWEEP_CONFIGS.len();

    // Pooled (portfolio) per-second OOS series per config, aligned by
    // per-symbol truncation to the shortest series of the symbol pass.
    let mut pooled: Vec<Vec<f64>> = vec![Vec::new(); n_cfgs];
    let mut pooled_cap: Vec<Vec<f64>> = vec![Vec::new(); n_cfgs]; // REWORK WS2: capture (primary)
    let mut pooled_base: Vec<f64> = Vec::new();
    // Per-config fills per symbol ([cfg][sym]) and totals.
    let mut fills_sym: Vec<Vec<usize>> = vec![Vec::new(); n_cfgs];
    let mut fees = vec![0i128; n_cfgs];
    // REWORK WS2: capture mid-coverage counters per config (over all
    // symbols) — the capture metric's mid-coverage honesty print.
    let (mut cap_misses, mut cap_pairs) = (vec![0usize; n_cfgs], vec![0usize; n_cfgs]);
    // Per-config fill digests per symbol — the "sweep moves behavior"
    // mechanical assert compares against the prod config per symbol.
    let mut digests: Vec<Vec<u64>> = vec![Vec::new(); n_cfgs];
    let (mut total_events, mut total_labeled, mut total_folds) = (0u64, 0usize, 0usize);

    for &(sym_dir, tick_raw) in SYMBOLS.iter() {
        println!("=== {sym_dir} ===");
        let files = sym_files(&root, sym_dir);
        let (fold_specs, _huber_specs, n_labeled, n_rows, events, mid_rows) =
            extract_and_fit(&files, tick_raw, horizon_ms, wf, t0);
        total_events += events;
        total_labeled += n_labeled;
        total_folds += fold_specs.len();
        let windows: Vec<(i64, i64)> = fold_specs.iter().map(|(s, e, _)| (*s, *e)).collect();
        let windows = active_windows(&windows, &mid_rows);
        println!("  folds: {} ({} rows/fold)", fold_specs.len(), wf.test_rows);
        let offset_ms = cal_offset_ms(&files);

        // Baseline (α = 0) on the same archive.
        let rep_base = run_with_flat(&files, &sim_cfg);
        assert_eq!(rep_base.fills.len(), 0, "baseline must not fill");
        let series_base = per_second_pnl(&rep_base, &windows);
        drop(rep_base);

        // One simulator pass per config; series held for this symbol only.
        let mut sym_series: Vec<Vec<f64>> = Vec::with_capacity(n_cfgs);
        let mut sym_caps: Vec<Vec<f64>> = Vec::with_capacity(n_cfgs);
        for (ci, &(name, alpha, threshold_raw, cap_raw, offset_ticks)) in
            SWEEP_CONFIGS.iter().enumerate()
        {
            let cfg = QuoterCfg {
                alpha,
                threshold_raw,
                position_cap_raw: cap_raw,
                quote_offset_ticks: offset_ticks,
                // TFA stays OFF across the sweep (control-path identity;
                // the new fields inherit prod's OFF defaults).
                ..QuoterCfg::prod(alpha)
            };
            let mut strat = SignalQuoter::new(
                cfg,
                sym_fcfg(tick_raw),
                fold_specs
                    .iter()
                    .map(|(s, e, m)| (s + offset_ms, e + offset_ms, m.clone()))
                    .collect(),
            );
            let report =
                dte_backtester::run_archive(&files, &mut strat, &sim_cfg).expect("sim runs");
            assert_h5_feed_parity(&strat.tele, n_rows, &format!("{sym_dir} {name}"));
            println!(
                "  swept {name}: fills={} t={:?}",
                report.fills.len(),
                t0.elapsed()
            );
            fills_sym[ci].push(report.fills.len());
            fees[ci] += report.fees_total_raw;
            digests[ci].push(report.fills_digest());
            let series = per_second_pnl(&report, &windows);
            // REWORK WS2: capture series, pooled with the same truncation.
            let (cap, miss, pairs) = capture_series(&report, &windows, &mid_rows, offset_ms);
            assert_eq!(cap.len(), series.len(), "capture/raw alignment");
            cap_misses[ci] += miss;
            cap_pairs[ci] += pairs;
            sym_caps.push(cap);
            sym_series.push(series);
        }

        // Per-symbol alignment: truncate all columns (+ baseline) to the
        // shortest series of this symbol before pooling.
        let n_sym = sym_series
            .iter()
            .map(Vec::len)
            .min()
            .unwrap_or(0)
            .min(series_base.len());
        assert!(n_sym > 0, "{sym_dir}: empty per-second series");
        for (ci, series) in sym_series.iter().enumerate() {
            pooled[ci].extend_from_slice(&series[..n_sym]);
        }
        for (ci, cap) in sym_caps.iter().enumerate() {
            pooled_cap[ci].extend_from_slice(&cap[..n_sym]);
        }
        pooled_base.extend_from_slice(&series_base[..n_sym]);
    }

    let pooled_len = pooled_base.len();
    assert!(pooled.iter().all(|s| s.len() == pooled_len));
    assert!(pooled_len > 1_000, "pooled per-second series too short");

    // --- per-config statistics on the pooled (portfolio) series ---
    println!("=== PBO/CSCV SWEEP (Ridge OOS, after fees, pooled symbols) ===");
    println!("archive: {total_events} events, {total_labeled} labeled rows, {total_folds} folds");
    println!(
        "{:<14} {:>5} {:>7} {:>7} {:>7} {:>6} {:>9} {:>9} {:>10} {:>8} {:>13} {:>7}",
        "config",
        "alpha",
        "thr",
        "eff_thr",
        "cap",
        "off",
        "sharpe",
        "capSR",
        "capDD$",
        "fills",
        "fees_raw",
        "p"
    );
    println!(
        "{:<14} {:>5} {:>7} {:>7} {:>7} {:>6} {:>9} {:>9} {:>10} {:>8} {:>13} {:>7}",
        "baseline(a=0)",
        "-",
        "-",
        "-",
        "-",
        "-",
        format!("{:.2}", sharpe(&pooled_base)),
        "-",
        "-",
        0,
        "-",
        "-"
    );
    let mut per_obs_sr: Vec<f64> = Vec::with_capacity(n_cfgs);
    for (ci, &(name, alpha, threshold_raw, cap_raw, offset_ticks)) in
        SWEEP_CONFIGS.iter().enumerate()
    {
        let series = &pooled[ci];
        let s = sharpe(series);
        // REWORK WS2 primary metric columns: capture Sharpe + capture maxDD
        // (USDT) on the pooled position-neutral series.
        let cs = sharpe(&pooled_cap[ci]);
        let cdd = max_drawdown(&pooled_cap[ci]) / RAW_QUOTE_PER_USDT;
        let p = block_bootstrap_pvalue(series, &pooled_base, 60, 2000, 0xD7E);
        let eff = threshold_raw / alpha.max(0.25);
        let fills_total: usize = fills_sym[ci].iter().sum();
        println!(
            "{:<14} {:>5.1} {:>7.1} {:>7.1} {:>7} {:>6.1} {:>9.2} {:>9.2} {:>10.4} {:>8} {:>13} {:>7.4}",
            name, alpha, threshold_raw, eff, cap_raw, offset_ticks, s, cs, cdd, fills_total, fees[ci], p
        );
        let sym_fills: Vec<String> = fills_sym[ci].iter().map(|f| f.to_string()).collect();
        println!(
            "{:<14} fills/sym: {}  mid coverage: {}/{} pairs",
            name,
            sym_fills.join("/"),
            cap_pairs[ci] - cap_misses[ci],
            cap_pairs[ci]
        );
        // Non-annualized per-observation SR (DSR input).
        let n_obs = series.len() as f64;
        let mean = series.iter().sum::<f64>() / n_obs;
        let var = series.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / (n_obs - 1.0);
        per_obs_sr.push(if var > 0.0 { mean / var.sqrt() } else { 0.0 });
    }

    // --- honest CSCV PBO (Bailey–Borwein–López de Prado–Zhu) ---
    // S = 8 partitions → C(8,4) = 70 train/test combinations. Primary
    // metric: the 9 competing configs; the 10-column variant adds the
    // α = 0 baseline as a tried alternative (robustness cross-check).
    let pbo9 = pbo_cscv(&pooled, 8);
    let mut matrix_with_base = pooled.clone();
    matrix_with_base.push(pooled_base.clone());
    let pbo10 = pbo_cscv(&matrix_with_base, 8);

    // Deflated Sharpe for the production config across the 9 trials.
    let k_trials = per_obs_sr.len();
    let mean_trials = per_obs_sr.iter().sum::<f64>() / k_trials as f64;
    let var_trials = per_obs_sr
        .iter()
        .map(|s| (s - mean_trials).powi(2))
        .sum::<f64>()
        / k_trials as f64;
    let dsr_prod = dte_alpha::validation::dsr(
        per_obs_sr[0],
        var_trials,
        k_trials as u32,
        pooled_len as u32,
    );

    let best_is = per_obs_sr
        .iter()
        .enumerate()
        .max_by(|a, b| a.1.total_cmp(b.1))
        .map(|(i, _)| SWEEP_CONFIGS[i].0)
        .unwrap_or("-");
    println!("=== HONEST PBO (plan II.2.3) ===");
    println!("CSCV PBO over 9 configs        (S=8, 70 combos): {pbo9:.3}");
    println!("CSCV PBO over 9 configs + base (S=8, 70 combos): {pbo10:.3}");
    println!("best in-sample SR config: {best_is} (prod_a2 = pinned deploy point)");
    println!("DSR(prod_a2, trials={k_trials}, n_obs={pooled_len}) = {dsr_prod:.3}");
    println!("total sweep runtime: {:?}", t0.elapsed());

    // A low PBO only says the configs RANK stably. With every config
    // negative after fees there is no edge to defend (H5 re-measure:
    // PBO 0.014 next to Sharpe −33 and DSR 0.000 must not read as a PASS),
    // so PASS additionally needs the deploy config positive after fees and
    // significant against its own trials (DSR ≥ 0.95).
    let prod_positive = sharpe(&pooled[0]) > 0.0;
    let verdict = if pbo9 >= 0.3 {
        "PBO VERDICT: FAIL — PBO ≥ 0.3: config selection is not distinguishable from overfitting"
    } else if !prod_positive || dsr_prod < 0.95 {
        "PBO VERDICT: MEANINGLESS — PBO < 0.3, but the deploy config is not a significant positive after fees (Sharpe > 0 and DSR ≥ 0.95 required): a stable ranking of uniformly losing configs is not an edge"
    } else {
        "PBO VERDICT: PASS — edge survives multiple-testing correction (PBO < 0.3, deploy config positive after fees, DSR ≥ 0.95)"
    };
    println!("{verdict}");

    // Mechanical asserts only (alpha/PBO verdicts are reported above).
    assert!(
        fills_sym[0].iter().sum::<usize>() >= 10,
        "prod config never engaged"
    );
    assert!(
        digests[1]
            .iter()
            .zip(digests[0].iter())
            .any(|(d1, d0)| d1 != d0),
        "sweep must move behavior (a1 vs prod_a2 digests)"
    );
    assert!((0.0..=1.0).contains(&pbo9) && (0.0..=1.0).contains(&pbo10));
}

/// --- Stage G (plan II.2.9 step 2): Huber-vs-Ridge comparison metrics ---
///
/// Units: the per-second PnL series ([`per_second_pnl`]) is in **raw quote
/// units** (1e-10 quote each — the sim's money accumulator domain, x2-mid
/// equity halved). USDT conversion: `raw_quote / [`RAW_QUOTE_PER_USDT`]`.
const RAW_QUOTE_PER_USDT: f64 = 1.0e10;

/// Max drawdown of a per-second PnL series: peak-to-trough on cumulative
/// equity. Exact formula — the series holds per-second equity
/// *differences*, so cumulative equity is the running sum
/// `E_0 = pnl_0; E_i = E_{i−1} + pnl_i` (relative to the series start; a
/// pooled series is the portfolio-style concatenation of the per-symbol
/// truncated series, exactly the input the gate's Sharpe consumes, so the
/// cumulative curve is cumulative portfolio PnL). Drawdown at i:
/// `DD_i = (max_{j ≤ i} E_j) − E_i`; result `maxDD = max_i DD_i ≥ 0`, in
/// the series' native raw-quote units. No diff ever straddles an OOS
/// window boundary (`per_second_pnl` windows(2) inside each window only).
fn max_drawdown(series: &[f64]) -> f64 {
    let mut cum = 0.0_f64;
    let mut peak = f64::NEG_INFINITY;
    let mut dd = 0.0_f64;
    for &p in series {
        cum += p;
        if cum > peak {
            peak = cum;
        }
        let d = peak - cum;
        if d > dd {
            dd = d;
        }
    }
    dd
}

/// Profit Factor over a per-second PnL series: gross profit / |gross loss|
/// = `Σ{pnl > 0} / |Σ{pnl < 0}|` (fees are already inside the series). No
/// losing seconds → `f64::INFINITY` (printed "inf" by `{:?}`-style float
/// formatting).
fn profit_factor(series: &[f64]) -> f64 {
    let gross_profit: f64 = series.iter().filter(|v| **v > 0.0).sum();
    let gross_loss: f64 = series.iter().filter(|v| **v < 0.0).sum();
    if gross_loss == 0.0 {
        f64::INFINITY
    } else {
        gross_profit / gross_loss.abs()
    }
}

/// 99 % VaR / CVaR on the per-second PnL distribution — nearest-rank tail,
/// mirroring `cvar5` in `crates/strategy/tests/stress/monte_carlo.rs` with
/// the 5 % → 1 % replacement: sort ascending, `k = max(1, ⌈0.01·N⌉)`;
/// `VaR₉₉ = sorted[k−1]` (the k-th smallest outcome — the tail boundary,
/// nearest-rank percentile at 1 %) and `CVaR₉₉ = mean(sorted[..k])` (the
/// expected shortfall — mean of the k smallest outcomes, ties included).
/// Both are **signed PnL values** (negative = loss), raw-quote units.
fn var_cvar99(series: &[f64]) -> (f64, f64) {
    let mut sorted = series.to_vec();
    sorted.sort_by(f64::total_cmp);
    let n = sorted.len();
    assert!(n > 0, "VaR99 over an empty distribution");
    let k = (((n as f64) * 0.01).ceil() as usize).clamp(1, n);
    let var99 = sorted[k - 1];
    let cvar99 = sorted[..k].iter().sum::<f64>() / k as f64;
    (var99, cvar99)
}

/// Worst realized single-trade (round-trip) loss, FIFO-matched from
/// `SimReport.fills`. Matching rule (documented): fills arrive in stream
/// order (sim guarantee); keep an open-lot FIFO queue — a fill on the same
/// sign as the front lot (or into an empty queue) opens a lot
/// `(sign, qty, price, fee)`; an opposite-sign fill closes the OLDEST lots
/// first, possibly splitting across several lots, with any remainder
/// opening a new lot of the closing sign (position flip). Every matched
/// chunk of `m` units realizes
/// `s_open·(p_close − p_open)·m − fee_open·m/q_open − fee_close·m/q_close`
/// (`s_open` = +1 long / −1 short; both legs' maker fees pro-rated by
/// quantity; the signed price core is i128-exact before the f64 fee
/// split). Each chunk is one realized round-trip segment; a "flat position
/// segment" boundary is exactly where the lot queue empties. Returns the
/// worst (most negative) chunk PnL, `0.0` if nothing lost money. One sim
/// run = one symbol = one flat-start lifecycle, so matching never crosses
/// symbols; pooled figures take the worst across the per-symbol runs.
fn fifo_worst_round_trip_loss(fills: &[dte_backtester::FillRecord]) -> f64 {
    struct Lot {
        sign: i64,     // +1 long lot, -1 short lot
        qty_rem: i64,  // still-open quantity
        qty_open: i64, // original lot quantity (fee pro-rata base)
        price: i64,    // entry price (raw)
        fee: i128,     // entry-leg fee (raw quote, ≥ 0)
    }
    let mut queue: std::collections::VecDeque<Lot> = std::collections::VecDeque::new();
    let mut worst = 0.0_f64;
    for f in fills {
        let sign: i64 = match f.side {
            Side::Bid => 1,
            Side::Ask => -1,
        };
        let mut remaining = f.qty_raw;
        while remaining > 0 {
            let Some(lot) = queue.front_mut() else {
                break;
            };
            let m = remaining.min(lot.qty_rem);
            // Signed price core in exact integer arithmetic (≤ ~1e14, well
            // inside both i128 and f64 2^53 exactness).
            let core = i128::from(lot.sign) * i128::from(f.price_raw - lot.price) * i128::from(m);
            let fee_open = lot.fee as f64 * m as f64 / lot.qty_open as f64;
            let fee_close = f.fee_raw_quote as f64 * m as f64 / f.qty_raw as f64;
            let chunk = core as f64 - fee_open - fee_close;
            worst = worst.min(chunk);
            lot.qty_rem -= m;
            remaining -= m;
            if lot.qty_rem == 0 {
                queue.pop_front();
            }
        }
        if remaining > 0 {
            queue.push_back(Lot {
                sign,
                qty_rem: remaining,
                qty_open: remaining,
                price: f.price_raw,
                fee: f.fee_raw_quote,
            });
        }
    }
    worst
}

/// One symbol's comparison-table inputs (Stage G): per-second OOS series
/// per model (already truncated to the symbol's shortest compared length),
/// their position-neutral CAPTURE counterparts (REWORK WS2 primary
/// metric), fill counts, and worst FIFO-matched round-trip losses (raw
/// quote units).
struct SymRow {
    sym: String,
    ridge: Vec<f64>,
    huber: Vec<f64>,
    cap_ridge: Vec<f64>,
    cap_huber: Vec<f64>,
    fills_ridge: usize,
    fills_huber: usize,
    rt_ridge: f64,
    rt_huber: f64,
}

/// PROJECT GATE supplement (plan II.2.9 step 2, Stage G): Huber-vs-Ridge
/// drawdown gate on the FULL PROD archive. Per symbol: the shared
/// extraction/labeling/purged-walk-forward pass now fits BOTH model sets
/// ([`extract_and_fit`]); the SAME α2-prod quoter runs once per model set
/// (identical geometry, fees, slicing and pooling as
/// [`gate_ridge_oos_after_fees`]) plus the flat baseline for the bootstrap.
/// Reported per model, per symbol AND pooled: Sharpe (per-second,
/// annualized — existing convention), max drawdown on cumulative per-second
/// equity ([`max_drawdown`]), Profit Factor ([`profit_factor`]), VaR₉₉ /
/// CVaR₉₉ ([`var_cvar99`]), worst FIFO-matched single-trade loss
/// ([`fifo_worst_round_trip_loss`]), and block-bootstrap p(model ≤
/// baseline) with the control gate's seed (0xD7E, block 60, 2000 iters).
///
/// The **DD GATE verdict is PRINTED, never asserted**: PASS iff
/// maxDD(huber) ≤ maxDD(ridge) on the POOLED series. Mechanical asserts
/// only: fold-fit determinism (inside [`extract_and_fit`]), pooled lengths
/// equal, fills > 10 per model — plus the CONTROL CHECK, now an
/// ENV-PINNED re-measure-and-print control (REWORK CAMPAIGN CONTRACT):
/// the Ridge α2 pooled Sharpe/fills are pinned to `DTE_CONTROL_JSON`
/// (`{"fills":3732,"sharpe":-33.338}` here — the `sharpe` key, main-gate
/// pooling; measured 2026-12-12 on frozen_v07 with the H5-fixed harness —
/// every earlier control was measured on a defective stack or harness;
/// re-pin per campaign), with a
/// loud measure-and-print notice when the env var is absent.
///
/// ```sh
/// DTE_ARCHIVE_DIR="C:/Users/Pashtet/Desktop/dte-htf/data/frozen_v07" \
///   DTE_CONTROL_JSON='{"fills":3732,"sharpe":-33.338,"sharpe_trunc":-35.046}' \
///   cargo test --release -j 2 --test gate_ridge_oos -- --ignored gate_huber_vs_ridge
/// ```
/// (run from the workspace root; NEVER `data/live` — a recorder is
/// writing to it).
#[test]
#[ignore = "Huber-vs-Ridge DD gate — needs real archive: DTE_ARCHIVE_DIR=<frozen_v07 abs path>"]
fn gate_huber_vs_ridge() {
    let t0 = std::time::Instant::now();
    let root = std::path::PathBuf::from(
        std::env::var("DTE_ARCHIVE_DIR").unwrap_or_else(|_| "data/frozen_v07".into()),
    );
    let horizon_ms = 250;
    let wf = WfConfig {
        train_rows: 60_000,
        test_rows: 10_000,
        embargo_ms: 500,
        label_horizon_ms: horizon_ms,
    };
    let sim_cfg = SimConfig::default();

    // Pooled (portfolio) per-second OOS series; per-symbol truncation to
    // the shortest compared series keeps pooled columns aligned — identical
    // to the control gate's pooling.
    let mut pooled_ridge: Vec<f64> = Vec::new();
    let mut pooled_huber: Vec<f64> = Vec::new();
    let mut pooled_base: Vec<f64> = Vec::new();
    // REWORK WS2: pooled position-neutral CAPTURE series (primary metric).
    let mut pooled_cap_ridge: Vec<f64> = Vec::new();
    let mut pooled_cap_huber: Vec<f64> = Vec::new();
    let (mut fills_ridge, mut fills_huber) = (0usize, 0usize);
    // Per-symbol table rows ([`SymRow`]; series already truncated to this
    // symbol's shortest compared length).
    let mut sym_rows: Vec<SymRow> = Vec::new();

    for (sym_dir, tick_raw) in SYMBOLS {
        println!("=== {sym_dir} ===");
        let files = sym_files(&root, sym_dir);
        let (ridge_specs, huber_specs, _n_labeled, n_rows, _events, mid_rows) =
            extract_and_fit(&files, tick_raw, horizon_ms, wf, t0);
        let windows_r: Vec<(i64, i64)> = ridge_specs.iter().map(|(s, e, _)| (*s, *e)).collect();
        let windows_h: Vec<(i64, i64)> = huber_specs.iter().map(|(s, e, _)| (*s, *e)).collect();
        // Mechanical: both model sets must share the exact fold windows.
        assert_eq!(windows_r, windows_h, "ridge/huber fold windows diverged");
        let windows = active_windows(&windows_r, &mid_rows);
        println!(
            "  folds: {} ({} rows/fold), t={:?}",
            ridge_specs.len(),
            wf.test_rows,
            t0.elapsed()
        );
        let offset_ms = cal_offset_ms(&files);
        println!("  time-domain offset: {offset_ms} ms (exchange → sim/local)");

        let mk = |specs: &[(i64, i64, RidgeModel)]| {
            SignalQuoter::new(
                QuoterCfg::prod(2.0),
                sym_fcfg(tick_raw),
                specs
                    .iter()
                    .map(|(s, e, m)| (s + offset_ms, e + offset_ms, m.clone()))
                    .collect(),
            )
        };
        let run_with = |specs: &[(i64, i64, RidgeModel)]| -> (dte_backtester::SimReport, std::sync::Arc<Tele>) {
            let mut s = mk(specs);
            let report = dte_backtester::run_archive(&files, &mut s, &sim_cfg).expect("sim runs");
            let tele = s.tele.clone();
            (report, tele)
        };

        let (rep_ridge, tele_ridge) = run_with(&ridge_specs);
        assert_h5_feed_parity(&tele_ridge, n_rows, &format!("{sym_dir} ridge"));
        println!(
            "  ridge α2: fills={}, fees={}, t={:?}",
            rep_ridge.fills.len(),
            rep_ridge.fees_total_raw,
            t0.elapsed()
        );
        let (rep_huber, tele_huber) = run_with(&huber_specs);
        assert_h5_feed_parity(&tele_huber, n_rows, &format!("{sym_dir} huber"));
        println!(
            "  huber α2: fills={}, fees={}, t={:?}",
            rep_huber.fills.len(),
            rep_huber.fees_total_raw,
            t0.elapsed()
        );
        let rep_base = run_with_flat(&files, &sim_cfg);
        assert_eq!(rep_base.fills.len(), 0, "baseline must not fill");

        // --- per-second series inside OOS windows (same slicing as the
        // control gate) ---
        let series_ridge = per_second_pnl(&rep_ridge, &windows);
        let series_huber = per_second_pnl(&rep_huber, &windows);
        let series_base = per_second_pnl(&rep_base, &windows);
        // REWORK WS2: position-neutral CAPTURE series (primary metric).
        let (cap_ridge, miss_r, pairs_r) =
            capture_series(&rep_ridge, &windows, &mid_rows, offset_ms);
        let (cap_huber, miss_h, pairs_h) =
            capture_series(&rep_huber, &windows, &mid_rows, offset_ms);

        // Per-symbol alignment: truncate to the shortest of the compared
        // series before pooling (control-gate convention).
        let n = series_ridge
            .len()
            .min(series_huber.len())
            .min(series_base.len());
        assert!(n > 0, "{sym_dir}: empty per-second series");
        assert_eq!(cap_ridge.len(), series_ridge.len(), "capture/raw alignment");
        assert_eq!(cap_huber.len(), series_huber.len(), "capture/raw alignment");

        // Worst realized round trip per model (this symbol's fills only —
        // one sim = one symbol lifecycle).
        let rt_ridge = fifo_worst_round_trip_loss(&rep_ridge.fills);
        let rt_huber = fifo_worst_round_trip_loss(&rep_huber.fills);

        println!(
            "  capture mid coverage: ridge {}/{} pairs, huber {}/{} pairs",
            pairs_r - miss_r,
            pairs_r,
            pairs_h - miss_h,
            pairs_h,
        );

        pooled_ridge.extend_from_slice(&series_ridge[..n]);
        pooled_huber.extend_from_slice(&series_huber[..n]);
        pooled_base.extend_from_slice(&series_base[..n]);
        pooled_cap_ridge.extend_from_slice(&cap_ridge[..n]);
        pooled_cap_huber.extend_from_slice(&cap_huber[..n]);
        fills_ridge += rep_ridge.fills.len();
        fills_huber += rep_huber.fills.len();
        sym_rows.push(SymRow {
            sym: sym_dir.to_string(),
            ridge: series_ridge[..n].to_vec(),
            huber: series_huber[..n].to_vec(),
            cap_ridge: cap_ridge[..n].to_vec(),
            cap_huber: cap_huber[..n].to_vec(),
            fills_ridge: rep_ridge.fills.len(),
            fills_huber: rep_huber.fills.len(),
            rt_ridge,
            rt_huber,
        });
    }

    // --- pooled (3-symbol portfolio) statistics ---
    let s_ridge = sharpe(&pooled_ridge); // control-check pinned below
                                         // REWORK WS2 primary metrics: capture Sharpe per model, pooled.
    let cs_ridge = sharpe(&pooled_cap_ridge);
    let cs_huber = sharpe(&pooled_cap_huber);
    let dd_ridge = max_drawdown(&pooled_ridge);
    let dd_huber = max_drawdown(&pooled_huber);
    let cdd_ridge = max_drawdown(&pooled_cap_ridge);
    let cdd_huber = max_drawdown(&pooled_cap_huber);
    let pf_ridge = profit_factor(&pooled_ridge);
    let pf_huber = profit_factor(&pooled_huber);
    let (_, cvar_ridge) = var_cvar99(&pooled_ridge);
    let (_, cvar_huber) = var_cvar99(&pooled_huber);
    let rt_ridge_pooled = sym_rows
        .iter()
        .map(|r| r.rt_ridge)
        .fold(f64::INFINITY, f64::min);
    let rt_huber_pooled = sym_rows
        .iter()
        .map(|r| r.rt_huber)
        .fold(f64::INFINITY, f64::min);
    let p_huber = block_bootstrap_pvalue(&pooled_huber, &pooled_base, 60, 2000, 0xD7E);
    let p_ridge = block_bootstrap_pvalue(&pooled_ridge, &pooled_base, 60, 2000, 0xD7E);

    // Comparison table: per symbol AND pooled, raw-quote money converted
    // to USDT (÷ 1e10). PF prints "inf" when a model has no losing second.
    // REWORK WS2: every row carries the position-neutral CAPTURE Sharpe +
    // capture maxDD next to the raw Sharpe (the primary metric — capture ≪
    // raw ⇒ the raw number was riding the trend).
    let header = |title: &str| {
        println!("{title}");
        println!(
            "{:<15} {:>8} {:>9} {:>12} {:>10} {:>8} {:>12} {:>14} {:>10} {:>7}",
            "model",
            "sharpe",
            "capSR",
            "capDD(USDT)",
            "maxDD(USDT)",
            "PF",
            "CVaR99(USDT)",
            "worstRT(raw)",
            "worstRT",
            "fills"
        );
    };
    let row = |name: &str, series: &[f64], cap: &[f64], fills: usize, worst_rt: f64| {
        let (_, c99) = var_cvar99(series);
        println!(
            "{:<15} {:>8.3} {:>9.3} {:>12.4} {:>10.4} {:>8.2} {:>12.4} {:>14.3e} {:>10.4} {:>7}",
            name,
            sharpe(series),
            sharpe(cap),
            max_drawdown(cap) / RAW_QUOTE_PER_USDT,
            max_drawdown(series) / RAW_QUOTE_PER_USDT,
            profit_factor(series),
            c99 / RAW_QUOTE_PER_USDT,
            worst_rt,
            worst_rt / RAW_QUOTE_PER_USDT,
            fills,
        );
    };

    println!("=== HUBER vs RIDGE (α2 prod, after fees, per symbol) ===");
    for r in &sym_rows {
        header(&format!(
            "--- {} (per-second OOS series, truncated) ---",
            r.sym
        ));
        row(
            &format!("{} ridge", r.sym),
            &r.ridge,
            &r.cap_ridge,
            r.fills_ridge,
            r.rt_ridge,
        );
        row(
            &format!("{} huber", r.sym),
            &r.huber,
            &r.cap_huber,
            r.fills_huber,
            r.rt_huber,
        );
    }
    println!("=== HUBER vs RIDGE (α2 prod, after fees, POOLED 3 symbols) ===");
    header("--- pooled (portfolio, truncate-to-shortest pooling) ---");
    row(
        "ridge (control)",
        &pooled_ridge,
        &pooled_cap_ridge,
        fills_ridge,
        rt_ridge_pooled,
    );
    row(
        "huber (stage G)",
        &pooled_huber,
        &pooled_cap_huber,
        fills_huber,
        rt_huber_pooled,
    );
    // REWORK WS2 primary readout (printed): trend-drift share of the raw
    // numbers, per model — capture ≪ raw ⇒ the run was riding the trend.
    println!(
        "CAPTURE (primary): ridge raw {s_ridge:.3} vs capture {cs_ridge:.3} (cap maxDD {:.4}$); huber raw {:.3} vs capture {cs_huber:.3} (cap maxDD {:.4}$)",
        cdd_ridge / RAW_QUOTE_PER_USDT,
        sharpe(&pooled_huber),
        cdd_huber / RAW_QUOTE_PER_USDT,
    );
    println!(
        "bootstrap p(huber ≤ base) = {p_huber:.4}   (ridge reference: {p_ridge:.4}; block 60, 2000 iters, seed 0xD7E)"
    );

    // DD GATE verdict — PRINTED, never asserted (plan II.2.9 step 2).
    let pass = dd_huber <= dd_ridge;
    println!(
        "DD GATE (II.2.9 step 2): {} — maxDD(huber) {:.4} vs maxDD(ridge) {:.4} USDT (pooled per-second equity, cum-PnL peak-to-trough)",
        if pass { "PASS" } else { "FAIL" },
        dd_huber / RAW_QUOTE_PER_USDT,
        dd_ridge / RAW_QUOTE_PER_USDT,
    );
    if s_ridge < 0.0 {
        // The DD rule compares two risk profiles of ONE strategy; with the
        // control itself losing after fees it decides nothing economic.
        println!(
            "NOTE: the ridge control is NEGATIVE after fees (pooled Sharpe {s_ridge:.3}) — this mechanical DD comparison carries no economic weight: neither model has an edge to insure"
        );
    }
    if !pass && (pf_huber > pf_ridge || cvar_huber > cvar_ridge) {
        // Review asked to surface this explicitly: DD gate failed but the
        // robust fit shows a better loss shape → candidate for reiteration.
        println!(
            "candidate-for-reiteration note: Huber fails the DD gate but shows better {} — PF {:.3} vs {:.3} (higher better), CVaR99 {:.4} vs {:.4} USDT (less negative better)",
            if pf_huber > pf_ridge && cvar_huber > cvar_ridge {
                "PF AND CVaR99"
            } else if pf_huber > pf_ridge {
                "PF"
            } else {
                "CVaR99"
            },
            pf_huber,
            pf_ridge,
            cvar_huber / RAW_QUOTE_PER_USDT,
            cvar_ridge / RAW_QUOTE_PER_USDT,
        );
    }
    println!("total gate runtime: {:?}", t0.elapsed());

    // Mechanical asserts only (the DD verdict is reported above).
    assert_eq!(
        pooled_ridge.len(),
        pooled_huber.len(),
        "pooled ridge/huber lengths must match"
    );
    assert_eq!(
        pooled_ridge.len(),
        pooled_base.len(),
        "pooled ridge/baseline lengths must match"
    );
    assert!(fills_ridge > 10, "ridge quoting never engaged");
    assert!(fills_huber > 10, "huber quoting never engaged");
    // CONTROL CHECK (REWORK CAMPAIGN CONTRACT — env-pinned): the Ridge
    // α2 path must reproduce the CURRENT-campaign control numbers
    // (DTE_CONTROL_JSON keys fills/sharpe under the main-gate pooling; the
    // H5-fixed harness measures 3732 / −33.338 on frozen_v07 — see the file
    // header). Absent env → loud
    // measure-and-print notice, no pin.
    let pin = control_pin();
    pin.assert_fills(fills_ridge, "gate_huber_vs_ridge ridge");
    pin.assert_sharpe(s_ridge, "gate_huber_vs_ridge ridge");
}

// --- Stage D (plan II.5, P6): P(Fill) dataset + calibration gate ---------

/// Stage D (P6) per-order outcome classes (plan taxonomy). Classes 0–2 are
/// the modeled dataset; `Rejected` / `StillResting` have no observable
/// terminal outcome under the pinned config and are counted, never modeled.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum P6Class {
    /// ≥ 1 fill record exists for the order (partial fills included — the
    /// calibration question is "did the order get ANY fill").
    Filled,
    /// Cancelled while resting, never touched by a trade.
    CancelBeforeTouch,
    /// Cancelled while resting after ≥ 1 qualifying touch — the
    /// executor-quality metric (a touched order SHOULD have filled).
    CancelAfterTouch,
    /// Place action never materialized into a resting order (post-only
    /// cross / rate limit at materialization). Excluded, counted.
    Rejected,
    /// Still resting when the archive ended — no terminal outcome
    /// observable. Excluded, counted.
    StillResting,
}

const P6_N_CLASSES: usize = 5;

/// Resolve one placement's outcome class. FILLED wins over everything
/// (fills joined by order id — `SimReport::fills` carries the sim-assigned
/// id, and the predicted ids of [`SignalQuoter::log_placement`] match it
/// by construction: ids are consumed per PlaceLimit in action order).
fn p6_class(rec: &PlaceLog, filled: &HashSet<u64>) -> P6Class {
    if !rec.ever_resting {
        P6Class::Rejected
    } else if filled.contains(&rec.order_id) {
        P6Class::Filled
    } else if rec.gone {
        if rec.was_touched {
            P6Class::CancelAfterTouch
        } else {
            P6Class::CancelBeforeTouch
        }
    } else {
        P6Class::StillResting
    }
}

/// Class histogram of one symbol's placement log.
fn classify_places(
    log: &[PlaceLog],
    fills: &[dte_backtester::FillRecord],
) -> [usize; P6_N_CLASSES] {
    let filled_ids: HashSet<u64> = fills.iter().map(|f| f.order_id).collect();
    let mut counts = [0usize; P6_N_CLASSES];
    for rec in log {
        counts[p6_class(rec, &filled_ids) as usize] += 1;
    }
    counts
}

/// 1-D Newton solve for the Platt intercept correction `c`: minimizes the
/// UNWEIGHTED binary cross-entropy over the train-calibration records with
/// the feature weights FROZEN — the linear part `zᵢ` (model score minus
/// its fitted intercept) is fixed and only the scalar log-odds shift `c`
/// varies: `g(c) = Σᵢ (σ(zᵢ+c) − yᵢ)`, `h(c) = Σᵢ σ(zᵢ+c)(1−σ(zᵢ+c))`,
/// iterate `c ← c − g/h` until `|g| < P6_NEWTON_G_TOL` or
/// [`P6_NEWTON_MAX_ITER`] iterations (the BCE is strictly concave in `c`
/// for two-class data, so the iteration converges monotonically).
/// **Guarded step (documented):** `h` is non-negative and vanishes only
/// when EVERY σ(zᵢ+c) saturates simultaneously (single-class calib data,
/// or `c` already far beyond the data — no finite `c` improves the fit
/// there); the denominator is floored at [`P6_NEWTON_H_GUARD`] (the
/// `lin.rs` `PIVOT_EPS` philosophy) so the iteration stays total and
/// deterministic instead of dividing by zero. Deterministic throughout:
/// fixed start `c = 0`, fixed record order, no RNG.
fn platt_intercept_newton(z: &[f64], y01: &[f64]) -> f64 {
    assert_eq!(z.len(), y01.len(), "z/label length mismatch");
    let mut c = 0.0_f64;
    for _ in 0..P6_NEWTON_MAX_ITER {
        let mut g = 0.0_f64;
        let mut h = 0.0_f64;
        for (i, &zi) in z.iter().enumerate() {
            let p = sigmoid(zi + c);
            g += p - y01[i];
            h += p * (1.0 - p);
        }
        if g.abs() < P6_NEWTON_G_TOL {
            break;
        }
        c -= g / h.max(P6_NEWTON_H_GUARD);
    }
    c
}

/// ASCII reliability diagram from [`reliability_bins`] (equal-width bins):
/// one line per NON-EMPTY bin — mean-predicted vs observed-frequency bars
/// on a shared 40-char scale, the honest calibration picture (empty bins
/// are 0/0 noise, not "perfectly calibrated at 0").
fn ascii_reliability(name: &str, bins: &[ReliabilityBin]) {
    println!("  reliability diagram ({name}):");
    println!(
        "    {:>9} {:>7} {:>8} {:>8}  predicted|observed (40-char scale)",
        "bin", "n", "mean_p", "freq_y"
    );
    for (b, bin) in bins.iter().enumerate() {
        if bin.count == 0 {
            continue;
        }
        let bar = |v: f64| "█".repeat((v * 40.0).round() as usize);
        println!(
            "    {:.1}-{:.1} {:>7} {:>8.4} {:>8.4}  {:<40}|{}",
            b as f64 / bins.len() as f64,
            (b + 1) as f64 / bins.len() as f64,
            bin.count,
            bin.mean_p,
            bin.freq_y,
            bar(bin.mean_p),
            bar(bin.freq_y),
        );
    }
}

/// One symbol's P6 dataset slice.
struct SymP6 {
    sym: String,
    counts: [usize; P6_N_CLASSES],
    fill_records: usize,
    /// Modeled records (classes FILLED + CANCEL_BEFORE_TOUCH):
    /// `(is_train, feature row [6], label 0/1, distance_ticks, decision
    /// ts_ms)` — the ts carries the train-side 75/25 time split
    /// (train-fit / train-calib). `is_train` = placement fell in the
    /// EARLIER half of this symbol's purged-WF fold windows (fold
    /// boundaries reused as the OOS split).
    records: Vec<(bool, [f64; 6], u8, f64, i64)>,
}

/// STAGE D — P(Fill) dataset + calibration gate (plan II.5, gate P6).
///
/// Runs the pinned production α2 quoter over all 3 symbols (one shared
/// extraction per symbol via [`extract_and_fit`], exactly ONE simulator
/// pass per symbol) and logs EVERY post-only placement at decision time
/// (place-time features in [`PlaceLog`]: distance-to-touch, q_ahead proxy
/// with the `sim.rs::materialize_place` semantics, order size, spread,
/// trade rate, 250 ms queue-depletion rate). Per-order outcomes form the
/// 3-class taxonomy — FILLED / CANCEL_BEFORE_TOUCH / CANCEL_AFTER_TOUCH
/// (touch = any trade at ≤ P for bids / ≥ P for asks observed while the
/// order rests; FILLED resolved by the `SimReport::fills` order-id join;
/// class-3 CANCEL_AFTER_TOUCH records are EXCLUDED from training and
/// their share is reported as the executor-quality metric).
///
/// Calibration: time-based OOS split aligned with the purged-WF fold
/// windows (records in the EARLIER half of each symbol's fold windows
/// train the model; records in the LATER half are the OOS test set —
/// train-earlier/test-later with the fold boundaries as split keys).
/// [`RidgeModel::fit_logistic_weighted`] with BALANCED class weights
/// (`w_pos = N/(2·n_pos)`, `w_neg = N/(2·n_neg)` — Σw = N exactly, so λ
/// keeps its unweighted scale meaning), λ=1e-2 (see
/// [`P6_LOGISTIC_LAMBDA`]: the offset-0 dataset has constant features and
/// NEEDS a positive λ), 50 iterations. OOS probabilities =
/// `sigmoid(score)`; metrics vs the exp-decay baseline
/// `p_fill(distance_ticks, k=0.5)` (authoritative `dte-pricing` §P4
/// implementation via dev-dependency) evaluated on the SAME OOS records.
///
/// Recalibration iteration (the standard second half of the balanced-
/// training procedure, NOT metric tuning): the train-side records are
/// split BY TIME — the first 75% (train-fit) fit the same weighted
/// logistic (balanced weights recomputed on train-fit, same λ/iters/tol),
/// the last 25% (train-calib) recalibrate ONLY the intercept: feature
/// weights FROZEN, linear part `z = score − fitted intercept`, and a 1-D
/// Newton on the UNWEIGHTED BCE ([`platt_intercept_newton`]) finds the
/// log-odds correction Δc (expected ≈ −ln(w_pos/w_neg) ≈ −2.4 — exactly
/// the balanced-prior shift diagnosed in the stage-D report). OOS test
/// records are UNTOUCHED by both steps; every train-side record still
/// precedes its symbol's OOS windows, so fit < calib < test in time.
/// Final recalibrated probability = `sigmoid(z + Δc)`. The verdict keys on
/// ECE(recalibrated); the un-recalibrated logistic and exp-decay baseline
/// columns stay for comparison.
///
/// The **P6 verdict is PRINTED, never asserted** (ECE(recalibrated) < 0.05 —
/// same rule as the PBO sweep: an honest FAIL is a finding, not a broken
/// pipeline). Mechanical asserts only: all three terminal classes present,
/// non-empty train-fit / train-calib / OOS split with both classes in
/// each, refit determinism (bit-identical model, Δc AND probabilities),
/// and the CONTROL CHECK — pooled α2 fill records must equal the
/// CURRENT-campaign env pin (DTE_CONTROL_JSON key `fills` = 3732 on the
/// H5-fixed harness; the blind harness measured 581 / 597, the pre-fix
/// stack 285), proving the P6 instrumentation left quoting behavior
/// bit-identical.
/// Absent env → loud measure-and-print notice, no pin.
///
/// ```sh
/// DTE_ARCHIVE_DIR="C:/Users/Pashtet/Desktop/dte-htf/data/frozen_v07" \
///   DTE_CONTROL_JSON='{"fills":3732,"sharpe":-33.338,"sharpe_trunc":-35.046}' \
///   cargo test --release -j 2 --test gate_ridge_oos -- --ignored gate_pfill_calibration --nocapture
/// ```
/// (run from the workspace root; NEVER `data/live` — a recorder is
/// writing to it).
#[test]
#[ignore = "P(Fill) calibration gate (P6) — needs real archive: DTE_ARCHIVE_DIR=<frozen_v07 abs path>"]
fn gate_pfill_calibration() {
    let t0 = std::time::Instant::now();
    let root = std::path::PathBuf::from(
        std::env::var("DTE_ARCHIVE_DIR").unwrap_or_else(|_| "data/frozen_v07".into()),
    );
    let horizon_ms = 250;
    let wf = WfConfig {
        train_rows: 60_000,
        test_rows: 10_000,
        embargo_ms: 500,
        label_horizon_ms: horizon_ms,
    };
    let sim_cfg = SimConfig::default();

    let mut syms: Vec<SymP6> = Vec::new();
    let mut total_placements = 0usize;
    let mut total_fill_records = 0usize;

    for (sym_dir, tick_raw) in SYMBOLS {
        println!("=== {sym_dir} ===");
        let files = sym_files(&root, sym_dir);
        // ONE shared extraction per symbol (the committed Ridge fold set —
        // the prod α2 quoter path); ONE α2 sim pass per symbol (stage-D
        // runtime rule: extraction dominates, the sim is the only
        // per-test cost on top of it).
        let (fold_specs, _huber_specs, _n_labeled, n_rows, _events, _mid_rows) =
            extract_and_fit(&files, tick_raw, horizon_ms, wf, t0);
        let offset_ms = cal_offset_ms(&files);
        let mut strat = SignalQuoter::new(
            QuoterCfg::prod(2.0),
            sym_fcfg(tick_raw),
            fold_specs
                .iter()
                .map(|(s, e, m)| (s + offset_ms, e + offset_ms, m.clone()))
                .collect(),
        );
        let report = dte_backtester::run_archive(&files, &mut strat, &sim_cfg).expect("sim runs");
        let tele = strat.tele.clone();
        assert_h5_feed_parity(&tele, n_rows, &format!("{sym_dir} gate_pfill_calibration"));
        let log: Vec<PlaceLog> = tele.places_log.lock().expect("places log readable").clone();
        assert!(
            log.iter().all(|r| r.fold_idx != usize::MAX),
            "{sym_dir}: placement outside any fold window (bookkeeping bug)"
        );

        let counts = classify_places(&log, &report.fills);
        total_placements += log.len();
        total_fill_records += report.fills.len();

        // OOS split: fold boundaries are the split keys. Records in folds
        // [0, n_folds/2) → train; [n_folds/2, n_folds) → test. Modeled
        // records only (FILLED = 1, CANCEL_BEFORE_TOUCH = 0;
        // CANCEL_AFTER_TOUCH excluded per the plan taxonomy).
        let n_folds = fold_specs.len();
        let split_fold = n_folds / 2;
        let filled_ids: HashSet<u64> = report.fills.iter().map(|f| f.order_id).collect();
        let mut records = Vec::new();
        for r in &log {
            match p6_class(r, &filled_ids) {
                P6Class::Filled => {
                    records.push((
                        r.fold_idx < split_fold,
                        r.features(),
                        1,
                        r.distance_ticks,
                        r.ts_ms,
                    ));
                }
                P6Class::CancelBeforeTouch => {
                    records.push((
                        r.fold_idx < split_fold,
                        r.features(),
                        0,
                        r.distance_ticks,
                        r.ts_ms,
                    ));
                }
                _ => {}
            }
        }
        let cancels = counts[P6Class::CancelBeforeTouch as usize]
            + counts[P6Class::CancelAfterTouch as usize];
        println!(
            "  placements={} filled={} cancel_before_touch={} cancel_after_touch={} rejected={} still_resting={} fill_records={}",
            log.len(),
            counts[P6Class::Filled as usize],
            counts[P6Class::CancelBeforeTouch as usize],
            counts[P6Class::CancelAfterTouch as usize],
            counts[P6Class::Rejected as usize],
            counts[P6Class::StillResting as usize],
            report.fills.len(),
        );
        println!(
            "  class-3 (cancel-after-touch) share: {:.3} of cancellations, {:.3} of all placements (executor-quality metric)",
            counts[P6Class::CancelAfterTouch as usize] as f64 / cancels.max(1) as f64,
            counts[P6Class::CancelAfterTouch as usize] as f64 / log.len().max(1) as f64,
        );
        println!(
            "  fold windows: {n_folds}, split at fold {split_fold} (earlier→train, later→test)"
        );
        println!("  t={:?}", t0.elapsed());
        syms.push(SymP6 {
            sym: sym_dir.to_string(),
            counts,
            fill_records: report.fills.len(),
            records,
        });
    }

    // --- pooled (3-symbol) dataset ---
    let mut train_recs: Vec<([f64; 6], u8, f64, i64)> = Vec::new();
    let mut test_recs: Vec<([f64; 6], u8, f64)> = Vec::new();
    let mut pooled_counts = [0usize; P6_N_CLASSES];
    for s in &syms {
        for (ci, c) in s.counts.iter().enumerate() {
            pooled_counts[ci] += c;
        }
        for &(is_train, feats, label, dist, ts) in &s.records {
            if is_train {
                train_recs.push((feats, label, dist, ts));
            } else {
                test_recs.push((feats, label, dist));
            }
        }
    }
    // Recalibration discipline: the train-side records are split BY TIME —
    // stable sort on the decision ts (ties keep pool order → deterministic);
    // first 75% train-fit the weighted logistic, last 25% train-calib the
    // intercept only. Every train-side record still precedes its symbol's
    // OOS test windows, so fit < calib < test in time on each symbol.
    train_recs.sort_by(|a, b| a.3.cmp(&b.3));
    let fit_n = train_recs.len() * P6_TRAIN_FIT_SHARE.0 / P6_TRAIN_FIT_SHARE.1;
    let (train_fit, train_calib) = train_recs.split_at(fit_n);
    let n_train = train_fit.len();
    let n_calib = train_calib.len();
    let mut train_x: Vec<f64> = Vec::with_capacity(n_train * 6);
    let mut train_y01: Vec<f64> = Vec::with_capacity(n_train);
    for &(feats, label, _, _) in train_fit {
        train_x.extend_from_slice(&feats);
        train_y01.push(f64::from(label));
    }
    let n_test = test_recs.len();
    let n_pos_train = train_y01.iter().filter(|&&v| v == 1.0).count();
    let n_neg_train = n_train - n_pos_train;
    let n_pos_calib = train_calib.iter().filter(|(_, y, _, _)| *y == 1).count();
    let n_pos_test = test_recs.iter().filter(|(_, y, _)| *y == 1).count();
    let pos_rate_train = n_pos_train as f64 / n_train.max(1) as f64;
    let pos_rate_calib = n_pos_calib as f64 / n_calib.max(1) as f64;
    let base_rate = n_pos_test as f64 / n_test.max(1) as f64;

    // Balanced class weights on the TRAIN-FIT frequencies (Σw = N exactly).
    let w_pos = n_train as f64 / (2.0 * n_pos_train.max(1) as f64);
    let w_neg = n_train as f64 / (2.0 * n_neg_train.max(1) as f64);
    let train_w: Vec<f64> = train_y01
        .iter()
        .map(|&y| if y == 1.0 { w_pos } else { w_neg })
        .collect();

    let model = RidgeModel::fit_logistic_weighted(
        &train_x,
        &train_y01,
        &train_w,
        n_train,
        6,
        P6_LOGISTIC_LAMBDA,
        P6_LOGISTIC_MAX_ITER,
        P6_LOGISTIC_TOL,
    );

    // Platt intercept recalibration on train-calib: weights FROZEN, the
    // linear part z strips the fitted intercept, and the 1-D unweighted
    // BCE Newton finds the scalar log-odds correction Δc.
    let z_calib: Vec<f64> = train_calib
        .iter()
        .map(|&(feats, _, _, _)| model.predict(&feats) - model.intercept)
        .collect();
    let y_calib: Vec<f64> = train_calib
        .iter()
        .map(|&(_, y, _, _)| f64::from(y))
        .collect();
    let c_corr = platt_intercept_newton(&z_calib, &y_calib);

    // OOS probabilities + baseline, evaluated on the SAME records — the
    // test set is untouched by both steps (train-fit and train-calib).
    let mut p_log: Vec<f64> = Vec::with_capacity(n_test);
    let mut p_recal: Vec<f64> = Vec::with_capacity(n_test);
    let mut p_base: Vec<f64> = Vec::with_capacity(n_test);
    let mut y_test: Vec<u8> = Vec::with_capacity(n_test);
    for &(feats, label, dist) in &test_recs {
        let score = model.predict(&feats);
        p_log.push(sigmoid(score));
        p_recal.push(sigmoid(score - model.intercept + c_corr));
        p_base.push(p_fill(dist, P6_BASELINE_K));
        y_test.push(label);
    }

    // Mechanical determinism probe: refit → bit-identical model, Δc AND
    // OOS probabilities (no RNG anywhere in either fit path).
    let model_refit = RidgeModel::fit_logistic_weighted(
        &train_x,
        &train_y01,
        &train_w,
        n_train,
        6,
        P6_LOGISTIC_LAMBDA,
        P6_LOGISTIC_MAX_ITER,
        P6_LOGISTIC_TOL,
    );
    assert_eq!(
        model, model_refit,
        "determinism probe: logistic refit must be bit-identical"
    );
    let z_calib2: Vec<f64> = train_calib
        .iter()
        .map(|&(feats, _, _, _)| model_refit.predict(&feats) - model_refit.intercept)
        .collect();
    let c_corr2 = platt_intercept_newton(&z_calib2, &y_calib);
    assert_eq!(
        c_corr.to_bits(),
        c_corr2.to_bits(),
        "determinism probe: recalibration must be bit-identical"
    );
    for (i, &(feats, _, _)) in test_recs.iter().enumerate() {
        let score2 = model_refit.predict(&feats);
        let p_log2 = sigmoid(score2);
        assert_eq!(
            p_log[i].to_bits(),
            p_log2.to_bits(),
            "determinism probe: OOS probability {i} changed on refit"
        );
        let p_recal2 = sigmoid(score2 - model_refit.intercept + c_corr2);
        assert_eq!(
            p_recal[i].to_bits(),
            p_recal2.to_bits(),
            "determinism probe: recalibrated OOS probability {i} changed on refit"
        );
    }

    // --- metric table (recalibrated logistic vs raw logistic vs baseline) ---
    let metric_row = |name: &str, p: &[f64]| -> (String, f64, f64) {
        let (prec05, rec05) = precision_recall_at(p, &y_test, 0.5);
        let (precb, recb) = precision_recall_at(p, &y_test, base_rate);
        let row = format!(
            "{:<22} {:>8.4} {:>9.4} {:>9.4} {:>6.3} {:>7.3} {:>7.3} {:>7.3} {:>7.3}",
            name,
            brier_score(p, &y_test),
            log_loss(p, &y_test),
            ece(p, &y_test, 10),
            roc_auc(p, &y_test),
            prec05,
            rec05,
            precb,
            recb,
        );
        (row, ece(p, &y_test, 10), roc_auc(p, &y_test))
    };
    println!("=== P(Fill) CALIBRATION GATE (P6) — pooled 3 symbols, prod α2 ===");
    println!("archive: {total_placements} placements logged, {total_fill_records} fill records");
    println!(
        "class counts (pooled): filled={} cancel_before_touch={} cancel_after_touch={} | excluded: rejected={} still_resting={}",
        pooled_counts[P6Class::Filled as usize],
        pooled_counts[P6Class::CancelBeforeTouch as usize],
        pooled_counts[P6Class::CancelAfterTouch as usize],
        pooled_counts[P6Class::Rejected as usize],
        pooled_counts[P6Class::StillResting as usize],
    );
    let cancels_pooled = pooled_counts[P6Class::CancelBeforeTouch as usize]
        + pooled_counts[P6Class::CancelAfterTouch as usize];
    println!(
        "class-3 share (pooled): {:.3} of cancellations, {:.3} of all placements",
        pooled_counts[P6Class::CancelAfterTouch as usize] as f64 / cancels_pooled.max(1) as f64,
        pooled_counts[P6Class::CancelAfterTouch as usize] as f64 / total_placements.max(1) as f64,
    );
    println!(
        "modeled dataset: {} records — train-fit {} (pos rate {:.4}), train-calib {} (pos rate {:.4}), test {} (base rate {:.4})",
        n_train + n_calib + n_test,
        n_train,
        pos_rate_train,
        n_calib,
        pos_rate_calib,
        n_test,
        base_rate
    );
    println!(
        "OOS split: earlier half of each symbol's purged-WF fold windows → train-side, later half → test (fold boundaries reused, purge respected by construction); train-side split BY TIME: first {}/{} → train-fit, last {} → train-calib",
        P6_TRAIN_FIT_SHARE.0,
        P6_TRAIN_FIT_SHARE.1,
        n_calib,
    );
    println!(
        "logistic: fit_logistic_weighted on train-fit, balanced weights w_pos={w_pos:.3} w_neg={w_neg:.3}, λ={P6_LOGISTIC_LAMBDA}, {P6_LOGISTIC_MAX_ITER} iters, tol {P6_LOGISTIC_TOL:e}"
    );
    println!(
        "recalibration: Platt intercept refit on train-calib (weights FROZEN, UNWEIGHTED BCE, 1-D Newton g/h, tol {P6_NEWTON_G_TOL:e}, {} iters) — Δc = {c_corr:+.4} log-odds (expected ≈ −ln(w_pos/w_neg) = {:+.4})",
        P6_NEWTON_MAX_ITER,
        -(w_pos / w_neg).ln(),
    );
    println!(
        "baseline: dte-pricing p_fill(distance_ticks, k={P6_BASELINE_K}) — §P4 contract default (prod offset 0 ⇒ distance ≡ 0 ⇒ constant P=1, the honest naive reference)"
    );
    println!("OOS records: {n_test}");
    println!(
        "{:<22} {:>8} {:>9} {:>9} {:>6} {:>7} {:>7} {:>7} {:>7}",
        "model", "Brier", "log_loss", "ECE(10)", "AUC", "P@0.5", "R@0.5", "P@base", "R@base"
    );
    let (row_l, ece_l, _auc_l) = metric_row("logistic(weighted)", &p_log);
    let (row_r, ece_r, auc_r) = metric_row("logistic+recalib", &p_recal);
    let (row_b, _, _) = metric_row("exp-decay p_fill(0.5)", &p_base);
    // The reference the ECE gate cannot see: at a ~1 % base rate a CONSTANT
    // predictor scores ECE ≈ 0 too, so "ECE < 0.05" alone is near-vacuous.
    // The content is in discrimination (AUC) and in Brier against this row.
    let p_const_rate = (n_pos_train + n_pos_calib) as f64 / (n_train + n_calib).max(1) as f64;
    let p_const = vec![p_const_rate; n_test];
    let (row_c, _, _) = metric_row("const train base rate", &p_const);
    println!("{row_l}");
    println!("{row_r}");
    println!("{row_b}");
    println!("{row_c}");
    ascii_reliability("logistic(weighted)", &reliability_bins(&p_log, &y_test, 10));
    ascii_reliability("logistic+recalib", &reliability_bins(&p_recal, &y_test, 10));
    ascii_reliability(
        "exp-decay baseline",
        &reliability_bins(&p_base, &y_test, 10),
    );

    // P6 verdict — PRINTED, never asserted (plan rule, PBO-sweep style);
    // keyed on the RECALIBRATED probabilities (the raw logistic column is
    // kept for the before/after comparison).
    let pass = ece_r < P6_ECE_GATE;
    println!(
        "P6 GATE: {} — ECE(recalibrated) = {ece_r:.4} (gate < {P6_ECE_GATE}); AUC = {auc_r:.2}; intercept correction Δc = {c_corr:+.4} log-odds (raw logistic ECE was {ece_l:.4}, report-only)",
        if pass { "PASS" } else { "FAIL" }
    );
    let (brier_r, brier_c) = (
        brier_score(&p_recal, &y_test),
        brier_score(&p_const, &y_test),
    );
    println!(
        "reference check: Brier(logistic+recalib) {brier_r:.4} vs a constant p = train base rate ({p_const_rate:.4}) {brier_c:.4} → the model {} the constant; at a {:.2} % base rate the ECE gate is near-vacuous, read AUC and this line",
        if brier_r < brier_c {
            "BEATS"
        } else {
            "does NOT beat"
        },
        100.0 * base_rate
    );
    println!("total runtime: {:?}", t0.elapsed());

    // --- mechanical asserts only (the P6 verdict is reported above) ---
    for s in &syms {
        assert!(
            s.fill_records > 0,
            "{}: no fill records — quoting never engaged",
            s.sym
        );
    }
    assert!(
        pooled_counts[P6Class::Filled as usize] > 0
            && pooled_counts[P6Class::CancelBeforeTouch as usize] > 0
            && pooled_counts[P6Class::CancelAfterTouch as usize] > 0,
        "dataset needs all three terminal classes (filled / cancel-before-touch / cancel-after-touch)"
    );
    assert!(
        n_train > 0 && n_calib > 0 && n_test > 0,
        "empty train-fit/train-calib/OOS split"
    );
    assert!(
        n_pos_train > 0 && n_neg_train > 0,
        "both classes needed in train-fit (balanced weights undefined otherwise)"
    );
    assert!(
        n_pos_calib > 0 && n_pos_calib < n_calib,
        "both classes needed in train-calib (intercept recalibration undefined otherwise)"
    );
    assert!(
        n_pos_test > 0 && n_pos_test < n_test,
        "both classes needed in test (AUC undefined otherwise)"
    );
    // CONTROL CHECK (REWORK CAMPAIGN CONTRACT — env-pinned): the
    // instrumented quoter must reproduce the CURRENT-campaign control's
    // pooled α2 fill records exactly (DTE_CONTROL_JSON key `fills` = 3732
    // on the H5-fixed harness) — proof the P6 logging left quoting behavior
    // bit-identical. Absent env → loud notice, no pin.
    control_pin().assert_fills(total_fill_records, "gate_pfill_calibration");
}

/// Stage D (lin.rs contract): [`RidgeModel::fit_logistic_weighted`] with
/// uniform weights must reproduce [`RidgeModel::fit_logistic`]
/// **bit-for-bit** (multiplication by 1.0 is exact in IEEE-754, so every
/// gradient/Hessian accumulation term is unchanged), and non-uniform
/// weights must actually move the fit. Lives here because `tests/models.rs`
/// is outside this stage's file footprint.
#[test]
fn fit_logistic_weighted_uniform_is_bit_identical() {
    let (n, p) = (64usize, 3usize);
    let mut x = Vec::with_capacity(n * p);
    let mut y01 = Vec::with_capacity(n);
    for i in 0..n {
        // deterministic (no RNG): lattice + integer-hash mix
        let a = (i as f64) * 0.1 - 3.1;
        let b = ((i.wrapping_mul(2654435761) >> 13) % 61) as f64 / 61.0 - 0.5;
        let c = if i % 3 == 0 { 1.0 } else { -1.0 };
        x.extend_from_slice(&[a, b, c]);
        y01.push(if a * 0.8 + b * 2.0 + c * 0.5 > 0.0 {
            1.0
        } else {
            0.0
        });
    }
    assert!(y01.contains(&1.0) && y01.contains(&0.0));

    let m1 = RidgeModel::fit_logistic(&x, &y01, n, p, 1e-2, 50, 1e-9);
    let ones = vec![1.0; n];
    let m2 = RidgeModel::fit_logistic_weighted(&x, &y01, &ones, n, p, 1e-2, 50, 1e-9);
    assert_eq!(
        m1, m2,
        "uniform weights must reproduce fit_logistic bit-for-bit"
    );

    // Non-uniform weights are actually applied (positives up-weighted).
    let w: Vec<f64> = y01
        .iter()
        .map(|&y| if y == 1.0 { 4.0 } else { 1.0 })
        .collect();
    let m3 = RidgeModel::fit_logistic_weighted(&x, &y01, &w, n, p, 1e-2, 50, 1e-9);
    assert_ne!(m1, m3, "up-weighting the positives must move the fit");
    // Determinism probe: same inputs → bit-identical model.
    let m4 = RidgeModel::fit_logistic_weighted(&x, &y01, &w, n, p, 1e-2, 50, 1e-9);
    assert_eq!(m3, m4);
}

/// REWORK WS2: capture-math unit test on a hand-built 5-second case —
/// equity / mid / fills constructed so `capture_t` is analytically known
/// ([`capture_series`]). Pins (a) the raw pairing (`per_second_pnl` ==
/// the constructed equity diffs — the capture/raw index alignment), (b)
/// the position reconstruction from fill records INCLUDING a fill exactly
/// at a second boundary (the `ts ≤ t` inclusive rule), (c) the drift
/// subtraction with the exact unit conversion
/// `pos_raw · Δmid_usdt · PRICE_SCALE` (raw qty × raw price = 1e-10
/// USDT), and (d) the mid-boundary lookups (`mid_at`) and the
/// archive-tail miss counter. All case values are exactly representable
/// in f64 (integers and halves), so the asserts are EXACT equality.
#[test]
fn capture_series_hand_built_five_second_case() {
    // Hand case: boundaries t0..t4 = 0, 1, 2, 3, 4 s; OOS window
    // (0 ms, 5000 ms) → equity samples at 0..4 s → 4 pairs.
    let equity_x2: Vec<(i64, i128)> = [
        (0, 0i128),           // eq raw-quote 0
        (1_000_000_000, 100), // +50
        (2_000_000_000, -60), // −80
        (3_000_000_000, 160), // +110
        (4_000_000_000, 40),  // −60
    ]
    .into_iter()
    .collect();
    // Fills (ts_ns, side, qty_raw): position INTO each pair start is
    // 0, 1000, 700, 700 — the 2.0 s fill pins the inclusive boundary rule.
    let fills = vec![
        dte_backtester::FillRecord {
            ts_ns: 200_000_000,
            order_id: 1,
            side: Side::Bid,
            price_raw: 1_000_000, // 100.0 USDT
            qty_raw: 1000,
            fee_raw_quote: 0,
            q_ahead_at_fill: 0,
        },
        dte_backtester::FillRecord {
            ts_ns: 1_400_000_000,
            order_id: 2,
            side: Side::Ask,
            price_raw: 1_012_000, // 101.2 USDT
            qty_raw: 400,
            fee_raw_quote: 0,
            q_ahead_at_fill: 0,
        },
        dte_backtester::FillRecord {
            ts_ns: 2_000_000_000, // EXACTLY at the t2 boundary
            order_id: 3,
            side: Side::Bid,
            price_raw: 1_006_000, // 100.6 USDT
            qty_raw: 100,
            fee_raw_quote: 0,
            q_ahead_at_fill: 0,
        },
        dte_backtester::FillRecord {
            ts_ns: 3_300_000_000,
            order_id: 4,
            side: Side::Bid,
            price_raw: 1_014_000, // 101.4 USDT
            qty_raw: 600,
            fee_raw_quote: 0,
            q_ahead_at_fill: 0,
        },
    ];
    let report = dte_backtester::SimReport {
        fills,
        rejects: vec![],
        cancelled: 0,
        cancel_after_fill: 0,
        funding_events: 0,
        realized_pnl_raw: 0,
        fees_total_raw: 0,
        funding_total_raw: 0,
        final_position_raw: 1300,
        equity_curve: equity_x2,
        sharpe_x1000: 0,
    };
    let windows = [(0_i64, 5000_i64)];
    let mid_rows: Vec<(i64, f64)> = vec![
        (0, 100.0),
        (1000, 101.0),
        (2000, 100.5),
        (3000, 101.5),
        (4000, 101.0),
    ];

    // (a) raw pairing == constructed equity diffs.
    let raw = per_second_pnl(&report, &windows);
    assert_eq!(raw, vec![50.0, -80.0, 110.0, -60.0]);

    // (b/c) capture = Δeq − pos_{t−1}·Δmid_usdt·PRICE_SCALE, analytically:
    let expected_capture = [50.0, 4_999_920.0, -6_999_890.0, 3_499_940.0];
    let (capture, misses, pairs) = capture_series(&report, &windows, &mid_rows, 0);
    assert_eq!(pairs, 4);
    assert_eq!(misses, 0, "every boundary resolves in this case");
    assert_eq!(capture.len(), expected_capture.len());
    for (got, want) in capture.iter().zip(expected_capture) {
        assert_eq!(*got, want, "capture value must be exact");
    }

    // (d) mid_at lookups: at-or-after semantics + archive-tail miss.
    assert_eq!(mid_at(&mid_rows, 1500), Some(100.5)); // first row ≥ 1500 ms
    assert_eq!(mid_at(&mid_rows, 4000), Some(101.0));
    assert_eq!(mid_at(&mid_rows, 4001), None); // tail → the miss counter

    // A constant position between boundaries ⇒ capture == raw (zero drift
    // on the zero-position second k0 is trivial; assert the flip side: a
    // CONSTANT mid kills the drift term identically).
    let flat_mid: Vec<(i64, f64)> = (0..=4000).step_by(1000).map(|t| (t, 100.0)).collect();
    let (flat_cap, flat_miss, _) = capture_series(&report, &windows, &flat_mid, 0);
    assert_eq!(flat_miss, 0);
    assert_eq!(flat_cap, raw, "flat mid ⇒ zero drift ⇒ capture == raw");
}

/// REWORK WS2: TFA v1 overlay mechanics, hand-driven through
/// `SignalQuoter::on_event` (no archive, no simulator loop — the
/// `EventCtx` is built by hand, exactly the seams the strategy contract
/// exposes; the simulator's `deplete` guarantees a trade event fills at
/// most ONE side, so the position-delta sign always pins the filled
/// side). Pins the v1 state machine end to end:
/// * fill detection (position delta) + mark-out sign by side (bid fill
///   with the mid at/above the fill ⇒ +, ask fill ⇒ + when mid ≤ fill);
/// * EDGE trigger: a mark-out arrival that leaves the full window toxic
///   arms the trigger; the next book-cadence gate call replaces the
///   decision path (the OFF arm PLACES there — the action streams
///   diverge exactly at the trigger) and enters a counted cooldown;
/// * cooldown: no new placements, latency stragglers cancelled;
/// * expiry: RESUMES normal quoting — the level-rule trap (a frozen
///   toxic window can never recover while shut, so a level rule would
///   chain cooldowns forever) is exactly what v1's edge semantics avoid;
/// * the window is RETAINED across the cooldown: the next mark-out
///   arrival re-triggers (circuit breaker, not one-way switch);
/// * OFF arm: zero mark-outs, zero cooldowns, identical actions until
///   the ON-arm trigger instant.
#[test]
fn tfa_overlay_mechanics_hand_driven() {
    use dte_core::events::{Aggressor, BookUpdate, UpdateKind};
    use dte_core::fixed::{Price, Qty};

    // Hand ctx builder: one `on_event` call with fully scripted state.
    fn drive(
        strat: &mut SignalQuoter,
        ts_ms: i64,
        ev: &SimEvent,
        book: &dte_core::OrderBook,
        pos: i64,
        orders: &[dte_backtester::OpenOrderView],
        next_id: u64,
    ) -> Vec<Action> {
        let ctx = dte_backtester::EventCtx {
            event: ev,
            book,
            position_raw: pos,
            open_orders: orders,
            sim_time_ns: ts_ms * 1_000_000,
            next_order_id: next_id,
        };
        strat.on_event(&ctx)
    }

    fn upd(side: Side, price_raw: i64, qty_raw: i64) -> BookUpdate {
        BookUpdate {
            side,
            price: Price::from_raw(price_raw).expect("valid price"),
            kind: UpdateKind::Set(Qty::from_raw(qty_raw).expect("valid qty")),
        }
    }

    fn book_at(bid_raw: i64, ask_raw: i64) -> dte_core::OrderBook {
        let mut b = dte_core::OrderBook::new();
        b.set_level(Side::Bid, bid_raw, 50_000).expect("bid level");
        b.set_level(Side::Ask, ask_raw, 50_000).expect("ask level");
        b
    }

    fn rest(id: u64, side: Side, price_raw: i64) -> dte_backtester::OpenOrderView {
        dte_backtester::OpenOrderView {
            order_id: id,
            side,
            price_raw,
            remaining_qty_raw: QTY_PER_QUOTE_RAW,
            q_ahead: 0,
            placed_at_ns: 0,
        }
    }

    fn place(side: Side, price_raw: i64) -> Action {
        Action::PlaceLimit {
            side,
            price_raw,
            qty_raw: QTY_PER_QUOTE_RAW,
            post_only: true,
        }
    }

    fn trade(ts_ms: i64, price_raw: i64, aggressor: Aggressor) -> SimEvent {
        SimEvent::Trade {
            ts_local_ns: ts_ms * 1_000_000,
            seq: 0,
            price: Price::from_raw(price_raw).expect("valid price"),
            qty: Qty::from_raw(QTY_PER_QUOTE_RAW).expect("valid qty"),
            aggressor: Some(aggressor),
        }
    }

    fn book_ev(ts_ms: i64, bid_raw: i64, ask_raw: i64) -> SimEvent {
        SimEvent::Book {
            ts_local_ns: ts_ms * 1_000_000,
            seq: 0,
            snapshot: SnapshotKind::Replace,
            updates: vec![
                upd(Side::Bid, bid_raw, 50_000),
                upd(Side::Ask, ask_raw, 50_000),
            ],
        }
    }

    // Intercept-only model: signal = 0.008 × mid_raw ⇒ in-band positive
    // (bid wanted when flat; both sides wanted when long) for every mid
    // used below — keeps the decision path deterministic and readable.
    let n = dte_alpha::features::N_FEATURES;
    let model = RidgeModel {
        weights: vec![0.0; n],
        intercept: 0.008,
        col_mean: vec![0.0; n],
        col_std: vec![1.0; n],
        kind: dte_alpha::ModelKind::Ridge,
    };
    let folds = vec![(0_i64, i64::MAX, model.clone())];
    let mk = |threshold: Option<f64>| {
        SignalQuoter::new(
            QuoterCfg {
                tfa_markout_threshold: threshold,
                // Small window so the case needs only a few fills.
                tfa_markout_window: 2,
                ..QuoterCfg::prod(2.0)
            },
            sym_fcfg(100), // ETH-class tick 0.01 = raw 100
            folds.clone(),
        )
    };
    let mut on = mk(Some(0.0)); // reviewer rule: mean markout < 0 = toxic
    let mut off = mk(None);

    // The shared script: (ts_ms, event, pos, orders, next_id). The ON arm
    // is expected to act differently only where the overlay fires; the
    // OFF arm runs the identical script.
    let script: Vec<(i64, SimEvent, i64, Vec<dte_backtester::OpenOrderView>, u64)> = vec![
        // e1 @0: initial quote — bid placed (positive signal, flat).
        (0, book_ev(0, 10_000, 10_020), 0, vec![], 1),
        // e2 @1000: bid resting, nothing to do.
        (
            1_000,
            book_ev(1_000, 10_000, 10_020),
            0,
            vec![rest(1, Side::Bid, 10_000)],
            2,
        ),
        // e3 @1100: bid #1 FILLED by a sell print (we bought @10_000).
        (
            1_100,
            trade(1_100, 10_000, Aggressor::Sell),
            5_000,
            vec![],
            2,
        ),
        // e4 @1300: markout1 (+10) matures; long + in-band ⇒ place BOTH
        // (not yet resting — materialization is a later event).
        (1_300, book_ev(1_300, 10_000, 10_020), 5_000, vec![], 2),
        // e4b @1350: the two placements MATERIALIZED — post-view shows
        // them resting (this is the prev_resting snapshot the next
        // fill's price attribution reads).
        (
            1_350,
            book_ev(1_350, 10_000, 10_020),
            5_000,
            vec![rest(2, Side::Bid, 10_000), rest(3, Side::Ask, 10_020)],
            4,
        ),
        // e5 @1400: ask #3 FILLED by a buy print (we sold @10_020).
        (
            1_400,
            trade(1_400, 10_020, Aggressor::Buy),
            0,
            vec![rest(2, Side::Bid, 10_000)],
            4,
        ),
        // e6 @1600: markout2 (+10) matures; window [10, 10] mean +10 —
        // FULL but healthy ⇒ no trigger.
        (
            1_600,
            book_ev(1_600, 10_000, 10_020),
            0,
            vec![rest(2, Side::Bid, 10_000)],
            4,
        ),
        // e7 @2000: mid crashed; the stale bid is externally cancelled —
        // fresh bid placed at the new touch.
        (2_000, book_ev(2_000, 8_000, 8_020), 0, vec![], 4),
        // e7b @2050: bid #4 MATERIALIZED (attribution view for e8's fill).
        (
            2_050,
            book_ev(2_050, 8_000, 8_020),
            0,
            vec![rest(4, Side::Bid, 8_000)],
            5,
        ),
        // e8 @2100: bid #4 FILLED (we bought @8_000); markout3 pending,
        // due 2200.
        (
            2_100,
            trade(2_100, 8_000, Aggressor::Sell),
            5_000,
            vec![],
            5,
        ),
        // e9 @2300: markout3 (−30) matures → window truncates to M=2:
        // [10, −30] mean −10 < 0 ⇒ EDGE TRIGGER: cooldown entered,
        // decision path
        // replaced (OFF places two orders here; ON must NOT).
        (2_300, book_ev(2_300, 7_960, 7_980), 5_000, vec![], 5),
        // e10 @2400: inside cooldown — a latency straggler ask "lands"
        // (a place enqueued pre-trigger materialized after it) and must
        // be cancelled; no new placements.
        (
            2_400,
            book_ev(2_400, 7_960, 7_980),
            5_000,
            vec![rest(5, Side::Ask, 7_980)],
            6,
        ),
        // e11 @2500: still cooling, nothing resting, no actions.
        (2_500, book_ev(2_500, 7_960, 7_980), 5_000, vec![], 6),
        // e12 @4500: cooldown expired (4300) ⇒ RESUMED quoting: both
        // sides placed again (window retained but not re-evaluated).
        (4_500, book_ev(4_500, 10_000, 10_020), 5_000, vec![], 6),
        // e12b @4550: the resumed placements MATERIALIZED (attribution
        // view for e13's fill).
        (
            4_550,
            book_ev(4_550, 10_000, 10_020),
            5_000,
            vec![rest(6, Side::Bid, 10_000), rest(7, Side::Ask, 10_020)],
            8,
        ),
        // e13 @4600: bid #6 FILLED again (we bought @10_000); markout4
        // pending, due 4700.
        (
            4_600,
            trade(4_600, 10_000, Aggressor::Sell),
            10_000,
            vec![],
            8,
        ),
        // e14 @4800: markout4 (−30) matures → retained window
        // [−30, −30] (M=2 truncation) mean −30 ⇒ RE-TRIGGER (circuit
        // breaker).
        (4_800, book_ev(4_800, 9_960, 9_980), 10_000, vec![], 8),
    ];

    let mut on_actions: Vec<Vec<Action>> = Vec::new();
    let mut off_actions: Vec<Vec<Action>> = Vec::new();
    for (ts_ms, ev, pos, orders, next_id) in &script {
        let book = match ev {
            SimEvent::Book { .. } => {
                // Rebuild the ctx book from the event's levels (the sim
                // would have applied it before calling the strategy).
                let SimEvent::Book { updates, .. } = ev else {
                    unreachable!()
                };
                let mut b = dte_core::OrderBook::new();
                for u in updates {
                    match u.kind {
                        UpdateKind::Set(q) => {
                            b.set_level(u.side, u.price.raw(), q.raw()).expect("level");
                        }
                        UpdateKind::Add(q) => {
                            b.add_delta(u.side, u.price.raw(), q.raw()).expect("level");
                        }
                    }
                }
                b
            }
            // Trades do not change the book the strategy sees mid-quote —
            // reuse the base book (the script's due times never mature a
            // mark-out on a trade step; the surrounding book steps carry
            // the mark mids).
            _ => book_at(10_000, 10_020),
        };
        on_actions.push(drive(&mut on, *ts_ms, ev, &book, *pos, orders, *next_id));
        off_actions.push(drive(&mut off, *ts_ms, ev, &book, *pos, orders, *next_id));
    }

    use Action::Cancel;
    // Trade-cadence steps: no actions on either arm.
    for i in [2usize, 5, 9, 15] {
        assert_eq!(on_actions[i], vec![], "trade step {i}");
        assert_eq!(off_actions[i], vec![], "trade step {i}");
    }
    // e1: initial bid place (identical arms).
    assert_eq!(on_actions[0], vec![place(Side::Bid, 10_000)]);
    // e2: resting — no actions.
    assert_eq!(on_actions[1], vec![]);
    // e4: both sides placed, identical arms.
    assert_eq!(
        on_actions[3],
        vec![place(Side::Bid, 10_000), place(Side::Ask, 10_020)]
    );
    // e4b/e6/e7b/e12b: quiet book steps (e6 = healthy full window ⇒ no
    // trigger).
    for i in [4usize, 6, 8, 14] {
        assert_eq!(on_actions[i], vec![], "quiet step {i}");
    }
    // e7: crash requote, identical arms.
    assert_eq!(on_actions[7], vec![place(Side::Bid, 8_000)]);
    // e9 — THE DIVERGENCE: ON cancels-and-cools (no resting orders here,
    // so the cancel list is empty and the decision path is suppressed),
    // OFF places both sides (bid then ask).
    assert_eq!(on_actions[10], vec![], "ON must not place on the trigger");
    assert_eq!(
        off_actions[10],
        vec![place(Side::Bid, 7_960), place(Side::Ask, 7_980)]
    );
    // e10: inside cooldown — the straggler is cancelled, nothing placed.
    assert_eq!(on_actions[11], vec![Cancel { order_id: 5 }]);
    // e11: still cooling — no actions.
    assert_eq!(on_actions[12], vec![]);
    // e12: RESUMED after cooldown — both sides placed again.
    assert_eq!(
        on_actions[13],
        vec![place(Side::Bid, 10_000), place(Side::Ask, 10_020)]
    );
    // e14: retained window re-triggers — cooldown #2, no placements.
    assert_eq!(on_actions[16], vec![]);
    // Identical arms up to (not including) the trigger step.
    assert_eq!(
        off_actions[..10],
        on_actions[..10],
        "OFF ≡ ON before the trigger"
    );

    // Telemetry: ON recorded 4 mark-outs and 2 cooldown entries; the
    // final retained-window mean is −10. OFF recorded NOTHING (dead
    // path) and zero cooldowns.
    let relaxed = std::sync::atomic::Ordering::Relaxed;
    assert_eq!(on.tele.tfa_markouts.load(relaxed), 4);
    assert_eq!(on.tele.tfa_cooldowns.load(relaxed), 2);
    let last_mean = f64::from_bits(on.tele.tfa_last_mean_bits.load(relaxed));
    assert_eq!(last_mean, -30.0, "M=2 window truncates to [−30, −30]");
    assert_eq!(off.tele.tfa_markouts.load(relaxed), 0, "OFF dead path");
    assert_eq!(off.tele.tfa_cooldowns.load(relaxed), 0);
}

// --- SIM HONESTY (rework plan §4): random-signal control ------------------

/// xorshift64* — workspace PRNG convention (deterministic per seed; the
/// rand crate is not available offline).
struct Xorshift64(u64);

impl Xorshift64 {
    fn next_u64(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
}

/// Seeded Fisher–Yates: permute labels into pure noise relative to their
/// rows (same multiset, random assignment — destroys the feature→future
/// pairing without touching the features or the plumbing).
fn shuffled_y(y: &[f64], seed: u64) -> Vec<f64> {
    let mut v = y.to_vec();
    let mut rng = Xorshift64(seed | 1);
    for i in (1..v.len()).rev() {
        let j = (rng.next_u64() % (i as u64 + 1)) as usize;
        v.swap(i, j);
    }
    v
}

/// SIM HONESTY control (rework plan item 4, 2026-12-12): before trusting
/// ANY rework result, prove the corrected simulator does not manufacture
/// edge from noise. A Ridge model fitted on PERMUTED labels — pure noise
/// relative to the future, identical features / purged-WF / quoter /
/// fee plumbing — runs the full prod quoter pass per symbol.
///
/// Honesty criterion (printed verdict + mechanical assert): bootstrap
/// p(noise ≤ base) > 0.05 — noise is NOT significantly profitable. A raw
/// Sharpe of noise additionally gets a per-symbol trend-drift
/// decomposition (terminal inventory × mid move): an inventory-holding
/// strategy on a trending window collects directional drift WITHOUT any
/// simulator bug, so a raw |Sharpe| tripwire would conflate the two —
/// the drift is reported, and a position-neutral capture Sharpe is the
/// proper instrument (rework-plan item).
///
/// If the criterion fails, the simulator still manufactures edge from
/// noise and every downstream number is untrustworthy (the 2026-12-11
/// +11.145 taught us why).
#[test]
#[ignore = "SIM HONESTY — needs real archive: DTE_ARCHIVE_DIR=<frozen_v07 abs path>"]
fn gate_random_signal_control() {
    let t0 = std::time::Instant::now();
    let root = std::path::PathBuf::from(
        std::env::var("DTE_ARCHIVE_DIR").unwrap_or_else(|_| "data/frozen_v07".into()),
    );
    let horizon_ms = 250;
    let wf = WfConfig {
        train_rows: 60_000,
        test_rows: 10_000,
        embargo_ms: 500,
        label_horizon_ms: horizon_ms,
    };
    let sim_cfg = SimConfig::default();
    let mut pooled_noise: Vec<f64> = Vec::new();
    let mut pooled_base: Vec<f64> = Vec::new();
    // REWORK WS2: pooled CAPTURE series of the noise run (primary metric —
    // the position-neutral instrument this test's drift decomposition
    // asked for).
    let mut pooled_cap_noise: Vec<f64> = Vec::new();
    let mut fills_noise = 0usize;
    // Per-symbol trend-drift decomposition (sym, drift_usd, pnl_usd).
    let mut drift_rows: Vec<(String, f64, f64)> = Vec::new();

    for (sym_dir, tick_raw) in SYMBOLS {
        println!("=== {sym_dir} ===");
        let files = sym_files(&root, sym_dir);
        let fcfg = sym_fcfg(tick_raw);
        let extraction = extract_archive(&files, &fcfg).expect("archive extraction");
        // REWORK WS2: full-archive mid series for the capture metric.
        let mid_rows: Vec<(i64, f64)> = extraction.rows.iter().map(|r| (r.ts_ms, r.mid)).collect();
        let labeled = label_rows(&extraction.rows, horizon_ms);
        assert!(labeled.len() > 10_000, "{sym_dir}: too few labeled rows");
        let folds = purged_walk_forward(&labeled, wf);
        let mut noise_specs: FoldSpecs = Vec::new();
        for (fi, fold) in folds.iter().enumerate() {
            let mut x = Vec::new();
            let mut y = Vec::new();
            for &i in &fold.train_idx {
                x.extend_from_slice(&labeled[i].features);
                y.push(labeled[i].label);
            }
            // PERMUTE the labels: same features, same label multiset,
            // destroyed feature→future pairing — whatever the model
            // "predicts" is noise by construction.
            let y = shuffled_y(
                &y,
                0x5050_5EED ^ (fi as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15),
            );
            let n = fold.train_idx.len();
            let model = RidgeModel::fit_ridge(&x, &y, n, dte_alpha::features::N_FEATURES, 1.0);
            let s = labeled[fold.test_idx[0]].ts_ms;
            let e = labeled[*fold.test_idx.last().unwrap()].ts_ms + horizon_ms;
            noise_specs.push((s, e, model));
        }
        let windows: Vec<(i64, i64)> = noise_specs.iter().map(|(s, e, _)| (*s, *e)).collect();
        let windows = active_windows(&windows, &mid_rows);
        let offset_ms = cal_offset_ms(&files);
        let mk = |specs: &[(i64, i64, RidgeModel)]| {
            SignalQuoter::new(
                QuoterCfg::prod(2.0),
                sym_fcfg(tick_raw),
                specs
                    .iter()
                    .map(|(s, e, m)| (s + offset_ms, e + offset_ms, m.clone()))
                    .collect(),
            )
        };
        let mut strat = mk(&noise_specs);
        let rep = dte_backtester::run_archive(&files, &mut strat, &sim_cfg).expect("sim runs");
        assert_h5_feed_parity(
            &strat.tele,
            extraction.rows.len(),
            &format!("{sym_dir} noise"),
        );
        let rep_base = run_with_flat(&files, &sim_cfg);
        // Trend diagnostic: WHY does noise PnL drift? first→last labeled
        // mid across the archive window — a strongly trending window gives
        // ANY inventory-taking strategy directional drift (a market-window
        // property, not a simulator bug). Net terminal inventory shows
        // whether the run was still holding trend exposure at the end.
        let (mid_first, mid_last) = (labeled[0].mid, labeled[labeled.len() - 1].mid);
        let trend_pct = (mid_last - mid_first) / mid_first * 100.0;
        let net_inv: i64 = rep
            .fills
            .iter()
            .map(|f| match f.side {
                Side::Bid => f.qty_raw,
                Side::Ask => -f.qty_raw,
            })
            .sum();
        let series_noise = per_second_pnl(&rep, &windows);
        let series_base = per_second_pnl(&rep_base, &windows);
        // REWORK WS2: capture series of the noise run (position-neutral —
        // the trend-drift-free Sharpe this test's decomposition needs).
        let (cap_noise, miss_cap, pairs_cap) = capture_series(&rep, &windows, &mid_rows, offset_ms);
        let n = series_noise.len().min(series_base.len());
        assert!(n > 0, "{sym_dir}: empty per-second series");
        assert_eq!(cap_noise.len(), series_noise.len(), "capture/raw alignment");
        pooled_noise.extend_from_slice(&series_noise[..n]);
        pooled_base.extend_from_slice(&series_base[..n]);
        pooled_cap_noise.extend_from_slice(&cap_noise[..n]);
        fills_noise += rep.fills.len();
        println!(
            "  noise: fills={}, raw sharpe={:.3}, CAPTURE sharpe={:.3} (cap maxDD {:.4}$; mid coverage {}/{} pairs); base: sharpe={:.3}; t={:?}",
            rep.fills.len(),
            sharpe(&series_noise[..n]),
            sharpe(&cap_noise[..n]),
            max_drawdown(&cap_noise[..n]) / RAW_QUOTE_PER_USDT,
            pairs_cap - miss_cap,
            pairs_cap,
            sharpe(&series_base[..n]),
            t0.elapsed()
        );
        println!(
            "  trend: mid {mid_first:.0} → {mid_last:.0} ({trend_pct:+.2}%); net inventory at end: {net_inv} raw"
        );
        // Drift decomposition. UNITS: per_second_pnl is in RAW 1e-10
        // USDT (the equity series domain — same as DD's internal math),
        // mid is a USDT f64, net_inv is raw qty (1e-6). So:
        //   pnl_usd   = Σ series / 1e10
        //   drift_usd = net_inv × 1e-6 × Δmid(USDT)
        let drift_usd = net_inv as f64 * 1e-6 * (mid_last - mid_first);
        let total_pnl_usd: f64 = series_noise[..n].iter().sum::<f64>() / 1e10;
        drift_rows.push((sym_dir.to_string(), drift_usd, total_pnl_usd));
    }

    let s_noise = sharpe(&pooled_noise);
    let p = block_bootstrap_pvalue(&pooled_noise, &pooled_base, 60, 2000, 0xD7E);
    // REWORK WS2: pooled capture statistics of the noise run.
    let cs_noise = sharpe(&pooled_cap_noise);
    let cdd_noise = max_drawdown(&pooled_cap_noise);
    println!("=== SIM HONESTY (random-signal control, pooled 3 symbols) ===");
    println!(
        "noise α2: raw sharpe={s_noise:.3} CAPTURE sharpe={cs_noise:.3} (capture maxDD {:.4}$) fills={fills_noise}",
        cdd_noise / RAW_QUOTE_PER_USDT
    );
    println!("bootstrap p(noise ≤ base) = {p:.4}");
    // Trend-drift decomposition: an inventory-holding strategy on a
    // trending window collects directional drift WITHOUT any sim bug —
    // sym1 in the 2026-12-12 run held a −15 000 raw short through a
    // −3.41 % BTC fall, and that unrealized drift WAS its entire profit
    // (sym2/sym3 bled −26/−43 Sharpe of pure churn costs with FLAT
    // terminal books — the simulator punishes noise correctly there).
    // The honest honesty criterion is therefore the bootstrap p (is
    // noise significantly profitable?) — the |Sharpe| tripwire would
    // conflate a market property with a bug. The position-NEUTRAL capture
    // Sharpe (rework WS2's primary metric) is now printed alongside the
    // raw numbers above and makes the trend share directly visible.
    println!("drift decomposition (per symbol):");
    for (sym, drift_usd, pnl_usd) in &drift_rows {
        println!(
            "  {sym}: total PnL {pnl_usd:+.2}$, trend drift on terminal inventory {drift_usd:+.2}$ ({})",
            if drift_usd.abs() * 2.0 >= pnl_usd.abs().max(1.0) {
                "trend-dominated"
            } else {
                "not trend-dominated"
            }
        );
    }
    let pass = p > 0.05;
    println!(
        "SIM HONESTY VERDICT: {} — the simulator {} manufacture SIGNIFICANT edge from noise (primary criterion: bootstrap p > 0.05); trend drift on terminal inventory is reported per symbol and must be subtracted when reading the raw Sharpe",
        if pass { "PASS" } else { "FAIL" },
        if pass { "does NOT" } else { "DOES" }
    );
    // Mechanical assert: the honesty criterion itself.
    assert!(
        p > 0.05,
        "SIM HONESTY FAIL: noise signal is significantly profitable (p={p:.4}) — the simulator manufactures edge"
    );
}

// --- LEAKAGE AUDIT (P6): is the 0.826 OOS AUC real? -----------------------
//
// HFT rule of thumb: AUC > 0.80 for pure microstructure fill prediction is
// suspiciously high → audit for data leakage or a simulation bug before the
// calibrated model is trusted (it feeds Stage-I quote sizing). Three probes,
// all on the SAME gate-identical P6 dataset construction
// (`gate_pfill_calibration` pipeline, prod α2 quoter, frozen archive):
//
// * Test 1 — temporal integrity. (a) BY CONSTRUCTION: the audit dataset
//   builder asserts, per placement, that every feature's information window
//   ends at or before the decision instant and that labels resolve from
//   events at-or-after it. Review suspect #1 (future-shifted features):
//   the depletion-rate window is `[decision − 250 ms, decision]` —
//   `record_touch_snapshot` pushes the decision-time sample BEFORE the
//   decision reads it and prunes samples `ts < now − 250`, and
//   `depletion_rate` scans only the retained window (all samples `≤ now`),
//   so the window END is exactly the decision instant — trailing by
//   construction. Asserted on the data via `ts_ms ≤ decision_ts_ms`
//   (feature-row axis at-or-before the decision) and
//   `fill.ts_ns ≥ decision_ts_ms·1e6` (fills cannot precede the decision).
//   (b) EMPIRICALLY: ±10 ms feature-shift variants (pre/at/post) refit the
//   SAME weighted-logistic + Platt pipeline. If AUC(post) ≫ AUC(pre) the
//   information lives in POST-placement state — the label is the geometry
//   of the near-future (suspects #1/#3 confirmed); flat AUCs mean the
//   features are temporally local (queue/spread move slower than 10 ms).
// * Test 2 — ablation: full 6 features vs minus-depletion vs geometry-only
//   vs queue-only (+ 1-D raw-value AUC per feature) localizes WHERE the
//   information lives (suspect #2: "geometry, not queue").
// * Test 3 — label sanity / sim fill mechanics: q_ahead distributions of
//   fills vs cancels (queue-threshold detector, suspect #2), the
//   fill-price == placed-price identity over ALL fill records, the
//   touch-vs-volume sim gate (cited — `level_recreate_resets_priority`
//   already covers it), and a top-p manual sample for eyeballing.
//
// ```sh
// DTE_ARCHIVE_DIR="C:/Users/Pashtet/Desktop/dte-htf/data/frozen_v07" \
//   DTE_CONTROL_JSON='{"fills":3732,"sharpe":-33.338,"sharpe_trunc":-35.046}' \
//   cargo test --release -j 2 --test gate_ridge_oos -- --ignored gate_pfill_audit --nocapture
// ```
// (run from the workspace root; the LIVE archive `data/live` must NOT be
// used — a recorder is writing to it).

/// Primary audit shift for the Test-1(b) feature variants.
const P6_AUDIT_SHIFT_MS: i64 = 10;
/// Fallback shift when the ±10 ms post-variant coverage is below the
/// floor (spec rule: report the low coverage honestly, lower to ±5 ms).
const P6_AUDIT_SHIFT_FALLBACK_MS: i64 = 5;
/// Minimum share of placements with a valid `post` variant for the ±shift
/// experiment to be read at the primary shift.
const P6_AUDIT_COVERAGE_FLOOR: f64 = 0.30;
/// Diagnosis margin for the future-flow signature (AUC(post) must EXCEED
/// both AUC(pre) and AUC(at) by more than this to count as backward-flow).
const P6_AUDIT_FUTURE_DELTA: f64 = 0.03;
/// Ablation-materiality margin (queue features "add materially" over
/// geometry-only when AUC(queue) − AUC(geometry) ≥ this).
const P6_AUDIT_MATERIAL_DELTA: f64 = 0.03;

/// Audit labels for the 6 P(Fill) features (plan stage-D order, cf.
/// `PlaceLog::features`).
const P6_FEATURE_NAMES: [&str; 6] = [
    "distance_ticks",
    "q_ahead(raw/1000)",
    "size(raw/1000)",
    "spread_ticks",
    "trade_rate",
    "depletion_rate",
];

/// One modeled placement (FILLED / CANCEL_BEFORE_TOUCH) enriched with
/// everything the audit needs: the decision instant, the join-resolved
/// fill facts, the gate-identical train/test flag (fold-boundary split)
/// and the symbol index.
#[derive(Clone)]
struct AuditRec {
    place: PlaceLog,
    sym_idx: usize,
    /// The gate's OOS split key: placement fell in the EARLIER half of the
    /// symbol's purged-WF fold windows (identical to `gate_pfill_calibration`).
    is_train: bool,
    /// 1 = FILLED, 0 = CANCEL_BEFORE_TOUCH.
    y: u8,
    /// Total filled qty of the order (0 for cancels).
    fill_qty_raw: i64,
    /// `q_ahead_at_fill` of the order's FIRST fill record (None for
    /// cancels) — the queue state the fill actually went through.
    first_fill_q_ahead: Option<i64>,
    /// `min over fills (fill.ts_ns/1e6 − decision_ts_ms)` — Test-1(a)
    /// label-timing diagnostic (≥ 0: no fill precedes the decision).
    fill_delta_ms_min: i64,
}

/// Audit reconstruction request: resolve, at reconstruction time `t_ms`
/// (sim-local ms axis), the book-touch state as of `t_ms` (state after ALL
/// book events with `ts_ms ≤ t_ms`) and — when `price_raw` IS the touch of
/// `side` at `t_ms` — the venue level qty and the trailing 250 ms
/// depletion rate with the EXACT `SignalQuoter::depletion_rate`
/// semantics. Used only by the Test-1(b) shift ≠ 0 variants (the `at`
/// variant uses the logged placement features verbatim).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ReconReq {
    /// Reconstruction time (ms axis) — the ts of the chosen extractor row.
    t_ms: i64,
    /// 0 = Bid, 1 = Ask (sort key).
    side_key: u8,
    price_raw: i64,
}

/// Resolution of one [`ReconReq`]. `venue` is
/// `Some((venue level qty at our price, depletion rate))` only when our
/// price IS the touch at `t_ms` (a deeper level's qty is not observable
/// from the touch-only timeline → the placement values are kept instead,
/// and the fallback is counted). `touch_px == 0` = our side of the book
/// was empty at `t_ms` (the quoter's own no-touch convention → distance 0).
#[derive(Clone, Copy, Debug)]
struct ReconOut {
    touch_px: i64,
    venue: Option<(i64, f64)>,
}

/// Exact replica of `SignalQuoter::depletion_rate` over a reconstructed
/// touch timeline (same 3-rule reference-sample selection over the
/// retained `[t − 250, t]` window, same neutral 0.0 fallbacks) — used only
/// by the audit's ±shift feature reconstruction. `q_now` = the level qty
/// at `t_ms`.
fn recon_depletion(
    hist: &VecDeque<TouchSample>,
    side: Side,
    price_raw: i64,
    t_ms: i64,
    q_now: i64,
) -> f64 {
    let t_ref = t_ms - P6_DEPLETION_WINDOW_MS;
    let mut qty_then: Option<(i64, i64)> = None; // rule 1 — last at/before t_ref
    let mut oldest_in_window: Option<(i64, i64)> = None; // rule 2 — oldest in window
    for s in hist {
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
    let elapsed_ms = t_ms - ts_then;
    if elapsed_ms <= 0 {
        return 0.0;
    }
    (q_now - q_then) as f64 / elapsed_ms as f64
}

/// Pass-2 audit strategy: replays the archive emitting NO actions and
/// resolves [`ReconReq`]s against the book-touch timeline — one sample per
/// book event, exactly what `SignalQuoter::record_touch_snapshot` records,
/// retained only within the trailing [`P6_DEPLETION_WINDOW_MS`] of the
/// earliest unresolved request (memory bounded like the quoter's own
/// `level_hist`; the book stream is strategy-independent, so this replay
/// sees the identical timeline). Resolution semantics: a request with
/// time `t` resolves at the FIRST book event with `ts_ms > t`, from the
/// samples of all events with `ts_ms ≤ t` — the reconstruction is
/// future-blind at `t` by construction (only the LABEL side of the audit
/// experiment spans the placement).
struct TouchRecon {
    reqs: Vec<ReconReq>, // sorted + deduped by (t_ms, side_key, price)
    next_req: usize,
    hist: VecDeque<TouchSample>,
    out: Vec<Option<ReconOut>>, // aligned with reqs
}

impl TouchRecon {
    fn new(mut reqs: Vec<ReconReq>) -> TouchRecon {
        reqs.sort_unstable();
        reqs.dedup();
        let n = reqs.len();
        TouchRecon {
            reqs,
            next_req: 0,
            hist: VecDeque::new(),
            out: vec![None; n],
        }
    }

    /// Resolve every pending request whose reconstruction time equals
    /// `t_ms` from the current (already pruned) window. Called at the
    /// first book event with `ts_ms > t_ms`, so the deque holds exactly
    /// the samples of all events with `ts_ms ≤ t_ms` (the trigger event
    /// and anything after it have NOT been pushed yet).
    fn resolve_group(&mut self, t_ms: i64) {
        while self
            .hist
            .front()
            .is_some_and(|s| s.ts_ms < t_ms - P6_DEPLETION_WINDOW_MS)
        {
            self.hist.pop_front();
        }
        while self.next_req < self.reqs.len() && self.reqs[self.next_req].t_ms == t_ms {
            let req = self.reqs[self.next_req];
            let side = if req.side_key == 0 {
                Side::Bid
            } else {
                Side::Ask
            };
            self.out[self.next_req] = self.hist.back().map(|back| {
                let (touch_px, touch_qty) = match side {
                    Side::Bid => (back.bid_px, back.bid_qty),
                    Side::Ask => (back.ask_px, back.ask_qty),
                };
                let venue = (touch_px == req.price_raw && touch_px != 0).then(|| {
                    (
                        touch_qty,
                        recon_depletion(&self.hist, side, req.price_raw, t_ms, touch_qty),
                    )
                });
                ReconOut { touch_px, venue }
            });
            self.next_req += 1;
        }
    }
}

impl Strategy for TouchRecon {
    fn on_event(&mut self, ctx: &dte_backtester::EventCtx<'_>) -> Vec<Action> {
        let SimEvent::Book { ts_local_ns, .. } = ctx.event else {
            return vec![];
        };
        let ts_ms = ts_local_ns / 1_000_000;
        assert!(
            self.hist.back().is_none_or(|s| s.ts_ms <= ts_ms),
            "audit replay: archive book stream is not ts-nondecreasing"
        );
        // Resolve pending requests strictly BEFORE this event's state:
        // their state-as-of-t must not include this event (t < ts_ms).
        while self.next_req < self.reqs.len() && self.reqs[self.next_req].t_ms < ts_ms {
            self.resolve_group(self.reqs[self.next_req].t_ms);
        }
        // Push this event's touch sample (mirror of `record_touch_snapshot`).
        self.hist.push_back(TouchSample {
            ts_ms,
            bid_px: ctx.book.best_bid().map(|p| p.raw()).unwrap_or(0),
            bid_qty: ctx.book.best_bid_qty().map(|q| q.raw()).unwrap_or(0),
            ask_px: ctx.book.best_ask().map(|p| p.raw()).unwrap_or(0),
            ask_qty: ctx.book.best_ask_qty().map(|q| q.raw()).unwrap_or(0),
        });
        // Prune to the earliest still-pending request's window (samples
        // older than `t_min − 250` can never be needed again — every
        // pending window starts at or after that bound).
        if let Some(r) = self.reqs.get(self.next_req) {
            while self
                .hist
                .front()
                .is_some_and(|s| s.ts_ms < r.t_ms - P6_DEPLETION_WINDOW_MS)
            {
                self.hist.pop_front();
            }
        }
        // Same pathological-rate cap as the quoter (truncation-safe: the
        // lookup falls back to the oldest retained sample).
        while self.hist.len() > P6_LEVEL_HIST_CAP {
            self.hist.pop_front();
        }
        vec![]
    }
}

fn audit_side_key(side: Side) -> u8 {
    match side {
        Side::Bid => 0,
        Side::Ask => 1,
    }
}

/// Look up the reconstruction result for `(t, side, price)`.
fn audit_find_recon(
    reqs: &[ReconReq],
    out: &[Option<ReconOut>],
    t_ms: i64,
    side: Side,
    price_raw: i64,
) -> Option<ReconOut> {
    let key = ReconReq {
        t_ms,
        side_key: audit_side_key(side),
        price_raw,
    };
    let idx = reqs.binary_search(&key).ok()?;
    out[idx]
}

/// One symbol's audit slice: records + the prebuilt ±shift feature
/// variant rows (same order as `recs`). The variant matrices are built
/// while the symbol's extractor-row stream is alive, then only the small
/// per-record results are retained. `fb_*` = venue-fallback counts
/// (variant valid but q_ahead/depletion kept at the decision values
/// because our price was no longer the touch at the reconstruction time).
struct SymAudit {
    sym: String,
    recs: Vec<AuditRec>,
    pre10: Vec<Option<[f64; 6]>>,
    post10: Vec<Option<[f64; 6]>>,
    pre5: Vec<Option<[f64; 6]>>,
    post5: Vec<Option<[f64; 6]>>,
    fb_pre10: usize,
    fb_post10: usize,
    fb_pre5: usize,
    fb_post5: usize,
}

/// Build the audit records for one symbol from the gate-identical sim
/// pass: lifecycle-integrity asserts (Test 1a + 3b) and the modeled
/// FILLED / CANCEL_BEFORE_TOUCH records. Returns (records, class counts).
fn audit_build_records(
    sym: &str,
    sym_idx: usize,
    log: &[PlaceLog],
    fills: &[dte_backtester::FillRecord],
    n_folds: usize,
) -> (Vec<AuditRec>, [usize; P6_N_CLASSES]) {
    assert!(
        log.iter().all(|r| r.fold_idx != usize::MAX),
        "{sym}: placement outside any fold window (bookkeeping bug)"
    );
    // Predicted order ids must be unique — the whole fills join keys on
    // them (`place_idx` would silently overwrite duplicates).
    let mut seen_ids: HashSet<u64> = HashSet::new();
    for r in log {
        assert!(
            seen_ids.insert(r.order_id),
            "{sym}: duplicate predicted order id {}",
            r.order_id
        );
    }
    let filled_ids: HashSet<u64> = fills.iter().map(|f| f.order_id).collect();
    // Every fill must join to a logged placement that actually rested (a
    // fill for a never-resting order would mean the lifecycle bookkeeping
    // — and therefore the labels — is unreliable).
    for id in &filled_ids {
        let rec = log.iter().find(|r| r.order_id == *id);
        assert!(
            rec.is_some_and(|r| r.ever_resting),
            "{sym}: fill record for order {id} has no resting placement — bookkeeping bug"
        );
    }
    let mut by_order: HashMap<u64, Vec<&dte_backtester::FillRecord>> = HashMap::new();
    for f in fills {
        by_order.entry(f.order_id).or_default().push(f);
    }
    let split_fold = n_folds / 2;
    let mut records = Vec::new();
    let mut counts = [0usize; P6_N_CLASSES];
    for r in log {
        let cls = p6_class(r, &filled_ids);
        counts[cls as usize] += 1;
        let (y, is_modeled) = match cls {
            P6Class::Filled => (1u8, true),
            P6Class::CancelBeforeTouch => (0u8, true),
            _ => (0u8, false),
        };
        if !is_modeled {
            continue;
        }
        // --- AUDIT TEST 1(a): feature-window / label-timing integrity ---
        // Suspect #1 (future-shifted features): every feature the
        // placement logged rides on the extractor row axis `ts_ms` — the
        // last row at-or-before the decision event — and the depletion
        // window ends exactly at the decision instant (see the audit
        // section doc comment). The row axis must therefore never exceed
        // the decision time.
        assert!(
            r.decision_ts_ms >= r.ts_ms,
            "AUDIT 1a FAIL [{sym}]: feature row ts {} is NEWER than the decision instant {} — future-shifted features (suspect #1)",
            r.ts_ms, r.decision_ts_ms
        );
        assert!(
            r.depletion_rate.is_finite(),
            "AUDIT 1a [{sym}]: non-finite depletion rate"
        );
        let order_fills = by_order.get(&r.order_id).map(Vec::as_slice).unwrap_or(&[]);
        let mut fill_qty = 0i64;
        let mut first_q_ahead: Option<i64> = None;
        let mut delta_min = i64::MAX;
        for f in order_fills {
            // Labels resolve from trade events strictly after the
            // decision: the sim materializes the place at a LATER event
            // (latency), and only a trade at a materialized order's price
            // can fill it (sim.rs step order: stream apply → materialize
            // → strategy). Assert the ms-floor of that ordering.
            assert!(
                f.ts_ns >= r.decision_ts_ms * 1_000_000,
                "AUDIT 1a FAIL [{sym}]: fill for order {} at {} ns PRECEDES the decision instant {} ms — label resolved from a past event",
                r.order_id, f.ts_ns, r.decision_ts_ms
            );
            // --- AUDIT TEST 3(b): post-only fills must fill at OUR price.
            assert_eq!(
                f.price_raw, r.price_raw,
                "AUDIT 3b CRITICAL [{sym}]: order {} placed at {} FILLED at {} — the sim filled at a different level",
                r.order_id, r.price_raw, f.price_raw
            );
            fill_qty += f.qty_raw;
            if first_q_ahead.is_none() {
                first_q_ahead = Some(f.q_ahead_at_fill);
            }
            delta_min = delta_min.min(f.ts_ns / 1_000_000 - r.decision_ts_ms);
        }
        if cls == P6Class::Filled {
            assert!(
                fill_qty > 0,
                "AUDIT [{sym}]: FILLED order {} has no fill records",
                r.order_id
            );
        } else {
            assert!(
                fill_qty == 0 && !r.was_touched,
                "AUDIT [{sym}]: CANCEL_BEFORE_TOUCH order {} contradicts its lifecycle flags",
                r.order_id
            );
        }
        records.push(AuditRec {
            place: r.clone(),
            sym_idx,
            is_train: r.fold_idx < split_fold,
            y,
            fill_qty_raw: fill_qty,
            first_fill_q_ahead: first_q_ahead,
            fill_delta_ms_min: delta_min,
        });
    }
    (records, counts)
}

/// Feature row of one ±shift variant: the 6 P(Fill) features evaluated at
/// reconstruction time `t_ms` — spread/trade_rate from the chosen
/// extractor row, distance from the reconstructed touch, and
/// q_ahead/depletion EXACTLY re-derived when our price is the touch at
/// `t_ms` (else the DECISION-TIME placement values are kept — a counted
/// fallback that still injects no post-`t` information).
fn audit_variant_row(
    rec: &AuditRec,
    reqs: &[ReconReq],
    recon: &[Option<ReconOut>],
    tick_raw: i64,
    t_ms: i64,
    spread_ticks: f64,
    trade_rate: f64,
) -> Option<([f64; 6], bool)> {
    let rc = audit_find_recon(reqs, recon, t_ms, rec.place.side, rec.place.price_raw)?;
    let distance = if rc.touch_px != 0 {
        (rec.place.price_raw - rc.touch_px).abs() as f64 / tick_raw as f64
    } else {
        0.0 // mirror `log_placement`'s no-touch convention
    };
    let (q_ahead, depletion, fallback) = match rc.venue {
        Some((q, d)) => (q as f64 / 1000.0, d, false),
        None => (
            rec.place.q_ahead_proxy_raw as f64 / 1000.0,
            rec.place.depletion_rate,
            true,
        ),
    };
    Some((
        [
            distance,
            q_ahead,
            rec.place.size_raw as f64 / 1000.0,
            spread_ticks,
            trade_rate,
            depletion,
        ],
        fallback,
    ))
}

/// AUDIT-only extraction stage — the SAME pipeline as [`extract_and_fit`]
/// (extraction → labels → purged walk-forward → per-fold Ridge on the
/// committed control path) but it also returns the retained feature-row
/// stream `(ts_ms, spread_ticks, trade_rate)` the Test-1(b) ±shift
/// variants binary-search over. Deterministic pure functions, so the
/// returned fold specs/models are identical to `extract_and_fit`'s Ridge
/// set (the Huber fits it additionally builds are skipped — they never
/// influenced the Ridge path; the control asserts in the audit pin
/// dataset identity independently).
fn extract_fit_rows(
    files: &[PathBuf],
    tick_raw: i64,
    horizon_ms: i64,
    wf: WfConfig,
    t0: std::time::Instant,
) -> (FoldSpecs, Vec<(i64, f64, f64)>) {
    let fcfg = sym_fcfg(tick_raw);
    let extraction = extract_archive(files, &fcfg).expect("archive extraction");
    println!(
        "  extraction: {} events, {} rows, DQ {:?}, t={:?}",
        extraction.stats.events_read,
        extraction.rows.len(),
        (
            extraction.stats.crc_failures,
            extraction.stats.event_count_mismatches,
            extraction.stats.apply_errors
        ),
        t0.elapsed()
    );
    assert_eq!(extraction.stats.crc_failures, 0);
    let rows: Vec<(i64, f64, f64)> = extraction
        .rows
        .iter()
        .map(|r| (r.ts_ms, r.spread_ticks, r.trade_rate))
        .collect();
    assert!(
        rows.windows(2).all(|w| w[0].0 <= w[1].0),
        "row stream must be ts-nondecreasing (binary-search contract)"
    );
    let labeled = label_rows(&extraction.rows, horizon_ms);
    assert!(labeled.len() > 10_000, "too few labeled rows for the gate");
    drop(extraction); // free the unlabeled row matrix before the sim passes

    let folds = purged_walk_forward(&labeled, wf);
    let mut fold_specs: FoldSpecs = Vec::new();
    for fold in &folds {
        let mut x = Vec::new();
        let mut y = Vec::new();
        for &i in &fold.train_idx {
            x.extend_from_slice(&labeled[i].features);
            y.push(labeled[i].label);
        }
        let n = fold.train_idx.len();
        let model = RidgeModel::fit_ridge(&x, &y, n, dte_alpha::features::N_FEATURES, 1.0);
        let s = labeled[fold.test_idx[0]].ts_ms;
        let e = labeled[*fold.test_idx.last().unwrap()].ts_ms + horizon_ms;
        fold_specs.push((s, e, model));
    }
    assert!(!fold_specs.is_empty(), "no OOS folds");
    (fold_specs, rows)
}

/// One ±shift variant bucket: one optional 6-feature row per record
/// (`None` = the variant is invalid for that placement).
type VariantBucket = Vec<Option<[f64; 6]>>;

/// Prebuild the ±shift variant feature rows for one symbol's records
/// (called while the symbol's extractor-row stream and touch-timeline
/// reconstruction are alive). `pre` = the LAST extractor row with
/// `ts ≤ ts − shift` (state as of the boundary, the quoter's own
/// "latest row" rule); `post` = the FIRST row with `ts ≥ ts + shift`
/// (the spec's post-placement observation). Both the spread/trade_rate
/// source row and the book reconstruction use the SAME row instant, and
/// `None` = the variant is invalid for that placement (row missing or
/// reconstruction unresolvable — the coverage counters). Also returns the
/// two venue-fallback counts (variant valid but q_ahead/depletion kept at
/// the decision values).
fn audit_assemble_variants(
    recs: &[AuditRec],
    rows: &[(i64, f64, f64)],
    reqs: &[ReconReq],
    recon: &[Option<ReconOut>],
    tick_raw: i64,
    shift: i64,
) -> (VariantBucket, VariantBucket, usize, usize) {
    let mut pre = Vec::with_capacity(recs.len());
    let mut post = Vec::with_capacity(recs.len());
    let (mut fb_pre, mut fb_post) = (0usize, 0usize);
    for rec in recs {
        // PRE: last row at-or-before (ts − shift); none → invalid.
        let pre_i = rows.partition_point(|r| r.0 <= rec.place.ts_ms - shift);
        pre.push(if pre_i == 0 {
            None
        } else {
            let (t, sp, tr) = rows[pre_i - 1];
            let row = audit_variant_row(rec, reqs, recon, tick_raw, t, sp, tr);
            if row.is_some_and(|(_, fb)| fb) {
                fb_pre += 1;
            }
            row.map(|(feats, _)| feats)
        });
        // POST: first row at-or-after (ts + shift); none → invalid.
        let post_j = rows.partition_point(|r| r.0 < rec.place.ts_ms + shift);
        post.push(if post_j == rows.len() {
            None
        } else {
            let (t, sp, tr) = rows[post_j];
            let row = audit_variant_row(rec, reqs, recon, tick_raw, t, sp, tr);
            if row.is_some_and(|(_, fb)| fb) {
                fb_post += 1;
            }
            row.map(|(feats, _)| feats)
        });
    }
    (pre, post, fb_pre, fb_post)
}

/// One fitted audit experiment: the EXACT `gate_pfill_calibration`
/// procedure (balanced weighted logistic on the time-ordered first 75 %
/// of the train side + Platt intercept recalibration on the last 25 %;
/// same λ / iters / tol; OOS = later half of the fold windows) on an
/// arbitrary feature matrix over a subset of the pooled records.
struct AuditFit {
    auc: f64,
    /// ECE of the RECALIBRATED probabilities (the gate's verdict metric;
    /// note AUC is invariant to the intercept shift — monotone — so it is
    /// identical for the raw logistic).
    ece: f64,
    n_fit: usize,
    n_calib: usize,
    n_test: usize,
    model: RidgeModel,
    c_corr: f64,
}

/// Fit + OOS-evaluate one audit experiment. `x` is row-major over the
/// record subset `idx` (aligned with the pooled `recs` order). Returns
/// `None` (with the reason printed) when the split is class-degenerate —
/// an audit variant may legitimately degenerate; it is reported, never
/// silently skipped.
fn audit_fit_eval(
    name: &str,
    x: &[f64],
    p: usize,
    idx: &[usize],
    recs: &[AuditRec],
) -> Option<AuditFit> {
    let mut train: Vec<usize> = idx.iter().copied().filter(|&i| recs[i].is_train).collect();
    let test: Vec<usize> = idx.iter().copied().filter(|&i| !recs[i].is_train).collect();
    // Time-order the train side (stable sort on the decision ts; ties keep
    // pool order — the gate's exact convention), then 75/25 fit/calib.
    train.sort_by_key(|&i| recs[i].place.ts_ms);
    let fit_n = train.len() * P6_TRAIN_FIT_SHARE.0 / P6_TRAIN_FIT_SHARE.1;
    let (fit, calib) = train.split_at(fit_n);
    let class_of = |set: &[usize]| {
        let pos = set.iter().filter(|&&i| recs[i].y == 1).count();
        (pos, set.len() - pos)
    };
    let (fit_pos, fit_neg) = class_of(fit);
    let (cal_pos, cal_neg) = class_of(calib);
    let (test_pos, test_neg) = class_of(&test);
    for (what, pos, neg) in [
        ("train-fit", fit_pos, fit_neg),
        ("train-calib", cal_pos, cal_neg),
        ("test", test_pos, test_neg),
    ] {
        if pos == 0 || neg == 0 {
            println!("  [{name}] SKIPPED: {what} split is single-class (pos {pos}, neg {neg})");
            return None;
        }
    }
    let n_fit = fit.len();
    // Balanced class weights on the train-fit frequencies (Σw = N).
    let w_pos = n_fit as f64 / (2.0 * fit_pos as f64);
    let w_neg = n_fit as f64 / (2.0 * fit_neg as f64);
    let mut train_x = Vec::with_capacity(n_fit * p);
    let mut train_y01 = Vec::with_capacity(n_fit);
    let mut train_w = Vec::with_capacity(n_fit);
    for &i in fit {
        train_x.extend_from_slice(&x[i * p..(i + 1) * p]);
        let y = f64::from(recs[i].y);
        train_y01.push(y);
        train_w.push(if y == 1.0 { w_pos } else { w_neg });
    }
    let model = RidgeModel::fit_logistic_weighted(
        &train_x,
        &train_y01,
        &train_w,
        n_fit,
        p,
        P6_LOGISTIC_LAMBDA,
        P6_LOGISTIC_MAX_ITER,
        P6_LOGISTIC_TOL,
    );
    let z_calib: Vec<f64> = calib
        .iter()
        .map(|&i| {
            let row = &x[i * p..(i + 1) * p];
            model.predict(row) - model.intercept
        })
        .collect();
    let y_calib: Vec<f64> = calib.iter().map(|&i| f64::from(recs[i].y)).collect();
    let c_corr = platt_intercept_newton(&z_calib, &y_calib);
    let mut p_recal = Vec::with_capacity(test.len());
    let mut y_test = Vec::with_capacity(test.len());
    for &i in &test {
        let row = &x[i * p..(i + 1) * p];
        p_recal.push(sigmoid(model.predict(row) - model.intercept + c_corr));
        y_test.push(recs[i].y);
    }
    let auc = roc_auc(&p_recal, &y_test);
    let ece = ece(&p_recal, &y_test, 10);
    Some(AuditFit {
        auc,
        ece,
        n_fit,
        n_calib: calib.len(),
        n_test: test.len(),
        model,
        c_corr,
    })
}

/// Rank AUC for ARBITRARY raw feature values — the audit's 1-D ablation
/// metric (`validation::roc_auc` validates p ∈ [0, 1]; raw features are
/// unbounded). Same Mann–Whitney U mid-rank convention as `roc_auc`
/// (cross-class ties count 0.5; a constant feature ⇒ exactly 0.5).
/// Values BELOW the diagonal direction (AUC < 0.5) are informative as-is:
/// 1 − AUC is the flipped-direction AUC.
fn audit_rank_auc(vals: &[f64], y01: &[u8]) -> f64 {
    assert_eq!(vals.len(), y01.len(), "rank auc: length mismatch");
    assert!(
        y01.contains(&1) && y01.contains(&0),
        "rank auc: need both classes"
    );
    let mut idx: Vec<usize> = (0..vals.len()).collect();
    idx.sort_by(|&i, &j| vals[i].total_cmp(&vals[j]));
    let mut ranks = vec![0.0f64; vals.len()];
    let mut start = 0usize;
    while start < idx.len() {
        let mut end = start + 1;
        while end < idx.len() && vals[idx[end]] == vals[idx[start]] {
            end += 1;
        }
        let mid_rank = (start + end + 1) as f64 / 2.0;
        for &i in &idx[start..end] {
            ranks[i] = mid_rank;
        }
        start = end;
    }
    let n_pos = y01.iter().filter(|&&y| y == 1).count();
    let n_neg = y01.len() - n_pos;
    let rank_sum_pos: f64 = (0..y01.len())
        .filter(|&i| y01[i] == 1)
        .map(|i| ranks[i])
        .sum();
    let u = rank_sum_pos - n_pos as f64 * (n_pos as f64 + 1.0) / 2.0;
    u / (n_pos * n_neg) as f64
}

/// Nearest-rank percentile (ceil rule — the file's pinned convention, cf.
/// `var_cvar99`): sorted input, `k = ceil(q·n)` clamped to `1..=n`.
fn audit_pct(sorted: &[i64], q: f64) -> i64 {
    assert!(!sorted.is_empty(), "percentile over an empty distribution");
    let n = sorted.len();
    let k = (((n as f64) * q).ceil() as usize).clamp(1, n);
    sorted[k - 1]
}

/// Print one percentile row (raw units + 0.001-coin lots).
fn audit_print_pcts(name: &str, vals: &[i64]) {
    let mut sorted = vals.to_vec();
    sorted.sort_unstable();
    let q = |v: f64| audit_pct(&sorted, v);
    println!(
        "    {:<34} p10={:>9} p25={:>9} p50={:>9} p75={:>9} p90={:>9}  (lots: {:.1}/{:.1}/{:.1}/{:.1}/{:.1})",
        name,
        q(0.10),
        q(0.25),
        q(0.50),
        q(0.75),
        q(0.90),
        q(0.10) as f64 / 1000.0,
        q(0.25) as f64 / 1000.0,
        q(0.50) as f64 / 1000.0,
        q(0.75) as f64 / 1000.0,
        q(0.90) as f64 / 1000.0,
    );
}

/// LEAKAGE AUDIT of the P(Fill) calibration dataset/model (commissioned by
/// an AUC of 0.826 OOS on the BLIND harness — above the 0.80 HFT suspicion
/// threshold; the H5-fixed harness measures 0.704 and the probes stay as
/// the standing leakage check). One gate-identical dataset
/// build per symbol (same extraction, folds, prod α2 sim pass and
/// FILLED/CANCEL_BEFORE_TOUCH taxonomy as [`gate_pfill_calibration`]), a
/// second future-blind touch-timeline replay per symbol for the ±shift
/// feature reconstruction, then the three probes (temporal integrity
/// pre/at/post refits, feature ablation, label/sim-mechanics sanity).
/// All verdicts PRINTED; mechanical asserts guard dataset identity (fill
/// records == the `DTE_CONTROL_JSON` `fills` env pin — 3732 on the
/// H5-fixed harness; absent env → loud
/// measure-and-print notice) and the
/// Test-1(a) integrity properties.
#[test]
#[ignore = "P(Fill) LEAKAGE AUDIT — needs the FROZEN archive: DTE_ARCHIVE_DIR=<frozen_v07 abs path>"]
fn gate_pfill_audit() {
    let t0 = std::time::Instant::now();
    let root = std::path::PathBuf::from(
        std::env::var("DTE_ARCHIVE_DIR").unwrap_or_else(|_| "data/frozen_v07".into()),
    );
    let horizon_ms = 250;
    let wf = WfConfig {
        train_rows: 60_000,
        test_rows: 10_000,
        embargo_ms: 500,
        label_horizon_ms: horizon_ms,
    };
    let sim_cfg = SimConfig::default();

    let mut syms: Vec<SymAudit> = Vec::new();
    let mut pooled_counts = [0usize; P6_N_CLASSES];
    let mut total_placements = 0usize;
    let mut total_fill_records = 0usize;

    for (sym_idx, &(sym_dir, tick_raw)) in SYMBOLS.iter().enumerate() {
        println!("=== {sym_dir} ===");
        let files = sym_files(&root, sym_dir);
        // Pass 1 — the gate-identical dataset build (rows retained).
        let (fold_specs, rows) = extract_fit_rows(&files, tick_raw, horizon_ms, wf, t0);
        let offset_ms = cal_offset_ms(&files);
        let mut strat = SignalQuoter::new(
            QuoterCfg::prod(2.0),
            sym_fcfg(tick_raw),
            fold_specs
                .iter()
                .map(|(s, e, m)| (s + offset_ms, e + offset_ms, m.clone()))
                .collect(),
        );
        let report = dte_backtester::run_archive(&files, &mut strat, &sim_cfg).expect("sim runs");
        let log: Vec<PlaceLog> = strat.tele.places_log.lock().expect("places log").clone();
        assert_h5_feed_parity(&strat.tele, rows.len(), &format!("{sym_dir} audit pass 1"));
        drop(strat);
        total_placements += log.len();
        total_fill_records += report.fills.len();

        let (recs, counts) =
            audit_build_records(sym_dir, sym_idx, &log, &report.fills, fold_specs.len());
        for (ci, &c) in counts.iter().enumerate() {
            pooled_counts[ci] += c;
        }
        println!(
            "  placements={} filled={} cancel_before_touch={} cancel_after_touch={} rejected={} still_resting={} fill_records={}",
            log.len(),
            counts[P6Class::Filled as usize],
            counts[P6Class::CancelBeforeTouch as usize],
            counts[P6Class::CancelAfterTouch as usize],
            counts[P6Class::Rejected as usize],
            counts[P6Class::StillResting as usize],
            report.fills.len(),
        );

        // Pass 2 — future-blind touch-timeline replay resolving the ±shift
        // reconstruction requests (reconstruction instant = the chosen
        // extractor row's ts, for both the primary and fallback shifts).
        let mut reqs: Vec<ReconReq> = Vec::new();
        for rec in &recs {
            for &shift in &[P6_AUDIT_SHIFT_MS, P6_AUDIT_SHIFT_FALLBACK_MS] {
                let pre_i = rows.partition_point(|r| r.0 <= rec.place.ts_ms - shift);
                if pre_i > 0 {
                    reqs.push(ReconReq {
                        t_ms: rows[pre_i - 1].0,
                        side_key: audit_side_key(rec.place.side),
                        price_raw: rec.place.price_raw,
                    });
                }
                let post_j = rows.partition_point(|r| r.0 < rec.place.ts_ms + shift);
                if post_j < rows.len() {
                    reqs.push(ReconReq {
                        t_ms: rows[post_j].0,
                        side_key: audit_side_key(rec.place.side),
                        price_raw: rec.place.price_raw,
                    });
                }
            }
        }
        let mut recon_pass = TouchRecon::new(reqs);
        dte_backtester::run_archive(&files, &mut recon_pass, &sim_cfg)
            .expect("audit reconstruction replay runs");
        let (pre10, post10, fb_pre10, fb_post10) = audit_assemble_variants(
            &recs,
            &rows,
            &recon_pass.reqs,
            &recon_pass.out,
            tick_raw,
            P6_AUDIT_SHIFT_MS,
        );
        let (pre5, post5, fb_pre5, fb_post5) = audit_assemble_variants(
            &recs,
            &rows,
            &recon_pass.reqs,
            &recon_pass.out,
            tick_raw,
            P6_AUDIT_SHIFT_FALLBACK_MS,
        );
        println!(
            "  recon requests: {} (unresolved {}), t={:?}",
            recon_pass.reqs.len(),
            recon_pass.out.iter().filter(|o| o.is_none()).count(),
            t0.elapsed()
        );
        syms.push(SymAudit {
            sym: sym_dir.to_string(),
            recs,
            pre10,
            post10,
            pre5,
            post5,
            fb_pre10,
            fb_post10,
            fb_pre5,
            fb_post5,
        });
    }

    // --- pooled dataset ---------------------------------------------------
    let mut recs: Vec<AuditRec> = Vec::new();
    let mut rec_offsets = Vec::with_capacity(syms.len());
    for s in &syms {
        rec_offsets.push(recs.len());
        recs.extend(s.recs.iter().cloned());
    }
    let n_recs = recs.len();
    let all_idx: Vec<usize> = (0..n_recs).collect();
    // Pooled `at` design matrix (the logged placement features).
    let mut at_x = Vec::with_capacity(n_recs * 6);
    for r in &recs {
        at_x.extend_from_slice(&r.place.features());
    }

    println!("=== P(FILL) LEAKAGE AUDIT (frozen snapshot, pooled 3 symbols, prod α2) ===");
    println!(
        "placements={} fill_records={} (dataset-identity pin = DTE_CONTROL_JSON `fills` = 3732 on the H5-fixed harness) t={:?}",
        total_placements,
        total_fill_records,
        t0.elapsed()
    );
    println!(
        "classes (pooled): filled={} cancel_before_touch={} cancel_after_touch={} | excluded: rejected={} still_resting={}",
        pooled_counts[P6Class::Filled as usize],
        pooled_counts[P6Class::CancelBeforeTouch as usize],
        pooled_counts[P6Class::CancelAfterTouch as usize],
        pooled_counts[P6Class::Rejected as usize],
        pooled_counts[P6Class::StillResting as usize],
    );
    println!(
        "modeled records: {} (train {} / test {}) — OOS split = later half of the fold windows (gate-identical)",
        n_recs,
        recs.iter().filter(|r| r.is_train).count(),
        recs.iter().filter(|r| !r.is_train).count(),
    );

    // --- TEST 1(a): temporal integrity — asserts ran inside the builder ---
    println!("--- TEST 1a: temporal integrity (by construction) ---");
    let deltas: Vec<i64> = recs
        .iter()
        .filter(|r| r.y == 1)
        .map(|r| r.fill_delta_ms_min)
        .collect();
    let same_ms = deltas.iter().filter(|&&d| d == 0).count();
    let min_pos = deltas.iter().copied().filter(|&d| d > 0).min();
    let max_delta = deltas.iter().copied().max().unwrap_or(0);
    println!(
        "PASS: per-placement asserts (row axis ≤ decision; depletion window ends at the decision; fill ts ≥ decision·1e6; fill price == placed price) held for all {n_recs} modeled records"
    );
    println!(
        "label timing: fills at the SAME ms as the decision = {}/{}; earliest strictly-later fill delta = {:?} ms; max delta = {max_delta} ms (ordering is strict in ns — sim materializes the place at a LATER event)",
        same_ms,
        deltas.len(),
        min_pos,
    );

    // --- TEST 1(b): ±shift empirical test ---------------------------------
    println!("--- TEST 1b: ±shift feature variants (pre / at / post) ---");
    let bucket = |get: fn(&SymAudit) -> &Vec<Option<[f64; 6]>>, fbs: fn(&SymAudit) -> usize| {
        let mut idx = Vec::new();
        // Row-major over the POOLED record order (invalid rows stay zero —
        // they are never selected): `audit_fit_eval` indexes by the global
        // record index.
        let mut x = vec![0.0f64; n_recs * 6];
        let mut fb = 0usize;
        for (si, s) in syms.iter().enumerate() {
            fb += fbs(s);
            for (ri, row) in get(s).iter().enumerate() {
                if let Some(row) = row {
                    let gi = rec_offsets[si] + ri;
                    x[gi * 6..(gi + 1) * 6].copy_from_slice(row);
                    idx.push(gi);
                }
            }
        }
        (idx, x, fb)
    };
    let (pre_idx10, pre_x10, _fb_pre10) = bucket(|s| &s.pre10, |s| s.fb_pre10);
    let (post_idx10, post_x10, fb_post10) = bucket(|s| &s.post10, |s| s.fb_post10);
    let (pre_idx5, pre_x5, _fb_pre5) = bucket(|s| &s.pre5, |s| s.fb_pre5);
    let (post_idx5, post_x5, fb_post5) = bucket(|s| &s.post5, |s| s.fb_post5);
    let n_post10 = post_idx10.len();
    let n_post5 = post_idx5.len();
    let cov10 = n_post10 as f64 / n_recs.max(1) as f64;
    let cov5 = n_post5 as f64 / n_recs.max(1) as f64;
    let (shift_used, pre_idx, pre_x, post_idx, post_x, fb_post, note) = if cov10
        >= P6_AUDIT_COVERAGE_FLOOR
    {
        (
            P6_AUDIT_SHIFT_MS,
            pre_idx10,
            pre_x10,
            post_idx10,
            post_x10,
            fb_post10,
            String::new(),
        )
    } else {
        (
            P6_AUDIT_SHIFT_FALLBACK_MS,
            pre_idx5,
            pre_x5,
            post_idx5,
            post_x5,
            fb_post5,
            format!(
                " LOW COVERAGE at ±{} ms ({:.1}% < {:.0}% floor) — lowered to ±{} ms per the audit spec (coverage there: {:.1}%)",
                P6_AUDIT_SHIFT_MS,
                cov10 * 100.0,
                P6_AUDIT_COVERAGE_FLOOR * 100.0,
                P6_AUDIT_SHIFT_FALLBACK_MS,
                cov5 * 100.0,
            ),
        )
    };
    println!(
        "post-variant coverage: ±10 ms → {}/{} ({:.1}%), ±5 ms → {}/{} ({:.1}%); venue-fallback rows in the chosen post bucket = {fb_post} (q_ahead/depletion kept at decision values — no post-t information).{}",
        n_post10,
        n_recs,
        cov10 * 100.0,
        n_post5,
        n_recs,
        cov5 * 100.0,
        note,
    );
    let fit_pre = audit_fit_eval("pre", &pre_x, 6, &pre_idx, &recs);
    let fit_at = audit_fit_eval("at", &at_x, 6, &all_idx, &recs);
    let fit_post = audit_fit_eval("post", &post_x, 6, &post_idx, &recs);
    println!("variant fit rows at shift = ±{shift_used} ms (pre uses the LAST row ≤ ts − shift, post the FIRST row ≥ ts + shift — the book reconstruction reads state at that row's instant):");
    println!(
        "  {:<12} {:>8} {:>7} {:>8} {:>8}",
        "variant", "n_used", "n_test", "AUC", "ECE"
    );
    for (name, f) in [("pre", &fit_pre), ("at(0)", &fit_at), ("post", &fit_post)] {
        match f {
            Some(f) => println!(
                "  {:<12} {:>8} {:>7} {:>8.4} {:>8.4}",
                name,
                f.n_fit + f.n_calib,
                f.n_test,
                f.auc,
                f.ece
            ),
            None => println!("  {name:<12} SKIPPED (degenerate split)"),
        }
    }
    let future_flow = match (&fit_pre, &fit_at, &fit_post) {
        (Some(a), Some(b), Some(c)) => {
            let ff = c.auc > a.auc + P6_AUDIT_FUTURE_DELTA && c.auc > b.auc + P6_AUDIT_FUTURE_DELTA;
            let anchored =
                b.auc > a.auc + P6_AUDIT_FUTURE_DELTA && b.auc > c.auc + P6_AUDIT_FUTURE_DELTA;
            println!(
                "DIAGNOSIS: AUC(pre)={:.4} AUC(at)={:.4} AUC(post)={:.4} → {}",
                a.auc,
                b.auc,
                c.auc,
                if ff {
                    "FUTURE-FLOW SIGNATURE — information lives in post-placement state (suspects #1/#3 CONFIRMED)"
                } else if anchored {
                    "DECISION-ANCHORED — information peaks exactly at the decision instant and decays SYMMETRICALLY ±shift (features move fast within the window, but the post-placement state knows LESS than the decision-time state — the opposite of backward flow; suspect #1 REJECTED)"
                } else {
                    "temporally local — queue/spread move slower than the shift; no backward-flow signature (suspect #1 WEAKENED)"
                }
            );
            ff
        }
        _ => {
            println!("DIAGNOSIS: UNAVAILABLE — a variant fit degenerated");
            false
        }
    };

    // --- TEST 2: ablation ---------------------------------------------------
    println!("--- TEST 2: feature ablation (same split/weights/recalibration) ---");
    // Feature census first: constant features carry no information and
    // make subset comparisons degenerate — report them explicitly.
    for (j, fname) in P6_FEATURE_NAMES.iter().enumerate() {
        let mut vals: Vec<f64> = recs.iter().map(|r| r.place.features()[j]).collect();
        vals.sort_by(f64::total_cmp);
        vals.dedup();
        let (min, max) = (
            recs.iter()
                .map(|r| r.place.features()[j])
                .fold(f64::INFINITY, f64::min),
            recs.iter()
                .map(|r| r.place.features()[j])
                .fold(f64::NEG_INFINITY, f64::max),
        );
        println!(
            "  feature[{j}] {:<18} distinct={:>6} min={:>10.4} max={:>10.4}{}",
            fname,
            vals.len(),
            min,
            max,
            if vals.len() == 1 {
                "  (CONSTANT — carries no ranking information)"
            } else {
                ""
            },
        );
    }
    let subsets: [(&str, &[usize]); 4] = [
        ("full-6", &[0, 1, 2, 3, 4, 5]),
        ("minus-depletion(5)", &[0, 1, 2, 3, 4]),
        ("geometry(dist,size,spread)", &[0, 2, 3]),
        ("queue(dist,q_ahead,depl)", &[0, 1, 5]),
    ];
    let mut ablation: Vec<(&str, Option<f64>)> = Vec::new();
    for (name, cols) in &subsets {
        let p = cols.len();
        let mut x = Vec::with_capacity(n_recs * p);
        for r in &recs {
            let f = r.place.features();
            for &c in cols.iter() {
                x.push(f[c]);
            }
        }
        let fit = audit_fit_eval(name, &x, p, &all_idx, &recs);
        if let Some(f) = &fit {
            println!(
                "  {:<26} (p={p}) AUC={:.4} ECE(recal)={:.4} n_test={}",
                name, f.auc, f.ece, f.n_test
            );
        }
        ablation.push((name, fit.map(|f| f.auc)));
    }
    // 1-D ablation: raw feature value alone, AUC of the value on the SAME
    // OOS test records (no fitting — a constant feature scores exactly 0.5;
    // AUC < 0.5 = the feature ranks fills LOWER, i.e. 1−AUC is its flipped
    // discrimination).
    let test_idx: Vec<usize> = all_idx
        .iter()
        .copied()
        .filter(|&i| !recs[i].is_train)
        .collect();
    let y_test1d: Vec<u8> = test_idx.iter().map(|&i| recs[i].y).collect();
    println!(
        "  1-D raw-value AUC on the same OOS test records ({} records, no fitting):",
        test_idx.len()
    );
    for (j, fname) in P6_FEATURE_NAMES.iter().enumerate() {
        let vals: Vec<f64> = test_idx
            .iter()
            .map(|&i| recs[i].place.features()[j])
            .collect();
        println!(
            "    {:<18} AUC={:.4}",
            fname,
            audit_rank_auc(&vals, &y_test1d)
        );
    }
    let get_auc = |name: &str| {
        ablation
            .iter()
            .find(|(n, _)| *n == name)
            .and_then(|(_, v)| *v)
    };
    let (auc_full, auc_geom, auc_queue) = (
        get_auc("full-6"),
        get_auc("geometry(dist,size,spread)"),
        get_auc("queue(dist,q_ahead,depl)"),
    );
    match (auc_full, auc_geom, auc_queue) {
        (Some(af), Some(ag), Some(aq)) => {
            let d = aq - ag;
            println!(
                "VERDICT 2: geometry-only AUC={ag:.4} vs full AUC={af:.4} (Δ={:+.4}); queue AUC={aq:.4} adds {d:+.4} over geometry → {}",
                af - ag,
                if ag >= af - 0.01 {
                    "the model reads GEOMETRY (suspect #2's \"geometry, not queue\")"
                } else if d >= P6_AUDIT_MATERIAL_DELTA {
                    "queue features carry REAL microstructure info (≥ +0.03 over geometry)"
                } else {
                    "queue features add little over geometry (Δ < +0.03)"
                }
            );
        }
        _ => println!("VERDICT 2: UNAVAILABLE — an ablation fit degenerated"),
    }

    // --- TEST 2(b): per-feature LOO / LOI -----------------------------------
    // (2026-12-12) The subsets above localize the information by feature
    // FAMILY; this localizes it per feature: drop one column
    // (leave-one-out — what does the fit lose without it?) and keep one
    // (leave-one-in — what does it carry alone?), under the same split /
    // weights / recalibration as every other audit fit. A LOO loss ≤ 0
    // means the fit did not need the column.
    println!("--- TEST 2b: per-feature leave-one-out / leave-one-in (same split/weights/recalibration) ---");
    let design = |cols: &[usize]| -> Vec<f64> {
        let mut x = Vec::with_capacity(n_recs * cols.len());
        for r in &recs {
            let f = r.place.features();
            x.extend(cols.iter().map(|&c| f[c]));
        }
        x
    };
    let show = |f: &Option<AuditFit>| match f {
        Some(f) => format!("{:.4} (n_test {})", f.auc, f.n_test),
        None => "SKIPPED (degenerate split)".to_string(),
    };
    let mut marginal: Vec<(f64, &str)> = Vec::new();
    for (j, fname) in P6_FEATURE_NAMES.iter().enumerate() {
        let loo_cols: Vec<usize> = (0..6).filter(|&c| c != j).collect();
        let fit_loo = audit_fit_eval(
            &format!("loo-{fname}"),
            &design(&loo_cols),
            5,
            &all_idx,
            &recs,
        );
        let fit_loi = audit_fit_eval(&format!("loi-{fname}"), &design(&[j]), 1, &all_idx, &recs);
        let delta = match (auc_full, fit_loo.as_ref()) {
            (Some(af), Some(fl)) => {
                marginal.push((af - fl.auc, fname));
                format!(" [{:+.4} vs full-6]", fl.auc - af)
            }
            _ => String::new(),
        };
        println!(
            "  {fname:<18} LOO AUC {}{delta} | LOI AUC {}",
            show(&fit_loo),
            show(&fit_loi)
        );
    }
    match (auc_full, marginal.len()) {
        (Some(af), 6) => {
            // `marginal` = (full-6 AUC − LOO AUC, feature): positive = the
            // fit lost AUC without the column, negative = dropping it helped.
            let n_cost = marginal.iter().filter(|m| m.0 > 0.0).count();
            let costliest = marginal
                .iter()
                .filter(|m| m.0 > 0.0)
                .max_by(|a, b| a.0.total_cmp(&b.0));
            let best_drop = marginal.iter().min_by(|a, b| a.0.total_cmp(&b.0));
            let cost_text = match costliest {
                Some(c) => format!("largest cost: {} ({:+.4} AUC)", c.1, -c.0),
                None => "no column costs AUC".to_string(),
            };
            let gain_text = match best_drop {
                Some(g) if g.0 < 0.0 => {
                    format!("largest gain from dropping: {} ({:+.4} AUC)", g.1, -g.0)
                }
                _ => "no drop gains AUC".to_string(),
            };
            println!(
                "VERDICT 2b: {n_cost} of 6 features cost AUC when dropped (full-6 {af:.4}); {cost_text}; {gain_text}"
            );
            println!("  reading: a near-zero LOO change means the column is redundant GIVEN the others (a correlated column carries it, or it carries nothing); the LOI AUC's distance from 0.5 is what it carries alone");
        }
        _ => println!("VERDICT 2b: UNAVAILABLE — the full-6 fit degenerated"),
    }

    // --- TEST 3(a): q_ahead distributions -----------------------------------
    println!("--- TEST 3a: q_ahead distributions (queue-threshold detector probe) ---");
    let filled_proxy: Vec<i64> = recs
        .iter()
        .filter(|r| r.y == 1)
        .map(|r| r.place.q_ahead_proxy_raw)
        .collect();
    let filled_qaf: Vec<i64> = recs.iter().filter_map(|r| r.first_fill_q_ahead).collect();
    let cbt_proxy: Vec<i64> = recs
        .iter()
        .filter(|r| r.y == 0)
        .map(|r| r.place.q_ahead_proxy_raw)
        .collect();
    println!("  FILLED orders ({}):", filled_proxy.len());
    audit_print_pcts("place-time q_ahead_proxy (raw)", &filled_proxy);
    audit_print_pcts("q_ahead_at_fill of FIRST fill (raw)", &filled_qaf);
    println!("  CANCEL_BEFORE_TOUCH orders ({}):", cbt_proxy.len());
    audit_print_pcts("place-time q_ahead_proxy (raw)", &cbt_proxy);
    let zero_fill = filled_proxy.iter().filter(|&&v| v == 0).count();
    let tiny_fill = filled_proxy.iter().filter(|&&v| v <= 5_000).count();
    let zero_cbt = cbt_proxy.iter().filter(|&&v| v == 0).count();
    let share_zero_fill = zero_fill as f64 / filled_proxy.len().max(1) as f64;
    let med_fill = audit_pct(
        &{
            let mut v = filled_proxy.clone();
            v.sort_unstable();
            v
        },
        0.50,
    );
    let med_cbt = audit_pct(
        &{
            let mut v = cbt_proxy.clone();
            v.sort_unstable();
            v
        },
        0.50,
    );
    println!(
        "  FILLED with place-time q_ahead == 0: {}/{} ({:.1}%); ≤ 5000 raw (0.005 coin): {}/{} ({:.1}%) | CANCEL_BEFORE_TOUCH with q_ahead == 0: {}/{} ({:.1}%)",
        zero_fill,
        filled_proxy.len(),
        share_zero_fill * 100.0,
        tiny_fill,
        filled_proxy.len(),
        tiny_fill as f64 / filled_proxy.len().max(1) as f64 * 100.0,
        zero_cbt,
        cbt_proxy.len(),
        zero_cbt as f64 / cbt_proxy.len().max(1) as f64 * 100.0,
    );
    let queue_threshold = share_zero_fill >= 0.90 && med_cbt > med_fill * 10;
    println!(
        "VERDICT 3a: {} (FILLED median proxy {med_fill} vs CANCEL_BEFORE_TOUCH median {med_cbt}; ≥90%-at-zero + 10× median gap would mean a queue-threshold detector, suspect #2)",
        if queue_threshold {
            "QUEUE-THRESHOLD DETECTOR — the model reads \"was the queue already empty\""
        } else {
            "NOT a pure queue-threshold detector on these numbers"
        },
    );

    // --- TEST 3(b): fill price == placed price (asserted in the builder) ---
    println!("--- TEST 3b: fill price == placed price ---");
    println!(
        "PASS: all {total_fill_records} fill records joined to placements carry fill.price_raw == placement.price_raw (post-only fills AT our level; sim.rs `deplete` only touches orders with price == trade price) — price mismatches: 0"
    );

    // --- TEST 3(c): touch ≠ fill (sim mechanics) — existing coverage -------
    println!("--- TEST 3c: touch ≠ fill (sim mechanics) ---");
    println!(
        "COVERED by existing gate `level_recreate_resets_priority` (crates/backtester/tests/simulator_gates.rs): q_ahead 70, trade of 20 AT our price → NO fill asserted (fills.len()==1 comes solely from the second trade) and q_ahead depleted to 50, proven by q_ahead_at_fill==50 on the subsequent fill. The fill-on-sufficient-volume side is `queue_position_fifo_depletion` (trade 30 vs venue 10 → fill 20 @ q_ahead_at_fill 10); the mass-cancel clamp is `partial_level_decrease_clamps_q_ahead`. No duplicate added."
    );

    // --- TEST 3(d): top-p manual sample ------------------------------------
    println!("--- TEST 3d: top-p manual sample (full model, highest predicted p) ---");
    if let Some(fa) = &fit_at {
        let mut ranked: Vec<(f64, usize)> = all_idx
            .iter()
            .map(|&i| {
                let row = &at_x[i * 6..(i + 1) * 6];
                (
                    sigmoid(fa.model.predict(row) - fa.model.intercept + fa.c_corr),
                    i,
                )
            })
            .collect();
        ranked.sort_by(|a, b| b.0.total_cmp(&a.0));
        println!(
            "  {:<2} {:<6} {:<13} {:<4} {:<9} {:>7} {:>8} {:>10} {:>9} {:>6} {:<17} {:>7} {:<5}",
            "#",
            "sym",
            "ts_ms",
            "side",
            "price",
            "dist",
            "q_ahead",
            "depletion",
            "p_pred",
            "y",
            "outcome",
            "fill_qty",
            "split"
        );
        for (k, &(p, i)) in ranked.iter().take(10).enumerate() {
            let r = &recs[i];
            let f = r.place.features();
            println!(
                "  {:<2} {:<6} {:<13} {:<4} {:<9} {:>7.1} {:>8.1} {:>10.3} {:>9.4} {:>6} {:<17} {:>7} {:<5}",
                k + 1,
                syms[r.sym_idx].sym,
                r.place.ts_ms,
                match r.place.side { Side::Bid => "bid", Side::Ask => "ask" },
                r.place.price_raw,
                f[0],
                f[1],
                f[5],
                p,
                r.y,
                if r.y == 1 { "FILLED" } else { "CANCEL_BEFORE_TOUCH" },
                r.fill_qty_raw,
                if r.is_train { "train" } else { "TEST" },
            );
        }
    }

    // --- FINAL VERDICT ------------------------------------------------------
    println!("=== FINAL AUDIT VERDICT ===");
    let geometry_dominates = match (auc_full, auc_geom) {
        (Some(af), Some(ag)) => ag >= af - 0.01,
        _ => false,
    };
    if future_flow {
        println!(
            "LEAK FOUND (suspect #1/#3): the ±shift experiment shows post-placement state predicts the label — the \"fill\" label is largely the geometry of the immediate future; do not trust the 0.826."
        );
    } else if queue_threshold {
        println!(
            "SUSPECT (suspect #2): no backward feature flow, but the model is a queue-threshold detector — fills happen when q_ahead ≈ 0 at place time; the AUC reflects that tautology, not learned microstructure."
        );
    } else if geometry_dominates {
        println!(
            "SUSPECT (suspect #2, weak form): geometry alone matches the full model — the queue features add nothing; the information is price-distance/spread (interpretability caveat, not leakage)."
        );
    } else {
        println!(
            "CLEAN — no temporal leakage signature (Test 1), the queue features carry material information (Test 2), fills happen at our price with non-degenerate queue geometry (Test 3); the AUC is achieved by temporally-local features. Remaining caveat: the OOS split shares one archive window — cross-day validation would be the next honesty step."
        );
    }
    println!(
        "control: pooled fill records = {total_fill_records} (env-pinned per campaign — 3732 on the H5-fixed harness), t={:?}",
        t0.elapsed()
    );

    // Mechanical asserts: dataset identity with the number under audit
    // (a deviation means the audit is describing a different dataset),
    // plus dataset sanity. The Test-1(a)/3(b) integrity asserts live in
    // `audit_build_records` and have already held by reaching this line.
    // REWORK CAMPAIGN CONTRACT: the identity pin is env-carried
    // (DTE_CONTROL_JSON key `fills` = 3732 on the H5-fixed harness) —
    // absent env → loud measure-and-print notice, no pin.
    control_pin().assert_fills(total_fill_records, "gate_pfill_audit");
    assert!(n_recs > 0, "empty audit dataset");
    assert!(
        pooled_counts[P6Class::Filled as usize] > 0
            && pooled_counts[P6Class::CancelBeforeTouch as usize] > 0,
        "audit dataset needs both modeled classes"
    );
}

// --- REWORK WORKSTREAM 2: TFA (Toxic Flow Avoidance) A/B -------------------

/// One gate_tfa_ab table row: per-symbol or pooled metrics of ONE arm.
struct TfaRow {
    arm: &'static str,
    sym: String,
    /// Raw per-second OOS series (existing convention).
    raw: Vec<f64>,
    /// Position-neutral CAPTURE series ([`capture_series`] — primary).
    cap: Vec<f64>,
    fills: usize,
    cooldowns: i64,
    markouts: i64,
}

impl TfaRow {
    fn print_row(&self, last_mean: Option<f64>) {
        println!(
            "{:<5} {:<6} {:>9.3} {:>9.3} {:>12.4} {:>12.4} {:>7} {:>9} {:>9} {:>9}",
            self.arm,
            self.sym,
            sharpe(&self.raw),
            sharpe(&self.cap),
            max_drawdown(&self.raw) / RAW_QUOTE_PER_USDT,
            max_drawdown(&self.cap) / RAW_QUOTE_PER_USDT,
            self.fills,
            self.cooldowns,
            self.markouts,
            match last_mean {
                Some(m) => format!("{m:.4}"),
                None => "-".to_string(),
            },
        );
    }
}

/// TFA (Toxic Flow Avoidance) v1 A/B measurement (REWORK WORKSTREAM 2):
/// the prod α2 config with the REAL ridge-fold models, TFA OFF vs ON, on
/// the FROZEN snapshot. This measures the RISK OVERLAY, not the signal —
/// the same folds/models feed both arms, so every delta is the overlay's.
///
/// Arms:
/// * `OFF` — [`QuoterCfg::prod`] verbatim (TFA `None`): the committed
///   control path. Mechanical asserts pin it: (a) a per-symbol rerun
///   determinism probe (bit-identical `SimReport`), (b) pooled fills /
///   Sharpe == the `DTE_CONTROL_JSON` control (fills 3732 / `sharpe_trunc`
///   −35.046 — this gate's truncate-to-shortest pooling, see the file
///   header; absent env → loud measure-and-print notice, no pin) — the TFA-OFF
///   path must remain
///   bit-identical to the pre-TFA control.
/// * `ON` — the same config with `tfa_markout_threshold = Some(0.0)` (the
///   reviewer's "mark_out < 0 → cancel" rule; M = 20 fill mark-outs,
///   Δ = 100 ms, cooldown 2000 ms — the v1 defaults).
///
/// Per symbol AND pooled (truncate-to-shortest pooling between arms): raw
/// Sharpe, CAPTURE Sharpe (rework primary metric), raw/capture maxDD
/// (USDT), fills, cooldown entries, recorded mark-outs, final rolling
/// mean. Same seed/noise specs are NOT needed — both arms run the real
/// models deterministically; the only difference is the overlay.
///
/// ```sh
/// DTE_ARCHIVE_DIR="C:/Users/Pashtet/Desktop/dte-htf/data/frozen_v07" \
///   DTE_CONTROL_JSON='{"fills":3732,"sharpe":-33.338,"sharpe_trunc":-35.046}' \
///   cargo test --release -j 2 --test gate_ridge_oos -- --ignored --nocapture gate_tfa_ab
/// ```
/// (run from the workspace root; NEVER `data/live` — a recorder is
/// writing to it).
#[test]
#[ignore = "TFA A/B — needs the FROZEN archive: DTE_ARCHIVE_DIR=<frozen_v07 abs path>"]
fn gate_tfa_ab() {
    let t0 = std::time::Instant::now();
    // FROZEN snapshot by default — the live archive is being written to.
    let root = std::path::PathBuf::from(
        std::env::var("DTE_ARCHIVE_DIR").unwrap_or_else(|_| "data/frozen_v07".into()),
    );
    let pin = control_pin();
    let horizon_ms = 250;
    let wf = WfConfig {
        train_rows: 60_000,
        test_rows: 10_000,
        embargo_ms: 500,
        label_horizon_ms: horizon_ms,
    };
    let sim_cfg = SimConfig::default();
    // ON arm: the reviewer-rule threshold 0.0 + the v1 defaults.
    let on_cfg = QuoterCfg {
        tfa_markout_threshold: Some(0.0),
        ..QuoterCfg::prod(2.0)
    };
    println!(
        "TFA v1 arm: threshold=0.0 M={} horizon={}ms cooldown={}ms",
        on_cfg.tfa_markout_window, on_cfg.tfa_markout_horizon_ms, on_cfg.tfa_cooldown_ms
    );

    let mut rows: Vec<TfaRow> = Vec::new();

    for (sym_dir, tick_raw) in SYMBOLS {
        println!("=== {sym_dir} ===");
        let files = sym_files(&root, sym_dir);
        let (fold_specs, _huber_specs, _n_labeled, n_rows, _events, mid_rows) =
            extract_and_fit(&files, tick_raw, horizon_ms, wf, t0);
        let windows: Vec<(i64, i64)> = fold_specs.iter().map(|(s, e, _)| (*s, *e)).collect();
        let windows = active_windows(&windows, &mid_rows);
        let offset_ms = cal_offset_ms(&files);
        let mk = |cfg: QuoterCfg| {
            SignalQuoter::new(
                cfg,
                sym_fcfg(tick_raw),
                fold_specs
                    .iter()
                    .map(|(s, e, m)| (s + offset_ms, e + offset_ms, m.clone()))
                    .collect(),
            )
        };
        let run = |cfg: QuoterCfg| -> (dte_backtester::SimReport, std::sync::Arc<Tele>) {
            let mut s = mk(cfg);
            let report = dte_backtester::run_archive(&files, &mut s, &sim_cfg).expect("sim runs");
            let tele = s.tele.clone();
            (report, tele)
        };

        // OFF arm — the committed control path, run TWICE: the second run
        // is the determinism probe (bit-identical report).
        let (rep_off, tele_off) = run(QuoterCfg::prod(2.0));
        let (rep_off2, _) = run(QuoterCfg::prod(2.0));
        assert_eq!(
            rep_off, rep_off2,
            "{sym_dir}: TFA-OFF determinism probe failed (rerun diverged)"
        );
        assert_h5_feed_parity(&tele_off, n_rows, &format!("{sym_dir} TFA OFF"));
        let off_markouts = tele_off
            .tfa_markouts
            .load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(
            off_markouts, 0,
            "{sym_dir}: OFF arm must record no mark-outs (TFA dead path)"
        );

        // ON arm.
        let (rep_on, tele_on) = run(on_cfg.clone());
        assert_h5_feed_parity(&tele_on, n_rows, &format!("{sym_dir} TFA ON"));
        let on_markouts = tele_on
            .tfa_markouts
            .load(std::sync::atomic::Ordering::Relaxed);
        let on_cooldowns = tele_on
            .tfa_cooldowns
            .load(std::sync::atomic::Ordering::Relaxed);
        let on_mean = if on_markouts > 0 {
            f64::from_bits(
                tele_on
                    .tfa_last_mean_bits
                    .load(std::sync::atomic::Ordering::Relaxed),
            )
        } else {
            f64::NAN
        };
        println!(
            "  OFF: fills={} fees={}; ON: fills={} fees={} cooldowns={on_cooldowns} markouts={on_markouts} lastMean={on_mean:.4} (ON cancelled={}, t={:?})",
            rep_off.fills.len(),
            rep_off.fees_total_raw,
            rep_on.fills.len(),
            rep_on.fees_total_raw,
            rep_on.cancelled,
            t0.elapsed()
        );

        // Series: raw + capture per arm (aligned index-for-index).
        let raw_off = per_second_pnl(&rep_off, &windows);
        let raw_on = per_second_pnl(&rep_on, &windows);
        let (cap_off, miss_off, pairs_off) =
            capture_series(&rep_off, &windows, &mid_rows, offset_ms);
        let (cap_on, miss_on, pairs_on) = capture_series(&rep_on, &windows, &mid_rows, offset_ms);
        assert_eq!(cap_off.len(), raw_off.len(), "capture/raw alignment");
        assert_eq!(cap_on.len(), raw_on.len(), "capture/raw alignment");
        println!(
            "  capture mid coverage: OFF {}/{} pairs, ON {}/{} pairs",
            pairs_off - miss_off,
            pairs_off,
            pairs_on - miss_on,
            pairs_on,
        );
        rows.push(TfaRow {
            arm: "OFF",
            sym: sym_dir.to_string(),
            raw: raw_off,
            cap: cap_off,
            fills: rep_off.fills.len(),
            cooldowns: 0,
            markouts: 0,
        });
        rows.push(TfaRow {
            arm: "ON",
            sym: sym_dir.to_string(),
            raw: raw_on,
            cap: cap_on,
            fills: rep_on.fills.len(),
            cooldowns: on_cooldowns,
            markouts: on_markouts,
        });
    }

    // --- pooled (3-symbol portfolio) rows, truncate-to-shortest per arm ---
    let mut pooled_rows: Vec<TfaRow> = Vec::new();
    for arm in ["OFF", "ON"] {
        let arm_rows: Vec<&TfaRow> = rows.iter().filter(|r| r.arm == arm).collect();
        let n = arm_rows.iter().map(|r| r.raw.len()).min().unwrap_or(0);
        assert!(n > 0, "{arm}: empty pooled series");
        let mut raw = Vec::with_capacity(n * arm_rows.len());
        let mut cap = Vec::with_capacity(n * arm_rows.len());
        for r in &arm_rows {
            raw.extend_from_slice(&r.raw[..n]);
            cap.extend_from_slice(&r.cap[..n]);
        }
        pooled_rows.push(TfaRow {
            arm,
            sym: "POOLED".to_string(),
            raw,
            cap,
            fills: arm_rows.iter().map(|r| r.fills).sum(),
            cooldowns: arm_rows.iter().map(|r| r.cooldowns).sum(),
            markouts: arm_rows.iter().map(|r| r.markouts).sum(),
        });
    }

    println!("=== TFA A/B (prod α2 ridge folds, frozen snapshot; OFF = control path) ===");
    println!(
        "{:<5} {:<6} {:>9} {:>9} {:>12} {:>12} {:>7} {:>9} {:>9}",
        "arm", "sym", "rawSR", "capSR", "rawDD$", "capDD$", "fills", "cooldowns", "markouts"
    );
    for r in &rows {
        r.print_row(None);
    }
    for r in &pooled_rows {
        r.print_row(None);
    }
    let off_pooled = pooled_rows
        .iter()
        .find(|r| r.arm == "OFF")
        .expect("pooled OFF row");
    let on_pooled = pooled_rows
        .iter()
        .find(|r| r.arm == "ON")
        .expect("pooled ON row");
    println!(
        "A/B deltas (ON − OFF, pooled): fills {:+} cooldowns {:+} | rawSR {:+.3} capSR {:+.3} | capDD$ {:+.4} → {:+.4}",
        on_pooled.fills as i64 - off_pooled.fills as i64,
        on_pooled.cooldowns - off_pooled.cooldowns,
        sharpe(&on_pooled.raw) - sharpe(&off_pooled.raw),
        sharpe(&on_pooled.cap) - sharpe(&off_pooled.cap),
        max_drawdown(&off_pooled.cap) / RAW_QUOTE_PER_USDT,
        max_drawdown(&on_pooled.cap) / RAW_QUOTE_PER_USDT,
    );

    // Mechanical asserts ONLY (the A/B verdict is the table above):
    // both arms fill, the per-symbol determinism probes held, and the
    // OFF path is still the campaign control (env-pinned fills/Sharpe —
    // bit-identity with the pre-TFA harness; see the file-header
    // campaign contract).
    assert!(off_pooled.fills > 0, "OFF arm never filled");
    assert!(on_pooled.fills > 0, "ON arm never filled");
    pin.assert_fills(off_pooled.fills, "gate_tfa_ab OFF");
    pin.assert_sharpe_trunc(sharpe(&off_pooled.raw), "gate_tfa_ab OFF");
}

/// Shorthand for the FeatureRow-v2 slot count.
const ABL_N: usize = dte_alpha::features::N_FEATURES;

/// One ablation arm: the FeatureRow-v2 slots the decision path keeps.
struct AblVariant {
    name: &'static str,
    /// Kept slots, ascending — design-matrix order ([`dte_alpha::features::FEATURE_NAMES`] order).
    keep: &'static [usize],
}

/// The 24 ablation arms; the table row is the index. Slots:
/// 0 ofi_10 · 1 ofi_50 · 2 ofi_250 · 3 ofi_1000 · 4 imbalance_l1 · 5 cvd ·
/// 6 trade_rate · 7 spread_ticks.
///
/// 0 = the untouched production vector (the control path); 1–8 leave-one-
/// out (drop one slot); 9–16 leave-one-in (that slot alone); 17–22 groups
/// (no OFI at all / no short OFI / no long OFI / tape only / book only /
/// direction-agnostic); 23 = intercept only (no feature: the constant
/// prediction — the reference every other arm has to beat).
const ABL_VARIANTS: [AblVariant; 24] = [
    AblVariant {
        name: "full-8",
        keep: &[0, 1, 2, 3, 4, 5, 6, 7],
    },
    AblVariant {
        name: "-ofi_10",
        keep: &[1, 2, 3, 4, 5, 6, 7],
    },
    AblVariant {
        name: "-ofi_50",
        keep: &[0, 2, 3, 4, 5, 6, 7],
    },
    AblVariant {
        name: "-ofi_250",
        keep: &[0, 1, 3, 4, 5, 6, 7],
    },
    AblVariant {
        name: "-ofi_1000",
        keep: &[0, 1, 2, 4, 5, 6, 7],
    },
    AblVariant {
        name: "-imb_l1",
        keep: &[0, 1, 2, 3, 5, 6, 7],
    },
    AblVariant {
        name: "-cvd",
        keep: &[0, 1, 2, 3, 4, 6, 7],
    },
    AblVariant {
        name: "-trade_rate",
        keep: &[0, 1, 2, 3, 4, 5, 7],
    },
    AblVariant {
        name: "-spread",
        keep: &[0, 1, 2, 3, 4, 5, 6],
    },
    AblVariant {
        name: "only ofi_10",
        keep: &[0],
    },
    AblVariant {
        name: "only ofi_50",
        keep: &[1],
    },
    AblVariant {
        name: "only ofi_250",
        keep: &[2],
    },
    AblVariant {
        name: "only ofi_1000",
        keep: &[3],
    },
    AblVariant {
        name: "only imb_l1",
        keep: &[4],
    },
    AblVariant {
        name: "only cvd",
        keep: &[5],
    },
    AblVariant {
        name: "only trade_rate",
        keep: &[6],
    },
    AblVariant {
        name: "only spread",
        keep: &[7],
    },
    AblVariant {
        name: "grp no-OFI",
        keep: &[4, 5, 6, 7],
    },
    AblVariant {
        name: "grp no-OFI-short",
        keep: &[2, 3, 4, 5, 6, 7],
    },
    AblVariant {
        name: "grp no-OFI-long",
        keep: &[0, 1, 4, 5, 6, 7],
    },
    AblVariant {
        name: "grp tape-only",
        keep: &[5, 6],
    },
    AblVariant {
        name: "grp book-only",
        keep: &[0, 1, 2, 3, 4, 7],
    },
    AblVariant {
        name: "grp dir-agnostic",
        keep: &[6, 7],
    },
    AblVariant {
        name: "intercept-only",
        keep: &[],
    },
];

/// Index of the untouched arm — the committed control path.
const ABL_FULL: usize = 0;
/// The fitted model kinds in table order: Ridge λ = 1 (the control model)
/// and the Huber M-estimator (the Stage G parameters of `extract_and_fit`).
const ABL_KINDS: [&str; 2] = ["ridge", "huber"];
/// L2 comparison: paired circular block bootstrap, 60 s blocks, 2000
/// resamples, fixed seed.
const ABL_BLOCK: usize = 60;
const ABL_DRAWS: u32 = 2000;
const ABL_SEED: u64 = 0xAB1A;
/// Family-wise 0.05 over the 23 comparisons of an arm against the full-8
/// arm (Bonferroni: the bar is `ABL_ALPHA / 23`).
const ABL_ALPHA: f64 = 0.05;

/// The Bonferroni bar of the L2 comparison (`0.05 / 23`).
fn abl_bar() -> f64 {
    ABL_ALPHA / (ABL_VARIANTS.len() - 1) as f64
}

/// Median (even count → mean of the two central values) — the `lin.rs`
/// convention; the reference of the Huber location step below.
fn abl_median(v: &[f64]) -> f64 {
    assert!(!v.is_empty(), "median of an empty sample");
    let mut s = v.to_vec();
    s.sort_by(f64::total_cmp);
    let mid = s.len() / 2;
    if s.len() % 2 == 1 {
        s[mid]
    } else {
        (s[mid - 1] + s[mid]) / 2.0
    }
}

/// The intercept-only Huber contract, spelled out: ONE robust-location step
/// from `mean(y)` — `Σ wᵢyᵢ / Σ wᵢ` with `wᵢ = min(1, δ / |yᵢ − mean|)`,
/// `δ = max(1.4826·MAD, 1e-4)`. `RidgeModel::fit_huber` on a single
/// all-zero column has no slope to move, so its IRLS stops after the first
/// sweep — exactly this value. NOT `mean(y)`: one outlier drags the mean
/// (the intercept-only Ridge) and barely moves this.
fn huber_location_step(y: &[f64]) -> f64 {
    assert!(!y.is_empty(), "location of an empty sample");
    let m = y.iter().sum::<f64>() / y.len() as f64;
    let r: Vec<f64> = y.iter().map(|&v| v - m).collect();
    let med = abl_median(&r);
    let dev: Vec<f64> = r.iter().map(|v| (v - med).abs()).collect();
    let delta = (1.4826 * abl_median(&dev)).max(dte_alpha::HUBER_DELTA_FLOOR);
    let (mut wsum, mut bsum) = (0.0, 0.0);
    for &yi in y {
        let res = (yi - m).abs();
        let w = if res > delta { delta / res } else { 1.0 };
        wsum += w;
        bsum += w * yi;
    }
    bsum / wsum
}

/// p-value text with a star when it clears the Bonferroni bar ([`abl_bar`]).
fn p_flag(p: f64) -> String {
    if p < abl_bar() {
        format!("{p:.4}*")
    } else {
        format!("{p:.4}")
    }
}

/// `Some(x)` → fixed-precision scientific text, `None` → `-`.
fn fmt_opt_e(v: Option<f64>, prec: usize) -> String {
    v.map_or("-".to_string(), |x| format!("{x:.prec$e}"))
}

/// `model.predict` on the KEEP-set projection of a full FeatureRow-v2
/// vector — the ONE projection both the live decision path
/// (`SignalQuoter::on_event`) and the offline L1 metrics use. Identity
/// (`keep.len() == 8`) hands `predict` the untouched vector (bit-identical
/// to the pre-ablation harness); the EMPTY set feeds the constant 0.0 to
/// the zero-column intercept-only fits.
fn predict_kept(model: &RidgeModel, x: &[f64; ABL_N], keep: &[usize]) -> f64 {
    if keep.len() == ABL_N {
        model.predict(x)
    } else if keep.is_empty() {
        model.predict(&[0.0])
    } else {
        let mut xp = [0.0f64; ABL_N];
        for (t, &s) in keep.iter().enumerate() {
            xp[t] = x[s];
        }
        model.predict(&xp[..keep.len()])
    }
}

/// Row-major design matrix of the KEEP-set projection over the rows `idx`.
/// Returns `(x, p)`: `p = keep.len()`, or `p = 1` with one all-zero column
/// for the EMPTY keep set (the intercept-only reference: ridge puts weight
/// 0 on a constant column and the intercept is exactly `mean(y)`).
fn design_kept(labeled: &[LabeledRow], idx: &[usize], keep: &[usize]) -> (Vec<f64>, usize) {
    let p = keep.len().max(1);
    let mut x = vec![0.0f64; idx.len() * p];
    for (r, &i) in idx.iter().enumerate() {
        let f = &labeled[i].features;
        for (t, &s) in keep.iter().enumerate() {
            x[r * p + t] = f[s];
        }
    }
    (x, p)
}

/// Streaming OOS co-moments of (prediction, label) — Welford's online
/// algorithm (stable on the tiny 250 ms return labels), with merge (fold →
/// symbol → pooled) and the plain error / direction side-sums.
#[derive(Clone, Default)]
struct OosAcc {
    n: u64,
    mx: f64,
    my: f64,
    m2x: f64,
    m2y: f64,
    cxy: f64,
    /// `Σ(y − pred)²`
    sse: f64,
    /// `Σ|signal_raw|` and its max, `signal_raw = pred · mid_raw`.
    s_abs_sig: f64,
    max_abs_sig: f64,
    /// Position-free direction census at the prod α2 thresholds:
    /// `[bid-only, ask-only, neutral, dead-band]` (see [`dir_bucket`]).
    dir: [u64; 4],
}

/// Position-free direction bucket of a raw signal under the prod quoter
/// rule (`want_bid = sig > thr/α`, `want_ask = sig < −thr/α`; the
/// `|sig| ≤ thr` band quotes the inventory-reducing side only — nothing
/// when flat; `thr/α < |sig| ≤ thr` quotes nothing at any position).
fn dir_bucket(sig_raw: f64, thr_eff: f64) -> usize {
    if sig_raw > thr_eff {
        0
    } else if sig_raw < -thr_eff {
        1
    } else {
        2
    }
}

impl OosAcc {
    /// Co-moment update only (the univariate feature-IC census uses it).
    fn push_xy(&mut self, x: f64, y: f64) {
        self.n += 1;
        let n = self.n as f64;
        let dx = x - self.mx;
        let dy = y - self.my;
        self.mx += dx / n;
        self.my += dy / n;
        self.m2x += dx * (x - self.mx);
        self.m2y += dy * (y - self.my);
        self.cxy += dx * (y - self.my);
    }

    /// Full update: prediction, label, raw signal and its bucket.
    fn push(&mut self, pred: f64, y: f64, sig_raw: f64, bucket: usize) {
        self.push_xy(pred, y);
        self.sse += (y - pred).powi(2);
        self.s_abs_sig += sig_raw.abs();
        self.max_abs_sig = self.max_abs_sig.max(sig_raw.abs());
        self.dir[bucket] += 1;
    }

    /// Chan–Golub–LeVeque parallel merge of `o` into `self`.
    fn merge(&mut self, o: &OosAcc) {
        if o.n == 0 {
            return;
        }
        if self.n == 0 {
            *self = o.clone();
            return;
        }
        let (na, nb) = (self.n as f64, o.n as f64);
        let n = na + nb;
        let dx = o.mx - self.mx;
        let dy = o.my - self.my;
        self.cxy += o.cxy + dx * dy * na * nb / n;
        self.m2x += o.m2x + dx * dx * na * nb / n;
        self.m2y += o.m2y + dy * dy * na * nb / n;
        self.mx += dx * nb / n;
        self.my += dy * nb / n;
        self.n += o.n;
        self.sse += o.sse;
        self.s_abs_sig += o.s_abs_sig;
        self.max_abs_sig = self.max_abs_sig.max(o.max_abs_sig);
        for k in 0..4 {
            self.dir[k] += o.dir[k];
        }
    }

    /// Pearson IC — `None` when either side is constant (e.g. the
    /// intercept-only prediction WITHIN one fold).
    fn ic(&self) -> Option<f64> {
        if self.n < 2 || self.m2x <= 0.0 || self.m2y <= 0.0 {
            return None;
        }
        Some(self.cxy / (self.m2x * self.m2y).sqrt())
    }

    /// OOS R² against the OOS label mean: `1 − SSE / SST`.
    fn r2(&self) -> Option<f64> {
        if self.n < 2 || self.m2y <= 0.0 {
            return None;
        }
        Some(1.0 - self.sse / self.m2y)
    }
}

/// Mean over the finite entries, with the t-statistic `mean / (sd / √k)`
/// (`None` t when fewer than 2 finite entries).
fn ic_mean_t(v: &[Option<f64>]) -> (Option<f64>, Option<f64>) {
    let xs: Vec<f64> = v.iter().flatten().copied().collect();
    let k = xs.len();
    if k < 2 {
        return (xs.first().copied(), None);
    }
    let m = xs.iter().sum::<f64>() / k as f64;
    let var = xs.iter().map(|x| (x - m).powi(2)).sum::<f64>() / (k - 1) as f64;
    (Some(m), Some(m / (var / k as f64).sqrt()))
}

/// `Some(x)` → fixed-precision text, `None` → `-`.
fn fmt_opt(v: Option<f64>, prec: usize) -> String {
    v.map_or("-".to_string(), |x| format!("{x:.prec$}"))
}

// --- ADR-0007 G2: HORIZON ECONOMICS of the existing signal -------------------
//
// RESCUE NOTE (2026-12-27): this section is the verbatim text of the lost
// local commit 5d21008, restored from the session transcript. It relies on
// the file-level import `WfFold` (gate_ridge_oos.edits.md, E2a) and on the
// helpers `OosAcc` / `ic_mean_t` / `fmt_opt` / `NO_DATA_GAP_MS`
// (ablation_helpers.rs, h6_active_windows.rs).
//
// The horizon-extension track (ADR-0007) rests on one hypothesis: the fee
// per round trip is fixed while the move over the horizon grows ≈ √t, so
// at SOME horizon the predicted move clears the fee hurdle. This gate
// measures that on the EXISTING FeatureRow-v2 signal, offline (no sim),
// before any SMC feature is built — the cheapest falsifier of the track.
//
// * **Decision cadence:** the first feature row of every second.
// * **Label:** mid return to the FIRST row at/after `t + h` for
//   `h ∈ {250 ms … 15 min}` (the `label_rows` pairing rule). A decision is
//   dropped when that partner is missing or later than `h + 5 s` — a label
//   never spans a recorder outage — and so is the first 5 min of every
//   active segment (momentum warm-up). See [`hz_rows`].
// * **Walk-forward:** purged WF on the cadence stream (train 4 h, test 1 h,
//   embargo 1 s + `h`), Ridge λ = 1. Plus the cross-day scheme
//   (`cross_day_walk_forward`: train on ALL rows before the test day) —
//   the day-1 → day-2 honesty read.
// * **Per horizon and variant:** OOS IC (t over folds), R², mean |label| and
//   mean |prediction| in bps, and the TAIL statistics that decide fees.
//   A tail decision is one whose |prediction| clears the round-trip fee
//   hurdle; `net` = mean signed realized move of the tail − hurdle (bps) —
//   what a PERFECT passive entry would earn per round trip BEFORE adverse
//   selection: an upper bound. The tail t-statistic is taken over
//   non-overlapping `h`-long time blocks (labels of neighbouring decisions
//   overlap at long horizons — a per-decision t would overstate it).
// * **Variants:** `L2` (the 8 production slots), `MOM` (past 1-min and
//   5-min mid return — do longer horizons carry structure the L2 slots do
//   not?), `L2+MOM` (the lift from adding momentum).
//
// All verdicts PRINTED. Numbers are pooled over symbols in bps (a fee is a
// share of notional — ticks of different symbols do not add up).
//
// ```sh
// DTE_ARCHIVE_DIR="C:/Users/Pashtet/Desktop/dte-htf/data/frozen_v07" \
//   cargo test --release -j 2 -p dte-alpha --test gate_ridge_oos -- --ignored --nocapture gate_horizon_economics
// ```

/// Label horizons (ms): the production 250 ms, then ×4 steps to 15 min.
const HZ_HORIZONS_MS: [i64; 6] = [250, 1_000, 10_000, 60_000, 300_000, 900_000];
/// Purged-WF windows on the 1-second cadence stream.
const HZ_TRAIN_S: usize = 4 * 3_600;
const HZ_TEST_S: usize = 3_600;
const HZ_EMBARGO_MS: i64 = 1_000;
/// A label partner later than `h + this` means "no data" — decision dropped.
const HZ_STALE_MS: i64 = 5_000;
/// Momentum warm-up at the start of every active segment.
const HZ_WARMUP_MS: i64 = 300_000;
const HZ_N_L2: usize = dte_alpha::features::N_FEATURES;
const HZ_N_X: usize = HZ_N_L2 + 2;
/// `(name, first slot, end slot)` of the design matrix.
const HZ_VARIANTS: [(&str, usize, usize); 3] = [
    ("L2", 0, HZ_N_L2),
    ("MOM", HZ_N_L2, HZ_N_X),
    ("L2+MOM", 0, HZ_N_X),
];
/// Round-trip fee hurdles in bps (`venue.md` §2): VIP0 m/m 2×0.020 %, VIP3
/// m/m 2×0.014 %, Pro-1 m/m 2×(−0.02 %) — a rebate, so a negative hurdle.
const HZ_HURDLES_BPS: [(&str, f64); 3] = [("VIP0", 4.0), ("VIP3", 2.8), ("Pro-1", -4.0)];
/// The two walk-forward schemes: purged sliding WF and cross-day.
const HZ_SCHEMES: [&str; 2] = ["purgedWF", "xday"];
/// Shares of decisions with the largest |prediction| in the quantile readout.
const HZ_TOP_Q: [f64; 2] = [0.10, 0.01];
/// A fee-clearing tail must cover at least this share of decisions (0.1 % of
/// seconds ≈ 864 decisions a day) with net > 0 and block-t above the bar.
const HZ_MIN_COVER_PCT: f64 = 0.1;
const HZ_T_BAR: f64 = 3.0;
/// "Tail decision" level of the required-IC scale: the IC at which a 2σ
/// prediction just clears the hurdle (`IC = hurdle / (2σ_y)`).
const HZ_TAIL_SIGMA: f64 = 2.0;

/// One decision row of the cadence stream: `(ts_ms, mid, v2 slots)`.
type HzCad = (i64, f64, [f64; HZ_N_L2]);
/// One OOS decision of the readout cloud: `(ts_ms, prediction bps, label bps)`.
type HzObs = (i64, f64, f64);

/// One labeled decision: `[FeatureRow-v2 ×8, mom_1m, mom_5m]` → forward return.
struct HzRow {
    ts_ms: i64,
    label: f64,
    x: [f64; HZ_N_X],
}

/// Accumulated OOS statistics of one (horizon, scheme, variant).
#[derive(Clone, Default)]
struct HzAcc {
    ic: OosAcc,
    /// `Σ(y − pred)²` — [`OosAcc`] tracks it only in its full `push`.
    sse: f64,
    /// Every OOS decision — the tail readout needs the whole cloud.
    cloud: Vec<HzObs>,
    fold_ic: Vec<Option<f64>>,
}

impl HzAcc {
    /// One OOS decision (raw return units in, bps stored).
    fn push(&mut self, ts_ms: i64, pred: f64, y: f64) {
        self.ic.push_xy(pred, y);
        self.sse += (y - pred).powi(2);
        self.cloud.push((ts_ms, pred * 1e4, y * 1e4));
    }

    /// Fold → symbol → pooled.
    fn merge(&mut self, o: HzAcc) {
        self.ic.merge(&o.ic);
        self.sse += o.sse;
        self.cloud.extend(o.cloud);
        self.fold_ic.extend(o.fold_ic);
    }

    /// OOS R² against the OOS label mean.
    fn r2(&self) -> Option<f64> {
        (self.ic.n >= 2 && self.ic.m2y > 0.0).then(|| 1.0 - self.sse / self.ic.m2y)
    }
}

/// Decision rows for horizon `h` (see the section doc): the 1-second cadence
/// stream + the full-archive `(ts, mid)` series that supplies the labels.
fn hz_rows(cad: &[HzCad], all_mid: &[(i64, f64)], h: i64) -> Vec<HzRow> {
    let mut rows = Vec::with_capacity(cad.len());
    let Some(&(first_ts, _, _)) = cad.first() else {
        return rows;
    };
    // Momentum look-back cursors: the first cadence row at/after t − 60 s / 5 min.
    let (mut k1, mut k5) = (0usize, 0usize);
    let (mut seg0, mut prev_ts) = (first_ts, first_ts);
    for (i, &(t, mid, slots)) in cad.iter().enumerate() {
        if i > 0 && t - prev_ts > NO_DATA_GAP_MS {
            seg0 = t;
            k1 = i;
            k5 = i;
        }
        prev_ts = t;
        if t - seg0 < HZ_WARMUP_MS {
            continue;
        }
        while cad[k1].0 < t - 60_000 {
            k1 += 1;
        }
        while cad[k5].0 < t - 300_000 {
            k5 += 1;
        }
        let j = all_mid.partition_point(|r| r.0 < t + h);
        // No partner, or the partner sits behind a no-data stall: unlabeled.
        let Some(&(partner_ts, future_mid)) = all_mid.get(j).filter(|r| r.0 <= t + h + HZ_STALE_MS)
        else {
            continue;
        };
        debug_assert!(partner_ts >= t + h, "label partner must be at/after t + h");
        let mut x = [0.0; HZ_N_X];
        x[..HZ_N_L2].copy_from_slice(&slots);
        x[HZ_N_L2] = mid / cad[k1].1 - 1.0;
        x[HZ_N_L2 + 1] = mid / cad[k5].1 - 1.0;
        rows.push(HzRow {
            ts_ms: t,
            label: (future_mid - mid) / mid,
            x,
        });
    }
    rows
}

/// Fit + evaluate one variant (`x[p_from..p_to]`) over ready-made folds.
fn hz_eval(rows: &[HzRow], folds: &[WfFold], p_from: usize, p_to: usize) -> HzAcc {
    let p = p_to - p_from;
    let mut acc = HzAcc::default();
    for fold in folds {
        let n = fold.train_idx.len();
        let mut x = Vec::with_capacity(n * p);
        let mut y = Vec::with_capacity(n);
        for &i in &fold.train_idx {
            x.extend_from_slice(&rows[i].x[p_from..p_to]);
            y.push(rows[i].label);
        }
        let model = RidgeModel::fit_ridge(&x, &y, n, p, 1.0);
        let mut fa = HzAcc::default();
        for &i in &fold.test_idx {
            fa.push(
                rows[i].ts_ms,
                model.predict(&rows[i].x[p_from..p_to]),
                rows[i].label,
            );
        }
        acc.fold_ic.push(fa.ic.ic());
        acc.merge(fa);
    }
    acc
}

/// `(cover % of all decisions, `(mean signed realized move bps, block-t)`)`
/// of a selection — `None` statistics when it spans fewer than 2 blocks.
/// The t-statistic is over non-overlapping `block_ms` time blocks of
/// block-mean payoffs: neighbouring labels overlap at long horizons, so a
/// per-decision t would overstate the evidence.
fn hz_stat(sel: &[HzObs], n_all: usize, block_ms: i64) -> (f64, Option<(f64, f64)>) {
    let n = sel.len();
    let cover = 100.0 * n as f64 / n_all.max(1) as f64;
    let mut signed: Vec<(i64, f64)> = sel
        .iter()
        .map(|&(ts, p, y)| (ts.div_euclid(block_ms), p.signum() * y))
        .collect();
    signed.sort_unstable_by_key(|&(b, _)| b);
    let mut block_means: Vec<f64> = Vec::new();
    let mut i = 0;
    while i < signed.len() {
        let b = signed[i].0;
        let (mut sum, mut cnt) = (0.0, 0usize);
        while i < signed.len() && signed[i].0 == b {
            sum += signed[i].1;
            cnt += 1;
            i += 1;
        }
        block_means.push(sum / cnt as f64);
    }
    let k = block_means.len();
    if k < 2 {
        return (cover, None);
    }
    let mean = signed.iter().map(|s| s.1).sum::<f64>() / n as f64;
    let block_mean = block_means.iter().sum::<f64>() / k as f64;
    let var = block_means
        .iter()
        .map(|m| (m - block_mean).powi(2))
        .sum::<f64>()
        / (k - 1) as f64;
    let t = block_mean / (var / k as f64).sqrt().max(1e-12);
    (cover, Some((mean, t)))
}

/// `cover% / net bps after the hurdle (block-t)` text of a tail statistic.
fn hz_fmt(stat: (f64, Option<(f64, f64)>), hurdle_bps: f64) -> String {
    let (cover, st) = stat;
    st.map_or(format!("{cover:.2}% net -"), |(m, t)| {
        let net = m - hurdle_bps;
        format!("{cover:.2}% net {net:+.2} (t {t:.1})")
    })
}

/// The `q` share of decisions with the largest |prediction|.
fn hz_top(cloud: &[HzObs], q: f64) -> Vec<HzObs> {
    let mut by_abs = cloud.to_vec();
    by_abs.sort_by(|a, b| b.1.abs().total_cmp(&a.1.abs()));
    by_abs.truncate((by_abs.len() as f64 * q) as usize);
    by_abs
}

/// UTC calendar date of an epoch-ms timestamp (proleptic Gregorian).
fn hz_date(ts_ms: i64) -> String {
    let z = ts_ms.div_euclid(86_400_000) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}")
}

/// Mean |prediction| of a selection (bps).
fn hz_mean_abs_pred(sel: &[HzObs]) -> f64 {
    sel.iter().map(|o| o.1.abs()).sum::<f64>() / sel.len().max(1) as f64
}

/// ADR-0007 G2 — see the section doc above. All verdicts PRINTED.
#[test]
#[ignore = "HORIZON ECONOMICS — needs the FROZEN archive: DTE_ARCHIVE_DIR=<frozen_v07 abs path>"]
fn gate_horizon_economics() {
    use dte_alpha::validation::cross_day_walk_forward;
    let t0 = std::time::Instant::now();
    let root = std::path::PathBuf::from(
        std::env::var("DTE_ARCHIVE_DIR").unwrap_or_else(|_| "data/frozen_v07".into()),
    );
    // `[scheme][horizon][variant]`, pooled over symbols.
    let blank = || {
        HZ_HORIZONS_MS
            .iter()
            .map(|_| HZ_VARIANTS.iter().map(|_| HzAcc::default()).collect())
            .collect::<Vec<Vec<HzAcc>>>()
    };
    let mut pooled: Vec<Vec<Vec<HzAcc>>> = HZ_SCHEMES.iter().map(|_| blank()).collect();
    // `[symbol][horizon][variant]` — the cross-symbol consistency read.
    let mut sym_ic: Vec<Vec<Vec<Option<f64>>>> = SYMBOLS
        .iter()
        .map(|_| {
            HZ_HORIZONS_MS
                .iter()
                .map(|_| vec![None; HZ_VARIANTS.len()])
                .collect()
        })
        .collect();

    for (si, &(sym_dir, tick_raw)) in SYMBOLS.iter().enumerate() {
        println!("=== {sym_dir} ===");
        let files = sym_files(&root, sym_dir);
        let extraction = extract_archive(&files, &sym_fcfg(tick_raw)).expect("archive extraction");
        assert_eq!(extraction.stats.crc_failures, 0);
        let all_mid: Vec<(i64, f64)> = extraction.rows.iter().map(|r| (r.ts_ms, r.mid)).collect();
        assert!(
            all_mid.windows(2).all(|w| w[0].0 <= w[1].0),
            "mid series must be ts-nondecreasing (partition-point contract)"
        );
        let mut cad: Vec<HzCad> = Vec::with_capacity(all_mid.len() / 8);
        let mut last_sec = i64::MIN;
        for r in &extraction.rows {
            let s = r.ts_ms.div_euclid(1000);
            if s != last_sec {
                cad.push((r.ts_ms, r.mid, r.feature_vector()));
                last_sec = s;
            }
        }
        drop(extraction);
        let (last_mid, tpu) = {
            let c = cad.last().expect("archive has feature rows");
            (c.1, c.1 * PRICE_SCALE as f64 / tick_raw as f64)
        };
        println!(
            "  {} rows → {} cadence decisions; one passive fill costs VIP0 {:.2} / VIP3 {:.2} ticks at the last mid {}",
            all_mid.len(),
            cad.len(),
            2.0e-4 * tpu,
            1.4e-4 * tpu,
            last_mid
        );

        for (hi, &h) in HZ_HORIZONS_MS.iter().enumerate() {
            let rows = hz_rows(&cad, &all_mid, h);
            // The fold builders key on `ts_ms` only — the features and the
            // label live in `rows`.
            let view: Vec<LabeledRow> = rows
                .iter()
                .map(|r| LabeledRow {
                    ts_ms: r.ts_ms,
                    mid: 0.0,
                    features: [0.0; HZ_N_L2],
                    label: r.label,
                })
                .collect();
            let sliding = purged_walk_forward(
                &view,
                WfConfig {
                    train_rows: HZ_TRAIN_S,
                    test_rows: HZ_TEST_S,
                    embargo_ms: HZ_EMBARGO_MS,
                    label_horizon_ms: h,
                },
            );
            let xday = cross_day_walk_forward(&view, 0, 0, HZ_EMBARGO_MS, h);
            let days: Vec<String> = xday
                .iter()
                .filter_map(|f| f.test_idx.first())
                .map(|&i| hz_date(rows[i].ts_ms))
                .collect();
            println!(
                "  h={h:>7} ms: {} decisions, {} sliding folds, {} cross-day folds (test days: {})",
                rows.len(),
                sliding.len(),
                xday.len(),
                days.join(", ")
            );
            for (sci, folds) in [&sliding, &xday].into_iter().enumerate() {
                for (vi, &(_, a, b)) in HZ_VARIANTS.iter().enumerate() {
                    let acc = hz_eval(&rows, folds, a, b);
                    sym_ic[si][hi][vi] = acc.ic.ic();
                    pooled[sci][hi][vi].merge(acc);
                }
            }
        }
    }

    // --- pooled readout ---------------------------------------------------
    println!(
        "=== HORIZON ECONOMICS (FeatureRow v2 · Ridge λ=1 · 1 s cadence · pooled 3 symbols, bps) ==="
    );
    println!(
        "per line: IC (t over folds) | R2 | mean|label|, mean|pred| bps | per fee tier: share of decisions whose |pred| clears the round-trip hurdle, net = mean signed realized move − hurdle (block-t) | top-|pred| quantiles"
    );
    for (sci, scheme) in HZ_SCHEMES.iter().enumerate() {
        for (hi, &h) in HZ_HORIZONS_MS.iter().enumerate() {
            for (vi, &(name, _, _)) in HZ_VARIANTS.iter().enumerate() {
                let a = &pooled[sci][hi][vi];
                let n = a.cloud.len();
                let (s_abs_y, s_abs_p) = a.cloud.iter().fold((0.0, 0.0), |(sy, sp), &(_, p, y)| {
                    (sy + y.abs(), sp + p.abs())
                });
                let per_decision = |v: f64| if n > 0 { v / n as f64 } else { f64::NAN };
                println!(
                    "{scheme:<8} h={h:>7} ms {name:<6} n={n:>8}  IC={} t={}  R2={}  |y|={:.3} |p|={:.3} bps",
                    fmt_opt(a.ic.ic(), 4),
                    fmt_opt(ic_mean_t(&a.fold_ic).1, 1),
                    fmt_opt(a.r2(), 5),
                    per_decision(s_abs_y),
                    per_decision(s_abs_p)
                );
                let tails: Vec<String> = HZ_HURDLES_BPS
                    .iter()
                    .map(|&(tier, hurdle)| {
                        let sel: Vec<HzObs> = a
                            .cloud
                            .iter()
                            .copied()
                            .filter(|o| o.1.abs() >= hurdle)
                            .collect();
                        format!("{tier} {}", hz_fmt(hz_stat(&sel, n, h.max(1_000)), hurdle))
                    })
                    .collect();
                let tops: Vec<String> = HZ_TOP_Q
                    .iter()
                    .map(|&q| {
                        let sel = hz_top(&a.cloud, q);
                        let net = |hurdle: f64| hz_fmt(hz_stat(&sel, n, h.max(1_000)), hurdle);
                        format!(
                            "top{:.0}% |p|={:.3}: VIP0 {} VIP3 {}",
                            100.0 * q,
                            hz_mean_abs_pred(&sel),
                            net(4.0),
                            net(2.8)
                        )
                    })
                    .collect();
                println!(
                    "         tails: {} | {}",
                    tails.join(" | "),
                    tops.join(" | ")
                );
            }
        }
    }

    // --- verdict (printed) -------------------------------------------------
    println!("=== G2 VERDICT (sliding purged WF) — does the EXISTING signal predict fee-clearing moves? ===");
    println!(
        "fee-clearing tail = decisions with |pred| ≥ hurdle: cover ≥ {HZ_MIN_COVER_PCT} %, net > 0, block-t > {HZ_T_BAR}"
    );
    let mut clearing: Vec<String> = Vec::new();
    for (hi, &h) in HZ_HORIZONS_MS.iter().enumerate() {
        let base = &pooled[0][hi][0];
        let n = base.cloud.len();
        let sd_y = (base.ic.m2y / (n.saturating_sub(1)).max(1) as f64).sqrt() * 1e4;
        let need: Vec<String> = HZ_HURDLES_BPS[..2]
            .iter()
            .map(|&(tier, hurdle)| format!("{tier} {:.3}", hurdle / (HZ_TAIL_SIGMA * sd_y)))
            .collect();
        let mut flags: Vec<String> = Vec::new();
        for &vi in &[0usize, 2] {
            for &(tier, hurdle) in &HZ_HURDLES_BPS[..2] {
                let cloud = &pooled[0][hi][vi].cloud;
                let sel: Vec<HzObs> = cloud
                    .iter()
                    .copied()
                    .filter(|o| o.1.abs() >= hurdle)
                    .collect();
                let (cover, st) = hz_stat(&sel, cloud.len(), h.max(1_000));
                if cover >= HZ_MIN_COVER_PCT
                    && st.is_some_and(|(m, t)| m - hurdle > 0.0 && t > HZ_T_BAR)
                {
                    flags.push(format!("{}@{tier}", HZ_VARIANTS[vi].0));
                }
            }
        }
        println!(
            "  h={h:>7} ms: σy={sd_y:.2} bps → IC needed for a 2σ prediction to clear {} | actual IC L2 {} L2+MOM {} | fee-clearing tails: {}",
            need.join(" / "),
            fmt_opt(base.ic.ic(), 4),
            fmt_opt(pooled[0][hi][2].ic.ic(), 4),
            if flags.is_empty() { "none".to_string() } else { flags.join(", ") }
        );
        clearing.extend(flags.into_iter().map(|f| format!("h={h} ms {f}")));
    }
    if clearing.is_empty() {
        println!(
            "SUMMARY: the existing signal predicts NO fee-clearing move at any horizon 250 ms – 15 min on the VIP0 and VIP3 legs → the track's premise must come from structure ABSENT in the L2 slots (G3/G4): a new feature set has to reach the IC-needed column"
        );
    } else {
        println!(
            "SUMMARY: fee-clearing tails at {} — confirm on the sim harness (G5) before anything else",
            clearing.join(", ")
        );
    }
    println!(
        "IC by symbol (sliding purged WF; columns = horizons {} ms):",
        HZ_HORIZONS_MS
            .iter()
            .map(|h| h.to_string())
            .collect::<Vec<_>>()
            .join(" / ")
    );
    for (si, &(sym_dir, _)) in SYMBOLS.iter().enumerate() {
        for (vi, &(name, _, _)) in HZ_VARIANTS.iter().enumerate() {
            println!(
                "  {sym_dir} {name:<6} {}",
                (0..HZ_HORIZONS_MS.len())
                    .map(|hi| fmt_opt(sym_ic[si][hi][vi], 4))
                    .collect::<Vec<_>>()
                    .join("  ")
            );
        }
    }
    println!("total t={:?}", t0.elapsed());
}

#[test]
fn hz_rows_drop_warmup_and_never_label_across_a_stall() {
    // 1 s cadence: segment 1 = [0, 1000] s, a 120 s no-data stall,
    // segment 2 = [1120, 1519] s; mid = 100 + 0.001·t.
    let ts = |s: i64| s * 1000;
    let mid = |s: i64| 100.0 + 0.001 * s as f64;
    let sec: Vec<i64> = (0..=1000).chain(1120..=1519).collect();
    let cad: Vec<HzCad> = sec
        .iter()
        .map(|&s| (ts(s), mid(s), [s as f64; HZ_N_L2]))
        .collect();
    let all_mid: Vec<(i64, f64)> = sec.iter().map(|&s| (ts(s), mid(s))).collect();
    let rows = hz_rows(&cad, &all_mid, 10_000);

    // Segment 1 keeps [300, 990] s (5-min warm-up; a partner at t + 10 s must
    // still be inside the segment), segment 2 keeps [1420, 1509] s.
    assert_eq!(rows.len(), 691 + 90);
    assert!(rows.iter().all(|r| {
        let s = r.ts_ms / 1000;
        (300..=990).contains(&s) || (1420..=1509).contains(&s)
    }));
    assert_eq!(rows[0].ts_ms, ts(300));
    assert_eq!(rows[690].ts_ms, ts(990));
    assert_eq!(rows[691].ts_ms, ts(1420));
    assert_eq!(rows[780].ts_ms, ts(1509));

    // Label = mid return to the first row at/after t + 10 s.
    let want = |s: i64| (mid(s + 10) - mid(s)) / mid(s);
    assert!((rows[0].label - want(300)).abs() < 1e-15);
    assert!((rows[780].label - want(1509)).abs() < 1e-15);
    assert_eq!(rows[0].x[..HZ_N_L2], [300.0; HZ_N_L2]);

    // Momentum looks back INSIDE the row's own segment: 1-min / 5-min returns.
    assert!((rows[0].x[HZ_N_L2] - (mid(300) / mid(240) - 1.0)).abs() < 1e-15);
    assert!((rows[0].x[HZ_N_L2 + 1] - (mid(300) / mid(0) - 1.0)).abs() < 1e-15);
    assert!((rows[691].x[HZ_N_L2] - (mid(1420) / mid(1360) - 1.0)).abs() < 1e-15);
    assert!((rows[691].x[HZ_N_L2 + 1] - (mid(1420) / mid(1120) - 1.0)).abs() < 1e-15);
}

#[test]
fn hz_tail_stat_matches_a_hand_counted_case() {
    // Signed payoffs (sign(pred)·y): +1, +2, −1, +1, −7; blocks of 10 s.
    let cloud: Vec<HzObs> = vec![
        (0, 5.0, 1.0),
        (1_000, 5.0, 2.0),
        (10_000, -5.0, 1.0),
        (11_000, 5.0, 1.0),
        (20_000, 0.5, -7.0),
    ];
    // VIP0 hurdle 4.0 bps keeps the four |pred| = 5 decisions: mean +0.75,
    // block means 1.5 / 0.0 → bm 0.75, var 1.125, se √(1.125/2) = 0.75, t = 1.
    let sel: Vec<HzObs> = cloud.iter().copied().filter(|o| o.1.abs() >= 4.0).collect();
    let (cover, st) = hz_stat(&sel, cloud.len(), 10_000);
    assert_eq!(sel.len(), 4);
    assert!((cover - 80.0).abs() < 1e-12);
    let (m, t) = st.expect("two blocks");
    assert!((m - 0.75).abs() < 1e-12);
    assert!((t - 1.0).abs() < 1e-9);
    assert_eq!(hz_fmt((cover, st), 4.0), "80.00% net -3.25 (t 1.0)");

    // A rebate tier (hurdle −4) keeps every decision: mean −0.8.
    let (cover_all, all) = hz_stat(&cloud, cloud.len(), 10_000);
    assert!((cover_all - 100.0).abs() < 1e-12);
    assert!((all.expect("three blocks").0 + 0.8).abs() < 1e-12);

    // Largest-60 % |pred|: the three |pred| = 5 decisions → signed +1, +2,
    // −1 (mean 2/3); block means 1.5 / −1.0 → bm 0.25, var 3.125,
    // se √(3.125/2) = 1.25, t = 0.2.
    let top = hz_top(&cloud, 0.6);
    assert!((hz_mean_abs_pred(&top) - 5.0).abs() < 1e-12);
    let (_, st) = hz_stat(&top, cloud.len(), 10_000);
    let (m, t) = st.expect("two blocks");
    assert!((m - 2.0 / 3.0).abs() < 1e-12);
    assert!((t - 0.2).abs() < 1e-9);
    assert_eq!(hz_fmt(hz_stat(&[], 5, 1_000), 4.0), "0.00% net -");
}

// --- FEATURE ABLATION (2026-12-12): which slots carry the economic loss? -----
//
// The H5 re-measure left every economic gate negative after fees. The
// ablation asks WHERE the loss lives by cutting the feature vector: every
// arm decides on a KEEP-set projection of the FeatureRow-v2 slots
// ([`ABL_VARIANTS`]) through the ONE projection both the live decision path
// (`SignalQuoter::feat_keep`) and the offline metrics share ([`predict_kept`]).
// Three levels, cheapest first:
//
// * **L0** — univariate IC of each raw slot against the 250 ms label over
//   the OOS rows (no fit).
// * **L1** — offline OOS fits on the projection (Ridge λ = 1 and Huber, the
//   Stage G parameters): pooled IC, R², mean |signal| in ticks and the
//   position-free direction census at the production α2 thresholds.
// * **L2** — the production α2 quoter on the fold models of each arm, one
//   simulator pass per symbol: raw / capture Sharpe, fills and the quoter's
//   own direction census. Pooled CONCAT at full length (the main-gate
//   convention); a paired circular block bootstrap compares every arm with
//   the full-8 arm and with zero (Bonferroni 0.05 / 23).
//
// The intercept-only arm is the reference: a constant prediction quotes the
// inventory-reducing side only — an arm that does not beat it after fees
// has no economic content, whatever its IC.
//
// All verdicts PRINTED. Mechanical asserts: the H5 feed-parity guard on
// every pass, the intercept-only contracts (Ridge intercept = mean(y) bit
// for bit; Huber intercept = one robust-location step), and the CONTROL
// CHECK — the untouched Ridge arm must reproduce `DTE_CONTROL_JSON`
// (`fills`; `sharpe` under the concat pooling; `sharpe_trunc` under the
// truncate-to-shortest pooling — the file header).
//
// ```sh
// DTE_ARCHIVE_DIR="C:/Users/Pashtet/Desktop/dte-htf/data/frozen_v07" \
//   DTE_CONTROL_JSON='{"fills":3732,"sharpe":-33.338,"sharpe_trunc":-35.046}' \
//   cargo test --release -j 2 -p dte-alpha --test gate_ridge_oos -- --ignored --nocapture gate_feature_ablation
// ```

/// Per-symbol L2 result of one arm — one simulator pass.
struct AblRun {
    /// Symbol index ([`SYMBOLS`] order).
    sym: usize,
    /// Per-second raw PnL inside the active OOS windows.
    raw: Vec<f64>,
    /// Position-neutral capture series, aligned with `raw`.
    cap: Vec<f64>,
    fills: usize,
    /// The quoter's direction census of its decision calls:
    /// `[bid only, ask only, both, none]` (cf. [`Tele::dir_bid_only`]).
    dir: [i64; 4],
}

/// L2 result of one arm pooled over the symbols.
struct PooledArm {
    /// CONCAT at full length — the bootstrap input (main-gate convention).
    raw: Vec<f64>,
    /// CONCAT at full length, aligned with `raw`.
    cap: Vec<f64>,
    fills: usize,
    /// Sum of the per-symbol direction censuses.
    dir: [i64; 4],
}

impl PooledArm {
    /// Concatenate the per-symbol runs of one arm (symbol order).
    fn concat(runs: &[AblRun]) -> PooledArm {
        let mut arm = PooledArm {
            raw: Vec::new(),
            cap: Vec::new(),
            fills: 0,
            dir: [0; 4],
        };
        for r in runs {
            arm.raw.extend_from_slice(&r.raw);
            arm.cap.extend_from_slice(&r.cap);
            arm.fills += r.fills;
            for (a, d) in arm.dir.iter_mut().zip(r.dir) {
                *a += d;
            }
        }
        arm
    }
}

/// The control's truncate-to-shortest series: every symbol cut to the
/// shortest one before concatenating (`gate_tfa_ab`'s pooling — the series
/// the `sharpe_trunc` pin is stated in).
fn control_raw_tfa(runs: &[AblRun]) -> Vec<f64> {
    let n = runs.iter().map(|r| r.raw.len()).min().unwrap_or(0);
    let mut out = Vec::with_capacity(n * runs.len());
    for r in runs {
        out.extend_from_slice(&r.raw[..n]);
    }
    out
}

/// `(bid %, ask %, none %)` of a direction census over its decision calls —
/// a call wanting both sides counts as bid AND as ask.
fn dir_shares(dir: [i64; 4]) -> (f64, f64, f64) {
    let n = dir.iter().sum::<i64>().max(1) as f64;
    (
        100.0 * (dir[0] + dir[2]) as f64 / n,
        100.0 * (dir[1] + dir[2]) as f64 / n,
        100.0 * dir[3] as f64 / n,
    )
}

/// Fold test windows of one symbol on the exchange axis — `(first test row
/// ts, last test row ts + horizon)`, the `extract_and_fit` construction.
fn fold_windows_of(labeled: &[LabeledRow], folds: &[WfFold], horizon_ms: i64) -> Vec<(i64, i64)> {
    folds
        .iter()
        .map(|fold| {
            (
                labeled[fold.test_idx[0]].ts_ms,
                labeled[*fold.test_idx.last().expect("non-empty test fold")].ts_ms + horizon_ms,
            )
        })
        .collect()
}

/// FEATURE ABLATION — see the section doc above. All verdicts PRINTED.
#[test]
#[ignore = "FEATURE ABLATION — needs the FROZEN archive: DTE_ARCHIVE_DIR=<frozen_v07 abs path>"]
fn gate_feature_ablation() {
    let t0 = std::time::Instant::now();
    let root = std::path::PathBuf::from(
        std::env::var("DTE_ARCHIVE_DIR").unwrap_or_else(|_| "data/frozen_v07".into()),
    );
    let pin = control_pin();
    let horizon_ms = 250;
    let wf = WfConfig {
        train_rows: 60_000,
        test_rows: 10_000,
        embargo_ms: 500,
        label_horizon_ms: horizon_ms,
    };
    let sim_cfg = SimConfig::default();
    let prod = QuoterCfg::prod(2.0);
    let thr_eff = prod.threshold_raw / prod.alpha.max(0.25);
    let (n_var, n_kind) = (ABL_VARIANTS.len(), ABL_KINDS.len());

    // `[slot]` — L0: raw slot vs label over the OOS rows, pooled.
    let mut l0: Vec<OosAcc> = vec![OosAcc::default(); ABL_N];
    let mut l0_fold_ic: Vec<Vec<Option<f64>>> = vec![Vec::new(); ABL_N];
    // `[kind][variant]` — L1: OOS predictions of the projection fits.
    let mut l1: Vec<Vec<OosAcc>> = vec![vec![OosAcc::default(); n_var]; n_kind];
    let mut l1_fold_ic: Vec<Vec<Vec<Option<f64>>>> = vec![vec![Vec::new(); n_var]; n_kind];
    // `[kind][variant][symbol]` — L2: the simulator passes.
    let mut l2: Vec<Vec<Vec<AblRun>>> = (0..n_kind)
        .map(|_| (0..n_var).map(|_| Vec::new()).collect())
        .collect();

    for (si, &(sym_dir, tick_raw)) in SYMBOLS.iter().enumerate() {
        println!("=== {sym_dir} ===");
        let files = sym_files(&root, sym_dir);
        let fcfg = sym_fcfg(tick_raw);
        let extraction = extract_archive(&files, &fcfg).expect("archive extraction");
        println!(
            "  extraction: {} events, {} rows, DQ {:?}, t={:?}",
            extraction.stats.events_read,
            extraction.rows.len(),
            (
                extraction.stats.crc_failures,
                extraction.stats.event_count_mismatches,
                extraction.stats.apply_errors
            ),
            t0.elapsed()
        );
        assert_eq!(extraction.stats.crc_failures, 0);
        let n_rows = extraction.rows.len();
        let mid_rows: Vec<(i64, f64)> = extraction.rows.iter().map(|r| (r.ts_ms, r.mid)).collect();
        assert!(
            mid_rows.windows(2).all(|w| w[0].0 <= w[1].0),
            "mid series must be ts-nondecreasing (partition-point contract)"
        );
        let labeled = label_rows(&extraction.rows, horizon_ms);
        assert!(
            labeled.len() > 10_000,
            "{sym_dir}: too few labeled rows for the gate"
        );
        drop(extraction);
        let folds = purged_walk_forward(&labeled, wf);
        assert!(!folds.is_empty(), "{sym_dir}: no OOS folds");
        let windows = active_windows(&fold_windows_of(&labeled, &folds, horizon_ms), &mid_rows);
        let offset_ms = cal_offset_ms(&files);
        println!(
            "  {} labeled rows, {} folds, {} active windows, t={:?}",
            labeled.len(),
            folds.len(),
            windows.len(),
            t0.elapsed()
        );

        // --- L0: every raw slot against the label --------------------------
        for (j, acc) in l0.iter_mut().enumerate() {
            for fold in &folds {
                let mut fa = OosAcc::default();
                for &i in &fold.test_idx {
                    fa.push_xy(labeled[i].features[j], labeled[i].label);
                }
                l0_fold_ic[j].push(fa.ic());
                acc.merge(&fa);
            }
        }

        for (vi, var) in ABL_VARIANTS.iter().enumerate() {
            // Per kind: this projection's fold models — the same folds and
            // fitting parameters as `extract_and_fit`, so the full-8 arm IS
            // the control path.
            let mut specs: [FoldSpecs; 2] = [Vec::new(), Vec::new()];
            for fold in &folds {
                let (x, p) = design_kept(&labeled, &fold.train_idx, var.keep);
                let y: Vec<f64> = fold.train_idx.iter().map(|&i| labeled[i].label).collect();
                let n = fold.train_idx.len();
                let ridge = RidgeModel::fit_ridge(&x, &y, n, p, 1.0);
                let huber = RidgeModel::fit_huber(&x, &y, n, p, 1.0, None, 25, 1e-9);
                if var.keep.is_empty() {
                    // Intercept-only contracts (see `huber_location_step`).
                    assert_eq!(
                        ridge.intercept,
                        y.iter().sum::<f64>() / n as f64,
                        "intercept-only Ridge: the intercept must be exactly mean(y)"
                    );
                    assert!(
                        ridge.weights.iter().all(|&w| w == 0.0),
                        "intercept-only Ridge: zero slope on the all-zero column"
                    );
                    assert_eq!(
                        huber.intercept,
                        huber_location_step(&y),
                        "intercept-only Huber: exactly one robust-location step"
                    );
                }
                let (s, e) = (
                    labeled[fold.test_idx[0]].ts_ms,
                    labeled[*fold.test_idx.last().expect("non-empty test fold")].ts_ms + horizon_ms,
                );
                // --- L1: the OOS predictions of both kinds --------------------
                for (k, model) in [ridge, huber].into_iter().enumerate() {
                    let mut fa = OosAcc::default();
                    for &i in &fold.test_idx {
                        let row = &labeled[i];
                        let pred = predict_kept(&model, &row.features, var.keep);
                        let sig_raw = pred * row.mid * PRICE_SCALE as f64;
                        // |signal| is accumulated in TICKS of this symbol so
                        // that it pools across symbols; the census is raw.
                        fa.push(
                            pred,
                            row.label,
                            sig_raw / tick_raw as f64,
                            dir_bucket(sig_raw, thr_eff),
                        );
                    }
                    l1_fold_ic[k][vi].push(fa.ic());
                    l1[k][vi].merge(&fa);
                    specs[k].push((s, e, model));
                }
            }

            // --- L2: the production quoter on each kind's fold models -------
            for (k, kind) in ABL_KINDS.iter().enumerate() {
                let shifted: FoldSpecs = specs[k]
                    .iter()
                    .map(|(s, e, m)| (s + offset_ms, e + offset_ms, m.clone()))
                    .collect();
                let mut strat = SignalQuoter::new(prod.clone(), sym_fcfg(tick_raw), shifted)
                    .with_feature_keep(var.keep.to_vec());
                let report =
                    dte_backtester::run_archive(&files, &mut strat, &sim_cfg).expect("sim runs");
                assert_h5_feed_parity(
                    &strat.tele,
                    n_rows,
                    &format!("{sym_dir} {kind} {}", var.name),
                );
                let tele = &strat.tele;
                let dir = [
                    tele.dir_bid_only.load(std::sync::atomic::Ordering::Relaxed),
                    tele.dir_ask_only.load(std::sync::atomic::Ordering::Relaxed),
                    tele.dir_both.load(std::sync::atomic::Ordering::Relaxed),
                    tele.dir_none.load(std::sync::atomic::Ordering::Relaxed),
                ];
                let raw = per_second_pnl(&report, &windows);
                let (cap, _miss, _pairs) = capture_series(&report, &windows, &mid_rows, offset_ms);
                assert_eq!(cap.len(), raw.len(), "capture/raw alignment");
                println!(
                    "  L2 {kind:<5} {:<18} fills={} rawSR={:.3} capSR={:.3} t={:?}",
                    var.name,
                    report.fills.len(),
                    sharpe(&raw),
                    sharpe(&cap),
                    t0.elapsed()
                );
                l2[k][vi].push(AblRun {
                    sym: si,
                    raw,
                    cap,
                    fills: report.fills.len(),
                    dir,
                });
            }
        }
    }

    // --- L0 readout --------------------------------------------------------
    println!(
        "=== FEATURE ABLATION (FeatureRow v2 · purged WF {}+{} rows · {} ms label · prod α2 quoter · archive {}) ===",
        wf.train_rows,
        wf.test_rows,
        horizon_ms,
        root.display()
    );
    println!("--- L0: univariate OOS IC of each raw slot vs the label (pooled symbols; t over folds × symbols) ---");
    println!("{:<16} {:>9} {:>7}", "slot", "IC", "t");
    for (j, name) in dte_alpha::features::FEATURE_NAMES.iter().enumerate() {
        println!(
            "{name:<16} {:>9} {:>7}",
            fmt_opt(l0[j].ic(), 5),
            fmt_opt(ic_mean_t(&l0_fold_ic[j]).1, 2)
        );
    }

    // --- L1 readout --------------------------------------------------------
    println!("--- L1: offline OOS fits on the KEEP-set projection (pooled symbols) ---");
    println!("    direction census: position-free at the prod α2 thresholds (thr_eff = {thr_eff} raw; neutral = |signal| ≤ thr_eff); |sig| = mean |signal| in ticks");
    println!(
        "{:<18} {:<6} {:>9} {:>7} {:>9} {:>9} {:>10} {:>9} {:>9}",
        "variant", "kind", "IC", "t", "R2", "|sig|", "bid-only%", "ask-only%", "neutral%"
    );
    for (k, kind) in ABL_KINDS.iter().enumerate() {
        for (vi, var) in ABL_VARIANTS.iter().enumerate() {
            let a = &l1[k][vi];
            let n = a.n.max(1) as f64;
            let pct = |c: u64| 100.0 * c as f64 / n;
            println!(
                "{:<18} {kind:<6} {:>9} {:>7} {:>9} {:>9.2} {:>9.1} {:>9.1} {:>9.1}",
                var.name,
                fmt_opt(a.ic(), 5),
                fmt_opt(ic_mean_t(&l1_fold_ic[k][vi]).1, 2),
                fmt_opt(a.r2(), 5),
                a.s_abs_sig / n,
                pct(a.dir[0]),
                pct(a.dir[1]),
                pct(a.dir[2])
            );
        }
    }

    // --- L2 readout: per symbol -------------------------------------------
    println!("--- L2: the prod α2 quoter on the fold models of each arm, per symbol (active OOS windows) ---");
    println!("    census: the quoter's decision calls WITH position — a call wanting both sides counts as bid and as ask");
    println!(
        "{:<18} {:<6} {:>6} {:>9} {:>9} {:>10} {:>7} {:>7} {:>7} {:>7}",
        "variant", "kind", "sym", "rawSR", "capSR", "capDD$", "fills", "bid%", "ask%", "none%"
    );
    for (k, kind) in ABL_KINDS.iter().enumerate() {
        for (vi, var) in ABL_VARIANTS.iter().enumerate() {
            for r in &l2[k][vi] {
                let (bid, ask, none) = dir_shares(r.dir);
                println!(
                    "{:<18} {kind:<6} {:>6} {:>9.3} {:>9.3} {:>10.4} {:>7} {:>7.1} {:>7.1} {:>7.1}",
                    var.name,
                    SYMBOLS[r.sym].0,
                    sharpe(&r.raw),
                    sharpe(&r.cap),
                    max_drawdown(&r.cap) / RAW_QUOTE_PER_USDT,
                    r.fills,
                    bid,
                    ask,
                    none
                );
            }
        }
    }

    // --- L2 readout: pooled + bootstrap ------------------------------------
    let arms: Vec<Vec<PooledArm>> = (0..n_kind)
        .map(|k| (0..n_var).map(|vi| PooledArm::concat(&l2[k][vi])).collect())
        .collect();
    let bar = abl_bar();
    println!("--- L2 pooled: CONCAT of the symbol series at full length + paired circular block bootstrap (block {ABL_BLOCK}, {ABL_DRAWS} draws, seed 0xAB1A) ---");
    println!("    p(vs full-8): two-sided against the full-8 arm of the same kind; p(mean>0) small ⇒ the capture mean is positive; p(mean<0) small ⇒ negative; * = below the Bonferroni bar 0.05/23 = {bar:.5}");
    println!(
        "{:<18} {:<6} {:>9} {:>9} {:>10} {:>7} {:>11} {:>9} {:>9}",
        "variant",
        "kind",
        "capSR",
        "rawSR",
        "capDD$",
        "fills",
        "p(vs full-8)",
        "p(mean>0)",
        "p(mean<0)"
    );
    let boot = |a: &[f64], b: &[f64]| -> Option<f64> {
        (!a.is_empty()).then(|| block_bootstrap_pvalue(a, b, ABL_BLOCK, ABL_DRAWS, ABL_SEED))
    };
    // Per kind: `(arms with a significantly positive capture mean, significantly negative)`.
    let mut flagged: Vec<(usize, usize)> = vec![(0, 0); n_kind];
    // Per kind: `(pooled capture Sharpe, variant)`, for the ranking.
    let mut ranking: Vec<Vec<(f64, usize)>> = vec![Vec::new(); n_kind];
    for k in 0..n_kind {
        let full = &arms[k][ABL_FULL];
        let zeros = vec![0.0; full.cap.len()];
        for (vi, var) in ABL_VARIANTS.iter().enumerate() {
            let arm = &arms[k][vi];
            assert_eq!(
                arm.cap.len(),
                full.cap.len(),
                "every arm pools the same windows"
            );
            let p_vs = if vi == ABL_FULL {
                "-".to_string()
            } else {
                match (boot(&arm.cap, &full.cap), boot(&full.cap, &arm.cap)) {
                    (Some(a), Some(b)) => p_flag(2.0 * a.min(b).min(0.5)),
                    _ => "-".to_string(),
                }
            };
            let (p_pos, p_neg) = match (boot(&arm.cap, &zeros), boot(&zeros, &arm.cap)) {
                (Some(a), Some(b)) => {
                    flagged[k].0 += usize::from(a < bar);
                    flagged[k].1 += usize::from(b < bar);
                    (p_flag(a), p_flag(b))
                }
                _ => ("-".to_string(), "-".to_string()),
            };
            println!(
                "{:<18} {:<6} {:>9.3} {:>9.3} {:>10.4} {:>7} {p_vs:>11} {p_pos:>9} {p_neg:>9}",
                var.name,
                ABL_KINDS[k],
                sharpe(&arm.cap),
                sharpe(&arm.raw),
                max_drawdown(&arm.cap) / RAW_QUOTE_PER_USDT,
                arm.fills
            );
            ranking[k].push((sharpe(&arm.cap), vi));
        }
    }
    for (k, kind) in ABL_KINDS.iter().enumerate() {
        ranking[k].sort_by(|a, b| b.0.total_cmp(&a.0));
        let named = |slice: &[(f64, usize)]| -> Vec<String> {
            slice
                .iter()
                .map(|&(s, vi)| format!("{} {s:+.2}", ABL_VARIANTS[vi].name))
                .collect()
        };
        let worst: Vec<(f64, usize)> = ranking[k][n_var - 3..].iter().rev().copied().collect();
        println!(
            "SUMMARY [{kind}]: capture mean > 0 at the Bonferroni bar: {}/{n_var}; < 0: {}/{n_var} | best pooled capture SR: {} | worst: {}",
            flagged[k].0,
            flagged[k].1,
            named(&ranking[k][..3]).join(", "),
            named(&worst).join(", ")
        );
    }
    println!("reading: an arm has economic content only if its L2 capture beats the intercept-only arm after fees — a higher L1 IC is evidence of neither");
    println!("total runtime: {:?}", t0.elapsed());

    // Mechanical asserts only (the verdicts are the tables above): every
    // arm ran every symbol (the H5 guard held inside each pass), and the
    // CONTROL CHECK — the untouched Ridge arm is the committed control path.
    for k in 0..n_kind {
        for vi in 0..n_var {
            assert_eq!(
                l2[k][vi].len(),
                SYMBOLS.len(),
                "arm {vi} of {} did not run every symbol",
                ABL_KINDS[k]
            );
        }
    }
    let full_ridge = &arms[0][ABL_FULL];
    pin.assert_fills(full_ridge.fills, "gate_feature_ablation full-8 ridge");
    pin.assert_sharpe(
        sharpe(&full_ridge.raw),
        "gate_feature_ablation full-8 ridge (concat pooling)",
    );
    pin.assert_sharpe_trunc(
        sharpe(&control_raw_tfa(&l2[0][ABL_FULL])),
        "gate_feature_ablation full-8 ridge (truncate-to-shortest pooling)",
    );
}

/// `OosAcc` — streaming and merged — must agree with the direct formulas:
/// IC == `pearson_ic`, R² == `1 − SSE/SST` against the OOS label mean, the
/// merge == one pass, the direction census and the |signal| sums exact.
#[test]
fn oos_acc_matches_pearson_ic_and_direct_r2() {
    let pairs: Vec<(f64, f64)> = (0..64)
        .map(|i| {
            let p = i as f64 * 0.1 - 3.15;
            let y = 0.3 * p + ((i * 7) % 11) as f64 * 0.05 - 0.25;
            (p, y)
        })
        .collect();
    let (mut one, mut a, mut b) = (OosAcc::default(), OosAcc::default(), OosAcc::default());
    let (mut preds, mut ys, mut sum_abs_sig) = (Vec::new(), Vec::new(), 0.0);
    let mut census = [0u64; 4];
    for (i, &(p, y)) in pairs.iter().enumerate() {
        let sig_raw = p * 7.0;
        let bucket = dir_bucket(sig_raw, 2.0);
        census[bucket] += 1;
        sum_abs_sig += sig_raw.abs();
        one.push(p, y, sig_raw, bucket);
        if i % 2 == 0 {
            a.push(p, y, sig_raw, bucket);
        } else {
            b.push(p, y, sig_raw, bucket);
        }
        preds.push(p);
        ys.push(y);
    }
    a.merge(&b);
    let ic = pearson_ic(&preds, &ys).expect("non-constant sample");
    let my = ys.iter().sum::<f64>() / ys.len() as f64;
    let sst: f64 = ys.iter().map(|y| (y - my).powi(2)).sum();
    let sse: f64 = preds.iter().zip(&ys).map(|(p, y)| (y - p).powi(2)).sum();
    for acc in [&one, &a] {
        assert_eq!(acc.n, 64);
        assert!((acc.ic().expect("IC") - ic).abs() < 1e-12);
        assert!((acc.r2().expect("R2") - (1.0 - sse / sst)).abs() < 1e-12);
        assert!((acc.s_abs_sig - sum_abs_sig).abs() < 1e-9);
        assert_eq!(acc.dir, census);
    }

    // A constant prediction (the intercept-only case) has no IC but an R².
    let mut c = OosAcc::default();
    c.push_xy(0.5, 1.0);
    c.push_xy(0.5, -1.0);
    assert!(c.ic().is_none());
    assert!(c.r2().is_some());
    assert_eq!(c.ic(), OosAcc::default().ic(), "fewer than 2 rows");

    // Fold statistics: mean 0.3, sd 0.1414…, se 0.1 → t = 3.
    let (m, t) = ic_mean_t(&[Some(0.2), Some(0.4), None]);
    assert!((m.expect("mean") - 0.3).abs() < 1e-12);
    assert!((t.expect("t") - 3.0).abs() < 1e-9);
    assert_eq!(ic_mean_t(&[Some(0.5)]), (Some(0.5), None));
    assert_eq!(ic_mean_t(&[None, None]), (None, None));

    // Direction buckets at the threshold, and the text helpers.
    assert_eq!((dir_bucket(51.0, 50.0), dir_bucket(-51.0, 50.0)), (0, 1));
    assert_eq!((dir_bucket(50.0, 50.0), dir_bucket(0.0, 50.0)), (2, 2));
    assert_eq!(fmt_opt(None, 3), "-");
    assert_eq!(fmt_opt(Some(0.123456), 3), "0.123");
    assert_eq!(fmt_opt_e(Some(0.000_012_34), 2), "1.23e-5");
    assert_eq!(fmt_opt_e(None, 2), "-");
    assert!((abl_bar() - 0.05 / 23.0).abs() < 1e-15);
    assert_eq!(p_flag(0.001), "0.0010*");
    assert_eq!(p_flag(0.01), "0.0100");
}

/// The ablation projection and the intercept-only fits against their
/// contracts: `predict_kept` is `predict` on the untouched vector (identity)
/// and on the projected design (projection); the EMPTY keep set is one
/// all-zero column; Ridge on it is exactly `mean(y)` with a zero slope;
/// Huber on it is exactly ONE robust-location step ([`huber_location_step`])
/// — and on a sample with an outlier that is NOT `mean(y)`.
#[test]
fn ablation_projection_and_intercept_only_fits_match_their_contract() {
    let rows: Vec<LabeledRow> = (0..40)
        .map(|i| LabeledRow {
            ts_ms: i,
            mid: 100.0,
            features: [
                i as f64,
                (i % 7) as f64,
                0.5,
                -1.0,
                2.0 * i as f64,
                3.0,
                4.0,
                5.0,
            ],
            label: 0.001 * i as f64,
        })
        .collect();
    let all: Vec<usize> = (0..rows.len()).collect();
    // One outlier at the end: it drags mean(y), barely the robust location.
    let mut y: Vec<f64> = rows.iter().map(|r| r.label).collect();
    y[39] = 2.0;
    let mean_y = y.iter().sum::<f64>() / y.len() as f64;

    // Projection: design_kept keeps the named slots in the given order.
    let (x24, p24) = design_kept(&rows, &all, &[1, 4]);
    assert_eq!((p24, x24.len()), (2, 80));
    assert_eq!(&x24[..6], &[0.0, 0.0, 1.0, 2.0, 2.0, 4.0]);
    let m24 = RidgeModel::fit_ridge(&x24, &y, 40, p24, 1.0);
    for r in &rows {
        assert_eq!(
            predict_kept(&m24, &r.features, &[1, 4]),
            m24.predict(&[r.features[1], r.features[4]])
        );
    }
    // Identity: predict_kept IS predict on the untouched vector.
    let identity: Vec<usize> = (0..ABL_N).collect();
    let (x8, p8) = design_kept(&rows, &all, &identity);
    assert_eq!(p8, ABL_N);
    assert_eq!(&x8[..ABL_N], &rows[0].features);
    let m8 = RidgeModel::fit_ridge(&x8, &y, 40, p8, 1.0);
    for r in &rows {
        assert_eq!(
            predict_kept(&m8, &r.features, &identity),
            m8.predict(&r.features)
        );
    }

    // EMPTY keep: one all-zero column.
    let (xz, pz) = design_kept(&rows, &all, &[]);
    assert_eq!((pz, xz.len()), (1, 40));
    assert!(xz.iter().all(|&v| v == 0.0));
    let ridge0 = RidgeModel::fit_ridge(&xz, &y, 40, 1, 1.0);
    assert_eq!(ridge0.weights, vec![0.0]);
    assert_eq!(ridge0.intercept.to_bits(), mean_y.to_bits());
    let huber0 = RidgeModel::fit_huber(&xz, &y, 40, 1, 1.0, None, 25, 1e-9);
    let step = huber_location_step(&y);
    assert_eq!(huber0.intercept.to_bits(), step.to_bits());
    assert_ne!(huber0.intercept.to_bits(), mean_y.to_bits());
    assert!(
        huber0.intercept < mean_y - 0.03,
        "the robust location must resist the outlier (step {step}, mean {mean_y})"
    );
    // The quoter's projection of the empty set is the constant prediction.
    assert_eq!(
        predict_kept(&huber0, &rows[3].features, &[]).to_bits(),
        step.to_bits()
    );
    // Median convention: odd / even counts.
    assert_eq!(abl_median(&[3.0, 1.0, 2.0]), 2.0);
    assert_eq!(abl_median(&[4.0, 1.0, 3.0, 2.0]), 2.5);
}

#[test]
fn pooled_arm_concat_and_truncation_follow_the_two_pooling_conventions() {
    let run = |sym: usize, raw: &[f64], cap: &[f64]| AblRun {
        sym,
        raw: raw.to_vec(),
        cap: cap.to_vec(),
        fills: sym + 1,
        dir: [sym as i64, 0, 1, 2],
    };
    let runs = [
        run(0, &[1.0, 2.0, 3.0], &[10.0, 20.0, 30.0]),
        run(1, &[4.0, 5.0], &[40.0, 50.0]),
    ];
    let arm = PooledArm::concat(&runs);
    assert_eq!(arm.raw, vec![1.0, 2.0, 3.0, 4.0, 5.0]);
    assert_eq!(arm.cap, vec![10.0, 20.0, 30.0, 40.0, 50.0]);
    assert_eq!((arm.fills, arm.dir), (3, [1, 0, 2, 4]));
    // Truncate-to-shortest: both symbols cut to the shortest (2) first.
    assert_eq!(control_raw_tfa(&runs), vec![1.0, 2.0, 4.0, 5.0]);
    let (bid, ask, none) = dir_shares([3, 2, 1, 4]);
    assert!(
        (bid - 40.0).abs() < 1e-12 && (ask - 30.0).abs() < 1e-12 && (none - 40.0).abs() < 1e-12
    );
}

// --- QUEUE MARK-OUT (2026-12-12): what does a fill cost, by queue position? --
//
// After H5 every economic gate is negative after fees. The queue mark-out
// splits every own fill of the production α2 pass into what it earned and
// what it paid, in TICKS of its symbol — the passive trader's account:
//
//   edge@Δ  = half_spread(placement) + mark-out@Δ − fee,
//   mark-out@Δ = sign · (mid(t_fill + Δ) − fill_price) / tick,
//
// a positive mark-out = the mid moved in our favour. A fill is a payment of
// the half spread against an adverse move plus the fee; `edge < 0` means
// the passive side paid for the privilege of being filled.
//
// * **Horizons** Δ ∈ {100 ms, 1 s, 10 s, 60 s}. The mid is the first
//   feature row at/after `t_fill + Δ` on the exchange axis (the
//   `capture_series` boundary convention); a partner later than
//   `Δ + QM_GAP_MS` means "no data" (the fill sits at an archive tail or a
//   recorder outage) and the fill drops out of THAT horizon only.
// * **Selections**: per symbol; by RANK of the placement-time queue ahead
//   (quartiles of the pooled `q_ahead_proxy_raw` — the
//   `sim.rs::materialize_place` rule at the decision instant); by
//   `q_fill = q_ahead_at_fill / qty` (was the level in front of us already
//   empty when we filled?).
// * **Statistics**: qty-weighted means; `±` is the qty-weighted standard
//   error over fills (the classic `sd/√n` under equal weights).
//
// Verdict (PRINTED): front bucket (Q1) vs back bucket (Q4) at Δ = 1 s — is
// the back of the queue measurably more toxic (2σ bar)? Mechanical asserts:
// the H5 feed-parity guard on the pass and the control fill pin.
//
// ```sh
// DTE_ARCHIVE_DIR="C:/Users/Pashtet/Desktop/dte-htf/data/frozen_v07" \
//   DTE_CONTROL_JSON='{"fills":3732,"sharpe":-33.338,"sharpe_trunc":-35.046}' \
//   cargo test --release -j 2 -p dte-alpha --test gate_ridge_oos -- --ignored --nocapture gate_queue_markout
// ```

/// Mark-out horizons (ms).
const QM_HORIZONS_MS: [i64; 4] = [100, 1_000, 10_000, 60_000];
/// Index of the headline horizon (1 s) in [`QM_HORIZONS_MS`].
const QM_H1: usize = 1;
/// Queue-ahead buckets: quartiles of the pooled placement-time queue.
const QM_BUCKETS: usize = 4;
/// A mark-out partner later than `t_fill + Δ + this` (ms) is "no data".
const QM_GAP_MS: i64 = 60_000;

/// One own fill of the production α2 pass, with its placement geometry.
#[derive(Clone, Copy)]
struct QFill {
    /// Symbol index ([`SYMBOLS`] order).
    sym: usize,
    /// Fill time on the exchange axis (ms) — the `mid_rows` axis.
    ts_ms: i64,
    /// `+1` bought (bid fill) / `−1` sold: the mark-out sign.
    sign: f64,
    /// Fill price (USDT).
    price_usdt: f64,
    /// Filled quantity (raw) — the statistic weight.
    qty_raw: i64,
    /// Maker fee in ticks: `fee_raw_quote / qty_raw / tick`.
    fee_ticks: f64,
    /// Half spread at placement, ticks.
    half_spread_ticks: f64,
    /// Queue ahead of us at our price at the DECISION instant (raw) — the
    /// rank-bucket key (`PlaceLog::q_ahead_proxy_raw`).
    q_ahead_place: i64,
    /// Queue ahead when the fill happened, in order sizes:
    /// `q_ahead_at_fill / qty_raw` (0 = the level in front was already empty).
    q_fill: f64,
}

impl QFill {
    /// Signed mark-out `h_ms` after the fill, in ticks: the first mid row
    /// at/after `t_fill + Δ`; `None` without a data partner (none behind,
    /// or only one later than `Δ + QM_GAP_MS`). `mid_rows` and the fill
    /// price are USDT, `tick_raw` is the tick in raw price units.
    fn markout(&self, mid_rows: &[(i64, f64)], tick_raw: i64, h_ms: i64) -> Option<f64> {
        let due = self.ts_ms + h_ms;
        let i = mid_rows.partition_point(|r| r.0 < due);
        let &(ts, mid) = mid_rows.get(i)?;
        let tick_usdt = tick_raw as f64 / PRICE_SCALE as f64;
        (ts <= due + QM_GAP_MS).then(|| self.sign * (mid - self.price_usdt) / tick_usdt)
    }

    /// `edge@Δ = half_spread + mark-out − fee` (ticks) for a known mark-out.
    fn edge(&self, markout_ticks: f64) -> f64 {
        self.half_spread_ticks + markout_ticks - self.fee_ticks
    }
}

/// Qty-weighted mean; `None` when the total weight is 0.
fn qm_wmean(vals: &[f64], w: &[f64]) -> Option<f64> {
    assert_eq!(vals.len(), w.len(), "qm_wmean: length mismatch");
    let (mut sw, mut sx) = (0.0, 0.0);
    for (&v, &wi) in vals.iter().zip(w) {
        sw += wi;
        sx += wi * v;
    }
    (sw > 0.0).then(|| sx / sw)
}

/// `(qty-weighted mean, standard error over the observations)` with
/// `se² = Σw·(x−μ)² / (Σw · (n−1))` — exactly `sd/√n` under equal weights.
/// `None` for fewer than two values.
fn qm_mean_se(vals: &[f64], w: &[f64]) -> Option<(f64, f64)> {
    assert_eq!(vals.len(), w.len(), "qm_mean_se: length mismatch");
    let mu = qm_wmean(vals, w)?;
    if vals.len() < 2 {
        return None;
    }
    let (mut sw, mut ss) = (0.0, 0.0);
    for (&v, &wi) in vals.iter().zip(w) {
        let d = v - mu;
        sw += wi;
        ss += wi * d * d;
    }
    Some((mu, (ss / (sw * (vals.len() - 1) as f64)).sqrt()))
}

/// `mean ± se` text (`-` when undefined).
fn qm_pm(vals: &[f64], w: &[f64]) -> String {
    qm_mean_se(vals, w).map_or("-".to_string(), |(m, se)| format!("{m:+.2} ± {se:.2}"))
}

/// Bucket of a placement-time queue `q` (0 = front): the number of quartile
/// edges it is strictly above (`q ≤ p25` → Q1 … `q > p75` → Q4).
fn qm_bucket(q: i64, edges: &[i64; 3]) -> usize {
    edges.iter().filter(|&&e| q > e).count()
}

/// Column captions of the mark-out readout ([`qm_print_row`]).
fn qm_header() {
    println!(
        "{:<30} {:>6} {:>14} {:>16} {:>9} {:>16}",
        "selection", "n", "half", "mark", "fee", "edge"
    );
}

/// One table line of the mark-out readout.
fn qm_print_row(label: &str, n: usize, half: &str, mark: &str, fee: &str, edge: &str) {
    println!("{label:<30} {n:>6} {half:>14} {mark:>16} {fee:>9} {edge:>16}");
}

/// QUEUE MARK-OUT — see the section doc above. The verdict is PRINTED.
#[test]
#[ignore = "QUEUE MARK-OUT — needs the FROZEN archive: DTE_ARCHIVE_DIR=<frozen_v07 abs path>"]
fn gate_queue_markout() {
    let t0 = std::time::Instant::now();
    let root = std::path::PathBuf::from(
        std::env::var("DTE_ARCHIVE_DIR").unwrap_or_else(|_| "data/frozen_v07".into()),
    );
    let pin = control_pin();
    let horizon_ms = 250;
    let wf = WfConfig {
        train_rows: 60_000,
        test_rows: 10_000,
        embargo_ms: 500,
        label_horizon_ms: horizon_ms,
    };
    let sim_cfg = SimConfig::default();

    let mut fills: Vec<QFill> = Vec::new();
    let mut mids: Vec<Vec<(i64, f64)>> = Vec::new();
    // H6 diagnostic: per-second samples of the passes inside the fold
    // windows before / after the no-data gaps are cut out.
    let (mut samples_unsplit, mut samples_active) = (0usize, 0usize);

    for (si, &(sym_dir, tick_raw)) in SYMBOLS.iter().enumerate() {
        println!("=== {sym_dir} ===");
        let files = sym_files(&root, sym_dir);
        let (fold_specs, _huber_specs, _n_labeled, n_rows, _events, mid_rows) =
            extract_and_fit(&files, tick_raw, horizon_ms, wf, t0);
        let fold_windows: Vec<(i64, i64)> = fold_specs.iter().map(|(s, e, _)| (*s, *e)).collect();
        let windows = active_windows(&fold_windows, &mid_rows);
        let offset_ms = cal_offset_ms(&files);
        let mut strat = SignalQuoter::new(
            QuoterCfg::prod(2.0),
            sym_fcfg(tick_raw),
            fold_specs
                .iter()
                .map(|(s, e, m)| (s + offset_ms, e + offset_ms, m.clone()))
                .collect(),
        );
        let report = dte_backtester::run_archive(&files, &mut strat, &sim_cfg).expect("sim runs");
        assert_h5_feed_parity(&strat.tele, n_rows, &format!("{sym_dir} markout pass"));
        let places: HashMap<u64, PlaceLog> = strat
            .tele
            .places_log
            .lock()
            .expect("places log readable")
            .iter()
            .map(|p| (p.order_id, p.clone()))
            .collect();
        drop(strat);
        samples_unsplit += per_second_pnl(&report, &fold_windows).len();
        samples_active += per_second_pnl(&report, &windows).len();

        let tick = tick_raw as f64;
        for f in &report.fills {
            // Every fill joins a logged placement (the audit gate asserts
            // the same identity); the placement carries the spread and the
            // decision-time queue the fill is classified by.
            let place = places.get(&f.order_id).unwrap_or_else(|| {
                panic!(
                    "{sym_dir}: fill of order {} has no logged placement",
                    f.order_id
                )
            });
            let qty = f.qty_raw as f64;
            fills.push(QFill {
                sym: si,
                ts_ms: f.ts_ns / 1_000_000 - offset_ms,
                sign: if f.side == Side::Bid { 1.0 } else { -1.0 },
                price_usdt: f.price_raw as f64 / PRICE_SCALE as f64,
                qty_raw: f.qty_raw,
                fee_ticks: f.fee_raw_quote as f64 / qty / tick,
                half_spread_ticks: place.spread_ticks / 2.0,
                q_ahead_place: place.q_ahead_proxy_raw,
                q_fill: f.q_ahead_at_fill as f64 / qty,
            });
        }
        println!(
            "  {} fill records joined to placements, {} active windows, t={:?}",
            report.fills.len(),
            windows.len(),
            t0.elapsed()
        );
        mids.push(mid_rows);
    }

    // Mark-out per fill per horizon (`None` = no data partner).
    assert!(!fills.is_empty(), "the prod quoter never filled");
    let marks: Vec<[Option<f64>; 4]> = fills
        .iter()
        .map(|f| QM_HORIZONS_MS.map(|h| f.markout(&mids[f.sym], SYMBOLS[f.sym].1, h)))
        .collect();
    let weights: Vec<f64> = fills.iter().map(|f| f.qty_raw as f64).collect();
    // One table line for a selection of fill indices at horizon `hi`: the
    // fills without a data partner at that horizon drop out.
    let row = |label: &str, sel: &[usize], hi: usize| {
        let kept: Vec<usize> = sel
            .iter()
            .copied()
            .filter(|&i| marks[i][hi].is_some())
            .collect();
        let w: Vec<f64> = kept.iter().map(|&i| weights[i]).collect();
        let col = |get: &dyn Fn(usize) -> f64| -> String {
            let xs: Vec<f64> = kept.iter().map(|&i| get(i)).collect();
            qm_pm(&xs, &w)
        };
        qm_print_row(
            label,
            kept.len(),
            &col(&|i| fills[i].half_spread_ticks),
            &col(&|i| marks[i][hi].unwrap()),
            &col(&|i| fills[i].fee_ticks),
            &col(&|i| fills[i].edge(marks[i][hi].unwrap())),
        );
    };
    let all: Vec<usize> = (0..fills.len()).collect();

    println!(
        "=== QUEUE MARK-OUT (prod α2 ridge folds · {} own fills · archive {}; ticks, qty-weighted, mean ± se over fills) ===",
        fills.len(),
        root.display()
    );
    println!("edge@Δ = half_spread(placement) + mark-out@Δ − fee; mark-out = sign·(mid(t+Δ) − fill)/tick, positive = the mid moved in our favour");
    println!("a fill without a mid row within Δ + {QM_GAP_MS} ms drops out of that horizon only");
    for (hi, &h) in QM_HORIZONS_MS.iter().enumerate() {
        println!("--- Δ = {h} ms ---");
        qm_header();
        for (si, &(sym_dir, _)) in SYMBOLS.iter().enumerate() {
            let sel: Vec<usize> = all
                .iter()
                .copied()
                .filter(|&i| fills[i].sym == si)
                .collect();
            row(sym_dir, &sel, hi);
        }
        row("ALL", &all, hi);
    }

    // --- by rank of the placement-time queue --------------------------------
    println!("--- by placement-time queue ahead (quartiles of the pooled q_ahead_proxy_raw) ---");
    let mut q_sorted: Vec<i64> = fills.iter().map(|f| f.q_ahead_place).collect();
    q_sorted.sort_unstable();
    let edges = [
        audit_pct(&q_sorted, 0.25),
        audit_pct(&q_sorted, 0.50),
        audit_pct(&q_sorted, 0.75),
    ];
    println!(
        "placement-time queue ahead (raw): p10 {} p25 {} p50 {} p75 {} p90 {}",
        audit_pct(&q_sorted, 0.10),
        edges[0],
        edges[1],
        edges[2],
        audit_pct(&q_sorted, 0.90)
    );
    let mut buckets: Vec<Vec<usize>> = vec![Vec::new(); QM_BUCKETS];
    for (i, f) in fills.iter().enumerate() {
        buckets[qm_bucket(f.q_ahead_place, &edges)].push(i);
    }
    assert_eq!(QM_BUCKETS, 4, "the bucket labels below assume four buckets");
    let bucket_names = [
        format!("Q1 front (q ≤ {})", edges[0]),
        format!("Q2 ({} < q ≤ {})", edges[0], edges[1]),
        format!("Q3 ({} < q ≤ {})", edges[1], edges[2]),
        format!("Q4 back (q > {})", edges[2]),
    ];
    for (hi, &h) in QM_HORIZONS_MS.iter().enumerate() {
        println!("--- Δ = {h} ms ---");
        qm_header();
        for (b, name) in bucket_names.iter().enumerate() {
            row(name, &buckets[b], hi);
        }
    }

    // --- by the queue at the fill instant -----------------------------------
    println!("--- by q_fill = q_ahead_at_fill / qty (was the level in front already empty?) ---");
    let q_fill_zero: Vec<usize> = all
        .iter()
        .copied()
        .filter(|&i| fills[i].q_fill == 0.0)
        .collect();
    let q_fill_pos: Vec<usize> = all
        .iter()
        .copied()
        .filter(|&i| fills[i].q_fill > 0.0)
        .collect();
    println!(
        "q_fill == 0: {} fills; q_fill > 0: {} fills (pooled p50 {} / p90 {} order sizes ahead at the fill)",
        q_fill_zero.len(),
        q_fill_pos.len(),
        {
            let mut v: Vec<f64> = fills.iter().map(|f| f.q_fill).collect();
            v.sort_by(f64::total_cmp);
            v[(v.len() * 50).div_ceil(100).clamp(1, v.len()) - 1]
        },
        {
            let mut v: Vec<f64> = fills.iter().map(|f| f.q_fill).collect();
            v.sort_by(f64::total_cmp);
            v[(v.len() * 90).div_ceil(100).clamp(1, v.len()) - 1]
        }
    );
    for (hi, &h) in QM_HORIZONS_MS.iter().enumerate() {
        println!("--- Δ = {h} ms ---");
        qm_header();
        row("q_fill == 0", &q_fill_zero, hi);
        row("q_fill > 0", &q_fill_pos, hi);
    }

    // --- verdict: front vs back at the headline horizon ---------------------
    let hi = QM_H1;
    let mean_se = |sel: &[usize]| -> Option<(f64, f64)> {
        let kept: Vec<usize> = sel
            .iter()
            .copied()
            .filter(|&i| marks[i][hi].is_some())
            .collect();
        let w: Vec<f64> = kept.iter().map(|&i| weights[i]).collect();
        let xs: Vec<f64> = kept
            .iter()
            .map(|&i| fills[i].edge(marks[i][hi].unwrap()))
            .collect();
        qm_mean_se(&xs, &w)
    };
    match (mean_se(&buckets[0]), mean_se(&buckets[3])) {
        (Some((m1, s1)), Some((m4, s4))) => {
            let (diff, se) = (m1 - m4, (s1 * s1 + s4 * s4).sqrt());
            let z = if se > 0.0 { diff / se } else { 0.0 };
            println!(
                "QUEUE MARK-OUT VERDICT (Δ = {} ms): front Q1 {m1:+.2} vs back Q4 {m4:+.2} ticks → difference {diff:+.2} ± {se:.2} ({z:+.1}σ) — {}",
                QM_HORIZONS_MS[hi],
                if z.abs() < 2.0 {
                    "front and back are indistinguishable at the 2σ bar"
                } else if diff > 0.0 {
                    "the back of the queue is measurably MORE toxic: the queue position a fill comes from carries information"
                } else {
                    "the back of the queue is measurably LESS toxic: sign reversed — check the bucketing before reading anything into it"
                }
            );
        }
        _ => println!(
            "QUEUE MARK-OUT VERDICT (Δ = {} ms): UNAVAILABLE — a rank bucket has fewer than two fills with a data partner",
            QM_HORIZONS_MS[hi]
        ),
    }
    println!(
        "H6 diagnostic: per-second samples inside the fold windows — unsplit {samples_unsplit} vs active (no-data gaps cut out) {samples_active} ({:.1}% of the unsplit samples were no-data zeros)",
        100.0 * (1.0 - samples_active as f64 / samples_unsplit.max(1) as f64)
    );
    println!("total runtime: {:?}", t0.elapsed());

    // Mechanical assert only (the verdict is printed above): the CONTROL
    // CHECK — the pass is the committed control path.
    pin.assert_fills(fills.len(), "gate_queue_markout");
}

/// `Some(x)` within `1e-9` of `want`.
fn qm_approx(got: Option<f64>, want: f64) -> bool {
    got.is_some_and(|x| (x - want).abs() < 1e-9)
}

/// Queue mark-out arithmetic on a hand-counted case: the mark-out partner
/// rule (first mid at/after `t + Δ`, nothing behind a stall), the edge
/// identity with the fee in ticks, the qty-weighted mean and its standard
/// error, and the rank buckets.
#[test]
fn queue_markout_arithmetic_matches_a_hand_counted_case() {
    // Maker fee 0.02 % of notional at 100 USDT with a 0.01 tick = 2 ticks.
    let f = QFill {
        sym: 0,
        ts_ms: 10_000,
        sign: 1.0,
        price_usdt: 100.0,
        qty_raw: 5_000,
        fee_ticks: 2.0e-4 * 100.0 / 0.01,
        half_spread_ticks: 0.5,
        q_ahead_place: 7_000,
        q_fill: 0.0,
    };
    let mids: Vec<(i64, f64)> = vec![
        (0, 99.0),
        (9_500, 100.0),
        (10_050, 100.02),
        (10_980, 100.01),
        (11_200, 99.96),
        (900_000, 98.0),
    ];
    assert!(qm_approx(Some(f.fee_ticks), 2.0));
    // Δ = 100 ms: the first row at/after 10 100 ms is the 10 980 one.
    assert!(qm_approx(f.markout(&mids, 100, 100), 1.0));
    // Δ = 1 s: the 11 200 row (a stall shorter than the gap is fine).
    assert!(qm_approx(f.markout(&mids, 100, 1_000), -4.0));
    // Δ = 10 s: the only partner is 880 s late → no data.
    assert_eq!(f.markout(&mids, 100, 10_000), None);
    // No partner at all; an ask fill flips the sign (the mid fell below
    // our sell price: +1 tick for the short).
    assert_eq!(f.markout(&mids[..2], 100, 1_000), None);
    let ask = QFill {
        sign: -1.0,
        price_usdt: 100.02,
        ..f
    };
    assert!(qm_approx(ask.markout(&mids, 100, 100), 1.0));
    assert_eq!(f.edge(1.0), 0.5 + 1.0 - 2.0);
    assert_eq!(ask.edge(0.25), 0.5 + 0.25 - 2.0);

    // Equal weights are the classic mean ± sd/√n; a dropped weight counts.
    assert_eq!(qm_wmean(&[], &[]), None);
    assert_eq!(qm_wmean(&[1.0, 2.0], &[0.0, 0.0]), None);
    let (m, se) = qm_mean_se(&[1.0, 2.0, 3.0, 10.0], &[1.0; 4]).expect("n = 4");
    assert!((m - 4.0).abs() < 1e-12 && (se - (50.0_f64 / 12.0).sqrt()).abs() < 1e-12);
    // mean 2, sd 1 over 3 values → se 1/√3 = 0.577.
    assert_eq!(qm_pm(&[1.0, 2.0, 3.0], &[1.0, 1.0, 1.0]), "+2.00 ± 0.58");
    assert_eq!(qm_pm(&[7.0, 9.0], &[1.0, 0.0]), "+7.00 ± 0.00");
    assert_eq!(qm_mean_se(&[1.0], &[1.0]), None);
    assert_eq!(qm_pm(&[], &[]), "-");

    // Rank buckets: q ≤ p25 → Q1 … q > p75 → Q4.
    let sorted = [0, 0, 1, 2, 5, 9];
    let edges = [
        audit_pct(&sorted, 0.25),
        audit_pct(&sorted, 0.50),
        audit_pct(&sorted, 0.75),
    ];
    assert_eq!(edges, [0, 1, 5]);
    assert_eq!([0, 1, 3, 9].map(|q| qm_bucket(q, &edges)), [0, 1, 2, 3]);
    // Degenerate edges (one dominant value): the value lands in Q1 only.
    let flat = [0, 0, 0, 0, 3];
    assert_eq!(
        [
            audit_pct(&flat, 0.25),
            audit_pct(&flat, 0.50),
            audit_pct(&flat, 0.75)
        ],
        [0, 0, 0]
    );
    assert_eq!((qm_bucket(0, &[0, 0, 0]), qm_bucket(3, &[0, 0, 0])), (0, 3));
}

/// H5 REGRESSION TEST (2026-12-12): the quoter's extractor feed keeps EVERY
/// book update of a batch and matches a hand-fed extractor — the production
/// converter is the only sim→wire path. The harness's former private copy
/// truncated a batch to the 16-update inline window: with the best quotes
/// at the END of the batch (as here) the quoter saw a one-sided book and
/// produced no row at all; with any ordering its book lost the tail levels
/// ([`dte_core::book::OrderBook::state_hash`] differs). Pins, on an
/// 80-update batch: the feed travels as a whole `BookLarge`, the quoter's
/// feature row and its extractor's book state equal the hand-fed reference
/// bit for bit, the row counter agrees; a 16-update batch travels as the
/// inline `Book`; and — the adversarial flip side of the counter — a
/// crossed book IS counted in `rows_crossed`.
#[test]
fn quoter_feed_keeps_every_book_update_and_matches_a_hand_fed_extractor() {
    use dte_core::events::{BookUpdate, UpdateKind};
    use dte_core::fixed::{Price, Qty};

    fn upd(side: Side, price_raw: i64, qty_raw: i64) -> BookUpdate {
        BookUpdate {
            side,
            price: Price::from_raw(price_raw).expect("valid price"),
            kind: UpdateKind::Set(Qty::from_raw(qty_raw).expect("valid qty")),
        }
    }
    fn book_ev(ts_ms: i64, updates: Vec<BookUpdate>) -> SimEvent {
        SimEvent::Book {
            ts_local_ns: ts_ms * 1_000_000,
            seq: 1,
            snapshot: SnapshotKind::Replace,
            updates,
        }
    }
    // One `on_event` call on the book the simulator would hold after the
    // event (no folds ⇒ no quoting: only the feed is under test).
    fn drive(quoter: &mut SignalQuoter, ev: &SimEvent) -> Vec<Action> {
        let mut book = dte_core::OrderBook::new();
        if let SimEvent::Book {
            snapshot, updates, ..
        } = ev
        {
            dte_strategy::apply_book_to(&mut book, *snapshot, updates);
        }
        let ctx = dte_backtester::EventCtx {
            event: ev,
            book: &book,
            position_raw: 0,
            open_orders: &[],
            sim_time_ns: ev.ts_local_ns(),
            next_order_id: 1,
        };
        quoter.on_event(&ctx)
    }

    // 40 asks, then 40 bids, best quotes LAST of each side.
    let mut updates = Vec::new();
    for k in (0..40).rev() {
        updates.push(upd(Side::Ask, 1_000_200 + 100 * k, 50_000 + k));
    }
    for k in (0..40).rev() {
        updates.push(upd(Side::Bid, 1_000_000 - 100 * k, 40_000 + k));
    }
    assert_eq!(updates.len(), 80);
    let big = book_ev(1_000, updates);
    let mut hand = FeatureExtractor::new();
    let fcfg = sym_fcfg(100);
    let mut quoter = SignalQuoter::new(QuoterCfg::prod(2.0), sym_fcfg(100), vec![]);

    // The feed: a whole BookLarge (the truncated private copy built an
    // inline Book with 16 of the 80 updates).
    let wire = dte_strategy::wire_from_sim(&big);
    assert!(
        matches!(&wire, WireEvent::BookLarge(b) if b.updates.len() == 80),
        "an 80-update batch must travel whole, got {wire:?}"
    );
    let reference = hand.on_event(&wire, &fcfg);
    assert_eq!(reference.len(), 1, "one row on a two-sided book");
    assert_eq!((reference[0].mid, reference[0].spread_ticks), (100.01, 2.0));
    assert!(
        drive(&mut quoter, &big).is_empty(),
        "no fold: nothing to quote"
    );
    let row = quoter
        .last_row
        .expect("H5 regression: the quoter must hold the batch's feature row (the truncated feed left it one-sided)");
    assert_eq!(
        row, reference[0],
        "H5 regression: the quoter's row must equal the hand-fed extractor's"
    );
    assert_eq!(
        quoter.extractor.book().state_hash(),
        hand.book().state_hash(),
        "H5 regression: the quoter's book lost levels"
    );
    let rl = std::sync::atomic::Ordering::Relaxed;
    assert_eq!(quoter.tele.rows.load(rl), 1);
    assert_eq!(quoter.tele.rows_crossed.load(rl), 0);

    // Exactly the inline window travels as the inline Book (same parity).
    let small = book_ev(
        2_000,
        vec![
            upd(Side::Bid, 1_000_000, 1_000),
            upd(Side::Ask, 1_000_200, 1_000),
        ],
    );
    assert!(matches!(
        dte_strategy::wire_from_sim(&small),
        WireEvent::Book(_)
    ));
    let reference2 = hand.on_event(&dte_strategy::wire_from_sim(&small), &fcfg);
    drive(&mut quoter, &small);
    assert_eq!(quoter.last_row, reference2.last().copied());
    assert_eq!(quoter.tele.rows.load(rl), 2);

    // Adversarial: a crossed book still emits a row — it must be COUNTED.
    let crossed = book_ev(
        3_000,
        vec![
            upd(Side::Bid, 1_000_400, 1_000),
            upd(Side::Ask, 1_000_200, 1_000),
        ],
    );
    drive(&mut quoter, &crossed);
    assert!(
        quoter.last_row.is_some_and(|r| r.spread_ticks < 0.0),
        "a crossed book emits a row with a negative spread"
    );
    assert_eq!(quoter.tele.rows.load(rl), 3);
    assert_eq!(quoter.tele.rows_crossed.load(rl), 1);
}
