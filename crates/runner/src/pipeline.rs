//! The processing pipeline (`docs/runner_design.md`) — the main event loop
//! that ties feed → recorder → features/signal → strategy → risk → OMS.
//!
//! ## Flow (one polled [`FeedItem`])
//!
//! 1. **Archive first** — [`Recorder::record`] writes the item (zero-loss:
//!    market data lands even if downstream processing errors out);
//!    `Disconnected`/`Reconnected`/`Throttled` are recorder counters only.
//! 2. **Projection** — `FeedEvent` → [`SimEvent`] (the dte-backtester seam
//!    `SignalStrategy` consumes). Sequence-free kinds project `seq = 0`.
//! 3. **Book mirror** — book batches apply with receiver semantics (any
//!    non-`None` snapshot clears, `Set` absolute, `Add` delta) into a local
//!    [`OrderBook`]; this is the book handed to the strategy.
//! 4. **Observability signal** — the *same* projection the strategy sees
//!    (`dte_strategy::wire_from_sim`) feeds a pipeline-level
//!    [`FeatureExtractor`] + [`RidgeModel`] clone; rows increment
//!    [`PipelineStats::signals_emitted`], the last fraction is readable via
//!    [`Pipeline::last_signal_frac`]. (The strategy owns its own internal
//!    extractor — identical inputs, identical rows; this is the seam the
//!    design diagram's extractor/model stages surface for stats.)
//! 5. **Paper fill simulation** — on trades: a resting order fills
//!    `min(trade_qty − consumed, remaining)` when the trade price reaches
//!    its limit (bids: `trade ≤ limit`, asks: `trade ≥ limit`), FIFO by
//!    `order_id` across our own orders. `q_ahead = 0` — the full
//!    foreign-queue depletion model lives in `dte-backtester`; this is the
//!    documented simplified model sufficient for paper validation.
//! 6. **Kill switch** — idempotent [`KillSwitch::check`] per event on
//!    equity = realized + unrealized PnL (marked at the latest book mid),
//!    measured in **event time** (never wall clock — stats stay
//!    deterministic). On trigger: all resting orders are cancelled and
//!    every further placement is blocked.
//! 7. **Strategy** — [`EventCtx`] (book + position + open-order view +
//!    sim time) → `Vec<Action>`; book events only drive the regime
//!    machine (the strategy's own contract). The stage is generic over
//!    the [`Strategy`] trait: production runs [`SignalStrategy`]
//!    (default), the dry-run/test harness runs [`NoOpStrategy`] — which
//!    never acts, so manual orders rest untouched across cycles.
//! 8. **Gates** — per `Action::PlaceLimit`: [`IdempotencyGuard`] (layer
//!    1: a duplicate `clOrdId` is rejected before anything is touched;
//!    the reservation is released again if a later gate refuses — only
//!    ledger-accepted placements keep it) → kill gate → [`check_place`]
//!    (position/notional/open-orders; violations increment
//!    [`PipelineStats::risk_blocks`], nothing is sent) →
//!    [`OrderLedger::place`] (layer 2, monotone id, `clOrdId` index; any
//!    error increments [`PipelineStats::oms_errors`]). Paper venue
//!    acks instantly (`PendingNew → New`). `Cancel` is an instant two-phase
//!    cancel (request + ack); a cancel that loses against a fill is a
//!    counted `AlreadyFilled` race outcome, not a crash.
//!
//! ## Modes
//!
//! | Mode | Orders | v0 status |
//! |---|---|---|
//! | [`RunMode::Paper`] | OMS ledger + archive only; fills simulated from public trades | default, gate harness |
//! | [`RunMode::Live`] | Bybit REST `POST /v5/order/create` | **not implemented** — construction fails |
//!
//! ## Watchdog contour (Этап III.3.2, second risk line — OFF by default)
//!
//! With [`PipelineConfig::watchdog_addr`] set, the pipeline owns a
//! [`WatchdogClient`] (heartbeat thread + bounded command inbox,
//! [`crate::watchdog_client`]). Per `docs/watchdog_design.md` W.2/W.4:
//!
//! * **Control-plane > strategy**: commands are drained at the TOP of
//!   [`Pipeline::poll_cycle`], before any market event (same priority as
//!   Gap/Backpressure in the feed). `CANCEL_ALL` cancels every resting
//!   order through the ledger; `FLATTEN` additionally places a
//!   reduce-only marketable order at the touch (paper: instant fill at
//!   its own limit via the ledger path — the documented simplified
//!   model); `SHUTDOWN` stops the loop at the cycle boundary
//!   (`SHUTDOWN_OK` answers the watchdog); `DRILL` is logged (its
//!   escalations arrive as regular commands).
//! * **One journal, two lines of defense (W.4)**: watchdog events latch
//!   the same kill surface the in-process `dte-risk` kill switch uses —
//!   [`Pipeline::kill_reason`] returns the watchdog reason and
//!   placements are blocked exactly like post-kill placements
//!   (de-risking flows excepted).
//! * **STAND_DOWN latch (W.4)**: the `STAND_DOWN` status forces Flat —
//!   resting orders cancelled, strategy stage suppressed, no requoting —
//!   until an explicit operator ack: the **`WATCHDOG_ACK` file** in the
//!   data dir (chosen over an `ACK` command so the ack survives a runner
//!   restart and is auditable on disk; create it, content ignored).
//! * **Default OFF is bit-identical**: without `--watchdog-addr` no
//!   client exists and `poll_cycle` takes the legacy path untouched
//!   (pinned by the `watchdog_off_bit_identical` gate).
//!
//! ## Determinism
//!
//! Decision state consumes no wall clock: fills, kill switch and stats are
//! pure functions of the event stream (same input → same
//! [`PipelineStats`], pinned by `determinism_smoke`). The wall clock is
//! used only for recorder rotation timestamps, the runtime budget, and
//! the `created_at` stamp of a manual order placed **before the first
//! event** (review R4.3 — there is no event time yet, and epoch-0 must
//! never leak into markout/gate math; in production `ts_local_ns` is
//! unix-receipt ns, so the two clocks agree). The watchdog session is
//! explicitly excluded from determinism: it is control plane, off by
//! default, and never touches the decision path when healthy.

use std::collections::VecDeque;
use std::error::Error;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::watchdog_client::{HealthSnapshot, WatchdogClient};
use dte_watchdog::Command;

use dte_alpha::features::{FeatureConfig, FeatureExtractor};
use dte_alpha::lin::{ModelKind, RidgeModel};
use dte_backtester::{Action, EventCtx, OpenOrderView, SimEvent, Strategy};
use dte_bybit::{BybitConfig, BybitError, BybitFeed};
use dte_core::book::Side;
use dte_core::events::{BookUpdate, FeedEvent, SnapshotKind};
use dte_core::fixed::Tick;
use dte_core::OrderBook;
use dte_oms::{IdempotencyGuard, OmsError, Order, OrderLedger, OrderStatus};
use dte_recorder::{Recorder, RecorderConfig};
use dte_risk::{check_place, KillSwitch, PositionLimits};
use dte_strategy::{apply_book_to, wire_from_sim, SignalStrategy, StrategyConfig};
use dte_venue::{FeedItem, SymbolId, VenueFeed, VenueId};

/// Per-symbol cap on items drained in one [`Pipeline::poll_cycle`]: one
/// full default WS queue (4096). Bounds cycle latency so the runtime can
/// honour stop files / budgets and print stats on schedule; the next
/// cycle drains the rest.
pub const MAX_ITEMS_PER_CYCLE: usize = 4096;

/// Name of the stop file checked by [`Pipeline::is_done`]:
/// `<data_dir>/STOP`. Create it (content ignored) for a graceful shutdown;
/// recorders are finalized by [`Pipeline::shutdown`].
pub const STOP_FILE_NAME: &str = "STOP";

/// Name of the operator ack file that releases the watchdog stand-down
/// latch (W.4): `<data_dir>/`[`WATCHDOG_ACK_FILE_NAME`]. Chosen over an
/// `ACK` wire command so the ack survives a runner restart and stays
/// auditable on disk. Create it (content ignored) to allow requoting
/// again after an external stand-down/flatten.
pub const WATCHDOG_ACK_FILE_NAME: &str = "WATCHDOG_ACK";

/// Metadata the pipeline needs per symbol: registry id (recorder lineage,
/// `FeedItem::Gap` scoping) and the instrument tick (feature extractor).
#[derive(Clone, Debug)]
pub struct SymbolMeta {
    /// Venue symbol string ("BTCUSDT").
    pub name: String,
    /// Registry symbol id (stable small integer).
    pub id: u16,
    /// Instrument tick in raw price units (0.1 BTC → 1000, 0.01 ETH → 100,
    /// 0.001 SOL → 10).
    pub tick_raw: i64,
}

/// Resolve symbol metadata. Known Bybit linear perps carry their real
/// tick; unknown symbols get id `1000 + index` and the ETH-class 0.01
/// placeholder tick with a stderr warning (operators should extend the
/// table rather than rely on the placeholder).
#[must_use]
pub fn symbol_meta(name: &str, index: usize) -> SymbolMeta {
    let (id, tick_raw) = match name {
        "BTCUSDT" => (1, 1_000),
        "ETHUSDT" => (2, 100),
        "SOLUSDT" => (3, 10),
        _ => {
            eprintln!(
                "dte-runner: warning: unknown symbol {name} — using placeholder tick 0.01 and id {}",
                1000u16.wrapping_add(index as u16)
            );
            (1000u16.wrapping_add(index as u16), 100)
        }
    };
    SymbolMeta {
        name: name.to_string(),
        id,
        tick_raw,
    }
}

/// Run mode (`docs/runner_design.md`).
#[derive(Copy, Clone, PartialEq, Eq, Debug, Default)]
pub enum RunMode {
    /// Full pipeline, orders only in OMS + archive, fills simulated from
    /// public trades. The v0 default and the gate harness.
    #[default]
    Paper,
    /// Real placements via Bybit REST. NOT implemented in v0 —
    /// [`Pipeline`] construction fails with [`PipelineError::LiveNotImplemented`].
    Live,
}

impl RunMode {
    /// Canonical lowercase name (CLI spelling) — what startup logs print.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            RunMode::Paper => "paper",
            RunMode::Live => "live",
        }
    }
}

/// Pipeline configuration. Money/qty fields are integers (raw fixed
/// units); floats are signal/risk parameters — the documented numeric
/// boundary.
#[derive(Clone, Debug)]
pub struct PipelineConfig {
    /// Recorder output root; one archive subdirectory per symbol
    /// (`<data_dir>/<SYMBOL>/*.dte`). The stop file lives at
    /// `<data_dir>/`[`STOP_FILE_NAME`].
    pub data_dir: PathBuf,
    /// Venue symbols to run, e.g. `["BTCUSDT", "ETHUSDT", "SOLUSDT"]`.
    pub symbols: Vec<String>,
    /// `true` → Bybit testnet WS/REST endpoints.
    pub testnet: bool,
    /// [`RunMode::Paper`] (v0) or [`RunMode::Live`] (not implemented).
    pub mode: RunMode,
    /// Quote half-spread in raw price units (strategy δ).
    pub delta_raw: i64,
    /// Strategy inventory cap in raw qty units; also the risk
    /// `max_position_raw`.
    pub position_cap_raw: i64,
    /// Nominal per-quote order size in raw qty units.
    pub qty_per_quote_raw: i64,
    /// Direction threshold on `signal_raw` (raw price units).
    pub signal_threshold_raw: f64,
    /// Signal multiplier α: `signal_raw = predict × mid_raw × α`.
    pub alpha: f64,
    /// Drawdown kill threshold in percent from peak equity.
    pub max_drawdown_pct: f64,
    /// Recorder rotation threshold per `.dte` file (bytes).
    pub max_file_bytes: u64,
    /// Watchdog control channel address (`"127.0.0.1:9410"`); [`None`]
    /// (the default) runs watchdog-OFF with bit-identical legacy
    /// behavior. The runner→watchdog dependency is documented on
    /// `dte-watchdog` (protocol types only; no cycle).
    pub watchdog_addr: Option<String>,
    /// Watchdog heartbeat cadence in ms (W.2: 250 default).
    pub watchdog_hb_ms: u64,
}

impl Default for PipelineConfig {
    /// Contract defaults: paper mode on testnet, BTCUSDT only, strategy
    /// and risk defaults mirroring `StrategyConfig` / `PositionLimits`
    /// defaults, 512 MB recorder rotation.
    fn default() -> PipelineConfig {
        PipelineConfig {
            data_dir: PathBuf::from("data/live"),
            symbols: vec!["BTCUSDT".to_string()],
            testnet: true,
            mode: RunMode::Paper,
            delta_raw: 500,
            position_cap_raw: 20_000,
            qty_per_quote_raw: 5_000,
            signal_threshold_raw: 100.0,
            alpha: 1.0,
            max_drawdown_pct: 2.0,
            max_file_bytes: 512 * 1024 * 1024,
            watchdog_addr: None,
            watchdog_hb_ms: 250,
        }
    }
}

/// Cumulative counters over the pipeline's whole life. Every field is a
/// pure function of the event stream (no wall clock) — the determinism
/// gate compares this struct bit-for-bit across runs.
#[derive(Copy, Clone, PartialEq, Eq, Debug, Default)]
pub struct PipelineStats {
    /// Polled items (market + control plane), all symbols.
    pub events_processed: u64,
    /// Feature rows emitted (book events with a two-sided top of book).
    pub signals_emitted: u64,
    /// Orders accepted by the OMS ledger (strategy + manual).
    pub orders_placed: u64,
    /// Strategy actions rejected as structurally invalid
    /// (`price_raw ≤ 0` / `qty_raw ≤ 0` — strategy contract violations).
    pub orders_rejected: u64,
    /// Placements blocked by a risk gate (kill switch, position,
    /// notional, open-order cap). Counted, nothing sent.
    pub risk_blocks: u64,
    /// OMS errors: duplicate `clOrdId`, invalid transitions, fill races
    /// lost (`AlreadyFilled`), unknown ids. Loud, never fatal in paper.
    pub oms_errors: u64,
}

/// Why the pipeline failed.
#[derive(Debug)]
pub enum PipelineError {
    /// Configuration rejected before anything ran.
    Config(&'static str),
    /// An order with structurally invalid parameters (non-positive
    /// price/qty) was refused.
    InvalidOrder(&'static str),
    /// `RunMode::Live` requested — real placements are not implemented in
    /// v0 (post-gate work per `docs/runner_design.md`).
    LiveNotImplemented,
    /// A placement was blocked by a risk gate (kill switch, position,
    /// notional, open-order cap).
    RiskBlocked(String),
    /// OMS rejected an operation (duplicate `clOrdId`, invalid
    /// transition, …).
    Oms(OmsError),
    /// The model file is not a `RidgeModel::to_json` document.
    Model(dte_alpha::lin::ModelError),
    /// The Bybit feed could not connect.
    Bybit(BybitError),
    /// Recorder / filesystem I/O failure.
    Io(std::io::Error),
}

impl fmt::Display for PipelineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PipelineError::Config(m) => write!(f, "config error: {m}"),
            PipelineError::InvalidOrder(m) => write!(f, "invalid order: {m}"),
            PipelineError::LiveNotImplemented => write!(
                f,
                "live mode is not implemented in v0 — run --mode paper (docs/runner_design.md)"
            ),
            PipelineError::RiskBlocked(why) => write!(f, "risk blocked: {why}"),
            PipelineError::Oms(e) => write!(f, "oms error: {e}"),
            PipelineError::Model(e) => write!(f, "model error: {e}"),
            PipelineError::Bybit(e) => write!(f, "bybit feed error: {e}"),
            PipelineError::Io(e) => write!(f, "io error: {e}"),
        }
    }
}

impl Error for PipelineError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            PipelineError::Oms(e) => Some(e),
            PipelineError::Model(e) => Some(e),
            PipelineError::Bybit(e) => Some(e),
            PipelineError::Io(e) => Some(e),
            _ => None,
        }
    }
}

/// The feed seam the pipeline consumes: poll-style, `None` strictly means
/// "queue drained" (identical contract to [`VenueFeed::poll`]).
///
/// A local trait so the pipeline is generic over the source: production
/// uses [`BybitFeed`] (blanket impl below), offline tests use
/// [`ScriptedSource`] — zero network, seconds-fast, identical pipeline
/// code (no `dyn` on the hot path, `HTF_PLAN` III.1).
pub trait EventSource {
    /// Poll the next item; `None` = queue drained (no event right now).
    fn poll(&mut self) -> Option<FeedItem>;
}

impl<T: VenueFeed> EventSource for T {
    fn poll(&mut self) -> Option<FeedItem> {
        VenueFeed::poll(self)
    }
}

/// Deterministic offline source: replays a fixed [`FeedItem`] script in
/// order, then reports drained. The test fixture behind the pipeline
/// gates (`crates/runner/tests/pipeline_gates.rs`).
pub struct ScriptedSource {
    items: VecDeque<FeedItem>,
}

impl ScriptedSource {
    /// New source yielding `items` in order, then `None` forever.
    #[must_use]
    pub fn new(items: Vec<FeedItem>) -> ScriptedSource {
        ScriptedSource {
            items: items.into(),
        }
    }
}

impl EventSource for ScriptedSource {
    fn poll(&mut self) -> Option<FeedItem> {
        self.items.pop_front()
    }
}

/// The strategy-side harness counterpart of [`ScriptedSource`]:
/// implements [`Strategy`] and never emits an action. With this stage the
/// pipeline runs its full gate chain (archive → paper fills → kill
/// switch → manual entry) while strategy quoting/cancels stay silent —
/// manual orders ([`Pipeline::place_manual`]) rest untouched across
/// cycles. Contrast the production [`SignalStrategy`]: its wanted-quote
/// reconciliation cancels every resting order that does not match the
/// current regime, including *all* resting orders in `Regime::Flat`.
#[derive(Copy, Clone, Debug, Default)]
pub struct NoOpStrategy;

impl Strategy for NoOpStrategy {
    fn on_event(&mut self, _ctx: &EventCtx<'_>) -> Vec<Action> {
        Vec::new()
    }
}

/// The v0 default model: 8 features, zero weights and intercept —
/// `predict` returns `0.0`, so `signal_raw = 0` and the strategy stays in
/// [`dte_strategy::Regime::Flat`]. Running paper without an explicit model
/// is therefore a safe no-op. Load a trained model with
/// [`Pipeline::set_model`] / [`load_model_file`].
#[must_use]
pub fn zero_signal_model() -> RidgeModel {
    RidgeModel {
        weights: vec![0.0; 8],
        intercept: 0.0,
        col_mean: vec![0.0; 8],
        col_std: vec![1.0; 8],
        kind: ModelKind::Ridge,
    }
}

/// Load a [`RidgeModel`] written by `RidgeModel::to_json`.
pub fn load_model_file(path: &Path) -> Result<RidgeModel, PipelineError> {
    let s = std::fs::read_to_string(path).map_err(PipelineError::Io)?;
    RidgeModel::from_json(&s).map_err(PipelineError::Model)
}

/// Per-symbol runner state: feed, recorder, strategy, book mirror, OMS
/// ledger, risk gates and PnL/equity accounting. Generic over the
/// strategy stage (`St: Strategy`) — production [`SignalStrategy`],
/// harness [`NoOpStrategy`].
struct SymbolRunner<S: EventSource, St: Strategy> {
    meta: SymbolMeta,
    source: S,
    recorder: Recorder,
    strategy: St,
    strategy_cfg: StrategyConfig,
    /// Pipeline-level extractor (observability seam — identical inputs to
    /// the strategy's internal one, see the module docs).
    obs_extractor: FeatureExtractor,
    obs_model: RidgeModel,
    feat_cfg: FeatureConfig,
    /// Last observability signal (predicted mid return fraction).
    last_signal: Option<f64>,
    book: OrderBook,
    ledger: OrderLedger,
    /// Layer-1 idempotency (`clOrdId` reservations) consulted before any
    /// gate/ledger effect — see [`SymbolRunner::try_place`]. Stamps are
    /// the placement-time ns (event clock; wall clock pre-data), so a
    /// retention gc could later run against the same horizon as the
    /// ledger's.
    guard: IdempotencyGuard,
    limits: PositionLimits,
    kill: KillSwitch,
    /// `true` once the trigger-time flatten (cancel-all) was issued.
    kill_handled: bool,
    position_raw: i64,
    /// Average entry price (raw); valid while `position_raw != 0`.
    avg_entry_raw: i64,
    /// Realized PnL in 1e-10 USDT (`price_raw × qty_raw` scale).
    realized_quote_e10: i128,
    /// Running equity peak (same scale) — the drawdown basis.
    equity_peak_e10: i128,
    /// Latest book mid (raw), the mark-to-market price.
    last_mid_raw: Option<i64>,
    /// Last event's sim time (ns) — order `created_at_ns`, kill clock.
    /// `None` = **no market event processed yet** (review R4.3: the
    /// pre-data state must never read as epoch-0/1970; pre-data manual
    /// orders are stamped from the placement call instead).
    last_event_ns: Option<i64>,
    clordid_seq: u64,
    /// Watchdog stand-down latch (W.4): strategy stage suppressed, no
    /// requoting, until the operator ack file. Set via `STAND_DOWN`.
    stand_down: bool,
    /// Watchdog kill journal entry (W.4 — one journal, two lines of
    /// defense): set by `CANCEL_ALL`/`FLATTEN` commands, surfaced through
    /// the same [`Pipeline::kill_reason`] surface as the in-process
    /// kill switch, and gating placements the same way (de-risking
    /// flows excepted — the flatten path must never self-block).
    watchdog_kill: Option<String>,
    /// Watchdog flatten order sequence (per-symbol `clOrdId` space).
    wd_seq: u64,
    /// Rebuilt from the ledger before every strategy call.
    open_view: Vec<OpenOrderView>,
}

impl<S: EventSource> SymbolRunner<S, SignalStrategy> {
    /// Swap the model (strategy + observability). Startup-only seam:
    /// rebuilding the strategy resets its feature/mark-out state — call
    /// before the first `poll_cycle`. A model swap needs a model-driven
    /// strategy, hence the [`SignalStrategy`] runner only.
    fn set_model(&mut self, model: RidgeModel) {
        self.obs_model = model.clone();
        // train-serve parity: the strategy gets the SAME per-symbol
        // FeatureConfig (tick!) as the observability extractor
        self.strategy = SignalStrategy::new(self.strategy_cfg, model, self.feat_cfg.clone());
        self.last_signal = None;
    }
}

impl<S: EventSource, St: Strategy> SymbolRunner<S, St> {
    fn new(
        meta: SymbolMeta,
        source: S,
        recorder: Recorder,
        strategy: St,
        strategy_cfg: StrategyConfig,
        obs_model: RidgeModel,
        feat_cfg: FeatureConfig,
    ) -> SymbolRunner<S, St> {
        let limits = PositionLimits {
            max_position_raw: strategy_cfg.position_cap_raw,
            ..PositionLimits::default()
        };
        SymbolRunner {
            meta,
            source,
            recorder,
            strategy,
            strategy_cfg,
            obs_extractor: FeatureExtractor::new(),
            obs_model,
            feat_cfg,
            last_signal: None,
            book: OrderBook::new(),
            ledger: OrderLedger::new(),
            guard: IdempotencyGuard::new(),
            limits,
            kill: KillSwitch::default(),
            kill_handled: false,
            position_raw: 0,
            avg_entry_raw: 0,
            realized_quote_e10: 0,
            equity_peak_e10: 0,
            last_mid_raw: None,
            last_event_ns: None,
            clordid_seq: 0,
            stand_down: false,
            watchdog_kill: None,
            wd_seq: 0,
            open_view: Vec::new(),
        }
    }

    /// Watchdog stand-down latch (W.4). Latching ON forces the Flat path:
    /// every resting order is cancelled once and the strategy stage is
    /// suppressed (see [`Self::process_item`]); placements stay blocked
    /// for opens until the operator ack. Releasing only happens through
    /// [`Pipeline`]'s `WATCHDOG_ACK` file check.
    fn set_stand_down(&mut self, on: bool, stats: &mut PipelineStats) {
        match (on, self.stand_down) {
            (true, false) => {
                self.stand_down = true;
                eprintln!(
                    "dte-runner: watchdog STAND_DOWN latched for {} — Flat path forced \
                     (releases only via the {} file)",
                    self.meta.name,
                    crate::pipeline::WATCHDOG_ACK_FILE_NAME
                );
                self.cancel_all_resting(stats);
            }
            (false, true) => {
                self.stand_down = false;
                eprintln!(
                    "dte-runner: watchdog stand-down released for {}",
                    self.meta.name
                );
            }
            _ => {}
        }
    }

    /// Record a watchdog kill journal entry (W.4): `CANCEL_ALL`/`FLATTEN`
    /// latches the same kill surface as the in-process switch.
    fn set_watchdog_kill(&mut self, stage: &str, request_id: &str) {
        self.watchdog_kill = Some(format!("{stage}:{request_id}"));
    }

    /// Combined watchdog placement-block reason, if any.
    fn watchdog_block_reason(&self) -> Option<String> {
        if let Some(why) = &self.watchdog_kill {
            return Some(format!("watchdog kill journal: {why}"));
        }
        if self.stand_down {
            return Some("watchdog stand-down latch (awaiting WATCHDOG_ACK)".to_string());
        }
        None
    }

    /// Watchdog health partials for the session snapshot:
    /// `(position_raw, equity_e10, open_orders, last_event_ns)`.
    fn health_partial(&self) -> (i64, i128, u32, Option<i64>) {
        (
            self.position_raw,
            self.equity_quote_e10(),
            u32::try_from(self.ledger.total_open()).unwrap_or(u32::MAX),
            self.last_event_ns,
        )
    }

    /// Cancel every resting order through the ledger (paper-instant
    /// two-phase cancel per order). The shared implementation of the
    /// kill-switch flatten, `Action::CancelAll` and the watchdog
    /// `CANCEL_ALL`/`FLATTEN` commands.
    fn cancel_all_resting(&mut self, stats: &mut PipelineStats) {
        let ids: Vec<u64> = self
            .ledger
            .open_orders()
            .iter()
            .map(|o| o.order_id)
            .collect();
        for id in ids {
            self.cancel_order(id, stats);
        }
        self.rebuild_open_view();
    }

    /// Watchdog FLATTEN (W.3, runner side): cancel all resting orders,
    /// then zero the position with a reduce-only **marketable** order at
    /// the opposite touch. Paper semantics (documented simplification):
    /// the order is placed at the touch price through the normal ledger
    /// path and fills instantly at its own limit price (the touch) —
    /// marketable-limit IOC by construction. Without a touch (no book
    /// data yet) there is nothing to price against: nothing is placed
    /// and the flatten is a no-op for that symbol (the watchdog-side
    /// REST flatten remains the real path post-gate).
    fn watchdog_flatten(&mut self, stats: &mut PipelineStats) {
        self.cancel_all_resting(stats);
        // (side, touch price, qty) — sell longs into the bid, buy shorts
        // back from the ask; zero position is already flat.
        let plan = if self.position_raw > 0 {
            Some((
                Side::Ask,
                self.book.best_bid().map(|p| p.raw()),
                self.position_raw,
            ))
        } else if self.position_raw < 0 {
            Some((
                Side::Bid,
                self.book.best_ask().map(|p| p.raw()),
                self.position_raw.abs(),
            ))
        } else {
            None
        };
        let Some((side, touch, qty_raw)) = plan else {
            return;
        };
        let Some(price_raw) = touch else {
            eprintln!(
                "dte-runner: watchdog flatten for {} skipped — no touch to price against \
                 (no book data yet)",
                self.meta.name
            );
            return;
        };
        self.force_reduce_place(side, price_raw, qty_raw, stats);
    }

    /// The watchdog's own reduce-only placement path: idempotency guard →
    /// shape check → ledger → instant paper ack → instant full fill at
    /// the limit (marketable). Deliberately SKIPS the kill/stand-down
    /// gates — a de-risking flow must never be blocked by a risk latch
    /// (the same principle as `check_place`'s reduce exemption); strategy
    /// and manual placements stay fully gated.
    fn force_reduce_place(
        &mut self,
        side: Side,
        price_raw: i64,
        qty_raw: i64,
        stats: &mut PipelineStats,
    ) {
        self.wd_seq += 1;
        let cl_ord_id = format!("{}-wdf-{:03}", self.meta.name, self.wd_seq);
        let placed_at_ns = self.last_event_ns.unwrap_or_else(unix_ns_now);
        if !self.guard.check_and_insert(&cl_ord_id, placed_at_ns) {
            stats.oms_errors += 1;
            return;
        }
        if price_raw <= 0 || qty_raw <= 0 {
            self.guard.release(&cl_ord_id);
            stats.orders_rejected += 1;
            return;
        }
        match self.ledger.place(Order::new(
            &cl_ord_id,
            side,
            price_raw,
            qty_raw,
            placed_at_ns,
        )) {
            Ok(id) => {
                stats.orders_placed += 1;
                if self.ledger.on_ack(id).is_err() {
                    stats.oms_errors += 1;
                }
                // Paper: marketable limit at the touch fills fully and
                // instantly at its own limit price.
                let remaining = self
                    .ledger
                    .get(id)
                    .map(|o| o.remaining_qty_raw())
                    .unwrap_or(0);
                if remaining > 0 {
                    match self.ledger.on_partial_fill(id, remaining) {
                        Ok(()) => {
                            (
                                self.position_raw,
                                self.avg_entry_raw,
                                self.realized_quote_e10,
                            ) = apply_fill_state(
                                self.position_raw,
                                self.avg_entry_raw,
                                self.realized_quote_e10,
                                side,
                                remaining,
                                price_raw,
                            );
                        }
                        Err(_) => stats.oms_errors += 1,
                    }
                }
            }
            Err(_) => {
                self.guard.release(&cl_ord_id);
                stats.oms_errors += 1;
            }
        }
        self.rebuild_open_view();
    }

    /// One polled item: archive → project → book → signal → fills →
    /// kill → strategy → gates. Control-plane items are recorded/counted
    /// and otherwise pass through (the adapter owns reconnect+resync; the
    /// sync engine always re-snapshots, so the book mirror self-heals via
    /// the next `Replace` batch).
    fn process_item(
        &mut self,
        item: &FeedItem,
        stats: &mut PipelineStats,
        now_unix_ns: i64,
    ) -> Result<(), PipelineError> {
        // (1) Archive first — gate 4 (recorder writes everything).
        self.recorder
            .record(item, now_unix_ns)
            .map_err(PipelineError::Io)?;
        stats.events_processed += 1;

        let FeedItem::Market(ev) = item else {
            return Ok(()); // Gap/Disconnected/Reconnected/Throttled: counters only
        };

        // (2)+(3) Projection + book mirror (receiver semantics identical
        // to the strategy/replay: snapshot clears, Set absolute, Add delta).
        let sim = sim_event_of(ev);
        if let Some((snapshot, updates)) = book_updates_of(ev) {
            apply_book_to(&mut self.book, snapshot, updates);
            if let Some(mid_x2) = self.book.mid_x2_raw() {
                self.last_mid_raw = Some(mid_x2 / 2);
            }
        }
        self.last_event_ns = Some(sim.ts_local_ns());

        // (4) Observability: the same projection the strategy consumes.
        let wire = wire_from_sim(&sim);
        let rows = self.obs_extractor.on_event(&wire, &self.feat_cfg);
        for row in &rows {
            self.last_signal = Some(self.obs_model.predict(&row.feature_vector()));
        }
        stats.signals_emitted += rows.len() as u64;

        // (5) Paper fills: position moves BEFORE the strategy sees the
        // trade (the strategy's fill detection is the position delta).
        if let FeedEvent::Trade(t) = ev {
            self.simulate_fills(t.price.raw(), t.qty.raw(), stats);
        }

        // (6) Kill switch on event time (deterministic; no wall clock).
        self.check_kill(sim.ts_local_ns(), stats);

        // (7) Strategy via the backtester seam — SUPPRESSED while the
        // watchdog stand-down latch is set (W.4: forced Flat path, no
        // requoting until the operator ack).
        self.rebuild_open_view();
        let actions = if self.stand_down {
            Vec::new()
        } else {
            let ctx = EventCtx {
                event: &sim,
                book: &self.book,
                position_raw: self.position_raw,
                open_orders: &self.open_view,
                // the event's own sim time — the runner clock is always set
                // by now (`last_event_ns` above); the ledger hands out the id
                // the next accepted place will receive (R4.1: O(1), no
                // explicit arithmetic on counters)
                sim_time_ns: sim.ts_local_ns(),
                next_order_id: self.ledger.next_order_id(),
            };
            self.strategy.on_event(&ctx)
        };

        // (8) Gates: risk → OMS, in returned order.
        for action in actions {
            self.handle_action(action, stats);
        }
        Ok(())
    }

    /// Route one strategy action through the paper gates.
    fn handle_action(&mut self, action: Action, stats: &mut PipelineStats) {
        match action {
            Action::PlaceLimit {
                side,
                price_raw,
                qty_raw,
                ..
            } => {
                // post_only is a venue-side guard; the paper ledger keeps
                // the order either way (documented simplification).
                self.clordid_seq += 1;
                let cl_ord_id = format!("{}-{:08}", self.meta.name, self.clordid_seq);
                // strategy actions always run inside `process_item`, after
                // the event clock was set — hence the `expect`
                let placed_at_ns = self
                    .last_event_ns
                    .expect("strategy actions run after the event clock is set");
                let _ = self.try_place(&cl_ord_id, side, price_raw, qty_raw, placed_at_ns, stats);
            }
            Action::Cancel { order_id } => self.cancel_order(order_id, stats),
            Action::CancelAll => self.cancel_all_resting(stats),
        }
    }

    /// The single placement path (strategy actions and manual orders):
    /// guard (layer 1) → shape check → kill gate → [`check_place`] →
    /// [`OrderLedger::place`] (layer 2) → instant paper ack. Errors are
    /// counted in `stats` and returned.
    ///
    /// Layer 1, the [`IdempotencyGuard`], is consulted FIRST (review
    /// R4.2): a duplicate `clOrdId` is rejected before the ledger — and
    /// before every other gate — is touched. The reservation is released
    /// again whenever a later step refuses the order, so a blocked
    /// attempt never burns the id; only ledger-accepted placements keep
    /// it. `placed_at_ns` stamps the order record, the guard reservation
    /// and the paper ack: the event clock for strategy actions, the
    /// placement wall clock for pre-data manual orders (R4.3).
    fn try_place(
        &mut self,
        cl_ord_id: &str,
        side: Side,
        price_raw: i64,
        qty_raw: i64,
        placed_at_ns: i64,
        stats: &mut PipelineStats,
    ) -> Result<u64, PipelineError> {
        // Layer 1 — pre-send idempotency (duplicate ⇒ reject, ledger
        // untouched; the ledger's `DuplicateClOrdId` stays layer 2).
        if !self.guard.check_and_insert(cl_ord_id, placed_at_ns) {
            stats.oms_errors += 1;
            return Err(PipelineError::Oms(OmsError::DuplicateClOrdId));
        }
        if price_raw <= 0 || qty_raw <= 0 {
            self.guard.release(cl_ord_id);
            stats.orders_rejected += 1;
            return Err(PipelineError::InvalidOrder(
                "price_raw and qty_raw must be > 0",
            ));
        }
        if self.kill.is_triggered() {
            self.guard.release(cl_ord_id);
            stats.risk_blocks += 1;
            return Err(PipelineError::RiskBlocked(
                "kill switch triggered — placements disabled".to_string(),
            ));
        }
        // Signed qty: a risk gate must never block a de-risking flow.
        let signed_qty = if side == Side::Bid { qty_raw } else { -qty_raw };
        // Watchdog latch gate (W.4): the same journal that `kill_reason`
        // reports blocks new exposure; reducing flows stay open so the
        // flatten path can never self-block.
        if let Some(why) = self.watchdog_block_reason() {
            let reducing = (self.position_raw > 0 && signed_qty < 0)
                || (self.position_raw < 0 && signed_qty > 0);
            if !reducing {
                self.guard.release(cl_ord_id);
                stats.risk_blocks += 1;
                return Err(PipelineError::RiskBlocked(why));
            }
        }
        let open_orders = u32::try_from(self.ledger.total_open()).unwrap_or(u32::MAX);
        let check = check_place(
            self.position_raw,
            signed_qty,
            price_raw,
            &self.limits,
            open_orders,
        );
        if let Some(reason) = check.reason {
            self.guard.release(cl_ord_id);
            stats.risk_blocks += 1;
            return Err(PipelineError::RiskBlocked(reason.to_string()));
        }
        match self.ledger.place(Order::new(
            cl_ord_id,
            side,
            price_raw,
            qty_raw,
            placed_at_ns,
        )) {
            Ok(id) => {
                stats.orders_placed += 1;
                // Paper venue acks instantly; an ack error is a counted anomaly.
                if self.ledger.on_ack(id).is_err() {
                    stats.oms_errors += 1;
                }
                Ok(id)
            }
            Err(e) => {
                // reservation rolled back: nothing was accepted anywhere
                self.guard.release(cl_ord_id);
                stats.oms_errors += 1;
                Err(PipelineError::Oms(e))
            }
        }
    }

    /// Instant two-phase paper cancel: request, then venue ack
    /// (`New → PendingCancel → Cancelled`). A cancel losing against a fill
    /// (`AlreadyFilled`) is counted, not fatal — the position already moved.
    fn cancel_order(&mut self, order_id: u64, stats: &mut PipelineStats) {
        if self.ledger.on_cancel(order_id).is_err() {
            stats.oms_errors += 1;
            return;
        }
        if self
            .ledger
            .get(order_id)
            .is_some_and(|o| o.status == OrderStatus::PendingCancel)
            && self.ledger.on_cancel(order_id).is_err()
        {
            stats.oms_errors += 1;
        }
    }

    /// Simplified paper fill model (see module docs): trades at or through
    /// a resting order's price fill `min(trade_qty − consumed, remaining)`,
    /// FIFO by `order_id`. Fill price = the order's own limit price.
    fn simulate_fills(
        &mut self,
        trade_price_raw: i64,
        trade_qty_raw: i64,
        stats: &mut PipelineStats,
    ) {
        if std::env::var("DTE_DEBUG_FILL").is_ok() {
            let open = self.ledger.open_orders();
            eprintln!(
                "[FILL] trade_px={} trade_qty={} open_orders={}",
                trade_price_raw,
                trade_qty_raw,
                open.len()
            );
            for o in open.iter() {
                eprintln!(
                    "  order: id={} side={:?} px={} qty={} filled={} status={:?}",
                    o.order_id, o.side, o.price_raw, o.qty_raw, o.filled_qty_raw, o.status
                );
            }
        }
        if trade_qty_raw <= 0 {
            return;
        }
        let mut consumed = 0i64;
        // Snapshot open orders (immutable borrow ends; mutable borrow below is safe).
        let open: Vec<(u64, Side, i64, i64)> = self
            .ledger
            .open_orders()
            .iter()
            .map(|o| (o.order_id, o.side, o.price_raw, o.remaining_qty_raw()))
            .collect();
        for &(oid, side, price, remaining) in &open {
            if consumed >= trade_qty_raw {
                break;
            }
            let reaches = match side {
                Side::Bid => trade_price_raw <= price,
                Side::Ask => trade_price_raw >= price,
            };
            if !reaches {
                continue;
            }
            let fill = (trade_qty_raw - consumed).min(remaining);
            if fill <= 0 {
                continue;
            }
            match self.ledger.on_partial_fill(oid, fill) {
                Ok(()) => {
                    (
                        self.position_raw,
                        self.avg_entry_raw,
                        self.realized_quote_e10,
                    ) = apply_fill_state(
                        self.position_raw,
                        self.avg_entry_raw,
                        self.realized_quote_e10,
                        side,
                        fill,
                        price,
                    );
                    consumed += fill;
                }
                Err(_) => stats.oms_errors += 1,
            }
        }
    }

    /// Idempotent kill-switch check at event time. On the first trigger
    /// the runner flattens (cancel-all through the ledger, paper-instant).
    fn check_kill(&mut self, now_ns: i64, stats: &mut PipelineStats) {
        let equity = self.equity_quote_e10();
        if std::env::var("DTE_DEBUG_KILL").is_ok() {
            eprintln!(
                "[KILL] ts={} equity={} peak={} pos={} killed={} mid={:?}",
                now_ns,
                equity,
                self.equity_peak_e10,
                self.position_raw,
                self.kill.is_triggered(),
                self.last_mid_raw
            );
        }
        if equity > self.equity_peak_e10 {
            self.equity_peak_e10 = equity;
        }
        let fired = self.kill.check(
            equity,
            self.equity_peak_e10,
            now_ns,
            self.limits.max_drawdown_pct,
            self.limits.drawdown_velocity_secs,
        );
        if fired && !self.kill_handled {
            self.kill_handled = true;
            self.cancel_all_resting(stats);
        }
    }

    /// Mark-to-market equity: realized + unrealized PnL in 1e-10 USDT,
    /// marked at the latest book mid. Peak basis starts at 0 (flat start,
    /// zero PnL) — a negative equity is a total drawdown and kills
    /// (fail-closed, documented).
    fn equity_quote_e10(&self) -> i128 {
        let unrealized = match (self.position_raw, self.last_mid_raw) {
            (0, _) | (_, None) => 0,
            (pos, Some(mid)) => {
                (i128::from(mid) - i128::from(self.avg_entry_raw)) * i128::from(pos)
            }
        };
        self.realized_quote_e10 + unrealized
    }

    /// Snapshot of the resting orders for [`EventCtx::open_orders`].
    fn rebuild_open_view(&mut self) {
        self.open_view = self
            .ledger
            .open_orders()
            .iter()
            .map(|o| OpenOrderView {
                order_id: o.order_id,
                side: o.side,
                price_raw: o.price_raw,
                remaining_qty_raw: o.remaining_qty_raw(),
                // Simplified model: no foreign-queue estimate in the
                // runner (the strategy does not consume it; the full
                // queue model lives in dte-backtester).
                q_ahead: 0,
                placed_at_ns: o.created_at_ns,
            })
            .collect();
    }
}

/// One fill applied to the position triple
/// `(position_raw, avg_entry_raw, realized_quote_e10)` — pure integer
/// state update (weighted-average entry; realized PnL on the reducing
/// part only, signed by the closed position side; a cross-zero fill
/// re-anchors the average at the fill price).
fn apply_fill_state(
    pos_raw: i64,
    avg_entry_raw: i64,
    realized_quote_e10: i128,
    side: Side,
    fill_qty_raw: i64,
    price_raw: i64,
) -> (i64, i64, i128) {
    let signed = if side == Side::Bid {
        fill_qty_raw
    } else {
        -fill_qty_raw
    };
    let new_pos = pos_raw + signed;
    let increasing = pos_raw == 0 || (pos_raw > 0) == (signed > 0);
    if increasing {
        // Weighted average entry (i128 intermediate; truncation ≤ 1 raw unit).
        let old_abs = i128::from(pos_raw.abs());
        let f = i128::from(fill_qty_raw);
        let p = i128::from(price_raw);
        let new_abs = old_abs + f;
        let avg = (i128::from(avg_entry_raw) * old_abs + p * f) / new_abs;
        (new_pos, avg as i64, realized_quote_e10)
    } else {
        // Reducing part realizes PnL against the average entry.
        let close = i128::from(pos_raw.abs().min(fill_qty_raw));
        let sign = i128::from(pos_raw.signum());
        let realized =
            realized_quote_e10 + (i128::from(price_raw) - i128::from(avg_entry_raw)) * close * sign;
        let avg = if new_pos != 0 && new_pos.signum() != pos_raw.signum() {
            price_raw // crossed zero: the remainder opens at the fill price
        } else {
            avg_entry_raw
        };
        (new_pos, avg, realized)
    }
}

/// Project a [`FeedEvent`] onto the simulator stream the strategy
/// consumes (`docs/truth_engine_design.md` §1.2). Timestamps carry over
/// via `ts_local_ns`; sequence-free kinds project `seq = 0` (matching
/// `dte_strategy::wire_from_sim` for the reverse direction).
fn sim_event_of(ev: &FeedEvent) -> SimEvent {
    match ev {
        FeedEvent::Book(d) => SimEvent::Book {
            ts_local_ns: d.ts.local_ns,
            seq: d.seq,
            snapshot: d.snapshot,
            updates: d.updates.iter().copied().collect(),
        },
        FeedEvent::BookLarge(b) => SimEvent::Book {
            ts_local_ns: b.ts.local_ns,
            seq: b.seq,
            snapshot: b.snapshot,
            updates: b.updates.to_vec(),
        },
        FeedEvent::Trade(t) => SimEvent::Trade {
            ts_local_ns: t.ts.local_ns,
            seq: 0,
            price: t.price,
            qty: t.qty,
            aggressor: t.aggressor,
        },
        FeedEvent::RefPrice(r) => SimEvent::RefPrice {
            ts_local_ns: r.ts.local_ns,
            seq: 0,
            mark_raw: r.mark_raw,
            index_raw: r.index_raw,
        },
        FeedEvent::Funding(f) => SimEvent::Funding {
            ts_local_ns: f.ts.local_ns,
            seq: 0,
            rate_e9: f.rate_e9,
        },
    }
}

/// The `(snapshot, updates)` slice for book events; `None` for the rest.
fn book_updates_of(ev: &FeedEvent) -> Option<(SnapshotKind, &[BookUpdate])> {
    match ev {
        FeedEvent::Book(d) => Some((d.snapshot, d.updates.as_slice())),
        FeedEvent::BookLarge(b) => Some((b.snapshot, &b.updates)),
        _ => None,
    }
}

/// Wallclock ns for the recorder (rotation timestamps only — never a
/// decision input).
fn unix_ns_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as i64)
}

/// The watchdog session owned by the pipeline when
/// [`PipelineConfig::watchdog_addr`] is set: the client (heartbeat
/// thread + command inbox) plus the shared health snapshot the pipeline
/// refreshes per cycle, and the STAND_DOWN latch state (W.4).
struct WatchdogSession {
    client: WatchdogClient,
    snapshot: Arc<Mutex<HealthSnapshot>>,
    /// `true` between the `STAND_DOWN` latch and the operator's
    /// `WATCHDOG_ACK` file.
    latched: bool,
}

/// The pipeline: one runner per symbol, cumulative stats, runtime budget.
///
/// Generic over the feed source (`S: EventSource`) — production
/// constructs [`Pipeline::new`] (Bybit), tests inject [`ScriptedSource`]s
/// via [`Pipeline::with_sources`]. Generic over the strategy stage too
/// (`St: Strategy`, default [`SignalStrategy`]): [`Pipeline::with_strategies`]
/// swaps it (offline tests / dry runs under [`NoOpStrategy`]).
pub struct Pipeline<S: EventSource, St: Strategy = SignalStrategy> {
    runners: Vec<SymbolRunner<S, St>>,
    cfg: PipelineConfig,
    stats: PipelineStats,
    started_at: Instant,
    max_runtime: Option<Duration>,
    /// Watchdog control plane (`None` = OFF — bit-identical legacy path).
    watchdog: Option<WatchdogSession>,
    /// Set by the watchdog `SHUTDOWN` command (W.3 row 6): stop at the
    /// cycle boundary after answering `SHUTDOWN_OK`.
    watchdog_shutdown: bool,
}

impl Pipeline<BybitFeed, SignalStrategy> {
    /// Production constructor: connect one [`BybitFeed`] per configured
    /// symbol (async connect — early `poll()`s may return `None` while the
    /// reader threads connect), one recorder archive per symbol.
    /// [`RunMode::Live`] fails with [`PipelineError::LiveNotImplemented`].
    pub fn new(cfg: PipelineConfig) -> Result<Pipeline<BybitFeed, SignalStrategy>, PipelineError> {
        validate_config(&cfg)?;
        let mut sources = Vec::with_capacity(cfg.symbols.len());
        for (i, sym) in cfg.symbols.iter().enumerate() {
            let meta = symbol_meta(sym, i);
            let bybit = BybitConfig::new(SymbolId(meta.id), sym, cfg.testnet);
            let feed = BybitFeed::connect(bybit).map_err(PipelineError::Bybit)?;
            sources.push((sym.clone(), feed));
        }
        Pipeline::with_sources(cfg, sources)
    }
}

impl<S: EventSource> Pipeline<S, SignalStrategy> {
    /// Source-injected constructor (offline tests, replay harnesses):
    /// builds the production [`SignalStrategy`] per symbol over the
    /// [`zero_signal_model`] (swap it with [`Pipeline::set_model`]; a
    /// different strategy stage entirely goes through
    /// [`Pipeline::with_strategies`]). `sources` must match `cfg.symbols`
    /// one-to-one **in order** (the order defines the registry-id
    /// mapping). Recorders open immediately; files are created lazily on
    /// the first record.
    pub fn with_sources(
        cfg: PipelineConfig,
        sources: Vec<(String, S)>,
    ) -> Result<Pipeline<S, SignalStrategy>, PipelineError> {
        let strategy_cfg = strategy_cfg_of(&cfg);
        let strategies = cfg
            .symbols
            .iter()
            .enumerate()
            .map(|(i, name)| {
                let meta = symbol_meta(name, i);
                Ok(SignalStrategy::new(
                    strategy_cfg,
                    zero_signal_model(),
                    feature_cfg_of(&meta)?,
                ))
            })
            .collect::<Result<Vec<_>, PipelineError>>()?;
        Pipeline::with_strategies(cfg, sources, strategies)
    }

    /// Swap the signal model for every symbol (strategy + observability).
    /// Startup-only: rebuilding resets per-symbol strategy feature state —
    /// call before the first `poll_cycle`. Without an explicit model the
    /// pipeline runs [`zero_signal_model`] (signal 0 → regime Flat → no
    /// orders — a safe paper default). Defined on the [`SignalStrategy`]
    /// pipeline only: a model swap needs a model-driven strategy.
    pub fn set_model(&mut self, model: &RidgeModel) {
        for runner in &mut self.runners {
            runner.set_model(model.clone());
        }
    }
}

impl<S: EventSource, St: Strategy> Pipeline<S, St> {
    /// Strategy-injected constructor — the general form of
    /// [`Pipeline::with_sources`]: run `symbols` under caller-supplied
    /// [`Strategy`] implementations, one per symbol in the same order
    /// (e.g. [`NoOpStrategy`] for manual-path gates / dry runs where the
    /// production strategy's requote cancels must not interfere).
    /// `sources` must match `cfg.symbols` one-to-one **in order** (the
    /// order defines the registry-id mapping); `strategies` must match
    /// `sources`. Recorders open immediately; files are created lazily on
    /// the first record.
    pub fn with_strategies(
        cfg: PipelineConfig,
        sources: Vec<(String, S)>,
        strategies: Vec<St>,
    ) -> Result<Pipeline<S, St>, PipelineError> {
        validate_config(&cfg)?;
        if sources.len() != cfg.symbols.len() {
            return Err(PipelineError::Config(
                "source count must match cfg.symbols length",
            ));
        }
        for (i, (name, _)) in sources.iter().enumerate() {
            if *name != cfg.symbols[i] {
                return Err(PipelineError::Config(
                    "sources must follow cfg.symbols order (symbol name mismatch)",
                ));
            }
        }
        if strategies.len() != sources.len() {
            return Err(PipelineError::Config(
                "strategy count must match sources length",
            ));
        }
        let strategy_cfg = strategy_cfg_of(&cfg);
        let mut runners = Vec::with_capacity(sources.len());
        for (i, ((name, source), strategy)) in sources.into_iter().zip(strategies).enumerate() {
            let meta = symbol_meta(&name, i);
            let mut rec_cfg = RecorderConfig::new(cfg.data_dir.join(&name));
            rec_cfg.venue = VenueId::BYBIT.0;
            rec_cfg.symbol = meta.id;
            rec_cfg.max_file_bytes = cfg.max_file_bytes;
            let recorder = Recorder::open(rec_cfg).map_err(PipelineError::Io)?;
            let feat_cfg = FeatureConfig {
                tick: Tick::from_raw(meta.tick_raw)
                    .map_err(|_| PipelineError::Config("instrument tick must be > 0"))?,
                ..FeatureConfig::default()
            };
            runners.push(SymbolRunner::new(
                meta,
                source,
                recorder,
                strategy,
                strategy_cfg,
                zero_signal_model(),
                feat_cfg,
            ));
        }
        let watchdog = build_watchdog_session(&cfg)?;
        Ok(Pipeline {
            runners,
            cfg,
            stats: PipelineStats::default(),
            started_at: Instant::now(),
            max_runtime: None,
            watchdog,
            watchdog_shutdown: false,
        })
    }

    /// Runtime budget for [`Pipeline::is_done`] (`None` = unbounded; the
    /// CLI maps `--max-runtime-secs` here).
    pub fn set_max_runtime_secs(&mut self, secs: Option<u64>) {
        self.max_runtime = secs.map(Duration::from_secs);
    }

    /// One iteration: drain every symbol's queue (bounded by
    /// [`MAX_ITEMS_PER_CYCLE`] per symbol), then return the cumulative
    /// [`PipelineStats`]. Non-blocking when the feeds are drained.
    ///
    /// Control-plane order (W.2): when the watchdog session is on, its
    /// commands are drained and executed FIRST — ahead of any strategy
    /// work, exactly like Gap/Backpressure in the feed; the health
    /// snapshot is refreshed after the drain so the heartbeat thread
    /// reports the post-cycle state.
    pub fn poll_cycle(&mut self) -> Result<PipelineStats, PipelineError> {
        if self.watchdog.is_some() {
            self.poll_watchdog_control();
        }
        for runner in &mut self.runners {
            let mut drained = 0usize;
            while drained < MAX_ITEMS_PER_CYCLE {
                let Some(item) = runner.source.poll() else {
                    break; // queue drained (VenueFeed contract)
                };
                let now = unix_ns_now();
                runner.process_item(&item, &mut self.stats, now)?;
                drained += 1;
            }
        }
        if self.watchdog.is_some() {
            self.refresh_watchdog_snapshot();
        }
        Ok(self.stats)
    }

    /// Drain and execute watchdog commands + latch bookkeeping (W.2/W.4).
    /// Never fails: watchdog control problems are logged, counted and
    /// left to the watchdog-side escalation (a control-plane hiccup must
    /// not take down the event loop).
    fn poll_watchdog_control(&mut self) {
        // (1) Latch release: the operator ack file (W.4, chosen seam —
        // survives a runner restart, auditable on disk).
        let ack = self.cfg.data_dir.join(WATCHDOG_ACK_FILE_NAME);
        let session = match self.watchdog.as_mut() {
            Some(s) => s,
            None => return,
        };
        if session.latched && ack.exists() {
            session.latched = false;
            let stats = &mut self.stats;
            for runner in &mut self.runners {
                runner.set_stand_down(false, stats);
            }
            eprintln!(
                "dte-runner: watchdog stand-down released via {} (requoting allowed again)",
                ack.display()
            );
        }
        // (2) STAND_DOWN status → latch (exactly once per received flag).
        if session.client.take_stand_down() {
            session.latched = true;
            let stats = &mut self.stats;
            for runner in &mut self.runners {
                runner.set_stand_down(true, stats);
            }
        }
        // (3) Commands, in arrival order; every executed command is
        // acked with its request_id (the drill's reaction datum, W.6).
        for cmd in session.client.drain_commands() {
            match cmd {
                Command::CancelAll { request_id } => {
                    eprintln!(
                        "dte-runner: watchdog CANCEL_ALL ({request_id}) — cancelling all \
                         resting orders, kill journal latched"
                    );
                    let stats = &mut self.stats;
                    for runner in &mut self.runners {
                        runner.cancel_all_resting(stats);
                        runner.set_watchdog_kill("cancel_all", &request_id);
                    }
                    session.client.send_cmd_ack(&request_id);
                }
                Command::Flatten { request_id } => {
                    eprintln!(
                        "dte-runner: watchdog FLATTEN ({request_id}) — cancel + reduce-only \
                         flatten at the touch, kill journal latched"
                    );
                    let stats = &mut self.stats;
                    for runner in &mut self.runners {
                        runner.watchdog_flatten(stats);
                        runner.set_watchdog_kill("flatten", &request_id);
                    }
                    session.client.send_cmd_ack(&request_id);
                }
                Command::Shutdown => {
                    eprintln!("dte-runner: watchdog SHUTDOWN — stopping at the cycle boundary");
                    session.client.send_shutdown_ok();
                    self.watchdog_shutdown = true;
                }
                Command::Drill => {
                    eprintln!(
                        "dte-runner: watchdog DRILL — escalation ladder incoming (its \
                         actions arrive as regular commands)"
                    );
                }
            }
        }
        if session.client.dropped_commands() > 0 || session.client.send_failures() > 0 {
            eprintln!(
                "dte-runner: watchdog channel anomalies: dropped={} send_failures={} sent={}",
                session.client.dropped_commands(),
                session.client.send_failures(),
                session.client.sent(),
            );
        }
    }

    /// Refresh the shared health snapshot the heartbeat thread
    /// serializes (session-level aggregates + derived regime tag; the
    /// boundary doc lives on [`crate::watchdog_client`]).
    fn refresh_watchdog_snapshot(&mut self) {
        let Some(session) = &self.watchdog else {
            return;
        };
        let mut position_raw = 0i64;
        let mut equity_e10 = 0i128;
        let mut open_orders = 0u32;
        let mut last_event_ns = 0i64;
        for runner in &self.runners {
            let (pos, eq, open, ev) = runner.health_partial();
            position_raw += pos;
            equity_e10 += eq;
            open_orders = open_orders.saturating_add(open);
            last_event_ns = last_event_ns.max(ev.unwrap_or(0));
        }
        let tag = if session.latched {
            "stand_down"
        } else if position_raw != 0 {
            "position"
        } else if open_orders > 0 {
            "quoting"
        } else {
            "flat"
        };
        let mut snap = session.snapshot.lock().expect("watchdog snapshot poisoned");
        snap.sim_ts_ns = last_event_ns;
        snap.last_event_ns = last_event_ns;
        snap.regime_tag = tag.to_string();
        snap.position_raw = position_raw;
        snap.equity_e10 = equity_e10;
        snap.open_orders = open_orders;
    }

    /// Test/drill seam (see [`WatchdogClient::set_heartbeat_enabled`]):
    /// wedge or unwedge the heartbeat producer while keeping the command
    /// inbox live — the W.1 "hung runner" model the fire-drill gates
    /// drive. No-op when the watchdog is OFF. Production code never
    /// calls this.
    pub fn set_watchdog_heartbeats_enabled(&mut self, enabled: bool) {
        if let Some(session) = &self.watchdog {
            session.client.set_heartbeat_enabled(enabled);
        }
    }

    /// Stop conditions: the stop file (`<data_dir>/STOP`) exists, the
    /// runtime budget (if set) is exhausted, or the watchdog sent
    /// `SHUTDOWN` (W.3 row 6 — the runner answered `SHUTDOWN_OK` and
    /// stops at this cycle boundary).
    #[must_use]
    pub fn is_done(&self) -> bool {
        if self.watchdog_shutdown {
            return true;
        }
        if self.cfg.data_dir.join(STOP_FILE_NAME).exists() {
            return true;
        }
        self.max_runtime
            .is_some_and(|budget| self.started_at.elapsed() >= budget)
    }

    /// Cumulative stats snapshot.
    #[must_use]
    pub const fn stats(&self) -> PipelineStats {
        self.stats
    }

    /// Current signed position (raw qty units) for `symbol`.
    #[must_use]
    pub fn position_raw(&self, symbol: &str) -> Option<i64> {
        self.runners
            .iter()
            .find(|r| r.meta.name == symbol)
            .map(|r| r.position_raw)
    }

    /// Whether the drawdown kill switch has fired for `symbol`.
    #[must_use]
    pub fn is_killed(&self, symbol: &str) -> Option<bool> {
        self.runners
            .iter()
            .find(|r| r.meta.name == symbol)
            .map(|r| r.kill.is_triggered())
    }

    /// Kill journal reason for `symbol` (W.4 — one journal, two lines of
    /// defense): the in-process kill switch reason when triggered,
    /// otherwise the watchdog kill journal entry (`watchdog: stage:rid`),
    /// otherwise the stand-down latch note; empty while healthy.
    #[must_use]
    pub fn kill_reason(&self, symbol: &str) -> Option<String> {
        self.runners
            .iter()
            .find(|r| r.meta.name == symbol)
            .map(|r| {
                if r.kill.is_triggered() {
                    r.kill.reason().to_string()
                } else if let Some(why) = &r.watchdog_kill {
                    format!("watchdog: {why}")
                } else if r.stand_down {
                    "watchdog: stand_down latch (awaiting WATCHDOG_ACK)".to_string()
                } else {
                    String::new()
                }
            })
    }

    /// Whether `symbol` is latched by the watchdog (stand-down or kill
    /// journal entry); `None` for an unknown symbol.
    #[must_use]
    pub fn is_watchdog_latched(&self, symbol: &str) -> Option<bool> {
        self.runners
            .iter()
            .find(|r| r.meta.name == symbol)
            .map(|r| r.stand_down || r.watchdog_kill.is_some())
    }

    /// Latest observability signal (predicted mid return fraction) for
    /// `symbol`; `None` before the first feature row.
    #[must_use]
    pub fn last_signal_frac(&self, symbol: &str) -> Option<f64> {
        self.runners
            .iter()
            .find(|r| r.meta.name == symbol)
            .and_then(|r| r.last_signal)
    }

    /// Resting-order view for `symbol` (the same snapshot strategies see
    /// via [`EventCtx::open_orders`]) — diagnostics/manual-entry support;
    /// `None` for an unknown symbol.
    #[must_use]
    pub fn open_orders(&self, symbol: &str) -> Option<Vec<OpenOrderView>> {
        self.runners
            .iter()
            .find(|r| r.meta.name == symbol)
            .map(|r| r.open_view.clone())
    }

    /// Operator/manual order entry through the full gate chain (guard →
    /// kill → risk → OMS). Caller supplies the `cl_ord_id`, so a
    /// duplicate surfaces as [`OmsError::DuplicateClOrdId`] from the
    /// guard layer before the ledger is touched (R4.2).
    ///
    /// Timing (review R4.3): an order placed **after** the first market
    /// event is stamped with that event clock; one placed **before any
    /// data** is stamped with the placement wall clock — the only honest
    /// time available, and never epoch-0, so markout/gate math cannot
    /// schedule on 1970 times. In production `ts_local_ns` is
    /// unix-receipt ns, so the two clocks agree; offline tests use small
    /// synthetic stamps where the wall-clock seed is inert (the harness
    /// strategy consumes no timestamps).
    pub fn place_manual(
        &mut self,
        symbol: &str,
        cl_ord_id: &str,
        side: Side,
        price_raw: i64,
        qty_raw: i64,
    ) -> Result<u64, PipelineError> {
        let stats = &mut self.stats;
        let idx = self
            .runners
            .iter()
            .position(|r| r.meta.name == symbol)
            .ok_or(PipelineError::Config("unknown symbol"))?;
        let placed_at_ns = self.runners[idx].last_event_ns.unwrap_or_else(unix_ns_now);
        let res =
            self.runners[idx].try_place(cl_ord_id, side, price_raw, qty_raw, placed_at_ns, stats);
        // keep the resting-order view truthful between cycles (it is
        // otherwise rebuilt per event in `process_item`)
        self.runners[idx].rebuild_open_view();
        res
    }

    /// Finalize the run: fsync and close every recorder archive (dropping
    /// without `shutdown` discards the still-buffered tail — the recorder
    /// contract), stop the watchdog heartbeat thread, return the final
    /// cumulative stats.
    pub fn shutdown(mut self) -> Result<PipelineStats, PipelineError> {
        if let Some(session) = self.watchdog.as_mut() {
            session.client.stop();
        }
        for runner in self.runners {
            runner.recorder.close().map_err(PipelineError::Io)?;
        }
        Ok(self.stats)
    }
}

/// Build the watchdog session for `cfg.watchdog_addr` (`Ok(None)` =
/// OFF). Connect failures are FATAL (`PipelineError::Io`): the runner
/// refuses to trade without its requested second line of defense —
/// degrading silently would defeat the watchdog's purpose (W.1).
fn build_watchdog_session(cfg: &PipelineConfig) -> Result<Option<WatchdogSession>, PipelineError> {
    let Some(addr) = cfg.watchdog_addr.as_ref() else {
        return Ok(None);
    };
    let session_id = format!("r{}-{}", unix_ns_now(), std::process::id());
    let snapshot = Arc::new(Mutex::new(HealthSnapshot {
        session_id: session_id.clone(),
        ..HealthSnapshot::default()
    }));
    let initial = snapshot
        .lock()
        .expect("fresh watchdog snapshot poisoned")
        .clone();
    let client = WatchdogClient::connect(
        addr,
        initial,
        Duration::from_millis(cfg.watchdog_hb_ms.max(1)),
    )
    .map_err(|e| {
        eprintln!("dte-runner: watchdog connect to {addr} failed: {e}");
        PipelineError::Io(e)
    })?;
    eprintln!(
        "dte-runner: watchdog channel connected to {addr} (session {session_id}, hb {} ms)",
        cfg.watchdog_hb_ms
    );
    Ok(Some(WatchdogSession {
        client,
        snapshot,
        latched: false,
    }))
}

/// The [`StrategyConfig`] every symbol runs under, built from
/// [`PipelineConfig`] (identical across symbols; the defaults mirror
/// `StrategyConfig::default()`).
fn strategy_cfg_of(cfg: &PipelineConfig) -> StrategyConfig {
    StrategyConfig {
        delta_raw: cfg.delta_raw,
        position_cap_raw: cfg.position_cap_raw,
        qty_per_quote_raw: cfg.qty_per_quote_raw,
        signal_threshold_raw: cfg.signal_threshold_raw,
        alpha: cfg.alpha,
        ..StrategyConfig::default()
    }
}

/// Per-symbol feature config. Review C2: the tick must come from the
/// instrument table (`SymbolMeta::tick_raw`), never from
/// `FeatureConfig::default()` — its 0.01 placeholder is a train-serve
/// skew on every non-ETH-class symbol (BTC tick is 10× larger). All
/// other knobs keep the design defaults.
fn feature_cfg_of(meta: &SymbolMeta) -> Result<FeatureConfig, PipelineError> {
    let tick = Tick::from_raw(meta.tick_raw)
        .map_err(|_| PipelineError::Config("invalid tick in symbol metadata table"))?;
    Ok(FeatureConfig {
        tick,
        ..FeatureConfig::default()
    })
}

/// Config validation shared by both constructors (fail loud, never
/// degrade silently).
fn validate_config(cfg: &PipelineConfig) -> Result<(), PipelineError> {
    if matches!(cfg.mode, RunMode::Live) {
        return Err(PipelineError::LiveNotImplemented);
    }
    if cfg.symbols.is_empty() {
        return Err(PipelineError::Config("symbols must not be empty"));
    }
    for (i, s) in cfg.symbols.iter().enumerate() {
        if s.is_empty() {
            return Err(PipelineError::Config("symbol names must not be empty"));
        }
        if cfg.symbols[..i].contains(s) {
            return Err(PipelineError::Config("duplicate symbol in symbols"));
        }
    }
    if cfg.max_file_bytes == 0 {
        return Err(PipelineError::Config("max_file_bytes must be > 0"));
    }
    if !cfg.signal_threshold_raw.is_finite() {
        return Err(PipelineError::Config(
            "signal_threshold_raw must be finite (NaN/∞ would silently disable the signal)",
        ));
    }
    if !cfg.alpha.is_finite() {
        return Err(PipelineError::Config("alpha must be finite"));
    }
    if cfg
        .watchdog_addr
        .as_ref()
        .is_some_and(|a| a.trim().is_empty())
    {
        return Err(PipelineError::Config("watchdog_addr must not be empty"));
    }
    if cfg.watchdog_addr.is_some() && cfg.watchdog_hb_ms == 0 {
        return Err(PipelineError::Config("watchdog_hb_ms must be > 0"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use dte_core::events::{Aggressor, Ts};
    use dte_core::fixed::{Price, Qty};

    #[test]
    fn apply_fill_state_weighted_average_and_realized() {
        // Opening buy 5000 @ 47_684_000 sets the average.
        let (pos, avg, real) = apply_fill_state(0, 0, 0, Side::Bid, 5_000, 47_684_000);
        assert_eq!((pos, avg, real), (5_000, 47_684_000, 0));
        // Adding on a better price re-weights: (47_684_000·5000 + 47_686_000·5000)/10000.
        let (pos, avg, real) = apply_fill_state(pos, avg, real, Side::Bid, 5_000, 47_686_000);
        assert_eq!((pos, avg, real), (10_000, 47_685_000, 0));
        // Reducing sells realize against the average: (47_687_000 − 47_685_000)·4000.
        let (pos, avg, real) = apply_fill_state(pos, avg, real, Side::Ask, 4_000, 47_687_000);
        assert_eq!(pos, 6_000);
        assert_eq!(avg, 47_685_000);
        assert_eq!(real, 2_000 * 4_000); // 8_000_000 e10-USDT
                                         // Cross-zero sell: realizes the open part, re-anchors the average.
        let (pos, avg, _real) = apply_fill_state(pos, avg, real, Side::Ask, 7_000, 47_683_000);
        assert_eq!(pos, -1_000);
        assert_eq!(avg, 47_683_000);
        // Symmetric: reducing a short realizes with the short sign.
        let (pos, avg, real) = apply_fill_state(pos, avg, real, Side::Bid, 1_000, 47_682_000);
        assert_eq!((pos, avg, real), (0, 47_683_000, 8_000_000 + 1_000 * 1_000));
    }

    #[test]
    fn sim_projection_carries_timestamps_and_seqs() {
        let ts = Ts {
            exchange_ms: 42,
            push_ms: 43,
            local_ns: 44,
        };
        let trade = FeedEvent::Trade(dte_core::events::Trade {
            ts,
            trade_id: 7,
            price: Price::from_raw(47_684_500).unwrap(),
            qty: Qty::from_raw(1_000).unwrap(),
            aggressor: Some(Aggressor::Sell),
        });
        let SimEvent::Trade {
            ts_local_ns, seq, ..
        } = sim_event_of(&trade)
        else {
            panic!("trade must project to SimEvent::Trade");
        };
        assert_eq!((ts_local_ns, seq), (44, 0));

        let mut updates = dte_core::events::FixedVec::new();
        assert!(updates.push(BookUpdate {
            side: Side::Bid,
            price: Price::from_raw(100).unwrap(),
            kind: dte_core::events::UpdateKind::Set(Qty::from_raw(5).unwrap()),
        }));
        let book = FeedEvent::Book(dte_core::events::BookDelta {
            ts,
            seq: 9,
            cross_seq: 8,
            snapshot: SnapshotKind::None,
            updates,
        });
        assert!(book_updates_of(&book).is_some());
        let SimEvent::Book {
            ts_local_ns, seq, ..
        } = sim_event_of(&book)
        else {
            panic!("book must project to SimEvent::Book");
        };
        assert_eq!((ts_local_ns, seq), (44, 9));
        assert!(
            book_updates_of(&FeedEvent::Funding(dte_core::events::FundingSample {
                ts,
                rate_e9: 1,
            }))
            .is_none()
        );
    }

    #[test]
    fn zero_signal_model_is_an_8_feature_zero() {
        let m = zero_signal_model();
        assert_eq!(m.predict(&[0.5; 8]), 0.0);
        assert_eq!(m.weights.len(), 8);
        assert_eq!(m.col_mean.len(), 8);
        assert_eq!(m.col_std.len(), 8);
    }

    #[test]
    fn noop_strategy_never_acts_on_any_event_shape() {
        let book_ev = SimEvent::Book {
            ts_local_ns: 1_000_000,
            seq: 1,
            snapshot: SnapshotKind::None,
            updates: Vec::new(),
        };
        let trade_ev = SimEvent::Trade {
            ts_local_ns: 1_001_000_000,
            seq: 0,
            price: Price::from_raw(47_684_000).unwrap(),
            qty: Qty::from_raw(1_000).unwrap(),
            aggressor: Some(Aggressor::Sell),
        };
        let book = OrderBook::new();
        let mut noop = NoOpStrategy;
        for ev in [&book_ev, &trade_ev] {
            let ctx = EventCtx {
                event: ev,
                book: &book,
                position_raw: 5_000,
                open_orders: &[],
                sim_time_ns: ev.ts_local_ns(),
                next_order_id: 1,
            };
            assert!(
                noop.on_event(&ctx).is_empty(),
                "the NoOp harness never emits actions"
            );
        }
    }

    #[test]
    fn symbol_meta_table_and_fallback() {
        assert_eq!(symbol_meta("BTCUSDT", 0).id, 1);
        assert_eq!(symbol_meta("BTCUSDT", 0).tick_raw, 1_000);
        assert_eq!(symbol_meta("ETHUSDT", 1).tick_raw, 100);
        assert_eq!(symbol_meta("SOLUSDT", 2).tick_raw, 10);
        let unknown = symbol_meta("XYZUSDT", 5);
        assert_eq!(unknown.id, 1005);
        assert_eq!(unknown.tick_raw, 100);
    }

    #[test]
    fn config_validation_rejects_broken_inputs() {
        let mut cfg = PipelineConfig::default();
        assert!(validate_config(&cfg).is_ok());
        cfg.mode = RunMode::Live;
        assert!(matches!(
            validate_config(&cfg),
            Err(PipelineError::LiveNotImplemented)
        ));
        cfg.mode = RunMode::Paper;
        cfg.symbols.clear();
        assert!(matches!(
            validate_config(&cfg),
            Err(PipelineError::Config(_))
        ));
        cfg.symbols = vec!["BTCUSDT".into(), "BTCUSDT".into()];
        assert!(matches!(
            validate_config(&cfg),
            Err(PipelineError::Config(_))
        ));
        cfg.symbols = vec!["BTCUSDT".into()];
        cfg.max_file_bytes = 0;
        assert!(matches!(
            validate_config(&cfg),
            Err(PipelineError::Config(_))
        ));
        cfg.max_file_bytes = 1;
        cfg.signal_threshold_raw = f64::NAN;
        assert!(matches!(
            validate_config(&cfg),
            Err(PipelineError::Config(_))
        ));
    }
}
