//! Streaming feature extraction (`docs/truth_engine_design.md` §2.1) —
//! **v2 (rework) feature set**.
//!
//! One [`FeatureExtractor`] owns an internal [`OrderBook`] and is fed wire
//! events in stream order. Book events mutate the book and emit exactly one
//! [`FeatureRow`] (when a two-sided top of book exists); Trade / Funding /
//! RefPrice events update auxiliary state without emitting. A Gap marker
//! (missing seq range `[from, to]`) **invalidates the book**: while
//! invalid, plain deltas are counted and dropped (they ride on top of book
//! state that was never received) and **no feature rows are emitted** until
//! the next snapshot-bearing book event (any non-`None` [`SnapshotKind`])
//! re-derives full state — see [`FeatureExtractor::on_event`]. Backpressure
//! markers are ignored (recorder-side drops are a separate data-quality
//! channel; the venue/replay contract scopes them independently).
//!
//! # The v2 slot contract (`FEATURE_NAMES`, `[f64; 8]`, fixed for WS2/WS3)
//!
//! | slot | name | semantics |
//! |------|------|-----------|
//! | 0–3 | `ofi_{10,50,250,1000}_raw` | raw OFI, volume-decayed (below) |
//! | 4 | `imbalance_l1` | raw best-quote imbalance, unchanged from v1 |
//! | 5 | `cvd` | Cumulative Volume Delta, volume-milestone decay |
//! | 6 | `trade_rate` | unchanged from v1 |
//! | 7 | `spread_ticks` | unchanged from v1 |
//!
//! Changes from v1 (rework, owner-approved plan — signal features must be
//! VOLUME-DRIVEN, not time-smoothed):
//! * the OFI qty-EMA normalizer is **gone** (`ofi_qty_ema_half_life_ms`
//!   removed from [`FeatureConfig`]); the accumulators are emitted RAW in
//!   qty units, and the decay now has a traded-VOLUME component (below);
//! * the OFI sign is the **standard Cont–Kukanov–Stoikov convention** —
//!   buy-side pressure (bid build / ask deplete, e.g. a buy aggressor
//!   lifting the best ask) is POSITIVE. The v1 formula
//!   `e = (q_bid_prev − q_ask_prev) − (q_bid − q_ask)` was the negation;
//!   v2 accumulates `e = (q_bid − q_bid_prev) − (q_ask − q_ask_prev)`.
//! * the `imbalance_l3` slot is replaced by `cvd` (slot 5). The retained
//!   imbalance is the raw best-quote L1 — the queue-relevant book state for
//!   the queue/toxicity-based rework signal. No EMA anywhere.
//!
//! ## `ofi_{w}_raw` — exact recurrence
//!
//! On each EMITTED book event `i` (two-sided book, valid book), for each
//! window `w` with time constant `τ_w` (per-window default `τ_w = window_ms`,
//! or the `ofi_half_life_ms` override):
//!
//! ```text
//! e_i   = (q_bid_i − q_bid_prev) − (q_ask_i − q_ask_prev)      [qty units]
//! V_i   = Σ qty of ALL Trade events observed since the previous
//!         emitted book event (marked or not — tape volume)
//! acc_w ← acc_w · exp(−Δt_i / τ_w) · exp(−ln2 · V_i / H_w) + e_i
//! ```
//!
//! with `Δt_i` = exchange ms since the previous emitted book event (0 after
//! a reset) and `H_w = ofi_volume_half_life_lots[w]` the window's
//! traded-volume half-life: a window forgets half of its accumulator per
//! `H_w` lots traded, IN ADDITION to its time decay, so flow information
//! ages on both clocks. Both factors are pure functions of the event stream
//! (stream order + exchange timestamps — never wall-clock): deterministic
//! and bit-reproducible. `V_i` is consumed (reset to 0) by every emitted
//! row; a non-positive / NaN `H_w` disables the volume factor for that
//! window (factor 1.0; `H_w = +inf` behaves identically by limit). Snapshot
//! events reset `acc_w` (fresh full-state view) exactly as in v1; the seed
//! `e` of the restoring snapshot enters with the standard v2 sign.
//!
//! ## `cvd` — exact recurrence
//!
//! A running signed traded-volume accumulator over the tape, decayed by
//! volume MILESTONES (not time):
//!
//! ```text
//! on each Trade event, with q = trade qty (raw lots) and
//! signed = +q (aggressor Buy) / −q (aggressor Sell) / 0 (unmarked):
//!     cvd ← cvd + signed
//!     k   = floor((milestone_vol + q) / N)      [N = cvd_decay_lots ≥ 1]
//!     cvd ← cvd · 0.5^k
//!     milestone_vol ← (milestone_vol + q) mod N
//! ```
//!
//! i.e. the accumulator halves once per `N` lots of tape volume (ALL
//! trades drive milestones; unmarked trades contribute volume but no
//! direction). A single trade larger than `N` fires `floor(q/N)`
//! milestones at once (`0.5^k`, computed by `powi` — exact IEEE-754
//! multiplication, underflowing to 0 deterministically). The emitted value
//! is the raw signed qty accumulator — no normalization, no EMA.
//!
//! ## Market-toxicity mark-out (NOT a slot)
//!
//! [`FeatureExtractor::toxicity_markout`] maintains a rolling mean of the
//! signed mark-out of the LAST `M` observed tape trades against the mid:
//! for each **marked** trade (aggressor Buy/Sell), once the first emitted
//! row at `ts ≥ trade_ts + toxicity_markout_ms` exists,
//! `markout = (mid_row − trade_price) · sign` (price units; sign +1 buy /
//! −1 sell) enters a FIFO window of `M = toxicity_markout_trades` samples.
//! Positive = mid drifted in the aggressor's direction (favorable);
//! negative = adverse (toxic flow). This is a **market-level toxicity
//! proxy over the public tape** — NOT the strategy's own-fill mark-out:
//! the extractor never sees fills, only the venue's public trades, so it
//! measures how the tape drifts after aggressive flow (adverse-selection
//! regime), which WS3 wires as a strategy input; own-fill mark-out remains
//! the engine/backtester's domain (it alone knows which fills were ours).
//!
//! **Labels are future mid returns** — [`label_rows`] attaches
//! `label = (mid(t+h) − mid(t)) / mid(t)` using the first row at least `h`
//! later. Rows without a future row are unlabeled and excluded (purge
//! semantics: training never sees a row whose label would reach past the
//! data end). Future mid is used ONLY for labels, never as a feature.
//!
//! Integer-first: qtys/prices stay `i64`/`i128` until the single output
//! conversion per row; `f64` appears in OFI/CVD accumulators (decay is
//! inherently fractional) and in the emitted row.

use std::collections::VecDeque;

use dte_core::events::Aggressor;
use dte_core::events::SnapshotKind;
use dte_core::events::UpdateKind;
use dte_core::fixed::Tick;
use dte_core::fixed::PRICE_SCALE;
use dte_core::OrderBook;
use dte_recfmt::WireEvent;

use core::f64::consts::LN_2;

/// Number of OFI decay windows (10/50/250/1000 by default).
pub const OFI_WINDOWS: usize = 4;
/// Feature count in [`FeatureRow::feature_vector`] / [`LabeledRow::features`]
/// (pinned at 8 — the WS2/WS3 slot contract; see [`FEATURE_NAMES`]).
pub const N_FEATURES: usize = 8;
/// Feature names in [`FeatureRow::feature_vector`] order — the **v2
/// (rework) slot contract**, fixed for WS2/WS3:
/// OFI ×4 (raw, volume-decayed, standard CKS sign), `imbalance_l1`
/// (unchanged raw best-quote imbalance), `cvd` (new, replaces the v1
/// `imbalance_l3` slot), `trade_rate`, `spread_ticks` (both unchanged).
pub const FEATURE_NAMES: [&str; N_FEATURES] = [
    "ofi_10_raw",
    "ofi_50_raw",
    "ofi_250_raw",
    "ofi_1000_raw",
    "imbalance_l1",
    "cvd",
    "trade_rate",
    "spread_ticks",
];

/// Upper bound on the pending mark-out trades (`FeatureExtractor`
/// toxicity state): book events finalize pending trades, so pending grows
/// only when the tape flows while no row is emitted (halt / long gap).
/// The OLDEST pending trade is dropped beyond the cap — a documented
/// data-quality guard, unreachable on dense archives.
const TOX_PENDING_CAP: usize = 4096;

/// Extractor configuration. Passed to every
/// [`FeatureExtractor::on_event`] call — the same config must be used for
/// research and live (one code path, zero train-serve skew by construction).
#[derive(Clone, Debug)]
pub struct FeatureConfig {
    /// Instrument tick — needed by `spread_ticks`.
    pub tick: Tick,
    /// OFI decay windows in ms (best-first order: shortest first).
    pub ofi_windows_ms: [i64; OFI_WINDOWS],
    /// If set, the OFI decay time constant for **all** windows is derived
    /// from this half-life (`τ = half_life / ln 2`) instead of the
    /// per-window default `τ = window_ms`.
    pub ofi_half_life_ms: Option<i64>,
    /// Per-window traded-volume half-life of the OFI volume decay, in RAW
    /// QTY units ("lots"; 1 lot = 1e-6 coin at `QTY_SCALE` — the same unit
    /// the strategy's `lot_step_raw` speaks). Window `w`'s accumulator
    /// forgets half of its history per `ofi_volume_half_life_lots[w]` lots
    /// of tape volume, in ADDITION to the time decay — see the module docs
    /// recurrence. Defaults are proportional to the time windows
    /// (10_000 lots per window-ms — ETH-class 0.01 coin per ms of tape);
    /// per-symbol tuning expected. A value ≤ 0 or NaN disables the volume
    /// factor for that window (+inf behaves identically by limit).
    pub ofi_volume_half_life_lots: [f64; OFI_WINDOWS],
    /// CVD volume-milestone decay scale, in raw qty lots: the CVD
    /// accumulator halves once per this much tape volume (ALL trades,
    /// marked or not). Clamped to ≥ 1 at use. Default 1_000_000 = 1.0 coin
    /// at the 1e-6 qty scale (ETH-class placeholder — tune per symbol).
    pub cvd_decay_lots: i64,
    /// Mark-out horizon (exchange ms) of the market-toxicity proxy
    /// ([`FeatureExtractor::toxicity_markout`]): each marked tape trade is
    /// marked against the first emitted row at least this much later.
    /// Default 100 ms (the rework's pinned mark-out horizon).
    pub toxicity_markout_ms: i64,
    /// Rolling window (trades) of the toxicity mark-out mean. Clamped to
    /// ≥ 1 at use. Default 100 trades.
    pub toxicity_markout_trades: usize,
    /// Rolling window for `trade_rate` (ms) — unchanged from v1.
    pub trade_rate_window_ms: i64,
}

impl Default for FeatureConfig {
    /// Defaults: OFI windows 10/50/250/1000 ms (τ = window, no half-life
    /// override), volume half-lives proportional to the windows at
    /// 10_000 lots per window-ms (ETH-class ≈ 0.01 coin per ms of tape),
    /// CVD milestone 1_000_000 lots (≈ 1 coin), toxicity mark-out 100 ms
    /// over the last 100 trades, trade rate window 1000 ms. The tick
    /// default is the ETH-class 0.01 (raw 100) — a placeholder; real
    /// callers MUST set the instrument tick.
    fn default() -> FeatureConfig {
        FeatureConfig {
            tick: Tick::from_raw(100).expect("tick placeholder is valid"),
            ofi_windows_ms: [10, 50, 250, 1000],
            ofi_half_life_ms: None,
            ofi_volume_half_life_lots: [100_000.0, 500_000.0, 2_500_000.0, 10_000_000.0],
            cvd_decay_lots: 1_000_000,
            toxicity_markout_ms: 100,
            toxicity_markout_trades: 100,
            trade_rate_window_ms: 1000,
        }
    }
}

impl FeatureConfig {
    /// Decay time constant τ (ms) for one OFI window under this config
    /// (the TIME component of the two-component v2 decay — unchanged v1
    /// semantics).
    #[must_use]
    pub fn ofi_tau_ms(&self, window_ms: i64) -> f64 {
        match self.ofi_half_life_ms {
            Some(half_life) => (half_life.max(1)) as f64 / LN_2,
            None => (window_ms.max(1)) as f64,
        }
    }
}

/// One emitted feature snapshot (per book event with a two-sided book).
///
/// `f64` by design: this is the row that goes straight into the design
/// matrix; all internal book state was integer until this conversion.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct FeatureRow {
    /// Event time (exchange `exchange_ms`), the labeling/time axis.
    pub ts_ms: i64,
    /// Mid price `(bid1_raw + ask1_raw) / (2 · PRICE_SCALE)` in price units.
    pub mid: f64,
    /// Raw OFI, 10 ms decay window (standard CKS sign: buy pressure > 0).
    pub ofi_10: f64,
    /// Raw OFI, 50 ms decay window.
    pub ofi_50: f64,
    /// Raw OFI, 250 ms decay window.
    pub ofi_250: f64,
    /// Raw OFI, 1000 ms decay window.
    pub ofi_1000: f64,
    /// Top-of-book (best-quote) imbalance in `[−1, 1]` — unchanged v1.
    pub imbalance_l1: f64,
    /// Cumulative Volume Delta with volume-milestone decay (raw signed
    /// qty units; buys positive).
    pub cvd: f64,
    /// Trades in the rolling window (count as `f64` for the matrix).
    pub trade_rate: f64,
    /// Spread in (fractional) ticks.
    pub spread_ticks: f64,
}

impl FeatureRow {
    /// Feature vector in [`FEATURE_NAMES`] order — the design-matrix row
    /// (the fixed v2 slot contract for WS2/WS3).
    #[must_use]
    pub fn feature_vector(&self) -> [f64; N_FEATURES] {
        [
            self.ofi_10,
            self.ofi_50,
            self.ofi_250,
            self.ofi_1000,
            self.imbalance_l1,
            self.cvd,
            self.trade_rate,
            self.spread_ticks,
        ]
    }
}

/// A [`FeatureRow`] plus its forward-looking label. Produced only for rows
/// that HAVE a future row at least `horizon_ms` later (purge semantics —
/// unlabeled rows are excluded from training by construction).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct LabeledRow {
    /// Row time (exchange ms).
    pub ts_ms: i64,
    /// Mid at `ts_ms` (label base).
    pub mid: f64,
    /// Feature vector in [`FEATURE_NAMES`] order.
    pub features: [f64; N_FEATURES],
    /// `(mid(t+h) − mid(t)) / mid(t)` over the horizon.
    pub label: f64,
}

/// Attach future-return labels to rows (pure function, §2.1).
///
/// `rows` MUST be sorted by `ts_ms` non-decreasing (stream order; the
/// two-pointer scan and the pinned row-to-row pairing both rely on it —
/// asserted in debug builds). For row `i` the label uses the FIRST row `j`
/// with `ts_j ≥ ts_i + horizon_ms` ("at least `h` later" — the pinned purge
/// semantics). Rows without such a future row are **excluded** from the
/// output: the training set never contains a label that would reach past
/// the end of data.
///
/// O(N): sorted input makes the partner index non-decreasing in `i`, so a
/// single linear pass with a shared cursor replaces the former per-row
/// binary search (O(N log N)); identical pairing semantics (verified
/// against the binary-search oracle in `features_known_answer.rs`).
#[must_use]
pub fn label_rows(rows: &[FeatureRow], horizon_ms: i64) -> Vec<LabeledRow> {
    let mut out = Vec::with_capacity(rows.len());
    let mut j = 0usize; // first index with ts_ms ≥ current target
    for (i, r) in rows.iter().enumerate() {
        debug_assert!(
            i == 0 || rows[i - 1].ts_ms <= r.ts_ms,
            "rows must be sorted by ts_ms non-decreasing"
        );
        let target = r.ts_ms.saturating_add(horizon_ms.max(0));
        while j < rows.len() && rows[j].ts_ms < target {
            j += 1;
        }
        if let Some(q) = rows.get(j) {
            // `mid > 0` always (both book prices are strictly positive).
            let label = (q.mid - r.mid) / r.mid;
            out.push(LabeledRow {
                ts_ms: r.ts_ms,
                mid: r.mid,
                features: r.feature_vector(),
                label,
            });
        }
    }
    out
}

/// A marked tape trade awaiting its toxicity mark-out mid (stream-order
/// FIFO; finalized by the first emitted row at
/// `ts_ms ≥ trade_ts + toxicity_markout_ms`).
struct ToxPending {
    /// Trade time (exchange ms).
    ts_ms: i64,
    /// Execution price (raw fixed units; converted to price units at
    /// finalize time).
    price_raw: i64,
    /// Aggressor direction: +1.0 buy / −1.0 sell (only marked trades enter).
    sign: f64,
}

/// Streaming feature extractor over a wire-event stream (§2.1, v2).
///
/// Feed events strictly in stream order (`ts_local`, ties by sequence —
/// the replay order). The extractor owns its book: snapshot semantics
/// (any non-`None` [`SnapshotKind`] clears the book before applying)
/// mirror the replay validator field-for-field.
///
/// **Gap semantics:** a `WireEvent::Gap` means the seq range
/// `[from_seq, to_seq]` was never received, so the book state at
/// `to_seq + 1` is not derivable locally. The extractor marks the book
/// invalid (counter [`FeatureExtractor::gaps_seen`]) and until the next
/// snapshot-bearing book event: (a) plain deltas (`SnapshotKind::None`)
/// are counted ([`FeatureExtractor::book_events_suppressed`]) and dropped
/// — applying them to the frozen pre-gap book would fabricate state; (b)
/// no feature rows are emitted and the OFI state is not updated. The CVD /
/// volume-clock / toxicity state is TRADE-driven (self-contained
/// observations) and keeps updating, exactly like the trade-rate window.
/// Validity is restored by the next book event carrying any non-`None`
/// [`SnapshotKind`] (`Replace` from a real venue, or the synthetic-harness
/// `Incremental`): the existing snapshot contract clears the book before
/// applying, which re-derives full state; the restoring event emits a row
/// like any snapshot.
pub struct FeatureExtractor {
    book: OrderBook,
    /// Raw OFI accumulators, one per configured window (v2: no
    /// normalization — emitted verbatim).
    ofi_acc: [f64; OFI_WINDOWS],
    /// Exchange ms of the last OFI accumulation (time-decay clock).
    ofi_last_ts_ms: Option<i64>,
    /// Traded tape volume (raw qty) since the last EMITTED book event —
    /// the volume-decay clock `V_i` of the OFI recurrence (consumed/reset
    /// by every emitted row).
    ofi_vol_pending: i128,
    /// CVD accumulator (raw signed qty units).
    cvd: f64,
    /// Traded volume (raw qty) accumulated toward the next CVD milestone;
    /// always in `[0, cvd_decay_lots)` after each trade.
    cvd_milestone_vol: i64,
    /// Marked trades awaiting their toxicity mark-out mid (FIFO).
    tox_pending: VecDeque<ToxPending>,
    /// Finalized toxicity mark-outs, oldest first, capped at
    /// `toxicity_markout_trades` (the rolling window).
    tox_markouts: VecDeque<f64>,
    /// Exchange ms of trades inside the rolling window (front = oldest).
    trades: VecDeque<i64>,
    /// Last funding rate seen (1e-9 fixed), auxiliary state for the
    /// orchestrator — not a feature in v0.
    last_funding_rate_e9: Option<i64>,
    /// Last mark price (raw), auxiliary state.
    last_mark_raw: Option<i64>,
    /// Last index price (raw), auxiliary state.
    last_index_raw: Option<i64>,
    /// Book updates refused by the book (data-quality counter).
    apply_errors: u64,
    /// Rows emitted so far.
    rows_emitted: u64,
    /// True after a Gap marker until the next snapshot-bearing book event
    /// restores full state (see the type docs).
    book_invalid: bool,
    /// Gap markers seen (data-quality counter).
    gaps_seen: u64,
    /// Book events dropped because the book was invalid (would have been
    /// feature rows on a valid book).
    book_events_suppressed: u64,
}

impl Default for FeatureExtractor {
    fn default() -> FeatureExtractor {
        FeatureExtractor::new()
    }
}

impl FeatureExtractor {
    /// Fresh extractor with an empty book.
    #[must_use]
    pub fn new() -> FeatureExtractor {
        FeatureExtractor {
            book: OrderBook::new(),
            ofi_acc: [0.0; OFI_WINDOWS],
            ofi_last_ts_ms: None,
            ofi_vol_pending: 0,
            cvd: 0.0,
            cvd_milestone_vol: 0,
            tox_pending: VecDeque::new(),
            tox_markouts: VecDeque::new(),
            trades: VecDeque::new(),
            last_funding_rate_e9: None,
            last_mark_raw: None,
            last_index_raw: None,
            apply_errors: 0,
            rows_emitted: 0,
            book_invalid: false,
            gaps_seen: 0,
            book_events_suppressed: 0,
        }
    }

    /// Process one wire event; returns 0 or 1 feature rows (book events
    /// with a two-sided top of book on a VALID book). Trade/Funding/
    /// RefPrice update state only; Gap invalidates the book (rows are
    /// suppressed until the next snapshot restores it — see the type
    /// docs); Backpressure is ignored.
    ///
    /// The allocation-free variant for hot loops is
    /// [`FeatureExtractor::on_event_into`].
    pub fn on_event(&mut self, ev: &WireEvent, cfg: &FeatureConfig) -> Vec<FeatureRow> {
        let mut out = Vec::new();
        self.on_event_into(ev, cfg, &mut out);
        out
    }

    /// [`FeatureExtractor::on_event`] appending into a caller-owned buffer
    /// (cleared first) — no per-event heap traffic in the bench/hot path.
    pub fn on_event_into(
        &mut self,
        ev: &WireEvent,
        cfg: &FeatureConfig,
        out: &mut Vec<FeatureRow>,
    ) {
        out.clear();
        match ev {
            WireEvent::Book(d) => {
                self.apply_book_batch(d.ts.exchange_ms, d.snapshot, d.updates.as_slice(), cfg, out);
            }
            WireEvent::BookLarge(b) => {
                self.apply_book_batch(b.ts.exchange_ms, b.snapshot, &b.updates, cfg, out);
            }
            WireEvent::Trade(t) => {
                let ts = t.ts.exchange_ms;
                let qty_raw = t.qty.raw();
                self.trades.push_back(ts);
                self.prune_trades(ts, cfg.trade_rate_window_ms);
                // OFI volume clock: ALL tape volume (marked or not) ages
                // the flow state — consumed by the next emitted row.
                self.ofi_vol_pending += i128::from(qty_raw);
                // CVD: signed accumulation + volume-milestone decay (see
                // the module docs recurrence; milestone volume counts ALL
                // trades, direction needs the aggressor mark).
                let signed = match t.aggressor {
                    Some(Aggressor::Buy) => qty_raw as f64,
                    Some(Aggressor::Sell) => -(qty_raw as f64),
                    None => 0.0,
                };
                self.cvd += signed;
                let n = i128::from(cfg.cvd_decay_lots.max(1));
                let total = i128::from(self.cvd_milestone_vol) + i128::from(qty_raw);
                // Milestones fired by this trade, closed-form (the naive
                // while-loop would be quadratic on oversized prints);
                // 0.5^k is exact IEEE-754 multiplication underflowing to 0
                // deterministically for k ≥ 1075.
                let k = (total / n).min(i32::MAX as i128) as i32;
                if k > 0 {
                    self.cvd *= 0.5_f64.powi(k);
                }
                self.cvd_milestone_vol = (total % n) as i64;
                // Market toxicity: marked trades await their mark-out mid.
                // Unmarked trades carry no direction — skipped (documented).
                if let Some(a) = t.aggressor {
                    let sign = match a {
                        Aggressor::Buy => 1.0,
                        Aggressor::Sell => -1.0,
                    };
                    if self.tox_pending.len() == TOX_PENDING_CAP {
                        self.tox_pending.pop_front();
                    }
                    self.tox_pending.push_back(ToxPending {
                        ts_ms: ts,
                        price_raw: t.price.raw(),
                        sign,
                    });
                }
            }
            WireEvent::Funding(f) => self.last_funding_rate_e9 = Some(f.rate_e9),
            WireEvent::RefPrice(r) => {
                self.last_mark_raw = Some(r.mark_raw);
                self.last_index_raw = Some(r.index_raw);
            }
            // Gap: the covered seq range [from_seq, to_seq] was never
            // received — the book state after the gap is NOT derivable.
            // Invalidate (suppress rows until the next snapshot restores
            // full state; see the type docs). The pre-gap OFI history is
            // discontinuous with the post-gap stream (the missing range
            // carried events the accumulators never saw) → reset the OFI
            // state here as well as at the restoring snapshot. The
            // trade-driven state (CVD, volume clock, toxicity) is
            // self-contained and keeps updating.
            WireEvent::Gap { .. } => {
                self.gaps_seen += 1;
                if !self.book_invalid {
                    self.book_invalid = true;
                    self.ofi_acc = [0.0; OFI_WINDOWS];
                    self.ofi_last_ts_ms = None;
                }
            }
            // Control-plane marker, recorder-side drops — no market state
            // to invalidate (venue/replay scope it independently).
            WireEvent::Backpressure { .. } => {}
        }
    }

    /// Apply one book batch (inline delta or large batch): gap-suppression
    /// gate, snapshot clear, update application, OFI accumulation, toxicity
    /// finalization, row emission.
    fn apply_book_batch(
        &mut self,
        ts_ms: i64,
        snapshot: SnapshotKind,
        updates: &[dte_core::events::BookUpdate],
        cfg: &FeatureConfig,
        out: &mut Vec<FeatureRow>,
    ) {
        // While the book is invalid (post-gap), plain deltas ride on top
        // of a frozen pre-gap view of state that was never received —
        // applying them would fabricate book content. Drop them, counted:
        // no book mutation, no OFI update, no feature row. A
        // snapshot-bearing event (any non-None SnapshotKind) restores
        // validity below: the snapshot contract clears the book before
        // applying, which re-derives full state (venue contract: after a
        // Gap the next snapshot-bearing event is authoritative — Replace
        // from a real venue, Incremental from the synthetic harness).
        if self.book_invalid && snapshot == SnapshotKind::None {
            self.book_events_suppressed += 1;
            return;
        }
        if snapshot != SnapshotKind::None {
            self.book_invalid = false;
            self.book.clear();
            // A fresh full-state view resets the OFI reference levels.
            self.ofi_acc = [0.0; OFI_WINDOWS];
            self.ofi_last_ts_ms = None;
        }
        // Best-level quantities BEFORE the event (v2 e_i formula).
        let qb_prev = self.book.best_bid_qty().map_or(0i64, |q| q.raw());
        let qa_prev = self.book.best_ask_qty().map_or(0i64, |q| q.raw());

        for u in updates {
            let res = match u.kind {
                UpdateKind::Set(q) => self.book.set_level(u.side, u.price.raw(), q.raw()),
                UpdateKind::Add(q) => self.book.add_delta(u.side, u.price.raw(), q.raw()),
            };
            if res.is_err() {
                // Data-quality fact (corrupt/overflowing feed bytes); the
                // book stays intact (checked math mutates last) — counted,
                // never swallowed, never a panic in the streaming path.
                self.apply_errors += 1;
            }
        }

        let (Some(bid_p), Some(ask_p)) = (self.book.best_bid(), self.book.best_ask()) else {
            return; // one-sided/empty book: no mid → no row
        };
        let qb_new = self.book.best_bid_qty().map_or(0i64, |q| q.raw());
        let qa_new = self.book.best_ask_qty().map_or(0i64, |q| q.raw());

        // v2 OFI event, STANDARD Cont–Kukanov–Stoikov sign: bid build /
        // ask deplete (buy pressure, e.g. a buy aggressor lifting the
        // best ask) is POSITIVE. (The v1 formula
        // `(q_bid_prev − q_ask_prev) − (q_bid − q_ask)` was the negation.)
        let e = ((i128::from(qb_new) - i128::from(qb_prev))
            - (i128::from(qa_new) - i128::from(qa_prev))) as f64;

        // Two-component decay since the last accumulation: time (v1
        // semantics) × traded volume (v2). V_i = tape volume since the
        // previous emitted row; consumed (reset) by THIS row.
        let dt = match self.ofi_last_ts_ms {
            Some(prev) => (ts_ms - prev).max(0) as f64,
            None => 0.0,
        };
        let vol = self.ofi_vol_pending as f64;
        for (w, window_ms) in cfg.ofi_windows_ms.iter().enumerate() {
            let time_factor = (-dt / cfg.ofi_tau_ms(*window_ms)).exp();
            let half_lots = cfg.ofi_volume_half_life_lots[w];
            let vol_factor = if half_lots.is_finite() && half_lots > 0.0 {
                (-LN_2 * vol / half_lots).exp()
            } else {
                1.0 // disabled (≤ 0 / NaN); +inf behaves identically by limit
            };
            self.ofi_acc[w] = self.ofi_acc[w] * time_factor * vol_factor + e;
        }
        self.ofi_last_ts_ms = Some(ts_ms);
        self.ofi_vol_pending = 0;

        let b1 = qb_new as f64;
        let a1 = qa_new as f64;
        let imb1 = if b1 + a1 > 0.0 {
            (b1 - a1) / (b1 + a1)
        } else {
            0.0
        };

        self.prune_trades(ts_ms, cfg.trade_rate_window_ms);

        let mid = (bid_p.raw() + ask_p.raw()) as f64 / (2.0 * PRICE_SCALE as f64);

        // Finalize toxicity mark-outs: every pending marked trade whose
        // horizon elapsed by THIS row gets the row's mid (the first
        // available mid at ts ≥ trade_ts + markout_ms — during a gap the
        // mid is unknown, so the mark-out waits for the restore).
        self.finalize_toxicity(ts_ms, mid, cfg);

        let row = FeatureRow {
            ts_ms,
            mid,
            ofi_10: self.ofi_acc[0],
            ofi_50: self.ofi_acc[1],
            ofi_250: self.ofi_acc[2],
            ofi_1000: self.ofi_acc[3],
            imbalance_l1: imb1,
            cvd: self.cvd,
            trade_rate: self.trades.len() as f64,
            spread_ticks: (ask_p.raw() - bid_p.raw()) as f64 / cfg.tick.raw() as f64,
        };
        self.rows_emitted += 1;
        out.push(row);
    }

    /// Move every pending marked trade with
    /// `ts_ms − trade_ts ≥ toxicity_markout_ms` into the rolling mark-out
    /// window, marked against `mid` (price units), and cap the window at
    /// `toxicity_markout_trades` (oldest dropped). FIFO by stream order.
    fn finalize_toxicity(&mut self, ts_ms: i64, mid: f64, cfg: &FeatureConfig) {
        let horizon = cfg.toxicity_markout_ms.max(0);
        while let Some(p) = self.tox_pending.front() {
            if ts_ms.saturating_sub(p.ts_ms) >= horizon {
                let markout = (mid - p.price_raw as f64 / PRICE_SCALE as f64) * p.sign;
                self.tox_markouts.push_back(markout);
                self.tox_pending.pop_front();
            } else {
                break;
            }
        }
        let cap = cfg.toxicity_markout_trades.max(1);
        while self.tox_markouts.len() > cap {
            self.tox_markouts.pop_front();
        }
    }

    /// Drop trades older than `ts_ms − window_ms` (amortized O(1)).
    fn prune_trades(&mut self, ts_ms: i64, window_ms: i64) {
        let cutoff = ts_ms.saturating_sub(window_ms.max(0));
        while let Some(&front) = self.trades.front() {
            if front < cutoff {
                self.trades.pop_front();
            } else {
                break;
            }
        }
    }

    /// Internal book (read-only access for tests/orchestrator).
    #[must_use]
    pub fn book(&self) -> &OrderBook {
        &self.book
    }

    /// Data-quality counter: book updates refused by the book (overflow /
    /// invalid input). Expected 0 on well-formed archives.
    #[must_use]
    pub const fn apply_errors(&self) -> u64 {
        self.apply_errors
    }

    /// Rows emitted so far.
    #[must_use]
    pub const fn rows_emitted(&self) -> u64 {
        self.rows_emitted
    }

    /// Gap markers seen so far (data-quality counter: each marker is one
    /// missing seq range).
    #[must_use]
    pub const fn gaps_seen(&self) -> u64 {
        self.gaps_seen
    }

    /// Book events dropped while the book was invalid after a Gap (each
    /// would have been a feature row on a valid book).
    #[must_use]
    pub const fn book_events_suppressed(&self) -> u64 {
        self.book_events_suppressed
    }

    /// True while the book is invalid (post-Gap, before the next
    /// snapshot-bearing event restored it). While invalid, the contents
    /// of [`FeatureExtractor::book`] are the stale pre-gap view and no
    /// rows are emitted.
    #[must_use]
    pub const fn book_invalid(&self) -> bool {
        self.book_invalid
    }

    /// Market-toxicity mark-out: rolling mean of the signed mark-outs of
    /// the last `toxicity_markout_trades` MARKED tape trades,
    /// `(mid(t+horizon) − trade_price) · sign` in price units
    /// (sign +1 buy / −1 sell; positive = favorable drift for the
    /// aggressor, negative = toxic flow). `None` until the first mark-out
    /// is finalized (a marked trade + a row at least `toxicity_markout_ms`
    /// later).
    ///
    /// **This is a MARKET-level proxy over the public tape, NOT the
    /// strategy's own-fill mark-out** — the extractor never sees fills,
    /// only venue trades; own-fill toxicity remains the engine/backtester
    /// domain (it alone knows which fills were ours). Not part of the
    /// 8-slot [`FEATURE_NAMES`] contract; WS3 consumes it via this
    /// accessor.
    #[must_use]
    pub fn toxicity_markout(&self) -> Option<f64> {
        let n = self.tox_markouts.len();
        if n == 0 {
            return None;
        }
        Some(self.tox_markouts.iter().sum::<f64>() / n as f64)
    }

    /// Number of finalized mark-out samples currently in the rolling
    /// toxicity window (observability for tests/orchestrator).
    #[must_use]
    pub fn toxicity_markout_samples(&self) -> usize {
        self.tox_markouts.len()
    }

    /// Last funding rate (1e-9 fixed), if any funding event was seen.
    #[must_use]
    pub const fn last_funding_rate_e9(&self) -> Option<i64> {
        self.last_funding_rate_e9
    }

    /// Last mark price (raw), if any RefPrice event was seen.
    #[must_use]
    pub const fn last_mark_raw(&self) -> Option<i64> {
        self.last_mark_raw
    }

    /// Last index price (raw), if any RefPrice event was seen.
    #[must_use]
    pub const fn last_index_raw(&self) -> Option<i64> {
        self.last_index_raw
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn feature_vector_order_matches_names() {
        let row = FeatureRow {
            ofi_10: 1.0,
            ofi_50: 2.0,
            ofi_250: 3.0,
            ofi_1000: 4.0,
            imbalance_l1: 5.0,
            cvd: 6.0,
            trade_rate: 7.0,
            spread_ticks: 8.0,
            ..FeatureRow::default()
        };
        let v = row.feature_vector();
        for (i, name) in FEATURE_NAMES.iter().enumerate() {
            assert_eq!(v[i], (i + 1) as f64, "feature {name} out of order");
        }
    }

    #[test]
    fn label_rows_uses_first_row_at_least_h_later() {
        let rows: Vec<FeatureRow> = [0, 10, 20, 100]
            .iter()
            .map(|&ms| FeatureRow {
                ts_ms: ms,
                mid: 100.0 + ms as f64,
                ..FeatureRow::default()
            })
            .collect();
        // horizon 20: row@0 labels from row@20, row@10 labels from row@100,
        // row@20 labels from row@100, row@100 has no future → excluded.
        let labeled = label_rows(&rows, 20);
        assert_eq!(labeled.len(), 3);
        assert_eq!(labeled[0].label, (120.0 - 100.0) / 100.0);
        assert_eq!(labeled[1].label, (200.0 - 110.0) / 110.0);
        assert_eq!(labeled[2].label, (200.0 - 120.0) / 120.0);
    }
}
