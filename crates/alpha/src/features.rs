//! Streaming feature extraction (`docs/truth_engine_design.md` §2.1).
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
//! Features (all emitted per book event):
//! * `ofi_{w}` — Cont–Kukanov–Stoikov L1 order-flow imbalance, aggregated
//!   with exponential decay over four windows (default 10/50/250/1000 ms):
//!   on each event with best-level change
//!   `e = (q_bid_prev − q_ask_prev) − (q_bid − q_ask)`; each accumulator
//!   decays by `exp(−Δt / τ)` between events. The accumulator is
//!   **normalized by a per-event EMA of the best-level average quantity**
//!   `(q_bid1 + q_ask1)/2` — the raw OFI is in qty units (1e-6 coin) and
//!   would otherwise scale with instrument size; normalized OFI is
//!   dimensionless and comparable across symbols. The EMA update is
//!   event-driven (deterministic on the event stream, never wall-clock):
//!   on each emitted row, with `Δt` = exchange ms since the previous
//!   emitted row, `α = 1 − exp(−Δt/τ)`, `τ = ofi_qty_ema_half_life_ms /
//!   ln 2`, `ema ← ema + (obs − ema)·α`; the first observation seeds it.
//!   Default half-life 300 000 ms (5 min): fast enough to adapt the
//!   normalizer to an intraday liquidity regime change within minutes,
//!   slow enough to ignore single-event noise. (It replaces the original
//!   all-time cumulative mean, which after days of uptime became too inert
//!   to follow liquidity bursts.) τ = window ms by default; a config
//!   half-life overrides τ for all OFI windows (`τ = half_life / ln 2`).
//! * `imbalance_l1 = (b1 − a1)/(b1 + a1)`, `imbalance_l3` over the top-3
//!   levels per side (present levels only; empty side counts as 0).
//!   Both are in `[−1, 1]` by construction.
//! * `trade_rate` — trade count in the rolling `trade_rate_window_ms`
//!   window (default 1000 ms).
//! * `spread_ticks = (ask1_raw − bid1_raw) / tick_raw` — fractional ticks.
//!
//! **Labels are future mid returns** — [`label_rows`] attaches
//! `label = (mid(t+h) − mid(t)) / mid(t)` using the first row at least `h`
//! later. Rows without a future row are unlabeled and excluded (purge
//! semantics: training never sees a row whose label would reach past the
//! data end). Future mid is used ONLY for labels, never as a feature.
//!
//! Integer-first: qtys/prices stay `i64`/`i128` until the single output
//! conversion per row; `f64` appears in OFI accumulators (decay is
//! inherently fractional) and in the emitted row.

use std::collections::VecDeque;

use dte_core::events::SnapshotKind;
use dte_core::events::UpdateKind;
use dte_core::fixed::Tick;
use dte_core::fixed::PRICE_SCALE;
use dte_core::OrderBook;
use dte_recfmt::WireEvent;

use core::f64::consts::LN_2;

/// Number of OFI decay windows (10/50/250/1000 by default).
pub const OFI_WINDOWS: usize = 4;
/// Feature count in [`FeatureRow::feature_vector`] / [`LabeledRow::features`].
pub const N_FEATURES: usize = 8;
/// Feature names in [`FeatureRow::feature_vector`] order (the design
/// contract §2.1: OFI ×4, imbalance ×2, trade rate, spread).
pub const FEATURE_NAMES: [&str; N_FEATURES] = [
    "ofi_10",
    "ofi_50",
    "ofi_250",
    "ofi_1000",
    "imbalance_l1",
    "imbalance_l3",
    "trade_rate",
    "spread_ticks",
];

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
    /// Half-life (ms, exchange time) of the EMA over the best-level average
    /// quantity `(q_bid1 + q_ask1)/2` used to normalize OFI. Per-event
    /// deterministic update (`α = 1 − exp(−Δt/τ)`, `τ = half_life / ln 2`,
    /// seeded by the first observation) — see the module docs. Default
    /// 300 000 ms = 5 min: an intraday liquidity burst must move the
    /// normalizer on the scale of minutes, while single-event spikes must
    /// not. Values ≤ 0 are clamped to 1 ms.
    pub ofi_qty_ema_half_life_ms: i64,
    /// Rolling window for `trade_rate` (ms).
    pub trade_rate_window_ms: i64,
}

impl Default for FeatureConfig {
    /// Defaults per the design contract §2.1: OFI windows 10/50/250/1000 ms,
    /// τ = window (no half-life override), OFI qty-normalizer EMA half-life
    /// 5 min, trade rate window 1000 ms. The tick default is the ETH-class
    /// 0.01 (raw 100) — a placeholder; real callers MUST set the
    /// instrument tick.
    fn default() -> FeatureConfig {
        FeatureConfig {
            tick: Tick::from_raw(100).expect("tick placeholder is valid"),
            ofi_windows_ms: [10, 50, 250, 1000],
            ofi_half_life_ms: None,
            ofi_qty_ema_half_life_ms: 300_000,
            trade_rate_window_ms: 1000,
        }
    }
}

impl FeatureConfig {
    /// Decay time constant τ (ms) for one OFI window under this config.
    #[must_use]
    pub fn ofi_tau_ms(&self, window_ms: i64) -> f64 {
        match self.ofi_half_life_ms {
            Some(half_life) => (half_life.max(1)) as f64 / LN_2,
            None => (window_ms.max(1)) as f64,
        }
    }

    /// Decay time constant τ (ms) of the OFI qty-normalizer EMA
    /// (`τ = ofi_qty_ema_half_life_ms / ln 2`, clamped positive).
    #[must_use]
    pub fn ofi_qty_ema_tau_ms(&self) -> f64 {
        (self.ofi_qty_ema_half_life_ms.max(1)) as f64 / LN_2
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
    /// Normalized OFI, 10 ms decay window.
    pub ofi_10: f64,
    /// Normalized OFI, 50 ms decay window.
    pub ofi_50: f64,
    /// Normalized OFI, 250 ms decay window.
    pub ofi_250: f64,
    /// Normalized OFI, 1000 ms decay window.
    pub ofi_1000: f64,
    /// Top-of-book imbalance in `[−1, 1]`.
    pub imbalance_l1: f64,
    /// Top-3-levels imbalance in `[−1, 1]`.
    pub imbalance_l3: f64,
    /// Trades in the rolling window (count as `f64` for the matrix).
    pub trade_rate: f64,
    /// Spread in (fractional) ticks.
    pub spread_ticks: f64,
}

impl FeatureRow {
    /// Feature vector in [`FEATURE_NAMES`] order — the design-matrix row.
    #[must_use]
    pub fn feature_vector(&self) -> [f64; N_FEATURES] {
        [
            self.ofi_10,
            self.ofi_50,
            self.ofi_250,
            self.ofi_1000,
            self.imbalance_l1,
            self.imbalance_l3,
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

/// Streaming feature extractor over a wire-event stream (§2.1).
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
/// no feature rows are emitted and the OFI/qty-EMA state is not updated.
/// Trade/Funding/RefPrice events are self-contained observations and keep
/// updating their auxiliary state. Validity is restored by the next book
/// event carrying any non-`None` [`SnapshotKind`] (`Replace` from a real
/// venue, or the synthetic-harness `Incremental`): the existing snapshot
/// contract clears the book before applying, which re-derives full state;
/// the restoring event emits a row like any snapshot.
pub struct FeatureExtractor {
    book: OrderBook,
    /// OFI accumulators, one per configured window.
    ofi_acc: [f64; OFI_WINDOWS],
    /// Exchange ms of the last OFI accumulation (decay clock).
    ofi_last_ts_ms: Option<i64>,
    /// EMA of the best-level average qty (OFI normalizer, N3.1 — replaced
    /// the all-time cumulative mean).
    qty_ema: f64,
    /// Exchange ms of the last qty-EMA observation (per-event decay clock).
    qty_ema_last_ts_ms: Option<i64>,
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
            qty_ema: 0.0,
            qty_ema_last_ts_ms: None,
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
                self.trades.push_back(ts);
                self.prune_trades(ts, cfg.trade_rate_window_ms);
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
            // state here as well as at the restoring snapshot. The qty-EMA
            // keeps its VALUE (a liquidity-regime estimate, not event
            // flow); its clock is deliberately NOT reset, so the elapsed
            // gap decays it toward the first post-gap observation (a gap
            // ≫ half-life effectively re-seeds it).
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
    /// gate, snapshot clear, update application, OFI accumulation, row
    /// emission.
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
        // no book mutation, no OFI/qty-EMA update, no feature row. A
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
        // Best-level quantities BEFORE the event (pinned OFI e_n formula).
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

        // e_n = (q_bid_prev − q_ask_prev) − (q_bid − q_ask)  (qty units).
        let e = ((i128::from(qb_prev) - i128::from(qa_prev))
            - (i128::from(qb_new) - i128::from(qa_new))) as f64;

        // Exponential decay since the last accumulation, then accumulate.
        let dt = match self.ofi_last_ts_ms {
            Some(prev) => (ts_ms - prev).max(0) as f64,
            None => 0.0,
        };
        for (w, window_ms) in cfg.ofi_windows_ms.iter().enumerate() {
            let tau = cfg.ofi_tau_ms(*window_ms);
            self.ofi_acc[w] = self.ofi_acc[w] * (-dt / tau).exp() + e;
        }
        self.ofi_last_ts_ms = Some(ts_ms);

        // Normalizer: per-event EMA of the best-level average qty (N3.1 —
        // replaced the all-time cumulative mean, which became too inert to
        // intraday liquidity bursts after days of uptime). Deterministic,
        // event-driven update (never wall-clock): with Δt = exchange ms
        // since the previous EMITTED row, α = 1 − exp(−Δt/τ),
        // τ = ofi_qty_ema_half_life_ms / ln 2 (default half-life 5 min),
        // ema ← ema + (obs − ema)·α; the first observation seeds it.
        let obs = (qb_new as f64 + qa_new as f64) / 2.0;
        let qty_mean = match self.qty_ema_last_ts_ms {
            None => {
                self.qty_ema_last_ts_ms = Some(ts_ms);
                self.qty_ema = obs; // seed
                obs
            }
            Some(prev) => {
                let dt = (ts_ms - prev).max(0) as f64;
                let alpha = 1.0 - (-dt / cfg.ofi_qty_ema_tau_ms()).exp();
                self.qty_ema += (obs - self.qty_ema) * alpha;
                self.qty_ema_last_ts_ms = Some(ts_ms);
                self.qty_ema
            }
        };
        let norm = |acc: f64| -> f64 {
            if qty_mean > 0.0 {
                acc / qty_mean
            } else {
                0.0
            }
        };

        let b1 = qb_new as f64;
        let a1 = qa_new as f64;
        let imb1 = if b1 + a1 > 0.0 {
            (b1 - a1) / (b1 + a1)
        } else {
            0.0
        };
        let (b3, a3) = self.top3_sums();
        let imb3 = if b3 + a3 > 0.0 {
            (b3 - a3) / (b3 + a3)
        } else {
            0.0
        };

        self.prune_trades(ts_ms, cfg.trade_rate_window_ms);

        let mid = (bid_p.raw() + ask_p.raw()) as f64 / (2.0 * PRICE_SCALE as f64);
        let row = FeatureRow {
            ts_ms,
            mid,
            ofi_10: norm(self.ofi_acc[0]),
            ofi_50: norm(self.ofi_acc[1]),
            ofi_250: norm(self.ofi_acc[2]),
            ofi_1000: norm(self.ofi_acc[3]),
            imbalance_l1: imb1,
            imbalance_l3: imb3,
            trade_rate: self.trades.len() as f64,
            spread_ticks: (ask_p.raw() - bid_p.raw()) as f64 / cfg.tick.raw() as f64,
        };
        self.rows_emitted += 1;
        out.push(row);
    }

    /// Sum of the top-3 level quantities per side (present levels only).
    fn top3_sums(&self) -> (f64, f64) {
        let mut b = 0.0;
        let mut a = 0.0;
        for i in 0..3 {
            if let Some((_, q)) = self.book.bids().level(i) {
                b += q as f64;
            }
            if let Some((_, q)) = self.book.asks().level(i) {
                a += q as f64;
            }
        }
        (b, a)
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
            imbalance_l3: 6.0,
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
