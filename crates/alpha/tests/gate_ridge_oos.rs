//! PROJECT GATE (PR №5, HTF_PLAN II.5): Ridge signals, real PROD archive,
//! honest simulator, Sharpe OOS **after fees**.
//!
//! Pipeline per symbol (wire contract D4: one stream = one symbol):
//! real archive (data/live/sym1..3) → features (alpha) → purged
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
//! DTE_ARCHIVE_DIR=<data/live abs path> cargo test -p dte-alpha \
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

use dte_alpha::extract_archive::extract_archive;
use dte_alpha::features::{label_rows, FeatureConfig, FeatureExtractor, FeatureRow};
use dte_alpha::lin::RidgeModel;
use dte_alpha::validation::{block_bootstrap_pvalue, pbo_cscv, purged_walk_forward, WfConfig};
use dte_backtester::{Action, SimConfig, SimEvent, Strategy};
use dte_core::book::Side;
use dte_core::events::SnapshotKind;
use dte_recfmt::WireEvent;
use std::path::PathBuf;

const QTY_PER_QUOTE_RAW: i64 = 5_000; // 0.005 coin (qty scale 1e-6)
const POSITION_CAP_RAW: i64 = 20_000; // 0.02 coin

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
#[derive(Clone)]
struct QuoterCfg {
    alpha: f64,
    threshold_raw: f64,
    position_cap_raw: i64,
    quote_offset_ticks: f64,
}

impl QuoterCfg {
    /// Production config: trigger scale 100 raw, cap 0.02 coin, join the
    /// touch (offset 0) — bit-identical to the pre-sweep harness behavior.
    fn prod(alpha: f64) -> Self {
        Self {
            alpha,
            threshold_raw: 100.0,
            position_cap_raw: POSITION_CAP_RAW,
            quote_offset_ticks: 0.0,
        }
    }
}

struct SignalQuoter {
    cfg: QuoterCfg,
    extractor: FeatureExtractor,
    fcfg: FeatureConfig,
    folds: Vec<(i64, i64, RidgeModel)>, // test_start_ms, test_end_ms, model
    last_row: Option<FeatureRow>,
    order_seq: u64,
    /// Telemetry for the gate harness: pipeline stage counters.
    pub tele: std::sync::Arc<Tele>,
}

#[derive(Default)]
pub struct Tele {
    pub rows: std::sync::atomic::AtomicI64,
    pub fold_hits: std::sync::atomic::AtomicI64,
    pub book_events: std::sync::atomic::AtomicI64,
    pub actions: std::sync::atomic::AtomicI64,
    pub places: std::sync::atomic::AtomicI64,
}

impl SignalQuoter {
    fn new(cfg: QuoterCfg, fcfg: FeatureConfig, folds: Vec<(i64, i64, RidgeModel)>) -> Self {
        Self {
            cfg,
            extractor: FeatureExtractor::new(),
            fcfg,
            folds,
            last_row: None,
            order_seq: 0,
            tele: std::sync::Arc::new(Tele::default()),
        }
    }

    fn fold_model(&self, ts_ms: i64) -> Option<&RidgeModel> {
        self.folds
            .iter()
            .find(|(s, e, _)| ts_ms >= *s && ts_ms < *e)
            .map(|(_, _, m)| m)
    }

    fn sim_to_wire(ev: &SimEvent) -> Option<WireEvent> {
        Some(match ev {
            SimEvent::Book {
                ts_local_ns,
                seq,
                snapshot,
                updates,
            } => WireEvent::Book(dte_core::events::BookDelta {
                ts: dte_core::events::Ts {
                    exchange_ms: ts_local_ns / 1_000_000,
                    push_ms: ts_local_ns / 1_000_000,
                    local_ns: *ts_local_ns,
                },
                seq: *seq,
                cross_seq: 0,
                snapshot: match snapshot {
                    SnapshotKind::None => dte_core::events::SnapshotKind::None,
                    SnapshotKind::Incremental => dte_core::events::SnapshotKind::Incremental,
                    SnapshotKind::Replace => dte_core::events::SnapshotKind::Replace,
                },
                updates: {
                    let mut v = dte_core::events::FixedVec::new();
                    for u in updates {
                        // may exceed 16 → the extractor's book still applies
                        // them one by one; overflow of the inline window is
                        // fine here because we hand it the events directly
                        let _ = v.push(*u);
                    }
                    v
                },
            }),
            SimEvent::Trade {
                ts_local_ns,
                price,
                qty,
                aggressor,
                ..
            } => WireEvent::Trade(dte_core::events::Trade {
                ts: dte_core::events::Ts {
                    exchange_ms: ts_local_ns / 1_000_000,
                    push_ms: ts_local_ns / 1_000_000,
                    local_ns: *ts_local_ns,
                },
                trade_id: 0,
                price: *price,
                qty: *qty,
                aggressor: *aggressor,
            }),
            _ => return None,
        })
    }
}

impl Strategy for SignalQuoter {
    fn on_event(&mut self, ctx: &dte_backtester::EventCtx<'_>) -> Vec<Action> {
        // Feed the feature extractor the same bytes the offline extraction
        // saw (train-serve parity by construction).
        if let Some(ev) = Self::sim_to_wire(ctx.event) {
            for row in self.extractor.on_event(&ev, &self.fcfg) {
                self.last_row = Some(row);
                self.tele
                    .rows
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        if !matches!(ctx.event, SimEvent::Book { .. }) {
            return vec![]; // requote on book cadence only
        }
        use std::sync::atomic::Ordering as O;
        if matches!(ctx.event, SimEvent::Book { .. }) {
            self.tele.book_events.fetch_add(1, O::Relaxed);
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
        let signal = model.predict(&x); // fraction of mid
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
        if want_bid && bid_orders.is_empty() {
            if let Some(px) = bid_price {
                self.order_seq += 1;
                self.tele.places.fetch_add(1, O::Relaxed);
                actions.push(Action::PlaceLimit {
                    side: Side::Bid,
                    price_raw: px - offset_raw,
                    qty_raw: QTY_PER_QUOTE_RAW,
                    post_only: true,
                });
            }
        }
        if want_ask && ask_orders.is_empty() {
            if let Some(px) = ask_price {
                self.order_seq += 1;
                self.tele.places.fetch_add(1, O::Relaxed);
                actions.push(Action::PlaceLimit {
                    side: Side::Ask,
                    price_raw: px + offset_raw,
                    qty_raw: QTY_PER_QUOTE_RAW,
                    post_only: true,
                });
            }
        }
        actions
    }
}

/// No-op strategy: identical archive, zero quoting (determinism + archive
/// sanity reference).
struct Flat;
impl Strategy for Flat {
    fn on_event(&mut self, _ctx: &dte_backtester::EventCtx<'_>) -> Vec<Action> {
        vec![]
    }
}

/// Per-second PnL series from the simulator's equity curve
/// (mark-to-mid, sampled per `return_interval_ms`), restricted to the OOS
/// quoting windows; the gate's Sharpe/DSR/PBO/bootstrap consume this shape.
/// Equity is kept in the x2-mid raw domain — halved here (scale-free for
/// Sharpe).
fn per_second_pnl(report: &dte_backtester::SimReport, windows: &[(i64, i64)]) -> Vec<f64> {
    let mut out = Vec::new();
    for (s_ms, e_ms) in windows {
        let s_ns = s_ms * 1_000_000;
        let e_ns = e_ms * 1_000_000;
        let samples: Vec<i128> = report
            .equity_curve
            .iter()
            .filter(|(ns, _)| *ns >= s_ns && *ns < e_ns)
            .map(|(_, eq)| *eq)
            .collect();
        for pair in samples.windows(2) {
            out.push((pair[1] - pair[0]) as f64 / 2.0);
        }
    }
    out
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
/// 25 IRLS sweeps, tol 1e-9)`) — plus the labeled-row count and the raw
/// event count. `t0` is the sweep clock for the progress line.
fn extract_and_fit(
    files: &[PathBuf],
    tick_raw: i64,
    horizon_ms: i64,
    wf: WfConfig,
    t0: std::time::Instant,
) -> (FoldSpecs, FoldSpecs, usize, u64) {
    // (Ridge — committed control path, Huber — Stage G, labeled rows, events)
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
    let labeled = label_rows(&extraction.rows, horizon_ms);
    assert!(labeled.len() > 10_000, "too few labeled rows for the gate");
    let n_labeled = labeled.len();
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
    (fold_specs, huber_specs, n_labeled, events_read)
}

#[test]
#[ignore = "PROJECT GATE — needs real archive: DTE_ARCHIVE_DIR=<data/live abs path>"]
fn gate_ridge_oos_after_fees() {
    let t0 = std::time::Instant::now();
    let root = std::path::PathBuf::from(
        std::env::var("DTE_ARCHIVE_DIR").unwrap_or_else(|_| "data/live".into()),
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
        let (fold_specs, _huber_specs, n_labeled, events) =
            extract_and_fit(&files, tick_raw, horizon_ms, wf, t0);
        total_events += events;
        total_labeled += n_labeled;
        total_folds += fold_specs.len();
        let windows: Vec<(i64, i64)> = fold_specs.iter().map(|(s, e, _)| (*s, *e)).collect();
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
            "  tele α2: rows={} book_events={} fold_hits={} actions={} places={}",
            tele2.rows.load(std::sync::atomic::Ordering::Relaxed),
            tele2.book_events.load(std::sync::atomic::Ordering::Relaxed),
            tele2.fold_hits.load(std::sync::atomic::Ordering::Relaxed),
            tele2.actions.load(std::sync::atomic::Ordering::Relaxed),
            tele2.places.load(std::sync::atomic::Ordering::Relaxed),
        );
        let (rep_alpha1, _) = run_with(mk(1.0, offset_ms));
        let rep_base = run_with_flat(&files, &sim_cfg);
        assert_eq!(rep_base.fills.len(), 0, "baseline must not fill");

        // --- per-second series inside OOS windows ---
        let series_alpha2 = per_second_pnl(&rep_alpha2, &windows);
        let series_alpha1 = per_second_pnl(&rep_alpha1, &windows);
        let series_base = per_second_pnl(&rep_base, &windows);

        let s2 = sharpe(&series_alpha2);
        let s1 = sharpe(&series_alpha1);
        let s0 = sharpe(&series_base);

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
        let series_free = per_second_pnl(&rep_a2_free, &windows);
        let s_free = sharpe(&series_free);

        println!(
            "  a2: sharpe={s2:.3} fills={}; a1: sharpe={s1:.3} fills={}; base: sharpe={s0:.3} fills={}",
            rep_alpha2.fills.len(),
            rep_alpha1.fills.len(),
            rep_base.fills.len()
        );
        println!(
            "  fees: a2={} a1={}; ZERO-FEE a2 diagnostic: fills={} sharpe={s_free:.3}; t={:?}",
            rep_alpha2.fees_total_raw,
            rep_alpha1.fees_total_raw,
            rep_a2_free.fills.len(),
            t0.elapsed()
        );

        fills_a2 += rep_alpha2.fills.len();
        fills_a1 += rep_alpha1.fills.len();
        fees_a2 += rep_alpha2.fees_total_raw;
        fees_a1 += rep_alpha1.fees_total_raw;
        digest_pairs.push((rep_alpha1.fills_digest(), rep_alpha2.fills_digest()));

        // Pool with per-symbol alignment (truncate to the shortest of the
        // compared series; the zero-fee diagnostic pool is truncated to
        // the same length for the pooled fee-drag number).
        let n = series_alpha2
            .len()
            .min(series_alpha1.len())
            .min(series_base.len())
            .min(series_free.len());
        pooled_a2.extend_from_slice(&series_alpha2[..n]);
        pooled_a1.extend_from_slice(&series_alpha1[..n]);
        pooled_base.extend_from_slice(&series_base[..n]);
        pooled_free.extend_from_slice(&series_free[..n]);
    }

    // --- pooled (3-symbol portfolio) statistics ---
    let s2 = sharpe(&pooled_a2);
    let s1 = sharpe(&pooled_a1);
    let s0 = sharpe(&pooled_base);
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
    println!("alpha=2.0: sharpe={s2:.3}  fills={fills_a2}  fees={fees_a2}");
    println!("alpha=1.0: sharpe={s1:.3}  fills={fills_a1}  fees={fees_a1}");
    println!("baseline : sharpe={s0:.3}  fills=0");
    println!(
        "ZERO-FEE pooled diagnostic: sharpe={:.3}",
        sharpe(&pooled_free)
    );
    println!("bootstrap p(α2 ≤ base) = {p_value:.4}");
    println!("PBO(3 configs, noisy) = {pbo:.3}");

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
/// DTE_ARCHIVE_DIR=<data/live abs path> cargo test -p dte-alpha \
///   --test gate_ridge_oos gate_pbo_cscv_sweep -- --ignored --release --nocapture
/// ```
#[test]
#[ignore = "PBO/CSCV sweep — needs real archive: DTE_ARCHIVE_DIR=<data/live abs path>"]
fn gate_pbo_cscv_sweep() {
    let t0 = std::time::Instant::now();
    let root = std::path::PathBuf::from(
        std::env::var("DTE_ARCHIVE_DIR").unwrap_or_else(|_| "data/live".into()),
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
    let mut pooled_base: Vec<f64> = Vec::new();
    // Per-config fills per symbol ([cfg][sym]) and totals.
    let mut fills_sym: Vec<Vec<usize>> = vec![Vec::new(); n_cfgs];
    let mut fees = vec![0i128; n_cfgs];
    // Per-config fill digests per symbol — the "sweep moves behavior"
    // mechanical assert compares against the prod config per symbol.
    let mut digests: Vec<Vec<u64>> = vec![Vec::new(); n_cfgs];
    let (mut total_events, mut total_labeled, mut total_folds) = (0u64, 0usize, 0usize);

    for &(sym_dir, tick_raw) in SYMBOLS.iter() {
        println!("=== {sym_dir} ===");
        let files = sym_files(&root, sym_dir);
        let (fold_specs, _huber_specs, n_labeled, events) =
            extract_and_fit(&files, tick_raw, horizon_ms, wf, t0);
        total_events += events;
        total_labeled += n_labeled;
        total_folds += fold_specs.len();
        let windows: Vec<(i64, i64)> = fold_specs.iter().map(|(s, e, _)| (*s, *e)).collect();
        println!("  folds: {} ({} rows/fold)", fold_specs.len(), wf.test_rows);
        let offset_ms = cal_offset_ms(&files);

        // Baseline (α = 0) on the same archive.
        let rep_base = run_with_flat(&files, &sim_cfg);
        assert_eq!(rep_base.fills.len(), 0, "baseline must not fill");
        let series_base = per_second_pnl(&rep_base, &windows);
        drop(rep_base);

        // One simulator pass per config; series held for this symbol only.
        let mut sym_series: Vec<Vec<f64>> = Vec::with_capacity(n_cfgs);
        for (ci, &(name, alpha, threshold_raw, cap_raw, offset_ticks)) in
            SWEEP_CONFIGS.iter().enumerate()
        {
            let cfg = QuoterCfg {
                alpha,
                threshold_raw,
                position_cap_raw: cap_raw,
                quote_offset_ticks: offset_ticks,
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
            println!(
                "  swept {name}: fills={} t={:?}",
                report.fills.len(),
                t0.elapsed()
            );
            fills_sym[ci].push(report.fills.len());
            fees[ci] += report.fees_total_raw;
            digests[ci].push(report.fills_digest());
            sym_series.push(per_second_pnl(&report, &windows));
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
        pooled_base.extend_from_slice(&series_base[..n_sym]);
    }

    let pooled_len = pooled_base.len();
    assert!(pooled.iter().all(|s| s.len() == pooled_len));
    assert!(pooled_len > 1_000, "pooled per-second series too short");

    // --- per-config statistics on the pooled (portfolio) series ---
    println!("=== PBO/CSCV SWEEP (Ridge OOS, after fees, pooled symbols) ===");
    println!("archive: {total_events} events, {total_labeled} labeled rows, {total_folds} folds");
    println!(
        "{:<14} {:>5} {:>7} {:>7} {:>7} {:>6} {:>9} {:>8} {:>13} {:>7}",
        "config", "alpha", "thr", "eff_thr", "cap", "off", "sharpe", "fills", "fees_raw", "p"
    );
    println!(
        "{:<14} {:>5} {:>7} {:>7} {:>7} {:>6} {:>9} {:>8} {:>13} {:>7}",
        "baseline(a=0)",
        "-",
        "-",
        "-",
        "-",
        "-",
        format!("{:.2}", sharpe(&pooled_base)),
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
        let p = block_bootstrap_pvalue(series, &pooled_base, 60, 2000, 0xD7E);
        let eff = threshold_raw / alpha.max(0.25);
        let fills_total: usize = fills_sym[ci].iter().sum();
        println!(
            "{:<14} {:>5.1} {:>7.1} {:>7.1} {:>7} {:>6.1} {:>9.2} {:>8} {:>13} {:>7.4}",
            name, alpha, threshold_raw, eff, cap_raw, offset_ticks, s, fills_total, fees[ci], p
        );
        let sym_fills: Vec<String> = fills_sym[ci].iter().map(|f| f.to_string()).collect();
        println!("{:<14} fills/sym: {}", name, sym_fills.join("/"));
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

    let verdict = if pbo9 < 0.3 {
        "PBO VERDICT: PASS — edge survives multiple-testing correction (PBO < 0.3)"
    } else {
        "PBO VERDICT: FAIL — PBO ≥ 0.3: config selection is not distinguishable from overfitting"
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
/// fill counts, and worst FIFO-matched round-trip losses (raw quote units).
struct SymRow {
    sym: String,
    ridge: Vec<f64>,
    huber: Vec<f64>,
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
/// equal, fills > 10 per model — plus the CONTROL CHECK pinning the Ridge
/// α2 pooled Sharpe/fills to the committed values (11.145 / 285), proving
/// the Stage-G harness changes left the Ridge path bit-identical.
///
/// ```sh
/// DTE_ARCHIVE_DIR="C:/Users/Pashtet/Desktop/dte-htf/data/live" \
///   cargo test --release -j 2 --test gate_ridge_oos -- --ignored gate_huber_vs_ridge
/// ```
/// (run from `crates/alpha`).
#[test]
#[ignore = "Huber-vs-Ridge DD gate — needs real archive: DTE_ARCHIVE_DIR=<data/live abs path>"]
fn gate_huber_vs_ridge() {
    let t0 = std::time::Instant::now();
    let root = std::path::PathBuf::from(
        std::env::var("DTE_ARCHIVE_DIR").unwrap_or_else(|_| "data/live".into()),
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
    let (mut fills_ridge, mut fills_huber) = (0usize, 0usize);
    // Per-symbol table rows ([`SymRow`]; series already truncated to this
    // symbol's shortest compared length).
    let mut sym_rows: Vec<SymRow> = Vec::new();

    for (sym_dir, tick_raw) in SYMBOLS {
        println!("=== {sym_dir} ===");
        let files = sym_files(&root, sym_dir);
        let (ridge_specs, huber_specs, _n_labeled, _events) =
            extract_and_fit(&files, tick_raw, horizon_ms, wf, t0);
        let windows_r: Vec<(i64, i64)> = ridge_specs.iter().map(|(s, e, _)| (*s, *e)).collect();
        let windows_h: Vec<(i64, i64)> = huber_specs.iter().map(|(s, e, _)| (*s, *e)).collect();
        // Mechanical: both model sets must share the exact fold windows.
        assert_eq!(windows_r, windows_h, "ridge/huber fold windows diverged");
        let windows = windows_r;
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
        let run_with = |specs: &[(i64, i64, RidgeModel)]| -> dte_backtester::SimReport {
            let mut s = mk(specs);
            dte_backtester::run_archive(&files, &mut s, &sim_cfg).expect("sim runs")
        };

        let rep_ridge = run_with(&ridge_specs);
        println!(
            "  ridge α2: fills={}, fees={}, t={:?}",
            rep_ridge.fills.len(),
            rep_ridge.fees_total_raw,
            t0.elapsed()
        );
        let rep_huber = run_with(&huber_specs);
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

        // Per-symbol alignment: truncate to the shortest of the compared
        // series before pooling (control-gate convention).
        let n = series_ridge
            .len()
            .min(series_huber.len())
            .min(series_base.len());
        assert!(n > 0, "{sym_dir}: empty per-second series");

        // Worst realized round trip per model (this symbol's fills only —
        // one sim = one symbol lifecycle).
        let rt_ridge = fifo_worst_round_trip_loss(&rep_ridge.fills);
        let rt_huber = fifo_worst_round_trip_loss(&rep_huber.fills);

        pooled_ridge.extend_from_slice(&series_ridge[..n]);
        pooled_huber.extend_from_slice(&series_huber[..n]);
        pooled_base.extend_from_slice(&series_base[..n]);
        fills_ridge += rep_ridge.fills.len();
        fills_huber += rep_huber.fills.len();
        sym_rows.push(SymRow {
            sym: sym_dir.to_string(),
            ridge: series_ridge[..n].to_vec(),
            huber: series_huber[..n].to_vec(),
            fills_ridge: rep_ridge.fills.len(),
            fills_huber: rep_huber.fills.len(),
            rt_ridge,
            rt_huber,
        });
    }

    // --- pooled (3-symbol portfolio) statistics ---
    let s_ridge = sharpe(&pooled_ridge); // control-check pinned below
    let dd_ridge = max_drawdown(&pooled_ridge);
    let dd_huber = max_drawdown(&pooled_huber);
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
    let header = |title: &str| {
        println!("{title}");
        println!(
            "{:<15} {:>8} {:>12} {:>8} {:>12} {:>12} {:>14} {:>10} {:>7}",
            "model",
            "sharpe",
            "maxDD(USDT)",
            "PF",
            "VaR99(USDT)",
            "CVaR99(USDT)",
            "worstRT(raw)",
            "worstRT",
            "fills"
        );
    };
    let row = |name: &str, series: &[f64], fills: usize, worst_rt: f64| {
        let (v99, c99) = var_cvar99(series);
        println!(
            "{:<15} {:>8.3} {:>12.4} {:>8.2} {:>12.4} {:>12.4} {:>14.3e} {:>10.4} {:>7}",
            name,
            sharpe(series),
            max_drawdown(series) / RAW_QUOTE_PER_USDT,
            profit_factor(series),
            v99 / RAW_QUOTE_PER_USDT,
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
            r.fills_ridge,
            r.rt_ridge,
        );
        row(
            &format!("{} huber", r.sym),
            &r.huber,
            r.fills_huber,
            r.rt_huber,
        );
    }
    println!("=== HUBER vs RIDGE (α2 prod, after fees, POOLED 3 symbols) ===");
    header("--- pooled (portfolio, truncate-to-shortest pooling) ---");
    row(
        "ridge (control)",
        &pooled_ridge,
        fills_ridge,
        rt_ridge_pooled,
    );
    row(
        "huber (stage G)",
        &pooled_huber,
        fills_huber,
        rt_huber_pooled,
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
    // CONTROL CHECK: the Ridge α2 path must still reproduce the committed
    // gate numbers exactly (pooled Sharpe +11.145 at the 3-dp print
    // precision, 285 pooled fills) — proof the Stage-G harness changes left
    // the Ridge path bit-identical.
    assert_eq!(
        fills_ridge, 285,
        "control: committed Ridge α2 pooled fills changed"
    );
    assert!(
        (s_ridge - 11.145).abs() < 5e-4,
        "control: committed Ridge α2 pooled Sharpe 11.145, got {s_ridge}"
    );
}
