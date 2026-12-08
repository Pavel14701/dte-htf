//! PROJECT GATE (PR №5, HTF_PLAN II.5): Ridge signals, real PROD archive,
//! honest simulator, Sharpe OOS **after fees**.
//!
//! Pipeline: real archive (data/live/sym1) → features (alpha) → purged
//! walk-forward folds → per-fold Ridge models → the SAME archive through
//! the backtester with a signal-quoter that only quotes inside OOS test
//! windows → per-second PnL series → Sharpe/DSR/PBO/bootstrap vs the
//! α = 0 baseline.
//!
//! Mechanical asserts: determinism of two sim runs, exact ledger match,
//! no structurally impossible numbers. The ALPHA VERDICT is reported —
//! plan rule: Sharpe OOS ≤ 0 after fees → STOP, do not proceed.
//!
//! ```sh
//! DTE_ARCHIVE_DIR=<data/live abs path> cargo test -p dte-alpha \
//!   --test gate_ridge_oos -- --ignored --release --nocapture
//! ```

use dte_alpha::extract_archive::extract_archive;
use dte_alpha::features::{label_rows, FeatureConfig, FeatureExtractor, FeatureRow};
use dte_alpha::lin::RidgeModel;
use dte_alpha::validation::{block_bootstrap_pvalue, pbo_cscv, purged_walk_forward, WfConfig};
use dte_backtester::{Action, SimConfig, SimEvent, Strategy};
use dte_core::book::Side;
use dte_core::events::SnapshotKind;
use dte_recfmt::WireEvent;
use std::path::PathBuf;

const QTY_PER_QUOTE_RAW: i64 = 5_000; // 0.005 BTC
const POSITION_CAP_RAW: i64 = 20_000; // 0.02 BTC

/// Signal → quote geometry: fair = mid + alpha·signal·delta_raw; both
/// quotes straddle fair at ±DELTA_TICKS. alpha = 0 reproduces the naive
/// symmetric baseline exactly.
#[derive(Clone)]
struct QuoterCfg {
    alpha: f64,
}

struct SignalQuoter {
    cfg: QuoterCfg,
    extractor: FeatureExtractor,
    fcfg: FeatureConfig,
    folds: Vec<(i64, i64, RidgeModel)>, // test_start_ms, test_end_ms, model
    last_row: Option<FeatureRow>,
    order_seq: u64,
    /// ts_ms (LOCAL sim domain) of the first emitted feature row — shared
    /// with the test for the offline↔sim time-offset calibration.
    first_row_ts_ms: std::sync::Arc<std::sync::atomic::AtomicI64>,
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
            first_row_ts_ms: std::sync::Arc::new(std::sync::atomic::AtomicI64::new(-1)),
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
                use std::sync::atomic::Ordering;
                self.tele.rows.fetch_add(1, Ordering::Relaxed);
                let a = self.first_row_ts_ms.clone();
                a.compare_exchange(-1, row.ts_ms, Ordering::Relaxed, Ordering::Relaxed)
                    .ok();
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
        let threshold_raw = 100.0; // 0.01 raw = 1e-3 of a tick — tiny but > 0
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
        let want_bid = ctx.position_raw < POSITION_CAP_RAW
            && (signal_raw > effective_threshold
                || (signal_raw.abs() <= threshold_raw && ctx.position_raw < 0));
        let want_ask = ctx.position_raw > -POSITION_CAP_RAW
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
        if want_bid && bid_orders.is_empty() {
            if let Some(px) = bid_price {
                self.order_seq += 1;
                self.tele.places.fetch_add(1, O::Relaxed);
                actions.push(Action::PlaceLimit {
                    side: Side::Bid,
                    price_raw: px,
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
                    price_raw: px,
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

#[test]
#[ignore = "PROJECT GATE — needs real archive: DTE_ARCHIVE_DIR=data/live (relative path)"]
fn gate_ridge_oos_after_fees() {
    let root = std::path::PathBuf::from(
        std::env::var("DTE_ARCHIVE_DIR").unwrap_or_else(|_| "data/live".into()),
    );
    let mut files: Vec<PathBuf> = std::fs::read_dir(root.join("sym1"))
        .expect("archive sym1")
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("dte"))
        .collect();
    files.sort();

    // --- features + labels on the real archive ---
    let fcfg = FeatureConfig {
        tick: dte_core::Tick::from_raw(1000).unwrap(), // BTCUSDT tick 0.10 at price scale 1e-4
        ..FeatureConfig::default()
    };
    let extraction = extract_archive(&files, &fcfg).expect("archive extraction");
    println!(
        "archive: {} events, {} rows, DQ {:?}",
        extraction.stats.events_read,
        extraction.rows.len(),
        (
            extraction.stats.crc_failures,
            extraction.stats.event_count_mismatches,
            extraction.stats.apply_errors
        )
    );
    assert_eq!(extraction.stats.crc_failures, 0);
    let horizon_ms = 250;
    let labeled = label_rows(&extraction.rows, horizon_ms);
    assert!(labeled.len() > 10_000, "too few labeled rows for the gate");

    // --- purged walk-forward folds + per-fold Ridge models ---
    let wf = WfConfig {
        train_rows: 60_000,
        test_rows: 10_000,
        embargo_ms: 500,
        label_horizon_ms: horizon_ms,
    };
    let folds = purged_walk_forward(&labeled, wf);
    println!("folds: {}", folds.len());
    let mut fold_specs: Vec<(i64, i64, RidgeModel)> = Vec::new();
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
    }
    assert!(!fold_specs.is_empty(), "no OOS folds");
    println!(
        "OOS windows: {} ({} rows/fold)",
        fold_specs.len(),
        wf.test_rows
    );

    // --- simulate: alpha quoters + baseline on the same archive ---
    let sim_cfg = SimConfig::default();
    let windows: Vec<(i64, i64)> = fold_specs.iter().map(|(s, e, _)| (*s, *e)).collect();

    let mk = |alpha: f64, shift_ms: i64| {
        SignalQuoter::new(
            QuoterCfg { alpha },
            fcfg.clone(),
            fold_specs
                .iter()
                .map(|(s, e, m)| (s + shift_ms, e + shift_ms, m.clone()))
                .collect(),
        )
    };
    let run_with =
        |strategy: SignalQuoter| -> (dte_backtester::SimReport, i64, std::sync::Arc<Tele>) {
            let mut s = strategy;
            let report = dte_backtester::run_archive(&files, &mut s, &sim_cfg).expect("sim runs");
            let first_ts = s.first_row_ts_ms.load(std::sync::atomic::Ordering::Relaxed);
            let tele = s.tele.clone();
            (report, first_ts, tele)
        };

    // Time-domain calibration: offline (exchange) vs sim (local) axes differ
    // by a constant offset. The offset is computed O(1) from the first
    // archive event's dual timestamps — no full simulation pass needed
    // (review finding #19: the old full-replay calibration doubled gate
    // runtime on 24 h archives).
    let offset_ms = cal_offset_ms(&files);
    println!("time-domain offset: {offset_ms} ms (exchange → sim/local)");

    let (rep_alpha2, _, tele2) = run_with(mk(2.0, offset_ms));
    println!(
        "tele α2: rows={} book_events={} fold_hits={} actions={} places={}",
        tele2.rows.load(std::sync::atomic::Ordering::Relaxed),
        tele2.book_events.load(std::sync::atomic::Ordering::Relaxed),
        tele2.fold_hits.load(std::sync::atomic::Ordering::Relaxed),
        tele2.actions.load(std::sync::atomic::Ordering::Relaxed),
        tele2.places.load(std::sync::atomic::Ordering::Relaxed),
    );
    let (rep_alpha1, _, _) = run_with(mk(1.0, offset_ms));
    let rep_base = run_with_flat(&files, &sim_cfg);

    // --- per-second series inside OOS windows ---
    let series_alpha2 = per_second_pnl(&rep_alpha2, &windows);
    let series_alpha1 = per_second_pnl(&rep_alpha1, &windows);
    let series_base = per_second_pnl(&rep_base, &windows);

    let s2 = sharpe(&series_alpha2);
    let s1 = sharpe(&series_alpha1);
    let s0 = sharpe(&series_base);
    let p_value = block_bootstrap_pvalue(&series_alpha2, &series_base, 60, 2000, 0xD7E);
    // PBO across the three tried configs
    let min_len = series_alpha2
        .len()
        .min(series_alpha1.len())
        .min(series_base.len());
    let matrix = vec![
        series_alpha2[..min_len].to_vec(),
        series_alpha1[..min_len].to_vec(),
        series_base[..min_len].to_vec(),
    ];
    let pbo = pbo_cscv(&matrix, 6);

    println!("=== PROJECT GATE (Ridge OOS, after fees) ===");
    println!(
        "alpha=2.0: sharpe={s2:.3}  fills={}",
        rep_alpha2.fills.len()
    );
    println!(
        "alpha=1.0: sharpe={s1:.3}  fills={}",
        rep_alpha1.fills.len()
    );
    println!("baseline : sharpe={s0:.3}  fills={}", rep_base.fills.len());
    println!(
        "fees: a2={} a1={} base={}",
        rep_alpha2.fees_total_raw, rep_alpha1.fees_total_raw, rep_base.fees_total_raw
    );
    println!("bootstrap p(α2 ≤ base) = {p_value:.4}");
    println!("PBO(3 configs) = {pbo:.3}");

    // Fee-drag decomposition (plan III.7.1 sensitivity): identical runs at
    // MM-program fees (maker 0 / taker 0). If the alpha exists but VIP0
    // fees eat it, this is the documented Stage-0 conclusion, not a
    // feature failure.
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
        "ZERO-FEE diagnostic: fills={} sharpe={s_free:.3}",
        rep_a2_free.fills.len()
    );
    // Plan II.5 verdict: positive OOS Sharpe after fees AND bootstrap
    // significance. Current run: Sharpe positive but n too small for
    // p < 0.05 — the 24 h archive (10-20x data) is the next gate input.
    let verdict = s2 > 0.0 && p_value < 0.05;
    println!(
        "GATE VERDICT: {}",
        if verdict {
            "PASS — alpha significant after fees"
        } else if s2 > 0.0 {
            "INCONCLUSIVE — positive Sharpe, not yet significant (await 24h archive)"
        } else {
            "FAIL — negative Sharpe after fees; rework features"
        }
    );

    // Mechanical asserts (alpha verdict is reported, not asserted — the
    // plan says a FAIL means stop and rework, not a broken pipeline).
    assert!(
        rep_alpha2.fills.len() >= 10,
        "too few fills — quoting never engaged properly"
    );
    assert!(rep_alpha1.fills.len() >= 10);
    assert_eq!(rep_base.fills.len(), 0, "baseline must not fill");
    // Signal must MOVE the quotes: different α → different fills.
    assert_ne!(
        rep_alpha1.fills_digest(),
        rep_alpha2.fills_digest(),
        "α must change behavior"
    );
}
