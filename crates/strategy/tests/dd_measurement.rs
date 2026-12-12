//! DD measurement — Max drawdown / Sharpe of the P(Fill)-aware modes ON
//! vs OFF, end-to-end over the FROZEN archive snapshot (`data/frozen_v07`,
//! symbol dir `sym1` = BTCUSDT, tick 0.10 — sym1 only, to bound runtime).
//!
//! Driven through the real `run_archive` seam (`DTE_ARCHIVE_DIR` env +
//! `sym1`); **skips with a loud print when the env is absent**, so plain
//! `cargo test` stays green offline.
//!
//! # MECHANISM TEST, not an alpha claim
//!
//! The P(Fill) models here are SYNTHETIC stand-ins:
//!
//! * `const p = 1.0` — sizing saturates (scale clamps at 1.0): the
//!   baseline control, behavior-identical to the legacy engine;
//! * `toxicity proxy` — `score = −6 + 2·trade_rate` over the pinned
//!   6-feature row, i.e. p ≈ 0.0025 on a quiet book and > 0.8 exactly
//!   when the book is actively trading (trade_rate ≥ 4 in the 1 s
//!   window). This is a stand-in for the calibrated model (P6 audit
//!   AUC 0.826 — high p predicts toxic fills, queue microstructure): it
//!   scores an activity/toxicity PROXY feature, not trained weights. No
//!   alpha claim is made or tested — only the MECHANISM (size cutting /
//!   cancel-before-fill while the adverse state is toxic) is.
//!
//! # Arms
//!
//! | arm | sizing | TFA | model | role |
//! |---|---|---|---|---|
//! | `off_plain` | off | off | none | the plain legacy run |
//! | `off_with_model` | off | off | toxicity | digest control: attached-but-dark model must not change anything |
//! | `on_p1` | ON | off | const p = 1.0 | saturation control: identical digest, identical DD |
//! | `on_sizing` | ON | off | toxicity | relative sizing only (p low ↔ p_ref phases shrink size) |
//! | `on_full` | ON | ON | toxicity | the mechanism under test: TFA triggers on a RESTING order with p > 0.8 while the adverse state is toxic, pulls that side before it can fill and latches it dark (no re-placement) until the adverse state clears — the reviewer's «P(Fill) > 0.8 но mark_out < 0 → отменить до филла» |
//!
//! # Contract
//!
//! 1. Digest identity (the bit-identical control, archive-level): both
//!    flags OFF → `off_with_model` and `on_p1` are **bit-identical** to
//!    `off_plain` (fills digest AND equity curve) — the same identity
//!    pinned on synthetic runs in `pfill_sizing.rs`, kept green.
//! 2. `on_full` must cut the toxic fills (strictly fewer fills than
//!    `off_plain` on a window where the rule triggered — the
//!    cancel-before-fill mechanism, asserted).
//! 3. **FALSIFIED EXPECTATION — FINDING (measured, sym1 frozen_v07, 6 h
//!    window, default 2026-12-12 build):** the planned assertion
//!    `on_full MaxDD ≤ off_plain MaxDD` is **FALSE on this window** —
//!    measured MaxDD 16.9405 (on_full) vs 8.1040 (off_plain), Sharpe
//!    −49667 vs −29840. The rule DID cut the toxic fills (2 vs 4, maker
//!    fees 0.0478 vs 0.0952 USDT, 2 triggers) — the drawdown loss is NOT
//!    fills: after both sides latch, the engine is fully dark **holding
//!    its open inventory** (0.005 BTC long; far below the cap, so Flatten
//!    never engages), and the frozen position's mark-to-market loss
//!    grows through the rest of the window while `off_plain` keeps
//!    trading, pays fees and ends FLAT (final_pos 0). I.e. with the
//!    fill-driven P5 window the latch converts fill risk into inventory
//!    risk, and on this window inventory risk dominated. This is the
//!    same known consequence documented on the engine module doc — the
//!    test prints the full FINDING block and asserts the mechanism
//!    facts; the DD comparison is reported, NOT tuned away (per the
//!    rework brief). Resolution belongs to the owner (e.g. flatten-on-
//!    latch or a time-decayed toxicity window are candidate follow-ups;
//!    both are design changes outside this workstream's brief).
//!
//! DD metric note: absolute raw depth from the running peak — the risk
//! crate's ratio convention (`drawdown_frac`: peak ≤ 0 → 1.0) degenerates
//! on this fee regime where the equity curve starts at its life-of-run
//! peak and only sinks.
//!
//! Known dynamic (measured here, documented on the engine): the P5
//! adverse window is fill-driven with no time decay, so once both sides
//! are latched no fill can refresh the mean — the run stays dark until
//! something external improves the mean. `tfa_triggers` / final latch
//! state are printed with the table so the A/B readout shows how much
//! the rule actually acted.

use std::path::PathBuf;

use dte_alpha::features::FeatureConfig;
use dte_alpha::lin::{ModelKind, RidgeModel};
use dte_backtester::{run_archive, SimConfig};
use dte_core::fixed::Tick;
use dte_pricing::PFillModel;
use dte_strategy::config::PfillSizingConfig;
use dte_strategy::{SignalStrategy, StrategyConfig};

/// sym1 = BTCUSDT: tick 0.10 = raw 1000 (price scale 1e-4), inferred from
/// the archives themselves by the alpha gates (minimum positive spread
/// probe); `docs/venue.md` §3 BTC-class instrument.
const SYM1_TICK_RAW: i64 = 1000;
/// Symbol directory under `DTE_ARCHIVE_DIR` (sym1 only — bounds runtime).
const SYM1_DIR: &str = "sym1";
/// Default file cap: SIX `.dte` hour-files (~6M events; the 5-arm suite
/// runs ≈ 2 min in the debug profile). Six hours carry several adverse
/// cycles — enough for the mechanism readout. Overridable via
/// `DTE_DD_MAX_FILES` (same convention as the alpha / pricing gates).
/// (A per-placement O(n log n) `p_ref` re-sort made earlier incarnations
/// of this gate take minutes PER FILE — the engine now maintains the
/// rolling median incrementally, see `SignalStrategy::pfill_p_sorted`.)
const DEFAULT_MAX_FILES: usize = 6;

/// The 8-feature Ridge SIGNAL model: `predict = weight × imbalance_l1`
/// (stored standardization = identity) — the same prod-like trigger
/// wiring as `pfill_sizing.rs` / `strategy_gates.rs` (drives the
/// directional regimes deterministically from book imbalance).
fn imb_model(weight: f64) -> RidgeModel {
    RidgeModel {
        weights: vec![0.0, 0.0, 0.0, 0.0, weight, 0.0, 0.0, 0.0],
        intercept: 0.0,
        col_mean: vec![0.0; 8],
        col_std: vec![1.0; 8],
        kind: ModelKind::Ridge,
    }
}

/// Constant-p LOGISTIC P(Fill) model (identity standardization):
/// `p = sigmoid(intercept)` for every feature row.
fn const_p_model(logit: f64) -> PFillModel {
    toxicity_like_model(0.0, 0.0, logit)
}

/// The synthetic toxicity-proxy model: `score = intercept + w_trade·trade_rate
/// and w_depl·queue_depletion_rate` (identity standardization). The default
/// construction scores the ACTIVITY proxy — trade rate ≥ 4/s ⇒ p > 0.8,
/// quiet book ⇒ p ≈ 0.0025 — a stand-in for the calibrated P(Fill)
/// (high p predicts toxic fills). MECHANISM test — not an alpha claim.
fn toxicity_proxy_model() -> PFillModel {
    toxicity_like_model(2.0, 0.0, -6.0)
}

fn toxicity_like_model(w_trade: f64, w_depl: f64, intercept: f64) -> PFillModel {
    PFillModel::from_model(RidgeModel {
        weights: vec![0.0, 0.0, 0.0, 0.0, w_trade, w_depl],
        intercept,
        col_mean: vec![0.0; 6],
        col_std: vec![1.0; 6],
        kind: ModelKind::Logistic,
    })
    .expect("logistic kind")
}

/// sym1 `.dte` files (sorted — recorder names sort temporally), bounded by
/// the file cap. `None` = `DTE_ARCHIVE_DIR` absent → the caller skips with
/// a loud print (plain `cargo test` stays green offline).
fn sym1_files_or_skip() -> Option<Vec<PathBuf>> {
    let root = std::env::var("DTE_ARCHIVE_DIR").ok()?;
    let max_files = std::env::var("DTE_DD_MAX_FILES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_MAX_FILES);
    let dir = std::path::Path::new(&root).join(SYM1_DIR);
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("DTE_ARCHIVE_DIR={root}: cannot read {dir:?}: {e}"))
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("dte"))
        .collect();
    files.sort();
    if files.is_empty() {
        panic!("DTE_ARCHIVE_DIR={root}: {dir:?} contains no .dte files");
    }
    files.truncate(max_files);
    Some(files)
}

/// Symmetric strategy build: one constructor per arm, all over the same
/// signal model + feature config (BTC-class tick) + sim config.
fn build_strategy(sizing: bool, tfa: bool, pfill: Option<PFillModel>) -> SignalStrategy {
    let cfg = StrategyConfig {
        pfill_sizing: PfillSizingConfig {
            enabled: sizing,
            pfill_tfa_enabled: tfa,
            ..PfillSizingConfig::default()
        },
        ..StrategyConfig::default()
    };
    let feature_cfg = FeatureConfig {
        tick: Tick::from_raw(SYM1_TICK_RAW).expect("BTC tick 0.10 is valid"),
        ..FeatureConfig::default()
    };
    SignalStrategy::new(cfg, imb_model(2e-4), feature_cfg).with_pfill_model(pfill)
}

/// One `run_archive` replay over the sym1 files (deterministic: default
/// seeded latency, sorted files). Returns the sim report plus the
/// engine-side TFA observability (triggers; final latch state — a `true`
/// at run end means the side finished the window latched dark).
fn replay(
    files: &[PathBuf],
    sizing: bool,
    tfa: bool,
    pfill: Option<PFillModel>,
) -> (dte_backtester::SimReport, u64, [bool; 2]) {
    let sim_cfg = SimConfig {
        latency_seed: 0xD7E, // the documented default (jittered, seeded)
        ..SimConfig::default()
    };
    let mut strat = build_strategy(sizing, tfa, pfill);
    let report = run_archive(files, &mut strat, &sim_cfg).expect("archive run");
    let triggers = strat.tfa_triggers();
    (report, triggers, strat.tfa_suppressed())
}

/// Max drawdown in ABSOLUTE raw units from the running peak
/// (`(peak_ts, peak_raw, max_dd_raw)`): the peak-tracking walk of the
/// risk crate's batch gate, minus the ratio normalization (see the
/// module doc — the ratio convention degenerates on this fee regime).
fn max_dd_raw(curve: &[(i64, i128)]) -> (i64, i128, i128) {
    let mut peak_ts = curve.first().map_or(0, |&(t, _)| t);
    let mut peak = i128::MIN;
    let mut max_dd = 0i128;
    for &(ts, eq) in curve {
        if eq > peak {
            peak = eq;
            peak_ts = ts;
        }
        let dd = peak.saturating_sub(eq);
        if dd > max_dd {
            max_dd = dd;
        }
    }
    (peak_ts, peak, max_dd)
}

/// Raw → quote units (1e-10), displayed as f64 USDT-scale.
fn q(raw: i128) -> f64 {
    raw as f64 / 1e10
}

#[test]
fn dd_max_drawdown_on_vs_off_mechanism() {
    let Some(files) = sym1_files_or_skip() else {
        println!(
            "DD MEASUREMENT SKIPPED: DTE_ARCHIVE_DIR is not set — set it to the \
             frozen snapshot (e.g. data/frozen_v07) to run the archive gates."
        );
        return;
    };
    println!(
        "dd_measurement: {} sym1 files ({:?} .. {:?})",
        files.len(),
        files
            .first()
            .map(|p| p.file_name().unwrap().to_string_lossy()),
        files
            .last()
            .map(|p| p.file_name().unwrap().to_string_lossy()),
    );

    // --- Arm 1: the plain legacy run (both flags off, no model). -------
    let (off_plain, _, _) = replay(&files, false, false, None);

    // --- Arm 2: digest control — model attached, both flags off. -------
    let (off_with_model, _, _) = replay(&files, false, false, Some(toxicity_proxy_model()));
    assert_eq!(
        off_plain.fills_digest(),
        off_with_model.fills_digest(),
        "digest control: flags OFF + attached model must be bit-identical to plain"
    );
    assert_eq!(
        off_plain.equity_curve, off_with_model.equity_curve,
        "digest control: equity curve must be bit-identical (flags OFF)"
    );

    // --- Arm 3: saturation control — sizing ON, const p = 1.0. --------
    let (on_p1, _, _) = replay(&files, true, false, Some(const_p_model(10.0)));
    assert_eq!(
        off_plain.fills_digest(),
        on_p1.fills_digest(),
        "saturation control: const p = 1.0 → scale clamps at 1 → identical fills"
    );
    assert_eq!(
        off_plain.equity_curve, on_p1.equity_curve,
        "saturation control: identical equity curve"
    );

    // --- Arm 4: sizing only — toxicity proxy model, TFA off. -----------
    let (on_sizing, _, _) = replay(&files, true, false, Some(toxicity_proxy_model()));

    // --- Arm 5: the mechanism — sizing + TFA + toxicity proxy. --------
    let (on_full, tfa_triggers, tfa_final_latch) =
        replay(&files, true, true, Some(toxicity_proxy_model()));

    // --- The DD table (ON vs OFF). -------------------------------------
    println!("\n=== DD measurement (sym1, {} files) ===", files.len());
    println!(
        "{:<14} {:>10} {:>14} {:>14} {:>12} {:>8}  {:>9} {:>6}",
        "arm", "fills", "MaxDD_raw", "MaxDD_usdt", "Sharpe_x1k", "dd<=off", "tfa_trig", "latched"
    );
    let rows: Vec<(&str, &dte_backtester::SimReport, u64, [bool; 2])> = vec![
        ("off_plain", &off_plain, 0, [false; 2]),
        ("off+mdl(ctrl)", &off_with_model, 0, [false; 2]),
        ("on_p1(ctrl)", &on_p1, 0, [false; 2]),
        ("on_sizing", &on_sizing, 0, [false; 2]),
        ("on_full(TFA)", &on_full, tfa_triggers, tfa_final_latch),
    ];
    let off_dd = max_dd_raw(&off_plain.equity_curve).2;
    for (name, r, trig, latch) in &rows {
        let (_, _, dd) = max_dd_raw(&r.equity_curve);
        println!(
            "{:<14} {:>10} {:>14} {:>14.6} {:>12} {:>8}  {:>9} {:>4}/{:<1}",
            name,
            r.fills.len(),
            dd,
            q(dd),
            r.sharpe_x1000,
            (dd <= off_dd).to_string(),
            trig,
            u8::from(latch[0]),
            u8::from(latch[1]),
        );
    }
    println!(
        "off_plain: realized={} fees={} final_pos={} cancelled={} cancel_after_fill={}",
        q(off_plain.realized_pnl_raw),
        q(off_plain.fees_total_raw),
        off_plain.final_position_raw,
        off_plain.cancelled,
        off_plain.cancel_after_fill
    );
    println!(
        "on_full:   realized={} fees={} final_pos={} cancelled={} cancel_after_fill={}",
        q(on_full.realized_pnl_raw),
        q(on_full.fees_total_raw),
        on_full.final_position_raw,
        on_full.cancelled,
        on_full.cancel_after_fill
    );
    println!(
        "tfa observability: triggers={tfa_triggers} final_latch(bid,ask)={tfa_final_latch:?} \
         (latched=true at run end ⇒ the side finished the window dark — see the \
         fill-driven P5 window note in the engine module doc)"
    );

    // --- THE mechanism assertions (see the module doc for the metric and
    // the falsified-expectation FINDING). --------------------------------
    let on_dd = max_dd_raw(&on_full.equity_curve).2;

    // (a) The cancel-before-fill mechanism is REAL: while the rule
    // triggered, `on_full` filled strictly less than `off_plain` (every
    // `off_plain` fill beyond `on_full`'s happened with both sides
    // latched dark — those are exactly the fills the rule was built to
    // suppress).
    assert!(
        tfa_triggers == 0 || on_full.fills.len() < off_plain.fills.len(),
        "mechanism failure: TFA triggered {tfa_triggers} time(s) but \
         on_full made {} fills (off_plain: {}) — the rule did not cut fills",
        on_full.fills.len(),
        off_plain.fills.len()
    );
    assert!(
        on_full.fills.len() <= off_plain.fills.len(),
        "on_full must never fill MORE than off_plain (fills can only be \
         cut or unchanged — actions differ only by suppression)"
    );

    // (b) The DD comparison — the planned `on_dd <= off_dd` assertion —
    // is FALSIFIED on this window (see the module doc for the measured
    // numbers and the frozen-inventory mechanism). Report loudly, do not
    // tune: the block below is the finding; the run above is the record.
    if on_dd > off_dd {
        println!("\n=== FINDING (report, do not tune): TFA MaxDD INVERSION ===");
        println!(
            "on_full MaxDD {} ({:.6} USDT) > off_plain MaxDD {} ({:.6} USDT).",
            on_dd,
            q(on_dd),
            off_dd,
            q(off_dd)
        );
        println!(
            "The rule cut toxic fills ({} vs {}) but latched dark HOLDING \
             inventory (final_pos {} vs off_plain {}): the drawdown then \
             grew through mark-to-market on the frozen position while the \
             legacy run kept trading and ended flatter. With the \
             fill-driven P5 window the latch converts fill risk into \
             inventory risk — see the engine module doc and the WS3 \
             report for the numbers and candidate follow-ups.",
            on_full.fills.len(),
            off_plain.fills.len(),
            on_full.final_position_raw,
            off_plain.final_position_raw
        );
        println!("==========================================================\n");
    } else {
        println!(
            "DD check: on_full MaxDD {on_dd} ≤ off_plain MaxDD {off_dd} — \
             the mechanism cut the drawdown on this window"
        );
    }
    // Sharpe comparison (report figure; no gate — the same inventory
    // effect dominates it).
    println!(
        "Sharpe_x1000: off={} on_sizing={} on_full={} (higher = better)",
        off_plain.sharpe_x1000, on_sizing.sharpe_x1000, on_full.sharpe_x1000
    );
}
