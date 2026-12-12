//! Feature-set v2 (rework) contract tests: the pinned `[f64; 8]` slot
//! table for WS2/WS3, the documented config-knob defaults, the
//! market-toxicity mark-out state (known answers + window cap + pending
//! semantics), and the Huber rework-base fit defaults
//! ([`RidgeModel::fit_huber_default`]).
//!
//! The raw-OFI / CVD / Gap known answers live in
//! `features_known_answer.rs`; this file pins everything DOWNSTREAM
//! consumers rely on structurally (slot layout, knob defaults, accessor
//! contracts, model-fit defaults).

use dte_alpha::lin::{ModelKind, RidgeModel};
use dte_alpha::{
    FeatureConfig, FeatureExtractor, FeatureRow, FEATURE_NAMES, HUBER_DEFAULT_SWEEPS,
    HUBER_DEFAULT_TOL, HUBER_DELTA_FLOOR, MAX_MODEL_FEATURES, N_FEATURES,
};
use dte_core::book::Side;
use dte_core::events::{
    Aggressor, BookBatch, BookDelta, BookUpdate, FixedVec, SnapshotKind, Trade, Ts, UpdateKind,
};
use dte_core::fixed::{Price, Qty};
use dte_recfmt::WireEvent;

/// Round price units for the toxicity known answers: 500.0, tick 0.01.
const MID: i64 = 5_000_000; // raw → 500.0 price units
const TICK: i64 = 100; // raw → 0.01 price units

fn ts(ms: i64) -> Ts {
    Ts {
        exchange_ms: ms,
        push_ms: ms,
        local_ns: 0,
    }
}

fn set(side: Side, price_raw: i64, qty_raw: i64) -> BookUpdate {
    BookUpdate {
        side,
        price: Price::from_raw(price_raw).expect("price > 0"),
        kind: UpdateKind::Set(Qty::from_raw(qty_raw).expect("qty >= 0")),
    }
}

fn delta(ms: i64, seq: u64, updates: &[BookUpdate]) -> WireEvent {
    let mut v: FixedVec<BookUpdate, 16> = FixedVec::new();
    for u in updates {
        assert!(v.push(*u), "inline window fits");
    }
    WireEvent::Book(BookDelta {
        ts: ts(ms),
        seq,
        cross_seq: seq,
        snapshot: SnapshotKind::None,
        updates: v,
    })
}

fn snapshot(ms: i64, seq: u64, updates: &[BookUpdate]) -> WireEvent {
    WireEvent::BookLarge(Box::new(BookBatch {
        ts: ts(ms),
        seq,
        cross_seq: seq,
        snapshot: SnapshotKind::Replace,
        updates: updates.to_vec().into_boxed_slice(),
    }))
}

fn trade(ms: i64, price_raw: i64, qty_raw: i64, aggressor: Option<Aggressor>) -> WireEvent {
    WireEvent::Trade(Trade {
        ts: ts(ms),
        trade_id: 1,
        price: Price::from_raw(price_raw).expect("price > 0"),
        qty: Qty::from_raw(qty_raw).expect("qty >= 0"),
        aggressor,
    })
}

fn gap(ms: i64, from_seq: u64, to_seq: u64) -> WireEvent {
    WireEvent::Gap {
        ts: ts(ms),
        from_seq,
        to_seq,
    }
}

/// Drive events, returning every emitted row (fresh extractor per call).
fn run(events: &[WireEvent]) -> Vec<FeatureRow> {
    let cfg = FeatureConfig {
        tick: dte_core::fixed::Tick::from_raw(TICK).expect("tick valid"),
        ..FeatureConfig::default()
    };
    let mut ex = FeatureExtractor::new();
    let mut out = Vec::new();
    let mut scratch = Vec::new();
    for ev in events {
        ex.on_event_into(ev, &cfg, &mut scratch);
        out.append(&mut scratch);
    }
    out
}

/// The v2 slot contract for WS2/WS3, pinned name-by-name: 8 slots —
/// raw volume-decayed OFI ×4 (standard CKS sign), raw best-quote
/// imbalance (unchanged v1), CVD (replaces the v1 `imbalance_l3` slot),
/// trade rate, spread. Width and the model ceiling unchanged.
#[test]
fn v2_slot_contract_pinned() {
    assert_eq!(N_FEATURES, 8, "the WS2/WS3 slot contract pins 8 features");
    assert_eq!(MAX_MODEL_FEATURES, 16, "model ceiling unchanged");
    assert_eq!(
        FEATURE_NAMES,
        [
            "ofi_10_raw",
            "ofi_50_raw",
            "ofi_250_raw",
            "ofi_1000_raw",
            "imbalance_l1",
            "cvd",
            "trade_rate",
            "spread_ticks",
        ],
        "v2 slot table changed — downstream (WS2/WS3) must re-map model weights"
    );
    // The vector maps fields in FEATURE_NAMES order (spot-check the two
    // slots whose content changed in v2).
    let row = FeatureRow {
        imbalance_l1: 0.25,
        cvd: -7.5,
        ..FeatureRow::default()
    };
    let v = row.feature_vector();
    assert_eq!(v[4], 0.25, "slot 4 = imbalance_l1");
    assert_eq!(v[5], -7.5, "slot 5 = cvd (v2; was imbalance_l3 in v1)");
}

/// The documented config-knob defaults are pinned here so a silent default
/// change cannot skew research vs live (one code path — the defaults ARE
/// the research config unless explicitly overridden).
#[test]
fn config_defaults_documented() {
    let cfg = FeatureConfig::default();
    // ETH-class placeholder tick (callers MUST set the instrument tick).
    assert_eq!(cfg.tick.raw(), 100);
    // Unchanged v1 knobs.
    assert_eq!(cfg.ofi_windows_ms, [10, 50, 250, 1000]);
    assert_eq!(cfg.ofi_half_life_ms, None);
    assert_eq!(cfg.trade_rate_window_ms, 1000);
    // v2 volume-driven knobs (see the module docs for the exact recurrences
    // and units; defaults are ETH-class placeholders, tuned per symbol).
    assert_eq!(
        cfg.ofi_volume_half_life_lots,
        [100_000.0, 500_000.0, 2_500_000.0, 10_000_000.0],
        "volume half-lives proportional to the 10/50/250/1000 ms windows"
    );
    assert_eq!(cfg.cvd_decay_lots, 1_000_000, "CVD halves per 1e6 lots");
    assert_eq!(cfg.toxicity_markout_ms, 100, "the pinned mark-out horizon");
    assert_eq!(cfg.toxicity_markout_trades, 100, "rolling mark-out window");
}

/// Market-toxicity mark-out known answers: a marked buy at the level whose
/// mid rises by the horizon is FAVORABLE (positive mark-out), a marked
/// sell into a falling mid is favorable for the seller (positive). The
/// mark-out is taken against the FIRST emitted row at least
/// `toxicity_markout_ms` later; the mean is over the rolling window.
#[test]
fn toxicity_markout_known_answer() {
    // Seed 500.00/500.01 → mid 500.005. Trades at the level, then the mid
    // moves by the horizon (≥ 100 ms later). Book moves also CLEAR the
    // old levels (Set of 0 removes) — the best quote must be the intended
    // one, not a stale level.
    let cfg = FeatureConfig {
        tick: dte_core::fixed::Tick::from_raw(TICK).expect("tick valid"),
        ..FeatureConfig::default()
    };
    let mut ex = FeatureExtractor::new();
    let mut scratch = Vec::new();
    let mut got: Vec<FeatureRow> = Vec::new();
    for ev in [
        delta(
            1000,
            1,
            &[set(Side::Bid, MID, 10), set(Side::Ask, MID + TICK, 10)],
        ),
        // Buy @ 500.00 (the bid); at t=1120 the book has ticked UP 2
        // ticks (bid 500.02, ask 500.03 → mid 500.025): markout =
        // (500.025 − 500.00)·(+1) = +0.025 — favorable.
        trade(1010, MID, 5, Some(Aggressor::Buy)),
        delta(
            1120,
            2,
            &[
                set(Side::Bid, MID, 0),
                set(Side::Bid, MID + 2 * TICK, 10),
                set(Side::Ask, MID + TICK, 0),
                set(Side::Ask, MID + 3 * TICK, 10),
            ],
        ),
        // Sell @ 500.02 (the new bid); at t=1240 the book ticks back DOWN
        // 4 ticks (bid 499.98, ask 499.99 → mid 499.985): markout =
        // (499.985 − 500.02)·(−1) = +0.035 — favorable for the seller.
        trade(1130, MID + 2 * TICK, 5, Some(Aggressor::Sell)),
        delta(
            1240,
            3,
            &[
                set(Side::Bid, MID + 2 * TICK, 0),
                set(Side::Bid, MID - 2 * TICK, 10),
                set(Side::Ask, MID + 3 * TICK, 0),
                set(Side::Ask, MID - TICK, 10),
            ],
        ),
    ] {
        ex.on_event_into(&ev, &cfg, &mut scratch);
        got.append(&mut scratch);
        let last = got.last().map(|r| r.ts_ms);
        if last == Some(1120) {
            // Only the buy was pending; its horizon elapsed exactly at the
            // 1120 row (1120 − 1010 = 110 ≥ 100) → finalized against it.
            let want = 500.025_f64 - 500.0;
            assert_eq!(ex.toxicity_markout_samples(), 1);
            assert!(
                (ex.toxicity_markout().expect("one sample") - want).abs() < 1e-12,
                "buy into a rising mid is favorable: got {}",
                ex.toxicity_markout().unwrap()
            );
        }
        if last == Some(1240) {
            let m1 = 500.025_f64 - 500.0;
            let m2 = -(499.985_f64 - 500.02);
            assert_eq!(ex.toxicity_markout_samples(), 2);
            assert!(
                (ex.toxicity_markout().expect("two samples") - (m1 + m2) / 2.0).abs() < 1e-12,
                "rolling mean over the two mark-outs"
            );
        }
    }
    assert_eq!(got.len(), 3, "one row per book event");
}

/// Toxicity: an aggressive buy followed by a FALLING mid is TOXIC flow
/// (negative mark-out) — the adverse-selection signal WS3 consumes; and
/// unmarked trades never enter the window (no direction → no signed
/// mark-out).
#[test]
fn toxicity_markout_toxic_flow_and_unmarked_trades() {
    let cfg = FeatureConfig {
        tick: dte_core::fixed::Tick::from_raw(TICK).expect("tick valid"),
        ..FeatureConfig::default()
    };
    let mut ex = FeatureExtractor::new();
    let mut scratch = Vec::new();
    let mut rows = Vec::new();
    let events = [
        delta(
            1000,
            1,
            &[set(Side::Bid, MID, 10), set(Side::Ask, MID + TICK, 10)],
        ),
        // Buy @ 500.00; the mid DROPS 2 ticks by the horizon → markout =
        // (499.985 − 500.00)·(+1) = −0.015 — toxic. (Old levels cleared.)
        trade(1010, MID, 5, Some(Aggressor::Buy)),
        delta(
            1120,
            2,
            &[
                set(Side::Bid, MID, 0),
                set(Side::Bid, MID - 2 * TICK, 10),
                set(Side::Ask, MID + TICK, 0),
                set(Side::Ask, MID - TICK, 10),
            ],
        ),
        // Unmarked trades are skipped entirely (no direction).
        trade(1130, MID, 500, None),
        delta(1140, 3, &[]),
    ];
    for ev in &events {
        ex.on_event_into(ev, &cfg, &mut scratch);
        rows.append(&mut scratch);
    }
    assert_eq!(rows.len(), 3);
    assert_eq!(ex.toxicity_markout_samples(), 1, "unmarked trade skipped");
    let want = 499.985_f64 - 500.0;
    assert!(
        (ex.toxicity_markout().expect("one sample") - want).abs() < 1e-12,
        "buy into a falling mid is toxic (negative): got {}",
        ex.toxicity_markout().unwrap()
    );
    assert!(ex.toxicity_markout().unwrap() < 0.0);
}

/// Toxicity window: the mean covers only the LAST
/// `toxicity_markout_trades` finalized mark-outs (oldest dropped); before
/// any sample exists the accessor is `None`; a trade during book
/// invalidity stays pending until a valid row past its horizon arrives.
#[test]
fn toxicity_markout_window_cap_and_pending() {
    let cfg = FeatureConfig {
        tick: dte_core::fixed::Tick::from_raw(TICK).expect("tick valid"),
        toxicity_markout_trades: 3, // tiny window to exercise the cap
        ..FeatureConfig::default()
    };
    let mut ex = FeatureExtractor::new();
    let mut scratch = Vec::new();
    let mut rows = Vec::new();

    // Book invalid from the start: a marked trade with no book stays
    // pending (no mid anywhere).
    feed_trade_and_assert_pending(&mut ex, &cfg, &mut scratch, &mut rows);

    let events: Vec<WireEvent> = vec![snapshot(
        1000,
        1,
        &[set(Side::Bid, MID, 10), set(Side::Ask, MID + TICK, 10)],
    )];
    // The pre-book trade finalized at the 1000 snapshot? No — it was
    // pushed with ts 900; 1000 − 900 = 100 ≥ 100 → finalized with mid
    // 500.005 against trade price 500.0 → +0.005.
    for ev in &events {
        ex.on_event_into(ev, &cfg, &mut scratch);
        rows.append(&mut scratch);
    }
    assert_eq!(
        ex.toxicity_markout_samples(),
        1,
        "gap-pending trade finalized by the snapshot row"
    );
    let want = 500.005_f64 - 500.0;
    assert!((ex.toxicity_markout().unwrap() - want).abs() < 1e-12);

    // Five toxic buys whose horizon elapses (each finalized at −0.005:
    // price 500.00, next row's mid 499.995), then two favorable sells
    // (+0.025 each: price 499.99, next row's mid 499.965): window = 3 →
    // the mean covers the LAST 3 samples = (−0.005 + 0.025 + 0.025)/3.
    // The first book move of each phase CLEARS the previous levels
    // (Set of 0 removes) — no stale best quotes.
    let mut stream: Vec<WireEvent> = Vec::new();
    let mut t = 2000;
    let mut seq = 10;
    for k in 0..5 {
        stream.push(trade(t, MID, 1, Some(Aggressor::Buy)));
        // A row 110 ms later with the mid 1 tick DOWN → buy markout =
        // (499.995 − 500.0)·(+1) = −0.005 — toxic.
        let updates = if k == 0 {
            vec![
                set(Side::Bid, MID, 0),
                set(Side::Bid, MID - TICK, 10),
                set(Side::Ask, MID + TICK, 0),
                set(Side::Ask, MID, 10),
            ]
        } else {
            // Idempotent re-set of the current levels → same mid.
            vec![set(Side::Bid, MID - TICK, 10), set(Side::Ask, MID, 10)]
        };
        stream.push(delta(t + 110, seq, &updates));
        t += 300;
        seq += 1;
    }
    // Reset the book (snapshot) before the sells; each sell @ 499.99 is
    // followed by a row 110 ms later with the mid 2 ticks lower
    // (499.965): markout = (499.965 − 499.99)·(−1) = +0.025 — favorable.
    stream.push(snapshot(
        t,
        seq,
        &[set(Side::Bid, MID, 10), set(Side::Ask, MID + TICK, 10)],
    ));
    seq += 1;
    t += 300;
    for k in 0..2 {
        stream.push(trade(t, MID - TICK, 1, Some(Aggressor::Sell)));
        let updates = if k == 0 {
            vec![
                set(Side::Bid, MID, 0),
                set(Side::Bid, MID - 4 * TICK, 10),
                set(Side::Ask, MID + TICK, 0),
                set(Side::Ask, MID - 3 * TICK, 10),
            ]
        } else {
            vec![
                set(Side::Bid, MID - 4 * TICK, 10),
                set(Side::Ask, MID - 3 * TICK, 10),
            ]
        };
        stream.push(delta(t + 110, seq, &updates));
        t += 300;
        seq += 1;
    }
    for ev in &stream {
        ex.on_event_into(ev, &cfg, &mut scratch);
        rows.append(&mut scratch);
    }
    assert_eq!(ex.toxicity_markout_samples(), 3, "window capped at 3");
    // Last 3 finalized samples: the last buy (−0.005) then +0.025, +0.025.
    let want_mean = (-0.005 + 0.025 + 0.025) / 3.0;
    assert!(
        (ex.toxicity_markout().unwrap() - want_mean).abs() < 1e-9,
        "rolling mean covers only the LAST 3 samples: got {}",
        ex.toxicity_markout().unwrap()
    );
}

/// Helper of [`toxicity_markout_window_cap_and_pending`]: a marked trade
/// BEFORE any book exists stays pending (no mid to mark against).
fn feed_trade_and_assert_pending(
    ex: &mut FeatureExtractor,
    cfg: &FeatureConfig,
    scratch: &mut Vec<FeatureRow>,
    rows: &mut Vec<FeatureRow>,
) {
    ex.on_event_into(&trade(900, MID, 1, Some(Aggressor::Buy)), cfg, scratch);
    rows.append(scratch);
    assert!(rows.is_empty(), "no book yet → no rows");
    assert_eq!(ex.toxicity_markout(), None, "nothing finalized");
    assert_eq!(ex.toxicity_markout_samples(), 0);
}

/// Toxicity pending cap: a trade flood with no book events cannot grow
/// the pending queue unboundedly — the OLDEST pending trade is dropped
/// beyond the documented cap (data-quality guard; the earliest prints
/// lose their mark-out, the recent ones keep theirs).
#[test]
fn toxicity_pending_is_capped() {
    // A wide mark-out WINDOW so the pending cap (not the window cap) is
    // what this test observes.
    let cfg = FeatureConfig {
        toxicity_markout_trades: 5000,
        ..FeatureConfig::default()
    };
    let mut ex = FeatureExtractor::new();
    let mut scratch = Vec::new();
    let mut rows = Vec::new();
    // 5000 marked buys with NO book events (over the 4096 pending cap).
    for k in 0..5000i64 {
        ex.on_event_into(&trade(k, MID, 1, Some(Aggressor::Buy)), &cfg, &mut scratch);
        rows.append(&mut scratch);
    }
    assert!(rows.is_empty());
    // The pending queue is capped: finalizing afterwards must surface at
    // most 4096 samples (the oldest 904 prints were dropped).
    ex.on_event_into(
        &delta(
            100_000,
            1,
            &[set(Side::Bid, MID, 10), set(Side::Ask, MID + TICK, 10)],
        ),
        &cfg,
        &mut scratch,
    );
    rows.append(&mut scratch);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        ex.toxicity_markout_samples(),
        4096,
        "pending dropped oldest beyond the cap; the rest finalized at the row"
    );
    // All survivors traded at MID with the row's mid = 500.005 → every
    // mark-out is +0.005 → the mean is exact.
    let want = 500.005_f64 - 500.0;
    assert!((ex.toxicity_markout().unwrap() - want).abs() < 1e-9);
}

/// Huber rework base: `fit_huber_default` is exactly `fit_huber` with the
/// documented defaults (δ auto = max(1.4826·MAD, floor), 25 sweeps,
/// tol 1e-9) — bit-identical models, δ carried in the kind.
#[test]
fn fit_huber_default_matches_explicit_fit_huber() {
    assert_eq!(HUBER_DEFAULT_SWEEPS, 25, "documented sweep budget");
    assert_eq!(HUBER_DEFAULT_TOL, 1e-9, "documented tolerance");

    // A heavy-tail design: clean linear signal + a few gross outliers.
    let n = 60usize;
    let p = 2usize;
    let mut x = Vec::with_capacity(n * p);
    let mut y = Vec::with_capacity(n);
    for i in 0..n {
        let x0 = (i as f64) / 10.0;
        let x1 = ((i * 7) % 13) as f64;
        x.push(x0);
        x.push(x1);
        let mut yi = 3.0 + 2.0 * x0 - 1.5 * x1;
        if i % 17 == 0 {
            yi += 500.0; // gross outlier — the reason Huber is the base
        }
        y.push(yi);
    }
    let lambda = 0.5;
    let m_default = RidgeModel::fit_huber_default(&x, &y, n, p, lambda);
    let m_explicit = RidgeModel::fit_huber(
        &x,
        &y,
        n,
        p,
        lambda,
        None,
        HUBER_DEFAULT_SWEEPS,
        HUBER_DEFAULT_TOL,
    );
    assert_eq!(
        m_default, m_explicit,
        "fit_huber_default IS fit_huber with the documented defaults"
    );
    // δ was derived from the initial Ridge residuals' MAD, floored.
    match m_default.kind {
        ModelKind::Huber { delta } => {
            assert!(
                delta >= HUBER_DELTA_FLOOR,
                "δ floored at the contract constant"
            );
            assert!(delta.is_finite());
        }
        ref k => panic!("expected a Huber model, got {k:?}"),
    }
    // Robustness direction: the outlier must NOT drag the fit like it
    // would under quadratic (Ridge) loss — the Huber intercept stays
    // near the clean-data intercept 3.0 while Ridge's is pulled up.
    let ridge = RidgeModel::fit_ridge(&x, &y, n, p, lambda);
    let huber_pred_first = m_default.predict(&x[0..p]);
    assert!(
        (huber_pred_first - 3.0).abs() < 10.0,
        "Huber resists the 500-unit outlier at the first row: {huber_pred_first}"
    );
    assert!(
        ridge.predict(&x[0..p]) > huber_pred_first,
        "Ridge (quadratic loss) is dragged above Huber by the outlier"
    );
    // Deterministic: refit → bit-identical.
    let m_again = RidgeModel::fit_huber_default(&x, &y, n, p, lambda);
    assert_eq!(m_default, m_again);
}

/// v2 extraction determinism: the same event stream produces bit-identical
/// rows (PartialEq over f64 fields — exact equality required), and
/// `on_event_into` keeps the caller buffer semantics (cleared per event,
/// 0 or 1 rows).
#[test]
fn v2_extraction_is_deterministic() {
    let events: Vec<WireEvent> = vec![
        delta(
            1000,
            1,
            &[set(Side::Bid, MID, 10), set(Side::Ask, MID + TICK, 10)],
        ),
        trade(1010, MID + TICK, 40, Some(Aggressor::Buy)),
        delta(1020, 2, &[set(Side::Ask, MID + TICK, 6)]),
        trade(1030, MID, 60, Some(Aggressor::Sell)),
        delta(1040, 3, &[set(Side::Bid, MID, 7)]),
        gap(1050, 4, 4),
        snapshot(
            1060,
            5,
            &[set(Side::Bid, MID, 9), set(Side::Ask, MID + TICK, 9)],
        ),
        trade(1070, MID, 20, None),
        delta(1080, 6, &[]),
    ];
    let a = run(&events);
    let b = run(&events);
    assert_eq!(a, b, "bit-identical rows for the same stream");
    // Buffer semantics: 5 book events emitted rows (seed + 2 deltas +
    // snapshot + the last empty delta); trades/gap emitted none.
    assert_eq!(a.len(), 5);
}
