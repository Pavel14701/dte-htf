//! Known-answer tests for the streaming features and the purge rule
//! (gates 1–3 of the PR 5 test plan).

use dte_alpha::{
    label_rows, purged_walk_forward, FeatureConfig, FeatureExtractor, FeatureRow, LabeledRow,
    WfConfig,
};
use dte_core::book::Side;
use dte_core::events::{BookDelta, BookUpdate, FixedVec, SnapshotKind, Ts, UpdateKind};
use dte_core::fixed::{Price, Qty};
use dte_recfmt::WireEvent;

const MID: i64 = 47_684_500; // raw price units (1e-4 quote)
const TICK: i64 = 100; // 0.01 price units — ETH-class tick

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

fn cfg() -> FeatureConfig {
    FeatureConfig::default() // windows 10/50/250/1000, τ = window, tick 100
}

/// Extract rows for a list of events (one row per book event with both
/// sides live).
fn run(events: &[WireEvent]) -> Vec<FeatureRow> {
    let cfg = cfg();
    let mut ex = FeatureExtractor::new();
    let mut out = Vec::new();
    let mut scratch = Vec::new();
    for ev in events {
        ex.on_event_into(ev, &cfg, &mut scratch);
        out.append(&mut scratch);
    }
    out
}

/// Gate 1: OFI arithmetic per the pinned Cont–Kukanov–Stoikov L1 formula
/// `e = (q_bid_prev − q_ask_prev) − (q_bid − q_ask)` — both increase and
/// decrease cases, with per-window exponential decay verified against an
/// independent recomputation (`exp(−Δt/τ)` in the test itself).
#[test]
fn ofi_known_answer() {
    // t=1000: seed both best levels 10/10 → e = 0 (prev 0/0 vs 10/10 gives
    // (0−0) − (10−10) = 0), no accumulation.
    // t=1005: bid qty 10→15 (increase) → e = (10−10) − (15−10) = −5.
    // t=1005: ask qty 10→6  (decrease) → e = (15−10) − (15−6)  = −4.
    //   Same millisecond → dt = 0 → decay 1 in every window.
    // t=1030: bid qty 15→3  (decrease) → e = (15−6) − (3−6)   = +18.
    //   dt = 25 ms → per-window decay exp(−25/τ), τ ∈ {10,50,250,1000}.
    let events = [
        delta(
            1000,
            1,
            &[set(Side::Bid, MID, 10), set(Side::Ask, MID + TICK, 10)],
        ),
        delta(1005, 2, &[set(Side::Bid, MID, 15)]),
        delta(1005, 3, &[set(Side::Ask, MID + TICK, 6)]),
        delta(1030, 4, &[set(Side::Bid, MID, 3)]),
    ];
    let rows = run(&events);
    assert_eq!(rows.len(), 4, "one row per book event");

    // Normalizer: cumulative mean of best-level average qty, INCLUDING the
    // current row — per row: (10+10)/2 → 10; (10+12.5)/2 → 11.25;
    // (10+12.5+10.5)/3 → 11; (…+4.5)/4 → 9.375.
    let qty_means = [10.0, 11.25, 11.0, 9.375];

    // Row 1: e = 0 → all OFI 0.
    let r = rows[0];
    assert_eq!(
        (r.ofi_10, r.ofi_50, r.ofi_250, r.ofi_1000),
        (0.0, 0.0, 0.0, 0.0)
    );

    // Row 2: bid INCREASE → e = −5 (pinned sign convention), dt = 5 ms.
    // Semantics: acc = acc·decay(Δt, τ) + e — decay shrinks the PRIOR
    // accumulator (here 0), the fresh event enters undecayed → identical
    // value in all windows: −5 / 11.25.
    let r = rows[1];
    let decay = |dt: f64, tau: f64| (-dt / tau).exp();
    let e1 = -5.0;
    for (got, tau) in [
        (r.ofi_10, 10.0),
        (r.ofi_50, 50.0),
        (r.ofi_250, 250.0),
        (r.ofi_1000, 1000.0),
    ] {
        let want = e1 / qty_means[1];
        assert!(
            (got - want).abs() < 1e-9,
            "ofi τ={tau}: got {got}, want {want}"
        );
    }

    // Row 3: ask DECREASE (qty 10→6 removes depth) → e = −4, dt = 0 →
    // pure accumulation, identical in all windows.
    let r = rows[2];
    let e2 = (15.0 - 10.0) - (15.0 - 6.0);
    assert_eq!(e2, -4.0);
    for got in [r.ofi_10, r.ofi_50, r.ofi_250, r.ofi_1000] {
        let want = (e1 + e2) / qty_means[2];
        assert!((got - want).abs() < 1e-9, "dt=0 accumulates equally: {got}");
    }

    // Row 4: bid DECREASE (15→3 while ask 6) → e = (15−6) − (3−6) = +12,
    // dt = 25 → independent per-window recomputation of the decayed sum.
    let r = rows[3];
    let e3 = (15.0 - 6.0) - (3.0 - 6.0);
    assert_eq!(e3, 12.0);
    for (got, tau) in [
        (r.ofi_10, 10.0),
        (r.ofi_50, 50.0),
        (r.ofi_250, 250.0),
        (r.ofi_1000, 1000.0),
    ] {
        let want = ((e1 + e2) * decay(25.0, tau) + e3) / qty_means[3];
        assert!(
            (got - want).abs() < 1e-9,
            "ofi τ={tau} row 4: got {got}, want {want}"
        );
    }

    // Distinct windows must decay differently (the pre-history sum is
    // negative, so stronger decay in the short window keeps MORE of the
    // positive +12 → ofi_10 is the largest).
    assert!(rows[3].ofi_10 > rows[3].ofi_50);
    assert!(rows[3].ofi_50 > rows[3].ofi_250);
    assert!(rows[3].ofi_250 > rows[3].ofi_1000);
}

/// Gate 2: imbalance bounds `[−1, 1]` and symmetry (equal sides → 0).
#[test]
fn imbalance_bounds_and_symmetry() {
    // Symmetric book: both imbalances exactly 0.
    let rows = run(&[delta(
        1000,
        1,
        &[
            set(Side::Bid, MID, 42),
            set(Side::Ask, MID + TICK, 42),
            set(Side::Bid, MID - TICK, 30),
            set(Side::Ask, MID + 2 * TICK, 30),
            set(Side::Bid, MID - 2 * TICK, 11),
            set(Side::Ask, MID + 3 * TICK, 11),
        ],
    )]);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].imbalance_l1, 0.0, "symmetric L1 → 0");
    assert_eq!(rows[0].imbalance_l3, 0.0, "symmetric L3 → 0");

    // One-side heavy: bid-heavy → positive, ask-heavy → negative; the
    // sweep runs the full qty range on both sides. With both sides always
    // present (a row requires a two-sided book) |imbalance| stays < 1 but
    // reaches the 1-qty extremes: ±499/501 ≈ ±0.996.
    let mut events = Vec::new();
    let mut t = 2000;
    let mut seq = 10;
    let mut min_seen = f64::INFINITY;
    let mut max_seen = f64::NEG_INFINITY;
    for k in 0..500i64 {
        events.push(delta(
            t,
            seq,
            &[
                set(Side::Bid, MID, 1 + k),
                set(Side::Ask, MID + TICK, 500 - k),
            ],
        ));
        t += 10;
        seq += 1;
    }
    let rows = run(&events);
    assert_eq!(rows.len(), 500);
    for r in &rows {
        min_seen = min_seen.min(r.imbalance_l1.min(r.imbalance_l3));
        max_seen = max_seen.max(r.imbalance_l1.max(r.imbalance_l3));
    }
    assert!(min_seen >= -1.0 && max_seen <= 1.0, "bounds respected");
    assert!(min_seen < -0.9, "ask-heavy extreme reached: {min_seen}");
    assert!(max_seen > 0.9, "bid-heavy extreme reached: {max_seen}");
    // Exact monotone check on one crafted row: (75−25)/(75+25) = +0.5.
    let rows = run(&[delta(
        3000,
        100,
        &[set(Side::Bid, MID, 75), set(Side::Ask, MID + TICK, 25)],
    )]);
    assert!((rows[0].imbalance_l1 - 0.5).abs() < 1e-12);
}

/// Gate 3: the purge formula — an intentionally-leaky training row
/// (label window reaching into the test window) IS excluded; a row
/// exactly `embargo + horizon` away IS included.
#[test]
fn label_purge_excludes_future_leakage() {
    // Rows every 50 ms: ts_i = 50·i, i = 0..40.
    let rows: Vec<LabeledRow> = (0..40)
        .map(|i| LabeledRow {
            ts_ms: 50 * i,
            mid: 100.0,
            features: [0.0; 8],
            label: 0.0,
        })
        .collect();
    let cfg = WfConfig {
        train_rows: 20,
        test_rows: 5,
        embargo_ms: 50,
        label_horizon_ms: 100,
    };
    let folds = purged_walk_forward(&rows, cfg);
    // Fold with test starting at index `s`: test rows s..s+5 (ts = 50s…);
    // training candidates are the 20 rows before it. Purge keeps rows with
    // gap ≥ 50 + 100 = 150 ms, i.e. ts ≤ 50s − 150 → index ≤ s − 3. Fold 0
    // (s = 0) has an empty training set and is skipped.
    assert!(folds.len() >= 3, "several folds exist");
    for (fi, fold) in folds.iter().enumerate() {
        let s = fold.test_idx[0];
        assert!(s >= 5, "skipped folds never surface");
        let train = &fold.train_idx;
        assert!(!train.is_empty());
        // Boundary row: exactly embargo+horizon (150 ms) away → INCLUDED.
        assert_eq!(
            *train.last().unwrap(),
            s - 3,
            "fold {fi}: last kept train row must be the 150 ms-away boundary row"
        );
        // Intentionally-leaky rows: 100 ms and 50 ms away → EXCLUDED.
        assert!(
            !train.contains(&(s - 1)),
            "fold {fi}: 50 ms-away row leaked"
        );
        assert!(
            !train.contains(&(s - 2)),
            "fold {fi}: 100 ms-away row leaked"
        );
        // Fully populated sliding window: candidates 20, minus 2 purged.
        if s >= 20 {
            assert_eq!(train.len(), 18, "fold {fi}: sliding window minus purge");
        }
        // No shuffle: training indices strictly precede test indices.
        assert!(train.iter().all(|&i| i < s));
        assert_eq!(fold.test_idx.len(), 5);
    }
    // Labels themselves: label_rows excludes rows without a future row
    // (purge semantics at the data end).
    let feats: Vec<FeatureRow> = (0..10)
        .map(|i| FeatureRow {
            ts_ms: 100 * i,
            mid: 1.0 + i as f64,
            ..FeatureRow::default()
        })
        .collect();
    let labeled = label_rows(&feats, 250);
    assert_eq!(
        labeled.len(),
        7,
        "rows without a ≥250 ms future are excluded"
    );
    assert_eq!(labeled[0].label, (4.0 - 1.0) / 1.0);
    assert_eq!(labeled[6].ts_ms, 600);
}
