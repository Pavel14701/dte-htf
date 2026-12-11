//! Known-answer tests for the streaming features and the purge rule
//! (gates 1–3 of the PR 5 test plan), plus the review-fix gates:
//! qty-EMA OFI normalizer (N3.1), Gap invalidation/suppression (N3.2),
//! and the label_rows two-pointer scan (N3.3, oracle + perf smoke).

use core::f64::consts::LN_2;
use dte_alpha::{
    label_rows, purged_walk_forward, FeatureConfig, FeatureExtractor, FeatureRow, LabeledRow,
    WfConfig,
};
use dte_core::book::Side;
use dte_core::events::{
    BookBatch, BookDelta, BookUpdate, FixedVec, SnapshotKind, Trade, Ts, UpdateKind,
};
use dte_core::fixed::{Price, Qty};
use dte_recfmt::WireEvent;
use std::time::Instant;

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

/// Gap marker (missing seq range, inclusive).
fn gap(ms: i64, from_seq: u64, to_seq: u64) -> WireEvent {
    WireEvent::Gap {
        ts: ts(ms),
        from_seq,
        to_seq,
    }
}

/// Full snapshot via the large-batch path (real-venue Replace contract).
fn snapshot_large(ms: i64, seq: u64, updates: &[BookUpdate]) -> WireEvent {
    WireEvent::BookLarge(Box::new(BookBatch {
        ts: ts(ms),
        seq,
        cross_seq: seq,
        snapshot: SnapshotKind::Replace,
        updates: updates.to_vec().into_boxed_slice(),
    }))
}

/// Inline snapshot (synthetic-harness Incremental contract).
fn snapshot_inline(ms: i64, seq: u64, updates: &[BookUpdate]) -> WireEvent {
    let mut v: FixedVec<BookUpdate, 16> = FixedVec::new();
    for u in updates {
        assert!(v.push(*u), "inline window fits");
    }
    WireEvent::Book(BookDelta {
        ts: ts(ms),
        seq,
        cross_seq: seq,
        snapshot: SnapshotKind::Incremental,
        updates: v,
    })
}

/// Self-contained trade (tracked even while the book is invalid).
fn trade(ms: i64) -> WireEvent {
    WireEvent::Trade(Trade {
        ts: ts(ms),
        trade_id: 1,
        price: Price::from_raw(MID).expect("price > 0"),
        qty: Qty::from_raw(1).expect("qty >= 0"),
        aggressor: None,
    })
}

/// Drive one wire event through the extractor and append any emitted rows
/// (macro form so interleaved counter asserts can borrow `ex` freely
/// between feeds; pass the test locals explicitly).
macro_rules! feed {
    ($ex:expr, $cfg:expr, $scratch:expr, $rows:expr, $ev:expr) => {{
        $ex.on_event_into($ev, &$cfg, &mut $scratch);
        $rows.append(&mut $scratch);
    }};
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

    // Normalizer: per-event EMA of the best-level average qty (N3.1),
    // recomputed here independently of the extractor. First observation
    // seeds it; per step `ema += (obs − ema)·(1 − exp(−Δt/τ))` with
    // τ = 300_000 ms / ln 2 (the default 5-min half-life). Observations:
    // (10+10)/2 = 10 seeds; (15+10)/2 = 12.5 at Δt = 5 ms; (15+6)/2 =
    // 10.5 at Δt = 0 (α = 0 → unchanged); (3+6)/2 = 4.5 at Δt = 25 ms.
    // These are the NEW correct values under the EMA normalizer — the old
    // cumulative-mean normalizers (10 / 11.25 / 11 / 9.375) are gone by
    // design: the EMA stays at the CURRENT liquidity level (≈ 10.00003 /
    // 9.99968 here) instead of dragging in the whole history.
    let tau_ema = 300_000.0 / LN_2;
    let mut ema = 10.0_f64; // row 0 seeds the EMA
    ema += (12.5 - ema) * (1.0 - (-5.0 / tau_ema).exp()); // row 1, Δt = 5 ms
    let ema_rows_12 = ema; // row 2: Δt = 0 → α = 0 → unchanged
    ema += (4.5 - ema) * (1.0 - (-25.0 / tau_ema).exp()); // row 3, Δt = 25 ms
    let ema_row_3 = ema;

    // Row 1: e = 0 → all OFI 0.
    let r = rows[0];
    assert_eq!(
        (r.ofi_10, r.ofi_50, r.ofi_250, r.ofi_1000),
        (0.0, 0.0, 0.0, 0.0)
    );

    // Row 2: bid INCREASE → e = −5 (pinned sign convention), dt = 5 ms.
    // Semantics: acc = acc·decay(Δt, τ) + e — decay shrinks the PRIOR
    // accumulator (here 0), the fresh event enters undecayed → identical
    // value in all windows: −5 / ema_rows_12 (≈ −0.4999997).
    let r = rows[1];
    let decay = |dt: f64, tau: f64| (-dt / tau).exp();
    let e1 = -5.0;
    for (got, tau) in [
        (r.ofi_10, 10.0),
        (r.ofi_50, 50.0),
        (r.ofi_250, 250.0),
        (r.ofi_1000, 1000.0),
    ] {
        let want = e1 / ema_rows_12;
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
        let want = (e1 + e2) / ema_rows_12;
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
        let want = ((e1 + e2) * decay(25.0, tau) + e3) / ema_row_3;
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

/// N3.1 (part 1): under constant flow the qty-EMA converges to the
/// constant — the normalized OFI equals `accumulator / constant_qty`
/// exactly at convergence (30 half-lives) and matches the independent
/// recomputation of the pinned update rule at every probe, including the
/// 1× half-life midpoint.
#[test]
fn ofi_qty_ema_converges_to_constant_flow() {
    let cfg = FeatureConfig {
        // OFI numerator half-life 24 h so the injected flow stays alive
        // across the 150-minute run (per-step decay ≈ 0.99952); all
        // windows share τ. The qty-EMA half-life stays the default
        // 300_000 ms = 5 min.
        ofi_half_life_ms: Some(86_400_000),
        ..FeatureConfig::default()
    };
    let mut ex = FeatureExtractor::new();
    let mut scratch = Vec::new();
    let mut rows: Vec<FeatureRow> = Vec::new();

    // t=0: seed 100/100 → EMA seeds at obs = 100; e = 0.
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(
            0,
            1,
            &[set(Side::Bid, MID, 100), set(Side::Ask, MID + TICK, 100)],
        )
    );
    // t=0: bid 100→90 → e = (100−100) − (90−100) = +10; Δt = 0 → the EMA
    // has not moved yet: normalized OFI = 10 / 100 = 0.1 exactly.
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(0, 2, &[set(Side::Bid, MID, 90)])
    );
    assert_eq!(rows.len(), 2);
    assert!((rows[1].ofi_1000 - 0.1).abs() < 1e-12);

    // Constant flow: 90/100 stays put, one event per minute for 150 min
    // (30 EMA half-lives); obs = (90+100)/2 = 95 → the EMA must converge
    // 100 → 95 while e = 0 keeps the numerator on its slow decay.
    // Independent recomputation, mirroring the pinned update rule:
    // acc ← acc·exp(−Δt/τ_ofi) + e; ema ← ema + (obs − ema)·(1 − exp(−Δt/τ_ema)).
    let tau_ofi = 86_400_000.0 / LN_2;
    let tau_ema = 300_000.0 / LN_2;
    let decay = |dt: f64, tau: f64| (-dt / tau).exp();
    let mut acc = 10.0_f64;
    let mut ema = 100.0_f64;
    for k in 1..=150_i64 {
        feed!(
            ex,
            cfg,
            scratch,
            rows,
            &delta(
                60_000 * k,
                100 + k as u64,
                &[set(Side::Bid, MID, 90), set(Side::Ask, MID + TICK, 100)],
            )
        );
        acc *= decay(60_000.0, tau_ofi); // e = 0
        ema += (95.0 - ema) * (1.0 - decay(60_000.0, tau_ema));
        let ofi = rows.last().expect("one row per book event").ofi_1000;
        assert!(
            (ofi - acc / ema).abs() < 1e-9,
            "k={k}: extractor {ofi} vs recomputed {} (ema {ema})",
            acc / ema
        );
        if k == 5 {
            // 1× half-life: the EMA has covered half the 100→95 gap
            // (→ 97.5) — the normalized OFI must reflect exactly that.
            assert!((ema - 97.5).abs() < 1e-9, "half-way EMA {ema}");
            assert!((ofi - acc / 97.5).abs() < 1e-9);
        }
    }
    // Exact at convergence: residual gap 5·2^−30 ≈ 4.7e-9 qty units is
    // invisible at OFI scale → normalized OFI = acc / 95 (the constant).
    let ofi_end = rows.last().expect("rows exist").ofi_1000;
    assert!(
        (ofi_end - acc / 95.0).abs() < 1e-9,
        "converged: {ofi_end} vs {}",
        acc / 95.0
    );
}

/// N3.1 (part 2): a liquidity burst that DOUBLES the best levels injects
/// flow once (e = +40) and then keeps e = 0 — the normalized OFI must
/// DECAY back toward `acc / doubled_qty` over the qty-EMA half-life as
/// the denominator adapts 100 → 160. Direction + rough magnitude at 1×
/// half-life; exact vs the independent recomputation at every probe and
/// exact at convergence.
#[test]
fn ofi_qty_ema_burst_doubles_levels_normalized_ofi_decays_over_half_life() {
    let cfg = FeatureConfig {
        // OFI numerator half-life 1 h so the burst flow stays alive
        // across the 30-minute observation (all windows share τ).
        ofi_half_life_ms: Some(3_600_000),
        ..FeatureConfig::default() // qty-EMA half-life 300_000 ms
    };
    let mut ex = FeatureExtractor::new();
    let mut scratch = Vec::new();
    let mut rows: Vec<FeatureRow> = Vec::new();

    // t=0: seed 100/100 → EMA = 100.
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(
            0,
            1,
            &[set(Side::Bid, MID, 100), set(Side::Ask, MID + TICK, 100)],
        )
    );
    // t=0: bid 100→60 → e = +40; normalized = 40/100 = 0.4 (Δt = 0).
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(0, 2, &[set(Side::Bid, MID, 60)])
    );
    assert!((rows[1].ofi_1000 - 0.4).abs() < 1e-12);
    // t=0: BURST — both best levels double (60→120, 100→200): e =
    // (60−100) − (120−200) = +40 → acc = 80; obs = 160. Δt = 0 → the
    // denominator has not adapted yet: normalized = 80/100 = 0.8 in
    // every window.
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(
            0,
            3,
            &[set(Side::Bid, MID, 120), set(Side::Ask, MID + TICK, 200)],
        )
    );
    assert!((rows[2].ofi_1000 - 0.8).abs() < 1e-12);
    let ofi_burst = rows[2].ofi_1000;

    // Decay-back phase: one event per EMA half-life (300 000 ms), book
    // unchanged → e = 0; the denominator halves its 100→160 gap every
    // step (obs = 160, half-life 300_000 ms).
    let tau_ofi = 3_600_000.0 / LN_2;
    let tau_ema = 300_000.0 / LN_2;
    let decay = |dt: f64, tau: f64| (-dt / tau).exp();
    let mut acc = 80.0_f64;
    let mut ema = 100.0_f64;
    for k in 1..=30_i64 {
        feed!(
            ex,
            cfg,
            scratch,
            rows,
            &delta(
                300_000 * k,
                100 + k as u64,
                &[set(Side::Bid, MID, 120), set(Side::Ask, MID + TICK, 200)],
            )
        );
        acc *= decay(300_000.0, tau_ofi); // e = 0
        ema += (160.0 - ema) * (1.0 - decay(300_000.0, tau_ema));
        let ofi = rows.last().expect("one row per book event").ofi_1000;
        assert!(
            (ofi - acc / ema).abs() < 1e-9,
            "k={k}: extractor {ofi} vs recomputed {} (ema {ema})",
            acc / ema
        );
        if k == 1 {
            // Direction: normalized OFI decays back toward acc/160.
            assert!(ofi < ofi_burst, "must decay: {ofi} vs {ofi_burst}");
            // Rough magnitude at 1× half-life: numerator still ≈ intact
            // (decay exp(−ln2/12) ≈ 0.944) while the denominator covered
            // half its gap (100 → 130): analytically 80·0.9439/130 ≈
            // 0.5809 — a ~27% drop, not yet the floor.
            assert!(
                ofi > 0.52 && ofi < 0.64,
                "1×half-life magnitude out of band: {ofi}"
            );
        }
    }
    // Exact at convergence (30 half-lives): ema → 160 (residual 4e-10),
    // so the normalized OFI sits at acc / 160 with the accumulated
    // numerator decay — analytically ≈ 0.0884.
    let ofi_end = rows.last().expect("rows exist").ofi_1000;
    assert!(
        (ofi_end - acc / 160.0).abs() < 1e-6,
        "converged: {ofi_end} vs {}",
        acc / 160.0
    );
    assert!(
        ofi_end < 0.12,
        "decayed well below the burst peak: {ofi_end}"
    );
}

/// N3.2: a Gap invalidates the book — no rows while invalid, plain deltas
/// are suppressed (counted, book frozen), trades still track; the next
/// snapshot-bearing event (Replace via BookLarge, or the synthetic inline
/// Incremental) restores validity and rows resume; `rows_emitted` totals
/// stay consistent.
#[test]
fn gap_invalidates_book_until_snapshot_restores() {
    let cfg = cfg();
    let mut ex = FeatureExtractor::new();
    let mut scratch = Vec::new();
    let mut rows: Vec<FeatureRow> = Vec::new();

    // Three pre-gap rows.
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(
            1000,
            1,
            &[set(Side::Bid, MID, 10), set(Side::Ask, MID + TICK, 10)],
        )
    );
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(1010, 2, &[set(Side::Bid, MID, 12)])
    );
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(1020, 3, &[set(Side::Ask, MID + TICK, 9)])
    );
    assert_eq!(rows.len(), 3);
    assert_eq!(ex.rows_emitted(), 3);
    assert!(!ex.book_invalid());

    // GAP: seq range [4, 6] never arrived.
    feed!(ex, cfg, scratch, rows, &gap(1030, 4, 6));
    assert!(ex.book_invalid());
    assert_eq!(ex.gaps_seen(), 1);
    assert_eq!(ex.rows_emitted(), 3, "the gap itself emits nothing");

    // Plain deltas while invalid: dropped on the frozen pre-gap book —
    // no row, no book mutation, counted.
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(1040, 7, &[set(Side::Bid, MID, 99)])
    );
    assert_eq!(ex.book_events_suppressed(), 1);
    assert_eq!(ex.rows_emitted(), 3);
    assert_eq!(
        ex.book().best_bid_qty().map(|q| q.raw()),
        Some(12),
        "book stays frozen at the pre-gap state"
    );
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(1050, 8, &[set(Side::Ask, MID + TICK, 98)])
    );
    assert_eq!(ex.book_events_suppressed(), 2);
    assert_eq!(ex.rows_emitted(), 3);

    // Trades are self-contained observations: still tracked while the
    // book is invalid (they surface in the next emitted row's rate).
    feed!(ex, cfg, scratch, rows, &trade(1060));

    // Restore via a full Replace snapshot (the real-venue contract after
    // a gap): clears + applies + emits like any snapshot.
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &snapshot_large(
            1070,
            9,
            &[set(Side::Bid, MID, 20), set(Side::Ask, MID + TICK, 20)],
        )
    );
    assert!(!ex.book_invalid(), "snapshot restores validity");
    assert_eq!(ex.rows_emitted(), 4);
    assert_eq!(rows[3].ts_ms, 1070, "rows resume exactly at the snapshot");
    assert_eq!(rows[3].mid, rows[0].mid, "mid re-derived from the snapshot");
    assert_eq!(
        rows[3].trade_rate, 1.0,
        "the trade seen during invalidity was tracked"
    );
    assert_eq!(
        ex.book().best_bid_qty().map(|q| q.raw()),
        Some(20),
        "snapshot content replaced the frozen book"
    );

    // Rows resume normally after the restore.
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(1080, 10, &[set(Side::Bid, MID, 21)])
    );
    assert_eq!(ex.rows_emitted(), 5);

    // Second gap; this time an inline Incremental snapshot restores (the
    // synthetic-harness contract — any non-None SnapshotKind re-derives
    // full state by clear-before-apply).
    feed!(ex, cfg, scratch, rows, &gap(1090, 11, 11));
    assert!(ex.book_invalid());
    assert_eq!(ex.gaps_seen(), 2);
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(1100, 12, &[set(Side::Ask, MID + TICK, 5)])
    );
    assert_eq!(ex.book_events_suppressed(), 3);
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &snapshot_inline(
            1110,
            13,
            &[set(Side::Bid, MID, 15), set(Side::Ask, MID + TICK, 15)],
        )
    );
    assert!(!ex.book_invalid());
    assert_eq!(ex.rows_emitted(), 6);
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(1120, 14, &[set(Side::Bid, MID, 16)])
    );
    assert_eq!(ex.rows_emitted(), 7);

    // Totals: collected rows == extractor counter; suppressed events and
    // the gap markers themselves never produced a row.
    assert_eq!(rows.len(), ex.rows_emitted() as usize);
    assert_eq!(rows.len(), 7);
    assert!(
        rows.iter()
            .all(|r| r.ts_ms != 1040 && r.ts_ms != 1050 && r.ts_ms != 1100),
        "no rows from suppressed events"
    );
}

/// N3.3: the linear two-pointer scan must produce IDENTICAL labels to the
/// old per-row binary search — the pre-fix implementation is kept here
/// verbatim as the oracle (duplicate timestamps, clusters, long tails,
/// several horizons including 0 / negative / huge).
fn label_rows_oracle(rows: &[FeatureRow], horizon_ms: i64) -> Vec<LabeledRow> {
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let target = r.ts_ms.saturating_add(horizon_ms.max(0));
        let j = rows.partition_point(|q| q.ts_ms < target);
        if let Some(q) = rows.get(j) {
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

#[test]
fn label_rows_two_pointer_matches_binary_search_oracle() {
    // Hand-built edge cases (sorted non-decreasing — the documented
    // precondition both implementations share).
    let mut jitter: Vec<i64> = (0..60).map(|i| (i * 13) % 97).collect();
    jitter.sort_unstable();
    let ts_sets: Vec<Vec<i64>> = vec![
        vec![5, 5, 5, 9, 9, 20, 20, 21, 100, 100],
        vec![0],
        vec![0, 0, 0],
        (0..50).map(|i| i * 7).collect(),
        jitter,
    ];
    let horizons = [0, 1, 7, 50, 250, 1_000_000, i64::MAX, -5];
    for ts in &ts_sets {
        let rows: Vec<FeatureRow> = ts
            .iter()
            .enumerate()
            .map(|(i, &ms)| FeatureRow {
                ts_ms: ms,
                mid: 100.0 + ((i * 37) % 251) as f64 * 0.01,
                ..FeatureRow::default()
            })
            .collect();
        for h in horizons {
            assert_eq!(
                label_rows(&rows, h),
                label_rows_oracle(&rows, h),
                "mismatch on ts={ts:?} horizon={h}"
            );
        }
    }

    // Larger seeded stream (LCG gaps, non-decreasing by construction) —
    // 2000 rows over a few horizons.
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut ts = Vec::with_capacity(2000);
    let mut t = 0_i64;
    for _ in 0..2000 {
        x = x
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        t += ((x >> 33) % 50) as i64;
        ts.push(t);
    }
    let rows: Vec<FeatureRow> = ts
        .iter()
        .enumerate()
        .map(|(i, &ms)| FeatureRow {
            ts_ms: ms,
            mid: 100.0 + ((i * 91) % 997) as f64 * 0.001,
            ..FeatureRow::default()
        })
        .collect();
    for h in [0, 30, 500] {
        assert_eq!(
            label_rows(&rows, h),
            label_rows_oracle(&rows, h),
            "mismatch on seeded stream horizon={h}"
        );
    }
}

/// N3.3 perf smoke: 100k rows label in well under the 2 s bound even in a
/// debug build (the linear scan is O(N); the old per-row binary search
/// was O(N log N) — archive-scale runs amortize the difference).
#[test]
fn label_rows_100k_perf_smoke() {
    let n = 100_000_i64;
    let rows: Vec<FeatureRow> = (0..n)
        .map(|i| FeatureRow {
            ts_ms: i,
            mid: 100.0 + (i % 1_000) as f64 * 1e-4,
            ..FeatureRow::default()
        })
        .collect();
    let t0 = Instant::now();
    let labeled = label_rows(&rows, 60);
    let elapsed = t0.elapsed();
    assert!(elapsed.as_secs_f64() < 2.0, "100k labels took {elapsed:?}");
    assert_eq!(labeled.len() as i64, n - 60, "last 60 rows have no future");
    assert_eq!(labeled[0].ts_ms, 0);
    assert_eq!(labeled[0].label, (rows[60].mid - rows[0].mid) / rows[0].mid);
    assert_eq!(
        labeled[(n - 61) as usize].ts_ms,
        n - 61,
        "last labeled row is the last with a ≥60 ms future"
    );
}
