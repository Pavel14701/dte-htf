//! Known-answer tests for the streaming features and the purge rule
//! (gates 1–3 of the PR 5 test plan), updated for the **v2 (rework)
//! feature set**: raw volume-decayed OFI (standard CKS sign), CVD with
//! volume-milestone decay, and the review-fix gates Gap
//! invalidation/suppression (N3.2) and the label_rows two-pointer scan
//! (N3.3, oracle + perf smoke).
//!
//! The v1 qty-EMA OFI normalizer tests are GONE by design (the EMA is
//! removed from the extractor); their independent-recomputation discipline
//! carries over to the new two-component (time × volume) decay recurrence.

use core::f64::consts::LN_2;
use dte_alpha::{
    label_rows, purged_walk_forward, FeatureConfig, FeatureExtractor, FeatureRow, LabeledRow,
    WfConfig,
};
use dte_core::book::Side;
use dte_core::events::{
    Aggressor, BookBatch, BookDelta, BookUpdate, FixedVec, SnapshotKind, Trade, Ts, UpdateKind,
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

/// Self-contained public trade with explicit aggressor / qty / price
/// (tracked — and now also CVD/toxicity/volume-clock state — even while
/// the book is invalid).
fn trade(ms: i64, price_raw: i64, qty_raw: i64, aggressor: Option<Aggressor>) -> WireEvent {
    WireEvent::Trade(Trade {
        ts: ts(ms),
        trade_id: 1,
        price: Price::from_raw(price_raw).expect("price > 0"),
        qty: Qty::from_raw(qty_raw).expect("qty >= 0"),
        aggressor,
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
    run_with(&cfg(), events)
}

/// [`run`] with an explicit config (for tests overriding knobs).
fn run_with(cfg: &FeatureConfig, events: &[WireEvent]) -> Vec<FeatureRow> {
    let mut ex = FeatureExtractor::new();
    let mut out = Vec::new();
    let mut scratch = Vec::new();
    for ev in events {
        ex.on_event_into(ev, cfg, &mut scratch);
        out.append(&mut scratch);
    }
    out
}

/// Gate 1 (v2): RAW OFI arithmetic — the pinned v2 event
/// `e = (q_bid − q_bid_prev) − (q_ask − q_ask_prev)` (STANDARD
/// Cont–Kukanov–Stoikov sign: bid build / ask deplete — buy pressure — is
/// POSITIVE; the v1 formula was the negation, so every nonzero v1
/// expectation flips sign here), accumulated RAW in qty units (the v1
/// qty-EMA normalizer is gone), with the two-component per-window decay
/// `acc ← acc · exp(−Δt/τ_w) · exp(−ln2·V/H_w) + e` verified against an
/// independent recomputation (time AND volume factors recomputed in the
/// test; V = tape volume since the previous emitted row).
#[test]
fn ofi_raw_known_answer() {
    // t=1000: seed both best levels 10/10 → e = (10−0) − (10−0) = 0.
    // t=1005: bid qty 10→15 (bid BUILD) → e = (15−10) − (10−10) = +5.
    // t=1005: ask qty 10→6  (ask DEPLETE) → e = (15−15) − (6−10)  = +4.
    //   Same millisecond → dt = 0, no trades yet (V = 0) → decay 1.
    // Trades at t=1020: two prints of 300 lots (tape volume V = 600).
    // t=1030: bid qty 15→3  (bid DEPLETE) → e = (3−15) − (6−6)   = −12.
    //   dt = 25 ms → time decay exp(−25/τ), τ ∈ {10,50,250,1000};
    //   volume decay exp(−ln2·600/H_w), H = config defaults.
    let events = [
        delta(
            1000,
            1,
            &[set(Side::Bid, MID, 10), set(Side::Ask, MID + TICK, 10)],
        ),
        delta(1005, 2, &[set(Side::Bid, MID, 15)]),
        delta(1005, 3, &[set(Side::Ask, MID + TICK, 6)]),
        trade(1020, MID + TICK, 300, Some(Aggressor::Buy)),
        trade(1020, MID + TICK, 300, Some(Aggressor::Sell)),
        delta(1030, 4, &[set(Side::Bid, MID, 3)]),
    ];
    let rows = run(&events);
    assert_eq!(rows.len(), 4, "one row per book event");

    let cfg = cfg();
    // v1 EMA-normalized expectations are gone: the accumulators are RAW.
    // Row 1: e = 0 → all OFI 0 (exact — nothing accumulated).
    let r = rows[0];
    assert_eq!(
        (r.ofi_10, r.ofi_50, r.ofi_250, r.ofi_1000),
        (0.0, 0.0, 0.0, 0.0)
    );

    // Row 2: bid BUILD → e = +5 (v2 pinned sign — v1 expected −5 here),
    // dt = 5 ms, V = 0 → the volume factor is exp(0) = 1 and the prior
    // accumulator is 0, so every window holds exactly +5 (raw units, no
    // normalization).
    let r = rows[1];
    assert_eq!(
        (r.ofi_10, r.ofi_50, r.ofi_250, r.ofi_1000),
        (5.0, 5.0, 5.0, 5.0),
        "raw OFI: bid build is +5 in every window"
    );

    // Row 3: ask DEPLETE (qty 10→6 removes depth — buy-side pressure) →
    // e = +4, dt = 0, V = 0 → pure accumulation.
    let r = rows[2];
    assert_eq!(
        (r.ofi_10, r.ofi_50, r.ofi_250, r.ofi_1000),
        (9.0, 9.0, 9.0, 9.0),
        "raw OFI: ask deplete adds +4 in every window"
    );

    // Row 4: bid DEPLETE (15→3 while ask 6) → e = (3−15) − (6−6) = −12
    // (v2 pinned sign: bid deplete is SELL pressure, negative — the v1
    // test expected +12 here), dt = 25 ms, V = 600 lots → independent
    // per-window recomputation of BOTH decay components.
    let r = rows[3];
    assert_eq!(rows.len(), 4);
    let e3 = -12.0;
    let v = 600.0; // two 300-lot prints since the previous emitted row
    for (got, (tau, half_lots)) in [
        (r.ofi_10, (10.0_f64, cfg.ofi_volume_half_life_lots[0])),
        (r.ofi_50, (50.0_f64, cfg.ofi_volume_half_life_lots[1])),
        (r.ofi_250, (250.0_f64, cfg.ofi_volume_half_life_lots[2])),
        (r.ofi_1000, (1000.0_f64, cfg.ofi_volume_half_life_lots[3])),
    ] {
        let time_factor = (-25.0 / tau).exp();
        let vol_factor = (-LN_2 * v / half_lots).exp();
        let want = 9.0 * time_factor * vol_factor + e3;
        assert!(
            (got - want).abs() < 1e-9,
            "ofi τ={tau} H={half_lots}: got {got}, want {want}"
        );
    }

    // Distinct windows must decay differently: the pre-history (+9) is
    // positive and the fresh event negative, so the FASTEST-decaying
    // window (10 ms time / smallest volume half-life) keeps the LEAST of
    // the positive history → ofi_10 is the smallest, ofi_1000 the largest.
    assert!(
        rows[3].ofi_10 < rows[3].ofi_50,
        "{} < {}",
        rows[3].ofi_10,
        rows[3].ofi_50
    );
    assert!(rows[3].ofi_50 < rows[3].ofi_250);
    assert!(rows[3].ofi_250 < rows[3].ofi_1000);

    // The two prints also surfaced in the unchanged trade-rate slot.
    assert_eq!(rows[3].trade_rate, 2.0, "trade_rate slot unchanged");
}

/// Gate 1b (v2, the rework contract): a BUY aggressor trading at the
/// level consumes the best-ask queue → the next book event depletes the
/// ask → OFI > 0 in every window; a SELL aggressor consuming the best bid
/// → bid deplete → the fresh event pushes OFI DOWN (negative e), visible
/// in the fast window while the slow window still holds the earlier buy.
#[test]
fn ofi_buy_aggressor_at_level_is_positive() {
    let events = [
        delta(
            1000,
            1,
            &[set(Side::Bid, MID, 10), set(Side::Ask, MID + TICK, 10)],
        ),
        // Buy aggressor lifts the ask at t=1010 (the tape print precedes
        // the book update that reflects the consumed queue).
        trade(1010, MID + TICK, 4, Some(Aggressor::Buy)),
        // t=1020: the ask queue 10→6 (4 lots consumed) → e = +4 → the
        // seed accumulator is 0, so every window holds exactly +4 > 0.
        delta(1020, 2, &[set(Side::Ask, MID + TICK, 6)]),
        // Sell aggressor hits the bid at t=1030.
        trade(1030, MID, 3, Some(Aggressor::Sell)),
        // t=1040: the bid queue 10→7 → e = −3; dt = 20, V = 3.
        delta(1040, 3, &[set(Side::Bid, MID, 7)]),
    ];
    let rows = run(&events);
    assert_eq!(rows.len(), 3, "one row per book event");
    let cfg = cfg();

    // BUY aggressor at the level → OFI > 0 in EVERY window (exactly +4:
    // the prior accumulator is 0, so the decay factors drop out).
    let r = rows[1];
    assert_eq!(
        (r.ofi_10, r.ofi_50, r.ofi_250, r.ofi_1000),
        (4.0, 4.0, 4.0, 4.0),
        "buy aggressor at the level → OFI > 0 (v2 contract)"
    );

    // SELL aggressor: e = −3 enters with the exact two-component decay of
    // the prior +4 (dt = 20 ms since the 1020 row, V = 3 lots since it).
    let r = rows[2];
    for (got, (tau, half_lots)) in [
        (r.ofi_10, (10.0_f64, cfg.ofi_volume_half_life_lots[0])),
        (r.ofi_50, (50.0_f64, cfg.ofi_volume_half_life_lots[1])),
        (r.ofi_250, (250.0_f64, cfg.ofi_volume_half_life_lots[2])),
        (r.ofi_1000, (1000.0_f64, cfg.ofi_volume_half_life_lots[3])),
    ] {
        let want = 4.0 * (-20.0 / tau).exp() * (-LN_2 * 3.0 / half_lots).exp() - 3.0;
        assert!(
            (got - want).abs() < 1e-9,
            "sell aggressor τ={tau}: got {got}, want {want}"
        );
    }
    // The fast window forgets the earlier buy quickly → the fresh SELL
    // dominates (OFI < 0); the slow window still holds buy memory (OFI > 0).
    assert!(
        r.ofi_10 < 0.0,
        "fast window: fresh sell pressure dominates ({})",
        r.ofi_10
    );
    assert!(
        r.ofi_1000 > 0.0,
        "slow window: earlier buy pressure still alive ({})",
        r.ofi_1000
    );
}

/// Gate 1c (v2): the OFI volume decay is CONTINUOUS in volume — an
/// accumulator halves after exactly HALF its volume half-life of tape
/// (exp(−ln2·V/H) with V = H → 0.5), unlike the CVD's milestone decay.
/// Time decay is pinned to 1 by keeping dt = 0 (same-millisecond events).
#[test]
fn ofi_volume_decay_halves_at_half_life_lots() {
    let cfg = FeatureConfig {
        // 24 h time constants → the time factor at dt = 0 is exactly 1 and
        // stays ≈ 1 across same-ms events; per-window volume half-lives
        // chosen so one probe hits V = H exactly and another spans the
        // per-window differences.
        ofi_half_life_ms: Some(86_400_000),
        ofi_volume_half_life_lots: [500.0, 1000.0, 2000.0, 4000.0],
        ..FeatureConfig::default()
    };
    let mut ex = FeatureExtractor::new();
    let mut scratch = Vec::new();
    let mut rows: Vec<FeatureRow> = Vec::new();

    // t=0: seed 10/10 → e = 0; then bid build e = +8 at the same ms →
    // every accumulator = 8 (dt = 0, V = 0).
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(
            0,
            1,
            &[set(Side::Bid, MID, 10), set(Side::Ask, MID + TICK, 10)],
        )
    );
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(0, 2, &[set(Side::Bid, MID, 18)])
    );
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (rows[1].ofi_10, rows[1].ofi_1000),
        (8.0, 8.0),
        "seed accumulation, no decay yet"
    );

    // 1000 lots of tape at the same ms (V = 1000), then a no-op book event
    // (set the level to its current value → e = 0, dt = 0) to observe the
    // decayed accumulator: factor = exp(−ln2·V/H_w) per window.
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &trade(0, MID, 600, Some(Aggressor::Buy))
    );
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &trade(0, MID, 400, Some(Aggressor::Sell))
    );
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(0, 3, &[set(Side::Bid, MID, 18)])
    );
    assert_eq!(rows.len(), 3);
    for (got, half_lots) in [
        (rows[2].ofi_10, 500.0),
        (rows[2].ofi_50, 1000.0),
        (rows[2].ofi_250, 2000.0),
        (rows[2].ofi_1000, 4000.0),
    ] {
        let want = 8.0 * (-LN_2 * 1000.0 / half_lots).exp();
        assert!(
            (got - want).abs() < 1e-12,
            "V=1000 H={half_lots}: got {got}, want {want}"
        );
    }
    // V = H = 1000 on the 50 ms window → EXACTLY half.
    assert!((rows[2].ofi_50 - 4.0).abs() < 1e-12, "V = H halves exactly");

    // The volume clock resets per emitted row: the next no-op row (no
    // trades since) keeps the accumulators at their current value.
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &delta(0, 4, &[set(Side::Ask, MID + TICK, 10)])
    );
    assert_eq!(rows.len(), 4);
    assert!(
        (rows[3].ofi_50 - rows[2].ofi_50).abs() < 1e-12,
        "V consumed by the previous row — no further volume decay"
    );
}

/// Gate 2 (v2): CVD — buys lift it, sells lower it, and the volume
/// milestone decay halves it at exactly `cvd_decay_lots` lots of tape;
/// a single oversized print fires multiple milestones (0.5^k) and
/// unmarked trades drive milestones without a direction.
#[test]
fn cvd_known_answer() {
    let cfg = FeatureConfig {
        cvd_decay_lots: 100, // milestone N = 100 lots
        ..FeatureConfig::default()
    };
    let events = [
        delta(
            1000,
            1,
            &[set(Side::Bid, MID, 10), set(Side::Ask, MID + TICK, 10)],
        ),
        // Buys lift CVD: +60 (no milestone yet: 60 < 100), then +40 → the
        // accumulator touches exactly N = 100 → ONE milestone fires →
        // CVD = 100 · 0.5 = 50. The next book event emits it.
        trade(1010, MID + TICK, 60, Some(Aggressor::Buy)),
        trade(1015, MID + TICK, 40, Some(Aggressor::Buy)),
        delta(1020, 2, &[]),
        // Sells lower CVD: −30 (30 lots of milestone credit, no decay).
        trade(1030, MID, 30, Some(Aggressor::Sell)),
        delta(1040, 3, &[]),
        // One oversized print: +250 → CVD = 20 + 250 = 270 before decay;
        // milestone credit 30 + 250 = 280 → floor(280/100) = 2 milestones
        // → ×0.25 → CVD = 67.5, credit 80.
        trade(1050, MID + TICK, 250, Some(Aggressor::Buy)),
        delta(1060, 4, &[]),
        // Unmarked trade: NO direction (CVD unchanged by the add) but its
        // 500 lots still drive milestones: credit 80 + 500 = 580 →
        // 5 milestones → ×0.5^5 → CVD = 67.5 / 32 = 2.109375.
        trade(1070, MID, 500, None),
        delta(1080, 5, &[]),
    ];
    let rows = run_with(&cfg, &events);
    assert_eq!(rows.len(), 5, "one row per book event");

    assert_eq!(rows[0].cvd, 0.0, "no trades yet");
    assert_eq!(
        rows[1].cvd, 50.0,
        "buys lift CVD to exactly N lots → milestone halves it"
    );
    assert_eq!(rows[2].cvd, 20.0, "sells lower CVD");
    assert_eq!(
        rows[3].cvd, 67.5,
        "a 250-lot print through 80-lot credit fires TWO milestones (×0.25)"
    );
    assert_eq!(
        rows[4].cvd, 2.109375,
        "unmarked volume drives milestones without a direction (×0.5^5)"
    );
}

/// Gate 2b (v2): the imbalance slot keeps its v1 semantics
/// (`imbalance_l1` in [−1, 1], symmetric book → 0) — the v1 `imbalance_l3`
/// slot is replaced by `cvd`, which is 0 on a book-only stream.
#[test]
fn imbalance_bounds_and_symmetry() {
    // Symmetric book: imbalance exactly 0, cvd 0 (no trades).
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
    assert_eq!(rows[0].cvd, 0.0, "book-only stream → cvd 0");

    // One-side heavy: bid-heavy → positive, ask-heavy → negative; the
    // sweep runs the full qty range. With both sides always present (a row
    // requires a two-sided book) |imbalance| stays < 1 but reaches the
    // 1-qty extremes: ±499/501 ≈ ±0.996.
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
        min_seen = min_seen.min(r.imbalance_l1);
        max_seen = max_seen.max(r.imbalance_l1);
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
/// exactly `embargo + horizon` away IS included. (Unchanged by the v2
/// feature rework — the slot contract does not touch fold construction.)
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

/// N3.2: a Gap invalidates the book — no rows while invalid, plain deltas
/// are suppressed (counted, book frozen), trade-driven state (rate, CVD,
/// toxicity pending) still tracks; the next snapshot-bearing event
/// (Replace via BookLarge, or the synthetic inline Incremental) restores
/// validity and rows resume; `rows_emitted` totals stay consistent.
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
    // book is invalid — the trade rate AND the CVD surface in the next
    // emitted row; the marked trade's toxicity mark-out stays pending
    // (no mid exists yet).
    feed!(
        ex,
        cfg,
        scratch,
        rows,
        &trade(1060, MID, 5, Some(Aggressor::Buy))
    );
    assert_eq!(ex.toxicity_markout(), None, "no mid yet — mark-out pending");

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
        rows[3].cvd, 5.0,
        "the marked trade during invalidity lifted CVD (no milestone at 5 lots)"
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
    // The 1060 trade's mark-out horizon (1160) never arrives in this
    // stream — it stays pending; no sample was finalized.
    assert_eq!(ex.toxicity_markout_samples(), 0);
    assert_eq!(ex.toxicity_markout(), None);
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
