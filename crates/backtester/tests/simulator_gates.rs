//! Simulator gates (`docs/truth_engine_design.md` §1.5, `HTF_PLAN` II.1).
//!
//! One named test per design gate. All run through the public API
//! (`run_synthetic` / `run_archive`) with scripted strategies — no
//! internal access, so everything asserted here is observable by users.

use std::path::{Path, PathBuf};

use dte_backtester::{
    fee_raw_quote, run_archive, run_synthetic, set_update, Action, EventCtx, OpenOrderView,
    RejectReason, SimConfig, SimEvent, Strategy, SyntheticScenario,
};
use dte_core::book::Side;
use dte_core::events::{
    Aggressor, BookBatch, BookDelta, BookUpdate, FixedVec, FundingSample, RefPrice, SnapshotKind,
    Trade, Ts,
};
use dte_recfmt::{
    crc32, encode_event, event_encoded_len, ChunkHeader, FileHeader, WireEvent, CHUNK_HEADER_SIZE,
    FILE_HEADER_SIZE,
};

/// Base sim time for hand-built scenarios (epoch ns, divisible by 1e9 —
/// grid alignment is exact for 1000 ms return intervals).
const T0: i64 = 1_796_600_000_000_000_000;
/// One millisecond in ns.
const MS: i64 = 1_000_000;

/// Constant-latency config (seed 0): deterministic materialization times
/// for known-answer tests.
fn fixed_latency(ns: u64) -> SimConfig {
    SimConfig {
        latency_ns_fixed: ns,
        latency_seed: 0,
        ..SimConfig::default()
    }
}

fn bid(price_raw: i64, qty_raw: i64) -> BookUpdate {
    set_update(Side::Bid, price_raw, qty_raw)
}

fn ask(price_raw: i64, qty_raw: i64) -> BookUpdate {
    set_update(Side::Ask, price_raw, qty_raw)
}

/// Scripted strategy: emits the `i`-th action list on the `i`-th call and
/// records every context it was shown.
///
/// **Structural honesty gate**: the exhaustive `EventCtx` destructuring
/// below IS the look-ahead protection test — the context is a fixed,
/// closed struct of exactly the documented fields (current event, current
/// book, current position, current open orders, current sim time, next
/// order id). Adding a history/future field (or any other field) breaks
/// this destructure and therefore the build; there is no API to peek
/// beyond `sim_time_ns` because none exists.
#[derive(Default)]
struct Scripted {
    script: Vec<Vec<Action>>,
    sim_times: Vec<i64>,
    event_ts: Vec<i64>,
    open_orders_seen: Vec<Vec<OpenOrderView>>,
    positions_seen: Vec<i64>,
}

impl Scripted {
    fn new(script: Vec<Vec<Action>>) -> Scripted {
        Scripted {
            script,
            ..Default::default()
        }
    }
}

impl Strategy for Scripted {
    fn on_event(&mut self, ctx: &EventCtx<'_>) -> Vec<Action> {
        let EventCtx {
            event,
            book,
            position_raw,
            open_orders,
            sim_time_ns,
            next_order_id,
        } = ctx;
        // Sim time is exactly the current event's time — never beyond it.
        assert_eq!(
            *sim_time_ns,
            event.ts_local_ns(),
            "strategy must never be called with a ts beyond the current event"
        );
        self.sim_times.push(*sim_time_ns);
        self.event_ts.push(event.ts_local_ns());
        self.open_orders_seen.push(open_orders.to_vec());
        self.positions_seen.push(*position_raw);
        std::hint::black_box((book, next_order_id));
        // `sim_times` was pushed above, so len >= 1 — plain index math.
        let call_idx = self.sim_times.len() - 1;
        self.script.get(call_idx).cloned().unwrap_or_default()
    }
}

/// Trivial mid-quoting strategy (determinism / archive / bench driver):
/// on every book event, cancel all and requote ±1 tick around the mid.
struct Quoter;

impl Strategy for Quoter {
    fn on_event(&mut self, ctx: &EventCtx<'_>) -> Vec<Action> {
        let SimEvent::Book { .. } = ctx.event else {
            return Vec::new();
        };
        let Some(mid_x2) = ctx.book.mid_x2_raw() else {
            return Vec::new();
        };
        let mid = mid_x2 / 2;
        if mid <= 200 {
            return Vec::new();
        }
        vec![
            Action::CancelAll,
            Action::PlaceLimit {
                side: Side::Bid,
                price_raw: mid - 100,
                qty_raw: 1_000,
                post_only: true,
            },
            Action::PlaceLimit {
                side: Side::Ask,
                price_raw: mid + 100,
                qty_raw: 1_000,
                post_only: true,
            },
        ]
    }
}

// ---------------------------------------------------------------------------
// Gate 1: FIFO queue depletion (known answer).
// ---------------------------------------------------------------------------

#[test]
fn queue_position_fifo_depletion() {
    let mut sc = SyntheticScenario::new();
    // Venue bid level @1000 with 10 lots; our two orders join behind it.
    sc.push_book(
        T0,
        1,
        SnapshotKind::None,
        vec![bid(1000, 10), ask(1100, 10)],
    );
    sc.push_book(T0 + MS, 2, SnapshotKind::None, vec![bid(1000, 10)]);
    sc.push_trade(T0 + 2 * MS, 3, 1000, 30, Some(Aggressor::Sell));
    sc.push_trade(T0 + 3 * MS, 4, 1000, 200, Some(Aggressor::Sell));

    let script = vec![vec![
        Action::PlaceLimit {
            side: Side::Bid,
            price_raw: 1000,
            qty_raw: 100,
            post_only: true,
        },
        Action::PlaceLimit {
            side: Side::Bid,
            price_raw: 1000,
            qty_raw: 100,
            post_only: true,
        },
    ]];
    let mut strat = Scripted::new(script);
    let report = run_synthetic(sc, &mut strat, &fixed_latency(0)).expect("run");

    // Order 1 rests first (q_ahead = venue qty 10); order 2 rests behind
    // order 1 (q_ahead = venue qty 10 + order 1's 100 = 110 — our own
    // orders are invisible to the feed but physically ahead).
    assert_eq!(strat.open_orders_seen[1].len(), 2);
    assert_eq!(strat.open_orders_seen[1][0].q_ahead, 10);
    assert_eq!(strat.open_orders_seen[1][1].q_ahead, 110);

    // Trade 1 (qty 30): eats the 10 foreign lots, fills 20 of order 1.
    // Trade 2 (qty 200): fills order 1's remaining 80, then 10 of order 2.
    assert_eq!(report.fills.len(), 3);
    let f = &report.fills;
    assert_eq!(
        (f[0].order_id, f[0].qty_raw, f[0].q_ahead_at_fill),
        (1, 20, 10)
    );
    assert_eq!(
        (f[1].order_id, f[1].qty_raw, f[1].q_ahead_at_fill),
        (1, 80, 0)
    );
    assert_eq!(
        (f[2].order_id, f[2].qty_raw, f[2].q_ahead_at_fill),
        (2, 10, 110)
    );
    assert_eq!(report.final_position_raw, 110);
    assert_eq!(report.cancelled, 0);
    assert!(report.rejects.is_empty());
}

// ---------------------------------------------------------------------------
// Gate 2: level delete grants priority.
// ---------------------------------------------------------------------------

#[test]
fn level_delete_grants_priority() {
    let mut sc = SyntheticScenario::new();
    sc.push_book(
        T0,
        1,
        SnapshotKind::None,
        vec![bid(1000, 50), ask(1100, 10)],
    );
    sc.push_book(T0 + MS, 2, SnapshotKind::None, vec![bid(1000, 50)]);
    // The venue level vanishes while we rest: everything ahead of us is
    // gone — we are front of the level.
    sc.push_book(T0 + 2 * MS, 3, SnapshotKind::None, vec![bid(1000, 0)]);
    sc.push_trade(T0 + 3 * MS, 4, 1000, 20, Some(Aggressor::Sell));

    let script = vec![vec![Action::PlaceLimit {
        side: Side::Bid,
        price_raw: 1000,
        qty_raw: 100,
        post_only: true,
    }]];
    let mut strat = Scripted::new(script);
    let report = run_synthetic(sc, &mut strat, &fixed_latency(0)).expect("run");

    // Resting behind 50; after the delete the very next trade at our price
    // fills us immediately (q_ahead was reset to 0).
    assert_eq!(strat.open_orders_seen[2][0].q_ahead, 0);
    assert_eq!(report.fills.len(), 1);
    assert_eq!(
        (report.fills[0].qty_raw, report.fills[0].q_ahead_at_fill),
        (20, 0)
    );
    assert_eq!(report.final_position_raw, 20);
}

// ---------------------------------------------------------------------------
// Gate 3: level re-create resets priority.
// ---------------------------------------------------------------------------

#[test]
fn level_recreate_resets_priority() {
    let mut sc = SyntheticScenario::new();
    sc.push_book(
        T0,
        1,
        SnapshotKind::None,
        vec![bid(1000, 50), ask(1100, 10)],
    );
    sc.push_book(T0 + MS, 2, SnapshotKind::None, vec![bid(1000, 50)]);
    sc.push_book(T0 + 2 * MS, 3, SnapshotKind::None, vec![bid(1000, 0)]); // delete
                                                                          // Re-created with 70 foreign lots: our priority is lost.
    sc.push_book(T0 + 3 * MS, 4, SnapshotKind::None, vec![bid(1000, 70)]);
    sc.push_trade(T0 + 4 * MS, 5, 1000, 20, Some(Aggressor::Sell));
    sc.push_trade(T0 + 5 * MS, 6, 1000, 60, Some(Aggressor::Sell));

    let script = vec![vec![Action::PlaceLimit {
        side: Side::Bid,
        price_raw: 1000,
        qty_raw: 100,
        post_only: true,
    }]];
    let mut strat = Scripted::new(script);
    let report = run_synthetic(sc, &mut strat, &fixed_latency(0)).expect("run");

    // q_ahead reset to the new venue qty (70).
    assert_eq!(strat.open_orders_seen[3][0].q_ahead, 70);
    // Trade of 20 cannot reach us (20 < 70), only eats the queue.
    // Trade of 60: 50 queue lots left, then 10 of ours fill.
    assert_eq!(report.fills.len(), 1);
    assert_eq!(
        (report.fills[0].qty_raw, report.fills[0].q_ahead_at_fill),
        (10, 50)
    );
}

// ---------------------------------------------------------------------------
// Gate 4: cancel-vs-fill race.
// ---------------------------------------------------------------------------

#[test]
fn cancel_vs_fill_race() {
    // Scenario A: the trade lands before the cancel materializes → the
    // fill wins; the cancel removes only the remainder.
    let mut sc = SyntheticScenario::new();
    sc.push_book(T0, 1, SnapshotKind::None, vec![bid(1000, 5), ask(1100, 5)]);
    sc.push_book(T0 + 200_000, 2, SnapshotKind::None, vec![bid(1000, 5)]);
    sc.push_trade(T0 + 250_000, 3, 1000, 10, Some(Aggressor::Sell));
    sc.push_book(T0 + 400_000, 4, SnapshotKind::None, vec![bid(1000, 5)]);
    let script = vec![
        vec![Action::PlaceLimit {
            side: Side::Bid,
            price_raw: 1000,
            qty_raw: 100,
            post_only: true,
        }],
        vec![Action::Cancel { order_id: 1 }],
    ];
    let mut strat = Scripted::new(script);
    let report = run_synthetic(sc, &mut strat, &fixed_latency(100_000)).expect("run");
    assert_eq!(report.fills.len(), 1);
    assert_eq!(report.fills[0].qty_raw, 5);
    assert_eq!(report.cancelled, 1);
    assert_eq!(report.cancel_after_fill, 0);
    assert!(strat.open_orders_seen.last().unwrap().is_empty());

    // Scenario B: the trade fills the order completely before the cancel
    // materializes → the cancel loses the race (`cancel_after_fill`).
    let mut sc = SyntheticScenario::new();
    sc.push_book(T0, 1, SnapshotKind::None, vec![bid(1000, 5), ask(1100, 5)]);
    sc.push_book(T0 + 200_000, 2, SnapshotKind::None, vec![bid(1000, 5)]);
    sc.push_trade(T0 + 250_000, 3, 1000, 200, Some(Aggressor::Sell));
    sc.push_book(T0 + 400_000, 4, SnapshotKind::None, vec![bid(1000, 5)]);
    let script = vec![
        vec![Action::PlaceLimit {
            side: Side::Bid,
            price_raw: 1000,
            qty_raw: 100,
            post_only: true,
        }],
        vec![Action::Cancel { order_id: 1 }],
    ];
    let mut strat = Scripted::new(script);
    let report = run_synthetic(sc, &mut strat, &fixed_latency(100_000)).expect("run");
    assert_eq!(report.fills.len(), 1);
    assert_eq!(report.fills[0].qty_raw, 100);
    assert_eq!(report.cancelled, 0);
    assert_eq!(report.cancel_after_fill, 1);
    assert_eq!(report.final_position_raw, 100);
}

// ---------------------------------------------------------------------------
// Gate 5: post-only reject on cross (+ crossing non-post-only rests — the
// documented v0 rule).
// ---------------------------------------------------------------------------

#[test]
fn post_only_reject_on_cross() {
    let mut sc = SyntheticScenario::new();
    sc.push_book(
        T0,
        1,
        SnapshotKind::None,
        vec![bid(1000, 10), ask(1010, 10)],
    );
    sc.push_book(
        T0 + MS,
        2,
        SnapshotKind::None,
        vec![bid(1000, 10), ask(1010, 10)],
    );
    let script = vec![vec![
        // buy at best ask → crosses → PostOnly reject
        Action::PlaceLimit {
            side: Side::Bid,
            price_raw: 1010,
            qty_raw: 10,
            post_only: true,
        },
        // sell at best bid → crosses → PostOnly reject
        Action::PlaceLimit {
            side: Side::Ask,
            price_raw: 1000,
            qty_raw: 10,
            post_only: true,
        },
        // buy inside the spread → rests
        Action::PlaceLimit {
            side: Side::Bid,
            price_raw: 1005,
            qty_raw: 10,
            post_only: true,
        },
        // buy AT the ask without post-only → rests (v0 rule: no taker path)
        Action::PlaceLimit {
            side: Side::Bid,
            price_raw: 1010,
            qty_raw: 10,
            post_only: false,
        },
        // sell above the ask → rests
        Action::PlaceLimit {
            side: Side::Ask,
            price_raw: 1015,
            qty_raw: 10,
            post_only: true,
        },
    ]];
    let mut strat = Scripted::new(script);
    let report = run_synthetic(sc, &mut strat, &fixed_latency(0)).expect("run");

    let reasons: Vec<RejectReason> = report.rejects.iter().map(|r| r.reason).collect();
    assert_eq!(
        reasons,
        vec![RejectReason::PostOnly, RejectReason::PostOnly]
    );
    assert_eq!(report.rejects[0].ts_ns, T0 + MS);
    // The three survivors rest. The non-post-only buy rests on the BID
    // side at 1010 (v0 rule: no taker path) — there is no bid level at
    // 1010 (1010 is an ask), so it is front of an empty level: q_ahead 0.
    let oo = &strat.open_orders_seen[1];
    assert_eq!(oo.len(), 3);
    assert_eq!((oo[0].order_id, oo[0].q_ahead), (3, 0));
    assert_eq!((oo[1].order_id, oo[1].q_ahead), (4, 0));
    assert_eq!((oo[2].order_id, oo[2].q_ahead), (5, 0));
    assert_eq!(report.final_position_raw, 0);
    assert_eq!(report.fees_total_raw, 0);
}

// ---------------------------------------------------------------------------
// Gate 6: funding applied on the boundary.
// ---------------------------------------------------------------------------

#[test]
fn funding_applied_on_boundary() {
    // Position established at t = 0.7 s, held across the epoch-aligned
    // 1 s boundaries at 1, 2, 3 s. Mid stays at (10_000_000, 10_001_000)
    // → mid_x2 = 20_001_000. rate_e9 = 1_000_000 (0.001).
    // payment = pos·mid_x2·rate / 2e9 = 1e6·20_001_000·1e6 / 2e9
    //         = 10_000_500_000 raw (1e-10 quote) per boundary.
    let mut sc = SyntheticScenario::new();
    sc.push_book(
        T0 + 500 * MS,
        1,
        SnapshotKind::None,
        vec![bid(10_000_000, 10), ask(10_001_000, 10)],
    );
    sc.push_book(
        T0 + 600 * MS,
        2,
        SnapshotKind::None,
        vec![bid(10_000_000, 10)],
    );
    sc.push_trade(
        T0 + 700 * MS,
        3,
        10_000_000,
        1_000_010,
        Some(Aggressor::Sell),
    );
    sc.push_funding(T0 + 750 * MS, 4, 1_000_000);
    sc.push_book(
        T0 + 3_500 * MS,
        5,
        SnapshotKind::None,
        vec![bid(10_000_000, 10)],
    );

    let script = vec![vec![Action::PlaceLimit {
        side: Side::Bid,
        price_raw: 10_000_000,
        qty_raw: 1_000_000,
        post_only: true,
    }]];
    let mut strat = Scripted::new(script.clone());
    let cfg = SimConfig {
        funding_interval_ns: 1_000_000_000,
        ..fixed_latency(50_000)
    };
    let report = run_synthetic(sc, &mut strat, &cfg).expect("run");
    assert_eq!(report.fills.len(), 1);
    assert_eq!(report.final_position_raw, 1_000_000);
    assert_eq!(report.funding_events, 3);
    let per_boundary = 1_000_000i128 * 20_001_000 * 1_000_000 / 2_000_000_000;
    assert_eq!(report.funding_total_raw, 3 * per_boundary);
    assert!(report.funding_total_raw > 0, "long pays a positive rate");

    // Fallback rate: boundaries before any Funding event use the config
    // fallback (here: the whole run has no Funding event at all).
    let mut sc = SyntheticScenario::new();
    sc.push_book(
        T0 + 500 * MS,
        1,
        SnapshotKind::None,
        vec![bid(10_000_000, 10), ask(10_001_000, 10)],
    );
    sc.push_book(
        T0 + 600 * MS,
        2,
        SnapshotKind::None,
        vec![bid(10_000_000, 10)],
    );
    sc.push_trade(
        T0 + 700 * MS,
        3,
        10_000_000,
        1_000_010,
        Some(Aggressor::Sell),
    );
    sc.push_book(
        T0 + 3_500 * MS,
        5,
        SnapshotKind::None,
        vec![bid(10_000_000, 10)],
    );
    let mut strat = Scripted::new(script.clone());
    let cfg = SimConfig {
        funding_interval_ns: 1_000_000_000,
        fallback_funding_rate_e9: 2_000_000,
        ..fixed_latency(50_000)
    };
    let report = run_synthetic(sc, &mut strat, &cfg).expect("run");
    assert_eq!(report.funding_events, 3);
    let per_boundary = 1_000_000i128 * 20_001_000 * 2_000_000 / 2_000_000_000;
    assert_eq!(report.funding_total_raw, 3 * per_boundary);
}

// ---------------------------------------------------------------------------
// Gate 7: exact fee arithmetic.
// ---------------------------------------------------------------------------

#[test]
fn fees_exact_rounding() {
    // Direct known answers of the exact-fraction helper.
    // 500 USDT notional * 2/10000 = 0.1 USDT = 1e9 raw (exact).
    assert_eq!(fee_raw_quote(5_000_000_000_000, 2, 10_000), 1_000_000_000);
    // 9_999·2 = 19_998; half-up of /10_000 rounds 1.9998 → 2 (truncation
    // would give 1 — the gate pins half-up).
    assert_eq!(fee_raw_quote(9_999, 2, 10_000), 2);
    assert_eq!(fee_raw_quote(9_998, 2, 10_000), 2);
    // Exactly 0.5 rounds up; below 0.5 rounds down.
    assert_eq!(fee_raw_quote(2_500, 2, 10_000), 1);
    assert_eq!(fee_raw_quote(2_499, 2, 10_000), 0);
    assert_eq!(fee_raw_quote(0, 2, 10_000), 0);

    // Through the engine: fill of 1.0 @ 5000.0 → notional 5e12 → fee 1e9.
    let mut sc = SyntheticScenario::new();
    sc.push_book(
        T0,
        1,
        SnapshotKind::None,
        vec![bid(5_000_000, 10), ask(5_001_000, 10)],
    );
    sc.push_book(T0 + MS, 2, SnapshotKind::None, vec![bid(5_000_000, 10)]);
    sc.push_trade(T0 + 2 * MS, 3, 5_000_000, 1_000_010, Some(Aggressor::Sell));
    let script = vec![vec![Action::PlaceLimit {
        side: Side::Bid,
        price_raw: 5_000_000,
        qty_raw: 1_000_000,
        post_only: true,
    }]];
    let mut strat = Scripted::new(script);
    let report = run_synthetic(sc, &mut strat, &fixed_latency(0)).expect("run");
    assert_eq!(report.fills.len(), 1);
    assert_eq!(report.fills[0].fee_raw_quote, 1_000_000_000);
    assert_eq!(report.fees_total_raw, 1_000_000_000);

    // Half-up through the engine: fill of 1 unit @ 9_999 raw.
    let mut sc = SyntheticScenario::new();
    sc.push_book(
        T0,
        1,
        SnapshotKind::None,
        vec![bid(9_999, 10), ask(10_009, 10)],
    );
    sc.push_book(T0 + MS, 2, SnapshotKind::None, vec![bid(9_999, 10)]);
    sc.push_trade(T0 + 2 * MS, 3, 9_999, 11, Some(Aggressor::Sell));
    let script = vec![vec![Action::PlaceLimit {
        side: Side::Bid,
        price_raw: 9_999,
        qty_raw: 1,
        post_only: true,
    }]];
    let mut strat = Scripted::new(script);
    let report = run_synthetic(sc, &mut strat, &fixed_latency(0)).expect("run");
    assert_eq!(report.fills[0].fee_raw_quote, 2);
    assert_eq!(report.fees_total_raw, 2);
}

// ---------------------------------------------------------------------------
// Gate 8: look-ahead impossible (structural + runtime).
// ---------------------------------------------------------------------------

#[test]
fn lookahead_impossible() {
    // Structural half: `Scripted::on_event` exhaustively destructures
    // `EventCtx` — the compile of THIS test proves the context is exactly
    // the documented field set (no history buffer, no future buffer, no
    // peek API to attach to).
    // Runtime half: the sim must never show a sim time beyond the current
    // event — asserted on every callback (equality, which is stronger).
    let scenario = SyntheticScenario::flash_crash();
    let mut strat = Scripted::new(Vec::new());
    let report = run_synthetic(scenario.clone(), &mut strat, &SimConfig::default()).expect("run");
    let _ = &report.fills; // report shape is irrelevant here
    assert_eq!(
        strat.sim_times.len(),
        scenario.len(),
        "strategy called once per stream event"
    );
    assert_eq!(strat.sim_times, strat.event_ts);
    // Monotone sim time.
    for w in strat.sim_times.windows(2) {
        assert!(w[0] <= w[1], "sim time regressed");
    }
    assert_eq!(
        strat.sim_times.last().copied(),
        scenario.events().last().map(|e| e.ts_local_ns())
    );
}

// ---------------------------------------------------------------------------
// Gate 9: bit-for-bit determinism on a synthetic ARCHIVE (wire file).
// ---------------------------------------------------------------------------

/// xorshift64* — same PRNG convention as the workspace harnesses.
struct Xorshift(u64);

impl Xorshift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// ≥ 500 mixed events: book churn (sets + deletes), alternating prints,
/// funding and ref-price samples.
fn gen_mixed(n: usize) -> SyntheticScenario {
    let mut rng = Xorshift(0xD7E_0002);
    let mut sc = SyntheticScenario::with_capacity(n);
    let mid = 50_000_000i64;
    let tick = 100i64;
    let mut seq = 1u64;
    sc.push_book(
        T0,
        seq,
        SnapshotKind::None,
        (1..=5)
            .flat_map(|k| vec![bid(mid - k * tick, 200), ask(mid + k * tick, 200)])
            .collect(),
    );
    seq += 1;
    for i in 0..(n as i64 - 1) {
        let ts = T0 + (i + 1) * MS;
        match rng.below(10) {
            0 => sc.push_funding(ts, seq, 50_000 + rng.below(50_000) as i64),
            1 => sc.push_ref_price(ts, seq, mid + 200, mid + 300),
            2 | 3 => {
                let (price, agg) = if i % 2 == 0 {
                    (mid + tick, Aggressor::Buy)
                } else {
                    (mid - tick, Aggressor::Sell)
                };
                // Prints big enough to sweep a resting quote through the
                // venue level (the determinism gate needs actual fills).
                sc.push_trade(ts, seq, price, 50 + rng.below(1500) as i64, Some(agg));
            }
            _ => {
                let mut updates = Vec::new();
                let count = 1 + rng.below(3) as usize;
                for _ in 0..count {
                    let is_bid = rng.below(2) == 0;
                    let side = if is_bid { Side::Bid } else { Side::Ask };
                    let off = tick * (1 + rng.below(4) as i64);
                    let price = if is_bid { mid - off } else { mid + off };
                    if rng.below(6) == 0 {
                        updates.push(set_update(side, price, 0));
                    } else {
                        updates.push(set_update(side, price, 10 + rng.below(200) as i64));
                    }
                }
                sc.push_book(ts, seq, SnapshotKind::None, updates);
            }
        }
        seq += 1;
    }
    sc
}

/// Project a `SimEvent` back onto the wire (test helper: generated events
/// use `SnapshotKind::None`, which legally rides inline `Book`).
fn to_wire(ev: &SimEvent, ts_ns: i64) -> WireEvent {
    let ts = Ts {
        exchange_ms: ts_ns / 1_000_000,
        push_ms: ts_ns / 1_000_000,
        local_ns: ts_ns,
    };
    match ev {
        SimEvent::Book {
            seq,
            snapshot,
            updates,
            ..
        } => {
            if *snapshot == SnapshotKind::None {
                let mut v = FixedVec::new();
                for u in updates {
                    assert!(v.push(*u), "inline window overflow in test generator");
                }
                WireEvent::Book(BookDelta {
                    ts,
                    seq: *seq,
                    cross_seq: *seq,
                    snapshot: *snapshot,
                    updates: v,
                })
            } else {
                WireEvent::BookLarge(Box::new(BookBatch {
                    ts,
                    seq: *seq,
                    cross_seq: *seq,
                    snapshot: *snapshot,
                    updates: updates.clone().into_boxed_slice(),
                }))
            }
        }
        SimEvent::Trade {
            price,
            qty,
            aggressor,
            ..
        } => WireEvent::Trade(Trade {
            ts,
            trade_id: 0,
            price: *price,
            qty: *qty,
            aggressor: *aggressor,
        }),
        SimEvent::Funding { rate_e9, .. } => WireEvent::Funding(FundingSample {
            ts,
            rate_e9: *rate_e9,
        }),
        SimEvent::RefPrice {
            mark_raw,
            index_raw,
            ..
        } => WireEvent::RefPrice(RefPrice {
            ts,
            mark_raw: *mark_raw,
            index_raw: *index_raw,
        }),
    }
}

/// Write a single-chunk `.dte` archive (FileHeader + ChunkHeader + CRC'd
/// payload) into `dir`.
fn write_archive(dir: &Path, name: &str, events: &[SimEvent]) -> PathBuf {
    let mut payload = Vec::new();
    let mut first_seq = 0u64;
    let mut last_seq = 0u64;
    let mut seen_seq = false;
    for ev in events {
        let wire = to_wire(ev, ev.ts_local_ns());
        if ev.seq() != 0 {
            if !seen_seq {
                first_seq = ev.seq();
                seen_seq = true;
            }
            last_seq = ev.seq();
        }
        let mut buf = vec![0u8; event_encoded_len(&wire)];
        let n = encode_event(&wire, &mut buf).expect("encode");
        payload.extend_from_slice(&buf[..n]);
    }
    let chunk = ChunkHeader {
        first_seq,
        last_seq,
        event_count: events.len() as u32,
        chunk_parser_version: 1,
        reserved: 0,
        payload_len: payload.len() as u32,
        crc32: crc32(&payload),
    };
    let mut file = vec![0u8; FILE_HEADER_SIZE];
    FileHeader::new(T0, 1, 1, 1, 1)
        .encode(&mut file)
        .expect("header fits");
    let mut chunk_buf = vec![0u8; CHUNK_HEADER_SIZE];
    chunk.encode(&mut chunk_buf).expect("chunk header fits");
    file.extend_from_slice(&chunk_buf);
    file.extend_from_slice(&payload);
    let path = dir.join(name);
    std::fs::write(&path, &file).expect("write archive");
    path
}

#[test]
fn determinism_same_archive_same_fills() {
    let scenario = gen_mixed(600);
    assert!(scenario.len() >= 500, "gate requires a ≥500-event archive");

    let dir = std::env::temp_dir().join(format!("dte_backtester_det_{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("temp dir");
    let path = write_archive(&dir, "mixed.dte", scenario.events());
    let files = vec![path.clone()];

    let mut s1 = Quoter;
    let r1 = run_archive(&files, &mut s1, &SimConfig::default()).expect("run 1");
    let mut s2 = Quoter;
    let r2 = run_archive(&files, &mut s2, &SimConfig::default()).expect("run 2");

    assert_eq!(
        r1.fills_digest(),
        r2.fills_digest(),
        "fills digest diverged"
    );
    assert_eq!(r1, r2, "reports diverged between identical runs");
    assert!(
        !r1.fills.is_empty(),
        "determinism input should produce fills"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Gate 10: real-archive replay (env-gated, skips silently).
// ---------------------------------------------------------------------------

#[test]
fn archive_replay_uses_real_data() {
    let Ok(root) = std::env::var("DTE_ARCHIVE_DIR") else {
        return; // no archives configured: skip silently
    };
    let root = PathBuf::from(root);

    // Group .dte files by immediate subdirectory (sym1/, sym2/, ...);
    // recorder file names sort temporally (design R7) — sort them.
    let mut groups: Vec<(String, Vec<PathBuf>)> = Vec::new();
    let mut push_group = |name: String, dir: &Path| {
        let mut files: Vec<PathBuf> = Vec::new();
        if let Ok(rd) = std::fs::read_dir(dir) {
            for e in rd.flatten() {
                let p = e.path();
                if p.extension().is_some_and(|x| x == "dte") {
                    files.push(p);
                }
            }
        }
        files.sort();
        if !files.is_empty() {
            groups.push((name, files));
        }
    };
    let mut have_subdir = false;
    if let Ok(rd) = std::fs::read_dir(&root) {
        for e in rd.flatten() {
            if e.path().is_dir() {
                have_subdir = true;
                let name = e.file_name().to_string_lossy().into_owned();
                push_group(name, &e.path());
            }
        }
    }
    if !have_subdir {
        push_group(String::from("<root>"), &root);
    }
    assert!(!groups.is_empty(), "DTE_ARCHIVE_DIR set but no .dte found");

    for (name, files) in &groups {
        let mut s1 = Quoter;
        let r1 = run_archive(files, &mut s1, &SimConfig::default())
            .unwrap_or_else(|e| panic!("{name}: real-archive run 1 failed: {e}"));
        let mut s2 = Quoter;
        let r2 = run_archive(files, &mut s2, &SimConfig::default())
            .unwrap_or_else(|e| panic!("{name}: real-archive run 2 failed: {e}"));
        assert_eq!(
            r1.fills_digest(),
            r2.fills_digest(),
            "{name}: digest diverged"
        );
        assert_eq!(r1, r2, "{name}: reports diverged");
    }
}

// ---------------------------------------------------------------------------
// Gate 11: flash-crash stress preset.
// ---------------------------------------------------------------------------

#[test]
fn synthetic_flash_crash_scenario() {
    struct CrashBuyer {
        placed: bool,
    }
    impl Strategy for CrashBuyer {
        fn on_event(&mut self, ctx: &EventCtx<'_>) -> Vec<Action> {
            if self.placed {
                return Vec::new();
            }
            let Some(bb) = ctx.book.best_bid() else {
                return Vec::new();
            };
            self.placed = true;
            vec![Action::PlaceLimit {
                side: Side::Bid,
                price_raw: bb.raw(),
                qty_raw: 1_000_000,
                post_only: true,
            }]
        }
    }

    let scenario = SyntheticScenario::flash_crash();
    let mut strat = CrashBuyer { placed: false };
    let report = run_synthetic(scenario, &mut strat, &SimConfig::default()).expect("run");

    // Filled before the crash (the 3 ms sell print sweeps our resting bid).
    assert_eq!(report.fills.len(), 1);
    let entry = report.fills[0].price_raw;
    assert_eq!(report.final_position_raw, 1_000_000);
    // Mark-out sanity: the crash (500 ticks) overshoots the recovery
    // (250 ticks), so the position is marked well below entry and the
    // equity (mark + fees) is honestly negative.
    assert_eq!(entry, 49_999_900);
    let final_best_bid = 49_974_900; // recovery ladder's best bid
    assert!(entry > final_best_bid);
    let equity_x2 = report.equity_curve.last().expect("final sample").1;
    assert!(
        equity_x2 < 0,
        "flash-crash loss + fees must show, got {equity_x2}"
    );
    // No panic anywhere above; fees were charged on the fill.
    assert!(report.fees_total_raw > 0);
}

// ---------------------------------------------------------------------------
// Gate 12: rate limit rejects.
// ---------------------------------------------------------------------------

#[test]
fn rate_limit_rejects() {
    let mut sc = SyntheticScenario::new();
    for k in 0..6 {
        sc.push_book(
            T0 + k * MS,
            (k + 1) as u64,
            SnapshotKind::None,
            vec![bid(1000, 10), ask(1100, 10)],
        );
    }
    // Place on every event; budget 2 actions per sim second → the first
    // two materialize, everything after is RateLimited.
    let script: Vec<Vec<Action>> = (0..6)
        .map(|_| {
            vec![Action::PlaceLimit {
                side: Side::Bid,
                price_raw: 1000,
                qty_raw: 100,
                post_only: true,
            }]
        })
        .collect();
    let mut strat = Scripted::new(script);
    let cfg = SimConfig {
        max_actions_per_sec: 2,
        ..fixed_latency(0)
    };
    let report = run_synthetic(sc, &mut strat, &cfg).expect("run");

    let limited = report
        .rejects
        .iter()
        .filter(|r| r.reason == RejectReason::RateLimited)
        .count();
    assert_eq!(limited, 3, "actions 3..5 must be throttled");
    assert!(report
        .rejects
        .iter()
        .all(|r| r.reason == RejectReason::RateLimited));
    // Exactly the first two orders rest.
    assert_eq!(strat.open_orders_seen.last().unwrap().len(), 2);
    assert_eq!(report.fills.len(), 0);
}

// ---------------------------------------------------------------------------
// Gate 13: Sharpe known answers.
// ---------------------------------------------------------------------------

#[test]
fn equity_sharpe_known_answer() {
    // Part 1 — consistently positive returns with non-zero variance:
    // hold 1.0 units long while the mid climbs 1 tick per 1 s interval.
    // Analytic equity_x2 at grid point k (1..=20): 160_000_000 + 200_000_000·k
    // (entry fee −40_000_000·2 included). Expected Sharpe computed from the
    // ANALYTIC curve with the documented formula — a true known answer.
    let mut sc = SyntheticScenario::new();
    sc.push_book(
        0,
        1,
        SnapshotKind::None,
        vec![bid(100_000, 5), ask(100_200, 5)],
    );
    sc.push_book(2 * MS, 2, SnapshotKind::None, vec![bid(100_000, 5)]);
    sc.push_trade(3 * MS, 3, 100_000, 2_000_000, Some(Aggressor::Sell));
    for k in 1..=20i64 {
        sc.push_book(
            k * 1_000_000_000,
            (k + 3) as u64,
            SnapshotKind::None,
            vec![
                bid(100_000 + (k - 1) * 100, 0),
                ask(100_200 + (k - 1) * 100, 0),
                bid(100_000 + k * 100, 5),
                ask(100_200 + k * 100, 5),
            ],
        );
    }
    let script = vec![vec![Action::PlaceLimit {
        side: Side::Bid,
        price_raw: 100_000,
        qty_raw: 1_000_000,
        post_only: true,
    }]];
    let mut strat = Scripted::new(script);
    let report = run_synthetic(sc, &mut strat, &fixed_latency(50_000)).expect("run");

    // Curve equals the analytic step: mid_x2 = 200_200 + 200k, pos 1e6,
    // cost 2e11, fee 2e7 → equity_x2 = −4e7 + 2e8·k + 2e8 = 160e6·... :
    let analytic: Vec<(i64, i128)> = (1..=20i64)
        .map(|k| {
            let mid_x2 = 200_200 + 200 * k;
            let eq = -2 * 20_000_000i128 + 1_000_000i128 * mid_x2 as i128 - 200_000_000_000i128;
            (k * 1_000_000_000, eq)
        })
        .collect();
    assert_eq!(report.equity_curve.len(), analytic.len());
    assert_eq!(
        report.equity_curve, analytic,
        "equity curve must match the analytic mark-to-mid"
    );

    // Documented formula, mirrored from the report's own doc.
    let returns: Vec<f64> = analytic
        .windows(2)
        .filter(|w| w[0].1 > 0)
        .map(|w| (w[1].1 - w[0].1) as f64 / w[0].1 as f64)
        .collect();
    let n = returns.len();
    assert!(n >= 2);
    let mean: f64 = returns.iter().sum::<f64>() / n as f64;
    let var: f64 = returns.iter().map(|r| (r - mean) * (r - mean)).sum::<f64>() / (n - 1) as f64;
    let std = var.sqrt();
    assert!(std > 0.0, "part 1 must have non-zero variance");
    let ppy: f64 = 31_536_000_000.0 / 1000.0;
    let expected = (mean / std * ppy.sqrt() * 1000.0).round() as i64;
    assert!(expected > 0);
    assert_eq!(
        report.sharpe_x1000, expected,
        "sharpe must equal the analytic value"
    );

    // Part 2 — constant equity (zero variance) → Sharpe 0. Fill once for
    // a non-zero constant equity, then a flat market for 20 s.
    let mut sc = SyntheticScenario::new();
    sc.push_book(
        0,
        1,
        SnapshotKind::None,
        vec![bid(100_000, 5), ask(100_200, 5)],
    );
    sc.push_book(2 * MS, 2, SnapshotKind::None, vec![bid(100_000, 5)]);
    sc.push_trade(3 * MS, 3, 100_000, 2_000_000, Some(Aggressor::Sell));
    for k in 1..=20i64 {
        sc.push_book(
            k * 1_000_000_000,
            (k + 3) as u64,
            SnapshotKind::None,
            vec![bid(100_000, 5), ask(100_200, 5)],
        );
    }
    let script = vec![vec![Action::PlaceLimit {
        side: Side::Bid,
        price_raw: 100_000,
        qty_raw: 1_000_000,
        post_only: true,
    }]];
    let mut strat = Scripted::new(script);
    let report = run_synthetic(sc, &mut strat, &fixed_latency(50_000)).expect("run");
    // Every return is exactly 0 → std == 0 → the guard fires.
    let eqs: Vec<i128> = report.equity_curve.iter().map(|(_, e)| *e).collect();
    assert!(
        eqs.windows(2).all(|w| w[0] == w[1]),
        "equity must be constant"
    );
    assert_ne!(eqs[0], 0, "equity should be non-zero (fees vs unrealized)");
    assert_eq!(report.sharpe_x1000, 0, "zero variance must yield Sharpe 0");
}
