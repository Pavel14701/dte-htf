//! `dte-runner` pipeline gates (`docs/runner_design.md` — Гейты 1–5).
//!
//! All tests are offline: [`ScriptedSource`] replays a fixed
//! [`FeedItem`] script through the exact production pipeline code
//! ([`Pipeline::with_sources`]), so every run is deterministic and
//! seconds-fast — no network, no threads, no wall-clock decisions.
//!
//! Manual-path gates run the [`NoOpStrategy`] stage instead
//! ([`Pipeline::with_strategies`]): the production `SignalStrategy`
//! reconciles resting orders against its current regime every book event
//! and cancels *all* of them in Flat — which would erase the manual
//! orders under test before their in-stream fills.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use dte_alpha::lin::{ModelKind, RidgeModel};
use dte_core::book::Side;
use dte_core::events::{
    Aggressor, BookDelta, BookUpdate, FeedEvent, FixedVec, SnapshotKind, Ts, UpdateKind,
};
use dte_core::fixed::{Price, Qty};
use dte_runner::pipeline::{
    NoOpStrategy, Pipeline, PipelineConfig, PipelineError, RunMode, ScriptedSource, STOP_FILE_NAME,
};
use dte_venue::{DisconnectReason, FeedItem};

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

/// Unique temp directory per test (no external deps — process id + counter).
fn temp_root(tag: &str) -> PathBuf {
    static UNIQ: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "dte-runner-gates-{}-{}-{}",
        tag,
        std::process::id(),
        UNIQ.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("create temp root");
    dir
}

/// Aligned timestamps: `local_ns = ms × 1e6` so the strategy's
/// `wire_from_sim` ms-floor matches the wire `exchange_ms` exactly.
fn ts(ms: i64) -> Ts {
    Ts {
        exchange_ms: ms,
        push_ms: ms,
        local_ns: ms * 1_000_000,
    }
}

fn upd(side: Side, price_raw: i64, qty_raw: i64) -> BookUpdate {
    BookUpdate {
        side,
        price: Price::from_raw(price_raw).expect("valid price"),
        kind: UpdateKind::Set(Qty::from_raw(qty_raw).expect("valid qty")),
    }
}

/// One inline book event: absolute `Set` updates at the given levels.
fn book_item(ms: i64, seq: u64, bids: &[(i64, i64)], asks: &[(i64, i64)]) -> FeedItem {
    let mut updates: FixedVec<BookUpdate, 16> = FixedVec::new();
    for &(p, q) in bids {
        assert!(updates.push(upd(Side::Bid, p, q)), "fixture overflow");
    }
    for &(p, q) in asks {
        assert!(updates.push(upd(Side::Ask, p, q)), "fixture overflow");
    }
    FeedItem::Market(FeedEvent::Book(BookDelta {
        ts: ts(ms),
        seq,
        cross_seq: seq,
        snapshot: SnapshotKind::None,
        updates,
    }))
}

/// One public trade (sell aggressor — hits bids).
fn trade_item(ms: i64, price_raw: i64, qty_raw: i64) -> FeedItem {
    FeedItem::Market(FeedEvent::Trade(dte_core::events::Trade {
        ts: ts(ms),
        trade_id: ms as u64,
        price: Price::from_raw(price_raw).expect("valid price"),
        qty: Qty::from_raw(qty_raw).expect("valid qty"),
        aggressor: Some(Aggressor::Sell),
    }))
}

/// Two-sided book around mid 47_684_500 (bid qty ≫ ask qty → positive
/// imbalance_l1 = 0.5 → the biased model emits a buy signal).
const BIDS: [(i64, i64); 1] = [(47_684_000, 30_000)];
const ASKS: [(i64, i64); 1] = [(47_685_000, 10_000)];

/// Model with `predict = imbalance_l1` (feature index 4): weights zero
/// except `w[imbalance_l1] = 1`, zero mean/unit std — a deterministic
/// stand-in for a trained ridge on the 8 dte-alpha features.
fn biased_model() -> RidgeModel {
    let mut weights = vec![0.0; 8];
    weights[4] = 1.0;
    RidgeModel {
        weights,
        intercept: 0.0,
        col_mean: vec![0.0; 8],
        col_std: vec![1.0; 8],
        kind: ModelKind::Ridge,
    }
}

/// Paper config for one symbol; `qty_per_quote_raw = 0` keeps the
/// default quoting stage silent so gate tests isolate the manual path
/// (manual-path tests additionally run the [`NoOpStrategy`] stage).
/// Watchdog fields stay at their defaults (OFF — bit-identical legacy
/// behavior); the explicit literals mirror the contract defaults.
fn cfg_for(dir: &Path, max_drawdown_pct: f64, qty_per_quote_raw: i64) -> PipelineConfig {
    PipelineConfig {
        data_dir: dir.to_path_buf(),
        symbols: vec!["BTCUSDT".to_string()],
        testnet: true,
        mode: RunMode::Paper,
        delta_raw: 500,
        position_cap_raw: 20_000,
        qty_per_quote_raw,
        signal_threshold_raw: 100.0,
        alpha: 1.0,
        max_drawdown_pct,
        max_file_bytes: 1024 * 1024,
        watchdog_addr: None,
        watchdog_hb_ms: 250,
    }
}

fn scripted(items: Vec<FeedItem>) -> (String, ScriptedSource) {
    ("BTCUSDT".to_string(), ScriptedSource::new(items))
}

// ---------------------------------------------------------------------------
// Gate 5 — signal → quote → fill full cycle (paper)
// ---------------------------------------------------------------------------

/// Gate 5: pipeline_paper_cycle — features → signal → QuoteBid placement →
/// paper fill on a crossing trade → position update; stats populated;
/// control-plane items recorded and counted without effect.
#[test]
fn pipeline_paper_cycle() {
    let dir = temp_root("paper-cycle");
    let items = vec![
        book_item(1_000, 1, &BIDS, &ASKS), // row 1: imb 0.5 → QuoteBid, place bid
        book_item(1_020, 2, &BIDS, &ASKS), // row 2: exact requote match — keep
        trade_item(1_040, 47_684_000, 6_000), // fills the bid 5000/5000 → pos +5000
        book_item(1_060, 3, &BIDS, &ASKS), // row 3: hysteresis holds QuoteBid → replace bid
        FeedItem::Disconnected {
            reason: DisconnectReason::ConnectionLost,
        }, // control plane: counter only
    ];
    let (name, source) = scripted(items);
    let mut pipe =
        Pipeline::with_sources(cfg_for(&dir, 1e9, 5_000), vec![(name, source)]).expect("pipeline");
    pipe.set_model(&biased_model());

    let stats = pipe.poll_cycle().expect("cycle");

    assert_eq!(stats.events_processed, 5, "every polled item counts");
    assert_eq!(stats.signals_emitted, 3, "one row per book event");
    assert_eq!(
        stats.orders_placed, 2,
        "initial QuoteBid bid + replacement after the fill"
    );
    assert_eq!(stats.orders_rejected, 0);
    assert_eq!(stats.risk_blocks, 0);
    assert_eq!(stats.oms_errors, 0);
    assert_eq!(
        pipe.position_raw("BTCUSDT"),
        Some(5_000),
        "paper fill moved the position"
    );
    assert_eq!(
        pipe.last_signal_frac("BTCUSDT"),
        Some(0.5),
        "imbalance_l1 through the biased model"
    );
    assert_eq!(pipe.is_killed("BTCUSDT"), Some(false));
    assert!(pipe.shutdown().is_ok(), "recorders finalize cleanly");
}

// ---------------------------------------------------------------------------
// Gate 2 — risk check blocks at the position cap
// ---------------------------------------------------------------------------

/// Gate 2: risk_blocks_at_cap — with the position at the cap, the
/// first-line gate ([`dte_risk::check_place`]) blocks the next buy: counted
/// in `risk_blocks`, no order reaches the ledger. The manual orders are
/// placed **in-stream** (before the fill cycle) under the [`NoOpStrategy`]
/// stage, so they survive the book-only events between placement and fill —
/// the production quoting stage would cancel them (Flat regime).
#[test]
fn risk_blocks_at_cap() {
    let dir = temp_root("risk-cap");
    let items = vec![
        book_item(1_000, 1, &BIDS, &ASKS),
        // Book-only events after the placements: the resting manual orders
        // must survive them untouched (a cancel here would erase the fills).
        book_item(1_010, 2, &BIDS, &ASKS),
        book_item(1_020, 3, &BIDS, &ASKS),
        // One trade per manual order, FIFO: each fills exactly one resting
        // bid 5000/5000 at the order price.
        trade_item(1_030, 47_684_000, 5_000),
        trade_item(1_050, 47_684_000, 5_000),
        trade_item(1_070, 47_684_000, 5_000),
        trade_item(1_090, 47_684_000, 5_000),
    ];
    let mut pipe = Pipeline::with_strategies(
        cfg_for(&dir, 1e9, 0), // kill gate off; NoOp stage: manual path only
        vec![scripted(items)],
        vec![NoOpStrategy],
    )
    .expect("pipeline");

    // Build the position to the cap: 4 × 5_000 manual buys placed
    // in-stream, each filled by one scripted trade at the order price.
    for i in 0..4u64 {
        let id = pipe
            .place_manual("BTCUSDT", &format!("m{i}"), Side::Bid, 47_684_000, 5_000)
            .expect("manual place within limits");
        assert_eq!(id, i + 1, "ledger ids are monotone");
    }
    pipe.poll_cycle().expect("fill cycle");
    assert_eq!(
        pipe.position_raw("BTCUSDT"),
        Some(20_000),
        "4 in-stream manual fills survived the book-only events and applied"
    );

    let stats = pipe.stats();
    assert_eq!(stats.orders_placed, 4);
    assert_eq!(stats.orders_rejected, 0);
    assert_eq!(stats.risk_blocks, 0);
    assert_eq!(stats.oms_errors, 0);

    // At the cap: the 5th buy would take |pos| to 25_000 > 20_000 → blocked.
    let blocked = pipe.place_manual("BTCUSDT", "m4", Side::Bid, 47_684_000, 5_000);
    assert!(
        matches!(blocked, Err(PipelineError::RiskBlocked(_))),
        "expected a risk block, got {blocked:?}"
    );

    assert_eq!(pipe.stats().risk_blocks, 1, "the blocked order is counted");
    assert_eq!(pipe.stats().orders_placed, 4, "no order reached the ledger");
    assert_eq!(pipe.position_raw("BTCUSDT"), Some(20_000));
    // Reducing flow is never blocked (a risk gate must not block de-risking).
    assert!(pipe
        .place_manual("BTCUSDT", "m5", Side::Ask, 47_685_000, 5_000)
        .is_ok());
    assert_eq!(pipe.stats().risk_blocks, 1);
    pipe.shutdown().expect("shutdown");
}

// ---------------------------------------------------------------------------
// Gate 3 — OMS rejects duplicate clOrdId
// ---------------------------------------------------------------------------

/// Gate 3: oms_rejects_duplicate — the same `clOrdId` placed twice is
/// refused by the ledger's idempotency index and counted in `oms_errors`;
/// the original order stands untouched.
#[test]
fn oms_rejects_duplicate() {
    let dir = temp_root("oms-dup");
    let mut pipe = Pipeline::with_sources(
        cfg_for(&dir, 1e9, 0),
        vec![scripted(vec![book_item(1_000, 1, &BIDS, &ASKS)])],
    )
    .expect("pipeline");
    pipe.poll_cycle().expect("seed book");

    let first = pipe.place_manual("BTCUSDT", "dup-1", Side::Bid, 47_684_000, 1_000);
    assert!(first.is_ok(), "first place must succeed");
    let second = pipe.place_manual("BTCUSDT", "dup-1", Side::Ask, 47_685_000, 2_000);
    assert!(
        matches!(
            second,
            Err(PipelineError::Oms(dte_oms::OmsError::DuplicateClOrdId))
        ),
        "expected DuplicateClOrdId, got {second:?}"
    );

    let stats = pipe.stats();
    assert_eq!(stats.orders_placed, 1, "no phantom second order");
    assert_eq!(stats.oms_errors, 1, "the duplicate is counted");
    assert_eq!(pipe.position_raw("BTCUSDT"), Some(0));
    pipe.shutdown().expect("shutdown");
}

// ---------------------------------------------------------------------------
// Gate 4 — recorder writes everything
// ---------------------------------------------------------------------------

/// Gate 4: recorder_writes_events — every market item of the run lands in
/// the archive as wire records; after `shutdown()` the symbol directory
/// contains `.dte` data files (plus `.idx` sidecars).
#[test]
fn recorder_writes_events() {
    let dir = temp_root("recorder");
    let items = vec![
        book_item(1_000, 1, &BIDS, &ASKS),
        book_item(1_020, 2, &BIDS, &ASKS),
        trade_item(1_040, 47_684_000, 6_000),
    ];
    let mut pipe =
        Pipeline::with_sources(cfg_for(&dir, 1e9, 0), vec![scripted(items)]).expect("pipeline");
    pipe.poll_cycle().expect("cycle");
    pipe.shutdown().expect("close archives");

    let sym_dir = dir.join("BTCUSDT");
    let mut dte = 0;
    let mut idx = 0;
    for entry in std::fs::read_dir(&sym_dir).expect("symbol archive dir exists") {
        let name = entry.expect("dir entry").file_name();
        let name = name.to_string_lossy().into_owned();
        if name.ends_with(".dte") {
            dte += 1;
        }
        if name.ends_with(".idx") {
            idx += 1;
        }
    }
    assert!(
        dte >= 1,
        "at least one .dte data file expected in {sym_dir:?}"
    );
    assert!(idx >= 1, "shutdown must write the .idx sidecar");
}

// ---------------------------------------------------------------------------
// Gate 1 — pipeline deterministic
// ---------------------------------------------------------------------------

/// Gate 1: determinism_smoke — the same scripted input, the same model and
/// config produce bit-identical [`PipelineStats`] (and position/signal)
/// across independent runs. Decision state consumes no wall clock: fills,
/// kill switch and stats are pure functions of the event stream.
#[test]
fn determinism_smoke() {
    let items = || {
        vec![
            book_item(1_000, 1, &BIDS, &ASKS),
            book_item(1_020, 2, &[(47_684_000, 25_000)], &ASKS),
            trade_item(1_040, 47_684_000, 6_000),
            book_item(1_060, 3, &BIDS, &ASKS),
            trade_item(1_080, 47_685_000, 4_000), // crosses nothing new
            book_item(1_100, 4, &[(47_684_000, 30_000)], &[(47_685_000, 8_000)]),
        ]
    };

    let run = |tag: &str| {
        let dir = temp_root(tag);
        let mut pipe = Pipeline::with_sources(cfg_for(&dir, 1e9, 5_000), vec![scripted(items())])
            .expect("pipeline");
        pipe.set_model(&biased_model());
        for _ in 0..40 {
            pipe.poll_cycle().expect("cycle");
        }
        let stats = pipe.stats();
        let (pos, signal) = (
            pipe.position_raw("BTCUSDT"),
            pipe.last_signal_frac("BTCUSDT"),
        );
        pipe.shutdown().expect("shutdown");
        (stats, pos, signal)
    };

    let (s1, p1, g1) = run("det-a");
    let (s2, p2, g2) = run("det-b");
    assert_eq!(s1, s2, "same input → identical PipelineStats");
    assert_eq!(p1, p2);
    assert_eq!(g1, g2);
    assert_eq!(s1.events_processed, 6);
    assert_eq!(s1.signals_emitted, 4);
    assert!(s1.orders_placed >= 1, "the biased model must quote");
    assert_eq!(s1.risk_blocks, 0);
    assert_eq!(s1.oms_errors, 0);
}

// ---------------------------------------------------------------------------
// Gate 2b — drawdown kill switch flattens and blocks
// ---------------------------------------------------------------------------

/// The second risk line: equity (realized + unrealized PnL at the book
/// mid) below the kill threshold triggers the idempotent kill switch —
/// resting orders are cancelled and further placements are blocked
/// (`risk_blocks` grows). Measured in event time, hence deterministic.
/// The drawdown is built **in-stream**: a manual bid ([`NoOpStrategy`]
/// stage, so nothing cancels it) rests through a book event, fills on an
/// aggressive sell inside the same stream, and the crash book then marks
/// the long position far below the equity peak.
#[test]
fn kill_switch_blocks_after_drawdown() {
    let dir = temp_root("kill");
    let items = vec![
        // Seed book: mid 47_684_100.
        book_item(1_000, 1, &[(47_684_000, 30_000)], &[(47_684_200, 1_000)]),
        // The manual bid rests through this book event...
        book_item(1_005, 2, &[(47_684_000, 30_000)], &[(47_684_200, 1_000)]),
        // ...then the sell trade at its price fills it in-stream →
        // long 5_000 @ 47_684_000; equity peaks at +100·5_000.
        trade_item(1_010, 47_684_000, 30_000),
        // Crash: mid 40_000_050 (−16%) → unrealized ≈ −7_684·5_000 →
        // drawdown ≫ 2% of the peak → kill fires on this event.
        book_item(1_015, 3, &[(40_000_000, 30_000)], &[(40_000_100, 1_000)]),
        // Post-kill event: the latch is idempotent (reason/time frozen).
        book_item(1_020, 4, &[(40_000_000, 30_000)], &[(40_000_100, 1_000)]),
    ];
    let mut pipe = Pipeline::with_strategies(
        cfg_for(&dir, 2.0, 0), // contract kill threshold 2%; NoOp stage
        vec![scripted(items)],
        vec![NoOpStrategy],
    )
    .expect("pipeline");

    // In-stream manual order: placed before the cycle, filled by the
    // trade inside the same event stream (not after it).
    let id = pipe
        .place_manual("BTCUSDT", "k1", Side::Bid, 47_684_000, 5_000)
        .expect("manual place within limits");
    assert_eq!(id, 1, "first ledger id");

    // One poll_cycle processes the whole script: rest → fill → crash →
    // kill. The switch fires on the crash because the position rides it.
    pipe.poll_cycle().expect("process cycle");

    assert_eq!(
        pipe.position_raw("BTCUSDT"),
        Some(5_000),
        "the in-stream manual fill landed before the kill"
    );
    assert_eq!(
        pipe.is_killed("BTCUSDT"),
        Some(true),
        "drawdown must kill (position long, mid −16%)"
    );
    assert!(
        pipe.kill_reason("BTCUSDT")
            .expect("runner exists")
            .contains("drawdown"),
        "reason must name the drawdown"
    );
    assert_eq!(pipe.stats().orders_placed, 1);

    // Post-kill placements are blocked by the kill gate and counted.
    let blocked = pipe.place_manual("BTCUSDT", "k2", Side::Bid, 40_000_000, 1_000);
    assert!(
        matches!(blocked, Err(PipelineError::RiskBlocked(_))),
        "expected a kill block, got {blocked:?}"
    );
    assert_eq!(
        pipe.stats().risk_blocks,
        1,
        "post-kill placements are counted blocks"
    );

    std::fs::write(dir.join(STOP_FILE_NAME), b"bye").expect("write stop file");
    assert!(pipe.is_done(), "stop file must finish the run");
    pipe.shutdown().expect("shutdown");
}
