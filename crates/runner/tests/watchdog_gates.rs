//! The six W.7 watchdog gates (`docs/watchdog_design.md`) + the OFF
//! bit-identity control — one named test per contract gate.
//!
//! Timing philosophy (stress-harness time-control pattern): gates 1, 2,
//! 3, 5 and the engine half of 6 run the pure [`EscalationEngine`] in
//! **sim time** — no wall clock, no threads, deterministic. Gates 4 and
//! 6 run a real [`WatchdogServer`] on 127.0.0.1 with a tiny config
//! (20 ms heartbeat) and generous real-time bounds — the transport is
//! wall-clock, the ASSERTED bounds are the scaled W.3 numbers.
//!
//! | gate | test | how |
//! |---|---|---|
//! | 1. hung runner → CANCEL_ALL ≤ 2.5 s | `gate1_…` | engine, sim ms: heartbeats stop at t=750 |
//! | 2. dead runner → CANCEL_ALL + FLATTEN ≤ 7 s | `gate2_…` | engine, sim ms: connection lost; also the unconfirmed-cancel path |
//! | 3. no false CANCEL_ALLs (soak) | `gate3_…` (+ `#[ignore]` 10-min realtime) | engine, 120 s sim; realtime variant uses a live server |
//! | 4. STAND_DOWN latch: no requote until ack | `gate4_…` | real pipeline + real server: placements stop, WATCHDOG_ACK releases |
//! | 5. idempotency: N× same requestId → 1 execution | `gate5_…` | mock REST seam (venue dedupe model) |
//! | 6. fire drill: ladder timings printed & bounded | `gate6_…` | engine sim drill + real end-to-end drill over TCP |
//!
//! Gate 4 exercises the W.4 stand-down path specifically: the watchdog
//! config below moves the CANCEL_ALL/FLATTEN thresholds far out so ONLY
//! the STAND_DOWN stage fires — the runner flattens itself (resting
//! orders cancelled by the latch), requoting stays suppressed until the
//! operator's `WATCHDOG_ACK` file. The CANCEL_ALL-command → kill-journal
//! path has its own test (`watchdog_cancel_all_command_latches_journal`).

use std::cell::Cell;
use std::io::Read as _;
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use dte_alpha::lin::{ModelKind, RidgeModel};
use dte_core::book::Side;
use dte_core::events::{BookDelta, BookUpdate, FeedEvent, FixedVec, SnapshotKind, Ts, UpdateKind};
use dte_core::fixed::{Price, Qty};
use dte_runner::pipeline::{
    Pipeline, PipelineConfig, RunMode, ScriptedSource, WATCHDOG_ACK_FILE_NAME,
};
use dte_watchdog::{
    encode_frame, parse_frame, Command as WdCommand, EngineEvent, EscalationEngine,
    Frame as WdFrame, Heartbeat, MockRestFallback, RestFallback, Status as WdStatus,
    WatchdogConfig, WatchdogServer,
};

// ---------------------------------------------------------------------------
// Pipeline fixtures (the pipeline_gates.rs pattern)
// ---------------------------------------------------------------------------

/// Unique temp directory per test (no external deps — process id + counter).
fn temp_root(tag: &str) -> PathBuf {
    static UNIQ: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "dte-runner-wdgates-{}-{}-{}",
        tag,
        std::process::id(),
        UNIQ.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("create temp root");
    dir
}

/// Aligned timestamps: `local_ns = ms × 1e6` (wire/strategy ms-floor).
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

/// One inline book event (absolute `Set` levels).
fn book_item(ms: i64, seq: u64, bids: &[(i64, i64)], asks: &[(i64, i64)]) -> dte_venue::FeedItem {
    let mut updates: FixedVec<BookUpdate, 16> = FixedVec::new();
    for &(p, q) in bids {
        assert!(updates.push(upd(Side::Bid, p, q)), "fixture overflow");
    }
    for &(p, q) in asks {
        assert!(updates.push(upd(Side::Ask, p, q)), "fixture overflow");
    }
    dte_venue::FeedItem::Market(FeedEvent::Book(BookDelta {
        ts: ts(ms),
        seq,
        cross_seq: seq,
        snapshot: SnapshotKind::None,
        updates,
    }))
}

/// Two-sided book around mid 47_684_500 (imbalance 0.5 → the biased
/// model emits a buy signal → the strategy quotes).
const BIDS: [(i64, i64); 1] = [(47_684_000, 30_000)];
const ASKS: [(i64, i64); 1] = [(47_685_000, 10_000)];

/// Model with `predict = imbalance_l1` (feature 4): deterministic quoting.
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

/// Paper config for one symbol. `watchdog` decides the watchdog contour.
fn cfg_for(dir: &Path, watchdog: Option<(&str, u64)>) -> PipelineConfig {
    let (addr, hb_ms) = watchdog.map_or((None, 250u64), |(a, h)| (Some(a.to_string()), h));
    PipelineConfig {
        data_dir: dir.to_path_buf(),
        symbols: vec!["BTCUSDT".to_string()],
        testnet: true,
        mode: RunMode::Paper,
        delta_raw: 500,
        position_cap_raw: 20_000,
        qty_per_quote_raw: 5_000,
        signal_threshold_raw: 100.0,
        alpha: 1.0,
        max_drawdown_pct: 1e9, // kill switch off — the watchdog drives
        max_file_bytes: 1024 * 1024,
        watchdog_addr: addr,
        watchdog_hb_ms: hb_ms,
    }
}

/// An event source the test paces by hand: `step(n)` makes the next
/// `poll` calls yield `n` fresh book events, then drain (None) — so one
/// `poll_cycle` consumes exactly one stepped batch and the test controls
/// when new events exist (needed to prove "no placements while latched
/// DESPITE fresh events"). Cloneable: the test keeps one handle, the
/// pipeline owns the other — interior state is shared via `Arc<Cell<_>>`.
#[derive(Clone)]
struct SteppedSource {
    budget: std::rc::Rc<Cell<usize>>,
    next_ms: std::rc::Rc<Cell<i64>>,
    seq: std::rc::Rc<Cell<u64>>,
    yielded: std::rc::Rc<Cell<usize>>,
}

impl SteppedSource {
    fn new() -> SteppedSource {
        SteppedSource {
            budget: std::rc::Rc::new(Cell::new(0)),
            next_ms: std::rc::Rc::new(Cell::new(1_000)),
            seq: std::rc::Rc::new(Cell::new(0)),
            yielded: std::rc::Rc::new(Cell::new(0)),
        }
    }

    fn step(&self, n: usize) {
        self.budget.set(self.budget.get() + n);
    }

    fn yielded(&self) -> usize {
        self.yielded.get()
    }
}

impl dte_runner::pipeline::EventSource for SteppedSource {
    fn poll(&mut self) -> Option<dte_venue::FeedItem> {
        if self.budget.get() == 0 {
            return None;
        }
        self.budget.set(self.budget.get() - 1);
        let ms = self.next_ms.get();
        self.next_ms.set(ms + 1);
        let seq = self.seq.get() + 1;
        self.seq.set(seq);
        self.yielded.set(self.yielded.get() + 1);
        Some(book_item(ms, seq, &BIDS, &ASKS))
    }
}

// ---------------------------------------------------------------------------
// Watchdog-engine fixtures (sim time)
// ---------------------------------------------------------------------------

fn hb_frame(session: &str, seq: u64) -> Heartbeat {
    Heartbeat {
        session_id: session.to_string(),
        seq,
        sim_ts_ns: (seq as i64) * 250_000_000,
        regime: "quoting".to_string(),
        position_raw: 5_000,
        equity_e10: 1_000_000,
        open_orders: 2,
    }
}

/// A session that heartbeats every 250 ms until t=750 and then goes
/// silent (the W.7 gate-1/2 hung-runner fixture).
fn silent_session() -> (EscalationEngine, MockRestFallback) {
    let mut eng = EscalationEngine::new(WatchdogConfig::default());
    let fb = MockRestFallback::new(0);
    eng.on_runner_connected(0);
    for (i, t) in [250u64, 500, 750].into_iter().enumerate() {
        assert_eq!(
            eng.on_heartbeat(t, &hb_frame("s", i as u64 + 1)),
            WdStatus::Ok
        );
    }
    (eng, fb)
}

/// Run the ladder in sim time from `from` to `to` in `step` ms slices,
/// returning every event (deterministic — no sleeps).
fn run_sim(
    eng: &mut EscalationEngine,
    fb: &mut MockRestFallback,
    from: u64,
    to: u64,
    step: u64,
) -> Vec<EngineEvent> {
    let mut all = Vec::new();
    let mut t = from;
    while t <= to {
        all.extend(eng.tick(t, fb));
        t += step;
    }
    all
}

fn stage_timing<'a>(eng: &'a EscalationEngine, stage: &str) -> &'a dte_watchdog::StageTiming {
    eng.timings()
        .iter()
        .find(|t| t.stage == stage)
        .unwrap_or_else(|| panic!("stage timing {stage:?} must be recorded"))
}

// ---------------------------------------------------------------------------
// Gate 1 — runner hung → CANCEL_ALL ≤ 2.5 s (sim time)
// ---------------------------------------------------------------------------

/// W.7 gate 1: the runner stops heartbeating (hang/deadlock) — the
/// watchdog issues CANCEL_ALL (REST seam + socket command) within the
/// W.3 bound of 2.5 s, after STAND_DOWN at 750 ms.
#[test]
fn gate1_hung_runner_cancel_all_within_2500ms() {
    let (mut eng, mut fb) = silent_session();
    let last_hb = 750u64;
    let events = run_sim(&mut eng, &mut fb, last_hb + 1, last_hb + 2_500, 1);

    // STAND_DOWN must precede CANCEL_ALL (W.3 ladder order).
    let stand_down_at = stage_timing(&eng, "stand_down").issued_at_ms;
    let cancel = stage_timing(&eng, "cancel_all");
    assert!(
        stand_down_at <= last_hb + 750,
        "stand_down at {stand_down_at} must be ≤ 750 ms after the last heartbeat"
    );
    assert!(
        cancel.issued_at_ms <= last_hb + 2_500,
        "GATE 1 BREACH: CANCEL_ALL at {} > 2.5 s after last heartbeat",
        cancel.issued_at_ms
    );
    assert_eq!(cancel.issued_at_ms, last_hb + 2_500, "exactly at 10 missed");
    // Both delivery channels fired: REST seam execution + socket command.
    assert_eq!(fb.total_executions(), 1, "cancel_all executed exactly once");
    assert!(fb.cancel_confirmed());
    assert!(events.iter().any(
        |e| matches!(e, EngineEvent::SendCommand(WdCommand::CancelAll { request_id }) if request_id == "s:1")
    ));
    // Idempotency key format (W.3).
    assert_eq!(eng.cancel_request_id(), Some("s:1"));
    println!(
        "gate1: stand_down@{}ms cancel_all@{}ms (bound 2500)",
        stand_down_at, cancel.issued_at_ms
    );
}

// ---------------------------------------------------------------------------
// Gate 2 — runner died → CANCEL_ALL + FLATTEN ≤ 7 s (sim time)
// ---------------------------------------------------------------------------

/// W.7 gate 2: the runner process DIES (socket EOF — the watchdog's
/// [`EscalationEngine::on_connection_lost`]); the ladder keeps climbing
/// on the missed-heartbeat clock and FLATTEN follows CANCEL_ALL, all
/// inside 7 s. The second half exercises the W.3 sub-rule: a cancel
/// unconfirmed for 2 s escalates to FLATTEN even earlier.
#[test]
fn gate2_dead_runner_cancel_all_flatten_within_7s() {
    let death = 800u64; // last heartbeat at 750, EOF at 800
    let (mut eng, mut fb) = silent_session();
    eng.on_connection_lost(death);
    run_sim(&mut eng, &mut fb, death, death + 7_000, 1);

    let cancel = stage_timing(&eng, "cancel_all").issued_at_ms;
    let flatten = stage_timing(&eng, "flatten").issued_at_ms;
    assert!(cancel <= death + 2_500, "cancel ≤ 2.5 s after last hb");
    assert!(
        flatten <= death + 7_000,
        "GATE 2 BREACH: FLATTEN at {flatten} > 7 s after runner death"
    );
    assert_eq!(
        fb.total_executions(),
        2,
        "cancel + flatten, one execution each"
    );
    assert_eq!(eng.cancel_request_id(), Some("s:1"));
    assert_eq!(eng.flatten_request_id(), Some("s:2"));
    println!("gate2: death@{death}ms cancel_all@{cancel}ms flatten@{flatten}ms (bounds 2500/7000)");

    // Sub-rule: CANCEL_ALL unconfirmed for 2 s → FLATTEN (at 4.5 s after
    // the last heartbeat — still inside the 7 s gate).
    let (mut eng, _fb) = silent_session();
    let mut fb = MockRestFallback::new(0)
        .with_fail_cancel()
        .with_fail_flatten();
    eng.on_connection_lost(death);
    run_sim(&mut eng, &mut fb, death, death + 11_000, 1);
    let cancel = stage_timing(&eng, "cancel_all").issued_at_ms;
    let flatten = stage_timing(&eng, "flatten").issued_at_ms;
    assert_eq!(
        flatten,
        cancel + 2_000,
        "flatten exactly on the confirm timeout"
    );
    assert!(
        flatten <= death + 7_000,
        "unconfirmed-cancel path inside 7 s"
    );
    // Unconfirmed flatten → P0 alert inside the horizon.
    let p0 = stage_timing(&eng, "p0_alert").issued_at_ms;
    assert_eq!(p0, flatten + 5_000);
    println!("gate2b: unconfirmed-cancel flatten@{flatten}ms p0@{p0}ms");
}

// ---------------------------------------------------------------------------
// Gate 3 — soak: 0 false CANCEL_ALLs
// ---------------------------------------------------------------------------

/// W.7 gate 3 (2-minute soak, sim time — deterministic): a healthy
/// runner heartbeating every 250 ms for 120 s must see zero fallback
/// executions, zero commands and `OK` on every heartbeat.
#[test]
fn gate3_soak_live_runner_120s_zero_false_cancels() {
    let mut eng = EscalationEngine::new(WatchdogConfig::default());
    let mut fb = MockRestFallback::new(0);
    eng.on_runner_connected(0);
    let mut statuses_ok = 0usize;
    let mut t = 250u64;
    while t <= 120_000 {
        assert_eq!(
            eng.on_heartbeat(t, &hb_frame("soak", t / 250)),
            WdStatus::Ok
        );
        statuses_ok += 1;
        // Ladder check mid-interval too (worst-case jitter model).
        let events = eng.tick(t + 125, &mut fb);
        assert!(
            events.is_empty(),
            "healthy soak must produce no events, got {events:?} at t={}ms",
            t + 125
        );
        t += 250;
    }
    assert_eq!(statuses_ok, 480, "every 250 ms heartbeat of 120 s");
    assert_eq!(fb.total_executions(), 0, "GATE 3: zero false CANCEL_ALLs");
    assert!(
        eng.timings().is_empty(),
        "no stage timings in a healthy soak"
    );
    assert_eq!(eng.stage_name(), "healthy");
    assert_eq!(eng.missed(), 0);
    println!("gate3: 120 s sim soak, {statuses_ok} heartbeats, 0 false escalations");
}

/// The 10-minute REAL-time soak variant (W.7 row 3 verbatim; run with
/// `cargo test -p dte-runner --test watchdog_gates -- --ignored`). A
/// live server + a raw heartbeat client over loopback; asserts zero
/// commands and zero REST executions after 600 s.
#[test]
#[ignore = "10-minute real-time soak — run explicitly via --ignored"]
fn gate3b_soak_10min_realtime_zero_false_cancels() {
    let cfg = WatchdogConfig::default();
    let mock = SharedMock::default();
    let (addr, stop) = spawn_server(cfg, Box::new(mock.clone()));
    let mut sock = TcpStream::connect(addr).expect("connect");
    sock.set_read_timeout(Some(Duration::from_millis(100)))
        .expect("timeout");
    let t0 = Instant::now();
    let mut seq = 0u64;
    let commands = 0usize;
    while t0.elapsed() < Duration::from_secs(600) {
        seq += 1;
        write_line(&mut sock, &WdFrame::Heartbeat(hb_frame("soak", seq)));
        // Drain any frames the watchdog pushed (must be OK statuses only).
        let mut byte = [0u8; 1];
        let mut line = Vec::new();
        while sock.read(&mut byte).is_ok() {
            line.push(byte[0]);
            if byte[0] == b'\n' {
                match parse_frame(String::from_utf8_lossy(&line).trim()) {
                    Ok(WdFrame::Status(WdStatus::Ok)) => {}
                    Ok(WdFrame::Status(WdStatus::StandDown)) => {
                        panic!("soak: unexpected STAND_DOWN at {:?}", t0.elapsed())
                    }
                    Ok(WdFrame::Command(_)) => {
                        panic!("soak: unexpected command at {:?}", t0.elapsed())
                    }
                    _ => {}
                }
                line.clear();
            }
        }
        std::thread::sleep(Duration::from_millis(250));
    }
    stop.store(true, Ordering::Relaxed);
    assert_eq!(commands, 0, "GATE 3 (realtime): zero false CANCEL_ALLs");
    assert_eq!(mock.0.lock().expect("mock").total_executions(), 0);
}

// ---------------------------------------------------------------------------
// Gate 4 — STAND_DOWN latch: no requote until ack
// ---------------------------------------------------------------------------

/// Watchdog config for the runner-side gates: STAND_DOWN at 10 missed
/// (200 ms at the 20 ms heartbeat — headroom for heartbeat-thread
/// startup jitter), CANCEL_ALL/FLATTEN thresholds pushed far out so ONLY
/// the stand-down stage fires within the test horizon (the W.4 latch
/// path; the command path has its own test below).
fn latch_cfg() -> WatchdogConfig {
    WatchdogConfig {
        listen_port: 0,
        heartbeat_interval_ms: 20,
        warn_after_missed: 2,
        stand_down_after_missed: 10,
        cancel_all_after_missed: 100_000,
        flatten_after_missed: 200_000,
        cancel_confirm_timeout_ms: 10_000,
        flatten_confirm_timeout_ms: 10_000,
        p0_retry_period_ms: 5_000,
        drill_stage_gap_ms: 10,
        poll_granularity_ms: 5,
    }
}

fn spawn_server(cfg: WatchdogConfig, fb: Box<dyn RestFallback>) -> (SocketAddr, Arc<AtomicBool>) {
    let mut server = WatchdogServer::bind(cfg, fb).expect("bind watchdog server");
    let addr = server.local_addr().expect("addr");
    let stop = Arc::new(AtomicBool::new(false));
    server.set_stop_flag(Arc::clone(&stop));
    std::thread::spawn(move || server.serve().expect("watchdog serve"));
    (addr, stop)
}

fn wait_until(deadline: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let start = Instant::now();
    while start.elapsed() < deadline {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    cond()
}

/// W.7 gate 4: after the watchdog escalates (STAND_DOWN against a live
/// session whose heartbeat producer wedged — the W.1 hung-runner case),
/// the runner MUST flatten itself (resting orders cancelled), NOT requote
/// across N fresh cycles, and only resume after the operator's
/// `WATCHDOG_ACK` file.
#[test]
fn gate4_stand_down_latch_no_requote_until_ack() {
    let dir = temp_root("gate4");
    let (addr, stop) = spawn_server(latch_cfg(), Box::new(MockRestFallback::new(60_000)));
    let src = SteppedSource::new();
    let mut pipe = Pipeline::with_sources(
        cfg_for(&dir, Some((&addr.to_string(), 20))),
        vec![("BTCUSDT".to_string(), src.clone())],
    )
    .expect("pipeline");
    pipe.set_model(&biased_model());

    // Healthy phase: fresh events → the biased model quotes; a few real
    // heartbeats flow first (the runner lived, then hung — the W.1 case).
    src.step(4);
    pipe.poll_cycle().expect("cycle 1");
    let placed_before = pipe.stats().orders_placed;
    assert!(
        placed_before >= 1,
        "the biased model must quote while healthy"
    );
    std::thread::sleep(Duration::from_millis(150));

    // Wedge the heartbeat producer (busy-loop without heartbeats); the
    // response drain stays live, so the watchdog's STAND_DOWN still
    // lands. Stand_down fires 10 missed (200 ms) after the last hb.
    pipe.set_watchdog_heartbeats_enabled(false);
    let latched = wait_until(Duration::from_secs(5), || {
        pipe.poll_cycle().expect("latch-cycle");
        pipe.is_watchdog_latched("BTCUSDT") == Some(true)
    });
    assert!(
        latched,
        "STAND_DOWN latch must engage within 5 s (200 ms bound + slack)"
    );

    // The latch flattened the runner: no resting orders remain.
    assert_eq!(
        pipe.open_orders("BTCUSDT").map(|o| o.len()),
        Some(0),
        "stand-down must cancel every resting order (forced Flat)"
    );

    // N fresh cycles with plenty of quotable events: ZERO new placements.
    let placed_latched = pipe.stats().orders_placed;
    for _ in 0..10 {
        src.step(8);
        pipe.poll_cycle().expect("latched cycle");
    }
    assert!(
        src.yielded() >= 80,
        "fresh events kept flowing ({} yielded)",
        src.yielded()
    );
    assert_eq!(
        pipe.stats().orders_placed,
        placed_latched,
        "GATE 4: no requoting across 10 latched cycles"
    );

    // Manual opens are blocked by the same latch (W.4), counted, and the
    // kill journal reports the watchdog reason.
    let blocked = pipe.place_manual("BTCUSDT", "wd-blocked", Side::Bid, 47_684_000, 1_000);
    assert!(
        matches!(&blocked, Err(dte_runner::PipelineError::RiskBlocked(why)) if why.contains("watchdog")),
        "manual opens must be watchdog-blocked, got {blocked:?}"
    );
    assert!(
        pipe.kill_reason("BTCUSDT")
            .expect("symbol")
            .contains("watchdog"),
        "kill_reason must surface the watchdog entry (W.4 one journal)"
    );
    assert_eq!(pipe.stats().risk_blocks, 1);

    // Operator ack (the WATCHDOG_ACK file seam, W.4) releases the latch;
    // requoting resumes on the next fresh cycles.
    std::fs::write(dir.join(WATCHDOG_ACK_FILE_NAME), b"ack").expect("write ack file");
    let resumed = wait_until(Duration::from_secs(5), || {
        pipe.poll_cycle().expect("ack-cycle");
        pipe.is_watchdog_latched("BTCUSDT") == Some(false)
    });
    assert!(resumed, "WATCHDOG_ACK must release the latch");
    src.step(8);
    pipe.poll_cycle().expect("post-ack cycle");
    assert!(
        pipe.stats().orders_placed > placed_latched,
        "requoting must resume after the ack"
    );

    pipe.shutdown().expect("shutdown");
    stop.store(true, Ordering::Relaxed);
    println!(
        "gate4: latch engaged, {placed_latched} placements held across 10 latched cycles, resumed after ack"
    );
}

/// Companion test for the CANCEL_ALL command path: the watchdog command
/// cancels every resting order through the ledger and latches the kill
/// journal (W.4 — one journal, two lines of defense); the journal is
/// one-way for the session: even after the WATCHDOG_ACK releases the
/// stand-down latch, new exposure stays blocked.
#[test]
fn watchdog_cancel_all_command_latches_journal() {
    // Thresholds so BOTH stages fire inside the horizon (20 ms hb).
    let cfg = WatchdogConfig {
        cancel_all_after_missed: 10, // 200 ms
        ..latch_cfg()
    };
    let dir = temp_root("wd-cancel");
    let (addr, stop) = spawn_server(cfg, Box::new(MockRestFallback::new(60_000)));
    let mut pipe = Pipeline::with_sources(
        cfg_for(&dir, Some((&addr.to_string(), 20))),
        vec![(
            "BTCUSDT".to_string(),
            ScriptedSource::new(vec![book_item(1_000, 1, &BIDS, &ASKS)]),
        )],
    )
    .expect("pipeline");
    pipe.poll_cycle().expect("seed cycle");
    // Manual resting order: the zero-signal model keeps the production
    // stage silent, so this is the session's only resting order.
    let id = pipe
        .place_manual("BTCUSDT", "rest-1", Side::Bid, 47_684_000, 5_000)
        .expect("manual place");
    assert!(pipe.open_orders("BTCUSDT").map(|o| o.len()) == Some(1));

    pipe.set_watchdog_heartbeats_enabled(false);
    // NOTE: the stand-down stage fires at the same missed count (one
    // engine tick earlier — one stage advance per tick), so the latch
    // alone is not the cancel evidence; wait for the JOURNAL entry.
    let journaled = wait_until(Duration::from_secs(5), || {
        pipe.poll_cycle().expect("cancel-cycle");
        pipe.kill_reason("BTCUSDT")
            .expect("symbol")
            .starts_with("watchdog: cancel_all:")
    });
    assert!(journaled, "CANCEL_ALL must latch the watchdog journal");
    assert_eq!(
        pipe.open_orders("BTCUSDT").map(|o| o.len()),
        Some(0),
        "the CANCEL_ALL command must cancel resting orders via the ledger"
    );
    assert!(pipe
        .kill_reason("BTCUSDT")
        .expect("symbol")
        .starts_with("watchdog: cancel_all:"));
    // Placements blocked even after the ack file: the kill journal is
    // one-way for the session (only a restart clears it) — documented.
    std::fs::write(dir.join(WATCHDOG_ACK_FILE_NAME), b"ack").expect("write ack");
    wait_until(Duration::from_secs(5), || {
        pipe.poll_cycle().expect("ack-cycle");
        true
    });
    let blocked = pipe.place_manual("BTCUSDT", "post-journal", Side::Bid, 47_684_000, 1_000);
    assert!(
        matches!(&blocked, Err(dte_runner::PipelineError::RiskBlocked(why)) if why.contains("watchdog")),
        "kill journal holds even after the ack (one-way), got {blocked:?}"
    );
    let _ = id;
    pipe.shutdown().expect("shutdown");
    stop.store(true, Ordering::Relaxed);
}

/// Full W.6 fire drill against the REAL pipeline: the watchdog server is
/// armed in drill mode (arm-on-first-contact) and executes the whole
/// ladder — `DRILL` announce → STAND_DOWN → CANCEL_ALL → FLATTEN →
/// SHUTDOWN — with the pipeline executing and ACKing every command. The
/// REST seam is intentionally slow-to-confirm (60 s mock delay): every
/// confirmation in this test is the runner's `CMD_ACK` (the paper
/// contour's execution path). The drill's `SHUTDOWN` must flip
/// [`Pipeline::is_done`] (the runner answers `SHUTDOWN_OK`, W.3 row 6).
#[test]
fn watchdog_drill_pipeline_executes_full_ladder() {
    let cfg = WatchdogConfig {
        drill_stage_gap_ms: 10,
        poll_granularity_ms: 5,
        ..latch_cfg()
    };
    let dir = temp_root("wd-drill");
    let mut server =
        WatchdogServer::bind(cfg, Box::new(MockRestFallback::new(60_000))).expect("bind");
    let addr = server.local_addr().expect("addr");
    server.engine_mut().arm_drill(0); // arm on first contact
    let stop = Arc::new(AtomicBool::new(false));
    server.set_stop_flag(Arc::clone(&stop));
    let server_thread = std::thread::spawn(move || server.serve().expect("drill serve"));

    let mut pipe = Pipeline::with_sources(
        cfg_for(&dir, Some((&addr.to_string(), 20))),
        vec![(
            "BTCUSDT".to_string(),
            ScriptedSource::new(vec![book_item(1_000, 1, &BIDS, &ASKS)]),
        )],
    )
    .expect("pipeline");
    pipe.poll_cycle().expect("seed cycle");
    pipe.place_manual("BTCUSDT", "drill-rest", Side::Bid, 47_684_000, 5_000)
        .expect("manual place");

    // The drill runs itself once the client connects; the pipeline just
    // keeps polling (its command drain executes + acks each stage).
    let journaled = wait_until(Duration::from_secs(5), || {
        pipe.poll_cycle().expect("drill-cycle");
        pipe.kill_reason("BTCUSDT")
            .expect("symbol")
            .starts_with("watchdog: cancel_all:")
    });
    assert!(journaled, "the drill's CANCEL_ALL must latch the journal");
    assert_eq!(
        pipe.open_orders("BTCUSDT").map(|o| o.len()),
        Some(0),
        "the drill's cancel must clear resting orders"
    );

    // The ladder ends with SHUTDOWN → the runner answers SHUTDOWN_OK and
    // is_done() flips at the next cycle boundary.
    let done = wait_until(Duration::from_secs(5), || {
        pipe.poll_cycle().expect("shutdown-cycle");
        pipe.is_done()
    });
    assert!(done, "watchdog SHUTDOWN must stop the runner (is_done)");
    assert_eq!(
        pipe.position_raw("BTCUSDT"),
        Some(0),
        "flat after the drill"
    );

    pipe.shutdown().expect("shutdown");
    server_thread
        .join()
        .expect("drill server ends (SHUTDOWN_OK)");
    stop.store(true, Ordering::Relaxed);
    println!(
        "drill: full ladder executed against the live pipeline; SHUTDOWN_OK ended the session"
    );
}

// ---------------------------------------------------------------------------
// Gate 5 — idempotency: N retries, ONE execution
// ---------------------------------------------------------------------------

/// W.7 gate 5: 3× FLATTEN with the same requestId → exactly 1 execution
/// in the fallback (venue-dedupe model); retries reuse `session:seq`.
/// Runs at two depths: the raw seam and the full P0-retry ladder.
#[test]
fn gate5_flatten_retries_same_request_id_one_execution() {
    // (a) Raw seam: three flatten calls, one id.
    let mut fb = MockRestFallback::new(0);
    assert!(fb.flatten("sess-9", "sess-9:4", 1_000));
    assert!(fb.flatten("sess-9", "sess-9:4", 1_050));
    assert!(fb.flatten("sess-9", "sess-9:4", 1_100));
    assert_eq!(fb.call_count("sess-9:4"), 3, "3 retries observed");
    assert_eq!(fb.executions("sess-9:4"), 1, "GATE 5: exactly 1 execution");

    // (b) Full ladder: unconfirmable REST → P0 path retries with the
    // SAME id; the execution count stays 1 despite 5 calls.
    let (mut eng, _) = silent_session();
    let mut fb = MockRestFallback::new(0).with_fail_flatten();
    eng.tick(1_250, &mut fb); // warn
    eng.tick(1_500, &mut fb); // stand_down
    eng.tick(3_250, &mut fb); // cancel_all (confirming — not failed)
    eng.tick(5_750, &mut fb); // flatten at 20 missed (unconfirmable)
    let flatten_id = eng.flatten_request_id().expect("flatten id").to_string();
    assert_eq!(flatten_id, "s:2", "requestId = session:seq (W.3)");
    for k in 1..=4u64 {
        eng.tick(10_250 + k * 5_000, &mut fb); // P0 retries
    }
    assert!(
        fb.call_count(&flatten_id) >= 5,
        "P0 retried flatten repeatedly"
    );
    assert_eq!(
        fb.executions(&flatten_id),
        1,
        "GATE 5: P0 retries stay ONE execution in the OMS journal"
    );
    println!(
        "gate5: {} flatten calls of id {flatten_id} → 1 execution",
        fb.call_count(&flatten_id)
    );
}

// ---------------------------------------------------------------------------
// Gate 6 — fire drill: full ladder, timings printed and bounded
// ---------------------------------------------------------------------------

/// W.7 gate 6: the fire drill runs the FULL escalation ladder (W.6) and
/// every stage's reaction time is printed and bounded (cancel ≤ 2 s,
/// flatten ≤ 5 s). Part (a) is the sim-time engine drill; part (b) is a
/// real end-to-end drill over TCP against a mock paper runner that acks
/// every command (the CMD_ACK is the paper contour's confirmation path).
#[test]
fn gate6_drill_full_ladder_timings_printed_and_bounded() {
    // (a) Sim-time drill with a delayed mock REST (300 ms confirm).
    let mut eng = EscalationEngine::new(WatchdogConfig::default());
    let mut fb = MockRestFallback::new(300);
    eng.on_runner_connected(0);
    eng.on_heartbeat(50, &hb_frame("paper", 1));
    eng.arm_drill(100);
    let mut now = 100u64;
    let mut drill_events = 0usize;
    while !eng.drill_done() && now < 100 + 10_000 {
        let ev = eng.tick(now, &mut fb);
        drill_events += ev.len();
        now += 10;
    }
    let timings = eng.timings();
    println!("gate6 (sim drill) stage timings:");
    for t in timings {
        println!(
            "  {:<12} issued@{}ms duration={:?}ms",
            t.stage,
            t.issued_at_ms,
            t.duration_ms()
        );
    }
    assert!(drill_events > 0, "the drill must emit ladder events");
    let cancel = stage_timing(&eng, "cancel_all");
    assert!(
        cancel.duration_ms().is_some_and(|d| d <= 2_000),
        "GATE 6: drill cancel ≤ 2 s, got {:?}",
        cancel.duration_ms()
    );
    assert!(
        matches!(
            eng.drill_phase(),
            dte_watchdog::DrillPhase::Shutdown | dte_watchdog::DrillPhase::Done
        ),
        "drill must reach the shutdown handoff"
    );
    eng.on_shutdown_ok(now);
    assert!(eng.drill_done(), "SHUTDOWN_OK completes the drill");

    // (b) Real end-to-end drill: the mock runner acks each command; the
    // reaction times measured on the runner socket ARE the acceptance
    // datum («время реакции зафиксировано»).
    let cfg = WatchdogConfig {
        cancel_confirm_timeout_ms: 10_000, // force the CMD_ACK confirm path
        ..latch_cfg()
    };
    let mut server = WatchdogServer::bind(cfg, Box::new(MockRestFallback::new(60_000)))
        .expect("bind drill server");
    let addr = server.local_addr().expect("addr");
    server.engine_mut().arm_drill(0); // arm on first contact
    let stop = Arc::new(AtomicBool::new(false));
    server.set_stop_flag(Arc::clone(&stop));
    let server_thread = std::thread::spawn(move || server.serve().expect("drill serve"));

    let mut sock = TcpStream::connect(addr).expect("drill runner connect");
    sock.set_read_timeout(Some(Duration::from_secs(10)))
        .expect("timeout");
    write_line(&mut sock, &WdFrame::Heartbeat(hb_frame("paper", 1)));
    let t0 = Instant::now();
    let mut cancel_ack_ms = None;
    let mut flatten_ack_ms = None;
    let mut saw_stand_down = false;
    let mut saw_drill_cmd = false;
    let mut got_shutdown = false;
    while t0.elapsed() < Duration::from_secs(15) {
        let line = read_line(&mut sock);
        match parse_frame(line.trim()) {
            Ok(WdFrame::Status(WdStatus::StandDown)) => saw_stand_down = true,
            Ok(WdFrame::Command(WdCommand::Drill)) => saw_drill_cmd = true,
            Ok(WdFrame::Command(WdCommand::CancelAll { request_id })) => {
                let at = t0.elapsed().as_millis() as u64;
                write_line(&mut sock, &WdFrame::CmdAck { request_id });
                cancel_ack_ms = Some(at);
            }
            Ok(WdFrame::Command(WdCommand::Flatten { request_id })) => {
                let at = t0.elapsed().as_millis() as u64;
                write_line(&mut sock, &WdFrame::CmdAck { request_id });
                flatten_ack_ms = Some(at);
            }
            Ok(WdFrame::Command(WdCommand::Shutdown)) => {
                got_shutdown = true;
                write_line(&mut sock, &WdFrame::ShutdownOk);
                break;
            }
            Ok(_) => {}
            other => panic!("drill: bad frame {other:?}"),
        }
    }
    stop.store(true, Ordering::Relaxed);
    server_thread.join().expect("drill server thread ends");
    assert!(
        saw_drill_cmd && saw_stand_down,
        "drill announce + stand_down must arrive"
    );
    let cancel_ack_ms = cancel_ack_ms.expect("drill: CANCEL_ALL stage");
    let flatten_ack_ms = flatten_ack_ms.expect("drill: FLATTEN stage");
    let shutdown_ms = t0.elapsed().as_millis() as u64;
    println!("gate6 (e2e drill) reaction times:");
    println!("  stand_down   ~60 ms bound (arrived: {saw_stand_down})");
    println!("  cancel_all ack at {cancel_ack_ms} ms (gate ≤ 2000 ms)");
    println!("  flatten    ack at {flatten_ack_ms} ms (gate ≤ 5000 ms)");
    println!("  shutdown   at {shutdown_ms} ms");
    assert!(
        cancel_ack_ms <= 2_000,
        "GATE 6: drill cancel ack {cancel_ack_ms} ms > 2 s"
    );
    assert!(
        flatten_ack_ms <= 5_000,
        "GATE 6: drill flatten ack {flatten_ack_ms} ms > 5 s"
    );
    assert!(
        flatten_ack_ms >= cancel_ack_ms,
        "ladder order: cancel before flatten"
    );
    assert!(got_shutdown, "the drill ends with SHUTDOWN → SHUTDOWN_OK");
}

// ---------------------------------------------------------------------------
// OFF bit-identity control (contract: default OFF = legacy behavior)
// ---------------------------------------------------------------------------

/// Without `--watchdog-addr` the runner is bit-identical to the
/// pre-watchdog behavior: the same scripted input through a pipeline
/// with the watchdog ON-but-healthy and one with it OFF produce the same
/// [`dte_runner::PipelineStats`], position and signal (the
/// pfill_sizing digest-identity pattern). The healthy watchdog never
/// escalates, so it must not perturb a single decision.
#[test]
fn watchdog_off_bit_identical_default() {
    let items = || {
        vec![
            book_item(1_000, 1, &BIDS, &ASKS),
            book_item(1_020, 2, &BIDS, &ASKS),
            dte_venue::FeedItem::Market(FeedEvent::Book(BookDelta {
                ts: ts(1_040),
                seq: 3,
                cross_seq: 3,
                snapshot: SnapshotKind::None,
                updates: {
                    let mut u: FixedVec<BookUpdate, 16> = FixedVec::new();
                    assert!(u.push(upd(Side::Bid, 47_684_000, 25_000)));
                    assert!(u.push(upd(Side::Ask, 47_685_000, 10_000)));
                    u
                },
            })),
        ]
    };

    let run = |watchdog: Option<(&str, u64)>| {
        let dir = temp_root(if watchdog.is_some() {
            "ident-on"
        } else {
            "ident-off"
        });
        let mut pipe = Pipeline::with_sources(
            cfg_for(&dir, watchdog),
            vec![("BTCUSDT".to_string(), ScriptedSource::new(items()))],
        )
        .expect("pipeline");
        pipe.set_model(&biased_model());
        for _ in 0..6 {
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

    // A healthy watchdog server for the ON arm (fresh heartbeats — the
    // ladder never fires).
    let (addr, stop) = spawn_server(latch_cfg(), Box::new(MockRestFallback::new(60_000)));
    let on = run(Some((&addr.to_string(), 20)));
    stop.store(true, Ordering::Relaxed);
    let off = run(None);

    assert_eq!(
        on.0, off.0,
        "watchdog ON (healthy) must be stats-identical to OFF"
    );
    assert_eq!(on.1, off.1, "identical position");
    assert_eq!(on.2, off.2, "identical signal");
    assert!(
        on.0.orders_placed >= 1,
        "the biased model quotes in both arms"
    );
    println!(
        "ident: events={} signals={} placed={} — ON == OFF (bit-identical control)",
        off.0.events_processed, off.0.signals_emitted, off.0.orders_placed
    );
}

// ---------------------------------------------------------------------------
// Socket helpers (shared by the realtime tests)
// ---------------------------------------------------------------------------

/// Mock wrapped in Arc<Mutex> so tests can inspect the seam after the
/// server thread ran it.
#[derive(Clone, Default)]
struct SharedMock(Arc<StdMutex<MockRestFallback>>);

impl RestFallback for SharedMock {
    fn cancel_all(&mut self, s: &str, r: &str, now: u64) -> bool {
        self.0.lock().expect("mock").cancel_all(s, r, now)
    }
    fn flatten(&mut self, s: &str, r: &str, now: u64) -> bool {
        self.0.lock().expect("mock").flatten(s, r, now)
    }
}

fn read_line(sock: &mut TcpStream) -> String {
    use std::io::Read;
    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    while buf.last() != Some(&b'\n') {
        match sock.read(&mut byte) {
            Ok(1) => buf.push(byte[0]),
            Ok(_) => break,
            Err(e) => panic!("read_line: {e}"),
        }
    }
    String::from_utf8(buf).expect("utf8")
}

fn write_line(sock: &mut TcpStream, frame: &WdFrame) {
    use std::io::Write;
    let mut wire = encode_frame(frame);
    wire.push('\n');
    sock.write_all(wire.as_bytes()).expect("write frame");
}
