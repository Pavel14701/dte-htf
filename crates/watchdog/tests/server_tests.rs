//! Watchdog engine + server tests (`docs/watchdog_design.md` W.3/W.6/W.2).
//!
//! The [`EscalationEngine`] tests are pure sim-time (no threads, no wall
//! clock — the stress-harness time-control pattern); the socket tests at
//! the bottom run a real [`WatchdogServer`] on a thread with a tiny
//! config and generous real-time bounds (transport only — every ladder
//! bound asserted there is the W.3 bound scaled by the tiny heartbeat
//! interval).

use std::io::Read as _;
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use dte_watchdog::{
    encode_frame, parse_frame, Command, DrillPhase, EngineEvent, EscalationEngine, Frame,
    Heartbeat, MockRestFallback, RestFallback, Status, WatchdogConfig, WatchdogServer,
};

fn hb_frame(session: &str, seq: u64) -> Heartbeat {
    Heartbeat {
        session_id: session.to_string(),
        seq,
        sim_ts_ns: (seq as i64) * 1_000_000,
        regime: "flat".to_string(),
        position_raw: 0,
        equity_e10: 0,
        open_orders: 0,
    }
}

fn default_cfg() -> WatchdogConfig {
    WatchdogConfig::default()
}

/// Default-config engine fed a session that heartbeats until t=750 and
/// then goes silent — the W.7 gate 1/2 ladder, all sim time.
fn silent_session_engine() -> (EscalationEngine, MockRestFallback) {
    let mut eng = EscalationEngine::new(default_cfg());
    let fb = MockRestFallback::new(0);
    eng.on_runner_connected(0);
    for (i, t) in [250u64, 500, 750].into_iter().enumerate() {
        assert_eq!(
            eng.on_heartbeat(t, &hb_frame("s", i as u64 + 1)),
            Status::Ok,
            "healthy heartbeats must be answered OK"
        );
    }
    (eng, fb)
}

// ---------------------------------------------------------------------------
// Engine ladder (sim time — deterministic)
// ---------------------------------------------------------------------------

#[test]
fn ladder_walks_every_stage_in_sim_time() {
    let (mut eng, mut fb) = silent_session_engine();
    // 2 missed (500 ms): warn.
    let ev = eng.tick(750 + 500, &mut fb);
    assert_eq!(eng.stage_name(), "warn");
    assert!(matches!(ev.first(), Some(EngineEvent::Log(_))));
    // 3 missed (750 ms): STAND_DOWN (proactive status push).
    let ev = eng.tick(750 + 750, &mut fb);
    assert_eq!(eng.stage_name(), "stand_down");
    assert!(
        ev.iter()
            .any(|e| matches!(e, EngineEvent::SendStatus(Status::StandDown))),
        "stand_down stage must push a STAND_DOWN status: {ev:?}"
    );
    // 10 missed (2.5 s): CANCEL_ALL via REST + command.
    let ev = eng.tick(750 + 2_500, &mut fb);
    assert_eq!(eng.stage_name(), "cancel_all");
    assert_eq!(fb.total_executions(), 1, "cancel_all executed once");
    assert!(
        matches!(&ev[1], EngineEvent::SendCommand(Command::CancelAll { request_id }) if request_id == "s:1"),
        "cancel command carries the idempotency key: {ev:?}"
    );
    assert_eq!(eng.cancel_request_id(), Some("s:1"));
    // 20 missed (5 s): FLATTEN.
    let ev = eng.tick(750 + 5_000, &mut fb);
    assert_eq!(eng.stage_name(), "flatten");
    assert_eq!(fb.total_executions(), 2);
    assert!(
        matches!(&ev[1], EngineEvent::SendCommand(Command::Flatten { request_id }) if request_id == "s:2"),
        "flatten command carries its own id: {ev:?}"
    );
    // Confirmed flatten → no P0, ever.
    for t in [750 + 10_000, 750 + 60_000] {
        let ev = eng.tick(t, &mut fb);
        assert!(
            !ev.iter().any(|e| matches!(e, EngineEvent::P0Alert(_))),
            "confirmed flatten must not raise P0 at {t}"
        );
    }
    // Reaction timings recorded ("время реакции зафиксировано").
    let stages: Vec<&str> = eng.timings().iter().map(|t| t.stage).collect();
    assert_eq!(stages, vec!["stand_down", "cancel_all", "flatten"]);
    let cancel = &eng.timings()[1];
    assert_eq!(cancel.duration_ms(), Some(0), "mock confirms instantly");
}

#[test]
fn cancel_unconfirmed_2s_escalates_to_flatten_then_p0_retries() {
    let (mut eng, _) = silent_session_engine();
    let mut fb = MockRestFallback::new(0)
        .with_fail_cancel()
        .with_fail_flatten();
    eng.tick(1_250, &mut fb); // warn
    eng.tick(1_500, &mut fb); // stand_down
    eng.tick(3_250, &mut fb); // cancel_all (unconfirmable)
    let cancel_id = eng.cancel_request_id().expect("cancel issued").to_string();
    // 2 s after cancel: unconfirmed → FLATTEN (missed < 20 here).
    let ev = eng.tick(3_250 + 2_000, &mut fb);
    assert_eq!(eng.stage_name(), "flatten");
    assert!(
        ev.iter()
            .any(|e| matches!(e, EngineEvent::SendCommand(Command::Flatten { .. }))),
        "unconfirmed cancel must escalate to flatten: {ev:?}"
    );
    let flatten_id = eng
        .flatten_request_id()
        .expect("flatten issued")
        .to_string();
    // 5 s after flatten: P0 alert (+ the P0-entry retry).
    let ev = eng.tick(3_250 + 2_000 + 5_000, &mut fb);
    assert!(
        ev.iter().any(|e| matches!(e, EngineEvent::P0Alert(_))),
        "unconfirmed flatten must raise P0: {ev:?}"
    );
    // P0 retries every 5 s with the SAME ids — idempotent repeats.
    for k in 1..=3u64 {
        let ev = eng.tick(3_250 + 2_000 + 5_000 + k * 5_000, &mut fb);
        assert!(
            ev.iter().any(|e| matches!(e, EngineEvent::Log(_))),
            "retry {k} must be logged"
        );
    }
    // initial + P0-entry retry + 3 period retries, all the SAME id.
    assert_eq!(fb.call_count(&cancel_id), 5, "retries reuse one id");
    assert_eq!(fb.executions(&cancel_id), 1, "idempotent: 1 execution");
    assert_eq!(fb.call_count(&flatten_id), 5);
    assert_eq!(fb.executions(&flatten_id), 1);
}

#[test]
fn runner_cmd_ack_confirms_stages() {
    let (mut eng, _) = silent_session_engine();
    // REST seam too slow to ever confirm inside the test horizon; the
    // paper runner's CMD_ACK is the confirmation path instead.
    let mut fb = MockRestFallback::new(60_000);
    eng.tick(1_250, &mut fb);
    eng.tick(1_500, &mut fb);
    eng.tick(3_250, &mut fb);
    let cancel_id = eng.cancel_request_id().unwrap().to_string();
    let events = eng.on_cmd_ack(&cancel_id, 3_400);
    assert!(!events.is_empty(), "ack must be logged");
    let t = eng
        .timings()
        .iter()
        .find(|t| t.stage == "cancel_all")
        .expect("cancel timing");
    assert_eq!(t.duration_ms(), Some(150), "ack at 3400 − issue 3250");
    // Flatten still escalates on schedule (missed clock), unaffected.
    eng.tick(750 + 5_000, &mut fb);
    assert_eq!(eng.stage_name(), "flatten");
    let flatten_id = eng.flatten_request_id().unwrap().to_string();
    eng.on_cmd_ack(&flatten_id, 750 + 5_100);
    let t = eng
        .timings()
        .iter()
        .find(|t| t.stage == "flatten")
        .expect("flatten timing");
    assert_eq!(t.duration_ms(), Some(100));
}

#[test]
fn no_deescalation_on_heartbeat_resume_and_shutdown_ok_ends() {
    let (mut eng, mut fb) = silent_session_engine();
    eng.tick(1_250, &mut fb);
    eng.tick(1_500, &mut fb);
    assert_eq!(eng.stage_name(), "stand_down");
    // Heartbeats resume — status stays STAND_DOWN, stage unchanged
    // (one-way ladder; only the operator ack releases the runner).
    assert_eq!(
        eng.on_heartbeat(2_000, &hb_frame("s", 9)),
        Status::StandDown
    );
    assert_eq!(eng.stage_name(), "stand_down");
    assert_eq!(eng.missed(), 0, "fresh hb clock, but stage held");
    // SHUTDOWN_OK ends the session: ticks become no-ops.
    assert_eq!(eng.on_shutdown_ok(2_100).len(), 1);
    assert!(eng.shutdown_complete());
    eng.tick(99_000, &mut fb);
    assert_eq!(eng.stage_name(), "stand_down", "no further escalation");
}

#[test]
fn engine_without_connection_stays_silent() {
    let mut eng = EscalationEngine::new(default_cfg());
    let mut fb = MockRestFallback::new(0);
    for t in [0, 1_000, 60_000] {
        assert!(eng.tick(t, &mut fb).is_empty(), "no runner — no events");
    }
    assert_eq!(fb.total_executions(), 0);
}

// ---------------------------------------------------------------------------
// Fire drill (W.6, sim time)
// ---------------------------------------------------------------------------

#[test]
fn drill_runs_full_ladder_with_bounded_stage_timings() {
    let mut eng = EscalationEngine::new(default_cfg());
    let mut fb = MockRestFallback::new(300); // REST confirm delay (cancel+flatten)
    eng.on_runner_connected(0);
    eng.on_heartbeat(50, &hb_frame("paper", 1));
    eng.arm_drill(100);
    let mut now = 100u64;
    let mut saw_status = false;
    while !eng.drill_done() && now < 100 + 10_000 {
        let ev = eng.tick(now, &mut fb);
        saw_status |= ev
            .iter()
            .any(|e| matches!(e, EngineEvent::SendStatus(Status::StandDown)));
        now += 10;
    }
    assert!(saw_status, "drill must push STAND_DOWN status");
    let timings = eng.timings();
    let stages: Vec<&str> = timings.iter().map(|t| t.stage).collect();
    assert!(
        stages.contains(&"stand_down") && stages.contains(&"cancel_all"),
        "full ladder expected, got {stages:?}"
    );
    let cancel = timings
        .iter()
        .find(|t| t.stage == "cancel_all")
        .expect("cancel");
    assert_eq!(cancel.duration_ms(), Some(300), "confirm delay honored");
    assert!(
        cancel.duration_ms().is_some_and(|d| d <= 2_000),
        "W.6 drill gate: cancel ≤ 2 s"
    );
    assert!(
        matches!(eng.drill_phase(), DrillPhase::Shutdown | DrillPhase::Done),
        "drill must reach the shutdown handoff, got {:?}",
        eng.drill_phase()
    );
    // SHUTDOWN_OK completes the drill.
    eng.on_shutdown_ok(now);
    assert!(eng.drill_done());
    assert!(eng.shutdown_complete());
}

#[test]
fn drill_flatten_confirms_within_5s_gate() {
    let mut eng = EscalationEngine::new(default_cfg());
    // Cancel never confirms (failure injection); flatten confirms after
    // 800 ms — inside the W.6 gate (flatten ≤ 5 s), driven by the
    // idempotent retry loop.
    let mut fb = MockRestFallback::new(800).with_fail_cancel();
    eng.on_runner_connected(0);
    eng.on_heartbeat(50, &hb_frame("paper", 1));
    eng.arm_drill(0);
    let mut now = 0u64;
    while !matches!(eng.drill_phase(), DrillPhase::Shutdown | DrillPhase::Done) && now < 20_000 {
        eng.tick(now, &mut fb);
        now += 10;
    }
    let flatten = eng
        .timings()
        .iter()
        .find(|t| t.stage == "flatten")
        .expect("flatten timing");
    assert!(
        flatten.duration_ms().is_some_and(|d| d <= 5_000),
        "W.6 drill gate: flatten ≤ 5 s"
    );
    assert_eq!(flatten.duration_ms(), Some(800));
}

// ---------------------------------------------------------------------------
// Socket-level tests (real threads, tiny config, generous bounds)
// ---------------------------------------------------------------------------

/// Mock wrapped in Arc<Mutex> so a socket test can inspect the seam
/// after the server thread ran it.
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

fn tiny_cfg() -> WatchdogConfig {
    WatchdogConfig {
        listen_port: 0,
        heartbeat_interval_ms: 20,
        warn_after_missed: 2,
        stand_down_after_missed: 3,
        cancel_all_after_missed: 10,
        flatten_after_missed: 20,
        cancel_confirm_timeout_ms: 200,
        flatten_confirm_timeout_ms: 300,
        p0_retry_period_ms: 100,
        drill_stage_gap_ms: 20,
        poll_granularity_ms: 5,
    }
}

fn read_line(sock: &mut TcpStream) -> String {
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

fn write_line(sock: &mut TcpStream, frame: &Frame) {
    let mut wire = encode_frame(frame);
    wire.push('\n');
    use std::io::Write;
    sock.write_all(wire.as_bytes()).expect("write");
}

fn spawn_server(
    cfg: WatchdogConfig,
    fb: Box<dyn RestFallback>,
) -> (std::net::SocketAddr, Arc<AtomicBool>) {
    let mut server = WatchdogServer::bind(cfg, fb).expect("bind");
    let addr = server.local_addr().expect("addr");
    let stop = Arc::new(AtomicBool::new(false));
    server.set_stop_flag(Arc::clone(&stop));
    std::thread::spawn(move || server.serve().expect("serve"));
    (addr, stop)
}

#[test]
fn split_brain_second_connection_is_rejected() {
    let (addr, stop) = spawn_server(tiny_cfg(), Box::new(MockRestFallback::new(0)));
    let mut a = TcpStream::connect(addr).expect("first connect");
    a.set_read_timeout(Some(Duration::from_secs(2)))
        .expect("timeout");
    write_line(&mut a, &Frame::Heartbeat(hb_frame("s", 1)));
    assert_eq!(
        parse_frame(read_line(&mut a).trim()),
        Ok(Frame::Status(Status::Ok))
    );

    let mut b = TcpStream::connect(addr).expect("second connect");
    b.set_read_timeout(Some(Duration::from_secs(2)))
        .expect("timeout");
    let rejected = read_line(&mut b);
    assert_eq!(
        parse_frame(rejected.trim()),
        Ok(Frame::Reject {
            reason: "watchdog already observes a runner connection".into()
        }),
        "second connection must be rejected: {rejected:?}"
    );
    // First runner unaffected.
    write_line(&mut a, &Frame::Heartbeat(hb_frame("s", 2)));
    assert_eq!(
        parse_frame(read_line(&mut a).trim()),
        Ok(Frame::Status(Status::Ok))
    );
    stop.store(true, Ordering::Relaxed);
}

/// Gate 1+2 end-to-end (real time, tiny config): the runner sends ONE
/// heartbeat then hangs — the server escalates stand_down → cancel_all →
/// flatten through the still-open socket AND the mock REST seam inside
/// the scaled bounds. The authoritative ≤2.5 s / ≤7 s numbers are the
/// sim-time engine gates in `crates/runner/tests/watchdog_gates.rs`.
#[test]
fn hung_runner_receives_full_escalation_over_socket() {
    let cfg = tiny_cfg();
    let mock = SharedMock::default();
    let (addr, stop) = spawn_server(cfg.clone(), Box::new(mock.clone()));
    let mut a = TcpStream::connect(addr).expect("connect");
    a.set_read_timeout(Some(Duration::from_secs(10)))
        .expect("timeout");
    let t0 = std::time::Instant::now();
    write_line(&mut a, &Frame::Heartbeat(hb_frame("s", 1)));

    let mut statuses = Vec::new();
    let mut commands = Vec::new();
    let deadline = Duration::from_millis(cfg.stage_after_ms(25) + 2_000);
    while t0.elapsed() < deadline && commands.len() < 2 {
        let line = read_line(&mut a);
        match parse_frame(line.trim()) {
            Ok(Frame::Status(s)) => statuses.push(s),
            Ok(Frame::Command(c)) => commands.push(c),
            Ok(_) => {}
            other => panic!("bad frame: {other:?} ({line:?})"),
        }
    }
    stop.store(true, Ordering::Relaxed);
    assert!(
        statuses.contains(&Status::StandDown),
        "STAND_DOWN expected, got {statuses:?}"
    );
    assert_eq!(
        commands.len(),
        2,
        "cancel_all + flatten expected: {commands:?}"
    );
    assert!(
        matches!(&commands[0], Command::CancelAll { .. }),
        "cancel first: {commands:?}"
    );
    assert!(
        matches!(&commands[1], Command::Flatten { .. }),
        "flatten second: {commands:?}"
    );
    let m = mock.0.lock().expect("mock");
    assert_eq!(
        m.total_executions(),
        2,
        "cancel + flatten executed once each"
    );
    assert!(m.cancel_confirmed() && m.flatten_confirmed());
}
