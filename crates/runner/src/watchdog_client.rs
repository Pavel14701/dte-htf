//! Runner-side watchdog channel (`docs/watchdog_design.md` W.2): a
//! heartbeat thread over 127.0.0.1 TCP plus a bounded inbound command
//! queue the pipeline drains at the TOP of [`crate::pipeline::Pipeline::
//! poll_cycle`] (control-plane > strategy, same priority as Gap/
//! Backpressure in the feed).
//!
//! ## Boundary (deliberately NOT the hot path)
//!
//! The health snapshot is an `Arc<Mutex<...>>` written by the pipeline
//! once per `poll_cycle` and read by the heartbeat thread at 4 Hz
//! (250 ms default) — a doc-boundary note, not a perf concern: neither
//! side ever blocks the event loop (the snapshot lock is held for a
//! handful of integer copies; commands queue without cross-thread
//! signaling and are drained on the next cycle).
//!
//! ## Semantics
//!
//! * one frame per heartbeat: identity + seq + sim/event clock + derived
//!   regime tag + position + equity + open-order count (W.2);
//! * `OK` / `STAND_DOWN` status replies update the inbox; `STAND_DOWN`
//!   is consumed by the pipeline exactly once and latches stand-down
//!   until the `WATCHDOG_ACK` file (W.4);
//! * `CANCEL_ALL` / `FLATTEN` / `SHUTDOWN` / `DRILL` commands queue in a
//!   bounded (64) inbox — overflow drops the NEW command and counts it
//!   (loud stderr + counter), never blocks;
//! * the thread keeps sending after a failed write (a hung watchdog must
//!   not take the runner down); failures are counted;
//! * no reconnect in v0: a lost watchdog socket escalates watchdog-side
//!   (that is its purpose); the runner keeps writing into the void until
//!   [`WatchdogClient::stop`].

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use dte_watchdog::{encode_frame, parse_frame, Command, Frame, Heartbeat, Status};

/// Bounded command inbox (W.2 priority contract). Overflow drops the new
/// command (counted) — a watchdog storm must never wedge the runner.
pub const COMMAND_QUEUE_CAP: usize = 64;

/// Read timeout between heartbeat cadences: how long the response drain
/// waits per read before giving the slot back.
const RESPONSE_READ_TIMEOUT_MS: u64 = 50;

/// The session-level health snapshot the pipeline refreshes each
/// [`crate::pipeline::Pipeline::poll_cycle`] and the heartbeat thread
/// serializes into [`Frame::Heartbeat`] frames (W.2 payload).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HealthSnapshot {
    /// Runner session id (stable for the process lifetime).
    pub session_id: String,
    /// Latest event sim time (ns); 0 before the first market event.
    pub sim_ts_ns: i64,
    /// Derived regime tag (`flat`/`quoting`/`position`/`stand_down`) —
    /// the pipeline derives it from position/orders/latch state; it is
    /// observability only (the strategy's internal Regime is not read
    /// across the strategy seam).
    pub regime_tag: String,
    /// Signed aggregate position, raw qty units (sum over symbols).
    pub position_raw: i64,
    /// Mark-to-market equity, 1e-10 USDT (realized + unrealized).
    pub equity_e10: i128,
    /// Resting-order count (sum over symbols).
    pub open_orders: u32,
    /// Last processed event's sim time (ns); kept separate from
    /// `sim_ts_ns` for the "no progress" diagnosis.
    pub last_event_ns: i64,
}

impl Default for HealthSnapshot {
    /// A healthy "nothing happened yet" snapshot (zero sim ts is the
    /// documented pre-data state — never an epoch-0 lie).
    fn default() -> HealthSnapshot {
        HealthSnapshot {
            session_id: String::new(),
            sim_ts_ns: 0,
            regime_tag: "flat".to_string(),
            position_raw: 0,
            equity_e10: 0,
            open_orders: 0,
            last_event_ns: 0,
        }
    }
}

#[derive(Default)]
struct Inbox {
    commands: VecDeque<Command>,
    stand_down_seen: bool,
    dropped_commands: u64,
}

struct Shared {
    snapshot: Mutex<HealthSnapshot>,
    inbox: Mutex<Inbox>,
    stop: AtomicBool,
    /// `false` = heartbeat producer wedged (the W.1 hung-runner model):
    /// no frames are SENT, but the response drain keeps running — the
    /// socket transport stays live, so the watchdog's STAND_DOWN/commands
    /// still reach the (otherwise stuck) runner. Set only through
    /// [`WatchdogClient::set_heartbeat_enabled`] (test/drill seam).
    hb_enabled: AtomicBool,
    sent_seq: AtomicU64,
    send_failures: AtomicU64,
}

/// Handle to the heartbeat thread. The pipeline holds one client per
/// process (one watchdog connection per runner, W.2).
pub struct WatchdogClient {
    shared: Arc<Shared>,
    writer: Arc<Mutex<TcpStream>>,
    thread: Option<JoinHandle<()>>,
}

impl WatchdogClient {
    /// Connect to the watchdog at `addr` ("127.0.0.1:9410") and spawn
    /// the heartbeat thread at `hb_interval` cadence, serializing
    /// `snapshot` each frame.
    ///
    /// # Errors
    /// TCP connect/socket-option failures propagate (`io::Error`) — the
    /// runner refuses to trade without its requested second line of
    /// defense (fail loud, never degrade silently).
    pub fn connect(
        addr: &str,
        snapshot: HealthSnapshot,
        hb_interval: Duration,
    ) -> std::io::Result<WatchdogClient> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(Duration::from_millis(RESPONSE_READ_TIMEOUT_MS)))?;
        let reader = stream.try_clone()?;
        let shared = Arc::new(Shared {
            snapshot: Mutex::new(snapshot),
            inbox: Mutex::new(Inbox::default()),
            stop: AtomicBool::new(false),
            hb_enabled: AtomicBool::new(true),
            sent_seq: AtomicU64::new(0),
            send_failures: AtomicU64::new(0),
        });
        let writer = Arc::new(Mutex::new(stream));
        let handle = std::thread::Builder::new()
            .name("watchdog-hb".into())
            .spawn({
                let writer = Arc::clone(&writer);
                let shared = Arc::clone(&shared);
                move || heartbeat_loop(reader, writer, hb_interval, shared)
            })?;
        Ok(WatchdogClient {
            shared,
            writer,
            thread: Some(handle),
        })
    }

    /// Drain queued watchdog commands (order preserved; control-plane —
    /// called at the TOP of `poll_cycle`).
    #[must_use]
    pub fn drain_commands(&self) -> Vec<Command> {
        let mut inbox = self.shared.inbox.lock().expect("watchdog inbox poisoned");
        inbox.commands.drain(..).collect()
    }

    /// Consume the STAND_DOWN status flag exactly once (the pipeline
    /// latches on it, W.4).
    #[must_use]
    pub fn take_stand_down(&self) -> bool {
        let mut inbox = self.shared.inbox.lock().expect("watchdog inbox poisoned");
        std::mem::take(&mut inbox.stand_down_seen)
    }

    /// Commands dropped by the bounded-queue cap (diagnostics).
    #[must_use]
    pub fn dropped_commands(&self) -> u64 {
        self.shared
            .inbox
            .lock()
            .expect("watchdog inbox poisoned")
            .dropped_commands
    }

    /// Heartbeat writes that failed after connect (diagnostics: >0 means
    /// the watchdog socket is gone — the watchdog escalates on silence).
    #[must_use]
    pub fn send_failures(&self) -> u64 {
        self.shared.send_failures.load(Ordering::Relaxed)
    }

    /// Heartbeats sent so far (diagnostics/gates).
    #[must_use]
    pub fn sent(&self) -> u64 {
        self.shared.sent_seq.load(Ordering::Relaxed)
    }

    /// Send one frame from the pipeline thread (`CMD_ACK`,
    /// `SHUTDOWN_OK`). Returns whether the write succeeded.
    fn send_frame(&self, frame: &Frame) -> bool {
        let mut wire = encode_frame(frame);
        wire.push('\n');
        let mut w = self.writer.lock().expect("watchdog writer poisoned");
        w.write_all(wire.as_bytes()).is_ok()
    }

    /// Acknowledge one executed command (drill timing datum, W.6).
    pub fn send_cmd_ack(&self, request_id: &str) {
        let _ = self.send_frame(&Frame::CmdAck {
            request_id: request_id.to_string(),
        });
    }

    /// Confirm graceful shutdown to the watchdog (W.3 row 6).
    pub fn send_shutdown_ok(&self) {
        let _ = self.send_frame(&Frame::ShutdownOk);
    }

    /// Stop the heartbeat thread (idempotent; also runs on Drop).
    pub fn stop(&mut self) {
        self.shared.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.thread.take() {
            let _ = h.join();
        }
    }

    /// Test/drill seam: wedge or unwedge the heartbeat PRODUCER (the
    /// W.1 "hung runner" case — busy-loop without heartbeats). While
    /// wedged no frames are sent (seq stalls), but the response drain
    /// keeps running: the socket transport stays live, so the watchdog's
    /// STAND_DOWN status and commands still reach the stuck runner —
    /// exactly the W.3 "process still answers the TCP probe" row.
    /// Production code never calls this.
    pub fn set_heartbeat_enabled(&self, enabled: bool) {
        self.shared.hb_enabled.store(enabled, Ordering::Relaxed);
    }
}

impl Drop for WatchdogClient {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The heartbeat thread body: sleep → serialize snapshot → send frame →
/// drain status/command responses → repeat. Send failures never kill the
/// thread (counted; the watchdog escalates on silence either way).
/// Responses are reassembled across read timeouts (newline framing kept
/// in a small accumulator — a partial line is never re-parsed).
fn heartbeat_loop(
    mut reader: TcpStream,
    writer: Arc<Mutex<TcpStream>>,
    interval: Duration,
    shared: Arc<Shared>,
) {
    let mut acc: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 1024];
    loop {
        if shared.stop.load(Ordering::Relaxed) {
            return;
        }
        std::thread::sleep(interval);
        if shared.stop.load(Ordering::Relaxed) {
            return;
        }
        if shared.hb_enabled.load(Ordering::Relaxed) {
            let snap = shared
                .snapshot
                .lock()
                .expect("watchdog snapshot poisoned")
                .clone();
            let seq = shared.sent_seq.fetch_add(1, Ordering::Relaxed) + 1;
            let frame = Frame::Heartbeat(Heartbeat {
                session_id: snap.session_id.clone(),
                seq,
                sim_ts_ns: snap.sim_ts_ns,
                regime: snap.regime_tag.clone(),
                position_raw: snap.position_raw,
                equity_e10: snap.equity_e10,
                open_orders: snap.open_orders,
            });
            let mut wire = encode_frame(&frame);
            wire.push('\n');
            {
                let mut w = writer.lock().expect("watchdog writer poisoned");
                if w.write_all(wire.as_bytes()).is_err() {
                    shared.send_failures.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        // Drain every available response line; a read timeout ends the
        // drain (the next heartbeat retries). EOF ends the thread: there
        // is nothing to say to a dead watchdog.
        loop {
            match reader.read(&mut chunk) {
                Ok(0) => return,
                Ok(n) => {
                    acc.extend_from_slice(&chunk[..n]);
                    while let Some(pos) = acc.iter().position(|&b| b == b'\n') {
                        let line: Vec<u8> = acc.drain(..=pos).collect();
                        let text = String::from_utf8_lossy(&line[..pos]);
                        handle_response(text.trim_end_matches('\r'), &shared);
                    }
                    if acc.len() > dte_watchdog::FRAME_MAX_BYTES {
                        eprintln!("dte-watchdog: unframed garbage from watchdog — dropped");
                        acc.clear();
                    }
                }
                Err(ref e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    break;
                }
                Err(_) => break,
            }
        }
    }
}

/// Route one decoded watchdog response into the inbox.
fn handle_response(line: &str, shared: &Shared) {
    match parse_frame(line) {
        Ok(Frame::Status(Status::StandDown)) => {
            let mut inbox = shared.inbox.lock().expect("watchdog inbox poisoned");
            inbox.stand_down_seen = true;
        }
        Ok(Frame::Status(Status::Ok)) => {}
        Ok(Frame::Command(cmd)) => {
            let mut inbox = shared.inbox.lock().expect("watchdog inbox poisoned");
            if inbox.commands.len() >= COMMAND_QUEUE_CAP {
                inbox.dropped_commands += 1;
                eprintln!(
                    "dte-runner: watchdog command queue full — dropped {}",
                    cmd_tag(&cmd)
                );
            } else {
                inbox.commands.push_back(cmd);
            }
        }
        Ok(_) => {}
        Err(e) => eprintln!("dte-runner: watchdog frame parse failed: {e}"),
    }
}

/// Short tag for drop/log lines.
fn cmd_tag(cmd: &Command) -> &'static str {
    match cmd {
        Command::CancelAll { .. } => "CANCEL_ALL",
        Command::Flatten { .. } => "FLATTEN",
        Command::Shutdown => "SHUTDOWN",
        Command::Drill => "DRILL",
    }
}
