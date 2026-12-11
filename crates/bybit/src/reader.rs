//! Reader thread (design «Поток исполнения», B3/B4 + backpressure-with-liveness).
//!
//! One blocking WS connection per session, one reconnect loop per feed.
//! Each cycle (≤ [`READ_POLL_TICK`] wide — the socket read timeout):
//!
//! 1. **Liveness first**: if the ping interval elapsed,
//!    `ws.send({"op":"ping"})`; tungstenite-queued auto-Pong frames flush
//!    with that write. WS-level Ping frames are answered on read
//!    (`write_pending` flushes the queued Pong).
//! 2. **Queue full?** (`in_flight >= ws_queue_capacity`) → **skip the
//!    read entirely this cycle**: unread frames stay in the kernel socket
//!    buffer, the TCP receive window closes, Bybit is throttled — exactly
//!    the desired data-preserving backpressure. Liveness writes from (1)
//!    still flow every cycle, so the venue never sees us dead. The
//!    silence timer is refreshed on full cycles (data demonstrably
//!    *is* arriving — it is just queued in the kernel).
//! 3. **Queue not full** → blocking `ws.read()` (≤250 ms; `WouldBlock` /
//!    `TimedOut` io errors = idle tick, not failure) → capture `local_ns`
//!    **immediately after the read, before any parsing** (stamp-then-parse,
//!    B3, structurally: the read seam returns `(Message, i64)`) → parse →
//!    map → `send()`, which can now only briefly park on the tiny
//!    in-flight race window.
//!
//! Net result: **zero internal drops** (events are never discarded —
//! throttling happens in the venue's own socket buffer), TCP backpressure
//! upstream, and ping/pong liveness during sustained backpressure.
//! (`std::sync::mpsc::sync_channel` is the bounded queue; `channel()`
//! unbounded is never used.)
//!
//! Parse failures are counted (`malformed_messages`) and skipped — never
//! silent, never a panic; there are no `unwrap`/`expect` on any parsing
//! path (addendum gate, enforced by `parser_never_panics` + review).
//! Session tear-downs map to `Disconnected{ConnectionLost}` (+ counters
//! naming the exact cause).
//!
//! REST recovery is **asynchronous** (review R1): a big Live gap makes the
//! session record a fetch request; a dedicated worker thread performs the
//! `ureq` call (≤ 5 s timeout) and delivers the snapshot over a bounded
//! one-shot channel — the reader applies it on the next non-throttled
//! cycle. The reader loop stays fully responsive (pings, reads) for the
//! whole resync; see `service_rest_fetch`.

use std::io::ErrorKind;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::SyncSender;
use std::sync::Arc;
use std::time::Duration;

use tungstenite::stream::MaybeTlsStream;
use tungstenite::{Message, WebSocket};

use dte_venue::backoff::sleep_waking_on_shutdown;
use dte_venue::timesync::MonotonicNs;
use dte_venue::FeedItem;

use crate::corpus::CorpusSink;
use crate::counters::{write_shared, Counters, SharedCell};
use crate::parse::{parse_frame, ParsedMessage};
use crate::session::Session;
use crate::snapshot::{SnapshotData, SnapshotError, SnapshotSource};
use crate::state::{backoff_delay, AdapterState, SessionAction, SilenceWatch, WatchVerdict};

/// Idle tick / socket read timeout — bounds every reader cycle so timers,
/// pings and shutdown are checked while idle or throttled.
pub const READ_POLL_TICK: Duration = Duration::from_millis(250);

/// Bounded join wait in `Drop` before the reader thread is detached.
pub const SHUTDOWN_JOIN_WAIT: Duration = Duration::from_secs(2);

/// Everything the reader thread needs. The thread owns it all.
pub(crate) struct ReaderJob {
    pub cfg: crate::config::BybitConfig,
    pub tx: SyncSender<FeedItem>,
    /// Items currently in flight (in the channel, not yet polled). Reader
    /// increments after each successful send; `poll()` decrements on
    /// delivery. Conservative: a stale count only skips a read (safe), an
    /// under-count parks briefly in the blocking send (also safe).
    pub in_flight: Arc<AtomicUsize>,
    pub shared: SharedCell,
    pub shutdown: Arc<AtomicBool>,
    pub snapshots: Arc<dyn SnapshotSource>,
    pub corpus: Option<Arc<CorpusSink>>,
}

/// Blocking send — the last-resort seam (normally `in_flight` gating means
/// this never parks). `false` = consumer gone: exit, don't retry.
fn emit(job: &ReaderJob, item: FeedItem) -> bool {
    if job.tx.send(item).is_ok() {
        job.in_flight.fetch_add(1, Ordering::Relaxed);
        true
    } else {
        false
    }
}

/// Whether this cycle must skip the read (queue full → TCP backpressure).
fn queue_full(job: &ReaderJob) -> bool {
    job.in_flight.load(Ordering::Relaxed) >= job.cfg.ws_queue_capacity
}

/// Why a session loop ended.
enum SessionEnd {
    /// io error / protocol error / server close / silence timeout.
    Lost,
    /// Reader shutdown requested.
    Shutdown,
    /// Consumer dropped the receiver — no point continuing.
    ConsumerGone,
}

/// In-flight REST snapshot fetch (R1): the worker's single-shot result
/// channel. Bounded (`sync_channel(1)`) — the reader polls it with
/// `try_recv` every cycle (never blocks); the worker publishes with
/// `try_send` (never parks; a torn-down session discards the result).
type RestResultRx = std::sync::mpsc::Receiver<Result<SnapshotData, SnapshotError>>;

/// Reader main loop: connect → subscribe → session → backoff → repeat.
pub(crate) fn run(job: ReaderJob) {
    let clock = MonotonicNs::new();
    let mut attempt: u32 = 0;
    let mut ever_connected = false;

    loop {
        if job.shutdown.load(Ordering::Relaxed) {
            return;
        }
        write_shared(&job.shared, |s| s.state = AdapterState::Connecting);
        let url = job.cfg.ws_url();
        let (mut ws, _resp) = match tungstenite::connect(&url) {
            Ok(pair) => pair,
            Err(_) => {
                write_shared(&job.shared, |s| {
                    s.state = AdapterState::Disconnected;
                    s.counters.connect_failures += 1;
                });
                if !emit(
                    &job,
                    FeedItem::Disconnected {
                        reason: dte_venue::DisconnectReason::ConnectionLost,
                    },
                ) {
                    return;
                }
                attempt += 1;
                let delay = backoff_delay(job.cfg.backoff_initial, job.cfg.backoff_cap, attempt);
                sleep_waking_on_shutdown(&job.shutdown, delay);
                continue;
            }
        };
        if set_read_timeout(&mut ws, Some(READ_POLL_TICK)).is_err() {
            continue; // socket misconfigured — treat as a failed connect
        }
        write_shared(&job.shared, |s| {
            if ever_connected {
                s.counters.reconnects += 1;
            }
        });
        if ever_connected
            && !emit(
                &job,
                FeedItem::Reconnected {
                    needs_snapshot: true,
                },
            )
        {
            return;
        }
        ever_connected = true;
        attempt = 0;

        write_shared(&job.shared, |s| s.state = AdapterState::Buffering);
        let mut session = Session::new(&job.cfg, Some(job.snapshots.clone()));
        let mut watch = SilenceWatch::new(
            clock.now_ns(),
            job.cfg.ping_interval,
            job.cfg.silence_timeout,
        );

        let end = run_session(&mut ws, &job, &mut session, &mut watch, &clock);

        write_shared(&job.shared, |s| s.state = AdapterState::Disconnected);
        if matches!(end, SessionEnd::Lost) {
            session.note_transport_disconnect();
        }
        match end {
            SessionEnd::Shutdown | SessionEnd::ConsumerGone => return,
            SessionEnd::Lost => {
                if !emit(
                    &job,
                    FeedItem::Disconnected {
                        reason: dte_venue::DisconnectReason::ConnectionLost,
                    },
                ) {
                    return;
                }
                attempt += 1;
                let delay = backoff_delay(job.cfg.backoff_initial, job.cfg.backoff_cap, attempt);
                sleep_waking_on_shutdown(&job.shutdown, delay);
            }
        }
    }
}

/// One connected session: subscribe, then cycle [read-gate → read/stamp/
/// parse/map/publish → liveness] until lost or shutdown.
fn run_session(
    ws: &mut WebSocket<MaybeTlsStream<std::net::TcpStream>>,
    job: &ReaderJob,
    session: &mut Session,
    watch: &mut SilenceWatch,
    clock: &MonotonicNs,
) -> SessionEnd {
    if ws.send(Message::text(job.cfg.subscribe_frame())).is_err() {
        return SessionEnd::Lost;
    }
    // R1: in-flight REST snapshot fetch (`None` = idle). The fetch runs on
    // a worker thread (R1 — the synchronous call used to freeze ping/pong
    // liveness and socket reads for the whole resync); the result lands
    // here and is applied on the next non-throttled cycle.
    let mut rest_rx: Option<RestResultRx> = None;
    loop {
        if job.shutdown.load(Ordering::Relaxed) {
            return SessionEnd::Shutdown;
        }

        // Keep the async REST snapshot pipeline moving every cycle —
        // spawn the worker when the session requested a fetch, apply the
        // result when it lands. Skipped while throttled (queue full):
        // applying would emit into a full queue (parking the reader); the
        // result simply waits for a non-throttled cycle — pings keep
        // flowing either way, which is the point of the worker thread.
        if !queue_full(job) && !service_rest_fetch(job, session, clock, &mut rest_rx) {
            return SessionEnd::ConsumerGone;
        }

        if queue_full(job) {
            // Backpressure cycle: leave frames in the kernel buffer (TCP
            // window closes on its own); data IS arriving, so neither the
            // silence rule nor the read runs this cycle. Pace the cycle
            // with the poll tick — the reader must not busy-spin while
            // throttled; liveness writes still go out every cycle.
            watch.on_producer_alive(clock.now_ns());
            if liveness_throttled(ws, session, watch, clock).is_err() {
                return SessionEnd::Lost;
            }
            // Queue full: short poll (5 ms) instead of the full 250 ms
            // socket-read timeout — wakes up as soon as the consumer
            // drains, avoiding an artificial 1/4-second delay per cycle.
            // The socket still isn't read during this window (TCP
            // backpressure preserved), but pings keep flowing via the
            // liveness branch that runs BEFORE this check.
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }

        // ---- stamp-then-parse seam: the read result is stamped BEFORE
        // anything touches the payload bytes.
        match ws.read() {
            Ok(msg) => {
                let local_ns = clock.now_ns();
                watch.on_frame(local_ns);
                match handle_frame(ws, job, session, watch, clock, msg, local_ns) {
                    Ok(true) => {}
                    Ok(false) => return SessionEnd::ConsumerGone,
                    Err(_) => return SessionEnd::Lost,
                }
            }
            Err(tungstenite::Error::Io(e))
                if e.kind() == ErrorKind::WouldBlock || e.kind() == ErrorKind::TimedOut =>
            {
                // Idle tick (no frame within the poll tick): run the
                // ping/silence watchdog.
                if liveness(ws, job, session, watch, clock).is_err() {
                    return SessionEnd::Lost;
                }
            }
            Err(_) => return SessionEnd::Lost,
        }
    }
}

/// Watchdog step on an idle cycle (reads running): send the due ping, or
/// declare the connection lost on silence / unanswered pong. `Err` = lost.
fn liveness(
    ws: &mut WebSocket<MaybeTlsStream<std::net::TcpStream>>,
    job: &ReaderJob,
    session: &mut Session,
    watch: &mut SilenceWatch,
    clock: &MonotonicNs,
) -> Result<(), ()> {
    match watch.check(clock.now_ns()) {
        WatchVerdict::Fine => Ok(()),
        WatchVerdict::NeedPing => {
            if send_ping(ws, session, watch, clock) {
                Ok(())
            } else {
                Err(())
            }
        }
        WatchVerdict::Lost => {
            write_shared(&job.shared, |s| s.counters.silence_disconnects += 1);
            Err(())
        }
    }
}

/// Watchdog step while **throttled** (queue full, reads parked): only the
/// ping schedule runs (`check_throttled`) — an unread pong is expected,
/// not evidence of death. Connection death here surfaces via write
/// failures (`ws.send` → session `Lost`) or when the queue drains and
/// normal checks resume. `Err` = lost (write failure only).
fn liveness_throttled(
    ws: &mut WebSocket<MaybeTlsStream<std::net::TcpStream>>,
    session: &mut Session,
    watch: &mut SilenceWatch,
    clock: &MonotonicNs,
) -> Result<(), ()> {
    if watch.check_throttled(clock.now_ns()) == WatchVerdict::NeedPing
        && !send_ping(ws, session, watch, clock)
    {
        return Err(());
    }
    Ok(())
}

/// Send the application ping, latch the pending flag, count it.
fn send_ping(
    ws: &mut WebSocket<MaybeTlsStream<std::net::TcpStream>>,
    session: &mut Session,
    watch: &mut SilenceWatch,
    clock: &MonotonicNs,
) -> bool {
    let now = clock.now_ns();
    if ws.send(Message::text("{\"op\":\"ping\"}")).is_err() {
        return false;
    }
    watch.on_ping_sent(now);
    // Session-owned counter: `flush_shared` mirrors it — direct shared
    // writes would be clobbered by the next mirror.
    session.note_ping_sent();
    true
}

/// Handle one stamped text/control frame. `Ok(false)` = consumer gone.
/// (Errors from `ws.send` are io-level: the session is dead → `Err`.)
fn handle_frame(
    ws: &mut WebSocket<MaybeTlsStream<std::net::TcpStream>>,
    job: &ReaderJob,
    session: &mut Session,
    watch: &mut SilenceWatch,
    clock: &MonotonicNs,
    msg: Message,
    local_ns: i64,
) -> Result<bool, tungstenite::Error> {
    match msg {
        Message::Text(text) => {
            session.note_ws_frame();
            if let Some(sink) = &job.corpus {
                sink.write("ws", &text);
            }
            match parse_frame(&text) {
                Ok(pm) => {
                    if pm == ParsedMessage::OpPong {
                        watch.on_pong();
                    }
                    if pm == ParsedMessage::OpPing {
                        // Bybit-initiated application ping: answer.
                        ws.send(Message::text("{\"op\":\"pong\"}"))?;
                    }
                    let (items, action) = session.handle_message(pm, local_ns);
                    for item in items {
                        if !emit(job, item) {
                            session.mark_consumer_gone();
                            return Ok(false);
                        }
                    }
                    // Mirror engine state + counters (state() contract).
                    flush_shared(job, session);
                    if action == SessionAction::Resubscribe {
                        ws.send(Message::text(job.cfg.subscribe_frame()))?;
                    }
                    // A busy channel also owes its pings on schedule.
                    if watch.check(local_ns) == WatchVerdict::NeedPing
                        && !send_ping(ws, session, watch, clock)
                    {
                        return Err(tungstenite::Error::ConnectionClosed);
                    }
                }
                Err(_) => {
                    // Malformed: counted + skipped, never silent, never a panic.
                    session.note_malformed();
                    flush_shared(job, session);
                }
            }
            Ok(true)
        }
        Message::Ping(_) => {
            // Tungstenite queued a Pong on read — flush it now (liveness).
            ws.flush()?;
            Ok(true)
        }
        Message::Pong(_) => {
            watch.on_pong();
            Ok(true)
        }
        Message::Close(_) => Err(tungstenite::Error::ConnectionClosed),
        _ => {
            // Non-text frame (binary): protocol anomaly on Bybit's JSON
            // channels. Session-owned counter — `flush_shared` mirrors it,
            // a direct shared write would be clobbered by the next text
            // frame's mirror (same contract as `note_ping_sent`).
            session.note_unexpected_frame();
            flush_shared(job, session);
            Ok(true)
        }
    }
}

/// Mirror the engine state + counters into the shared cell.
fn flush_shared(job: &ReaderJob, session: &mut Session) {
    let (state, counters): (AdapterState, Counters) = (session.state(), session.counters());
    write_shared(&job.shared, |s| {
        s.state = state;
        s.counters = counters;
    });
}

/// R1: async REST snapshot pipeline. The fetch runs on a worker thread —
/// the synchronous `ureq` call (up to its 5 s timeout) used to execute ON
/// the reader thread, freezing ping/pong liveness and socket reads for
/// the whole resync.
///
/// * `pending == None` && the session requested a fetch → spawn the
///   worker (bounded result channel, capacity 1 — the worker parks
///   never; a torn-down session discards the result with the receiver).
/// * Result available → apply through
///   [`Session::consume_rest_result`] (the same application path the old
///   synchronous resync used — identical resulting state), emit, mirror
///   counters.
/// * Worker lost without a result (spawn refused / panic — unexpected)
///   → counted fetch failure; the next gap retries, same semantics as a
///   failed HTTP call.
///
/// `false` = consumer gone (the caller must exit the session loop).
fn service_rest_fetch(
    job: &ReaderJob,
    session: &mut Session,
    clock: &MonotonicNs,
    pending: &mut Option<RestResultRx>,
) -> bool {
    if pending.is_none() && session.rest_requested() {
        let src = Arc::clone(&job.snapshots);
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let spawned = std::thread::Builder::new()
            .name("dte-bybit-rest-snapshot".to_string())
            .spawn(move || {
                let result = src.fetch();
                let _ = tx.try_send(result);
            });
        match spawned {
            Ok(_) => *pending = Some(rx),
            Err(_) => {
                // Thread spawn refused (resource exhaustion): same
                // accounting as a failed fetch — the next gap retries.
                let mut out = Vec::new();
                session.consume_rest_result(
                    Err(SnapshotError::Transport("worker spawn failed".into())),
                    clock.now_ns(),
                    &mut out,
                );
                flush_shared(job, session);
                return true;
            }
        }
    }
    let Some(rx) = pending.as_ref() else {
        return true; // nothing requested, nothing in flight
    };
    let mut out = Vec::new();
    match rx.try_recv() {
        Ok(result) => {
            *pending = None;
            session.consume_rest_result(result, clock.now_ns(), &mut out);
        }
        Err(std::sync::mpsc::TryRecvError::Empty) => return true, // still in flight
        Err(std::sync::mpsc::TryRecvError::Disconnected) => {
            // Worker died without delivering (panic) — count it, retry on
            // the next gap.
            *pending = None;
            session.consume_rest_result(
                Err(SnapshotError::Transport("snapshot worker lost".into())),
                clock.now_ns(),
                &mut out,
            );
        }
    }
    for item in out {
        if !emit(job, item) {
            session.mark_consumer_gone();
            return false;
        }
    }
    flush_shared(job, session);
    true
}

/// Set the socket read timeout through the (possibly TLS-wrapped) stream.
/// With native-tls/schannel, partial TLS records stay buffered in the TLS
/// layer, so resuming after a `TimedOut` idle tick is sound. Other TLS
/// backends (not compiled here) are left without a timeout.
fn set_read_timeout(
    ws: &mut WebSocket<MaybeTlsStream<std::net::TcpStream>>,
    timeout: Option<Duration>,
) -> std::io::Result<()> {
    match ws.get_ref() {
        MaybeTlsStream::Plain(s) => s.set_read_timeout(timeout),
        MaybeTlsStream::NativeTls(s) => s.get_ref().set_read_timeout(timeout),
        _ => Ok(()),
    }
}
