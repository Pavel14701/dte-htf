//! Full reader-thread tests against a **local plain-WS server**
//! (`tungstenite::accept` on 127.0.0.1 — no TLS, no network). Covers the
//! stamp-then-parse seam, snapshot/delta/trade/ticker flow, WS-level
//! Ping/Pong, op-level ping/pong, close handling — and the
//! backpressure-with-liveness gate: a full queue across ≥ 20 skip-read
//! cycles with (i) zero dropped events, (ii) ping writes continuing, and
//! (iii) full delivery after the queue drains.

use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use tungstenite::{Message, WebSocket};

use dte_bybit::config::BybitConfig;
use dte_bybit::BybitFeed;
use dte_core::events::{FeedEvent, SnapshotKind};
use dte_venue::{FeedItem, SymbolId, VenueFeed};

/// Bind an ephemeral local port for the server thread.
fn spawn_server(f: impl FnOnce(WebSocket<std::net::TcpStream>) + Send + 'static) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    thread::spawn(move || {
        let (sock, _) = listener.accept().expect("accept");
        sock.set_nodelay(true).ok();
        let ws = tungstenite::accept(sock).expect("handshake");
        f(ws);
    });
    port
}

/// Read one inbound message, skipping anything that is not text, with a
/// deadline; returns the text (panics on deadline — test bug, not data).
fn next_text(ws: &mut WebSocket<std::net::TcpStream>, deadline: Instant) -> String {
    let _ = ws
        .get_ref()
        .set_read_timeout(Some(Duration::from_millis(50)));
    loop {
        assert!(Instant::now() < deadline, "server: client text timeout");
        match ws.read() {
            Ok(Message::Text(t)) => return t,
            Ok(_) => continue,
            Err(tungstenite::Error::Io(e))
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                continue
            }
            Err(e) => panic!("server read failed: {e}"),
        }
    }
}

fn drain_text_prefix(ws: &mut WebSocket<std::net::TcpStream>, deadline: Instant) -> Vec<String> {
    let mut got = Vec::new();
    loop {
        match ws.read() {
            Ok(Message::Text(t)) => got.push(t),
            Ok(_) => continue,
            Err(tungstenite::Error::Io(e))
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                return got
            }
            Err(_) => return got,
        }
        if Instant::now() >= deadline {
            return got;
        }
    }
}

fn cfg_local(port: u16) -> BybitConfig {
    let mut cfg = BybitConfig::new(SymbolId(3), "BTCUSDT", true);
    cfg.ws_url_override = Some(format!("ws://127.0.0.1:{port}"));
    cfg
}

#[test]
fn reader_end_to_end_local_server() {
    let snap_text = include_str!("fixtures/orderbook_snapshot.json").to_string();
    let delta_text = include_str!("fixtures/orderbook_delta_small.json").to_string();

    let port = spawn_server(move |mut ws| {
        // 1. The reader's first write must be the subscribe frame with
        //    all three topics.
        let sub = next_text(&mut ws, Instant::now() + Duration::from_secs(5));
        assert!(sub.contains("\"op\":\"subscribe\""), "got {sub}");
        for topic in [
            "orderbook.50.BTCUSDT",
            "publicTrade.BTCUSDT",
            "tickers.BTCUSDT",
        ] {
            assert!(sub.contains(topic), "missing {topic} in {sub}");
        }
        // 2. Snapshot then one delta (u consecutive — no gap).
        ws.send(Message::text(snap_text)).expect("send snapshot");
        ws.send(Message::text(delta_text)).expect("send delta");
        // Hold the session open so the test can observe the Live state
        // (the rest arrives only after this window).
        thread::sleep(Duration::from_millis(300));
        // 3. WS-level Ping: the reader must answer with a Pong frame
        //    (tungstenite auto-queue + reader flush).
        ws.send(Message::Ping(vec![1, 2, 3]))
            .expect("send ping frame");
        // 4. Op-level ping text: the reader answers {"op":"pong"}.
        ws.send(Message::text("{\"op\":\"ping\",\"ts\":1}"))
            .expect("send op ping");
        // Observe pong frame + op pong text.
        let deadline = Instant::now() + Duration::from_secs(5);
        let (mut saw_pong_frame, mut saw_op_pong) = (false, false);
        while !(saw_pong_frame && saw_op_pong) && Instant::now() < deadline {
            match ws.read() {
                Ok(Message::Pong(_)) => saw_pong_frame = true,
                Ok(Message::Text(t)) if t.contains("\"op\":\"pong\"") => saw_op_pong = true,
                Ok(_) => {}
                Err(tungstenite::Error::Io(e))
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut => {}
                Err(e) => panic!("server: {e}"),
            }
        }
        assert!(saw_pong_frame, "no WS-level Pong frame answered");
        assert!(saw_op_pong, "no op-level pong text answered");
        // 5. Close: the reader must surface Disconnected{ConnectionLost}.
        ws.close(None).expect("close");
        ws.flush().expect("flush close");
        let _ = drain_text_prefix(&mut ws, Instant::now() + Duration::from_millis(500));
    });

    let mut feed = BybitFeed::connect(cfg_local(port)).expect("connect");
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut saw_replace = false;
    let mut saw_delta = false;
    let mut saw_disconnected = false;
    let mut live_seen = false;
    let mut last_local_ns = 0i64;
    while Instant::now() < deadline && !(saw_replace && saw_delta && saw_disconnected) {
        match feed.poll() {
            Some(FeedItem::Market(FeedEvent::BookLarge(b))) => {
                // Stamp-then-parse: local_ns captured before parsing, so
                // every mapped event carries a real monotonic stamp.
                assert!(b.ts.local_ns > 0);
                assert!(b.ts.local_ns >= last_local_ns, "local_ns must be monotonic");
                last_local_ns = b.ts.local_ns;
                assert_eq!(b.snapshot, SnapshotKind::Replace);
                assert_eq!(b.seq, 1_136_090_001);
                assert_eq!(b.updates.len(), 100);
                saw_replace = true;
            }
            Some(FeedItem::Market(FeedEvent::Book(d))) => {
                assert!(d.ts.local_ns > 0 && d.ts.local_ns >= last_local_ns);
                last_local_ns = d.ts.local_ns;
                assert_eq!(d.seq, 1_136_090_002, "consecutive delta, no gap");
                saw_delta = true;
            }
            Some(FeedItem::Disconnected { reason }) => {
                assert!(matches!(
                    reason,
                    dte_venue::DisconnectReason::ConnectionLost
                ));
                saw_disconnected = true;
            }
            Some(other) => panic!("unexpected item {other:?}"),
            None => thread::sleep(Duration::from_millis(2)),
        }
        // The state must have reached Live while the session ran; latch
        // it — the server's Close may legitimately flip the live state
        // back to Disconnected between two polls.
        live_seen |= feed.state() == dte_bybit::AdapterState::Live;
    }
    assert!(live_seen, "state never reached Live");
    assert!(saw_replace, "never saw the Replace snapshot");
    assert!(saw_delta, "never saw the delta");
    assert!(
        saw_disconnected,
        "never saw Disconnected after server close"
    );
    assert!(
        feed.counters().malformed_messages == 0,
        "no malformed frames in this scripted session"
    );
}

#[test]
fn unexpected_non_text_frame_counter_survives_flush() {
    // C4 review gate: a non-text (binary) frame on Bybit's JSON channels is
    // a protocol anomaly — counted. The count must live in the SESSION
    // (`note_unexpected_frame`) so the next text frame's `flush_shared`
    // mirror carries it; a direct SharedCell write would be clobbered back
    // to 0 by that mirror (lost telemetry).
    let snap_text = include_str!("fixtures/orderbook_snapshot.json").to_string();
    let delta_text = include_str!("fixtures/orderbook_delta_small.json").to_string();

    let port = spawn_server(move |mut ws| {
        let sub = next_text(&mut ws, Instant::now() + Duration::from_secs(5));
        assert!(sub.contains("\"op\":\"subscribe\""), "got {sub}");
        // 1. Non-text frame: counted, never silently ignored.
        ws.send(Message::Binary(vec![0xDE, 0xAD, 0xBE, 0xEF]))
            .expect("send binary frame");
        // 2. Valid text frames afterwards: their counter mirrors must NOT
        //    reset unexpected_frames.
        ws.send(Message::text(snap_text)).expect("send snapshot");
        ws.send(Message::text(delta_text)).expect("send delta");
        // Hold the session open while the client drains and latches the
        // counter, then close (client sees Disconnected; already done).
        thread::sleep(Duration::from_millis(800));
        ws.close(None).expect("close");
        ws.flush().expect("flush close");
    });

    let mut feed = BybitFeed::connect(cfg_local(port)).expect("connect");
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut saw_replace = false;
    let mut saw_delta = false;
    while Instant::now() < deadline && !(saw_replace && saw_delta) {
        match feed.poll() {
            Some(FeedItem::Market(FeedEvent::BookLarge(_))) => saw_replace = true,
            Some(FeedItem::Market(FeedEvent::Book(_))) => saw_delta = true,
            Some(FeedItem::Disconnected { .. }) => break,
            Some(_) => {}
            None => thread::sleep(Duration::from_millis(2)),
        }
    }
    assert!(saw_replace && saw_delta, "text frames must still flow");
    // The counter must equal 1 AFTER the text frames were mirrored: a
    // direct shared write is zeroed by the next `flush_shared` (the bug);
    // the session-owned count survives it (the fix).
    let mut unexpected = 0;
    let cdeadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < cdeadline {
        unexpected = feed.counters().unexpected_frames;
        if unexpected == 1 {
            break;
        }
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(
        unexpected, 1,
        "unexpected_frames must survive the text-frame counter flush"
    );
    drop(feed);
}

/// One flood-style delta frame (same wire shape as the backpressure test).
fn delta_frame(u: u64) -> String {
    format!(
        "{{\"topic\":\"orderbook.50.BTCUSDT\",\"type\":\"delta\",\"ts\":{},\"cts\":{},\"u\":{},\"seq\":{},\"data\":{{\"b\":[[\"47684.00\",\"0.001\"]],\"a\":[]}}}}",
        1_796_600_000_000i64 + u as i64,
        1_796_600_000_000i64 + u as i64,
        u,
        969_959_100_000u64 + (u - 1_136_090_001),
    )
}

/// R1 test harness: a slow local plain-HTTP REST snapshot server — reads
/// the request head, waits `delay`, then answers one valid
/// `/v5/market/orderbook` body (u=1_136_091_000, above the gap deltas).
/// Returns the bound port.
fn spawn_slow_rest_server(delay: Duration) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    thread::spawn(move || {
        let (mut sock, _) = listener.accept().expect("accept");
        sock.set_read_timeout(Some(Duration::from_secs(5))).ok();
        let mut buf = [0u8; 2048];
        let _ = std::io::Read::read(&mut sock, &mut buf);
        thread::sleep(delay);
        let body = r#"{"retCode":0,"retMsg":"OK","result":{"s":"BTCUSDT","b":[["47684.10","0.500000"]],"a":[["47684.20","0.400000"]],"ts":1796600099999,"u":1136091000,"seq":969959100999,"cts":1796600099888},"retExtInfo":{},"time":1796600100000}"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = std::io::Write::write_all(&mut sock, resp.as_bytes());
        let _ = std::io::Write::flush(&mut sock);
    });
    port
}

#[test]
fn rest_resync_keeps_reader_live() {
    // R1 gate: while an in-flight REST resync is slow (2 s), the reader
    // loop stays fully responsive — frames keep flowing and op pings keep
    // going out — and the delivered snapshot applies exactly like the old
    // synchronous path (Replace, `last_u` never rewinds).
    const GAP_U: u64 = 1_136_090_101; // missing 1_136_090_002..=...100 = 99 > 16
    const REST_U: u64 = 1_136_091_000;

    let snap_text = include_str!("fixtures/orderbook_snapshot.json").to_string();
    let rest_port = spawn_slow_rest_server(Duration::from_secs(2));

    let pings_seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let pings2 = Arc::clone(&pings_seen);

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let server = thread::spawn(move || {
        let (sock, _) = listener.accept().expect("accept");
        sock.set_nodelay(true).ok();
        sock.set_read_timeout(Some(Duration::from_millis(50))).ok();
        let mut ws = tungstenite::accept(sock).expect("handshake");
        let sub = next_text(&mut ws, Instant::now() + Duration::from_secs(5));
        assert!(sub.contains("\"op\":\"subscribe\""));
        ws.send(Message::text(snap_text)).expect("send snapshot");
        // Big gap → Gap marker + async REST request (worker → the slow
        // local HTTP server above).
        ws.send(Message::text(delta_frame(GAP_U)))
            .expect("send gap delta");
        // Chained delta DURING the fetch window: the old synchronous path
        // delivered it only AFTER the fetch; the async reader must
        // process it while the resync is in flight.
        ws.send(Message::text(delta_frame(GAP_U + 1)))
            .expect("send in-flight delta");
        // Liveness window (1.5 s < the 2 s REST delay): count + answer op
        // pings — the reader must keep its ping schedule during resync.
        let window_end = Instant::now() + Duration::from_millis(1500);
        while Instant::now() < window_end {
            match ws.read() {
                Ok(Message::Text(t)) if t.contains("\"op\":\"ping\"") => {
                    pings2.fetch_add(1, Ordering::Relaxed);
                    ws.send(Message::text("{\"op\":\"pong\",\"ts\":1}")).ok();
                }
                Ok(_) => {}
                Err(tungstenite::Error::Io(e))
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut => {}
                Err(_) => break,
            }
        }
        // Keep the session open until the client observed the Replace,
        // answering pings, then close.
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            match ws.read() {
                Ok(Message::Text(t)) if t.contains("\"op\":\"ping\"") => {
                    pings2.fetch_add(1, Ordering::Relaxed);
                    ws.send(Message::text("{\"op\":\"pong\",\"ts\":1}")).ok();
                }
                Ok(_) => {}
                Err(tungstenite::Error::Io(e))
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut => {}
                Err(_) => break,
            }
        }
        ws.close(None).ok();
        ws.flush().ok();
    });

    let mut cfg = cfg_local(port);
    cfg.ping_interval = Duration::from_millis(300); // aggressive pings
    cfg.rest_base_override = Some(format!("http://127.0.0.1:{rest_port}"));
    let mut feed = BybitFeed::connect(cfg).expect("connect");

    let deadline = Instant::now() + Duration::from_secs(30);
    let mut saw_gap = false;
    let mut saw_inflight_delta = false;
    let mut saw_replace = false;
    let mut live_seen = false;
    while Instant::now() < deadline && !(saw_gap && saw_inflight_delta && saw_replace) {
        match feed.poll() {
            Some(FeedItem::Gap {
                symbol: _,
                from_seq,
                to_seq,
            }) => {
                assert_eq!((from_seq, to_seq), (1_136_090_002, 1_136_090_100));
                saw_gap = true;
            }
            Some(FeedItem::Market(FeedEvent::Book(d))) => {
                if d.seq == GAP_U + 1 {
                    saw_inflight_delta = true;
                }
            }
            Some(FeedItem::Market(FeedEvent::BookLarge(b))) => {
                if b.seq == REST_U {
                    // The REST Replace must land AFTER the in-flight delta
                    // was processed: proof the reader loop did not block
                    // on the fetch.
                    assert!(
                        saw_inflight_delta,
                        "in-flight delta must be processed DURING the resync window"
                    );
                    saw_replace = true;
                }
            }
            Some(FeedItem::Disconnected { .. }) => break,
            Some(_) => {}
            None => thread::sleep(Duration::from_millis(2)),
        }
        live_seen |= feed.state() == dte_bybit::AdapterState::Live;
    }
    // Latch counters while the server is still up (closing it legitimately
    // tears the session down).
    let c = feed.counters();
    let _ = server.join();
    drop(feed);

    assert!(saw_gap, "never saw the Gap marker");
    assert!(
        saw_inflight_delta,
        "the delta sent during the fetch window was not processed"
    );
    assert!(saw_replace, "never saw the REST Replace");
    assert!(live_seen, "state never reached Live");
    assert_eq!(c.rest_resyncs, 1, "exactly one resync request");
    assert_eq!(c.rest_fetch_failures, 0, "the slow fetch must succeed");
    assert_eq!(c.internal_drops, 0);
    assert!(
        c.pings_sent >= 2,
        "reader must keep pinging during the resync window, sent {}",
        c.pings_sent
    );
    let pings = pings_seen.load(Ordering::Relaxed);
    assert!(
        pings >= 2,
        "venue-visible pings during the resync window: {pings}"
    );
}

#[test]
fn backpressure_full_queue_no_drops_liveness() {
    const FLOOD: u64 = 160;
    const PAUSE_AFTER: usize = 40;
    const PAUSE: Duration = Duration::from_millis(5200); // ≥ 20 reader cycles @250 ms

    let snap_text = include_str!("fixtures/orderbook_snapshot.json").to_string();
    let stop = Arc::new(AtomicBool::new(false));
    let pings_seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let stop2 = Arc::clone(&stop);
    let pings2 = Arc::clone(&pings_seen);

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let server = thread::spawn(move || {
        let (sock, _) = listener.accept().expect("accept");
        sock.set_nodelay(true).ok();
        sock.set_read_timeout(Some(Duration::from_millis(50))).ok();
        let mut ws = tungstenite::accept(sock).expect("handshake");
        let sub = next_text(&mut ws, Instant::now() + Duration::from_secs(5));
        assert!(sub.contains("\"op\":\"subscribe\""));
        // Blast the snapshot + FLOOD consecutive deltas. They queue in the
        // client's kernel socket buffer once its 8-slot channel is full —
        // the sends must not block for the test to stay in the intended
        // timeline (total ≈ 27 KB, far below the loopback rcvbuf).
        ws.send(Message::text(snap_text)).expect("send snapshot");
        let base_u = 1_136_090_002u64;
        for i in 0..FLOOD {
            let u = base_u + i;
            let frame = format!(
                "{{\"topic\":\"orderbook.50.BTCUSDT\",\"type\":\"delta\",\"ts\":{},\"cts\":{},\"u\":{},\"seq\":{},\"data\":{{\"b\":[[\"47684.00\",\"0.001\"]],\"a\":[]}}}}",
                1_796_600_000_000i64 + u as i64,
                1_796_600_000_000i64 + u as i64,
                u,
                969_959_100_000u64 + (u - 1_136_090_001),
            );
            ws.send(Message::text(frame)).expect("send flood frame");
        }
        // Liveness phase: answer every op ping until released.
        while !stop2.load(Ordering::Relaxed) {
            match ws.read() {
                Ok(Message::Text(t)) if t.contains("\"op\":\"ping\"") => {
                    pings2.fetch_add(1, Ordering::Relaxed);
                    ws.send(Message::text("{\"op\":\"pong\",\"ts\":1}")).ok();
                }
                Ok(_) => {}
                Err(tungstenite::Error::Io(e))
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut => {}
                Err(_) => break,
            }
        }
    });

    let mut cfg = cfg_local(port);
    cfg.ws_queue_capacity = 8; // tiny on purpose — throttle quickly
    cfg.ping_interval = Duration::from_millis(300); // aggressive pings
    cfg.silence_timeout = Duration::from_secs(30);
    let mut feed = BybitFeed::connect(cfg).expect("connect");

    let deadline = Instant::now() + Duration::from_secs(60);
    let expected = 1 + FLOOD as usize; // Replace + deltas
    let mut received: Vec<u64> = Vec::with_capacity(expected);
    let mut paused = false;
    let started = Instant::now();

    while received.len() < expected && Instant::now() < deadline {
        match feed.poll() {
            Some(FeedItem::Market(FeedEvent::BookLarge(b))) => received.push(b.seq),
            Some(FeedItem::Market(FeedEvent::Book(d))) => received.push(d.seq),
            Some(other) => panic!("backpressure test must not see control items: {other:?}"),
            None => {
                thread::sleep(Duration::from_millis(10)); // slow consumer
                if !paused && received.len() >= PAUSE_AFTER {
                    paused = true;
                    thread::sleep(PAUSE); // queue stays full across ≥ 20 cycles
                }
            }
        }
    }

    // Read live state + counters while the server is still up (stopping
    // it legitimately tears the session down via transport error).
    let was_live = feed.state() == dte_bybit::AdapterState::Live;
    let c = feed.counters();
    stop.store(true, Ordering::Relaxed);
    let _ = server.join();
    drop(feed);

    assert!(
        received.len() == expected,
        "dropped data under backpressure: {} of {} (took {:?})",
        received.len(),
        expected,
        started.elapsed()
    );
    // (iii) order preserved: Replace seq first, then consecutive deltas.
    assert_eq!(received[0], 1_136_090_001);
    for (k, seq) in received[1..].iter().enumerate() {
        assert_eq!(*seq, 1_136_090_002 + k as u64, "out of order at {k}");
    }
    // (ii) ping writes continued while the queue was full.
    let pings = pings_seen.load(Ordering::Relaxed);
    assert!(
        pings >= 5,
        "expected ≥5 pings during the throttle window, saw {pings}"
    );
    assert!(c.pings_sent >= 5, "reader counters: {} pings", c.pings_sent);
    // (i) zero internal drops — the standing proof-of-no-drop counter.
    assert_eq!(c.internal_drops, 0);
    assert_eq!(c.malformed_messages, 0);
    assert_eq!(c.non_monotonic_u, 0);
    assert!(was_live, "session must be Live after the throttle window");
}
