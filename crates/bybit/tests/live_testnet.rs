//! Live testnet e2e (#[ignore] — network required; run manually, see the
//! crate README). Two tests:
//!
//! * `live_testnet_stream` — connect to Bybit **testnet** with two feeds
//!   (BTCUSDT primary + ETHUSDT — the adapter is one-symbol-per-feed by
//!   design; the test drives two instances and gates on the combined
//!   counts), and checks the B2/B3/B4 contract on real data. Testnet is a
//!   desert: snapshots may be small, `u` may start anywhere, trades may
//!   be minutes apart — assertions are desert-tolerant (book **non-empty**
//!   after Live, deltas monotonic **or Gap-marked**; never "exactly 50
//!   levels", never "u starts at 1"). In busy windows a single BTCUSDT
//!   feed alone delivers 6+ orderbook events/s (corpus run: 178 in 26 s);
//!   the combined ≥100 gate absorbs dead-quiet windows.
//! * `dump_corpus` — same session shape, dumping every RAW WS frame and
//!   one raw REST snapshot body into `crates/bybit/fuzz/corpus/*.json`
//!   (B5 fuzz corpus seeds; capped by `DTE_CORPUS_MAX`, default 200).
//!
//! Network etiquette: testnet only, two connections, ≤ 115 s wall clock.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use dte_bybit::config::BybitConfig;
use dte_bybit::snapshot::{RestSnapshot, SnapshotError};
use dte_bybit::BybitFeed;
use dte_core::events::{FeedEvent, SnapshotKind, UpdateKind};
use dte_core::OrderBook;
use dte_venue::{DisconnectReason, FeedItem, SymbolId, VenueFeed};

/// Track u continuity per feed: deltas must be strictly increasing, and
/// any regression is legal only when a Gap marker or Replace preceded it.
struct Continuity {
    last_u: u64,
    regress_ok: bool,
}

impl Continuity {
    fn on_replace(&mut self, seq: u64) {
        self.last_u = seq;
        self.regress_ok = true;
    }
    fn on_gap(&mut self) {
        self.regress_ok = true;
    }
    fn on_book(&mut self, seq: u64) {
        if seq > self.last_u {
            self.last_u = seq;
            self.regress_ok = false;
        } else {
            assert!(
                self.regress_ok,
                "non-monotonic u {seq} (last {}) without a Gap/Replace marker",
                self.last_u
            );
            self.regress_ok = false;
        }
    }
}

/// Per-feed observation state for the live run.
struct FeedObs {
    feed: BybitFeed,
    book: OrderBook,
    continuity: Continuity,
    book_events: usize,
    saw_replace: bool,
    saw_live: bool,
    last_event: String,
}

impl FeedObs {
    fn new(symbol: SymbolId, ws_symbol: &str) -> FeedObs {
        FeedObs {
            feed: BybitFeed::connect(BybitConfig::new(symbol, ws_symbol, true))
                .expect("testnet connect"),
            book: OrderBook::new(),
            continuity: Continuity {
                last_u: 0,
                regress_ok: true, // the first snapshot starts anywhere
            },
            book_events: 0,
            saw_replace: false,
            saw_live: false,
            last_event: "(none)".to_string(),
        }
    }

    /// Poll one item; returns true when the combined gates can stop.
    fn poll_once(&mut self, expect_symbol: SymbolId) -> bool {
        match self.feed.poll() {
            Some(FeedItem::Market(ev)) => {
                // Sane timestamps on EVERY market event (B3).
                let ts = match &ev {
                    FeedEvent::Book(d) => &d.ts,
                    FeedEvent::BookLarge(b) => &b.ts,
                    FeedEvent::Trade(t) => &t.ts,
                    FeedEvent::RefPrice(r) => &r.ts,
                    FeedEvent::Funding(f) => &f.ts,
                };
                assert!(ts.push_ms > 0, "push_ms must be set");
                assert!(ts.local_ns > 0, "local_ns must be a real stamp");
                match &ev {
                    FeedEvent::Book(d) => {
                        self.book_events += 1;
                        self.continuity.on_book(d.seq);
                    }
                    FeedEvent::BookLarge(b) => {
                        self.book_events += 1;
                        if b.snapshot == SnapshotKind::Replace {
                            self.saw_replace = true;
                            self.continuity.on_replace(b.seq);
                        } else {
                            self.continuity.on_book(b.seq);
                        }
                    }
                    _ => {}
                }
                apply(&mut self.book, &ev);
                self.last_event = format!("{:?}", &ev);
                self.last_event.truncate(400);
            }
            Some(FeedItem::Gap {
                symbol,
                from_seq,
                to_seq,
            }) => {
                assert_eq!(symbol, expect_symbol, "gap must carry the feed's symbol");
                assert!(from_seq <= to_seq, "covered range must be ordered");
                assert!(from_seq > 0, "gap markers never fire before an anchor");
                self.continuity.on_gap();
            }
            Some(FeedItem::Disconnected { reason }) => {
                // Reconnects happen on their own; ResyncRequired would be
                // a contract bug (v1 maps everything to ConnectionLost).
                assert!(matches!(reason, DisconnectReason::ConnectionLost));
                self.continuity.regress_ok = true;
            }
            Some(FeedItem::Reconnected { needs_snapshot }) => {
                assert!(needs_snapshot, "reconnect always demands a fresh snapshot");
                // Deltas are not trusted until the next Replace.
                self.continuity.regress_ok = true;
            }
            Some(FeedItem::Throttled { .. }) => {}
            None => std::thread::sleep(Duration::from_millis(5)),
        }
        if self.feed.state() == dte_bybit::AdapterState::Live {
            self.saw_live = true;
            // Desert-tolerant book assertion: non-empty once the Replace
            // was actually applied (the snapshot may carry far fewer than
            // 50 levels on testnet). The state may flip to Live while the
            // consumer is one poll behind — gate on the applied Replace.
            if self.saw_replace {
                assert!(
                    self.book.best_bid().is_some() || self.book.best_ask().is_some(),
                    "book must be non-empty once Live (last event: {})",
                    self.last_event
                );
            }
        }
        self.saw_replace && self.saw_live
    }
}

/// Apply an event to the local book exactly as the receiver path would.
fn apply(book: &mut OrderBook, ev: &FeedEvent) {
    match ev {
        FeedEvent::BookLarge(b) => {
            if b.snapshot != SnapshotKind::None {
                book.clear();
            }
            for u in b.updates.iter() {
                apply_update(book, u);
            }
        }
        FeedEvent::Book(d) => {
            if d.snapshot != SnapshotKind::None {
                book.clear();
            }
            for u in d.updates.iter() {
                apply_update(book, u);
            }
        }
        _ => {}
    }
}

fn apply_update(book: &mut OrderBook, u: &dte_core::events::BookUpdate) {
    let p = u.price.raw();
    match u.kind {
        UpdateKind::Set(q) => {
            book.set_level(u.side, p, q.raw()).expect("set level");
        }
        UpdateKind::Add(q) => {
            book.add_delta(u.side, p, q.raw()).expect("add delta");
        }
    }
}

#[test]
#[ignore]
fn live_testnet_stream() {
    let mut btc = FeedObs::new(SymbolId(1), "BTCUSDT");
    let mut eth = FeedObs::new(SymbolId(2), "ETHUSDT");
    let deadline = Instant::now() + Duration::from_secs(112);

    let mut trades: usize = 0;
    let mut funding: usize = 0;
    while Instant::now() < deadline {
        // Drain both feeds a little (fair polling).
        btc.poll_once(SymbolId(1));
        eth.poll_once(SymbolId(2));
        let cb = btc.feed.counters();
        let ce = eth.feed.counters();
        trades = (cb.trades_received + ce.trades_received) as usize;
        funding = (cb.funding_emitted + ce.funding_emitted) as usize;
        let book_events = btc.book_events + eth.book_events;
        if book_events >= 100 && trades >= 10 && funding >= 1 {
            break;
        }
    }

    let cb = btc.feed.counters();
    let ce = eth.feed.counters();
    let book_events = btc.book_events + eth.book_events;
    eprintln!(
        "[live] BTC book={} state={} frames={} snaps={} ticker_seen={} ref={} pings={} reconnects={} malformed={} gaps={} nonmono={} transport_dc={}",
        btc.book_events, btc.feed.state().name(), cb.ws_frames, cb.ws_snapshots,
        cb.ticker_updates_seen, cb.ref_prices_emitted, cb.pings_sent,
        cb.reconnects, cb.malformed_messages, cb.gaps_emitted,
        cb.non_monotonic_u, cb.transport_disconnects
    );
    eprintln!(
        "[live] ETH book={} state={} frames={} snaps={} ticker_seen={} ref={} pings={} reconnects={} malformed={} gaps={} nonmono={} transport_dc={} | combined book={book_events} trades={trades} funding={funding}",
        eth.book_events, eth.feed.state().name(), ce.ws_frames, ce.ws_snapshots,
        ce.ticker_updates_seen, ce.ref_prices_emitted, ce.pings_sent,
        ce.reconnects, ce.malformed_messages, ce.gaps_emitted,
        ce.non_monotonic_u, ce.transport_disconnects
    );

    // Structural contract (both feeds).
    for (name, obs, c) in [("BTC", &btc, &cb), ("ETH", &eth, &ce)] {
        assert!(obs.saw_replace, "{name}: never received a Replace snapshot");
        assert!(obs.saw_live, "{name}: state never reached Live");
        assert!(
            obs.book.best_bid().is_some() || obs.book.best_ask().is_some(),
            "{name}: book empty while Live"
        );
        assert_eq!(c.malformed_messages, 0, "{name}: stream must parse clean");
        assert_eq!(c.internal_drops, 0, "{name}: zero internal drops");
        assert!(
            c.ticker_updates_seen >= 1,
            "{name}: no tickers push received"
        );
    }
    // Combined flow gates (desert-tolerant: two symbols, 112 s window).
    assert!(
        book_events >= 100,
        "combined orderbook events {book_events} < 100"
    );
    assert!(trades >= 10, "combined trades {trades} < 10");
    assert!(funding >= 1, "no FundingSample emitted");
}

#[test]
#[ignore]
fn dump_corpus() {
    // Cap via env (README): DTE_CORPUS_MAX, default 200 — small on
    // purpose (network etiquette: one session, bounded).
    let max: usize = std::env::var("DTE_CORPUS_MAX")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200);
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("fuzz")
        .join("corpus");
    let mut cfg = BybitConfig::new(SymbolId(1), "BTCUSDT", true);
    cfg.corpus_dir = Some(dir.clone());
    cfg.corpus_max = max;
    let mut feed = BybitFeed::connect(cfg).expect("testnet connect");

    // One raw REST snapshot body into the corpus as well (B5: the REST
    // fallback shape is part of the parser surface).
    let rest = RestSnapshot::new("https://api-testnet.bybit.com", "BTCUSDT");
    match rest.fetch_raw() {
        Ok(body) => {
            let sink = dte_bybit::CorpusSink::new(dir.clone(), "bybit", max).expect("sink");
            assert!(sink.write("rest", &body));
            eprintln!("[corpus] REST snapshot stored ({} bytes)", body.len());
        }
        Err(e @ SnapshotError::Throttled { .. }) => {
            eprintln!("[corpus] REST fetch throttled ({e}) — WS corpus continues");
        }
        Err(e) => eprintln!("[corpus] REST fetch failed ({e}) — WS corpus continues"),
    }

    // Run until the corpus cap is reached (the sink stops storing) or a
    // bounded wall-clock window passes.
    let deadline = Instant::now() + Duration::from_secs(90);
    while Instant::now() < deadline {
        let written = feed.counters().ws_frames; // proxy for corpus progress
        let _ = feed.poll();
        if written >= max as u64 {
            break;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    let stored = std::fs::read_dir(&dir)
        .expect("corpus dir")
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().map(|x| x == "json").unwrap_or(false))
        .count();
    eprintln!(
        "[corpus] stored {stored} files in {} (cap {max}); final state={}",
        dir.display(),
        feed.state().name()
    );
    assert!(stored >= 20, "corpus run stored only {stored} files");
    assert!(
        stored <= max + 1,
        "corpus cap exceeded (rest file included)"
    );
}
