//! Live production-public e2e (#[ignore] — network required; run
//! manually, see the crate README). Two tests:
//!
//! * `live_okx_stream` — connect to OKX **production public**
//!   (`wss://ws.okx.com:8443/ws/v5/public`, `BTC-USDT-SWAP`; public market
//!   data is open data — no auth, no testnet for this endpoint) and checks
//!   the adapter contract on real data: explicit Replace snapshot,
//!   prevSeqId-chained updates (monotonic or Gap-marked), px-first sanity
//!   (best bid < best ask after applying — the order trap caught on real
//!   wire), zero malformed, zero internal drops, and the reference-price
//!   seam fed from the OKX top of book. Gates: ≥100 book events, ≥10
//!   trades, ≥1 funding sample within a 112 s window (funding-rate pushes
//!   ~once a minute — the window absorbs one full push cycle).
//! * `dump_corpus` — same session shape, dumping every RAW WS frame into
//!   `crates/okx/fuzz/corpus/*.json` (the fuzz corpus; capped by
//!   `DTE_CORPUS_MAX`, default 200).
//!
//! Network etiquette: public read-only market data only, one connection,
//! ≤ 112 s wall clock per test.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use dte_core::events::{FeedEvent, SnapshotKind, UpdateKind};
use dte_core::OrderBook;
use dte_okx::config::OkxConfig;
use dte_okx::OkxFeed;
use dte_venue::reference::ReferencePrice;
use dte_venue::{DisconnectReason, FeedItem, SymbolId, VenueFeed, VenueId};

/// Track seqId continuity per feed: book seqs must be strictly increasing,
/// and any regression is legal only when a Gap marker or Replace
/// preceded it (reconnect resets the anchor).
struct Continuity {
    last_seq: u64,
    regress_ok: bool,
}

impl Continuity {
    fn on_replace(&mut self, seq: u64) {
        self.last_seq = seq;
        self.regress_ok = true;
    }
    fn on_gap(&mut self) {
        self.regress_ok = true;
    }
    fn on_book(&mut self, seq: u64) {
        if seq > self.last_seq {
            self.last_seq = seq;
            self.regress_ok = false;
        } else {
            assert!(
                self.regress_ok,
                "non-monotonic seqId {seq} (last {}) without a Gap/Replace marker",
                self.last_seq
            );
            self.regress_ok = false;
        }
    }
}

struct FeedObs {
    feed: OkxFeed,
    book: OrderBook,
    continuity: Continuity,
    book_events: usize,
    saw_replace: bool,
    saw_live: bool,
    last_event: String,
    reference: ReferencePrice,
}

impl FeedObs {
    fn new(symbol: SymbolId, inst_id: &str) -> FeedObs {
        FeedObs {
            feed: OkxFeed::connect(OkxConfig::new(symbol, inst_id)).expect("prod public connect"),
            book: OrderBook::new(),
            continuity: Continuity {
                last_seq: 0,
                regress_ok: true, // the first snapshot starts anywhere
            },
            book_events: 0,
            saw_replace: false,
            saw_live: false,
            last_event: "(none)".to_string(),
            reference: ReferencePrice::new(),
        }
    }

    /// Poll one item; returns true when the structural gates can stop.
    fn poll_once(&mut self, expect_symbol: SymbolId) -> bool {
        match self.feed.poll() {
            Some(FeedItem::Market(ev)) => {
                // Sane timestamps on EVERY market event.
                let ts = match &ev {
                    FeedEvent::Book(d) => &d.ts,
                    FeedEvent::BookLarge(b) => &b.ts,
                    FeedEvent::Trade(t) => &t.ts,
                    FeedEvent::RefPrice(r) => &r.ts,
                    FeedEvent::Funding(f) => &f.ts,
                };
                assert!(ts.push_ms > 0, "push_ms must be set");
                assert!(ts.local_ns > 0, "local_ns must be a real stamp");
                assert_eq!(
                    match &ev {
                        FeedEvent::Book(d) => d.cross_seq,
                        FeedEvent::BookLarge(b) => b.cross_seq,
                        _ => 0,
                    },
                    0,
                    "OKX has no cross-stream sequence — cross_seq must stay 0"
                );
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
                // Feed the reference-price seam from the OKX top of book.
                if let (Some(bid), Some(ask)) = (self.book.best_bid(), self.book.best_ask()) {
                    self.reference.update(
                        VenueId::REFERENCE,
                        (bid, self.book.best_bid_qty().expect("bid qty")),
                        (ask, self.book.best_ask_qty().expect("ask qty")),
                        ts.local_ns,
                    );
                }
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
                self.continuity.on_gap();
            }
            Some(FeedItem::Disconnected { reason }) => {
                assert!(matches!(reason, DisconnectReason::ConnectionLost));
                self.continuity.regress_ok = true;
            }
            Some(FeedItem::Reconnected { needs_snapshot }) => {
                assert!(needs_snapshot, "reconnect always demands a fresh snapshot");
                self.continuity.regress_ok = true;
            }
            Some(FeedItem::Throttled { .. }) => {}
            None => std::thread::sleep(Duration::from_millis(5)),
        }
        if self.feed.state() == dte_okx::AdapterState::Live {
            self.saw_live = true;
            // px-first sanity on the applied book: with the (8476.98,
            // 415)-style quads, a swapped mapping would put sizes at 1e-4
            // scale into prices and reverse the spread. The state may
            // flip to Live while the consumer is one poll behind — gate
            // on the applied Replace.
            if self.saw_replace {
                if let (Some(bid), Some(ask)) = (self.book.best_bid(), self.book.best_ask()) {
                    assert!(
                        bid.raw() < ask.raw(),
                        "best bid {bid:?} must be below best ask {ask:?} (px/sz swap suspected)"
                    );
                }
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
fn live_okx_stream() {
    let mut obs = FeedObs::new(SymbolId(2), "BTC-USDT-SWAP");
    let deadline = Instant::now() + Duration::from_secs(112);

    let mut trades: usize = 0;
    let mut funding: usize = 0;
    while Instant::now() < deadline {
        obs.poll_once(SymbolId(2));
        let c = obs.feed.counters();
        trades = c.trades_received as usize;
        funding = c.funding_emitted as usize;
        if obs.book_events >= 100 && trades >= 10 && funding >= 1 {
            break;
        }
    }

    let c = obs.feed.counters();
    eprintln!(
        "[live] book={} state={} frames={} snaps={} pings={} reconnects={} malformed={} gaps={} nonmono={} resubs={} checksums(seen/verified/failed/skip0)={}/{}/{}/{} keepalives={} trades={} funding={} funding_empty={} notices={} transport_dc={}",
        obs.book_events, obs.feed.state().name(), c.ws_frames, c.ws_snapshots,
        c.pings_sent, c.reconnects, c.malformed_messages, c.seq_gaps,
        c.non_monotonic_seqid, c.resubscribes,
        c.checksums_seen, c.checksums_verified, c.checksum_failures, c.checksums_skipped_zero,
        c.book_keepalives, c.trades_received, c.funding_emitted, c.funding_empty,
        c.notice_events, c.transport_disconnects
    );

    // Structural contract.
    assert!(obs.saw_replace, "never received a Replace snapshot");
    assert!(obs.saw_live, "state never reached Live");
    assert!(
        obs.book.best_bid().is_some() || obs.book.best_ask().is_some(),
        "book empty while Live (last event: {})",
        obs.last_event
    );
    assert_eq!(c.malformed_messages, 0, "stream must parse clean");
    assert_eq!(c.internal_drops, 0, "zero internal drops");
    assert!(
        c.checksums_verified == 0,
        "wire checksums are deprecated (fixed 0) — a VERIFIED nonzero checksum \
         would mean the venue re-enabled them; failures are the loud path"
    );
    // Combined flow gates (112 s window).
    assert!(
        obs.book_events >= 100,
        "book events {} < 100",
        obs.book_events
    );
    assert!(trades >= 10, "trades {trades} < 10");
    assert!(funding >= 1, "no FundingSample emitted within the window");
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
    let mut cfg = OkxConfig::new(SymbolId(2), "BTC-USDT-SWAP");
    cfg.corpus_dir = Some(dir.clone());
    cfg.corpus_max = max;
    let mut feed = OkxFeed::connect(cfg).expect("prod public connect");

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
    assert!(stored <= max, "corpus cap exceeded");
}
