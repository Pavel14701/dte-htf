//! Known-answer mapping tests (B1/B5) — realistic Bybit v5 fixture shapes
//! → exact `FeedItem`s. Fixture numbers are pinned: orderbook snapshot
//! `u=1136090001`, `seq=969959100000`, `ts=1796600000129`, `cts=1796600000123`.

use dte_bybit::config::BybitConfig;
use dte_bybit::parse::{parse_frame, ParsedMessage};
use dte_bybit::session::Session;
use dte_core::events::{Aggressor, FeedEvent, SnapshotKind, UpdateKind};
use dte_core::fixed::{Price, Qty};
use dte_venue::{FeedItem, SymbolId};

const LOCAL_NS: i64 = 1_234_567;

fn cfg() -> BybitConfig {
    BybitConfig::new(SymbolId(7), "BTCUSDT", true)
}

/// Drive one frame through a session that is already **Live** (snapshot
/// applied first, plus any `pre` frames to close sequence gaps). Returns
/// only the target frame's items.
fn drive_live(text: &str, pre: &[&str]) -> Vec<FeedItem> {
    let mut s = Session::new(&cfg(), None);
    let snapshot = parse_frame(include_str!("fixtures/orderbook_snapshot.json")).expect("snapshot");
    let (_, _) = s.handle_message(snapshot, LOCAL_NS);
    assert_eq!(s.state(), dte_bybit::state::AdapterState::Live);
    for p in pre {
        let pm = parse_frame(p).expect("pre frame");
        let (_, _) = s.handle_message(pm, LOCAL_NS);
    }
    let pm = parse_frame(text).expect("fixture must parse");
    let (items, _) = s.handle_message(pm, LOCAL_NS);
    items
}

/// Drive one frame through a fresh (Buffering) session — for frames that
/// pass through regardless of state (trades, tickers, control).
fn drive(text: &str) -> Vec<FeedItem> {
    let mut s = Session::new(&cfg(), None);
    let pm = parse_frame(text).expect("fixture must parse");
    let (items, _) = s.handle_message(pm, LOCAL_NS);
    items
}

#[test]
fn known_answer_orderbook_snapshot() {
    let items = drive(include_str!("fixtures/orderbook_snapshot.json"));
    assert_eq!(items.len(), 1);
    let FeedItem::Market(FeedEvent::BookLarge(b)) = &items[0] else {
        panic!("snapshot must ride BookLarge, got {:?}", items[0]);
    };
    // B1 mapping: u -> seq, seq -> cross_seq, cts -> exchange_ms, ts -> push_ms.
    assert_eq!(b.seq, 1_136_090_001);
    assert_eq!(b.cross_seq, 969_959_100_000);
    assert_eq!(b.ts.exchange_ms, 1_796_600_000_123);
    assert_eq!(b.ts.push_ms, 1_796_600_000_129);
    assert_eq!(b.ts.local_ns, LOCAL_NS);
    // Replace semantics, ALL levels through the boxed slow path.
    assert_eq!(b.snapshot, SnapshotKind::Replace);
    assert_eq!(b.updates.len(), 100); // 50 bids + 50 asks
                                      // Exact level values (decimal strings → fixed raw).
    assert_eq!(b.updates[0].side, dte_core::book::Side::Bid);
    assert_eq!(b.updates[0].price, Price::from_decimal("47684.50").unwrap());
    assert_eq!(
        b.updates[0].kind,
        UpdateKind::Set(Qty::from_decimal("12.345").unwrap())
    );
    assert_eq!(b.updates[50].side, dte_core::book::Side::Ask);
    assert_eq!(
        b.updates[50].price,
        Price::from_decimal("47684.60").unwrap()
    );
    assert_eq!(
        b.updates[50].kind,
        UpdateKind::Set(Qty::from_decimal("0.100").unwrap())
    );
}

#[test]
fn known_answer_delta_mapping() {
    let items = drive_live(include_str!("fixtures/orderbook_delta_small.json"), &[]);
    assert_eq!(items.len(), 1);
    let FeedItem::Market(FeedEvent::Book(d)) = &items[0] else {
        panic!("3-update delta must stay inline, got {:?}", items[0]);
    };
    assert_eq!(d.seq, 1_136_090_002); // u
    assert_eq!(d.cross_seq, 969_959_100_001); // seq
    assert_eq!(d.ts.exchange_ms, 1_796_600_000_143); // cts
    assert_eq!(d.ts.push_ms, 1_796_600_000_149); // ts
    assert_eq!(d.ts.local_ns, LOCAL_NS);
    assert_eq!(d.snapshot, SnapshotKind::None);
    assert_eq!(d.updates.len(), 3);
    // Set semantics with absolute sizes…
    assert_eq!(
        d.updates.as_slice()[0],
        dte_core::events::BookUpdate {
            side: dte_core::book::Side::Bid,
            price: Price::from_decimal("47684.00").unwrap(),
            kind: UpdateKind::Set(Qty::from_decimal("0.500").unwrap()),
        }
    );
    // …and size "0" → Set(Qty::ZERO) = delete level.
    assert_eq!(
        d.updates.as_slice()[1],
        dte_core::events::BookUpdate {
            side: dte_core::book::Side::Bid,
            price: Price::from_decimal("47683.90").unwrap(),
            kind: UpdateKind::Set(Qty::ZERO),
        }
    );
    assert_eq!(
        d.updates.as_slice()[2],
        dte_core::events::BookUpdate {
            side: dte_core::book::Side::Ask,
            price: Price::from_decimal("47685.10").unwrap(),
            kind: UpdateKind::Set(Qty::from_decimal("1.250").unwrap()),
        }
    );
}

#[test]
fn known_answer_trade() {
    let items = drive(include_str!("fixtures/publicTrade.json"));
    assert_eq!(items.len(), 2, "one FeedEvent::Trade per publicTrade entry");
    let FeedItem::Market(FeedEvent::Trade(t)) = &items[0] else {
        panic!("expected trade, got {:?}", items[0]);
    };
    // B1: entry T -> exchange_ms, message ts -> push_ms, i -> trade_id.
    assert_eq!(t.ts.exchange_ms, 1_796_600_000_150);
    assert_eq!(t.ts.push_ms, 1_796_600_000_152);
    assert_eq!(t.ts.local_ns, LOCAL_NS);
    assert_eq!(t.trade_id, 32_815_647);
    assert_eq!(t.price, Price::from_decimal("47685.50").unwrap());
    assert_eq!(t.qty, Qty::from_decimal("0.012").unwrap());
    assert_eq!(t.aggressor, Some(Aggressor::Buy));
    let FeedItem::Market(FeedEvent::Trade(t)) = &items[1] else {
        panic!("expected trade, got {:?}", items[1]);
    };
    // Real linear shape: UUID string id → deterministic FNV-1a 64
    // (0xa6c1_f99c_36e0_d5c1.. pin the concrete value below).
    assert_eq!(t.trade_id, 16_712_638_744_893_129_033);
    assert_eq!(t.aggressor, Some(Aggressor::Sell));
    assert_eq!(t.price.raw(), 476_854_000);
    assert_eq!(t.qty.raw(), 350_000);
}

#[test]
fn known_answer_ticker_funding() {
    let items = drive(include_str!("fixtures/tickers_funding.json"));
    assert_eq!(
        items.len(),
        2,
        "RefPrice (mark/index) + Funding (rate field)"
    );
    // Addendum mapping: markPrice/indexPrice -> RefPrice (1e-4 raw).
    let FeedItem::Market(FeedEvent::RefPrice(r)) = &items[0] else {
        panic!("expected RefPrice, got {:?}", items[0]);
    };
    assert_eq!(r.mark_raw, 476_974_000); // "47697.40"
    assert_eq!(r.index_raw, 477_087_900); // "47708.79"
    assert_eq!(r.ts.exchange_ms, 1_796_600_000_456);
    assert_eq!(r.ts.push_ms, 1_796_600_000_456); // no cts on tickers
    assert_eq!(r.ts.local_ns, LOCAL_NS);
    // Funding only when the fundingRate FIELD is present; exact at 1e-9.
    let FeedItem::Market(FeedEvent::Funding(f)) = &items[1] else {
        panic!("expected Funding, got {:?}", items[1]);
    };
    assert_eq!(f.rate_e9, 73_570); // "0.00007357" × 1e9
    assert_eq!(f.ts.exchange_ms, 1_796_600_000_456);
}

#[test]
fn ticker_without_funding_is_counted_noop() {
    let mut s = Session::new(&cfg(), None);
    let pm = parse_frame(include_str!("fixtures/tickers_no_funding.json")).expect("parses");
    let (items, _) = s.handle_message(pm, LOCAL_NS);
    assert!(items.is_empty(), "no fundingRate field → no event");
    // TickerOther counted separately below (driven through the reader in
    // the live test); here the parser-level contract is enough.
    assert!(
        matches!(parse_frame(include_str!("fixtures/tickers_no_funding.json")), Ok(ParsedMessage::Tickers(t)) if t.funding_e9.is_none() && t.ref_price.is_none())
    );
}

#[test]
fn known_answer_burst_to_booklarge() {
    // Pre-feed the small delta so the 40-update burst is sequence-adjacent.
    let items = drive_live(
        include_str!("fixtures/orderbook_delta_40.json"),
        &[include_str!("fixtures/orderbook_delta_small.json")],
    );
    assert_eq!(
        items.len(),
        1,
        "one WS message == one FeedEvent (no inline split)"
    );
    let FeedItem::Market(FeedEvent::BookLarge(b)) = &items[0] else {
        panic!("40-update burst must ride BookLarge, got {:?}", items[0]);
    };
    assert_eq!(
        b.snapshot,
        SnapshotKind::None,
        "burst is a delta, not a snapshot"
    );
    assert_eq!(b.seq, 1_136_090_003);
    assert_eq!(b.cross_seq, 969_959_100_002);
    assert_eq!(b.updates.len(), 40);
    assert_eq!(b.updates[0].price.raw(), 476_844_000); // "47684.40"
    assert_eq!(b.updates[20].price.raw(), 476_847_000); // "47684.70"
}

#[test]
fn control_frames_known_answer() {
    // pong / ping / subscribe ack decode without emitting market items.
    let mut s = Session::new(&cfg(), None);
    for name in ["pong.json", "ping.json", "subscribe_ack.json"] {
        let text = match name {
            "pong.json" => include_str!("fixtures/pong.json"),
            "ping.json" => include_str!("fixtures/ping.json"),
            _ => include_str!("fixtures/subscribe_ack.json"),
        };
        let pm = parse_frame(text).expect("control frame parses");
        let (items, _) = s.handle_message(pm, LOCAL_NS);
        assert!(items.is_empty(), "{name} must not emit market events");
    }
    assert!(matches!(
        parse_frame(include_str!("fixtures/pong.json")),
        Ok(ParsedMessage::OpPong)
    ));
    assert!(matches!(
        parse_frame(include_str!("fixtures/ping.json")),
        Ok(ParsedMessage::OpPing)
    ));
    assert!(matches!(
        parse_frame(include_str!("fixtures/subscribe_ack.json")),
        Ok(ParsedMessage::SubscribeAck { success: true })
    ));
}

#[test]
fn known_answer_rest_snapshot_shape() {
    // The REST recovery path decodes the same level/ids contract.
    let rs = dte_bybit::RestSnapshot::new("https://api-testnet.bybit.com", "BTCUSDT");
    let snap = rs
        .parse_body(include_str!("fixtures/rest_snapshot.json"))
        .expect("REST snapshot parses");
    assert_eq!(snap.u, 621_119);
    assert_eq!(snap.seq, 9_699_591_425);
    assert_eq!(snap.push_ms, 1_796_600_000_200);
    assert_eq!(snap.exchange_ms, 1_796_600_000_166);
    assert_eq!(snap.updates.len(), 5);
    // Feeding it through the session produces the same Replace event.
    let mut s = Session::new(&cfg(), None);
    let mut out = Vec::new();
    s.apply_rest_snapshot(&snap, LOCAL_NS, &mut out);
    assert_eq!(out.len(), 1);
    assert!(matches!(
        &out[0],
        FeedItem::Market(FeedEvent::BookLarge(b)) if b.snapshot == SnapshotKind::Replace && b.seq == 621_119
    ));
}
