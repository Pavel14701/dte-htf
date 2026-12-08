//! Known-answer mapping tests — realistic OKX v5 fixture shapes → exact
//! `FeedItem`s (PR 3b gate: the OKX↔FeedItem mapping, wire shapes
//! verified against `https://www.okx.com/docs-v5/en/`).
//!
//! Fixture numbers are pinned: books snapshot `seqId=123456`,
//! `prevSeqId=-1`, `ts=1597026383085`. **The px/sz order trap is pinned by
//! exact raw values**: `["8476.98", "415", ...]` must map to price
//! `84_769_800` raw (8476.98 × 1e-4) and size `415_000_000` raw (415 ×
//! 1e-6). A size-first (swapped) mapping would yield price 4_150_000 and
//! fail these assertions loudly — see README («Wire mapping»).

use dte_core::book::Side;
use dte_core::events::{Aggressor, FeedEvent, SnapshotKind, UpdateKind};
use dte_core::fixed::{Price, Qty};
use dte_okx::config::OkxConfig;
use dte_okx::parse::{books_checksum, crc32_ieee, parse_frame, ParsedMessage};
use dte_okx::session::Session;
use dte_venue::{FeedItem, SymbolId};

const LOCAL_NS: i64 = 1_234_567;

fn cfg() -> OkxConfig {
    OkxConfig::new(SymbolId(7), "BTC-USDT-SWAP")
}

/// Drive one frame through a session that is already **Live** (the
/// explicit snapshot applied first, plus any `pre` frames to close the
/// sequence chain). Returns only the target frame's items.
fn drive_live(text: &str, pre: &[&str]) -> Vec<FeedItem> {
    let mut s = Session::new(&cfg());
    let snapshot = parse_frame(include_str!("fixtures/books_snapshot.json")).expect("snapshot");
    let (items, _) = s.handle_message(snapshot, LOCAL_NS);
    assert_eq!(items.len(), 1, "snapshot emits exactly the Replace");
    assert_eq!(s.state(), dte_okx::AdapterState::Live);
    for p in pre {
        let pm = parse_frame(p).expect("pre frame");
        let (items, _) = s.handle_message(pm, LOCAL_NS);
        // Pre frames must chain cleanly (no gap markers).
        assert!(
            items.iter().all(|i| matches!(i, FeedItem::Market(_))),
            "pre frame introduced a gap: {items:?}"
        );
    }
    let pm = parse_frame(text).expect("fixture must parse");
    let (items, _) = s.handle_message(pm, LOCAL_NS);
    items
}

/// Drive one frame through a fresh (Buffering) session — for frames that
/// pass through regardless of state (trades, funding, control).
fn drive(text: &str) -> Vec<FeedItem> {
    let mut s = Session::new(&cfg());
    let pm = parse_frame(text).expect("fixture must parse");
    let (items, _) = s.handle_message(pm, LOCAL_NS);
    items
}

#[test]
fn known_answer_books_snapshot_px_first_pinned() {
    let items = drive(include_str!("fixtures/books_snapshot.json"));
    assert_eq!(items.len(), 1);
    let FeedItem::Market(FeedEvent::BookLarge(b)) = &items[0] else {
        panic!("snapshot must ride BookLarge, got {:?}", items[0]);
    };
    // Mapping: seqId → seq; NO cross-stream sequence on OKX → 0; one ts
    // → exchange_ms AND push_ms; local_ns = the stamp-then-parse stamp.
    assert_eq!(b.seq, 123_456);
    assert_eq!(b.cross_seq, 0, "OKX has no cross-stream sequence");
    assert_eq!(b.ts.exchange_ms, 1_597_026_383_085);
    assert_eq!(b.ts.push_ms, 1_597_026_383_085);
    assert_eq!(b.ts.local_ns, LOCAL_NS);
    assert_eq!(b.snapshot, SnapshotKind::Replace);
    assert_eq!(b.updates.len(), 6); // 3 bids + 3 asks, wire order preserved
                                    // **THE ORDER TRAP**: element 0 is the PRICE, element 1 is the SIZE
                                    // (docs: "8476.98 is the depth price, 415 is the quantity"). A
                                    // size-first mapping would produce price 4_150_000 here — fail.
    assert_eq!(b.updates[0].side, Side::Bid);
    assert_eq!(b.updates[0].price, Price::from_decimal("8476.97").unwrap());
    assert_eq!(
        b.updates[0].kind,
        UpdateKind::Set(Qty::from_decimal("256").unwrap())
    );
    // Ask side: first ask is ["8476.98", "415", ...].
    assert_eq!(b.updates[3].side, Side::Ask);
    assert_eq!(b.updates[3].price, Price::from_decimal("8476.98").unwrap());
    assert_eq!(
        b.updates[3].kind,
        UpdateKind::Set(Qty::from_decimal("415").unwrap())
    );
    // Wire values are distinguishable: raw price and raw qty differ in
    // scale, so no accidental px==sz coincidence could mask a swap.
    let UpdateKind::Set(sz415) = b.updates[3].kind else {
        panic!("snapshot levels are Set updates");
    };
    assert_ne!(b.updates[3].price.raw(), sz415.raw());
    // Deprecated liqOrders ("0") and numOrders ("13") are validated for
    // shape but not mapped — no field can carry them.
    assert!(matches!(b.updates[0].kind, UpdateKind::Set(_)));
}

#[test]
fn known_answer_books_update_and_delete_via_zero() {
    let items = drive_live(include_str!("fixtures/books_update_small.json"), &[]);
    assert_eq!(items.len(), 1);
    let FeedItem::Market(FeedEvent::Book(d)) = &items[0] else {
        panic!("3-update delta must stay inline, got {:?}", items[0]);
    };
    assert_eq!(d.seq, 123_457); // seqId
    assert_eq!(d.cross_seq, 0);
    assert_eq!(d.ts.exchange_ms, 1_597_026_483_085);
    assert_eq!(d.ts.push_ms, 1_597_026_483_085);
    assert_eq!(d.ts.local_ns, LOCAL_NS);
    assert_eq!(d.snapshot, SnapshotKind::None);
    assert_eq!(d.updates.len(), 3);
    // Wire order preserved inside the message: bids first, then asks.
    let ups = d.updates.as_slice();
    assert_eq!(ups[0].side, Side::Bid);
    assert_eq!(ups[0].price, Price::from_decimal("8476.97").unwrap());
    assert_eq!(
        ups[0].kind,
        UpdateKind::Set(Qty::from_decimal("255").unwrap())
    );
    // Absolute sizes + `sz == "0"` → Set(Qty::ZERO) = delete level.
    assert_eq!(ups[1].side, Side::Ask);
    assert_eq!(ups[1].price, Price::from_decimal("8477.34").unwrap());
    assert_eq!(ups[1].kind, UpdateKind::Set(Qty::ZERO));
    assert_eq!(ups[2].side, Side::Ask);
    assert_eq!(ups[2].price, Price::from_decimal("8477.5").unwrap());
    assert_eq!(
        ups[2].kind,
        UpdateKind::Set(Qty::from_decimal("10").unwrap())
    );
}

#[test]
fn known_answer_burst_over_sixteen_is_one_booklarge() {
    let items = drive_live(
        include_str!("fixtures/books_update_burst.json"),
        &[include_str!("fixtures/books_update_small.json")],
    );
    assert_eq!(items.len(), 1, "one WS message == one FeedEvent");
    let FeedItem::Market(FeedEvent::BookLarge(b)) = &items[0] else {
        panic!("20-update burst must ride BookLarge, got {:?}", items[0]);
    };
    assert_eq!(b.snapshot, SnapshotKind::None);
    assert_eq!(b.updates.len(), 20);
    assert_eq!(b.seq, 123_458);
}

#[test]
fn known_answer_trade_mapping() {
    let items = drive(include_str!("fixtures/trades.json"));
    assert_eq!(items.len(), 2, "one FeedEvent::Trade per trades entry");
    let FeedItem::Market(FeedEvent::Trade(t)) = &items[0] else {
        panic!("expected trade, got {:?}", items[0]);
    };
    // Mapping: tradeId string → u64; side "buy" (taker) → Aggressor::Buy;
    // ONE ts → exchange_ms AND push_ms (documented OKX single-timestamp).
    assert_eq!(t.trade_id, 184_219_345);
    assert_eq!(t.aggressor, Some(Aggressor::Buy));
    assert_eq!(t.price, Price::from_decimal("8476.98").unwrap());
    assert_eq!(t.qty, Qty::from_decimal("1").unwrap());
    assert_eq!(t.ts.exchange_ms, 1_597_026_383_085);
    assert_eq!(t.ts.push_ms, 1_597_026_383_085);
    assert_eq!(t.ts.local_ns, LOCAL_NS);
    let FeedItem::Market(FeedEvent::Trade(t2)) = &items[1] else {
        panic!("expected trade, got {:?}", items[1]);
    };
    assert_eq!(t2.trade_id, 184_219_346);
    assert_eq!(t2.aggressor, Some(Aggressor::Sell));
    assert_eq!(t2.qty, Qty::from_decimal("2").unwrap());
}

#[test]
fn known_answer_funding_rate_e9() {
    let items = drive(include_str!("fixtures/funding_rate.json"));
    assert_eq!(items.len(), 1);
    let FeedItem::Market(FeedEvent::Funding(f)) = &items[0] else {
        panic!("expected funding, got {:?}", items[0]);
    };
    // Docs example "0.0001875391284828": exact at 1e-9 is impossible (16
    // fractional digits) → deterministic truncation toward zero →
    // 187_539 (see README «Funding mapping»).
    assert_eq!(f.rate_e9, 187_539);
    assert_eq!(f.ts.exchange_ms, 1_700_724_675_402);
    assert_eq!(f.ts.push_ms, 1_700_724_675_402);
    assert_eq!(f.ts.local_ns, LOCAL_NS);
    // The canonical scale example: "0.0001" → 100_000 exactly.
    let frame = r#"{"arg":{"channel":"funding-rate","instId":"BTC-USDT-SWAP"},"data":[{"fundingRate":"0.0001","ts":"1700724675402"}]}"#;
    let items = drive(frame);
    let FeedItem::Market(FeedEvent::Funding(f)) = &items[0] else {
        panic!("expected funding, got {:?}", items[0]);
    };
    assert_eq!(f.rate_e9, 100_000);
}

#[test]
fn known_answer_empty_funding_rate_is_counted_noop() {
    let items = drive(include_str!("fixtures/funding_rate_empty.json"));
    assert!(
        items.is_empty(),
        "empty fundingRate must not fabricate a sample"
    );
}

#[test]
fn known_answer_control_frames() {
    // Pong answers our {"op":"ping"}; the reader clears the pending flag.
    let pm = parse_frame(include_str!("fixtures/pong.json")).unwrap();
    assert_eq!(pm, ParsedMessage::OpPong);
    let pm = parse_frame(include_str!("fixtures/op_ping.json")).unwrap();
    assert_eq!(pm, ParsedMessage::OpPing);
    let pm = parse_frame(include_str!("fixtures/subscribe_ack.json")).unwrap();
    assert_eq!(pm, ParsedMessage::SubscribeAck { ok: true });
    let pm = parse_frame(include_str!("fixtures/error_event.json")).unwrap();
    assert_eq!(
        pm,
        ParsedMessage::ErrorEvent {
            code: "60012".to_string(),
            msg: "Invalid request".to_string()
        }
    );
    // Session-level: ack counted, error tears the session down (counted).
    let mut s = Session::new(&cfg());
    let (_, action) = s.handle_message(
        parse_frame(include_str!("fixtures/subscribe_ack.json")).unwrap(),
        0,
    );
    assert_eq!(action, dte_okx::SessionAction::None);
    assert_eq!(s.counters().subscribe_acks, 1);
    let (_, action) = s.handle_message(
        parse_frame(include_str!("fixtures/error_event.json")).unwrap(),
        1,
    );
    assert_eq!(action, dte_okx::SessionAction::TearDown);
    assert_eq!(s.counters().error_events, 1);
}

#[test]
fn known_answer_keepalive_not_emitted() {
    let items = drive_live(include_str!("fixtures/books_keepalive.json"), &[]);
    assert!(
        items.is_empty(),
        "empty-levels keepalive carries no book event"
    );
}

#[test]
fn known_answer_seq_gap_marker_then_converge() {
    // Live at seqId 123456 (snapshot). The gap fixture claims parent
    // 123465 → we missed [123457..=123465]; marker + apply (absolute
    // sizes converge the book).
    let items = drive_live(include_str!("fixtures/books_update_gap.json"), &[]);
    assert_eq!(items.len(), 2);
    assert!(
        matches!(
            &items[0],
            FeedItem::Gap {
                symbol: _,
                from_seq: 123_457,
                to_seq: 123_465
            }
        ),
        "got {:?}",
        items[0]
    );
    assert!(matches!(
        &items[1],
        FeedItem::Market(FeedEvent::Book(d)) if d.seq == 123_466
    ));
}

#[test]
fn checksum_crafts_fixture_and_computes_expected_in_test() {
    // Craft a books push whose checksum we compute HERE, per the
    // documented algorithm (top-25 bids desc / asks asc of the merged
    // book, "px:sz" colon-connected, interleaved bid_i/ask_i, CRC-32
    // signed). The reference string is built in the test — no guessed
    // hardcoded number — and the crafted push carries the SAME levels, so
    // the session's merged book matches the reference construction.
    let bid_pairs = [("8476.97", "256"), ("8475.55", "101")];
    let ask_pairs = [("8476.98", "415"), ("8477", "7")];
    // Reference construction, written out per the docs recipe:
    let mut tokens: Vec<&str> = Vec::new();
    for i in 0..25 {
        if let Some(b) = bid_pairs.get(i) {
            tokens.push(b.0);
            tokens.push(b.1);
        }
        if let Some(a) = ask_pairs.get(i) {
            tokens.push(a.0);
            tokens.push(a.1);
        }
    }
    let expected = i64::from(crc32_ieee(tokens.join(":").as_bytes()) as i32);
    // Sanity on the recipe seam: crc32 must agree with the published
    // check value, and books_checksum must agree with this test's own
    // construction.
    assert_eq!(crc32_ieee(b"123456789"), 0xCBF4_3926);
    assert_eq!(books_checksum(&bid_pairs, &ask_pairs, 25), expected);
    // Crafted snapshot push with exactly those levels.
    let push_with = |cs: i64| {
        format!(
            r#"{{"arg":{{"channel":"books","instId":"BTC-USDT-SWAP"}},"action":"snapshot","data":[{{"asks":[["8476.98","415","0","13"],["8477","7","0","2"]],"bids":[["8476.97","256","0","12"],["8475.55","101","0","1"]],"ts":"1597026383085","checksum":{cs},"prevSeqId":-1,"seqId":555000}}]}}"#
        )
    };
    let mut s = Session::new(&cfg());
    let (items, action) = s.handle_message(
        parse_frame(&push_with(expected)).expect("crafted push parses"),
        LOCAL_NS,
    );
    assert_eq!(
        action,
        dte_okx::SessionAction::None,
        "matching checksum verifies"
    );
    assert_eq!(items.len(), 1);
    let c = s.counters();
    assert_eq!(c.checksums_seen, 1);
    assert_eq!(c.checksums_verified, 1);
    assert_eq!(c.checksum_failures, 0);
    // A WRONG checksum (expected ^ 1) must count + resubscribe, loudly.
    let mut s = Session::new(&cfg());
    let (_, action) = s.handle_message(
        parse_frame(&push_with(expected ^ 1)).expect("parses"),
        LOCAL_NS,
    );
    assert_eq!(action, dte_okx::SessionAction::Resubscribe);
    assert_eq!(s.counters().checksum_failures, 1);
}
