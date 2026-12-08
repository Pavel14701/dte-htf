//! Wire-reality tests: shapes observed in the REAL testnet corpus
//! (`crates/bybit/fuzz/corpus/`) plus the docs-prose shapes. The parser
//! must accept both; u-less snapshots anchor on the first delta.

use dte_bybit::config::BybitConfig;
use dte_bybit::parse::{fnv1a64, parse_frame, ParsedMessage};
use dte_bybit::session::Session;
use dte_bybit::state::AdapterState;
use dte_core::events::{FeedEvent, SnapshotKind};
use dte_venue::{FeedItem, SymbolId};

const LOCAL_NS: i64 = 5;

fn cfg() -> BybitConfig {
    BybitConfig::new(SymbolId(4), "BTCUSDT", true)
}

#[test]
fn real_shape_u_seq_inside_data_is_accepted() {
    // Verbatim from the live corpus: u/seq inside data, cts top level.
    let frame = r#"{"topic":"orderbook.50.BTCUSDT","type":"delta","ts":1796684803453,"data":{"s":"BTCUSDT","b":[["47497.90","0.023"]],"a":[],"u":659686,"seq":9699593922},"cts":1796684803447}"#;
    match parse_frame(frame).expect("real delta shape must parse") {
        ParsedMessage::Orderbook(ob) => {
            assert_eq!(ob.u, Some(659_686));
            assert_eq!(ob.seq, Some(9_699_593_922));
            assert_eq!(ob.ts_ms, 1_796_684_803_453);
            assert_eq!(ob.cts_ms, Some(1_796_684_803_447));
            assert_eq!(ob.updates.len(), 1);
        }
        other => panic!("wrong decode: {other:?}"),
    }
}

#[test]
fn docs_shape_u_seq_top_level_is_accepted() {
    // Docs-prose placement: u/seq/cts all top level.
    let frame = r#"{"topic":"orderbook.50.BTCUSDT","id":1,"type":"snapshot","ts":1672304703313,"cts":1672304703312,"u":113808447,"seq":1365158534534,"data":{"s":"BTCUSDT","b":[["23421.5","0.394"]],"a":[["23421.6","2.5"]]}}"#;
    match parse_frame(frame).expect("docs snapshot shape must parse") {
        ParsedMessage::Orderbook(ob) => {
            assert_eq!(ob.u, Some(113_808_447));
            assert_eq!(ob.seq, Some(1_365_158_534_534));
            assert!(ob.is_snapshot);
        }
        other => panic!("wrong decode: {other:?}"),
    }
}

#[test]
fn u_less_snapshot_anchors_on_first_delta_without_gap() {
    // Verbatim corpus shape: the WS snapshot omits u/seq entirely.
    let snap = r#"{"topic":"orderbook.50.BTCUSDT","type":"snapshot","ts":1796684797213,"data":{"s":"BTCUSDT","b":[["47497.90","0.022"]],"a":[["47498.00","0.100"]]}}"#;
    let d1 = r#"{"topic":"orderbook.50.BTCUSDT","type":"delta","ts":1796684803453,"data":{"s":"BTCUSDT","b":[["47497.90","0.023"]],"a":[],"u":659686,"seq":9699593922},"cts":1796684803447}"#;
    let d2 = r#"{"topic":"orderbook.50.BTCUSDT","type":"delta","ts":1796684803473,"data":{"s":"BTCUSDT","b":[],"a":[["47498.10","0.001"]],"u":659687,"seq":9699593923},"cts":1796684803467}"#;

    let mut s = Session::new(&cfg(), None);
    let (items, _) = s.handle_message(parse_frame(snap).expect("snap"), LOCAL_NS);
    assert_eq!(items.len(), 1);
    let FeedItem::Market(FeedEvent::BookLarge(b)) = &items[0] else {
        panic!("snapshot must be BookLarge");
    };
    assert_eq!(b.snapshot, SnapshotKind::Replace);
    assert_eq!(b.seq, 0, "u-less snapshot carries seq=0 by contract");
    assert_eq!(b.cross_seq, 0);
    // (Syncing is transient inside the handler; with an empty buffer the
    // snapshot path completes straight to Live.)
    assert_eq!(s.state(), AdapterState::Live);
    // First delta anchors the sequence: applied, no Gap marker.
    let (items, _) = s.handle_message(parse_frame(d1).expect("d1"), LOCAL_NS + 1);
    assert_eq!(
        items.len(),
        1,
        "anchor delta applies without gap: {items:?}"
    );
    assert!(matches!(&items[0], FeedItem::Market(FeedEvent::Book(d)) if d.seq == 659_686));
    assert_eq!(s.state(), AdapterState::Live);
    // Continuation delta applies normally.
    let (items, _) = s.handle_message(parse_frame(d2).expect("d2"), LOCAL_NS + 2);
    assert_eq!(items.len(), 1);
    assert!(matches!(&items[0], FeedItem::Market(FeedEvent::Book(d)) if d.seq == 659_687));
    let c = s.counters();
    assert_eq!(c.gaps_emitted, 0, "the anchor step must not be a Gap");
    assert_eq!(c.malformed_messages, 0);
}

#[test]
fn delta_without_u_is_refused_and_counted() {
    let frame = r#"{"topic":"orderbook.50.BTCUSDT","type":"delta","ts":1,"data":{"s":"BTCUSDT","b":[["1","1"]],"a":[]}}"#;
    assert!(matches!(
        parse_frame(frame),
        Err(dte_bybit::ParseError::MissingField("u"))
    ));
}

#[test]
fn real_public_trade_uuid_ids_hash_deterministically() {
    // Verbatim corpus trade: `i` is a UUID on linear publicTrade.
    let frame = r#"{"topic":"publicTrade.BTCUSDT","type":"snapshot","ts":1796684799200,"data":[{"T":1796684799196,"s":"BTCUSDT","S":"Buy","v":"0.007","p":"47498.00","L":"ZeroPlusTick","i":"6bcc475b-fd5e-5a85-9077-77817264ffea","BT":false,"RPI":false,"seq":9699593915}]}"#;
    match parse_frame(frame).expect("real trade shape must parse") {
        ParsedMessage::Trades(t) => {
            assert_eq!(t.len(), 1);
            assert_eq!(
                t[0].trade_id,
                fnv1a64(b"6bcc475b-fd5e-5a85-9077-77817264ffea")
            );
            assert_eq!(t[0].trade_id, 16_712_638_744_893_129_033);
            assert_eq!(t[0].qty.raw(), 7_000);
        }
        other => panic!("wrong decode: {other:?}"),
    }
}

#[test]
fn real_ticker_delta_without_funding_is_noop() {
    // Verbatim corpus tickers delta: subset fields, `cs` cross sequence.
    let frame = r#"{"topic":"tickers.BTCUSDT","type":"delta","data":{"symbol":"BTCUSDT","indexPrice":"47655.06"},"cs":9699593915,"ts":1796684800464}"#;
    match parse_frame(frame).expect("real ticker shape must parse") {
        ParsedMessage::Tickers(t) => {
            assert!(t.ref_price.is_none(), "indexPrice alone is not a RefPrice");
            assert!(t.funding_e9.is_none());
            assert_eq!(t.ts_ms, 1_796_684_800_464);
        }
        other => panic!("wrong decode: {other:?}"),
    }
    // markPrice+indexPrice together → RefPrice.
    let frame = r#"{"topic":"tickers.BTCUSDT","type":"delta","data":{"symbol":"BTCUSDT","markPrice":"47506.19","indexPrice":"47689.37"},"cs":9699593955,"ts":1796684823564}"#;
    match parse_frame(frame).expect("parses") {
        ParsedMessage::Tickers(t) => {
            assert_eq!(t.ref_price, Some((475_061_900, 476_893_700)));
        }
        other => panic!("wrong decode: {other:?}"),
    }
}

#[test]
fn fnv1a64_known_vectors() {
    assert_eq!(fnv1a64(b""), 0xcbf2_9ce4_8422_2325);
    assert_eq!(fnv1a64(b"a"), 0xaf63_dc4c_8601_ec8c);
    assert_eq!(fnv1a64(b"foobar"), 0x85944171f73967e8);
}
