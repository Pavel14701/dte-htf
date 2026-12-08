//! Wire-reality tests: the EXACT push examples from the current OKX v5
//! docs (extracted 2026-12-08 from `https://www.okx.com/docs-v5/en/`) plus
//! defensive shapes. The parser accepts the documented schema, refuses
//! schema drift with named errors, and never panics.

use dte_core::book::Side;
use dte_core::events::{FeedEvent, SnapshotKind};
use dte_okx::parse::{parse_frame, ParseError, ParsedMessage};
use dte_okx::session::Session;
use dte_okx::state::AdapterState;
use dte_venue::{FeedItem, SymbolId};

fn cfg() -> dte_okx::OkxConfig {
    dte_okx::OkxConfig::new(SymbolId(4), "BTC-USDT-SWAP")
}

#[test]
fn docs_verbatim_books_snapshot_shape() {
    // Verbatim "Push Data Example: Full Snapshot" (docs, books channel).
    let frame = r#"{"arg": {"channel": "books", "instId": "BTC-USDT"},"action": "snapshot","data": [{"asks": [["8476.98", "415", "0", "13"],["8477", "7", "0", "2"]],"bids": [["8476.97", "256", "0", "12"],["8475.55", "101", "0", "1"]],"ts": "1597026383085","checksum": 0,"prevSeqId": -1,"seqId": 123456}]}"#;
    match parse_frame(frame).expect("docs snapshot shape must parse") {
        ParsedMessage::Books(ob) => {
            assert!(ob.is_snapshot);
            assert_eq!(ob.seq_id, 123_456);
            assert_eq!(ob.prev_seq_id, Some(-1));
            assert_eq!(ob.checksum, Some(0));
            assert_eq!(ob.ts_ms, 1_597_026_383_085);
            assert_eq!(ob.levels.len(), 4);
            assert_eq!(ob.levels[0].side, Side::Bid);
            // px-first: price 8476.97, size 256.
            assert_eq!(ob.levels[0].price_str, "8476.97");
            assert_eq!(ob.levels[0].size_str, "256");
        }
        other => panic!("wrong decode: {other:?}"),
    }
}

#[test]
fn docs_verbatim_books_update_shape() {
    // Verbatim "Push Data Example: Incremental Data" (docs).
    let frame = r#"{"arg": {"channel": "books", "instId": "BTC-USDT"},"action": "update","data": [{"asks": [["8476.98", "415", "0", "13"]],"bids": [["8476.97", "256", "0", "12"]],"ts": "1597026383085","checksum": 0,"prevSeqId": 123456,"seqId": 123457}]}"#;
    match parse_frame(frame).expect("docs update shape must parse") {
        ParsedMessage::Books(ob) => {
            assert!(!ob.is_snapshot);
            assert_eq!(ob.prev_seq_id, Some(123_456));
            assert_eq!(ob.seq_id, 123_457);
        }
        other => panic!("wrong decode: {other:?}"),
    }
}

#[test]
fn docs_verbatim_trades_and_funding_shapes() {
    // Trades docs example (shape; single entry):
    let trades = r#"{"arg": {"channel": "trades", "instId": "BTC-USDT"},"data": [{"instId": "BTC-USDT","tradeId": "130612345","px": "41974.1","sz": "0.001","side": "sell","ts": "1597026383085"}]}"#;
    match parse_frame(trades).expect("docs trades shape must parse") {
        ParsedMessage::Trades(t) => {
            assert_eq!(t.len(), 1);
            assert_eq!(t[0].trade_id, 130_612_345);
            assert_eq!(
                t[0].aggressor,
                dte_core::events::Aggressor::Sell,
                "side is the taker side"
            );
            assert_eq!(t[0].ts_ms, 1_597_026_383_085);
        }
        other => panic!("wrong decode: {other:?}"),
    }
    // Funding-rate docs example (16-digit rate + ts, from the docs push
    // data example):
    let funding = r#"{"arg":{"channel":"funding-rate","instId":"BTC-USD-SWAP"},"data":[{"formulaType": "noRate","fundingRate":"0.0001875391284828","fundingTime":"1700726400000","instId":"BTC-USD-SWAP","instType":"SWAP","interestRate": "","method": "current_period","maxFundingRate":"0.00375","minFundingRate":"-0.00375","nextFundingRate":"","nextFundingTime":"1700755200000","settFundingRate":"0.0001699799259033","settState":"settled","ts":"1700724675402"}]}"#;
    match parse_frame(funding).expect("docs funding shape must parse") {
        ParsedMessage::Funding(f) => {
            assert_eq!(f.rate_e9, Some(187_539), "truncation toward zero at 1e-9");
            assert_eq!(f.ts_ms, 1_700_724_675_402);
            assert_eq!(f.funding_time_ms, Some(1_700_726_400_000));
        }
        other => panic!("wrong decode: {other:?}"),
    }
}

#[test]
fn numeric_and_string_scalars_both_accepted() {
    // ts/checksum/seqId ride as JSON numbers OR strings across OKX
    // examples; both decode (strings stay exact — no floats).
    let numeric = r#"{"arg":{"channel":"books","instId":"X"},"action":"update","data":[{"asks":[],"bids":[["100","1","0","1"]],"ts":1597026383085,"checksum":-1285595583,"prevSeqId":5,"seqId":6}]}"#;
    match parse_frame(numeric).expect("numeric scalars parse") {
        ParsedMessage::Books(ob) => {
            assert_eq!(ob.ts_ms, 1_597_026_383_085);
            assert_eq!(ob.checksum, Some(-1_285_595_583), "signed checksum kept");
            assert_eq!(ob.prev_seq_id, Some(5));
            assert_eq!(ob.seq_id, 6);
        }
        other => panic!("wrong decode: {other:?}"),
    }
}

#[test]
fn schema_drift_is_named_and_counted() {
    // bbo-style push (no `action`) is drift for the books parser.
    let bbo = r#"{"arg":{"channel":"bbo-tbt","instId":"BCH-USDT-SWAP"},"data":[{"asks":[["111.06","55154","0","2"]],"bids":[["111.05","57745","0","2"]],"ts":"1670324386802","seqId":363996337}]}"#;
    assert_eq!(parse_frame(bbo), Err(ParseError::MissingField("action")));
    // Two data entries: documented shape is exactly one.
    let two = r#"{"arg":{"channel":"books","instId":"X"},"action":"update","data":[{"asks":[],"bids":[],"ts":"1","checksum":0,"prevSeqId":1,"seqId":1},{"asks":[],"bids":[],"ts":"1","checksum":0,"prevSeqId":1,"seqId":1}]}"#;
    assert_eq!(parse_frame(two), Err(ParseError::BadField("data")));
    // A 2-element level is drift (documented quad: px,sz,liq,num).
    let pair = r#"{"arg":{"channel":"books","instId":"X"},"action":"update","data":[{"asks":[["100","1"]],"bids":[],"ts":"1","checksum":0,"prevSeqId":1,"seqId":1}]}"#;
    assert_eq!(parse_frame(pair), Err(ParseError::BadField("level")));
    // Prices as JSON numbers are drift (determinism rule).
    let num_px = r#"{"arg":{"channel":"books","instId":"X"},"action":"update","data":[{"asks":[[100.5,"1","0","1"]],"bids":[],"ts":"1","checksum":0,"prevSeqId":1,"seqId":1}]}"#;
    assert_eq!(parse_frame(num_px), Err(ParseError::BadField("price")));
    // Unknown channel.
    let unk = r#"{"arg":{"channel":"liquidation-orders","instId":"X"},"data":[]}"#;
    assert!(matches!(
        parse_frame(unk),
        Err(ParseError::UnknownChannel(_))
    ));
    // Bad side.
    let side = r#"{"arg":{"channel":"trades","instId":"X"},"data":[{"tradeId":"1","px":"1","sz":"1","side":"maker","ts":"1"}]}"#;
    assert_eq!(parse_frame(side), Err(ParseError::BadField("side")));
    // Excess-precision sz (schema drift for the deterministic mapping —
    // the whole message is refused, never half-applied).
    let excess = r#"{"arg":{"channel":"books","instId":"X"},"action":"update","data":[{"asks":[["100","0.0000001","0","1"]],"bids":[],"ts":"1","checksum":0,"prevSeqId":1,"seqId":1}]}"#;
    assert!(matches!(parse_frame(excess), Err(ParseError::Fixed(_))));
}

#[test]
fn snapshot_via_session_then_live_without_gap() {
    // Full wiring: docs snapshot → Live; docs update (chained) → apply.
    let mut s = Session::new(&cfg());
    let (items, _) = s.handle_message(
        parse_frame(include_str!("fixtures/books_snapshot.json")).expect("snapshot"),
        1,
    );
    assert!(matches!(
        &items[0],
        FeedItem::Market(FeedEvent::BookLarge(b)) if b.snapshot == SnapshotKind::Replace
    ));
    assert_eq!(s.state(), AdapterState::Live);
    let (items, _) = s.handle_message(
        parse_frame(include_str!("fixtures/books_update_small.json")).expect("update"),
        2,
    );
    assert_eq!(items.len(), 1, "chained update applies with no marker");
    assert_eq!(s.counters().seq_gaps, 0);
}
