//! Offline state-machine tests (PR 3b): Buffering→Syncing→Live with the
//! explicit OKX snapshot, buffered replay ordering, stale drops, overflow
//! restart, checksum recovery, and the reference-price seam (the gate
//! «reference price доступен» — an OKX top-of-book feeds
//! `dte_venue::ReferencePrice`). Pure `Session` drives — no network.

use dte_core::book::Side;
use dte_core::events::{FeedEvent, SnapshotKind, UpdateKind};
use dte_core::fixed::{Price, Qty};
use dte_okx::config::OkxConfig;
use dte_okx::parse::{parse_frame, BooksLevel, BooksMsg, ParsedMessage};
use dte_okx::session::Session;
use dte_okx::state::{AdapterState, SessionAction};
use dte_venue::reference::ReferencePrice;
use dte_venue::{FeedItem, SymbolId, VenueId};

const LOCAL_NS: i64 = 777;

fn cfg() -> OkxConfig {
    OkxConfig::new(SymbolId(7), "BTC-USDT-SWAP")
}

fn level(side: Side, price_raw: i64, sz_raw: i64, px_str: &str, sz_str: &str) -> BooksLevel {
    BooksLevel {
        side,
        update: dte_core::events::BookUpdate {
            side,
            price: Price::from_raw(price_raw).expect("price > 0"),
            kind: UpdateKind::Set(Qty::from_raw(sz_raw).expect("qty >= 0")),
        },
        price_str: px_str.to_string(),
        size_str: sz_str.to_string(),
    }
}

fn update(seq: u64, prev: Option<i64>, side: Side, n: usize) -> BooksMsg {
    BooksMsg {
        is_snapshot: false,
        seq_id: seq,
        prev_seq_id: prev,
        checksum: Some(0),
        ts_ms: 1_796_600_000_000 + seq as i64,
        levels: (0..n.max(1))
            .map(|i| level(side, 47_684_500 + i as i64, 1_000, "47684.5", "0.001"))
            .collect(),
    }
}

fn snapshot(seq: u64, n: usize) -> BooksMsg {
    let mut s = update(seq, Some(-1), Side::Bid, n);
    s.is_snapshot = true;
    s
}

fn seqs(items: &[FeedItem]) -> Vec<u64> {
    items
        .iter()
        .filter_map(|i| match i {
            FeedItem::Market(FeedEvent::Book(d)) => Some(d.seq),
            FeedItem::Market(FeedEvent::BookLarge(b)) => Some(b.seq),
            _ => None,
        })
        .collect()
}

#[test]
fn buffer_replay_preserves_order_and_counts_stale() {
    // Updates 1..=5 arrive while Buffering; the snapshot carries seqId 3:
    // Replace first, then replay 4, 5 (chained); 1, 2 predate → counted
    // stale; 3 == snapshot seq → stale too.
    let mut s = Session::new(&cfg());
    for i in 1..=5u64 {
        let (items, _) = s.handle_message(
            ParsedMessage::Books(update(i, Some(i as i64 - 1), Side::Bid, 1)),
            LOCAL_NS,
        );
        assert!(items.is_empty(), "buffering emits nothing, got {items:?}");
    }
    assert_eq!(s.state(), AdapterState::Buffering);
    let (items, _) = s.handle_message(ParsedMessage::Books(snapshot(3, 2)), LOCAL_NS);
    assert_eq!(items.len(), 3, "Replace + 4 + 5, got {items:?}");
    assert!(matches!(
        &items[0],
        FeedItem::Market(FeedEvent::BookLarge(b)) if b.snapshot == SnapshotKind::Replace && b.seq == 3
    ));
    assert_eq!(seqs(&items[1..]), vec![4, 5]);
    let c = s.counters();
    assert_eq!(c.stale_buffered_updates, 3, "1, 2, 3 predate the snapshot");
    assert_eq!(s.state(), AdapterState::Live);
    assert_eq!(
        c.book_updates, 4,
        "2 snapshot levels + 1 + 1 replayed levels"
    );
}

#[test]
fn overflow_restart_resubscribes_then_snapshot_recovers() {
    let mut cfg = cfg();
    cfg.buffer_capacity = 2;
    cfg.max_resubscribe_strikes = 5;
    let mut s = Session::new(&cfg);
    let mut action = SessionAction::None;
    for i in 0..4u64 {
        let a = s
            .handle_message(
                ParsedMessage::Books(update(i + 1, Some(i as i64), Side::Bid, 1)),
                LOCAL_NS,
            )
            .1;
        if a != SessionAction::None {
            action = a;
        }
    }
    assert_eq!(
        action,
        SessionAction::Resubscribe,
        "overflow restarts loudly"
    );
    assert_eq!(s.counters().sync_buffer_overflows, 1);
    assert_eq!(s.counters().resubscribes, 1);
    // The re-subscribed snapshot recovers: buffer empty, state → Live.
    let (items, a) = s.handle_message(ParsedMessage::Books(snapshot(10, 3)), LOCAL_NS);
    assert_eq!(a, SessionAction::None);
    assert_eq!(items.len(), 1);
    assert_eq!(s.state(), AdapterState::Live);
    assert_eq!(s.counters().resubscribes, 1, "snapshot resets strikes");
}

#[test]
fn snapshot_from_live_state_replaces_again() {
    // A fresh Replace mid-Live (e.g. after our own re-subscribe) is a full
    // replace + tracker resync; no stale semantics, no gap markers.
    let mut s = Session::new(&cfg());
    let _ = s.handle_message(ParsedMessage::Books(snapshot(100, 2)), LOCAL_NS);
    assert_eq!(s.state(), AdapterState::Live);
    let (items, action) = s.handle_message(ParsedMessage::Books(snapshot(200, 2)), LOCAL_NS);
    assert_eq!(action, SessionAction::None);
    assert_eq!(items.len(), 1, "no gap marker across a Replace");
    assert!(matches!(
        &items[0],
        FeedItem::Market(FeedEvent::BookLarge(b)) if b.seq == 200 && b.snapshot == SnapshotKind::Replace
    ));
    // Next chained update applies cleanly.
    let (items, _) = s.handle_message(
        ParsedMessage::Books(update(201, Some(200), Side::Bid, 1)),
        LOCAL_NS,
    );
    assert_eq!(seqs(&items), vec![201]);
    assert_eq!(s.counters().seq_gaps, 0);
}

#[test]
fn trades_flow_in_every_state_and_count() {
    let mut s = Session::new(&cfg());
    let t = || dte_okx::TradeMsg {
        ts_ms: 1_796_600_000_000,
        trade_id: 1,
        price: Price::from_decimal("8476.9").unwrap(),
        qty: Qty::from_decimal("0.1").unwrap(),
        aggressor: dte_core::events::Aggressor::Sell,
    };
    // Buffering:
    let (items, _) = s.handle_message(ParsedMessage::Trades(vec![t()]), LOCAL_NS);
    assert_eq!(items.len(), 1);
    // Live:
    let _ = s.handle_message(ParsedMessage::Books(snapshot(5, 1)), LOCAL_NS);
    let (items, _) = s.handle_message(ParsedMessage::Trades(vec![t(), t()]), LOCAL_NS);
    assert_eq!(items.len(), 2);
    assert_eq!(s.counters().trades_received, 3);
}

#[test]
fn reference_price_seam_from_okx_top_of_book() {
    // The 3b gate: an OKX Replace gives the best bid/ask; the strategy
    // runtime stamps it into the venue combiner. Combined with a second
    // (mocked) venue, the reference mid is available; with only one venue
    // it is None (no partial averaging).
    let mut s = Session::new(&cfg());
    let (items, _) = s.handle_message(
        parse_frame(include_str!("fixtures/books_snapshot.json")).expect("snapshot"),
        LOCAL_NS,
    );
    let FeedItem::Market(FeedEvent::BookLarge(b)) = &items[0] else {
        panic!("snapshot must be BookLarge");
    };
    let bid = b.updates.iter().find(|u| u.side == Side::Bid).expect("bid");
    let ask = b.updates.iter().find(|u| u.side == Side::Ask).expect("ask");
    assert!(
        ask.price.raw() > bid.price.raw(),
        "sanity: mapped px-first keeps ask above bid on the wire fixture"
    );
    let mut rp = ReferencePrice::new();
    let UpdateKind::Set(bid_q) = bid.kind else {
        panic!()
    };
    let UpdateKind::Set(ask_q) = ask.kind else {
        panic!()
    };
    rp.update(
        VenueId::REFERENCE,
        (bid.price, bid_q),
        (ask.price, ask_q),
        1,
    );
    assert!(
        rp.reference_mid(2, 10_000).is_none(),
        "single venue refuses"
    );
    // Second venue (the primary, e.g. bybit's own feed upstream):
    let bybit_bid = Price::from_decimal("8476.5").unwrap();
    let bybit_ask = Price::from_decimal("8476.99").unwrap();
    rp.update(
        VenueId::BYBIT,
        (bybit_bid, Qty::from_decimal("1").unwrap()),
        (bybit_ask, Qty::from_decimal("1").unwrap()),
        2,
    );
    let mid = rp.reference_mid(3, 10_000).expect("two venues combine");
    assert_eq!(mid.venues, 2);
    // Mids at raw 1e-4 scale, integer floor:
    // OKX: (84_769_700 + 84_769_800)/2 = 84_769_750;
    // Bybit: bid 84_765_000, ask 84_769_900 → bid + 4_900/2 = 84_767_450.
    assert_eq!(mid.per_venue_mid_raw[0], (VenueId::BYBIT, 84_767_450));
    assert_eq!(mid.per_venue_mid_raw[1], (VenueId::REFERENCE, 84_769_750));
    assert_eq!(mid.combined_raw, (84_767_450 + 84_769_750) / 2);
}

#[test]
fn counters_are_monotonic_and_internal_drops_stay_zero() {
    let mut s = Session::new(&cfg());
    let _ = s.handle_message(ParsedMessage::Books(snapshot(1, 2)), LOCAL_NS);
    s.note_malformed();
    s.note_malformed();
    let _ = s.handle_message(
        ParsedMessage::Books(update(1, Some(1), Side::Bid, 1)),
        LOCAL_NS,
    );
    let c = s.counters();
    assert_eq!(c.internal_drops, 0, "standing proof-of-no-drop");
    assert_eq!(c.malformed_messages, 2);
    assert!(c.ws_snapshots >= 1);
    assert!(c.book_updates >= 3);
    // Counters are Copy snapshots: reading twice yields the same values
    // (no hidden mutation on the read path).
    let again = s.counters();
    assert_eq!(c, again);
}
