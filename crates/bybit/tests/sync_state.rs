//! Offline state-machine tests (B2): Buffering→Syncing→Live, the
//! snapshot/replay race, gap markers, REST fallback, non-monotonic drops,
//! buffer-overflow restart. Pure `Session` drives — no network.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use dte_bybit::config::BybitConfig;
use dte_bybit::parse::OrderbookMsg;
use dte_bybit::session::Session;
use dte_bybit::snapshot::{SnapshotData, SnapshotError, SnapshotSource};
use dte_core::book::Side;
use dte_core::events::{FeedEvent, SnapshotKind, UpdateKind};
use dte_core::fixed::{Price, Qty};
use dte_venue::{FeedItem, SymbolId};

const LOCAL_NS: i64 = 777;

fn cfg() -> BybitConfig {
    BybitConfig::new(SymbolId(7), "BTCUSDT", true)
}

fn level(price_raw: i64) -> dte_core::events::BookUpdate {
    dte_core::events::BookUpdate {
        side: Side::Bid,
        price: Price::from_raw(price_raw).expect("price > 0"),
        kind: UpdateKind::Set(Qty::from_raw(1_000).expect("qty >= 0")),
    }
}

fn delta(u: u64, n: usize) -> OrderbookMsg {
    OrderbookMsg {
        is_snapshot: false,
        u: Some(u),
        seq: Some(u + 10_000),
        ts_ms: 1_796_600_000_000 + u as i64,
        cts_ms: Some(1_796_600_000_000 + u as i64),
        updates: vec![level(47_684_500); n.max(1)],
    }
}

fn snapshot(u: u64) -> OrderbookMsg {
    let mut s = delta(u, 2);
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

/// Mock REST source — records calls, returns a fresh snapshot at `u`.
struct MockSnap {
    u: u64,
    calls: Arc<AtomicUsize>,
    fail: bool,
}

impl SnapshotSource for MockSnap {
    fn fetch(&self) -> Result<SnapshotData, SnapshotError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail {
            return Err(SnapshotError::Transport("mock down".into()));
        }
        Ok(SnapshotData {
            u: self.u,
            seq: self.u + 777_777,
            push_ms: 1_796_600_009_999,
            exchange_ms: 1_796_600_009_888,
            updates: vec![level(47_684_499), level(47_684_498), level(47_684_497)],
        })
    }
}

#[test]
fn sync_race_snapshot_dominates() {
    // Deltas u=1..=5 arrive while Buffering; the snapshot carries u=3:
    // Replace first, then buffered u=4,5 replayed in order; u<=3 are
    // stale (3 of them: 1, 2, 3). Book state after: exactly what the
    // snapshot + 4..5 define.
    let mut s = Session::new(&cfg(), None);
    for u in 1..=5u64 {
        let (items, _) =
            s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(u, 1)), LOCAL_NS);
        assert!(items.is_empty(), "buffering emits nothing, got {items:?}");
    }
    assert_eq!(s.state(), dte_bybit::AdapterState::Buffering);
    let (items, _) = s.handle_message(dte_bybit::ParsedMessage::Orderbook(snapshot(3)), LOCAL_NS);
    // Order: Replace, delta u=4, delta u=5 (u=4 == snapshot.u+1 → no gap).
    assert_eq!(items.len(), 3, "got {items:?}");
    assert!(matches!(
        &items[0],
        FeedItem::Market(FeedEvent::BookLarge(b)) if b.snapshot == SnapshotKind::Replace && b.seq == 3
    ));
    assert_eq!(seqs(&items[1..]), vec![4, 5]);
    let c = s.counters();
    assert_eq!(
        c.stale_buffered_deltas, 3,
        "u in 1..=3 predate snapshot.u=3"
    );
    assert_eq!(c.gaps_emitted, 0, "contiguous replay declares no gap");
    assert_eq!(s.state(), dte_bybit::AdapterState::Live);
    // Book state check: live continuation is clean — u=6 applies, u=4 is
    // stale/non-monotonic.
    let (items, _) = s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(6, 1)), LOCAL_NS);
    assert_eq!(seqs(&items), vec![6]);
    let before = s.counters().non_monotonic_u;
    let (items, _) = s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(4, 1)), LOCAL_NS);
    assert!(items.is_empty());
    assert_eq!(s.counters().non_monotonic_u, before + 1);
}

#[test]
fn sync_gap_marker_when_window_missed() {
    // Snapshot u=3; first buffered delta u=10: the covered window is the
    // missing u range, declared BEFORE the deltas (covered-range
    // semantics: [from,to] inclusive, next seen = to+1 — venue/feed.rs;
    // from = last seen + 1 = 4, to = first_u - 1 = 9).
    let mut s = Session::new(&cfg(), None);
    s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(10, 1)), LOCAL_NS);
    let (items, _) = s.handle_message(dte_bybit::ParsedMessage::Orderbook(snapshot(3)), LOCAL_NS);
    assert_eq!(items.len(), 3, "got {items:?}");
    assert!(matches!(
        &items[0],
        FeedItem::Market(FeedEvent::BookLarge(b)) if b.snapshot == SnapshotKind::Replace
    ));
    assert_eq!(
        items[1],
        FeedItem::Gap {
            symbol: SymbolId(7),
            from_seq: 4,
            to_seq: 9
        }
    );
    assert_eq!(seqs(&items[2..]), vec![10]);
    assert_eq!(s.counters().gaps_emitted, 1);
    assert_eq!(s.state(), dte_bybit::AdapterState::Live);
}

#[test]
fn live_gap_small_window_marker_only() {
    // Live at last_u=100; delta u=117: missing 101..=116 = 16 ≤ threshold
    // → Gap marker only, delta applied, no REST fetch.
    let calls = Arc::new(AtomicUsize::new(0));
    let mut s = Session::new(
        &cfg(),
        Some(Arc::new(MockSnap {
            u: 999,
            calls: Arc::clone(&calls),
            fail: false,
        })),
    );
    s.handle_message(dte_bybit::ParsedMessage::Orderbook(snapshot(100)), LOCAL_NS);
    assert_eq!(s.state(), dte_bybit::AdapterState::Live);
    let (items, _) = s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(117, 1)), LOCAL_NS);
    assert_eq!(items.len(), 2, "Gap marker + the delta itself");
    assert_eq!(
        items[0],
        FeedItem::Gap {
            symbol: SymbolId(7),
            from_seq: 101,
            to_seq: 116
        }
    );
    assert_eq!(seqs(&items[1..]), vec![117]);
    let c = s.counters();
    assert_eq!(c.gaps_emitted, 1);
    assert_eq!(c.rest_resyncs, 0, "16 missing ≤ threshold 16");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "REST not touched for small windows"
    );
}

#[test]
fn live_gap_big_window_requests_rest_snapshot() {
    // Live at last_u=100; delta u=200: missing 101..=199 = 99 > 16 → Gap
    // marker + REST recovery REQUEST (R1: the fetch is async — the
    // session only records it; the reader's worker thread performs it).
    // The triggering delta applies immediately (absolute sizes keep the
    // book convergent); the delivered snapshot Replace supersedes it.
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = Arc::new(MockSnap {
        u: 250,
        calls: Arc::clone(&calls),
        fail: false,
    });
    let mut s = Session::new(&cfg(), Some(Arc::clone(&mock) as Arc<dyn SnapshotSource>));
    s.handle_message(dte_bybit::ParsedMessage::Orderbook(snapshot(100)), LOCAL_NS);
    assert_eq!(s.state(), dte_bybit::AdapterState::Live);
    let (items, _) = s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(200, 1)), LOCAL_NS);
    // Order: Gap marker, then the triggering delta itself.
    assert_eq!(items.len(), 2, "got {items:?}");
    assert_eq!(
        items[0],
        FeedItem::Gap {
            symbol: SymbolId(7),
            from_seq: 101,
            to_seq: 199
        }
    );
    assert_eq!(seqs(&items[1..]), vec![200]);
    let c = s.counters();
    assert_eq!(c.gaps_emitted, 1);
    assert_eq!(c.rest_resyncs, 1, "recovery request recorded");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "the fetch is async — the session never blocks on it"
    );
    assert!(s.rest_requested(), "the worker owes a snapshot");
    // Reader-side delivery (worker emulation): the SAME application path
    // the old synchronous resync used (apply_rest_snapshot).
    let mut out = Vec::new();
    s.consume_rest_result(mock.fetch(), LOCAL_NS, &mut out);
    assert!(!s.rest_requested());
    assert_eq!(out.len(), 1);
    assert!(matches!(
        &out[0],
        FeedItem::Market(FeedEvent::BookLarge(b)) if b.snapshot == SnapshotKind::Replace && b.seq == 250
    ));
    assert_eq!(s.state(), dte_bybit::AdapterState::Live);
    assert_eq!(s.counters().rest_fetch_failures, 0);
    // After the resync, the next fresh delta applies cleanly.
    let (items, _) = s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(251, 1)), LOCAL_NS);
    assert_eq!(seqs(&items), vec![251]);
    // Non-monotonic vs the new snapshot (never rewinds).
    let before = s.counters().non_monotonic_u;
    s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(250, 1)), LOCAL_NS);
    assert_eq!(s.counters().non_monotonic_u, before + 1);
}

#[test]
fn async_delivery_matches_synchronous_application() {
    // R1 gate: a snapshot delivered through the worker-channel seam must
    // produce IDENTICAL results to the direct application seam the old
    // synchronous path used — same items, state, counters, and the same
    // continuation behavior.
    let snap = SnapshotData {
        u: 250,
        seq: 250 + 777_777,
        push_ms: 1_796_600_009_999,
        exchange_ms: 1_796_600_009_888,
        updates: vec![level(47_684_499), level(47_684_498), level(47_684_497)],
    };
    // Path A (new): gap → async request → delivered result.
    let mock_a = Arc::new(MockSnap {
        u: 250,
        calls: Arc::new(AtomicUsize::new(0)),
        fail: false,
    });
    let mut a = Session::new(&cfg(), Some(Arc::clone(&mock_a) as Arc<dyn SnapshotSource>));
    a.handle_message(dte_bybit::ParsedMessage::Orderbook(snapshot(100)), LOCAL_NS);
    a.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(200, 1)), LOCAL_NS);
    let mut out_a = Vec::new();
    a.consume_rest_result(Ok(snap.clone()), LOCAL_NS, &mut out_a);
    // Path B (old seam): apply_rest_snapshot directly.
    let mock_b = Arc::new(MockSnap {
        u: 250,
        calls: Arc::new(AtomicUsize::new(0)),
        fail: false,
    });
    let mut b = Session::new(&cfg(), Some(Arc::clone(&mock_b) as Arc<dyn SnapshotSource>));
    b.handle_message(dte_bybit::ParsedMessage::Orderbook(snapshot(100)), LOCAL_NS);
    b.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(200, 1)), LOCAL_NS);
    let mut out_b = Vec::new();
    b.apply_rest_snapshot(&snap, LOCAL_NS, &mut out_b);
    // Identical delivery, state and counters.
    assert_eq!(out_a, out_b, "same emitted events");
    assert_eq!(a.state(), b.state());
    assert_eq!(a.counters(), b.counters());
    // Identical continuation: fresh delta applies, covered is stale.
    let (ia, _) = a.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(251, 1)), LOCAL_NS);
    let (ib, _) = b.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(251, 1)), LOCAL_NS);
    assert_eq!(ia, ib);
    let (ia, _) = a.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(250, 1)), LOCAL_NS);
    let (ib, _) = b.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(250, 1)), LOCAL_NS);
    assert_eq!(ia, ib);
    assert_eq!(a.counters(), b.counters());
}

#[test]
fn rest_failure_keeps_gap_marker_and_retries_on_next_gap() {
    // REST down (R1 seam): the gap marker stays (loud), the triggering
    // delta still applies (Bybit absolute-size semantics keep the book
    // convergent), the delivery counts the failure, and the NEXT gap
    // re-requests — the old synchronous retry semantics, off-thread.
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = Arc::new(MockSnap {
        u: 250,
        calls: Arc::clone(&calls),
        fail: true,
    });
    let mut s = Session::new(&cfg(), Some(Arc::clone(&mock) as Arc<dyn SnapshotSource>));
    s.handle_message(dte_bybit::ParsedMessage::Orderbook(snapshot(100)), LOCAL_NS);
    let (items, _) = s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(200, 1)), LOCAL_NS);
    assert_eq!(items.len(), 2, "Gap marker + delta (no Replace on failure)");
    assert_eq!(
        items[0],
        FeedItem::Gap {
            symbol: SymbolId(7),
            from_seq: 101,
            to_seq: 199
        }
    );
    assert_eq!(seqs(&items[1..]), vec![200]);
    let c = s.counters();
    assert_eq!(c.rest_resyncs, 1);
    assert_eq!(c.rest_fetch_failures, 0, "failure counts on delivery");
    assert_eq!(c.post_resync_stale_drops, 0);
    // Worker emulation: the fetch fails; the reader delivers the result.
    let mut out = Vec::new();
    s.consume_rest_result(mock.fetch(), LOCAL_NS, &mut out);
    assert!(out.is_empty(), "a failed fetch emits nothing");
    let c = s.counters();
    assert_eq!(c.rest_fetch_failures, 1);
    assert!(!s.rest_requested());
    // The next big gap re-requests (retry semantics unchanged).
    let _ = s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(400, 1)), LOCAL_NS);
    let c = s.counters();
    assert_eq!(c.rest_resyncs, 2, "next gap retries");
    assert!(s.rest_requested());
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the session itself never fetched — one worker emulation only"
    );
}

#[test]
fn non_monotonic_u_dropped_and_counted() {
    let mut s = Session::new(&cfg(), None);
    s.handle_message(dte_bybit::ParsedMessage::Orderbook(snapshot(100)), LOCAL_NS);
    // u < last_u
    let (items, _) = s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(90, 1)), LOCAL_NS);
    assert!(items.is_empty());
    // u == last_u
    s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(100, 1)), LOCAL_NS);
    // The next fresh delta applies.
    let (items, _) = s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(101, 1)), LOCAL_NS);
    assert_eq!(seqs(&items), vec![101]);
    assert_eq!(s.counters().non_monotonic_u, 2);
    assert_eq!(s.counters().gaps_emitted, 0);
}

#[test]
fn forced_resync_on_u_one_delta() {
    // `u == 1` delta = Bybit forced snapshot: restart the sync cycle,
    // re-subscribe, refuse stale deltas until the fresh snapshot lands.
    let mut s = Session::new(&cfg(), None);
    s.handle_message(dte_bybit::ParsedMessage::Orderbook(snapshot(500)), LOCAL_NS);
    assert_eq!(s.state(), dte_bybit::AdapterState::Live);
    let (items, action) =
        s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(1, 1)), LOCAL_NS);
    assert!(items.is_empty(), "nothing to emit for the resync trigger");
    assert_eq!(action, dte_bybit::SessionAction::Resubscribe);
    assert_eq!(s.state(), dte_bybit::AdapterState::Buffering);
    assert_eq!(s.counters().forced_resyncs, 1);
    // While re-syncing, deltas buffer (not applied); the fresh snapshot
    // (say u=900) then dominates: Replace + replay of what came after.
    s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(901, 1)), LOCAL_NS);
    let (items, action2) =
        s.handle_message(dte_bybit::ParsedMessage::Orderbook(snapshot(900)), LOCAL_NS);
    assert_eq!(action2, dte_bybit::SessionAction::None);
    assert_eq!(items.len(), 2, "Replace + buffered u=901");
    assert_eq!(seqs(&items[1..]), vec![901]);
    assert_eq!(s.counters().stale_buffered_deltas, 0);
    assert_eq!(s.state(), dte_bybit::AdapterState::Live);
}

#[test]
fn sync_buffer_overflow_restarts_cycle_loudly() {
    let mut cfg = cfg();
    cfg.buffer_capacity = 4;
    let mut s = Session::new(&cfg, None);
    for u in 1..=4u64 {
        s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(u, 1)), LOCAL_NS);
    }
    assert_eq!(s.counters().sync_buffer_overflows, 0);
    // 5th buffered delta: buffer full → counter + restart (Resubscribe),
    // buffer cleared, never a silent drop of the cycle.
    let (_, action) = s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(5, 1)), LOCAL_NS);
    assert_eq!(action, dte_bybit::SessionAction::Resubscribe);
    assert_eq!(s.counters().sync_buffer_overflows, 1);
    assert_eq!(s.state(), dte_bybit::AdapterState::Buffering);
    // After the restart the cycle begins fresh: the snapshot dominates
    // whatever was queued before (cleared) — only post-restart deltas
    // replay, and stale ones are counted, not lost.
    s.handle_message(dte_bybit::ParsedMessage::Orderbook(delta(9, 1)), LOCAL_NS);
    let (items, _) = s.handle_message(dte_bybit::ParsedMessage::Orderbook(snapshot(8)), LOCAL_NS);
    assert_eq!(items.len(), 2, "Replace + buffered u=9");
    assert!(matches!(
        &items[0],
        FeedItem::Market(FeedEvent::BookLarge(b)) if b.snapshot == SnapshotKind::Replace
    ));
    assert_eq!(s.state(), dte_bybit::AdapterState::Live);
}

#[test]
fn trades_flow_through_every_state() {
    // Trades are sequence-independent: they pass through in Buffering too.
    let mut s = Session::new(&cfg(), None);
    let t = dte_bybit::ParsedMessage::Trades(vec![dte_bybit::parse::TradeMsg {
        push_ms: 1_796_600_000_152,
        exchange_ms: 1_796_600_000_150,
        trade_id: 42,
        price: Price::from_decimal("47685.50").unwrap(),
        qty: Qty::from_decimal("0.012").unwrap(),
        aggressor: Some(dte_core::events::Aggressor::Buy),
    }]);
    let (items, _) = s.handle_message(t.clone(), LOCAL_NS);
    assert_eq!(items.len(), 1);
    assert!(
        matches!(&items[0], FeedItem::Market(FeedEvent::Trade(tr)) if tr.trade_id == 42 && tr.ts.local_ns == LOCAL_NS)
    );
    assert_eq!(s.counters().trades_received, 1);
}
