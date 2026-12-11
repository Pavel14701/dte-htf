//! Sync engine (B2): Buffering → Syncing → Live book state, gap policy,
//! REST recovery. The reader thread owns a [`Session`] and feeds it one
//! decoded message at a time; the engine returns ordered
//! [`FeedItem`]s (market events first, gap markers in sequence order).
//!
//! REST recovery is **asynchronous** (review R1): a big Live gap only
//! RECORDS a request ([`Session::rest_resync`]); the reader thread owns a
//! worker thread that performs the fetch (a synchronous `ureq` call can
//! block up to its 5 s timeout — on the reader thread it used to freeze
//! ping/pong liveness and socket reads for the whole resync) and delivers
//! the result via [`Session::consume_rest_result`], which applies it
//! through the same [`Session::apply_rest_snapshot`] path as before.
//! Deltas arriving during the fetch window are applied normally
//! (absolute sizes keep the book convergent); the delivered Replace
//! supersedes them downstream.
//!
//! One WS message ⇒ one book `FeedEvent`:
//! * ≤ 16 updates → inline [`FeedEvent::Book`] (hot path);
//! * 17+ updates → **one** [`FeedEvent::BookLarge(Box<BookBatch>)`]
//!   carrying all updates (Bybit L50 deltas can burst to 50+50; splitting
//!   into inline events would lose the 1:1 message↔event order and
//!   allocate per update — the boxed slow path exists for exactly this);
//! * snapshots (`type:"snapshot"`, WS or REST) → always
//!   [`FeedEvent::BookLarge`] with [`SnapshotKind::Replace`] (a Replace is
//!   a full-state payload; `recfmt` refuses Replace on inline events).
//!
//! Deviation from the B2 prose (documented, README): the primary sync
//! snapshot is the **WS snapshot** (first message after subscribe on
//! `orderbook.50`), not a parallel REST fetch. The REST fetch is the
//! Live-gap recovery path (`u`-window > `gap_resync_threshold`).

use std::collections::VecDeque;
use std::sync::Arc;

use dte_core::events::{
    BookBatch, BookDelta, FeedEvent, FixedVec, SnapshotKind, Ts, MAX_UPDATES_PER_EVENT,
};

use dte_venue::{FeedItem, SymbolId};

use crate::counters::Counters;
use crate::parse::{OrderbookMsg, ParsedMessage};
use crate::snapshot::{SnapshotData, SnapshotError, SnapshotSource};
use crate::state::{AdapterState, SessionAction};

/// The sync engine for one connection (one symbol).
pub struct Session {
    symbol: SymbolId,
    state: AdapterState,
    last_u: u64,
    buffer: VecDeque<OrderbookMsg>,
    buffer_cap: usize,
    gap_threshold: u64,
    snapshots: Option<Arc<dyn SnapshotSource>>,
    counters: Counters,
    consumer_gone: bool,
    /// Set when the applied snapshot carried no `u` (wire-reality shape:
    /// some WS snapshots omit it). The sequence anchors on the FIRST
    /// delta after such a snapshot — no gap marker is emitted for it.
    seq_unknown: bool,
    /// A REST recovery fetch was requested and is owed to this session
    /// (R1: performed on the reader's worker thread). Cleared only by
    /// [`Session::consume_rest_result`]; further gap windows coalesce
    /// into the pending request — one fetch in flight at a time.
    rest_pending: bool,
}

impl Session {
    /// Engine for one feed; `snapshots` is the REST recovery source
    /// (`None` in most offline tests — big gaps then only emit markers).
    pub fn new(
        cfg: &crate::config::BybitConfig,
        snapshots: Option<Arc<dyn SnapshotSource>>,
    ) -> Session {
        Session {
            symbol: cfg.symbol,
            state: AdapterState::Buffering,
            last_u: 0,
            buffer: VecDeque::with_capacity(cfg.buffer_capacity.min(1024)),
            buffer_cap: cfg.buffer_capacity,
            gap_threshold: cfg.gap_resync_threshold,
            snapshots,
            counters: Counters::default(),
            consumer_gone: false,
            seq_unknown: false,
            rest_pending: false,
        }
    }

    /// The consumer dropped the channel receiver — the reader must exit
    /// instead of spinning on failed sends.
    pub fn is_consumer_gone(&self) -> bool {
        self.consumer_gone
    }

    /// Latch the consumer-gone signal (first failed send).
    pub fn mark_consumer_gone(&mut self) {
        self.consumer_gone = true;
    }

    /// Current lifecycle state.
    pub fn state(&self) -> AdapterState {
        self.state
    }

    /// Data-quality counters (move-out for the shared cell).
    pub fn counters(&self) -> Counters {
        self.counters
    }

    /// A raw frame failed to parse: counted, skipped (never silent).
    pub fn note_malformed(&mut self) {
        self.counters.malformed_messages += 1;
    }

    /// An application ping went out (reader-owned counter lives in the
    /// session so `counters()` mirroring never clobbers it).
    pub fn note_ping_sent(&mut self) {
        self.counters.pings_sent += 1;
    }

    /// One raw WS text frame arrived (reader-owned counter, same reason
    /// as `note_ping_sent`).
    pub fn note_ws_frame(&mut self) {
        self.counters.ws_frames += 1;
    }

    /// One non-text WS frame arrived (protocol anomaly on Bybit).
    pub fn note_unexpected_frame(&mut self) {
        self.counters.unexpected_frames += 1;
    }

    /// The session died on a transport error / server close.
    pub fn note_transport_disconnect(&mut self) {
        self.counters.transport_disconnects += 1;
    }

    /// Process one decoded message; returns the emitted items (in order)
    /// and any action the reader must perform. `local_ns` is the
    /// stamp-then-parse receive timestamp (B3).
    pub fn handle_message(
        &mut self,
        msg: ParsedMessage,
        local_ns: i64,
    ) -> (Vec<FeedItem>, SessionAction) {
        let mut out = Vec::new();
        let mut action = SessionAction::None;
        match msg {
            ParsedMessage::Orderbook(ob) => {
                if ob.is_snapshot {
                    self.on_snapshot(ob, local_ns, &mut out);
                } else {
                    action = self.on_delta(ob, local_ns, &mut out);
                }
            }
            ParsedMessage::Trades(trades) => {
                for t in trades {
                    self.counters.trades_received += 1;
                    out.push(FeedItem::Market(FeedEvent::Trade(
                        dte_core::events::Trade {
                            ts: Ts {
                                // B3 per-stream mapping: entry `T` → exchange_ms,
                                // message `ts` → push_ms.
                                exchange_ms: t.exchange_ms,
                                push_ms: t.push_ms,
                                local_ns,
                            },
                            trade_id: t.trade_id,
                            price: t.price,
                            qty: t.qty,
                            aggressor: t.aggressor,
                        },
                    )));
                }
            }
            ParsedMessage::Tickers(t) => {
                // Emission rule (addendum, README «Ticker mapping»):
                // markPrice+indexPrice → RefPrice (both or none);
                // fundingRate → Funding only when the FIELD is present
                // (Bybit sends it rarely); neither → counted no-op.
                self.counters.ticker_updates_seen += 1;
                if let Some((mark_raw, index_raw)) = t.ref_price {
                    self.counters.ref_prices_emitted += 1;
                    out.push(FeedItem::Market(FeedEvent::RefPrice(
                        dte_core::events::RefPrice {
                            ts: Ts {
                                // No `cts` on tickers: exchange_ms = push_ms = ts.
                                exchange_ms: t.ts_ms,
                                push_ms: t.ts_ms,
                                local_ns,
                            },
                            mark_raw,
                            index_raw,
                        },
                    )));
                }
                if let Some(rate_e9) = t.funding_e9 {
                    self.counters.funding_emitted += 1;
                    out.push(FeedItem::Market(FeedEvent::Funding(
                        dte_core::events::FundingSample {
                            ts: Ts {
                                exchange_ms: t.ts_ms,
                                push_ms: t.ts_ms,
                                local_ns,
                            },
                            rate_e9,
                        },
                    )));
                }
            }
            ParsedMessage::OpPong | ParsedMessage::OpPing => {}
            ParsedMessage::SubscribeAck { .. } => {}
        }
        (out, action)
    }

    /// WS/REST snapshot received (`type:"snapshot"`, or the REST recovery
    /// payload via [`Self::apply_rest_snapshot`]). Primary sync path: emit
    /// `BookLarge(Replace)`, then replay buffered deltas with
    /// `u > snapshot.u` in arrival order.
    fn on_snapshot(&mut self, s: OrderbookMsg, local_ns: i64, out: &mut Vec<FeedItem>) {
        self.counters.ws_snapshots += 1;
        self.counters.book_updates += s.updates.len() as u64;
        // Wire reality: some WS snapshots carry no `u` at all — the book
        // payload is authoritative, the sequence anchors on the first
        // delta after it (no synthetic gap marker for that anchor step).
        let snap_u = s.u.unwrap_or(0);
        self.seq_unknown = s.u.is_none();
        out.push(FeedItem::Market(FeedEvent::BookLarge(Box::new(
            BookBatch {
                ts: Ts {
                    exchange_ms: s.cts_ms.unwrap_or(s.ts_ms),
                    push_ms: s.ts_ms,
                    local_ns,
                },
                seq: snap_u,
                cross_seq: s.seq.unwrap_or(0),
                snapshot: SnapshotKind::Replace,
                updates: s.updates.into_boxed_slice(),
            },
        ))));
        self.last_u = snap_u;
        self.state = AdapterState::Syncing;
        // Replay in arrival order. First replayed delta above the snapshot
        // declares the covered window (covered-range semantics:
        // `[from,to]` inclusive missing, next seen = `to + 1`).
        while let Some(d) = self.buffer.pop_front() {
            if d.u.is_none() || d.u.is_some_and(|u| u <= self.last_u) {
                self.counters.stale_buffered_deltas += 1;
                continue;
            }
            self.apply_live_delta(d, local_ns, out);
            if self.state != AdapterState::Syncing {
                // `u == 1` inside the buffer forced a resync restart —
                // the rest of the buffer predates the new cycle.
                break;
            }
        }
        if self.state == AdapterState::Syncing {
            self.state = AdapterState::Live;
        }
    }

    /// Delta received. Buffering → buffer (bounded; overflow = loud
    /// restart). Live → gap policy. Syncing cannot receive (transient,
    /// same thread).
    fn on_delta(
        &mut self,
        d: OrderbookMsg,
        local_ns: i64,
        out: &mut Vec<FeedItem>,
    ) -> SessionAction {
        match self.state {
            AdapterState::Buffering | AdapterState::Syncing | AdapterState::Connecting => {
                if self.buffer.len() >= self.buffer_cap {
                    // Loud data-quality event: counter + full restart of
                    // the sync cycle (re-subscribe → fresh snapshot).
                    self.counters.sync_buffer_overflows += 1;
                    self.buffer.clear();
                    return SessionAction::Resubscribe;
                }
                self.buffer.push_back(d);
                SessionAction::None
            }
            AdapterState::Live => self.apply_live_delta(d, local_ns, out),
            AdapterState::Disconnected => SessionAction::None,
        }
    }

    /// Live delta application with the full gap policy:
    /// * `u == 1` → Bybit forced snapshot → restart the sync cycle;
    /// * `u <= last_u` → non-monotonic, drop + counter;
    /// * `u > last_u + 1` → `Gap{from: last_u + 1, to: u - 1}` marker;
    ///   a window longer than `gap_resync_threshold` additionally triggers
    ///   the REST recovery snapshot;
    /// * otherwise apply (absolute sizes — the book stays convergent).
    fn apply_live_delta(
        &mut self,
        d: OrderbookMsg,
        local_ns: i64,
        out: &mut Vec<FeedItem>,
    ) -> SessionAction {
        let Some(u) = d.u else {
            // Unorderable delta (no `u`) — deltas are refused at parse
            // time; this is a defensive counted skip.
            self.counters.malformed_messages += 1;
            return SessionAction::None;
        };
        if self.seq_unknown {
            // First delta after a u-less snapshot: anchor, no gap marker.
            self.seq_unknown = false;
            self.last_u = u;
            self.emit_delta(u, d, local_ns, out);
            return SessionAction::None;
        }
        if u == 1 {
            self.counters.forced_resyncs += 1;
            self.buffer.clear();
            self.state = AdapterState::Buffering;
            return SessionAction::Resubscribe;
        }
        if u <= self.last_u {
            self.counters.non_monotonic_u += 1;
            return SessionAction::None;
        }
        if u > self.last_u + 1 {
            out.push(FeedItem::Gap {
                symbol: self.symbol,
                from_seq: self.last_u + 1,
                to_seq: u - 1,
            });
            self.counters.gaps_emitted += 1;
            let missing = u - 1 - self.last_u;
            if missing > self.gap_threshold {
                self.rest_resync();
            }
        }
        // The triggering delta applies immediately (absolute sizes keep
        // the book convergent); the asynchronously delivered Replace
        // supersedes it downstream (`last_u` never rewinds — the replay
        // seq policy lives in `apply_rest_snapshot`).
        self.emit_delta(u, d, local_ns, out);
        SessionAction::None
    }

    /// Map one live delta to its FeedEvent (inline <=16, boxed burst
    /// otherwise) and advance `last_u`.
    fn emit_delta(&mut self, u: u64, d: OrderbookMsg, local_ns: i64, out: &mut Vec<FeedItem>) {
        self.counters.book_updates += d.updates.len() as u64;
        let ts = Ts {
            exchange_ms: d.cts_ms.unwrap_or(d.ts_ms),
            push_ms: d.ts_ms,
            local_ns,
        };
        let event = if d.updates.len() <= MAX_UPDATES_PER_EVENT {
            let mut v: FixedVec<dte_core::events::BookUpdate, MAX_UPDATES_PER_EVENT> =
                FixedVec::new();
            for upd in d.updates {
                assert!(v.push(upd), "count <= inline window checked above");
            }
            FeedEvent::Book(BookDelta {
                ts,
                seq: u,
                cross_seq: d.seq.unwrap_or(0),
                snapshot: SnapshotKind::None,
                updates: v,
            })
        } else {
            // Burst delta: ONE boxed event per WS message (README rule).
            FeedEvent::BookLarge(Box::new(BookBatch {
                ts,
                seq: u,
                cross_seq: d.seq.unwrap_or(0),
                snapshot: SnapshotKind::None,
                updates: d.updates.into_boxed_slice(),
            }))
        };
        out.push(FeedItem::Market(event));
        self.last_u = u;
    }

    /// REST recovery REQUEST (R1: the fetch itself moved off the reader
    /// thread — a synchronous `ureq` call can block up to its 5 s timeout,
    /// which froze ping/pong liveness and socket reads for the whole
    /// resync). This only records the request; the reader owns the worker
    /// thread and delivers the result through
    /// [`Session::consume_rest_result`]. Failure keeps the already-emitted
    /// gap marker (loud) + counter; the next gap retries — the retry
    /// semantics are unchanged, only the timing moved off-thread.
    fn rest_resync(&mut self) {
        if self.rest_pending || self.snapshots.is_none() {
            // One fetch in flight at a time (coalesce further gap windows
            // into the pending request); no source → markers only.
            return;
        }
        self.rest_pending = true;
        self.counters.rest_resyncs += 1;
    }

    /// Reader seam: is a REST snapshot owed? (Peeked every reader cycle —
    /// the reader spawns its worker exactly once per request.)
    pub fn rest_requested(&self) -> bool {
        self.rest_pending
    }

    /// Reader seam: deliver the worker's fetch result. `Ok` goes through
    /// the same [`Session::apply_rest_snapshot`] path the old synchronous
    /// resync used (identical resulting state); `Err` counts the failure
    /// and leaves the loud gap marker in place — the next gap retries.
    pub fn consume_rest_result(
        &mut self,
        result: Result<SnapshotData, SnapshotError>,
        local_ns: i64,
        out: &mut Vec<FeedItem>,
    ) {
        self.rest_pending = false;
        match result {
            Ok(snap) => self.apply_rest_snapshot(&snap, local_ns, out),
            Err(e) => {
                self.counters.rest_fetch_failures += 1;
                let _ = e; // surfaces via counters + the gap marker
            }
        }
    }

    /// Apply a fetched REST snapshot (also the seam used by tests).
    pub fn apply_rest_snapshot(
        &mut self,
        snap: &SnapshotData,
        local_ns: i64,
        out: &mut Vec<FeedItem>,
    ) {
        self.counters.book_updates += snap.updates.len() as u64;
        out.push(FeedItem::Market(FeedEvent::BookLarge(Box::new(
            BookBatch {
                ts: Ts {
                    exchange_ms: snap.exchange_ms,
                    push_ms: snap.push_ms,
                    local_ns,
                },
                seq: snap.u,
                cross_seq: snap.seq,
                snapshot: SnapshotKind::Replace,
                updates: snap.updates.clone().into_boxed_slice(),
            },
        ))));
        // Never rewind: a snapshot older than live state is a venue
        // anomaly; keep the higher u (deltas below it are stale drops).
        self.last_u = self.last_u.max(snap.u);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::BybitConfig;
    use dte_core::events::{FeedEvent, UpdateKind};
    use dte_core::fixed::{Price, Qty};
    use dte_venue::FeedItem;

    fn cfg() -> BybitConfig {
        BybitConfig::new(SymbolId(7), "BTCUSDT", true)
    }

    fn delta(u: u64, n: usize) -> OrderbookMsg {
        OrderbookMsg {
            is_snapshot: false,
            u: Some(u),
            seq: Some(u + 10_000),
            ts_ms: 1_796_600_000_000 + u as i64,
            cts_ms: Some(1_796_600_000_000 + u as i64),
            updates: vec![
                dte_core::events::BookUpdate {
                    side: dte_core::book::Side::Bid,
                    price: Price::from_raw(47_684_500).unwrap(),
                    kind: UpdateKind::Set(Qty::from_raw(1_000).unwrap()),
                };
                n
            ],
        }
    }

    fn snapshot(u: u64) -> OrderbookMsg {
        let mut s = delta(u, 2);
        s.is_snapshot = true;
        s
    }

    #[test]
    fn replay_order_replace_then_fresh_deltas() {
        let mut s = Session::new(&cfg(), None);
        for u in 1..=5u64 {
            let (items, _) = s.handle_message(ParsedMessage::Orderbook(delta(u, 1)), 42);
            assert!(items.is_empty(), "buffering emits nothing");
        }
        assert_eq!(s.state(), AdapterState::Buffering);
        let (items, _) = s.handle_message(ParsedMessage::Orderbook(snapshot(3)), 43);
        // Replace, then buffered deltas u=4,5; u<=3 counted stale.
        assert_eq!(items.len(), 3);
        assert!(matches!(
            &items[0],
            FeedItem::Market(FeedEvent::BookLarge(b)) if b.snapshot == SnapshotKind::Replace
        ));
        assert!(matches!(
            &items[1],
            FeedItem::Market(FeedEvent::Book(d)) if d.seq == 4
        ));
        assert!(matches!(
            &items[2],
            FeedItem::Market(FeedEvent::Book(d)) if d.seq == 5
        ));
        let c = s.counters();
        assert_eq!(
            c.stale_buffered_deltas, 3,
            "u in 1..=3 predate the snapshot"
        );
        assert_eq!(s.state(), AdapterState::Live);
    }

    #[test]
    fn burst_becomes_single_booklarge() {
        let mut s = Session::new(&cfg(), None);
        let (items, _) = s.handle_message(ParsedMessage::Orderbook(snapshot(1)), 0);
        assert_eq!(items.len(), 1);
        let (items, _) = s.handle_message(ParsedMessage::Orderbook(delta(2, 40)), 0);
        assert_eq!(items.len(), 1, "one WS message == one FeedEvent");
        assert!(matches!(
            &items[0],
            FeedItem::Market(FeedEvent::BookLarge(b)) if b.snapshot == SnapshotKind::None && b.updates.len() == 40
        ));
    }
}
