//! Sync engine: Buffering → Syncing → Live book state, `seqId` gap
//! policy, checksum policy. The reader thread owns a [`Session`] and
//! feeds it one decoded message at a time; the engine returns ordered
//! [`FeedItem`]s (market events first, gap markers in sequence order).
//!
//! One WS message ⇒ one book `FeedEvent`:
//! * ≤ 16 updates → inline [`FeedEvent::Book`] (hot path);
//! * 17+ updates → **one** [`FeedEvent::BookLarge(Box<BookBatch>)`]
//!   carrying all updates (1 WS message == 1 FeedEvent — splitting would
//!   lose the message↔event order; the boxed slow path exists for
//!   exactly this);
//! * `action:"snapshot"` → always [`FeedEvent::BookLarge`] with
//!   [`SnapshotKind::Replace`] and ALL levels.
//!
//! ## Sequence discipline (OKX-specific — verified against the docs)
//!
//! OKX `seqId` is **per-instrument**, there is **no cross-stream
//! sequence** (`cross_seq = 0` everywhere, documented). The docs' own
//! continuity contract is **`prevSeqId` chaining**, NOT `seqId == last+1`:
//! the docs' example explicitly labels `prevSeqId = 10, seqId = 15` a
//! *normal* update — `seqId` numbers may jump between pushed messages.
//! The implemented policy (primary path, `prevSeqId` present):
//!
//! * `action:"snapshot"` → Replace + resync tracker (`last = seqId`,
//!   snapshot `prevSeqId == -1` is ignored);
//! * empty-levels update (the docs' ~60 s keepalive shape) → counted,
//!   never emitted (no book information; liveness is the watchdog's job);
//! * `prevSeqId == last` → chained: apply, `last = seqId`. Includes
//!   normal jumps (`seqId` > `prevSeqId`) **and** the docs' maintenance
//!   reset (`seqId` < `prevSeqId` — the tracker moves forward to the new
//!   numbering, announced downstream by a `Gap{from: 0, to: seqId - 1}`
//!   rebase marker so replay sees an explicit discontinuity, never a
//!   silent rewind);
//! * `prevSeqId > last` → we missed messages in `(last, prevSeqId]` →
//!   `FeedItem::Gap{from_seq: last+1, to_seq: seqId-1}` (covered-range
//!   semantics: `[from,to]` inclusive, next seen = `to+1`) + counter +
//!   apply (absolute sizes converge the book);
//! * `prevSeqId < last` → stale duplicate → drop + counter;
//! * `prevSeqId` absent → fallback simple rule (the task prose rule):
//!   `seqId == last+1` apply / `seqId > last+1` gap + apply / `seqId ≤
//!   last` drop + counter.
//!
//! ## Checksum policy (verified against the docs)
//!
//! The docs **deprecated** the books checksum: the field still rides the
//! push but is **fixed to 0** on `books`/`books-l2-tbt`/`books50-l2-tbt`,
//! and the docs direct users to `seqId`/`prevSeqId` for integrity. The
//! documented CRC32 recipe is nevertheless implemented exactly
//! ([`crate::parse::books_checksum`]) and wired to a session-local merged
//! book of wire strings:
//!
//! * `checksum == 0` → verification skipped, counted (deprecated wire);
//! * `checksum != 0` → computed over the session's merged-book top-25
//!   (bid price desc / ask price asc); match → counter; **mismatch →
//!   counter + `SessionAction::Resubscribe`** (the docs' recipe:
//!   re-subscribe for a fresh snapshot) — never silent.
//! * The book state is bounded: snapshots clear it, `sz == "0"` deletes
//!   levels, and a hard size guard clears it defensively (counter).

use std::collections::BTreeMap;
use std::collections::VecDeque;

use dte_core::events::{
    BookBatch, BookDelta, FeedEvent, FixedVec, SnapshotKind, Ts, MAX_UPDATES_PER_EVENT,
};

use dte_venue::{FeedItem, SymbolId};

use crate::counters::Counters;
use crate::parse::{BooksMsg, ParsedMessage};
use crate::state::{AdapterState, SessionAction};

/// Hard size guard for the checksum book state (the venue's own book is
/// 400 levels; anything near this bound is schema anomaly upstream).
const CHECKSUM_BOOK_CAP: usize = 4096;

/// Wire string pair `(price, size)` — checksum recipe input.
type WirePair<'a> = (&'a str, &'a str);

/// Key of the checksum book: `(side_byte, price_raw)` — side 0 = bid,
/// side 1 = ask; ordering comes from the map key iteration.
type ChecksumBook = BTreeMap<(u8, i64), (String, String)>;

/// How a (non-keepalive) update relates to the sequence tracker.
enum Classification {
    /// Chained (prevSeqId == last, or the fallback `seqId == last+1`).
    Apply,
    /// Discontinuity: emit a gap marker first, then apply.
    Gap,
    /// Docs maintenance reset: emit the rebase marker, then apply.
    Rebase,
    /// Stale duplicate (or negative/invalid parent seq): counted drop.
    Stale,
}

/// The sync engine for one connection (one instrument).
pub struct Session {
    symbol: SymbolId,
    state: AdapterState,
    /// Last applied `seqId` (anchored by the first snapshot).
    last_seq: u64,
    buffer: VecDeque<BooksMsg>,
    buffer_cap: usize,
    checksum_levels: usize,
    max_resubscribe_strikes: u32,
    resubscribe_strikes: u32,
    checksum_book: ChecksumBook,
    counters: Counters,
    consumer_gone: bool,
}

impl Session {
    /// Engine for one feed.
    pub fn new(cfg: &crate::config::OkxConfig) -> Session {
        Session {
            symbol: cfg.symbol,
            state: AdapterState::Buffering,
            last_seq: 0,
            buffer: VecDeque::with_capacity(cfg.buffer_capacity.min(1024)),
            buffer_cap: cfg.buffer_capacity,
            checksum_levels: cfg.checksum_levels,
            max_resubscribe_strikes: cfg.max_resubscribe_strikes,
            resubscribe_strikes: 0,
            checksum_book: BTreeMap::new(),
            counters: Counters::default(),
            consumer_gone: false,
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

    /// One raw WS text frame arrived (reader-owned counter, same reason).
    pub fn note_ws_frame(&mut self) {
        self.counters.ws_frames += 1;
    }

    /// One non-text WS frame arrived (protocol anomaly on the JSON
    /// channels).
    pub fn note_unexpected_frame(&mut self) {
        self.counters.unexpected_frames += 1;
    }

    /// The session died on a transport error / server close / error event.
    pub fn note_transport_disconnect(&mut self) {
        self.counters.transport_disconnects += 1;
    }

    /// Process one decoded message; returns the emitted items (in order)
    /// and any action the reader must perform. `local_ns` is the
    /// stamp-then-parse receive timestamp.
    pub fn handle_message(
        &mut self,
        msg: ParsedMessage,
        local_ns: i64,
    ) -> (Vec<FeedItem>, SessionAction) {
        let mut out = Vec::new();
        let mut action = SessionAction::None;
        match msg {
            ParsedMessage::Books(b) => {
                self.apply_levels_to_checksum_book(&b);
                let checksum_action = self.verify_checksum(&b);
                if b.is_snapshot {
                    self.on_snapshot(b, local_ns, &mut out);
                } else {
                    action = self.on_update(b, local_ns, &mut out);
                }
                // A checksum failure forces the re-subscribe regardless of
                // what the update path decided (the snapshot wins).
                if checksum_action != SessionAction::None {
                    action = checksum_action;
                }
                // N1: a checksum failure means the local book can no
                // longer be trusted. Leave Live BEFORE the re-subscribe's
                // fresh snapshot lands: enter Buffering and drop the
                // buffered deltas so the re-snapshot window never applies
                // stale deltas to the broken book (no spurious Gaps, no
                // deltas on unverified state). The triggering message was
                // already applied above — the checksum is computed over
                // the post-update merged book (wire order). A TearDown
                // escalation skips this: the session ends either way.
                if checksum_action == SessionAction::Resubscribe {
                    self.state = AdapterState::Buffering;
                    self.buffer.clear();
                }
            }
            ParsedMessage::Trades(trades) => {
                for t in trades {
                    self.counters.trades_received += 1;
                    out.push(FeedItem::Market(FeedEvent::Trade(
                        dte_core::events::Trade {
                            ts: Ts {
                                // OKX provides ONE ts per trade → both
                                // exchange_ms and push_ms (documented).
                                exchange_ms: t.ts_ms,
                                push_ms: t.ts_ms,
                                local_ns,
                            },
                            trade_id: t.trade_id,
                            price: t.price,
                            qty: t.qty,
                            aggressor: Some(t.aggressor),
                        },
                    )));
                }
            }
            ParsedMessage::Funding(f) => match f.rate_e9 {
                Some(rate_e9) => {
                    // Emission rule: each funding-rate push with a
                    // non-empty fundingRate emits exactly one sample.
                    // OKX pushes the current rate ~once a minute (and on
                    // change near settlement), so per-tick spam is
                    // impossible by construction.
                    self.counters.funding_emitted += 1;
                    out.push(FeedItem::Market(FeedEvent::Funding(
                        dte_core::events::FundingSample {
                            ts: Ts {
                                exchange_ms: f.ts_ms,
                                push_ms: f.ts_ms,
                                local_ns,
                            },
                            rate_e9,
                        },
                    )));
                }
                None => {
                    // Empty "" fundingRate — documented wire state.
                    self.counters.funding_empty += 1;
                }
            },
            ParsedMessage::SubscribeAck { ok: true } => {
                self.counters.subscribe_acks += 1;
            }
            ParsedMessage::SubscribeAck { ok: false } => {
                self.counters.subscribe_failures += 1;
                action = SessionAction::TearDown;
            }
            ParsedMessage::ErrorEvent { .. } => {
                // OKX protocol-level error: counted + tear down (reader
                // reconnects with backoff).
                self.counters.error_events += 1;
                action = SessionAction::TearDown;
            }
            ParsedMessage::Notice { .. } => {
                // Informational venue broadcast (e.g. port retirement):
                // counted, no action — a healthy session must survive it.
                self.counters.notice_events += 1;
            }
            ParsedMessage::OpPong | ParsedMessage::OpPing => {}
        }
        (out, action)
    }

    // ---- checksum book (merged local book of wire strings) ----

    /// Apply one message's levels to the checksum book (snapshot clears
    /// first; `sz == "0"` deletes; hard cap clears defensively).
    fn apply_levels_to_checksum_book(&mut self, b: &BooksMsg) {
        if b.is_snapshot {
            self.checksum_book.clear();
        }
        for lvl in &b.levels {
            let key = (
                match lvl.side {
                    dte_core::book::Side::Bid => 0u8,
                    dte_core::book::Side::Ask => 1u8,
                },
                lvl.update.price.raw(),
            );
            let deleted =
                matches!(lvl.update.kind, dte_core::events::UpdateKind::Set(q) if q.raw() == 0);
            if deleted {
                self.checksum_book.remove(&key);
            } else {
                self.checksum_book
                    .insert(key, (lvl.price_str.clone(), lvl.size_str.clone()));
            }
        }
        if self.checksum_book.len() > CHECKSUM_BOOK_CAP {
            // Bounded-growth guard: schema anomaly upstream. Verification
            // degrades (mismatch → resubscribe) until the next snapshot.
            self.counters.book_state_clears += 1;
            self.checksum_book.clear();
        }
    }

    /// Verify the push checksum per the policy (module docs): 0 =
    /// deprecated → skipped+counted; nonzero → compute over the merged
    /// book top-25; mismatch → counter + Resubscribe.
    fn verify_checksum(&mut self, b: &BooksMsg) -> SessionAction {
        let Some(checksum) = b.checksum else {
            return SessionAction::None; // field absent — nothing to check
        };
        if checksum == 0 {
            // WIRE: OKX deprecates the field to a fixed 0; docs direct to
            // seqId/prevSeqId continuity instead.
            self.counters.checksums_skipped_zero += 1;
            return SessionAction::None;
        }
        self.counters.checksums_seen += 1;
        let (bids, asks) = self.top_levels();
        let ours = crate::parse::books_checksum(&bids, &asks, self.checksum_levels);
        if ours == checksum {
            self.counters.checksums_verified += 1;
            SessionAction::None
        } else {
            self.counters.checksum_failures += 1;
            self.escalate(SessionAction::Resubscribe)
        }
    }

    /// Top `checksum_levels` of the merged book: bid prices descending,
    /// ask prices ascending, as wire `(px, sz)` string pairs.
    fn top_levels(&self) -> (Vec<WirePair<'_>>, Vec<WirePair<'_>>) {
        let mut bids: Vec<WirePair<'_>> = Vec::new();
        let mut asks: Vec<WirePair<'_>> = Vec::new();
        for ((side, _px), (p, s)) in &self.checksum_book {
            match side {
                0 => bids.push((p.as_str(), s.as_str())),
                _ => asks.push((p.as_str(), s.as_str())),
            }
        }
        // BTreeMap orders (side, price) ascending: bids must be reversed
        // (best bid = highest price), asks stay ascending.
        bids.reverse();
        bids.truncate(self.checksum_levels);
        asks.truncate(self.checksum_levels);
        (bids, asks)
    }

    /// Track re-subscribe strikes: a snapshot resets them; a strike past
    /// `max_resubscribe_strikes` escalates to a full teardown (fresh
    /// connection always snapshots — a re-subscribe that never snapshots
    /// would otherwise loop forever).
    fn escalate(&mut self, action: SessionAction) -> SessionAction {
        if action != SessionAction::Resubscribe {
            return action;
        }
        self.counters.resubscribes += 1;
        self.resubscribe_strikes += 1;
        if self.resubscribe_strikes >= self.max_resubscribe_strikes {
            SessionAction::TearDown
        } else {
            SessionAction::Resubscribe
        }
    }

    // ---- snapshot / update paths ----

    /// Explicit snapshot (`action:"snapshot"`): emit `BookLarge(Replace)`
    /// with ALL levels, anchor the sequence, replay buffered updates in
    /// arrival order.
    fn on_snapshot(&mut self, s: BooksMsg, local_ns: i64, out: &mut Vec<FeedItem>) {
        self.counters.ws_snapshots += 1;
        self.counters.book_updates += s.levels.len() as u64;
        self.resubscribe_strikes = 0;
        let updates: Vec<dte_core::events::BookUpdate> =
            s.levels.into_iter().map(|l| l.update).collect();
        out.push(FeedItem::Market(FeedEvent::BookLarge(Box::new(
            BookBatch {
                ts: Ts {
                    // One wire ts on books → exchange_ms = push_ms (docs).
                    exchange_ms: s.ts_ms,
                    push_ms: s.ts_ms,
                    local_ns,
                },
                seq: s.seq_id,
                // OKX has NO cross-stream sequence (docs) — documented 0.
                cross_seq: 0,
                snapshot: SnapshotKind::Replace,
                updates: updates.into_boxed_slice(),
            },
        ))));
        self.last_seq = s.seq_id;
        self.state = AdapterState::Syncing;
        // Replay in arrival order: chained → apply; discontinuity → gap
        // marker + apply; stale → counted drop.
        while let Some(u) = self.buffer.pop_front() {
            if u.levels.is_empty() {
                self.counters.book_keepalives += 1;
                continue;
            }
            match self.classify(&u) {
                Classification::Apply => self.emit_update(&u, local_ns, out),
                Classification::Gap => {
                    out.push(FeedItem::Gap {
                        symbol: self.symbol,
                        from_seq: self.last_seq + 1,
                        to_seq: u.seq_id.saturating_sub(1),
                    });
                    self.counters.seq_gaps += 1;
                    self.emit_update(&u, local_ns, out);
                }
                Classification::Rebase => {
                    self.emit_rebase_marker(&u, out);
                    self.emit_update(&u, local_ns, out);
                }
                Classification::Stale => self.counters.stale_buffered_updates += 1,
            }
        }
        self.state = AdapterState::Live;
    }

    /// Update received. Buffering → buffer (bounded; overflow = loud
    /// restart). Live → gap policy. Syncing cannot receive (transient,
    /// same thread).
    fn on_update(&mut self, d: BooksMsg, local_ns: i64, out: &mut Vec<FeedItem>) -> SessionAction {
        match self.state {
            AdapterState::Buffering | AdapterState::Syncing | AdapterState::Connecting => {
                if self.buffer.len() >= self.buffer_cap {
                    // Loud data-quality event: counter + clear + re-subscribe
                    // (OKX pushes a fresh snapshot on subscribe).
                    self.counters.sync_buffer_overflows += 1;
                    self.buffer.clear();
                    return self.escalate(SessionAction::Resubscribe);
                }
                self.buffer.push_back(d);
                SessionAction::None
            }
            AdapterState::Live => {
                self.apply_live_update(d, local_ns, out);
                SessionAction::None
            }
            AdapterState::Disconnected => SessionAction::None,
        }
    }

    /// How a (non-keepalive) update relates to the tracker.
    fn classify(&self, u: &BooksMsg) -> Classification {
        if let Some(prev) = u.prev_seq_id {
            // Negative prevSeqId is only documented on snapshots (-1); on
            // an update it is schema anomaly → treat as stale.
            let Some(prev_u) = u64::try_from(prev).ok() else {
                return Classification::Stale;
            };
            if prev_u == self.last_seq {
                if u.seq_id < prev_u {
                    return Classification::Rebase; // docs maintenance reset
                }
                return Classification::Apply;
            }
            if prev_u > self.last_seq {
                return Classification::Gap;
            }
            return Classification::Stale;
        }
        // Fallback (prevSeqId absent): the plain seqId+1 rule.
        if u.seq_id <= self.last_seq {
            return Classification::Stale;
        }
        if u.seq_id > self.last_seq + 1 {
            return Classification::Gap;
        }
        Classification::Apply
    }

    /// Live update application with the full gap policy (module docs).
    fn apply_live_update(&mut self, u: BooksMsg, local_ns: i64, out: &mut Vec<FeedItem>) {
        // Keepalive first: empty asks+bids (docs ~60 s idle shape, seqId
        // == prevSeqId == last). No book information — counted, and the
        // tracker follows the (unchanged) seqId.
        if u.levels.is_empty() {
            self.counters.book_keepalives += 1;
            if u.seq_id > self.last_seq {
                self.last_seq = u.seq_id;
            }
            return;
        }
        match self.classify(&u) {
            Classification::Apply => self.emit_update(&u, local_ns, out),
            Classification::Gap => {
                out.push(FeedItem::Gap {
                    symbol: self.symbol,
                    from_seq: self.last_seq + 1,
                    to_seq: u.seq_id.saturating_sub(1),
                });
                self.counters.seq_gaps += 1;
                self.emit_update(&u, local_ns, out);
            }
            Classification::Rebase => {
                self.emit_rebase_marker(&u, out);
                self.emit_update(&u, local_ns, out);
            }
            Classification::Stale => self.counters.non_monotonic_seqid += 1,
        }
    }

    /// Maintenance-reset marker (docs exception 2): the sequence world
    /// restarted at `seqId`. The covered "missing" range below the new
    /// base is declared as `Gap{from: 0, to: seqId - 1}` so the replay
    /// tracker sees an explicit discontinuity and resyncs — never a
    /// silent seq rewind. Guarded when `seqId == 0` (nothing to mark).
    fn emit_rebase_marker(&mut self, u: &BooksMsg, out: &mut Vec<FeedItem>) {
        if u.seq_id > 0 {
            out.push(FeedItem::Gap {
                symbol: self.symbol,
                from_seq: 0,
                to_seq: u.seq_id - 1,
            });
        }
        self.counters.seq_gaps += 1;
    }

    /// Map one update to its FeedEvent (inline ≤16, boxed burst
    /// otherwise) and advance `last_seq`.
    fn emit_update(&mut self, u: &BooksMsg, local_ns: i64, out: &mut Vec<FeedItem>) {
        self.counters.book_updates += u.levels.len() as u64;
        let ts = Ts {
            exchange_ms: u.ts_ms,
            push_ms: u.ts_ms,
            local_ns,
        };
        let event = if u.levels.len() <= MAX_UPDATES_PER_EVENT {
            let mut v: FixedVec<dte_core::events::BookUpdate, MAX_UPDATES_PER_EVENT> =
                FixedVec::new();
            for lvl in &u.levels {
                assert!(v.push(lvl.update), "count <= inline window checked above");
            }
            FeedEvent::Book(BookDelta {
                ts,
                seq: u.seq_id,
                cross_seq: 0,
                snapshot: SnapshotKind::None,
                updates: v,
            })
        } else {
            // Burst update: ONE boxed event per WS message (crate rule).
            let updates: Vec<dte_core::events::BookUpdate> =
                u.levels.iter().map(|l| l.update).collect();
            FeedEvent::BookLarge(Box::new(BookBatch {
                ts,
                seq: u.seq_id,
                cross_seq: 0,
                snapshot: SnapshotKind::None,
                updates: updates.into_boxed_slice(),
            }))
        };
        out.push(FeedItem::Market(event));
        self.last_seq = u.seq_id;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::OkxConfig;
    use dte_core::events::UpdateKind;
    use dte_core::fixed::{Price, Qty};
    use dte_venue::FeedItem;

    fn cfg() -> OkxConfig {
        OkxConfig::new(SymbolId(7), "BTCUSDT-SWAP")
    }

    fn lvl(price_raw: i64, sz_raw: i64) -> crate::parse::BooksLevel {
        crate::parse::BooksLevel {
            side: dte_core::book::Side::Bid,
            update: dte_core::events::BookUpdate {
                side: dte_core::book::Side::Bid,
                price: Price::from_raw(price_raw).unwrap(),
                kind: UpdateKind::Set(Qty::from_raw(sz_raw).unwrap()),
            },
            price_str: "100.0".to_string(),
            size_str: "1".to_string(),
        }
    }

    fn update(seq: u64, prev: Option<i64>, n: usize) -> BooksMsg {
        BooksMsg {
            is_snapshot: false,
            seq_id: seq,
            prev_seq_id: prev,
            checksum: Some(0),
            ts_ms: 1_796_600_000_000 + seq as i64,
            levels: (0..n.max(1)).map(|_| lvl(47_684_500, 1_000)).collect(),
        }
    }

    fn snapshot(seq: u64, n: usize) -> BooksMsg {
        let mut s = update(seq, Some(-1), n);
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
    fn snapshot_then_chained_updates_go_live() {
        let mut s = Session::new(&cfg());
        // Updates before the snapshot are buffered silently.
        let (items, _) = s.handle_message(ParsedMessage::Books(update(105, Some(104), 1)), 1);
        assert!(items.is_empty());
        assert_eq!(s.state(), AdapterState::Buffering);
        // Explicit snapshot (OKX sends it first on the wire).
        let (items, _) = s.handle_message(ParsedMessage::Books(snapshot(100, 2)), 2);
        // Replace, then the covered-range marker (buffered update's parent
        // is 104 > snapshot 100 → [101,104] missing), then the update.
        assert_eq!(items.len(), 3, "got {items:?}");
        assert!(matches!(
            &items[0],
            FeedItem::Market(FeedEvent::BookLarge(b)) if b.snapshot == SnapshotKind::Replace && b.seq == 100
        ));
        assert!(matches!(
            &items[1],
            FeedItem::Gap {
                symbol: _,
                from_seq: 101,
                to_seq: 104
            }
        ));
        assert_eq!(seqs(&items[2..]), vec![105]);
        assert_eq!(s.state(), AdapterState::Live);
    }

    #[test]
    fn docs_normal_jump_is_not_a_gap() {
        // Docs example: prevSeqId = 10, seqId = 15 is a NORMAL update —
        // prevSeqId chaining is the continuity contract, so no Gap.
        let mut s = Session::new(&cfg());
        let (items, _) = s.handle_message(ParsedMessage::Books(snapshot(10, 1)), 0);
        assert_eq!(items.len(), 1);
        let (items, _) = s.handle_message(ParsedMessage::Books(update(15, Some(10), 1)), 1);
        assert_eq!(items.len(), 1, "chained jump must apply without gap");
        assert!(matches!(&items[0], FeedItem::Market(FeedEvent::Book(d)) if d.seq == 15));
        assert_eq!(s.counters().seq_gaps, 0);
    }

    #[test]
    fn missing_messages_declare_gap_then_converge() {
        let mut s = Session::new(&cfg());
        let _ = s.handle_message(ParsedMessage::Books(snapshot(100, 1)), 0);
        // prevSeqId = 110 > last 100 → we missed (100, 110]; the marker
        // covers [101, 110] inclusive, next seen = 111 = to+1.
        let (items, _) = s.handle_message(ParsedMessage::Books(update(111, Some(110), 1)), 1);
        assert!(
            matches!(
                &items[0],
                FeedItem::Gap {
                    symbol: _,
                    from_seq: 101,
                    to_seq: 110
                }
            ),
            "gap covers last+1..=seqId-1, got {:?}",
            items[0]
        );
        assert!(matches!(&items[1], FeedItem::Market(FeedEvent::Book(d)) if d.seq == 111));
        assert_eq!(s.counters().seq_gaps, 1);
        // Stale duplicate: prevSeqId below last → dropped + counted.
        let (items, _) = s.handle_message(ParsedMessage::Books(update(108, Some(107), 1)), 2);
        assert!(items.is_empty());
        assert_eq!(s.counters().non_monotonic_seqid, 1);
    }

    #[test]
    fn maintenance_reset_rebase_marker_and_reanchor() {
        // Docs exception 2: prevSeqId = 15 (== last), seqId = 3 — apply,
        // announce the rebase via Gap{0..2}, tracker moves to 3, and the
        // NEXT message (prev 3, seq 5) chains normally.
        let mut s = Session::new(&cfg());
        let _ = s.handle_message(ParsedMessage::Books(snapshot(15, 1)), 0);
        let (items, _) = s.handle_message(ParsedMessage::Books(update(3, Some(15), 1)), 1);
        assert!(
            matches!(
                &items[0],
                FeedItem::Gap {
                    symbol: _,
                    from_seq: 0,
                    to_seq: 2
                }
            ),
            "rebase marker, got {:?}",
            items[0]
        );
        assert!(matches!(&items[1], FeedItem::Market(FeedEvent::Book(d)) if d.seq == 3));
        let (items, _) = s.handle_message(ParsedMessage::Books(update(5, Some(3), 1)), 2);
        assert_eq!(items.len(), 1, "post-reset chaining is normal");
        assert_eq!(s.counters().seq_gaps, 1);
        assert_eq!(s.counters().non_monotonic_seqid, 0);
    }

    #[test]
    fn fallback_rule_when_prevseqid_absent() {
        let mut s = Session::new(&cfg());
        let _ = s.handle_message(ParsedMessage::Books(snapshot(10, 1)), 0);
        // seqId > last+1 → gap marker + apply (task-prose rule).
        let (items, _) = s.handle_message(ParsedMessage::Books(update(14, None, 1)), 1);
        assert!(matches!(
            &items[0],
            FeedItem::Gap {
                symbol: _,
                from_seq: 11,
                to_seq: 13
            }
        ));
        assert!(matches!(&items[1], FeedItem::Market(FeedEvent::Book(d)) if d.seq == 14));
        // seqId <= last → stale drop.
        let (items, _) = s.handle_message(ParsedMessage::Books(update(14, None, 1)), 2);
        assert!(items.is_empty());
        assert_eq!(s.counters().non_monotonic_seqid, 1);
        // seqId == last+1 → plain apply.
        let (items, _) = s.handle_message(ParsedMessage::Books(update(15, None, 1)), 3);
        assert_eq!(items.len(), 1);
        assert_eq!(s.counters().seq_gaps, 1);
    }

    #[test]
    fn keepalive_counted_not_emitted() {
        let mut s = Session::new(&cfg());
        let _ = s.handle_message(ParsedMessage::Books(snapshot(10, 1)), 0);
        // Docs keepalive shape: asks:[] bids:[], seqId == prevSeqId == last.
        let mut ka = update(10, Some(10), 1);
        ka.levels.clear();
        let (items, _) = s.handle_message(ParsedMessage::Books(ka), 1);
        assert!(items.is_empty(), "keepalive carries no book event");
        assert_eq!(s.counters().book_keepalives, 1);
        assert_eq!(s.counters().book_updates, 1, "snapshot levels only");
    }

    #[test]
    fn burst_becomes_single_booklarge() {
        let mut s = Session::new(&cfg());
        let _ = s.handle_message(ParsedMessage::Books(snapshot(1, 2)), 0);
        let (items, _) = s.handle_message(ParsedMessage::Books(update(2, Some(1), 40)), 1);
        assert_eq!(items.len(), 1, "one WS message == one FeedEvent");
        assert!(matches!(
            &items[0],
            FeedItem::Market(FeedEvent::BookLarge(b))
                if b.snapshot == SnapshotKind::None && b.updates.len() == 40
        ));
    }

    #[test]
    fn trades_and_funding_pass_through_buffering() {
        let mut s = Session::new(&cfg());
        let t = crate::parse::TradeMsg {
            ts_ms: 1_796_600_000_000,
            trade_id: 123,
            price: Price::from_decimal("8476.9").unwrap(),
            qty: Qty::from_decimal("0.1").unwrap(),
            aggressor: dte_core::events::Aggressor::Buy,
        };
        let (items, _) = s.handle_message(ParsedMessage::Trades(vec![t]), 5);
        assert_eq!(items.len(), 1, "trades are sequence-free, pass through");
        let f = crate::parse::FundingMsg {
            ts_ms: 1_796_600_000_000,
            rate_e9: Some(100_000),
            funding_time_ms: None,
        };
        let (items, _) = s.handle_message(ParsedMessage::Funding(f), 6);
        assert_eq!(items.len(), 1);
    }

    #[test]
    fn checksum_mismatch_resubscribes_and_snapshot_resets_strikes() {
        let mut s = Session::new(&cfg());
        let _ = s.handle_message(ParsedMessage::Books(snapshot(10, 2)), 0);
        // Nonzero checksum that cannot match the book state.
        let mut bad = update(11, Some(10), 1);
        bad.checksum = Some(-12345);
        let (items, action) = s.handle_message(ParsedMessage::Books(bad), 1);
        assert_eq!(items.len(), 1, "the update itself still applies");
        assert_eq!(action, SessionAction::Resubscribe);
        let c = s.counters();
        assert_eq!(c.checksum_failures, 1);
        assert_eq!(c.checksums_seen, 1);
        assert_eq!(c.resubscribes, 1);
        // A fresh snapshot resets the strikes.
        let (_, action) = s.handle_message(ParsedMessage::Books(snapshot(20, 2)), 2);
        assert_eq!(action, SessionAction::None);
        assert_eq!(s.counters().resubscribes, 1);
    }

    #[test]
    fn checksum_failure_enters_buffering_with_empty_buffer() {
        // N1 review gate: on a checksum failure the session returns
        // Resubscribe but MUST also leave Live — during the re-snapshot
        // window stale deltas would otherwise keep hitting the broken book
        // (spurious Gaps / deltas applied to unverified state).
        // Buffering + empty delta buffer; the fresh snapshot restores Live
        // per the existing state machine.
        let mut s = Session::new(&cfg());
        let _ = s.handle_message(ParsedMessage::Books(snapshot(10, 2)), 0);
        assert_eq!(s.state(), AdapterState::Live);
        // Nonzero checksum that cannot match the merged book state.
        let mut bad = update(11, Some(10), 1);
        bad.checksum = Some(-12345);
        let (items, action) = s.handle_message(ParsedMessage::Books(bad), 1);
        assert_eq!(items.len(), 1, "the triggering update still applies");
        assert_eq!(action, SessionAction::Resubscribe);
        assert_eq!(s.state(), AdapterState::Buffering, "re-snapshot window");
        assert_eq!(s.buffer.len(), 0, "delta buffer cleared for the window");
        // Deltas arriving during the window are buffered, never applied to
        // the broken book (no events, no gap markers).
        let (window, _) = s.handle_message(ParsedMessage::Books(update(105, Some(104), 1)), 2);
        assert!(window.is_empty(), "window deltas buffer silently");
        assert_eq!(s.state(), AdapterState::Buffering);
        // Fresh snapshot: re-anchors, replays (the buffered window delta's
        // parent 104 predates the new anchor 120 → stale), back to Live.
        let (items2, action2) = s.handle_message(ParsedMessage::Books(snapshot(120, 2)), 3);
        assert_eq!(action2, SessionAction::None);
        assert!(matches!(
            &items2[0],
            FeedItem::Market(FeedEvent::BookLarge(b))
                if b.snapshot == SnapshotKind::Replace && b.seq == 120
        ));
        assert_eq!(items2.len(), 1, "window delta predates the new anchor");
        assert_eq!(s.state(), AdapterState::Live);
        assert_eq!(s.counters().stale_buffered_updates, 1);
    }

    #[test]
    fn resubscribe_strikes_escalate_to_teardown() {
        let mut cfg = cfg();
        cfg.max_resubscribe_strikes = 2;
        let mut s = Session::new(&cfg);
        let _ = s.handle_message(ParsedMessage::Books(snapshot(10, 2)), 0);
        for i in 0..2u64 {
            let mut bad = update(11 + i, Some((10 + i) as i64), 1);
            bad.checksum = Some(-12345);
            let action = s.handle_message(ParsedMessage::Books(bad), 1 + i as i64).1;
            if i == 0 {
                assert_eq!(action, SessionAction::Resubscribe);
            } else {
                assert_eq!(action, SessionAction::TearDown, "strikes exhausted");
            }
        }
    }

    #[test]
    fn checksum_zero_is_skipped_as_deprecated() {
        let mut s = Session::new(&cfg());
        let _ = s.handle_message(ParsedMessage::Books(snapshot(10, 2)), 0);
        let (_, action) = s.handle_message(ParsedMessage::Books(update(11, Some(10), 1)), 1);
        assert_eq!(action, SessionAction::None);
        let c = s.counters();
        assert_eq!(c.checksums_skipped_zero, 2);
        assert_eq!(c.checksums_seen, 0);
    }

    #[test]
    fn buffer_overflow_resubscribes_loudly() {
        let mut cfg = cfg();
        cfg.buffer_capacity = 2;
        cfg.max_resubscribe_strikes = 5;
        let mut s = Session::new(&cfg);
        let mut action = SessionAction::None;
        for i in 0..3u64 {
            action = s
                .handle_message(ParsedMessage::Books(update(i + 1, None, 1)), i as i64)
                .1;
        }
        assert_eq!(action, SessionAction::Resubscribe);
        assert_eq!(s.counters().sync_buffer_overflows, 1);
        assert_eq!(s.counters().resubscribes, 1);
        assert!(s.buffer.len() <= 2);
    }

    #[test]
    fn error_event_and_failed_subscribe_teardown() {
        let mut s = Session::new(&cfg());
        let (_, action) = s.handle_message(
            ParsedMessage::ErrorEvent {
                code: "60012".to_string(),
                msg: "Invalid request".to_string(),
            },
            0,
        );
        assert_eq!(action, SessionAction::TearDown);
        assert_eq!(s.counters().error_events, 1);
        let (_, action) = s.handle_message(ParsedMessage::SubscribeAck { ok: false }, 1);
        assert_eq!(action, SessionAction::TearDown);
        assert_eq!(s.counters().subscribe_failures, 1);
    }
}
