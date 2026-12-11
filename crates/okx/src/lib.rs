//! `dte-okx` — OKX v5 market-data adapter (PR 3b: the SECOND venue for the
//! cross-venue reference price).
//!
//! One [`OkxFeed`] = one instrument over one WS connection
//! (`wss://ws.okx.com/ws/v5/public (port 443 — 8443 retired, live notice 64010)`, channels `books` + `trades` +
//! `funding-rate`), producing venue-agnostic [`FeedItem`]s through the
//! [`VenueFeed`] trait. This crate is the multi-venue proof: it MIRRORS
//! the bybit adapter (PR 3a, `docs/bybit_adapter_design.md`) — same state
//! machine, same [`MonotonicNs`] stamp-then-parse discipline, same
//! backpressure-with-liveness reader, same corpus + zero-panic parsing —
//! with **zero changes** to `dte-core`/`recfmt`/`replay`. Highlights:
//!
//! * **Explicit snapshot** — OKX states `action:"snapshot"|"update"` on
//!   every books push (no REST race): Buffering is brief but the bounded
//!   buffer + state machine are kept for the connect-race window;
//! * **`seqId` mapping** — per-instrument monotonic sequence → our `seq`;
//!   OKX has NO cross-stream sequence → `cross_seq = 0` (documented);
//!   continuity = `prevSeqId` chaining per the docs (jumps are normal);
//! * **Price-first levels** — `[px, sz, liqOrders, numOrders]` (the task
//!   prose claimed sz-first; the current docs + every live push say
//!   price-first — the known-answer tests pin exact raw values);
//! * **Checksum policy** — documented CRC32 top-25 recipe implemented and
//!   wired to a session-local merged book; the current wire deprecates
//!   the field to a fixed `0` (verification skipped + counted); a real
//!   mismatch → counter + re-subscribe (docs recipe), never silent;
//! * **B3 stamps** — [`MonotonicNs`] captured immediately after the
//!   socket read, before JSON parsing (stamp-then-parse);
//! * **B4 liveness** — app-level `{"op":"ping"}`/`event:"pong"`, 30 s
//!   silence timeout, reconnect with deterministic ±10 % jitter backoff;
//! * **Backpressure with liveness** — bounded `sync_channel`; a full
//!   queue makes the reader *skip reads* (kernel buffer → TCP window →
//!   OKX throttles) while pings keep flowing: zero internal drops.
//!
//! Contract reference: `crates/venue/src/feed.rs` (`poll()` returning
//! `None` strictly means "queue drained"; control plane rides
//! [`FeedItem`] variants, never `None`).

#![warn(missing_docs)]

pub mod config;
pub mod corpus;
pub mod counters;
pub mod parse;
pub mod reader;
pub mod session;
pub mod state;

use std::error::Error;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{sync_channel, Receiver};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use dte_venue::{FeedItem, VenueFeed, VenueId};

pub use config::{OkxConfig, DEFAULT_BOOK_CHANNEL, FUNDING_CHANNEL, TRADES_CHANNEL, WS_PROD};
pub use corpus::CorpusSink;
pub use counters::{Counters, Shared};
pub use parse::{BooksLevel, BooksMsg, FundingMsg, ParseError, ParsedMessage, TradeMsg};
pub use session::Session;
pub use state::{backoff_delay, AdapterState, SessionAction, SilenceWatch, WatchVerdict};

/// Why feed construction failed.
#[derive(Debug)]
pub enum OkxError {
    /// Config rejected by `OkxConfig::validate` — programmer bug.
    Config(&'static str),
    /// The corpus sink directory could not be created.
    Corpus(std::io::Error),
    /// The reader thread could not be spawned.
    Spawn(std::io::Error),
}

impl fmt::Display for OkxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OkxError::Config(m) => write!(f, "config error: {m}"),
            OkxError::Corpus(e) => write!(f, "corpus sink: {e}"),
            OkxError::Spawn(e) => write!(f, "reader spawn: {e}"),
        }
    }
}

impl Error for OkxError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            OkxError::Corpus(e) | OkxError::Spawn(e) => Some(e),
            OkxError::Config(_) => None,
        }
    }
}

/// OKX v5 market-data feed for one instrument.
///
/// Construct with [`OkxFeed::connect`]; poll with [`VenueFeed::poll`]
/// (non-blocking; `None` strictly = queue drained). `Drop` requests a
/// reader shutdown and joins with a bounded wait (≤ 2 s — the reader
/// checks the flag every ≤ 250 ms tick; a reader parked inside a TCP
/// connect is detached, the OS kills it at process exit).
pub struct OkxFeed {
    rx: Receiver<FeedItem>,
    in_flight: Arc<AtomicUsize>,
    shared: counters::SharedCell,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
    venue: VenueId,
}

impl OkxFeed {
    /// Validate the config, spawn the reader thread, return the feed
    /// handle. The connection is asynchronous: the first `poll()`s may
    /// return `None` while the reader is still connecting.
    pub fn connect(cfg: OkxConfig) -> Result<OkxFeed, OkxError> {
        cfg.validate()?;
        let (tx, rx) = sync_channel::<FeedItem>(cfg.ws_queue_capacity);
        let corpus = match &cfg.corpus_dir {
            Some(dir) => match CorpusSink::new(dir.clone(), "okx", cfg.corpus_max) {
                Ok(sink) => Some(Arc::new(sink)),
                Err(e) => return Err(OkxError::Corpus(e)),
            },
            None => None,
        };
        let shared: counters::SharedCell = Arc::new(std::sync::Mutex::new(Shared::default()));
        let shutdown = Arc::new(AtomicBool::new(false));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let job = reader::ReaderJob {
            cfg,
            tx,
            in_flight: Arc::clone(&in_flight),
            shared: Arc::clone(&shared),
            shutdown: Arc::clone(&shutdown),
            corpus,
        };
        let handle = std::thread::Builder::new()
            .name("dte-okx-reader".to_string())
            .spawn(move || reader::run(job))
            .map_err(OkxError::Spawn)?;
        Ok(OkxFeed {
            rx,
            in_flight,
            shared,
            shutdown,
            handle: Some(handle),
            venue: VenueId::REFERENCE,
        })
    }

    /// Current adapter lifecycle state (`Disconnected → Connecting →
    /// Buffering → Syncing → Live`), mirrored by the reader thread.
    pub fn state(&self) -> AdapterState {
        counters::read_shared(&self.shared).0
    }

    /// Snapshot of the data-quality counters.
    pub fn counters(&self) -> Counters {
        counters::read_shared(&self.shared).1
    }

    /// Test/observability hook: items currently in flight in the channel.
    #[doc(hidden)]
    pub fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Relaxed)
    }
}

impl VenueFeed for OkxFeed {
    fn venue(&self) -> VenueId {
        self.venue
    }

    /// Non-blocking poll. `None` strictly means "queue drained" —
    /// disconnects/gaps/throttle are [`FeedItem`] variants, never `None`.
    fn poll(&mut self) -> Option<FeedItem> {
        match self.rx.try_recv() {
            Ok(item) => {
                self.in_flight.fetch_sub(1, Ordering::Relaxed);
                Some(item)
            }
            // Drained (Empty) or reader gone (Disconnected after it put
            // its last items in) — both are the "queue drained" contract.
            Err(_) => None,
        }
    }
}

impl Drop for OkxFeed {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        // Dropping `self.rx` (right after this body) unblocks a reader
        // parked in the blocking send; the reader also re-checks the flag
        // every ≤ READ_POLL_TICK. Bounded join, then detach.
        if let Some(h) = self.handle.take() {
            let deadline = Instant::now() + reader::SHUTDOWN_JOIN_WAIT;
            while !h.is_finished() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(5));
            }
            drop(h); // detach if still connecting (bounded shutdown contract)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dte_venue::SymbolId;

    #[test]
    fn config_defaults_and_validation_surface() {
        let cfg = OkxConfig::new(SymbolId(1), "BTCUSDT-SWAP");
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.book_channel, DEFAULT_BOOK_CHANNEL);
        assert_eq!(cfg.ws_queue_capacity, 4096);
        assert_eq!(cfg.buffer_capacity, 8192);
        assert_eq!(cfg.ping_interval, Duration::from_secs(20));
        assert_eq!(cfg.silence_timeout, Duration::from_secs(30));
        assert_eq!(cfg.backoff_initial, Duration::from_secs(1));
        assert_eq!(cfg.backoff_cap, Duration::from_secs(60));
        assert_eq!(cfg.checksum_levels, 25);
        let bad = OkxConfig {
            ws_queue_capacity: 0,
            ..OkxConfig::new(SymbolId(1), "BTCUSDT-SWAP")
        };
        assert!(matches!(bad.validate(), Err(OkxError::Config(_))));
    }
}
