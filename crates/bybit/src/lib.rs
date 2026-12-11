//! `dte-bybit` — Bybit v5 market-data adapter (PR №3a,
//! `docs/bybit_adapter_design.md`).
//!
//! One [`BybitFeed`] = one symbol over one WS connection
//! (`orderbook.50.{sym}` + `publicTrade.{sym}` + `tickers.{sym}`),
//! producing venue-agnostic [`FeedItem`]s through the [`VenueFeed`]
//! trait. Highlights:
//!
//! * **B1 mapping** — `u`→`seq`, `seq`→`cross_seq`, `cts`→`exchange_ms`,
//!   `ts`→`push_ms`, publicTrade `T`→`exchange_ms`, tickers
//!   `fundingRate`→`rate_e9` (exact 1e-9);
//! * **B2 sync** — WS snapshot (primary) / REST snapshot (recovery),
//!   bounded Buffering with loud restart, covered-range `Gap` markers,
//!   `u == 1` forced resync;
//! * **B3 stamps** — [`MonotonicNs`] captured immediately after the
//!   socket read, before JSON parsing (stamp-then-parse);
//! * **B4 liveness** — app-level ping/pong, silence timeout, reconnect
//!   with deterministic ±10 % jitter backoff;
//! * **Backpressure with liveness** — bounded `sync_channel`; a full
//!   queue makes the reader *skip reads* (kernel buffer → TCP window →
//!   Bybit throttles) while pings keep flowing: zero internal drops
//!   (see `README.md`, «Backpressure with liveness»).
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
pub mod snapshot;
pub mod state;

use std::error::Error;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{sync_channel, Receiver};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use dte_venue::{FeedItem, VenueFeed, VenueId};

pub use config::{BybitConfig, REST_PROD, REST_TESTNET, SUPPORTED_DEPTH, WS_PROD, WS_TESTNET};
pub use corpus::CorpusSink;
pub use counters::{Counters, Shared};
pub use parse::{OrderbookMsg, ParseError, ParsedMessage, TradeMsg};
pub use session::Session;
pub use snapshot::{RestSnapshot, SnapshotData, SnapshotError, SnapshotSource};
pub use state::{backoff_delay, AdapterState, SessionAction, SilenceWatch, WatchVerdict};

/// Why feed construction failed.
#[derive(Debug)]
pub enum BybitError {
    /// Config rejected by `BybitConfig::validate` — programmer bug.
    Config(&'static str),
    /// The corpus sink directory could not be created.
    Corpus(std::io::Error),
    /// The reader thread could not be spawned.
    Spawn(std::io::Error),
}

impl fmt::Display for BybitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BybitError::Config(m) => write!(f, "config error: {m}"),
            BybitError::Corpus(e) => write!(f, "corpus sink: {e}"),
            BybitError::Spawn(e) => write!(f, "reader spawn: {e}"),
        }
    }
}

impl Error for BybitError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            BybitError::Corpus(e) | BybitError::Spawn(e) => Some(e),
            BybitError::Config(_) => None,
        }
    }
}

/// Bybit v5 market-data feed for one symbol.
///
/// Construct with [`BybitFeed::connect`]; poll with [`VenueFeed::poll`]
/// (non-blocking; `None` strictly = queue drained). `Drop` requests a
/// reader shutdown and joins with a bounded wait (≤ 2 s — the reader
/// checks the flag every ≤ 250 ms tick; a reader parked inside a TCP
/// connect is detached, the OS kills it at process exit).
pub struct BybitFeed {
    rx: Receiver<FeedItem>,
    in_flight: Arc<AtomicUsize>,
    shared: counters::SharedCell,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
    venue: VenueId,
}

impl BybitFeed {
    /// Validate the config, spawn the reader thread, return the feed
    /// handle. The connection is asynchronous: the first `poll()`s may
    /// return `None` while the reader is still connecting.
    pub fn connect(cfg: BybitConfig) -> Result<BybitFeed, BybitError> {
        cfg.validate()?;
        let (tx, rx) = sync_channel::<FeedItem>(cfg.ws_queue_capacity);
        let corpus = match &cfg.corpus_dir {
            Some(dir) => match CorpusSink::new(dir.clone(), "bybit", cfg.corpus_max) {
                Ok(sink) => Some(Arc::new(sink)),
                Err(e) => return Err(BybitError::Corpus(e)),
            },
            None => None,
        };
        let snapshots: Arc<dyn SnapshotSource> =
            Arc::new(RestSnapshot::new(cfg.rest_base(), &cfg.ws_symbol));
        let shared: counters::SharedCell = Arc::new(std::sync::Mutex::new(Shared::default()));
        let shutdown = Arc::new(AtomicBool::new(false));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let job = reader::ReaderJob {
            cfg,
            tx,
            in_flight: Arc::clone(&in_flight),
            shared: Arc::clone(&shared),
            shutdown: Arc::clone(&shutdown),
            snapshots,
            corpus,
        };
        let handle = std::thread::Builder::new()
            .name("dte-bybit-reader".to_string())
            .spawn(move || reader::run(job))
            .map_err(BybitError::Spawn)?;
        Ok(BybitFeed {
            rx,
            in_flight,
            shared,
            shutdown,
            handle: Some(handle),
            venue: VenueId::BYBIT,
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

impl VenueFeed for BybitFeed {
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

impl Drop for BybitFeed {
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
        let cfg = BybitConfig::new(SymbolId(1), "BTCUSDT", true);
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.depth, SUPPORTED_DEPTH);
        assert_eq!(cfg.ws_queue_capacity, 4096);
        assert_eq!(cfg.buffer_capacity, 8192);
        assert_eq!(cfg.gap_resync_threshold, 16);
        let bad = BybitConfig {
            depth: 200,
            ..BybitConfig::new(SymbolId(1), "BTCUSDT", true)
        };
        assert!(matches!(bad.validate(), Err(BybitError::Config(_))));
    }
}
