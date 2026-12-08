//! Adapter configuration and endpoint resolution (OKX v5 public WS docs).
//!
//! One [`OkxConfig`] drives one [`OkxFeed`](crate::OkxFeed): one instrument
//! over one WS connection (`books` + `trades` + `funding-rate` channels).
//!
//! **Endpoint note — no testnet selector (documented):** OKX public market
//! data is served from the single production endpoint
//! `wss://ws.okx.com:8443/ws/v5/public`; there is no separate public-data
//! testnet. OKX's demo/simulated trading endpoints
//! (`wss://wspap.okx.com/...`, `x-simulated-trading` header on REST) are
//! account-scoped and irrelevant for public reads, so v1 has only
//! [`WS_PROD`]. Offline tests use `ws_url_override` against a local
//! plain-WS server.
//!
//! **Channel note — `books`, not `books500` (documented):** the current
//! OKX v5 docs define these depth channels: `books` (400 levels, initial
//! full snapshot + 100 ms incremental, `action`/`seqId`/`prevSeqId`/
//! `checksum`), `books-rpi`, `books5` (5-level pure snapshots), `bbo-tbt`,
//! `books-rpi-tbt`, and the VIP4-gated `books50-l2-tbt`/`books-l2-tbt`
//! (error 64003 for others). A `books500` channel does not exist; the
//! channel with the semantics described in the PR 3b task (explicit
//! snapshot/update action + per-instrument `seqId` + checksum field) is
//! **`books`** — the default [`OkxConfig::book_channel`]. The field is a
//! config knob so the adapter can move to a `*-l2-tbt` tier later without
//! code changes.

use std::path::PathBuf;
use std::time::Duration;

use dte_venue::SymbolId;

/// WS endpoint, OKX v5 public (production only — see module docs).
///
/// WIRE: OKX pushes an `event:"notice"` on connect (code 64010) retiring
/// the legacy `ws.okx.com:8443` port; the current docs' canonical
/// production public URL is `wss://ws.okx.com/ws/v5/public` (TLS port
/// 443), which is what we use.
pub const WS_PROD: &str = "wss://ws.okx.com/ws/v5/public";

/// The default order-book channel (`books`: snapshot + 100 ms updates).
pub const DEFAULT_BOOK_CHANNEL: &str = "books";

/// Trades channel.
pub const TRADES_CHANNEL: &str = "trades";

/// Funding-rate channel.
pub const FUNDING_CHANNEL: &str = "funding-rate";

/// Checksum coverage per the OKX docs: the first 25 bids and asks of the
/// merged local book.
pub const CHECKSUM_LEVELS: usize = 25;

/// Configuration for one OKX market-data feed.
///
/// Defaults mirror the bybit adapter contract (PR 3a): ping every 20 s,
/// 30 s silence timeout, 1 s initial backoff doubling to a 60 s cap,
/// 4096-event WS queue (full queue = TCP backpressure, never an internal
/// drop) and an 8192-event Buffering-phase buffer for updates racing the
/// server's explicit snapshot.
#[derive(Clone, Debug)]
pub struct OkxConfig {
    /// Our registry symbol id — carried by [`FeedItem::Gap`](dte_venue::FeedItem).
    pub symbol: SymbolId,
    /// Venue instrument id (`"BTCUSDT-SWAP"`).
    pub ws_inst_id: String,
    /// Order-book depth channel. Only snapshot+update channels make sense
    /// (`books` default; `books50-l2-tbt` when the account tier allows).
    pub book_channel: String,
    /// `sync_channel` capacity between the reader thread and `poll()`.
    /// Full channel → the reader skips reads → TCP backpressure to OKX
    /// (zero internal drops — see the crate README).
    pub ws_queue_capacity: usize,
    /// Bounded buffer for book updates arriving before the explicit
    /// snapshot (Buffering state). Overflow is a data-quality counter +
    /// loud re-subscribe, never a silent drop.
    pub buffer_capacity: usize,
    /// Application-level ping interval (`{"op":"ping"}` — OKX also sends
    /// its own WS-level Ping frames every 20 s, auto-answered).
    pub ping_interval: Duration,
    /// No inbound frame for this long → `Disconnected{ConnectionLost}`
    /// (OKX disconnects idle connections after ~30 s; we never idle).
    pub silence_timeout: Duration,
    /// First reconnect delay; doubled per attempt, deterministic ±10 %
    /// jitter.
    pub backoff_initial: Duration,
    /// Reconnect delay cap (jitter may exceed it by up to 10 %).
    pub backoff_cap: Duration,
    /// Checksum coverage (docs: top 25 bid/ask levels of the merged book).
    pub checksum_levels: usize,
    /// Safety valve: consecutive re-subscribes without a fresh snapshot
    /// tear the session down into a full reconnect (which definitely
    /// snapshots).
    pub max_resubscribe_strikes: u32,
    /// When set, every raw WS text frame is dumped here as numbered
    /// `.json` files — the fuzz corpus (`crates/okx/fuzz/corpus/`).
    /// Disabled by default.
    pub corpus_dir: Option<PathBuf>,
    /// Maximum corpus files per feed instance (env knob `DTE_CORPUS_MAX`).
    pub corpus_max: usize,
    /// Test hook: override the WS URL (plain `ws://` local server for
    /// offline reader tests). `None` → [`WS_PROD`].
    pub ws_url_override: Option<String>,
}

impl OkxConfig {
    /// Config with defaults for one instrument on the production public
    /// endpoint.
    pub fn new(symbol: SymbolId, ws_inst_id: &str) -> OkxConfig {
        OkxConfig {
            symbol,
            ws_inst_id: ws_inst_id.to_string(),
            book_channel: DEFAULT_BOOK_CHANNEL.to_string(),
            ws_queue_capacity: 4096,
            buffer_capacity: 8192,
            ping_interval: Duration::from_secs(20),
            silence_timeout: Duration::from_secs(30),
            backoff_initial: Duration::from_secs(1),
            backoff_cap: Duration::from_secs(60),
            checksum_levels: CHECKSUM_LEVELS,
            max_resubscribe_strikes: 3,
            corpus_dir: None,
            corpus_max: 200,
            ws_url_override: None,
        }
    }

    /// Resolved WS endpoint.
    pub fn ws_url(&self) -> String {
        match &self.ws_url_override {
            Some(url) => url.clone(),
            None => WS_PROD.to_string(),
        }
    }

    /// One subscription arg object: `{"channel":..,"instId":..}`.
    fn arg(channel: &str, inst_id: &str) -> String {
        format!("{{\"channel\":\"{channel}\",\"instId\":\"{inst_id}\"}}")
    }

    /// The three v1 subscription channels for
    /// `{"op":"subscribe","args":[..]}` (OKX args are **objects**, unlike
    /// Bybit's bare topic strings).
    pub fn subscribe_args(&self) -> [String; 3] {
        [
            Self::arg(&self.book_channel, &self.ws_inst_id),
            Self::arg(TRADES_CHANNEL, &self.ws_inst_id),
            Self::arg(FUNDING_CHANNEL, &self.ws_inst_id),
        ]
    }

    /// The full subscribe op frame.
    pub fn subscribe_frame(&self) -> String {
        let [b, t, f] = self.subscribe_args();
        format!("{{\"op\":\"subscribe\",\"args\":[{b},{t},{f}]}}")
    }

    /// Validate before connecting; `Err` = programmer/config bug, loud.
    pub fn validate(&self) -> Result<(), crate::OkxError> {
        if self.ws_inst_id.is_empty() {
            return Err(crate::OkxError::Config("ws_inst_id must not be empty"));
        }
        if self.book_channel.is_empty() {
            return Err(crate::OkxError::Config("book_channel must not be empty"));
        }
        if self.ws_queue_capacity == 0 {
            return Err(crate::OkxError::Config("ws_queue_capacity must be > 0"));
        }
        if self.buffer_capacity == 0 {
            return Err(crate::OkxError::Config("buffer_capacity must be > 0"));
        }
        if self.ping_interval.is_zero() || self.silence_timeout.is_zero() {
            return Err(crate::OkxError::Config("ping/silence timeouts must be > 0"));
        }
        if self.backoff_initial.is_zero() {
            return Err(crate::OkxError::Config("backoff_initial must be > 0"));
        }
        if self.checksum_levels == 0 {
            return Err(crate::OkxError::Config("checksum_levels must be > 0"));
        }
        if self.max_resubscribe_strikes == 0 {
            return Err(crate::OkxError::Config(
                "max_resubscribe_strikes must be > 0",
            ));
        }
        Ok(())
    }
}

impl Default for OkxConfig {
    fn default() -> Self {
        OkxConfig::new(SymbolId(0), "BTCUSDT-SWAP")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoints_and_args_resolve() {
        let c = OkxConfig::new(SymbolId(1), "BTCUSDT-SWAP");
        assert_eq!(c.ws_url(), WS_PROD);
        assert_eq!(c.book_channel, "books");
        assert_eq!(
            c.subscribe_args(),
            [
                "{\"channel\":\"books\",\"instId\":\"BTCUSDT-SWAP\"}".to_string(),
                "{\"channel\":\"trades\",\"instId\":\"BTCUSDT-SWAP\"}".to_string(),
                "{\"channel\":\"funding-rate\",\"instId\":\"BTCUSDT-SWAP\"}".to_string(),
            ]
        );
        assert_eq!(
            c.subscribe_frame(),
            "{\"op\":\"subscribe\",\"args\":[{\"channel\":\"books\",\"instId\":\"BTCUSDT-SWAP\"},{\"channel\":\"trades\",\"instId\":\"BTCUSDT-SWAP\"},{\"channel\":\"funding-rate\",\"instId\":\"BTCUSDT-SWAP\"}]}"
        );
        let o = OkxConfig {
            ws_url_override: Some("ws://127.0.0.1:1".to_string()),
            ..OkxConfig::default()
        };
        assert_eq!(o.ws_url(), "ws://127.0.0.1:1");
    }

    #[test]
    fn validation_rejects_bad_configs() {
        let ok = OkxConfig::new(SymbolId(1), "BTCUSDT-SWAP");
        assert!(ok.validate().is_ok());
        let mut c = ok.clone();
        c.ws_inst_id = String::new();
        assert!(c.validate().is_err());
        let mut c = ok.clone();
        c.ws_queue_capacity = 0;
        assert!(c.validate().is_err());
        let mut c = ok.clone();
        c.buffer_capacity = 0;
        assert!(c.validate().is_err());
        let mut c = ok.clone();
        c.silence_timeout = Duration::ZERO;
        assert!(c.validate().is_err());
        let mut c = ok.clone();
        c.checksum_levels = 0;
        assert!(c.validate().is_err());
    }
}
