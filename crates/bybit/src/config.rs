//! Adapter configuration and endpoint resolution (`docs/bybit_adapter_design.md`).
//!
//! One [`BybitConfig`] drives one [`BybitFeed`](crate::BybitFeed), i.e. one
//! symbol over one WS connection (orderbook.50 + publicTrade + tickers).
//! Only depth 50 is supported in v1 — the Bybit v5 WS contract differs by
//! depth (50 → snapshot+delta at 20 ms cadence), and the sync engine relies
//! on the snapshot-first behaviour of that channel.

use std::path::PathBuf;
use std::time::Duration;

use dte_venue::SymbolId;

/// WS endpoint, v5 public linear perpetuals (`docs/venue.md` §8).
pub const WS_TESTNET: &str = "wss://stream-testnet.bybit.com/v5/public/linear";
/// WS endpoint, production.
pub const WS_PROD: &str = "wss://stream.bybit.com/v5/public/linear";
/// REST base, testnet (REST snapshot fallback + recovery).
pub const REST_TESTNET: &str = "https://api-testnet.bybit.com";
/// REST base, production.
pub const REST_PROD: &str = "https://api.bybit.com";

/// The only orderbook depth supported in v1 (`orderbook.50.{sym}`, 20 ms).
pub const SUPPORTED_DEPTH: usize = 50;

/// Configuration for one Bybit market-data feed.
///
/// Defaults mirror the design contract: ping every 20 s, 30 s silence
/// timeout, 1 s initial backoff doubling to a 60 s cap, 4096-event WS queue
/// (full queue = TCP backpressure to Bybit, never an internal drop) and an
/// 8192-event sync buffer for the Buffering→Syncing race window.
#[derive(Clone, Debug)]
pub struct BybitConfig {
    /// Our registry symbol id — carried by [`FeedItem::Gap`](dte_venue::FeedItem).
    pub symbol: SymbolId,
    /// Venue symbol string ("BTCUSDT").
    pub ws_symbol: String,
    /// `true` → testnet WS/REST endpoints, `false` → production.
    pub testnet: bool,
    /// Orderbook depth. Only [`SUPPORTED_DEPTH`] (50) is accepted in v1;
    /// anything else is a config error.
    pub depth: usize,
    /// `sync_channel` capacity between the reader thread and `poll()`.
    /// Full channel → the reader blocks → TCP backpressure (zero internal
    /// drops — see the crate README).
    pub ws_queue_capacity: usize,
    /// Bounded sync-buffer capacity for deltas arriving before the
    /// snapshot (Buffering state). Overflow is a data-quality event
    /// (`Counters::sync_buffer_overflows`) + sync-cycle restart, never a
    /// silent drop.
    pub buffer_capacity: usize,
    /// Application-level ping interval (`{"op":"ping"}`).
    pub ping_interval: Duration,
    /// No inbound frame for this long → `Disconnected{ConnectionLost}`.
    pub silence_timeout: Duration,
    /// First reconnect delay; doubled per attempt.
    pub backoff_initial: Duration,
    /// Reconnect delay cap (jitter may exceed it by up to 10 % — README).
    pub backoff_cap: Duration,
    /// A Live-state u-gap spanning more than this many missing deltas
    /// triggers the REST snapshot recovery path (README: gap policy).
    pub gap_resync_threshold: u64,
    /// When set, every raw WS text frame (and the raw REST snapshot body)
    /// is dumped here as numbered `.json` files — the B5 fuzz corpus
    /// (`crates/bybit/fuzz/corpus/`). Disabled by default.
    pub corpus_dir: Option<PathBuf>,
    /// Maximum corpus files per feed instance (env knob in the dump
    /// utility: `DTE_CORPUS_MAX`).
    pub corpus_max: usize,
    /// Test hook: override the WS URL (plain `ws://` local server for
    /// offline reader tests). `None` → endpoint derived from `testnet`.
    pub ws_url_override: Option<String>,
    /// Test hook: override the REST base URL (plain `http://` local server
    /// for offline resync tests — mirrors `ws_url_override`). `None` →
    /// endpoint derived from `testnet`.
    pub rest_base_override: Option<String>,
}

impl BybitConfig {
    /// Config with defaults for one symbol on testnet/production.
    pub fn new(symbol: SymbolId, ws_symbol: &str, testnet: bool) -> BybitConfig {
        BybitConfig {
            symbol,
            ws_symbol: ws_symbol.to_string(),
            testnet,
            depth: SUPPORTED_DEPTH,
            ws_queue_capacity: 4096,
            buffer_capacity: 8192,
            ping_interval: Duration::from_secs(20),
            silence_timeout: Duration::from_secs(30),
            backoff_initial: Duration::from_secs(1),
            backoff_cap: Duration::from_secs(60),
            gap_resync_threshold: 16,
            corpus_dir: None,
            corpus_max: 200,
            ws_url_override: None,
            rest_base_override: None,
        }
    }

    /// Resolved WS endpoint.
    pub fn ws_url(&self) -> String {
        match &self.ws_url_override {
            Some(url) => url.clone(),
            None => {
                if self.testnet {
                    WS_TESTNET.to_string()
                } else {
                    WS_PROD.to_string()
                }
            }
        }
    }

    /// Resolved REST base URL.
    pub fn rest_base(&self) -> &str {
        match &self.rest_base_override {
            Some(base) => base,
            None => {
                if self.testnet {
                    REST_TESTNET
                } else {
                    REST_PROD
                }
            }
        }
    }

    /// The three v1 subscription topics for `{"op":"subscribe","args":[..]}`.
    pub fn subscribe_args(&self) -> [String; 3] {
        let d = self.depth;
        [
            format!("orderbook.{d}.{}", self.ws_symbol),
            format!("publicTrade.{}", self.ws_symbol),
            format!("tickers.{}", self.ws_symbol),
        ]
    }

    /// The full subscribe op frame.
    pub fn subscribe_frame(&self) -> String {
        let [ob, pt, tk] = self.subscribe_args();
        format!("{{\"op\":\"subscribe\",\"args\":[\"{ob}\",\"{pt}\",\"{tk}\"]}}")
    }

    /// Validate before connecting; `Err` = programmer/config bug, loud.
    pub fn validate(&self) -> Result<(), crate::BybitError> {
        if self.ws_symbol.is_empty() {
            return Err(crate::BybitError::Config("ws_symbol must not be empty"));
        }
        if self.depth != SUPPORTED_DEPTH {
            return Err(crate::BybitError::Config(
                "only depth 50 (orderbook.50) is supported in v1",
            ));
        }
        if self.ws_queue_capacity == 0 {
            return Err(crate::BybitError::Config("ws_queue_capacity must be > 0"));
        }
        if self.buffer_capacity == 0 {
            return Err(crate::BybitError::Config("buffer_capacity must be > 0"));
        }
        if self.ping_interval.is_zero() || self.silence_timeout.is_zero() {
            return Err(crate::BybitError::Config(
                "ping/silence timeouts must be > 0",
            ));
        }
        if self.backoff_initial.is_zero() {
            return Err(crate::BybitError::Config("backoff_initial must be > 0"));
        }
        Ok(())
    }
}

impl Default for BybitConfig {
    fn default() -> Self {
        BybitConfig::new(SymbolId(0), "BTCUSDT", true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoints_and_args_resolve() {
        let t = BybitConfig::new(SymbolId(1), "BTCUSDT", true);
        assert_eq!(t.ws_url(), WS_TESTNET);
        assert_eq!(t.rest_base(), REST_TESTNET);
        let p = BybitConfig::new(SymbolId(1), "ETHUSDT", false);
        assert_eq!(p.ws_url(), WS_PROD);
        assert_eq!(p.rest_base(), REST_PROD);
        assert_eq!(
            t.subscribe_args(),
            [
                "orderbook.50.BTCUSDT".to_string(),
                "publicTrade.BTCUSDT".to_string(),
                "tickers.BTCUSDT".to_string()
            ]
        );
        assert_eq!(
            t.subscribe_frame(),
            "{\"op\":\"subscribe\",\"args\":[\"orderbook.50.BTCUSDT\",\"publicTrade.BTCUSDT\",\"tickers.BTCUSDT\"]}"
        );
    }

    #[test]
    fn validation_rejects_bad_configs() {
        let ok = BybitConfig::new(SymbolId(1), "BTCUSDT", true);
        assert!(ok.validate().is_ok());
        let mut c = ok.clone();
        c.depth = 200;
        assert!(c.validate().is_err());
        let mut c = ok.clone();
        c.ws_queue_capacity = 0;
        assert!(c.validate().is_err());
        let mut c = ok.clone();
        c.ws_symbol = String::new();
        assert!(c.validate().is_err());
    }
}
