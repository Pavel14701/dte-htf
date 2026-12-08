//! Snapshot sources: WS-first-message (primary) + REST fallback (recovery),
//! and the B5 corpus sink.
//!
//! Architecture note (documented deviation from the B2 prose): for
//! `orderbook.50` the **first WS message after subscribe is a
//! `type:"snapshot"`** push — that frame is the PRIMARY sync path and is
//! handled inline by the session (see `session::Session::on_snapshot`).
//! The REST snapshot (`GET /v5/market/orderbook?category=linear&symbol=X&limit=200`)
//! is the FALLBACK/recovery path, fetched when a Live-state u-gap exceeds
//! `gap_resync_threshold`. Both paths produce the same
//! `FeedEvent::BookLarge` with `SnapshotKind::Replace`.
//!
//! [`SnapshotSource`] exists so the recovery path is testable offline:
//! tests inject a mock source; production uses [`RestSnapshot`] (ureq,
//! native-tls).

use std::time::Duration;

use serde_json::Value;

use dte_core::book::Side;
use dte_core::events::BookUpdate;
use dte_core::fixed::{Price, Qty};

use crate::parse::{ParseError, QTY_DIGITS};

/// Fully-decoded snapshot payload (WS or REST — same shape downstream).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotData {
    /// Snapshot `u` — the seq the book is authoritative through.
    pub u: u64,
    /// Cross sequence.
    pub seq: u64,
    /// `ts` — publication time, ms.
    pub push_ms: i64,
    /// `cts` — matching-engine time, ms (REST shapes without `cts` fall
    /// back to `ts`).
    pub exchange_ms: i64,
    /// All levels (bids then asks), wire order.
    pub updates: Vec<BookUpdate>,
}

/// Why a REST fetch was refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SnapshotError {
    /// HTTP/transport failure (message is diagnostic only).
    Transport(String),
    /// Venue throttled us (429 / `retCode 10006`): the runtime must slow
    /// down — maps to `FeedItem::Throttled` semantics.
    Throttled {
        /// Venue/backoff-suggested delay in ms.
        retry_after_ms: u32,
    },
    /// Venue answered with a non-zero `retCode`.
    Venue {
        /// Bybit `retCode`.
        ret_code: i64,
        /// Bybit `retMsg`.
        ret_msg: String,
    },
    /// Body failed exact decoding.
    Parse(ParseError),
}

impl core::fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            SnapshotError::Transport(m) => write!(f, "transport: {m}"),
            SnapshotError::Throttled { retry_after_ms } => {
                write!(f, "throttled, retry after {retry_after_ms} ms")
            }
            SnapshotError::Venue { ret_code, ret_msg } => {
                write!(f, "venue error {ret_code}: {ret_msg}")
            }
            SnapshotError::Parse(e) => write!(f, "snapshot decode: {e}"),
        }
    }
}

impl From<ParseError> for SnapshotError {
    fn from(e: ParseError) -> SnapshotError {
        SnapshotError::Parse(e)
    }
}

/// Snapshot fetch seam — production impl: [`RestSnapshot`]; tests: mocks.
pub trait SnapshotSource: Send + Sync {
    /// Fetch a fresh full-book snapshot.
    fn fetch(&self) -> Result<SnapshotData, SnapshotError>;
}

/// REST snapshot source (`GET /v5/market/orderbook`, category linear,
/// limit 200 — deep enough to cover the tracked L50 window with margin).
pub struct RestSnapshot {
    url: String,
}

impl RestSnapshot {
    /// Build from a resolved base URL + symbol.
    pub fn new(rest_base: &str, ws_symbol: &str) -> RestSnapshot {
        RestSnapshot {
            url: format!(
                "{rest_base}/v5/market/orderbook?category=linear&symbol={ws_symbol}&limit=200"
            ),
        }
    }

    /// Fetch the raw response body (used by the corpus dump and by
    /// [`fetch`](Self::fetch)).
    pub fn fetch_raw(&self) -> Result<String, SnapshotError> {
        let resp = ureq::get(&self.url)
            .timeout(Duration::from_secs(5))
            .call()
            .map_err(|e| match e {
                ureq::Error::Status(code, resp) => {
                    if code == 429 || code == 418 {
                        let retry = resp
                            .header("retry-after")
                            .and_then(|v| v.parse::<u64>().ok())
                            .unwrap_or(1000)
                            .min(u32::MAX as u64) as u32;
                        SnapshotError::Throttled {
                            retry_after_ms: retry,
                        }
                    } else {
                        SnapshotError::Transport(format!("HTTP {code}"))
                    }
                }
                other => SnapshotError::Transport(other.to_string()),
            })?;
        resp.into_string()
            .map_err(|e| SnapshotError::Transport(e.to_string()))
    }

    /// Fetch + decode. `retCode != 0` and throttling surface as errors.
    pub fn parse_body(&self, body: &str) -> Result<SnapshotData, SnapshotError> {
        let v: Value = serde_json::from_str(body).map_err(|_| ParseError::NotJson)?;
        let obj = v.as_object().ok_or(ParseError::BadField("root"))?;
        let ret_code = obj
            .get("retCode")
            .and_then(Value::as_i64)
            .ok_or(ParseError::BadField("retCode"))?;
        if ret_code == 10006 {
            return Err(SnapshotError::Throttled {
                retry_after_ms: 1000,
            });
        }
        if ret_code != 0 {
            return Err(SnapshotError::Venue {
                ret_code,
                ret_msg: obj
                    .get("retMsg")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
            });
        }
        let result = obj
            .get("result")
            .and_then(Value::as_object)
            .ok_or(ParseError::BadField("result"))?;
        let u = result
            .get("u")
            .and_then(Value::as_u64)
            .ok_or(ParseError::BadField("u"))?;
        let seq = result
            .get("seq")
            .and_then(Value::as_u64)
            .ok_or(ParseError::BadField("seq"))?;
        let ts = result
            .get("ts")
            .and_then(Value::as_i64)
            .ok_or(ParseError::BadField("ts"))?;
        let cts = result.get("cts").and_then(Value::as_i64).unwrap_or(ts);
        let mut updates = Vec::new();
        parse_levels(result.get("b"), Side::Bid, &mut updates)?;
        parse_levels(result.get("a"), Side::Ask, &mut updates)?;
        Ok(SnapshotData {
            u,
            seq,
            push_ms: ts,
            exchange_ms: cts,
            updates,
        })
    }
}

impl SnapshotSource for RestSnapshot {
    fn fetch(&self) -> Result<SnapshotData, SnapshotError> {
        let body = self.fetch_raw()?;
        self.parse_body(&body)
    }
}

/// REST level arrays are the same `[price, size]` string pairs.
fn parse_levels(
    arr: Option<&Value>,
    side: Side,
    out: &mut Vec<BookUpdate>,
) -> Result<(), SnapshotError> {
    let Some(arr) = arr.and_then(Value::as_array) else {
        return Ok(());
    };
    for lvl in arr {
        let pair = lvl.as_array().ok_or(ParseError::BadField("level"))?;
        if pair.len() != 2 {
            return Err(SnapshotError::Parse(ParseError::BadField("level")));
        }
        let price_s = pair[0].as_str().ok_or(ParseError::BadField("price"))?;
        let size_s = pair[1].as_str().ok_or(ParseError::BadField("size"))?;
        let price = Price::from_decimal(price_s).map_err(ParseError::Fixed)?;
        let qty = Qty::from_decimal(size_s).map_err(ParseError::Fixed)?;
        out.push(BookUpdate {
            side,
            price,
            // Absolute sizes; "0" → Set(Qty::ZERO) delete — same as WS.
            kind: dte_core::events::UpdateKind::Set(qty),
        });
    }
    Ok(())
}

const _: () = assert!(QTY_DIGITS == 6, "qty scale is part of the mapping contract");

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rest_body_parses_exact() {
        let body = r#"{"retCode":0,"retMsg":"OK","result":{"s":"BTCUSDT","b":[["47468.30","0.022"],["47468.20","0.016"]],"a":[["47468.40","0.004"]],"ts":1796683197362,"u":621119,"seq":9699591425,"cts":1796683197166},"retExtInfo":{},"time":1796683197630}"#;
        let rs = RestSnapshot::new("https://api-testnet.bybit.com", "BTCUSDT");
        let snap = rs.parse_body(body).expect("parses");
        assert_eq!(snap.u, 621_119);
        assert_eq!(snap.seq, 9_699_591_425);
        assert_eq!(snap.push_ms, 1_796_683_197_362);
        assert_eq!(snap.exchange_ms, 1_796_683_197_166);
        assert_eq!(snap.updates.len(), 3);
        assert_eq!(snap.updates[0].price.raw(), 474_683_000);
        assert_eq!(
            snap.updates[0].kind,
            dte_core::events::UpdateKind::Set(Qty::from_raw(22_000).unwrap())
        );
    }

    #[test]
    fn rest_errors_surface() {
        let rs = RestSnapshot::new("https://api-testnet.bybit.com", "BTCUSDT");
        let throttled = rs
            .parse_body(r#"{"retCode":10006,"retMsg":"too frequent","result":{}}"#)
            .unwrap_err();
        assert!(matches!(throttled, SnapshotError::Throttled { .. }));
        let venue = rs
            .parse_body(r#"{"retCode":10001,"retMsg":"params error","result":{}}"#)
            .unwrap_err();
        assert_eq!(
            venue,
            SnapshotError::Venue {
                ret_code: 10001,
                ret_msg: "params error".to_string()
            }
        );
        assert!(rs.parse_body("not json").is_err());
    }
}
