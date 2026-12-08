//! Wire decoding: raw Bybit v5 WS/REST JSON → typed messages (B1/B5).
//!
//! [`parse_frame`] is a **total function**: any input produces either a
//! fully-validated [`ParsedMessage`] or a [`ParseError`] — never a panic,
//! never a partially-valid message (one bad level invalidates the whole
//! orderbook message: a half-applied delta would corrupt the book; the
//! resulting u-gap is recovered by the gap policy, loudly).
//!
//! Mapping (B1, `docs/venue.md` §8):
//! * orderbook `u` → `seq`, orderbook `seq` → `cross_seq`, `ts` →
//!   `push_ms`, `cts` → `exchange_ms`;
//! * publicTrade: entry `T` → `exchange_ms`, message `ts` → `push_ms`,
//!   `i` (string) → `trade_id`, `S` "Buy"/"Sell" → aggressor;
//! * tickers: `fundingRate` decimal string → exact `i64` at 1e-9 scale
//!   (same integer technique as `dte_core::fixed::parse_fixed` —
//!   "0.00007357" → 73_570; more than 9 fractional digits is an error,
//!   not a truncation);
//! * levels `[price, size]` strings → [`BookUpdate`] with
//!   [`UpdateKind::Set`] (Bybit L2 = absolute sizes; size "0" →
//!   `Set(Qty::ZERO)` = delete level).
//!
//! Decimal strings are parsed by `Price`/`Qty::from_decimal` (exact, no
//! floats, excess precision = error). JSON **numbers** are never accepted
//! for prices/sizes — converting an f64 would silently break replay
//! determinism; Bybit sends them as strings, a number is schema drift and
//! surfaces as [`ParseError::BadField`].

use serde_json::Value;

use dte_core::book::Side;
use dte_core::events::{Aggressor, BookUpdate, UpdateKind};
use dte_core::fixed::{parse_fixed, Price, Qty, QTY_FRAC_DIGITS};

/// Funding rate scale: `rate_e9 = decimal × 1e9` (1e-9 fixed units).
pub const FUNDING_FRAC_DIGITS: u32 = 9;

/// One decoded orderbook snapshot/delta message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderbookMsg {
    /// `type == "snapshot"` (the channel's first message; also Bybit's
    /// forced resync push). `false` → `"delta"`.
    pub is_snapshot: bool,
    /// `u` — update id, our `seq`. **Wire reality (testnet corpus, B5):**
    /// on WS orderbook frames `u` rides inside `data` (docs prose puts it
    /// top level — both accepted). `None` occurs only on some snapshot
    /// shapes → the session anchors the sequence on the first delta.
    /// A delta without `u` is unorderable → the whole message is refused
    /// (counted, dropped).
    pub u: Option<u64>,
    /// `seq` — cross sequence, our `cross_seq` (same placement as `u`;
    /// `None` → `cross_seq = 0`, the documented "absent" value).
    pub seq: Option<u64>,
    /// `ts` — feed-generation time, ms.
    pub ts_ms: i64,
    /// `cts` — matching-engine time, ms (absent on some snapshot shapes →
    /// fall back to `ts_ms`).
    pub cts_ms: Option<i64>,
    /// All `b` + `a` levels, in wire order (bids first, then asks).
    pub updates: Vec<BookUpdate>,
}

/// One decoded publicTrade entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TradeMsg {
    /// Message-level `ts` — feed-publication time, ms (`push_ms`).
    pub push_ms: i64,
    /// Entry `T` — trade time, ms (becomes `exchange_ms`).
    pub exchange_ms: i64,
    /// Entry `i` — venue trade id (dedup key), parsed to u64.
    pub trade_id: u64,
    /// Execution price.
    pub price: Price,
    /// Executed size.
    pub qty: Qty,
    /// `S` — aggressor side ("Buy"/"Sell").
    pub aggressor: Option<Aggressor>,
}

/// Why a frame was refused — every failure class is named (B5 fuzz
/// contract: bytes in, `ParsedMessage`/`ParseError` out, never a panic).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParseError {
    /// Body is not valid JSON.
    NotJson,
    /// Expected an object/array field that is missing.
    MissingField(&'static str),
    /// Field present with the wrong type/format.
    BadField(&'static str),
    /// Topic prefix outside the three subscribed streams.
    UnknownTopic(String),
    /// orderbook `type` is neither "snapshot" nor "delta".
    BadType(String),
    /// Decimal field failed exact fixed-point parsing (excess precision,
    /// non-digit, overflow).
    Fixed(dte_core::FixedError),
}

impl core::fmt::Display for ParseError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            ParseError::NotJson => write!(f, "not valid JSON"),
            ParseError::MissingField(fld) => write!(f, "missing field `{fld}`"),
            ParseError::BadField(fld) => write!(f, "bad field `{fld}`"),
            ParseError::UnknownTopic(t) => write!(f, "unknown topic `{t}`"),
            ParseError::BadType(t) => write!(f, "bad message type `{t}`"),
            ParseError::Fixed(e) => write!(f, "decimal field: {e}"),
        }
    }
}

/// One decoded tickers message (snapshot or delta shape — both carry a
/// data object or array with a field subset; handled defensively).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TickersMsg {
    /// Message `ts` — publication time, ms.
    pub ts_ms: i64,
    /// `markPrice`/`indexPrice`, both present and parseable (raw 1e-4
    /// units). `None` when either is missing — a half push is not
    /// representable and is counted, never fabricated.
    pub ref_price: Option<(i64, i64)>,
    /// `fundingRate`, exact 1e-9 units. `None` when the field is absent
    /// (Bybit sends it rarely — around funding events/changes).
    pub funding_e9: Option<i64>,
}

/// One decoded wire frame (or control message).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParsedMessage {
    /// Orderbook snapshot or delta.
    Orderbook(OrderbookMsg),
    /// publicTrade message — all entries, wire order.
    Trades(Vec<TradeMsg>),
    /// Tickers message (prices and/or funding — see [`TickersMsg`]).
    Tickers(TickersMsg),
    /// `{"op":"pong"}` — answers our application ping.
    OpPong,
    /// `{"op":"ping"}` — Bybit-initiated application ping.
    OpPing,
    /// `{"op":"subscribe", "success": bool, ...}`.
    SubscribeAck {
        /// `success` field of the ack (`false` = venue refused — reader
        /// tears the session down).
        success: bool,
    },
}

/// Decode one raw WS text frame. Total: `Ok`/`Err`, never panics (B5).
pub fn parse_frame(text: &str) -> Result<ParsedMessage, ParseError> {
    let v: Value = serde_json::from_str(text).map_err(|_| ParseError::NotJson)?;
    let obj = v.as_object().ok_or(ParseError::BadField("root"))?;

    // Op-level control frames (subscribe ack / pong / ping).
    if let Some(op) = obj.get("op").and_then(Value::as_str) {
        return match op {
            "pong" => Ok(ParsedMessage::OpPong),
            "ping" => Ok(ParsedMessage::OpPing),
            "subscribe" | "auth" => {
                let success = obj
                    .get("success")
                    .and_then(Value::as_bool)
                    .ok_or(ParseError::BadField("success"))?;
                Ok(ParsedMessage::SubscribeAck { success })
            }
            _ => Err(ParseError::BadField("op")),
        };
    }

    let topic = obj
        .get("topic")
        .and_then(Value::as_str)
        .ok_or(ParseError::MissingField("topic"))?;
    if topic.starts_with("orderbook.") {
        parse_orderbook(obj)
    } else if topic.starts_with("publicTrade.") {
        parse_trades(obj)
    } else if topic.starts_with("tickers.") {
        parse_tickers(obj)
    } else {
        Err(ParseError::UnknownTopic(topic.to_string()))
    }
}

/// Decode an orderbook snapshot/delta. Wire reality (B5 corpus): `u`/`seq`
/// ride inside `data` on the WS linear channel (docs prose shows them top
/// level — both placements accepted); `cts` is top level when present;
/// snapshots may omit `u`/`seq` entirely.
fn parse_orderbook(obj: &serde_json::Map<String, Value>) -> Result<ParsedMessage, ParseError> {
    let type_str = obj
        .get("type")
        .and_then(Value::as_str)
        .ok_or(ParseError::MissingField("type"))?;
    let is_snapshot = match type_str {
        "snapshot" => true,
        "delta" => false,
        other => return Err(ParseError::BadType(other.to_string())),
    };
    let ts_ms = i64_field(obj, "ts")?;
    let cts_ms = match obj.get("cts") {
        Some(v) => Some(as_i64(v).ok_or(ParseError::BadField("cts"))?),
        None => None,
    };
    let data = obj
        .get("data")
        .and_then(Value::as_object)
        .ok_or(ParseError::MissingField("data"))?;
    let mut updates = Vec::new();
    // Wire order preserved: bids then asks; deltas may carry empty arrays.
    parse_side(data.get("b"), Side::Bid, &mut updates)?;
    parse_side(data.get("a"), Side::Ask, &mut updates)?;
    // u/seq: top level (docs shape) or inside data (wire shape). Snapshots
    // may omit them (None); deltas require `u` to be orderable.
    let u_field = obj.get("u").or_else(|| data.get("u"));
    let seq_field = obj.get("seq").or_else(|| data.get("seq"));
    let u = match u_field {
        Some(v) => Some(as_u64(v).ok_or(ParseError::BadField("u"))?),
        None if is_snapshot => None,
        None => return Err(ParseError::MissingField("u")),
    };
    let seq = match seq_field {
        Some(v) => Some(as_u64(v).ok_or(ParseError::BadField("seq"))?),
        None => None, // cross sequence is auxiliary; a delta without it is orderable
    };
    Ok(ParsedMessage::Orderbook(OrderbookMsg {
        is_snapshot,
        u,
        seq,
        ts_ms,
        cts_ms,
        updates,
    }))
}

/// Parse one side's level array (`[["price","size"], ...]`, absolute
/// sizes, "0" = delete) into `Set` updates.
fn parse_side(
    arr: Option<&Value>,
    side: Side,
    out: &mut Vec<BookUpdate>,
) -> Result<(), ParseError> {
    // Missing key tolerated (treated as no levels) — only present-and-wrong
    // shapes are schema drift.
    let Some(arr) = arr.and_then(Value::as_array) else {
        return Ok(());
    };
    for lvl in arr {
        let pair = lvl.as_array().ok_or(ParseError::BadField("level"))?;
        if pair.len() != 2 {
            return Err(ParseError::BadField("level"));
        }
        // Strings only (see module docs — numbers would lose determinism).
        let price_s = pair[0].as_str().ok_or(ParseError::BadField("price"))?;
        let size_s = pair[1].as_str().ok_or(ParseError::BadField("size"))?;
        let price = Price::from_decimal(price_s).map_err(ParseError::Fixed)?;
        let qty = Qty::from_decimal(size_s).map_err(ParseError::Fixed)?;
        out.push(BookUpdate {
            side,
            price,
            kind: UpdateKind::Set(qty),
        });
    }
    Ok(())
}

/// Decode a publicTrade message: `data` is an array of entries.
fn parse_trades(obj: &serde_json::Map<String, Value>) -> Result<ParsedMessage, ParseError> {
    let ts_ms = i64_field(obj, "ts")?;
    let data = obj
        .get("data")
        .and_then(Value::as_array)
        .ok_or(ParseError::MissingField("data"))?;
    let mut trades = Vec::with_capacity(data.len());
    for e in data {
        let e = e.as_object().ok_or(ParseError::BadField("trade"))?;
        let exchange_ms = i64_field(e, "T")?;
        let id_s = e
            .get("i")
            .and_then(Value::as_str)
            .ok_or(ParseError::BadField("i"))?;
        // Wire reality: linear `i` is a decimal string on some shapes and
        // a UUID string on others. `Trade.trade_id` is u64 by the core
        // contract — numeric strings parse through; anything else is
        // FNV-1a 64 of the string (deterministic across platforms;
        // 64-bit collision odds are negligible for reconnect dedup —
        // documented in the README).
        let trade_id = id_s
            .parse::<u64>()
            .unwrap_or_else(|_| fnv1a64(id_s.as_bytes()));
        let side = e
            .get("S")
            .and_then(Value::as_str)
            .ok_or(ParseError::BadField("S"))?;
        let aggressor = match side {
            "Buy" => Some(Aggressor::Buy),
            "Sell" => Some(Aggressor::Sell),
            _ => return Err(ParseError::BadField("S")),
        };
        let price_s = e
            .get("p")
            .and_then(Value::as_str)
            .ok_or(ParseError::BadField("p"))?;
        let qty_s = e
            .get("v")
            .and_then(Value::as_str)
            .ok_or(ParseError::BadField("v"))?;
        let price = Price::from_decimal(price_s).map_err(ParseError::Fixed)?;
        let qty = Qty::from_decimal(qty_s).map_err(ParseError::Fixed)?;
        trades.push(TradeMsg {
            push_ms: ts_ms,
            exchange_ms,
            trade_id,
            price,
            qty,
            aggressor,
        });
    }
    Ok(ParsedMessage::Trades(trades))
}

/// Decode a tickers message. Emission rule (README «Ticker mapping»):
/// * `markPrice` + `indexPrice` both present → [`TickersMsg::ref_price`]
///   (emitted as `FeedEvent::RefPrice` — 1e-4 raw units);
/// * `fundingRate` present → [`TickersMsg::funding_e9`] (emitted as
///   `FeedEvent::Funding` — exact 1e-9 units; Bybit sends this field
///   rarely, so per-push flooding is impossible by construction);
/// * neither → `None`/`None`, a counted no-op downstream.
///
/// `data` is normally one object (linear tickers, snapshot or delta); a
/// defensive array shape (field subsets per entry) is merged in wire
/// order. `nextFundingTime` has no representable field and is ignored.
fn parse_tickers(obj: &serde_json::Map<String, Value>) -> Result<ParsedMessage, ParseError> {
    let ts_ms = i64_field(obj, "ts")?;
    let data = obj.get("data").ok_or(ParseError::MissingField("data"))?;
    let entries: Vec<&serde_json::Map<String, Value>> = match data {
        Value::Object(m) => vec![m],
        Value::Array(a) => a
            .iter()
            .map(|v| v.as_object())
            .collect::<Option<Vec<_>>>()
            .ok_or(ParseError::BadField("data"))?,
        _ => return Err(ParseError::BadField("data")),
    };
    let mut ref_price: Option<(i64, i64)> = None;
    let mut funding_e9: Option<i64> = None;
    for e in entries {
        let mark_s = e.get("markPrice").and_then(Value::as_str);
        let index_s = e.get("indexPrice").and_then(Value::as_str);
        if ref_price.is_none() {
            if let (Some(m), Some(i)) = (mark_s, index_s) {
                let mark_raw = Price::from_decimal(m).map_err(ParseError::Fixed)?;
                let index_raw = Price::from_decimal(i).map_err(ParseError::Fixed)?;
                ref_price = Some((mark_raw.raw(), index_raw.raw()));
            }
        }
        if funding_e9.is_none() {
            if let Some(rate_s) = e.get("fundingRate").and_then(Value::as_str) {
                funding_e9 = Some(
                    parse_fixed(rate_s, FUNDING_FRAC_DIGITS)
                        .map_err(|_| ParseError::BadField("fundingRate"))?,
                );
            }
        }
    }
    Ok(ParsedMessage::Tickers(TickersMsg {
        ts_ms,
        ref_price,
        funding_e9,
    }))
}

/// `i64` field: JSON number or decimal string.
fn i64_field(obj: &serde_json::Map<String, Value>, field: &'static str) -> Result<i64, ParseError> {
    as_i64(obj.get(field).ok_or(ParseError::MissingField(field))?)
        .ok_or(ParseError::BadField(field))
}

fn as_u64(v: &Value) -> Option<u64> {
    match v {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.parse::<u64>().ok(),
        _ => None,
    }
}

fn as_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.parse::<i64>().ok(),
        _ => None,
    }
}

/// Exact decimal → scaled-i64 for arbitrary scale — the funding-rate
/// helper's general form; re-exports the core technique so venue code
/// never reimplements float parsing.
pub fn parse_scaled_i64(s: &str, frac_digits: u32) -> Result<i64, dte_core::FixedError> {
    parse_fixed(s, frac_digits)
}

/// FNV-1a 64 — deterministic hash for string venue ids that cannot fit
/// `u64` (linear publicTrade UUIDs). Platform-independent by construction
/// (integer wrap-around arithmetic only).
pub fn fnv1a64(bytes: &[u8]) -> u64 {
    const OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut h = OFFSET_BASIS;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(PRIME);
    }
    h
}

/// Default qty fractional digits re-export (documented for REST parsing).
pub const QTY_DIGITS: u32 = QTY_FRAC_DIGITS;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn funding_rate_exact_at_1e9() {
        assert_eq!(parse_scaled_i64("0.00007357", 9).unwrap(), 73_570);
        assert_eq!(parse_scaled_i64("0.0001", 9).unwrap(), 100_000);
        assert_eq!(parse_scaled_i64("-0.00007357", 9).unwrap(), -73_570);
        // Excess precision is an error, never a truncation.
        assert!(parse_scaled_i64("0.0000735701", 9).is_err());
    }

    #[test]
    fn op_frames_decode() {
        assert_eq!(
            parse_frame("{\"op\":\"pong\",\"ts\":1}").unwrap(),
            ParsedMessage::OpPong
        );
        assert_eq!(
            parse_frame("{\"op\":\"ping\",\"ts\":1}").unwrap(),
            ParsedMessage::OpPing
        );
        assert_eq!(
            parse_frame(
                "{\"success\":true,\"ret_msg\":\"subscribe\",\"op\":\"subscribe\",\"args\":[]}"
            )
            .unwrap(),
            ParsedMessage::SubscribeAck { success: true }
        );
        assert_eq!(
            parse_frame("{\"success\":false,\"op\":\"subscribe\",\"args\":[]}").unwrap(),
            ParsedMessage::SubscribeAck { success: false }
        );
    }

    #[test]
    fn garbage_never_panics() {
        for s in [
            "", "{", "[]", "null", "42", "\"x\"", "{\"topic\":42}", "{\"op\":42}",
            "{\"topic\":\"orderbook.50.BTCUSDT\",\"type\":\"weird\",\"u\":1,\"seq\":1,\"ts\":1,\"data\":{}}",
            "{\"topic\":\"publicTrade.X\",\"ts\":1,\"data\":[{\"T\":1,\"i\":\"x\",\"S\":\"Side\",\"p\":\"1\",\"v\":\"1\"}]}",
        ] {
            assert!(parse_frame(s).is_err());
        }
    }
}
