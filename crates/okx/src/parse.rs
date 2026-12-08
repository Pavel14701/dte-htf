//! Wire decoding: raw OKX v5 public WS JSON → typed messages.
//!
//! [`parse_frame`] is a **total function**: any input produces either a
//! fully-validated [`ParsedMessage`] or a [`ParseError`] — never a panic,
//! never a partially-valid message (one bad level invalidates the whole
//! books message: a half-applied delta would corrupt the book; the
//! resulting `seqId` discontinuity is recovered by the gap policy,
//! loudly).
//!
//! Mapping (verified against `https://www.okx.com/docs-v5/en/`, public
//! docs; wire-reality notes marked **WIRE**):
//!
//! * `books` push: `arg` (channel/instId), **`action`** — `"snapshot"`
//!   (full book replace) or `"update"` (absolute sizes per level,
//!   `sz == "0"` = delete) — OKX states the action EXPLICITLY; **`seqId`**
//!   (per-instrument monotonic sequence — our `seq`; OKX has no
//!   cross-stream sequence → `cross_seq = 0` everywhere, documented),
//!   `prevSeqId` (parent sequence — the docs' continuity anchor), `ts`
//!   (ms string, book-generation time → `exchange_ms` AND `push_ms` — OKX
//!   provides one timestamp, documented), `checksum` (signed i32, see
//!   below), `data[0]` levels `[px, sz, liqOrders, numOrders]`.
//!   **WIRE:** level order is **price FIRST, size SECOND** per the current
//!   docs and every live push (`["8476.98", "415", "0", "13"]` — docs
//!   prose: "411.8 is the depth price, 10 is the quantity"). The PR 3b
//!   task prose claimed the reverse (`[sz, px, ...]`); the docs win — and
//!   the known-answer tests pin exact raw values so a swapped mapping
//!   fails loudly. `liqOrders` (position 2) is a deprecated field, always
//!   `"0"` on the current wire; `numOrders` (position 3) is informational.
//! * `trades` push: `data[] {instId, tradeId, px, sz, side, ts, ...}`;
//!   `tradeId` is a numeric string → parsed to `u64` strictly (a
//!   non-numeric id is schema drift → `BadField`, not a hash); `side`
//!   `"buy"`/`"sell"` is the **taker** side → `Aggressor::Buy`/`Sell`;
//!   `ts` → `exchange_ms` AND `push_ms` (one timestamp — documented).
//! * `funding-rate` push: `data[0] {fundingRate, ts, fundingTime, ...}`;
//!   `fundingRate` decimal string → `rate_e9` at exact 1e-9 scale **with
//!   deterministic truncation toward zero** for excess precision — WIRE:
//!   OKX ships up to 16 fractional digits (`"0.0001875391284828"` in the
//!   docs example), which does not fit the core 1e-9 contract; truncation
//!   (never floats) is deterministic and replay-safe. An empty
//!   `fundingRate` (`""` — documented wire state) decodes to `None` and is
//!   a counted no-op downstream, so per-tick spam is impossible by
//!   construction (OKX pushes the current rate ~once a minute).
//! * Control frames: `event:"subscribe"` → ack; `event:"error"` →
//!   [`ParsedMessage::ErrorEvent`]; `event:"pong"` /
//!   `{"op":"pong"}` → pong; `{"op":"ping"}` → answered by the reader.
//!   `event:"unsubscribe"` is never requested by this adapter → treated
//!   as schema drift (`BadField`).
//!
//! Prices/sizes are decimal **strings** parsed by `Price`/`Qty::from_decimal`
//! (exact integer math, excess precision = error). JSON **numbers** are
//! never accepted for prices/sizes — f64 conversion would silently break
//! replay determinism.

use serde_json::Value;

use dte_core::book::Side;
use dte_core::events::{Aggressor, BookUpdate, UpdateKind};
use dte_core::fixed::{FixedError, Price, Qty};

/// Funding rate scale: `rate_e9 = decimal × 1e9` (1e-9 fixed units).
pub const FUNDING_FRAC_DIGITS: u32 = 9;

/// One decoded book level: mapped [`BookUpdate`] **plus** the exact wire
/// strings (`price_str`, `size_str`) — the session's checksum book keeps
/// them because the OKX checksum recipe runs on the raw `"px:sz"` text,
/// not on re-encoded fixed-point values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BooksLevel {
    /// Affected side.
    pub side: Side,
    /// Mapped update (`Set(qty)`; `sz == "0"` → `Set(Qty::ZERO)` delete).
    pub update: BookUpdate,
    /// Exact wire price string.
    pub price_str: String,
    /// Exact wire size string.
    pub size_str: String,
}

/// One decoded books message (snapshot or update — [`BooksMsg::is_snapshot`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BooksMsg {
    /// `action == "snapshot"` (full book replace; OKX pushes it right
    /// after subscribe). `false` → `"update"` (absolute sizes).
    pub is_snapshot: bool,
    /// `seqId` — per-instrument monotonic sequence, our `seq`.
    pub seq_id: u64,
    /// `prevSeqId` — `seqId` of the previous message (docs continuity
    /// anchor; `-1` on snapshots). `None` when absent (fallback gap rule).
    pub prev_seq_id: Option<i64>,
    /// `checksum` — signed 32-bit CRC32 over the merged-book top-25
    /// levels, when the push carries one. WIRE: deprecated by OKX — the
    /// field rides the push fixed at `0` on `books` channels, so 0 means
    /// "verification unavailable", never "verified".
    pub checksum: Option<i64>,
    /// `ts` — book-generation time, ms (→ `exchange_ms` and `push_ms`).
    pub ts_ms: i64,
    /// All `bids` + `asks` levels, wire order (bids first, then asks).
    pub levels: Vec<BooksLevel>,
}

/// One decoded trades entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TradeMsg {
    /// Entry `ts` — filled time, ms (→ `exchange_ms` AND `push_ms`).
    pub ts_ms: i64,
    /// `tradeId` — venue trade id (dedup key), numeric string → u64.
    pub trade_id: u64,
    /// `px` — execution price.
    pub price: Price,
    /// `sz` — executed size (contracts for SWAP).
    pub qty: Qty,
    /// `side` — taker side (`"buy"` → `Aggressor::Buy`).
    pub aggressor: Aggressor,
}

/// One decoded funding-rate message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FundingMsg {
    /// Message `ts` — push time, ms (→ `exchange_ms` AND `push_ms`).
    pub ts_ms: i64,
    /// `fundingRate`, exact 1e-9 units (excess precision deterministically
    /// truncated — module docs). `None` when the field is empty/absent.
    pub rate_e9: Option<i64>,
    /// `fundingTime` — settlement time, ms, when present (informational;
    /// no representable FeedEvent field).
    pub funding_time_ms: Option<i64>,
}

/// Why a frame was refused — every failure class is named (fuzz contract:
/// bytes in, `ParsedMessage`/`ParseError` out, never a panic).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParseError {
    /// Body is not valid JSON.
    NotJson,
    /// Expected an object/array field that is missing.
    MissingField(&'static str),
    /// Field present with the wrong type/format.
    BadField(&'static str),
    /// Push for a channel outside the three subscribed streams.
    UnknownChannel(String),
    /// books `action` is neither "snapshot" nor "update".
    BadAction(String),
    /// Decimal field failed exact fixed-point parsing (excess precision,
    /// non-digit, overflow).
    Fixed(FixedError),
}

impl core::fmt::Display for ParseError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            ParseError::NotJson => write!(f, "not valid JSON"),
            ParseError::MissingField(fld) => write!(f, "missing field `{fld}`"),
            ParseError::BadField(fld) => write!(f, "bad field `{fld}`"),
            ParseError::UnknownChannel(t) => write!(f, "unknown channel `{t}`"),
            ParseError::BadAction(t) => write!(f, "bad books action `{t}`"),
            ParseError::Fixed(e) => write!(f, "decimal field: {e}"),
        }
    }
}

/// One decoded wire frame (or control message).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParsedMessage {
    /// Books snapshot or update (`books*` depth channels).
    Books(BooksMsg),
    /// `trades` message — all entries, wire order.
    Trades(Vec<TradeMsg>),
    /// `funding-rate` message (single instrument entry).
    Funding(FundingMsg),
    /// `event:"subscribe"` ack (`ok: true`). `ok: false` never occurs on
    /// OKX (failures ride `event:"error"`) but is representable.
    SubscribeAck {
        /// Whether the venue confirmed the subscription.
        ok: bool,
    },
    /// `event:"pong"` / `{"op":"pong"}` — answers our application ping.
    OpPong,
    /// `{"op":"ping"}` — venue-initiated application ping.
    OpPing,
    /// `event:"error"` — OKX protocol-level error (bad subscribe, invalid
    /// request, …). The session tears the connection down (counted) and
    /// the reader reconnects with backoff.
    ErrorEvent {
        /// OKX error code string (e.g. `"60012"`).
        code: String,
        /// Human-readable message.
        msg: String,
    },
    /// `event:"notice"` — informational venue announcement (e.g. code
    /// 64010: legacy-port retirement). Counted, no action: it is NOT an
    /// error, and treating it as one would tear down a healthy session on
    /// every venue maintenance broadcast (WIRE: observed on connect,
    /// live corpus `fuzz/corpus/okx_ws_000000.json`).
    Notice {
        /// OKX notice code string (e.g. `"64010"`).
        code: String,
        /// Human-readable message.
        msg: String,
    },
}

/// Decode one raw WS text frame. Total: `Ok`/`Err`, never panics.
pub fn parse_frame(text: &str) -> Result<ParsedMessage, ParseError> {
    let v: Value = serde_json::from_str(text).map_err(|_| ParseError::NotJson)?;
    let obj = v.as_object().ok_or(ParseError::BadField("root"))?;

    // Event-level control frames (subscribe ack / error / pong / notice).
    if let Some(event) = obj.get("event").and_then(Value::as_str) {
        return match event {
            "subscribe" => Ok(ParsedMessage::SubscribeAck { ok: true }),
            "pong" => Ok(ParsedMessage::OpPong),
            "error" | "notice" => {
                let code = obj
                    .get("code")
                    .and_then(Value::as_str)
                    .ok_or(ParseError::BadField("code"))?;
                let msg = obj
                    .get("msg")
                    .and_then(Value::as_str)
                    .ok_or(ParseError::BadField("msg"))?;
                let code = code.to_string();
                let msg = msg.to_string();
                if event == "error" {
                    Ok(ParsedMessage::ErrorEvent { code, msg })
                } else {
                    Ok(ParsedMessage::Notice { code, msg })
                }
            }
            // The adapter never unsubscribes; an unsubscribe ack is schema
            // drift, not a control signal we act on.
            _ => Err(ParseError::BadField("event")),
        };
    }

    // Op-level control frames (venue-initiated ping, defensive pong).
    if let Some(op) = obj.get("op").and_then(Value::as_str) {
        return match op {
            "ping" => Ok(ParsedMessage::OpPing),
            "pong" => Ok(ParsedMessage::OpPong),
            _ => Err(ParseError::BadField("op")),
        };
    }

    // Channel pushes ride `arg.channel` + `data`.
    let arg = obj
        .get("arg")
        .and_then(Value::as_object)
        .ok_or(ParseError::MissingField("arg"))?;
    let channel = arg
        .get("channel")
        .and_then(Value::as_str)
        .ok_or(ParseError::MissingField("channel"))?;
    if channel.starts_with("books") || channel.starts_with("bbo") {
        parse_books(obj)
    } else if channel == "trades" {
        parse_trades(obj)
    } else if channel == "funding-rate" {
        parse_funding(obj)
    } else {
        Err(ParseError::UnknownChannel(channel.to_string()))
    }
}

/// Decode a books push: `action` (snapshot|update) + `data[0]`
/// `{asks, bids, ts, checksum, prevSeqId, seqId}`.
fn parse_books(obj: &serde_json::Map<String, Value>) -> Result<ParsedMessage, ParseError> {
    let action = obj
        .get("action")
        .and_then(Value::as_str)
        .ok_or(ParseError::MissingField("action"))?;
    let is_snapshot = match action {
        "snapshot" => true,
        "update" => false,
        other => return Err(ParseError::BadAction(other.to_string())),
    };
    let data = obj
        .get("data")
        .and_then(Value::as_array)
        .ok_or(ParseError::MissingField("data"))?;
    let entry = data
        .first()
        .and_then(Value::as_object)
        .ok_or(ParseError::BadField("data"))?;
    if data.len() != 1 {
        // Documented wire shape: exactly one entry per books push. More is
        // schema drift → refuse whole (counted), never half-apply.
        return Err(ParseError::BadField("data"));
    }
    let ts_ms = i64_field(entry, "ts")?;
    let seq_id = u64_field(entry, "seqId")?;
    let prev_seq_id = match entry.get("prevSeqId") {
        Some(v) => Some(as_i64(v).ok_or(ParseError::BadField("prevSeqId"))?),
        None => None,
    };
    let checksum = match entry.get("checksum") {
        Some(v) => Some(as_i64(v).ok_or(ParseError::BadField("checksum"))?),
        None => None,
    };
    let mut levels = Vec::new();
    parse_side(entry.get("bids"), Side::Bid, &mut levels)?;
    parse_side(entry.get("asks"), Side::Ask, &mut levels)?;
    Ok(ParsedMessage::Books(BooksMsg {
        is_snapshot,
        seq_id,
        prev_seq_id,
        checksum,
        ts_ms,
        levels,
    }))
}

/// Parse one side's level array into [`BooksLevel`]s.
///
/// **Order trap pinned here (see module docs):** `[price, size,
/// liqOrders, numOrders]` — the wire element 0 is the PRICE, element 1 is
/// the SIZE. Position 2 (liqOrders) and 3 (numOrders) are validated as
/// present but not interpreted.
fn parse_side(
    arr: Option<&Value>,
    side: Side,
    out: &mut Vec<BooksLevel>,
) -> Result<(), ParseError> {
    // Missing key tolerated (treated as no levels) — only present-and-wrong
    // shapes are schema drift.
    let Some(arr) = arr.and_then(Value::as_array) else {
        return Ok(());
    };
    for lvl in arr {
        let quad = lvl.as_array().ok_or(ParseError::BadField("level"))?;
        if quad.len() != 4 {
            return Err(ParseError::BadField("level"));
        }
        // Strings only (module docs — numbers would lose determinism).
        let price_s = quad[0].as_str().ok_or(ParseError::BadField("price"))?;
        let size_s = quad[1].as_str().ok_or(ParseError::BadField("size"))?;
        let price = Price::from_decimal(price_s).map_err(ParseError::Fixed)?;
        let qty = Qty::from_decimal(size_s).map_err(ParseError::Fixed)?;
        out.push(BooksLevel {
            side,
            update: BookUpdate {
                side,
                price,
                // Absolute sizes; "0" → Set(Qty::ZERO) = delete level.
                kind: UpdateKind::Set(qty),
            },
            price_str: price_s.to_string(),
            size_str: size_s.to_string(),
        });
    }
    Ok(())
}

/// Decode a trades message: `data` is an array of entries.
fn parse_trades(obj: &serde_json::Map<String, Value>) -> Result<ParsedMessage, ParseError> {
    let data = obj
        .get("data")
        .and_then(Value::as_array)
        .ok_or(ParseError::MissingField("data"))?;
    let mut trades = Vec::with_capacity(data.len());
    for e in data {
        let e = e.as_object().ok_or(ParseError::BadField("trade"))?;
        let ts_ms = i64_field(e, "ts")?;
        let id_s = e
            .get("tradeId")
            .and_then(Value::as_str)
            .ok_or(ParseError::BadField("tradeId"))?;
        // Strict numeric parse (module docs): a non-numeric tradeId is
        // schema drift for this channel, not a mappable id.
        let trade_id = id_s
            .parse::<u64>()
            .map_err(|_| ParseError::BadField("tradeId"))?;
        let side = e
            .get("side")
            .and_then(Value::as_str)
            .ok_or(ParseError::BadField("side"))?;
        // `side` is the TAKER side: "buy" → buyer was taker.
        let aggressor = match side {
            "buy" => Aggressor::Buy,
            "sell" => Aggressor::Sell,
            _ => return Err(ParseError::BadField("side")),
        };
        let price_s = e
            .get("px")
            .and_then(Value::as_str)
            .ok_or(ParseError::BadField("px"))?;
        let qty_s = e
            .get("sz")
            .and_then(Value::as_str)
            .ok_or(ParseError::BadField("sz"))?;
        let price = Price::from_decimal(price_s).map_err(ParseError::Fixed)?;
        let qty = Qty::from_decimal(qty_s).map_err(ParseError::Fixed)?;
        trades.push(TradeMsg {
            ts_ms,
            trade_id,
            price,
            qty,
            aggressor,
        });
    }
    Ok(ParsedMessage::Trades(trades))
}

/// Decode a funding-rate message: `data[0]` entry. An empty `fundingRate`
/// (`""` — documented wire state) decodes to `rate_e9: None`, a counted
/// no-op downstream (never fabricated, never spam).
fn parse_funding(obj: &serde_json::Map<String, Value>) -> Result<ParsedMessage, ParseError> {
    let data = obj
        .get("data")
        .and_then(Value::as_array)
        .ok_or(ParseError::MissingField("data"))?;
    let entry = data
        .first()
        .and_then(Value::as_object)
        .ok_or(ParseError::BadField("data"))?;
    let ts_ms = i64_field(entry, "ts")?;
    let rate_e9 = match entry.get("fundingRate") {
        Some(Value::String(s)) if s.is_empty() => None,
        Some(Value::String(s)) => Some(
            parse_fixed_truncating(s, FUNDING_FRAC_DIGITS)
                .map_err(|_| ParseError::BadField("fundingRate"))?,
        ),
        _ => return Err(ParseError::BadField("fundingRate")),
    };
    let funding_time_ms = match entry.get("fundingTime") {
        Some(v) => as_i64(v),
        None => None,
    };
    Ok(ParsedMessage::Funding(FundingMsg {
        ts_ms,
        rate_e9,
        funding_time_ms,
    }))
}

/// `i64` field: JSON number or decimal string.
fn i64_field(obj: &serde_json::Map<String, Value>, field: &'static str) -> Result<i64, ParseError> {
    as_i64(obj.get(field).ok_or(ParseError::MissingField(field))?)
        .ok_or(ParseError::BadField(field))
}

/// `u64` field: JSON number or decimal string.
fn u64_field(obj: &serde_json::Map<String, Value>, field: &'static str) -> Result<u64, ParseError> {
    match obj.get(field).ok_or(ParseError::MissingField(field))? {
        Value::Number(n) => n.as_u64().ok_or(ParseError::BadField(field)),
        Value::String(s) => s.parse::<u64>().map_err(|_| ParseError::BadField(field)),
        _ => Err(ParseError::BadField(field)),
    }
}

fn as_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.parse::<i64>().ok(),
        _ => None,
    }
}

/// Exact decimal → scaled-i64 with **deterministic truncation toward
/// zero** for excess fractional precision — the funding-rate scale
/// adapter (`dte_core::parse_fixed` refuses excess digits; OKX ships up
/// to 16 on `fundingRate` while the core contract is 1e-9 — module docs).
/// Integer math only: truncation is a pure string property, so the same
/// input always yields the same value on every platform (replay-safe).
pub fn parse_fixed_truncating(s: &str, frac_digits: u32) -> Result<i64, FixedError> {
    let b = s.as_bytes();
    let mut i = 0usize;
    let mut neg = false;
    if i < b.len() && b[i] == b'-' {
        neg = true;
        i += 1;
    }
    if i >= b.len() {
        return Err(FixedError("empty or sign-only input"));
    }
    let mut acc: i64 = 0;
    let mut in_frac = false;
    let mut frac_seen: u32 = 0;
    while i < b.len() {
        let c = b[i];
        if c == b'.' {
            if in_frac {
                return Err(FixedError("second decimal point"));
            }
            in_frac = true;
            i += 1;
            continue;
        }
        if !c.is_ascii_digit() {
            return Err(FixedError("non-ASCII-digit character"));
        }
        let d = (c - b'0') as i64;
        if in_frac {
            frac_seen += 1;
            if frac_seen > frac_digits {
                // Past the target scale: validate the character but do not
                // fold it into the accumulator (truncation toward zero).
                i += 1;
                continue;
            }
        }
        acc = acc
            .checked_mul(10)
            .and_then(|v| v.checked_add(d))
            .ok_or(FixedError("overflow"))?;
        i += 1;
    }
    for _ in frac_seen..frac_digits {
        acc = acc.checked_mul(10).ok_or(FixedError("overflow"))?;
    }
    Ok(if neg { -acc } else { acc })
}

/// CRC-32 (IEEE 802.3, reflected, poly 0xEDB88320) — the standard zlib
/// `crc32`. Bitwise, allocation-free, platform-independent.
pub fn crc32_ieee(bytes: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &b in bytes {
        crc ^= u32::from(b);
        for _ in 0..8 {
            let lsb = crc & 1;
            crc >>= 1;
            if lsb == 1 {
                crc ^= 0xEDB8_8320;
            }
        }
    }
    crc ^ 0xFFFF_FFFF
}

/// OKX books checksum (docs recipe): form a string from the first
/// `levels` bids (best first) and asks (best first) of the **merged local
/// book**, where a colon connects the price and size within a level and
/// levels interleave bid_i then ask_i; compute CRC-32 over the
/// colon-joined tokens and interpret as a **signed 32-bit integer**.
///
/// * `bids`/`asks` are `(price_str, size_str)` wire pairs, already sorted
///   (bid price descending, ask price ascending) — the caller owns the
///   merged-book ordering (session checksum book).
/// * Docs no longer publish a canonical worked example (the field is
///   deprecated on the current wire, fixed at 0), so the exact separator
///   convention is pinned by this function + its known-answer tests; if
///   OKX ever re-enables real checksums, THIS is the single knob.
pub fn books_checksum(bids: &[(&str, &str)], asks: &[(&str, &str)], levels: usize) -> i64 {
    let mut tokens: Vec<&str> = Vec::with_capacity(levels * 4);
    for i in 0..levels {
        if let Some(b) = bids.get(i) {
            tokens.push(b.0);
            tokens.push(b.1);
        }
        if let Some(a) = asks.get(i) {
            tokens.push(a.0);
            tokens.push(a.1);
        }
    }
    let joined = tokens.join(":");
    let crc = crc32_ieee(joined.as_bytes());
    // Docs: "CRC32 value (32-bit signed integer)".
    i64::from(crc as i32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32_matches_published_check_values() {
        // Standard CRC-32 check values (zlib/IEEE).
        assert_eq!(crc32_ieee(b""), 0x0000_0000);
        assert_eq!(crc32_ieee(b"123456789"), 0xCBF4_3926);
        assert_eq!(
            crc32_ieee(b"The quick brown fox jumps over the lazy dog"),
            0x414F_A339
        );
    }

    #[test]
    fn funding_rate_exact_and_truncating() {
        // Fits the 1e-9 scale exactly.
        assert_eq!(parse_fixed_truncating("0.0001", 9).unwrap(), 100_000);
        assert_eq!(parse_fixed_truncating("-0.00007357", 9).unwrap(), -73_570);
        // Docs example: 16 fractional digits → deterministic truncation
        // toward zero at 1e-9 (0.000187539|1284828 → 187_539).
        assert_eq!(
            parse_fixed_truncating("0.0001875391284828", 9).unwrap(),
            187_539
        );
        // Truncation is toward zero, also for negatives.
        assert_eq!(
            parse_fixed_truncating("-0.0001875391284828", 9).unwrap(),
            -187_539
        );
        // Non-digit garbage still errors.
        assert!(parse_fixed_truncating("0.00x01", 9).is_err());
        assert!(parse_fixed_truncating("", 9).is_err());
        assert!(parse_fixed_truncating("1e5", 9).is_err());
    }

    #[test]
    fn books_checksum_known_answer() {
        // Reference construction per the documented recipe, written out in
        // the test (not a call into books_checksum's token assembly):
        // interleave bid_i "px:sz" / ask_i "px:sz", colon-joined, CRC-32
        // signed.
        let bids = [("8476.97", "256"), ("8475.55", "101")];
        let asks = [("8476.98", "415"), ("8477", "7")];
        let reference = "8476.97:256:8476.98:415:8475.55:101:8477:7";
        let expected = i64::from(crc32_ieee(reference.as_bytes()) as i32);
        assert_eq!(books_checksum(&bids, &asks, 25), expected);
        // Fewer levels than the window: only what exists is used.
        let expected_few = i64::from(crc32_ieee(b"8476.97:256:8476.98:415") as i32);
        assert_eq!(books_checksum(&bids[..1], &asks[..1], 25), expected_few);
        // Signed interpretation: a CRC with the top bit set is negative.
        let neg = books_checksum(&[("300000", "1")], &[("310000", "1")], 25);
        let raw = crc32_ieee(b"300000:1:310000:1") as u64;
        if raw > i32::MAX as u64 {
            assert_eq!(neg, i64::from(raw as u32 as i32));
            assert!(neg < 0);
        } else {
            assert!(neg >= 0);
        }
    }

    #[test]
    fn op_and_event_frames_decode() {
        assert_eq!(
            parse_frame("{\"event\":\"pong\"}").unwrap(),
            ParsedMessage::OpPong
        );
        assert_eq!(
            parse_frame("{\"op\":\"ping\"}").unwrap(),
            ParsedMessage::OpPing
        );
        assert_eq!(
            parse_frame("{\"id\":\"1512\",\"event\":\"subscribe\",\"arg\":{\"channel\":\"books\",\"instId\":\"BTC-USDT\"},\"connId\":\"a4d3ae55\"}").unwrap(),
            ParsedMessage::SubscribeAck { ok: true }
        );
        assert_eq!(
            parse_frame(
                "{\"id\":\"1512\",\"event\":\"error\",\"code\":\"60012\",\"msg\":\"Invalid request\",\"connId\":\"a4d3ae55\"}"
            )
            .unwrap(),
            ParsedMessage::ErrorEvent {
                code: "60012".to_string(),
                msg: "Invalid request".to_string()
            }
        );
        // Informational notice (observed live: port-retirement 64010).
        assert_eq!(
            parse_frame(
                "{\"event\":\"notice\",\"msg\":\"WebSocket port 8443 will be retired soon. Please migrate to port 443.\",\"code\":\"64010\",\"connId\":\"8a21a62d\"}"
            )
            .unwrap(),
            ParsedMessage::Notice {
                code: "64010".to_string(),
                msg: "WebSocket port 8443 will be retired soon. Please migrate to port 443."
                    .to_string()
            }
        );
        // unsubscribe is never requested → schema drift, not a control.
        assert!(parse_frame("{\"event\":\"unsubscribe\",\"arg\":{}}").is_err());
    }

    #[test]
    fn garbage_never_panics() {
        for s in [
            "", "{", "[]", "null", "42", "\"x\"", "{\"arg\":42}", "{\"op\":42}",
            "{\"event\":42}", "{\"arg\":{\"channel\":42},\"data\":[]}",
            "{\"arg\":{\"channel\":\"books\"},\"action\":\"weird\",\"data\":[]}",
            "{\"arg\":{\"channel\":\"funding-rate\"},\"data\":[{\"ts\":1,\"fundingRate\":5}]}",
            "{\"arg\":{\"channel\":\"trades\"},\"data\":[{\"ts\":\"1\",\"tradeId\":\"x\",\"side\":\"buy\",\"px\":\"1\",\"sz\":\"1\"}]}",
        ] {
            assert!(parse_frame(s).is_err());
        }
    }
}
