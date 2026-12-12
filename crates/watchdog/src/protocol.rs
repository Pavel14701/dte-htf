//! Wire protocol v0 between the runner and the watchdog
//! (`docs/watchdog_design.md` W.2).
//!
//! ## Framing choice (fixed here, one of two allowed by the contract)
//!
//! **Newline-delimited JSON** — one frame per line, LF-terminated UTF-8,
//! over a 127.0.0.1 TCP stream. Chosen over a fixed binary layout because
//! v0 optimizes for auditability (frames are telnet-readable, trivial to
//! grep in logs) and for a hand-rolled parser that stays ~150 lines with
//! zero dependencies; frames are small (≪ 1 KiB), so line framing costs
//! nothing measurable. The hot path is unaffected: the heartbeat cadence
//! is 250 ms over loopback. If a binary frame ever becomes necessary
//! (post-gate staging), [`encode_frame`] / [`parse_frame`] are the only
//! seam to replace.
//!
//! The encoder/parser are hand-rolled — **no serde** — supporting exactly
//! the flat object shapes below (strings with standard JSON escapes,
//! integer values; no nesting, no floats, no arrays). Unknown fields are
//! ignored (forward-compatible v0.x); unknown frame types are a parse
//! error (fail loud).
//!
//! ## Frame vocabulary (v0)
//!
//! ```text
//! runner → watchdog:
//!   {"v":0,"type":"HB","session_id":"..","seq":N,"sim_ts_ns":N,
//!    "regime":"..","position_raw":N,"equity_e10":N,"open_orders":N}
//!   {"v":0,"type":"CMD_ACK","request_id":".."}     executed CANCEL_ALL/FLATTEN
//!   {"v":0,"type":"SHUTDOWN_OK"}                   executed SHUTDOWN (W.3 row 6)
//! watchdog → runner:
//!   {"v":0,"type":"OK"} / {"v":0,"type":"STAND_DOWN"}   heartbeat status
//!   {"v":0,"type":"CANCEL_ALL","request_id":".."}
//!   {"v":0,"type":"FLATTEN","request_id":".."}
//!   {"v":0,"type":"SHUTDOWN"}
//!   {"v":0,"type":"DRILL"}                          fire-drill announcement
//!   {"v":0,"type":"REJECT","reason":".."}           second connection (split-brain)
//! ```
//!
//! Idempotency (W.3): every risk action carries
//! `request_id = session_id:seq` ([`request_id`]); retries reuse the SAME
//! id end to end.

use std::error::Error;
use std::fmt;

/// Protocol version carried in every frame (`"v"`). v0 is the only
/// version; the field exists so a future v1 can negotiate or reject.
pub const PROTOCOL_VERSION: i64 = 0;

/// Hard cap on one frame's wire size. Heartbeats are ≪ 1 KiB; anything
/// bigger is a protocol violation (never parse unbounded input).
pub const FRAME_MAX_BYTES: usize = 4096;

/// One heartbeat frame's payload (runner → watchdog, W.2): identity,
/// monotone sequence, sim/event clock, derived regime tag, position,
/// mark-to-market equity (1e-10 USDT) and resting-order count — the
/// session-level aggregates the pipeline refreshes each `poll_cycle`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Heartbeat {
    /// Runner session id (stable for the process lifetime).
    pub session_id: String,
    /// Monotone per-session heartbeat sequence (gaps ⇒ dropped frames).
    pub seq: u64,
    /// Latest event sim time (ns); 0 before the first market event.
    pub sim_ts_ns: i64,
    /// Derived regime tag (`flat`/`quoting`/`position`/`stand_down`) —
    /// observability only, never a decision input.
    pub regime: String,
    /// Signed aggregate position, raw qty units (sum over symbols).
    pub position_raw: i64,
    /// Mark-to-market equity, 1e-10 USDT (realized + unrealized).
    pub equity_e10: i128,
    /// Resting-order count (sum over symbols).
    pub open_orders: u32,
}

/// Watchdog's status reply to a heartbeat. `StandDown` once the
/// escalation ladder reached the stand-down stage (one-way until the
/// runner's explicit ack; the runner latches on receiving it, W.4).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Status {
    /// All healthy — keep running.
    Ok,
    /// Stand down: go Flat, cancel resting orders, no requoting until an
    /// explicit operator ack (runner-side latch, W.4).
    StandDown,
}

/// A watchdog command (control plane — the runner MUST execute these
/// before strategy work, W.2). `CancelAll`/`Flatten` carry the idempotent
/// `request_id`; the runner answers with `CMD_ACK` after executing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    /// Cancel every resting order of the session.
    CancelAll {
        /// `session_id:seq` — reused verbatim on every retry (W.3).
        request_id: String,
    },
    /// Cancel + reduce-only flatten to zero position.
    Flatten {
        /// `session_id:seq` — reused verbatim on every retry (W.3).
        request_id: String,
    },
    /// Graceful runner shutdown (runner answers `SHUTDOWN_OK`).
    Shutdown,
    /// Fire-drill announcement (W.6): an escalation ladder follows
    /// against this live session; behaviorally a log-line no-op for the
    /// runner — the drill's actions arrive as regular commands.
    Drill,
}

impl Command {
    /// The command's `request_id`, if it carries one.
    #[must_use]
    pub fn request_id(&self) -> Option<&str> {
        match self {
            Command::CancelAll { request_id } | Command::Flatten { request_id } => Some(request_id),
            Command::Shutdown | Command::Drill => None,
        }
    }
}

/// One protocol frame (see the module docs for the wire shapes).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Frame {
    /// Heartbeat (runner → watchdog).
    Heartbeat(Heartbeat),
    /// Status reply (watchdog → runner).
    Status(Status),
    /// Command (watchdog → runner).
    Command(Command),
    /// Command executed (runner → watchdog; also the drill's per-stage
    /// reaction datum, W.6).
    CmdAck {
        /// The executed command's `request_id`.
        request_id: String,
    },
    /// `SHUTDOWN_OK` (runner → watchdog): observation session ends.
    ShutdownOk,
    /// Split-brain guard (watchdog → runner): the connection is refused
    /// because another runner is already being observed (W.2).
    Reject {
        /// Human-readable reason (logged by the refused client).
        reason: String,
    },
}

impl Frame {
    /// The `"type"` tag this frame serializes to.
    #[must_use]
    pub const fn type_tag(&self) -> &'static str {
        match self {
            Frame::Heartbeat(_) => "HB",
            Frame::Status(Status::Ok) => "OK",
            Frame::Status(Status::StandDown) => "STAND_DOWN",
            Frame::Command(Command::CancelAll { .. }) => "CANCEL_ALL",
            Frame::Command(Command::Flatten { .. }) => "FLATTEN",
            Frame::Command(Command::Shutdown) => "SHUTDOWN",
            Frame::Command(Command::Drill) => "DRILL",
            Frame::CmdAck { .. } => "CMD_ACK",
            Frame::ShutdownOk => "SHUTDOWN_OK",
            Frame::Reject { .. } => "REJECT",
        }
    }
}

/// Idempotency key for risk actions (W.3): `requestId = sessionId:seq`.
/// Retries MUST build the same id from the same seq — the venue/OMS
/// dedupes on it, so `3× FLATTEN` with one id is one execution.
#[must_use]
pub fn request_id(session_id: &str, seq: u64) -> String {
    format!("{session_id}:{seq}")
}

/// Why a line could not be parsed into a [`Frame`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProtocolError {
    /// Empty line (blank keep-alive) — callers may skip silently.
    Empty,
    /// Line exceeded [`FRAME_MAX_BYTES`] (framing desync — reconnect).
    TooLong,
    /// Malformed JSON at/near the given byte offset.
    BadJson(usize, String),
    /// The `"type"` tag is not part of protocol v0.
    UnknownType(String),
    /// A required field for this frame type is missing.
    MissingField(String),
    /// A field has the wrong shape (string where int was expected, …).
    BadField(String),
    /// The `"v"` version is not [`PROTOCOL_VERSION`].
    BadVersion(i64),
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProtocolError::Empty => write!(f, "empty frame"),
            ProtocolError::TooLong => write!(f, "frame exceeds {FRAME_MAX_BYTES} bytes"),
            ProtocolError::BadJson(off, why) => write!(f, "bad json at {off}: {why}"),
            ProtocolError::UnknownType(t) => write!(f, "unknown frame type {t:?}"),
            ProtocolError::MissingField(k) => write!(f, "missing field {k:?}"),
            ProtocolError::BadField(why) => write!(f, "bad field: {why}"),
            ProtocolError::BadVersion(v) => {
                write!(
                    f,
                    "unsupported protocol version {v} (want {PROTOCOL_VERSION})"
                )
            }
        }
    }
}

impl Error for ProtocolError {}

/// Encode one frame as a single JSON line WITHOUT the trailing newline
/// (callers append `'\n'` when writing to the stream).
#[must_use]
pub fn encode_frame(frame: &Frame) -> String {
    let mut s = String::with_capacity(160);
    s.push_str("{\"v\":0,\"type\":\"");
    s.push_str(frame.type_tag());
    s.push('"');
    match frame {
        Frame::Heartbeat(h) => {
            push_str_field(&mut s, "session_id", &h.session_id);
            push_uint_field(&mut s, "seq", u128::from(h.seq));
            push_int_field(&mut s, "sim_ts_ns", i128::from(h.sim_ts_ns));
            push_str_field(&mut s, "regime", &h.regime);
            push_int_field(&mut s, "position_raw", i128::from(h.position_raw));
            push_int_field(&mut s, "equity_e10", h.equity_e10);
            push_uint_field(&mut s, "open_orders", u128::from(h.open_orders));
        }
        Frame::Status(_)
        | Frame::Command(Command::Shutdown)
        | Frame::Command(Command::Drill)
        | Frame::ShutdownOk => {}
        Frame::Command(Command::CancelAll { request_id })
        | Frame::Command(Command::Flatten { request_id }) => {
            push_str_field(&mut s, "request_id", request_id);
        }
        Frame::CmdAck { request_id } => push_str_field(&mut s, "request_id", request_id),
        Frame::Reject { reason } => push_str_field(&mut s, "reason", reason),
    }
    s.push('}');
    s
}

fn push_str_field(out: &mut String, key: &str, value: &str) {
    out.push_str(",\"");
    out.push_str(key);
    out.push_str("\":\"");
    push_escaped(out, value);
    out.push('"');
}

fn push_int_field(out: &mut String, key: &str, value: i128) {
    out.push_str(",\"");
    out.push_str(key);
    out.push_str("\":");
    out.push_str(&value.to_string());
}

fn push_uint_field(out: &mut String, key: &str, value: u128) {
    out.push_str(",\"");
    out.push_str(key);
    out.push_str("\":");
    out.push_str(&value.to_string());
}

/// JSON string escaping: quotes, backslash and control chars (`<0x20`)
/// as the short escapes or `\u00XX`.
fn push_escaped(out: &mut String, s: &str) {
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
}

/// Parse one JSON line (no trailing newline) into a [`Frame`].
///
/// Errors are loud ([`ProtocolError`]) — the watchdog and runner both
/// treat a desynchronized stream as a reconnect trigger, never as
/// silently dropped traffic.
///
/// # Errors
/// See [`ProtocolError`]: empty/oversized lines, malformed JSON, unknown
/// frame types, wrong version, missing or mistyped fields.
pub fn parse_frame(line: &str) -> Result<Frame, ProtocolError> {
    if line.is_empty() {
        return Err(ProtocolError::Empty);
    }
    if line.len() > FRAME_MAX_BYTES {
        return Err(ProtocolError::TooLong);
    }
    let mut p = Parser {
        bytes: line.as_bytes(),
        pos: 0,
    };
    p.skip_ws();
    p.expect(b'{')?;
    let mut version: Option<i128> = None;
    let mut type_tag: Option<String> = None;
    let mut strings: Vec<(String, String)> = Vec::new();
    let mut ints: Vec<(String, i128)> = Vec::new();
    p.skip_ws();
    if p.peek() == Some(b'}') {
        p.pos += 1;
    } else {
        loop {
            p.skip_ws();
            let key = p.parse_string()?;
            p.skip_ws();
            p.expect(b':')?;
            p.skip_ws();
            match p.peek() {
                Some(b'"') => strings.push((key, p.parse_string()?)),
                // Unknown composite values (v0.x forward compat) are
                // skipped whole — never parsed, only balanced-checked.
                Some(b'{') | Some(b'[') => p.skip_composite()?,
                _ => ints.push((key, p.parse_int()?)),
            }
            p.skip_ws();
            match p.next()? {
                b',' => continue,
                b'}' => break,
                other => {
                    return Err(p.err_at(format!("expected ',' or '}}', got {:?}", other as char)))
                }
            }
        }
    }
    for (k, v) in &ints {
        if k == "v" {
            version = Some(*v);
        }
    }
    for (k, v) in &strings {
        if k == "type" {
            type_tag = Some(v.clone());
        }
    }
    let version = version.ok_or_else(|| ProtocolError::MissingField("v".into()))?;
    if version != i128::from(PROTOCOL_VERSION) {
        return Err(ProtocolError::BadVersion(
            i64::try_from(version).unwrap_or(-1),
        ));
    }
    let tag = type_tag.ok_or_else(|| ProtocolError::MissingField("type".into()))?;
    let str_field = |name: &str| -> Result<String, ProtocolError> {
        strings
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
            .ok_or_else(|| ProtocolError::MissingField(name.to_string()))
    };
    let int_field = |name: &'static str| -> Result<i128, ProtocolError> {
        ints.iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| *v)
            .ok_or_else(|| ProtocolError::MissingField(name.to_string()))
    };
    let narrow = |v: i128, name: &str| -> Result<i64, ProtocolError> {
        i64::try_from(v).map_err(|_| ProtocolError::BadField(format!("{name} out of i64 range")))
    };
    match tag.as_str() {
        "HB" => Ok(Frame::Heartbeat(Heartbeat {
            session_id: str_field("session_id")?,
            seq: u64::try_from(int_field("seq")?)
                .map_err(|_| ProtocolError::BadField("seq out of u64 range".into()))?,
            sim_ts_ns: narrow(int_field("sim_ts_ns")?, "sim_ts_ns")?,
            regime: str_field("regime")?,
            position_raw: narrow(int_field("position_raw")?, "position_raw")?,
            equity_e10: int_field("equity_e10")?,
            open_orders: u32::try_from(int_field("open_orders")?)
                .map_err(|_| ProtocolError::BadField("open_orders out of u32 range".into()))?,
        })),
        "OK" => Ok(Frame::Status(Status::Ok)),
        "STAND_DOWN" => Ok(Frame::Status(Status::StandDown)),
        "CANCEL_ALL" => Ok(Frame::Command(Command::CancelAll {
            request_id: str_field("request_id")?,
        })),
        "FLATTEN" => Ok(Frame::Command(Command::Flatten {
            request_id: str_field("request_id")?,
        })),
        "SHUTDOWN" => Ok(Frame::Command(Command::Shutdown)),
        "DRILL" => Ok(Frame::Command(Command::Drill)),
        "CMD_ACK" => Ok(Frame::CmdAck {
            request_id: str_field("request_id")?,
        }),
        "SHUTDOWN_OK" => Ok(Frame::ShutdownOk),
        "REJECT" => Ok(Frame::Reject {
            reason: str_field("reason")?,
        }),
        other => Err(ProtocolError::UnknownType(other.to_string())),
    }
}

/// Minimal flat-object JSON reader (see the module docs for the
/// supported grammar).
struct Parser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Parser<'a> {
    fn err_at(&self, why: String) -> ProtocolError {
        ProtocolError::BadJson(self.pos, why)
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn next(&mut self) -> Result<u8, ProtocolError> {
        let b = self
            .peek()
            .ok_or_else(|| self.err_at("unexpected end".into()))?;
        self.pos += 1;
        Ok(b)
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(b' ') | Some(b'\t') | Some(b'\r')) {
            self.pos += 1;
        }
    }

    fn expect(&mut self, b: u8) -> Result<(), ProtocolError> {
        let got = self.next()?;
        if got == b {
            Ok(())
        } else {
            Err(self.err_at(format!("expected {:?}, got {:?}", b as char, got as char)))
        }
    }

    /// Skip one balanced composite value (`{...}` / `[...]`, strings and
    /// nesting included). Used only for unknown fields.
    fn skip_composite(&mut self) -> Result<(), ProtocolError> {
        let open = self.next()?;
        let close = match open {
            b'{' => b'}',
            b'[' => b']',
            other => {
                return Err(self.err_at(format!("expected '{{' or '[', got {:?}", other as char)))
            }
        };
        let mut depth = 1usize;
        while depth > 0 {
            match self.next()? {
                b'"' => {
                    // consume the string wholesale
                    loop {
                        match self.next()? {
                            b'"' => break,
                            b'\\' => {
                                self.next()?;
                            }
                            _ => {}
                        }
                    }
                }
                b if b == open => depth += 1,
                b if b == close => depth -= 1,
                _ => {}
            }
        }
        Ok(())
    }

    /// Parse a `"..."` string with standard JSON escapes into an owned
    /// `String` (the closing quote is consumed).
    fn parse_string(&mut self) -> Result<String, ProtocolError> {
        self.expect(b'"')?;
        let mut out = String::new();
        loop {
            let b = self.next()?;
            match b {
                b'"' => return Ok(out),
                b'\\' => {
                    let esc = self.next()?;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000C}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let mut v: u32 = 0;
                            for _ in 0..4 {
                                let h = self.next()?;
                                let d = (h as char)
                                    .to_digit(16)
                                    .ok_or_else(|| self.err_at("bad \\u escape".into()))?;
                                v = v * 16 + d;
                            }
                            // v0 surrogate policy: BMP chars only (all
                            // protocol fields are ASCII identifiers).
                            let c = char::from_u32(v)
                                .filter(|c| !is_surrogate(*c))
                                .ok_or_else(|| self.err_at("surrogate \\u escape".into()))?;
                            out.push(c);
                        }
                        other => return Err(self.err_at(format!("bad escape \\{}", other as char))),
                    }
                }
                b if b < 0x20 => return Err(self.err_at(format!("raw control byte 0x{b:02x}"))),
                // UTF-8 continuation bytes ride through: `bytes` came from
                // a `&str`, so re-embedding the byte range keeps validity.
                b => {
                    let start = self.pos - 1;
                    let len = utf8_len(b);
                    let end = start + len;
                    if end > self.bytes.len() {
                        return Err(self.err_at("truncated utf-8".into()));
                    }
                    let chunk = std::str::from_utf8(&self.bytes[start..end])
                        .map_err(|_| self.err_at("invalid utf-8".into()))?;
                    out.push_str(chunk);
                    self.pos = end;
                }
            }
        }
    }

    /// Parse an integer literal (optional `-`, digits) into `i128`.
    fn parse_int(&mut self) -> Result<i128, ProtocolError> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        let digits_start = self.pos;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.pos += 1;
        }
        if self.pos == digits_start {
            return Err(self.err_at("expected an integer".into()));
        }
        let text = std::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|_| self.err_at("invalid integer literal".into()))?;
        text.parse::<i128>()
            .map_err(|_| ProtocolError::BadField(format!("integer out of range: {text}")))
    }
}

fn is_surrogate(c: char) -> bool {
    '\u{D7FF}' < c && c < '\u{E000}'
}

fn utf8_len(first: u8) -> usize {
    match first {
        0x00..=0x7F => 1,
        0xC2..=0xDF => 2,
        0xE0..=0xEF => 3,
        0xF0..=0xF4 => 4,
        _ => 1, // invalid lead byte; `from_utf8` reports it
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hb() -> Heartbeat {
        Heartbeat {
            session_id: "r42-1700000000".into(),
            seq: 17,
            sim_ts_ns: 1_702_481_234_567_890,
            regime: "quoting".into(),
            position_raw: -5_000,
            equity_e10: 123_456_789_012,
            open_orders: 3,
        }
    }

    #[test]
    fn heartbeat_roundtrip_preserves_every_field() {
        let wire = encode_frame(&Frame::Heartbeat(hb()));
        assert!(wire.starts_with("{\"v\":0,\"type\":\"HB\""));
        assert!(!wire.contains('\n'), "encoder never embeds the separator");
        match parse_frame(&wire).expect("roundtrip") {
            Frame::Heartbeat(got) => assert_eq!(got, hb()),
            other => panic!("wrong frame: {other:?}"),
        }
    }

    #[test]
    fn all_frame_types_roundtrip() {
        let frames = vec![
            Frame::Heartbeat(hb()),
            Frame::Status(Status::Ok),
            Frame::Status(Status::StandDown),
            Frame::Command(Command::CancelAll {
                request_id: "s:1".into(),
            }),
            Frame::Command(Command::Flatten {
                request_id: request_id("sess", 9),
            }),
            Frame::Command(Command::Shutdown),
            Frame::Command(Command::Drill),
            Frame::CmdAck {
                request_id: "s:2".into(),
            },
            Frame::ShutdownOk,
            Frame::Reject {
                reason: "another runner is already observed".into(),
            },
        ];
        for f in frames {
            let wire = encode_frame(&f);
            assert_eq!(
                parse_frame(&wire).as_ref(),
                Ok(&f),
                "roundtrip failed for {} → {wire}",
                f.type_tag()
            );
        }
    }

    #[test]
    fn string_escaping_roundtrips_quotes_and_control_chars() {
        let nasty = "quote\" back\\ slash\t nl\n cr\r ctl\u{0001} unié";
        let f = Frame::Reject {
            reason: nasty.into(),
        };
        let wire = encode_frame(&f);
        assert!(!wire.contains('\n'));
        assert_eq!(parse_frame(&wire).unwrap(), f);
    }

    #[test]
    fn parser_is_lenient_about_whitespace_and_field_order() {
        let wire = format!(
            "{{ \"type\": \"HB\", \"v\": 0, \"open_orders\": 1, {} }}",
            concat!(
                "\"session_id\":\"s\",",
                "\"seq\":2,",
                "\"sim_ts_ns\":3,",
                "\"regime\":\"flat\",",
                "\"position_raw\":4,",
                "\"equity_e10\":5"
            )
        );
        match parse_frame(&wire).expect("lenient parse") {
            Frame::Heartbeat(h) => {
                assert_eq!(h.session_id, "s");
                assert_eq!(h.open_orders, 1);
                assert_eq!(h.equity_e10, 5);
            }
            other => panic!("wrong frame: {other:?}"),
        }
    }

    #[test]
    fn unknown_fields_are_ignored_forward_compatible() {
        let wire = concat!("{\"v\":0,\"type\":\"OK\",\"future_field\":{\"a\":1},\"note\":\"x\"}");
        assert_eq!(parse_frame(wire), Ok(Frame::Status(Status::Ok)));
    }

    #[test]
    fn bad_inputs_fail_loud() {
        assert_eq!(parse_frame(""), Err(ProtocolError::Empty));
        assert!(matches!(
            parse_frame("{\"v\":0}"),
            Err(ProtocolError::MissingField(_))
        ));
        assert!(matches!(
            parse_frame("{\"type\":\"OK\"}"),
            Err(ProtocolError::MissingField(_))
        ));
        assert!(matches!(
            parse_frame("{"),
            Err(ProtocolError::BadJson(_, _))
        ));
        assert_eq!(
            parse_frame("{\"v\":1,\"type\":\"OK\"}"),
            Err(ProtocolError::BadVersion(1))
        );
        assert!(matches!(
            parse_frame("{\"v\":0,\"type\":\"NOPE\"}"),
            Err(ProtocolError::UnknownType(_))
        ));
        assert!(matches!(
            parse_frame("{\"v\":0,\"type\":\"CANCEL_ALL\"}"),
            Err(ProtocolError::MissingField(_))
        ));
        assert!(matches!(
            parse_frame("{\"v\":0,\"type\":\"HB\",\"session_id\":5}"),
            Err(ProtocolError::MissingField(_) | ProtocolError::BadField(_))
        ));
        assert!(matches!(
            parse_frame("{\"v\":0,\"type\":\"CMD_ACK\",\"request_id\":\"a\\qb\"}"),
            Err(ProtocolError::BadJson(_, _))
        ));
        assert_eq!(parse_frame(""), Err(ProtocolError::Empty));
        let long = format!("{{\"v\":0,\"type\":\"OK\"{}}}", " ".repeat(FRAME_MAX_BYTES));
        assert_eq!(parse_frame(&long), Err(ProtocolError::TooLong));
    }

    #[test]
    fn request_id_format_is_session_seq() {
        assert_eq!(request_id("sess-7", 3), "sess-7:3");
    }
}
