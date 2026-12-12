//! `dte-watchdog` — the out-of-process risk watchdog (Этап III.3.2,
//! `docs/watchdog_design.md`, spec W.1–W.8).
//!
//! The FIRST risk line is the in-process kill switch (`dte-risk`, ms-scale
//! velocity defense). This crate is the SECOND line: an independent
//! process that keeps working when the runner process is hung, dead, or
//! cut off from the venue (W.1 table). It never opens positions and never
//! quotes (W.8) — its entire vocabulary is:
//!
//! * observe heartbeats over a 127.0.0.1 TCP channel ([`protocol`]);
//! * escalate one-way per the W.3 ladder — `STAND_DOWN` (runner goes Flat
//!   itself) → `CANCEL_ALL` → `FLATTEN` → P0 alert + idempotent retry
//!   ([`server::EscalationEngine`]);
//! * execute the risk actions through its **own** REST seam
//!   ([`fallback::RestFallback`]; the real signed Bybit client is
//!   post-gate work — W.8 dev box = mock-REST contour).
//!
//! Layout:
//!
//! * [`protocol`] — wire protocol v0 (newline-delimited JSON, hand-rolled
//!   encoder/parser, no serde, std only);
//! * [`fallback`] — the REST seam trait + `MockRestFallback` (records
//!   calls, configurable confirmation delay/failure, idempotency per
//!   `requestId = sessionId:seq`);
//! * [`server`] — [`server::WatchdogConfig`] (all thresholds configurable,
//!   defaults per W.3), the pure [`server::EscalationEngine`] state
//!   machine (injectable time — every method takes `now_ms`, so the W.7
//!   gates are deterministic in sim time), and the TCP
//!   [`server::WatchdogServer`] that wires engine + socket + fallback.
//!
//! Process model (W.2): one runner connection at a time; a second
//! concurrent connection is rejected immediately (split-brain guard).
//! Escalation is one-way (fail-safe): there is no automatic de-escalation;
//! observation ends on the runner's `SHUTDOWN_OK`.
//!
//! ```
//! use dte_watchdog::{WatchdogConfig, EscalationEngine, MockRestFallback};
//!
//! // The engine is a pure state machine over caller-supplied time (ms):
//! let mut eng = EscalationEngine::new(WatchdogConfig::default());
//! let mut fb = MockRestFallback::new(0);
//! eng.on_runner_connected(1_000);
//! let status = eng.on_heartbeat(1_100, &dte_watchdog::Heartbeat {
//!     session_id: "s".into(), seq: 1, sim_ts_ns: 0, regime: "flat".into(),
//!     position_raw: 0, equity_e10: 0, open_orders: 0,
//! });
//! assert_eq!(status, dte_watchdog::Status::Ok);
//! // 10 missed heartbeats (2.5 s at the 250 ms default) reach CANCEL_ALL;
//! // the ladder advances one stage per tick (stand_down first):
//! let t_silence = 1_100 + 2_500;
//! eng.tick(t_silence, &mut fb); // → STAND_DOWN stage
//! eng.tick(t_silence, &mut fb); // → CANCEL_ALL issued
//! assert_eq!(fb.total_executions(), 1, "CANCEL_ALL issued once");
//! ```

#![warn(missing_docs)]
#![deny(unsafe_code)]

pub mod fallback;
pub mod protocol;
pub mod server;

pub use fallback::{
    CommandChannelFallback, FallbackAction, LoggingFallback, MockCall, MockRestFallback,
    RestFallback,
};
pub use protocol::{
    encode_frame, parse_frame, request_id, Command, Frame, Heartbeat, ProtocolError, Status,
    FRAME_MAX_BYTES, PROTOCOL_VERSION,
};
pub use server::{
    DrillPhase, EngineEvent, EscalationEngine, StageTiming, WatchdogConfig, WatchdogServer,
};
