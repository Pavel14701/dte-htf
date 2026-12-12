//! The watchdog process core: configuration, the escalation state machine
//! and the TCP server that wires it to 127.0.0.1
//! (`docs/watchdog_design.md` W.2/W.3/W.6).
//!
//! ## Escalation ladder (W.3 — defaults pinned in [`WatchdogConfig`])
//!
//! | condition (missed heartbeats) | action |
//! |---|---|
//! | ≥ 2 (500 ms) | warn log |
//! | ≥ 3 (750 ms), socket still connected | `STAND_DOWN` status → runner goes Flat itself (W.4 latch) |
//! | ≥ 10 (2.5 s) | **CANCEL_ALL** — command over the socket + its own REST seam ([`RestFallback`]), `request_id = session:seq` |
//! | ≥ 20 (5 s) or CANCEL_ALL unconfirmed for 2 s | **FLATTEN** (reduce-only marketable) |
//! | FLATTEN unconfirmed for 5 s | P0 alert + idempotent retry every 5 s (SAME request ids) |
//! | runner sent `SHUTDOWN_OK` | observation session ends |
//!
//! The ladder is **one-way** (fail-safe): heartbeats resuming never
//! de-escalate; only `SHUTDOWN_OK` ends the session. A later runner
//! reconnect inherits the escalated state (status replies stay
//! `STAND_DOWN` until the runner's explicit ack — W.4).
//!
//! ## Determinism (W.7 gates)
//!
//! [`EscalationEngine`] is a pure state machine over caller-supplied
//! `now_ms` — exactly the stress-harness time-control pattern: no wall
//! clock anywhere inside, so the gates run in sim time and are
//! deterministic. [`WatchdogServer`] is the only wall-clock consumer
//! (it feeds `now_ms` into the engine each poll).
//!
//! ## Split-brain guard (W.2)
//!
//! The server observes ONE runner connection at a time; a second
//! concurrent connection gets a `REJECT` frame and an immediate close.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::fallback::RestFallback;
use crate::protocol::{encode_frame, parse_frame, request_id, Command, Frame, Heartbeat, Status};

/// Watchdog configuration — every threshold of the W.3 ladder is
/// explicit and configurable; the defaults ARE the W.3 numbers
/// (250 ms heartbeat ⇒ 3 missed = 750 ms, 10 missed = 2.5 s,
/// 20 missed = 5 s).
#[derive(Clone, Debug)]
pub struct WatchdogConfig {
    /// TCP port on 127.0.0.1 (W.2: loopback only).
    pub listen_port: u16,
    /// Expected heartbeat cadence (ms); the ladder measures "missed" in
    /// units of this interval.
    pub heartbeat_interval_ms: u64,
    /// Missed heartbeats before the warn log (W.3: 2).
    pub warn_after_missed: u32,
    /// Missed heartbeats before `STAND_DOWN` (W.3: 3 = 750 ms).
    pub stand_down_after_missed: u32,
    /// Missed heartbeats before CANCEL_ALL (W.3: 10 = 2.5 s).
    pub cancel_all_after_missed: u32,
    /// Missed heartbeats before FLATTEN (W.3: 20 = 5 s).
    pub flatten_after_missed: u32,
    /// CANCEL_ALL unconfirmed for this long ⇒ FLATTEN (W.3: 2 s).
    pub cancel_confirm_timeout_ms: u64,
    /// FLATTEN unconfirmed for this long ⇒ P0 alert (W.3: 5 s).
    pub flatten_confirm_timeout_ms: u64,
    /// P0 retry period (W.3: every 5 s, same request ids).
    pub p0_retry_period_ms: u64,
    /// Fire drill: pause between ladder stages (W.6 drill pacing).
    pub drill_stage_gap_ms: u64,
    /// Server poll granularity: socket read timeout / engine tick period.
    pub poll_granularity_ms: u64,
}

impl Default for WatchdogConfig {
    /// The W.3 numbers (start values — "фиксируются в конфиге"; this is
    /// the config).
    fn default() -> WatchdogConfig {
        WatchdogConfig {
            listen_port: 9410,
            heartbeat_interval_ms: 250,
            warn_after_missed: 2,
            stand_down_after_missed: 3,
            cancel_all_after_missed: 10,
            flatten_after_missed: 20,
            cancel_confirm_timeout_ms: 2_000,
            flatten_confirm_timeout_ms: 5_000,
            p0_retry_period_ms: 5_000,
            drill_stage_gap_ms: 100,
            poll_granularity_ms: 20,
        }
    }
}

impl WatchdogConfig {
    /// Sim time of one stage threshold in ms (interval × missed count) —
    /// what the W.7 gates assert against.
    #[must_use]
    pub const fn stage_after_ms(&self, missed: u32) -> u64 {
        self.heartbeat_interval_ms * (missed as u64)
    }
}

/// Ladder stage (one-way: `Healthy → Warn → StandDown → CancelAll →
/// Flatten → P0`). Log/test spelling via [`EscalationEngine::stage_name`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Stage {
    Healthy,
    Warn,
    StandDown,
    CancelAll,
    Flatten,
    P0,
}

/// Drill progression (W.6): `Idle → StandDown → Cancel → Flatten →
/// Shutdown → Done`. Each phase records its own timing.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum DrillPhase {
    /// No drill running.
    #[default]
    Idle,
    /// STAND_DOWN stage of the drill.
    StandDown,
    /// CANCEL_ALL stage (retries the same request id until confirmed).
    Cancel,
    /// FLATTEN stage.
    Flatten,
    /// SHUTDOWN sent, waiting for `SHUTDOWN_OK`.
    Shutdown,
    /// Drill complete (all stage timings recorded).
    Done,
}

/// One timed ladder stage: when it fired and (for REST-backed stages)
/// when the action confirmed. The drill prints these; the W.7 gates
/// bound them ("время реакции зафиксировано", acceptance III).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StageTiming {
    /// Stage name (`stand_down` / `cancel_all` / `flatten` / `p0_alert`).
    pub stage: &'static str,
    /// Engine clock when the stage was issued.
    pub issued_at_ms: u64,
    /// Engine clock when the action confirmed (REST ack or runner
    /// `CMD_ACK`); `None` for status-only stages and unconfirmed ones.
    pub confirmed_at_ms: Option<u64>,
}

impl StageTiming {
    /// Confirmation duration in ms, if confirmed.
    #[must_use]
    pub fn duration_ms(&self) -> Option<u64> {
        self.confirmed_at_ms
            .map(|c| c.saturating_sub(self.issued_at_ms))
    }
}

/// An event the engine emitted during a tick — the server (or a test)
/// executes it. The engine itself is pure: socket and stderr live here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EngineEvent {
    /// Structured progress line (server logs it to stderr).
    Log(String),
    /// Deliver a command frame to the runner (if its socket is alive).
    SendCommand(Command),
    /// Deliver a status frame to the runner proactively (drill
    /// stand-down; regular status replies ride on heartbeat responses).
    SendStatus(Status),
    /// P0 alert (W.3): stderr now, pager integration post-gate.
    P0Alert(String),
}

/// The pure escalation state machine (see the module docs for the
/// ladder). All time enters through method parameters (`now_ms`) —
/// injectable, deterministic, sim-time-testable. The engine NEVER touches
/// the wall clock, sockets or stderr itself: callers feed time in and
/// execute the returned [`EngineEvent`]s.
#[derive(Debug)]
pub struct EscalationEngine {
    cfg: WatchdogConfig,
    /// Observed session id (from the first heartbeat); request ids are
    /// minted from it.
    session_id: Option<String>,
    stage: Stage,
    /// Last accepted heartbeat (engine clock ms). In drill mode incoming
    /// heartbeats do NOT refresh it (the drill pretends silence).
    last_hb_ms: Option<u64>,
    hb_seq: u64,
    missed: u32,
    cancel_req: Option<String>,
    flatten_req: Option<String>,
    cancel_issue_ms: Option<u64>,
    flatten_issue_ms: Option<u64>,
    cancel_confirmed: bool,
    flatten_confirmed: bool,
    last_p0_retry_ms: Option<u64>,
    req_seq: u64,
    timings: Vec<StageTiming>,
    drill: Option<DrillState>,
    /// `true` once the runner acknowledged `SHUTDOWN` (W.3 row 6).
    shutdown_complete: bool,
}

#[derive(Debug)]
struct DrillState {
    t0_ms: u64,
    phase: DrillPhase,
    /// Earliest engine time the next phase may fire (stage-gap pacing).
    next_stage_at: u64,
    shutdown_sent: bool,
}

impl EscalationEngine {
    /// New engine with the given config.
    #[must_use]
    pub fn new(cfg: WatchdogConfig) -> EscalationEngine {
        EscalationEngine {
            cfg,
            session_id: None,
            stage: Stage::Healthy,
            last_hb_ms: None,
            hb_seq: 0,
            missed: 0,
            cancel_req: None,
            flatten_req: None,
            cancel_issue_ms: None,
            flatten_issue_ms: None,
            cancel_confirmed: false,
            flatten_confirmed: false,
            last_p0_retry_ms: None,
            req_seq: 0,
            timings: Vec::new(),
            drill: None,
            shutdown_complete: false,
        }
    }

    /// The engine's config.
    #[must_use]
    pub const fn config(&self) -> &WatchdogConfig {
        &self.cfg
    }

    /// Current stage name (log/test spelling).
    #[must_use]
    pub const fn stage_name(&self) -> &'static str {
        match self.stage {
            Stage::Healthy => "healthy",
            Stage::Warn => "warn",
            Stage::StandDown => "stand_down",
            Stage::CancelAll => "cancel_all",
            Stage::Flatten => "flatten",
            Stage::P0 => "p0",
        }
    }

    /// Missed-heartbeat estimate at the last [`Self::tick`].
    #[must_use]
    pub const fn missed(&self) -> u32 {
        self.missed
    }

    /// Recorded stage timings (escalation/drill reaction data).
    #[must_use]
    pub fn timings(&self) -> &[StageTiming] {
        &self.timings
    }

    /// Current drill phase.
    #[must_use]
    pub const fn drill_phase(&self) -> DrillPhase {
        match &self.drill {
            None => DrillPhase::Idle,
            Some(d) => d.phase,
        }
    }

    /// The drill ran to completion (`SHUTDOWN_OK` received after the
    /// full ladder).
    #[must_use]
    pub fn drill_done(&self) -> bool {
        self.drill_phase() == DrillPhase::Done
    }

    /// The CANCEL_ALL request id issued by the ladder.
    #[must_use]
    pub fn cancel_request_id(&self) -> Option<&str> {
        self.cancel_req.as_deref()
    }

    /// The FLATTEN request id issued by the ladder.
    #[must_use]
    pub fn flatten_request_id(&self) -> Option<&str> {
        self.flatten_req.as_deref()
    }

    /// Whether the runner acknowledged SHUTDOWN (session over).
    #[must_use]
    pub const fn shutdown_complete(&self) -> bool {
        self.shutdown_complete
    }

    /// The runner socket connected. The heartbeat clock starts here — a
    /// runner that connects and then never speaks escalates exactly like
    /// one that stops mid-session.
    pub fn on_runner_connected(&mut self, now_ms: u64) {
        if self.last_hb_ms.is_none() {
            self.last_hb_ms = Some(now_ms);
        }
        // Escalation state is one-way: a reconnect inherits it (fail-safe).
        let _ = now_ms;
    }

    /// The runner socket died (EOF/reset). The ladder continues on the
    /// missed-heartbeat clock — a dead runner is the primary W.1 case.
    pub fn on_connection_lost(&mut self, now_ms: u64) {
        let _ = now_ms;
    }

    /// One heartbeat accepted. Returns the status to reply with (W.2).
    /// In drill mode the heartbeat does NOT refresh the silence clock
    /// (the drill escalates a live session on purpose).
    pub fn on_heartbeat(&mut self, now_ms: u64, hb: &Heartbeat) -> Status {
        if self.session_id.is_none() {
            self.session_id = Some(hb.session_id.clone());
            if self.drill.as_ref().is_some_and(|d| d.t0_ms == 0) {
                // drill armed "on first contact": start now
                self.arm_drill(now_ms);
            }
        }
        if self.drill.is_none() {
            self.last_hb_ms = Some(now_ms);
            self.missed = 0; // fresh heartbeat — the missed clock restarts
        }
        self.hb_seq = hb.seq;
        if self.stage >= Stage::StandDown {
            Status::StandDown
        } else {
            Status::Ok
        }
    }

    /// A `CMD_ACK` from the runner: the command `request_id` was
    /// executed runner-side. Counts as a confirmation signal for the
    /// matching stage (the paper contour's execution path; the real
    /// signed REST confirm is the staging path) — and is the W.6
    /// reaction datum for drills.
    pub fn on_cmd_ack(&mut self, req: &str, now_ms: u64) -> Vec<EngineEvent> {
        let mut events = Vec::new();
        if self.cancel_req.as_deref() == Some(req) && !self.cancel_confirmed {
            self.cancel_confirmed = true;
            confirm_timing(&mut self.timings, "cancel_all", now_ms);
            events.push(EngineEvent::Log(format!(
                "cancel_all {req} confirmed by runner CMD_ACK at {now_ms}"
            )));
        }
        if self.flatten_req.as_deref() == Some(req) && !self.flatten_confirmed {
            self.flatten_confirmed = true;
            confirm_timing(&mut self.timings, "flatten", now_ms);
            events.push(EngineEvent::Log(format!(
                "flatten {req} confirmed by runner CMD_ACK at {now_ms}"
            )));
        }
        events
    }

    /// `SHUTDOWN_OK` received (W.3 row 6): observation session ends; the
    /// server stops serving. Completes a running drill.
    pub fn on_shutdown_ok(&mut self, now_ms: u64) -> Vec<EngineEvent> {
        self.shutdown_complete = true;
        if let Some(d) = &mut self.drill {
            d.phase = DrillPhase::Done;
        }
        vec![EngineEvent::Log(format!(
            "SHUTDOWN_OK at {now_ms} — observation session ended"
        ))]
    }

    /// Advance the ladder (or the drill) to `now_ms`, executing REST
    /// fallback actions through `fb`. Returns the events to dispatch.
    /// One stage advance per call keeps per-stage timings clean.
    ///
    /// The ladder arms on the runner CONNECTION (not on the first
    /// heartbeat): a runner that connects and then never speaks is the
    /// W.1 machine-hang case and escalates exactly like one that stops
    /// mid-session. Request ids minted before the first heartbeat use
    /// the `unknown` session label (the heartbeat supplies the real id).
    pub fn tick(&mut self, now_ms: u64, fb: &mut dyn RestFallback) -> Vec<EngineEvent> {
        if self.shutdown_complete || self.last_hb_ms.is_none() {
            return Vec::new();
        }
        if self.drill.is_some() {
            return self.drill_tick(now_ms, fb);
        }
        let Some(origin) = self.last_hb_ms else {
            return Vec::new();
        };
        let missed = if now_ms > origin {
            u32::try_from((now_ms - origin) / self.cfg.heartbeat_interval_ms.max(1))
                .unwrap_or(u32::MAX)
        } else {
            0
        };
        self.missed = missed;
        // One-way ladder, one step per tick (fail-safe: never de-escalate).
        match self.stage {
            Stage::Healthy | Stage::Warn if missed >= self.cfg.stand_down_after_missed => {
                self.stage = Stage::StandDown;
                self.timings.push(StageTiming {
                    stage: "stand_down",
                    issued_at_ms: now_ms,
                    confirmed_at_ms: None,
                });
                vec![
                    EngineEvent::Log(format!(
                        "escalate: stand_down (missed {missed}) — status replies now STAND_DOWN"
                    )),
                    EngineEvent::SendStatus(Status::StandDown),
                ]
            }
            Stage::Healthy if missed >= self.cfg.warn_after_missed => {
                self.stage = Stage::Warn;
                vec![EngineEvent::Log(format!(
                    "warn: {missed} missed heartbeats (stage warn)"
                ))]
            }
            Stage::Warn => Vec::new(),
            Stage::StandDown if missed >= self.cfg.cancel_all_after_missed => {
                let ev = self.issue_cancel(now_ms, fb);
                self.stage = Stage::CancelAll;
                ev
            }
            Stage::CancelAll => {
                let cancel_timed_out = !self.cancel_confirmed
                    && self.cancel_issue_ms.is_some_and(|t| {
                        now_ms.saturating_sub(t) >= self.cfg.cancel_confirm_timeout_ms
                    });
                if missed >= self.cfg.flatten_after_missed || cancel_timed_out {
                    let ev = self.issue_flatten(now_ms, fb);
                    self.stage = Stage::Flatten;
                    ev
                } else {
                    Vec::new()
                }
            }
            Stage::Flatten => {
                let flatten_timed_out = !self.flatten_confirmed
                    && self.flatten_issue_ms.is_some_and(|t| {
                        now_ms.saturating_sub(t) >= self.cfg.flatten_confirm_timeout_ms
                    });
                if flatten_timed_out {
                    let ev = self.enter_p0(now_ms, fb);
                    self.stage = Stage::P0;
                    ev
                } else {
                    Vec::new()
                }
            }
            Stage::P0 => {
                let due = self
                    .last_p0_retry_ms
                    .is_none_or(|t| now_ms.saturating_sub(t) >= self.cfg.p0_retry_period_ms);
                if due {
                    self.p0_retry(now_ms, fb)
                } else {
                    Vec::new()
                }
            }
            // (Healthy below both thresholds / StandDown before the
            // cancel threshold: nothing to do this tick.)
            _ => Vec::new(),
        }
    }

    // -- normal ladder helpers -------------------------------------------

    /// The session label for request-id minting (`unknown` before the
    /// first heartbeat supplies the real session id).
    fn session_label(&self) -> String {
        self.session_id
            .clone()
            .unwrap_or_else(|| "unknown".to_string())
    }

    fn issue_cancel(&mut self, now_ms: u64, fb: &mut dyn RestFallback) -> Vec<EngineEvent> {
        let session = self.session_label();
        self.req_seq += 1;
        let id = request_id(&session, self.req_seq);
        let confirmed = fb.cancel_all(&session, &id, now_ms);
        self.cancel_req = Some(id.clone());
        self.cancel_issue_ms = Some(now_ms);
        self.cancel_confirmed = confirmed;
        self.timings.push(StageTiming {
            stage: "cancel_all",
            issued_at_ms: now_ms,
            confirmed_at_ms: confirmed.then_some(now_ms),
        });
        let mut events = vec![
            EngineEvent::Log(format!(
                "escalate: cancel_all (missed {}): request_id={id} rest_confirmed={confirmed}",
                self.missed
            )),
            EngineEvent::SendCommand(Command::CancelAll { request_id: id }),
        ];
        if confirmed {
            events.push(EngineEvent::Log(format!(
                "cancel_all confirmed by REST at {now_ms}"
            )));
        }
        events
    }

    fn issue_flatten(&mut self, now_ms: u64, fb: &mut dyn RestFallback) -> Vec<EngineEvent> {
        let session = self.session_label();
        self.req_seq += 1;
        let id = request_id(&session, self.req_seq);
        let confirmed = fb.flatten(&session, &id, now_ms);
        self.flatten_req = Some(id.clone());
        self.flatten_issue_ms = Some(now_ms);
        self.flatten_confirmed = confirmed;
        self.timings.push(StageTiming {
            stage: "flatten",
            issued_at_ms: now_ms,
            confirmed_at_ms: confirmed.then_some(now_ms),
        });
        let mut events = vec![
            EngineEvent::Log(format!(
                "escalate: flatten (missed {}): request_id={id} rest_confirmed={confirmed}",
                self.missed
            )),
            EngineEvent::SendCommand(Command::Flatten { request_id: id }),
        ];
        if confirmed {
            events.push(EngineEvent::Log(format!(
                "flatten confirmed by REST at {now_ms}"
            )));
        }
        events
    }

    fn enter_p0(&mut self, now_ms: u64, fb: &mut dyn RestFallback) -> Vec<EngineEvent> {
        let mut events = vec![EngineEvent::P0Alert(format!(
            "flatten {} unconfirmed for {} ms — alerting operator, retrying every {} ms",
            self.flatten_req.as_deref().unwrap_or("?"),
            self.cfg.flatten_confirm_timeout_ms,
            self.cfg.p0_retry_period_ms,
        ))];
        events.extend(self.p0_retry(now_ms, fb));
        self.timings.push(StageTiming {
            stage: "p0_alert",
            issued_at_ms: now_ms,
            confirmed_at_ms: None,
        });
        events
    }

    fn p0_retry(&mut self, now_ms: u64, fb: &mut dyn RestFallback) -> Vec<EngineEvent> {
        self.last_p0_retry_ms = Some(now_ms);
        let session = self.session_label();
        // The retry itself is always logged (W.3: retry every 5 s) — a
        // silent retry would hide the alert state from the ops log.
        let mut events = vec![EngineEvent::Log(format!(
            "p0 idempotent retry at {now_ms} (same request ids)"
        ))];
        if let Some(id) = self.cancel_req.clone() {
            if !self.cancel_confirmed && fb.cancel_all(&session, &id, now_ms) {
                self.cancel_confirmed = true;
                confirm_timing(&mut self.timings, "cancel_all", now_ms);
                events.push(EngineEvent::Log(format!(
                    "cancel_all {id} confirmed on P0 retry at {now_ms}"
                )));
            }
        }
        if let Some(id) = self.flatten_req.clone() {
            if !self.flatten_confirmed && fb.flatten(&session, &id, now_ms) {
                self.flatten_confirmed = true;
                confirm_timing(&mut self.timings, "flatten", now_ms);
                events.push(EngineEvent::Log(format!(
                    "flatten {id} confirmed on P0 retry at {now_ms}"
                )));
            }
        }
        events
    }

    // -- fire drill (W.6) -------------------------------------------------

    /// CANCEL_ALL issued, unconfirmed, and past the W.3 confirm timeout
    /// (the drill escalates to flatten on this condition).
    fn cancel_stuck(&self, now_ms: u64) -> bool {
        !self.cancel_confirmed
            && self
                .cancel_issue_ms
                .is_some_and(|t| now_ms.saturating_sub(t) >= self.cfg.cancel_confirm_timeout_ms)
    }

    /// Arm the fire drill to start at `t0_ms` regardless of heartbeat
    /// freshness: the full W.3 ladder (stand_down → cancel_all → flatten
    /// → shutdown) is executed against the live session, each stage
    /// timed ([`Self::timings`]; gates: cancel ≤ 2 s, flatten ≤ 5 s per
    /// W.6). `t0_ms == 0` means "arm on the first heartbeat".
    pub fn arm_drill(&mut self, t0_ms: u64) {
        self.drill = Some(DrillState {
            t0_ms,
            phase: DrillPhase::StandDown,
            next_stage_at: t0_ms,
            shutdown_sent: false,
        });
        if t0_ms > 0 {
            self.stage = Stage::StandDown; // status replies go STAND_DOWN
        }
    }

    fn drill_tick(&mut self, now_ms: u64, fb: &mut dyn RestFallback) -> Vec<EngineEvent> {
        // Snapshot the drill state (Copy fields) to keep `self` free for
        // the issue/retry helpers below.
        let (t0, phase, next_stage_at, shutdown_sent) = {
            let d = match self.drill.as_ref() {
                Some(d) => (d.t0_ms, d.phase, d.next_stage_at, d.shutdown_sent),
                None => return Vec::new(),
            };
            d
        };
        let gap = self.cfg.drill_stage_gap_ms;
        match phase {
            DrillPhase::Idle | DrillPhase::Done => Vec::new(),
            DrillPhase::StandDown => {
                self.set_drill_phase(DrillPhase::Cancel, now_ms.saturating_add(gap));
                self.timings.push(StageTiming {
                    stage: "stand_down",
                    issued_at_ms: now_ms,
                    confirmed_at_ms: None,
                });
                vec![
                    EngineEvent::Log(format!(
                        "drill t+{}ms: STAND_DOWN (paper runner latches Flat, W.4)",
                        now_ms - t0
                    )),
                    EngineEvent::SendCommand(Command::Drill),
                    EngineEvent::SendStatus(Status::StandDown),
                ]
            }
            DrillPhase::Cancel => {
                if self.cancel_req.is_none() {
                    let mut ev = self.issue_cancel(now_ms, fb);
                    ev.insert(
                        0,
                        EngineEvent::Log(format!("drill t+{}ms: cancel_all issued", now_ms - t0)),
                    );
                    if self.cancel_confirmed {
                        self.set_drill_phase(DrillPhase::Flatten, now_ms.saturating_add(gap));
                    }
                    ev
                } else if self.cancel_confirmed {
                    self.set_drill_phase(DrillPhase::Flatten, now_ms.saturating_add(gap));
                    Vec::new()
                } else if self.cancel_stuck(now_ms) {
                    // W.3: cancel unconfirmed for the confirm timeout →
                    // flatten anyway (the drill keeps every stage timed).
                    self.set_drill_phase(DrillPhase::Flatten, now_ms.saturating_add(gap));
                    vec![EngineEvent::Log(format!(
                        "drill: cancel_all unconfirmed for {} ms — escalating to flatten",
                        self.cfg.cancel_confirm_timeout_ms
                    ))]
                } else if now_ms >= next_stage_at {
                    // idempotent retry, SAME request id, until confirmed
                    let session = self.session_label();
                    let id = self.cancel_req.clone().unwrap_or_default();
                    if fb.cancel_all(&session, &id, now_ms) {
                        self.cancel_confirmed = true;
                        confirm_timing(&mut self.timings, "cancel_all", now_ms);
                        self.set_drill_phase(DrillPhase::Flatten, now_ms.saturating_add(gap));
                        vec![EngineEvent::Log(format!(
                            "drill: cancel_all {id} confirmed at t+{}ms",
                            now_ms - t0
                        ))]
                    } else {
                        Vec::new()
                    }
                } else {
                    Vec::new()
                }
            }
            DrillPhase::Flatten => {
                if self.flatten_req.is_none() {
                    let mut ev = self.issue_flatten(now_ms, fb);
                    ev.insert(
                        0,
                        EngineEvent::Log(format!("drill t+{}ms: flatten issued", now_ms - t0)),
                    );
                    if self.flatten_confirmed {
                        self.set_drill_phase(DrillPhase::Shutdown, now_ms);
                    }
                    ev
                } else if self.flatten_confirmed {
                    self.set_drill_phase(DrillPhase::Shutdown, now_ms);
                    Vec::new()
                } else if now_ms >= next_stage_at {
                    let session = self.session_label();
                    let id = self.flatten_req.clone().unwrap_or_default();
                    if fb.flatten(&session, &id, now_ms) {
                        self.flatten_confirmed = true;
                        confirm_timing(&mut self.timings, "flatten", now_ms);
                        self.set_drill_phase(DrillPhase::Shutdown, now_ms);
                        vec![EngineEvent::Log(format!(
                            "drill: flatten {id} confirmed at t+{}ms",
                            now_ms - t0
                        ))]
                    } else {
                        Vec::new()
                    }
                } else {
                    Vec::new()
                }
            }
            DrillPhase::Shutdown => {
                if shutdown_sent {
                    Vec::new()
                } else {
                    if let Some(d) = self.drill.as_mut() {
                        d.shutdown_sent = true;
                    }
                    vec![
                        EngineEvent::Log(format!(
                            "drill t+{}ms: ladder complete — SHUTDOWN sent (runner answers \
                             SHUTDOWN_OK)",
                            now_ms - t0
                        )),
                        EngineEvent::SendCommand(Command::Shutdown),
                    ]
                }
            }
        }
    }

    fn set_drill_phase(&mut self, phase: DrillPhase, next_stage_at: u64) {
        if let Some(d) = self.drill.as_mut() {
            d.phase = phase;
            d.next_stage_at = next_stage_at;
        }
    }
}

fn confirm_timing(timings: &mut [StageTiming], stage: &str, at_ms: u64) {
    for t in timings.iter_mut().rev() {
        if t.stage == stage && t.confirmed_at_ms.is_none() {
            t.confirmed_at_ms = Some(at_ms);
            return;
        }
    }
}

/// Wall-clock ms (unix epoch) — the ONLY clock the server reads, fed
/// into the pure engine.
fn unix_ms_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Write one frame as a newline-terminated JSON line.
fn write_frame(stream: &mut TcpStream, frame: &Frame) -> io::Result<()> {
    let mut wire = encode_frame(frame);
    wire.push('\n');
    stream.write_all(wire.as_bytes())
}

/// The TCP watchdog server (W.2): accepts ONE runner connection on
/// 127.0.0.1, rejects concurrent second connections (split-brain guard),
/// reads heartbeat frames, ticks the pure [`EscalationEngine`] each poll
/// and dispatches its events (socket commands/status, stderr logs, REST
/// fallback). Logs to stderr — the watchdog is not a hot path (plain
/// `eprintln!` per the contract).
pub struct WatchdogServer {
    cfg: WatchdogConfig,
    fallback: Box<dyn RestFallback>,
    engine: EscalationEngine,
    listener: TcpListener,
    stop: Option<Arc<AtomicBool>>,
    /// Partial frame bytes from the runner (newline framing).
    inbuf: Vec<u8>,
}

impl WatchdogServer {
    /// Bind on 127.0.0.1:`cfg.listen_port`. Port 0 picks a free port
    /// (tests) — read it back with [`Self::local_addr`].
    ///
    /// # Errors
    /// Socket bind errors are returned as-is.
    pub fn bind(
        cfg: WatchdogConfig,
        fallback: Box<dyn RestFallback>,
    ) -> io::Result<WatchdogServer> {
        let listener = TcpListener::bind(("127.0.0.1", cfg.listen_port))?;
        listener.set_nonblocking(true)?;
        let engine = EscalationEngine::new(cfg.clone());
        Ok(WatchdogServer {
            cfg,
            fallback,
            engine,
            listener,
            stop: None,
            inbuf: Vec::new(),
        })
    }

    /// The bound address (port resolution for port-0 binds).
    ///
    /// # Errors
    /// Forwarded from `TcpListener::local_addr`.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Cooperative stop: set the flag to end [`Self::serve`] cleanly
    /// (tests stop their server threads this way).
    pub fn set_stop_flag(&mut self, stop: Arc<AtomicBool>) {
        self.stop = Some(stop);
    }

    /// Engine access (the binary arms the drill through this seam).
    #[must_use]
    pub const fn engine_mut(&mut self) -> &mut EscalationEngine {
        &mut self.engine
    }

    /// Serve until the session ends (`SHUTDOWN_OK`), the stop flag is
    /// set, or a fatal socket error occurs.
    ///
    /// # Errors
    /// Fatal accept errors propagate.
    pub fn serve(&mut self) -> io::Result<()> {
        let poll = Duration::from_millis(self.cfg.poll_granularity_ms.max(1));
        let mut runner: Option<TcpStream> = None;
        loop {
            if self
                .stop
                .as_ref()
                .is_some_and(|s| s.load(Ordering::Relaxed))
            {
                eprintln!("dte-watchdog: stop flag — leaving serve loop");
                return Ok(());
            }
            // Accept phase — split-brain guard: while a runner is being
            // observed, any second connection is rejected immediately
            // (W.2).
            match self.listener.accept() {
                Ok((mut stream, _)) => {
                    if runner.is_some() {
                        eprintln!("dte-watchdog: second connection rejected (split-brain guard)");
                        let _ = write_frame(
                            &mut stream,
                            &Frame::Reject {
                                reason: "watchdog already observes a runner connection".into(),
                            },
                        );
                        let _ = stream.shutdown(std::net::Shutdown::Both);
                    } else {
                        stream.set_nonblocking(false)?;
                        stream.set_nodelay(true)?;
                        stream.set_read_timeout(Some(poll))?;
                        eprintln!("dte-watchdog: runner connected");
                        self.engine.on_runner_connected(unix_ms_now());
                        self.inbuf.clear();
                        runner = Some(stream);
                    }
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) => {}
                Err(e) => return Err(e),
            }

            // Read phase: drain available frames from the runner.
            if let Some(sock) = runner.as_mut() {
                let mut chunk = [0u8; 2048];
                match sock.read(&mut chunk) {
                    Ok(0) => {
                        eprintln!("dte-watchdog: runner connection closed (EOF)");
                        self.engine.on_connection_lost(unix_ms_now());
                        runner = None;
                    }
                    Ok(n) => {
                        self.inbuf.extend_from_slice(&chunk[..n]);
                        self.drain_runner_frames(sock);
                    }
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::WouldBlock
                                | io::ErrorKind::TimedOut
                                | io::ErrorKind::Interrupted
                        ) => {}
                    Err(e) => {
                        eprintln!("dte-watchdog: runner read error: {e}");
                        self.engine.on_connection_lost(unix_ms_now());
                        runner = None;
                    }
                }
            } else {
                // No runner: the accept above is non-blocking — pace the
                // loop (with a runner, the blocking read timeout paces).
                std::thread::sleep(poll);
            }

            // Engine phase: advance the ladder, dispatch its events.
            let now = unix_ms_now();
            let events = self.engine.tick(now, &mut *self.fallback);
            for ev in events {
                match ev {
                    EngineEvent::Log(line) => eprintln!("dte-watchdog: {line}"),
                    EngineEvent::P0Alert(text) => {
                        eprintln!("dte-watchdog: P0 ALERT: {text}");
                    }
                    EngineEvent::SendCommand(cmd) => {
                        if let Some(sock) = runner.as_mut() {
                            if let Err(e) = write_frame(sock, &Frame::Command(cmd)) {
                                eprintln!("dte-watchdog: command send failed: {e}");
                            }
                        } else {
                            eprintln!(
                                "dte-watchdog: CANCEL_ALL/FLATTEN command undeliverable \
                                 (no runner connection) — the REST seam carries the action"
                            );
                        }
                    }
                    EngineEvent::SendStatus(st) => {
                        if let Some(sock) = runner.as_mut() {
                            if let Err(e) = write_frame(sock, &Frame::Status(st)) {
                                eprintln!("dte-watchdog: status send failed: {e}");
                            }
                        }
                    }
                }
            }
            if self.engine.shutdown_complete() {
                eprintln!("dte-watchdog: session complete — exiting serve loop");
                return Ok(());
            }
        }
    }

    /// Parse every complete newline-terminated frame in [`Self::inbuf`],
    /// handle it, and drop the consumed bytes.
    fn drain_runner_frames(&mut self, sock: &mut TcpStream) {
        let mut scan = 0usize;
        loop {
            let Some(rel) = self.inbuf[scan..].iter().position(|&b| b == b'\n') else {
                break;
            };
            let end = scan + rel;
            let line = String::from_utf8_lossy(&self.inbuf[scan..end])
                .trim_end_matches('\r')
                .to_string();
            scan = end + 1;
            match parse_frame(&line) {
                Ok(frame) => self.handle_frame(frame, sock),
                Err(e) => eprintln!("dte-watchdog: bad frame {e:?}: {line:?}"),
            }
        }
        self.inbuf.drain(..scan);
    }

    fn handle_frame(&mut self, frame: Frame, sock: &mut TcpStream) {
        let now = unix_ms_now();
        match frame {
            Frame::Heartbeat(hb) => {
                let status = self.engine.on_heartbeat(now, &hb);
                if let Err(e) = write_frame(sock, &Frame::Status(status)) {
                    eprintln!("dte-watchdog: status send failed: {e}");
                }
            }
            Frame::CmdAck { request_id } => {
                let events = self.engine.on_cmd_ack(&request_id, now);
                self.dispatch_events(events, Some(sock));
            }
            Frame::ShutdownOk => {
                let events = self.engine.on_shutdown_ok(now);
                self.dispatch_events(events, Some(sock));
            }
            other => {
                eprintln!(
                    "dte-watchdog: ignoring unexpected frame {} from runner",
                    other.type_tag()
                );
            }
        }
    }

    fn dispatch_events(&mut self, events: Vec<EngineEvent>, mut sock: Option<&mut TcpStream>) {
        for ev in events {
            match ev {
                EngineEvent::Log(line) => eprintln!("dte-watchdog: {line}"),
                EngineEvent::P0Alert(text) => {
                    eprintln!("dte-watchdog: P0 ALERT: {text}");
                }
                EngineEvent::SendCommand(cmd) => match sock.as_deref_mut() {
                    Some(s) => {
                        if let Err(e) = write_frame(s, &Frame::Command(cmd)) {
                            eprintln!("dte-watchdog: command send failed: {e}");
                        }
                    }
                    None => eprintln!(
                        "dte-watchdog: command undeliverable (no runner connection) — \
                         the REST seam carries the action"
                    ),
                },
                EngineEvent::SendStatus(st) => {
                    if let Some(s) = sock.as_deref_mut() {
                        if let Err(e) = write_frame(s, &Frame::Status(st)) {
                            eprintln!("dte-watchdog: status send failed: {e}");
                        }
                    }
                }
            }
        }
    }
}
