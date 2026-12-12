//! The watchdog's REST execution seam — the actions that make the second
//! risk line real when the runner cannot act for itself
//! (`docs/watchdog_design.md` W.3/W.5/W.8).
//!
//! ## Key hygiene (W.5)
//!
//! The fallback runs on the watchdog's OWN API-key pair (cancel/flatten
//! rights only, no withdrawal; runner keys give the watchdog nothing and
//! vice versa). Secret handling is post-gate staging work (manager,
//! III.4.3); on the dev box this seam is served by [`MockRestFallback`].
//!
//! ## Idempotency (W.3)
//!
//! Every call carries `request_id = sessionId:seq`
//! ([`crate::protocol::request_id`]). Retries MUST reuse the SAME id —
//! the venue/OMS dedupe gate (`clOrdId`) makes the repeat a no-op, which
//! is why the W.7 gate "3× FLATTEN one requestId → 1 execution" holds at
//! this seam, not just in the engine.
//!
//! ## Post-gate note (real implementation, intentionally absent)
//!
//! The signed Bybit v5 client (`POST /v5/order/cancel-all`, reduce-only
//! IOC marketable order for flatten) plugs in here as one more
//! `impl RestFallback` — with its own key pair from the manager (W.5),
//! REST-confirm parsing, and the same request-id discipline. Nothing else
//! in the watchdog changes: the engine only ever sees this trait.

use std::collections::BTreeMap;

/// Which risk action a [`MockCall`] recorded.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum FallbackAction {
    /// Cancel-all for the session.
    CancelAll,
    /// Reduce-only flatten to zero.
    Flatten,
}

impl FallbackAction {
    /// Canonical lowercase name (log/test spelling).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            FallbackAction::CancelAll => "cancel_all",
            FallbackAction::Flatten => "flatten",
        }
    }
}

/// The seam the escalation engine drives. `now_ms` is the engine's
/// (possibly simulated) clock — a real client ignores it, the mock uses
/// it for confirmation delays. Deterministic tests depend on the engine
/// never reading a wall clock behind this trait's back.
pub trait RestFallback: Send {
    /// Cancel every resting order of `session_id`. Returns `true` when
    /// the cancellation is **confirmed** (REST ack / venue state). A
    /// `false` return keeps the ladder armed: per W.3 the engine
    /// escalates to FLATTEN after the confirm timeout.
    ///
    /// # Idempotency
    /// `request_id` (`sessionId:seq`) is reused verbatim across retries;
    /// a real implementation MUST NOT mint a new id per attempt.
    fn cancel_all(&mut self, session_id: &str, request_id: &str, now_ms: u64) -> bool;

    /// Flatten `session_id` to zero (cancel + reduce-only marketable).
    /// Returns `true` when the flatten is **confirmed** (position is
    /// zero per venue state). Same idempotency discipline as
    /// [`RestFallback::cancel_all`].
    fn flatten(&mut self, session_id: &str, request_id: &str, now_ms: u64) -> bool;
}

/// One recorded fallback call (test/diagnostics view).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MockCall {
    /// Which action.
    pub action: FallbackAction,
    /// The (reused) idempotency key.
    pub request_id: String,
    /// Engine clock at the call.
    pub at_ms: u64,
    /// Whether this call returned "confirmed".
    pub confirmed: bool,
}

/// Configurable in-memory [`RestFallback`] for the mock-REST contour
/// (W.8) and the deterministic W.7 gates.
///
/// Behavior:
/// * **one execution per `request_id`** — repeats of the same id are
///   idempotent no-ops (the venue dedupe model), so N retries still count
///   as 1 execution;
/// * **confirmation delay** — a call confirms only once
///   `now_ms >= first_call_ms + confirm_delay_ms` (models staging REST
///   latency);
/// * **failure injection** — `cancel`/`flatten` can be made
///   permanently unconfirmable, driving the engine's
///   cancel-unconfirmed → FLATTEN and P0-retry paths.
#[derive(Clone, Debug, Default)]
pub struct MockRestFallback {
    confirm_delay_ms: u64,
    fail_cancel: bool,
    fail_flatten: bool,
    calls: Vec<MockCall>,
    executions: BTreeMap<String, u32>,
    first_call_ms: BTreeMap<String, u64>,
}

impl MockRestFallback {
    /// New mock with the given confirmation delay (ms); failures off.
    #[must_use]
    pub fn new(confirm_delay_ms: u64) -> MockRestFallback {
        MockRestFallback {
            confirm_delay_ms,
            ..MockRestFallback::default()
        }
    }

    /// Make `cancel_all` never confirm (builder style).
    #[must_use]
    pub fn with_fail_cancel(mut self) -> MockRestFallback {
        self.fail_cancel = true;
        self
    }

    /// Make `flatten` never confirm (builder style).
    #[must_use]
    pub fn with_fail_flatten(mut self) -> MockRestFallback {
        self.fail_flatten = true;
        self
    }

    /// All recorded calls, in call order.
    #[must_use]
    pub fn calls(&self) -> &[MockCall] {
        &self.calls
    }

    /// How many calls carried this `request_id` (retries included).
    #[must_use]
    pub fn call_count(&self, request_id: &str) -> usize {
        self.calls
            .iter()
            .filter(|c| c.request_id == request_id)
            .count()
    }

    /// Executions actually performed for `request_id` (venue-side dedupe
    /// model: ≤ 1 regardless of retries).
    #[must_use]
    pub fn executions(&self, request_id: &str) -> u32 {
        self.executions.get(request_id).copied().unwrap_or(0)
    }

    /// Total executions across all ids.
    #[must_use]
    pub fn total_executions(&self) -> u32 {
        self.executions.values().sum()
    }

    /// Whether at least one `CancelAll` call ever confirmed.
    #[must_use]
    pub fn cancel_confirmed(&self) -> bool {
        self.calls
            .iter()
            .any(|c| c.action == FallbackAction::CancelAll && c.confirmed)
    }

    /// Whether at least one `Flatten` call ever confirmed.
    #[must_use]
    pub fn flatten_confirmed(&self) -> bool {
        self.calls
            .iter()
            .any(|c| c.action == FallbackAction::Flatten && c.confirmed)
    }

    fn call(
        &mut self,
        action: FallbackAction,
        session_id: &str,
        request_id: &str,
        now_ms: u64,
    ) -> bool {
        let first = *self
            .first_call_ms
            .entry(request_id.to_string())
            .or_insert(now_ms);
        let confirmed = match action {
            FallbackAction::CancelAll => !self.fail_cancel,
            FallbackAction::Flatten => !self.fail_flatten,
        } && now_ms >= first.saturating_add(self.confirm_delay_ms);
        // Idempotency model: the venue executes the FIRST appearance of a
        // request_id only; retries are deduped no-ops.
        if !self.executions.contains_key(request_id) {
            self.executions.insert(request_id.to_string(), 1);
        }
        let _ = session_id; // the real client logs it; the mock records the id
        self.calls.push(MockCall {
            action,
            request_id: request_id.to_string(),
            at_ms: now_ms,
            confirmed,
        });
        confirmed
    }
}

impl RestFallback for MockRestFallback {
    fn cancel_all(&mut self, session_id: &str, request_id: &str, now_ms: u64) -> bool {
        self.call(FallbackAction::CancelAll, session_id, request_id, now_ms)
    }

    fn flatten(&mut self, session_id: &str, request_id: &str, now_ms: u64) -> bool {
        self.call(FallbackAction::Flatten, session_id, request_id, now_ms)
    }
}

/// Fallback used by the binary on the dev contour (no signed REST yet):
/// records every call to stderr and confirms immediately. The
/// paper-runner side of a drill does the actual work over the command
/// channel; on staging this impl is replaced by the signed client (see
/// the module docs).
#[derive(Clone, Debug, Default)]
pub struct LoggingFallback {
    calls: Vec<MockCall>,
}

impl LoggingFallback {
    /// New logging fallback.
    #[must_use]
    pub fn new() -> LoggingFallback {
        LoggingFallback::default()
    }

    /// Recorded calls (same shape as the mock — drill logs use it).
    #[must_use]
    pub fn calls(&self) -> &[MockCall] {
        &self.calls
    }
}

impl RestFallback for LoggingFallback {
    fn cancel_all(&mut self, session_id: &str, request_id: &str, now_ms: u64) -> bool {
        eprintln!(
            "dte-watchdog: REST(cancel-all) session={session_id} request_id={request_id} \
             at_ms={now_ms} [logging fallback — signed client post-gate]"
        );
        self.calls.push(MockCall {
            action: FallbackAction::CancelAll,
            request_id: request_id.to_string(),
            at_ms: now_ms,
            confirmed: true,
        });
        true
    }

    fn flatten(&mut self, session_id: &str, request_id: &str, now_ms: u64) -> bool {
        eprintln!(
            "dte-watchdog: REST(flatten) session={session_id} request_id={request_id} \
             at_ms={now_ms} [logging fallback — signed client post-gate]"
        );
        self.calls.push(MockCall {
            action: FallbackAction::Flatten,
            request_id: request_id.to_string(),
            at_ms: now_ms,
            confirmed: true,
        });
        true
    }
}

/// Dev-contour fallback for the live binary: issues the action over the
/// socket command channel (the engine does that itself) and keeps the
/// REST confirmation **open until the runner's `CMD_ACK` arrives**
/// ([`crate::EscalationEngine::on_cmd_ack`]). This is the honest v0
/// semantics: with no signed REST keys yet (W.8), the ONLY confirmation
/// that means anything is the paper runner reporting execution. On
/// staging this impl is replaced by the signed client (see the module
/// docs); a dead runner then correctly leaves the action unconfirmed →
/// the ladder's flatten/P0 stages engage.
#[derive(Clone, Debug, Default)]
pub struct CommandChannelFallback {
    calls: Vec<MockCall>,
    logged_ids: Vec<String>,
}

impl CommandChannelFallback {
    /// New fallback.
    #[must_use]
    pub fn new() -> CommandChannelFallback {
        CommandChannelFallback::default()
    }

    /// Recorded calls.
    #[must_use]
    pub fn calls(&self) -> &[MockCall] {
        &self.calls
    }
}

impl RestFallback for CommandChannelFallback {
    fn cancel_all(&mut self, session_id: &str, request_id: &str, now_ms: u64) -> bool {
        if !self.logged_ids.iter().any(|id| id == request_id) {
            self.logged_ids.push(request_id.to_string());
            eprintln!(
                "dte-watchdog: cancel-all session={session_id} request_id={request_id} \
                 at_ms={now_ms} — awaiting runner CMD_ACK (no signed REST on the dev contour)"
            );
        }
        self.calls.push(MockCall {
            action: FallbackAction::CancelAll,
            request_id: request_id.to_string(),
            at_ms: now_ms,
            confirmed: false,
        });
        false
    }

    fn flatten(&mut self, session_id: &str, request_id: &str, now_ms: u64) -> bool {
        if !self.logged_ids.iter().any(|id| id == request_id) {
            self.logged_ids.push(request_id.to_string());
            eprintln!(
                "dte-watchdog: flatten session={session_id} request_id={request_id} \
                 at_ms={now_ms} — awaiting runner CMD_ACK (no signed REST on the dev contour)"
            );
        }
        self.calls.push(MockCall {
            action: FallbackAction::Flatten,
            request_id: request_id.to_string(),
            at_ms: now_ms,
            confirmed: false,
        });
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_request_id_three_times_is_one_execution() {
        let mut fb = MockRestFallback::new(0);
        assert!(fb.flatten("s", "s:2", 1_000));
        assert!(fb.flatten("s", "s:2", 1_050));
        assert!(fb.flatten("s", "s:2", 1_100));
        assert_eq!(fb.call_count("s:2"), 3, "three retries observed");
        assert_eq!(fb.executions("s:2"), 1, "venue dedupe: one execution");
        assert_eq!(fb.total_executions(), 1);
    }

    #[test]
    fn confirmation_respects_the_delay() {
        let mut fb = MockRestFallback::new(300);
        assert!(!fb.cancel_all("s", "s:1", 1_000), "not yet delayed enough");
        assert!(!fb.cancel_all("s", "s:1", 1_200));
        assert!(fb.cancel_all("s", "s:1", 1_300), "confirmed after 300 ms");
        assert_eq!(fb.executions("s:1"), 1);
        assert_eq!(fb.calls().len(), 3);
        assert_eq!(
            fb.calls()[0],
            MockCall {
                action: FallbackAction::CancelAll,
                request_id: "s:1".into(),
                at_ms: 1_000,
                confirmed: false,
            }
        );
    }

    #[test]
    fn failure_injection_keeps_everything_unconfirmed() {
        let mut fb = MockRestFallback::new(0)
            .with_fail_cancel()
            .with_fail_flatten();
        assert!(!fb.cancel_all("s", "s:1", 10_000));
        assert!(!fb.cancel_all("s", "s:1", 99_000));
        assert!(!fb.flatten("s", "s:2", 99_000));
        assert!(!fb.cancel_confirmed());
        assert!(!fb.flatten_confirmed());
    }

    #[test]
    fn distinct_request_ids_execute_independently() {
        let mut fb = MockRestFallback::new(0);
        assert!(fb.cancel_all("s", "s:1", 100));
        assert!(fb.flatten("s", "s:2", 200));
        assert_eq!(fb.total_executions(), 2);
        assert_eq!(fb.calls()[0].action, FallbackAction::CancelAll);
        assert_eq!(fb.calls()[1].action, FallbackAction::Flatten);
    }
}
