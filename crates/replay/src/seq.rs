//! Sequence discipline (gate 9) — monotonic tracking with marker-covered
//! gaps and on-read dedup (design R1).
//!
//! Semantics (fixed by the PR 2b contract):
//! * only events carrying `seq != 0` participate (Book/BookLarge on the
//!   current wire; Trade/RefPrice/Funding encode `seq = 0` and markers
//!   carry their jump in the payload);
//! * the first observed sequence is accepted from anywhere — an archive
//!   may legitimately start mid-stream;
//! * `seq == expected_next` — apply, advance;
//! * `seq > expected_next` without a covering marker — undeclared jump:
//!   record, apply, resynchronize (`expected_next = seq + 1`) so the rest
//!   of the stream does not cascade violations;
//! * `seq < expected_next` and `seq == last applied` — duplicate: count
//!   in [`ApplySummary::duplicates_seen`] and **skip apply** (on-read
//!   dedup, gate 8);
//! * any other backwards sequence — regression: record, skip apply (it
//!   would rewind the book), do not resynchronize;
//! * a Gap/Backpressure marker covering `[from_seq, to_seq]` advances
//!   `expected_next` to `to_seq + 1` — monotone: a rewind never lowers
//!   the tracker (a malicious marker must not reopen applied history for
//!   double-apply).

use dte_recfmt::WireEvent;

/// What the tracker decided about one observed sequence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SeqDecision {
    /// In order — apply.
    Apply,
    /// Duplicate of the last applied sequence — count and skip (R1).
    Duplicate,
    /// Backwards sequence that is not the immediate duplicate — record and
    /// skip.
    Regression,
    /// Forward jump without a covering marker — record, apply, resync.
    UndeclaredJump,
}

/// Monotonic sequence tracker.
pub(crate) struct SeqTracker {
    /// Next sequence we expect; `None` before the first observation.
    expected_next: Option<u64>,
    /// Sequence of the last applied event (dedup key, R1).
    last_applied: Option<u64>,
}

impl SeqTracker {
    pub(crate) fn new() -> SeqTracker {
        SeqTracker {
            expected_next: None,
            last_applied: None,
        }
    }

    /// Observe one sequence. Returns the decision plus the
    /// `expected_next` value as it was **before** resynchronization (the
    /// value a [`crate::SeqViolation`] should report).
    pub(crate) fn observe(&mut self, seq: u64) -> (SeqDecision, u64) {
        let Some(expected) = self.expected_next else {
            // First observation: accept any start (archives may begin
            // mid-stream), expect the next event to continue from here.
            let next = seq.saturating_add(1);
            self.expected_next = Some(next);
            self.last_applied = Some(seq);
            return (SeqDecision::Apply, next);
        };
        if seq == expected {
            self.expected_next = Some(seq.saturating_add(1));
            self.last_applied = Some(seq);
            (SeqDecision::Apply, expected)
        } else if seq > expected {
            // Undeclared jump: apply the event, resync past it.
            self.expected_next = Some(seq.saturating_add(1));
            self.last_applied = Some(seq);
            (SeqDecision::UndeclaredJump, expected)
        } else if self.last_applied == Some(seq) {
            (SeqDecision::Duplicate, expected)
        } else {
            (SeqDecision::Regression, expected)
        }
    }

    /// Advance past a Gap/Backpressure marker covering `[.., to_seq]`:
    /// the next event should arrive at `to_seq + 1`. Monotone — a marker
    /// pointing into the past never rewinds the tracker.
    pub(crate) fn advance_past_marker(&mut self, to_seq: u64) {
        let next = to_seq.saturating_add(1);
        match self.expected_next {
            Some(cur) if cur >= next => {}
            _ => self.expected_next = Some(next),
        }
    }
}

/// Wire sequence of an event: `0` when the kind carries none.
pub(crate) fn event_seq(ev: &WireEvent) -> u64 {
    match ev {
        WireEvent::Book(d) => d.seq,
        WireEvent::BookLarge(b) => b.seq,
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_sequence_accepted_from_anywhere() {
        let mut t = SeqTracker::new();
        let (d, exp) = t.observe(7);
        assert_eq!(d, SeqDecision::Apply);
        assert_eq!(exp, 8);
    }

    #[test]
    fn duplicate_is_not_a_violation_and_skips() {
        let mut t = SeqTracker::new();
        t.observe(1);
        let (d, exp) = t.observe(1);
        assert_eq!(d, SeqDecision::Duplicate);
        assert_eq!(exp, 2);
        // Tracker state untouched: the real event 2 still applies.
        let (d, _) = t.observe(2);
        assert_eq!(d, SeqDecision::Apply);
    }

    #[test]
    fn regression_is_reported_with_expected_value() {
        let mut t = SeqTracker::new();
        for s in 1..=5 {
            t.observe(s);
        }
        // seq 4 < expected 6, != last applied 5 → regression.
        let (d, exp) = t.observe(4);
        assert_eq!(d, SeqDecision::Regression);
        assert_eq!(exp, 6);
        // No resync: the in-order event 6 still applies.
        let (d, _) = t.observe(6);
        assert_eq!(d, SeqDecision::Apply);
    }

    #[test]
    fn undeclared_jump_applies_and_resyncs() {
        let mut t = SeqTracker::new();
        for s in 1..=6 {
            t.observe(s);
        }
        let (d, exp) = t.observe(12);
        assert_eq!(d, SeqDecision::UndeclaredJump);
        assert_eq!(exp, 7);
        let (d, _) = t.observe(13);
        assert_eq!(d, SeqDecision::Apply);
    }

    #[test]
    fn marker_advances_expected_to_to_seq_plus_one() {
        let mut t = SeqTracker::new();
        t.observe(12);
        t.advance_past_marker(20);
        let (d, _) = t.observe(21);
        assert_eq!(d, SeqDecision::Apply, "gap-covered jump must not violate");
    }

    #[test]
    fn marker_never_rewinds_the_tracker() {
        let mut t = SeqTracker::new();
        for s in 1..=50 {
            t.observe(s);
        }
        // Hostile marker pointing far into the past.
        t.advance_past_marker(10);
        let (d, _) = t.observe(51);
        assert_eq!(d, SeqDecision::Apply, "tracker must stay monotone");
    }

    #[test]
    fn seq_zero_events_do_not_participate() {
        assert_eq!(
            event_seq(&WireEvent::Trade(dte_core::events::Trade {
                ts: Default::default(),
                trade_id: 1,
                price: dte_core::fixed::Price::ZERO,
                qty: dte_core::fixed::Qty::ZERO,
                aggressor: None,
            })),
            0
        );
    }
}
