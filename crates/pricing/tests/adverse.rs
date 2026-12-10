//! P6 gates — P5 adverse-selection correction.
//!
//! * `adverse_widens_on_negative_markout` — synthetic scenario from the
//!   gate table: a fill right before a price drop ⇒ negative mark-out ⇒
//!   the quote-width multiplier exceeds 1;
//! * `adverse_hysteresis` — the multiplier returns to 1.0 only when the
//!   mean over the latest-M fills is back above the threshold.

use dte_pricing::{AdverseCorrection, AdverseState};

/// Gate-table scenario: quoting happily with positive mark-outs, then one
/// fill immediately before a price drop (mark-out < 0) drags the rolling
/// mean below the threshold → widening kicks in.
#[test]
fn adverse_widens_on_negative_markout() {
    let mut st = AdverseState::new(AdverseCorrection {
        window: 4,
        ..AdverseCorrection::default()
    });
    for v in [1.0, 0.5, 0.8] {
        st.record_fill_markout(v);
    }
    assert_eq!(st.multiplier(), 1.0, "positive mark-outs ⇒ neutral width");
    // fill just before a 3-raw drop: mark-out = (mid_{t+Δ} − fill)·side < 0
    st.record_fill_markout(-5.0);
    let m = st.multiplier();
    assert!(m > 1.0, "negative mean mark-out must widen (got {m})");
    assert_eq!(m, 1.5, "contract default adverse multiplier");
    // window 4 slides the old positives out; the −5.0 keeps the mean
    // negative while it is inside the latest-M window
    for _ in 0..3 {
        st.record_fill_markout(0.0);
    }
    assert_eq!(
        st.multiplier(),
        1.5,
        "stale negative still dominates the window"
    );
    // one more zero evicts −5.0 entirely: latest = [0, 0, 0, 0], mean 0 →
    // neutral (adverse rule is strictly mean < threshold)
    st.record_fill_markout(0.0);
    assert_eq!(st.multiplier(), 1.0);
}

/// The multiplier is sticky: isolated positives don't flip it back — the
/// mean over the **latest M** fills must cross above the threshold.
#[test]
fn adverse_hysteresis() {
    let mut st = AdverseState::new(AdverseCorrection {
        window: 5,
        ..AdverseCorrection::default()
    });
    // 5 negative fills → adverse
    for _ in 0..5 {
        st.record_fill_markout(-1.0);
    }
    assert_eq!(st.multiplier(), 1.5);
    // two positives: mean = (−5+2)/5 = −0.6 < 0 → STILL adverse (no flip)
    st.record_fill_markout(1.0);
    st.record_fill_markout(1.0);
    assert_eq!(
        st.multiplier(),
        1.5,
        "hysteresis: partial recovery must not flip"
    );
    // one more positive: mean = 0 → neutral (mean < 0 is the adverse rule)
    st.record_fill_markout(1.0);
    assert_eq!(st.multiplier(), 1.0);
    // and a fully-recovered window stays neutral
    st.record_fill_markout(1.0);
    st.record_fill_markout(1.0);
    assert_eq!(st.multiplier(), 1.0);

    // window eviction: old negatives fall out entirely
    let mut st = AdverseState::new(AdverseCorrection {
        window: 5,
        ..AdverseCorrection::default()
    });
    for _ in 0..5 {
        st.record_fill_markout(-1.0);
    }
    assert_eq!(st.multiplier(), 1.5);
    for _ in 0..5 {
        st.record_fill_markout(1.0);
    }
    assert_eq!(
        st.multiplier(),
        1.0,
        "latest-M window means the stale negatives no longer count"
    );
    assert_eq!(st.markouts.len(), 5);
}
