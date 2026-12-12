//! Property-based and stress gates for the OMS ledger (`HTF_PLAN` III.2:
//! «Property-based тесты OMS: позиция = сумма fills; нет двух активных с
//! одним clOrdId; cancel после fill не меняет позицию»).
//!
//! Round-2 additions: the incremental open-order counter must equal the
//! scan after **every** event (R2.1a), and explicit `gc` (R2.1b) must
//! keep the counter exact, evict only old terminal orders, and follow the
//! documented idempotency-window tradeoff (an evicted clOrdId is
//! re-placeable — the venue dedups too).
//!
//! Run locally for the full gate:
//! ```sh
//! DTE_PROPTEST_CASES=100000 CARGO_TARGET_DIR=target-5b cargo test -p dte-oms --test oms_gates
//! ```
//! CI runs the default (256) on every push; the 10⁵ gate is nightly.

use std::collections::BTreeSet;

use dte_core::book::Side;
use dte_oms::{IdempotencyGuard, OmsError, Order, OrderLedger, OrderStatus};
use proptest::prelude::*;

/// Case count configurable via env (CI nightly sets 100000) — same
/// convention as `dte-core/tests/invariants.rs`.
fn cases() -> u32 {
    std::env::var("DTE_PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(256)
}

/// Retention window for the `Op::Gc` events (in op-clock ticks): orders
/// created less than this many ticks ago are "recent".
const GC_RETAIN: i64 = 16;

/// Random event stream against the ledger.
#[derive(Debug, Clone)]
enum Op {
    /// Fresh order (unique clOrdId).
    Place {
        side_bid: bool,
        price: i64,
        qty: i64,
    },
    /// Replay an existing clOrdId — the send-timeout retry path; the
    /// ledger must answer `DuplicateClOrdId` while it tracks the order,
    /// and re-accept only after gc evicted it (the documented tradeoff).
    DuplicatePlace(usize),
    Ack(usize),
    PartialFill(usize, i64),
    /// Complete the remaining qty (legal only after a partial).
    Fill(usize),
    Cancel(usize),
    Reject(usize),
    /// Retention sweep: evict terminal orders (and guard reservations)
    /// created before `now − GC_RETAIN` from ledger and guard in lockstep.
    Gc,
}

fn ops_strategy() -> impl Strategy<Value = Vec<Op>> {
    let op = prop_oneof![
        3 => (any::<bool>(), 1i64..4096, 1i64..4096)
            .prop_map(|(side_bid, price, qty)| Op::Place { side_bid, price, qty }),
        1 => (0usize..32usize).prop_map(Op::DuplicatePlace),
        3 => (0usize..32usize).prop_map(Op::Ack),
        4 => (0usize..32usize, 1i64..512i64).prop_map(|(i, q)| Op::PartialFill(i, q)),
        2 => (0usize..32usize).prop_map(Op::Fill),
        3 => (0usize..32usize).prop_map(Op::Cancel),
        1 => (0usize..32usize).prop_map(Op::Reject),
        1 => Just(Op::Gc),
    ];
    proptest::collection::vec(op, 1..256)
}

/// Shadow model: what the books *should* say, maintained independently of
/// the ledger's transition machine. Entries are dropped by `Op::Gc` in
/// lockstep with the ledger's evictions (retention is by `created`).
#[derive(Debug, Clone)]
struct Shadow {
    clordid: String,
    qty: i64,
    filled: i64,
    /// Op-clock stamp of the place (the ledger's `created_at_ns`).
    created: i64,
}

/// Pick a tracked id for an op index (modulo wrap → mostly-valid streams
/// that still produce plenty of off-table transitions to reject).
fn pick(ids: &[u64], i: usize) -> Option<u64> {
    if ids.is_empty() {
        None
    } else {
        Some(ids[i % ids.len()])
    }
}

proptest! {
    #![proptest_config(proptest::test_runner::Config {
        cases: cases(),
        max_shrink_iters: 10_000,
        ..proptest::test_runner::Config::default()
    })]

    /// 11. Random op sequences: no panic, structural invariants hold after
    /// every event, and the plan-mandated properties hold:
    /// * position = sum of fills (shadow vs ledger, after every op);
    /// * no two open orders share a clOrdId;
    /// * a cancel that lost against a fill (`AlreadyFilled`) never moves
    ///   the position;
    /// * R2.1a: the incremental `total_open()` equals the scan always;
    /// * R2.1b: `gc` evicts only old terminal orders (counter stays exact,
    ///   survivors keep their guard reservations, evicted clOrdIds become
    ///   re-placeable).
    #[test]
    fn order_ledger_proptest(ops in ops_strategy()) {
        let mut led = OrderLedger::new();
        let mut guard = IdempotencyGuard::new();
        let mut ids: Vec<u64> = Vec::new();
        let mut shadow: Vec<Shadow> = Vec::new();
        let mut seq: u64 = 0;
        let mut n_placed: usize = 0;
        let mut last_cutoff: i64 = i64::MIN;

        for op in ops {
            match op {
                Op::Place { side_bid, price, qty } => {
                    seq += 1;
                    let clordid = format!("ord-{seq}");
                    prop_assert!(guard.check_and_insert(&clordid, seq as i64), "guard handed out a duplicate id");
                    let id = led
                        .place(Order::new(
                            clordid.clone(),
                            if side_bid { Side::Bid } else { Side::Ask },
                            price,
                            qty,
                            seq as i64,
                        ))
                        .expect("generated places are valid");
                    prop_assert_eq!(id as u64, led.stats().placed, "ids are monotone from 1 (never recycled)");
                    ids.push(id);
                    n_placed += 1;
                    shadow.push(Shadow { clordid, qty, filled: 0, created: seq as i64 });
                }
                Op::DuplicatePlace(i) => {
                    if shadow.is_empty() {
                        continue;
                    }
                    let s = &shadow[i % shadow.len()];
                    let tracked = led.id_by_clordid(&s.clordid).is_some();
                    let dup = led.place(Order::new(
                        s.clordid.clone(),
                        Side::Bid,
                        100,
                        s.qty,
                        0,
                    ));
                    if tracked {
                        prop_assert_eq!(dup, Err(OmsError::DuplicateClOrdId));
                        prop_assert!(led.stats().duplicate_clordid >= 1);
                        prop_assert_eq!(led.len(), shadow.len(), "no phantom order from the retry");
                    } else {
                        // the key was gc-evicted: re-accepted as a fresh
                        // order (the documented idempotency-window
                        // tradeoff — the venue dedups on its side)
                        prop_assert!(!guard.seen(&s.clordid), "evicted key must have left the guard");
                        seq += 1;
                        let id = led.place(Order::new(
                            s.clordid.clone(),
                            Side::Bid,
                            100,
                            s.qty,
                            seq as i64, // fresh creation stamp on the op clock
                        )).expect("evicted clOrdId is re-placeable");
                        prop_assert_eq!(id, led.stats().placed);
                        prop_assert!(guard.check_and_insert(&s.clordid, seq as i64), "re-reservation must succeed");
                        ids.push(id);
                        n_placed += 1;
                        shadow.push(Shadow { clordid: s.clordid.clone(), qty: s.qty, filled: 0, created: seq as i64 });
                    }
                }
                Op::Ack(i) => {
                    if let Some(id) = pick(&ids, i) {
                        let was = led.get(id).unwrap().status;
                        let res = led.on_ack(id);
                        match res {
                            Ok(()) => {
                                prop_assert_eq!(was, OrderStatus::PendingNew);
                                prop_assert_eq!(led.get(id).unwrap().status, OrderStatus::New);
                            }
                            Err(OmsError::InvalidTransition { from, .. }) => prop_assert_eq!(from, was),
                            other => prop_assert!(false, "unexpected ack outcome {:?}", other),
                        }
                    }
                }
                Op::PartialFill(i, q) => {
                    if let Some(id) = pick(&ids, i) {
                        let idx = i % shadow.len();
                        let s = &mut shadow[idx];
                        let filled_before = s.filled;
                        let res = led.on_partial_fill(id, q);
                        match res {
                            Ok(()) => {
                                // R2.2: also legal from PendingNew (the
                                // venue's fill can beat the ack); the
                                // status equality assert below covers both
                                // the PartialFill and the Filled outcome
                                s.filled += q;
                                let o = led.get(id).unwrap();
                                prop_assert_eq!(o.filled_qty_raw, s.filled);
                                prop_assert_eq!(
                                    o.status,
                                    if s.filled == s.qty { OrderStatus::Filled } else { OrderStatus::PartialFill }
                                );
                            }
                            Err(OmsError::Overfill { .. }) => {
                                // rejected before mutation — shadow stays
                                prop_assert_eq!(led.get(id).unwrap().filled_qty_raw, s.filled);
                            }
                            Err(OmsError::AlreadyFilled) => {
                                // duplicate terminal fill: counted, position stands
                                prop_assert_eq!(s.filled, s.qty);
                                prop_assert_eq!(led.get(id).unwrap().filled_qty_raw, s.qty);
                            }
                            Err(OmsError::InvalidTransition { .. }) => {
                                // fill on a terminal order (Cancelled/Rejected):
                                // loud anomaly, ledger and shadow both unchanged
                                prop_assert_eq!(led.get(id).unwrap().filled_qty_raw, filled_before);
                                prop_assert_eq!(s.filled, filled_before);
                            }
                            other => prop_assert!(false, "unexpected partial-fill outcome {:?}", other),
                        }
                    }
                }
                Op::Fill(i) => {
                    if let Some(id) = pick(&ids, i) {
                        let idx = i % shadow.len();
                        let s = &mut shadow[idx];
                        let res = led.on_fill(id);
                        match res {
                            Ok(()) => {
                                s.filled = s.qty;
                                let o = led.get(id).unwrap();
                                prop_assert_eq!(o.status, OrderStatus::Filled);
                                prop_assert_eq!(o.filled_qty_raw, s.qty);
                            }
                            Err(OmsError::InvalidTransition { .. }) => {}
                            Err(OmsError::AlreadyFilled) => prop_assert_eq!(s.filled, s.qty),
                            other => prop_assert!(false, "unexpected on_fill outcome {:?}", other),
                        }
                    }
                }
                Op::Cancel(i) => {
                    if let Some(id) = pick(&ids, i) {
                        let position_before = shadow.iter().map(|s| s.filled as i128).sum::<i128>();
                        let res = led.on_cancel(id);
                        match res {
                            Ok(()) => {
                                let st = led.get(id).unwrap().status;
                                prop_assert!(
                                    st == OrderStatus::PendingCancel || st == OrderStatus::Cancelled,
                                    "cancel must land in PendingCancel/Cancelled, got {}",
                                    st
                                );
                            }
                            Err(OmsError::AlreadyFilled) => {
                                // «cancel после fill не меняет позицию»:
                                let position_after = shadow.iter().map(|s| s.filled as i128).sum::<i128>();
                                prop_assert_eq!(position_before, position_after);
                                prop_assert_eq!(led.get(id).unwrap().filled_qty_raw, shadow[i % shadow.len()].qty);
                            }
                            Err(OmsError::InvalidTransition { .. }) => {
                                // e.g. duplicate ack after Cancelled / cancel
                                // on Rejected: loud anomaly, state unchanged
                            }
                            other => prop_assert!(false, "unexpected cancel outcome {:?}", other),
                        }
                    }
                }
                Op::Reject(i) => {
                    if let Some(id) = pick(&ids, i) {
                        let res = led.on_reject(id, "prop-reason");
                        match res {
                            Ok(()) => prop_assert_eq!(led.get(id).unwrap().status, OrderStatus::Rejected),
                            Err(OmsError::InvalidTransition { .. }) => {}
                            other => prop_assert!(false, "unexpected reject outcome {:?}", other),
                        }
                    }
                }
                Op::Gc => {
                    seq += 1;
                    let cutoff = seq as i64 - GC_RETAIN;
                    let _evicted_ledger = led.gc(cutoff);
                    let _evicted_guard = guard.gc(cutoff);
                    last_cutoff = cutoff;
                    // NB: the two counts are NOT cross-checked against each
                    // other — they legitimately diverge. The guard's stamps
                    // expire while an order still rests (guard forgets
                    // first), and the ledger keeps open orders forever, so
                    // it evicts them later (ledger forgets last). The
                    // per-entry checks below pin the real contract.
                    // shadow follows the ledger exactly; evicted entries
                    // lost their guard reservation, survivors keep theirs
                    let mut kept_ids = Vec::with_capacity(ids.len());
                    let mut kept_shadow = Vec::with_capacity(shadow.len());
                    for (id, s) in ids.drain(..).zip(shadow.drain(..)) {
                        if led.get(id).is_some() {
                            if s.created >= cutoff {
                                prop_assert!(guard.seen(&s.clordid), "survivor's fresh reservation must survive guard gc");
                            } else {
                                prop_assert!(!guard.seen(&s.clordid), "old-created survivor's expired reservation must be gone");
                            }
                            kept_ids.push(id);
                            kept_shadow.push(s);
                        } else {
                            prop_assert!(!guard.seen(&s.clordid), "evicted order's key must leave the guard");
                        }
                    }
                    ids = kept_ids;
                    shadow = kept_shadow;
                    prop_assert_eq!(led.len(), shadow.len(), "gc keeps ledger and shadow in lockstep");
                }
            }

            // After EVERY event (happy or rejected):
            led.check_invariants().map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
            // R2.1a: the incremental counter always equals the scan
            prop_assert_eq!(led.total_open(), led.open_orders().len());
            // position = sum of fills (i128 accumulator, ledger recomputed
            // over the *tracked* orders; gc'ed summands drop on both sides)
            let ledger_position: i128 = led.iter().map(|o| o.filled_qty_raw as i128).sum();
            let shadow_position: i128 = shadow.iter().map(|s| s.filled as i128).sum();
            prop_assert_eq!(ledger_position, shadow_position, "position must equal the sum of fills");
            // no two open orders share a clOrdId
            let open_clordids: BTreeSet<&str> =
                led.open_orders().iter().map(|o| o.client_order_id.as_str()).collect();
            prop_assert_eq!(open_clordids.len(), led.total_open());
            // every tracked order is shadowed by the model
            prop_assert_eq!(led.len(), shadow.len());
            for (id, s) in ids.iter().zip(shadow.iter()) {
                let o = led.get(*id).unwrap();
                prop_assert_eq!(o.filled_qty_raw, s.filled, "order {} diverged from the shadow model", id);
                prop_assert_eq!(&o.client_order_id, &s.clordid);
                if s.created >= last_cutoff {
                    prop_assert!(guard.seen(&s.clordid), "fresh reservation must survive guard gc");
                }
            }
            prop_assert_eq!(led.stats().placed as usize, n_placed);
        }
    }
}

/// xorshift64* — same PRNG convention as the workspace determinism
/// harnesses (integer-only, portable).
struct Xorshift(u64);

impl Xorshift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

// 12. 1000 orders placed / acked / partially filled / filled or
// cancelled — the ledger stays exactly consistent: counters knot, the
// position equals the expected fill sum, everything ends terminal, and
// the idempotency keys survive the whole storm. Seconds-fast.
#[test]
fn stress_thousand_orders() {
    const N: u64 = 1000;
    let mut led = OrderLedger::new();
    let mut guard = IdempotencyGuard::new();
    let mut rng = Xorshift(0xD7E_0302);

    let mut expected_filled_total: i128 = 0;
    let mut partials = 0u64;
    let mut fills = 0u64;
    let mut cancels = 0u64;
    let mut n_filled = 0u64;
    let mut n_cancelled = 0u64;

    for i in 0..N {
        let clordid = format!("stress-{i}");
        assert!(
            guard.check_and_insert(&clordid, i as i64),
            "fresh key rejected at {i}"
        );
        let qty = 100 + rng.below(1_900) as i64; // 100..=1999
        let price = 47_000_000 + rng.below(1_000_000) as i64;
        let side = if rng.below(2) == 0 {
            Side::Bid
        } else {
            Side::Ask
        };
        let id = led
            .place(Order::new(clordid, side, price, qty, i as i64))
            .expect("place");
        led.on_ack(id).expect("ack");
        // first partial: strictly less than the full qty
        let f1 = 1 + rng.below((qty - 1) as u64) as i64;
        led.on_partial_fill(id, f1).expect("first partial");
        partials += 1;
        expected_filled_total += f1 as i128;
        match i % 3 {
            // fill the remainder at once
            0 => {
                led.on_fill(id).expect("complete");
                fills += 1;
                expected_filled_total += (qty - f1) as i128;
                n_filled += 1;
            }
            // accumulate the remainder as one more fill event
            1 => {
                let f2 = qty - f1;
                led.on_partial_fill(id, f2).expect("second partial");
                partials += 1;
                expected_filled_total += f2 as i128;
                n_filled += 1;
            }
            // cancel request, then ack — partial fill preserved
            _ => {
                led.on_cancel(id).expect("cancel request");
                led.on_cancel(id).expect("cancel ack");
                cancels += 2;
                n_cancelled += 1;
            }
        }
    }

    // the ledger says exactly what the model says
    let st = led.stats();
    assert_eq!(led.len() as u64, N);
    assert_eq!(st.placed, N);
    assert_eq!(st.acks, N);
    assert_eq!(st.partial_fills, partials);
    assert_eq!(st.fills, fills);
    assert_eq!(st.cancels, cancels);
    assert_eq!(st.rejects, 0);
    assert_eq!(st.duplicate_clordid, 0);
    assert_eq!(st.already_filled, 0);
    assert_eq!(st.invalid_transitions, 0);
    assert_eq!(st.accepted_or_duplicate_places(), N);
    assert_eq!(led.total_open(), led.open_orders().len());

    // position knot: sum of ledger fills == expected fill sum
    let ledger_position: i128 = led.iter().map(|o| o.filled_qty_raw as i128).sum();
    assert_eq!(ledger_position, expected_filled_total);

    // everything terminal, partition exact
    assert_eq!(led.total_open(), 0);
    assert_eq!(n_filled + n_cancelled, N);
    for o in led.iter() {
        match o.status {
            OrderStatus::Filled => {
                assert_eq!(o.filled_qty_raw, o.qty_raw);
                assert_eq!(o.remaining_qty_raw(), 0);
            }
            OrderStatus::Cancelled => {
                assert!(
                    o.remaining_qty_raw() > 0,
                    "cancelled order must keep remaining qty"
                );
            }
            other => panic!("non-terminal status after the storm: {other}"),
        }
    }
    led.check_invariants()
        .expect("structural invariants after 1000 orders");

    // idempotency keys survived: probe the very first order
    assert!(!guard.check_and_insert("stress-0", N as i64));
    assert_eq!(
        led.place(Order::new("stress-0", Side::Bid, 1, 1, 0)),
        Err(OmsError::DuplicateClOrdId)
    );
    assert_eq!(led.stats().duplicate_clordid, 1);
    assert_eq!(led.len() as u64, N, "no phantom order after the probe");

    // R2.1: gc past the whole storm evicts every terminal order; the
    // counter stays exact, ids are not recycled, and the evicted keys
    // leave the guard in lockstep
    assert_eq!(
        led.gc(N as i64),
        N as usize,
        "everything terminal → all evicted"
    );
    assert_eq!(led.len(), 0);
    assert_eq!(led.total_open(), 0);
    assert_eq!(led.next_order_id(), N + 1, "ids never recycled");
    // the probe above refreshed stress-0's stamp to N — sweep past it
    assert_eq!(
        guard.gc(N as i64 + 1),
        N as usize,
        "guard forgets in lockstep"
    );
    assert!(guard.is_empty());
    led.check_invariants().unwrap();
    assert!(
        led.place(Order::new("stress-0", Side::Bid, 1, 1, 0))
            .is_ok(),
        "evicted key is re-placeable (documented tradeoff)"
    );

    // reconciliation: every report is keyed by OUR clOrdId strings. The
    // re-placed order rests locally; an empty venue snapshot flags it
    // MissingVenue, the matching echo is clean.
    let rec = dte_oms::reconcile(&led, &[]);
    assert_eq!(rec.mismatches.len(), 1);
    assert_eq!(rec.mismatches[0].kind, dte_oms::MismatchKind::MissingVenue);
    assert_eq!(rec.mismatches[0].cl_ord_id.as_deref(), Some("stress-0"));
    assert_eq!((rec.local_open, rec.venue_open), (1, 0));
    let rec = dte_oms::reconcile(
        &led,
        &[dte_oms::VenueOrderReport::new("stress-0", "Created")],
    );
    assert!(rec.is_clean());
    assert_eq!((rec.local_open, rec.venue_open), (1, 1));
}
