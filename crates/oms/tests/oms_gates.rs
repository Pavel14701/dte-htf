//! Property-based and stress gates for the OMS ledger (`HTF_PLAN` III.2:
//! «Property-based тесты OMS: позиция = сумма fills; нет двух активных с
//! одним clOrdId; cancel после fill не меняет позицию»).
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
    /// ledger must answer `DuplicateClOrdId`, never create a second order.
    DuplicatePlace(usize),
    Ack(usize),
    PartialFill(usize, i64),
    /// Complete the remaining qty (legal only after a partial).
    Fill(usize),
    Cancel(usize),
    Reject(usize),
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
    ];
    proptest::collection::vec(op, 1..256)
}

/// Shadow model: what the books *should* say, maintained independently of
/// the ledger's transition machine.
#[derive(Debug, Clone)]
struct Shadow {
    clordid: String,
    qty: i64,
    filled: i64,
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
    /// every event, and the three plan-mandated properties hold:
    /// * position = sum of fills (shadow vs ledger, after every op);
    /// * no two open orders share a clOrdId;
    /// * a cancel that lost against a fill (`AlreadyFilled`) never moves
    ///   the position.
    #[test]
    fn order_ledger_proptest(ops in ops_strategy()) {
        let mut led = OrderLedger::new();
        let mut guard = IdempotencyGuard::new();
        let mut ids: Vec<u64> = Vec::new();
        let mut shadow: Vec<Shadow> = Vec::new();
        let mut seq: u64 = 0;

        for op in ops {
            match op {
                Op::Place { side_bid, price, qty } => {
                    seq += 1;
                    let clordid = format!("ord-{seq}");
                    prop_assert!(guard.check_and_insert(&clordid), "guard handed out a duplicate id");
                    let id = led
                        .place(Order::new(
                            clordid.clone(),
                            if side_bid { Side::Bid } else { Side::Ask },
                            price,
                            qty,
                            seq as i64,
                        ))
                        .expect("generated places are valid");
                    prop_assert_eq!(id as usize, ids.len() + 1, "ids are monotone from 1");
                    ids.push(id);
                    shadow.push(Shadow { clordid, qty, filled: 0 });
                }
                Op::DuplicatePlace(i) => {
                    if shadow.is_empty() {
                        continue;
                    }
                    let s = &shadow[i % shadow.len()];
                    let dup = led.place(Order::new(
                        s.clordid.clone(),
                        Side::Bid,
                        100,
                        s.qty,
                        0,
                    ));
                    prop_assert_eq!(dup, Err(OmsError::DuplicateClOrdId));
                    prop_assert!(led.stats().duplicate_clordid >= 1);
                    prop_assert_eq!(led.len(), shadow.len(), "no phantom order from the retry");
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
                                // fill before ack / on a terminal order: loud
                                // anomaly, ledger and shadow both unchanged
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
            }

            // After EVERY event (happy or rejected):
            led.check_invariants().map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
            // position = sum of fills (i128 accumulator, ledger recomputed)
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
                prop_assert!(guard.seen(&s.clordid));
            }
            prop_assert_eq!(led.stats().placed as usize, shadow.len());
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
            guard.check_and_insert(&clordid),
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
    assert!(!guard.check_and_insert("stress-0"));
    assert_eq!(
        led.place(Order::new("stress-0", Side::Bid, 1, 1, 0)),
        Err(OmsError::DuplicateClOrdId)
    );
    assert_eq!(led.stats().duplicate_clordid, 1);
    assert_eq!(led.len() as u64, N, "no phantom order after the probe");

    // reconciliation: all terminal locally, venue snapshot empty → clean
    let rec = dte_oms::reconcile(&led, &[]);
    assert!(rec.is_clean());
    assert_eq!((rec.local_open, rec.venue_open), (0, 0));
}
