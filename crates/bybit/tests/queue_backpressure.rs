//! Queue-mechanics gate: the bounded `sync_channel` between the reader
//! thread and `poll()` must block the producer on a full queue (which is
//! what turns into TCP backpressure to Bybit) and lose nothing. The full
//! reader-level behavior — liveness writes while throttled, ≥ 20 skip-read
//! cycles, zero drops end-to-end — is exercised by
//! `local_ws_reader::backpressure_full_queue_no_drops_liveness`.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::sync_channel;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use dte_venue::FeedItem;

#[test]
fn bounded_send_blocks_and_loses_nothing() {
    const CAP: usize = 4;
    const N: usize = 1000;
    let (tx, rx) = sync_channel::<FeedItem>(CAP);
    let in_flight = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let (tx2, rx2, done2, in_flight2) = (tx.clone(), rx, Arc::clone(&done), Arc::clone(&in_flight));

    let producer = thread::spawn(move || {
        for i in 0..N {
            // Same seam the reader uses: blocking send + in-flight
            // accounting. A full queue parks this thread — no drop, no
            // error, no spin.
            if tx2
                .send(FeedItem::Reconnected {
                    needs_snapshot: i == 0,
                })
                .is_err()
            {
                panic!("receiver alive for the whole test");
            }
            in_flight2.fetch_add(1, Ordering::Relaxed);
        }
        done2.store(true, Ordering::Relaxed);
    });

    // Consumer stalls first: the producer must be BLOCKED well before
    // finishing (it can only complete because we drain below).
    thread::sleep(Duration::from_millis(200));
    assert!(
        !done.load(Ordering::Relaxed),
        "producer finished into a stalled queue — the channel is not bounded"
    );
    assert!(
        in_flight.load(Ordering::Relaxed) <= CAP,
        "in-flight accounting exceeded the bound"
    );

    // Drain by polling, as the runtime loop does.
    let mut received = Vec::with_capacity(N);
    while received.len() < N {
        match rx2.try_recv() {
            Ok(item) => {
                in_flight.fetch_sub(1, Ordering::Relaxed);
                received.push(item);
            }
            Err(_) => thread::sleep(Duration::from_millis(1)),
        }
    }
    producer.join().expect("producer exits cleanly");

    // (i) completeness, (ii) order, (iii) consistent accounting.
    for (i, item) in received.iter().enumerate() {
        assert!(
            matches!(item, FeedItem::Reconnected { needs_snapshot } if *needs_snapshot == (i == 0)),
            "item {i} corrupted: {item:?}"
        );
    }
    assert_eq!(received.len(), N);
    assert_eq!(in_flight.load(Ordering::Relaxed), 0);
}
