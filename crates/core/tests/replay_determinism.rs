//! Replay determinism (`HTF_PLAN` I.4 / acceptance I: «бит-в-бит на 3 днях»,
//! «across compiler versions»).
//!
//! v0 gate: a seeded synthetic stream stands in for real archives until the
//! recorder (PR №2) produces them. The harness below is exactly what will
//! replay the 3-day archives:
//!   1. apply the same event sequence to two fresh books,
//!   2. hash state after every `CHECK_EVERY` events,
//!   3. all hashes must match bit-for-bit,
//!   4. write the final hash to a **file** (`DTE_HASH_OUT` or
//!      `target/determinism.hash`) + print for logs — CI collects it from
//!      two pinned toolchains (`.github/workflows/ci.yml`) and fails the
//!      merge on any mismatch.
//!
//! **Latency metrics on synthetic traces are UNAVAILABLE by design**:
//! `ts_local = 0` (deterministic; see `crates/venue/src/synthetic.rs`).
//! The PR №2 replay-validator must skip/gate latency reporting on
//! synthetic input — a "p99 latency = 0" report here would be a bug in
//! the report, not a speed record.

use dte_core::book::{ApplyOutcome, Side};
use dte_core::events::{
    BookBatch, BookDelta, BookUpdate, FeedEvent, FixedVec, SnapshotKind, Ts, UpdateKind,
    MAX_UPDATES_PER_EVENT,
};
use dte_core::fixed::{Price, Qty};
use dte_core::OrderBook;

/// Events per replay run — a 3-day L50 feed is ~10⁷–10⁸ deltas; 200k keeps
/// the test seconds-fast while covering window slide, truncation and
/// Replace snapshots.
const EVENTS: usize = 200_000;
/// Hash checkpoint interval.
const CHECK_EVERY: usize = 1_000;
/// Full Replace snapshot cadence (uniform with real venues — design D4).
const SNAPSHOT_EVERY: usize = 20_000;
/// Levels per side in a Replace snapshot (= tracked window; uniform with
/// `SyntheticFeed`, see crates/venue/src/synthetic.rs).
const SNAPSHOT_LEVELS_PER_SIDE: usize = 200;

/// xorshift64* — fixed seed, integer-only PRNG (determinism by construction;
/// no external rand dependency, no float, no OS entropy).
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

/// Deterministic event generator: mid around 47_684_500 raw, price jitter
/// ±64 ticks, zero-qty deletes, occasional adds crossing zero, and
/// **full `Replace` snapshots** every `SNAPSHOT_EVERY` events carried by
/// `BookLarge` — identical semantics to what real Bybit archives will
/// contain (wire-format design D4: one harness for synthetic and real).
fn gen_events(seed: u64) -> Vec<FeedEvent> {
    let mut rng = Xorshift(seed);
    let mut events = Vec::with_capacity(EVENTS);
    for i in 0..EVENTS {
        let seq = (i + 1) as u64;
        let ts = Ts {
            exchange_ms: 1_796_600_000_000 + (i as i64),
            push_ms: 1_796_600_000_000 + (i as i64),
            local_ns: 0,
        };
        if i % SNAPSHOT_EVERY == SNAPSHOT_EVERY - 1 {
            let mut updates = Vec::with_capacity(SNAPSHOT_LEVELS_PER_SIDE * 2);
            for l in 0..SNAPSHOT_LEVELS_PER_SIDE {
                let qty = 1 + (seq.wrapping_add(l as u64) % 500) as i64;
                updates.push(BookUpdate {
                    side: Side::Ask,
                    price: Price::from_raw(47_684_500 + 1 + l as i64 * 64)
                        .expect("generator price > 0"),
                    kind: UpdateKind::Set(Qty::from_raw(qty).expect("qty >= 0")),
                });
                updates.push(BookUpdate {
                    side: Side::Bid,
                    price: Price::from_raw(47_684_500 - 1 - l as i64 * 64)
                        .expect("generator price > 0"),
                    kind: UpdateKind::Set(Qty::from_raw(qty).expect("qty >= 0")),
                });
            }
            events.push(FeedEvent::BookLarge(Box::new(BookBatch {
                ts,
                seq,
                cross_seq: seq,
                snapshot: SnapshotKind::Replace,
                updates: updates.into_boxed_slice(),
            })));
            continue;
        }
        let mut updates: FixedVec<BookUpdate, MAX_UPDATES_PER_EVENT> = FixedVec::new();
        let batch = 1 + rng.below(4) as usize;
        for _ in 0..batch {
            let side = if rng.below(2) == 0 {
                Side::Bid
            } else {
                Side::Ask
            };
            let price_raw = 47_684_500 + (rng.below(12_800) as i64) - 6_400;
            let update = match rng.below(12) {
                0 => BookUpdate {
                    side,
                    price: Price::from_raw(price_raw).expect("generator price > 0"),
                    kind: UpdateKind::Set(Qty::ZERO), // delete path
                },
                1 => BookUpdate {
                    side,
                    price: Price::from_raw(price_raw).expect("generator price > 0"),
                    kind: UpdateKind::Add(Qty::from_raw(rng.below(200) as i64).expect("qty >= 0")),
                },
                _ => BookUpdate {
                    side,
                    price: Price::from_raw(price_raw).expect("generator price > 0"),
                    kind: UpdateKind::Set(
                        Qty::from_raw(1 + rng.below(500) as i64).expect("qty >= 0"),
                    ),
                },
            };
            assert!(updates.push(update), "batch <= {MAX_UPDATES_PER_EVENT}");
        }
        events.push(FeedEvent::Book(BookDelta {
            ts,
            seq,
            cross_seq: seq,
            snapshot: SnapshotKind::None,
            updates,
        }));
    }
    events
}

/// Per-replay anomaly counters. The generated stream is well-formed, so
/// every anomaly here is a bug (generator or book) — the gate asserts zero.
/// PR №2 note: the replay-validator must NOT repeat this test's plain
/// counters; it aggregates these into data-quality metrics (lineage).
#[derive(Default, Clone, Copy, PartialEq, Eq, Debug)]
struct ApplySummary {
    applied: usize,
    snapshots_applied: usize,
    /// `Err(Overflow)` — checked accumulation refused the op.
    overflow: usize,
    /// `Err(InvalidInput)` — price ≤ 0 / qty < 0 in the stream.
    invalid: usize,
    /// Benign: delete of an untracked level.
    noop_delete_unknown: usize,
    /// Update beyond the tracked window.
    ignored_truncated: usize,
}

/// Apply one feed event to the book per its update semantics. The receiver
/// path is identical for both snapshot kinds (clear + apply); the
/// difference is the validation contract — after `Replace` the validator
/// (PR №2) may assert completeness.
fn apply_event(book: &mut OrderBook, ev: &FeedEvent, s: &mut ApplySummary) {
    let updates: &[BookUpdate] = match ev {
        FeedEvent::Book(d) => {
            if d.snapshot != SnapshotKind::None {
                book.clear();
                s.snapshots_applied += 1;
            }
            d.updates.as_slice()
        }
        FeedEvent::BookLarge(b) => {
            if b.snapshot != SnapshotKind::None {
                book.clear();
                s.snapshots_applied += 1;
            }
            &b.updates
        }
        _ => return, // generator yields book events only
    };
    for u in updates {
        let p = u.price.raw();
        let res = match u.kind {
            UpdateKind::Set(q) => book.set_level(u.side, p, q.raw()),
            UpdateKind::Add(q) => book.add_delta(u.side, p, q.raw()),
        };
        match res {
            Ok(outcome @ (ApplyOutcome::IgnoredTruncated | ApplyOutcome::NoopDeleteUnknown)) => {
                match outcome {
                    ApplyOutcome::IgnoredTruncated => s.ignored_truncated += 1,
                    _ => s.noop_delete_unknown += 1,
                }
            }
            Ok(_) => s.applied += 1,
            Err(dte_core::BookError::Overflow) => s.overflow += 1,
            Err(dte_core::BookError::InvalidInput) => s.invalid += 1,
        }
    }
}

fn run_replay(seed: u64) -> (u64, Vec<u64>, ApplySummary) {
    let events = gen_events(seed);
    let mut book = OrderBook::new();
    let mut checkpoints = Vec::with_capacity(EVENTS / CHECK_EVERY + 1);
    let mut summary = ApplySummary::default();
    for (i, ev) in events.iter().enumerate() {
        apply_event(&mut book, ev, &mut summary);
        if (i + 1) % CHECK_EVERY == 0 {
            checkpoints.push(book.state_hash());
        }
    }
    (book.state_hash(), checkpoints, summary)
}

#[test]
fn replay_bit_for_bit_between_runs() {
    let (h1, c1, s1) = run_replay(0xC0FFEE);
    let (h2, c2, s2) = run_replay(0xC0FFEE);
    assert_eq!(c1.len(), EVENTS / CHECK_EVERY);
    assert_eq!(c1, c2, "checkpoint hashes diverged between identical runs");
    assert_eq!(h1, h2);
    assert_eq!(s1, s2);
    // The generated stream is well-formed — anomalies mean a bug.
    assert_eq!(s1.overflow, 0, "unexpected overflow in synthetic replay");
    assert_eq!(
        s1.invalid, 0,
        "unexpected invalid input in synthetic replay"
    );
    // Replace snapshots actually exercised (EVENTS / SNAPSHOT_EVERY).
    assert_eq!(
        s1.snapshots_applied,
        EVENTS / SNAPSHOT_EVERY,
        "Replace snapshot count mismatch"
    );
    // Realistic mixed outcomes (delete path etc.) actually exercised.
    assert!(s1.applied > 0);
}

#[test]
fn different_seed_different_midstream_state() {
    // The FINAL hash is intentionally seed-independent: the last event of
    // the stream is a full `Replace` snapshot (design D4 cadence), so the
    // end state is fully determined by the snapshot pattern. The property
    // under test is mid-stream divergence — checkpoint hashes capture it.
    let (_, c1, _) = run_replay(0xC0FFEE);
    let (_, c2, _) = run_replay(0xBADC0DE);
    assert_eq!(c1.len(), c2.len());
    assert_ne!(c1, c2, "different seeds must diverge mid-stream");
    // Sanity: snapshot-aligned checkpoints ARE seed-independent — both
    // seeds show the snapshot pattern there. Snapshot lands on event
    // n·SNAPSHOT_EVERY = checkpoint index n·20 − 1.
    let stride = SNAPSHOT_EVERY / CHECK_EVERY;
    for idx in (stride - 1..c1.len()).step_by(stride) {
        assert_eq!(
            c1[idx], c2[idx],
            "snapshot-aligned checkpoint {idx} should be seed-independent"
        );
    }
}

/// CI artifact: writes the final hash to a **file** (robust contract — not
/// stdout parsing) and prints it for logs. CI jobs write
/// `target/determinism_<toolchain>.hash` (see `DTE_HASH_OUT` override) and
/// the compare job fails the merge on any mismatch.
#[test]
fn emit_cross_toolchain_hash() {
    let (h1, c1, _) = run_replay(0xC0FFEE);
    let (h2, c2, _) = run_replay(0xC0FFEE);
    assert_eq!(h1, h2);
    assert_eq!(c1, c2);
    let chain = checkpoint_chain(&c1);
    // The GATE is the chain over ALL checkpoints — a final hash alone is
    // blind to mid-stream divergence whenever the archive ends with a
    // Replace snapshot (D4: the last event wipes history). The final hash
    // stays in the file as a smoke line, not as the proof.
    let content = format!(
        "CHECKPOINT_CHAIN: {chain:x}
CHECKPOINTS: {}
DETERMINISM_HASH: {h1:x}
",
        c1.len()
    );
    let path = std::env::var("DTE_HASH_OUT").unwrap_or_else(|_| {
        format!(
            "{}/../../target/determinism.hash",
            env!("CARGO_MANIFEST_DIR")
        )
    });
    let _ = std::fs::create_dir_all(
        std::path::Path::new(&path)
            .parent()
            .expect("hash path has parent"),
    );
    std::fs::write(&path, &content).expect("write determinism hash file");
    print!("{content}");
}

/// Deterministic fold over all checkpoint hashes (splitmix-style finalizer
/// per step; integer-only — identical on every compiler/platform).
///
/// **Order-sensitive by construction**: the running state passes through
/// the splitmix finalizer between checkpoints, so `mix(h₀+c₁)+c₂ ≠
/// mix(h₀+c₂)+c₁` — a permutation of checkpoints changes the chain.
/// This is load-bearing: two archives with the same checkpoints in a
/// different order (e.g. files replayed out of order) must NOT pass the
/// gate. Proven by `chain_order_matters` below.
fn checkpoint_chain(checkpoints: &[u64]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &c in checkpoints {
        h = h.wrapping_add(c);
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
        h ^= h >> 33;
    }
    h
}

#[test]
fn chain_order_matters() {
    // Adjacent transposition — the minimal permutation.
    assert_ne!(
        checkpoint_chain(&[1, 2, 3, 4]),
        checkpoint_chain(&[1, 3, 2, 4]),
        "chain must be order-sensitive (adjacent swap)"
    );
    // Realistic scale: swap two checkpoints in the middle of 200.
    let base: Vec<u64> = (0..200u64).map(|i| 0x1_0000_0000 + i * 7).collect();
    let mut swapped = base.clone();
    swapped.swap(50, 51);
    assert_ne!(
        checkpoint_chain(&base),
        checkpoint_chain(&swapped),
        "chain must be order-sensitive (mid-stream swap)"
    );
    // Sanity: identical order → identical chain (the actual gate property).
    assert_eq!(checkpoint_chain(&base), checkpoint_chain(&base));
}
