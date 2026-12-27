//! Known-answer tests for the trade-tape bar aggregator (ADR-0007 G1):
//! hand-counted OHLCV/delta, UTC bucket alignment, no synthetic bars,
//! gap / stream-end flags, and the 1m → 5m roll-up identity against a
//! DIRECT 5-minute aggregator on a deterministic pseudo-random tape.

use dte_alpha::bars::{roll_up, Bar, BarAggregator, BarClose};
use dte_core::events::Aggressor;

const M: i64 = 60_000;

/// One 1-minute bucket, hand counted. A bar is handed back only when the
/// NEXT bucket's first print arrives; `finish` returns the open one.
#[test]
fn one_bucket_is_hand_counted_and_closed_by_the_next_bucket() {
    let mut agg = BarAggregator::new(M);
    let prints = [
        (0, 100, 3, Some(Aggressor::Buy)),
        (10_000, 110, 2, Some(Aggressor::Sell)),
        (20_000, 90, 5, None), // unmarked: volume yes, delta no
        (59_999, 105, 1, Some(Aggressor::Buy)),
    ];
    for (ts, p, q, a) in prints {
        assert_eq!(
            agg.push_trade(ts, p, q, a),
            None,
            "no bar before the bucket ends"
        );
    }
    let done = agg
        .push_trade(M, 104, 7, Some(Aggressor::Sell))
        .expect("the first print of the next bucket closes the bar");
    assert_eq!(
        done,
        Bar {
            start_ms: 0,
            bar_ms: M,
            open: 100,
            high: 110,
            low: 90,
            close: 105,
            volume: 11,
            delta: 2, // +3 −2 +0 +1
            trades: 4,
            close_kind: BarClose::NextBucket,
        }
    );
    assert!(done.is_whole());
    assert_eq!(done.end_ms(), M);
    let last = agg.finish().expect("stream end returns the open bar");
    assert_eq!(
        (last.start_ms, last.open, last.high, last.low, last.close),
        (M, 104, 104, 104, 104)
    );
    assert_eq!((last.volume, last.delta, last.trades), (7, -7, 1));
    assert_eq!(last.close_kind, BarClose::StreamEnd);
    assert!(!last.is_whole());
    assert_eq!(agg.finish(), None, "nothing is left open");
}

/// Buckets align to the UTC epoch of the exchange time, for any length.
#[test]
fn buckets_align_to_the_utc_epoch() {
    let mut m1 = BarAggregator::new(M);
    let mut m5 = BarAggregator::new(5 * M);
    // Last millisecond of the hour's 59th minute, first of the next hour.
    assert_eq!(m1.push_trade(3_599_999, 10, 1, None), None);
    let b = m1.push_trade(3_600_000, 11, 1, None).unwrap();
    assert_eq!(b.start_ms, 3_540_000);
    // 5-minute buckets: 299 999 ms is still the first bucket.
    assert_eq!(m5.push_trade(299_999, 10, 1, None), None);
    let b = m5.push_trade(300_000, 11, 1, None).unwrap();
    assert_eq!((b.start_ms, b.bar_ms, b.end_ms()), (0, 5 * M, 300_000));
    // A print exactly on a boundary opens the new bucket.
    let mut any = BarAggregator::new(7);
    assert_eq!(any.push_trade(6, 10, 1, None), None);
    assert_eq!(any.push_trade(7, 10, 1, None).unwrap().start_ms, 0);
    assert_eq!(any.push_trade(15, 10, 1, None).unwrap().start_ms, 7);
}

/// A bucket without prints yields NOTHING — no forward-filled bar.
#[test]
fn empty_buckets_yield_no_synthetic_bars() {
    let mut agg = BarAggregator::new(M);
    assert_eq!(agg.push_trade(0, 100, 1, None), None);
    let first = agg.push_trade(5 * M + 1, 101, 1, None).unwrap();
    assert_eq!(first.start_ms, 0);
    let second = agg.finish().unwrap();
    assert_eq!(second.start_ms, 5 * M);
    // Nothing between minute 0 and minute 5 was ever materialised.
    assert_eq!(second.trades, 1);
    assert_eq!(second.open, 101);
}

/// A no-data marker cuts the open bar (flagged), an idle `push_gap` is a
/// no-op, and the next print starts a fresh bucket.
#[test]
fn gap_and_stream_end_are_flagged() {
    let mut agg = BarAggregator::new(M);
    assert_eq!(agg.push_gap(), None, "nothing open — nothing to cut");
    assert_eq!(agg.push_trade(0, 100, 4, Some(Aggressor::Buy)), None);
    assert_eq!(agg.push_trade(10_000, 95, 1, Some(Aggressor::Sell)), None);
    let cut = agg.push_gap().expect("the open bar is cut by the gap");
    assert_eq!(
        (cut.start_ms, cut.close, cut.volume, cut.delta, cut.trades),
        (0, 95, 5, 3, 2)
    );
    assert_eq!(cut.close_kind, BarClose::Gap);
    assert!(!cut.is_whole());
    assert_eq!(agg.push_gap(), None);
    // Prints after the gap: one whole bucket, then the stream ends.
    assert_eq!(agg.push_trade(70_000, 96, 1, None), None);
    let whole = agg.push_trade(130_000, 97, 1, None).unwrap();
    assert_eq!(
        (whole.start_ms, whole.close_kind),
        (M, BarClose::NextBucket)
    );
    let tail = agg.finish().unwrap();
    assert_eq!(
        (tail.start_ms, tail.close_kind),
        (2 * M, BarClose::StreamEnd)
    );
}

/// xorshift64* — the repo's only sanctioned RNG shape (no `rand`).
struct Xorshift64(u64);

impl Xorshift64 {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
}

/// Structural invariants every bar must satisfy, plus strict time order.
fn check_invariants(bars: &[Bar]) {
    for (i, b) in bars.iter().enumerate() {
        assert_eq!(b.start_ms % b.bar_ms, 0, "bucket start is UTC-aligned");
        assert!(
            b.low > 0 && b.low <= b.open.min(b.close),
            "low ≤ open, close: {b:?}"
        );
        assert!(b.high >= b.open.max(b.close), "high ≥ open, close: {b:?}");
        assert!(b.delta.abs() <= b.volume, "|delta| ≤ volume: {b:?}");
        assert!(b.trades >= 1);
        if i > 0 {
            assert!(b.start_ms > bars[i - 1].start_ms, "strict time order");
            assert_eq!((b.start_ms - bars[i - 1].start_ms) % b.bar_ms, 0);
        }
    }
}

/// `3 h` of a deterministic pseudo-random tape; the minutes in `silent`
/// carry no prints. Returns the direct 1m and 5m bars (stream finished).
fn tape(silent: &[i64], seed: u64) -> (Vec<Bar>, Vec<Bar>) {
    let mut rng = Xorshift64(seed | 1);
    let (mut m1, mut m5) = (BarAggregator::new(M), BarAggregator::new(5 * M));
    let (mut b1, mut b5) = (Vec::new(), Vec::new());
    let mut price = 5_000i64;
    for minute in 0..180 {
        if silent.contains(&minute) {
            continue;
        }
        let n = 1 + rng.next_u64() % 7;
        for j in 0..n {
            price = (price + (rng.next_u64() % 11) as i64 - 5).max(1);
            let qty = (rng.next_u64() % 9 + 1) as i64;
            let aggressor = match rng.next_u64() % 3 {
                0 => None,
                1 => Some(Aggressor::Buy),
                _ => Some(Aggressor::Sell),
            };
            // Prints of one minute stay ≥ 1 ms apart and inside it.
            let ts = minute * M + (j * 1_000 + rng.next_u64() % 1_000) as i64;
            b1.extend(m1.push_trade(ts, price, qty, aggressor));
            b5.extend(m5.push_trade(ts, price, qty, aggressor));
        }
    }
    b1.extend(m1.finish());
    b5.extend(m5.finish());
    (b1, b5)
}

/// The 1m → 5m roll-up IS the direct 5-minute aggregation — with and
/// without silent minutes (the aggregator's associativity: the bucket
/// arithmetic of both lengths cannot disagree).
#[test]
fn rolled_up_1m_bars_equal_the_direct_5m_bars() {
    for (seed, silent) in [
        (0xBAA1, &[][..]),
        (0xBAA2, &[90][..]),        // a hole in the middle
        (0xBAA3, &[179, 4, 5][..]), // the last minute and a full 5m edge
    ] {
        let (b1, b5) = tape(silent, seed);
        check_invariants(&b1);
        check_invariants(&b5);
        assert!(b1.len() > 100 && b5.len() > 20);
        assert_eq!(roll_up(&b1, 5 * M), b5, "seed {seed:#x}, silent {silent:?}");
    }
}

/// The roll-up propagates a cut: a coarse bar is `Gap` / `StreamEnd` when
/// any fine piece was — and stays `NextBucket` otherwise.
#[test]
fn roll_up_propagates_gap_and_stream_end_flags() {
    let fine = |start_ms: i64, close: i64, kind: BarClose| Bar {
        start_ms,
        bar_ms: M,
        open: close,
        high: close,
        low: close,
        close,
        volume: 1,
        delta: 0,
        trades: 1,
        close_kind: kind,
    };
    let bars = [
        fine(0, 10, BarClose::NextBucket),
        fine(M, 11, BarClose::Gap),
        fine(2 * M, 12, BarClose::NextBucket),
        fine(6 * M, 13, BarClose::NextBucket),
        fine(7 * M, 14, BarClose::StreamEnd),
    ];
    let coarse = roll_up(&bars, 5 * M);
    assert_eq!(coarse.len(), 2);
    assert_eq!(
        (
            coarse[0].start_ms,
            coarse[0].open,
            coarse[0].close,
            coarse[0].high,
            coarse[0].low,
            coarse[0].trades
        ),
        (0, 10, 12, 12, 10, 3)
    );
    assert_eq!(coarse[0].close_kind, BarClose::Gap);
    assert_eq!(
        (coarse[1].start_ms, coarse[1].open, coarse[1].close),
        (5 * M, 13, 14)
    );
    assert_eq!(coarse[1].close_kind, BarClose::StreamEnd);
    assert!(roll_up(&[], M).is_empty());
}

/// A timestamp out of stream order can only land in the bar still open —
/// an earlier bar is never reborn, the tape is never reordered.
#[test]
fn an_out_of_order_print_lands_in_the_open_bar() {
    let mut agg = BarAggregator::new(M);
    assert_eq!(agg.push_trade(70_000, 100, 1, None), None);
    assert_eq!(
        agg.push_trade(59_000, 90, 2, None),
        None,
        "a print of the PREVIOUS bucket arrives late"
    );
    let b = agg.finish().unwrap();
    assert_eq!(
        (b.open, b.close, b.low, b.volume, b.trades),
        (100, 90, 90, 3, 2)
    );
    assert_eq!(b.start_ms, M);
}

#[test]
#[should_panic(expected = "bar_ms must be positive")]
fn a_non_positive_bucket_length_panics() {
    let _ = BarAggregator::new(0);
}

#[test]
#[should_panic(expected = "trade price must be positive")]
fn a_non_positive_price_panics() {
    let _ = BarAggregator::new(M).push_trade(0, 0, 1, None);
}
