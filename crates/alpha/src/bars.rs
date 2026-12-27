//! OHLCV bars from the public trade tape (ADR-0007 G1) — the time axis the
//! horizon-extension track builds its 1m/5m structure features on (order
//! blocks, fair-value gaps, ZigZag pivots).
//!
//! * **Source = trades.** `open / high / low / close` are execution prices
//!   of the public prints inside the bucket (raw [`dte_core::fixed::PRICE_SCALE`]
//!   units), `volume` their base-qty sum (raw `QTY_SCALE`), `delta` the
//!   aggressor-signed sum (buys − sells; unmarked prints count in `volume`
//!   only), `trades` the print count. This is NOT a mid-price series: a
//!   bucket without prints has no bar.
//! * **UTC-aligned buckets on the exchange timestamp:**
//!   `bucket_start = ts_ms.div_euclid(bar_ms) · bar_ms`.
//! * **Streaming, one bar in progress, no allocation on the trade path.**
//!   [`BarAggregator::push_trade`] hands back a bar exactly when the first
//!   trade of the NEXT bucket arrives; [`BarAggregator::finish`] closes the
//!   last one at stream end.
//! * **No synthetic bars.** Nothing is forward-filled: an empty bucket
//!   yields no bar, and the distance between two bars' `start_ms` is the
//!   only (and sufficient) record of it. A bar a recorder outage cut in the
//!   middle is closed by [`BarAggregator::push_gap`] and flagged
//!   [`BarClose::Gap`] — its `close` / `volume` are not the bucket's truth;
//!   the stream end is flagged [`BarClose::StreamEnd`] for the same reason.
//!   Only [`BarClose::NextBucket`] bars are whole ([`Bar::is_whole`]).
//!
//! Determinism: pure integer state, no RNG, no HashMap — the same tape
//! gives bit-identical bars on every platform.

use dte_core::events::Aggressor;

/// Why a bar stopped accumulating.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum BarClose {
    /// The first trade of the next bucket arrived — the bucket is whole.
    NextBucket,
    /// A no-data marker (gap / backpressure) arrived inside the bucket.
    Gap,
    /// The stream ended inside the bucket.
    StreamEnd,
}

/// One time-bucket of the public trade tape. Integer end to end.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Bar {
    /// Bucket start: UTC-aligned exchange time (ms).
    pub start_ms: i64,
    /// Bucket length (ms).
    pub bar_ms: i64,
    /// First print price of the bucket (raw `PRICE_SCALE` units).
    pub open: i64,
    /// Highest print price.
    pub high: i64,
    /// Lowest print price.
    pub low: i64,
    /// Last print price.
    pub close: i64,
    /// Traded base qty over all prints (raw `QTY_SCALE` units).
    pub volume: i64,
    /// Aggressor-signed qty: buys − sells (unmarked prints contribute 0).
    pub delta: i64,
    /// Print count.
    pub trades: u32,
    /// Why the bar stopped accumulating.
    pub close_kind: BarClose,
}

impl Bar {
    /// Bucket end (exclusive), ms.
    #[must_use]
    pub const fn end_ms(&self) -> i64 {
        self.start_ms + self.bar_ms
    }

    /// `true` iff the whole bucket lay inside the recorded stream.
    #[must_use]
    pub const fn is_whole(&self) -> bool {
        matches!(self.close_kind, BarClose::NextBucket)
    }
}

/// The bar still accumulating.
#[derive(Clone, Debug, PartialEq, Eq)]
struct OpenBar {
    start_ms: i64,
    open: i64,
    high: i64,
    low: i64,
    close: i64,
    volume: i64,
    delta: i64,
    trades: u32,
}

impl OpenBar {
    fn new(start_ms: i64, price: i64, qty: i64, signed: i64) -> Self {
        Self {
            start_ms,
            open: price,
            high: price,
            low: price,
            close: price,
            volume: qty,
            delta: signed,
            trades: 1,
        }
    }

    fn update(&mut self, price: i64, qty: i64, signed: i64) {
        self.high = self.high.max(price);
        self.low = self.low.min(price);
        self.close = price;
        self.volume = self.volume.saturating_add(qty);
        self.delta = self.delta.saturating_add(signed);
        self.trades = self.trades.saturating_add(1);
    }

    fn into_bar(self, bar_ms: i64, close_kind: BarClose) -> Bar {
        Bar {
            start_ms: self.start_ms,
            bar_ms,
            open: self.open,
            high: self.high,
            low: self.low,
            close: self.close,
            volume: self.volume,
            delta: self.delta,
            trades: self.trades,
            close_kind,
        }
    }
}

/// Streaming trade-tape → bar aggregator of one bucket length (see the
/// module doc). Feed trades in non-decreasing timestamp order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BarAggregator {
    bar_ms: i64,
    open: Option<OpenBar>,
}

impl BarAggregator {
    /// New aggregator over buckets of `bar_ms` milliseconds (panics on a
    /// non-positive length).
    #[must_use]
    pub fn new(bar_ms: i64) -> Self {
        assert!(bar_ms > 0, "bar_ms must be positive");
        Self { bar_ms, open: None }
    }

    /// The bucket length this aggregator was built with (ms).
    #[must_use]
    pub const fn bar_ms(&self) -> i64 {
        self.bar_ms
    }

    /// One public print: `ts_ms` = exchange time, `price_raw` / `qty_raw` =
    /// raw fixed units, `aggressor` = taker side when the venue marks it.
    /// Returns the COMPLETED bar when this print opens the next bucket.
    /// Panics on a non-positive price or a negative qty.
    pub fn push_trade(
        &mut self,
        ts_ms: i64,
        price_raw: i64,
        qty_raw: i64,
        aggressor: Option<Aggressor>,
    ) -> Option<Bar> {
        assert!(price_raw > 0, "trade price must be positive");
        assert!(qty_raw >= 0, "trade qty must be non-negative");
        let signed = match aggressor {
            Some(Aggressor::Buy) => qty_raw,
            Some(Aggressor::Sell) => -qty_raw,
            None => 0,
        };
        let start_ms = ts_ms.div_euclid(self.bar_ms) * self.bar_ms;
        match &mut self.open {
            None => {
                self.open = Some(OpenBar::new(start_ms, price_raw, qty_raw, signed));
                None
            }
            // Same bucket (or a timestamp out of stream order — it can only
            // belong to the bar still open; an earlier bar is never reborn).
            Some(bar) if start_ms <= bar.start_ms => {
                bar.update(price_raw, qty_raw, signed);
                None
            }
            Some(bar) => {
                let done =
                    std::mem::replace(bar, OpenBar::new(start_ms, price_raw, qty_raw, signed));
                Some(done.into_bar(self.bar_ms, BarClose::NextBucket))
            }
        }
    }

    /// A no-data marker arrived (sequence gap / backpressure): the bar in
    /// progress, if any, is cut — return it flagged [`BarClose::Gap`].
    pub fn push_gap(&mut self) -> Option<Bar> {
        self.open
            .take()
            .map(|bar| bar.into_bar(self.bar_ms, BarClose::Gap))
    }

    /// The stream ended: return the bar in progress, if any, flagged
    /// [`BarClose::StreamEnd`].
    pub fn finish(&mut self) -> Option<Bar> {
        self.open
            .take()
            .map(|bar| bar.into_bar(self.bar_ms, BarClose::StreamEnd))
    }
}

/// Coarser bars from finer whole bars of ONE length, in time order
/// (`bar_ms` must be a multiple of the fine length). Equal to what a direct
/// [`BarAggregator`] over the same tape produces — EXCEPT that a roll-up
/// cannot see empty fine buckets: a coarse bar with missing minutes inside
/// reads `NextBucket` here. The direct aggregator is the reference.
///
/// A coarse bar is cut ([`BarClose::Gap`] / [`BarClose::StreamEnd`]) when
/// any of its fine pieces was.
#[must_use]
pub fn roll_up(bars: &[Bar], bar_ms: i64) -> Vec<Bar> {
    assert!(bar_ms > 0, "bar_ms must be positive");
    let mut out: Vec<Bar> = Vec::new();
    for b in bars {
        let start_ms = b.start_ms.div_euclid(bar_ms) * bar_ms;
        match out.last_mut() {
            Some(last) if last.start_ms == start_ms => {
                last.close = b.close;
                last.high = last.high.max(b.high);
                last.low = last.low.min(b.low);
                last.volume = last.volume.saturating_add(b.volume);
                last.delta = last.delta.saturating_add(b.delta);
                last.trades = last.trades.saturating_add(b.trades);
                if b.close_kind != BarClose::NextBucket {
                    last.close_kind = b.close_kind;
                }
            }
            _ => {
                let mut coarse = *b;
                coarse.start_ms = start_ms;
                coarse.bar_ms = bar_ms;
                out.push(coarse);
            }
        }
    }
    out
}
