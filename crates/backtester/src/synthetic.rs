//! Synthetic scenario builder + stress presets (`docs/truth_engine_design.md`
//! §1.6: flash crash, burst, halt/quiet).
//!
//! A [`SyntheticScenario`] is an in-memory `SimEvent` stream — the exact
//! input domain [`crate::run_synthetic`] consumes, element-for-element what
//! the archive decoder produces from wire files. Events must carry
//! **monotone `ts_ns`** (sim time == event time; non-monotone input is a
//! caller bug and silently degrades materialization timing — the builder
//! does not sort for you).
//!
//! Builders panic on invalid raw prices/quantities (`price_raw <= 0`,
//! `qty_raw < 0`): scenario construction is programmer-facing test/bench
//! code, and a silently-swapped sign would corrupt the experiment rather
//! than the run.

use crate::strategy::SimEvent;
use dte_core::book::Side;
use dte_core::events::{Aggressor, BookUpdate, SnapshotKind, UpdateKind};
use dte_core::fixed::{Price, Qty};

/// Base sim time for the presets: `1_796_600_000_000_000_000` ns
/// (2026-12-07-ish epoch ns; matches the workspace synthetic-feed base).
pub const PRESET_BASE_NS: i64 = 1_796_600_000_000_000_000;

/// Build one absolute `Set` update (`qty_raw == 0` deletes the level).
///
/// # Panics
/// When `price_raw <= 0` or `qty_raw < 0` — invalid level, builder bug.
#[must_use]
pub fn set_update(side: Side, price_raw: i64, qty_raw: i64) -> BookUpdate {
    BookUpdate {
        side,
        price: Price::from_raw(price_raw)
            .unwrap_or_else(|e| panic!("set_update: invalid price_raw {price_raw}: {e}")),
        kind: UpdateKind::Set(
            Qty::from_raw(qty_raw)
                .unwrap_or_else(|e| panic!("set_update: invalid qty_raw {qty_raw}: {e}")),
        ),
    }
}

/// Build one incremental `Add` update (`delta_raw >= 0` — the wire format
/// carries non-negative qty; negative removals ride `Set(0)`).
///
/// # Panics
/// When `price_raw <= 0` or `delta_raw < 0`.
#[must_use]
pub fn add_update(side: Side, price_raw: i64, delta_raw: i64) -> BookUpdate {
    BookUpdate {
        side,
        price: Price::from_raw(price_raw)
            .unwrap_or_else(|e| panic!("add_update: invalid price_raw {price_raw}: {e}")),
        kind: UpdateKind::Add(
            Qty::from_raw(delta_raw)
                .unwrap_or_else(|e| panic!("add_update: invalid delta_raw {delta_raw}: {e}")),
        ),
    }
}

/// An in-memory synthetic event stream — the builder for stress scenarios
/// and known-answer tests. `Clone` is cheap enough for an offline tool and
/// lets a bench re-run the same scenario per iteration.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SyntheticScenario {
    events: Vec<SimEvent>,
}

impl SyntheticScenario {
    /// Empty scenario.
    #[must_use]
    pub fn new() -> SyntheticScenario {
        SyntheticScenario { events: Vec::new() }
    }

    /// Reserve capacity for `n` events.
    #[must_use]
    pub fn with_capacity(n: usize) -> SyntheticScenario {
        SyntheticScenario {
            events: Vec::with_capacity(n),
        }
    }

    /// Push a book event.
    ///
    /// # Panics
    /// Never (updates are pre-built `BookUpdate`s; validity was enforced by
    /// [`set_update`] / [`add_update`]).
    pub fn push_book(
        &mut self,
        ts_ns: i64,
        seq: u64,
        snapshot: SnapshotKind,
        updates: Vec<BookUpdate>,
    ) {
        self.events.push(SimEvent::Book {
            ts_local_ns: ts_ns,
            seq,
            snapshot,
            updates,
        });
    }

    /// Push a trade event.
    ///
    /// # Panics
    /// When `price_raw <= 0` or `qty_raw < 0`.
    pub fn push_trade(
        &mut self,
        ts_ns: i64,
        seq: u64,
        price_raw: i64,
        qty_raw: i64,
        aggressor: Option<Aggressor>,
    ) {
        let price = Price::from_raw(price_raw)
            .unwrap_or_else(|e| panic!("push_trade: invalid price_raw {price_raw}: {e}"));
        let qty = Qty::from_raw(qty_raw)
            .unwrap_or_else(|e| panic!("push_trade: invalid qty_raw {qty_raw}: {e}"));
        self.events.push(SimEvent::Trade {
            ts_local_ns: ts_ns,
            seq,
            price,
            qty,
            aggressor,
        });
    }

    /// Push a funding-rate sample.
    pub fn push_funding(&mut self, ts_ns: i64, seq: u64, rate_e9: i64) {
        self.events.push(SimEvent::Funding {
            ts_local_ns: ts_ns,
            seq,
            rate_e9,
        });
    }

    /// Push a reference-price sample.
    pub fn push_ref_price(&mut self, ts_ns: i64, seq: u64, mark_raw: i64, index_raw: i64) {
        self.events.push(SimEvent::RefPrice {
            ts_local_ns: ts_ns,
            seq,
            mark_raw,
            index_raw,
        });
    }

    /// The event stream, in push order.
    #[must_use]
    pub fn events(&self) -> &[SimEvent] {
        &self.events
    }

    /// Number of events.
    #[must_use]
    pub fn len(&self) -> usize {
        self.events.len()
    }

    /// Whether the scenario carries no events (`run_synthetic` rejects it).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    /// **Flash-crash preset** (`docs/truth_engine_design.md` §1.6): a
    /// two-sided book around 5000.0, one normal print, then the ask side
    /// evaporates and bids get smashed 500 ticks down with sell prints,
    /// followed by a partial (half-way) recovery.
    ///
    /// Timeline (relative, ms): `0` full book · `1` funding sample · `2`
    /// book refresh · `3` sell print into best bid · `4` crash: asks
    /// deleted, book re-centered 50_000 raw lower · `5` crash print ·
    /// `6` crash book refresh · `7` recovery to mid-crash · `8` final
    /// book refresh.
    #[must_use]
    pub fn flash_crash() -> SyntheticScenario {
        let t0 = PRESET_BASE_NS;
        const MS: i64 = 1_000_000;
        let mid: i64 = 50_000_000; // 5000.0
        const TICK: i64 = 100;
        const QTY: i64 = 200;
        let crash: i64 = 50_000; // 500 ticks = 5.0

        fn ladder(mid: i64, step: i64) -> (Vec<i64>, Vec<i64>) {
            (
                (1..=5).map(|k| mid - k * step).collect(),
                (1..=5).map(|k| mid + k * step).collect(),
            )
        }
        fn add_book(
            s: &mut SyntheticScenario,
            seq: u64,
            ts_ns: i64,
            bids: &[i64],
            asks: &[i64],
            wipe: &[(Side, i64)],
        ) {
            let mut updates = Vec::new();
            for (side, p) in wipe {
                updates.push(set_update(*side, *p, 0));
            }
            for (i, p) in bids.iter().enumerate() {
                updates.push(set_update(Side::Bid, *p, QTY - i as i64 * 10));
            }
            for (i, p) in asks.iter().enumerate() {
                updates.push(set_update(Side::Ask, *p, QTY - i as i64 * 10));
            }
            s.push_book(ts_ns, seq, SnapshotKind::None, updates);
        }

        let mut s = SyntheticScenario::with_capacity(16);
        let mut seq = 1u64;
        let (bids0, asks0) = ladder(mid, TICK);
        add_book(&mut s, seq, t0, &bids0, &asks0, &[]);
        seq += 1;
        s.push_funding(t0 + MS, seq, 100_000); // 1e-4
        seq += 1;
        add_book(&mut s, seq, t0 + 2 * MS, &bids0, &asks0, &[]);
        seq += 1;
        // Normal print into the best bid (fills a resting post-only bid there).
        s.push_trade(
            t0 + 3 * MS,
            seq,
            mid - TICK,
            3_000_000,
            Some(Aggressor::Sell),
        );
        seq += 1;
        // Crash: old book wiped, everything re-centers 500 ticks lower.
        let (cbids, casks) = ladder(mid - crash, TICK);
        let wipe1: Vec<(Side, i64)> = bids0
            .iter()
            .map(|p| (Side::Bid, *p))
            .chain(asks0.iter().map(|p| (Side::Ask, *p)))
            .collect();
        add_book(&mut s, seq, t0 + 4 * MS, &cbids, &casks, &wipe1);
        seq += 1;
        s.push_trade(
            t0 + 5 * MS,
            seq,
            mid - crash - TICK,
            5_000_000,
            Some(Aggressor::Sell),
        );
        seq += 1;
        add_book(&mut s, seq, t0 + 6 * MS, &cbids, &casks, &[]);
        seq += 1;
        // Partial recovery: half-way back up.
        let (rbids, rasks) = ladder(mid - crash / 2, TICK);
        let wipe2: Vec<(Side, i64)> = cbids
            .iter()
            .map(|p| (Side::Bid, *p))
            .chain(casks.iter().map(|p| (Side::Ask, *p)))
            .collect();
        add_book(&mut s, seq, t0 + 7 * MS, &rbids, &rasks, &wipe2);
        seq += 1;
        add_book(&mut s, seq, t0 + 8 * MS, &rbids, &rasks, &[]);
        s
    }

    /// **Burst preset**: a steady two-sided book around 5000.0 and 240
    /// rapid alternating prints (2 ms apart, 5 ms book refreshes) — queue
    /// churn and cancel-vs-fill races without a trend.
    #[must_use]
    pub fn burst() -> SyntheticScenario {
        let t0 = PRESET_BASE_NS;
        const MS: i64 = 1_000_000;
        let mid: i64 = 50_000_000;
        const TICK: i64 = 100;
        let mut s = SyntheticScenario::with_capacity(256);
        let mut seq = 1u64;
        s.push_book(
            t0,
            seq,
            SnapshotKind::None,
            vec![
                set_update(Side::Bid, mid - TICK, 100),
                set_update(Side::Bid, mid - 2 * TICK, 100),
                set_update(Side::Ask, mid + TICK, 100),
                set_update(Side::Ask, mid + 2 * TICK, 100),
            ],
        );
        seq += 1;
        for k in 0..240i64 {
            let ts = t0 + (3 + 2 * k) * MS;
            if k % 5 == 4 {
                // Book refresh: refill both best levels (absolute Set).
                s.push_book(
                    ts,
                    seq,
                    SnapshotKind::None,
                    vec![
                        set_update(Side::Bid, mid - TICK, 100),
                        set_update(Side::Ask, mid + TICK, 100),
                    ],
                );
            } else {
                let (price, agg) = if k % 2 == 0 {
                    (mid + TICK, Aggressor::Buy)
                } else {
                    (mid - TICK, Aggressor::Sell)
                };
                s.push_trade(ts, seq, price, 50 + (k % 7) * 10, Some(agg));
            }
            seq += 1;
        }
        s
    }

    /// **Quiet preset** (halt-like): a wide two-sided book, then sparse
    /// tiny depth flickers every ~4 s — no trades, no trend. The equity of
    /// a passive strategy stays constant: the zero-variance input for the
    /// Sharpe gate.
    #[must_use]
    pub fn quiet() -> SyntheticScenario {
        let t0 = PRESET_BASE_NS;
        const S: i64 = 1_000_000_000;
        let mid: i64 = 50_000_000;
        let mut s = SyntheticScenario::with_capacity(32);
        let mut seq = 1u64;
        s.push_book(
            t0,
            seq,
            SnapshotKind::None,
            vec![
                set_update(Side::Bid, mid - 10_000, 50),
                set_update(Side::Ask, mid + 10_000, 50),
            ],
        );
        seq += 1;
        for k in 1..30i64 {
            let ts = t0 + k * 2 * S;
            let side = if k % 2 == 0 { Side::Bid } else { Side::Ask };
            let price = mid + if k % 2 == 0 { -10_000 } else { 10_000 };
            s.push_book(
                ts,
                seq,
                SnapshotKind::None,
                vec![set_update(side, price, 50 + k % 7)],
            );
            seq += 1;
        }
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn presets_are_monotone_and_populated() {
        for (name, s) in [
            ("flash", SyntheticScenario::flash_crash()),
            ("burst", SyntheticScenario::burst()),
            ("quiet", SyntheticScenario::quiet()),
        ] {
            assert!(!s.is_empty(), "{name} preset is empty");
            let mut prev = i64::MIN;
            for ev in s.events() {
                assert!(
                    ev.ts_local_ns() >= prev,
                    "{name} preset ts regression at seq {}",
                    ev.seq()
                );
                prev = ev.ts_local_ns();
            }
        }
        assert!(SyntheticScenario::flash_crash().len() >= 9);
        assert!(SyntheticScenario::burst().len() >= 240);
    }
}
