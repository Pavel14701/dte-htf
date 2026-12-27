//! ADR-0007 G1 gate: 1-minute and 5-minute trade bars from the FROZEN
//! archive, per symbol — counts, gap accounting and the structural
//! asserts; the bars are also written as CSV under `target/bars/` for the
//! offline research path (ADR-0007 p. 5: the Python indicator is an
//! offline reference only, never the production source).
//!
//! Time axis: the sim's event time (`ts_local`; asserted EQUAL to the
//! exchange time on this archive — bar buckets and the feature rows'
//! `ts_ms` must be the same clock). `SimEvent` hides the control-plane gap
//! markers, so a silence longer than [`GAP_MS`] between consecutive prints
//! is the gap marker here.
//!
//! ```sh
//! DTE_ARCHIVE_DIR="C:/Users/Pashtet/Desktop/dte-htf/data/frozen_v07" \
//!   cargo test --release -j 2 -p dte-alpha --test gate_bars -- --ignored --nocapture
//! ```
//! (run from the workspace root; NEVER `data/live` — a recorder may be
//! writing to it).

use std::path::{Path, PathBuf};

use dte_alpha::bars::{roll_up, Bar, BarAggregator, BarClose};
use dte_backtester::{Action, EventCtx, SimConfig, SimEvent, Strategy};

const M: i64 = 60_000;
const FIVE_M: i64 = 5 * M;
/// A print silence longer than this (ms) is treated as a no-data gap.
const GAP_MS: i64 = 60_000;
const SYMBOLS: [&str; 3] = ["sym1", "sym2", "sym3"];

/// Trade-only strategy feeding both aggregators from the sim's event
/// stream and keeping every completed bar.
struct BarTap {
    m1: BarAggregator,
    m5: BarAggregator,
    bars_1m: Vec<Bar>,
    bars_5m: Vec<Bar>,
    prints: u64,
    unmarked: u64,
    last_print_ms: i64,
    longest_gap_ms: i64,
}

impl Strategy for BarTap {
    fn on_event(&mut self, ctx: &EventCtx<'_>) -> Vec<Action> {
        let SimEvent::Trade {
            ts_local_ns,
            price,
            qty,
            aggressor,
            ..
        } = ctx.event
        else {
            return vec![];
        };
        let ts_ms = ts_local_ns / 1_000_000;
        if self.prints > 0 && ts_ms - self.last_print_ms > GAP_MS {
            self.longest_gap_ms = self.longest_gap_ms.max(ts_ms - self.last_print_ms);
            self.bars_1m.extend(self.m1.push_gap());
            self.bars_5m.extend(self.m5.push_gap());
        }
        self.last_print_ms = ts_ms;
        self.prints += 1;
        self.unmarked += u64::from(aggressor.is_none());
        let (p, q) = (price.raw(), qty.raw());
        self.bars_1m
            .extend(self.m1.push_trade(ts_ms, p, q, *aggressor));
        self.bars_5m
            .extend(self.m5.push_trade(ts_ms, p, q, *aggressor));
        vec![]
    }
}

/// `ts_local − ts_exchange` of the archive's first event (ms) — the bars
/// are bucketed on the sim clock, which must BE the exchange clock here.
fn local_minus_exchange_ms(files: &[PathBuf]) -> i64 {
    use dte_recfmt::{
        decode_event, ChunkHeader, FileHeader, WireEvent, CHUNK_HEADER_SIZE, FILE_HEADER_SIZE,
    };
    let data = std::fs::read(&files[0]).expect("archive readable for the clock check");
    FileHeader::decode(&data).expect("header");
    let pos = FILE_HEADER_SIZE;
    let ch = ChunkHeader::decode(&data[pos..pos + CHUNK_HEADER_SIZE]).expect("chunk header");
    let payload = &data[pos + CHUNK_HEADER_SIZE..pos + CHUNK_HEADER_SIZE + ch.payload_len as usize];
    let (ev, _) = decode_event(payload).expect("first event");
    match &ev {
        WireEvent::Book(d) => d.ts.local_ns / 1_000_000 - d.ts.exchange_ms,
        _ => 0,
    }
}

/// `YYYY-MM-DD HH:MM` UTC of an epoch-ms timestamp (proleptic Gregorian).
fn utc(ts_ms: i64) -> String {
    let (days, rem) = (ts_ms.div_euclid(86_400_000), ts_ms.rem_euclid(86_400_000));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}",
        rem / 3_600_000,
        rem % 3_600_000 / 60_000
    )
}

/// Structural invariants of a bar list: aligned buckets, OHLC order,
/// |delta| ≤ volume, strict time order.
fn check_invariants(bars: &[Bar], what: &str) {
    for (i, b) in bars.iter().enumerate() {
        assert_eq!(b.start_ms % b.bar_ms, 0, "{what}[{i}]: unaligned bucket");
        assert!(
            b.low > 0 && b.low <= b.open.min(b.close) && b.high >= b.open.max(b.close),
            "{what}[{i}]: {b:?}"
        );
        assert!(
            b.delta.abs() <= b.volume && b.trades >= 1,
            "{what}[{i}]: {b:?}"
        );
        if i > 0 {
            assert!(
                b.start_ms >= bars[i - 1].start_ms,
                "{what}[{i}]: time order"
            );
        }
    }
}

/// Write a bar list as CSV (scratch output for the offline research path).
fn write_csv(path: &Path, bars: &[Bar]) {
    let mut s = String::from("start_ms,open,high,low,close,volume,delta,trades,close_kind\n");
    for b in bars {
        let kind = match b.close_kind {
            BarClose::NextBucket => "next",
            BarClose::Gap => "gap",
            BarClose::StreamEnd => "end",
        };
        s.push_str(&format!(
            "{},{},{},{},{},{},{},{},{}\n",
            b.start_ms, b.open, b.high, b.low, b.close, b.volume, b.delta, b.trades, kind
        ));
    }
    std::fs::write(path, s).unwrap_or_else(|e| panic!("{} writable: {e}", path.display()));
}

/// Count of bars per close kind: `(whole, gap-cut, stream-end)`.
fn kinds(bars: &[Bar]) -> (usize, usize, usize) {
    (
        bars.iter()
            .filter(|b| b.close_kind == BarClose::NextBucket)
            .count(),
        bars.iter()
            .filter(|b| b.close_kind == BarClose::Gap)
            .count(),
        bars.iter()
            .filter(|b| b.close_kind == BarClose::StreamEnd)
            .count(),
    )
}

/// ADR-0007 G1 — see the module doc. Counts PRINTED, structure ASSERTED.
#[test]
#[ignore = "G1 BARS — needs the FROZEN archive: DTE_ARCHIVE_DIR=<frozen_v07 abs path>"]
fn gate_bars_from_archive() {
    let t0 = std::time::Instant::now();
    let root = PathBuf::from(
        std::env::var("DTE_ARCHIVE_DIR").unwrap_or_else(|_| "data/frozen_v07".into()),
    );
    let out_dir = PathBuf::from("target/bars");
    std::fs::create_dir_all(&out_dir).expect("target/bars creatable");

    for sym in SYMBOLS {
        println!("=== {sym} ===");
        let mut files: Vec<PathBuf> = std::fs::read_dir(root.join(sym))
            .unwrap_or_else(|e| panic!("archive {sym} readable: {e}"))
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("dte"))
            .collect();
        assert!(!files.is_empty(), "archive {sym}: no .dte files");
        files.sort();
        let offset = local_minus_exchange_ms(&files);
        assert_eq!(
            offset, 0,
            "{sym}: sim clock ≠ exchange clock — bars would not share the feature rows' time axis"
        );

        let mut tap = BarTap {
            m1: BarAggregator::new(M),
            m5: BarAggregator::new(FIVE_M),
            bars_1m: Vec::new(),
            bars_5m: Vec::new(),
            prints: 0,
            unmarked: 0,
            last_print_ms: 0,
            longest_gap_ms: 0,
        };
        dte_backtester::run_archive(&files, &mut tap, &SimConfig::default()).expect("sim runs");
        tap.bars_1m.extend(tap.m1.finish());
        tap.bars_5m.extend(tap.m5.finish());

        check_invariants(&tap.bars_1m, "1m");
        check_invariants(&tap.bars_5m, "5m");
        assert!(tap.prints > 10_000, "{sym}: too few prints for a bar gate");
        let k1 = kinds(&tap.bars_1m);
        let k5 = kinds(&tap.bars_5m);
        assert!(k1.0 > 100, "{sym}: too few whole 1-minute bars");
        let vol_1m: i128 = tap.bars_1m.iter().map(|b| b.volume as i128).sum();
        println!(
            "  {} prints (unmarked {}) from {} to {}; longest print silence {:.1} h",
            tap.prints,
            tap.unmarked,
            utc(tap.bars_1m[0].start_ms),
            utc(tap.bars_1m.last().unwrap().end_ms()),
            tap.longest_gap_ms as f64 / 3_600_000.0
        );
        println!(
            "  1m bars: {} (whole {}, gap-cut {}, stream-end {}); 5m bars: {} (whole {}, gap-cut {}, stream-end {})",
            tap.bars_1m.len(),
            k1.0,
            k1.1,
            k1.2,
            tap.bars_5m.len(),
            k5.0,
            k5.1,
            k5.2
        );
        println!(
            "  mean 1m volume {:.4} coin (the natural size scale of a 1-minute decision); last whole 1m close {} raw",
            vol_1m as f64 / 1e6 / tap.bars_1m.len().max(1) as f64,
            tap.bars_1m.iter().rev().find(|b| b.is_whole()).map_or(0, |b| b.close),
        );

        // Roll-up identity: the direct 5-minute aggregation must equal the
        // 1m → 5m roll-up — unless a gap cut and re-opened the SAME 5m
        // bucket (two direct bars with one start; a roll-up cannot show it).
        let reopened = tap
            .bars_5m
            .windows(2)
            .filter(|w| w[0].start_ms == w[1].start_ms)
            .count();
        let rolled = roll_up(&tap.bars_1m, FIVE_M);
        if reopened == 0 {
            assert_eq!(rolled, tap.bars_5m, "{sym}: direct 5m ≠ roll_up(1m)");
            println!(
                "  roll-up check: direct 5m == roll_up(1m) on all {} bars",
                rolled.len()
            );
        } else {
            println!(
                "  roll-up check: {reopened} re-opened 5m bucket(s) after a gap — identity not assertable there ({} direct vs {} rolled-up bars)",
                tap.bars_5m.len(),
                rolled.len()
            );
        }

        for (res, bars) in [("1m", &tap.bars_1m), ("5m", &tap.bars_5m)] {
            let path = out_dir.join(format!("{sym}_{res}.csv"));
            write_csv(&path, bars);
            println!("  wrote {} ({} rows)", path.display(), bars.len());
        }
    }
    println!("total t={:?}", t0.elapsed());
}
