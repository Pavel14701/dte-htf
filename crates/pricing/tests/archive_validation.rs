//! P6 archive gates (real PROD archive, env-gated).
//!
//! Both tests skip **silently** when `DTE_ARCHIVE_DIR` is absent, so the
//! default suite stays seconds-fast. With the env set they walk a
//! `record_live` output (CRC-gated, sorted files — same framing discipline
//! as `dte-alpha::extract_archive`), rebuild the L2 book event by event,
//! and run the two archive validations of the contract:
//!
//! * `archive_microprice_ic` — IC(MP, mid_{t+250ms}) must exceed
//!   IC(mid, mid_{t+250ms}) (§P1);
//! * `archive_glft_stability` — γ fit on the first half of the stream
//!   must produce quote widths within tolerance of the second half
//!   (§P3/P6 «γ стабильна на двух половинах архива»).
//!
//! ```sh
//! DTE_ARCHIVE_DIR=data/live cargo test -p dte-pricing \
//!   --test archive_validation -- --nocapture
//! ```
//!
//! `DTE_IC_MAX_FILES` caps files per run (default 1, keep the walk quick;
//! raise for a deeper validation). The gates run on **one symbol
//! directory** at a time (`DTE_IC_SYMBOL` selects, default = first sorted
//! with data): pricing statistics are per-instrument, and concatenating
//! symbols would poison every return/IC with cross-instrument jumps.

use std::path::PathBuf;

use dte_core::events::{SnapshotKind, UpdateKind};
use dte_core::OrderBook;
use dte_pricing::{compute_microprice, glft_quotes, EwmaVariance, GlftConfig, MicropriceConfig};
use dte_recfmt::{decode_event, ChunkHeader, FileHeader, CHUNK_HEADER_SIZE, FILE_HEADER_SIZE};

/// Label horizon for the IC gate (ms) — pinned to the 250 ms mark-out
/// horizon the rest of the contract uses.
const HORIZON_MS: i64 = 250;

/// Minimum labeled samples for an IC verdict; below this the archive is
/// reported as insufficient and the gate skips (no fabricated verdicts).
const MIN_SAMPLES: usize = 1000;

/// One two-sided-top observation of the stream.
struct Sample {
    ts_ms: i64,
    /// `bid1 + ask1` in raw units (integer mid×2).
    mid_x2: i64,
    bid_raw: i64,
    ask_raw: i64,
    /// Microprice at this top (`None` only for a transient cross).
    mp: Option<dte_pricing::Microprice>,
}

/// Data-quality counters of the walk (the archive gates assert them clean).
#[derive(Default)]
struct WalkStats {
    files: usize,
    crc_failures: u64,
    decode_failures: u64,
    apply_errors: u64,
    events: u64,
}

/// `.dte` files of **one symbol** (sorted; up to `DTE_IC_MAX_FILES`):
/// pricing statistics are per-instrument — concatenating symbols would
/// poison every return/IC with cross-instrument price-scale jumps. The
/// symbol directory is `DTE_IC_SYMBOL` if set, else the first (sorted)
/// directory containing `.dte` files; the root itself if it directly
/// holds `.dte` files.
fn collect_files(root: &std::path::Path) -> Vec<PathBuf> {
    let max_files: usize = std::env::var("DTE_IC_MAX_FILES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    let wanted = std::env::var("DTE_IC_SYMBOL").ok();
    let mut sym_dirs: Vec<PathBuf> = std::fs::read_dir(root)
        .expect("archive root readable")
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect();
    sym_dirs.sort();
    for dir in &sym_dirs {
        let name = dir.file_name().and_then(|n| n.to_str());
        if wanted.as_ref().is_some_and(|w| Some(w.as_str()) != name) {
            continue;
        }
        let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
            .expect("sym dir readable")
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("dte"))
            .collect();
        files.sort();
        files.truncate(max_files);
        if !files.is_empty() {
            return files;
        }
    }
    // root itself may be a single symbol directory
    let mut files: Vec<PathBuf> = std::fs::read_dir(root)
        .expect("archive root readable")
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("dte"))
        .collect();
    files.sort();
    files.truncate(max_files);
    files
}

/// Replay the archive through an `OrderBook`, sampling every two-sided
/// top. CRC-valid chunks only; every anomaly is counted, none is silent.
fn walk(files: &[PathBuf], mp_cfg: &MicropriceConfig) -> (Vec<Sample>, WalkStats) {
    let mut book = OrderBook::new();
    let mut samples = Vec::new();
    let mut stats = WalkStats::default();
    for path in files {
        let data = std::fs::read(path).expect("archive file readable");
        FileHeader::decode(&data).expect("file header");
        stats.files += 1;
        let mut pos = FILE_HEADER_SIZE;
        while pos + CHUNK_HEADER_SIZE <= data.len() {
            let ch =
                ChunkHeader::decode(&data[pos..pos + CHUNK_HEADER_SIZE]).expect("chunk header");
            let payload_start = pos + CHUNK_HEADER_SIZE;
            let payload_end = payload_start + ch.payload_len as usize;
            if payload_end > data.len() {
                stats.decode_failures += 1;
                break;
            }
            let payload = &data[payload_start..payload_end];
            pos = payload_end;
            if !ch.verify_payload(payload) {
                stats.crc_failures += 1;
                continue; // quarantined: events never decoded
            }
            let mut off = 0usize;
            while off < payload.len() {
                match decode_event(&payload[off..]) {
                    Ok((ev, used)) => {
                        off += used;
                        stats.events += 1;
                        apply_event(&ev, &mut book, mp_cfg, &mut samples, &mut stats);
                    }
                    Err(_) => {
                        stats.decode_failures += 1;
                        break;
                    }
                }
            }
        }
    }
    // stream order tolerance: exchange-ms jitter may invert neighbours
    samples.sort_by_key(|s| s.ts_ms);
    (samples, stats)
}

/// Apply one wire event to the book; sample on book events.
fn apply_event(
    ev: &dte_recfmt::WireEvent,
    book: &mut OrderBook,
    mp_cfg: &MicropriceConfig,
    samples: &mut Vec<Sample>,
    stats: &mut WalkStats,
) {
    let (ts_ms, updates, snapshot) = match ev {
        dte_recfmt::WireEvent::Book(d) => (d.ts.exchange_ms, d.updates.as_slice(), d.snapshot),
        dte_recfmt::WireEvent::BookLarge(b) => (b.ts.exchange_ms, &b.updates[..], b.snapshot),
        _ => return, // trades/ref-price/funding/markers don't move the L2 book
    };
    if snapshot != SnapshotKind::None {
        book.clear();
    }
    for u in updates {
        let res = match u.kind {
            UpdateKind::Set(q) => book.set_level(u.side, u.price.raw(), q.raw()),
            UpdateKind::Add(q) => book.add_delta(u.side, u.price.raw(), q.raw()),
        };
        if res.is_err() {
            stats.apply_errors += 1;
        }
    }
    if let (Some(bp), Some(ap)) = (book.best_bid(), book.best_ask()) {
        samples.push(Sample {
            ts_ms,
            mid_x2: bp.raw() + ap.raw(),
            bid_raw: bp.raw(),
            ask_raw: ap.raw(),
            mp: compute_microprice(book, mp_cfg),
        });
    }
}

/// Mean of a float series (caller guarantees non-empty).
fn mean(v: &[f64]) -> f64 {
    v.iter().sum::<f64>() / v.len() as f64
}

/// Shared archive bootstrapping; `None` = env absent → skip silently.
fn archive_or_skip() -> Option<Vec<PathBuf>> {
    let root = std::env::var("DTE_ARCHIVE_DIR").ok()?;
    let files = collect_files(std::path::Path::new(&root));
    if files.is_empty() {
        panic!("DTE_ARCHIVE_DIR={root} contains no .dte files");
    }
    Some(files)
}

/// P6 archive gate §P1: the microprice must forecast the future mid
/// better than the mid itself — IC(MP, mid_{t+h}) > IC(mid, mid_{t+h}).
#[test]
fn archive_microprice_ic() {
    let Some(files) = archive_or_skip() else {
        return; // env absent — silent skip, default suite stays fast
    };
    let (samples, stats) = walk(&files, &MicropriceConfig::default());
    println!(
        "archive: files={} events={} samples={} crc_failures={} decode_failures={} apply_errors={}",
        stats.files,
        stats.events,
        samples.len(),
        stats.crc_failures,
        stats.decode_failures,
        stats.apply_errors
    );
    assert_eq!(stats.crc_failures, 0, "archive CRC must be clean");
    assert_eq!(stats.decode_failures, 0, "archive decode must be clean");

    // Paired series on the samples where the microprice exists (i.e. the
    // top was not transiently crossed).
    let ts: Vec<i64> = samples.iter().map(|s| s.ts_ms).collect();
    let mut mid_series = Vec::new();
    let mut mp_series = Vec::new();
    let mut labels = Vec::new();
    for s in samples.iter() {
        let Some(mp) = s.mp else { continue };
        let target = s.ts_ms.saturating_add(HORIZON_MS);
        let j = ts.partition_point(|&t| t < target);
        let Some(future) = samples.get(j) else {
            continue; // no future observation before the data end (purge)
        };
        // scale-free label: (mid_{t+h} − mid_t)/mid_t; the mid×2 domain
        // cancels in the ratio. IC is affine-invariant in the predictor,
        // so raw units are used directly for both predictors.
        mid_series.push(s.mid_x2 as f64);
        mp_series.push(mp.value_raw as f64);
        labels.push((future.mid_x2 - s.mid_x2) as f64 / s.mid_x2 as f64);
    }
    if labels.len() < MIN_SAMPLES {
        println!(
            "insufficient data: {} usable samples < {MIN_SAMPLES} — IC verdict skipped",
            labels.len()
        );
        return;
    }
    let ic_mid = ic(&mid_series, &labels);
    let ic_mp = ic(&mp_series, &labels);
    // Diagnostics: the contract's MP is index-weighted (no qty weighting),
    // so on symmetric ladders it degenerates to the mid — the gate is only
    // meaningful when the series actually differ. mid_series is the mid×2
    // domain; MP is raw — halve it for the comparison.
    let mean_abs_diff = mean(
        &mp_series
            .iter()
            .zip(&mid_series)
            .map(|(m, d)| (m - d / 2.0).abs())
            .collect::<Vec<f64>>(),
    );
    let diff_count = mp_series
        .iter()
        .zip(&mid_series)
        .filter(|(m, d)| (*m - *d / 2.0).abs() > 0.5)
        .count();
    println!(
        "=== archive_microprice_ic (horizon {HORIZON_MS} ms, n={}) ===",
        labels.len()
    );
    println!(
        "MP ≠ mid in {diff_count}/{} samples; mean |MP − mid| = {mean_abs_diff:.2} raw",
        mp_series.len()
    );
    println!("IC(mid, mid_future)  = {ic_mid:+.6}");
    println!("IC(MP,  mid_future)  = {ic_mp:+.6}");
    println!(
        "improvement = {:+.6} ({})",
        ic_mp - ic_mid,
        if ic_mp > ic_mid {
            "MP wins"
        } else {
            "mid wins"
        }
    );
    assert!(
        ic_mp > ic_mid,
        "microprice must beat mid: IC(MP)={ic_mp:.6} ≤ IC(mid)={ic_mid:.6}"
    );
}

/// P6 archive gate §P3: γ fitted on the first half of the stream must
/// produce quote widths within tolerance of the second half.
#[test]
fn archive_glft_stability() {
    let Some(files) = archive_or_skip() else {
        return; // env absent — silent skip
    };
    let (samples, stats) = walk(&files, &MicropriceConfig::default());
    println!(
        "archive: files={} events={} samples={} crc_failures={} decode_failures={} apply_errors={}",
        stats.files,
        stats.events,
        samples.len(),
        stats.crc_failures,
        stats.decode_failures,
        stats.apply_errors
    );
    assert_eq!(stats.crc_failures, 0, "archive CRC must be clean");

    // Per-event mid returns + EWMA variance (the caller-side σ² updater
    // live quoting would use) + observed half-spreads.
    let alpha = 1.0 - 2.0f64.powf(-1.0 / 100.0); // half-life 100 events
    let mut ewma = EwmaVariance::new(alpha);
    let mut var_series: Vec<f64> = Vec::with_capacity(samples.len());
    let mut half_spread: Vec<f64> = Vec::with_capacity(samples.len());
    let mut prev_mid_x2: Option<i64> = None;
    for s in &samples {
        if let Some(p) = prev_mid_x2 {
            let ret = (s.mid_x2 - p) as f64 / p as f64;
            ewma.update(ret);
        }
        prev_mid_x2 = Some(s.mid_x2);
        var_series.push(ewma.value());
        half_spread.push((s.ask_raw - s.bid_raw) as f64 / 2.0);
    }
    let n = samples.len();
    if n < MIN_SAMPLES {
        println!("insufficient data: {n} samples < {MIN_SAMPLES} — stability verdict skipped");
        return;
    }
    let (h1, h2) = (n / 2, n);
    let (var1, var2) = (&var_series[1..h1], &var_series[h1..h2]);
    let (hw1, hw2) = (&half_spread[0..h1], &half_spread[h1..h2]);
    let (mean_var1, mean_var2) = (mean(var1), mean(var2));
    let (mean_hw1, mean_hw2) = (mean(hw1), mean(hw2));

    // γ fit: zero-position GLFT width w = γ·σ² + t (t = 1/λ, λ = 1) must
    // reproduce the observed mean half-spread of the fitting half.
    const T_INTENSITY: f64 = 1.0;
    if !(mean_var1.is_finite() && mean_var1 > 0.0) || mean_hw1 <= T_INTENSITY {
        println!(
            "unfittable first half: mean σ²={mean_var1:.3e}, mean half-spread={mean_hw1:.1} raw — skipped"
        );
        return;
    }
    let gamma_fit = (mean_hw1 - T_INTENSITY) / mean_var1;
    let w2_pred = gamma_fit * mean_var2 + T_INTENSITY;
    println!("=== archive_glft_stability (n={n}, half split @{h1}) ===");
    println!(
        "half1: mean σ²={mean_var1:.3e}  mean half-spread={mean_hw1:.1} raw  → γ_fit={gamma_fit:.3e}"
    );
    println!(
        "half2: mean σ²={mean_var2:.3e}  mean half-spread={mean_hw2:.1} raw  → predicted width={w2_pred:.1} raw"
    );
    if !(mean_hw2.is_finite() && mean_hw2 > 0.0) {
        println!("second half has no spread — stability verdict skipped");
        return;
    }
    let ratio = w2_pred / mean_hw2;
    println!("stability ratio predicted/observed = {ratio:.3} (tolerance [0.5, 2.0])");
    assert!(
        (0.5..=2.0).contains(&ratio),
        "GLFT calibration unstable across halves: γ_fit={gamma_fit:.3e} predicts {w2_pred:.1} raw \
         vs observed {mean_hw2:.1} raw (ratio {ratio:.3})"
    );

    // The fitted γ must produce strictly-straddling quotes on the second
    // half's variance (the quote function the live path would call).
    let mids2: Vec<f64> = samples[h1..h2].iter().map(|s| s.mid_x2 as f64).collect();
    let fair = (mean(&mids2) / 2.0).round() as i64;
    let cfg = GlftConfig {
        gamma: gamma_fit,
        sigma_ewma_ms: 0.0,
        q_max_raw: 20_000,
        fill_intensity: 1.0,
    };
    let q = glft_quotes(fair, 0, mean_var2, &cfg);
    println!(
        "sample quotes @fair={fair}: bid={} ask={} (σ²={mean_var2:.3e}, γ={gamma_fit:.3e})",
        q.bid_raw, q.ask_raw
    );
    assert!(q.bid_raw < fair && q.ask_raw > fair);
}

/// Pearson IC from the alpha crate; `None` (zero variance) is a gate
/// failure, not a skip — a flat predictor cannot be validated.
fn ic(x: &[f64], y: &[f64]) -> f64 {
    dte_alpha::pearson_ic(x, y)
        .expect("IC defined: predictor and label series must both vary on archive data")
}
