//! Real-archive information-coefficient report (PR 5 smoke, contract
//! §2.3: "IC(feature, label) per horizon").
//!
//! ```sh
//! DTE_ARCHIVE_DIR=data/live cargo test -p dte-alpha --test live_archive_ic -- --ignored --nocapture
//! ```
//!
//! Walks up to `DTE_IC_MAX_FILES` (default 1, keep the smoke quick)
//! `.dte` files per symbol directory of a record_live output, extracts
//! feature rows and prints the Pearson IC of every feature against the
//! forward mid return at horizons 50/250/1000 ms. Skips silently when
//! `DTE_ARCHIVE_DIR` is absent.

use std::path::PathBuf;

use dte_alpha::{extract_archive, label_rows, pearson_ic, FeatureConfig, FEATURE_NAMES};

const HORIZONS_MS: [i64; 3] = [50, 250, 1000];

#[test]
#[ignore = "set DTE_ARCHIVE_DIR to a record_live output directory"]
fn archive_feature_ic_report() {
    let Ok(root) = std::env::var("DTE_ARCHIVE_DIR") else {
        println!("DTE_ARCHIVE_DIR not set — skipping the env-gated archive smoke");
        return;
    };
    let max_files: usize = std::env::var("DTE_IC_MAX_FILES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    let root = PathBuf::from(root);
    let mut any = false;
    let mut sym_dirs: Vec<PathBuf> = std::fs::read_dir(&root)
        .expect("archive root readable")
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect();
    sym_dirs.sort();
    for sym_dir in sym_dirs {
        let mut files: Vec<PathBuf> = std::fs::read_dir(&sym_dir)
            .expect("sym dir readable")
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("dte"))
            .collect();
        files.sort();
        if files.is_empty() {
            continue;
        }
        files.truncate(max_files);
        let cfg = FeatureConfig::default();
        let extraction = extract_archive(&files, &cfg).expect("archive extracts");
        let stats = &extraction.stats;
        assert_eq!(stats.crc_failures, 0, "archive CRC must be clean");
        assert_eq!(
            stats.event_count_mismatches, 0,
            "archive event counts must be exact"
        );
        let mut rows = extraction.rows;
        // Time-order tolerance check (real feeds may jitter by arrival).
        let inversions = rows.windows(2).filter(|w| w[1].ts_ms < w[0].ts_ms).count();
        rows.sort_by_key(|r| r.ts_ms);
        let span = match (rows.first(), rows.last()) {
            (Some(a), Some(b)) => b.ts_ms - a.ts_ms,
            _ => 0,
        };
        println!(
            "=== {:?} === files={} events={} rows={} span_ms={} inversions={} crc_failures={} \
             count_mismatches={} apply_errors={}",
            sym_dir.file_name().unwrap_or(sym_dir.as_os_str()),
            stats.files,
            stats.events_read,
            rows.len(),
            span,
            inversions,
            stats.crc_failures,
            stats.event_count_mismatches,
            stats.apply_errors,
        );
        any = true;
        for horizon in HORIZONS_MS {
            let labeled = label_rows(&rows, horizon);
            if labeled.len() < 100 {
                println!(
                    "  horizon {horizon:>4} ms: only {} labeled rows — skipped",
                    labeled.len()
                );
                continue;
            }
            print!("  horizon {horizon:>4} ms: n={:<8}", labeled.len());
            for (j, name) in FEATURE_NAMES.iter().enumerate() {
                let feats: Vec<f64> = labeled.iter().map(|r| r.features[j]).collect();
                let labels: Vec<f64> = labeled.iter().map(|r| r.label).collect();
                match pearson_ic(&feats, &labels) {
                    Some(v) => print!("  {name}={v:+.4}"),
                    None => print!("  {name}=n/a"),
                }
            }
            println!();
        }
    }
    assert!(
        any,
        "no .dte files under {root:?} — is this a record_live dir?"
    );
}
