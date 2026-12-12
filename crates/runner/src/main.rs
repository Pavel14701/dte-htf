//! `dte-runner` CLI — the live/paper pipeline binary
//! (`docs/runner_design.md`).
//!
//! ```text
//! dte-runner --mode paper --data-dir data/live --symbols BTCUSDT,ETHUSDT \
//!            --testnet --max-runtime-secs 3600 --model-json model.json
//! ```
//!
//! Loop: create the [`Pipeline`], `poll_cycle` until done (stop file
//! `<data-dir>/STOP` or `--max-runtime-secs`), print cumulative stats
//! every 30 s, finalize recorders with `shutdown()`. Graceful stop =
//! create the STOP file; Ctrl-C is not intercepted in v0 (documented).
//!
//! Without `--model-json` the pipeline runs the zero-signal model — the
//! strategy stays Flat and places nothing (a safe paper default).

use std::path::PathBuf;
use std::time::{Duration, Instant};

use dte_runner::pipeline::{load_model_file, Pipeline, PipelineConfig, RunMode};
use dte_runner::STOP_FILE_NAME;

/// Parsed CLI arguments (`parse_args`).
struct Args {
    mode: RunMode,
    data_dir: PathBuf,
    symbols: Vec<String>,
    testnet: bool,
    max_runtime_secs: Option<u64>,
    model_json: Option<PathBuf>,
    watchdog_addr: Option<String>,
    watchdog_hb_ms: u64,
    cfg: PipelineConfig,
}

const USAGE: &str = "\
dte-runner — live/paper pipeline (docs/runner_design.md)

USAGE:
  dte-runner [FLAGS]

FLAGS:
  --mode <paper|live>            run mode (default: paper; live is not implemented in v0)
  --data-dir <path>              archive root, one subdir per symbol (default: data/live)
  --symbols <A,B,C>              comma-separated symbols (default: BTCUSDT)
  --testnet                      Bybit testnet endpoints (default)
  --mainnet                      Bybit production endpoints
  --max-runtime-secs <N>         stop after N seconds of wall time
  --model-json <path>            RidgeModel::to_json file (default: zero-signal model, no orders)
  --watchdog-addr <ip:port>      dte-watchdog control channel (default: OFF — without it the
                                 runner is bit-identical to the pre-watchdog behavior;
                                 docs/watchdog_design.md W.2)
  --watchdog-hb-ms <N>           watchdog heartbeat cadence, ms (default: 250)
  --delta-raw <i>                quote half-spread, raw price units (default: 500)
  --position-cap-raw <i>         strategy inventory cap, raw qty units (default: 20000)
  --qty-per-quote-raw <i>        per-quote order size, raw qty units (default: 5000)
  --signal-threshold-raw <f>     direction threshold on signal_raw (default: 100)
  --alpha <f>                    signal multiplier (default: 1.0)
  --max-drawdown-pct <f>         drawdown kill threshold, percent (default: 2.0)
  --max-file-bytes <u64>         recorder rotation threshold (default: 536870912)
  -h, --help                     this help

Graceful stop: create the file <data-dir>/STOP (content ignored).
Watchdog stand-down release: create the file <data-dir>/WATCHDOG_ACK (W.4).
";

/// Parse `argv` into [`Args`]; `Err(message)` exits with code 2.
fn parse_args(argv: &[String]) -> Result<Args, String> {
    let mut out = Args {
        mode: RunMode::Paper,
        data_dir: PathBuf::from("data/live"),
        symbols: vec!["BTCUSDT".to_string()],
        testnet: true,
        max_runtime_secs: None,
        model_json: None,
        watchdog_addr: None,
        watchdog_hb_ms: 250,
        cfg: PipelineConfig::default(),
    };
    let mut i = 1usize;
    while i < argv.len() {
        let flag = argv[i].as_str();
        let mut value = || -> Result<String, String> {
            i += 1;
            argv.get(i)
                .cloned()
                .ok_or_else(|| format!("missing value for {flag}"))
        };
        match flag {
            "-h" | "--help" => return Err(USAGE.to_string()),
            "--mode" => {
                let v = value()?;
                out.mode = match v.as_str() {
                    "paper" => RunMode::Paper,
                    "live" => RunMode::Live,
                    other => return Err(format!("--mode must be paper|live, got {other}")),
                };
            }
            "--data-dir" => {
                let v = value()?;
                out.data_dir = PathBuf::from(v);
            }
            "--symbols" => {
                let v = value()?;
                out.symbols = v
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                if out.symbols.is_empty() {
                    return Err("--symbols produced an empty list".to_string());
                }
            }
            "--testnet" => out.testnet = true,
            "--mainnet" => out.testnet = false,
            "--max-runtime-secs" => {
                let v = value()?;
                out.max_runtime_secs = Some(
                    v.parse()
                        .map_err(|_| format!("--max-runtime-secs: bad number {v}"))?,
                );
            }
            "--model-json" => {
                let v = value()?;
                out.model_json = Some(PathBuf::from(v));
            }
            "--watchdog-addr" => out.watchdog_addr = Some(value()?),
            "--watchdog-hb-ms" => {
                out.watchdog_hb_ms = parse_int(&value()?, "--watchdog-hb-ms")?;
            }
            "--delta-raw" => out.cfg.delta_raw = parse_int(&value()?, "--delta-raw")?,
            "--position-cap-raw" => {
                out.cfg.position_cap_raw = parse_int(&value()?, "--position-cap-raw")?
            }
            "--qty-per-quote-raw" => {
                out.cfg.qty_per_quote_raw = parse_int(&value()?, "--qty-per-quote-raw")?
            }
            "--signal-threshold-raw" => {
                out.cfg.signal_threshold_raw = parse_float(&value()?, "--signal-threshold-raw")?
            }
            "--alpha" => out.cfg.alpha = parse_float(&value()?, "--alpha")?,
            "--max-drawdown-pct" => {
                out.cfg.max_drawdown_pct = parse_float(&value()?, "--max-drawdown-pct")?
            }
            "--max-file-bytes" => {
                out.cfg.max_file_bytes = parse_int(&value()?, "--max-file-bytes")?
            }
            other => return Err(format!("unknown flag {other}\n\n{USAGE}")),
        }
        i += 1;
    }
    out.cfg.data_dir = out.data_dir.clone();
    out.cfg.symbols = out.symbols.clone();
    out.cfg.mode = out.mode;
    out.cfg.testnet = out.testnet;
    out.cfg.watchdog_addr = out.watchdog_addr.clone();
    out.cfg.watchdog_hb_ms = out.watchdog_hb_ms;
    Ok(out)
}

fn parse_int<T: std::str::FromStr>(v: &str, flag: &str) -> Result<T, String> {
    v.parse().map_err(|_| format!("{flag}: bad integer {v}"))
}

fn parse_float(v: &str, flag: &str) -> Result<f64, String> {
    let f: f64 = v.parse().map_err(|_| format!("{flag}: bad number {v}"))?;
    if !f.is_finite() {
        return Err(format!("{flag}: must be finite"));
    }
    Ok(f)
}

fn main() {
    let argv: Vec<String> = std::env::args().collect();
    let args = match parse_args(&argv) {
        Ok(a) => a,
        Err(msg) => {
            // --help is delivered through the same channel, cleanly.
            println!("{msg}");
            std::process::exit(if msg.trim() == USAGE.trim() { 0 } else { 2 });
        }
    };

    let mut pipeline = match Pipeline::new(args.cfg.clone()) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("dte-runner: pipeline init failed: {e}");
            std::process::exit(1);
        }
    };
    match &args.model_json {
        Some(path) => match load_model_file(path) {
            Ok(model) => {
                pipeline.set_model(&model);
                eprintln!("dte-runner: model loaded from {}", path.display());
            }
            Err(e) => {
                eprintln!("dte-runner: model load failed: {e}");
                std::process::exit(1);
            }
        },
        None => eprintln!(
            "dte-runner: no --model-json given — zero-signal model, the strategy stays Flat"
        ),
    }
    pipeline.set_max_runtime_secs(args.max_runtime_secs);

    // Review R4.4: print the ACTUAL run mode — a hardcoded `mode=paper`
    // would lie the day RunMode::Live lands.
    let mode_str = match args.cfg.mode {
        RunMode::Paper => "paper",
        RunMode::Live => "live",
    };
    eprintln!(
        "dte-runner: mode={} testnet={} symbols={} data_dir={} stop_file={}",
        mode_str,
        args.cfg.testnet,
        args.cfg.symbols.join(","),
        args.cfg.data_dir.display(),
        args.cfg.data_dir.join(STOP_FILE_NAME).display(),
    );

    let mut last_print = Instant::now();
    let mut last_events = 0u64;
    while !pipeline.is_done() {
        let stats = match pipeline.poll_cycle() {
            Ok(s) => s,
            Err(e) => {
                eprintln!("dte-runner: poll_cycle failed: {e}");
                break;
            }
        };
        if last_print.elapsed() >= Duration::from_secs(30) {
            eprintln!(
                "dte-runner stats: events={} signals={} placed={} rejected={} risk_blocks={} oms_errors={}",
                stats.events_processed,
                stats.signals_emitted,
                stats.orders_placed,
                stats.orders_rejected,
                stats.risk_blocks,
                stats.oms_errors,
            );
            last_print = Instant::now();
        }
        // Idle: all queues drained — yield before the next cycle so the
        // loop never busy-spins.
        if stats.events_processed == last_events {
            std::thread::sleep(Duration::from_millis(5));
        }
        last_events = stats.events_processed;
    }

    let stats = match pipeline.shutdown() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("dte-runner: shutdown failed: {e}");
            std::process::exit(1);
        }
    };
    println!(
        "dte-runner final: events={} signals={} placed={} rejected={} risk_blocks={} oms_errors={}",
        stats.events_processed,
        stats.signals_emitted,
        stats.orders_placed,
        stats.orders_rejected,
        stats.risk_blocks,
        stats.oms_errors,
    );
}
