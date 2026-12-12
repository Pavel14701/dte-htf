//! `record_live` — long-running production recorder (PR 3c).
//!
//! Connects Bybit public feeds (BTCUSDT/ETHUSDT) and writes zero-loss
//! archives per `docs/recorder_design.md`. Runs until:
//! * `--max-runtime-secs N` elapses (smoke/automation), or
//! * a `STOP` file appears in `--data-dir` (graceful manual stop), or
//! * the process is killed — **safe by design**: R6 crash recovery
//!   truncates a corrupt tail on the next `open()` (documented: abrupt
//!   Ctrl+C loses at most the un-flushed buffered events of the current
//!   chunk, which the next open discards loudly).
//!
//! Review R5.1 decision: NO signal handler is installed on purpose —
//! Windows console ctrl handling requires unsafe FFI and no new
//! dependencies are allowed. The graceful contract is the `STOP` file
//! (the supervisor checks it); Ctrl+C / console close take the kill-safe
//! path above and lose at most one buffered chunk.
//!
//! ```sh
//! cargo run -p dte-recorder --bin record_live --release -- \
//!   --data-dir data/live --symbols BTCUSDT,ETHUSDT \
//!   --max-file-bytes 536870912 --max-runtime-secs 86400
//! ```
//! Symbols map to SymbolId 1..=N in the order given (lineage: same order
//! across restarts — keep the CSV stable).

use dte_bybit::{BybitConfig, BybitFeed};
use dte_recorder::{Recorder, RecorderConfig};
use dte_venue::feed::{VenueFeed, VenueId};

struct Args {
    data_dir: std::path::PathBuf,
    symbols: Vec<String>,
    max_file_bytes: u64,
    max_runtime_secs: u64,
    testnet: bool,
    stats_every_secs: u64,
    chunk_events: usize,
}

fn parse_args() -> Args {
    let mut a = Args {
        data_dir: std::path::PathBuf::from("data/live"),
        symbols: vec!["BTCUSDT".into(), "ETHUSDT".into()],
        max_file_bytes: 512 * 1024 * 1024,
        max_runtime_secs: 86_400,
        testnet: false,
        stats_every_secs: 30,
        chunk_events: 16_384,
    };
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        let mut val = |name: &str| -> Option<String> {
            if arg == name {
                it.next()
            } else {
                arg.strip_prefix(&format!("{name}=")).map(str::to_string)
            }
        };
        if let Some(v) = val("--data-dir") {
            a.data_dir = std::path::PathBuf::from(v);
        } else if let Some(v) = val("--symbols") {
            a.symbols = v.split(',').map(|s| s.trim().to_uppercase()).collect();
        } else if let Some(v) = val("--max-file-bytes") {
            a.max_file_bytes = v.parse().expect("--max-file-bytes must be u64");
        } else if let Some(v) = val("--max-runtime-secs") {
            a.max_runtime_secs = v.parse().expect("--max-runtime-secs must be u64");
        } else if let Some(v) = val("--stats-every-secs") {
            a.stats_every_secs = v.parse().expect("--stats-every-secs must be u64");
        } else if let Some(v) = val("--chunk-events") {
            a.chunk_events = v.parse().expect("--chunk-events must be usize");
        } else if arg == "--testnet" {
            a.testnet = true;
        } else {
            eprintln!("unknown/unconsumed arg: {arg}");
            std::process::exit(2);
        }
    }
    a
}

fn now_unix_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("unix clock")
        .as_nanos() as i64
}

struct Pipe {
    ws_symbol: String,
    feed: BybitFeed,
    recorder: Recorder,
}

fn main() -> std::io::Result<()> {
    let args = parse_args();
    std::fs::create_dir_all(&args.data_dir)?;
    let stop_file = args.data_dir.join("STOP");

    println!(
        "record_live: symbols={:?} dir={} max_file_bytes={} runtime={}s testnet={}",
        args.symbols,
        args.data_dir.display(),
        args.max_file_bytes,
        args.max_runtime_secs,
        args.testnet
    );

    let mut pipes: Vec<Pipe> = Vec::new();
    for (idx, ws_symbol) in args.symbols.iter().enumerate() {
        let mut fcfg = BybitConfig::new(
            dte_venue::feed::SymbolId(idx as u16 + 1),
            ws_symbol,
            args.testnet,
        );
        fcfg.ping_interval = std::time::Duration::from_secs(20);
        fcfg.silence_timeout = std::time::Duration::from_secs(30);
        let feed = BybitFeed::connect(fcfg)
            .map_err(|e| std::io::Error::other(format!("{ws_symbol}: {e}")))?;

        let mut rcfg = RecorderConfig::new(args.data_dir.join(format!("sym{}", idx + 1)));
        rcfg.venue = VenueId::BYBIT.0;
        rcfg.symbol = idx as u16 + 1;
        rcfg.max_file_bytes = args.max_file_bytes;
        rcfg.max_file_duration_ns = 3_600 * 1_000_000_000;
        rcfg.chunk_events = args.chunk_events;
        let recorder = Recorder::open(rcfg)?;
        pipes.push(Pipe {
            ws_symbol: ws_symbol.clone(),
            feed,
            recorder,
        });
    }

    let started = std::time::Instant::now();
    let mut last_stats = started;
    loop {
        for pipe in pipes.iter_mut() {
            while let Some(item) = pipe.feed.poll() {
                pipe.recorder.record(&item, now_unix_ns())?;
            }
        }
        if stop_file.exists() {
            println!("STOP file detected — graceful close");
            break;
        }
        if started.elapsed().as_secs() >= args.max_runtime_secs {
            println!("runtime budget elapsed — graceful close");
            break;
        }
        if last_stats.elapsed().as_secs() >= args.stats_every_secs {
            for pipe in pipes.iter() {
                let q = pipe.recorder.quality();
                println!(
                    "[{}] events={} files={} chunks={} dup={} bytes={}",
                    pipe.ws_symbol,
                    q.events_written,
                    q.files_rotated + 1,
                    q.chunks_written,
                    q.duplicates_seen,
                    q.bytes_written
                );
            }
            last_stats = std::time::Instant::now();
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }

    for (i, pipe) in pipes.into_iter().enumerate() {
        let stats = pipe.recorder.close()?;
        println!(
            "closed sym{} ({}): events={} files={} bytes={}",
            i + 1,
            pipe.ws_symbol,
            stats.quality.events_written,
            stats.files.len(),
            stats.quality.bytes_written
        );
    }
    Ok(())
}
