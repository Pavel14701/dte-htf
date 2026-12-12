//! `dte-watchdog` CLI — the second risk line process
//! (`docs/watchdog_design.md`, W.2 process model, W.3 ladder, W.6 drills).
//!
//! ```text
//! dte-watchdog --listen-port 9410
//! dte-watchdog --listen-port 9410 --drill
//! ```
//!
//! Normal mode: serve forever — observe ONE runner connection on
//! 127.0.0.1, escalate per W.3, execute risk actions through the REST
//! seam (dev box: [`LoggingFallback`] — the signed Bybit client is
//! post-gate work, W.8). `SHUTDOWN_OK` from the runner ends the session.
//!
//! `--drill` (fire drill, W.6): against a live paper runner, run the
//! FULL escalation ladder and print each stage's reaction time
//! (acceptance III: «время реакции зафиксировано»). Gates: cancel-all
//! ≤ 2 s, flatten ≤ 5 s per stage duration; exit code 3 on a breach.
//!
//! Logging: plain `eprintln!` with a `dte-watchdog:` prefix — the
//! watchdog is not a hot path, so structured-but-simple stderr lines are
//! the contract. `println!` is reserved for the drill's final timing
//! report (the machine-readable stdout line).

use std::process::ExitCode;
use std::time::Instant;

use dte_watchdog::{
    CommandChannelFallback, DrillPhase, StageTiming, WatchdogConfig, WatchdogServer,
};

const USAGE: &str = "\
dte-watchdog — out-of-process risk watchdog (docs/watchdog_design.md W.1–W.8)

USAGE:
  dte-watchdog [FLAGS]

FLAGS:
  --listen-port <N>            TCP port on 127.0.0.1 (default: 9410)
  --drill                      fire-drill mode (W.6): run the full escalation
                               ladder against a live paper runner and print
                               per-stage reaction times
  --hb-ms <N>                  expected heartbeat cadence, ms (default: 250)
  --stand-down-missed <N>      STAND_DOWN after N missed heartbeats (default: 3)
  --cancel-all-missed <N>      CANCEL_ALL after N missed heartbeats (default: 10)
  --flatten-missed <N>         FLATTEN after N missed heartbeats (default: 20)
  --cancel-confirm-ms <N>      CANCEL_ALL unconfirmed timeout (default: 2000)
  --flatten-confirm-ms <N>     FLATTEN unconfirmed timeout / P0 trigger (default: 5000)
  --p0-retry-ms <N>            P0 retry period (default: 5000)
  --poll-ms <N>                server poll granularity (default: 20)
  -h, --help                   this help

REST seam: the signed Bybit cancel/flatten client is post-gate work (W.8);
on the dev box the watchdog logs fallback actions and the paper runner
executes the command-channel equivalents (CMD_ACK confirms).
";

struct Args {
    cfg: WatchdogConfig,
    drill: bool,
}

fn parse_args(argv: &[String]) -> Result<Args, String> {
    let mut out = Args {
        cfg: WatchdogConfig::default(),
        drill: false,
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
            "--listen-port" => out.cfg.listen_port = parse_int(&value()?, flag)?,
            "--drill" => out.drill = true,
            "--hb-ms" => out.cfg.heartbeat_interval_ms = parse_int(&value()?, flag)?,
            "--stand-down-missed" => out.cfg.stand_down_after_missed = parse_int(&value()?, flag)?,
            "--cancel-all-missed" => out.cfg.cancel_all_after_missed = parse_int(&value()?, flag)?,
            "--flatten-missed" => out.cfg.flatten_after_missed = parse_int(&value()?, flag)?,
            "--cancel-confirm-ms" => {
                out.cfg.cancel_confirm_timeout_ms = parse_int(&value()?, flag)?
            }
            "--flatten-confirm-ms" => {
                out.cfg.flatten_confirm_timeout_ms = parse_int(&value()?, flag)?
            }
            "--p0-retry-ms" => out.cfg.p0_retry_period_ms = parse_int(&value()?, flag)?,
            "--poll-ms" => out.cfg.poll_granularity_ms = parse_int(&value()?, flag)?,
            other => return Err(format!("unknown flag {other}\n\n{USAGE}")),
        }
        i += 1;
    }
    Ok(out)
}

fn parse_int<T: std::str::FromStr>(v: &str, flag: &str) -> Result<T, String> {
    v.parse().map_err(|_| format!("{flag}: bad integer {v}"))
}

fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().collect();
    let args = match parse_args(&argv) {
        Ok(a) => a,
        Err(msg) => {
            // --help is delivered through the same channel, cleanly.
            println!("{msg}");
            return if msg.trim() == USAGE.trim() {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(2)
            };
        }
    };

    let mut server =
        match WatchdogServer::bind(args.cfg.clone(), Box::new(CommandChannelFallback::new())) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("dte-watchdog: bind failed: {e}");
                return ExitCode::from(1);
            }
        };
    // Keep a typed handle for the drill report (the server owns the box;
    // LoggingFallback confirms immediately on the dev contour — the
    // paper runner's CMD_ACKs are the real reaction data).
    let port = server
        .local_addr()
        .map(|a| a.port())
        .unwrap_or(args.cfg.listen_port);

    eprintln!(
        "dte-watchdog: listening on 127.0.0.1:{port} drill={} hb_ms={} \
         ladder=({}warn/{}stand_down/{}cancel/{}flatten) confirm=({}ms cancel, {}ms flatten)",
        args.drill,
        args.cfg.heartbeat_interval_ms,
        args.cfg.warn_after_missed,
        args.cfg.stand_down_after_missed,
        args.cfg.cancel_all_after_missed,
        args.cfg.flatten_after_missed,
        args.cfg.cancel_confirm_timeout_ms,
        args.cfg.flatten_confirm_timeout_ms,
    );
    if args.drill {
        // Arm "on first contact": the ladder starts when the paper
        // runner connects, each stage timed (W.6).
        server.engine_mut().arm_drill(0);
        eprintln!("dte-watchdog: drill armed — waiting for the runner to connect");
    }

    let started = Instant::now();
    match server.serve() {
        Ok(()) => {}
        Err(e) => {
            eprintln!("dte-watchdog: fatal: {e}");
            return ExitCode::from(1);
        }
    }

    if !args.drill {
        eprintln!(
            "dte-watchdog: session ended after {} ms",
            started.elapsed().as_millis()
        );
        return ExitCode::SUCCESS;
    }

    // Fire-drill report: per-stage reaction times, bounded per W.6
    // (cancel ≤ 2 s, flatten ≤ 5 s stage duration on staging latency).
    let timings = server.engine_mut().timings().to_vec();
    let (cancel_bound, flatten_bound) = (2_000u64, 5_000u64);
    let mut breached = false;
    println!("dte-watchdog drill report (stage, issued, duration_ms):");
    for t in &timings {
        let dur = t.duration_ms();
        println!(
            "  {:<12} issued_at={} duration_ms={:?}",
            t.stage, t.issued_at_ms, dur
        );
        breached |= stage_breached(t, cancel_bound, flatten_bound);
    }
    if timings.is_empty() {
        println!("  (no stages executed — no runner connected)");
    }
    let phase = server.engine_mut().drill_phase();
    if phase != DrillPhase::Done && phase != DrillPhase::Shutdown {
        eprintln!("dte-watchdog: drill WARNING: ladder ended in phase {phase:?} (not Done)");
    }
    if breached {
        eprintln!("dte-watchdog: drill gate BREACHED (cancel ≤ {cancel_bound} ms, flatten ≤ {flatten_bound} ms)");
        ExitCode::from(3)
    } else {
        println!(
            "dte-watchdog drill PASS: cancel ≤ {cancel_bound} ms, flatten ≤ {flatten_bound} ms — \
             время реакции зафиксировано"
        );
        ExitCode::SUCCESS
    }
}

/// Gate check per W.6: a cancel_all/flatten stage that confirmed slower
/// than its bound (or never confirmed) breaches the drill gate.
fn stage_breached(t: &StageTiming, cancel_bound_ms: u64, flatten_bound_ms: u64) -> bool {
    match t.stage {
        "cancel_all" => !matches!(t.duration_ms(), Some(d) if d <= cancel_bound_ms),
        "flatten" => !matches!(t.duration_ms(), Some(d) if d <= flatten_bound_ms),
        _ => false,
    }
}
