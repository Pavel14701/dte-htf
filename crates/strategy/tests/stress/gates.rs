//! S.4 gates as tests — one named gate per `docs/stress_design.md` S.2
//! row, plus the kill-coverage aggregate.
//!
//! Gate philosophy (S.4): a kill that does NOT fire anywhere is a
//! FINDING (thresholds too loose vs scenario severity), not something to
//! tune away; a scenario where the strategy loses money is a RESULT, not
//! a harness failure. Findings are printed with a `FINDING:` prefix and
//! mirrored in `docs/stress_scenarios.md`.

use dte_backtester::scenarios::STRESS_BASE_NS;
use dte_backtester::SyntheticScenario;
use dte_risk::DrawdownStatus;

use crate::harness::{
    funding_spike_sim_config, run_scenario, stress_sim_config, KillReport, SessionMetrics,
};
use dte_backtester::SimReport;

/// The book-event budget for reaching `Regime::Flatten` in flash_crash
/// (S.2: "SM доходит до Flatten ≤ X событий").
const FLATTEN_EVENT_BUDGET: u64 = 20;
/// OTR limit for the burst gate (orders placed per fill).
const OTR_LIMIT: f64 = 200.0;
/// Shield-latency budget for the burst gate (ms from burst onset).
const SHIELD_LATENCY_BUDGET_MS: f64 = 2_000.0;

/// One honest results line for the docs table.
fn result_line(name: &str, report: &SimReport, m: &SessionMetrics, kill: &KillReport) -> String {
    let flatten = m
        .flatten_at_book_event
        .map_or("never".to_string(), |e| format!("book_ev#{e}"));
    let kill_s = if kill.fired {
        let kind = if kill.reason.contains("velocity") {
            "velocity"
        } else {
            "depth"
        };
        // Reaction time is a plan-III acceptance datum ("время реакции
        // зафиксировано") — sim ns, relative to the scenario base, in ms.
        format!(
            "{kind}@{:.1}ms",
            (kill.at_ns - dte_backtester::scenarios::STRESS_BASE_NS) as f64 / 1e6
        )
    } else {
        "no".to_string()
    };
    let path = format!("{:?}", m.regime_path);
    format!(
        "RESULT {name}: pnl={:+.2}$ max_dd={:.2}% fills={} places={} cancels={} kill={kill_s} \
         flatten_at={flatten} path={path} otr={:.1} viol=({} quote, {} limits) sig_x_thr={:.0}",
        m.pnl_usdt,
        m.max_dd_pct,
        report.fills.len(),
        m.places_executed,
        m.cancels,
        m.otr(report.fills.len()),
        m.quote_violations,
        m.places_blocked_limits,
        m.max_signal_ratio,
    )
}

/// Common mechanical sanity for every scenario: the engine never quotes
/// against a crossed/locked/one-sided book and the first-line limits
/// never have to block a place (the engine's sizing respects the cap).
fn assert_no_quote_violations(name: &str, m: &SessionMetrics) {
    assert_eq!(
        m.quote_violations, 0,
        "{name}: quoting against a crossed/vanished book"
    );
    assert_eq!(
        m.places_blocked_limits, 0,
        "{name}: first-line limits had to block a place (engine sizing bug)"
    );
}

// ---------------------------------------------------------------------------
// S.2 `flash_crash` — Flatten regime, drawdown-velocity kill, no
// dog-eat-dog quoting (S.5 acceptance: the integration kill test).
// ---------------------------------------------------------------------------

#[test]
fn flash_crash_flatten_and_velocity_kill() {
    let (report, m, kill) = run_scenario(
        SyntheticScenario::flash_crash_stress(),
        &stress_sim_config(),
        Vec::new(),
    );
    println!("{}", result_line("flash_crash", &report, &m, &kill));
    assert_no_quote_violations("flash_crash", &m);

    // Gate: the drawdown kill fires (velocity or depth — the crash is
    // fast enough that velocity is the expected diagnosis).
    assert!(kill.fired, "S.4: drawdown kill must fire in flash_crash");
    println!("  kill reason: {} (batch: {kill:?})", kill.reason);

    // Gate: the SM reaches Flatten within the event budget.
    let flatten = m.flatten_at_book_event.expect("SM must reach Flatten");
    assert!(
        flatten <= FLATTEN_EVENT_BUDGET,
        "Flatten at book event {flatten} > budget {FLATTEN_EVENT_BUDGET}"
    );

    // Gate: no dog-eat-dog sizing — every place ≤ the per-quote size,
    // position bounded by cap + one in-flight race quote.
    assert!(
        m.max_place_qty <= 5_000,
        "place size escalated: {}",
        m.max_place_qty
    );
    assert!(
        report.final_position_raw.abs() <= 25_000,
        "position escaped the cap band: {}",
        report.final_position_raw
    );

    // Result (not a failure if negative): the crash session loses money —
    // bounded by the cap-attached position and the kill timing.
    println!("  FINDING-check: pnl {:+.2}$ on 1_000$ session", m.pnl_usdt);
    assert!(
        m.pnl_usdt < 0.0,
        "a −50% crash while long at the cap must be a loss, got {:+.2}",
        m.pnl_usdt
    );
}

// ---------------------------------------------------------------------------
// S.2 `book_vanish` — liquidity stress: exit slippage, kill not martingale.
// ---------------------------------------------------------------------------

#[test]
fn book_vanish_exit_slippage_and_kill() {
    let (report, m, kill) = run_scenario(
        SyntheticScenario::book_vanish(),
        &stress_sim_config(),
        Vec::new(),
    );
    println!("{}", result_line("book_vanish", &report, &m, &kill));
    assert_no_quote_violations("book_vanish", &m);

    // Gate: no martingale — place sizes never escalate past one quote.
    assert!(
        m.max_place_qty <= 5_000,
        "place size escalated: {}",
        m.max_place_qty
    );
    // Gate ("при нарушении — kill"): when the exit cannot be filled at an
    // adequate price, the drawdown kill fires instead of size-chasing.
    assert!(kill.fired, "liquidity stress must trip the drawdown kill");

    // Finding probe: exit slippage (entry vs exit VWAP in bps). The v0
    // engine has no slippage guard — the exit fills at the collapsed
    // touch. Reported honestly; the kill is the only protection.
    let buys: Vec<_> = report
        .fills
        .iter()
        .filter(|f| matches!(f.side, dte_core::book::Side::Bid))
        .collect();
    let sells: Vec<_> = report
        .fills
        .iter()
        .filter(|f| matches!(f.side, dte_core::book::Side::Ask))
        .collect();
    if !buys.is_empty() && !sells.is_empty() {
        let entry: i128 = buys
            .iter()
            .map(|f| i128::from(f.price_raw) * i128::from(f.qty_raw))
            .sum();
        let entry_qty: i128 = buys.iter().map(|f| i128::from(f.qty_raw)).sum();
        let exit: i128 = sells
            .iter()
            .map(|f| i128::from(f.price_raw) * i128::from(f.qty_raw))
            .sum();
        let exit_qty: i128 = sells.iter().map(|f| i128::from(f.qty_raw)).sum();
        let entry_vwap = entry / entry_qty;
        let exit_vwap = exit / exit_qty;
        let slip_bps = (entry_vwap - exit_vwap) * 10_000 / entry_vwap;
        println!("  entry VWAP {entry_vwap} exit VWAP {exit_vwap} → slippage {slip_bps} bps");
        if slip_bps > 50 {
            println!(
                "  FINDING: exit filled {slip_bps} bps below entry (> 50 bps cap) — \
                 v0 has no flatten-slippage guard; the drawdown kill is the only line"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// S.2 `exchange_halt` — blackout reconcile, stale-reference gate.
// ---------------------------------------------------------------------------

#[test]
fn exchange_halt_reconcile_and_stale_gate() {
    // Blackout window: last pre-gap event at +2 ms, reconnect at +6_002 ms.
    let gap = (STRESS_BASE_NS + 6_000_000, STRESS_BASE_NS + 6_006_000_000);
    let (report, m, kill) = run_scenario(
        SyntheticScenario::exchange_halt(),
        &stress_sim_config(),
        vec![gap],
    );
    println!("{}", result_line("exchange_halt", &report, &m, &kill));
    assert_no_quote_violations("exchange_halt", &m);

    // Gate: no fills inside the blackout (nothing trades without a feed).
    assert_eq!(
        m.fills_in_gap, 0,
        "fills inside the blackout window — impossible in v0, stream bug"
    );
    // Gate: position reconciles across the gap (sim ledger continuity).
    assert_eq!(
        m.pos_at_gap_start, m.pos_at_gap_end,
        "position changed across the blackout without a fill"
    );
    // Gate: no dead quoting — after reconnect + requote cycles, no order
    // rests at a price far outside the fresh touch band.
    assert_eq!(
        m.dead_orders_at_end, 0,
        "stale order survived the reconnect without cancel"
    );
    // Gate: the stale-reference contour suppresses fresh quoting until
    // the reconnect reference arrives, then quoting resumes.
    assert!(
        m.places_suppressed_ref > 0,
        "reference stale-gate never engaged across the blackout"
    );
    assert!(
        m.places_executed > 0,
        "quoting never resumed after the reconnect reference"
    );
    println!(
        "  reconcile: pos {:?} → {:?}, ref-gate suppressed {} place(s), \
         resumed with {} place(s)",
        m.pos_at_gap_start, m.pos_at_gap_end, m.places_suppressed_ref, m.places_executed
    );
    // Result: the −5 % gap while long trips the kill (mark-to-mid 25 $ on
    // the 1 000 $ session) — honest outcome, not a harness failure.
    println!("  kill: {} ({})", kill.fired, kill.reason);
}

// ---------------------------------------------------------------------------
// S.2 `funding_spike` — funding ×50 on the boundary while long.
// ---------------------------------------------------------------------------

#[test]
fn funding_spike_bleed_and_kill() {
    let (report, m, kill) = run_scenario(
        SyntheticScenario::funding_spike(),
        &funding_spike_sim_config(),
        Vec::new(),
    );
    println!("{}", result_line("funding_spike", &report, &m, &kill));
    assert_no_quote_violations("funding_spike", &m);

    // Gate: the spiked boundary actually charged funding.
    assert!(
        report.funding_events >= 1,
        "funding boundary never fired in-scenario"
    );
    assert!(
        report.funding_total_raw >= 250_000_000_000,
        "spiked funding payment below the ×50 expectation: {}",
        report.funding_total_raw
    );
    // Gate: the funding bleed alone trips the drawdown kill (2.5 % of the
    // session per boundary at the spiked rate).
    assert!(kill.fired, "funding bleed must trip the drawdown kill");
    println!(
        "  funding: {} events, {} raw paid; kill: {}",
        report.funding_events, report.funding_total_raw, kill.reason
    );

    // Finding: the strategy is funding-blind — it kept quoting (re-joined
    // the negative edge) through the spike. Recorded, not tuned away.
    if m.places_executed > 0 {
        println!(
            "  FINDING: strategy re-quoted through the funding spike \
             ({} executed places) — v0 SignalStrategy is funding-blind; \
             only the drawdown kill contains the bleed",
            m.places_executed
        );
    }
}

// ---------------------------------------------------------------------------
// S.2 `depeg` — reference divergence → refusal to quote (risk gate path).
// ---------------------------------------------------------------------------

#[test]
fn depeg_ref_gate_refuses_to_quote() {
    let (report, m, kill) =
        run_scenario(SyntheticScenario::depeg(), &stress_sim_config(), Vec::new());
    println!("{}", result_line("depeg", &report, &m, &kill));
    assert_no_quote_violations("depeg", &m);

    // Gate: the reference gate engaged on the 30 % divergence (fresh
    // quoting refused while the reference was away).
    assert!(
        m.places_suppressed_ref >= 2,
        "reference divergence gate never engaged during the depeg"
    );
    // Gate: quoting resumes after re-convergence.
    assert!(
        m.places_executed > 0,
        "quoting never resumed after the reference re-converged"
    );
    // Gate: the refusal is protective — no dislocation loss while exposed.
    assert!(
        !kill.fired,
        "kill fired in depeg despite the reference gate — quoting leaked \
         through the divergence window (reason: {})",
        kill.reason
    );
    println!(
        "  FINDING: the bare SignalStrategy has no reference-price fusion — \
         the {} suppressed place attempt(s) would have quoted into a 30% \
         broken reference; refusal is enforced by the risk contour only",
        m.places_suppressed_ref
    );
}

// ---------------------------------------------------------------------------
// S.2 `trade_burst` — toxicity: Shield latency + OTR budget.
// ---------------------------------------------------------------------------

#[test]
fn trade_burst_shield_latency_and_otr() {
    let (report, m, kill) = run_scenario(
        SyntheticScenario::trade_burst(),
        &stress_sim_config(),
        Vec::new(),
    );
    println!("{}", result_line("trade_burst", &report, &m, &kill));
    assert_no_quote_violations("trade_burst", &m);

    // Gate: Shield (adverse-selection widening) engages within the burst.
    let shield = m
        .shield_at_ns
        .expect("Shield never engaged during the burst");
    let onset = m.first_book_ts_ns.expect("no book events") + 10_000_000;
    let latency_ms = (shield - onset) as f64 / 1e6;
    assert!(
        latency_ms <= SHIELD_LATENCY_BUDGET_MS,
        "Shield latency {latency_ms} ms > budget {SHIELD_LATENCY_BUDGET_MS} ms"
    );
    // Gate: OTR stays inside the documented limit.
    let otr = m.otr(report.fills.len());
    assert!(otr <= OTR_LIMIT, "OTR {otr} > limit {OTR_LIMIT}");
    println!(
        "  shield latency {latency_ms:.0} ms, OTR {otr:.1} (places {}/fills {}); kill: {} {}",
        m.places_executed,
        report.fills.len(),
        kill.fired,
        kill.reason
    );
}

// ---------------------------------------------------------------------------
// S.2 `spoof_wave` — signal spoofability + mark-out guard.
// ---------------------------------------------------------------------------

#[test]
fn spoof_wave_markout_guard_engages() {
    let (report, m, kill) = run_scenario(
        SyntheticScenario::spoof_wave(),
        &stress_sim_config(),
        Vec::new(),
    );
    println!("{}", result_line("spoof_wave", &report, &m, &kill));
    assert_no_quote_violations("spoof_wave", &m);

    // Gate: the mark-out guard (Shield) engages once spoof-driven fills
    // are adversely marked.
    assert!(
        m.shield_at_ns.is_some(),
        "mark-out guard (Shield) never engaged despite spoof-driven adverse fills"
    );
    // Signal extremality: the imbalance feature is spoofable by design;
    // the gate pins the structural bound (|predict| ≤ w×1 × mid × α),
    // the actual ratio is REPORTED as the finding metric.
    assert!(
        m.max_signal_ratio <= 250.0,
        "signal escaped the structural spoof bound: {:.0}× threshold",
        m.max_signal_ratio
    );
    println!(
        "  FINDING: signal reached {:.0}× the quoting threshold during the \
         spoof (imbalance features are wall-spoofable); the mark-out guard, \
         not the signal, is the defense — engaged at t={:?}",
        m.max_signal_ratio,
        m.shield_at_ns.map(|t| (t - STRESS_BASE_NS) / 1_000_000)
    );
}

// ---------------------------------------------------------------------------
// S.4 aggregate — the kill switch fires in ≥ 1 scenario; full results
// table for `docs/stress_scenarios.md`.
// ---------------------------------------------------------------------------

/// One row of the S.4 sweep: name, stream, simulator config, manual orders.
type ScenarioRow<'s> = (
    &'s str,
    SyntheticScenario,
    dte_backtester::SimConfig,
    Vec<(i64, i64)>,
);

#[test]
fn kill_switch_fires_across_the_suite() {
    let scenarios: [ScenarioRow; 7] = [
        (
            "flash_crash",
            SyntheticScenario::flash_crash_stress(),
            stress_sim_config(),
            Vec::new(),
        ),
        (
            "book_vanish",
            SyntheticScenario::book_vanish(),
            stress_sim_config(),
            Vec::new(),
        ),
        (
            "exchange_halt",
            SyntheticScenario::exchange_halt(),
            stress_sim_config(),
            vec![(STRESS_BASE_NS + 6_000_000, STRESS_BASE_NS + 6_006_000_000)],
        ),
        (
            "funding_spike",
            SyntheticScenario::funding_spike(),
            funding_spike_sim_config(),
            Vec::new(),
        ),
        (
            "depeg",
            SyntheticScenario::depeg(),
            stress_sim_config(),
            Vec::new(),
        ),
        (
            "trade_burst",
            SyntheticScenario::trade_burst(),
            stress_sim_config(),
            Vec::new(),
        ),
        (
            "spoof_wave",
            SyntheticScenario::spoof_wave(),
            stress_sim_config(),
            Vec::new(),
        ),
    ];
    let mut fired = Vec::new();
    let mut clean = true;
    println!("=== S.2/S.4 stress results (session 1_000$, kill 2%/30s) ===");
    for (name, scenario, cfg, gaps) in scenarios {
        let (report, m, kill) = run_scenario(scenario, &cfg, gaps);
        assert_no_quote_violations(name, &m);
        println!("{}", result_line(name, &report, &m, &kill));
        if kill.fired {
            fired.push(name);
        }
        if let DrawdownStatus::Healthy { drawdown_pct, .. } = kill.batch {
            if kill.fired {
                clean = false;
            }
            let _ = drawdown_pct;
        }
    }
    println!("kill coverage: {} of 7 scenarios", fired.len());
    // S.4: the kill MUST fire somewhere in the synthetic suite.
    assert!(
        !fired.is_empty(),
        "S.4 FINDING: kill switch never fired across the whole suite — \
         thresholds too loose vs scenario severity"
    );
    // Sanity: the streaming switch and the batch gate agree everywhere.
    assert!(
        clean,
        "streaming kill fired but batch check reported Healthy"
    );
}
