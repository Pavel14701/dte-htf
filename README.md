# DTE-HFT

Deterministic HFT market-making research & runtime. Master blueprint: `HTF_PLAN.md`.
Per-gate status source of truth: `docs/acceptance.md`. Venue economics and the
quote-capture verdict: `docs/venue.md`.

## Status (2026-12-11)

- **Stage I — Ground Truth: closed.** Recorder (rotation, CRC32 chunks, `.idx`,
  lineage, crash recovery), replay-validator (seq / dedup / cross-book,
  chain determinism incl. cross-compiler CI gate), Bybit v5 + OKX v5 adapters
  (live testnet/prod smoke PASS), 24h PROD recording harness. Gate 13b
  (real-archive chain): harness live; full closure waits the 24h archive.
- **Stage II — Truth Engine: closed, project gate PASS.** On the frozen
  18.7M-event / 11.2M-row archive (3 symbols pooled, 1116 purged
  walk-forward folds): Ridge **Sharpe +11.145 after fees**, bootstrap
  p = 0.0400, direction-aware market making. PR №6 done: Huber DD-gate PASS
  (pooled DD 18.606 ≤ 21.329 USDT, CVaR₉₉ improves), Logistic P(Fill)
  calibration PASS (P6 ECE 0.0342 < 0.05, AUC 0.895), `pfill` sizing flag
  shipped OFF — eligible, activation is an owner decision.
- **Stage III — Survival: in progress.** Done: `dte-risk` (limits, depth +
  velocity kill switch, VaR-lite), `dte-oms` (lifecycle, clOrdId
  idempotency, reconciliation), `dte-runner` paper pipeline, stress
  scenarios S.1–S.6 (7 deterministic synthetic scenarios + Monte Carlo;
  historical class blocked on data), ADR log, rollout-gate table.
  Designed but not implemented: watchdog supervisor. Remaining: crash
  recovery / reconcile loop in runner, observability, staging VPS, DVC,
  DR / secrets.
- **Known caveats (stated, not smoothed over):** formal CSCV PBO = 0.557 ≥ 0.3,
  so gate II.2.3 (PBO < 0.3) FAILED — the edge is statistically significant
  and config-robust, but the criterion stands unmet (closure path: diversify
  the config panel, see `docs/acceptance.md`); sym3 OOS Sharpe is negative
  (−7.1, adverse selection, not fees); fill rate is the binding constraint;
  all gate numbers above predate the current review-fix feature changes and
  will be re-measured on the same archive afterwards.

## Workspace (14 crates)

| Crate | Purpose |
|---|---|
| `core` | Fixed-point (`Price`/`Qty`/`Tick` i64), flat L2 order book, event model; zero-alloc hot path |
| `venue` | `VenueFeed` trait, synthetic deterministic feed, time-sync manager |
| `recfmt` | Wire format: fixed-width LE records, CRC32 chunks — the only crate defining on-disk bytes |
| `recorder` | Zero-loss recorder: rotation on event boundaries, `.idx`, lineage, crash recovery |
| `replay` | Replay validator: monotonic seq, dedup, cross-book, chain determinism, bounded fuzz |
| `bybit` | Bybit v5 adapter: WS L50 + REST snapshot fallback, sync state machine |
| `okx` | OKX v5 adapter: second venue, cross-venue reference price |
| `backtester` | Honest simulator: FIFO queues, latency, cancel/fill races, fees; bit-deterministic |
| `alpha` | Streaming features (OFI/imbalance), Ridge/ElasticNet/Huber/Logistic, purged WF / DSR / PBO |
| `pricing` | Multi-level microprice, signal fusion, GLFT quotes, P(Fill) model |
| `strategy` | Flat/Quote/Shield/Flatten state machine, direction-aware MM, inventory cap |
| `risk` | Pre-trade limits, drawdown-velocity kill switch, VaR-lite, fail-closed |
| `oms` | Order lifecycle, clOrdId idempotency, reconciliation with venue statuses |
| `runner` | Paper/live pipeline: feed → features → strategy → risk → OMS → recorder |

## Commands

Toolchain pinned at 1.88.0 (`rust-toolchain.toml`); offline builds:
`CARGO_NET_OFFLINE=true`, `-j 2`.

```sh
cargo test --workspace -j 2                 # unit + known-answer + proptest 256 cases
cargo clippy --workspace --all-targets -j 2 # 0-warning policy
DTE_PROPTEST_CASES=100000 cargo test -p dte-core --test invariants  # 10^5 gate
cargo bench -p dte-core                     # apply_delta vs latency budget
# Archive gates (real PROD archive, #[ignore]-gated):
DTE_ARCHIVE_DIR=<data/live abs path> cargo test -p dte-alpha --test gate_ridge_oos -- --ignored --release --nocapture
```

## Invariants (violation = merge block)

1. Zero-alloc hot path — `tests/zero_alloc.rs` (counting allocator, 0 allocations).
2. Replay determinism — bit-for-bit; cross-compiler hash compare in CI.
3. Book invariants — sorted / no-zero-qty / no-cross, proptest.
4. No floats / no HashMap / no `dyn` on the hot path; `clippy -D warnings`.
5. Pinned toolchain; changing it = PR with a re-run of the determinism gate.

Numeric budgets (apply_delta latency, RSS, bench numbers): `docs/budgets.md`.

## Docs

`HTF_PLAN.md` (master blueprint) · `docs/acceptance.md` (per-gate checklist,
status source of truth) · `docs/adr.md` (decision log) · `docs/venue.md`
(venue economics — §9 fee math behind the "Ridge gate mandatory" verdict) ·
`docs/stress_design.md` + `docs/stress_scenarios.md` · `docs/rollout_gates.md`
(stage III rollout steps with numbers) · `docs/truth_engine_design.md` ·
`docs/watchdog_design.md`.
