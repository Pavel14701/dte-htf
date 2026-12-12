# dte-risk — risk limits and kill switches (Этап III.3)

Эшелонированный риск for the HTF MM system: the **first line** sits in the
order path, the **second line** is an independent streaming kill switch,
and the statistics (VaR/CVaR, exposure, correlation stress) feed
dashboards and limit calibration. Depends on `dte-core` only; safe Rust
(`#![forbid(unsafe_code)]`).

## Module map

| Module | Role | Entry points |
|---|---|---|
| `limits` | First line, in the order path: position cap, per-order notional cap, open-order-count cap; batch drawdown gate | `check_place`, `check_drawdown`, `PositionLimits`, `LimitCheck`, `LimitViolation`, `DrawdownStatus` |
| `kill` | Second line: idempotent streaming kill switch (depth + velocity) | `KillSwitch::check / reset / reason` |
| `var` | VaR-lite: historical VaR / CVaR on a rolling per-interval return series | `VaRlite::push_return / var / cvar` |
| `exposure` | Cross-venue notional/order tracker (deterministic sorted iteration) | `ExposureTracker`, `VenueExposure`, `total_exposure` |
| `stress` | Correlation stress: net vs gross (ρ → 1) notional, concentration ratio | `correlation_stress`, `CorrelationStress` |

## Numeric domain boundary

Money is integer: prices `i64` raw (scale 1e-4), qty/position `i64` raw
(scale 1e-6), notional/equity `i128` (1e-10 USDT = price × qty scale
product). All money arithmetic is exact/overflow-free by construction
(`i64·i64` fits `i128`; accumulations saturate). **Floats appear only in
drawdown fractions, VaR/CVaR percentiles and the concentration ratio** —
statistics and thresholds, never money. A corrupt config (NaN/negative
drawdown threshold) fails **closed**: it normalizes to "any drawdown
kills", never to "no limit".

Determinism: no wall-clock (callers pass `now_ns` — sim time in
backtests), no `HashMap` (the exposure tracker iterates a sorted
`BTreeMap`), plain IEEE `f64` in a fixed order.

## Limits table

`PositionLimits::default()` carries the project contract values:

| Field | Default | Source |
|---|---|---|
| `max_position_raw` | `20_000` (0.02 BTC, qty scale 1e-6) | Этап III.3.1 self-cap sizing |
| `max_notional_raw` | `500_000_000` ($50k per order, USDT × 1e-4) | on-exchange capital cap, `docs/venue.md` §10 |
| `max_orders_per_symbol` | `500` | Bybit active-order cap, `docs/venue.md` §5 |
| `max_drawdown_pct` | `2.0` (%) | `HTF_PLAN` III.3.2 |
| `drawdown_velocity_secs` | `30` (s) | `HTF_PLAN` III.3.2 ("-2% за 30 секунд → стоп") |

Unit bridges (exact integer math): per-order notional `|qty|·price` is in
1e-10 USDT; `max_notional_raw` (USDT × 1e-4) is bridged with a `×10⁶`
multiply. The equity curve may be passed in the backtester's x2-mid
domain — drawdown *ratios* are invariant to a constant scale of both
axes.

## First line — `check_place`

```
1. |pos + qty| > max_position_raw          → PositionExceeded
2. |qty| · price > max_notional_raw × 10⁶  → NotionalExceeded
3. open_orders ≥ max_orders_per_symbol     → MaxOrders
```

* fixed precedence, pure integer math, zero allocation — call it on
  every order;
* `qty_raw` is **signed** (positive = buy): a reducing order at the cap
  always passes — a risk gate never blocks de-risking;
* `LimitViolation::DrawdownKilled` / `RateLimited` belong to the same
  enum so one `LimitCheck` type flows through the whole order path; they
  are produced upstream (kill switch, send token bucket).

## Second line — kill switch logic

`KillSwitch::check(equity_now, equity_peak, now_ns, max_dd_pct,
velocity_secs)` maintains a bounded history of recent
`(ts, drawdown_frac)` samples and evaluates, per call:

* **velocity kill** (checked first) — drawdown fraction *grew* by ≥
  `max_dd_pct/100` within `velocity_secs` (window inclusive; sliding
  minimum). This is the "-2% in 30 s → stop even if the daily limit is
  not reached" rule; the diagnosis it reports is the urgent one;
* **depth kill** — `drawdown_frac(equity_now, peak) ≥ max_dd_pct/100`
  from the running peak. Catches the slow bleed that never trips the
  velocity window.

Once triggered the switch is **idempotent**: further checks keep
returning `true` with the original reason and trigger time frozen, until
an explicit `reset()` (exercised by the weekly fire drill,
`HTF_PLAN` III.3.2). `drawdown_frac` of a non-positive peak: equity at
or above the peak is 0; below it, 1 (total loss) — a peak ≤ 0 cannot
express a loss ratio.

`limits::check_drawdown` applies the same two rules to a whole
`equity_curve: &[(ts_ns, i128)]` (the `SimReport::equity_curve` shape)
with an O(n) monotonic-deque sliding minimum; `VelocityKilled` /
`DepthKilled` / `Healthy` report which rule fired first and where.

## VaR / CVaR formulas

With `n` stored per-interval returns sorted ascending (a **bounded
window**: only the latest `max_samples` returns are kept — default
86 400 = one day of per-second samples; the oldest is evicted FIFO once
full, so 24/7 operation never grows memory or dilutes the tail with
stale regimes), tail mass `α = 1 − confidence`, nearest-rank index
`k = min(max(⌈α·n⌉, 1), n)`:

```
VaR  = − q_k                       q_k = k-th smallest return
CVaR = − mean({ r : r ≤ q_k })     expected shortfall, ties included
```

* both are loss-positive fractions (e.g. `0.02` = 2% per interval); a
  negative VaR documents a gain-only tail at that confidence;
* `CVaR ≥ VaR` holds by construction (pinned by `cvar_always_ge_var`);
* non-finite returns pushed in are ignored (never poison the
  percentile); an invalid confidence (outside (0,1), NaN) makes both
  return `0.0` — no risk number is fabricated from a broken config;
* storage keeps an insertion-order window (`VecDeque` ring, oldest
  evicted at the cap) plus a sorted cache: push is O(n) (binary search +
  memmove, plus one memmove removal on eviction), `var()`/`cvar()` are
  O(tail); memory is O(max_samples), never unbounded.

## Correlation stress

```
net   = |Σ nᵢ|        today's book, hedges counted
gross = Σ |nᵢ|        ρ → 1 scenario: every position loses together
concentration = gross / net   (∞ for a fully hedged book)
```

Limits (especially `max_notional_raw` style caps and the venue exposure
budget) must be validated against **gross**, not net — under correlation
stress "independent" positions become one position
(`HTF_PLAN` III.3.3).

## Integrating with the runner

1. **Order path** (`strategy` → OMS materialization): call
   `check_place(pos_raw, qty_raw, price_raw, &limits, open_orders)`
   before sending; a failed check maps to a reject record with
   `LimitViolation` as the reason. Allocation-free, safe per-order.
2. **Watchdog contour** (separate process, `HTF_PLAN` III.3.2): on every
   equity update feed
   `kill_switch.check(equity, peak, now_ns, limits.max_drawdown_pct,
   limits.drawdown_velocity_secs)`; on `true` → cancel-all + flatten +
   alert. `reset()` only after human review / fire drill.
3. **Backtests and gates**: after a run, feed `SimReport::equity_curve`
   into `check_drawdown` to detect whether the strategy would have been
   killed mid-run (and where), and into `VaRlite::push_return` on the
   per-interval equity returns for rolling VaR/CVaR.
4. **Dashboards** (slow contour): refresh `ExposureTracker` on fills;
   compute `total_exposure()` per venue set and
   `correlation_stress(&notionals)` per symbol cluster; alert when
   gross approaches the self-cap ($150k notional, `docs/venue.md` §10).

## Tests

Named gates (`cargo test -p dte-risk`):

| Test | File | Pins |
|---|---|---|
| `position_limit_blocks_at_cap` | `tests/limits.rs` | adding blocked at cap (both sides), reducing passes |
| `notional_limit_works` | `tests/limits.rs` | per-order notional cap, exact boundary |
| `drawdown_kill_at_threshold` | `tests/kill.rs` | -2% slow bleed → depth kill (batch + streaming) |
| `drawdown_velocity_kill` | `tests/kill.rs` | -2.6% in 30 s → velocity kill; window boundary |
| `kill_switch_reset` | `tests/kill.rs` | reset clears state, re-arm works |
| `var_known_answer` | `tests/var.rs` | nearest-rank VaR, tail-mean CVaR, degenerate inputs |
| `cvar_always_ge_var` | `tests/var.rs` | CVaR ≥ VaR over a 200-case deterministic sweep |
| `exposure_tracks_multiple_venues` | `tests/exposure.rs` | per-venue tracking, totals, ρ→1 gross vs net |
| `limit_check_proptest` | `tests/limits_proptest.rs` | verdict ⇔ independent oracle, well-formed, deterministic |

Plus inline unit tests in each module (precedence, boundaries,
fail-closed config, saturation, idempotence). Full-depth proptest:
`DTE_PROPTEST_CASES=100000 cargo test -p dte-risk --test limits_proptest`.
Benchmarks: `cargo bench -p dte-risk` (`benches/risk_bench.rs`).
