# dte-pricing — pricing engine (PR №10, Этап II.3)

Implementation of `docs/pricing_design.md` (P1–P5) with the P6 validation
gates. Single crate: microprice → fair value → GLFT quotes, plus the
P(Fill) and adverse-selection corrections. Consumes `dte-core` books and
`dte-alpha` signals; owns no book state itself (stateless functions over
`&OrderBook` snapshots plus small caller-owned accumulators).

## Numeric domain boundary (pinned)

Money is integer. Prices are `i64` raw (scale 1e-4), positions/quantities
`i64` raw (scale 1e-6); notional-scale arithmetic uses `i128`. Floats
appear only where the design contract puts them: model parameters
(γ, σ², α, k, the microprice decay weights `exp(−i·decay)`) and P(Fill) /
mark-out values. Every float → price conversion is rounded to whole raw
units and saturated into `[1, i64::MAX]`; the microprice is additionally
clamped into `[best_bid, best_ask]`. The EWMA variance and mark-outs are
pure `f64` model state — they never become money directly.

## Formulas

### P1 — multi-level microprice (`src/microprice.rs`)

```
MP = Σᵢ wᵢ · (P_bid,i + P_ask,i) / 2 ,  wᵢ = exp(−i·decay) ,  Σwᵢ = 1
```

* levels `i = 0..N` per side, best-first (`N = levels`, default 5;
  `decay` default 1.0);
* a level with one side missing uses the other side's price ± the current
  top spread (contract's approximation rule); a level with **neither**
  side is skipped — depth is never fabricated;
* one-sided and crossed books yield `None` (a crossed top is a
  data-quality anomaly — refuse to price); a locked book collapses onto
  the lock price;
* the result is rounded to raw units and clamped into
  `[best_bid, best_ask]`. The clamp binds only when one-sided depth
  exceeds the spread (skewed thin books push level mids outside the top
  band); the invariant `bid_raw ≤ value_raw ≤ ask_raw` is unconditional.

### P2 — signal fusion → fair value (`src/fair_value.rs`)

```
FairValue = MP + α · signal_raw
```

* `signal_raw` — predicted move in raw units: the `dte-alpha`
  `RidgeModel::predict` output (a mid-return fraction) × current mid raw,
  exactly the α-gate harness convention;
* `α` is a config parameter calibrated on the archive (never hardcoded;
  default 1.0 = identity);
* fair value may sit outside `[bid, ask]` — it is fair value, not a quote.

### P3 — GLFT quotes (`src/glft.rs`)

```
skew = γ·σ²                      // price-scale risk term
t    = 1/λ                       // fill-intensity term (doc: A ∝ 1/λ)
r    = FairValue − skew·(q/Q_max)/2      // reservation price
w    = skew·(1 + |q/Q_max|) + t          // half-width from the reservation
P_bid = r − w ,  P_ask = r + w
```

Distances from fair: `fair − P_bid = skew·(1 + |q/Q| + q/(2Q)) + t`,
`P_ask − fair = skew·(1 + |q/Q| − q/(2Q)) + t`. Consequences (all pinned
gates):

* both half-distances grow monotonically with `|position|`;
* a long position pushes the **bid** farther than the ask (desire to
  sell), a short mirrors it — the contract's «bid уходит вниз при длинной
  позиции»;
* both grow with γ (`∂δ/∂γ = σ²·c > 0`);
* `P_bid < FairValue < P_ask` always (each half-distance floored at
  1 raw unit).

`σ²` is the EWMA variance of per-event mid returns, updated **externally
by the caller each event** — [`EwmaVariance`] is the canonical updater
(`var ← (1−α)var + α·r²`, first update initializes). Inputs are
sanitized deterministically (clamped inventory fraction, invalid
γ/λ/σ² disabled) so `glft_quotes` is total: no NaN/inf reaches the
integer domain. See *Deviations* for the doc-formula sign note.

### P4 — P(Fill) (`src/pfill.rs`)

```
P(fill) = exp(−k · |distance_ticks|)
```

`k` calibrated on the archive (default 0.5 per the contract). Guarantees
for **any** input: `P ∈ [0, 1]`, `P(0) = 1.0` exactly, non-increasing in
distance (negative k clamps to 0; non-finite distance → 0; k = +∞ → step
function). The size-conditional linear penalty (contract §P4) applies at
the caller — the v0 API is size-independent.

### P5 — adverse-selection correction (`src/adverse.rs`)

```
markout = (mid_{t+Δ} − fill_price) · side_sign      (Δ = 250 ms, caller)
multiplier = adverse_multiplier   if mean(latest M markouts) < threshold
           = 1.0                  otherwise
```

`M = window` (default 50), `adverse_multiplier` default 1.5, threshold
default 0. The rolling latest-M window **is** the hysteresis: the
multiplier returns to 1.0 only when the mean over the latest M fills is
back above the threshold — isolated positives do not flip it. The caller
multiplies the GLFT half-distances by `AdverseState::multiplier()`.
Non-finite mark-outs are ignored (never poison the mean).

## Configuration reference (defaults)

| Struct | Field | Default | Meaning |
|---|---|---|---|
| `MicropriceConfig` | `levels` | 5 | book levels per side entering the mean |
| | `decay` | 1.0 | level weight `exp(−i·decay)` |
| `FairValueConfig` | `alpha` | 1.0 | signal multiplier (calibrate on archive) |
| `GlftConfig` | `gamma` | 1.0 | risk aversion (raw price per unit return-variance; calibrate) |
| | `sigma_ewma_ms` | 0.0 | fallback σ² when the caller has no estimate |
| | `q_max_raw` | 20_000 | position cap, raw qty (mirror of the α-gate cap; calibrate) |
| | `fill_intensity` | 1.0 | λ of the P(Fill) model (calibrate) |
| `PFillConfig` | `k_decay` | 0.5 | decay per tick of distance (calibrate) |
| `AdverseCorrection` | `window` | 50 | latest-M fill mark-out window |
| | `multiplier_threshold` | 0.0 | adverse trigger on the mean mark-out |
| | `adverse_multiplier` | 1.5 | width multiplier while adverse |

## Validation (P6 gates) and mapping

| Gate (contract) | Test | Where |
|---|---|---|
| MP bounded, 10⁵ cases | `microprice_bounded_proptest` | `tests/microprice.rs` |
| MP IC > mid IC on archive | `archive_microprice_ic` | `tests/archive_validation.rs` |
| GLFT monotone in \|position\| | `glft_monotone_in_position_proptest` | `tests/glft.rs` |
| GLFT monotone in γ | `glft_monotone_in_gamma` | `tests/glft.rs` |
| P(Fill) monotone, P(0)=1 | `pfill_monotone_decreasing_proptest` | `tests/pfill.rs` |
| P(Fill) bounds [0,1] | `pfill_bounds_proptest` | `tests/pfill.rs` |
| Adverse mark-out widening | `adverse_widens_on_negative_markout` | `tests/adverse.rs` |
| Adverse hysteresis | `adverse_hysteresis` | `tests/adverse.rs` |
| Fair value precision / known answer | `microprice_known_answer`, `fair_value_shifts_with_signal` | `tests/microprice.rs` |
| GLFT calibration stability | `archive_glft_stability` | `tests/archive_validation.rs` |

Proptest gates default to 256 cases (fast suite); the pinned 10⁵ gate:

```sh
DTE_PROPTEST_CASES=100000 cargo test -p dte-pricing
```

Archive gates need a `record_live` output and are silent (skip) without
the env var, so the default suite stays seconds-fast:

```sh
DTE_ARCHIVE_DIR=data/live cargo test -p dte-pricing --test archive_validation -- --nocapture
```

`DTE_IC_MAX_FILES` (default 1) caps files per symbol directory.

## Bench

```sh
CARGO_TARGET_DIR=target-4c cargo bench -p dte-pricing
```

`microprice_compute` — `compute_microprice`, default config (5 levels),
on a warm 200-level book (both sides), criterion. Measured on the PR
workstation (release, criterion defaults, 100 samples): **58.1 ns/call**
[57.4, 58.9] — ~84M iterations in 5 s, allocation-free. The worst case
`microprice_compute_full_depth` (config consumes all 200 levels of each
side, 400 `exp` calls) is **1.94 µs/call** [1.91, 1.98].

## Deviations from the design doc (documented, deliberate)

1. **GLFT δ signs.** The doc formula `δ_bid = γσ²(1 − q/Q) + A/γ`
   contradicts its own monotonicity note («δ_bid растёт при q → +Q_max»)
   and the pinned gate «δ растёт с |position| и с risk aversion»: taken
   literally it makes a long position *raise* the bid toward fair (wrong
   direction) and the `A/γ` intensity term makes δ *shrink* with growing
   γ (breaking the γ gate). Implemented form keeps the doc's structure
   with the signs the gates require (see P3 above) and `t = 1/λ` without
   the extra `1/γ`. The monotonicity gates pass exactly; economics match
   the note.
2. **MP clamp.** The multi-level weighted mean can leave
   `[best_bid, best_ask]` when one-sided depth exceeds the spread; the
   bounded invariant is made unconditional by clamping (documented in
   P1; binds only in the degenerate thin-book case).
3. **Crossed books** are refused (`None`) rather than priced — a crossed
   top cannot satisfy `bid ≤ MP ≤ ask` and is a data-quality anomaly.
4. **proptest added to `[dev-dependencies]`** — required by the pinned
   proptest gates; already a workspace dependency (dte-core uses it), no
   new third-party crate.
5. **`EwmaVariance` helper** added (not in the pinned API sketch): the
   contract says σ² is "updated externally by caller each event" — this
   is the canonical updater so live and validation share one code path.
6. **Size-conditional P(Fill)** (contract §P4) has no parameter in the
   pinned `p_fill(distance, k)` API — left to the caller as a linear
   penalty on the returned probability; noted for the next stage.

## Validation results (this PR)

Run on the workspace PROD archive (`data/live`, first symbol dir = BTC
perp @ ~47.5k; 1 file, 247 870 events, 134 191 two-sided tops, 0 CRC /
decode / apply errors):

* `archive_microprice_ic` (250 ms horizon, n = 134 189):
  `IC(mid, mid_future) = −0.013433`, `IC(MP, mid_future) = −0.013408` —
  improvement **+0.000025 (MP wins)**, asserted. The MP series differs
  from mid in 133 189/134 189 samples (99.3 %), mean |MP − mid| = 204.8
  raw ≈ 0.2 tick — a distinct estimator, not a mid echo. The improvement
  is small: the contract's MP is **index-weighted** (no qty weighting),
  so its edge over mid is thin; a qty-weighted variant is the obvious
  next-stage candidate (see deviations).
* `archive_glft_stability`: EWMA σ² (half-life 100 events) mean 1.572e-10
  (half 1) vs 1.278e-10 (half 2); γ_fit = 3.275e12 raw/unit-variance
  fitted on half 1 predicts a 419.4 raw half-width vs 509.4 observed on
  half 2 — **ratio 0.823, within the [0.5, 2.0] tolerance**, asserted.
  Sample quotes at fair = 47 513 904.9 raw straddle strictly.
* `microprice_compute` bench: **58.1 ns/call** [57.4, 58.9] (default
  config, 200-level book); full-depth worst case 1.94 µs — see Bench.
