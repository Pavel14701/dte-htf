# dte-alpha — features + closed-form models + validation statistics (PR 5)

Implements `docs/truth_engine_design.md` §2 exactly. This crate is the
measurement machinery for the project gate: **Ridge Sharpe OOS > 0 after
fees** (`truth_engine_design.md` §2.4 — run by the orchestrator, not here).

## Numeric-domain boundary

This crate never touches money or PnL — it produces dimensionless signals,
model weights and statistics only. Internal feature state is integer
(`i64`/`i128` raw qty/price units) wherever the math is exact; `f64` appears
only where the spec demands it (exponential decay, standardization, model
fitting) and in the emitted design-matrix rows. Money remains the
backtester's `i128` notional domain, by construction unreachable from here.

Determinism: seeded xorshift64* only (no `rand`), no `HashMap` iteration
order dependence (`Vec`/`VecDeque`/arrays only), `f64::total_cmp` for float
ordering. Same inputs → bit-identical outputs on every platform.

## 1. Features (`features.rs`)

`FeatureExtractor` owns an internal `dte-core::OrderBook` and is fed wire
events in stream order (`extract_archive.rs` does the CRC-gated decode).
Book events emit one `FeatureRow` (when a two-sided top of book exists);
Trade/Funding/RefPrice update auxiliary state without emitting; Gap and
Backpressure markers are ignored. Snapshot semantics mirror the replay
validator: any non-`None` `SnapshotKind` clears the book (and resets the
OFI reference accumulators — the pre-snapshot book no longer exists).

### OFI (Cont–Kukanov–Stoikov, L1) — pinned formula

On every book event, with `q^b_1, q^a_1` the best-level quantities:

```text
e_n = (q^b_prev − q^a_prev) − (q^b_1 − q^a_1)
```

Each of the four accumulators (windows 10/50/250/1000 ms by default,
`FeatureConfig::ofi_windows_ms`) decays exponentially with the elapsed time
between book events and then accumulates the event:

```text
acc_w ← acc_w · exp(−Δt / τ_w) + e_n ,      τ_w = window_ms  (default)
τ_w = ofi_half_life_ms / ln 2              (when a half-life is configured)
```

Note the pinned sign: `e_n` is the *decrease* of `(q_bid − q_ask)`, i.e. an
increasing best bid or a shrinking best ask contributes **negatively**
under this exact pinning (`e_n = −Δq_bid + Δq_ask`). This is the sign
convention fixed by the design contract; downstream Ridge learns the sign
of the weight, so the gate is orientation-agnostic, but anyone comparing
raw OFI values against the Cont–Kukanov–Stoikov paper should negate.

**Normalization** (documented choice): raw `e_n` is in qty units (1e-6
coin) and scales with instrument size, so each accumulator is normalized by
the **running (cumulative) mean of the best-level average quantity**
`(q^b_1 + q^a_1)/2`, including the current row. The emitted `ofi_{w}` is
dimensionless and comparable across symbols. If the mean is 0 (no
observation yet) the value is 0.

### Other features

* `imbalance_l1 = (q^b_1 − q^a_1)/(q^b_1 + q^a_1)` — in `[−1, 1]`; 0 when
  both sides are empty.
* `imbalance_l3` — same formula over the sum of the top-3 present levels
  per side.
* `trade_rate` — count of public trades in a rolling
  `trade_rate_window_ms` window (default 1000 ms), updated on Trade events,
  emitted on book events.
* `spread_ticks = (ask1_raw − bid1_raw)/tick_raw` — fractional ticks
  (needs `FeatureConfig::tick`).
* `mid = (bid1_raw + ask1_raw)/(2·PRICE_SCALE)` — carried per row for
  labeling.

Row time is the exchange timestamp (`ts.exchange_ms`); features assume
stream order (Δt clamped at 0 for safety on jitter).

### Labels (purge semantics)

`label_rows(rows, horizon_ms)` attaches `label = (mid(t+h) − mid(t))/mid(t)`
using the FIRST row at least `h` later. Rows without such a future row are
**excluded from the output** — training never sees a label that reaches
past the data end. Future mid is used ONLY for labels, never as a feature.
Horizons per the design contract: 50/250/1000 ms.

## 2. Models (`lin.rs`) — closed-form, pure Rust, no deps

Conventions: columns are **standardized** (mean 0, population std 1; a
constant column keeps std 1). λ operates on the standardized scale.
Weights returned by `ridge_solve`/`elastic_net` are in **standardized
space**, fitted to centered `y`. `RidgeModel` stores `weights`,
`intercept = mean(y)`, `col_mean`, `col_std`, `kind`; prediction is

```text
predict(x) = intercept + Σ w_j · (x_j − mean_j)/std_j
```

— the *stored* standardization is the only one used at inference, so
train-serve skew is impossible by construction.

### Ridge (closed form)

`w = (X̃ᵀX̃ + λI)⁻¹ X̃ᵀỹ` via Gaussian elimination **with partial pivoting**
(largest-|pivot| row swap) — necessary because `XᵀX` is squares-conditioned
and collinear features make it near-singular even though `+λI` is positive
definite. Numerics guard: if the best pivot magnitude falls below
`1e-12` (degenerate direction, e.g. duplicate columns at λ = 0), the pivot
is substituted with `±1e-12` — a Tikhonov-style fallback that keeps the
solve total, deterministic, and effectively zeroes that direction instead
of panicking or returning NaN. p ≤ 16 (`MAX_MODEL_FEATURES`), so O(p³) is
negligible; n ≈ 10⁵–10⁶ is linear work (`X̃ᵀX̃` accumulation).

### ElasticNet (coordinate descent)

`min (1/2n)‖ỹ − X̃w‖² + λ(α‖w‖₁ + (1−α)/2·‖w‖²)`; per-coordinate update
`w_j = S(ρ_j, λα)/(z_j + λ(1−α))` with `ρ_j = mean(x̃_j·(r + x̃_j w_j))`,
`z_j = mean(x̃_j²)` (computed, not assumed = 1), soft-threshold `S`, and an
incrementally maintained residual. Cycles until the largest weight move is
below `tol` or `max_iter`; starts at zero (deterministic). "Warm restarts"
at the orchestrator level are calls with a refined λ.

### Persistence (no serde by design)

`RidgeModel::to_json` writes minimal deterministic JSON
(`kind`, `p`, `intercept`, `col_mean[]`, `col_std[]`, `weights[]`); floats
use Rust's shortest round-trip `Display`; non-finite values are refused.
`from_json` accepts exactly that shape (unknown keys, trailing bytes,
shape mismatches and non-finite floats are errors). The format is pinned
by the `model_json_roundtrip` test (bit-identical predictions after a
round trip).

## 3. Validation (`validation.rs`)

### Purged Walk-Forward

Sliding folds (pinned): test window `k·E .. (k+1)·E` (E = `test_rows` =
step), training = the `train_rows` rows immediately before the test window.
**Purge formula** — training row `i` is excluded iff

```text
test_start_ts − row_i.ts < embargo_ms + label_horizon_ms
```

(strict `<`: a row exactly `embargo + horizon` away IS kept). No shuffling
anywhere; folds whose purged training set is empty are skipped.

### Deflated Sharpe Ratio (Bailey & López de Prado 2014)

```text
SR₀ = sqrt(V[SR across trials]) · ((1−γ)·Φ⁻¹(1−1/N) + γ·Φ⁻¹(1−1/(N·e)))
DSR = Φ( (SR − SR₀)·sqrt(T−1) / sqrt(1 − γ₃·SR + ((γ₄−3)/4)·SR²) )
```

γ = Euler–Mascheroni, N = trials (eN-try rule; N = 1 → SR₀ = 0, the PSR
limit), T = n_obs, γ₃ = skew, γ₄ = raw kurtosis (3 = normal);
`dsr()` uses the normal-moment defaults (0, 3), `dsr_with_moments` the
full form. `norm_cdf` is A&S 7.1.26 erf (|err| ≤ 1.5e-7); `norm_ppf` is
Beasley–Springer–Moro (rel. err < 1e-8). Both hand-rolled, no deps.

### PBO via CSCV (Bailey–Borwein–López de Prado–Zhu 2014/2017)

`returns_matrix[s]` = strategy `s`'s return series (equal lengths T).
Split into S = `n_partitions` even row blocks (tail truncated); for every
C(S, S/2) combination: train half vs complement; per strategy compute
non-annualized SR (mean/std, zero-variance window → SR = 0) on both halves
and the logit

```text
λ = ln((1+SR_test)/(1−SR_test)) − ln((1+SR_train)/(1−SR_train))
```

(SR clipped into ±(1−1e-9) to keep the logit finite). The in-sample best
(`argmax SR_train`, ties → lowest index) is counted a failure when its rank
among strategies ordered by λ falls in the worse half (0-based position ≥
N/2; ties by ascending index). PBO = failures / combinations.
`pbo_cscv_diag` additionally returns `median_lambda_is_best`, the
performance-degradation diagnostic (median λ < 0 = the classic overfitting
smell). Constraints: ≥ 2 strategies, 2 ≤ S ≤ 16, S even.

Test fixtures (`pbo_synthetic_extremes`, seeded): (a) adversarial overfit —
each column's second half is the exact negation of its first half with
S = 2, so the IS-best is the OOS-worst in every combination → PBO = 1.0,
median λ < 0; (b) true persistent alpha (drift 0.3 + noise vs pure noise,
S = 10) → PBO ≈ 0; (c) plain iid noise sits between the regimes (the
regime ordering alpha < noise < overfit is asserted).

### Block bootstrap p-value

`block_bootstrap_pvalue(a, b, block_len, iters, seed)` — circular block
bootstrap (xorshift64*, seeded) on `d_t = a_t − b_t`; one-sided p-value for
"A ≤ B" reported as the **mid-p** estimate `P(mean* < 0) + 0.5·P(mean* = 0)`
— the tie weight is what makes identical series score exactly 0.5. Small p
⇒ A is strictly better than B.

### Information coefficient

`pearson_ic(x, y)` — Pearson correlation, the per-horizon
IC(feature, label) metric of §2.3; `None` on < 2 pairs or zero variance.

## 4. Gate mapping (PR 5 test plan → tests)

| Gate | Test |
|---|---|
| 1 OFI known answer (increase/decrease + decay) | `tests/features_known_answer.rs::ofi_known_answer` |
| 2 imbalance bounds & symmetry | `tests/features_known_answer.rs::imbalance_bounds_and_symmetry` |
| 3 purge excludes leakage / boundary kept | `tests/features_known_answer.rs::label_purge_excludes_future_leakage` |
| 4 Ridge exact recovery (1e-9) | `tests/models.rs::ridge_known_answer_exact` |
| 5 ElasticNet sparse recovery | `tests/models.rs::elastic_net_sparse_recovery` |
| 6 DSR known values + monotonicity | `tests/validation_stats.rs::dsr_known_values` |
| 7 PBO synthetic extremes | `tests/validation_stats.rs::pbo_synthetic_extremes` |
| 8 bootstrap extremes | `tests/validation_stats.rs::bootstrap_extremes` |
| 9 model JSON round trip | `tests/models.rs::model_json_roundtrip` |
| 10 synthetic archive smoke | `tests/archive_smoke.rs::extract_archive_smoke` |
| real-archive IC report (env-gated) | `tests/live_archive_ic.rs::archive_feature_ic_report` |

Benchmark: `benches/features_bench.rs::features_stream_100k` (100 000
deterministic mixed events through a warm extractor; criterion reports
ns/event via `Throughput::Elements(100_000)`).

## 5. Running the real-archive IC smoke

```sh
DTE_ARCHIVE_DIR=data/live cargo test -p dte-alpha --test live_archive_ic -- --ignored --nocapture
```

Walks up to `DTE_IC_MAX_FILES` (default 1) `.dte` files per symbol
directory of a record_live output (e.g. `data/live/sym1..sym2`), extracts
feature rows and prints IC(feature, forward-mid-return) per feature per
horizon (50/250/1000 ms), plus data-quality counters (CRC failures, event
count mismatches, book refusals — all expected 0). The path is read from
the environment only; nothing outside tests hardcodes it.
