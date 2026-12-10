# `dte-strategy` — strategy engine (Этап II.4)

The signal-driven quoting strategy of the DTE-HTF pipeline, implementing
`docs/strategy_design.md` (S1–S6) on top of the honest simulator seam
(`dte-backtester` `Strategy` trait, `docs/truth_engine_design.md` §1.2).

The strategy embeds the full stack end to end:

```
SimEvent ──► dte-alpha FeatureExtractor ──► RidgeModel.predict ──► signal_raw = predict × mid_raw × α   (S3)
                (OFI ×4, imb L1/L3,            (250 ms mid-return
                 trade rate, spread)            fraction)
                                                          │
             ┌────────────────────────────────────────────┘
             ▼
  Regime state machine (S1, hysteresis-gated, book events only)
             │
             ▼
  dte-pricing stack: microprice (P1) → fair = MP + α·signal (P2)
                     → GLFT quotes (P3) with the δ_raw half-spread floor
                     → adverse-selection δ × 1.5 (P5)
             │
             ▼
  Sizing (S2): min(qty_per_quote, cap − |pos|), lot-quantized
             │
             ▼
  Actions: PlaceLimit(post-only) / Cancel / implicit cancels — S4 STP
```

## State machine (S1)

```
             signal>thr, pos≤0        fill / signal decay        |pos| > cap
   Flat ───────────────────────► QuoteBid ──► QuoteBoth ──────────────► Flatten ──► Flat
      ▲      signal<−thr, pos≥0     (bid at      (two sides,            (opposite side
      └──────────────────────────►  the touch)    fair ± δ)              only, reduce)
                    QuoteAsk                ▲
                                            │ mean mark-out < 0      mean mark-out > 0
              any quote regime ─────────────┴──────────────────────► Shield (δ × 1.5)
```

### Regime transition table

| Regime | Entry condition (evaluated on book events) | Quoting behavior | Exit |
|---|---|---|---|
| `Flat` | `pos == 0` and `\|signal_raw\| ≤ threshold` | nothing (cancels leftovers) | signal ≠ 0 → Quote |
| `QuoteBid` | `signal_raw > +threshold` and `pos ≤ 0` | bid only, **at the best bid**; ask cancelled | fill → QuoteBoth; signal flip → QuoteAsk (cancels bid) |
| `QuoteAsk` | `signal_raw < −threshold` and `pos ≥ 0` | ask only, **at the best ask**; bid cancelled | fill → QuoteBoth; flip → QuoteBid |
| `QuoteBoth` | position open, no usable directional view | bid + ask at `fair ± δ` | `\|pos\| > cap` → Flatten; adverse → Shield |
| `Shield` | `AdverseState` mean mark-out < 0 | two-sided at `fair ± δ × shield_multiplier` | mean mark-out > 0 over the latest window → normal |
| `Flatten` | `\|pos\| > position_cap` | **opposite side only**, size `≤ \|pos\|` (reduce-only), at the touch | `pos = 0` → Flat |

Rules pinned by the contract:

* **Transitions happen only on Book events** (requote cadence). Trades update
  position/mark-out bookkeeping internally but never trigger a transition.
* **Hysteresis**: a regime switch requires `min_requote_events` (default 5)
  book events since the last switch — otherwise the current regime is kept
  and its quotes are simply refreshed. The counter starts primed, so the
  first decision is not blocked.
* **Priority**: Flatten (risk) → Shield (adverse) → directional quotes →
  QuoteBoth → Flat.

## Signal → direction (S3)

The model predicts the 250 ms mid return as a **fraction**:

```
signal_raw = model.predict(features) × mid_raw × α
```

| condition | direction |
|---|---|
| `signal_raw > +threshold` | bid side (buy before the rise) |
| `signal_raw < −threshold` | ask side (sell before the drop) |
| `\|signal_raw\| ≤ threshold` | both sides (naive MM, no directional view) |

`threshold = signal_threshold_raw` (default 100.0 raw price units) and
`α = StrategyConfig::alpha` are configuration, never hard-coded. On the
two-sided (no-view) path the fused fair shift is clamped to `±threshold` — a
view beyond the threshold belongs to the single-sided regimes, and the clamp
keeps a two-sided pair from being dragged across the book.

## Order sizing (S2)

```
qty = min(qty_per_quote_raw, position_cap_raw − |position_raw|)
qty = (qty / lot_step_raw) × lot_step_raw        # truncate to whole lots
qty < lot_step_raw → skip the quote
```

The `Flatten` regime uses the reduce-only variant
`min(qty_per_quote_raw, |position_raw|)`, quantized the same way — by
construction a flatten order can only shrink the position. The sub-lot
remainder is carried to the next requote cycle (the resting order is
reconciled against the freshly sized intent every book event, keeping
queue priority when price and size both match).

## STP policy (S4 / S5)

* Orders are always placed **post-only**; two-sided pairs come from
  `quote::two_sided_quotes`, where both half-distances are ≥ 1 raw unit and
  strictly on their own side of fair: `bid < fair < ask` **structurally, for
  any signal/position combination** (`stp_never_crosses` proptest).
* If a computed pair ever fails `bid < ask`, the cycle is skipped (cancels
  only, no crossing orders) — the same guard refuses degenerate configs
  (`δ < 1`) and locked/crossed books, where post-only would reject anyway.
* Design note: `strategy_design.md` S5 mentions `SimConfig::smp_mode`
  (CancelMaker) — the current `dte-backtester::SimConfig` has no such field;
  structural STP (post-only + non-crossing pairs) plays that role in v0.

## Adverse-selection correction (P5)

On each fill (detected as a position change on a trade event — the only way
the simulator moves position) the strategy records the execution price and
samples the mark-out **250 ms of sim time later**:

```
markout = (mid_{t+Δ} − fill_price) × side_sign       (Δ = 250 ms, sim time)
```

Pending measurements live in a FIFO and are sampled against the first event
whose sim time passes the horizon (never wall-clock, never fabricated when
the book lacks a mid). `AdverseState` (dte-pricing) keeps the rolling window
`M = adverse_window` (default 50): mean < 0 → `Shield` widens the half-spread
by `shield_multiplier` (default 1.5); the mean crossing back above 0 lifts it.
The rolling window itself is the hysteresis — isolated positives do not flip
the state.

## Gate mapping (S6 — `tests/strategy_gates.rs`)

| Gate | Test |
|---|---|
| Full cycle Flat → QuoteBid → fill → QuoteBoth → Flatten → Flat | `regime_transitions` |
| Signal sign drives the quoted side | `direction_follows_signal` |
| Cap stops placements on the capped side | `inventory_cap_stops_quoting` |
| Adverse mean < 0 → δ × 1.5 → mean > 0 → normal | `shield_widens_spread` |
| ≥ 5 book events between regime switches | `hysteresis_no_flapping` |
| `bid < ask` for any signal/position (proptest, 512 cases) | `stp_never_crosses` (+ `stp_engine_sweep` engine-level grid) |
| Size = `min(qty_per_quote, cap − \|pos\|)` | `sizing_respects_cap` |
| Lot truncation (5_555 → 5_500, sub-lot skips) | `quantization_by_lot` |
| Flatten is reduce-only (opposite side, size ≤ \|pos\|) | `flatten_reduces_only` |
| Signal flip cancels the stale order, quotes the opposite side | `signal_reversal_cancels` |
| (extra) real-simulator round trip: 2 fills, flat, deterministic | `end_to_end_synthetic_round_trip` |

Unit tests for the pure quote/sizing math and the wire projection live
inside the modules (`src/quote.rs`, `src/engine.rs`, `src/config.rs`).

## Numeric boundary and determinism

* **Money is integer**: prices/positions/quantities are `i64` raw fixed
  units (price scale 1e-4, qty scale 1e-6); fair ± δ arithmetic is `i128`.
* **Floats are model parameters only**: `predict` output, α, thresholds,
  mark-outs, EWMA σ², adverse multiplier — the same boundary the
  `dte-alpha`/`dte-pricing` crates pin. Every float→price conversion is
  rounded to a whole raw unit and saturated into the valid price range.
* **Deterministic**: state is `Vec`/`VecDeque`/arrays only, no `HashMap`
  iteration, no wall clock (the mark-out horizon is measured in sim time).
  Same event stream → identical action sequence.

## Run

```bash
# gates + unit tests (seconds-fast, default suite)
CARGO_TARGET_DIR=target-4d cargo test -p dte-strategy

# clippy, warnings denied
CARGO_TARGET_DIR=target-4d cargo clippy -p dte-strategy --all-targets -- -D warnings

# bench: one Book event through extract → predict → quote
CARGO_TARGET_DIR=target-4d cargo bench -p dte-strategy
# → strategy/strategy_on_event  (criterion, 1000 events per iteration)
```

API entry points: `SignalStrategy::new(StrategyConfig, RidgeModel)` +
`impl Strategy` (feed to `run_archive`/`run_synthetic` or drive
`on_event` directly); pure helpers `quantize_qty`, `quote_qty`,
`reduce_qty`, `two_sided_quotes`; the wire projection `wire_from_sim`
and the book applier `apply_book_to` (shared by tests/benches).
