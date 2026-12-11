# dte-backtester — honest HFT simulator (PR 4)

Implementation of `docs/truth_engine_design.md` §1 (`HTF_PLAN` II.1): a
backtest engine that replays **wire-format archives** (`dte-recfmt`,
recorded by `record_live`) or synthetic scenarios through a `Strategy`,
with a FIFO queue-position matching model, delayed-action materialization,
cancel-vs-fill races, exact integer economics, and **bit-for-bit replay
determinism**.

```
archive (.dte) ──► recfmt decode (CRC-gated) ──► SimEvent stream ─┐
synthetic scenario ───────────────────────────────────────────────┤
                                                                  ▼
                    ┌────────────────────── simulator loop (per event) ──────────────────┐
                    │ 1. stream apply: book updates (dte-replay semantics) + queue hooks │
                    │    trades deplete resting queues FIFO                              │
                    │ 2. time-ordered side effects: funding boundaries ∪ delayed actions │
                    │ 3. strategy.on_event(EventCtx) — structurally look-ahead-free      │
                    │ 4. returned Actions → DelayedActionQueue (sampled latency)         │
                    │ 5. equity sampling on the return-interval grid                     │
                    └────────────────────────────────────────────────────────────────────┘
                                                                  ▼
                                             SimReport (fills, rejects, PnL, sharpe)
```

## Public API

```rust
pub trait Strategy { fn on_event(&mut self, ctx: &EventCtx<'_>) -> Vec<Action>; }
pub enum Action { PlaceLimit { side, price_raw, qty_raw, post_only }, Cancel { order_id }, CancelAll }
pub struct EventCtx<'a> { event: &SimEvent, book: &OrderBook, position_raw: i64,
                          open_orders: &[OpenOrderView], sim_time_ns: i64, next_order_id: u64 }
pub struct OpenOrderView { order_id, side, price_raw, remaining_qty_raw, q_ahead, placed_at_ns }
pub enum SimEvent { Book { ts_local_ns, seq, snapshot, updates }, Trade { .. }, Funding { rate_e9, .. }, RefPrice { .. } }

pub struct SimConfig { fee_maker, fee_taker, funding_interval_ns, fallback_funding_rate_e9,
                       latency_ns_fixed, latency_seed, max_actions_per_sec, return_interval_ms }
pub fn run_archive(files: &[PathBuf], strategy: &mut dyn Strategy, cfg: &SimConfig) -> Result<SimReport, SimError>;
pub fn run_synthetic(scenario: SyntheticScenario, strategy: &mut dyn Strategy, cfg: &SimConfig) -> Result<SimReport, SimError>;
// SyntheticScenario: builder (push_book / push_trade / push_funding / push_ref_price)
// + presets flash_crash() / burst() / quiet(); helpers set_update() / add_update().
pub fn fee_raw_quote(notional_raw: i128, num: i64, den: i64) -> i128;   // exact, half-up
pub fn sharpe_x1000(curve: &[(i64, i128)], return_interval_ms: i64) -> i64;
pub struct LatencyModel { .. }  // sample(action_counter) -> i64 ns, pure function
```

Deliberate exceptions from the live hot-path rules (this is an **offline
tool**, not `crates/live-runner`): `dyn Strategy` dispatch, and per-event
heap allocation (`SimEvent::Book` owns `Vec<BookUpdate>`). The bench below
measures the real number anyway.

## Per-event pipeline (fixed order)

1. **Stream apply** — book updates go through the same receiver semantics
   as `dte-replay`: any non-`None` snapshot (incl. `Replace`) = clear then
   apply; `Set` absolute (qty 0 = delete); `Add` delta; apply failures
   (invalid/overflow) leave state untouched. Trades deplete resting queues
   (see the rules table).
2. **Time-ordered side effects** — funding boundaries in
   `(prev_event, this_event]` and delayed actions with
   `materialize_at_ns <= sim_time` run merged in time order; boundary
   first on ties.
3. **Strategy call** — `EventCtx` is the closed, documented field set;
   `sim_time_ns == event.ts_local_ns` always (asserted by
   `lookahead_impossible`).
4. **Enqueue** — each returned action gets an id (places), a global
   action counter, a sampled latency, and materializes at
   `sim_time + latency`.
5. **Equity sampling** — epoch-aligned `return_interval_ms` grid points
   `<= sim_time` get `(grid_ns, equity_x2)` (step function: points between
   events carry the last event's equity); one final sample at the last
   event closes the curve.

## Queue-position model — rule table (design §1.3, implemented exactly)

| # | Trigger | Rule |
|---|---------|------|
| 1 | `PlaceLimit` materializes, `post_only`, buy `p >= best_ask` or sell `p <= best_bid` (opposite side non-empty) | `OrderRejected{PostOnly}` — order never rests |
| 2 | `PlaceLimit` materializes, `price_raw <= 0 ∨ qty_raw <= 0` | `OrderRejected{Invalid}` (no panic) |
| 3 | `PlaceLimit` materializes, rest | `q_ahead = venue level qty at (side, price)` (0 if the level does not exist — our order creates it) `+ Σ remaining of our earlier resting orders at the same price` (our orders are invisible to the feed but physically ahead) |
| 4 | `Trade` with `aggressor = Some(Sell)` at price `P`, qty `q` | depletes **Bid** queues at `P` FIFO by placement counter: per order `take = max(q_left − q_ahead, 0)`, `fill = min(take, remaining)`, `q_ahead = max(q_ahead − q_left, 0)`, then `q_left = take − fill` passes to later orders |
| 5 | `Trade` with `aggressor = Some(Buy)` | mirror of #4 on **Ask** queues |
| 6 | `Trade` with `aggressor = None` | depletes **nothing** — the side that was hit is unknowable; inventing one would fabricate fills |
| 7 | Level deleted (`Set(0)` / `Add` → 0) at our price while we rest | `q_ahead = 0` — we are front of the empty level |
| 8 | Level re-created (was absent, new venue qty `> 0` at our price) | **priority reset**: `q_ahead = new venue qty + prefix of our earlier same-price remaining` (FIFO among our orders preserved) |
| 9 | Level size changed (`old > 0 → new > 0`) | decrease (`new < old`): **clamp** `q_ahead = min(q_ahead, new)` — mass cancels of other participants removed volume we rested behind, FIFO among our own orders preserved; increase: `q_ahead` unchanged (late joiners go to the back) |
| 10 | Snapshot (`Replace`/`Incremental`) clears the book | all resting `q_ahead = 0`, then rule 8 re-assigns on each re-created level |
| 11 | `Cancel{ id }` materializes, beats a queued place (enqueued earlier, materializes later) | the place is pre-cancelled — counted in `cancelled`, never rests |
| 12 | `Cancel{ id }` materializes, order resting | removed → `cancelled` |
| 13 | `Cancel{ id }` materializes, order already fully filled | `cancel_after_fill` — the visible outcome of the cancel-vs-fill race |
| 14 | `Cancel{ id }`, order queued (place materializes later than the cancel) or already cancelled / rejected / unknown id | no-op (venue processes messages in arrival order) |
| 15 | `CancelAll` materializes | every resting order → `cancelled` (+1 each); queued places enqueued **before** the cancel-all are pre-cancelled (rule 11's arrival-order principle) |
| 16 | Materialized action beyond `max_actions_per_sec` in the current sim-time second (fixed `sim_time/1e9` windows) | `OrderRejected{RateLimited}` (places and cancels alike; `0` blocks everything) |

Placement order == id assignment order == FIFO fill order: the resting
book is a single `Vec` in placement order; trades walk it front to back.

## Latency model

`LatencyModel::sample(action_counter) -> i64 ns` is a **pure function** —
no global mutable RNG, no OS entropy, no wall clock:

* `latency_seed == 0` → constant `latency_ns_fixed` ns (use for
  known-answer tests that pin materialization instants).
* `latency_seed != 0` (default `0xD7E`) → deterministic jitter: uniform in
  `[1, latency_ns_fixed]` via seeded xorshift64* over
  `seed ^ counter·φ`. The counter is the **global enqueue index**, so an
  action's latency depends on when it was enqueued relative to other
  actions — order-dependent, like real life. Ties on materialization time
  break FIFO by the counter.

## Economics — exact-fraction contract

* Notional domain: `notional_raw = price_raw · qty_raw` = **1e-10 quote
  units** (`dte-core` fixed-point price 1e-4 × qty 1e-6).
* Fee per fill: `fee_raw_quote = |notional_raw| · num / den` computed in
  `i128` with **half-up rounding** of the quotient (`fee_raw_quote(9_999,
  2, 10_000) == 2`, `fee_raw_quote(2_500, 2, 10_000) == 1`,
  `fee_raw_quote(2_499, 2, 10_000) == 0`). No floats, anywhere.
* Defaults: maker `(2, 10_000)` = 0.02%, taker `(55, 100_000)` = 0.055%
  (Bybit VIP0). **v0 fills are all maker** (resting-order fills); the
  taker fraction is validated but reserved — see "Known v0
  simplifications".
* Funding: boundaries on the epoch-aligned grid `k · funding_interval_ns`
  (default 8 h). At each boundary crossed while `position != 0`:
  `payment = position_raw · mid_x2 · rate_e9 / 2e9` in `i128` (the `2`
  cancels the x2 mid domain, `1e9` the rate scale). **Long pays a positive
  rate**: `funding_total_raw` accumulates positive = we paid, negative =
  we received. The rate is the last `Funding` event seen **strictly
  before** the boundary event (or `fallback_funding_rate_e9` if none).
  `funding_events` counts boundaries applied on a non-zero position.
* Position/PnL: average-cost accounting in the **x2 mid domain**
  (`2 · price · qty`) so equity marks against `mid_x2_raw` without ever
  losing a half-tick:
  `equity_x2 = realized_x2 − 2·fees − 2·funding + position·mid_x2 − open_cost_x2`
  (`realized_x2` is already stored doubled; fees/funding are x1 raw and
  are doubled here).
  Reducing fills attribute cost proportionally (`open_cost_x2 · closed /
  |position|`, truncating in `i128`, per-fill error < 2 raw notional units
  per closed unit); a position flip re-seeds the cost basis exactly.
  `realized_pnl_raw` in the report is the x2 accumulator halved
  (truncating). A missing mid (one-sided book) contributes no unrealized
  PnL — never fabricated.
* Sharpe — the **only float boundary in the crate**: per-interval returns
  are **absolute PnL diffs** `r_i = E_i − E_{i−1}` as `f64` (raw quote
  units; deliberately NOT relative `(ΔE)/E_{i−1}` — relative returns
  explode on a tiny equity base, e.g. +$0.01 on a $0.01 base reads as
  +100% and poisons the std),
  `sharpe = mean(r) / std(r) · sqrt(periods_per_year)` with
  `periods_per_year = 31_536_000_000 / return_interval_ms` (365·24·3600·1000
  ms/year), sample std (n−1). `std == 0` (constant equity, incl.
  constant-return series), `n < 2`, or a non-finite result → `0`.
  Reported as `round(sharpe · 1000)` in `sharpe_x1000`.

## Determinism contract

* Same archive(s) + strategy + `SimConfig` → identical `SimReport`
  (field-for-field `PartialEq`) and identical `SimReport::fills_digest()`
  (FNV-1a chain over all fill records) — on every run, compiler and
  platform. Pinned by `determinism_same_archive_same_fills` and
  `archive_replay_uses_real_data`.
* Simulator state is `Vec`s with fixed ordering disciplines only: resting
  orders in placement order, queue entries keyed `(materialize_at_ns,
  counter)`, statuses indexed by id. **No `HashMap`/`HashSet` anywhere in
  sim state** — nothing is iterated in hash order.
* Money math is `i128` integer arithmetic; floats exist only inside
  `sharpe_x1000` (documented above).
* Look-ahead is structural: `EventCtx` carries exactly the documented
  fields and nothing else; `lookahead_impossible` destructures all of
  them (adding a field breaks the build) and asserts
  `sim_time_ns == event.ts_local_ns` on every callback.
* **Toolchain caveat**: the local Rust toolchain lowers
  `saturating_sub` to a plain subtraction (verified with standalone
  `rustc` probes; `max`, `min`, `checked_*`, `saturating_add` all behave
  correctly). The simulator therefore clamps explicitly with
  `(a - b).max(0)` — identical saturating semantics, immune to the
  anomaly. Inputs are non-negative venue quantities, so `a - b` cannot
  overflow `i64`.

## Input honesty

* Archives: `FileHeader` validated; every chunk CRC-verified **before any
  event is decoded** — CRC mismatch, truncation, `event_count` mismatch or
  a decode failure is a hard error (`SimError::CorruptedChunk` et al.); no
  fills are ever produced from unverified bytes. Files replay in caller
  order — pass lexicographically sorted paths (recorder names sort
  temporally). One `run_archive` call = one symbol (wire contract D4).
* `Gap`/`Backpressure` wire markers carry no market data and are skipped
  (they are not converted into market events, and never silently drop the
  surrounding stream).
* Trades with `aggressor = None` deplete no queue (rule 6 above).

## Known v0 simplifications (explicit, not hidden)

1. **No taker execution path**: a non-post-only order whose price crosses
   the book **rests** (rule 3 applies — with `q_ahead` taken from the
   venue level at its price, usually 0 at a crossing price, so it fills
   on the next print there). `fee_taker` is validated but unused; every
   fill is charged `fee_maker`. Honest quoting strategies use
   `post_only = true`.
2. Level size changes with both old and new qty positive keep `q_ahead`
   unchanged (rule 9) — conservative-ignorance, documented.
3. Proportional cost attribution truncates (bounded error, deterministic).
4. Fast-mode ("no per-fill logging for RL") is **not** implemented yet —
   design §1.6 defers it.

## Tests → gate mapping (`HTF_PLAN` II.1 / design §1.5)

All gates live in `tests/simulator_gates.rs` (public API only):

| Test | Gate |
|------|------|
| `queue_position_fifo_depletion` | FIFO depletion known answer, multi-order same-price queue (rules 3–4) |
| `level_delete_grants_priority` | priority granted on level delete (rule 7) |
| `level_recreate_resets_priority` | priority reset on level re-create (rule 8) |
| `cancel_vs_fill_race` | trade lands before cancel materializes → fill; remainder removed; `cancel_after_fill` path (rules 12–13) |
| `post_only_reject_on_cross` | post-only reject both directions + resting survivors (rule 1) |
| `funding_applied_on_boundary` | boundary grid, last-seen rate, long-pays-positive, fallback rate |
| `fees_exact_rounding` | exact `i128` fractions + half-up (engine + direct) |
| `lookahead_impossible` | structural: exhaustive `EventCtx` destructure (compile gate) + `sim_time == event.ts` on every callback |
| `determinism_same_archive_same_fills` | 600-event wire archive (written via `dte-recfmt`), two runs, equal reports + digest |
| `archive_replay_uses_real_data` | `DTE_ARCHIVE_DIR` prod archives (`data/live/sym1`, `sym2`), two full runs, 0-panic, digest-equal; **skips silently** when the env var is unset |
| `synthetic_flash_crash_scenario` | `flash_crash()` preset: entry before crash, honest negative equity, no panics |
| `rate_limit_rejects` | per-second budget → `RateLimited` counter (rule 16) |
| `equity_sharpe_known_answer` | analytic equity curve → analytic Sharpe (non-zero variance), constant equity → 0 |

Plus unit tests inside the crate (`economics`, `latency`, `synthetic`
presets) and `benches/sim_replay_thousand.rs` (criterion): 1000 synthetic
events through a trivial quoting strategy — measured ~**310 ns/event**
(~3.2 M events/s) on the dev machine (release, criterion mean).

## How to run

```bash
# unit + gate tests (skips the real-archive gate when DTE_ARCHIVE_DIR is unset)
CARGO_TARGET_DIR=target-4a cargo test -p dte-backtester

# real prod archives (data/live/sym1, sym2 — ~0.5 GB, two full runs, ~1 min)
DTE_ARCHIVE_DIR="C:\\Users\\Pashtet\\Desktop\\dte-htf\\data\\live" \
  CARGO_TARGET_DIR=target-4a cargo test -p dte-backtester --test simulator_gates archive_replay_uses_real_data

# bench
CARGO_TARGET_DIR=target-4a cargo bench -p dte-backtester
```

```rust
use dte_backtester::{run_synthetic, Strategy, SimConfig, SyntheticScenario, Action, EventCtx, Side};

struct PinTheBid;
impl Strategy for PinTheBid {
    fn on_event(&mut self, ctx: &EventCtx<'_>) -> Vec<Action> {
        let dte_backtester::SimEvent::Book { .. } = ctx.event else { return Vec::new() };
        let Some(bb) = ctx.book.best_bid() else { return Vec::new() };
        vec![Action::PlaceLimit { side: Side::Bid, price_raw: bb.raw(), qty_raw: 1_000_000, post_only: true }]
    }
}

let report = run_synthetic(SyntheticScenario::flash_crash(), &mut PinTheBid, &SimConfig::default()).unwrap();
println!("fills digest {:x}, sharpe {}", report.fills_digest(), report.sharpe_x1000);
```
