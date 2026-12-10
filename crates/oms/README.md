# dte-oms — Order Management System (Этап III.2)

The authoritative **local record** of every order we sent: what we believe
the venue holds on our behalf, and what has been filled. The OMS is a
*ledger*, not an execution engine — it never touches the network. Adapters
feed venue events in (`on_ack` / `on_partial_fill` / `on_fill` /
`on_cancel` / `on_reject`), strategies and risk read state out
(`get` / `find_by_clordid` / `open_orders` / `total_open` / `stats`).

Design rules (mirroring `dte-core`):

* integer math only — `price_raw` / `qty_raw` are fixed-point `i64`
  (scales in `dte-core::fixed`: price 1e-4, qty 1e-6); fill accumulation is
  checked and an overfill is rejected **before** mutation (state stays
  intact on error — same discipline as the book);
* deterministic containers — `BTreeMap`/`BTreeSet` only, all iteration in
  ascending `order_id` / `clOrdId`; no `HashMap`, no floats, no `unsafe`
  (`#![deny(unsafe_code)]`);
* errors are the contract for races — see [Error taxonomy](#error-taxonomy).

## Order lifecycle

```text
                 place                on_ack              on_partial_fill / on_fill
   strategy ─────────────▶ PendingNew ─────────▶ New ─────────────────────────▶ PartialFill ──▶ Filled
                               │                 │   (accumulate filled_qty;        (0 < filled < qty)   (filled == qty)
                               │                 │    filled == qty ⇒ Filled)
                               │ on_cancel       │ on_cancel      ▲
                               │ (beat the ack)  │ (request)      │ on_partial_fill/on_fill
                               ▼                 ▼                │ (fill WINS the race:
                          Cancelled        PendingCancel ────────┘  cancel sent → fill → cancel ack
                               ▲                 │                on_cancel → AlreadyFilled, counted)
                               │  on_cancel      │ on_cancel
                               │  (ack)          │
                               └─────────────────┴────▶ Cancelled
   (any active state) ── on_reject ──▶ Rejected      (pre-trade and post-trade, HTF_PLAN III.2)
```

Positions are never rewritten by the ledger: **position = sum of fills**,
and a cancel that loses against a fill returns
`OmsError::AlreadyFilled`, is *counted*, and leaves the position untouched
(`cancel_after_fill_counts_not_errors`, `cancel_fill_race_glues_correctly`,
`order_ledger_proptest`).

## Status transition table

Only these transitions exist; everything else is `OmsError::InvalidTransition`
(counted in `LedgerStats::invalid_transitions`).

| from \ event | `on_ack` | `on_partial_fill(q)` / `on_fill` | `on_cancel` | `on_reject(reason)` |
|---|---|---|---|---|
| `PendingNew` | `New` | invalid (anomaly) | `Cancelled` (cancel beat the ack) | `Rejected` |
| `New` | invalid | → `PartialFill`, or `Filled` when `filled == qty`; `on_fill` invalid (no `New → Filled` shortcut) | `PendingCancel` (request) | `Rejected` |
| `PartialFill` | invalid | → `PartialFill` / `Filled`; `on_fill` → `Filled` (remainder) | `PendingCancel` (request) | `Rejected` (post-trade reject) |
| `PendingCancel` | invalid | → `PartialFill` / `Filled` (**fill wins the race**) | `Cancelled` (ack) | `Rejected` |
| `Filled` | invalid | `AlreadyFilled` (duplicate terminal fill, counted) | `AlreadyFilled` (counted, not fatal) | invalid |
| `Cancelled` | invalid | invalid | invalid | invalid |
| `Rejected` | invalid | invalid | invalid | invalid |

Invariants enforced by `OrderLedger::check_invariants()` (called after
every event by the property gate):

* `0 ≤ filled_qty_raw ≤ qty_raw` always;
* `PendingNew`/`New` ⇒ `filled == 0` (no fill without the `PartialFill`
  transition — there is no `New → Filled` shortcut);
* `PartialFill` ⇒ `0 < filled < qty`; `Filled` ⇔ `filled == qty`;
* `PendingCancel`/`Cancelled` ⇒ `filled < qty` (a full fill closes the
  order as `Filled`, so a cancel can never land on one);
* `order_id`s are monotone from 1; the `clOrdId → order_id` index is
  bijective with the order set.

Per-status guards on input: `on_partial_fill(q ≤ 0)` is
`OmsError::InvalidOrder`; `q > remaining` is `OmsError::Overfill` with
nothing mutated.

## Idempotency contract

The `clOrdId` is the idempotency key end to end. Two complementary layers:

1. **Pre-send** — `IdempotencyGuard::check_and_insert(clOrdId) -> bool`
   (`true` = first use, `false` = duplicate). The send-timeout path is
   «таймаут отправки → безопасный повтор с тем же clOrdId»: on retry the
   guard answers `false`, the sender must reuse the original order instead
   of placing a second one. A duplicate order is the #1 cause of
   unintended position.
2. **On ingest** — `OrderLedger::place` rejects any second order with the
   same `clOrdId` (`OmsError::DuplicateClOrdId`, counted in
   `LedgerStats::duplicate_clordid`), even if a send bypassed the guard.
   No two orders — open or terminal — ever share a `clOrdId`; the
   property gate holds this under random sequences («нет двух активных
   с одним clOrdId»).

`LedgerStats::accepted_or_duplicate_places()` ties the knot: accepted
places + counted duplicates = every place attempt that was not a shape
error.

## Reconciliation protocol

`reconcile(&OrderLedger, &[(order_id, venue_status)]) -> Reconciliation`
diffs the local ledger against a venue **open-order snapshot**. The venue
status word is normalized (case, `_`/`-` separators) and mapped through
`venue_status_of` (Bybit "Cancelled"/"PartiallyFilled", OKX
"canceled"/"partially_filled", `New`/`Open`/`Live`, `Created`, …;
unknown words are themselves divergence). Mismatches are reported in
ascending `order_id` order with a classification:

| `MismatchKind` | Meaning | Action |
|---|---|---|
| `MissingVenue` | locally open, absent from the venue snapshot | resync the single order; do not assume it is gone («cancel-all ≠ 0, пока не подтверждено» — `total_open()` counts `PendingCancel` until `Cancelled` is confirmed) |
| `MissingLocal` | venue works an order we do not know | alert; cancel or adopt per ops policy |
| `StatusDivergence` | both know the id, statuses disagree (venue terminal vs our open, our terminal still venue-open, unknown vocabulary, different open states) | resync the single order |

Consistency rules that do *not* produce a mismatch: `PendingCancel`
locally matches **any** venue open state (cancel in flight), and terminal
local orders absent from the venue open snapshot are expected.

## Error taxonomy

| `OmsError` | Meaning | Counted? |
|---|---|---|
| `DuplicateClOrdId` | idempotency-key collision on place | `duplicate_clordid` |
| `UnknownOrder` | event for an untracked `order_id` | — (caller bug) |
| `InvalidTransition { from, op }` | event off the linear table | `invalid_transitions` |
| `AlreadyFilled` | cancel / duplicate terminal fill lost against a fill — **not an error in practice** | `already_filled` |
| `Overfill { filled, requested, remaining }` | fill would exceed `qty`; nothing mutated | — (data anomaly) |
| `InvalidOrder(&'static str)` | structurally invalid place/fill input; nothing mutated | — (caller bug) |

## Determinism & performance notes

* `BTreeMap` everywhere; `open_orders()`, `iter()`, and reconciliation
  output are ascending `order_id` — same event sequence, same ledger
  state, same reports, on every run/toolchain.
* No hot-path constraints are claimed here: the OMS sits on the order
  path and may allocate (Strings, Vecs). Benchmarks
  (`benches/order_ledger.rs`, criterion) exist to keep the per-event cost
  bounded, not to prove zero-alloc.

## Running

```sh
cargo test -p dte-oms                    # full suite (default 256 proptest cases)
DTE_PROPTEST_CASES=100000 cargo test -p dte-oms --test oms_gates   # 10⁵ gate (nightly)
cargo clippy -p dte-oms --all-targets -- -D warnings
cargo bench -p dte-oms
```

## Test mapping

| Test | Where | Covers |
|---|---|---|
| `place_and_ack_lifecycle` | `src/book_ledger.rs` | 1. place → `PendingNew`, ack → `New`; monotone ids |
| `partial_fill_accumulates` | `src/book_ledger.rs` | 2. two partials → `PartialFill`, `filled_qty` correct |
| `full_fill_transitions_to_filled` | `src/book_ledger.rs` | 3. accumulate to `qty` → `Filled`; `on_fill` completes remainder; no `New → Filled` shortcut |
| `cancel_after_partial` | `src/book_ledger.rs` | 4. `New → PendingCancel → Cancelled`, `filled_qty` preserved, cancel-all gate counts `PendingCancel` |
| `cancel_after_fill_counts_not_errors` | `src/book_ledger.rs` | 5. cancel on `Filled` → `AlreadyFilled`, counted, position intact |
| `duplicate_clordid_rejected` | `src/book_ledger.rs` | 6. same `clOrdId` → `DuplicateClOrdId`, no phantom order |
| `idempotency_guard_detects_duplicates` | `src/idempotency.rs` | 7. guard: same `clOrdId` → `false`; + `guard_and_ledger_layers_compose` |
| `invalid_transition_rejected` | `src/book_ledger.rs` | 8. `Cancelled → New` (ack) → `InvalidTransition`, counted |
| `reconcile_detects_mismatches` | `src/reconcile.rs` | 9. local 2 open vs venue 1 → `MissingVenue` listed; `MissingLocal`; `StatusDivergence` |
| `reconcile_clean_when_matching` | `src/reconcile.rs` | 10. matching (incl. `PendingCancel` in flight) → 0 mismatches; Bybit/OKX vocab |
| `order_ledger_proptest` | `tests/oms_gates.rs` | 11. random sequences: no panic, invariants hold, position = sum of fills, no duplicate open `clOrdId`, lost cancels never move the position |
| `stress_thousand_orders` | `tests/oms_gates.rs` | 12. 1000 orders placed/acked/filled/cancelled — counters knot, terminal partition exact, idempotency survives |
| extra | `src/error.rs`, `src/order.rs`, `src/book_ledger.rs`, `src/idempotency.rs`, `src/reconcile.rs` | error display distinctness; status vocabulary; overfill/shape validation; cancel-fill race glue; post-trade rejects; invariant-checker self-test; regression seeds in `tests/oms_gates.proptest-regressions` |

Total: 19 unit tests + 2 integration gate tests + 1 doctest.
