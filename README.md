# DTE-HFT

Deterministic HFT market-making research & runtime. Master blueprint: `HTF_PLAN.md`.
Экономика и правила площадки: `docs/venue.md`, `docs/budgets.md`, `docs/fee_tiers.md`, `docs/benchmark.md`, `docs/acceptance.md`.

## Workspace

| Crate | Назначение | Статус |
|---|---|---|
| `crates/core` | Fixed-point (`Price`/`Qty`/`Tick` i64), плоский L2 OrderBook, event model, counting allocator | PR №1 ✅ |
| `crates/venue` | `VenueFeed` trait + `FeedItem` (control-plane), SyntheticFeed (Replace-снапшоты), TimeSyncManager | PR №1 ✅ |
| `crates/recfmt` | Wire format (`docs/recorder_design.md`): FileHeader 24B, ChunkHeader 32B + CRC32, событие 44B+payload, LE, явный pad, Gap inline | PR №2 (в работе) |
| `crates/recorder` | Zero-loss recorder (ротация 512MB/1ч на границе события, чанки 65 536, `.idx`, crash recovery = truncate хвоста, Backpressure-маркеры) | PR 2a ✅ |
| `crates/replay` | Replay-validator (monotonic seq, cross-book, dedup on-read, ApplySummary, chain-determinism multi-file, fuzz) | PR 2b ✅ |
| `crates/bybit` | Bybit v5 adapter (WS L50 + REST fallback, state machine, u/seq mapping, backpressure-with-liveness, real corpus) | PR 3a ✅ |

## Команды

```sh
cargo test                                   # всё + proptest 256 кейсов
DTE_PROPTEST_CASES=100000 cargo test -p dte-core --test invariants   # гейт 10⁵
cargo bench -p dte-core                      # criterion: apply_delta vs 50 µs budget
cargo test -p dte-core --test replay_determinism -- --nocapture | grep DETERMINISM_HASH
```

## Инварианты (нарушение = блок мержа)

1. **Zero-alloc hot path** — `tests/zero_alloc.rs` (counting allocator, 0 аллокаций).
2. **Replay determinism** — `tests/replay_determinism.rs`, бит-в-бит; хэш печатаeтся в CI
   и сравнивается между двумя pinned toolchains (`.github/workflows/ci.yml`).
3. **Book invariants** — sorted/no-zero-qty/no-cross/total-qty, proptest.
4. **No floats / no HashMap / no dyn** на hot path — ревью + `cargo clippy -D warnings`.
5. **Toolchain pinned** — `rust-toolchain.toml` (1.88.0); изменение = PR с повторным
   прогоном determinism-гейта.

## Бюджеты (docs/budgets.md) — что уже гейтится кодом

| Бюджет | Где проверяется |
|---|---|
| apply_delta: hit ≤ 20 нс/op, worst ≤ 50 нс/op, L50-батч ≤ 10 мкс | `cargo bench` (criterion, `book_bench.rs`) — замерено 11.5/43 нс |
| аллокации hot path = 0 | `tests/zero_alloc.rs` |
| RSS < 1 GB | будущий live-runner (Этап III) |
