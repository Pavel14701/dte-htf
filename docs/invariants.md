# Инварианты ядра — контракт (Этап I)

Зафиксировано 2026-12-07. Каждое свойство — это proptest-контракт в
`crates/core/tests/invariants.rs` + юнит-тесты в `crates/core/src`. Нарушение
любого = блок мержа. Изменение списка — только PR с обоснованием (ADR-правило III.6.1).

## Книжные (structural — держатся на ЛЮБОМ потоке операций, включая враждебный)

| # | Инвариант | Где проверяется |
|---|---|---|
| S1 | Уровни отсортированы best-first, без дублей, qty > 0 | `BookSide::check_invariants` + свойство `structure_survives_arbitrary_sequences` |
| S2 | `total_qty` (инкрементальный) всегда равен пересчитанной сумме | `total_qty_matches_recompute` (10⁵ кейсов) |
| S3 | Длина окна ≤ `MAX_LEVELS` (200) на сторону; слайд окна помечает `truncated` | свойства + юнит `truncation_and_window_slide` |
| S4 | Переполнение `total_qty`/`qty` → `Err(BookError::Overflow)`, состояние НЕ мутируется | юнит `total_qty_overflow_surfaces_as_error_and_keeps_state` + huge-qty ветка в proptest (~i64::MAX/2) |
| S5 | Invalid input (price ≤ 0, qty < 0) → `Err(InvalidInput)`, состояние НЕ мутируется | юнит `invalid_inputs` |
| S6 | Одинаковая последовательность ops → одинаковый `state_hash` (детерминизм) | `determinism_same_ops_same_hash` |

## Семантические (well-formed venue stream: bid < mid ≤ ask)

| # | Инвариант | Где проверяется |
|---|---|---|
| W1 | Well-formed поток никогда не даёт кросс-книгу (`is_crossed() == false`) | `wellformed_stream_never_crosses` |
| W2 | Кросс-состояние от «плохого» потока — НЕ структурная порча: детектится `is_crossed()`, структурные инварианты держатся | разделение `check_structural` vs `check_well_formed` — replay-validator (PR №2) использует их раздельно |

## Детерминизм и хэш-контракт

| # | Инвариант | Где проверяется |
|---|---|---|
| D1 | `state_hash` покрывает **все** поля книги: is_bid, len, prices, qtys, total, truncated | **авторитетный** юнит `book::tests::state_hash_covers_all_fields` — прямые мутации приватных полей (публичный API не может поймать новое забытое поле). Уже поймал реальный пробел: `is_bid` не входил в хэш → коллизия сторон → включён. **Процедура**: новое поле `BookSide` → строка в `state_hash` + строка-мутация в тесте + doc-контракт на struct (book.rs) — всё в одном PR; тест ловит только перечисленные поля, поэтому контракт задублирован в трёх местах |
| D2 | Replay двух прогонов одной последовательности — бит-в-бит (чекпоинт-хэши каждые 1k событий) | `replay_bit_for_bit_between_runs` (200k synthetic events; 3-дневные архивы — PR №2). Baseline: `CHECKPOINT_CHAIN: 7f0d17cc1bd09ac5` + `DETERMINISM_HASH: 7c2d4645c907e5c2` (smoke). **Цепочка — гейт, финальный хэш — смок**: финал слеп к дивергенции, когда архив кончается Replace (D4 — последний event стирает историю) |
| D3 | Хэш-файл (`DTE_HASH_OUT` / `target/determinism.hash`) содержит chain + count + финальный smoke; CI **diff'ит целые файлы** между toolchain'ами (не stdout, не sort -u) | `emit_cross_toolchain_hash` + `.github/workflows/ci.yml` determinism-compare |
| D2a | Дивергенция разных seed'ов: ≥ 50% non-snapshot чекпоинтов различны (детерминированно), snapshot-aligned — равны (замечание: финальный хэш seed-независим by design) | `different_seed_different_midstream_state` |
| D4 | Latency-метрики на synthetic трассах недоступны (`ts_local = 0` by design) — PR №2 валидатор обязан гейтить latency-отчёты на synthetic | doc в `replay_determinism.rs` + `crates/venue/src/synthetic.rs` |

## Zero-alloc и память

| # | Инвариант | Где проверяется |
|---|---|---|
| Z1 | `apply_delta`/`set_level`/`add_delta`/`state_hash` — 0 heap-операций на прогретой книге (per-thread measuring) | `tests/zero_alloc.rs` |
| Z2 | Конструкция inline-события (`BookDelta` ≤ 16 updates) — 0 аллокаций | `tests/zero_alloc.rs::event_construction_allocates_zero` |
| Z3 | `size_of::<FeedEvent>()` ≤ 640 B — compile-time assert в `events.rs`; снапшоты/бурсты — только через `FeedEvent::BookLarge(Box<BookBatch>)` | const-assert в `events.rs` + юнит `inline_size_ceiling_and_large_path` |
| Z4 | `BookLarge`: construction = **ровно 2** аллокации (slice + box, медленный путь, считается явно); **apply** предпостроенного батча = 0 аллокаций | `tests/zero_alloc.rs::booklarge_construction_allocates_exactly_twice` + `apply_booklarge_is_zero_alloc` |
| Z5 | `size_of::<FeedItem>()` ≤ 700 B — compile-time assert в `feed.rs` | const-assert в `crates/venue/src/feed.rs` |

## API-контракты

| # | Инвариант | Где |
|---|---|---|
| A1 | `FeedItem` выражает ВСЁ control-plane (Gap/Disconnected/Reconnected/Throttled); `poll() == None` строго означает «очередь пуста» — gap не может маскироваться под тишину | `crates/venue/src/feed.rs` |
| A1a | `Gap` несёт `symbol: SymbolId` — единственный строго per-symbol control-event; connection-level события остаются symbol-free (контекст poller'а знает соединение) | doc в `feed.rs` |
| A2 | `SyncState` — эффективное состояние: при залоченном аларме `record_offset` возвращает `Degraded` даже на чистом сэмпле (до `ack_alarm`) | юнит `effective_state_degrades_until_ack` |
| A3 | Вся арифметика timesync — saturating; мусорный сэмпл (±i64::MAX/MIN) клампится, не паникует и не заворачивается | юнит `garbage_samples_saturate_not_panic` |
| A4 | `SourceId` вне `0..MAX_SYNC_SOURCES` — **panic в обоих профилях** (`assert!`, не `debug_assert!`): невалидный id — баг программиста, не данные; тихий modulo-fold сделал бы два источника одним | юнит `out_of_range_source_id_panics_in_both_profiles` (гоняется и в release) |
| A5 | Ядро — safe Rust: `#![deny(unsafe_code)]`, единственное исключение — counting allocator (scoped `#[allow]`) | `crates/core/src/lib.rs` |
| A6 | Генераторы тестовых данных не глотают ошибки (`expect`, не `unwrap_or_default`) — silent coercion в детерминизм-харнессе запрещён | `crates/venue/src/synthetic.rs` |
| A7 | Бюджетные гейты latency — только в release/bench-профиле; correctness — в обоих; запас бюджета ≥ ×2 (гейт с ×1.15 флакает на shared-раннерах и его перестают читать) | `docs/budgets.md` §2 |
