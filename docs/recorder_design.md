# Recorder / wire format — дизайн-контракт PR №2

Зафиксировано 2026-12-07 (до первой строчки кода рекордера — wire format меняется
после записи 24-часовых архивов дорого). Решения D1–D6 — из ревью Этапа I;
реализация: `crates/recfmt` (формат), `crates/recorder` (запись), `crates/replay`
(валидация). Изменение любого пункта — PR с обоснованием и миграцией архивов.

## D1. Заголовки и версионирование — lineage в заголовке, не per-event

Per-event metadata (+16–24 B на событие × 10⁷ событий/день = +200 MB) — отвергнуто.
Lineage = (file, chunk_offset) → header/parser_version.

```
FileHeader (24 B, offset 0):
  magic: [u8; 4]        = b"DTEH"
  schema_version: u16   = 1        // breaking change → bump, старые архивы читает старый код
  endianness: u8        = 0        // 0 = LE, явно в файле
  flags: u8             = 0        // reserved
  created_unix_ns: i64
  venue: u8
  symbol: u16
  parser_version: u16   // версия парсера venue → recorder
  filter_version: u16   // версия фильтров data-quality
  _pad: [u8; 1]         // явный, не компиляторный

ChunkHeader (32 B перед каждым чанком):
  first_seq: u64
  last_seq: u64
  event_count: u32
  chunk_parser_version: u16   // может меняться внутри файла — lineage на уровне чанка
  reserved: u16
  payload_len: u32
  crc32: u32            // IEEE (poly 0xEDB88320) от payload чанка
```

Chunk = 65 536 событий или 512 MB (что раньше) — единица CRC и seek'а replay.
Index: боковой `.idx` — (unix_ns, seq, file_offset) каждые 1024 события.

**CRC scope — только чанк, никогда событие** (review-флаг #3): per-event CRC
= +4 B × 10⁷/день = 40 MB/день впустую; чанк = 4 B × (10⁷/65 536) ≈ 0.6 KB/день.
`ChunkHeader.verify_payload` — гейт целостности; тест покрывает multi-event
payload с флипом в последнем событии.

**Allocation split decode vs apply (гейты #12/#18):** `recfmt::decode_event`
inline-события пишут в `FixedVec` — 0 аллокаций; `BookLarge` decode =
конструкция батча (1–2 аллокации, допустимо); **apply** предпостроенного
события в книгу — 0 аллокаций (проверено в `dte-core/tests/zero_alloc.rs`).
Replay-validator обязан гейтить связку decode+apply по этим же числам.

**Encode/offset (review-флаг #7):** `encode_event(ev, out) -> Result<usize, _>`
возвращает записанные байты; recorder накапливает offset сам (сумма байтов) и
пишет `.idx` каждые 1024 события. Тест фрейминга: pack 1000 событий → decode
по накопленным offset'ам → границы точны.

## D2. Событие — фиксированный layout, LE, явный pad, без #[repr(C)] надежд

```
WireEvent prefix (44 B):
  kind: u8        // 0=Book, 1=BookLarge, 2=Trade, 3=RefPrice, 4=Funding, 5=Gap
  flags: u8       // bits 0..1 = SnapshotKind (0=None,1=Incremental,2=Replace), bit 2 = large_batch
  _pad: u16       // явный
  exchange_ms: i64
  push_ms: i64
  local_ns: i64
  seq: u64
  cross_seq: u64
```

Payload по kind (LE, упаковано, без padding'а компилятора):
- Book: `count: u16` + count × 18 B (side u8, kind u8 [0=Set,1=Add], price i64, qty i64); count ≤ 16
- BookLarge: `count: u32` + count × 18 B
- Trade: trade_id u64, price i64, qty i64, aggressor u8, _pad[3] → 28 B
- RefPrice: mark i64, index i64 → 16 B
- Funding: rate_e9 i64 → 8 B
- Gap: from_seq u64, to_seq u64 → 16 B (см. D6)

Правила: `to_le_bytes` **явно**; `assert_eq!(size_of…) ` — на структуру-вьюху не
полагаемся; юнит-тесты pin'ят байтовые длины. Fuzz parser'а ловит любой layout-баг.

## D3. `large_batch` — маркер на событии

`flags.bit2 = large_batch` + `kind = 1`. Replay-validator обязан применить через
slow path (`BookLarge`), не пытаться inline. Без маркера replay после чтения не
отличит inline от large.

## D4. Snapshot semantics — два бита, различимые на проводе

`SnapshotKind::{None, Incremental, Replace}` (уже в `dte_core::events`).
Receiver-действие одинаково (clear + apply), различие — контракт валидации:
после `Replace` локальная книга обязана равняться полному состоянию биржи
(валидатор проверяет полноту), после `Incremental` — не обязана.
Synthetic-фид генерирует **Replace** (полные 200×2 уровней через `BookLarge`)
— harness один для synthetic и real. `Incremental` на проводе не появляется
от реальных площадок; поле живёт для честности формата.

**Wire-правила consistency (все — hard error в `decode`, нарушение = порча):**
1. `kind=Book` + `flags.bit2` → `InconsistentFlags` (inline не может быть large);
2. `kind=BookLarge` без `flags.bit2` → `InconsistentFlags`;
3. non-book kinds (Trade/RefPrice/Funding/Gap) с любым ненулевым `flags` → `InconsistentFlags`;
4. `kind=Book` + `SnapshotKind::Replace` → `ReplaceOnInline` — Replace есть
   full-state payload и по построению всегда едет `BookLarge` (полная глубина
   > inline window); «книга из одного уровня» тоже кодируется BookLarge —
   неоднозначность на проводе хуже большего рекорда;
5. encode-сторона: те же правила через `debug_assert!` (release доверяет
   инвариантам конструктора, decode валидирует всегда).

**Symbol scoping (решение по Gap, review-флаг #4):** v0 = **один файл на
символ**, `symbol` живёт в `FileHeader`; `WireEvent::Gap` несёт только
`from_seq`/`to_seq`. Multi-symbol muxing в один файл — **breaking change**
(bump `schema_version` + `symbol: u16` в payload Gap) — записано здесь, чтобы
PR №3 не упирался молча.

## D5. Rotation и chunking

- Rotation: по размеру **И** по времени — 512 MB или 1 час, что раньше; configurable.
- Chunk: 65 536 событий, CRC на чанк.
- `.idx`: (unix_ns, seq, offset) каждые 1024 события — seek при replay за O(1).

## D6. Gap-маркеры — inline, не sidecar

`WireEvent::kind = 5 (Gap) { from_seq, to_seq }` **в потоке** — replay обязан
обработать, не может «не заметить». Принцип тот же, что `FeedItem::Gap`:
gap не маскируется под тишину. Sidecar-файлы — только `.idx` (seek-оптимизация,
не данные).

## Acceptance checklist PR №2 (из ревью)

| # | Компонент | Гейт | Порог |
|---|---|---|---|
| 1 | Wire format round-trip | 10⁶ событий encode→decode→encode | bit-identical |
| 2 | Corrupted CRC | bit-flip любого байта чанка → detect | 100% |
| 3 | `large_batch` round-trip | BookLarge encode→decode→encode | 0 diff |
| 4 | Snapshot kind | Incremental vs Replace различимы | 0 ambiguity |
| 5 | Recorder 24 ч synthetic | 0 gaps, 0 drops, ApplySummary агрегирован | 0 пропусков |
| 6 | Injected gap | `FeedItem::Gap` → inline `WireEvent::Gap` | 1:1 |
| 7 | Backpressure | маркер, не дроп | 0 silent drops |
| 8 | Dedup по sequence | 10⁵ дубликатов → 0 двойных apply | 0 |
| 9 | Monotonic seq | нарушение → error | 100% |
| 10 | Cross-book | `check_well_formed` ловит инъекцию | 100% |
| 11 | ApplySummary в отчёте | overflow/invalid/noop/truncated | все поля |
| 12 | `BookLarge` apply | zero-alloc на pre-built | 0 alloc |
| 13 | Cross-compiler determinism на архиве | 1.85/1.88 → identical **full snapshot** | bit-identical |
| 14 | Fuzz parser | 24 ч, corpus из реальных Bybit сообщений | 0 crash |
| 15 | Lineage | тик → (file, chunk_offset) → parser_version | 100% |
| 16 | Rotation | 2 GB synthetic → чанки 512 MB, `.idx` валиден | 0 потерянных |
| 17 | Latency record | бюджет из budgets.md (mean-гейт) | ≤ X |
| 18 | Zero-alloc replay apply | 0 alloc (кроме BookLarge construction) | 0 |

Замечания-ограничители: на PR гоняется сокращённый набор (1–4, 6, 8, 9, 12, 18);
полные 24-часовые (5, 14) — nightly/staging. Latency-метрики на synthetic
трассах недоступны (`ts_local=0`, см. invariants.md D4) — гейт №17 только на
реальных архивах или с замером собственного encode/decode времени.
