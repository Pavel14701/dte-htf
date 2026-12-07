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
- Gap: from_seq u64, to_seq u64 → 16 B (см. D6). Семантика обоих маркеров (Gap и Backpressure) едина: `[from_seq, to_seq]` — покрытый (пропущенный) диапазон **включительно**, следующее событие потока = `to_seq + 1` (унифицировано 2026-12-08 на интеграции 2a/2b — прежняя формулировка «first seen after» давала off-by-one в трекере)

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

## R-решения recorder'а (зафиксированы 2026-12-08, до кода)

| # | Вопрос | Решение | Обоснование |
|---|---|---|---|
| R1 | Dedup: on-write или on-read | **on-read** (replay-validator) | Recorder не теряет данные при рестарте; дубликаты пишутся как есть, валидатор детектит и агрегирует в data-quality. On-write = ring last-N seq = сложность рестарта и риск тихого дропа |
| R2 | Backpressure-маркер | **отдельный `WireKind::Backpressure` (kind=6)**, payload 24 B: `dropped_count u64, from_seq u64, to_seq u64` | Gap = «биржа пропустила», Backpressure = «мы пропустили» — разная диагностика, никогда не мержить. Реализован в recfmt; stream не содержит молчаливых дыр нашего производства |
| R3 | Ротация: mid-event или wait | **wait** — завершить событие, потом ротировать | Mid-event = частичное событие в двух файлах = сломанный replay. Ротация всегда на границе события/чанка |
| R4 | Триггеры ротации | **оба**: 512 MB или 1 час, что раньше; configurable (для тестов — маленькие пороги, см. R8) | Зафиксировано в D5 |
| R5 | Chunk: по count или size | **по count (65 536)**; последний chunk файла может быть меньше — `ChunkHeader.event_count` обязан быть **точным** (валидатор сверяет с фактическим числом декодированных событий) | «или 512 MB» из D5 относится к ротации файла, не к чанку |
| R6 | Crash recovery: partial chunk | На старте recorder читает хвост последнего файла: если CRC последнего чанка не сходится или `event_count` не совпадает с фактическим — **truncate файла до последней валидной границы чанка**, начать новый чанк/файл | Иначе replay упадёт на битом хвосте после каждого крэша. Partial chunk = данные после последнего валидного чанка считаются незаписанными (zero-loss для валидных, битый хвост отброшен явно с логом) |
| R7 | Chain через границы файлов | Replay-validator читает файлы в лексико-временном порядке и чейн**ит через** границы: чекпоинты — свойство логического потока, не файла. Gap/Backpressure-маркеры на стыках тоже участвуют | 3-day архив = ~5–7 файлов; chain-determinism тест в 2b обязан использовать multi-file вход (см. гейт 13) |
| R8 | Тесты ротации без 24 ч ожидания | **Forced rotation**: конфиг с `max_file_size`/`max_file_time` порядка байт/секунд в интеграционных тестах; 24-часовой прогон — nightly/staging | ~4.32M событий × 44 B ≈ 190 MB/сутки < 512 MB — естественной ротации в тесте не будет никогда |

## `.idx` — байтовый layout (в recfmt, не в recorder)

```
IdxHeader (16 B):
  magic: [u8; 4]   = b"DTEI"
  schema_version: u16 = 1     // независимая от data-схемы: индекс — кэш, регенерируется
  reserved: u16    = 0
  entry_count: u32
  _pad: [u8; 4]    // явный

IdxEntry (24 B, по одному на каждые IDX_EVERY = 1024 события):
  file_offset: u64  // байт-офсет в data-файле, FileHeader (24 B) включён
  first_seq: u64    // seq первого события по этому offset
  exchange_ms: i64  // ts_exchange первого события — time-based seek
```

Формат реализован в `crates/recfmt/src/idx.rs` (encode/decode + round-trip +
bad-magic/schema тесты). Recorder только пишет; байтовый контракт тестируется один раз здесь.

## Split PR №2 → 2a / 2b (+ перенос гейта 13 в PR №3)

| Под-PR | Scope | Гейты чеклиста | Примечание |
|---|---|---|---|
| **2a** (recorder) | rotation, chunking, dedup-на-read, Backpressure-маркер, `.idx`, lineage, crash recovery (R1–R8) | 5, 7, 8, 15, 16 | Recorder готов, replay ещё нет; forced-rotation тесты |
| **2b** (replay + fuzz) | monotonic seq, cross-book (`check_well_formed`), `ApplySummary`-отчёт, BookLarge apply zero-alloc (decode/apply split), fuzz parser, **chain-determinism на synthetic 24 h + 3-day multi-file (R7)** | 9, 10, 11, 12, 14, 17, 18 + **13 (synthetic)** | 2a и 2b параллелятся: recorder пишет синтетику, replay читает |
| **PR №3** | Real Bybit adapter → реальные архивы | **13b (real archive chain)** | 13 закрывается на synthetic с пометкой «synthetic, real pending» — честная прогрессия, 2b не блокируется отсутствием архивов |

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
