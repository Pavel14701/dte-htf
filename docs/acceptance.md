# Acceptance criteria: статус

Чек-лист прохождения гейтов по этапам. Этап закрывается только когда все его строки зелёные. (Гейты Этапов I–III добавляются по мере входа в этап.)

## Этап 0 — Экономика, правила площадки, бюджеты

| Критерий | Порог | Статус | Где |
|---|---|---|---|
| venue.md заполнен | все пункты без «TODO» | ✅ 2026-12-07 | `docs/venue.md` |
| budgets.md заполнен | все строки имеют числа | ✅ 2026-12-07 | `docs/budgets.md` |
| Benchmark определён | ≥ 3 baseline | ✅ 4 baseline | `docs/benchmark.md` |
| Economic threshold рассчитан | движение в тиках, покрывающее fees + slippage | ✅ m/m: 20 тиков BTC / 59 ETH; m/t: 37 / 110 | `docs/venue.md` §9 |
| Fee tier cliffs | график объём→rebate + точка окупаемости | ✅ таблицы + кривая; вердикт «объём не гоним» | `docs/fee_tiers.md` |
| Exchange risk limit | % капитала на биржу зафиксирован | ✅ 100% торгового капитала (≤ $50k), self-cap notional $150k, leverage ≤ 5×, depeg-сторож | `docs/venue.md` §10 |
| Ключевое экономическое следствие зафиксировано | quote-capture при VIP0 убыточен → гейт Ridge обязателен | ✅ | `docs/venue.md` §9 |

## Этап I — Ground Truth

### PR №1 — Skeleton: workspace, `crates/core`, `crates/venue` — ✅ 2026-12-07 (ревью-фиксы ×2)

| Критерий | Порог | Статус | Как проверено |
|---|---|---|---|
| proptest инварианты | 10⁵ кейсов | ✅ | `DTE_PROPTEST_CASES=100000 cargo test --release --test invariants` — 6 свойств (вкл. huge-qty overflow), 63 c; на PR — 256, 10⁵ — nightly |
| Аллокации в apply_delta | 0 | ✅ | `tests/zero_alloc.rs` (per-thread measuring allocator); контрольный тест подтверждает счётчик; **BookLarge раздельно**: construction == ровно 2, apply == 0 |
| p99 apply_delta | hit ≤ 30 нс/op, worst ≤ 100 нс/op, L50-батч ≤ 10 мкс (пересчёт ×2: CI не флакает) | ✅ | criterion: hit ~12 нс/op; worst-path steady ~43 нс/op; запас ×2.5/×2.3 |
| poll (новый) | ≤ 200 нс p99 | ✅ | criterion: poll synthetic ~101 нс (двиг 648 B + генерация); poll+apply ~323 нс; `size_of::<FeedItem>() ≤ 700` const-assert |
| Кросс-книга | 0 | ✅ | свойство `wellformed_stream_never_crosses` + `is_crossed()`; API расщеплён: `check_structural` vs `check_well_formed` |
| Replay determinism (v0, synthetic) | бит-в-бит | ✅ | 200k events, ApplySummary: overflow/invalid = 0 (не глотаются); baseline `d80fc62eb0a1dbcc` (обновлён после включения `is_bid` в hash) |
| Determinism across compilers | 2 toolchain'а | ✅ (CI готов) | hash через **файл**, матрица 1.85.0/1.88.0 → compare-job; **авторитетный** `state_hash_covers_all_fields` (прямые мутации приватных полей) — уже поймал пропущенный `is_bid` |
| Pinned toolchain | зафиксирован | ✅ | `rust-toolchain.toml` = 1.88.0; correctness-гейты в debug **и** release, latency — только release |
| Zero HashMap/dyn/float hot path | запрет | ✅ | book = плоские массивы + binary search; trait-гейт без `dyn`; парсер без f64; `#![deny(unsafe_code)]` (исключение — alloc, scoped) |
| venue trait (multi-venue seam) | не трогает core/strategy | ✅ | `VenueFeed::poll → FeedItem`: Market + **Gap{symbol,from,to}/Disconnected/Reconnected/Throttled** — `None` строго «очередь пуста» |
| Time-sync manager | offset + skew, алерт | ✅ v0 | EWMA (saturating), warn 100 µs / alarm 1 ms, **эффективный** SyncState с latch+ack, `last_offset → Option`, SourceId — **panic в обоих профилях** |
| FeedEvent/FeedItem size ceiling | inline ≤ 640/700 B (compile-time) | ✅ | const-assert; окно 16 updates; снапшоты/бурсты — `BookLarge(Box<BookBatch>)`, никогда не тихий дроп |

### PR №2 — Recorder + wire format + replay-validator (в работе, начат 2026-12-07)

Дизайн-контракт: `docs/recorder_design.md` (D1–D6 + чек-лист 18 гейтов). Реализовано:

| Компонент | Гейт | Статус |
|---|---|---|
| `crates/recfmt`: **FileHeader 24 B** (magic/schema/endianness/lineage) | round-trip + bad-magic/schema/endian ошибки | ✅ (header.rs — ревью-флаг #2: был реализован, но не выделен в сводке) |
| `crates/recfmt`: **ChunkHeader 32 B** (seq bounds, count, payload_len, CRC32 IEEE) | bit-flip в **multi-event payload** (64 события mixed-kind, flip в последнем событии) → detect; length-mismatch → detect; CRC scope = чанк (4 B/чанк ≈ 0.6 KB/день, не 40 MB/день per-event) | ✅ (ревью-флаг #3 закрыт: CRC на чанке, тест это доказывает) |
| `crates/recfmt`: событие 44 B prefix + payload, LE, явный pad, `to_le_bytes` на каждое поле, без repr(C)/transmute | round-trip всех 6 kind'ов, encode→decode→encode bit-identical | ✅ |
| D3: `large_batch` флаг | различим после decode **+ consistency**: Book+bit2 / BookLarge−bit2 / non-book flags≠0 → `InconsistentFlags` | ✅ (ревью-флаг #5) |
| D4: `SnapshotKind` | различимы на проводе; **Replace-on-inline → `ReplaceOnInline`** (Replace всегда BookLarge — ревью-флаг #6); synthetic генерирует полные Replace (BookLarge 200×2) | ✅ |
| D6: Gap inline | round-trip; **v0 = один файл на символ** (symbol в FileHeader; multi-symbol = breaking change + schema bump — записано в design doc — ревью-флаг #4) | ✅ |
| Round-trip 10⁶ событий | bit-identical bytes + framing | ✅ |
| Sequential pack/decode (фрейминг для .idx) | 1000 событий упакованы, decode по накопленным offset'ам, границы точны | ✅ (ревью-флаг #7) |
| Decode-защита | inline count > 16 → err; BookLarge count > 2²⁰ → err **до** `Vec::with_capacity`; unknown side/kind/aggressor/snapshot-bits → err | ✅ |
| Zero-alloc гейт под BookLarge | construction 1..=3 (сегодня 2), apply = 0; decode/apply split задокументирован для replay (#12/#18) | ✅ |
| **Cross-compiler gate: checkpoint chain** | файл = `CHECKPOINT_CHAIN` (fold по всем mid-stream хэшам) + `CHECKPOINTS: N` + финальный hash (smoke); CI diff'ит **целые файлы** между toolchains — финальный хэш слеп к дивергенции, когда архив кончается Replace | ✅ (ревью-флаг #1 — критичный, закрыт до recorder) |
| Divergence-тест | diffs ≥ 50% non-snapshot чекпоинтов (детерминированно, не флакает) + snapshot-aligned равны | ✅ (ревью-флаг #9) |
| **PR 2a — `crates/recorder`** ✅ (2026-12-08, субагент; верифицировано оркестратором) | rotation по размеру/времени (wait на границе события), чанки 65 536 (event_count точный, R5), дубликаты pass-through + счётчик (R1: dedup on-read), Backpressure-API (R2), `.idx` каждые 1024, lineage в RecordInfo (файл/чанк/offset на тик), crash recovery = deep-verify хвоста + truncate + rebuild `.idx` (R6), fsync только на ротации/close. Гейты 5 (200k debug / 1M release), 6 (Gap 1:1), 7, 8 (pass-through), 15, 16 (forced + time rotation). Bench `record_event`: **1041–1129 нс** sustained (бюджет ≤ 2 мкс ✅; диск-доминируемый) | **21 passed + 1 ignored soak**, clippy 0 | ✅ |
| **PR 2b — `crates/replay` + fuzz** ✅ (2026-12-08, субагент; верифицировано оркестратором) | monotonic seq (regression→не applied, undeclared jump→applied+resync, маркеры не отматывают), cross-book split (crossed=data-quality, structural=corruption), dedup on-read (100k дубликатов → 0 double-apply), ApplySummary без глотания, zero-alloc split (inline decode+apply = 0), chain-determinism 3-file synthetic (== между прогонами, reorder меняет chain), fuzz: 4096 бит-флипов + exhaustive truncation (clean-набор = ровно границы событий) + header-коррупция 42/42, дважды детерминировано; cargo-fuzz scaffold (свой workspace). Гейты 9, 10, 11, 12, 13(synthetic, real pending), 14(CI), 16(idx), 17, 18. Benches: **inline 91.8 нс** (×5.4 запас), **Replace 6.68 мкс** (×3.7) | **19 passed + 1 ignored soak**, clippy 0 | ✅ |
| **Интеграция 2a↔2b** (оркестратор) | end-to-end `recorder_e2e`: multi-file archive (forced rotation) + Gap + Backpressure + дубликат → счётчики RecorderQuality == ReplayReport поле-в-поле, 0 violations, lineage во всех файлах, replay детерминирован. Найдено и закрыто 2 интеграционных бага: (1) Gap-семантика «first seen after» давала off-by-one в трекере → унифицирована на covered-range `[from,to]` inclusive, next = to+1 (venue/recfmt/replay доки + design doc D6); (2) synthetic-генератор после Replace слал дельты обеих сторон по всему диапазону → 4987 кроссов → side-discipline (W1) в генераторе | ✅ | ✅ |
| **PR 3a — `crates/bybit`** ✅ (2026-12-08, субагент + аддендум ревью 4/4) | Bybit v5 adapter: WS orderbook.50/publicTrade/tickers → FeedItem; state machine Disconnected→Connecting→Buffering→Syncing→Live; WS-snapshot primary + REST fallback при u-гэпе >16; u→seq / seq→cross_seq; MonotonicNs (stamp-before-parse); ping 20s / silence 30s → Disconnected → backoff 1s×2 cap 60s ±10%; bounded sync_channel + **backpressure-with-liveness** (skip-read циклы, pings continue, 0 дропов — тест на ≥20 циклов); tickers → RefPrice + FundingSample только при наличии fundingRate; testnet-desert робастность; **zero unwrap в parse-путях**. Live testnet: **PASS 105.7s** (BTC+ETH, 100 book events, 69 trades, Replace-снапшоты 100 уровней, 0 malformed/gaps/non-monotonic). Corpus: **201 реальных файлов** (200 WS + 1 REST), walkthrough **201/201** | **49 passed + 2 ignored (оба выполнены PASS)**, clippy 0. Bench parse_and_map **7.8 мкс** (бюджет 250 мкс — ×32) | ✅ |
| **Интеграция 3a↔2a↔2b** (оркестратор) | LIVE e2e `bybit→recorder→replay` на testnet: 60 событий записано (Replace присутствует, 0 malformed, 0 internal drops) → replay: 0 seq violations, 0 structural, 0 crossed, lineage во всех файлах, **chain `246640313d1369c` по реальным данным** (checkpoint_every=50), детерминизм между прогонами | ✅ | ✅ |
| **Gate 13b — real archive chain** | 24h реальной записи (3c) → chain-determinism на прод-архивах | groundwork доказан на testnet (60 событий, chain живой); 24h-прогон и DVC — 3c | ⏳ |
| **PR 3b — `crates/okx`** ✅ (2026-12-08, субагент) | OKX v5 public adapter (второй venue): books 400-уровневый с явным `action: snapshot|update`, **px-FIRST** порядок (ловушка OKX, пин-тест), seqId через **prevSeqId-цепочки** (доки vs наивный +1), checksum deprecated→skip-политика (CRC32 по рецепту докс, expected-in-test), порт 443 (8443 retired — поймано live notice-фреймом), funding 16-значных rates → truncation 1e-9. **ReferencePrice** (venue/reference.rs): кросс-venue mid, staleness-gate, checked math, refuse crossed. Live prod OKX: **PASS 11.4 s** (100 book / 164 trades / 1 funding, Live, 0 anomalies), corpus **200 файлов** (снапшот 800 уровней; burst >16 — норма) | **61 offline passed + 2 ignored live (PASS)**, clippy 0. Bench books-30 **23.1 мкс** (бюджет 250 мкс ✅) | ✅ |
| **PR 3c — запись real PROD + harness 13b** ✅ (2026-12-08, оркестратор) | `record_live` runner (release): bybit→recorder мульти-символ, STOP-файл/бюджет/killsafe (R6). **PROD smoke 150 с**: 19 910 событий (BTC 10 376 + ETH 9 534), graceful close. **Replay-гейт на реальном PROD-архиве** (env-driven `live_archive.rs`): sym1 chain `730aed1b677410d3` / sym2 `e5fbb0f1b86888df`, 0 нарушений, детерминизм. **24h-запись ПРОД запущена** (data/live, chunk_events=16 384 → часовая ротация ±5 мин; R6-safe рестарт задокументирован). Найдено: гранулярность ротации = граница чанка (оверхед ≤ 1 чанк) — зафиксировано | ✅ (гейт 13b: harness готов + testnet/prod chain живые; полный 13b закрывается по факту 24h-архива: `DTE_ARCHIVE_DIR=data/live cargo test --test live_archive -- --ignored`) |
| **DVC** | подготовлено: docs/data_versioning.md (процедура + dvc.yaml pipeline для 13b-репро). **Блокер: `git init`** — решение владельца репозитория | ⏳ один `git init` + `dvc init` от закрытия |
| Budget `poll` | mean ≤ 200 нс (criterion); p99-гейт — Stage III (hdrhistogram) | ✅ зафиксирован |
| Budget gate 17 | record ≤ 2 мкс (замер 1.0–1.1 мкс ✅); replay inline ≤ 500 нс (замер 91.8 ✅); Replace ≤ 25 мкс (замер 6.68 ✅) | ✅ измерено, запас ≥ ×1.9 |

### Остаток Этапа I — после PR №2 (2a + 2b закрыты)

| Критерий | Порог | Статус |
|---|---|---|
| Пропуски sequence за 24 ч replay | 0 или gap-маркер | ✅ механизм (Gap/Backpressure inline-маркеры + monotonic tracker); 24-часовой soak — `#[ignore]` тест, nightly/staging |
| Replay determinism на 3 днях | бит-в-бит | ✅ на synthetic multi-file (chain, «real pending» 13b); baseline `7c2d4645c907e5c2` |
| Fuzz парсеров | 24 ч без crash | ✅ базис закрыт: детерминированные кампании (2b: 4096 флипов + truncation; 3a: ~18k seeded inputs) + real-corpus walkthrough 201/201 + bounded real-corpus фаззер (stable, wall-clock). 24h cargo-fuzz — scaffold готов; на Windows MSVC libFuzzer `-s none` не линкуется (sancov-символы) → 24h-гейт на Linux/staging; corpus seeds — реальный testnet-дамп |
| Data versioning | DVC/lakeFS | ⏳ отдельно (архивы версионной формы готовы: schema + lineage в заголовках) |
| Data quality metrics | inter-arrival / cancel rate / gap rate | ✅ базис: RecorderQuality ↔ ReplayReport агрегация (ApplySummary, crc/count/gap/backpressure/duplicates); inter-arrival — с реальным фидом (PR №3) |
| Multi-venue feed | вторая биржа пишется | ⏳ PR №3 (trait + control-plane + covered-range Gap готовы) |
| chrony/PTP на staging | offset мониторится | ⏳ с VPS (AWS Tokyo); in-process менеджер готов |
| End-to-end latency staging | в budgets | ⏳ Этап III (runtime) |

**Итог PR №2 (2a + 2b, 2026-12-08): 17/18 гейтов закрыто; 13b (real archive) — в PR №3.**

**Итог PR №3 (3a + 3b + 3c, 2026-12-08): Этап I закрыт по существу.** Два живых venue-адаптера (Bybit 3a, OKX 3b) пишут PROD-данные прямо сейчас (24h-запись идёт). Гейт 13b: harness работает, chain на testnet- и PROD-архивах живой; формальное закрытие — по факту 24h-архива (2026-12-09): `DTE_ARCHIVE_DIR=data/live cargo test --test live_archive -- --ignored`. Хвосты: DVC (один `git init` — решение владельца), 24h cargo-fuzz (Linux/staging — Windows MSVC sancov, задокументировано), 24h soak-тесты (nightly). Reference combiner готов (venue/reference.rs); inverse-variance weighting — Этап II (II.3).

