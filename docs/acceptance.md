# Acceptance criteria: статус

Чек-лист прохождения гейтов по этапам. Этап закрывается только когда все его строки зелёные. (Гейты Этапов I–III добавляются по мере входа в этап.)

## Этап 0 — Экономика, правила площадки, бюджеты

| Критерий | Порог | Статус | Где |
|---|---|---|---|
| venue.md заполнен | все пункты без «TODO» | ✅ 2026-12-07 | `docs/venue.md` |
| budgets.md заполнен | все строки имеют числа | ✅ 2026-12-07 | `docs/budgets.md` |
| Benchmark определён | ≥ 3 baseline | ✅ 4 baseline | `docs/benchmark.md` |
| Economic threshold рассчитан | движение в тиках, покрывающее fees + slippage | ✅ m/m: 190.8 тика BTC / 58.4 ETH; m/t: 357.8 / 109.5 (H7, 2026-12-12: тик BTC исправлен ×10, прежние «20 / 59; 37 / 110» занижали BTC в 10 раз) | `docs/venue.md` §9 |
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

## Этап II — Truth Engine

### Что построено (коммиты 2502d62…edf0be8, 2026-12-09…12-10)

| Блок (план) | Реализация | Статус |
|---|---|---|
| II.1 Симулятор (`dte-backtester`) | распределения латентности, queue model (Q_ahead/Q_behind), adverse selection, own-fills loop, replay determinism, zero-alloc гейт | ✅ 20 тестов |
| II.2.2 Фичи (`dte-alpha`) | **FeatureRow v2 (rework, 2026-12-12):** OFI ×4 (raw, объёмно-затухающий, знак Cont–Kukanov–Stoikov), `imbalance_l1`, `cvd` (заменил v1 `imbalance_l3`), `trade_rate`, `spread_ticks`; known-answer тесты. **VPIN не реализован** (исправлено 2026-12-12: строка ранее заявляла его ошибочно — в `crates/alpha` 0 вхождений за всю историю); multi-level imbalance в v2 отсутствует | ✅ в объёме v2 |
| II.2.3 Валидация | Purged WF (эмбарго ≥ max(lookback, horizon)), Deflated Sharpe, bootstrap p-value, PBO | ✅ механика; PBO см. оговорки |
| II.2.4 Быстрый контур | **Ridge** (closed-form, prod α2) + **ElasticNet** + **Huber** (IRLS, MAD δ-пол, ‖Δw‖-выход) + **Logistic** (Newton L2, откат по NaN/inf, ‖g‖-стоп; predict = линейный score, вероятность через Padé-сигмоиду без exp). Гейты шага 2 **перезамер на исправленном харнессе (H5, 2026-12-12)**: **DD(Huber) ≤ DD(Ridge) — механический PASS** (maxDD 73.37 ≤ 88.14 USDT pooled), но обе модели глубоко отрицательны после fees (pooled raw: ridge −33.34 / huber −29.01; capture: −19.56 / −24.18; p(huber ≤ base) = 0.995) — сравнение DD внутри отрицательного поля экономического веса не несёт. **P6 calibration — формальный PASS** (ECE 0.0033 < 0.05, AUC **0.70**; на слепом харнессе было 0.826; датасет 436 944 размещения / 3732 филл-записи / базовая ставка 0.91 %), содержательно слабый: константный прогноз базовой ставки даёт Brier не хуже модели. Прод-Ridge сохранён | ✅ механика шага 2 закрыта; edge — НЕ подтверждён (см. перезамер v5) |
| II.3 Pricing (`dte-pricing`) | multi-level Microprice (bounded, proptest), signal fusion (inverse-variance), GLFT (монотонность, q_max cap, стабильность 0.823), adverse-поправка, P(Fill) queue-aware | ✅ 30 тестов |
| II.4 Strategy (`dte-strategy`) | state machine Flat→Quote→Shield→Flatten с гистерезисом, direction-aware MM, mark-out feedback, STP awareness, sizing cap, min requote interval | ✅ 22 теста |
| II.5 Evaluation | per-regime breakdown, capacity curve, max DD, bootstrap significance | ✅ |

### Гейт Ridge OOS (`crates/alpha/tests/gate_ridge_oos.rs`) — итерации

| Прогон | Архив | Результат | Вердикт |
|---|---|---|---|
| naive MM baseline | 1.1 GB | Sharpe **−236** после fees | подтверждает экономику Этапа 0 (stage-0 fee cliff) — публикация без сигнала убыточна |
| direction-aware MM, v1 | 1.1 GB / 3.7M событий / 161 фолд | Sharpe **+37.7** после fees (zero-fee +38.8 → fees не блокер, adverse selection — блокер), 47 филлов | **INCONCLUSIVE**: p = 0.077 > 0.05; fill rate — узкое место (0.005 BTC за очередями 2–50 BTC) |
| direction-aware MM, v2 (после фиксов ревью: масштаб сигнала fraction×price, direction-aware сторона котирования) | 4.26M строк / 424 фолда | Sharpe **+18.4** после fees, bootstrap **p = 0.036 < 0.05**, 92 филла | **PASS** формального критерия плана («p > 0.05 → не считаем альфу») |
| v3 — полный замороженный архив, 3 символа pooled (2026-12-11, `gate_ridge_oos_after_fees`) | 18.7M событий / 11.2M строк / **1116 фолдов** | pooled Sharpe **+11.1** после fees (sym1 +18.4 / sym2 +12.2 / **sym3 −7.1** — adverse selection, не fees: zero-fee −5.5), p = **0.0400**, 285 филлов (92/98/95); zero-fee +11.5 | **АННУЛИРОВАНО 2026-12-12**: числа измерены на глючном стеке (см. v4) |
| **v4 — ПОСЛЕ БАГФИКСОВ РЕВЬЮ** (2026-12-12, тот же архив, коммиты 26c7486…9a270b6) | тот же | pooled Sharpe **−1.546** после fees, zero-fee **−0.792**, p = **0.5985**, 597 филлов (153/150/294); sym1 −2.7 / sym2 +3.1 / sym3 −6.7 | **GATE FAIL — edge НЕ подтверждён на исправленном стеке.** Вердикт харнесса: «rework features» |
| **v5 — ПОСЛЕ ИСПРАВЛЕНИЯ ХАРНЕССА H5/H6 (2026-12-12, тот же архив, активные секунды)** | тот же | per-symbol raw / **capture**: sym1 −53.18 / **−31.19** (2564 филла); sym2 −84.14 / **−56.67** (1124); sym3 −12.76 / **−9.25** (44); pooled α2 raw **−33.34** / capture **−19.56**, 3732 филла, fees $87.45; **zero-fee pooled raw +2.06 / capture +0.84**; p(α2 ≤ base) = 0.9995 | **GATE FAIL — глубже, чем v4: при нулевых комиссиях стратегия на нуле, весь минус — комиссии.** Действительный замер (строки выше недействительны) |

> **H5 / H6 (2026-12-12): вся таблица выше, кроме строки v5, измерена на харнессе, который кормил квотера обрезанным стаканом (H5) и разбавлял OOS-серии секундами без данных (H6). Числа v1–v4 НЕ ДЕЙСТВИТЕЛЬНЫ.** Диагнозы C1/N2/N3 остаются верными как найденные дефекты; их численные «до/после» — тоже на слепом харнессе. Действительный замер — v5 и раздел «H5 / H6 / H7» ниже.

**Что именно аннулировало v3 (диагноз 2026-12-12):**

1. **C1 (учёт эквити ×2)** — кривая эквити содержала искусственный скачок +realized на каждом закрытии позиции; все Sharpe/DD до фикса искажены.
2. **N2 (q_ahead за испарившимся объёмом)** — глючная симуляция оставляла ордера «застрявшими» за уже отменённым чужим объёмом и НЕ давала по ним филлов. Честная симуляция исполняет их, когда цена проходит сквозь — это токсичный хвост: филлы 285 → **597** (sym3 ×3), и именно прирост сконцентрирован в убыточных записях.
3. **N3 (фичи)** — OFI-нормализатор (кумулятивное среднее → EMA) и подавление строк по замёрзшему после Gap стакану изменили сам сигнал.
4. Zero-fee −0.792: **fees не объясняют переворот — сигнал не предсказывает направление на исправленном стеке.** (число — на слепом харнессе; на исправленном zero-fee capture **+0.84**, т. е. «ноль» — см. v5.) Старый «naive −236 → direction-aware +38» вывод тоже измерен на глючном стеке и подлежит пересмотру в rework.

### SIM HONESTY (rework план §4, `gate_random_signal_control`) — ✅ PASS

Контроль честности симулятора: Ridge на **перемешанных лейблах** (чистый шум, та же сантехника) через тот же prod-квотер. Критерий: bootstrap p(noise ≤ base) > 0.05.

**На исправленном харнессе (2026-12-12):** шум — sym1 7514 филл raw **−147.6** / capture **−113.4** (capDD $327); sym2 686 филлов −81.2 / −37.8; sym3 0 филлов; pooled raw −90.2 / capture −69.0; **p(noise ≤ base) = 1.0000**. **Вердикт: PASS** — симулятор не производит edge из шума (у шума 8200 филлов против 3732 у реального сигнала).

Урок, сохраняющийся из прогона на слепом харнессе (числа того прогона недействительны — H5): сырой Sharpe инвентарной стратегии на трендовом окне включает дрейф рынка (sym1 случайно держал шорт через падение BTC −3.41 %, unrealized drift покрывал >100 % его «прибыли») — финальная метрика rework position-neutral (capture Sharpe). Вход гейтов — замороженный снапшот `data/frozen_v07` (живой архив пишется рекордером, гейты его не читают).

Сигнал статистически реален (офлайн-путь, H5 не затрагивает): FeatureRow v2, pooled IC **0.239** на метке 250 мс (R² 5.7 %). Экономического края это не даёт (раздел H5/H6/H7, п. 1); достаточно ли его на длинных горизонтах — измеряет ADR-0007 G2.

### H5 / H6 / H7 — дефекты харнесса и перезамер (2026-12-12)

**H5 (критический) — квотер в гейте не видел настоящий стакан.** Частная копия sim→wire-конвертера в харнессе принимала батч книги в `FixedVec<_, 16>` и теряла признак «не влезло»: снапшот Bybit (~100 уровней) доходил до экстрактора квотера обрезанным, книга квотера была пересечена на 99.99 % строк (sym1), 18.3 млн апдейтов отброшено. Прод-конвертер (`engine.rs::wire_from_sim`) корректен — дефект был только в харнессе. Симптом, с которого началось: абсурдный queue mark-out (half-spread −4412 тик). **Фикс (failing-test-first):** харнесс кормит квотера прод-конвертером + hard assert «число апдейтов на входе экстрактора == числу в sim-событии» на каждом book-событии; регрессионный тест падал на старом коде (`Book(... len: 16)`), на новом проходит. Во всех sim-гейтах — guard'ы `rows_total == n_rows` и `rows_crossed == 0` (на `frozen_v07`: пересечённых строк 0).

**H6 — секунды без данных в OOS-сериях.** `sample_equity` эмитит плоскую пробу за каждую секунду сетки, включая секунды без данных архива: 47-часовой провал записи попадал в per-second серии как блок нулей (79.5 % проб sym1, 87.1 % sym2, 99.2 % sym3) и занижал годовой Sharpe в ≈ √(доля активных) раз. **Фикс:** `active_windows` режет каждое окно по провалам > 60 с; применено во всех sim-гейтах, unit-тест на ручном случае. Эффект: sym1 raw Sharpe −29.5 (разбавленный) → −53.2 (активные секунды).

**H7 — описка ×10 в тике BTC.** `venue.md` указывал «тик BTC = 0.21 bps» вместо 0.021 (0.10 USDT при ~$47k); все тиковые пороги BTC были занижены в 10 раз («m/m = 19.1 тика» → **190.8 тика на 1 BTC notional**). Исправлено; симулятор подтверждает: maker-fee VIP0 = **93.75 тика на 1 BTC notional** (2 bps на филл; ETH — 28.84 тика). bps-выводы не менялись.

**Аннулировано (измерено на слепом харнессе):** числа v1–v4 и все «пост-фикс» результаты (Sharpe, DD, bootstrap-p, PBO, TFA A/B, экономика L2-ablation, queue mark-out, P(Fill) AUC 0.826 / ECE 0.0289 и её аудит как числа). **В силе:** офлайн-часть (экстракция, фиты моделей, IC/R² по метке mid-return — H5 её не затрагивает), риск-контур, watchdog, recorder/replay.

**Перезамер (исправленный харнесс, `frozen_v07`, ~28 ч активных данных; контроль: 3732 филл-записи):**

| Гейт | Результат (raw / capture Sharpe) | Вердикт |
|---|---|---|
| Главный, v5 (`gate_ridge_oos_after_fees`) | sym1 −53.18 / **−31.19**; sym2 −84.14 / **−56.67**; sym3 −12.76 / **−9.25**; pooled α2 −33.34 / **−19.56**, fees $87.45; **zero-fee pooled +2.06 / +0.84**; p(α2 ≤ base) = 0.9995; настоящий портфель (сумма по секунде): raw −54.48 / capture −32.02, PnL −$82.26 | **FAIL** |
| SIM HONESTY (`gate_random_signal_control`) | шум: sym1 7514 филл raw −147.6 / capture −113.4; sym2 686 / −81.2 / −37.8; sym3 0 филлов; pooled −90.2 / −69.0; p(noise ≤ base) = 1.0000 | **PASS** |
| Queue mark-out (`gate_queue_markout`) | на единицу notional (тики, qty-weighted): half-spread +1.62, mark@1s −19.2, fee 68.1 → **edge@1s −85.7 ± 2.4**; BTC −116.0 ± 3.4 (fee 93.75), ETH −39.5 ± 1.8 (fee 28.84); front Q1 −76.4 vs back Q4 −112.2 — различение значимо | **queue-aware edge нет** |
| P(Fill) калибровка (`gate_pfill_calibration`, P6) | 436 944 размещений; базовая ставка OOS 0.91 %; AUC 0.704; ECE(recal) 0.0033; **константа базовой ставки лучше модели по всем трём метрикам**: Brier 0.0090 против 0.0098, log-loss 0.0517 против 0.0566, ECE 0.0005 против 0.0033 | **формальный PASS, содержательно слабый** |
| P(Fill) аудит (`gate_pfill_audit`) | AUC pre / at / post (±10 мс): 0.709 / 0.704 / 0.646; одна фича `q_ahead` — 0.694; только геометрия — 0.567 | **CLEAN** (утечки нет) |
| TFA v1 A/B (`gate_tfa_ab`) | OFF → ON: raw −35.05 → −32.92, capture −15.10 → −15.84; филлы 3732 → 3366 (конвенция пулинга TFA-гейта) | **capture не улучшает** |
| Huber vs Ridge (`gate_huber_vs_ridge`) | ridge −33.34 / −19.56; huber −29.01 / −24.18; maxDD 73.37 ≤ 88.14; p(huber ≤ base) = 0.995 | DD-гейт — механический PASS, обе модели отрицательны; гейт печатает, что сравнение внутри отрицательного поля экономического веса не несёт |
| PBO, 9 конфигов (`gate_pbo_cscv_sweep`) | все конфиги отрицательны (−10.6 … −39.3); PBO 0.014; DSR = 0.000 | **MEANINGLESS** (после фикса вердикт-строки): низкий PBO при отрицательном деплой-конфиге — стабильно ранжируются девять одинаково убыточных конфигов |
| Бары (ADR-0007 G1, `gate_bars`) | 1m/5m из ленты сделок: sym1 1655 (целых 1647), sym2 1656 (1648), sym3 1193 (1187); gap-cut 5–7, longest print silence 47.3–47.4 ч; mean 1m volume 71 BTC / 742 ETH / 4400 SOL; roll-up 1m→5m тождественен прямой агрегации (кроме 4–5 переоткрытых после gap бакетов); CSV в `crates/alpha/target/bars/` | структура PASS — материал для G3/G4 готов |
| Feature ablation, 24 a-priori варианта (`gate_feature_ablation`) | **L0/L1 (офлайн):** pooled IC 0.2387 (R² 5.7 %); `imbalance_l1` одна 0.2359; без неё 0.1841; no-OFI 0.2332; tape-only 0.027; intercept-only 0.0006. **L2 (sim, Ridge, capture):** full-8 −19.56 → no-OFI −17.18 → only `imbalance_l1` −15.39 → book-only −14.06 → **intercept-only +4.40** (131 филл, capDD $5.26); −`imbalance_l1` −40.42; 12/23 вариантов значимо отличаются от full-8 | **быстрый сигнал в котировке вредит** (п. 5) |

**Чтение (что теперь известно достоверно):**

1. **При нулевых комиссиях стратегия на нуле.** Zero-fee capture Sharpe +0.84 (t ≈ 0.1 даже без поправки за автокорреляцию серии) — сигнал не даёт position-neutral края даже без fees; весь минус — комиссии. Прежняя формулировка «7 тиков прогноза против 20 тиков round trip» отозвана (H7): round trip на BTC = 190.8 тика на 1 BTC notional, одна нога = 93.75 тика. Per-symbol zero-fee capture: sym1 +1.84 (≈0), sym2 −23.70 (**минус даже без комиссий** — adverse selection больше спреда), sym3 −3.21 (44 филла).
2. **Собственные филлы токсичны сами по себе** (на единицу notional): mark-out @1s = −19.2 тика при half-spread +1.6 — до комиссий каждая исполненная нога теряет ≈ 17.6 тика за секунду. Механика: join-the-touch размером 0.005 за очередью (медиана q_ahead ≈ 2.09 BTC) исполняется только когда цену пронесло сквозь уровень. Front-of-queue лучше back-of-queue на 36 тиков (значимо), но и front не окупает комиссию → «стратегия вокруг очереди» на этом сигнале края не несёт.
3. **P(Fill) — ранжирование без надёжной калибровки в хвосте:** AUC 0.70 держится на одной фиче `q_ahead`; утечки по времени нет; модель не бьёт константный прогноз по Brier; верхние бины самоуверенны (предсказано 0.9–1.0 → по факту 24 %). Для sizing не годится без улучшения; флаг остаётся OFF.
4. **Huber vs Ridge, TFA, PBO — сравнения внутри отрицательного поля:** превосходств не доказывают.
5. **Быстрый направляющий сигнал в котировке вредит, а не помогает.** Чем меньше быстрого направления участвует в решении, тем меньше убыток (capture, Ridge): full-8 −19.56 → no-OFI −17.18 → only `imbalance_l1` −15.39 → book-only −14.06 → **intercept-only +4.40** — единственный вариант с положительным capture mean: значимо лучше full-8 (p = 0.0000), от нуля не отличим (p = 0.24); только BTC (sym1 +7.38 на 119 филлах; sym2 −11.9 на 12 филлах; sym3 0). Механика intercept-only: «сигнал» = среднее 250 мс-лейбла train-окна (60k строк ≈ 10 мин для BTC), т. е. знак и величина дрейфа за ~10 мин → односторонняя котировка по направлению медленного момента (sym1: ask-only 56 % / bid-only 34 % времени; mean \|drift\| ≈ 18 bps). Это ровно гипотеза ADR-0007 («направление со старшего таймфрейма»), но **лид, а не результат**: один символ, трендовая выборка, сотня филлов. Быстрый сигнал при IC 0.24 даёт средний \|прогноз\| ≈ 7 тиков BTC против 190.8 тика round trip и исполняется только когда цену пронесло сквозь уровень. Попутный дефект конфига: пороги квотера заданы в абсолютных raw-единицах (50/100 raw) — для BTC это 0.05 тика (0.001 bps), для ETH/SOL — 0.5 тика (0.03 / 0.83 bps), т. е. на разных символах квотер ведёт себя качественно по-разному (sym3: 99.8 % времени в neutral-полосе).

**Экономика горизонтов (ADR-0007 G2, `gate_horizon_economics`; 1 решение/с, Ridge λ=1, purged WF 4 ч/1 ч, pooled 3 символа, bps).** Вопрос трека: существует ли горизонт, на котором прогноз существующего сигнала перекрывает комиссию round trip. Хвост «окупает», если ≥ 0.1 % решений имеют \|прогноз\| ≥ порога и чистый выигрыш хвоста > 0 (block-t > 3).

| горизонт | σ движения | IC L2 (sliding / cross-day) | IC моментума 1/5 мин | mean\|прогноз\| | IC, нужный для 2σ-прогноза (VIP0 / VIP3) | хвосты VIP0 / VIP3 |
|---|---|---|---|---|---|---|
| 250 мс | 0.61 bps | 0.256 / 0.261 | 0.011 | 0.14 bps | 3.26 / 2.28 | cover 0.00 % / 0.00 % |
| 1 с | 1.20 bps | 0.251 / 0.258 | −0.001 | 0.26 bps | 1.67 / 1.17 | 0.00 % / 0.01 % |
| 10 с | 3.84 bps | 0.109 / 0.123 | −0.020 | 0.39 bps | 0.52 / 0.37 | 0.01 % / 0.03 % |
| 60 с | 9.42 bps | 0.001 / 0.043 | −0.045 | 0.66 bps | 0.21 / 0.15 | 0.07 % / 0.20 % |
| 5 мин | 20.7 bps | −0.051 / −0.010 | −0.098 | 2.5 bps | 0.10 / 0.07 | 18.8 % / 32.5 %, net < 0 |
| 15 мин | 35.2 bps | −0.081 / −0.025 | −0.109 | 7.2 bps | **0.057 / 0.040** | 66 % / 76 %, net −3.8 / −2.6 bps |

**Вердикт G2: существующий сигнал не предсказывает ни одного движения, перекрывающего комиссию, ни на одном горизонте 250 мс – 15 мин (ноги VIP0 и VIP3).** Предсказуемость умирает раньше, чем движение растёт: IC 0.26 на секунде → 0.11 на 10 с → 0 к минуте. Большой cover на длинных горизонтах — не сила, а экстраполяция застывшего сигнала (net отрицательный). Моментум 1/5 мин структуры не добавляет (IC ≈ 0 или отрицательный, t < 3). **Измеренная планка для новых фич (G4): OOS IC ≥ 0.057 (VIP0) / 0.040 (VIP3) на 15 мин, ≥ 0.10 / 0.07 на 5 мин, ≥ 0.21 / 0.15 на минуте** — и это верхняя оценка (идеальное пассивное входение без adverse selection). Офлайн-верхняя оценка ноги Pro-1: +4.1 bps на round trip при ~нулевом capture (сим: zero-fee ≈ 0) — экономика ребейта, не альфы.

**Конвенции пулинга (не портфельные числа).** Главный гейт (и Huber, PBO) склеивает per-symbol серии в одну длинную (concatenation, оговорка №7); TFA- и ablation-гейты предварительно обрезают каждый символ до длины кратчайшего. Один и тот же прогон даёт raw −33.34 (concat) и −35.05 (truncate-concat). Ни та, ни другая не суммирует PnL по часам — это не портфель. **Настоящий портфель** (диагностика главного гейта, `aligned_sum`: per-second сумма трёх символов за 98 707 секунд): raw **−54.48**, capture **−32.02**, capture maxDD $84.47, **всего PnL −$82.26 при fees $87.45** — concatenation занижает темп убытка в ≈1.6 раза; до комиссий портфель на нуле (+$5). Знак и вердикт от конвенции не зависят; контроль несёт оба ключа (`sharpe` / `sharpe_trunc`) до решения владельца о единой конвенции (рекомендация — time-aligned сумма по секунде).

### Оговорки (не фейк-пасс)

1. **ГЛАВНОЕ (2026-12-12, перезамер после H5/H6): edge НЕ подтверждён** — главный гейт FAIL: Sharpe −33.34 / capture −19.56 после fees; при нулевых комиссиях capture +0.84 — края нет до комиссий. Все предыдущие числа (v1–v4, Huber +6.88, P(Fill) 0.826, PBO 0.557) измерены на слепом харнессе и аннулированы (раздел H5/H6/H7). Открытая задача — направление rework: ADR-0007 (трек расширения горизонта).
2. **Huber-vs-Ridge:** DD-гейт — механический PASS (maxDD 73.37 ≤ 88.14 USDT), но обе модели отрицательны после fees, p(huber ≤ base) = 0.995; на position-neutral capture Huber хуже (−24.18 против −19.56). Сравнение внутри отрицательного поля — Huber остаётся страховкой хвостов без доказанного преимущества; прод-конфиг не меняется.
3. **P6 калибровка P(Fill): формальный PASS, содержательно слабый.** ECE 0.0033 < 0.05, AUC 0.704 при базовой ставке 0.91 %: при такой базе ECE-критерий почти пуст — константный прогноз базовой ставки лучше модели по всем трём вероятностным метрикам (Brier 0.0090 / log-loss 0.0517 / ECE 0.0005 против 0.0098 / 0.0566 / 0.0033); у модели есть только ранжирование (AUC 0.70), верхние бины самоуверенны (предсказано 0.9–1.0 → по факту 24 %). Гейт печатает строку-референс; критерий P6 («Brier < константы»?) — решение владельца.
4. **PBO — не evidence.** На исправленном харнессе 0.014 на 9 конфигах при DSR = 0.000: стабильно ранжируются девять одинаково убыточных конфигов. Прежние 0.557 — тоже на слепом харнессе. Вердикт-строка гейта больше не печатает PASS, пока деплой-конфиг не положителен после fees (DSR ≥ 0.95); пересчёт — с rework фичей.
5. **Microprice IC ≈ mid** (equal-weight уровни) — известное ограничение, qty-weighted — follow-up.
6. **Архив заморожен и мал**: `frozen_v07` — ~28 ч активных данных (Dec 8 09:37–21:20 UTC, провал записи 47 ч, Dec 10 21:20 → Dec 11 15:20 UTC; SOL начинается на 10.6 ч позже) из требуемых планом 14–30 дней; запись остановлена владельцем 2026-12-11. Cross-day OOS возможен (Dec 8 → Dec 10/11), но одной пары дней мало. 30-дневная цель требует возобновления записи (решение владельца).
7. Per-symbol факты: ticks инферированы из данных (sym1 0.10, sym2/3 0.01); pooling = конкатенация per-symbol per-second OOS-серий, не cross-asset модель; TFA- и ablation-гейты дополнительно обрезают каждый символ до длины кратчайшего — оба числа одного прогона: raw −33.34 / −35.05 (не портфель; см. «Конвенции пулинга»).

### Осознанный de-scope (за флагами, по самому плану v3.0)

- II.2.5 медленный контур (EBM/LightGBM→Rust, golden test) — заблокирован главным правилом плана (II.2.9): шаг 1 (Ridge) стабильного плюса не даёт. Формулировка «шаг 1 дал плюс раньше» (написана до аннулирования v3) недействительна.
- II.2.6 адаптивный контур (RLS/Kalman) — только после устойчивого плюса статики на Purged WF.
- II.2.7 «высшая лига» (Hawkes/S4/offline RL/Agent FP) — план требует 30+ дней данных, shadow ≥ 2 недель, отдельные ветки.
- II.2.11 conformal prediction, II.2.12 CUSUM/ADWIN, II.2.13 adversarial suite — post-gate.
- II.3.6 P(Fill) полная спецификация (size/TIF-conditional, Bayesian update, reliability diagram) — упрощённая queue model; калибровка на live fills (III.5).
- II.4.3/4.4/4.5 ladder/inventory velocity/taker specifics — частично (базовый sizing cap и flatten есть), полная спецификация — post-gate.
- `docs/regimes.md` (II.4.8, 5–7 режимов) — не создан; per-regime breakdown в evaluation есть.

**Итог Этапа II (пересмотрен 2026-12-12 после H5/H6/H7): edge НЕ ПОДТВЕРЖДЁН.** Главный гейт v5: Sharpe после fees −33.34 (capture −19.56), 3732 филла; при нулевых комиссиях — ноль (capture +0.84). Все ранние PASS (v1–v3, до +11.1 / p = 0.036) и «пост-фикс» числа (v4, Huber +6.88, P(Fill) 0.826, PBO 0.557) измерены на дефектном харнессе (C1 — учёт эквити ×2, N2 — застрявшие ордера скрывали токсичные филлы, N3 — фичи, H5 — обрезанный стакан, H6 — секунды без данных) и аннулированы. **Система честных гейтов сработала как спроектирована: артефакты пойманы, ни один положительный вердикт не удержан.** Что подтверждено и от сигнала не зависит: симулятор не фабрикует edge из шума (SIM HONESTY PASS), риск-контур (стресс: kill 4/7, CVaR₅ −128.83$), watchdog, recorder/replay, офлайн-предсказуемость (IC 0.239 на 250 мс — статистическая, не экономическая). Экономический вердикт Этапа 0 (quote-capture при VIP0 убыточен) подтверждён симулятором; live-rollout заблокирован. Направление дальнейшей работы — ADR-0007: трек расширения горизонта с целевой экономикой VIP3+/Pro; сначала дешёвые фальсификаторы (G2 — экономика горизонтов на существующем сигнале), потом порт фич.

## Этап III — Survival (открыт)

### Сделано (2026-12-09…12-11, verified оркестратором)

| Блок (план) | Реализация | Статус |
|---|---|---|
| III.3.1 Первый рубеж (`dte-risk`) | лимиты order/position/notional/open orders, price collar, kill switch **depth + velocity** (drawdown-скорость, plan III.3.2), VaR-lite, fail-closed (peak ≤ 0 → full drawdown) | ✅ 24 теста |
| III.2 OMS (`dte-oms`) | lifecycle с линейными переходами, clOrdId idempotency, Overfill (checked math до мутации), reconciliation с venue-статусами | ✅ 21–22 теста |
| III-A runner paper (`dte-runner`) | pipeline BybitFeed→features→model→strategy→risk→OMS-ledger→recorder; paper mode = gate harness; live mode громко падает (post-gate); STOP-файл; ScriptedSource + **NoOpStrategy** harness-типы; генерик strategy stage `Pipeline<S, St = SignalStrategy>` (без dyn) | ✅ 12 тестов (6 unit + 6 гейтов runner_design.md §Гейты), 0 ignored |
| III.4.7 частично | STOP-файл / kill-safe рестарт (R6), конфиг-проверки на старте pipeline | ✅ базис; hash модельных конфигов — хвост |
| III.5 rollout gates | `docs/rollout_gates.md` — таблица переходов с числами (budgets.md) и авто-откатами; блокер шагов 1–2: staging VPS Tokyo | ✅ доктаблица (implementation — по мере шагов) |
| III.3.3 stress | `docs/stress_design.md` контракт S.1–S.6 + реализация: 7 детерминированных сценариев (`backtester/src/scenarios.rs`) + S.4 kill-гейты + S.3 Monte Carlo N=1000 → `docs/stress_scenarios.md` (пост-фикс числа: kill в 4/7 и 100% crash-дровов, CVaR₅ −128.83$ на якорь $1000, P(Flatten) 0.936); исторические класс — блокер данных (решение владельца) | ✅ синтетика; исторические ⏳ |
| III.3.2 watchdog (второй рубеж) | **`dte-watchdog`** — 16-й крейт, отдельный процесс: TCP-heartbeat 250 ms (NDJSON v0), эскалация W.3 (STAND_DOWN 750 ms → CANCEL_ALL 2.5 s → FLATTEN 5 s, P0 retry 5 s, idempotent requestId), split-brain guard (второе соединение → REJECT), stand-down latch через WATCHDOG_ACK, единый kill-journal (W.4), RestFallback seam (mock + command-channel; реальный signed REST — post-gate), DRILL-режим с таймингами; 6 гейтов W.7 = 10 тестов (hang→cancel ≤2.5 s; death→cancel+flatten ≤7 s; soak 0 ложных; latch до ack; 3× один id → 1 исполнение; drill timings) | ✅ mock-контур (W.8); живой drill — после staging |
| III.6.1 ADR | `docs/adr.md` — 6 записей (план: ≥ 5): GLFT, direction-aware MM, fusion, ML-дорога, regimes, VIP0/MM-программа | ✅ |
| Решение | MM/Pro-заявка отложена (2026-12-11): экономика v1 = сигнальный path при VIP0, fee_tiers.md §3 | ✅ зафиксировано (ADR-0006) |

### Остаток Этапа III (по плану, в порядке работ)

1. ~~Stress-сценарии по `stress_design.md`~~ — ✅ 2026-12-11 (S.2 ×7 + MC CVaR₅, `docs/stress_scenarios.md`; числа пересчитаны 2026-12-12 после багфиксов).
2. ~~Watchdog-супервизор (III.3.2 второй рубеж)~~ — ✅ 2026-12-12 (`dte-watchdog`, дизайн W.1–W.8 → имплементация, mock-REST контур; живой drill после staging).
3. Crash recovery / reconcile loop в runner (III.3.5), graceful shutdown.
4. Observability (III.4.1): structured logs, метрики, alerting — требует рантайм-инфраструктуры.
5. Staging VPS Tokyo + chrony/PTP → открывает rollout шаги 1–2 (shadow, paper) — решение владельца.
6. DVC (`git init`), 24h cargo-fuzz (Linux), deployment/secrets/DR (III.4.2–4.9) — по мере приближения к live.
7. **Rework фичей/сигнала → повторный гейт** (гейт v4 FAIL) — главный открытый путь; live заблокирован до PASS.

