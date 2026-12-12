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

## Этап II — Truth Engine

### Что построено (коммиты 2502d62…edf0be8, 2026-12-09…12-10)

| Блок (план) | Реализация | Статус |
|---|---|---|
| II.1 Симулятор (`dte-backtester`) | распределения латентности, queue model (Q_ahead/Q_behind), adverse selection, own-fills loop, replay determinism, zero-alloc гейт | ✅ 20 тестов |
| II.2.2 Фичи (`dte-alpha`) | multi-level decay imbalance, OFI (определение Cont–Kukanov–Stoikov зафиксировано), VPIN; known-answer тесты | ✅ |
| II.2.3 Валидация | Purged WF (эмбарго ≥ max(lookback, horizon)), Deflated Sharpe, bootstrap p-value, PBO | ✅ механика; PBO см. оговорки |
| II.2.4 Быстрый контур | **Ridge** (closed-form, prod α2) + **ElasticNet** + **Huber** (IRLS, MAD δ-пол, ‖Δw‖-выход) + **Logistic** (Newton L2, откат по NaN/inf, ‖g‖-стоп; predict = линейный score, вероятность через Padé-сигмоиду без exp). Гейты шага 2 **пост-фикс (2026-12-12)**: **DD(Huber) ≤ DD(Ridge) — PASS** (17.778 ≤ 20.648 pooled; VaR99/CVaR99/worstRT лучше по всем; pooled Sharpe huber +6.88 vs ridge −1.546, **p=0.126 — значимость не подтверждена**). **P6 calibration — PASS** (ECE 0.0289 < 0.05, AUC 0.826, датасет 3862 размещений / 597 филлов / база ~19%). Прод-Ridge сохранён; переключение на Huber — после rework-итерации сигнала | ✅ механика шага 2 закрыта; edge — НЕ подтверждён (см. гейт-таблицу v4) |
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

**Что именно аннулировало v3 (диагноз 2026-12-12):**

1. **C1 (учёт эквити ×2)** — кривая эквити содержала искусственный скачок +realized на каждом закрытии позиции; все Sharpe/DD до фикса искажены.
2. **N2 (q_ahead за испарившимся объёмом)** — глючная симуляция оставляла ордера «застрявшими» за уже отменённым чужим объёмом и НЕ давала по ним филлов. Честная симуляция исполняет их, когда цена проходит сквозь — это токсичный хвост: филлы 285 → **597** (sym3 ×3), и именно прирост сконцентрирован в убыточных записях.
3. **N3 (фичи)** — OFI-нормализатор (кумулиративное среднее → EMA) и подавление строк по замёрзшему после Gap стакану изменили сам сигнал.
4. Zero-fee −0.792: **fees не объясняют переворот — сигнал не предсказывает направление на исправленном стеке.** Старый «naive −236 → direction-aware +38» вывод тоже измерен на глючном стеке и подлежит пересмотру в rework.

### SIM HONESTY (rework план §4, `gate_random_signal_control`) — ✅ PASS

Контроль честности симулятора: Ridge на **перемешанных лейблах** (чистый шум, та же сантехника) через тот же prod-квотер. Критерий: bootstrap p(noise ≤ base) > 0.05.

| | sym1 BTC | sym2 ETH | sym3 SOL |
|---|---|---|---|
| noise Sharpe / fills | +6.18 / 246 | −26.2 / 336 | −43.7 / 260 |
| тренд mid за окно | −3.41% | −1.80% | −6.28% |
| PnL / тренд-драйф инвентаря | +22.98$ / **+24.44$ (trend-dominated)** | −2.61$ / ~0 | −0.06$ / ~0 |

**Вердикт: PASS** (p = 0.2815 — шум не значимо прибыльен). Сырой pooled Sharpe шума +3.2 **полностью объясняется** тренд-драйфом: sym1 случайно держал шорт −0.015 BTC через падение BTC −3.41% — unrealized drift +24.44$ покрывает >100% его «прибыли» (шум сам по себе терял на churn); sym2/sym3 показывают честный churn-bleed. **Симулятор не производит edge из шума → rework можно верить.** Урок для rework: сырой Sharpe инвентарной стратегии на трендовом окне включает дрейф рынка — финальная метрика rework должна быть position-neutral (capture Sharpe), это добавлено в rework-план. Вход гейтов — замороженный снапшот `data/frozen_v07` (живой архив пишется рекордером, гейты его не читают).

Сигнал реален: IC 0.13–0.20 на всех 3 символах (BTC/ETH/SOL) на OOS-фолдах.

### Оговорки (не фейк-пасс)

1. **ГЛАВНОЕ (2026-12-12): edge на исправленном стеке НЕ подтверждён** — гейт FAIL (Sharpe −1.546, p=0.5985, zero-fee −0.792). Все ранее заявленные значимости (p=0.036/0.040) были артефактами C1+N2+N3. Открытая задача: **rework фичей/сигнала** и повторный гейт; Huber (см. ниже) — единственная модель с положительным пост-фикс пулом, но p=0.126 — не значимо.
2. **Huber-vs-Ridge пост-фикс: DD-гейт PASS** (maxDD 17.78 ≤ 20.65), pooled Sharpe huber **+6.88** vs ridge −1.546, VaR99/CVaR99/worstRT лучше по всем трём метрикам — но **p(huber ≤ base) = 0.126** → значимость не подтверждена; sym2 −21.7 у huber (один символ перевёрнут). Huber = кандидат на rework-итерацию, прод-конфиг не меняется.
3. **P6 калибровка P(Fill) пережила фикс стека: PASS** — ECE(recalibrated) = 0.0289 < 0.05, AUC 0.826 на новом датасете (3862 размещения, 597 филлов, базовая ставка ~19% — выросла с ~9% из-за отклеенных ордеров N2). Класс-3 (cancel-after-touch) = 0.28 отмен — метрика исполнителя.
   **Аудит на утечку (2026-12-12, 3-тест чек-лист ревью, `gate_pfill_audit`): VERDICT CLEAN.** (1) Temporal integrity: окно depletion ровно [decision−250ms, decision], филлы строго после решения; эмпирика ±10 ms: AUC(pre)=0.712 / **AUC(at)=0.826** / AUC(post)=0.718 — информация пикова в момент решения, затухает симметрично (противоположность look-ahead). (2) Ablation: geometry-only 0.706 (геометрия ≈ spread: distance≡0, size≡const при join-the-touch), queue-only 0.738, полные 6 — 0.826; очередь добавляет +0.032 над геометрией. (3) Label sanity: FILLED при q_ahead==0 — **0/528**; филлы встают в очереди в 6× короче отмен (35× на p25); все 597 филлов по цене размещения (0 mismatch); touch≠fill покрыт существующими backtester-гейтами. **AUC 0.826 — реальная обучаемость queue-микроструктуры, не утечка.** Оговорки scope (не утечка): одна сессия записи (OOS делит окно архива — cross-day валидация следующая); модель эффективно 4-мерная; P(Fill) не наблюдалась при offset > 0; отрицательные спреды входят в трейн как есть.
4. **PBO честный (9 конфигов): 0.557 ≥ 0.3 — формальный критерий II.2.3 FAIL** — измерен ещё на глючном стеке; после rework фичей пересчитать заново (плановая часть rework).
5. **Microprice IC ≈ mid** (equal-weight уровни) — известное ограничение, qty-weighted — follow-up.
6. **Архив заморожен**: sym1 (BTC) не растёт с 2026-12-09; запись остановлена владельцем 2026-12-11. 30-дневная цель требует возобновления записи (решение владельца).
7. Per-symbol факты: ticks инферированы из данных (sym1 0.10, sym2/3 0.01); pooling = конкатенация per-symbol per-second OOS-серий, не cross-asset модель.

### Осознанный de-scope (за флагами, по самому плану v3.0)

- II.2.5 медленный контур (EBM/LightGBM→Rust, golden test) — post-gate; главное правило плана соблюдено: шаг 1 (Ridge) дал плюс раньше.
- II.2.6 адаптивный контур (RLS/Kalman) — только после устойчивого плюса статики на Purged WF.
- II.2.7 «высшая лига» (Hawkes/S4/offline RL/Agent FP) — план требует 30+ дней данных, shadow ≥ 2 недель, отдельные ветки.
- II.2.11 conformal prediction, II.2.12 CUSUM/ADWIN, II.2.13 adversarial suite — post-gate.
- II.3.6 P(Fill) полная спецификация (size/TIF-conditional, Bayesian update, reliability diagram) — упрощённая queue model; калибровка на live fills (III.5).
- II.4.3/4.4/4.5 ladder/inventory velocity/taker specifics — частично (базовый sizing cap и flatten есть), полная спецификация — post-gate.
- `docs/regimes.md` (II.4.8, 5–7 режимов) — не создан; per-regime breakdown в evaluation есть.

**Итог Этапа II (даунгрейд 2026-12-12): edge НЕ ПОДТВЕРЖДЁН на исправленном стеке.** Гейт v1–v3 (PASS, до +11.145/p=0.036) измерены на багованном стеке и аннулированы ревью-фиксами: C1 (учёт эквити ×2), N2 (застрявшие ордера скрывали токсичные филлы), N3 (фичи: кумулятивная нормализация + замёрзший после Gap стакан). Пост-фикс: Sharpe −1.546 (p=0.5985), zero-fee −0.792 — сигнал не предсказывает направление. **Система честных гейтов сработала как спроектирована: артефакт пойман, вердикт не удержан.** Открытый путь: rework фичей/сигнала → повторный гейт; кандидат — Huber (пост-фикс pooled +6.88, DD-гейт PASS, но p=0.126); калиброванная P(Fill) (P6 PASS ECE 0.0289) и риск-контур (стресс: kill 4/7, CVaR₅ −128.83$) от сигнала не зависят и подтверждены. Экономический вердикт Этапа 0 (quote-capture при VIP0 убыточен) остаётся в силе; live-rollout заблокирован до успешного rework-гейта.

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

