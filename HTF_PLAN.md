# DTE-HFT — Master Blueprint (полный)

## Этап 0. Экономика, правила площадки и числовые бюджеты

**Цель:** до первой строчки кода зафиксировать не только «правила игры», но и **бюджеты**, в которые должна уложиться система. Без чисел «оптимизация» превращается в самообман.

### 0.1. Venue one-pager (`docs/venue.md`)

- **Модель матчинга**: FIFO vs pro-rata vs hybrid. Pro-rata ломает queue model — фиксируем для каждой пары.
- **Fees**: maker / taker, тиры, пороги перехода (fee tier cliffs), правила округления (up/down), rebate-зависимость. **Отдельно**: как быстро достигается следующий тир по объёму, и стоит ли гнать объём ради тира (кривая «объём → rebate»).
- **Инструмент**: tick size + его динамика, lot size, минимальный нотионал, контрактная спецификация, шаг цены при волатильности.
- **Фьючерсы**: funding (интервалы, predicted), экспирация / rollover, margin / liquidation, cross-margin правила.
- **Ордера**: post-only, reduce-only, IOC/FOK/GTX, STP mode, cancel-on-disconnect, GTX-поведение при пересечении.
- **Лимиты API**: rate limits по типам запросов, OTR-лимиты, штрафы, IP whitelist, лимиты на ключи, санкции за превышение.
- **Часы торгов**: аукционы, halt’ы, price bands, maintenance windows.
- **Комплаенс**: ToS по алго, правила против spoofing/layering, регистрация (MiFID II RTS 6 если EU), **data licensing** (можно ли использовать данные биржи для обучения моделей).
- **Экономический порог**: минимальное движение в тиках, покрывающее спред + 2×fee + slippage.
- **Exchange risk**: лимит экспозиции к одной бирже (FTX-урок); stablecoin depeg risk если крипта.

### 0.2. Числовые бюджеты (`docs/budgets.md`)

Фиксируем до кода — иначе нечем мерить «стало лучше / хуже».

| Бюджет | Что фиксируем | Пример (заполняется под площадку) |
|---|---|---|
| **Latency end-to-end** | `wire → parser → book → feature → decision → wire` с разбивкой по стадиям | p50 < 300 мкс, p99 < 2 мс |
| **Latency per-stage** | parser / apply_delta / feature / model / order-send | каждое — свой p99 budget |
| **Memory** | стакан + фичи + модели + буферы + ring buffers | < 512 MB RSS, модели < 100 MB |
| **CPU** | сколько физических ядер под busy-polling | 4–8 cores; что если cloud даёт 2 — fallback |
| **Disk** | raw + Parquet на день; дни в hot | 50 GB/день raw; 30 дней hot |
| **Network** | Mbps на market data, на order entry | < 100 Mbps market data |
| **Cost ($)** | VPS + данные + комиссии + opportunity cost + резерв на DR | фиксированный месячный budget |
| **Capital efficiency** | сколько капитала на 1 лот, на 10 лотов; ROI на капитал | используется в capacity curve (Part 3) |

Без этих чисел невозможно ни выбрать VPS, ни доказать, что регрессия latency в CI — реальная проблема.

### 0.3. Benchmark для стратегии

До кода фиксируем, **против чего** будем мерить альфу. Иначе «Sharpe 3» ничего не значит.

- Baseline 1: mid-price (пассивный «купил-продал» по mid).
- Baseline 2: VWAP-execution.
- Baseline 3: naive MM (симметричные котировки, без skew).
- Baseline 4 (опционально): другой публичный MM-бенчмарк.

### Acceptance criteria Этапа 0

| Критерий | Порог |
|---|---|
| venue.md заполнен | все пункты без «TODO» |
| budgets.md заполнен | все строки имеют числа |
| Benchmark определён | ≥ 3 baseline |
| Economic threshold рассчитан | движение в тиках, покрывающее fees + slippage |
| Fee tier cliffs | график объём→rebate, точка окупаемости |
| Exchange risk limit | зафиксирован % капитала на биржу |

---

## Этап I. Фундамент: данные, ядро, multi-venue, воспроизводимость (Ground Truth)

**Цель:** получить *воспроизводимую истину* — чистые данные, детерминированный стакан, multi-venue reference, воспроизводимый replay на любом компиляторе, и всё это — в рамках числовых бюджетов.

### I.1. Zero-Loss Data Pipeline

**Часы:**

- chrony с hardware timestamping / PTP, мониторинг offset с алертом.
- **Clock skew между потоками** — отдельный мониторинг: даже на одной машине thread’ы могут расходиться на мкс; для ts_local это критично.

**Рекордер (Rust):**

- L2 deltas + aggTrades + отдельно **reference / index / mark price** (если фьючерсы).
- `ts_exchange` (семантика зафиксирована: matching engine / gateway / publication) и `ts_local` (NIC timestamp, нс).
- Fixed-width binary, выравнивание, endianness, CRC, версия схемы.
- Zstd, ротация по часам/дням, индексы по времени и sequence.
- **Backpressure = gap-маркер**, никакого молчаливого дропа. Dedup по sequence.
- **Heartbeat / sequence monitoring** — рекордер сам алертит при разрыве.

**Склейка:**

- REST-снепшот + буфер дельт; sequence/checksum; автовосстановление.
- **Data quality metrics** в реальном времени: inter-arrival distribution, доля cancel’ов, доля self-trade, доля gap’ов — «здоровье» данных.

**Replay-validator (обязателен до симулятора):**

- 0 пропусков, монотонность sequence, отсутствие кросс-книги.
- **Data lineage**: для каждого тика — версия парсера, версия фильтров, source file. Без этого «воспроизводимость» — иллюзия.

**Хранение:**

- Raw binary для replay + Parquet (columnar) для research.
- **Data versioning** (DVC / lakeFS) — версия датасета привязана к версии модели.
- **Retention**: 30 дней hot, cold storage с восстановлением; стоимость хранения посчитана.

**Объём:** 14–30 дней непрерывно, включая выходные и проливы. Для «высшей лиги» (Hawkes, S4, RL, Agent FP) — ≥ 30–60 дней.

### I.2. Multi-venue & reference price (новый раздел)

Даже если v1 — single-symbol на одной бирже, архитектура должна допускать расширение без переписывания.

**Сбор с второй биржи:**

- Рекордер на второй площадке (Binance vs Bybit vs OKX — выбрать по ликвидности).
- Синхронизация часов между машинами (PTP, мониторинг inter-host offset).

**Reference price:**

- Cross-venue mid как вход в fair value (Part 2, II.3).
- **Cross-venue OFI**: OFI с ведущей площадки предсказывает локальный mid — отдельная фича.
- **Spot-futures basis** — классическая альфа; funding arb.

**Portfolio-level:**

- Если торгуем N инструментов — суммарная beta-экспозиция в лимите.
- **Correlation stress**: при стрессе корреляции → 1, лимиты должны учитывать.
- Cross-margin: агрегированный margin check, если позиции на разных биржах.

**Архитектурное требование:**

- `crates/venue` — trait `VenueFeed`, мономорфизация для каждой биржи; добавление новой площадки не трогает `crates/core` и `crates/strategy`.
- Time-sync manager: единый clock, мониторинг drift между источниками.

### I.3. Ядро (`crates/core`)

- **FixedPoint**: `Price`, `Qty`, `Tick` в i64, overflow check (notional), dynamic tick size.
- **OrderBook**:
  - плоские массивы / кольцевые буферы на топ-20–50 уровней в L1/L2;
  - zero-qty = delete; absolute vs delta — строго по спеке биржи;
  - truncated depth учтён;
  - `bid < ask`, sums сходятся;
  - **replay determinism**: бит-в-бит на 3 днях.
- **`ExecutionContext`** через generics, без dyn на hot path.
- **Zero-alloc** на hot path (counting allocator), **cache-line padding**, false-sharing контроль.
- **NUMA-aware allocation** для больших структур (книга, ринг-буферы).

### I.4. Воспроизводимость и детерминизм

- **Pinned toolchain** (`rust-toolchain.toml`), **deterministic builds** (Reproducible Builds) — иначе аудит и rollback невозможны.
- **Replay determinism across compiler versions**: тот же архив → бит-в-бит тот же стакан на старом и новом компиляторе. CI-гейт: два toolchain’а → тот же результат.
- **Fault injection на network level** (`tc netem`) — не только chaos в коде; latency / jitter / loss эмулируются до прода.
- **SIMD fallback**: AVX-512 → AVX2 → SSE — graceful degradation, benchmark на каждом.
- **Memory leak detection** в долгом прогоне (valgrind / heaptrack на staging).
- **CPU throttling detection**: cloud noisy neighbors → busy-polling деградирует, мониторим.

### Acceptance criteria Этапа I (расширенные)

| Критерий | Порог |
|---|---|
| Пропуски sequence за 24 ч replay | 0 (или gap-маркер) |
| Replay determinism | бит-в-бит на 3 днях |
| Replay determinism across compilers | бит-в-бит на 2 toolchain’ах |
| Аллокации в apply_delta | 0 |
| p99 apply_delta | ≤ budget из budgets.md |
| End-to-end latency staging | p50/p99 в пределах budgets.md |
| Кросс-книга | 0 |
| NTP/PTP offset | мониторится, алерт |
| Clock skew между потоками | мониторится, алерт |
| proptest инварианты | 10⁵ кейсов |
| fuzz парсеров | 24 ч без crash |
| Data lineage | каждый тик имеет версию парсера/фильтров |
| Data versioning | DVC/lakeFS настроен |
| Multi-venue feed | вторая биржа пишется, reference price доступен |
| Data quality metrics | мониторинг inter-arrival / cancel rate / gap rate |
| Deterministic builds | reproducible build проходит CI |

**Закрытые нюансы Этапа I:** модель матчинга, fee cliffs и округление, funding/rollover, cancel-on-disconnect, STP, ts_exchange семантика, backpressure = gap, dedup, dynamic tick size, truncated depth, zero-alloc, replay determinism (включая cross-compiler), property-based + fuzz, **numeric budgets**, **multi-venue & reference price**, **data versioning + lineage**, **data quality metrics**, **clock skew**, **network-level fault injection**, **NUMA-aware allocation**, **SIMD fallback**, **memory leak detection**, **CPU throttling detection**, **exchange risk limit**, **benchmark baseline**.

## Этап II. Truth Engine: симулятор, фичи, ML-контуры, pricing, стратегия

**Цель:** симулятор, которому можно верить; фичи без утечек; ML-контуры с формальной композицией и conflict handling; pricing и стратегия с явной политикой (requote, size, inventory, taker, mark-out); всё — с измеримыми тестами и методологией оценки в PnL-домене.

### II.1. Честный HFT-симулятор (`crates/backtester`)

- **Прогон по `ts_local`**, детерминированный tie-break по sequence (иначе невоспроизводимо).
- **DelayedActionQueue** с эмпирическими распределениями (ack / fill / cancel раздельно), не константой.
- **Queue Position Model**: `Q_ahead/Q_behind`, **сброс приоритета при пересоздании уровня**, калибровка выбывания под adverse selection.
- **Гонка cancel vs fill** воспроизводится.
- **Rejects/throttling**: 429, post-only reject, rate-limit — в модели.
- **Funding, точное округление комиссий, fee tiers/rebates** — в PnL.
- **Look-ahead protection**: тест, что стратегия не видит `ts_local > now`.
- **PnL accounting**: alpha / execution / fees / funding / slippage.
- **Replay как CI-гейт**: один архив → тот же набор fills; **across compiler versions** (совместно с I.4).
- **Own-fills loop**: реальные fills (paper/live) → пере-калибровка queue depletion, latency, adverse bias. Инфраструктура: `crates/backtester/calibration/` — отдельный pipeline, не ad-hoc скрипт.
- **Synthetic data generation**: для stress-сценариев (flash crash, halt) и adversarial robustness; редкие события в реальных данных не воспроизводятся в нужном количестве.
- **Fast-mode для RL/Hawkes**: без логгирования всех промежуточных состояний, но с сохранением детерминизма.
- **Rayon** для перебора параметров; **deterministic seed** для воспроизводимости.

### II.2. Фичи, единый контур, ML-иерархия

#### II.2.1. Zero Train-Serve Skew

- Один Rust-код фичей в research (PyO3) и live; **hash фиче-сета проверяется на старте** — отказ, если не совпал.
- Fixed-point vs f64: tolerance-тест расхождения (< 1e-6); лучше — один числовой домен.
- **Версионирование каждого контура** в конфиге, hash проверяется на старте.
- **Feature store**: общий для research и live, с версионированием и TTL.
- Нормализации — **только rolling**, без заглядывания.
- **Стационарность фичей**: ADF / PP-тест на rolling-окнах; если фича не стационарна — она исключается или трансформируется.

#### II.2.2. Признаки (общие для всех контуров)

- Многоуровневый затухающий дисбаланс стакана.
- **OFI** на 10/50/250 мс с затуханием по физическому времени. **Определение фиксировано** (Cont–Kukanov–Stoikov для L1 + расширение на L2–L3; альтернатива Integrated OFI через PCA — сравнивается в research, продакшн выбирает одно).
- **VPIN** (bucketing: volume bucket, не time bucket; параметры фиксированы).
- **Возраст заявок** (анти-спуфинг), детектор айсбергов.
- **Cross-venue OFI**: OFI с ведущей биржи как фича локального сигнала.
- **Cross-asset OFI**: OFI BTC как фича для ETH.
- **Spot-futures basis** (если применимо).
- **Микроструктурные для высшей лиги** (см. II.2.7): Hawkes-интенсивности, интервалы прихода заявок, «отпечатки» размеров лотов, латентность реакции.
- **Reference / mark price** с других источников как фичи.

#### II.2.3. Таргет и валидация

- Горизонт ≥ holding + latency + cancel latency; сдвиг 50–200 мс после `ts_local + latency`.
- **Purged Walk-Forward**, эмбарго ≥ max(lookback, horizon), **Deflated Sharpe**.
- **PBO (Probability of Backtest Overfitting)** — формальный тест вместо «мы осторожны».
- **Статистическая значимость**: bootstrap / t-test на PnL; если p > 0.05 на 30 днях — не считаем альфу.
- **Дрейф режима**: мониторинг распределения фичей, алерт на shift (формально — см. II.2.12).

#### II.2.4. Быстрый контур (tick-level, инференс < 50 нс)

Задача: мгновенный микро-сдвиг Fair Value.

1. **Ridge (L2)** — baseline №1.
2. **ElasticNet (L1+L2)** — отбор фичей для SIMD-вектора.
3. **Huber / Quantile (L1-loss)** — устойчивость к спуфингу / ликвидациям.
4. **Logistic (P(Fill) и бинарное направление)** — калиброванная вероятность; сигмоида — полином без `exp()`.

**Инварианты инференса:**

- SIMD (AVX2/AVX-512), выровненные массивы, **fallback** AVX-512 → AVX2 → SSE.
- Никаких `exp/ln/pow` — таблицы или полиномы с tolerance-тестом.
- `dyn Trait` запрещён; мономорфизация; выбор модели — конфигом.
- Zero-alloc на hot path.

#### II.2.5. Медленный контур (обновление раз в 100–500 мс)

1. **Shallow LightGBM / XGBoost / CatBoost → плоский if/else Rust** (`max_depth=3..4`, `n_estimators=30..80`, высокий `min_child_samples`, `monotone_constraints` по OFI/VPIN). Используется как **классификатор режимов** (см. II.4.8).
2. **EBM / GAM (Lookup Tables)** — нелинейность с нулевой ценой инференса; **приоритет над LightGBM**, если точность сравнима (проще верифицировать).
3. **DeepLOB / TLOB / 1D-CNN+GRU** — опционально, только при 30+ днях данных; инференс через `ort`/`tract` в фоновом потоке; не на hot path тика.

#### II.2.6. Адаптивный контур (онлайн-адаптация)

Включается **только после устойчивого плюса статической модели на Purged WF**.

1. **RLS (Recursive Least Squares)** с фактором забывания `λ`:
   - Матрица ковариации 15×15, обновление раз в секунду, пара мкс.
   - Дообучает веса Ridge/ElasticNet в бою.
   - **Hard cap на Δw за шаг**, алерт при выходе за bounds.
   - **Адаптивный λ**: ниже в high-vol, выше в спокойном рынке — фиксируется конфигом.
2. **Kalman Filter** для скрытой Fair Price:
   - Склеивает MicroPrice, cross-venue mid, OFI с динамической дисперсией.
   - `P_bid ≤ Kalman-mid ≤ P_ask`, сходимость за N шагов, устойчивость к пропускам.
   - Q / R калибруются через MLE на исторических данных.

#### II.2.7. «Высшая лига» (за флагом, с гейтами)

Каждая включается только после data threshold + sim calibration + shadow + paper.

1. **Multivariate Hawkes** — self-exciting point process; `α_ij/β_ij` дают причинно-следственные связи. O(1) рекуррентный инференс. Гейт: L3 или стабильный L2 с cancel-событиями; ≥ 30 дней; MLE с проверкой стабильности во времени. Использование: toxicity-фичи, поправка к P(Fill).
2. **Offline RL / Stochastic Control (CQL / IQL, не online PPO)** — оптимизация risk-adjusted PnL. Гейт: симулятор откалиброван на реальных fills; shadow ≥ 2 недели; **отдельный guardrail-контур** (max position, max loss, no-op fallback, OOD-detection).
3. **State-Space Models (S4 / Mamba)** — нативная работа с переменным Δt. Инференс — компактный RNN с памятью O(1). Гейт: 30+ дней; **residual analysis показывает, что деревья не берут структуру**. ONNX → ort/tract прототип, кастомный Rust-RNN для продакшна после проверки эквивалентности.
4. **Agent Fingerprinting / Game Theory** — HMM / clustering на интервалах прихода и «отпечатках» размеров. Использование: переключение тактики State Machine. Гейт: 30–60 дней на одной паре; стабильность кластеров на OOS; false-positive rate < порога; интерпретируемость.

#### II.2.8. Pipeline кодогенерации и train-serve skew

- **LightGBM/XGBoost → Rust**: плоский if/else; **golden test** Python ↔ Rust, tolerance ≤ 1e-6 на 10⁶ векторах; fixed-point golden test, если фичи в fixed-point.
- **EBM → Lookup Tables**: выровненные массивы, SIMD-lookup, golden test.
- **DeepLOB/S4/Mamba → ONNX → ort/tract**: PyTorch ↔ ONNX ↔ ort эквивалентность; fallback: расхождение > tolerance → модель не в прод.
- **Model registry**: версии, метрики, артефакты, **lineage** (dataset version + feature set hash + code commit). Без этого «hash конфига» — это хэш файла, а не генеалогия.
- **Experiment tracking** (MLflow / W&B) — воспроизводимость эксперимента через месяц.

#### II.2.9. Pipeline проверки моделей (шаги)

| Шаг | Модель | Контур | Гейт |
|---|---|---|---|
| 1 | Ridge + ElasticNet | Быстрый | Sharpe OOS > 0 после fees; Deflated Sharpe > 1; PBO < 0.3 |
| 2 | Huber / Logistic | Быстрый | Reliability diagram P(Fill); Huber ≤ Ridge по max DD |
| 3 | EBM (Lookup) | Быстрый/Средний | EBM ≥ Ridge по Sharpe OOS; golden test |
| 4 | Shallow LightGBM → Rust | Медленный | Mode accuracy OOS > baseline; монотонность OFI/VPIN |
| 5 | RLS / Kalman | Онлайн | Sharpe OOS не падает после 2 недель; Δw cap соблюдён |
| 6* | Hawkes | Фичи | λ(t) ≥ 0; стабильность α/β; улучшает P(Fill) |
| 7* | S4 / Mamba | Медленный | Residual analysis: деревья не берут; PyTorch ↔ Rust |
| 8* | Offline RL | Исполнение | Симулятор откалиброван; shadow ≥ 2 недели; max DD gate |
| 9* | Agent Fingerprinting | Тактика | Стабильность кластеров; FP < порога |

**Главное правило:** если шаг 1 не даёт стабильного плюса после fees и latency — шаги 3–9 не спасут.

#### II.2.10. Hyperparameter selection (новый подраздел)

Для каждой модели фиксирован **процесс выбора**, а не «defaults».

- **Ridge/ElasticNet**: `α`, `α₁/α₂` — через time-series CV (Purged WF), не random CV; VIF для фичей; стационарность проверена.
- **Huber**: `δ` — по MAD или quantile residual’ов; что считать outlier — фиксировано.
- **Logistic**: calibration — Platt или isotonic; выбор по Brier score / log-loss на OOS.
- **EBM**: bin edges — rolling или статические (фиксировано); shape stability по времени (CUSUM на shape).
- **LightGBM**: hyperparameter search через Purged WF; ranges фиксированы в конфиге.
- **RLS**: `λ` — фиксировано или адаптивное (конфиг).
- **Kalman**: `Q / R` — MLE на исторических данных.
- **Hawkes**: MLE, частота пере-калибровки фиксирована (например, раз в неделю).
- **S4/Mamba**: sequence length, state dimension, horizon — фиксированы в конфиге эксперимента.
- **RL**: offline data coverage, reward shaping (отдельная большая проблема — фиксирована в документе `docs/rl_reward.md`), offline evaluation через FQE/DR.
- **Agent FP**: число кластеров, features, distance metric — фиксированы.

#### II.2.11. Uncertainty quantification (новый подраздел)

Point estimate недостаточен для risk management.

- **Conformal prediction** для P(Fill) и Fair Value → интервалы с уровнем (90%, 95%).
- **Quantile regression** для хвостов (Huber/L1-loss уже есть, но не quantile-версия; добавляется).
- **State Machine использует интервал**, а не точку: при широком интервале — no-op или уменьшенный size.
- **Метрики**: coverage of prediction intervals, sharpness (средняя ширина), conditional coverage по режимам.

#### II.2.12. Drift detection — формально (новый подраздел)

- **CUSUM / Page-Hinkley** на residual’ах быстрого контура — с порогом и **автопереключением на baseline (Ridge)** при детекте.
- **ADWIN** на распределении фичей — для медленного контура.
- **Per-feature drift**: KS-test / Wasserstein на rolling-окнах.
- **Response policy** зафиксирована: alert → снижение size → переход на baseline → no-op. Не «просто алерт».

#### II.2.13. Adversarial robustness (новый подраздел)

- **Synthetic adversarial flow**: спуфинг-паттерны, fake icebergs, быстрые отмены → модель не должна давать экстремальных сигналов. Тест в CI.
- **Detection of being targeted**: если fill rate систематически выше в bad moments — конкурент знает про нас; alert + defensive posture.
- **Randomization как defense** — системная мера, не только «против детекта».
- **Robustness metric**: worst-case PnL на adversarial flow vs baseline.

### II.3. Pricing и fair value (`crates/pricing`)

#### II.3.1. Multi-level Microprice (новый)

- L1-only Стойков недостаточен. **Multi-level**: `MP = Σ w_i · P_i / Σ w_i`, веса `w_i` по глубине (L1:L2:L3 = 1 : 0.5 : 0.2 или выучены).
- **Time-decay веса**: старые уровни менее информативны; **время жизни уровня** — отдельный сигнал.
- **Cross-venue mid** как вход: если Binance mid ушёл раньше Bybit, локальный MP сдвигается до арбитражника.
- Инвариант: `P_bid ≤ MP ≤ P_ask`.
- **Валидация**: `IC(MP, mid_{t+h})` на h=10/50/250 мс, сравнение с `IC(mid, mid_{t+h})` — есть ли edge над mid.

#### II.3.2. OFI — определение и валидация (новый)

- **Определение фиксировано**: Cont–Kukanov–Stoikov L1 + расширение на L2/L3; альтернатива Integrated OFI через PCA — сравнивается в research, продакшн выбирает одно.
- **Cross-venue OFI**: OFI с ведущей площадки предсказывает локальный mid.
- **Валидация**: `IC(OFI, return_{t+h})`, сравнение с MP-only baseline.
- **Decay**: затухание по физическому времени с τ из калибровки.

#### II.3.3. Composition / fusion (новый)

- **Явная схема fusion**: MP + OFI + Kalman — Bayesian? Inverse-variance weighting? **Фиксировано в конфиге** с обоснованием в ADR.
- **Time-varying variance**: у MP и OFI разная дисперсия ошибки в разных режимах — веса зависят от σ.
- **α для OFI** — из II.2; если RLS — α часть быстрого контура.
- **Uncertainty** из II.2.11 передаётся в State Machine вместе с fair value.

#### II.3.4. GLFT-каркас

- Нет `T-t` артефакта; инвентарный cap `q_max` = pre-trade risk из III.3; fees в формулах; стабильный skew.
- Калибровка `κ`, `A`, `γ`, `σ`, `q_max`, fees — из данных; **OOS-проверка**.
- **Multi-level ladder** (см. II.4.3) — GLFT-L1 даёт центр, ladder распределяет объём.

#### II.3.5. Adverse-selection-поправка

- α-сигнал (краткосрочный дрейф) сдвигает котировки до токсичного потока.
- VPIN / mark-out (II.4.10) — триггеры.
- Штраф за ожидаемое adverse move вычитается из edge; `edge < 0` → не котировать.

#### II.3.6. P(Fill) — спецификация и калибровка (новый)

- **Что калибруется**: `P(fill | order rests at price)`, не `P(fill | signal)`.
- **Size-conditional**: P(fill) для 1 лота ≠ для 10 лотов при том же Q_ahead.
- **TIF-conditional**: GTC и IOC — разные модели.
- **Bayesian update**: если за N мс филла нет, posterior падает — текущая модель должна это отражать.
- **Calibration data**: real fills (paper/live) + simulator; **период и режим** фиксированы.
- **Метрика**: reliability diagram, Brier score, log-loss; **на OOS**, не in-sample.
- **Queue-aware**: `Q_ahead`, `Q_behind`, скорость выбывания.
- **Adverse bias**: fills чаще при движении против нас; calibration корректирует.

### II.4. Strategy и State Machine (`crates/strategy`)

#### II.4.1. Maker + Requote policy (новый — критично)

- **Правило**: requote только если `Δedge > cost_of_losing_queue + latency_cost`. **Cost of losing queue** выводится из Q_ahead, P(Fill) и adverse selection — не константа.
- **Минимальный интервал между requote** (иначе OTR-штрафы и «мигание»).
- **Асимметричный requote**: bid поднимается на росте OFI быстрее, чем ask опускается (adverse selection асимметричен).
- **Throttled requote под нагрузкой**: p99 latency растёт → requote реже.
- **Замена одной стороны** vs обеих: на проливах — только «слабая» сторона.
- **Backoff после reject**: post-only reject → exponential backoff, не мгновенный retry.

#### II.4.2. Order sizing (новый — критично)

- **Size = f(edge, variance, inventory, level_depth, P(Fill), OTR budget)**.
- **Cap на долю уровня**: не больше X% от Q_ask/Q_bid (иначе съедаем свой edge и выглядим как spoofing).
- **Kelly-like sizing** с поправкой на adverse selection: не «максимум при положительном edge», а «размер, при котором ruin probability < ε».
- **Асимметричный size**: на стороне, увеличивающей инвентарь — меньше; уменьшающей — больше.
- **Квантование по lot size** и остаток: перенос на следующий цикл без потери объёма.

#### II.4.3. Multi-level ladder (новый)

- **Распределение объёма по уровням**: обычно убывающее, но не экспоненциальное; параметры из калибровки.
- **Interaction между уровнями**: при исполнении внутреннего уровня — отменять внешний или оставлять? Зависит от сигнала; фиксировано правилом.
- **Ladder под inventory**: позиция длинная → bid-ladder тоньше, ask-ladder плотнее.
- **Аукционные / проливные режимы**: на аукционе ladder не ставить; на проливе — расширять до N уровней и сгущать на лучшем.

#### II.4.4. Inventory management (новый)

- **Inventory target**: обычно 0, но может быть смещён (например, +ε при положительном funding).
- **Inventory velocity**: с какой скоростью закрывать, не двигая цену.
- **Flatten timing**: если позиция не закрывается за N секунд — принудительный Taker IOC или market order с slippage cap.
- **Aging positions**: позиция старше T → reduce-only, старше T+Δ → flatten.
- **Cross-asset inventory**: суммарная beta-экспозиция в лимите.

#### II.4.5. Taker execution specifics (новый)

- **Slippage model**: price impact при захвате L1/L2/L3 — из данных, не константа.
- **Size для Taker**: IOC на 10 лотов ≠ IOC на 1 лот; если объём > L1, захватываем L2 по худшей цене.
- **IOC partial fill**: если исполнилось 50% — отменять, догонять по рынку, или выставлять лимит? Фиксированное правило.
- **Hidden / iceberg liquidity**: в реальности fill может быть больше, чем видно на L1; модель учитывает.
- **Fee tier**: Taker дороже; edge должен покрывать разницу.
- **Slippage cap**: максимальный допустимый slippage для IOC; иначе — no-op.

#### II.4.6. Toxicity Shield

- Триггеры: VPIN > порог, mark-out отрицательный, |OFI| > порог, Hawkes spike (если включён), скачок локальной волатильности, рост `ts_local − ts_exchange`.
- Действие: расширение спреда / no-op / уход в Flat.
- **Гистерезис** на выходе из Shield (иначе флаппинг).

#### II.4.7. Flat / flatten

- Reduce-only закрытие, затем пауза.
- **Emergency exit**: если book crossed, spread > X тиков, trade rate exploded → flatten + pause + alert.

#### II.4.8. Regime definitions (новый)

- **Ground truth для режима**: volatility percentile, volume percentile, spread, realized OFI variance, trade rate. **Явно фиксировано в `docs/regimes.md`**.
- **Число режимов**: 5–7 (low-vol, high-vol, trend, mean-revert, toxic, illiquid, auction), не 3.
- **Transition handling**: гистерезис по времени (minimum regime duration), minimum confidence.
- **Regime-specific parameters**: для каждого режима — свой γ в GLFT, spread multiplier, size multiplier.
- **Auction regime**: отдельная логика (не котировать или широкий спред).

#### II.4.9. Signal fusion и conflict handling (новый — критично)

- **Правило fusion**: fast — как prior для slow? slow — как gate? Формально в конфиге.
- **При конфликте fast (buy) vs slow (toxic)** — **risk-safe**: no-op или уменьшенный size.
- **Signal decay**: у каждого сигнала свой горизонт; сочетание 10-мс OFI с 500-мс LightGBM — не через сложение.
- **Weight schedule**: статические или адаптивные (по IC, по режиму) — фиксировано.
- **Signal portfolio**: несколько сигналов → один fair value shift; combination — equal-weight / IC-weighted / mean-variance.
- **Uncertainty**: если fast и slow уверены в разные стороны — OOD, no-op.
- **Fallback**: hash конфига не совпал → отказ старта (не тихий fallback); OOD-состояние → no-op.

#### II.4.10. Adverse selection feedback loop — mark-out (новый)

- **Post-trade mark-out**: для каждого fill считать `mid_{t+100ms} - fill_price` (bid: `mid - fill` должен быть > 0). Агрегировать → метрика.
- **Response policy**: отрицательный mark-out → widen spread, снизить size, уйти в Shield. Не только VPIN (VPIN шумный — критика Andersen–Bondarenko).
- **Per-level adverse selection**: L1 vs L2 — разная; фиксировано.
- **Alternative metrics**: Kyle’s lambda, effective spread — как дополнение.

#### II.4.11. Strategy-level risk limits (новый)

- **Intraday drawdown limit** на уровне стратегии: -2% за 30 мин → остановка.
- **Max holding time** per position.
- **Max trades/min и max cancels/min** — OTR-мониторинг в реальном времени.
- **Min time between orders** (cooldown после fill).
- **Strategy-level exposure**: суммарная beta-экспозиция.
- **Auction / halt handling**: что делает стратегия в halt / аукционе.

#### II.4.12. STP в стратегии (новый)

- STP-режим известен из I.0, но **стратегия должна его учитывать**:
  - `cancel-both`: не ставить bid+ask одновременно, если есть риск пересечения.
  - `cancel-oldest`: приоритизировать сторону с положительным edge.
  - `cancel-newest`: не котировать обе стороны при риске.

### II.5. Evaluation methodology (новый)

- **Target = mid-return**, **evaluation = PnL с fill model**. Разные домены — фиксировано явно (стандартная ошибка — обучать на mid и оценивать на mid).
- **Primary metrics**: Sharpe после fees + latency, PnL per trade, max DD.
- **Secondary**: IC, hit rate, fill-adjusted PnL, per-regime breakdown.
- **Benchmark**: из Этапа 0 (mid / VWAP / naive MM / external).
- **Statistical significance**: bootstrap / t-test; p > 0.05 → не считаем альфу.
- **Per-regime breakdown**: PnL / Sharpe по режимам (модель может быть хороша в среднем и ужасна в trend).
- **PBO**: формальный тест вместо «мы осторожны».
- **Capacity curve**: PnL vs size (из Part 3, но проектируется здесь).

### Acceptance criteria Этапа II (расширенные)

**Симулятор и zero skew:**

| Критерий | Порог |
|---|---|
| Replay fills determinism | бит-в-бит; across compiler versions |
| Look-ahead тест | 0 утечек на 30 днях |
| Train-serve skew (f64 vs fixed) | < 1e-6 |
| Golden test Python → Rust | < 1e-6 на 10⁶ |
| Purged WF gap | ≥ max(lookback, horizon) |
| PBO | < 0.3 |
| Deflated Sharpe | рассчитан, поправка применена |
| Симулятор vs paper fills | калибровка в пределах tolerance |
| Own-fills loop | инфраструктура работает |
| OTR в симуляторе | ≤ лимита |

**Быстрый контур:**

| Тест | Критерий |
|---|---|
| Ridge Sharpe OOS после fees | > 0; Deflated Sharpe > 1 |
| Huber max DD ≤ Ridge | на OOS |
| Logistic P(Fill) calibration | reliability diagram на OOS |
| SIMD-инференс | < 50 нс; fallback AVX-512→AVX2→SSE |
| Нет exp/ln/pow | статический анализ + профиль |
| Zero-alloc | counting allocator |
| Стационарность фичей | ADF/PP пройдены |

**Медленный контур:**

| Тест | Критерий |
|---|---|
| EBM lookup golden | < 1e-6 |
| EBM ≥ Ridge по Sharpe | на OOS |
| LightGBM mode accuracy | > baseline на OOS |
| Монотонность OFI/VPIN | constraints соблюдены |
| Кодогенерация ↔ Python | golden test |
| Model registry + lineage | hash dataset + feature set + commit |

**Адаптивный контур:**

| Тест | Критерий |
|---|---|
| RLS Δw cap | соблюдён |
| Kalman bounded | P_bid ≤ Kalman-mid ≤ P_ask |
| Sharpe OOS через 2 недели | не падает |
| Kalman сходимость | за N шагов, устойчив к пропускам |

**Uncertainty / drift / adversarial (новое):**

| Тест | Критерий |
|---|---|
| Conformal coverage | ≥ nominal level (90/95%) |
| CUSUM drift detection | детект на синтетическом сдвиге; автопереключение на Ridge |
| ADWIN на фичах | alert на shift |
| Adversarial flow test | модель не даёт экстремальных сигналов |
| Targeted detection | alert при систематическом adverse fill rate |

**Pricing:**

| Тест | Критерий |
|---|---|
| Multi-level Microprice bounded | P_bid ≤ MP ≤ P_ask (proptest) |
| IC(MP, mid_{t+h}) > IC(mid, mid_{t+h}) | на OOS |
| OFI known-answer | buy market → OFI > 0; cancel bid → OFI < 0 |
| Cross-venue OFI IC | выше baseline |
| Fusion schema | зафиксирована в ADR |
| GLFT монотонность | по q и σ |
| GLFT cap q_max | котировка исчезает при \|q\| → q_max |
| OOS-калибровка GLFT | ошибка предсказания интенсивности ниже baseline |

**P(Fill):**

| Тест | Критерий |
|---|---|
| Size-conditional | calibration по размерам |
| TIF-conditional | GTC ≠ IOC модели |
| Bayesian update | posterior падает без филла |
| Пределы | → 1 при Q_ahead → 0; → 0 при → ∞ |
| Adverse bias | доля fills против нас ≥ 0.5 в калиброванном симуляторе |

**Strategy (новое):**

| Тест | Критерий |
|---|---|
| Requote policy | cost_of_losing_queue > 0; минимальный интервал; асимметрия |
| Order sizing | cap на долю уровня; ruin prob < ε |
| Multi-level ladder | распределение объёма; interaction правила |
| Inventory velocity | flatten timing; aging; cross-asset |
| Taker slippage | модель из данных; cap |
| IOC partial fill | правило зафиксировано |
| Mark-out feedback | метрика и response policy |
| Regime definitions | ground truth в docs/regimes.md; ≥ 5 режимов |
| Signal fusion | ADR; conflict handling risk-safe |
| Strategy-level risk | drawdown / holding / OTR / cooldown |
| STP в стратегии | учтён для cancel-both/oldest/newest |
| Гистерезис SM | 0 переключений чаще интервала |
| Toxicity Shield trigger | детерминированный переход, лог с причиной |
| Reduce-only | proptest: никогда не открывается противоположная позиция |
| Sensitivity к rebate | PnL не «живёт» только за счёт рибейта |
| Fallback при несовпадении hash | отказ старта |

**«Высшая лига» (при флаге):**

| Тест | Критерий |
|---|---|
| Hawkes λ(t) ≥ 0 | 10⁶ событий |
| Hawkes возврат к baseline | без взрыва |
| S4/Mamba PyTorch ↔ Rust | < 1e-5 |
| S4 residual analysis | деревья не берут структуру (обоснование) |
| RL offline ≤ baseline max DD | на OOS |
| RL no-op fallback при OOD | срабатывает |
| RL shadow ≥ 2 недели | перед paper |
| Agent FP стабильность | на OOS |
| Agent FP false-positive | < порога |

**Evaluation methodology:**

| Тест | Критерий |
|---|---|
| Target vs evaluation домены | target = mid-return, eval = PnL — зафиксировано |
| Benchmark | ≥ 3 baseline |
| Statistical significance | bootstrap p < 0.05 |
| Per-regime breakdown | таблица по режимам |
| PBO | < 0.3 |
| Capacity curve | построена |

**Закрытые нюансы Этапа II:** распределения латентности, queue reset, adverse selection, cancel/fill race, rejects, funding/fee округление, look-ahead, train-serve skew, rolling-нормализация, стационарность, эмбарго, Deflated Sharpe, PBO, иерархия ML, кодогенерация + golden test, model registry + lineage, отказ от online RL в v1, Hawkes/S4/RL/Agent за флагами, без exp/ln/pow на hot path, версионирование конфигов, OOS-калибровка GLFT, sensitivity к rebate, reduce-only, гистерезис, рандомизация, reconciliation, **multi-level Microprice**, **cross-venue OFI**, **composition schema**, **P(Fill) size/TIF-conditional**, **requote policy**, **order sizing**, **multi-level ladder**, **inventory management**, **taker specifics**, **mark-out feedback**, **regime definitions**, **signal fusion + conflict**, **strategy-level risk**, **STP в стратегии**, **uncertainty quantification**, **CUSUM/ADWIN drift**, **adversarial tests**, **hyperparameter selection process**, **evaluation methodology (PnL-домен, benchmark, significance, per-regime, PBO)**, **own-fills loop**, **synthetic data для стрессов**.

## Этап III. Survival: рантайм, риск, ops, deployment, governance, economics

**Цель:** выжить в реальном железе, сети и авариях; выйти в бой обратимыми шагами; уметь управлять системой, когда ключевой человек уходит; измерять экономику, а не верить в неё.

### III.1. Физика Rust-рантайма (`crates/live-runner`)

- `panic = "abort"`, pinned toolchain, `rust-toolchain.toml`, **deterministic builds**.
- **mimalloc / jemalloc**; **0 аллокаций и 0 `format!`/`log!` на hot path** (counting allocator + criterion/iai в CI).
- **Thread-per-Core**: isolcpus, nohz_full, отключение C-states, huge pages, NUMA-локальность, IRQ affinity.
- **SPSC ring buffers** с acquire/release (не seq_cst); busy-polling без tokio.
- **Размер стека потоков** задан явно.
- Раздельные TCP/TLS market data / order entry, **TLS session resumption**.
- **`HashMap`/`BTreeMap` на hot path запрещены**; lookup по цене — прямой индекс.
- **Отдельный поток для медленного контура** (LightGBM/EBM) и **опциональный поток для S4/Mamba/ONNX** — не блокируют tick-level.
- **SIMD fallback**: AVX-512 → AVX2 → SSE — graceful degradation, benchmark на каждом.
- **NUMA-aware allocation** для книги и ring-буферов.
- **CPU throttling detection**: cloud noisy neighbors → busy-polling деградирует; мониторится.
- **Memory leak detection** в долгом прогоне (valgrind / heaptrack на staging).
- **Clock skew между потоками** — мониторится (совместно с I.1).

### III.2. Order Lifecycle & OMS

- **Гонки ack/fill/cancel**: cancel отправлен → fill → cancel ack — корректная склейка.
- **Idempotency через clOrdId**; таймаут отправки → безопасный повтор с тем же clOrdId.
- **Partial fills** инкрементально; dedup по tradeId при реконнекте.
- **Post-trade rejects** (margin и т.п.) после ack — обрабатываются.
- **Cancel-all ≠ 0**, пока не подтверждено.
- **Property-based тесты OMS**: позиция = сумма fills; нет двух активных с одним clOrdId; cancel после fill не меняет позицию.
- **Post-only reject → backoff**: exponential, не мгновенный retry (связано с II.4.1).
- **STP awareness**: OMS знает STP-режим, стратегия его учитывает (II.4.12).

### III.3. Эшелонированный риск + стресс-тесты

#### III.3.1. Первый рубеж — в order path

- max order size, position, notional, open orders, price collar от mid, stale-book, margin/available balance, token bucket на отправку.
- **Strategy-level limits** (из II.4.11): intraday drawdown, max holding time, max trades/cancels per minute, min time between orders, cooldown после fill.

#### III.3.2. Второй рубеж — независимый процесс

- **Watchdog-супервизор** с собственным REST-фолбэком (cancel_all + flatten) при зависании / потере связи.
- **Kill-switch** идемпотентен, **fire drills раз в неделю**.
- **Drawdown-based kill switch** (новое): не только «max loss за день», но и **скорость drawdown** — если -2% за 30 секунд → стоп, даже если дневной лимит не достигнут.
- **Emergency exit**: book crossed, spread > X тиков, trade rate exploded → flatten + pause + alert.

#### III.3.3. Stress testing и scenario analysis (новое)

- **Исторические стрессы**: 2020-03 (COVID crash), 2022-05 (LUNA), 2022-11 (FTX) — прогнать стратегию на реальных данных, посмотреть, что было бы.
- **Синтетические сценарии**: flash crash, exchange halt, network partition, API change, funding spike, stablecoin depeg (если крипта).
- **Monte Carlo** на параметрах (latency, fill probability, adverse bias) — распределение PnL, а не точка.
- **VaR / CVaR** на intraday горизонте — распределение, а не «max loss».
- **Correlation stress**: при стрессе корреляции → 1; лимиты должны учитывать, что «независимые» позиции становятся одной.
- **Liquidity stress**: что если стакан исчез и позицию не закрыть? Slippage-модель для экстремальных условий.
- **Scenario results** — в `docs/stress_scenarios.md` с обновлением при каждой смене режима.

#### III.3.4. Risk-метрики в проде (новое)

- **Real-time VaR / CVaR** (rolling, на intraday окне).
- **Drawdown velocity** — м/с, не только абсолют.
- **Exposure по инструментам / биржам / контурам**.
- **Beta-экспозиция** (cross-asset, если применимо).
- **Margin utilization** — % от доступного.
- **Correlation matrix** — rolling, alert при аномалии.
- **Stablecoin depeg** (если крипта) — alert при отклонении > порога.

#### III.3.5. Crash recovery и reconciliation

- **Reconciliation**: фоновая сверка open orders / position с REST; расхождение → alert + flatten.
- **Crash recovery**: после падения — reconcile с биржей, не «продолжить из памяти».
- **Graceful shutdown**: cancel all → flatten → close, не `kill -9`.
- **RL-guardrail** (если II.2.7.2 включён): отдельные max position / max loss для RL; no-op fallback при OOD.

### III.4. Ops, наблюдаемость, deployment, DR, комплаенс

#### III.4.1. Observability stack (новое)

- **Prometheus + Grafana** — метрики; **OpenTelemetry tracing** — распределённые трейсы (tick → decision → order → fill).
- **Дашборды**: latency (p50/p99/p999 по стадиям), throughput, error rate, OTR, PnL attribution, model drift, Hawkes λ(t), agent clusters, drawdown velocity.
- **Structured logs** — не `println!`, а JSON с trace_id.
- **Alerting policy** (новое): кто получает, когда, как эскалируется; severity levels (P0/P1/P2); дедупликация; runbook link в каждом алерте.

#### III.4.2. Deployment strategy (новое)

- **Blue-green / canary** — выкатка без остановки; canary на 1% трафика, потом 10%, потом 100%.
- **Feature flags** для стратегий и моделей — включение/выключение без рестарта.
- **Shadow mode** — новая версия рядом со старой на тех же данных, без ордеров.
- **Rollback** — автоматический при деградации метрик; детерминированный, потому что builds reproducible.

#### III.4.3. Secrets management (новое)

- **Vault / AWS Secrets Manager** — не «не в репо», а управляемый store с audit log.
- **Ротация без даунтайма** — процесс, не принцип: dual-key период, автоматическая ротация.
- **Least privilege** — отдельные ключи read/trade/admin, отдельные на биржу.
- **IP whitelist** — на бирже, мониторинг попыток с неразрешённых IP.

#### III.4.4. Model monitoring (новое)

- **Drift фичей** (CUSUM / ADWIN из II.2.12) — в live.
- **Reliability diagram P(Fill) в live** — сравнение с калибровкой.
- **Распределение режимов из LightGBM** — не коллапсирует ли в один.
- **Hawkes λ(t) в live vs калибровка** — bounds.
- **Agent FP стабильность кластеров** — не коллапсируют ли.
- **Conformal coverage** — реальный coverage интервалов vs nominal.
- **Model registry linkage** — какая версия модели сейчас в проде, какая версия данных.

#### III.4.5. Runbooks (расширенные)

- «стакан рассинхронизирован»
- «позиция не сходится»
- «429 шквал»
- «ключ отозван»
- «watchdog сработал»
- «RL выдал OOD-действие»
- «Hawkes взорвался»
- «drift модели»
- **«flash crash»** (новое)
- **«exchange halt»** (новое)
- **«FTX-подобное»** (новое) — как снимать экспозицию с биржи
- **«stablecoin depeg»** (новое)
- **«correlation → 1»** (новое)
- **«clock skew растёт»** (новое)

Каждый runbook: триггер, диагностика, действие, эскалация, post-mortem шаблон.

#### III.4.6. Incident response (новое)

- **On-call rotation** — кто дежурит, как эскалируется.
- **Severity levels**: P0 (деньги теряются / система down), P1 (деградация), P2 (аномалия).
- **Post-mortem culture** — blameless, RCA, action items с владельцами и датами.
- **Incident log** — что случилось, что делали, что изменили.

#### III.4.7. Config validation и versioning

- На старте: символ, тики, лимиты, ключи, версии фиче-сета, **hash всех модельных конфигов**.
- **Config versioning** — каждая версия конфига в git; в проде — hash + commit.
- **Несовпадение hash** → отказ старта, не тихий fallback.

#### III.4.8. Backup / restore (новое)

- Конфиги, модели, feature store — backup с восстановлением.
- **DVC / lakeFS** — данные версионированы; восстановление датасета на любую дату.
- **Model artifacts** — версии в registry с lineage.

#### III.4.9. DR / Failover

- Резервный VPS в другом AZ; синхронизация часов, состояния, ключей.
- **Runbook переключения** с явным владельцем решения (не «кто-нибудь»).
- **Failover test** — регулярно, не «когда случится».
- **Split-brain protection** — не запускать два инстанса одновременно.

#### III.4.10. Chaos в CI (расширенный)

- Задержки, разрывы, reject’ы, рассинхрон.
- **Инъекция OOD-состояний** для RL / Agent.
- **Network-level fault injection** (`tc netem`) — latency / jitter / loss.
- **Clock skew injection** — проверить, что ts_local не ломает replay.

#### III.4.11. Compliance

- **RTS 6 self-assessment** (если EU), annual testing.
- **OTR-мониторинг** на реальном трафике.
- **Data licensing** — использование данных биржи для обучения моделей.
- **Tax / accounting** — учёт сделок, funding, rebates; влияет на выбор юрисдикции.
- **IP protection** — защита альфы (код, модели, параметры); NDA, доступ.

### III.5. Rollout с автоматическими гейтами

1. **Shadow mode** на боевом потоке — сверка фичей/сигналов, включая все контуры (fast / slow / adaptive / higher league). Без ордеров.
2. **Paper с реалистичной латентностью** — не мгновенный fill.
3. **1 лот 3–5 дней** — калибровка queue depletion и реальной latency отправки.
4. **Объём, сопоставимый с типичным уровнем стакана** — калибровка adverse selection.
5. **Масштабирование** со **стоп-гейтами**: PnL, max DD, fill rate, reject rate, p99 latency → **auto-rollback**.
6. **Capacity / alpha decay**: измерять, на каком объёме альфа умирает; sensitivity к fee tier/rebate.
7. **Поэтапное включение «высшей лиги»** — по одному флагу за раз:
   - Hawkes → shadow ≥ 2 недели → paper → canary.
   - S4/Mamba → то же.
   - Offline RL → то же + guardrail проверен в chaos.
   - Agent Fingerprinting → то же + стабильность кластеров в live.

**Гейты на каждом шаге** — таблица в `docs/rollout_gates.md`, с конкретными числами и владельцем решения о переходе.

### III.6. Governance и process (новое)

#### III.6.1. ADR (Architecture Decision Records)

- Почему GLFT, а не AS.
- Почему offline RL, а не online.
- Почему S4/Mamba только при residual analysis.
- Почему такая fusion-схема сигналов.
- Почему такие regime definitions.
- Без ADR через год никто не помнит, почему так — и «улучшения» ломают систему.

#### III.6.2. Research → prod pipeline

- Как идея проходит от notebook до прода: гейты, артефакты, approvals.
- **Research repo** и **prod repo** — синхронизированы через feature store и model registry.
- **Approval process**: кто подписывает переход в paper / live.
- **Rollback plan** для каждой модели.

#### III.6.3. Model governance

- **Model registry**: версия, метрики, lineage (dataset + feature set + code commit), владелец.
- **Кто утверждает изменения модели** — не «команда», а конкретный человек.
- **Retraining schedule**: по календарю / по drift / по PnL — фиксировано.
- **Experiment tracking** (MLflow / W&B) — воспроизводимость.

#### III.6.4. Change management

- Как менять параметры в проде без остановки — feature flags + audit log.
- **Audit log**: кто, когда, что изменил; откат.
- **A/B testing framework**: shadow + canary + статистика значимости.

#### III.6.5. Bus factor и onboarding (новое)

- **Bus factor** ≥ 2 на каждую критическую подсистему (данные, OMS, риск, модели).
- **Onboarding за неделю**: документация architecture, data flow, model cards, runbooks.
- **Cross-training**: ротация on-call между членами команды.
- **Documentation**: не только runbook, но и architecture, data flow, model cards.

### III.7. Economics & capacity (новое)

#### III.7.1. Capacity curve

- PnL vs size (1 / 5 / 10 / 50 лотов) — **измеряется**, не предполагается.
- Точка, где альфа умирает — фиксирована, служит лимитом размера.
- Sensitivity к fee tier / rebate — если PnL жив только за счёт рибейта, это не альфа.

#### III.7.2. Capital efficiency

- Сколько капитала на 1 лот, на 10 лотов.
- ROI на капитал (не только PnL).
- **Opportunity cost** — что если капитал в другом месте.

#### III.7.3. Benchmark (из Этапа 0)

- Регулярное сравнение с baseline: mid, VWAP, naive MM, external.
- **Sharpe vs Sortino vs Calmar** — какие главные для HFT MM (обычно Sharpe + Calmar, но зависит от стратегии).
- **Отчёт по benchmark** — еженедельно.

#### III.7.4. PnL attribution (расширенный)

- **По контурам**: fast / slow / adaptive / higher league — сколько вносит каждый.
- **По инструментам** (если несколько).
- **По режимам** (low-vol / high-vol / trend / toxic) — где альфа, где убыток.
- **По компонентам**: alpha / execution / fees / funding / slippage.
- **Регулярный отчёт** — ежедневно + еженедельно.

#### III.7.5. Fee tier optimization

- Как быстро достигается следующий тир по объёму.
- Стоит ли гнать объём ради тира (кривая «объём → rebate» vs «объём → adverse selection»).
- **Пересчёт при смене программы** — биржа может поменять правила.

### Acceptance criteria Этапа III

| Критерий | Порог |
|---|---|
| Аллокации на hot path live | 0 |
| Регрессия latency в CI | > X% блокирует мерж |
| End-to-end latency в проде | в пределах budgets.md |
| OMS property-тесты | 10⁵ кейсов без падений |
| Fire drill kill-switch | успех, время реакции зафиксировано |
| Drawdown kill switch | срабатывает на синтетическом drawdown |
| Reconciliation расхождение | 0 за сутки |
| Paper vs live fills | калибровка в пределах tolerance |
| Own-fills loop | обновление калибровки работает |
| Stress scenarios | прогнаны, результаты в docs |
| VaR / CVaR | рассчитываются, alert настроен |
| Correlation stress | alert при аномалии |
| Model drift alert | настроен и протестирован |
| CUSUM / ADWIN | срабатывают на синтетике |
| Conformal coverage | ≥ nominal level |
| RL OOD fallback | срабатывает в chaos-тесте |
| Hawkes stability в live | λ(t) в bounds калибровки |
| Agent FP stability в live | кластеры не коллапсируют |
| Deployment | blue-green / canary проверены |
| Secrets rotation | работает без даунтайма |
| Observability | Prometheus + Grafana + tracing в проде |
| Alerting policy | severity levels, эскалация, дедуп |
| Runbooks | ≥ 14 сценариев (включая stress) |
| Incident response | on-call rotation, post-mortem шаблон |
| Backup / restore | протестирован |
| DR failover | протестирован, split-brain защищён |
| Config validation | hash всех модельных конфигов |
| ADR | ≥ 5 записей (GLFT, RL, S4, fusion, regimes) |
| Model registry | lineage полный |
| Bus factor | ≥ 2 на критическую подсистему |
| Capacity curve | построена |
| Benchmark отчёт | еженедельно |
| PnL attribution | по контурам / инструментам / режимам |
| Fee tier optimization | кривая объём → rebate vs adverse |
| Стоп-гейты rollout | настроены, проверены |
| Поэтапное включение высшей лиги | по одному флагу, с gates |

**Закрытые нюансы Этапа III:** OMS-гонки, clOrdId idempotency, partial fills, post-trade rejects, cancel-all ≠ 0, pre-trade risk в order path, strategy-level risk limits, watchdog отдельным процессом, kill-switch drills, **drawdown kill switch (скорость)**, **stress testing (исторические + синтетические + Monte Carlo)**, **VaR / CVaR**, **correlation stress**, **liquidity stress**, reconciliation, crash recovery, graceful shutdown, secrets/rotation, **Vault / Secrets Manager**, **blue-green / canary**, **feature flags**, **Prometheus / Grafana / tracing**, **alerting policy**, **incident response**, **post-mortem culture**, DR/failover, **split-brain protection**, chaos, compliance, PnL attribution (расширенный), stale-book, **capacity curve**, **capital efficiency**, **benchmark**, **fee tier optimization**, стоп-гейты, **model monitoring и drift alerts**, **RL guardrails**, **поэтапное включение высшей лиги**, **ADR**, **research→prod pipeline**, **model governance**, **change management**, **bus factor**, **onboarding**, **backup/restore**, **DVC/lakeFS**.

---

## Сводная таблица: что закрыто по сравнению с v2.2

| Пробел v2.2 | Где закрыт в v3.0 |
|---|---|
| Нет числовых бюджетов | **Этап 0.2 (budgets.md)** |
| Нет multi-venue / reference price | **I.2** |
| Нет data versioning / lineage | **I.1** |
| Нет replay determinism across compilers | **I.4** |
| Нет clock skew между потоками | **I.1, III.1** |
| Нет deterministic builds | **I.4, III.1** |
| Нет network-level fault injection | **I.4, III.4.10** |
| Нет NUMA-aware allocation | **I.3, III.1** |
| Нет SIMD fallback | **I.4, II.2.4, III.1** |
| Нет memory leak detection | **I.4, III.1** |
| Нет CPU throttling detection | **I.4, III.1** |
| Нет own-fills loop как инфраструктуры | **II.1** |
| Нет synthetic data для стрессов | **II.1, III.3.3** |
| Нет multi-level Microprice | **II.3.1** |
| Нет cross-venue OFI | **II.2.2, II.3.2** |
| Нет OFI определения и валидации | **II.3.2** |
| Нет fusion schema | **II.3.3, II.4.9** |
| Нет P(Fill) спецификации | **II.3.6** |
| Нет requote policy | **II.4.1** |
| Нет order sizing | **II.4.2** |
| Нет multi-level ladder | **II.4.3** |
| Нет inventory management | **II.4.4** |
| Нет taker specifics | **II.4.5** |
| Нет mark-out feedback loop | **II.4.10** |
| Нет regime definitions | **II.4.8** |
| Нет signal fusion / conflict handling | **II.4.9** |
| Нет strategy-level risk limits | **II.4.11, III.3.1** |
| Нет STP в стратегии | **II.4.12** |
| Нет uncertainty quantification | **II.2.11** |
| Нет formal drift detection (CUSUM/ADWIN) | **II.2.12, III.4.4** |
| Нет adversarial robustness | **II.2.13** |
| Нет hyperparameter selection process | **II.2.10** |
| Нет evaluation methodology (PnL-домен) | **II.5** |
| Нет PBO | **II.2.3, II.5** |
| Нет statistical significance | **II.2.3, II.5** |
| Нет per-regime breakdown | **II.5** |
| Нет drawdown kill switch (скорость) | **III.3.2** |
| Нет stress testing | **III.3.3** |
| Нет VaR / CVaR | **III.3.4** |
| Нет correlation stress | **III.3.4** |
| Нет liquidity stress | **III.3.3** |
| Нет deployment strategy | **III.4.2** |
| Нет secrets management | **III.4.3** |
| Нет observability stack | **III.4.1** |
| Нет alerting policy | **III.4.1** |
| Нет incident response | **III.4.6** |
| Нет backup/restore | **III.4.8** |
| Нет split-brain protection | **III.4.9** |
| Нет ADR | **III.6.1** |
| Нет research→prod pipeline | **III.6.2** |
| Нет model governance | **III.6.3** |
| Нет change management | **III.6.4** |
| Нет bus factor / onboarding | **III.6.5** |
| Нет capacity curve | **III.7.1** |
| Нет capital efficiency | **III.7.2** |
| Нет benchmark отчёта | **III.7.3** |
| Нет PnL attribution по контурам/режимам | **III.7.4** |
| Нет fee tier optimization | **III.7.5** |

---

## С чего начинаем завтра (первые PR)

**PR №1 — Ground Truth skeleton:**

1. `docs/venue.md` (I.0) + `docs/budgets.md` (0.2) + `docs/acceptance.md`.
2. Cargo Workspace + `crates/core`: FixedPoint, плоский OrderBook, proptest, counting allocator, criterion/iai, replay-determinism (включая cross-compiler).
3. `crates/venue` trait — заглушка для multi-venue.

**PR №2 — Recorder v0 + Replay-validator** (I.1): fixed-width binary, CRC, gap-маркеры, dedup, data quality metrics, data lineage.

**PR №3 — Multi-venue feed v0** (I.2): вторая биржа, reference price, time-sync manager.

**PR №4 — Симулятор v0** (II.1): распределения латентности, queue model, adverse selection, replay determinism.

**PR №5 — `crates/alpha` baseline (шаг 1 pipeline):**

- Ridge + ElasticNet на OFI/Imbalance;
- Golden test Python ↔ Rust;
- Purged WF + Deflated Sharpe + PBO + bootstrap;
- **Гейт: если Ridge не даёт Sharpe OOS > 0 после fees — не идём дальше, разбираемся с фичами/данными.**

**PR №6 — Huber + Logistic (шаг 2):** устойчивость + P(Fill) calibration на OOS.

**PR №7 — EBM Lookup Tables (шаг 3)** с golden test.

**PR №8 — Shallow LightGBM → Rust (шаг 4)** с кодогенерацией + golden test + model registry.

**PR №9 — RLS/Kalman (шаг 5)** — только если PR №5–8 дали устойчивый плюс.

**PR №10 — `crates/pricing` baseline:**

- Multi-level Microprice;
- OFI (определение зафиксировано);
- Fusion schema (в ADR);
- GLFT + OOS-калибровка;
- P(Fill) size/TIF-conditional;
- Uncertainty quantification (conformal).

**PR №11 — `crates/strategy` baseline:**

- Requote policy (cost_of_losing_queue);
- Order sizing (cap на долю уровня);
- Multi-level ladder;
- Inventory management (velocity, flatten timing);
- Taker specifics (slippage model);
- Mark-out feedback;
- Regime definitions (5–7);
- Signal fusion + conflict handling;
- Strategy-level risk limits;
- STP awareness;
- State Machine с гистерезисом.

**PR №12 — Risk & stress testing:**

- Drawdown kill switch (скорость);
- Stress scenarios (исторические + синтетические);
- VaR/CVaR;
- Correlation stress;
- Liquidity stress.

**PR №13 — Ops & deployment:**

- Prometheus + Grafana + tracing;
- Alerting policy;
- Runbooks (≥ 14 сценариев);
- Blue-green / canary;
- Secrets management (Vault);
- Backup/restore.

**PR №14 — Governance & economics:**

- ADR (≥ 5 записей);
- Research → prod pipeline;
- Model registry + lineage;
- Capacity curve;
- Benchmark отчёт;
- PnL attribution по контурам/режимам.

**«Высшая лига» — отдельные ветки, не в первых PR:**

- Hawkes — после L3/стабильного L2 и 30 дней; residual analysis.
- S4/Mamba — только если residual analysis покажет, что деревья не берут.
- Offline RL — после калибровки симулятора на реальных fills + guardrail в chaos.
- Agent Fingerprinting — после 30–60 дней на одной паре + стабильность кластеров.

Каждый — свой shadow ≥ 2 недели + paper + canary + auto-rollback.

## Резюме v3.0

**Три этапа = три уровня истины:**

1. **Ground Truth** — правила игры, числовые бюджеты, данные, ядро, multi-venue, воспроизводимость.
2. **Truth Engine** — симулятор, фичи, ML-контуры с fusion и conflict handling, pricing с multi-level Microprice и P(Fill), стратегия с requote / sizing / ladder / inventory / taker / mark-out / regimes / strategy-level risk / STP.
3. **Survival** — runtime с deployment/observability/secrets, риск с stress testing и drawdown kill switch, ops с incident response и DR, governance с ADR и bus factor, economics с capacity curve и benchmark.

**Что закрыто:** все пробелы из gap-анализа — числовые бюджеты, multi-venue, uncertainty, drift, adversarial, requote, sizing, ladder, inventory, taker, mark-out, regimes, fusion, strategy-level risk, stress testing, VaR/CVaR, deployment, secrets, observability, alerting, incident response, ADR, research→prod, model governance, change management, bus factor, capacity curve, benchmark, PnL attribution, fee tier optimization.

**Главные правила, зафиксированные в плане:**

- Без стабильного плюса Ridge после fees и latency сложные модели не спасут.
- Target = mid-return, evaluation = PnL — разные домены, фиксировано.
- Каждая модель — с измеримыми тестами и точкой выхода из эксплуатации.
- Каждый rollout — обратимый, с auto-rollback.
- Каждое архитектурное решение — в ADR.
- Каждая критическая подсистема — с bus factor ≥ 2.