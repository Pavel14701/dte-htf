# Числовые бюджеты (Этап 0.2)

Дата: 2026-12-07. Площадка: Bybit (AWS Tokyo `apne1-az4` с 12.11.2026), BTCUSDT+ETHUSDT, капитал $10–50k.
Все числа — **контракт проекта**: регрессия сверх бюджета блокирует мерж (CI-гейт Этапа I/III). Пересмотр — только через PR с обоснованием.

## 1. Сводная таблица

| Бюджет | Что фиксируем | Значение |
|---|---|---|
| **Latency end-to-end** | `wire → parser → book → feature → decision → wire` | локальный конвейер p50 < **400 мкс**, p99 < **2 мс**; тик→ордер на wire (вкл. сеть, same-AZ) p50 < **1.5 мс**, p99 < **5 мс** |
| **Latency per-stage (criterion mean; p99-гейт — Stage III)** | parser (JSON→events: **Bybit parse+map delta-30 = 7.8 мкс**, снапшот-100 = 24 мкс — budget 250 мкс ✅ ×32) / poll / apply_delta / feature / fast-model / order-send | parser **≤ 250 мкс** на батч delta L50; **poll ≤ 200 нс mean** (двиг `FeedItem` 568 B из фида; замер synthetic ~101 нс); apply_delta: hit-path **≤ 30 нс/op**, worst-path (shift/evict) **≤ 100 нс/op**, inline-событие (16 updates) **≤ 1 мкс**, полный батч L50 (100 updates, все worst-пути) **≤ 10 мкс**; feature **≤ 100 мкс**; fast-model инференс **< 50 нс**; build+send **≤ 200 мкс**; **record (PR 2a)** ≤ **2 мкс/событие mean** (encode+буферизованный I/O+счётчики); **replay inline decode+apply (PR 2b)** ≤ **500 нс/событие mean**, **Replace-снапшот (400 уровней) ≤ 25 мкс**. **Статус метрики**: criterion bench_function даёт mean/median/stddev, НЕ p99 — гейты ниже сформулированы на mean; настоящий per-tick p99-гейт появляется с рантаймом (Stage III: hw-таймеры + HDR-histogram в live), не раньше |
| **Memory** | стакан(ы) + фичи + модели + буферы + ring buffers | RSS < **1 GB**; модели < **100 MB**; raw-буфер записи < 512 MB (backpressure → gap-маркер) |
| **CPU** | ядра под busy-polling | **4 vCPU** (AWS c7i.xlarge или эквивалент): 2 ядра hot path (feed+book / strategy+OMS), 1 медленный контур, 1 система/логгинг. Fallback: если cloud даёт 2 — стратегия в shadow-only до апгрейда |
| **Disk** | raw + Parquet на день; дни в hot | raw-бюджет ≤ **30 GB/день** (2 символа, L50/L200 + trades), zstd ≤ **10 GB/день**; hot = **30 дней** (≤ 300 GB); cold — S3/лента по цене фиксирована в cost |
| **Network** | Mbps на market data / order entry | market data < **50 Mbps** avg (пик < 100); order entry < 1 Mbps |
| **Cost ($)** | VPS + данные + комиссии + резерв | инфраструктура ≤ **$300/мес**: VPS ~$160 (c7i.xlarge ~4 vCPU/8GB, spot не использовать), storage ~$50, мониторинг ~$20, резерв/прочее ~$70. Комиссионный burn при целевом объёме: $1.8k/мес @ $10M (VIP0) → ≤ $0 при MM-программе; бюджет этапа paper+1 лот: ≤ **$500/мес** total |
| **Capital efficiency** | капитал на 1 лот / на 10 лотов; ROI | 1 BTC-лот (0.001 BTC ≈ $48 notional @ $47.7k) = **$10 маржи** (при 5×); ladder 10 лотов = $100 маржи; максимум позиции (self-cap $150k notional) = **$30k маржи** = 60% капитала $50k; ROI считаем на весь выделенный капитал, не на маржу |

## 2. Обоснования (почему такие числа)

- **Latency**: Bybit пуш L50 = 20 мс, наш бюджет на полный локальный конвейер 400 мкc p50 = 2% пуш-интервала: успеваем на каждый тик. p99 2 мс локально + RTT same-AZ Tokyo 0.2–0.5 мс даёт p99 тик→wire ≤ 5 мс — это потолок для requote-цикла (1/пуш-интервал). Лучше не «спускаем», пока Ridge-гейт не пройден.
- **apply_delta пересчитан (2026-12-07, вторая итерация после ревью)**: замер criterion — hit-path ~11.5–12 нс/op, worst-path (два сдвига окна, steady state) ~43 нс/op. Бюджеты: hit ≤ **30 нс** (запас ×2.5), worst ≤ **100 нс** (запас ×2.3), inline ≤ 1 мкс, L50-батч ≤ 10 мкс (запас ×2.3). **Принцип гейтов**: запас ≥ ×2 — ловит регрессию вдвое, терпит шум shared-раннеров CI (у ×1.15 гейт флакает на каждом втором прогоне и его начинают игнорировать — это хуже отсутствия гейта).
- **poll (новый, 2026-12-07)**: `FeedItem` = 568 B двигается из `poll()` по значению — это реальная hot-path работа. Замер synthetic: poll ≈ 101 нс mean (вкл. генерацию события), poll+apply inline ≈ 323 нс. Чистый двиг оценивается в 20–40 нс. Бюджет poll ≤ **200 нс (criterion mean)** — чтобы PR №3 с реальным адаптером не показал неожиданную latency. Честная метрика: это mean, не p99 (см. статус в таблице).
- **Профили гейтов**: correctness — debug **и** release (в release overflow молча заворачивает — checked-политика обязана держать); latency-гейты — **только** release/bench-профиль (debug-цифры бессмысленны: overflow-checks + debug_assert меняют картину).
- **Parser 250 мкc**: JSON (не бинарный протокол!) — main cost; SIMD-JSON или ручной парсер фиксированной структуры; бенчмарк в CI (criterion/iai).
- **Memory 1 GB**: 2 инструмента × L200 book + 30-дневные ring-буферы фичей (10 Гц × 2 × 30d × ~200B ≈ 5 GB → держим **rolling ring только горячих окон**, долгая история — с диска). Inline `FeedEvent` ≤ 640 B (compile-time assert) — SPSC-ring на 1024 слота ≈ 0.64 MB на поток.
- **Disk 30 GB/день raw**: L50 delta ~ до 2k msg/s на символ в шторм × ≤ 4 KB JSON; спокойный рынок на порядок меньше. Zstd-3 сжимает JSON-потоки ~5–10×.
- **Cost**: сжение костей — VPS в Tokyo same-AZ обязателен (кросс-регион +30–80 мс RTT убивает MM); комиссионный burn — строка №1 расходов, контролируется sensitivity-тестом `fee_tiers.md` §4.

## 3. Что замеряется где

| Бюджет | Инструмент измерения | Где алерт |
|---|---|---|
| per-stage latency | criterion/iai в CI + hw-таймеры в рантайме (rdtsc через `std::time`/`quanta`) | CI-гейт мержа + Grafana p99-панель |
| end-to-end | `ts_local(recv)` → `ts_local(order-on-wire)` трейсы (OpenTelemetry) | Grafana, алерт p99 > budget 5 мин |
| аллокации | counting allocator, 0 на hot path | CI-гейт |
| memory/RSS | процесс-метрика + leak-детект на staging (heaptrack) | алерт RSS > 800 MB |
| disk | рекордер-метрики (bytes/day, ratio zstd) | алерт прогноза > 30 GB/день |
| network | NIC counters | алерт > 80 Mbps |
| cost | месячный отчёт (VPS bill + fee log) | алерт отклонения > 20% |
| clock | chrony offset + межпотоковый skew-монитор | алерт offset > 1 мс, skew > 100 мкс |

## 4. Пересчёт порогов

Пороги в тиках (`venue.md` §9) зависят от цены базовой монеты; пересчёт автоматический при |Δprice| > 30% от ref-цены 2026-12-07 (BTC $47.7k, ETH $1.46k). Бюджеты этой страницы от цены не зависят.
