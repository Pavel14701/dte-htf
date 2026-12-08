# Bybit v5 adapter — контракт с реальностью (PR №3a)

Зафиксировано 2026-12-08, до кода адаптера. Источник истины по площадке: `docs/venue.md` §5–8.
Данные Bybit: WS `wss://stream.bybit.com/v5/public/linear` (testnet: `wss://stream-testnet.bybit.com/v5/public/linear`),
REST `https://api.bybit.com` (testnet: `https://api-testnet.bybit.com`).

## R-контракт из ревью (5 критичных мест)

### B1. Sequence mapping — `u` и `seq` не путать

| Bybit поле | Наше поле | Правило |
|---|---|---|
| `orderbook.*.u` (update ID) | `WireEvent.seq` / `BookDelta.seq` | Монотонность проверяется на-read (validator) |
| `orderbook.*.seq` (cross sequence) | `WireEvent.cross_seq` | Сквозной по всем стримам |
| `publicTrade.T` (trade time ms) | `Trade.ts.exchange_ms` | Коррелирует с `cts` стакана |
| REST orderbook `result.u` | u снапшота для sync-race | См. B2 |

Перепутать = ложные гэпы в replay. Тест-фичи: known-answer тесты на фикстурах (B5).

### B2. Snapshot sync — state machine `Disconnected → Connecting → Buffering → Syncing → Live`

Bybit-рецепт (help-center «Import Historical Data»/WS doc): подписаться →
**Buffering**: все дельты копятся в bounded-буфер (8192 событий; переполнение =
data-quality событие + рестарт синк-цикла, не тихий дроп) → параллельно REST
`GET /v5/market/orderbook?category=linear&symbol=X&limit=200` → **Syncing**:
эмитируется `FeedEvent::BookLarge` с `SnapshotKind::Replace` (полное состояние
REST-снапшота) → применяются буферизованные дельты с `u > snapshot.u` (в
порядке поступления) → **Live**: дельты проходят напрямую.

* В replay это выглядит: `BookLarge(Replace)` затем обычные `Book`-дельты —
  receiver-путь уже реализован (clear+apply).
* Bybit L50-дельты — **absolute sizes** по уровням окна: пропуск u-ов не
  портит применённые уровни (absolute semantics), но нетронутые уровни
  остаются stale до следующего касания. Если `first_buffered_u > snapshot.u + 1` —
  адаптер эмитирует `FeedItem::Gap{from: snapshot.u, to: first_u - 1}`
  (covered-range семантика) — data-quality честно фиксирует окно.
* Reconnect (B4) → снова `Buffering` → полный sync-цикл заново.

### B3. Timestamps

* `local_ns` — **только монотонные часы**: `MonotonicNs` (в `dte-venue::timesync`):
  unix-якорь снимается один раз на старте процесса, дальше
  `anchor + Instant::elapsed()` — NTP-скачок не искажает latency-дельты.
  Снимается **сразу после `read()` из сокета, до парсинга JSON**.
* `ts_exchange` = `cts` (мс, matching engine) — `i64` без потерь.
* `ts_push` = `ts` (мс, генерация сообщения).
* Стримы без `cts` (publicTrade/tickers): `exchange_ms = T` (trade time) /
  `ts`, документируется per-stream в known-answer тестах.

### B4. Ping/Pong и disconnects

* Прикладной ping: `{"op":"ping"}` каждые 20 с; ожидание `{"op":"pong"}`.
* Молчание > 30 с **или** нет pong на ping → `FeedItem::Disconnected{ConnectionLost}`
  → reconnect с exponential backoff (1s, ×2, cap 60s, jitter ±10%) → после
  коннекта `FeedItem::Reconnected{needs_snapshot: true}` → полный B2-цикл.
* WS-фреймы Ping от сервера отвечаются автоматически (tungstenite), приложение
  считает активностью любой входящий фрейм.

### B5. Fuzz corpus из реальных данных

* Адаптер копит **сырые JSON** строки (WS-фреймы) + REST-ответы снапшота в
  `crates/bybit/fuzz/corpus/*.json` — утилита + `#[ignore]`-тест `dump_corpus`
  (testnet, N сообщений, env-управляемый).
* **Решение по архитектуре (отклонение от буквального текста ревью)**: corpus
  живёт в `crates/bybit/fuzz/corpus/`, НЕ в `crates/recfmt/fuzz/` — recfmt
  остаётся venue-агностичным (парсинг Bybit JSON — обязанность адаптера,
  «или адаптер должен его переваривать» из ревью). Fuzz-таргет адаптера:
  произвольные байты/JSON → parse/mapping → `FeedItem`/Err, никогда panic.
* Wire-level corpus (наш бинарный формат для replay-fuzz) генерируется
  записью реальной сессии в 3c.

## Подписки v1

`orderbook.50.{sym}` (20 мс delta), `publicTrade.{sym}`, `tickers.{sym}`
(fundingRate/nextFundingTime → FundingSample на изменение). L1-стрим не
используем (L50 покрывает). Mapping полей — из `docs/venue.md` §8.

## Поток исполнения (threading)

Reader-поток: blocking WS read → `ts_local` → parse → map → `FeedItem` →
bounded channel (`std::sync::mpsc::sync_channel(4096)`). Полный канал →
reader блокируется → TCP backpressure к Bybit (никаких дропов внутри
адаптера; дропы возможны только выше — там `record_backpressure`).
`poll()` (VenueFeed) = `try_recv`, контракт не-блокирующего poll соблюдён.

## Зависимости (pre-flight пройден 2026-12-08, ~35 с build)

`tungstenite` (native-tls → schannel на Windows, без NASM/cmake), `ureq`
(native-tls, json), `serde`/`serde_json`. Решение: native-tls, не rustls —
ring/aws-lc-rs требуют toolchain-зависимостей, которые на dev-боксе не
гарантированы. Безопасность = TLS валидация сертификатов включена по умолчанию.

## Гейты 3a

| Гейт | Как проверяется |
|---|---|
| Mapping u/seq (B1) | known-answer тесты на JSON-фикстурах (orderbook snapshot/delta, trade, ticker/funding) |
| State machine (B2) | офлайн: фейковый WS-поток фикстур через sync-цикл; порядок Replace → deltas с u > snapshot.u |
| Гонка REST+WS | офлайн: snapshot.u = X, буфер с u ≤ X (отброшены) и u > X (применены) |
| Timestamps (B3) | MonotonicNs юнит-тесты; local_ns захвачен до parse (структурно: stamp-then-parse) |
| Ping/disconnect (B4) | офлайн: фейковый silence-таймер → Disconnected; backoff-политика тест |
| Live testnet e2e | `#[ignore]` тест: коннект к testnet, ≥ 100 сообщений каждого типа, валидные FeedItem, raw dump в corpus |
| Zero-panic parser | произвольный JSON/байты → Item/Err, никогда panic (bounded fuzz offline) |

## Остаток PR №3 (после 3a)

* **3b**: второй venue (Binance или OKX — по ликвидности, смотри venue.md I.2),
  reference price, TimeSyncManager между источниками.
* **3c**: 24h реальная запись (recorder из 2a), replay + **gate 13b**
  (chain на real archive), DVC-версионирование, wire-corpus из реальной сессии.
