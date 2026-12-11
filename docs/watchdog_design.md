# Watchdog — второй рубеж риска (Этап III.3.2)

Зафиксировано 2026-12-11. Черновик для ревью — НЕ реализация. Связь: `dte-risk`
(kill switch — ПЕРВЫЙ рубеж, in-process, уже есть), `dte-oms` (reconciliation,
cancel-all), `dte-bybit` (REST). Без MM-программы второй рубеж критичен тем же
образом: аварийный тормоз должен работать даже когда главный процесс — нет.

## W.1. Какие отказы закрывает watchdog (и какие — нет)

| Отказ | Кто закрывает | Почему |
|---|---|---|
| Drawdown растёт, процесс жив | in-process kill (dte-risk) — мс-масштаб | watchdog слишком медленен для velocity-атак |
| Процесс завис (deadlock, busy-loop без heartbeata) | **watchdog** | in-process kill не выполнится |
| Процесс умер (panic → abort) | **watchdog** | некому cancel-all |
| Сеть к бирже потеряна у runner'а | runner: Disconnected → Shield/Flat; **watchdog**: эскалация при T без heartbeata/прогресса | риск: позиция висит без котирования |
| API key runner'а отозван/забанен | **watchdog** (свои ключи) | runner не может отменить ордера |
| Машина умерла целиком | НЕ закрывается локально | требуется внешний сторож (стейджинг-вопрос, W.6) |

## W.2. Модель процесса и канала

| Вариант | + | − | Вердикт |
|---|---|---|---|
| (a) mmap/файл heartbeat | просто | гонки, нет командного канала, fsync-сложность | ✗ |
| (b) **TCP localhost** (127.0.0.1) heartbeat + командный канал | переносим Windows/Linux, явный протокол, тривиальные таймауты | loopback-порты, firewall-исключение | ✅ **рекомендовано** |
| (c) UDS / named pipe | «правильный» Unix-путь | платформенная вилка, Windows-права на pipe | резерв (post-porting) |

Протокол v0: runner шлёт heartbeat-кадр раз в **250 мс** (sim/wall ts, regime,
position, equity, open_orders count, session id). Watchdog отвечает статусом
(`OK` / `STAND_DOWN`). Ещё режим: watchdog пассивно слушает и шлёт команды
`CANCEL_ALL`, `FLATTEN`, `SHUTDOWN` — runner обязан исполнять их приоритетно
перед стратегией (control-plane > data-plane, как Gap/Backpressure в фиде).

## W.3. Эскалация watchdog (числа — стартовые, фиксируются в конфиге)

| Условие | Действие | Таймер |
|---|---|---|
| 1–2 пропущенных heartbeat | warn-лог + счётчик | — |
| 3 пропущенных (750 мс) но процесс отвечает на TCP probe | `STAND_DOWN` → runner сам уходит в Flat | мгновенно |
| 10 пропущенных (2.5 с) | **CANCEL_ALL** своими ключами (REST) | немедленно |
| 20 пропущенных (5 с) или CANCEL_ALL не подтвердился REST'ом за 2 с | **FLATTEN** (reduce-only IOC/marketable) | 2 с после cancel |
| FLATTEN не подтвердился за 5 с | алерт P0 + повтор (idempotent, тот же request_id) | каждые 5 с |
| runner прислал `SHUTDOWN_OK` после команды | завершение наблюдения сессии | — |

Ключевое: **watchdog никогда не открывает позиции и не котирует** — только
cancel-all/flatten/алерт. Идемпотентность: каждый REST-вызов с тем же
`requestId = sessionId:seq` — повтор безопасен (oms-гейт clOrdId уже есть).

## W.4. Split-brain (watchdog сработал, runner жив)

1. Runner получает `STAND_DOWN`/видит внешние отмены через reconciliation →
   **обязан встать в Flat + latch "externally-flattened"** + alert. Запрет
   перевыставления до ручного ack (файл/команда) — иначе runner перезакажет
   против watchdog'а.
2. Kill-latch единый по сессии: first-line kill (in-process) и watchdog-события
   пишут в один журнал причин (kill_reason), прод-дашборд показывает обе линии.

## W.5. Ключи и права (связь с III.4.3)

- Отдельная пара API-ключей watchdog'а: только trade-cancel/flatten права,
  без вывода средств; IP-whitelist тот же сервер.
- Runner-ключи не дают watchdog'у ничего, watchdog-ключи не дают runner'у ничего.
- Секреты: на Windows dev — env/локальный store (не в репо); на staging —
  manager (III.4.3). Хеш ключей в логе (последние 4 символа) для сверки.

## W.6. Fire drills (план III.3.2: «раз в неделю»)

- Drill в paper-режиме: watchdog получает команду `DRILL` → выполняет полную
  эскалацию против paper-сессии → время каждой ступени фиксируется
  (acceptance III: «время реакции зафиксировано»). Гейт: cancel-all ≤ 2 с,
  flatten ≤ 5 с на staging-латентности.
- Drill-журнал — в `docs/stress_scenarios.md` (раздел drill'ов) или отдельный
  ops-журнал при появлении III.4.

## W.7. Гейты (в acceptance Этапа III)

| Гейт | Как проверяется |
|---|---|
| Runner завис → CANCEL_ALL за ≤ 2.5 с | тест: runner-мок перестаёт слать heartbeat |
| Runner умер → CANCEL_ALL + FLATTEN за ≤ 7 с | тест: kill процесса-мока |
| Watchdog не мешает живому runner'у | soak 10 мин: 0 ложных CANCEL_ALL |
| STAND_DOWN latch: нет перевыставления | тест: после внешнего flatten runner в Flat до ack |
| Идемпотентность повторов | тест: 3× FLATTEN одним requestId → 1 исполнение в OMS-журнале |
| Fire drill | paper-прогон с замером времени ступеней |

## W.8. Что НЕ делает (явно)

- Не принимает стратегических решений, не двигает котировки.
- Не рестартует runner (policy рестарта — supervisor/deployment, III.4.2).
- Не заменяет in-process kill (первый рубеж быстрее на порядки).
- На dev-коробке без staging VPS — только test-mock контур (unit/integration
  с мок-REST); живой drill — после staging (решение владельца, как в
  rollout_gates.md шаг 1).
