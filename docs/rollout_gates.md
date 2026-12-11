# Rollout gates — таблица переходов (Этап III.5)

Зафиксировано 2026-12-11. План III.5 требует таблицу с конкретными числами и владельцем
решения о переходе. Экономика при VIP0 (ADR-0006) — все пороги считаются при VIP0-феях,
MM/Pro-опции не участвуют. Владелец всех переходов: владелец репозитория (Pavel).
«Авто» = механизм останавливает сам (kill/stop-файл), без человека.

| Шаг (план III.5) | Что калибруем | Вход-условие | Гейт перехода ВПЕРЁД | Авто-откат | Владелец |
|---|---|---|---|---|---|
| 1. Shadow на боевом потоке | сверка фичей/сигналов live vs replay тех же тиков; skew < 1e-6 | runner paper зелёный; staging-хост с ∼Bybit-латентностью | ≥ 5 дней, 0 train-serve skew инцидентов, feature hash совпадает, p99 локального конвейера в budgets (400 мкс/2 мс) | расхождение фичей → стоп shadow (stop-файл) | Pavel |
| 2. Paper с реалистичной латентностью | fills симулятора при внесённых задержках (latency-дистрибуции II.1) | шаг 1 закрыт | Sharpe_paper после fees ≥ 0 на ≥ 10 торговых днях; reject rate < 1%; OTR ≤ лимита | Sharpe < 0 два дня подряд → пауза, разбор | Pavel |
| 3. 1 лот, 3–5 дней | queue depletion, реальная send-latency, дельта paper↔live fills | шаг 2 закрыт; kill-лимиты из риск-конфига активны | калибровка P(fill): |paper−live| в tolerance; 0 unexplained rejects; kill-switch fire drill на live ≤ 60 с | любой unexplained reject/позиция не сходится → CancelAll + flatten + стоп | Pavel |
| 4. Объём ∼ уровень стакана | adverse selection на своих филлах (mark-out), fill-rate bottleneck | шаг 3: tolerance выдержан | mark-out не хуже −δ_sim; drawdown velocity в лимите; Sharpe_live > 0 на ≥ 10 днях | intraday DD > лимита (−2%/30 мин) → kill; mark-out хуже порога → widen/стоп | Pavel |
| 5. Масштабирование | capacity curve (II.5) на реальных филлах | шаг 4 закрыт | каждый +X объёма: Sharpe не деградирует > 20%, p99 e2e ≤ 5 мс, reject < 1% | auto-rollback на предыдущий размер (стоп-гейты: PnL, DD, fill rate, p99) | Pavel |
| 6. Capacity / alpha decay | точка смерти альфы по объёму; fee-tier sensitivity (VIP0 vs VIP1 органика) | идёт масштабирование | точка зафиксирована в docs; PnL > 0 при VIP0 (fee_tiers §4 — первичный гейт) | alpha decay > 30% за неделю → откат объёма | Pavel |
| 7. Высшая лига (Hawkes/S4/RL/Agent) | по одному флагу за раз, каждый: shadow ≥ 2 нед → paper → canary | 30+ дней данных + residual analysis (S4) / калиброванный симулятор (RL) | отдельная ADR на каждый флаг; гейты из плана II.2.7 | OOD/no-op fallback срабатывает в chaos-тесте до canary | Pavel |

## Примечания

- **Минимальная инфраструктура для старта шага 1**: staging-хост (AWS Tokyo, same-AZ) —
  этого нет на Windows dev box; шаги 1–2 не стартуют без него. Хронология: staging VPS →
  chrony/PTP → shadow.
- **Чего у таблицы нет и не будет**: переход «сразу live с 1 лотом» минуя shadow — запрещён.
- Kill-лимиты (шаги 3–5) берутся из риск-конфига runner'а (dte-risk limits), не из этой
  таблицы — таблица ссылается, числа живут в одном месте (конфиг + docs/venue.md §10).
- Monte Carlo (docs/stress_design.md S.3) обязана дать CVaR₅ сессии < риск-лимита ДО шага 3.
