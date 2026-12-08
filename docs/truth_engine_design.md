# Truth Engine — дизайн-контракт (PR №4 симулятор + PR №5 alpha-гейт)

Зафиксировано 2026-12-08 до кода (HTF_PLAN II.1/II.2/II.5). Главный гейт проекта:
**Ridge Sharpe OOS > 0 после fees** — иначе не идём дальше (план: «шаги 3–9 не спасут»).

## 1. `crates/backtester` — честный симулятор (PR №4)

### 1.1. Поток и детерминизм

- Вход: **архив в wire-формате** (recfmt; пишется record_live) и/или synthetic
  генератор. События прогоняются **строго в порядке потока** (по `ts_local`,
  tie-break по sequence) — детерминизм бит-в-бит: тот же архив + та же
  стратегия + тот же config → тот же набор fills (CI-гейт, cross-compiler
  как в core).
- Никаких HashMap-итераций; ties — по sequence; integer/closed-form math.
- Look-ahead невозможен структурно: стратегия видит только события потока
  до текущего sim-времени (тест: попытка стратегии «заглянуть вперёд»
  = отсутствие API, не дисциплина).

### 1.2. Strategy trait (шов между crates — фиксируется здесь)

```rust
pub trait Strategy {
    fn on_event(&mut self, ctx: &EventCtx<'_>) -> Vec<Action>;
}
pub struct EventCtx<'a> {
    pub event: &'a SimEvent,        // Book/Trade/Funding/RefPrice (из FlowEvent)
    pub book: &'a OrderBook,        // текущее состояние (dte-core)
    pub position: i64,              // наша позиция (базовая монета, raw qty scale)
    pub open_orders: &'a [OpenOrderView],
    pub sim_time_ns: i64,           // монотонное sim-время
}
pub enum Action {
    PlaceLimit { side: Side, price_raw: i64, qty_raw: i64, post_only: bool },
    Cancel { order_id: u64 },
    CancelAll,
}
```

Действия попадают в DelayedActionQueue и материализуются через
`latency_ns`, сэмплированный детерминированно: `LatencyModel::sample(action_counter)`
— seeded xorshift per-action-index (порядок действий влияет — как в жизни).

### 1.3. Matching model

- **Queue Position Model**: при материализации PlaceLimit на (side, price):
  если уровень есть → `Q_ahead = level_qty`; если нет → `Q_ahead = 0`
  (наш ордер создаёт уровень). Наш ордер НЕ входит в видимый стакан
  (фид не показывает чужие ордера — как в реальности).
- **Depletion**: трейд по нашей цене нашей стороны объёма q →
  `fill = min(max(q - Q_ahead, 0), our_remaining)`, `Q_ahead -= min(q, Q_ahead)`.
- **Сброс приоритета** (II.1): если уровень удалился (чужой qty → 0, пока наш
  ордер стоит) → `Q_ahead = 0` (мы впереди); если уровень пересоздан (новая
  чужая qty появилась) → `Q_ahead = новая qty` (приоритет потерян). Оба
  правила — known-answer тесты.
- **Cancel vs fill гонка**: Cancel входит в DelayedActionQueue; трейд,
  пришедший до материализации cancel → fill раньше; cancel после fill
  снимает только остаток.
- **Post-only reject**: при материализации PlaceLimit(post_only) если цена
  пересекает книгу (buy ≥ best_ask / sell ≤ best_bid) → `OrderRejected`
  (event в отчёт), ордера нет.
- **Rejects**: rate-limit симулируется конфигом `max_actions_per_sec` —
  превышение → `OrderRejected{RateLimited}` (счётчик).

### 1.4. Экономика

- Fees: `fee_maker` / `fee_taker` (дефолт Bybit VIP0: 0.0002 / 0.00055),
  точная арифметика в i128 (notional_raw), округление half-up 6 dp.
- Funding: конфиг interval 8h + rate из потока Funding-событий архива
  (real funding!), применяется к позиции на границе интервала.
- PnL accounting: `realized`, `unrealized` (mark = mid), `fees_paid`,
  `funding_paid`, разбивка per-fill в отчёте (II.5: alpha/execution
  разделение — v0: fills log с mark-out полями).
- Sharpe: per-interval returns (конфиг `return_interval_ms`, дефолт 1000)
  на mark-to-mid equity; Sharpe = mean/std × sqrt(periods per year-scale)
  — годование и annualization фиксированы в отчёте явно.

### 1.5. Тесты (гейты II.1)

1. `queue_position_fifo_depletion` — FIFO depletion known-answer.
2. `level_delete_grants_priority` / `level_recreate_resets_priority` — сброс приоритета.
3. `cancel_vs_fill_race` — fill до материализации cancel.
4. `post_only_reject_on_cross`.
5. `funding_applied_on_boundary`.
6. `fees_exact_rounding`.
7. `lookahead_impossible` — структурный (компиляция EventCtx без future).
8. `determinism_same_archive_same_fills` — бит-в-бит (два прогона, hash fills).
9. `archive_replay_uses_real_data` — прогон на env-архиве (data/live) если
   есть, иначе synthetic; fills deterministic.
10. `synthetic_flash_crash_scenario` — стресс-генератор: book collapse + восстановление.

### 1.6. Fast-mode + synthetic

- Synthetic генератор стресс-сценариев: flash crash (мгновенный сдвиг mid
  на N тиков с частичным стиранием глубины), halt (тишина), burst.
- Fast-mode: флаг конфига без логирования per-fill (для будущего RL) — v0
  просто опция отчёта.

## 2. `crates/alpha` — фичи + Ridge-гейт (PR №5)

### 2.1. Фичи (streaming, из Book+Trade событий, zero train-serve skew — один Rust-код для research и live)

- `ofi` — Cont–Kukanov–Stoikov L1: `e_n = q_bid^prev − q_ask^prev − (q_bid − q_ask)` на событиях,
  агрегация по окнам 10/50/250/1000 мс с decay (τ из конфига).
- `imbalance_l1` — (bid1 − ask1)/(bid1 + ask1); `imbalance_l3` — топ-3 уровня.
- `trade_rate` — трейды/сек rolling; `spread_ticks`; `mid_return_{h}` — **label**
  (горизонт h = 50/250/1000 мс, future mid — ТОЛЬКО для label, никогда в фичи
  — purge-инвариант).
- Все фичи fixed-point first (i64/честные деления), f64 только на выходе
  в матрицу (один числовой домен — tolerance < 1e-9 в тестах vs alternative
  вычисление).

### 2.2. Модели — closed-form в чистом Rust (без Python/внешних зависимостей)

- **Ridge**: (XᵀX + λI)⁻¹ Xᵀy — решатель Гаусса с частичным выбором ведущего
  элемента (фич ≤ 12, n наблюдений ~10⁵–10⁶; numerics: столбцы стандартизованы,
  λ на стандартизованном масштабе).
- **ElasticNet**: координатный спуск (warm restarts, циклы до tolerance).
- Веса сериализуются (serde_json) → `ModelWeights` → инференс — **тот же код**,
  что тренировка использовала для стандартизации (mean/std хранятся в весах —
  train-serve skew невозможен по построению).

### 2.3. Валидация (II.5)

- **Purged Walk-Forward**: rolling окна train→test, **purge** = удалить из
  train все наблюдения с |label_time − test_start| < horizon + embargo
  (эмбарго из конфига), fold'ы не перемешиваются.
- **Deflated Sharpe Ratio** (Bailey–López de Prado): DSR = Φ( ((SR−SR₀)·√(T−1))
  / √(1 − γ₃SR + (γ₄−3)/4·SR²) ) c поправкой на N испытаний (eN try rule) —
  формулы зафиксированы, тест на синтетике с известной аналитикой.
- **PBO (CSCV)**: комбинационно-симметричная CV (López de Prado): S матриц
  перестановок train/test половин, logits λ, PBO = доля комбинаций с
  λ < 0; тест на синтетике: seeded-shuffle известного сигнала → известный PBO.
- **Bootstrap**: block bootstrap (block = 1 min) p-value на разнице
  стратегия−baseline.
- Метрики: IC(feature, label) per horizon, hit-rate, Sharpe per fold, max DD.

### 2.4. Гейт (интеграция, делает оркестратор)

Стратегия «quote вокруг fair = mid + α·signal» на реальном архиве data/live
через симулятор: Sharpe после fees на OOS-фолдах, DSR, PBO, bootstrap.
**Порог: Sharpe OOS > 0 после fees → идём дальше; ≤ 0 → стоп, разбор фичей**
(план запрещает идти дальше при провале).

## 3. Данные

- Реальные архивы: `data/live/sym1..2` (PROD Bybit, копится — на момент
  старта > 4 ч). Через recfmt-декодер.
- Synthetic: стресс-генератор backtester'а (flash crash / burst / halt).

## 4. Вне scope v0 (осознанно)

- Python↔Rust golden test — переносится на LightGBM-этап (PR №8); Ridge
  closed-form в Rust детерминирован и не нуждается в кросс-проверке.
- Rayon-параллелизм перебора — после прохождения гейта.
- Hawkes/Hawkes-фичи, S4, RL — «высшая лига», за гейтами.
