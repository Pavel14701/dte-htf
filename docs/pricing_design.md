# Pricing engine — дизайн-контракт (PR №10, Этап II.3)

Зафиксировано 2026-12-09 до кода. Реализация: `crates/pricing` (единственный
крейт, не split — все компоненты связаны через fair value).

## P1. Multi-level Microprice

Microprice = volume-weighted fair price с затуханием по глубине:

```
MP = Σᵢ₌₁ᴺ wᵢ · (P_bid,i + P_ask,i) / 2   где wᵢ = exp(−i·decay)
```

- N = config (default 5 уровней), decay = config (default 1.0)
- Для каждого уровня: если одна сторона отсутствует (bid есть, ask нет) —
  использовать price другой стороны + текущий spread как приближение
- Веса нормализуются: Σwᵢ = 1
- Инвариант: P_bid ≤ MP ≤ P_ask (proptest)
- IC(MP, mid_{t+h}) > IC(mid, mid_{t+h}) — валидация на архиве

## P2. Signal fusion → fair value

```
FairValue = MP + α · signal_raw
```

- `signal_raw` — из dte-alpha FeatureExtractor (imbalance, OFI) через модель
  (Ridge) или напрямую через IC-веса
- α — конфиг (калибруется на архиве), не хардкод
- Инвариант: fair может выходить за [bid, ask] (это fair, не quote)

## P3. GLFT — оптимальные котировки

Guéant–Lehalle–Fernandez-Tang model (упрощённая закрытая форма для v0):

```
δ_bid = γ · σ² · (1 − q/Q_max) + A/γ     // spread half-width от risk aversion
δ_ask = γ · σ² · (1 + q/Q_max) + A/γ
P_bid = FairValue − δ_bid
P_ask = FairValue + δ_ask
```

- γ (risk aversion) — конфиг, калибруется на архиве
- σ² — EWMA variance of mid returns (оконный, из фичей)
- Q_max — позиционный лимит (из config)
- A — компонент, зависящий от fill intensity (калибруется: A ∝ 1/λ,
  где λ = fill intensity из P(Fill) модели)
- Монотонность: δ_bid растёт при q → +Q_max (bid уходит вниз при длинной
  позиции — желание продать), δ_ask растёт при q → −Q_max
- Инвариант: P_bid < FairValue < P_ask (proptest)

## P4. P(Fill) — вероятностная модель

- Параметрическая: P(fill) = exp(−k · distance_ticks) где distance_ticks =
  |quote_price − best_price| / tick_size
- k — калибруется на архиве: для каждого trade, считаем сколько ордеров на
  нашем уровне было бы заполнено (queue depletion) и какой was our distance
- Size-conditional: P(fill | size) уменьшается с размером (линейный штраф)
- Ограничения: P ∈ [0, 1], монотонно убывает с distance, P(0) = 1
- Валидация: reliability diagram (predicted vs observed) на тест-фолдах

## P5. Adverse-selection поправка

- После каждого fill: mark-out = (mid_{t+Δ} − fill_price) · side_sign
  где Δ = 250 ms (конфиг)
- Скользящее среднее mark-out за последние M fills (M = 50, конфиг)
- Если mean_markout < 0 → adverse selection detected → widen quotes:
  δ_bid/δ_ask умножаются на adverse_multiplier (config, default 1.5)
- Гистерезис: adverse_multi возвращается к 1.0 только если
  mean_markout > 0 на последних M fills

## P6. Валидация

| Гейт | Как |
|---|---|
| MP bounded | proptest: P_bid ≤ MP ≤ P_ask (10⁵ cases) |
| MP IC > mid IC | на реальном архиве data/live |
| GLFT монотонность | proptest: δ растёт с |position| и с risk aversion |
| P(Fill) монотонность | decreasing с distance, P(0)=1 |
| Adverse mark-out | synthetic: заполнение перед drop → markout < 0 |
| Fair value precision | known-answer: MP на crafted book |
| GLFT calibration | параметр γ стабильна на двух половинах архива |
| P(Fill) reliability | reliability diagram на archive test-folds |

## 7. Вне scope v0

- Multi-asset joint pricing (каждый символ независимо)
- Reinforcement learning для γ/A (v0 — closed-form)
- Point-in-time funding в fair value (funding отдельно в PnL симулятора)
