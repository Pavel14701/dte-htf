# Stress scenarios — результаты (Этап III.3.3)

Дата: 2026-12-12 (пересчитано после багфиксов ревью — C1 учёт эквити, C3 markout от
своей цены, N4 Δt-нормировка дисперсии; числа 2026-12-11 в git-истории ad8df76).
Контракт: `docs/stress_design.md` (S.1–S.6). Прогон: prod-подобный конфиг стратегии
(direction-aware MM, α2/thr100/cap20k) через полный стек backtester → strategy → risk
(kill switch, order-path limits) на синтетических потоках. Якорь сессии: $1000.
Fee tier VIP0 (ADR-0006). Воспроизведение: `cargo test -p dte-strategy --test stress`
(детерминировано, ~0.2 s); `DTE_STRESS_MC_N=1000 cargo test … monte_carlo`.

## S.2 — детерминированные сценарии (7/7)

| Сценарий | PnL | max DD | fills | Kill | Flatten | Путь SM | OTR |
|---|---|---|---|---|---|---|---|
| flash_crash (−30%+) | −44.34$ | 9.11% | 6 | **velocity@20ms** | ✅ book_ev#14 | Flat→QuoteBid→QuoteBoth→**Flatten** | 1.5 |
| book_vanish | −24.69$ | 2.47% | 2 | **depth@10ms** | kill раньше | Flat→QuoteBid→QuoteBoth | 3.0 |
| exchange_halt | −25.10$ | 2.51% | 1 | **depth@10ms** | kill раньше | Flat→QuoteBid→QuoteBoth→Shield | 4.0 |
| funding_spike | −25.10$ | 2.51% | 1 | **velocity@910ms** | kill раньше | Flat→QuoteBid | 2.0 |
| depeg (ref отвалился) | −0.10$ | 0.01% | 1 | нет (не порог) | — | отказ котирования по stale-gate | 15.0 |
| trade_burst (10× rate) | −0.70$ | 0.07% | 2 | нет | — | Flat→…→**Shield** ✅ | 1.0 |
| spoof_wave (фантомные уровни) | −0.50$ | 0.05% | 1 | нет | — | →**Shield** ✅ (markout guard) | 18.0 |

Violations: 0 quote / 0 limits во всех 7. Kill сработал в 4/7 — аварийный тормоз
работает; мягкие сценарии (depeg/burst/spoof) намеренно подпороговые, там работают
Shield и stale-gate. Behavioral-гейты (kill/Flatten/Shield/refusal) не изменились от
багфиксов — сместились только численные уроны.

## S.3 — Monte Carlo, flash-crash family (N=1000, 0.2 s)

Розыгрыш на прогон: глубина краха −30…−70%, recovery 0–0.7, P(fill) 0.2–1.5×,
latency 100 мкс–1 мс; сид-политика детерминирована, draw 0 bit-в-bit воспроизводим.

| Метрика | Значение (было до фиксов) |
|---|---|
| PnL $: mean / median / min / max | −62.81 / −59.16 / −148.52 / −8.39 (−74.64 / −69.76 / −178.10 / −8.39) |
| **CVaR₅** (mean of worst 5%) | **−128.83$** ≈12.9% якоря (было −154.47$) |
| max DD %: mean / max | 9.21% / 14.85% (9.68% / 17.81%) |
| P(kill fired \| draw) | **1.000** (1000/1000) |
| P(Flatten до kill) | 0.936 (936/1000) |
| fills/draw | 6.3 |

### Интерпретация (честная)

1. **P(kill) = 1.000 — это «тормоз работает», не банкротство**: каждый draw по
   построению содержит крах −30…−70%, и drawdown-kill срабатывает в каждом.
2. **CVaR₅ −128.83$ — урон ДО срабатывания kill + slippage flatten'а** при худших 5%
   сочетаний. После исправления учёта эквити (C1) и markout-цены (C3) урон в хвосте
   снизился (−154 → −129; flash_crash −53 → −44): глючная учётка завышала хвост.
3. **P(Flatten) 0.936**: в 6.4% крахов SM не успевает дойти до Flatten до latch'а —
   kill остаётся backstop'ом; штатный путь flatten'а работает в 93.6%.
4. Для rollout-шагов 4–5 (`docs/rollout_gates.md`): медианный урон crash-сессии
   ≈ −$59, хвост ≈ −$129 при якоре $1000.

## S.4 — покрытие kill-переключателя

Kill сработал в ≥1 сценарии каждой «жёсткой» категории: crash (flash_crash,
funding_spike — velocity), liquidity (book_vanish — depth), halt (exchange_halt —
depth на stale book, fail-closed). Мягкие категории (depeg/burst/spoof) — Shield и
refusal-пути без kill (порог не достигнут — по дизайну).

## Ограничения

- Синтетика — не исторические данные: класс «исторические стрессы» (COVID/LUNA/FTX)
  остаётся заблокированным на внешний тик-датасет (stress_design.md S.1, решение
  владельца).
- **Стратегия в этих прогонах — prod-подобный direction-aware конфиг; сигнальный
  edge на исправленном стеке НЕ подтверждён** (гейт Этапа II: Sharpe −1.546,
  см. acceptance.md) — стресс-числа характеризуют риск-контур и механику
  исполнения, не прибыльность.
- Якорь $1000 и prod-cap фиксированы; MC раскидывает только simulator-side параметры.
- Cross-asset correlation stress — вне v1 (1 символ), см. stress_design.md §S.1/§S.5.
