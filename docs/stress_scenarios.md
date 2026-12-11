# Stress scenarios — результаты (Этап III.3.3)

Дата: 2026-12-11. Контракт: `docs/stress_design.md` (S.1–S.6). Прогон: prod-подобный
конфиг стратегии (direction-aware MM, α2/thr100/cap20k — как в гейте II) через полный
стек backtester → strategy → risk (kill switch, order-path limits) на синтетических
потоках. Якорь сессии: $1000. Fee tier VIP0 (решение 2026-12-11, ADR-0006).
Воспроизведение: `cargo test -p dte-strategy --test stress` (S.2/S.4, детерминировано,
~0.2 s); `DTE_STRESS_MC_N=1000 cargo test … monte_carlo` (S.3, seed-политика
`MC_BASE_SEED ^ i·φ`, документированный порядок розыгрыша).

## S.2 — детерминированные сценарии (7/7)

| Сценарий | PnL | max DD | fills | Kill | Flatten | Путь SM | OTR |
|---|---|---|---|---|---|---|---|
| flash_crash (−30%+) | −53.09$ | 9.11% | 6 | **velocity@20ms** | ✅ book_ev#14 | Flat→QuoteBid→QuoteBoth→**Flatten** | 1.5 |
| book_vanish | −49.19$ | 4.92% | 2 | **depth@10ms** | kill раньше | Flat→QuoteBid→QuoteBoth | 3.0 |
| exchange_halt | −25.10$ | 2.51% | 1 | **depth@10ms** | kill раньше | Flat→QuoteBid→QuoteBoth→Shield | 4.0 |
| funding_spike | −25.10$ | 2.51% | 1 | **velocity@910ms** | kill раньше | Flat→QuoteBid | 2.0 |
| depeg (ref отвалился) | −0.10$ | 0.01% | 1 | нет (не порог) | — | отказ котирования по stale-gate | 15.0 |
| trade_burst (10× rate) | −0.35$ | 0.03% | 1 | нет | — | Flat→…→**Shield** ✅ | 2.0 |
| spoof_wave (фантомные уровни) | −0.50$ | 0.05% | 1 | нет | — | →**Shield** ✅ (markout guard) | 18.0 |

Violations: 0 quote / 0 limits во всех 7. Kill сработал в 4/7 — аварийный тормоз
работает; мягкие сценарии (depeg/burst/spoof) намеренно подпороговые, там работают
Shield и stale-gate.

## S.3 — Monte Carlo, flash-crash family (N=1000, 0.2 s)

Розыгрыш на прогон: глубина краха −30…−70%, recovery 0–0.7, P(fill) 0.2–1.5×,
latency 100 мкс–1 мс; сид-политика детерминирована, draw 0 bit-в-bit воспроизводим.

| Метрика | Значение |
|---|---|
| PnL $: mean / median / min / max | −74.64 / −69.76 / −178.10 / −8.39 |
| **CVaR₅** (mean of worst 5%) | **−154.47$** (≈15.4% якоря сессии) |
| max DD %: mean / max | 9.68% / 17.81% |
| P(kill fired \| draw) | **1.000** (1000/1000) |
| P(Flatten до kill) | 0.936 (936/1000) |
| fills/draw | 6.3 |

### Интерпретация (честная)

1. **P(kill) = 1.000 — это «тормоз работает», не банкротство**: каждый draw по
   построению содержит крах −30…−70%, и drawdown-kill срабатывает в каждом. Это
   ожидаемое поведение аварийного контура, а не P(ruin) в смысле потери капитала.
2. **CVaR₅ −154$ — урон ДО срабатывания kill + slippage flatten'а** при худших 5%
   сочетаний (глубина × latency × P(fill)). Главный вклад — филлы в первые мс краха
   до latch'а kill'а: latency scatter определяет, сколько ордеров успевает
   исполниться против падающего mid.
3. **P(Flatten) 0.936**: в 6.4% крахов SM не успевает дойти до Flatten до latch'а —
   kill остаётся backstop'ом; штатный путь flatten'а работает в 93.6%.
4. Для rollout-шагов 4–5 (`docs/rollout_gates.md`) это даёт конкретные числа
   стоп-гейтов: медианный урон сессии с крахом ≈ −$75, хвост −$155 при якоре $1000.

## S.4 — покрытие kill-переключателя

Kill сработал в ≥1 сценарии каждой «жёсткой» категории: crash (flash_crash,
funding_spike — velocity), liquidity (book_vanish — depth), halt (exchange_halt —
depth на stale book, fail-closed). Мягкие категории (depeg/burst/spoof) — Shield и
refusal-пути без kill (порог не достигнут — по дизайну).

## Ограничения

- Синтетика — не исторические данные: класс «исторические стрессы» (COVID/LUNA/FTX)
  остаётся заблокированным на внешний тик-датасет (stress_design.md S.1, решение
  владельца).
- Якорь $1000 и prod-cap фиксированы; MC раскидывает только simulator-side параметры.
- Cross-asset correlation stress — вне v1 (1 символ), см. stress_design.md §S.1/§S.5.
