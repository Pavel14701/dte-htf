# Strategy engine — дизайн-контракт (Этап II.4)

Зафиксировано 2026-12-09 до кода. Реализация: `crates/strategy`.

## S1. State Machine — режимы

```
Flat → QuoteBid → QuoteAsk → QuoteBoth → Shield → Flatten → Flat
```

| Режим | Условие входа | Что делает | Выход |
|---|---|---|---|
| Flat | нет позиции, нет сигнала | ничего | signal ≠ 0 → Quote |
| QuoteBid | signal > threshold, pos ≤ 0 | bid at best | fill → QuoteBoth; signal flip → Cancel |
| QuoteAsk | signal < −threshold, pos ≥ 0 | ask at best | fill → QuoteBoth; flip → Cancel |
| QuoteBoth | |signal| ≤ threshold | bid + ask at mid ± δ | fill → manage position |
| Shield | adverse markout < 0 или vol spike | widen δ × 1.5 | markout > 0 на M fills → normal |
| Flatten | \|pos\| > cap или drawdown limit | opposite side only (reduce-only) | pos = 0 → Flat |

**Гистерезис**: минимум 5 book events между переключениями режима
(иначе flapping). Shield не снимается пока M-50 fills не покажут
положительный markout.

## S2. Order sizing

```
size = min(QTY_PER_QUOTE, POSITION_CAP − |position|, depth_at_price / 10)
```

- Квантование по lot_size (Bybit qtyStep — из config)
- Остаток переносится на следующий цикл (без потери объёма)

## S3. Signal → Direction

- `signal_raw > threshold` → Bid side
- `signal_raw < −threshold` → Ask side
- `|signal_raw| ≤ threshold` → Both sides (naive MM path)
- threshold = конфиг (default: 100.0 raw units из gate harness)
- α (множитель из gate) — конфиг

## S4. STP (Self-Trade Prevention)

- Bybit SMP = CancelMaker (наш выбор — documented в venue.md §5)
- Стратегия: bid + ask цены никогда не пересекаются (bid < ask всегда —
  структурная гарантия через GLFT spread)
- Если bid.price ≥ ask.price → OrderRejected → CancelAll → перезапуск цикла

## S5. STP в конфиге симулятора

Backtester SimConfig: `smp_mode: SmpMode` — None/CancelMaker/CancelTaker/
CancelBoth. v0 = CancelMaker (наш выбор).

## S6. Тесты

1. `regime_transitions` — полный цикл Flat→Quote→Fill→Flatten→Flat
2. `direction_follows_signal` — signal > 0 → bid only
3. `inventory_cap_stops_quoting` — cap → нет новых place'ов
4. `shield_widens_spread` — adverse → δ × 1.5
5. `hysteresis_no_flapping` — 5 events minimum between switches
6. `stp_never_crosses` — bid < ask invariant (proptest)
7. `sizing_respects_cap` — size = min(quote, cap − |pos|, depth/10)
8. `quantization_by_lot` — size квантуется по lot_step, остаток переносится
9. `flatten_reduces_only` — reduce-only orders не открывают позицию
10. `signal_reversal_cancels` — flip → CancelAll + new side

## S7. Вне scope v0

- Multi-level ladder (один уровень достаточно для gate)
- Inventory skew model (v0: direction-aware, не position- skewed)
- Cross-asset inventory (один символ)
- Funding-aware inventory target (v0: target = 0)
