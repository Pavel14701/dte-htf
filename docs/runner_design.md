# Live runner — дизайн-контракт (Этап III, интеграция)

Зафиксировано 2026-12-09. Связующая жила: bybit feed → features → strategy →
risk → oms → recorder. Единственный крейт, который импортирует ВСЕ остальные.

## Поток

```
BybitFeed (WS adapter, reader thread)
    │ poll() → FeedItem
    ▼
FeatureExtractor (dte-alpha) — on_event(&WireEvent) → FeatureRow
    │ feature_vector() → [f64; 8]
    ▼
RidgeModel (dte-alpha) — predict(&features) → signal (fraction)
    │ signal × mid_raw = signal_raw (predicted move, raw units)
    ▼
SignalStrategy (dte-strategy) — on_event(&EventCtx) → Vec<Action>
    │ PlaceLimit / Cancel / CancelAll
    ▼
RiskCheck (dte-risk) — check_place(pos, qty, price, limits, open_orders)
    │ passed → continue
    │ violated → OrderRejected (counted, no order sent)
    ▼
OrderLedger (dte-oms) — place(order) → order_id (idempotency check)
    │ Paper mode: order goes to recorder only (no real placement)
    │ Live mode: order goes to Bybit REST POST /v5/order/create
    ▼
Recorder (dte-recorder) — record(FeedItem::Market/Gap/Backpressure)
    │ write to wire format → data/live/symN/
```

## Режимы

| Режим | Что | Ордера |
|---|---|---|
| **Paper** (v0 default) | full pipeline, но ордера только в архив | нет реальных размещений |
| **Live** (post-gate) | ордера → Bybit REST | реальные размещения |

Paper mode = gate harness. Live mode = после PASS + MM-программа.

## Реализация

`crates/runner` — единый binary:
```rust
// src/main.rs — CLI: --mode paper|live --data-dir --symbols BTCUSDT,ETHUSDT ...
// src/pipeline.rs — BybitFeed → Extractor → Model → Strategy → Risk → OMS → Recorder
```

## Гейты

1. Pipeline deterministic (same archive → same fills)
2. Risk check блокирует при превышении лимитов
3. OMS отклоняет duplicate clOrdId
4. Recorder пишет всё (включая rejects)
5. Signal → quote → fill → markout → adverse correction — full cycle
