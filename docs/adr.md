# Architecture Decision Records

Формат: Context → Decision → Consequences. Статус: accepted, если не указано иное.
Индекс: 0001 GLFT · 0002 direction-aware MM · 0003 fusion · 0004 ML-дорога (RL/S4/Hawkes) · 0005 regimes · 0006 VIP0/MM-программа

## ADR-0001: GLFT вместо Avellaneda–Stoikov для котирования

**Context:** нужен каркас оптимального котирования с инвентарным риском, fees в формуле, стабильной калибровкой на наших данных (II.3.4). AS — классика, но имеет T-t артефакт (бесконечный горизонт) и слабее работает с явными fees/коллатералом.

**Decision:** GLFT (Guéant–Lehalle–Fernandez-Tang): инвентарный cap `q_max` = pre-trade risk из III.3, fees в формуле, монотонность по |q| и γ — гейт-тесты в `dte-pricing` (30 тестов, стабильность калибровки 0.823 ∈ [0.5, 2.0]).

**Consequences:** δ (half-spread) монотонен по инвентарю и γ; при |q| → q_max котировка исчезает (тест). AS-совместимость не сохраняем — пере-калибровка при смене каркаса. Ladder-распределение объёма (II.4.3) — отдельное решение, GLFT даёт только центр.

## ADR-0002: direction-aware MM вместо naive quote-capture

**Context:** гейт Этапа II на PROD-архиве: naive MM Sharpe **−236** после fees при VIP0 (fee cliff из Этапа 0 подтверждён симуляцией). Чистый quote-capture при VIP0 структурно убыточен.

**Decision:** котирование управляется сигналом: signal > thr → bid-only, < −thr → ask-only, |s| ≤ thr → обе стороны. Ценность в предсказании направления (IC 0.13–0.20 OOS на 3 символах), не в сборе спреда. Запрещено конфигом: режим «обе стороны без сигнала» в прод.

**Consequences:** fill rate намеренно ниже (92 филла на 424 фолда — главный ограничитель capacity); Sharpe +18.4, p=0.036 PASS. Fee drag минимален (+18.4 vs +19.0 zero-fee) → экономика не зависит от MM-программы (см. ADR-0006).

## ADR-0003: fusion fair value — inverse-variance weighting

**Context:** MP (microprice) и α-сигнал имеют разную дисперсию ошибки по режимам (II.3.3); нужна явная схема без «сложения горизонтов» (II.4.9).

**Decision:** FairValue = MP + α·signal — аддитивная схема с одним взвешиванием α (inverse-variance между быстрой MP-компонентой и сигнальной). Fixed-point домен: fair в raw-единицах, α безразмерный.

**Consequences:** конфликт сигналов (fast vs slow) в v1 не смоделирован — slow-контура нет (ADR-0004); при добавлении slow-контура fusion расширяется до полноценного inverse-variance по k источникам, ADR пересматривается. Uncertainty-интервалы (II.2.11) — de-scope до post-gate.

## ADR-0004: ML-дорога — только быстрый контур до PASS; RL/S4/Hawkes за флагами

**Context:** план II.2.7–II.2.9: «если шаг 1 (Ridge) не даёт стабильного плюса — шаги 3–9 не спасут». Данных < 30 дней — гейты высшей лиги формально не открыты.

**Decision:** в прод-контуре только **Ridge** (closed-form, prod-конфиг α2) + **ElasticNet** (coordinate descent, отбор фичей) — быстрый контур. **Шаг 2 реализован 2026-12-12 (PR №6): Huber** (IRLS, MAD δ с полом 1e-4; DD-гейт §II.2.9 PASS: maxDD 18.61 ≤ 21.33 pooled, CVaR₉₉ лучше — **страховка хвостов**, прод остаётся на Ridge до отдельного решения с Huber-PBO свеpом) **и Logistic** (Newton L2 + Padé-сигмоида без exp; калиброванная P(Fill): 6 фичей, 3-классовая таксономия исходов с исключением токсичного CANCEL_AFTER_TOUCH, balanced-weights + Platt-рекалибровка intercept'а; **P6 PASS ECE 0.0342**). pfill-sizing — за флагом default OFF. Медленный контур (EBM/LightGBM→Rust), RLS/Kalman, Hawkes, S4/Mamba, offline RL — отложены за флагами с их план-гейтами (30+ дней данных, residual analysis, shadow ≥ 2 недель). Онлайн-RL запрещён (план v3.0).

**Known traps (зафиксированы ревью, встроены в гейты):** MAD→0 на вырожденных данных (δ-пол); Newton-расходимость на коррелированных фичах (rollback + ‖g‖-стоп); немонотонность полиномиальной сигмоиды (Padé + proptest non-decreasing + clamp); дисбаланс классов (Brier обманчив, AUC обязателен); toxic-лейблы гонки cancel-vs-fill (класс исключён из обучения); balanced-сдвиг intercept'а (рекалибровка — штатная половина процедуры, Δc = −2.3485 vs теория −2.2586); p_ref — rolling median, не константа (режимная адаптация).

**Consequences:** train-serve skew minimized (одна модель, closed-form веса, JSON без Python-рантайма); PBO честный требует 5–10 конфигов (закрывается свипом по архиву). Активация каждого флага = новая ADR-запись.

## ADR-0005: режимы — per-regime evaluation вместо классификатора 5–7 режимов

**Context:** план II.4.8 требует docs/regimes.md + классификатор 5–7 режимов. Классификатор — это медленный контур (II.2.5), который отложен (ADR-0004).

**Decision:** v1 использует детерминированные режимы-прокси (vol/spread/trade-rate пороги) для per-regime breakdown в evaluation (II.5: RegimeStats по TaggedFill). Формальный классификатор с ground truth в docs/regimes.md — post-gate, вместе с медленным контуром.

**Consequences:** regime-specific параметры (γ, spread multiplier по режиму) не активируются в v1; вероятностных ошибок классификации нет (пороги детерминированы — тестопригодно). Пересмотр: при открытии медленного контура.

## ADR-0006: экономика при VIP0 — MM/Pro-заявка отложена

**Context:** 2026-12-11, решение владельца: заявка на MM/Pro-программу не подаётся. До этого программа считалась fee-блокером quote-capture (docs/fee_tiers.md §3).

**Decision:** вся экономика v1 строится на сигнальном path при VIP0 (ADR-0002 делает fee drag несущественным: +18.4 vs +19.0). MM/Pro — опция масштабирования после canary, триггер возврата: устойчивая органика ≥ $300k/день (fee_tiers §3) или подготовка масштабирования объёма. Sensitivity-тест «PnL > 0 при VIP0» — первичный гейт масштабирования (fee_tiers §4).

**Consequences:** presence/size-обязательства программы не вносятся в конфиг; VIP1 автозачёт по органике остаётся в силе; худший случай экономики известен заранее (−236 naive) и исключён конфигом.
