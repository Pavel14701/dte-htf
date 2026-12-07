# Acceptance criteria: статус

Чек-лист прохождения гейтов по этапам. Этап закрывается только когда все его строки зелёные. (Гейты Этапов I–III добавляются по мере входа в этап.)

## Этап 0 — Экономика, правила площадки, бюджеты

| Критерий | Порог | Статус | Где |
|---|---|---|---|
| venue.md заполнен | все пункты без «TODO» | ✅ 2026-12-07 | `docs/venue.md` |
| budgets.md заполнен | все строки имеют числа | ✅ 2026-12-07 | `docs/budgets.md` |
| Benchmark определён | ≥ 3 baseline | ✅ 4 baseline | `docs/benchmark.md` |
| Economic threshold рассчитан | движение в тиках, покрывающее fees + slippage | ✅ m/m: 20 тиков BTC / 59 ETH; m/t: 37 / 110 | `docs/venue.md` §9 |
| Fee tier cliffs | график объём→rebate + точка окупаемости | ✅ таблицы + кривая; вердикт «объём не гоним» | `docs/fee_tiers.md` |
| Exchange risk limit | % капитала на биржу зафиксирован | ✅ 100% торгового капитала (≤ $50k), self-cap notional $150k, leverage ≤ 5×, depeg-сторож | `docs/venue.md` §10 |
| Ключевое экономическое следствие зафиксировано | quote-capture при VIP0 убыточен → гейт Ridge обязателен | ✅ | `docs/venue.md` §9 |

## Этап I — Ground Truth

### PR №1 — Skeleton: workspace, `crates/core`, `crates/venue` — ✅ 2026-12-07 (ревью-фиксы ×2)

| Критерий | Порог | Статус | Как проверено |
|---|---|---|---|
| proptest инварианты | 10⁵ кейсов | ✅ | `DTE_PROPTEST_CASES=100000 cargo test --release --test invariants` — 6 свойств (вкл. huge-qty overflow), 63 c; на PR — 256, 10⁵ — nightly |
| Аллокации в apply_delta | 0 | ✅ | `tests/zero_alloc.rs` (per-thread measuring allocator); контрольный тест подтверждает счётчик; **BookLarge раздельно**: construction == ровно 2, apply == 0 |
| p99 apply_delta | hit ≤ 30 нс/op, worst ≤ 100 нс/op, L50-батч ≤ 10 мкс (пересчёт ×2: CI не флакает) | ✅ | criterion: hit ~12 нс/op; worst-path steady ~43 нс/op; запас ×2.5/×2.3 |
| poll (новый) | ≤ 200 нс p99 | ✅ | criterion: poll synthetic ~101 нс (двиг 648 B + генерация); poll+apply ~323 нс; `size_of::<FeedItem>() ≤ 700` const-assert |
| Кросс-книга | 0 | ✅ | свойство `wellformed_stream_never_crosses` + `is_crossed()`; API расщеплён: `check_structural` vs `check_well_formed` |
| Replay determinism (v0, synthetic) | бит-в-бит | ✅ | 200k events, ApplySummary: overflow/invalid = 0 (не глотаются); baseline `d80fc62eb0a1dbcc` (обновлён после включения `is_bid` в hash) |
| Determinism across compilers | 2 toolchain'а | ✅ (CI готов) | hash через **файл**, матрица 1.85.0/1.88.0 → compare-job; **авторитетный** `state_hash_covers_all_fields` (прямые мутации приватных полей) — уже поймал пропущенный `is_bid` |
| Pinned toolchain | зафиксирован | ✅ | `rust-toolchain.toml` = 1.88.0; correctness-гейты в debug **и** release, latency — только release |
| Zero HashMap/dyn/float hot path | запрет | ✅ | book = плоские массивы + binary search; trait-гейт без `dyn`; парсер без f64; `#![deny(unsafe_code)]` (исключение — alloc, scoped) |
| venue trait (multi-venue seam) | не трогает core/strategy | ✅ | `VenueFeed::poll → FeedItem`: Market + **Gap{symbol,from,to}/Disconnected/Reconnected/Throttled** — `None` строго «очередь пуста» |
| Time-sync manager | offset + skew, алерт | ✅ v0 | EWMA (saturating), warn 100 µs / alarm 1 ms, **эффективный** SyncState с latch+ack, `last_offset → Option`, SourceId — **panic в обоих профилях** |
| FeedEvent/FeedItem size ceiling | inline ≤ 640/700 B (compile-time) | ✅ | const-assert; окно 16 updates; снапшоты/бурсты — `BookLarge(Box<BookBatch>)`, никогда не тихий дроп |

### PR №2 — Recorder + wire format + replay-validator (в работе, начат 2026-12-07)

Дизайн-контракт: `docs/recorder_design.md` (D1–D6 + чек-лист 18 гейтов). Реализовано:

| Компонент | Гейт | Статус |
|---|---|---|
| `crates/recfmt`: **FileHeader 24 B** (magic/schema/endianness/lineage) | round-trip + bad-magic/schema/endian ошибки | ✅ (header.rs — ревью-флаг #2: был реализован, но не выделен в сводке) |
| `crates/recfmt`: **ChunkHeader 32 B** (seq bounds, count, payload_len, CRC32 IEEE) | bit-flip в **multi-event payload** (64 события mixed-kind, flip в последнем событии) → detect; length-mismatch → detect; CRC scope = чанк (4 B/чанк ≈ 0.6 KB/день, не 40 MB/день per-event) | ✅ (ревью-флаг #3 закрыт: CRC на чанке, тест это доказывает) |
| `crates/recfmt`: событие 44 B prefix + payload, LE, явный pad, `to_le_bytes` на каждое поле, без repr(C)/transmute | round-trip всех 6 kind'ов, encode→decode→encode bit-identical | ✅ |
| D3: `large_batch` флаг | различим после decode **+ consistency**: Book+bit2 / BookLarge−bit2 / non-book flags≠0 → `InconsistentFlags` | ✅ (ревью-флаг #5) |
| D4: `SnapshotKind` | различимы на проводе; **Replace-on-inline → `ReplaceOnInline`** (Replace всегда BookLarge — ревью-флаг #6); synthetic генерирует полные Replace (BookLarge 200×2) | ✅ |
| D6: Gap inline | round-trip; **v0 = один файл на символ** (symbol в FileHeader; multi-symbol = breaking change + schema bump — записано в design doc — ревью-флаг #4) | ✅ |
| Round-trip 10⁶ событий | bit-identical bytes + framing | ✅ |
| Sequential pack/decode (фрейминг для .idx) | 1000 событий упакованы, decode по накопленным offset'ам, границы точны | ✅ (ревью-флаг #7) |
| Decode-защита | inline count > 16 → err; BookLarge count > 2²⁰ → err **до** `Vec::with_capacity`; unknown side/kind/aggressor/snapshot-bits → err | ✅ |
| Zero-alloc гейт под BookLarge | construction 1..=3 (сегодня 2), apply = 0; decode/apply split задокументирован для replay (#12/#18) | ✅ |
| **Cross-compiler gate: checkpoint chain** | файл = `CHECKPOINT_CHAIN` (fold по всем mid-stream хэшам) + `CHECKPOINTS: N` + финальный hash (smoke); CI diff'ит **целые файлы** между toolchains — финальный хэш слеп к дивергенции, когда архив кончается Replace | ✅ (ревью-флаг #1 — критичный, закрыт до recorder) |
| Divergence-тест | diffs ≥ 50% non-snapshot чекпоинтов (детерминированно, не флакает) + snapshot-aligned равны | ✅ (ревью-флаг #9) |
| `crates/recorder` (ротация 512 MB/1 ч, чанки 65 536, dedup, ApplySummary, `.idx`) | чек-лист 5–8, 15–16 | ⏳ |
| `crates/replay` (validator: monotonic seq, cross-book, chain-determinism на архивах) | чек-лист 9–13, 17–18 | ⏳ |
| Fuzz (cargo-fuzz, corpus из реальных Bybit сообщений) | 24 ч без crash | ⏳ (corpus собрать ДО fuzz) |
| Budget `poll` | mean ≤ 200 нс (criterion); p99-гейт — Stage III (hdrhistogram) | ✅ зафиксирован |

### Остаток Этапа I — после PR №2

| Критерий | Порог | Статус |
|---|---|---|
| Пропуски sequence за 24 ч replay | 0 или gap-маркер | ⏳ PR №2 — recorder; seam готов (`FeedItem::Gap` → inline `WireEvent::Gap`) |
| Replay determinism на 3 днях | бит-в-бит | ⏳ PR №2 — harness унифицирован (Replace), ждёт реальные архивы; baseline `7c2d4645c907e5c2` |
| Fuzz парсеров | 24 ч без crash | ⏳ PR №2 — cargo-fuzz на wire-decode + decimal-парсер |
| Data versioning | DVC/lakeFS | ⏳ после recorder |
| Data quality metrics | inter-arrival / cancel rate / gap rate | ⏳ recorder агрегирует `ApplySummary` (НЕ глотать ошибки — правило из ревью) |
| Multi-venue feed | вторая биржа пишется | ⏳ PR №3 (trait + control-plane + symbol в Gap готовы) |
| chrony/PTP на staging | offset мониторится | ⏳ с VPS (AWS Tokyo); in-process менеджер готов |
| End-to-end latency staging | в budgets | ⏳ Этап III (runtime) |

