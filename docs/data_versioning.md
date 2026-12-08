# Data versioning (DVC) — процедура (PR 3c)

Статус: **подготовлено 2026-12-08; активация требует `git init`** (DVC построен
на git-anchors; репозиторий пока не git-инициализирован — решение за владельцем).

## Prerequisite

```sh
pip install dvc            # или: pipx install dvc
git init                   # ← ТОЛЬКО по решению владельца репозитория
```

## One-time setup (scripts/setup_dvc.sh)

```sh
dvc init                                        # .dvc/ поверх git
dvc remote add -d local data-remote ../dvc-remote-store   # локальный remote
dvc remote modify local read true               # remote read-only по умолчанию
```

`data/` (записи record_live) не коммитится в git — версионируется через DVC:

```sh
dvc add data/live           # .dvc/data-live.dvc + data/live в .gitignore
git add data/live.dvc data/live/.gitignore
git commit -m "data: archive snapshot <date>"
dvc push                    # в remote store
```

## dvc.yaml — pipeline восстановления гейта 13b

```yaml
stages:
  replay_live_archive:
    cmd: >
      DTE_ARCHIVE_DIR=data/live
      cargo test --release -p dte-replay --test live_archive -- --ignored --nocapture
    deps:
      - data/live.dvc
      - crates/replay
      - crates/core
      - crates/recfmt
    outs:
      - reports/replay_live.json:
          cache: false
```

Восстановление любой даты: `dvc checkout <tag/commit>` → архив той сессии →
`dvc repro replay_live_archive` → chain-determinism gate 13b на исторических данных.

## Политика

- Один snapshot в день (после ротации суток) + перед каждым_release_.
- Remote store ≥ 2× объёма hot-архивов (30 дней × ≤ 512 MB × 2 символа ≈ ≤ 30 GB).
- DVC не трогает hot-данные replay: `data/live` используется рекордером, DVC
  работает с копиями в remote (push/pull, не in-place).
- Chain-hash каждого snapshot'а пишется в `reports/` и сравнивается между
  снапшотами (данные монотонны: chain новой сессии ≠ старой, u-continuity
  проверяется валидатором).
