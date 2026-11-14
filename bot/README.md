# nlbot: бот для пулов фермы 0x1ca0abb8 (Uniswap v4, Base)

Бот находит пул оператора, ждёт покупки кластера фермы, покупает на $10 и продаёт всё через 4 с.
Архитектура описана в `docs/ARCHITECTURE.md`, итог replay этапа 1 — в `docs/bot_stage1_replay.md`, статус — в
`bot/STATUS.md`. Все адреса и параметры лежат в конфиге `bot/configs/base_farm_1ca0abb8.toml`.

Все команды выполняются из корня репозитория.

## Установка

```bash
python3 -m venv var/venv && var/venv/bin/pip install -e "bot[replay,dev]"
```

Нужны Python 3.11+ и Foundry (anvil) в `~/.foundry/bin` (путь задаётся в `[fork] anvil_bin`). Venv, журнал,
кэши, логи и данные форка лежат в `var/`, эта папка в `.gitignore`.

## Режимы

| Что | Команда |
|---|---|
| Replay: исторические пулы на anvil-форке, журнал и CSV в `data/bot/` | `var/venv/bin/nlbot replay` |
| Replay первых N пулов (отладка) | `var/venv/bin/nlbot replay --limit 3` |
| Shadow: подписка на новые блоки через RPC, сигналы в журнал, без сделок | `var/venv/bin/nlbot shadow --seconds 600` |
| Live: реальные сделки, см. ниже | `BOT_PRIVATE_KEY=… var/venv/bin/nlbot live --live` |
| Отчёт по журналу | `var/venv/bin/nlbot report --mode replay` |
| Kill switch: немедленно закрыть вход | `var/venv/bin/nlbot kill --reason "…"` |
| Снять kill switch | `var/venv/bin/nlbot kill --clear` |
| Проверки | `cd bot && ../var/venv/bin/ruff check . && ../var/venv/bin/mypy && ../var/venv/bin/pytest -q` |

Другой конфиг задаётся так: `var/venv/bin/nlbot --config bot/configs/<файл>.toml <режим>`.

### Replay

- Отбор пулов: `replay.targets_csv` (`data/cluster/fastexit_trades.csv`), вход C, период 0,2 с. Это все 33
  пула. Детектору передаются только окна блоков вокруг создания этих пулов. Пул и сигнал он находит сам.
- Каждая сделка проходит на отдельном anvil-форке (до `fork.workers` параллельно, порты от `fork.base_port`). На
  форке используется публичный ключ anvil-dev, а не ключ из env. Каждый процесс anvil останавливается после
  своего пула.
- Ожидание sim берётся из импортированного `scripts/cluster_sim.py` (`sim`). Для этого нужны parquet
  исследования по путям, которые зашиты в `scripts/cluster_sim.py` (scratchpad), и зависимости `[replay]`.
- Результат пишется в журнал `var/journal_base_farm_1ca0abb8.sqlite` (режим replay перезаписывается) и в CSV:
  `data/bot/replay_trades.csv`, `replay_hist_txs.csv`, `replay_detector.csv`, `replay_detector_pools.csv`.

### Shadow

Shadow опрашивает `eth_blockNumber`, затем `eth_getLogs` (Initialize и ModifyLiquidity всех пулов, Swap с
отправителем фермы) и полные блоки (транзакции в контракт выплат). Реестр выплат при старте загружается из
HyperSync. Сигналы и решение risk пишутся в журнал. Сделок нет. На этапе 1 это каркас, основная работа над ним —
этап 2.

### Live

Live **не запускался**. Он стартует, только если выполнены все условия:

1. Явный флаг `--live`.
2. Ключ в переменной окружения `BOT_PRIVATE_KEY` (имя задаёт `trading.key_env`). Ключ anvil-dev отвергается.
3. Вход открыт: нет kill-файла и halt.
4. Интерактивная консоль, в которой введена фраза `I ACCEPT REAL LOSSES`.

Без выполнения всех условий команда завершается с кодом 2. Клиент RPC отказывает в
`eth_sendRawTransaction` к нелокальному узлу без объекта `LiveAuthorization`, а этот объект создаёт только
`cli live`. В live нет значения sim, поэтому стоп 2 («факт хуже sim») там не вычисляется. Это задача этапа 2.

## Риск (кратко)

- Ставка $10, одна позиция одновременно.
- Лимит теста $200 — это оборот, то есть сумма ставок открытых сделок: максимум 20 входов.
- Дневной лимит убытка $30 по суткам UTC.
- Стопы с выключением: снятие ликвидности до выхода (сразу), факт хуже sim больше чем на 30 % ставки в среднем
  после 5 сделок, ошибка продажи.
- Kill-файл `var/KILL`.

Формулы приведены в `docs/ARCHITECTURE.md`, раздел «Риск».
