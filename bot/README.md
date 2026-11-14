# nlbot: бот для пулов фермы 0x1ca0abb8 (Uniswap v4, Base)

Бот находит пул оператора, ждёт покупки кластера фермы, покупает на $10 и продаёт всё через N с после блока сигнала
(`trading.exit_after_signal_s`, сейчас 8 с; выбор — `docs/bot_exit_rule.md`).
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
| Replay с другой задержкой входа (с от блока сигнала; по умолчанию `trading.entry_delay_target_s` = 0,8 с = S + 4) | `var/venv/bin/nlbot replay --entry-delay-s 3.0` |
| Shadow на живой сети до SIGINT/SIGTERM/kill (3–5 суток), без сделок | `var/venv/bin/nlbot shadow` |
| Shadow на N секунд | `var/venv/bin/nlbot shadow --seconds 900` |
| Shadow + синтетический сигнал по свежему блоку раз в 30 с (замер задержки) | `var/venv/bin/nlbot shadow --synthetic <pool_id>:<блок Initialize>` |
| Исторический реплей живого режима по диапазону блоков | `var/venv/bin/nlbot shadow --from-block A --to-block B` |
| Отчёт shadow (markdown в `var/shadow_report.md`) | `var/venv/bin/nlbot report --mode shadow` |
| То же + CSV вариантов выхода (строка на сигнал × N) | `var/venv/bin/nlbot report --mode shadow --exits-csv data/bot/exit_rule_trades.csv` |
| Live: реальные сделки, см. ниже | `BOT_PRIVATE_KEY=… var/venv/bin/nlbot live --live` |
| Отчёт по журналу (markdown в `var/report_replay.md`, путь — `--out`) | `var/venv/bin/nlbot report --mode replay` |
| Kill switch: немедленно закрыть вход | `var/venv/bin/nlbot kill --reason "…"` |
| Снять kill switch | `var/venv/bin/nlbot kill --clear` |
| Проверки | `cd bot && ../var/venv/bin/ruff check . && ../var/venv/bin/mypy && ../var/venv/bin/pytest -q` |

Другой конфиг задаётся так: `var/venv/bin/nlbot --config bot/configs/<файл>.toml <режим>`.

### Replay

- Отбор пулов: `replay.targets_csv` (`data/cluster/fastexit_trades.csv`), вход C, период 0,2 с. Это все 33
  пула. Вход — в блок S + ceil(`trading.entry_delay_target_s` / 0,2 с) = S + 4 (0,8 с), выход — X = S + 40 (8 с). Детектору передаются только окна блоков вокруг создания этих пулов. Пул и сигнал он находит сам.
- Каждая сделка проходит на отдельном anvil-форке (до `fork.workers` параллельно, порты от `fork.base_port`). На
  форке используется публичный ключ anvil-dev, а не ключ из env. Каждый процесс anvil останавливается после
  своего пула.
- Ожидание sim берётся из импортированного `scripts/cluster_sim.py` (`sim`). Для этого нужны parquet
  исследования по путям, которые зашиты в `scripts/cluster_sim.py` (scratchpad), и зависимости `[replay]`.
- Результат пишется в журнал `var/journal_base_farm_1ca0abb8.sqlite` (режим replay перезаписывается) и в CSV:
  `data/bot/replay_trades.csv`, `replay_hist_txs.csv`, `replay_detector.csv`, `replay_detector_pools.csv`; `--entry-delay-s 3.0` в
  отдельный прогон не пишет: сравнение S + 15 лежит в `replay_trades_entry_s15.csv` (копия, сделана вручную).

### Shadow

Только чтение: ни одной транзакции. Отчёт этапа 2 — `docs/bot_stage2_shadow.md`, параметры — секция `[shadow]`
конфига.

- **Канал.** WebSocket `shadow.ws_url` (PublicNode): `eth_subscribe` newHeads и два фильтра logs PoolManager —
  Initialize/ModifyLiquidity всех пулов и Swap с `Swap.sender` = UniversalRouter фермы. HTTP `shadow.http_url` нужен
  для eth_call, `eth_getTransactionByHash` (tx.from сигнала), дозаполнения пропусков и запасного опроса. Платный
  провайдер подключается заменой обоих URL.
- **Устойчивость.** Нет сообщений `head_stale_s` секунд или сокет закрыт — переподключение с паузой от
  `reconnect_min_s` до `reconnect_max_s`. На время паузы включается HTTP-опрос. Пропущенные блоки дозаполняются
  `eth_getLogs` с курсора, дубликаты отбрасываются. Initialize без ликвидности забывается через
  `pending_init_max_blocks`, кэши ограничены. Лог `var/logs/shadow.log` ротируется (`log_max_bytes` × `log_backups`).
- **Выплаты оператора.** Реестр загружается из HyperSync при старте и дочитывается каждые `funding_refresh_s`. Если
  пул подходит под шаблон, а создатель неизвестен, реестр дочитывается сразу.
- **На сигнал.** Решение risk (без принуждения: «вошёл бы / пропустил бы»). Затем стадии готовности: Quoter →
  calldata → `eth_estimateGas` от эфемерного адреса с балансом через state override → подпись buy, approve и
  Permit2.approve **случайным ключом в памяти**, который сразу выбрасывается. Ничего не отправляется.
  Гипотетический вход B — первый блок после момента «готово»; выход X = S + N / 0,2 с (N = `exit_after_signal_s`,
  отсчёт от блока сигнала S). Если B ≥ X, вход не делается (`risk_reason = entry_after_exit`). Кроме основного X
  оцениваются варианты `shadow.exit_variants_s` (3, 4, 5, 6, 7, 8, 9, 10, 12 с, таблица `shadow_exits`). Когда голова проходит
  max(X, X_v, конец окна liq_win) + 2 (самый дальний вариант 12 с = S + 60, оценка в S + 62), считаются результат Quoter и sim,
  а также снятие ликвидности. Ожидание дальнего варианта не блокирует новые сигналы, а «одна позиция» для основного
  выхода освобождается по блоку X (`shadow_eval.EvalQueue`).
- **Окно 6–10 с.** Для каждого сигнала пишется, снимал ли кто-либо ликвидность пула (ModifyLiquidity < 0) в блоках
  B + 30 … B + 50 включительно (6–10 с после блока гипотетического входа B; границы — `shadow.liq_window_from_s` и
  `liq_window_to_s`), с блоком и временем в мс после метки блока B. Колонки `liq_win_*` в `shadow` и в `--exits-csv`,
  в отчёте — «снятие в окне после входа: N из M». Старый журнал дополняется колонками при открытии (NULL у старых строк). Всё пишется в журнал (таблицы
  `runs`, `shadow`, `heartbeat`, `signals`, `risk_events`).
- **Остановка.** SIGINT/SIGTERM, `--seconds` или kill-файл (`nlbot kill`). Запущенные оценки дожидаются
  завершения, итоги запуска пишутся в `runs`, отчёт — в `var/shadow_report.md`. Если kill-файл уже есть, shadow
  не стартует.

#### Запуск на 3–5 суток (сервер владельца)

Требования: Linux, Python 3.11+, 1 vCPU, 1 ГБ RAM (RSS процесса около 150 МБ), 1 ГБ диска под `var/`, исходящий
HTTPS/WSS к `base-rpc.publicnode.com` и `base.hypersync.xyz`, часы синхронизированы по NTP (chrony или
systemd-timesyncd). Для sim нужны `pip install -e "bot[replay]"` и файлы `data/step1/eth_usd_hourly.csv`,
`data/cluster/eth_usd_hourly_forward.csv`, `data/step3/gas_sample.csv` из репозитория. Без них shadow работает,
только sim_status = unavailable.

```bash
python3 -m venv var/venv && var/venv/bin/pip install -e "bot[replay,dev]"
chronyc tracking            # или timedatectl: смещение часов должно быть единицы мс
# вариант 1: tmux
tmux new -d -s nlbot 'var/venv/bin/nlbot shadow'
# вариант 2: nohup
nohup var/venv/bin/nlbot shadow > var/logs/shadow.stdout 2>&1 &
# остановка: tmux send-keys -t nlbot C-c | kill -TERM <pid> | var/venv/bin/nlbot kill --reason stop
var/venv/bin/nlbot report --mode shadow   # в любой момент, в том числе во время работы
```

Вариант 3 — systemd (`/etc/systemd/system/nlbot-shadow.service`, пути подставить):

```ini
[Unit]
Description=nlbot shadow (read-only)
After=network-online.target
[Service]
WorkingDirectory=/opt/newlistings
ExecStart=/opt/newlistings/var/venv/bin/nlbot shadow
KillSignal=SIGTERM
TimeoutStopSec=180
Restart=on-failure
RestartSec=30
[Install]
WantedBy=multi-user.target
```

`systemctl enable --now nlbot-shadow`. После остановки через kill-файл `Restart=on-failure` процесс не
перезапускает: shadow завершается с кодом 0. Перед новым запуском — `nlbot kill --clear`.

#### Токен HyperSync на сервере

Токен HyperSync (`ENVIO_API_TOKEN`) задаётся переменной окружения на сервере, в репозиторий он не попадает. Без него
история сигналов не читается, и shadow падает с HTTP 401. Токен берут в своём аккаунте envio.dev. Windows, PowerShell:
`setx ENVIO_API_TOKEN "<токен>"`, затем открыть новое окно PowerShell. Значение в чат присылать не нужно.

#### Что смотреть в отчёте (`nlbot report --mode shadow`)

- Строка запуска: длительность, обрывы WS и пропуски блоков (должны быть единицы и дозаполнены).
- Сигналы и статусы: сколько `done`, сколько `entry_after_exit`, `error`.
- Задержка по стадиям (recv→ready, block→ready): медианы и p90 для выбора блока входа.
- «Гипотетический результат и ликвидность»: сумма и медиана Quoter и sim, в плюсе X из N; **снята раньше выхода** и
  **снятие в окне 6–10 с**; стопы, которые сработали бы.
- Варианты выхода 3…12 с: медиана и сумма по N, число снятий ликвидности до выхода. `--exits-csv` — те же данные по
  сигналам в CSV.

#### Критерии перехода к live (заданы владельцем)

1. За время shadow **нет ни одного снятия ликвидности до нашего выхода** (строка «снята раньше выхода»: 0 из N).
2. **Медиана гипотетического результата не ниже нуля** (Quoter и sim; медиана по оценённым сигналам с разрешённым входом).

Критерии проверяются по отчёту. Выполнены они или нет — решает владелец. Число сигналов за 3–5 суток может быть
малым (1–2 в сутки в последние дни): медиана по нескольким сделкам слабое свидетельство.

#### Кто запускает live

- Запускает live только владелец (флаг `--live`, фраза `I ACCEPT REAL LOSSES`, интерактивная консоль).
- Ключ — только в переменной окружения `BOT_PRIVATE_KEY` на VPS: не в конфиге, не в репозитории, не в журнале.
- Стоп-правила прежние (раздел «Риск»). Первое: **одно снятие ликвидности до выхода выключает бота** (halt, kill-файл
  `var/KILL`; `tests/test_risk.py::test_liquidity_removed_halts_immediately`). Снять kill-файл можно только вручную:
  `nlbot kill --clear`.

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
