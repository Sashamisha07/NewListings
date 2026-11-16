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

Нужны Python 3.11+ (зависимость `psutil` ставится сама: замер RSS в heartbeat на Linux и Windows) и Foundry (anvil) в `~/.foundry/bin` (путь задаётся в `[fork] anvil_bin`). Venv, журнал,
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
| Реплей **живого пути** (заголовки, модельные часы, реестр выплат «на момент блока»), диагностика пропусков live | `var/venv/bin/nlbot --config <копия конфига с журналом в var/diag> shadow --replay-live --from-block A --to-block B [--replay-without liq]` |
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
  `reconnect_min_s` до `reconnect_max_s`. На время паузы включается HTTP-опрос. Initialize без ликвидности забывается через
  `pending_init_max_blocks`, кэши ограничены. Лог `var/logs/shadow.log` ротируется (`log_max_bytes` × `log_backups`).
  - **Ошибки RPC.** Все HTTP-запросы идут через общий ограничитель (`rpc_min_interval_s`, не чаще одного запроса за интервал
    на все потоки). 429, 403, 5xx, таймаут и сетевая ошибка повторяются до `rpc_retries` раз с паузой `rpc_backoff_base_s · 2^k`
    (не больше `rpc_backoff_max_s`, минус случайные до `rpc_backoff_jitter` её длины) и не короче заголовка `Retry-After`
    (не больше `rpc_retry_after_max_s`). Если запрос так и не удался, shadow не падает: событие пропускается, в таблицу
    `feed_events` пишется `rpc_error` (блок, tx, причина), в лог — WARNING, дальше работа идёт. Тот же принцип у котировки
    (сигнал идёт без `quote_out`), курса ETH/USD (держится последний), оценок выхода (строка `shadow` получает статус
    `rpc_error`), синтетики, `eth_getLogs` дозаполнения (порция пропускается), обновления выплат HyperSync (повтор через
    `funding_refresh_s`). Число `rpc_error` и повторных попыток — в heartbeat, в `runs` и в `nlbot report`. Фатально падают
    только неустранимые ошибки: конфиг, токен HyperSync (HTTP 401) на старте, kill-файл при запуске, ошибки в коде.
  - **Долгая пауза процесса.** Пропущенные блоки (обрыв или остановка процесса) дочитываются `eth_getLogs` с блока курсора
    порциями по `getlogs_chunk_blocks`, частоту держит тот же ограничитель, дубликаты отбрасываются. Выбрано: пропуск до
    `max_gap_blocks` (20000 блоков, около 1,1 ч при блоке 0,2 с) дочитывается, длиннее — пропускается **целиком** с записью
    `feed_events.gap_skipped` (блоки from/to) и WARNING: сигнал на старом блоке уже нельзя исполнить, а лавина запросов
    опаснее потери. Очередь WS длиннее `ws_backlog_msgs` (процесс стоял, а сокет копил сообщения) сбрасывается, сокет
    переподключается, а пропуск проходит тот же путь. Сигналы из дозаполнения (канал `gap`, а в запасном HTTP-опросе — догнано
    больше `late_gap_blocks`) **запоздалые**: `shadow.source = late`, оцениваются по состоянию на блок сигнала, `detect_lag_s`
    не пишется, в отчёте они отдельной строкой и не попадают в живую задержку и сводку вариантов выхода.
  - **Сеть WS не блокирует цикл.** Подключение WS (DNS, TCP, TLS, подписки), чтение и закрытие идут в отдельных потоках
    (`wsrpc.py`), главный цикл их не ждёт. Пока WS подключается (не дольше `ws_open_deadline_s`, 20 с), ответа нет или идёт
    пауза перед переподключением (`reconnect_min_s` → `reconnect_max_s`, удваивается), работает HTTP-опрос голов и логов; позднее
    подключение брошенной попытки закрывается само. Heartbeat пишется и на пустой такт ленты, поэтому не зависит от WS.
    Таймауты в `[shadow]`: `connect_timeout_s` (рукопожатие, ответ подписки), `ws_open_deadline_s`, `ws_close_timeout_s`,
    `head_stale_s` (нет сообщений — переподключение).
  - **Сторож heartbeat.** Отдельный поток: heartbeat не писался `watchdog_warn_s` (300 с) — WARNING в лог раз в этот
    интервал; `watchdog_kill_s` (900 с) — CRITICAL и немедленное завершение с кодом `watchdog_exit_code` (3), чтобы Планировщик
    задач или systemd перезапустил процесс. Запись в журнал при таком завершении не делается (запуск остаётся «не завершён»).
  - **Консоль не блокирует.** Лог-файл пишется напрямую, консоль — через очередь (`QueueHandler`/`QueueListener`, размер
    `console_queue_size`). Завис вывод (QuickEdit в Windows) — строки теряются только в консоли, процесс и файл не блокируются.
    Необработанная ошибка пишется в файл лога с traceback.
- **Сверка подписки logs.** Пока WS подключён, отдельный поток раз в `log_audit_s` (5 с) читает те же логи по HTTP
  `eth_getLogs` за блоки до курсора − `log_audit_lag_blocks` (10). Лог, которого WS не доставил, идёт в детектор в канале
  `audit` (сигнал из него — `late`), счётчик — `audit_missed`, WARNING не чаще раза в `heartbeat_s`. `log_audit_s = 0` — выключить.
- **Выплаты оператора и проверка создателя** (`shadow_pools.py`). Реестр загружается из HyperSync при старте и дочитывается
  каждые `funding_refresh_s`. Пул по шаблону, создатель которого ещё не в реестре, не отбрасывается: он ждёт проверки
  (`detector.unfunded`, не дольше `creator_check_window_blocks`). Реестр дочитывается сразу, а если с прошлого чтения прошло
  меньше `funding_ondemand_min_s`, то на первом заголовке после этого интервала. Нашлась выплата раньше Initialize — пул принят.
  Реестр покрыл блок Initialize, а выплаты нет — отказ. Покупка кластера через роутер фермы в ждущем пуле — реестр дочитывается
  синхронно до обработки свопа. Покупка кластера в пуле, чьего Initialize в потоке не было, — Initialize и mint ищутся
  `eth_getLogs` по pool id на `creator_check_window_blocks` назад, не раньше блока старта; один поиск на пул, находка — WARNING и
  `feed_events.pool_lookup`. В heartbeat и `runs`: логи потока (`logs_liq`, `logs_swap`), `audits`/`audit_missed`, Initialize
  (`pools_seen`), ждали проверки / приняты после неё (`unfunded`/`promoted`), поиски (`lookups`/`lookups_found`).
- **Реплей живого пути** (`shadow_replay.py`, `--replay-live`). Тот же цикл `Shadow.loop`, что у `run_live`, но события берутся из
  HyperSync по фильтрам подписок, а заголовок выдаётся на каждый блок. Часы модельные: блок × 0,2 с плюс реальное время
  обработки, поэтому таймеры реестра идут как в live. Реестр на старте — до блока A − 1, дальше по таймеру и по требованию «на
  момент блока». Сигналы пишутся как `historical`, запуск — `live-replay`. `--replay-without liq` моделирует подписку, которая не
  доставляет Initialize/ModifyLiquidity. Сверку `log_audit` реплей не проходит: она часть LiveFeed. Журнал — отдельный конфиг в `var/diag`.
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

#### Запуск на Windows Server

1. Установка: Python 3.11+ (python.org, галочка «Add to PATH»), Git. В PowerShell:
   ```powershell
   git clone <адрес репозитория> C:\newlistings; cd C:\newlistings
   python -m venv var\venv
   var\venv\Scripts\pip install -e "bot[replay,dev]"
   ```
   Для sim нужны файлы данных из раздела выше (они в репозитории). Часы синхронизировать: `w32tm /resync`.
2. Токен HyperSync: `setx ENVIO_API_TOKEN "<токен>"`, затем **закрыть окно и открыть новое** (setx действует только в новых
   окнах и сеансах). Проверка: `echo $env:ENVIO_API_TOKEN`.
3. Отключить QuickEdit, иначе щелчок мыши по окну замораживает вывод, а с ним, в старых версиях, и процесс: свойства окна
   (значок в заголовке → «Свойства» → «Параметры») → снять «Выделение мышью». Для всех новых окон: «По умолчанию».
   Само выделение теперь процесс не останавливает (консоль идёт через очередь), но лучше его не включать.
4. Запуск вручную с перенаправлением вывода в файл:
   ```powershell
   cd C:\newlistings
   var\venv\Scripts\nlbot.exe shadow *> var\logs\console.txt
   ```
   Просмотр лога (второе окно): `Get-Content var\logs\shadow.log -Tail 20 -Wait`. Остановка: Ctrl+C в окне процесса
   или `var\venv\Scripts\nlbot.exe kill --reason stop` (перед новым запуском — `nlbot kill --clear`).
5. **Планировщик задач (Task Scheduler) с «перезапуском при сбое» — обязательный способ держать shadow на сервере.** Это
   последняя линия защиты: если процесс завис и сторож завершил его с кодом 3 (нет heartbeat 900 с), или упал по другой причине,
   только Планировщик поднимет его снова; из консольного окна вручную перезапуска не будет. Запуск без окна и перезапуск при сбое:
   «Создать задачу» (не «простую»):
   - Общие: имя `nlbot-shadow`; «Выполнять вне зависимости от регистрации пользователя»; «Выполнять с наивысшими
     правами»; переменная `ENVIO_API_TOKEN` должна быть видна этому пользователю (задана `setx` под ним же).
   - Триггеры: «При запуске компьютера» (задержка 1 минута).
   - Действия: «Запуск программы»; программа `powershell.exe`; аргументы
     `-NoProfile -Command "cd C:\newlistings; var\venv\Scripts\nlbot.exe shadow *> var\logs\console.txt"`;
     «Рабочая папка» `C:\newlistings`.
   - Параметры: «Перезапускать при сбое каждые» 1 минута, «Число попыток перезапуска» 999; снять «Останавливать задачу,
     выполняющуюся дольше» (по умолчанию 3 дня); «Если задача уже выполняется — не запускать новый экземпляр».
   - Условия: снять «Запускать только при питании от сети» и «Останавливать при переходе на питание от батарей».
   Перезапуск Планировщик делает, когда задача завершилась с ошибкой (код ≠ 0, включая 3). Остановка владельцем через
   kill-файл завершается кодом 0 и не перезапускается.
6. Отчёт в любой момент (отдельное окно): `var\venv\Scripts\nlbot.exe report --mode shadow`, файл `var\shadow_report.md`.
   Проверка живости: в `shadow.log` строка heartbeat раз в минуту, `rss` не равен нулю.

#### Токен HyperSync на сервере

Токен HyperSync (`ENVIO_API_TOKEN`) задаётся переменной окружения на сервере, в репозиторий он не попадает. Без него
история сигналов не читается, и shadow падает с HTTP 401. Токен берут в своём аккаунте envio.dev. Windows, PowerShell:
`setx ENVIO_API_TOKEN "<токен>"`, затем открыть новое окно PowerShell. Значение в чат присылать не нужно.

#### Что смотреть в отчёте (`nlbot report --mode shadow`)

- Строка запуска: длительность, обрывы WS, дозаполнения, `gap_skipped` (пропуски, которые не дочитывались), `rpc_error`
  (события, потерянные из-за сбоя RPC); ниже — события канала (`feed_events`). Должны быть единицы.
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
