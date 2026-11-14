# Статус работы (обновлено 2026-11-11)

## Сделано
- CLAUDE.md (режим оркестратора) в корне репозитория.
- Источники (шаг 0, часть 1):
  - PoolManager v4, Base: `0x498581ff718922c3f8e6a244956af099b2652b2b`,
    StateView: `0xa3c0c9b65bad0b08107aa264b0f3db444b867a71` —
    https://docs.uniswap.org/contracts/v4/deployments (раздел Base, 8453).
  - События — https://github.com/Uniswap/v4-core/blob/main/src/interfaces/IPoolManager.sol
    - Initialize(bytes32,address,address,uint24,int24,address,uint160,int24)
      topic0 0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438
    - Swap(bytes32,address,int128,int128,uint160,uint128,int24,uint24)
      topic0 0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f
    - ModifyLiquidity(bytes32,address,int24,int24,int256,bytes32)
      topic0 0xf208f4912782fd25c7f114ca3723a2d5dd6f3bcc3ac8db5af63baa85f711d5ec
- Проверка знаков на 3 tx (скрипт `scripts/verify_swap_sign.py`, RPC base-rpc.publicnode.com):
  - 0x4d7331bd40a3232f998092221448fd8e6a71d23aab6651a0117a15211853c59a (WETH/токен)
  - 0xd21311c667e96429c8d260f13f1dd2949f67a2e4f1fe8a2bb928fe35ec32df75 (ETH/токен)
  - 0x0c731fd73607180232ea16f1df4aa5790ffc15839f77b4bffebccd5beb3af0db (USDC/токен)
  - Вывод: amount0/amount1 — с точки зрения свопера: отрицательное = свопер заплатил
    в пул, положительное = получил из пула (natspec в коде говорит обратное — верить факту).
  - Swap.liquidity = активная ликвидность пула ПОСЛЕ свопа (совпало с
    StateView.getLiquidity на конце блока во всех 3 случаях).
  - Для хуков с собственным учётом (custom accounting) возможны расхождения —
    проверить на 5 топ-хуках.

## Токен HyperSync — решено
- После удаления старого секрета и повторного ввода network secret для
  base.hypersync.xyz работает (проверено запросом 2026-11-11). В скриптах токен не нужен:
  прокси подставляет его сам; если библиотека требует значение — `proxy-injected`.

## Шаг 0 — выполнен
- Перепись: `scripts/census_7d.py`, `data/step0/*.csv`, `data/step0/meta.json`
  (окно 2026-11-04..2026-11-11 UTC, 14 508 пулов; проверено пересчётом 3 пулов).
- Разбор топ-5 хуков: `docs/step0_hooks.md`.
- Внимание: колонка `creator` (tx.from Initialize) для Doppler/Zora — бандлер ERC-4337;
  «не создатель» надо определять по sender ModifyLiquidity / tx.to / UserOperationEvent.sender.

## Шаги 1–4 — выполнены (2026-11-12)
- Шаг 1: 34 653 пула (12.10–10.11 UTC), сырые данные только в scratchpad (не в git), скрипт `scripts/pull_30d.py`.
- Шаг 2: `data/step2/`, `docs/step2_stats.md`. Сверка 10 пулов с GeckoTerminal: `data/step2/crosscheck_10_pools.csv`.
- Шаг 3: `data/step3/`, `docs/step3_sim.md`; сводка группа × половина × фильтр: `data/step3/summary_by_group_half.csv`.
  Две модели: hist (по ТЗ, путь цены исторический) и resim (наша покупка и позиция встроены в тик-карту).
  Ошибка двойного учёта комиссии хука Clanker исправлена; тест пересчитан один раз после исправления.
- Шаг 4: `data/step4/`, `docs/step4_who.md`.

## Бот
- Этап 1 (replay на anvil-форке) выполнен 2026-11-14. Статус бота — в `bot/STATUS.md`, отчёт —
  `docs/bot_stage1_replay.md`.

## Дальше
Ждём решения пользователя.
