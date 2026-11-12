# Check 3: получает ли сторонний LP комиссию в пулах трёх хуков (Base, 8453)

Только чтение: без транзакций и коммитов. Дата проверки 2026-11-12.
Вопрос такой. Обычный пользователь добавил позицию через PositionManager `0x7c5f…9bdc` в активном диапазоне цены.
Получает ли эта позиция LP-комиссию со свопов? Или хук забирает комиссию через return delta, а LP-ставка пула равна 0?

Источники кода:
- v4-core: тег `v4.0.0`, коммит `e50237c4`. Файлы `Pool.sol`, `PoolManager.sol`, `Hooks.sol` и `LPFeeLibrary.sol`
  побайтно совпадают с верифицированным исходником PoolManager на Base `0x498581ff718922c3f8e6a244956af099b2652b2b`
  (Sourcify, match). Совпадение проверено в этой работе.
- Код хуков взят из верификации Sourcify (`https://sourcify.dev/server/v2/contract/8453/<addr>?fields=sources`,
  статус `match`). Для каждого файла найден коммит на GitHub с тем же содержимым: у Zora и Clanker файл совпадает
  с HEAD, у Doppler совпадает git blob hash. Поэтому ниже даны permalink-и на GitHub, и номера строк в них равны
  номерам в верифицированном коде.

## Сводная таблица

| hook | lpFee, которую реально берёт PoolManager | комиссия хука через delta | сторонний LP в диапазоне получает комиссию? | эффективная ставка для LP | доказательства |
|---|---|---|---|---|---|
| `0xbdf9…6544` Doppler `DopplerHookInitializer` | Пул с doppler-hook (ключ `DYNAMIC_FEE_FLAG`): `slot0.lpFee`, один раз задана через `updateDynamicLPFee(initData.fee)`. `beforeSwap` нет, override нет. Ончейн 7000 (0,7%). Пул без doppler-hook: статическая fee из PoolKey (0 / 3000 / 10000) | Только если подключён doppler-hook с ON_SWAP (Rehype `0x9982…fdbb`): `afterSwap` возвращает `int128` = fee × выход (exact-in) или вход (exact-out), убывает 80% → 1,05%. Это **сверх** LP-комиссии и мимо feeGrowth. Без doppler-hook delta = 0 | **Да**, пропорционально своей доле in-range ликвидности | `lpFee` пула: 0,7% в пулах с Rehype (сторонний LP делит её с позициями инициализатора и full-range позицией Rehype); 1% / 0,3% в статических; **0 в статических пулах с fee 0** (там комиссии нет ни у кого) | [init fee](https://github.com/whetstoneresearch/doppler/blob/779f4ed22d8f82ac45280866c7e3a58977a0a14e/src/initializers/DopplerHookInitializer.sol#L236-L239), [PoolKey fee](https://github.com/whetstoneresearch/doppler/blob/779f4ed22d8f82ac45280866c7e3a58977a0a14e/src/initializers/DopplerHookInitializer.sol#L273-L279), [_afterSwap](https://github.com/whetstoneresearch/doppler/blob/779f4ed22d8f82ac45280866c7e3a58977a0a14e/src/initializers/DopplerHookInitializer.sol#L528-L560), [Rehype _collectSwapFees](https://github.com/whetstoneresearch/doppler/blob/1f1eadbf8132cb9fb9c49e746d1ea1300e21cadf/src/dopplerHooks/RehypeDopplerHookInitializer.sol#L810-L861); Swap.fee 7000 (180/180), 10000 (131/131), 0 (48/48) |
| `0x0469…50c0` Zora `ZoraV4CoinHook` | Ключ `DYNAMIC_FEE_FLAG`, `slot0.lpFee` = 0 (хук её не задаёт). Пользовательские свопы: override из `beforeSwap` с `OVERRIDE_FEE_FLAG`, 99% → 1% за 10 с, затем 1% (0,01% у Trend-монет). Внутренние свопы (sender = сам хук, ZoraLimitOrderBook или зарегистрированный хук) идут без override, `lpFee` = 0 | Нет: `BeforeSwapDelta` = 0 и `afterSwap` возвращает 0, флагов `*_RETURNS_DELTA` нет | **Да** на пользовательских свопах. На внутренних свопах (конвертация комиссий хука, исполнение лимитных ордеров) комиссии нет ни у кого | 1% (0,01% у Trend) от пользовательских свопов, первые 10 с до 99%; 0 от внутренних | [_beforeSwap](https://github.com/ourzora/zora-protocol/blob/32c2931a444b4405b107a49016dff0059b05b06f/packages/coins/src/hooks/ZoraV4CoinHook.sol#L304-L326), [_calculateLaunchFee](https://github.com/ourzora/zora-protocol/blob/32c2931a444b4405b107a49016dff0059b05b06f/packages/coins/src/hooks/ZoraV4CoinHook.sol#L335-L375), [_afterSwap return 0](https://github.com/ourzora/zora-protocol/blob/32c2931a444b4405b107a49016dff0059b05b06f/packages/coins/src/hooks/ZoraV4CoinHook.sol#L390-L456), [_isInternalSwap](https://github.com/ourzora/zora-protocol/blob/32c2931a444b4405b107a49016dff0059b05b06f/packages/coins/src/hooks/ZoraV4CoinHook.sol#L515-L517); Swap.fee 10000 (66/75), 0 (9/75, все sender = хук) |
| `0xb429…28cc` Clanker `ClankerHookStaticFeeV2` | Ключ `DYNAMIC_FEE_FLAG`. На каждом свопе `updateDynamicLPFee(clankerFee или pairedFee)`. `beforeSwap` возвращает lpFeeOverride = 0 (без флага), значит берётся `slot0.lpFee`. В MEV-фазе (≤ 2 мин) модуль поднимает её через `updateDynamicLPFee`, до 80%. Ставка своя у каждого пула, в том числе бывает 0 | Да: протокольная комиссия хука = 20% от действующей lpFee, через `BeforeSwapDelta` (specified-вход) или `afterSwap int128` (unspecified). Берётся **сверх** LP-комиссии, идёт фабрике Clanker | **Да**, с полной lpFee пропорционально ликвидности. Ограничение: `beforeAddLiquidity` откатывается, пока работает MEV-модуль (≤ 2 мин после создания) | Ровно `lpFee` пула (clankerFee / pairedFee). Свопер платит ≈ 1,2 × lpFee, LP получают ≈ 83% общей комиссии. В пулах с clankerFee = pairedFee = 0 LP получает 0 (хук тоже 0) | [_setFee](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookStaticFeeV2.sol#L40-L50), [_beforeSwap](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L434-L495), [_afterSwap](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L497-L572), [_setProtocolFee](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L98-L100), [_beforeAddLiquidity](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L585-L596); Swap.fee совпадает с clankerFee / pairedFee пула: 100, 10000, 0 (плюс единичные MEV-значения) |

Итог. Ни один из трёх хуков не обнуляет LP-ставку, чтобы забрать комиссию через delta. Схема «lpFee = 0, всё через
delta» есть только у Clanker v5 `TaxLaunchHook` `0x5e32…2acc` (см. step0_hooks.md), и его в этой проверке нет.
У всех трёх сторонняя in-range позиция получает feeGrowth от фактической `lpFee` наравне с позициями лаунчпада.
Комиссии хуков через delta (Rehype у Doppler, 20% protocol fee у Clanker) берутся поверх LP-комиссии и в
feeGrowth не попадают.

## Как v4-core начисляет комиссию (общая часть)

1. **Начальная lpFee.** Для динамического пула она равна 0, пока хук не вызовет `updateDynamicLPFee`:
   [LPFeeLibrary.sol L47-L56](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/libraries/LPFeeLibrary.sol#L47-L56),
   [PoolManager.initialize L127-L133](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/PoolManager.sol#L127-L133),
   [Pool.initialize L100-L107](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/libraries/Pool.sol#L100-L107).
   `updateDynamicLPFee` может вызвать только хук пула, и только если пул динамический:
   [PoolManager.sol L337-L344](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/PoolManager.sol#L337-L344).
2. **Override из beforeSwap.** Он учитывается только в динамическом пуле:
   [Hooks.sol L262](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/libraries/Hooks.sol#L262).
   Если своп вызывает сам хук (`msg.sender == hook`), beforeSwap и afterSwap не вызываются, override = 0:
   [Hooks.sol L252](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/libraries/Hooks.sol#L252),
   [L292](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/libraries/Hooks.sol#L292).
3. **Выбор lpFee в Pool.swap.** Если стоит флаг override (`0x400000`), берётся значение override, иначе
   `slot0.lpFee`. Затем `swapFee = lpFee`, а при ненулевой protocolFee PoolManager комбинирует их:
   [Pool.sol L300-L308](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/libraries/Pool.sol#L300-L308),
   [LPFeeLibrary.isOverride L61-L63](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/libraries/LPFeeLibrary.sol#L61-L63).
   Значит, `lpFeeOverride = 0` без флага означает «взять `slot0.lpFee`», а не «комиссия 0».
4. **Начисление в feeGrowthGlobal.** Комиссия шага (`computeSwapStep(..., swapFee)`) за вычетом protocol fee делится
   на всю текущую in-range ликвидность `result.liquidity`. Разницы между владельцами позиций нет:
   [Pool.sol L361-L368](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/libraries/Pool.sol#L361-L368),
   [L384-L407](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/libraries/Pool.sol#L384-L407),
   запись в состояние [L444-L449](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/libraries/Pool.sol#L444-L449).
   Позиция получает `feeGrowthInside` при любом изменении ликвидности или сборе (decrease на 0):
   [Pool.sol L184-L189](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/libraries/Pool.sol#L184-L189),
   [Position.update L76-L81](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/libraries/Position.sol#L76-L81).
5. **Событие Swap.** Поле `fee` равно `swapFee`, то есть применённой LP-ставке (с protocol fee, если она есть):
   [PoolManager.sol L232-L248](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/PoolManager.sol#L232-L248).
   Дельты хука применяются после события и в feeGrowth не идут: они ложатся на счёт хука
   ([PoolManager.sol L218-L224](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/PoolManager.sol#L218-L224)).
   Ончейн `slot0.protocolFee` = 0 во всех 9 пулах выборки, поэтому там `Swap.fee` = lpFee.

Хуки сами собирают комиссии только своих позиций (Doppler FeesManager, Zora `collectFees`, Clanker-локер). На
начисление feeGrowth сторонней позиции это не влияет.

## Ончейн-проверка: поле `fee` в событиях Swap

Источник: HyperSync, события `Swap` от PoolManager `0x4985…2b2b` (topic0 `0x40e9…112f`, topic1 = pool id), блоки
53 480 000 … 56 386 344. Всего 785 уникальных логов в 9 пулах (выборка вручную: по 2–4 пула на хук, у каждого
30–400 свопов, разные типы fee). `slot0` прочитан через StateView `0xa3c0…7a71`, параметры Clanker через `eth_call`
на `base-rpc.publicnode.com` (2026-11-12, latest).

| хук | пул | тип ключа | slot0.lpFee / прочее | распределение Swap.fee (число событий) | sender событий с fee 0 |
|---|---|---|---|---|---|
| Doppler | `0x30bed1cc…9756` | dynamic | lpFee 7000 | 7000: 44 | — |
| Doppler | `0x12062ea6…ff48` | dynamic | lpFee 7000 | 7000: 136 | — |
| Doppler | `0x404a3c80…3c3c` | static 10000 | lpFee 10000 | 10000: 131 | — |
| Doppler | `0xc44d1acf…df19` | static 0 | lpFee 0 | 0: 48 | роутеры (LP-комиссии в пуле нет по конструкции) |
| Zora | `0x59c6fb1f…911e` | dynamic | lpFee 0 (override на свопе) | 10000: 32; 0: 4 | 4 из 4: сам хук `0x0469…50c0` |
| Zora | `0x8ca1ec05…31c5` | dynamic | lpFee 0 (override на свопе) | 10000: 34; 0: 5 | 5 из 5: сам хук `0x0469…50c0` |
| Clanker | `0xc2927446…1644` | dynamic | clankerFee = pairedFee = 100; lpFee 100 | 100: 67; 66677: 1 (MEV-фаза) | — |
| Clanker | `0x884056c5…d508` | dynamic | clankerFee = pairedFee = 10000; lpFee 10000 | 10000: 237 | — |
| Clanker | `0x2a0f35ce…8379` | dynamic | clankerFee = pairedFee = 0; lpFee 0 | 0: 42; 3334, 1012, 138, 22: по 1 (убывающая MEV-фаза) | роутеры (ставка пула 0) |

Как это читать:
- **Clanker.** `Swap.fee` равна сконфигурированной `clankerFee`/`pairedFee`, а не нулю. Значит, LP-ставка реально
  применяется и идёт в feeGrowth. Протокольная комиссия 20% в `Swap.fee` не видна, потому что берётся через delta.
  В пулах с нулевой ставкой (как `0x2a0f…8379`) LP не получает ничего, но и хук ничего не берёт (20% от 0).
- **Zora.** Пользовательские свопы идут с 1%. Свопы с fee 0 инициирует сам хук (конвертация комиссий в
  `_afterSwap`), их освобождает от комиссии [Hooks.sol L252](https://github.com/Uniswap/v4-core/blob/e50237c43811bd9b526eff40f26772152a42daba/src/libraries/Hooks.sol#L252)
  при `slot0.lpFee` = 0. Свопов от ZoraLimitOrderBook `0x7777…497b` в выборке не было. По коду они тоже идут без
  override и платят lpFee = 0.
- **Doppler.** `Swap.fee` = 7000 в динамических пулах, в том числе на свопах, которые вызывает сам Rehype
  `0x9982…fdbb` (82 из 136 и 27 из 44 событий). Комиссия Rehype в `Swap.fee` не входит, она берётся через `afterSwap` delta.

---

## 1. `0xbdf938149ac6a781f94faa0ed45e6a0e984c6544` — Doppler DopplerHookInitializer

Код: [DopplerHookInitializer.sol @779f4ed2](https://github.com/whetstoneresearch/doppler/blob/779f4ed22d8f82ac45280866c7e3a58977a0a14e/src/initializers/DopplerHookInitializer.sol)
(blob совпадает с верификацией Sourcify адреса `0xbdf9…6544`). Doppler-hook Rehype:
[RehypeDopplerHookInitializer.sol @1f1eadbf](https://github.com/whetstoneresearch/doppler/blob/1f1eadbf8132cb9fb9c49e746d1ea1300e21cadf/src/dopplerHooks/RehypeDopplerHookInitializer.sol)
(blob совпадает с верификацией `0x9982…fdbb`).

**a) Какую lpFee берёт PoolManager.**
- В PoolKey пишется `DYNAMIC_FEE_FLAG`, если задан doppler-hook, иначе `initData.fee` как статическая ставка:
  [L273-L279](https://github.com/whetstoneresearch/doppler/blob/779f4ed22d8f82ac45280866c7e3a58977a0a14e/src/initializers/DopplerHookInitializer.sol#L273-L279).
- Для динамического пула сразу после init вызывается `poolManager.updateDynamicLPFee(poolKey, fee)` с той же
  `initData.fee`: [L236-L239](https://github.com/whetstoneresearch/doppler/blob/779f4ed22d8f82ac45280866c7e3a58977a0a14e/src/initializers/DopplerHookInitializer.sol#L236-L239).
  Позже ставку может менять только doppler-hook этого пула через инициализатор, максимум `MAX_LP_FEE`:
  [L425-L431](https://github.com/whetstoneresearch/doppler/blob/779f4ed22d8f82ac45280866c7e3a58977a0a14e/src/initializers/DopplerHookInitializer.sol#L425-L431).
  Rehype этот метод не вызывает: `updateDynamicLPFee` в RehypeDopplerHookInitializer.sol не встречается.
- Флага `beforeSwap` нет ([getHookPermissions L563-L580](https://github.com/whetstoneresearch/doppler/blob/779f4ed22d8f82ac45280866c7e3a58977a0a14e/src/initializers/DopplerHookInitializer.sol#L563-L580)),
  поэтому override нет и применяется `slot0.lpFee` (Pool.sol L303-L305).
- Ончейн: lpFee = 7000 в обоих динамических пулах выборки, Swap.fee = 7000 в 180 из 180 событий. Статические
  пулы: Swap.fee = 10000 (131/131) и 0 (48/48).

**b) Комиссия через delta.** `_afterSwap` вызывает `onSwap` у doppler-hook с флагом ON_SWAP и возвращает его
`int128` как afterSwap-delta: [L528-L560](https://github.com/whetstoneresearch/doppler/blob/779f4ed22d8f82ac45280866c7e3a58977a0a14e/src/initializers/DopplerHookInitializer.sol#L528-L560).
Если doppler-hook нет, delta = 0. Rehype считает `feeAmount = feeBase × currentFee / 1e6`. `feeBase` здесь —
выход свопа (exact-in) или вход (exact-out) уже после LP-комиссии, валюта unspecified:
[_collectSwapFees L810-L861](https://github.com/whetstoneresearch/doppler/blob/1f1eadbf8132cb9fb9c49e746d1ea1300e21cadf/src/dopplerHooks/RehypeDopplerHookInitializer.sol#L810-L861).
`currentFee` линейно убывает: [L755-L799](https://github.com/whetstoneresearch/doppler/blob/1f1eadbf8132cb9fb9c49e746d1ea1300e21cadf/src/dopplerHooks/RehypeDopplerHookInitializer.sol#L755-L799),
максимум 80% ([RehypeTypes.sol L46](https://github.com/whetstoneresearch/doppler/blob/1f1eadbf8132cb9fb9c49e746d1ea1300e21cadf/src/types/RehypeTypes.sol#L46)),
по step0 ончейн 80% → 1,05% за 14 с. Распределение: 5% владельцу Airlock
([L848-L858](https://github.com/whetstoneresearch/doppler/blob/1f1eadbf8132cb9fb9c49e746d1ea1300e21cadf/src/dopplerHooks/RehypeDopplerHookInitializer.sol#L848-L858),
[RehypeTypes.sol L58](https://github.com/whetstoneresearch/doppler/blob/1f1eadbf8132cb9fb9c49e746d1ea1300e21cadf/src/types/RehypeTypes.sol#L58)),
остаток бенефициарам или в full-range позицию хука (по step0 71,4% / 28,6%). Вся эта сумма идёт мимо feeGrowth.
Свои свопы Rehype (sender = Rehype) от этой комиссии освобождены
([L160-L162](https://github.com/whetstoneresearch/doppler/blob/1f1eadbf8132cb9fb9c49e746d1ea1300e21cadf/src/dopplerHooks/RehypeDopplerHookInitializer.sol#L153-L162)),
но LP-комиссию 0,7% платят (см. ончейн-таблицу).

**c) Вывод.** Сторонняя in-range позиция получает feeGrowth от `lpFee` пула пропорционально своей ликвидности.
Ограничений на добавление нет: `beforeAddLiquidity` отсутствует, `afterAddLiquidity` только эмитит событие
([L502-L512](https://github.com/whetstoneresearch/doppler/blob/779f4ed22d8f82ac45280866c7e3a58977a0a14e/src/initializers/DopplerHookInitializer.sol#L502-L512)).
Ставка по типам пулов:
- пулы с Rehype: 0,7% (ончейн). Комиссия Rehype (≥ 1,05% от выхода) достаётся Doppler, бенефициарам и
  full-range позиции Rehype, сторонний LP с неё ничего не получает;
- статические пулы: 1% или 0,3%;
- статические пулы с fee 0 (369 из 455 статических по step0): LP получает **0**, но и хук ничего не берёт
  (delta = 0 без doppler-hook).

---

## 2. `0x0469a4bd3724dc86c9542f4694c976da13c450c0` — Zora ZoraV4CoinHook

Код: [ZoraV4CoinHook.sol @32c2931a](https://github.com/ourzora/zora-protocol/blob/32c2931a444b4405b107a49016dff0059b05b06f/packages/coins/src/hooks/ZoraV4CoinHook.sol)
и [CoinConstants.sol @32c2931a](https://github.com/ourzora/zora-protocol/blob/32c2931a444b4405b107a49016dff0059b05b06f/packages/coins/src/libs/CoinConstants.sol).
Оба файла побайтно совпадают с верификацией Sourcify.

**a) Какую lpFee берёт PoolManager.**
- Все 2790 пулов хука за неделю имеют ключ fee = `0x800000` (dynamic), см. pools_7d.csv. `updateDynamicLPFee` в
  исходниках хука не встречается, поэтому `slot0.lpFee` = 0. Ончейн это подтверждено в 2 из 2 пулов выборки.
- На пользовательском свопе `_beforeSwap` возвращает `_calculateLaunchFee(coin)`:
  [L304-L326](https://github.com/ourzora/zora-protocol/blob/32c2931a444b4405b107a49016dff0059b05b06f/packages/coins/src/hooks/ZoraV4CoinHook.sol#L304-L326).
  Значение всегда идёт с `OVERRIDE_FEE_FLAG`: `LP_FEE_V4` = 1%, `TREND_LP_FEE_V4` = 0,01% либо убывание
  99% → 1% за 10 с: [L335-L375](https://github.com/ourzora/zora-protocol/blob/32c2931a444b4405b107a49016dff0059b05b06f/packages/coins/src/hooks/ZoraV4CoinHook.sol#L335-L375);
  константы в [CoinConstants.sol L54-L74](https://github.com/ourzora/zora-protocol/blob/32c2931a444b4405b107a49016dff0059b05b06f/packages/coins/src/libs/CoinConstants.sol#L54-L74).
  Pool.swap применяет её как lpFee (Pool.sol L303-L304).
- Внутренние свопы: `_isInternalSwap` (sender = хук, `zoraLimitOrderBook` или зарегистрированный хук,
  [L515-L517](https://github.com/ourzora/zora-protocol/blob/32c2931a444b4405b107a49016dff0059b05b06f/packages/coins/src/hooks/ZoraV4CoinHook.sol#L515-L517))
  получают override 0 без флага ([L310-L312](https://github.com/ourzora/zora-protocol/blob/32c2931a444b4405b107a49016dff0059b05b06f/packages/coins/src/hooks/ZoraV4CoinHook.sol#L310-L312)).
  Если своп вызывает сам хук, v4-core вообще пропускает beforeSwap (Hooks.sol L252). В обоих случаях берётся
  `slot0.lpFee` = 0.
- Ончейн: Swap.fee = 10000 в 66 из 75 событий. Остальные 9 с fee 0 все от sender = хук.

**b) Комиссия через delta.** Нет. `_beforeSwap` возвращает `BeforeSwapDelta.wrap(0)`
([L325](https://github.com/ourzora/zora-protocol/blob/32c2931a444b4405b107a49016dff0059b05b06f/packages/coins/src/hooks/ZoraV4CoinHook.sol#L325)),
а `_afterSwap` возвращает 0 ([L455](https://github.com/ourzora/zora-protocol/blob/32c2931a444b4405b107a49016dff0059b05b06f/packages/coins/src/hooks/ZoraV4CoinHook.sol#L455)).
Флагов `*_RETURNS_DELTA` в адресе нет (биты 0x10c0). Вся комиссия хука — это LP-комиссия его собственных позиций:
он собирает её (`V4Liquidity.collectFees`, [L411](https://github.com/ourzora/zora-protocol/blob/32c2931a444b4405b107a49016dff0059b05b06f/packages/coins/src/hooks/ZoraV4CoinHook.sol#L411)),
20% реинвестирует и 80% распределяет (L415-L427).

**c) Вывод.** Сторонняя in-range позиция получает feeGrowth от 1% (0,01% у Trend-монет, до 99% в первые 10 с)
со всех пользовательских свопов, наравне с позициями хука. Добавление не ограничено (флага `beforeAddLiquidity` нет).
С внутренних свопов (конвертация комиссий хука, исполнение лимитных ордеров) LP-комиссия 0, этот объём
сторонний LP ничего не приносит. Реинвест хука (20% его комиссий) увеличивает ликвидность хука и снижает долю
стороннего LP, но ставку не меняет.

---

## 3. `0xb429d62f8f3bffb98cdb9569533ea23bf0ba28cc` — Clanker v4.1 ClankerHookStaticFeeV2

Код: [ClankerHookStaticFeeV2.sol @b004c2ed](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookStaticFeeV2.sol)
и [ClankerHookV2.sol @b004c2ed](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol).
Оба файла побайтно совпадают с верификацией Sourcify.

**a) Какую lpFee берёт PoolManager.**
- PoolKey: `fee: LPFeeLibrary.DYNAMIC_FEE_FLAG`
  ([ClankerHookV2.sol L214-L220](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L214-L220)).
- На каждом свопе `_beforeSwap` вызывает `_setFee`
  ([L440-L441](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L440-L441)).
  `_setFee` в StaticFeeV2 выбирает `pairedFee` или `clankerFee` по направлению и вызывает
  `poolManager.updateDynamicLPFee(poolKey, fee)`:
  [ClankerHookStaticFeeV2.sol L40-L50](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookStaticFeeV2.sol#L40-L50).
  Каждая ставка не больше 10% ([L22-L37](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookStaticFeeV2.sol#L22-L37),
  `MAX_LP_FEE` в [ClankerHookV2.sol L47](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L47)).
- Затем MEV-модуль (только пока он работает, ≤ 2 мин) может поднять ставку через `mevModuleSetFee`, только вверх
  и не выше 80%: [L288-L316](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L288-L316).
- `_beforeSwap` возвращает lpFeeOverride = `0` без флага override
  ([L494](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L494)).
  По Pool.sol L303-L305 это значит «взять `slot0.lpFee`», то есть ставку, которую только что выставил `_setFee`.
  Это **не** нулевая комиссия.
- Ончейн: в 3 из 3 пулов выборки Swap.fee совпадает с `clankerFee`/`pairedFee` из `eth_call` (100, 10000, 0),
  кроме единичных значений MEV-фазы (66677; 3334, 1012, 138, 22).

**b) Комиссия через delta.** Да, протокольная комиссия хука: `protocolFee = lpFee × 200_000 / 1e6`, то есть 20% от
действующей LP-ставки ([L49](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L49),
[_setProtocolFee L98-L100](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L98-L100)).
Берётся всегда в paired-токене:
- exact-in paired → clanker: specified-вход уменьшается на `amountIn × p/(1+p)`, `BeforeSwapDelta`
  ([L461-L474](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L461-L474));
- exact-out clanker → paired: specified-выход увеличивается ([L480-L492](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L480-L492));
- exact-in clanker → paired: из paired-выхода удерживается `amountOut × p` ([L513-L531](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L513-L531));
- exact-out paired → clanker: к paired-входу добавляется `amountIn × p` ([L537-L555](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L537-L555)),
  возврат delta в [L571](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L571).

Хук минтит себе ERC-6909 и на следующем свопе отправляет их фабрике
([_hookFeeClaim L413-L432](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L413-L432)).
LP-комиссию эта сумма не уменьшает, свопер платит её дополнительно. Итого свопер отдаёт ≈ lpFee + 0,2·lpFee,
и из этого ≈ 1/1,2 ≈ 83% уходит LP через feeGrowth.

**c) Вывод.** Сторонняя in-range позиция получает feeGrowth от полной `lpFee` пула (clankerFee или pairedFee по
направлению свопа, в MEV-фазе выше) пропорционально своей ликвидности, наравне с позициями локера.
Ограничение одно: пока работает MEV-модуль (не дольше 2 мин после создания), `beforeAddLiquidity` откатывает
добавление ([L585-L596](https://github.com/clanker-devco/v4-contracts/blob/b004c2edda29fa282a16d5d1441a26484f70b37f/src/hooks/ClankerHookV2.sol#L585-L596)).
Поэтому самые высокие MEV-ставки сторонний LP получить не может. Бывают пулы с clankerFee = pairedFee = 0 (в
выборке `0x2a0f…8379`). В них LP получает 0, но и хук берёт 0. Ставка у каждого пула своя и читается через
`clankerFee(poolId)` / `pairedFee(poolId)`.

---

## Что не установлено

- Распределение ставок по всем пулам каждого хука здесь не считалось. Проверено 9 пулов (785 событий Swap).
  Доля Clanker-пулов с нулевой ставкой и доля Doppler-пулов с Rehype, но не с 0,7% — **не установлено** (выборка
  step0: Clanker 1% / 1% в 13 из 25; Doppler lpFee 7000 в 19 из 20).
- Фактический размер удержаний через delta (Rehype, протокольная комиссия Clanker) по transfer-ам конкретных
  транзакций не сверялся. Он следует только из кода.
- Свопов от ZoraLimitOrderBook в выборке не было. Что они идут с fee 0, установлено только по коду.
- Есть ли у Doppler-пулов с dynamic fee doppler-hook, отличный от Rehype и меняющий lpFee через
  `updateDynamicLPFee(asset, fee)`, по всей популяции — **не установлено**. В выборке lpFee = 7000 постоянно.
- Реальные сторонние позиции через PositionManager и их начисленные комиссии не проверялись. Вывод
  «получает feeGrowth» сделан по коду v4-core и по полю Swap.fee.
