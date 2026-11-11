# Шаг 0: пять топ-хуков Uniswap v4 на Base (2026-11-04..2026-11-11)

Задача только на чтение. Всё ниже получено по верифицированному исходному коду (Sourcify), из официальных
списков адресов и документации, по `eth_call` на текущем состоянии (`base-rpc.publicnode.com`, 2026-11-11)
и по выгрузке HyperSync событий `ModifyLiquidity` с полями `sender` (topic2) и `tx.to`.

## Сводная таблица

| hook | лаунчпад / протокол | кому идут комиссии | сторонний LP по коду | сторонний LP по факту (пулы / адреса), без собственных адресов лаунчпада | хук меняет дельты свопа (swap-delta) | механизм комиссии |
|---|---|---|---|---|---|---|
| `0xbdf9…6544` | Doppler `DopplerHookInitializer`. Основной интегратор Bankr: 2190 пулов (75%) через EntryPoint v0.7, integrator = адрес интерфейса Bankr | LP-комиссия (0,7% в пулах Bankr) идёт бенефициарам позиций инициализатора: 5% владельцу Airlock (Doppler), 95% получателю комиссий токена (создателю). Отдельная комиссия хука Rehype (80%→1,05%): 5% Doppler, затем 71,4% двум Safe (по DefiLlama это Bankr), 28,6% реинвест в full-range позицию хука | да (нет `beforeAddLiquidity`) | 0 / 0. Все 2585 «чужих» добавлений сделал сам хук Rehype `0x9982…fdbb` (реинвест комиссий при свопах) | да: `AFTER_SWAP_RETURNS_DELTA` (комиссия Rehype) | динамическая: LP-комиссия задаётся при запуске (0,7%). Хук Rehype берёт отдельную убывающую анти-снайпер комиссию 80%→1,05% за 14 с. 455 пулов статические (0 / 0,3% / 1%), без хука Doppler |
| `0x0469…50c0` | Zora `ZoraV4CoinHook` (фабрика ZoraFactory `0x7777…baF3`) | вся LP-комиссия собирается хуком при каждом свопе: 20% реинвест в LP хука, 80% конвертируется в backing-валюту и делится: создатель 62,5%, платформенный реферер 25%, трейд-реферер 5%, Doppler 1,25%, остаток протоколу Zora (у Trend-монет всё протоколу) | да (нет `beforeAddLiquidity`) | через PositionManager 0 / 0 (единственное добавление сделал смарт-аккаунт самого создателя). Через `ZoraLimitOrderBook` (контракт Zora, лимитные ордера пользователей): 4 пула, около 5 смарт-аккаунтов, не совпадающих с создателем | нет | динамическая: 99%→1% линейно за 10 с после создания, дальше 1% (Trend-монеты 0,01%) |
| `0xb429…28cc` | Clanker v4.1 `ClankerHookStaticFeeV2` (фабрика Clanker `0xE85A…83a9`) | LP-комиссия идёт локеру `ClankerLpLockerFeeConversion` и делится между reward recipients по `rewardBps` (создатель, интерфейс). Протокольная комиссия хука (20% от ставки LP) уходит фабрике Clanker | да, но `beforeAddLiquidity` отклоняет добавления, пока работает MEV-модуль (не дольше 2 мин) | 5 / 6 EOA; все через PositionManager (напрямую или через `V4UtilsRouter`) | да: `BEFORE_SWAP_RETURNS_DELTA` и `AFTER_SWAP_RETURNS_DELTA` (протокольная комиссия) | статическая ставка для каждого пула (clanker/paired; в выборке 1%, 3%, 5%, 10%, 0,01%) поверх флага dynamic. Первые до 2 мин: sniper-аукцион и убывающая MEV-комиссия до 80% |
| `0x5e32…2acc` | Clanker v5 `TaxLaunchHook` (фабрика Clanker v5 `0x572e…09A0`) | LP-комиссии нет (fee = 0). Налог хука копится в `FeeEscrow`: протоколу clamp(10% налога; 0,5%..1% объёма), остаток делится между fee-слотами создателя (и долями dividend / integrator / burn, если они заданы). Анти-снайпер надбавка идёт протоколу | нет: `beforeAddLiquidity` и `beforeRemoveLiquidity` всегда откатываются | 0 / 0 (на пул ровно 1 положительный ModifyLiquidity, это seed) | да: оба флага (налог берётся через дельты) | статическая LP-комиссия 0. Налог на покупку и продажу (в выборке 1–10%) плюс надбавка, которая линейно убывает от 99% к налогу за 20 с |
| `0xbb77…adc0` | Doppler `DecayMulticurveInitializerHook` (инициализатор `0xd59c…1178`). Интегратор (Safe `0xae47…0db5`) не установлен | LP-комиссия бенефициарам инициализатора: в выборке 5% Doppler, 25% Safe интегратора `0xae47…`, 70% адрес, свой для каждого токена | да: `_beforeAddLiquidity` переопределён без проверки отправителя | 0 / 0 (все 24 226 положительных добавлений сделал инициализатор в tx создания пула) | нет | динамическая LP-комиссия: 50%→1% линейно за 10 с (в выборке). Обновляется только при свопе, поэтому в пулах без свопов остаётся 50% |

Главная оговорка по данным: колонка `creator` в `pools_7d.csv` равна `tx.from` транзакции Initialize. У Doppler
и Zora это в основном **бандлеры ERC-4337**: tx_to = EntryPoint v0.7 `0x0000000071727de22e5e9d8baf0edac6f37da032`
или v0.6 `0x5ff137d4b0fdcd49dca30c7cf57e578a026d2789` (оба верифицированы на Sourcify). Поэтому «tx.from ≠ creator»
не означает «сторонний LP». В этом отчёте сторонний LP определяется по полю `sender` события `ModifyLiquidity`
(контракт, который вызвал `PoolManager.modifyLiquidity`), по `tx.to`, а для транзакций через EntryPoint ещё и по
`UserOperationEvent.sender` (реальный смарт-аккаунт).

Как проверено: выгружены **все** события `ModifyLiquidity` в пулах хуков `0xbdf9`, `0x0469` и `0xbb77` за блоки
53480527..56220009, всего 166 583 события. Это точно совпадает с суммой `n_modify_events` из census. Для `0xb429`
(612 479 событий, почти все с нулевой дельтой, это сбор комиссий локером) взяты только 21 добавление из
`nonCreator_liquidity_7d.csv`. Для `0x5e32` выгрузка не нужна: код блокирует добавления, а у каждого пула ровно
1 положительный ModifyLiquidity.

### Проверка бит разрешений
Маппинг бит сверен с [v4-core Hooks.sol (main), строки 29–47](https://github.com/Uniswap/v4-core/blob/main/src/libraries/Hooks.sol#L29-L47):
bit13 BEFORE_INITIALIZE, bit12 AFTER_INITIALIZE, bit11 BEFORE_ADD_LIQUIDITY, bit10 AFTER_ADD_LIQUIDITY,
bit9 BEFORE_REMOVE_LIQUIDITY, bit8 AFTER_REMOVE_LIQUIDITY, bit7 BEFORE_SWAP, bit6 AFTER_SWAP, bit5 BEFORE_DONATE,
bit4 AFTER_DONATE, bit3 BEFORE_SWAP_RETURNS_DELTA, bit2 AFTER_SWAP_RETURNS_DELTA, bit1 AFTER_ADD_LIQUIDITY_RETURNS_DELTA,
bit0 AFTER_REMOVE_LIQUIDITY_RETURNS_DELTA. В перечне из задачи пропущен bit12 AFTER_INITIALIZE (он скрыт за «…»).
У каждого хука `getHookPermissions()` (`0xc4e833ce`) через `eth_call` вернул ровно те же биты, что в младших 14 битах адреса.

| hook | low14 | флаги |
|---|---|---|
| 0xbdf9…6544 | 0x2544 | BEFORE_INITIALIZE, AFTER_ADD_LIQUIDITY, AFTER_REMOVE_LIQUIDITY, AFTER_SWAP, AFTER_SWAP_RETURNS_DELTA |
| 0x0469…50c0 | 0x10c0 | AFTER_INITIALIZE, BEFORE_SWAP, AFTER_SWAP |
| 0xb429…28cc | 0x28cc | BEFORE_INITIALIZE, BEFORE_ADD_LIQUIDITY, BEFORE_SWAP, AFTER_SWAP, BEFORE_SWAP_RETURNS_DELTA, AFTER_SWAP_RETURNS_DELTA |
| 0x5e32…2acc | 0x2acc | BEFORE_INITIALIZE, BEFORE_ADD_LIQUIDITY, BEFORE_REMOVE_LIQUIDITY, BEFORE_SWAP, AFTER_SWAP, BEFORE_SWAP_RETURNS_DELTA, AFTER_SWAP_RETURNS_DELTA |
| 0xbb77…adc0 | 0x2dc0 | BEFORE_INITIALIZE, BEFORE_ADD_LIQUIDITY, AFTER_ADD_LIQUIDITY, AFTER_REMOVE_LIQUIDITY, BEFORE_SWAP, AFTER_SWAP |

О свопах в целом (v4-core): `PoolManager` публикует `Swap` с дельтой самого пула. Дельты, которые возвращает хук
(`BeforeSwapDelta` и `int128` из afterSwap), меняют только то, что должен заплатить или получить вызывающий.
Поэтому при флагах `*_SWAP_RETURNS_DELTA` суммы в событии Swap могут не совпадать с фактическими суммами свопера.

Ссылки на исходники ниже ведут на Sourcify (верифицированный код, 8453). Номера строк относятся к файлам из этой
верификации: `https://sourcify.dev/server/v2/contract/8453/<addr>?fields=sources`. Страница
`https://basescan.org/address/<addr>#code` показывает тот же код.

---

## 1. `0xbdf938149ac6a781f94faa0ed45e6a0e984c6544` — Doppler DopplerHookInitializer

Данные census: 2923 пула, 432 уникальных `creator` (в основном бандлеры 4337: `0x2791…a31f` 1045 пулов,
`0x8dc6…1412` 407, `0x8c4b…ac0b` 245). Распределение tx_to:

| tx_to | пулов | fee | токен на `…ba3` | доля пулов ≥20 свопов |
|---|---|---|---|---|
| EntryPoint v0.7 `0x0000000071727de2…` | 2190 | dynamic | 2182 | 1,3% |
| `0x47102c3b94f30499c64be46b217d659c336c2996` (не верифицирован) | 369 | static **0** | 0 | 100% |
| Airlock `0x660eaaed…8d12` | 282 | 275 dynamic, 7 × 1% | 4 | 2,1% |
| `0xb57a94de…44bf` | 10 | 0,3% | 0 | 100% |
| Doppler Bundler `0xf45588e8…357c` | 3 | dynamic | 0 | — |
| пусто (tx создания контракта) | 69 | 1% | 0 | 97% |

Quote-токены: WETH 2637, OTHER 274 (среди них BNKR `0x22af…3f3b` 42 пула и cbHYPE-подобные `0xb200…`), USDC 12.

Отсюда следует: доля «≥20 свопов» в 16,5% почти целиком приходится на 369 пулов с нулевой комиссией от
неизвестного `0x47102c3b…`, а не на пулы Bankr.

**1. Протокол.** Doppler (Whetstone Research). Адрес указан как `DopplerHookInitializer` в разделе Base официального
списка: [docs.doppler.lol/reference/contract-addresses](https://docs.doppler.lol/reference/contract-addresses.md).
Верифицированный код: `src/initializers/DopplerHookInitializer.sol`
([Sourcify](https://sourcify.dev/server/v2/contract/8453/0xbdf938149ac6a781f94faa0ed45e6a0e984c6544?fields=sources),
[basescan](https://basescan.org/address/0xbdf938149ac6a781f94faa0ed45e6a0e984c6544#code)). `airlock()` возвращает
`0x660eAaEd…8D12`, это Airlock из того же списка.

Интегратор. `Airlock.getAssetData(asset).integrator` на случайной выборке из 40 пулов:
- `0xf60633d02690e2a15a54ab919925f3d038df163e` в 31 пуле (все через EntryPoint v0.7). Это `BANKR_INTERFACE_ADDRESS`
  в [BankrBot/skills clanker/SKILL.md](https://github.com/BankrBot/skills/blob/HEAD/clanker/SKILL.md) и fee wallet
  Bankr в адаптере [DefiLlama fees/bankr.ts](https://github.com/DefiLlama/dimension-adapters/blob/master/fees/bankr.ts).
- `0x2fbe0fde…251a` в 7 пулах (все через `0x47102c3b…`): не установлено, кто это.
- `0x3879b1ee…6699` в 1 пуле: сторонний репозиторий относит этот адрес к Feel (feel.cash), это не подтверждено.
- `0x21e2ce70…7a66` (owner Airlock, значение по умолчанию) в 1 пуле.

Ещё признаки Bankr. Адреса 2182 из 2190 токенов через EntryPoint v0.7 заканчиваются на `ba3`, а DefiLlama пишет,
что токены Bankr майнятся с таким суффиксом. Метаданные токена TAKAHE
(`0x4b0221ff…cba3`, [ipfs](https://gateway.pinata.cloud/ipfs/bafkreic4v64zreaygndf4mfwnh22f3bnnsuvrlvr3wxhhlabp5gyetgzby))
содержат `"launch_provider": "bankr"` и `"description": "Deployed using Bankr"`. Документация Bankr
([docs.bankr.bot](https://docs.bankr.bot/token-launching/overview),
[support](https://bankr-support.support.site/article/launching-a-token)) подтверждает запуск на Doppler,
LP-комиссию 0,7% (95% создателю) и анти-снайпер decay за 14 с. Всё это сходится с параметрами в сети (п. 5).
Вывод: хук принадлежит Doppler, основной интегратор — Bankr. Про 369 пулов `0x47102c3b…` интегратор не установлен.

**2. Получатели комиссий.**
- LP-комиссия. Позиции multicurve принадлежат самому инициализатору (`_mint` в `initialize`, строки 208–264).
  `collectFees` (FeesManager.sol, строки 80–91 и 141–158) распределяет их по долям бенефициаров. Владелец Airlock
  обязан быть бенефициаром с долей не меньше 5% (`MIN_PROTOCOL_OWNER_SHARES = WAD/20`, BeneficiaryData.sol, строки
  23 и 66–83). Ончейн `getBeneficiaries` на 12 пулах: обычно `0x21e2…7a66` (owner Airlock, Doppler) 5% и один адрес
  95%. У TAKAHE этот адрес `0x8cfe794a…25b4` совпадает с `initial_fee_recipient` из метаданных, то есть с создателем.
- Комиссия хука Doppler. Пулы Bankr используют внешний хук `RehypeDopplerHookInitializer` `0x9982538f…fdbb`
  ([Sourcify](https://sourcify.dev/server/v2/contract/8453/0x9982538f41f2ae29ddb9d3d9307010052984fdbb?fields=sources)).
  Флаги включения в инициализаторе = 3 (ON_INITIALIZATION | ON_SWAP). В `_afterSwap` (DopplerHookInitializer.sol,
  строки 528–560) инициализатор вызывает `onSwap` и возвращает его дельту как `afterSwapReturnDelta`.
  `_collectSwapFees` (RehypeDopplerHookInitializer.sol, строки 810–861) берёт fee с unspecified-токена: 5%
  (`AIRLOCK_OWNER_FEE_BPS = 500`, RehypeTypes.sol, строка 58) владельцу Airlock, остаток делится по
  `getFeeDistributionInfo` (строки 153–215). В выборке из 19 пулов: 71,4% бенефициарам или buyback, 28,6% реинвест
  в full-range LP хука (`_addFullRangeLiquidity`, строка 459). Режим `RouteToBeneficiaryFees`, `buybackDst = 0xdead`.
  `getShares` на Rehype для пула TAKAHE: `0x042455f9…9b13` = 1/3 и `0x5f8da8f8…e508` = 2/3. DefiLlama относит оба
  Safe к Bankr; сам я это не проверял.

**3. Сторонняя ликвидность.**
(a) По коду: флага `BEFORE_ADD_LIQUIDITY` нет, `_afterAddLiquidity` только эмитит событие (строки 502–513).
Добавлять может кто угодно, но комиссии со своих позиций такой LP получает сам: `collectFees` собирает только
позиции инициализатора.
(b) По факту. Положительных ModifyLiquidity всего 15 326. 12 735 из них сделал `sender = 0xbdf9…` (инициализатор),
все в tx создания пула. 2591 сделал `sender = 0x9982…fdbb`: это реинвест комиссий Rehype во время свопов, full-range
−887200..887200, 269 пулов. Других отправителей нет, PositionManager не встречается ни разу. Все 2585 строк
`nonCreator_liquidity_7d.csv` по этому хуку — это реинвест самого Rehype, то есть собственный механизм лаунчпада.
**Настоящих сторонних LP: 0 пулов, 0 адресов.** Примеры таких «ложных сторонних» добавлений:
[0x1efe6615…aad7](https://basescan.org/tx/0x1efe6615e9713cf9e2943cb37077470a356fa669b4dd4e730f6746ddceafaad7) (1738 с после init),
[0x83d6e58e…4b9f](https://basescan.org/tx/0x83d6e58e1b8d25c2d3ce89e4a37412f603ebf5d8a640fb59f41415d192d44b9f) (359 с).
Время реинвестов после init: p10 45 с, медиана 922 с, p75 3551 с, p90 57 470 с, максимум 580 251 с (n = 2584 с временем).

**4. Swap-delta.** Да: стоит `AFTER_SWAP_RETURNS_DELTA`. В пулах с хуком Rehype его комиссия (80%→1,05%)
списывается из unspecified-стороны поверх результата в событии `Swap`. Свопер получает меньше на выходе
(exact-in) или платит больше на входе (exact-out), чем показывает Swap. В статических пулах без хука Doppler дельта
равна 0.

**5. Динамическая комиссия.**
- LP-комиссия: при наличии хука Doppler пул создаётся с `DYNAMIC_FEE_FLAG` (строка 277), затем
  `updateDynamicLPFee(fee)` (строки 236–239). Позже её может менять только сам хук Doppler (строки 425–431,
  максимум 10%). Ончейн `StateView.getSlot0().lpFee` = 7000 (0,7%) в 19 из 20 пулов выборки.
- Комиссия хука Rehype убывает линейно (`_computeCurrentFee` 755–758, `_getCurrentFee` 766+, максимум 80%,
  RehypeTypes.sol, строка 46). Ончейн `getFeeSchedule`: start 800000 (80%), end 10500 (1,05%), 14 с в 19 из 20 пулов.
  Это анти-снайпер decay, совпадает с «80% → normal fee ≈14 s» у Bankr.
- 455 пулов со статической комиссией (369 с 0%, 76 с 1%, 10 с 0,3%) созданы без хука Doppler, `_afterSwap` в них
  ничего не списывает.

---

## 2. `0x0469a4bd3724dc86c9542f4694c976da13c450c0` — Zora ZoraV4CoinHook

Census: 2790 пулов, все dynamic, tick spacing 200. tx_to: EntryPoint v0.6 1889, ZoraFactory `0x7777…baF3` 897, прочие 4.
`creator` — бандлеры (`0x4b5c…2226` 511, `0x501e…4d4c` 481, `0xbdbe…15b2` 443). Пары: OTHER 2026 (ZORA
`0x1111111111166b7fe7bd91427724b487980afc69` 416 раз как currency0 и 30 раз как currency1; другие монеты Zora), WETH 629, USDC 72.

**1. Протокол.** Zora Coins. В официальном файле адресов
[ourzora/zora-protocol packages/coins-deployments/addresses/8453.json](https://github.com/ourzora/zora-protocol/blob/HEAD/packages/coins-deployments/addresses/8453.json)
указано `"ZORA_V4_COIN_HOOK": "0x0469a4Bd3724DC86C9542F4694c976DA13C450c0"`. Код:
`node_modules/@zoralabs/coins/src/hooks/ZoraV4CoinHook.sol`
([Sourcify](https://sourcify.dev/server/v2/contract/8453/0x0469a4bd3724dc86c9542f4694c976da13c450c0?fields=sources)).
Фабрика `0x777777751622c0d3258f214f9df38e35bf45baf3` — `ZoraFactory`, прокси с реализацией `ZoraFactoryImpl`
(Sourcify exact match).

**2. Получатели комиссий.** Все LP-позиции пула принадлежат хуку (минтятся в `_afterInitialize`, строка 194).
На каждом пользовательском свопе `_afterSwap` (строки 390–457) делает следующее:
- собирает LP-комиссии своих позиций (`V4Liquidity.collectFees`, строка 411);
- 20% (`LP_REWARD_BPS = 2000`, CoinConstants.sol, строка 94) снова вносит ликвидностью (`mintLpReward`,
  CoinRewardsV4.sol, строки 134–200);
- остальное меняет в payout-валюту и распределяет (`swapFeesToPayoutAndDistribute`, строка 419;
  `_computeMarketRewards`, CoinRewardsV4.sol, строки 328–351):
  - создатель (payoutRecipient) 62,5% (`CREATOR_REWARD_BPS = 6250`, строка 82);
  - platform referrer 25% (строка 85);
  - trade referrer 5% (строка 88);
  - Doppler 1,25% (строка 91);
  - остаток `protocolRewardRecipient`;
  - у Trend-монет 100% рыночных наград уходит протоколу (строка 340).

**3. Сторонняя ликвидность.**
(a) По коду: флага `BEFORE_ADD_LIQUIDITY` нет, внешний LP может добавить ликвидность через PositionManager.
Комиссии со своих позиций он получит сам: хук собирает только позиции из `poolCoins[...].positions`.
(b) По факту. Положительных ModifyLiquidity 93 419:
- `sender = хук`: 93 318 (75 242 в tx создания пула, остальные — реинвест LP-наград во время свопов; отсюда 17 491
  «сторонних» строк в CSV);
- `sender = ZoraLimitOrderBook` `0x7777777c783bad88dacaf9a19e04238341e4497b` (Sourcify:
  `@zoralabs/limit-orders/src/ZoraLimitOrderBook.sol`): 100 событий, 66 tx, 4 пула;
- `sender = PositionManager` `0x7c5f…9bdc`: 1 событие.

Все эти tx идут через EntryPoint v0.6, поэтому реальный пользователь определён по `UserOperationEvent.sender`.
- Единственное добавление через PositionManager
  ([0x3bf49313…218b](https://basescan.org/tx/0x3bf4931309431e5e0b24f51efdca50bbd5952c7c082e0a60aaa137a4699a218b),
  213 с после init) сделал смарт-аккаунт `0xc1f09f84…40a2`. Тот же аккаунт стоит в UserOperation создания этого
  пула, значит это создатель, а не сторонний LP.
- Лимитные ордера через собственный контракт Zora выставили смарт-аккаунты, отличные от создателя: в пуле
  `0xfa9b4bab…` это `0x3e46138c…8c35`, `0x68d7ac6d…3da9`, `0x61bda670…821d`, `0x1d0cdcee…32e8` (а также сам создатель
  `0xc1f09f84…`); в пулах `0x36e8c3b4…` и `0xaa07e950…` это `0xd006a919…24b9`. Атрибуция приближённая: 3 tx содержат
  несколько UserOperation.
  Примеры: [0xf51cb805…5e6c](https://basescan.org/tx/0xf51cb805c8f1f0258d5c55bcea451ebd286d0c8ebd504fccb09bed69ce895e6c) (пул `0x36e8…`, 97 241 с),
  [0x004ae091…96f0](https://basescan.org/tx/0x004ae0915a89d61cc9582a4d865ed87f4398e02412165dd26844ada3cd1996f0) (пул `0xfa9b…`).
  Время после init (59 из 66 tx): минимум 163 с, p25 145 735 с, медиана 208 154 с, максимум 313 360 с.

Итог: **сторонних LP через PositionManager — 0 пулов / 0 адресов.** Пользовательских лимитных ордеров через
контракт Zora — 4 пула и около 5 смарт-аккаунтов, кроме создателя. Это ликвидность пользователей, но через
инфраструктуру лаунчпада и в виде лимит-ордеров, а не обычного LP.

**4. Swap-delta.** Нет: флагов `*_RETURNS_DELTA` нет, `_beforeSwap` возвращает `BeforeSwapDelta.wrap(0)`
(строка 325), `_afterSwap` возвращает 0 (строка 455). Суммы в Swap пользовательского свопа совпадают с расчётом
свопера (комиссия уже внутри LP fee). Но `_afterSwap` делает **внутренние свопы** конвертации комиссий, и они
порождают дополнительные события `Swap`. По коду (`_isInternalSwap`, строка 515) их отправитель — сам хук; если
считать объём, такие события нужно отбрасывать.

**5. Динамическая комиссия.** Да. `_beforeSwap` → `_calculateLaunchFee` (строки 304–375) возвращает fee с
`OVERRIDE_FEE_FLAG`. Комиссия линейно убывает от `LAUNCH_FEE_START = 990_000` (99%) до `LP_FEE_V4 = 10_000` (1%)
за `LAUNCH_FEE_DURATION = 10 seconds` (CoinConstants.sol, строки 54, 70, 74). Дальше 1%, у Trend-монет
`TREND_LP_FEE_V4 = 100` (0,01%, строка 58). Это анти-снайпер комиссия первых 10 секунд.

---

## 3. `0xb429d62f8f3bffb98cdb9569533ea23bf0ba28cc` — Clanker v4.1 ClankerHookStaticFeeV2

Census: 1588 пулов. tx_to: фабрика Clanker `0xe85a…83a9` 1563; `BootrClankerLauncher` `0x387f1b0a…abbb` 7
(Sourcify: `src/BootrClankerLauncher.sol`, сторонняя обёртка над фабрикой); прочие. `creator`: `0x1afab1f6…6c81` 519,
`0xd9acd656…6e58` 318, `0xd7ab5f1c…798c` 87. Пары: WETH 1504, USDC 81.

**1. Протокол.** Clanker. Адрес указан как `ClankerHookStaticFeeV2` (v4.1.0) в
[Clanker docs: deployed contracts](https://clanker.gitbook.io/clanker-documentation/references/deployed-contracts),
[clanker-devco/v4-contracts README](https://github.com/clanker-devco/v4-contracts) и
[clanker-devco/DOCS references/deployed-contracts.md](https://github.com/clanker-devco/DOCS/blob/HEAD/references/deployed-contracts.md).
Там же указаны фабрика `0xE85A59c6…83a9`, локер `0xffA37784…0762` и `mevModuleV2` `0xebB25BB7…4413`. Код:
`src/hooks/ClankerHookV2.sol` и `ClankerHookStaticFeeV2.sol`
([Sourcify](https://sourcify.dev/server/v2/contract/8453/0xb429d62f8f3bffb98cdb9569533ea23bf0ba28cc?fields=sources)).
Ончейн у 25 из 25 пулов выборки `locker(poolId)` = `0xffa37784…0762` (`ClankerLpLockerFeeConversion`) и
`mevModule(poolId)` = `0xebb25bb7…4413` (`ClankerSniperAuctionV2`).

**2. Получатели комиссий.**
- LP-комиссия идёт держателю позиций, локеру `ClankerLpLockerFeeConversion`
  ([Sourcify](https://sourcify.dev/server/v2/contract/8453/0xffa37784d619f228d8b379d287a4d7282e500762?fields=sources)).
  Он делит её по `rewardBps` между `rewardRecipients` (до 7 участников, обычно создатель и интерфейс) и кладёт в
  ClankerFeeLocker (`placeLiquidity` строки 83–172, `_handleFees` 404–530). Сбор запускается на каждом свопе
  (`_lpLockerFeeClaim`, ClankerHookV2.sol, строки 398–411).
- Протокольная комиссия хука: `protocolFee = 20%` от действующей LP-ставки (`PROTOCOL_FEE_NUMERATOR = 200_000`,
  строки 49 и 98–100). Берётся через дельты свопа (строки 461–492 и 513–555), минтится хуку как ERC-6909 и уходит
  **фабрике Clanker** (`_hookFeeClaim`, `poolManager.take(feeCurrency, factory, fee)`, строки 413–432).
- Выручка sniper-аукциона: 20% фабрике (`FACTORY_PORTION = 2000`), 80% reward recipients локера
  (`_sendPayment`, ClankerSniperAuctionV2.sol, строки 280–321).

**3. Сторонняя ликвидность.**
(a) По коду: `_beforeAddLiquidity` (строки 585–596) откатывает `MevModuleEnabled`, пока MEV-модуль активен. Модуль
отключается не позже чем через `MAX_MEV_MODULE_DELAY = 2 minutes` (строки 62 и 273–285). После этого добавлять
может кто угодно.
(b) По факту: 21 положительное добавление (17 tx) в 5 пулах от 6 разных EOA, у всех `sender` = PositionManager
`0x7c5f…9bdc`. tx.to: PositionManager (11) или `V4UtilsRouter` `0x542298e7…83ce` (10; Sourcify: `src/V4UtilsRouter.sol`,
сторонний роутер для управления LP, не Clanker). Ни один tx.from не совпадает с создателем пула, и ни один не
является контрактом Clanker. Связь этих EOA с создателем другими способами не проверялась.
- Пул `0x8bc63477…` (создан через BootrClankerLauncher): 13 событий от `0x16b983a6…4968`, `0x78416d0d…161f`, `0x1a8ca7c8…5606`.
- Пулы `0x787759fc…` и `0x240477d7…`: `0x16d4e81e…0478`, full range.
- Пул `0x14d56b39…`: `0x16903382…1c15`.
- Пул `0xf6dd6622…`: `0x059eacb1…0df0`.

Примеры: [0x9373583c…f7a4](https://basescan.org/tx/0x9373583c8707178ade12f29738893b4620ade75726295a506a3b5c71027ff7a4) (PositionManager, 134 016 с),
[0x9de9cb08…0c5d](https://basescan.org/tx/0x9de9cb08ac82417777bbabc2a5222b1eccf0c7fb54c54a7e89d3c3c53a1e0c5d) (V4UtilsRouter → PositionManager, 17 920 с).
Время после init (17 tx): минимум 17 920 с, медиана 40 956 с, p75 80 946 с, максимум 327 103 с. Раньше чем через
5 часов после создания ни одного добавления нет.
**Сторонних LP: 5 пулов / 6 адресов.**

**4. Swap-delta.** Да: стоят `BEFORE_SWAP_RETURNS_DELTA` и `AFTER_SWAP_RETURNS_DELTA`. Протокольная комиссия
списывается из specified-входа в beforeSwap (строки 461–492) или из unspecified-стороны в afterSwap (строки 513–555).
Событие `Swap` её не содержит.

**5. Комиссия.** Пул создаётся с `DYNAMIC_FEE_FLAG` (строка 217), но в `ClankerHookStaticFeeV2._setFee` ставка
постоянная для пула: `clankerFee` или `pairedFee` в зависимости от направления (до 10%, `MAX_LP_FEE`). Хук
выставляет её на каждом свопе через `updateDynamicLPFee`. Ончейн (25 пулов): 1% / 1% в 13, 10% в 6, 5% в 3, 3% в 1,
0,01% в 2. Дополнительно MEV-модуль `ClankerSniperAuctionV2`
([Sourcify](https://sourcify.dev/server/v2/contract/8453/0xebb25bb797d82cb78e1bc70406b13233c0854413?fields=sources))
в первые до 2 минут проводит priority-gas аукцион и поднимает ставку через `mevModuleSetFee`: только вверх, не выше
80% (ClankerHookV2.sol, строки 288–316). Ставка убывает от `startingFee` за `secondsToDecay`
(`getFee`, ClankerSniperAuctionV2.sol, строки 141–158). Итог: анти-снайпер/MEV-фаза, затем статическая ставка.

---

## 4. `0x5e320ea6278107968c119942e57d876c5f922acc` — Clanker v5 TaxLaunchHook

Census: 1208 пулов, все static fee 0, tick spacing 200. tx_to: `0x572e88d3…09a0` 1181, EntryPoint v0.6 21, прочие.
`creator`: `0xd9acd656…6e58` 358 (тот же адрес — второй по числу пулов создатель у Clanker v4), далее по 39.
Пары: ETH (нативный) 613, USDC 393, OTHER 202.

**1. Протокол.** Clanker v5. В [clanker-devco/DOCS references/core-contracts/v5.md](https://github.com/clanker-devco/DOCS/blob/HEAD/references/core-contracts/v5.md)
указаны `Hook 0x5E320eA6…2AcC` и `Factory 0x572e88D3…09A0`, то же в
[clanker-sdk src/v5/addresses.ts](https://github.com/clanker-devco/clanker-sdk/blob/HEAD/src/v5/addresses.ts).
Код: `src/tax/TaxLaunchHook.sol`
([Sourcify exact match](https://sourcify.dev/server/v2/contract/8453/0x5e320ea6278107968c119942e57d876c5f922acc?fields=sources)).
Фабрика верифицирована как `src/tax/TaxRWAERC20LaunchpadFactory.sol`; `factory()` хука = `0x572e…`,
`feeEscrow()` = `0x5dd237d1…fa61`. Название «Clanker» в самом коде не встречается, принадлежность подтверждают
только docs и SDK Clanker.

**2. Получатели комиссий.** LP-комиссии нет: fee = 0, `_beforeSwap` возвращает LP-override 0. Позиции навсегда
заблокированы в хуке (seed `seedLiquidity`/`unlockCallback`, строки 468–506; снятия нет). Весь доход — налог хука в
quote-валюте, который минтится как ERC-6909 на `FeeEscrow` (`_afterSwap`, строки 564–620). Распределение
(`_creditTax`, строки 623–669; `TaxFeeMath.rates`/`protocolRateNumerator`/`splitQuoteFee`, строки 139–179 и 224–260):
- протоколу `protocolFeeRecipient`: clamp(налог × `protocolTaxShare`, `minimumProtocolFeeRate`, `maximumProtocolFeeRate`).
  У 30 из 30 пулов выборки это 10%, 0,5%, 1% от объёма, получатель `0x7a2e54e3…3829`;
- анти-снайпер надбавка целиком протоколу (строки 648–651);
- остаток делится по fee-слотам создателя (`_creditCreatorTax`, строки 671–683), а также dividend, integrator и
  burn, если заданы. В выборке у 29 пулов creator share 100%, у 1 пула creator 45% и dividend 55%;
- burn-часть токена уходит на `0xdEaD`.

**3. Сторонняя ликвидность.**
(a) По коду: нет. `_beforeAddLiquidity` всегда `revert LiquidityLocked()` (строки 514–522), то же для
`_beforeRemoveLiquidity` (строки 524–531). Seed проходит только потому, что это self-call хука (v4-core `noSelfCall`,
[Hooks.sol, строка 171](https://github.com/Uniswap/v4-core/blob/main/src/libraries/Hooks.sol#L171)). Создать пул
может только фабрика (`_beforeInitialize`, строки 508–512).
(b) По факту: у каждого из 1208 пулов ровно 1 положительный ModifyLiquidity (seed), отрицательных 0, в CSV 0 строк.
**Сторонних LP: 0 / 0.**

**4. Swap-delta.** Да, оба флага стоят. Налог берётся через `toBeforeSwapDelta(amount, 0)` (строка 561) и
`afterSwap` возвращает `unspecifiedFee` (строка 618). Суммы в событии `Swap` не равны тому, что заплатил или получил
свопер: разница составляет налог плюс надбавку. Кроме того, во время анти-снайпер окна exact-output свопы
запрещены (строки 548 и 581).

**5. Комиссия.** LP-комиссия статическая, 0. Налог хука `buyTaxRate`/`sellTaxRate` фиксирован при запуске; в выборке
1%/1% у 12, 3%/3% у 7, 1%/3%, 2%/8%, 5%, 10%. Поверх него действует убывающая анти-снайпер надбавка: линейно от
`startTotalFeeRate` до налога за `windowSeconds` (`TaxFeeMath.surcharge`, строки 181–198). Ончейн 99% и 20 с у 30 из
30 пулов, у 2 пулов `antiSnipeEnabled = false`.

---

## 5. `0xbb7784a4d481184283ed89619a3e3ed143e1adc0` — Doppler DecayMulticurveInitializerHook

Census: 734 пула, tick spacing 10, все dynamic. tx_to: EntryPoint v0.6 733, Airlock 1. `creator` — 5 бандлеров
(`0xbdbe…15b2` 199, `0x8d47…b123` 192, `0x4b5c…2226` 175; это те же бандлеры, что у Zora). Пары: OTHER 309 (ZORA
как currency0 183 раза), USDC 235, WETH 190, cbBTC 20.

**1. Протокол.** Doppler. Адрес указан как `DecayMulticurveInitializerHook` в
[whetstoneresearch/doppler legacy/deployments/8453.md](https://github.com/whetstoneresearch/doppler/blob/HEAD/legacy/deployments/8453.md).
Uniswap routing-api помечает его как `DOPPLER_HOOKS_ADDRESS_ON_BASE_V2`
([hooksAddressesAllowlist.ts](https://github.com/Uniswap/routing-api/blob/HEAD/lib/util/hooksAddressesAllowlist.ts)).
Код: `src/initializers/DecayMulticurveInitializerHook.sol`
([Sourcify](https://sourcify.dev/server/v2/contract/8453/0xbb7784a4d481184283ed89619a3e3ed143e1adc0?fields=sources)).
Состояние пула хранит инициализатор `DecayMulticurveInitializer` `0xd59ce43e…1178` (Sourcify), Airlock тот же
`0x660e…8d12`; токены — клоны `0xedf3f398…50f8`.

**Интегратор / фронтенд: не установлено.** У 40 из 40 пулов выборки `getAssetData().integrator` =
`0xae478d7652b1ca5da070aa8563fce1570b420db5`. Сторонний репозиторий называет его Safe с непроверенной идентичностью.
Признаков Bankr нет: ни один из 734 токенов не заканчивается на `ba3`, доля `0xf606…163e` в `getShares` = 0, в
метаданных токенов (например, `Eye`, [ipfs](https://gateway.pinata.cloud/ipfs/bafybeiglm42ubl5av3tyakkcv7pcvxpzsn2fj6fr6mjcrrq4pkm3j7omwa))
есть только name, symbol и image. Транзакции идут через EntryPoint v0.6 с paymaster `0x2faeb076…fd4c`
(`VerifyingPaymaster`), как и у Zora, но кто именно стоит за интегратором, не подтверждено. DefiLlama относит
инициализатор `0xd59c…` к источникам LP-комиссий Bankr, но это общий контракт Doppler, и для этих пулов такая
связь не доказана.

**2. Получатели комиссий.** LP-позиции у инициализатора, комиссии делятся по бенефициарам через FeesManager
(та же схема, что в п. 1; владелец Airlock получает не меньше 5%). Ончейн `getBeneficiaries` на 6 пулах:
`0x21e2…7a66` (Doppler) 5%, `0xae47…0db5` (интегратор) 25%, 70% адрес, уникальный для каждого токена (скорее всего
создатель; не проверялось). Отдельной комиссии хука нет.

**3. Сторонняя ликвидность.**
(a) По коду: **да**. В родителе `UniswapV4MulticurveInitializerHook._beforeAddLiquidity` стоит
`onlyInitializer(sender)` (строки 82–89), но `DecayMulticurveInitializerHook` переопределяет его без проверки и
просто возвращает selector (строки 154–161).
(b) По факту: 24 226 положительных ModifyLiquidity, все с `sender = 0xd59c…1178` (инициализатор) и все в tx
создания пула. **Сторонних LP: 0 / 0.**

**4. Swap-delta.** Нет: `*_RETURNS_DELTA` нет, `_beforeSwap` возвращает `ZERO_DELTA` (строки 117–151).

**5. Динамическая комиссия.** Да, это LP-комиссия с decay. При инициализации ставится `startFee`
(`setSchedule` → `updateDynamicLPFee`, строки 85–114), затем `_beforeSwap` линейно снижает её до `endFee` за `durationSeconds`
(`_computeCurrentFee`, строки 163–167; максимум 90%, DecayMulticurveInitializer.sol, строка 24). Ончейн
`getFeeScheduleOf` у 20 из 20 пулов выборки: 500000 → 10000 (50% → 1%) за 10 с. Комиссия обновляется только при
свопе, поэтому текущий `lpFee` = 500000 у 17 из 20 пулов (в них не было свопов после окна), 10000 у 3. Это
анти-снайпер decay.

---

## Что не установлено
- `0xbdf9…`: кто стоит за `0x47102c3b94f30499c64be46b217d659c336c2996` (контракт не верифицирован; 369 пулов с
  fee 0, у всех ≥20 свопов) и за интегратором `0x2fbe0fde1a10b724822abbc5e79c17904860251a`; кто создал 69 пулов в
  tx деплоя контракта (tx_to пусто) и 10 пулов через `0xb57a94de…44bf`.
- `0xbdf9…`: принадлежность Safe `0x042455f9…` и `0x5f8da8f8…` (бенефициары Rehype) к Bankr известна только из
  DefiLlama.
- `0xbb77…`: фронтенд или лаунчпад за интегратором `0xae478d76…` и кто получает 70% бенефициарной доли.
- `0xb429…`: связаны ли 6 сторонних EOA с создателями (совпадений адресов нет, глубже не проверялось). Добавления,
  у которых tx.from совпадает с creator, в Clanker-пулах полностью не выгружались (612 тыс. событий; положительных
  5490, в среднем 3,5 на пул).
- `0x0469…`: атрибуция лимитных ордеров приближённая (3 tx с несколькими UserOperation). Принадлежность
  `0xd006a919…` (ордера в 2 пулах) не проверялась.
- Swap-delta ответы получены из флагов и кода; эмпирически сумма Swap и transfer-ы свопера на конкретных tx не сверялись.
- Все `eth_call` сделаны на текущем состоянии (2026-11-11). Если параметры менялись после создания пула, это не видно.

## Что запускалось
- Два скрипта HyperSync в scratchpad: `mods.py` (ModifyLiquidity для пулов из CSV, 22 запроса) и `mods_all.py`
  (все ModifyLiquidity пулов трёх хуков, 35 запросов). Оба запускались в фоне и завершились сами (`done`); проверка
  `pgrep` подтвердила, что фоновых процессов не осталось.
- `eth_call`, `eth_getTransactionReceipt` и `eth_getCode` к base-rpc.publicnode.com; Sourcify API; GitHub code
  search; WebFetch и WebSearch. Транзакций не отправлялось.
