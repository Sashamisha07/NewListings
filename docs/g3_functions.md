# G3: функции лаунчпадов, которые может вызвать любой адрес (Base; Elysium)

Только чтение: код и данные сети, транзакций не было. Окно практики: 2026-10-12 00:00 – 2026-11-11 00:00 UTC
(блоки 52 486 927 … 55 824 121, из `data/step1/summary.json`). Дата работы 2026-11-12.

## Итог (5–7 строк)
1. Функций, которые **платят вызывающему**, почти нет. Единственная — `ZoraLimitOrderBook.fill(…, fillReferral)`: вызывающий сам указывает получателя LP-комиссии исполненного ордера. За 30 дней это **$58 на 4 адреса**; «чистые» fill-транзакции без свопа принесли $2,16 при газе $0,07. Все `collectFees`/`claim` (Doppler, Clanker) платят только бенефициару или feeOwner, постороннему — 0.
2. **Двигают цену** только внутренние свопы хуков (их запускает любой своп) и `Clanker locker.collectRewards`: конвертация комиссий Clanker, конвертация комиссий Zora, buyback/ребаланс Rehype у Doppler. Все они идут без лимита цены, их направление и размер можно посчитать заранее.
3. По факту они крошечные. Clanker: 26 220 событий, медиана $0,05, |Δp| p90 0,011%. Zora: 13 896, медиана $0,02. Rehype: 17 416, медиана $0,14. Верхняя оценка денег на выравнивании цены за 30 дней: Clanker **$0,14**, Zora **$31**, Rehype **$128**. У Rehype почти всё приходится на первые 60 с жизни пула, когда действует анти-снайпер комиссия 80%.
4. `Airlock.migrate` за окно не вызывался ни разу: событий Migrate 0, последнее за всю историю было в блоке 51 799 917. Для пулов хуков 0xbdf9 и 0xbb77 с бенефициарами миграция по коду невозможна (статус Locked). `graduate` тоже не вызывался.
5. `collectRewards` (Clanker) напрямую вызывали 948 раз, 92% вызовов от одного адреса `0x1e5a…d492`. Выплаты вызывающему нет, газ $2. По коду вызов почти бессмыслен: каждый своп пула и так собирает комиссии.
6. Elysium (chain id 99901): сеть подтверждена по RPC. Адреса и верифицированный код Pump.fun, Ascend, Montra и Citadel **не установлены**, поэтому эту часть я пропустил.
7. Вывод: на этих контрактах нет функций, где «свободные деньги» больше ~$200 за 30 дней.

## Таблица функций и вердикты

| контракт | функция | платит вызывающему | двигает цену | вызовов 30 дн / вызывающих / доля топ-1 | вердикт | $ за 30 дн |
|---|---|---|---|---|---|---|
| Clanker `ClankerLpLockerFeeConversion` `0xffa3…0762` | `collectRewards(address)` `0x5763dbd0` | нет | да, конвертация накопленных комиссий (amountOutMinimum 0) | 948 / 15 / 0,918 | денег нет (занято одним ботом, выплаты нет) | 0 (газ −$2,09) |
| Clanker хук `0xb429…28cc` (внутр.) | конвертация в `beforeSwap` → `collectRewardsWithoutUnlock` | нет | да, до свопа пользователя | 26 220 событий / 3069 триггеров / 0,046 | денег нет | 0,14 (верхняя оценка) |
| Clanker хук | `mevModuleOperational(bytes32)`, `initializePoolOpen(…)` | нет | нет | 0 прямых | денег нет | 0 |
| Clanker `ClankerSniperAuctionV2` `0xebb2…4413` | свободных внешних функций нет | — | — | — | — | — |
| Clanker фабрика `0xe85a…83a9` | `deployToken` | нет | только собственная dev-buy | не считалось | — | — |
| Clanker FeeLocker `0xf362…5d68` | `claim(address,address)` | нет (платит feeOwner) | нет | 2094 / 756 / 0,095 | денег нет | 0 |
| Doppler Airlock `0x660e…8d12` | `migrate(address)` | нет | да (по коду) | 0 | денег нет (невозможно для Locked) | 0 |
| Doppler `0xbdf9…6544` | `collectFees(bytes32)` | только бенефициару | нет | 8200 / 1134 / 0,371 | денег нет | 0 |
| Doppler `0xbdf9…6544` | `graduate(address)` | нет | — | 0 | денег нет | 0 |
| Doppler Rehype `0x9982…fdbb` (внутр.) | buyback/ребаланс в `_onSwap` | нет | да, после свопа пользователя | 17 416 / 2113 / 0,047 | денег нет (свободно, но мало) | 128 (верхняя оценка) |
| Doppler Rehype | `collectFees(address)` / `collectFees(bytes32)` | только бенефициару / buybackDst | нет | 124 / 10 / 0,694 | денег нет | 0 |
| Doppler `0xd59c…1178` (для хука 0xbb77) | `collectFees(bytes32)` | только бенефициару | нет | 3088 / 19 / 0,422 | денег нет | 0 |
| Doppler хук `0xbb77…adc0` | свободных внешних функций нет | — | нет | — | — | — |
| Zora хук `0x0469…50c0` (внутр.) | конвертация 80% комиссий в payout-валюту в `_afterSwap` | нет | да, всегда продажа монеты | 13 896 / 1287 / 0,127 | денег нет | 31 (верхняя оценка) |
| Zora `ZoraLimitOrderBook` `0x7777777c…497b` | `fill(…, fillReferral)` (2 перегрузки) | **да** (LP-комиссия ордера) | слегка (своп остатка) | 524 исполнения с рефералом / 4 получателя / 0,88; прямых вызовов 4 | денег нет | 58 |
| Zora фабрика `0x7777…baf3` | `deploy*` | нет | только собственная покупка | не считалось | — | — |

Полные таблицы: `data/g3/functions.csv` (21 строка, селекторы и ссылки) и `data/g3/practice.csv`.
Все ссылки на код ведут на GitHub-коммиты, где git-blob файла совпадает с верифицированным исходником (Sourcify).
Исключение — локер Clanker `0xffa3…` и FeeLocker `0xf362…`: в репозитории `clanker-devco/v4-contracts` нет коммита
с таким же файлом. Поэтому для них даны Sourcify и номера строк в верифицированном файле. Проверка: скрипт
`scripts/g3_links.py`, результат в `data/g3/source_links.csv`.

---

## 1. Clanker v4.1 (Base)

Источники: хук [ClankerHookV2.sol @899ed2c5](https://github.com/clanker-devco/v4-contracts/blob/899ed2c5b08ddd155df4e4bc8d7c5c8a08cc46e6/src/hooks/ClankerHookV2.sol),
локер [Sourcify 0xffa3…0762](https://sourcify.dev/server/v2/contract/8453/0xffa37784d619f228d8b379d287a4d7282e500762?fields=sources)
(`src/lp-lockers/ClankerLpLockerFeeConversion.sol`), MEV-модуль
[ClankerSniperAuctionV2.sol @e6444cf1](https://github.com/clanker-devco/v4-contracts/blob/e6444cf13c99d6ec89f7730597045f66e3272955/src/mev-modules/ClankerSniperAuctionV2.sol),
фабрика [Clanker.sol @e0ed7083](https://github.com/clanker-devco/v4-contracts/blob/e0ed708395fe31d10c427890c4c55d6752bfa302/src/Clanker.sol).
Адрес FeeLocker `0xf3622742b1e446d92e45e22923ef11c2fcd55d68` получен через `locker.feeLocker()`. На Sourcify он
верифицирован под именем `CornersFeeLocker`
([Sourcify](https://sourcify.dev/server/v2/contract/8453/0xf3622742b1e446d92e45e22923ef11c2fcd55d68?fields=sources)).

**`collectRewards(address token)`** — локер, строки 306–308 (Sourcify). Ограничений на вызывающего нет.
- Если MEV-модуль ещё работает (пулу меньше 120 с), функция ничего не делает (`_mevModuleOperating`, строки 310–336).
- Иначе забирает LP-комиссии всех позиций (`_bringFeesIntoContract`, 537–586) и делит их по `rewardBps` (`_handleFees`, 404–535).
- Долю получателей, которые хотят комиссию в другом токене, меняет через Universal Router в том же пуле
  (`_uniSwapLocked`, 625–673, `amountOutMinimum: 0` в строке 646).
- Вызывающему ничего не платит.
- Направление: комиссия в clanker-токене продаётся за paired, комиссия в paired идёт на покупку clanker.
- Размер = непогашенные комиссии позиций × доля таких получателей.
- Предсказуемо: feeGrowth и `feePreferences` публичны.

Главное ограничение — то же самое делает **каждый своп**. `_beforeSwap` вызывает `_lpLockerFeeClaim` →
`collectRewardsWithoutUnlock`
([L434-L450](https://github.com/clanker-devco/v4-contracts/blob/899ed2c5b08ddd155df4e4bc8d7c5c8a08cc46e6/src/hooks/ClankerHookV2.sol#L434-L450),
[L398-L411](https://github.com/clanker-devco/v4-contracts/blob/899ed2c5b08ddd155df4e4bc8d7c5c8a08cc46e6/src/hooks/ClankerHookV2.sol#L398-L411);
своп без unlock — локер, строки 588–623). Отсюда два следствия:
- к моменту внешнего вызова накоплены комиссии только с последнего свопа;
- сэндвич невозможен: любой своп-«фронтран» в этом пуле сам первым запускает конвертацию.

Конвертационный своп выполняется **до** свопа пользователя в той же транзакции, его `sender` = локер.

**Внутренний своп хука** — описан выше. Идёт через тот же пул токена при условии «после MEV-окна и есть комиссия с
предыдущего свопа». Размер — комиссия предыдущего свопа × доля конвертируемых получателей.

**`mevModuleOperational(bytes32)`** ([L273-L285](https://github.com/clanker-devco/v4-contracts/blob/899ed2c5b08ddd155df4e4bc8d7c5c8a08cc46e6/src/hooks/ClankerHookV2.sol#L273-L285))
после 120 с выключает MEV-модуль. Ничего не платит и цену не двигает.
**`initializePoolOpen`** ([L166-L195](https://github.com/clanker-devco/v4-contracts/blob/899ed2c5b08ddd155df4e4bc8d7c5c8a08cc46e6/src/hooks/ClankerHookV2.sol#L166-L195))
создаёт пул для любого токена без локера и без MEV-модуля.
`_hookFeeClaim` ([L413-L432](https://github.com/clanker-devco/v4-contracts/blob/899ed2c5b08ddd155df4e4bc8d7c5c8a08cc46e6/src/hooks/ClankerHookV2.sol#L413-L432))
переводит протокольную комиссию фабрике через `take`, свопа там нет.

**MEV-модуль `ClankerSniperAuctionV2`.** Все внешние функции закрыты: `initialize` — `onlyHook`, сеттеры — `onlyOwner`.
Аукцион идёт через своп с `hookData`: победитель **платит** WETH, `(tx.gasprice − gasPeg) × paymentPerGasUnit`
([L257-L278](https://github.com/clanker-devco/v4-contracts/blob/e6444cf13c99d6ec89f7730597045f66e3272955/src/mev-modules/ClankerSniperAuctionV2.sol#L257-L278)).
Выплат вызывающему нет.

**Фабрика.** `deployToken` ([L148-L220](https://github.com/clanker-devco/v4-contracts/blob/e0ed708395fe31d10c427890c4c55d6752bfa302/src/Clanker.sol#L148-L220))
открыт всем. Покупка в нём возможна только самого деплоера, через dev-buy расширение. `claimTeamFees` —
`onlyOwnerOrAdmin` ([L80](https://github.com/clanker-devco/v4-contracts/blob/e0ed708395fe31d10c427890c4c55d6752bfa302/src/Clanker.sol#L80)).
**FeeLocker `claim(feeOwner, token)`** (строки 43–54 верифицированного файла) переводит деньги `feeOwner`-у, а не вызывающему.

## 2. Doppler (Base)

Источники:
- [DopplerHookInitializer.sol @779f4ed2](https://github.com/whetstoneresearch/doppler/blob/779f4ed22d8f82ac45280866c7e3a58977a0a14e/src/initializers/DopplerHookInitializer.sol) (0xbdf9);
- [FeesManager.sol @393901b0](https://github.com/whetstoneresearch/doppler/blob/393901b0017cf374b620a04ca37b9e0fcd9be8d0/src/base/FeesManager.sol) (тот же blob у 0xbdf9 и 0xd59c);
- [RehypeDopplerHookInitializer.sol @1f1eadbf](https://github.com/whetstoneresearch/doppler/blob/1f1eadbf8132cb9fb9c49e746d1ea1300e21cadf/src/dopplerHooks/RehypeDopplerHookInitializer.sol);
- [Airlock.sol @975bb6eb](https://github.com/whetstoneresearch/doppler/blob/975bb6eb39eff3c4ed468ce73e28fe2c184c6abb/src/Airlock.sol);
- [DecayMulticurveInitializerHook.sol @dff29f24](https://github.com/whetstoneresearch/doppler/blob/dff29f2464e5e688fc01fc9a4ef7aa6f79870bec/src/initializers/DecayMulticurveInitializerHook.sol);
- инициализатор 0xd59c ([`INITIALIZER()`](https://sourcify.dev/server/v2/contract/8453/0xd59ce43e53d69f190e15d9822fb4540dccc91178?fields=sources) хука 0xbb77):
  [DecayMulticurveInitializer.sol @1842c10c](https://github.com/whetstoneresearch/doppler/blob/1842c10cb825a6b12b6a076a29978cb2d7cb663e/src/initializers/DecayMulticurveInitializer.sol) и
  [UniswapV4MulticurveInitializer.sol @231ede06](https://github.com/whetstoneresearch/doppler/blob/231ede06d8b43e4ee007da0a3853ba2c95c89d66/src/initializers/UniswapV4MulticurveInitializer.sol).

**`Airlock.migrate(address asset)`** ([L193-L227](https://github.com/whetstoneresearch/doppler/blob/975bb6eb39eff3c4ed468ce73e28fe2c184c6abb/src/Airlock.sol#L193-L227))
доступен всем.
- Вызывает `exitLiquidity` инициализатора. Тот требует статус `Initialized` и tick за `farTick`
  ([DopplerHookInitializer L318-L352](https://github.com/whetstoneresearch/doppler/blob/779f4ed22d8f82ac45280866c7e3a58977a0a14e/src/initializers/DopplerHookInitializer.sol#L318-L352),
  [L490-L493](https://github.com/whetstoneresearch/doppler/blob/779f4ed22d8f82ac45280866c7e3a58977a0a14e/src/initializers/DopplerHookInitializer.sol#L490-L493)).
- Снимает всю ликвидность кривой и передаёт её мигратору, который создаёт новый пул по цене `farTick`.
- Выплаты вызывающему нет. Цену двигает: ликвидность уходит, новый пул открывается по известной цене.
- Если при создании заданы бенефициары, статус ставится `Locked`
  ([L309](https://github.com/whetstoneresearch/doppler/blob/779f4ed22d8f82ac45280866c7e3a58977a0a14e/src/initializers/DopplerHookInitializer.sol#L309);
  у 0xd59c — [L136](https://github.com/whetstoneresearch/doppler/blob/1842c10cb825a6b12b6a076a29978cb2d7cb663e/src/initializers/DecayMulticurveInitializer.sol#L136)),
  и migrate откатывается. В выборках step0 у пулов обоих хуков бенефициары были.
- Практика: 0 событий `Migrate` в окне. За всю историю Airlock их 78, последнее в блоке 51 799 917
  ([tx](https://basescan.org/tx/0x39395dcfc45b67eb897e6e7a77c100c2ffdb3e4322610b37e4b67acdfbe6856d)).
- Какие миграторы стоят у этих пулов, не выяснял: при статусе Locked это не важно.

**`graduate(address)`** ([L402-L418](https://github.com/whetstoneresearch/doppler/blob/779f4ed22d8f82ac45280866c7e3a58977a0a14e/src/initializers/DopplerHookInitializer.sol#L402-L418))
требует doppler-хук с флагом `ON_GRADUATION`. У Rehype флаги = 3 (step0), поэтому вызов откатывается. 0 вызовов.

**`collectFees(PoolId)`** у 0xbdf9 и 0xd59c
([FeesManager L80-L91](https://github.com/whetstoneresearch/doppler/blob/393901b0017cf374b620a04ca37b9e0fcd9be8d0/src/base/FeesManager.sol#L80-L91),
`_releaseFees` [L141-L158](https://github.com/whetstoneresearch/doppler/blob/393901b0017cf374b620a04ca37b9e0fcd9be8d0/src/base/FeesManager.sol#L141-L158))
собирает LP-комиссии позиций инициализатора. Выплачивает только `msg.sender` и только в размере его доли бенефициара.
Чужие доли остаются в контракте. Цену не двигает (decrease на 0).
**Rehype `collectFees(address)`** ([L659-L684](https://github.com/whetstoneresearch/doppler/blob/1f1eadbf8132cb9fb9c49e746d1ea1300e21cadf/src/dopplerHooks/RehypeDopplerHookInitializer.sol#L659-L684))
платит в новом режиме долю бенефициара-вызывающего, в старом — `buybackDst`.

**Внутренние свопы Rehype** (`_onSwap`, [L153-L335](https://github.com/whetstoneresearch/doppler/blob/1f1eadbf8132cb9fb9c49e746d1ea1300e21cadf/src/dopplerHooks/RehypeDopplerHookInitializer.sol#L153-L335);
`_executeSwap` без лимита цены, [L420-L447](https://github.com/whetstoneresearch/doppler/blob/1f1eadbf8132cb9fb9c49e746d1ea1300e21cadf/src/dopplerHooks/RehypeDopplerHookInitializer.sol#L420-L447)).
Срабатывают в `afterSwap` любого чужого свопа в пуле с Rehype (свои свопы пропускаются,
[L160-L162](https://github.com/whetstoneresearch/doppler/blob/1f1eadbf8132cb9fb9c49e746d1ea1300e21cadf/src/dopplerHooks/RehypeDopplerHookInitializer.sol#L160-L162)).
Последовательность:
1. Своп asset→numeraire и numeraire→asset на доли buyback из `FeeDistributionInfo`.
2. Бинарным поиском подбирается ребалансирующий своп (`_rebalanceFees`, L337–L409).
3. Реинвест в full-range позицию.

Всё это идёт в том же пуле, сразу после свопа пользователя. Размер = накопленная комиссия хука × доли.
Предсказуемо: `getHookFees`, доли и расписание комиссии публичны.

**Хук 0xbb77 `DecayMulticurveInitializerHook`.** Внешняя state-changing функция только `setSchedule`, и та `onlyInitializer`
([L85-L114](https://github.com/whetstoneresearch/doppler/blob/dff29f2464e5e688fc01fc9a4ef7aa6f79870bec/src/initializers/DecayMulticurveInitializerHook.sol#L85-L114)).
`_beforeSwap` ([L117-L151](https://github.com/whetstoneresearch/doppler/blob/dff29f2464e5e688fc01fc9a4ef7aa6f79870bec/src/initializers/DecayMulticurveInitializerHook.sol#L117-L151))
только снижает LP-комиссию, собственных свопов не делает.
`Airlock.create` ([L142-L191](https://github.com/whetstoneresearch/doppler/blob/975bb6eb39eff3c4ed468ce73e28fe2c184c6abb/src/Airlock.sol#L142-L191))
открыт всем, но только для модулей из whitelist. `collectIntegratorFees` выдаёт только собственный баланс `msg.sender`.

## 3. Zora (Base)

Источники:
- [ZoraV4CoinHook.sol @8516f74d](https://github.com/ourzora/zora-protocol/blob/8516f74d41b4a393116709afa7649aaa96af30b1/packages/coins/src/hooks/ZoraV4CoinHook.sol),
  [CoinRewardsV4.sol](https://github.com/ourzora/zora-protocol/blob/8516f74d41b4a393116709afa7649aaa96af30b1/packages/coins/src/libs/CoinRewardsV4.sol),
  [UniV4SwapToCurrency.sol](https://github.com/ourzora/zora-protocol/blob/8516f74d41b4a393116709afa7649aaa96af30b1/packages/coins/src/libs/UniV4SwapToCurrency.sol);
- [ZoraLimitOrderBook.sol @0d801f3e](https://github.com/ourzora/zora-protocol/blob/0d801f3ea1f69458196d3a4399a38c3851a49498/packages/limit-orders/src/ZoraLimitOrderBook.sol),
  [LimitOrderLiquidity.sol @a1016567](https://github.com/ourzora/zora-protocol/blob/a1016567d8e514f27c1fb315b4fd6cc384894cec/packages/limit-orders/src/libs/LimitOrderLiquidity.sol),
  [LimitOrderFill.sol @2a7e8ce3](https://github.com/ourzora/zora-protocol/blob/2a7e8ce3253dedd9d33019faa1e38e98cac18709/packages/limit-orders/src/libs/LimitOrderFill.sol);
- фабрика: прокси `0x7777…baf3`, реализация `0xbbae128a…8038` (EIP-1967 слот),
  [ZoraFactoryImpl.sol @50134ebc](https://github.com/ourzora/zora-protocol/blob/50134ebc5afbda5b5d9729ccc7ea4de604ab9a4d/packages/coins/src/ZoraFactoryImpl.sol).

**Хук.** Свободных внешних функций нет:
- `initializeFromMigration*` требует зарегистрированный путь апгрейда для `msg.sender`
  ([L245-L262](https://github.com/ourzora/zora-protocol/blob/8516f74d41b4a393116709afa7649aaa96af30b1/packages/coins/src/hooks/ZoraV4CoinHook.sol#L245-L262));
- `migrateLiquidity` разрешён только самой монете ([L497-L513](https://github.com/ourzora/zora-protocol/blob/8516f74d41b4a393116709afa7649aaa96af30b1/packages/coins/src/hooks/ZoraV4CoinHook.sol#L497-L513));
- `unlockCallback` — `onlyPoolManager`.

Внутренние свопы в `_afterSwap` ([L390-L457](https://github.com/ourzora/zora-protocol/blob/8516f74d41b4a393116709afa7649aaa96af30b1/packages/coins/src/hooks/ZoraV4CoinHook.sol#L390-L457))
идут на каждом пользовательском свопе:
1. Сбор LP-комиссий.
2. Реинвест 20%.
3. `swapFeesToPayoutAndDistribute` ([CoinRewardsV4 L54-L83](https://github.com/ourzora/zora-protocol/blob/8516f74d41b4a393116709afa7649aaa96af30b1/packages/coins/src/libs/CoinRewardsV4.sol#L54-L83)):
   меняет 80% комиссий по `payoutSwapPath` — пул монеты, затем пулы backing-монет (например, ZORA). Лимит цены не
   задан, стоит MIN/MAX sqrtPrice ([UniV4SwapToCurrency L82](https://github.com/ourzora/zora-protocol/blob/8516f74d41b4a393116709afa7649aaa96af30b1/packages/coins/src/libs/UniV4SwapToCurrency.sol#L82)).
   Направление — всегда продажа монеты.
4. `zoraLimitOrderBook.fill(..., address(0))` ([L452](https://github.com/ourzora/zora-protocol/blob/8516f74d41b4a393116709afa7649aaa96af30b1/packages/coins/src/hooks/ZoraV4CoinHook.sol#L452)).

**`ZoraLimitOrderBook.fill(...)`** ([L75-L118](https://github.com/ourzora/zora-protocol/blob/0d801f3ea1f69458196d3a4399a38c3851a49498/packages/limit-orders/src/ZoraLimitOrderBook.sol#L75-L118),
перегрузка по orderIds [L120-L134](https://github.com/ourzora/zora-protocol/blob/0d801f3ea1f69458196d3a4399a38c3851a49498/packages/limit-orders/src/ZoraLimitOrderBook.sol#L120-L134))
доступен всем, если PoolManager не в unlocked-состоянии.
- Условия: ордер OPEN, пересечён текущим tick, создан не в текущей эпохе
  ([LimitOrderFill L150-L160](https://github.com/ourzora/zora-protocol/blob/2a7e8ce3253dedd9d33019faa1e38e98cac18709/packages/limit-orders/src/libs/LimitOrderFill.sol#L150-L160)).
- `burnAndPayout` ([L63-L98](https://github.com/ourzora/zora-protocol/blob/a1016567d8e514f27c1fb315b4fd6cc384894cec/packages/limit-orders/src/libs/LimitOrderLiquidity.sol#L63-L98))
  отдаёт LP-комиссию позиции ордера адресу `fillReferral`, и этот адрес выбирает вызывающий. **Это единственная
  найденная функция, которая платит вызывающему.**
- Остатки в не-payout валюте меняются свопом по пути ([L235-L265](https://github.com/ourzora/zora-protocol/blob/a1016567d8e514f27c1fb315b4fd6cc384894cec/packages/limit-orders/src/libs/LimitOrderLiquidity.sol#L235-L265)).
  Цену это двигает слабо.
- `create` — `onlyPermitted`, `withdraw` работает только со своими ордерами.

**Фабрика** `deploy*` и `deployTrendCoin` ([L112-L200](https://github.com/ourzora/zora-protocol/blob/50134ebc5afbda5b5d9729ccc7ea4de604ab9a4d/packages/coins/src/ZoraFactoryImpl.sol#L112-L200))
открыты всем. Покупка возможна только собственная, деплоера.

## 4. Elysium

Что установлено:
- Сеть: chain id **99901**. `eth_chainId` на `https://rpc.elysium.kinetiq.xyz` вернул `0x1863d`, блок ≈ 5,5 млн на 2026-11-12.
- Explorer: `https://elysium.kinetiq.xyz` (Blockscout; на мой запрос ответил 429).
- Это L2 Kinetiq с расчётами в HyperEVM, mainnet с 2026-11-09. Источники:
  [Kinetiq docs](https://elysium.kinetiq.xyz/docs/token-bridging-on-elysium), [Alchemy](https://www.alchemy.com/rpc/elysium.md).

Что о лаунчпадах:
- Есть сообщения о запуске торговли Elysium в приложении Pump.fun ([KuCoin](https://www.kucoin.com/news/flash/pump-fun-to-launch-elysium-trading-on-november-9)),
  о лаунчпадах Ascend и Montra ([Bitget Wallet](https://web3.bitget.com/en/academy/how-to-access-elysium-mainnet-bitget-wallet),
  [grenade.tw](https://grenade.tw/blog/robinhood-elysium/)).
- Адресов контрактов Pump.fun, Ascend, Montra и Citadel я не нашёл: ни в документации Kinetiq, ни в найденных источниках.
- Индексатор [elysiumexplore.com/launchpads](https://elysiumexplore.com/launchpads) перечисляет только Boxa, Kleos,
  ElysPump и «own V3 pool».
- Про Citadel на Elysium ничего не найдено.

**Не установлено**, поэтому шаги 1–2 для Elysium пропущены. Нужны официальные адреса контрактов от самих лаунчпадов.

---

## Практика (Base, 30 дней)

Данные:
- прямые транзакции в эти функции выбраны в HyperSync по `tx.to` + sighash (14 запросов);
- события `LimitOrderFilled` и `Migrate`, `Release` у FeesManager (ещё 18 запросов);
- локальные свопы step1 (`sender` события Swap = вызывающий PoolManager). По нему отделены внутренние свопы:
  sender = локер Clanker, хук Zora, Rehype.

Цены: WETH и ETH — по часовому `eth_usd_hourly.csv`, USDC = $1, ZORA — по дневному OHLCV GeckoTerminal
(пул ZORA/USDC `0xedc625b7…`).

### Прямые вызовы

| функция | вызовов (успешных) | вызывающих | топ-1 (доля) | газ всего | кто получает |
|---|---|---|---|---|---|
| Clanker `collectRewards` | 948 (934) | 15 | `0x1e5a3c8b…d492` (0,918) | $2,09 | никто из вызывающих; в 13 вызовах был своп конвертации на $12,32 |
| Clanker FeeLocker `claim` | 2094 (2092) | 756 | `0xed54a7ed…e81d` (0,095) | $1,87 | feeOwner; в 67% случаев вызывающий = feeOwner |
| Doppler 0xbdf9 `collectFees` | 8200 (7861) | 1134 | `0x0dca33ff…ad1c` (0,371) | $44,79 | бенефициар; вызывающий получил Release в 95,8% вызовов |
| Doppler 0xd59c `collectFees` | 3088 | 19 | `0xf60633d0…163e` (0,422; адрес интерфейса Bankr по step0) | $12,54 | бенефициар, 100% |
| Rehype `collectFees(address)` | 86 | 1 | `0x8c4b5bb3…ac0b` (бандлер 4337 по step0) | $0,32 | `buybackDst` |
| Rehype `collectFees(bytes32)` | 38 | 9 | 0,263 | $0,07 | бенефициар, 100% |
| LOB `fill` (tx.to = LOB) | 4 | 2 | `0x0f45de82…9edf` (0,75) | $0,03 | fillReferral |
| `Airlock.migrate`, `graduate`, `mevModuleOperational`, `initializePoolOpen` | 0 | — | — | — | — |

Задержка `collectRewards` считалась от момента, когда вызов стал возможен: max(создание пула + 120 с, последний своп
пула до блока вызова). Квартили 16 / 222 / 536 с. Но это только по 32 вызовам в 17 пулах, созданных в окне: локальные
свопы есть только для них. Остальные вызовы относятся к токенам старых пулов.

### Внутренние свопы хуков (двигают цену)

| механизм | событий (tx×пул) | пулов | объём, $ | медиана / p90 / max, $ | \|Δp\| p50 / p90 | доля \|Δp\| > LP fee | верхняя оценка выравнивания, $ за 30 дн |
|---|---|---|---|---|---|---|---|
| Clanker: конвертация локера (до свопа пользователя) | 26 220 | 479 | 26 390 | 0,05 / 2,54 / 74 | 2,1e-6 / 1,1e-4 | 0,23% | **0,14** |
| Zora: конвертация 80% комиссии (после свопа) | 13 896 | 2431 | 3 022 | 0,02 / 0,59 / 23 | 3,4e-5 / 1,6e-2 | 12,0% | **31** |
| Doppler Rehype: buyback/ребаланс (после свопа) | 17 416 | 1120 | 12 762 | 0,14 / 1,90 / 124 | 1,7e-5 / 2,9e-4 | 8,3% | **128** |

Как считалась верхняя оценка. Шок объёмом X сдвигает цену на d. Тот, кто возвращает цену, платит LP fee f пула (медиана
`Swap.fee` обычных свопов). Тогда выручка ≈ 0,5·X·(d−f)²/d при d > f и не больше X. Газ и комиссии хуков сверх LP fee
не учтены, поэтому оценка завышена.

Кто выравнивает цену:
- Вывод по коду и цифрам: для Clanker сдвиг почти всегда меньше LP-комиссии пула, поэтому выравнивать нечего.
- Rehype: почти вся оценка приходится на шоки в первые 60 с жизни пула (при f = 0,7% для всех пулов: $126,9 из $127,0) (анти-снайпер фаза). Самый крупный
  случай — шок $105 со сдвигом −44%; встречная покупка `0x6fe91fe6…` пришла в течение 5 блоков.
- Встречные свопы в следующих 5 блоках делают многие адреса. Топ-1 среди них: у Clanker `0x9a3811b1…dbf` (12%),
  у Rehype `0xe950337f…bad` (9%), у Zora `0x6c71fe45…dce` (39%). Это просто самые активные трейдеры этих пулов;
  выделить их долю именно на выравнивание шока не удалось (см. «Не установлено»).
- У Clanker конвертация всегда идёт в той же транзакции, что и своп пользователя (100%). В 47,8% случаев своп
  пользователя направлен против конвертации, то есть первым сдвиг «забирает» сам трейдер.

### Платные исполнения лимит-ордеров Zora
- Всего 1442 события `LimitOrderFilled`, из них 524 с ненулевым `fillReferralAmount`. Сумма реферальных выплат $57,77
  в ZORA, получателей 4:

| получатель | исполнений | $ | своп в той же tx | реферал = сам отправитель userOp |
|---|---|---|---|---|
| `0x7bf90111…b1b6` | 461 | 39,95 | 97% | нет |
| `0x0f45de82…9edf` | 42 | 8,12 | 93% | нет |
| `0x2f90cd80…efad` | 11 | 3,98 | 100% | да |
| `0x950db995…6dc1` | 10 | 5,72 | 80% | да |

- Почти все платные исполнения идут внутри пользовательских свопов через EntryPoint v0.6. Кто подставляет
  `0x7bf9…` рефералом, не установлено.
- «Чистых» fill-транзакций без свопа 9: выручка $2,16, газ $0,07.
- Задержку от пересечения ордера до исполнения не считал.

## Не установлено / ограничения
- **Elysium:** адреса и верифицированный код Pump.fun, Ascend, Montra и Citadel не найдены.
- **Локер Clanker `0xffa3…` и FeeLocker `0xf362…`:** в публичном репозитории нет коммита с тем же файлом, ссылки
  даны на Sourcify с номерами строк. У верифицированного локера есть проверка `currencyDelta` перед сбором без
  unlock — вероятно, это более новая правка.
- **Выборка свопов.** Свопы и внутренние свопы взяты только для пулов, **созданных в окне**, с квотой WETH/ETH/USDC
  (pools.parquet, 34 653 пула). Пулы, созданные до 12.10, и Zora-пулы с квотой ZORA/creator-coin в выборку не
  попали. Поэтому объёмы внутренних свопов и оценка выравнивания — это нижняя граница по охвату пулов. Порядок величин
  (центы на событие) это вряд ли меняет, но это не проверено.
- **Прямые вызовы** выбраны по `tx.to`. Вызовы через сторонние контракты (бот → локер) не учтены. Исключение — fill:
  для него взяты все события.
- **Кто выравнивает цену.** Метрика «выигрыш встречных свопов за 5 блоков относительно цены до шока» (в скрипте
  `gain5`) получилась больше объёма самих шоков: в неё попадают реакции на обычные свопы. Как атрибуция она не
  годится, в выводах не используется. Вместо неё дана верхняя оценка по формуле выше.
- Личности `0x1e5a3c8b…d492` (92% вызовов `collectRewards`) и `0x7bf90111…b1b6` (реферал fill) не установлены.
- `Airlock.migrate`: какие миграторы назначены пулам 0xbdf9 и 0xbb77, не выяснялось (при статусе Locked это не важно).
  Наличие бенефициаров у всех пулов, а не только у выборок step0, отдельно не проверялось. Косвенно это подтверждает
  0 событий Migrate за окно.

## Что запускалось
- Скрипты в `scripts/`:
  - `g3_lib.py` (общие функции);
  - `g3_links.py` (сверка blob; partial clone трёх репозиториев в scratchpad);
  - `g3_pull.py` (HyperSync, 14 запросов);
  - `g3_pull2.py` (HyperSync, 18 запросов);
  - `g3_practice.py` (локальные данные; 202 `eth_getTransactionReceipt` на publicnode (tx с реферальной выплатой); 1 запрос GeckoTerminal);
  - `g3_practice2.py`;
  - `g3_functions.py`.
- Плюс несколько `eth_call` и `eth_getStorageAt`: `feeLocker()`, `INITIALIZER()`, слоты прокси.
- Фоновый процесс один: `g3_practice.py`. Он завершился сам, `pgrep` пуст. Транзакций не отправлялось.
- Выходные файлы:
  - `data/g3/functions.csv`;
  - `data/g3/practice.csv`;
  - `data/g3/practice_details.json`;
  - `data/g3/internal_swaps_by_pool.csv`;
  - `data/g3/source_links.csv`.
  Промежуточные файлы лежат в scratchpad `g3/`.
