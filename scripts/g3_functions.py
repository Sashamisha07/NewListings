"""Writes data/g3/functions.csv: permissionless state-changing functions of the launchpad contracts (hand-curated from verified code,
see docs/g3_functions.md). Selectors are computed here from the signatures; links use the blob-matched commits in data/g3/source_links.csv."""
import csv, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from g3_lib import sel
LK = {r["file"]: r["link_base"] for r in csv.DictReader(open("/home/user/newlistings/data/g3/source_links.csv"))}
def ln(f, a, b=None): return LK[f] + (f"#L{a}-L{b}" if b else f"#L{a}") if "github.com" in LK[f] else LK[f] + f" (строки {a}" + (f"–{b})" if b else ")")
B = "Base"
R = [
 # contract, address, function signature (None = internal / no function), what, condition, pays_caller, moves_price, direction/size, predictable, link
 ("Clanker ClankerLpLockerFeeConversion", "0xffa37784d619f228d8b379d287a4d7282e500762", "collectRewards(address)",
  "забирает LP-комиссии позиций локера и раскладывает получателям; долю получателей с предпочтением «другой токен» меняет свопом через Universal Router в том же пуле (amountOutMinimum = 0)",
  "MEV-модуль пула выключен или пулу ≥ MAX_MEV_MODULE_DELAY (120 с); не во вложенном вызове", "нет", "да, если есть накопленные комиссии и получатель с FeeIn ≠ токену комиссии",
  "комиссия в clanker-токене → продажа clanker; в paired → покупка clanker; размер = накопленные комиссии × сумма rewardBps таких получателей (накоплено только с последнего свопа, т.к. каждый своп сам собирает)", "да (feeGrowth позиций и feePreferences публичны)",
  ln("ClankerLpLockerFeeConversion", 306, 308) + " ; своп " + ln("ClankerLpLockerFeeConversion", 625, 673)),
 ("Clanker ClankerHookStaticFeeV2 (внутреннее)", "0xb429d62f8f3bffb98cdb9569533ea23bf0ba28cc", None,
  "в beforeSwap каждого свопа хук вызывает locker.collectRewardsWithoutUnlock: конвертационный своп (sender = локер) идёт ДО свопа пользователя в той же tx", "любой своп пула после MEV-окна",
  "нет", "да", "как выше; факт 30 дн: медиана $0,05, p90 $2,5, max $74; 79% — продажа clanker", "да", ln("ClankerHookV2", 398, 411) + " ; вызов в beforeSwap " + ln("ClankerHookV2", 434, 450)),
 ("Clanker ClankerHookStaticFeeV2", "0xb429d62f8f3bffb98cdb9569533ea23bf0ba28cc", "mevModuleOperational(bytes32)",
  "после истечения 120 с выключает mevModuleEnabled для пула", "block.timestamp ≥ poolCreationTimestamp + 120 с", "нет", "нет (косвенно разрешает сбор комиссий и addLiquidity)", "—", "да", ln("ClankerHookV2", 273, 285)),
 ("Clanker ClankerHookStaticFeeV2", "0xb429d62f8f3bffb98cdb9569533ea23bf0ba28cc", "initializePoolOpen(address,address,int24,int24,bytes)",
  "любой создаёт пул с этим хуком для своего токена (без локера, MEV-модуля и расширений)", "clanker ≠ WETH", "нет", "нет (создание пула)", "—", "—", ln("ClankerHookV2", 166, 195)),
 ("Clanker ClankerSniperAuctionV2 (MEV-модуль)", "0xebb25bb797d82cb78e1bc70406b13233c0854413", None,
  "свободных внешних функций нет: initialize — onlyHook, сеттеры — onlyOwner; аукцион идёт через своп с hookData (победитель ПЛАТИТ WETH: (gasprice − gasPeg) × 0,0001 ETH)", "первые раунды после создания пула", "нет (платит вызывающий)", "своп самого участника", "—", "—",
  ln("ClankerSniperAuctionV2", 257, 278)),
 ("Clanker Clanker (фабрика v4.1)", "0xe85a59c628f7d27878aceb4bf3b35733630083a9", "deployToken(...)",
  "любой деплоит токен + пул + позиции локера; dev-buy расширение — покупка самого деплоера", "фабрика не deprecated, модули в whitelist", "нет", "только собственная покупка деплоера", "—", "—", ln("Clanker", 148, 220)),
 ("Clanker ClankerFeeLocker", "0xf3622742b1e446d92e45e22923ef11c2fcd55d68", "claim(address,address)",
  "переводит накопленные комиссии feeOwner-у (не вызывающему)", "feesToClaim[feeOwner][token] > 0", "нет (платит feeOwner)", "нет", "—", "—", ln("ClankerFeeLocker", 43, 54)),
 ("Doppler Airlock", "0x660eaaedebc968f8f3694354fa8ec0b4c5ba8d12", "migrate(address)",
  "снимает всю ликвидность инициализатора и передаёт мигратору, который создаёт новый пул по цене farTick", "статус пула в инициализаторе Initialized (нет бенефициаров) и tick за farTick; для пулов с бенефициарами (Locked) — revert",
  "нет", "да (ликвидность уходит из v4-пула, новый пул по фиксированной цене)", "весь объём кривой; цена нового пула = farTick", "да", ln("Airlock", 193, 227) + " ; условие " + ln("DopplerHookInitializer", 318, 352)),
 ("Doppler Airlock", "0x660eaaedebc968f8f3694354fa8ec0b4c5ba8d12", "create(...)", "создание токена и пула (модули из whitelist)", "модули разрешены владельцем", "нет", "нет", "—", "—", ln("Airlock", 142, 191)),
 ("Doppler DopplerHookInitializer", "0xbdf938149ac6a781f94faa0ed45e6a0e984c6544", "collectFees(bytes32)",
  "собирает LP-комиссии позиций инициализатора в FeesManager и отдаёт долю msg.sender, если он бенефициар", "статус Locked", "только если вызывающий — бенефициар", "нет (modifyLiquidity с 0)", "—", "—",
  ln("FeesManager(0xbdf9)", 80, 91) + " ; " + ln("DopplerHookInitializer", 477, 482)),
 ("Doppler DopplerHookInitializer", "0xbdf938149ac6a781f94faa0ed45e6a0e984c6544", "graduate(address)",
  "переводит пул в Graduated и вызывает onGraduation doppler-хука", "Locked, doppler-хук с флагом ON_GRADUATION, tick за farTick (у Rehype флаги = 3 → revert)", "нет", "зависит от doppler-хука; у Rehype неприменимо", "—", "—", ln("DopplerHookInitializer", 402, 418)),
 ("Doppler RehypeDopplerHookInitializer (внутреннее)", "0x9982538f41f2ae29ddb9d3d9307010052984fdbb", None,
  "на каждом свопе пула (кроме своих) берёт комиссию хука и делает до 3 свопов без лимита цены: buyback asset→numeraire, numeraire→asset и ребаланс перед реинвестом в full-range LP", "своп в пуле с Rehype; накоплено > EPSILON",
  "нет", "да", "направление по FeeDistributionInfo пула; факт 30 дн: медиана $0,14, p90 $1,9, max $124; крупные — в первые 10 с (анти-снайпер комиссия 80%)", "да (getHookFees и доли публичны)", ln("RehypeDopplerHookInitializer", 153, 335) + " ; своп " + ln("RehypeDopplerHookInitializer", 420, 447)),
 ("Doppler RehypeDopplerHookInitializer", "0x9982538f41f2ae29ddb9d3d9307010052984fdbb", "collectFees(address)",
  "отдаёт накопленные beneficiaryFees: в новом режиме — доля msg.sender-бенефициара, в старом — buybackDst", "есть накопленные комиссии", "только бенефициару", "нет", "—", "—", ln("RehypeDopplerHookInitializer", 659, 684)),
 ("Doppler DecayMulticurveInitializer", "0xd59ce43e53d69f190e15d9822fb4540dccc91178", "collectFees(bytes32)",
  "как у DopplerHookInitializer: сбор LP-комиссий и выдача доли бенефициару-вызывающему", "статус Locked", "только бенефициару", "нет", "—", "—", ln("FeesManager(0xd59c)", 80, 91) + " ; " + ln("UniswapV4MulticurveInitializer", 273, 276)),
 ("Doppler DecayMulticurveInitializerHook", "0xbb7784a4d481184283ed89619a3e3ed143e1adc0", None,
  "свободных внешних функций нет (setSchedule — onlyInitializer); beforeSwap только снижает LP-комиссию по расписанию, своих свопов нет", "—", "нет", "нет", "—", "—", ln("DecayMulticurveInitializerHook", 85, 151)),
 ("Zora ZoraV4CoinHook (внутреннее)", "0x0469a4bd3724dc86c9542f4694c976da13c450c0", None,
  "в afterSwap каждого пользовательского свопа: сбор LP-комиссий, 20% реинвест, 80% своп в payout-валюту по payoutSwapPath (пул монеты → пулы backing-монет) без лимита цены; затем fill лимит-ордеров (referral = 0)", "любой не-внутренний своп",
  "нет", "да", "всегда продажа монеты за валюту; факт 30 дн (только пулы WETH/USDC/ETH): медиана $0,02, p90 $0,59, max $23", "да", ln("ZoraV4CoinHook", 390, 457) + " ; " + ln("CoinRewardsV4", 54, 83) + " ; " + ln("UniV4SwapToCurrency", 70, 90)),
 ("Zora ZoraV4CoinHook", "0x0469a4bd3724dc86c9542f4694c976da13c450c0", "initializeFromMigration*/migrateLiquidity",
  "миграция: только зарегистрированный старый хук / только сама монета", "msg.sender ограничен", "—", "—", "—", "—", ln("ZoraV4CoinHook", 245, 262) + " ; " + ln("ZoraV4CoinHook", 497, 513)),
 ("Zora ZoraLimitOrderBook", "0x7777777c783bad88dacaf9a19e04238341e4497b", "fill((address,address,uint24,int24,address),bool,int24,int24,uint256,address)",
  "исполняет пересечённые лимит-ордера диапазона тиков: сжигает позицию, платит мейкеру; LP-комиссии позиции ордера уходят fillReferral (указывает вызывающий)", "PoolManager не unlocked (иначе только зарегистрированный хук); ордер OPEN, пересечён текущим tick, создан не в текущей эпохе",
  "да (fillReferral = любой адрес, в т.ч. сам)", "слегка: остаток не-payout валюты меняется свопом по payoutPath", "реферал ≈ LP-fee, накопленная ордером; своп остатка мал", "да",
  ln("ZoraLimitOrderBook", 75, 118) + " ; " + ln("LimitOrderLiquidity", 63, 98) + " ; " + ln("LimitOrderFill", 150, 160)),
 ("Zora ZoraLimitOrderBook", "0x7777777c783bad88dacaf9a19e04238341e4497b", "fill(((address,address,uint24,int24,address),bool,bytes32[])[],address)",
  "то же для явного списка orderIds", "как выше", "да (fillReferral)", "слегка", "как выше", "да", ln("ZoraLimitOrderBook", 120, 134)),
 ("Zora ZoraFactoryImpl", "0x777777751622c0d3258f214f9df38e35bf45baf3", "deploy*/deployCreatorCoin/deployTrendCoin",
  "любой создаёт монету и пул; deployWithHook может сделать стартовую покупку деплоера", "—", "нет", "только собственная покупка деплоера", "—", "—", ln("ZoraFactoryImpl", 112, 200)),
]
os.makedirs("/home/user/newlistings/data/g3", exist_ok=True)
with open("/home/user/newlistings/data/g3/functions.csv", "w", newline="") as fh:
    w = csv.writer(fh)
    w.writerow(["contract", "chain", "address", "function", "selector", "what", "condition", "pays_caller", "moves_price", "direction_size", "predictable", "link"])
    for c, a, f, what, cond, pay, mv, ds, pr, link in R:
        s = ("0x" + sel(f)) if (f and "(" in f and "..." not in f and "*" not in f and "/" not in f) else ""
        w.writerow([c, B, a, f or "(внутренний своп хука)", s, what, cond, pay, mv, ds, pr, link])
    w.writerow(["Elysium: Pump.fun, Ascend, Montra, Citadel", "Elysium (chain id 99901)", "не установлено", "", "", "адреса контрактов этих лаунчпадов и верифицированный код не найдены", "", "", "", "", "", "https://elysium.kinetiq.xyz/docs/token-bridging-on-elysium"])
print("rows", len(R) + 1)
