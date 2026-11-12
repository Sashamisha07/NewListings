"""Find a GitHub commit whose file blob equals the verified (Sourcify) source, so that line links point to identical code.
READ-ONLY. Uses local partial clones in scratchpad/g3/git (git clone --filter=blob:none). Output: data/g3/source_links.csv"""
import csv, subprocess, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from g3_lib import SCR
GIT = SCR + "/g3/git"; SRC = SCR + "/src"; G3S = SCR + "/g3/src"
# (key, verified file on disk, repo dir, repo url, path in repo, contract address the source was verified for)
FILES = [
 ("ClankerHookV2", SRC+"/0xb429_ClankerHookV2.sol", "v4-contracts", "clanker-devco/v4-contracts", "src/hooks/ClankerHookV2.sol", "0xb429d62f8f3bffb98cdb9569533ea23bf0ba28cc"),
 ("ClankerHookStaticFeeV2", SRC+"/0xb429_ClankerHookStaticFeeV2.sol", "v4-contracts", "clanker-devco/v4-contracts", "src/hooks/ClankerHookStaticFeeV2.sol", "0xb429d62f8f3bffb98cdb9569533ea23bf0ba28cc"),
 ("ClankerLpLockerFeeConversion", SRC+"/0xffa37784d619f228d8b379d287a4d7282e500762/src/lp-lockers/ClankerLpLockerFeeConversion.sol", "v4-contracts", "clanker-devco/v4-contracts", "src/lp-lockers/ClankerLpLockerFeeConversion.sol", "0xffa37784d619f228d8b379d287a4d7282e500762"),
 ("ClankerSniperAuctionV2", SRC+"/0xebb25bb797d82cb78e1bc70406b13233c0854413/src/mev-modules/ClankerSniperAuctionV2.sol", "v4-contracts", "clanker-devco/v4-contracts", "src/mev-modules/ClankerSniperAuctionV2.sol", "0xebb25bb797d82cb78e1bc70406b13233c0854413"),
 ("Clanker", G3S+"/0xe85a59c628f7d27878aceb4bf3b35733630083a9/src/Clanker.sol", "v4-contracts", "clanker-devco/v4-contracts", "src/Clanker.sol", "0xe85a59c628f7d27878aceb4bf3b35733630083a9"),
 ("ClankerFeeLocker", G3S+"/0xf3622742b1e446d92e45e22923ef11c2fcd55d68/src/CornersFeeLocker.sol", "v4-contracts", "clanker-devco/v4-contracts", "src/ClankerFeeLocker.sol", "0xf3622742b1e446d92e45e22923ef11c2fcd55d68"),
 ("DopplerHookInitializer", SRC+"/0xbdf9_DopplerHookInitializer.sol", "doppler", "whetstoneresearch/doppler", "src/initializers/DopplerHookInitializer.sol", "0xbdf938149ac6a781f94faa0ed45e6a0e984c6544"),
 ("FeesManager(0xbdf9)", SRC+"/0xbdf938/src/base/FeesManager.sol", "doppler", "whetstoneresearch/doppler", "src/base/FeesManager.sol", "0xbdf938149ac6a781f94faa0ed45e6a0e984c6544"),
 ("RehypeDopplerHookInitializer", SRC+"/0x9982_RehypeDopplerHookInitializer.sol", "doppler", "whetstoneresearch/doppler", "src/dopplerHooks/RehypeDopplerHookInitializer.sol", "0x9982538f41f2ae29ddb9d3d9307010052984fdbb"),
 ("FeesManager(Rehype)", SRC+"/rehype/src/base/FeesManager.sol", "doppler", "whetstoneresearch/doppler", "src/base/FeesManager.sol", "0x9982538f41f2ae29ddb9d3d9307010052984fdbb"),
 ("Airlock", G3S+"/0x660eaaedebc968f8f3694354fa8ec0b4c5ba8d12/src/Airlock.sol", "doppler", "whetstoneresearch/doppler", "src/Airlock.sol", "0x660eaaedebc968f8f3694354fa8ec0b4c5ba8d12"),
 ("DecayMulticurveInitializerHook", SRC+"/0xbb7784/src/initializers/DecayMulticurveInitializerHook.sol", "doppler", "whetstoneresearch/doppler", "src/initializers/DecayMulticurveInitializerHook.sol", "0xbb7784a4d481184283ed89619a3e3ed143e1adc0"),
 ("UniswapV4MulticurveInitializerHook", SRC+"/0xbb7784/src/initializers/UniswapV4MulticurveInitializerHook.sol", "doppler", "whetstoneresearch/doppler", "src/initializers/UniswapV4MulticurveInitializerHook.sol", "0xbb7784a4d481184283ed89619a3e3ed143e1adc0"),
 ("DecayMulticurveInitializer", G3S+"/0xd59ce43e53d69f190e15d9822fb4540dccc91178/src/initializers/DecayMulticurveInitializer.sol", "doppler", "whetstoneresearch/doppler", "src/initializers/DecayMulticurveInitializer.sol", "0xd59ce43e53d69f190e15d9822fb4540dccc91178"),
 ("UniswapV4MulticurveInitializer", G3S+"/0xd59ce43e53d69f190e15d9822fb4540dccc91178/src/initializers/UniswapV4MulticurveInitializer.sol", "doppler", "whetstoneresearch/doppler", "src/initializers/UniswapV4MulticurveInitializer.sol", "0xd59ce43e53d69f190e15d9822fb4540dccc91178"),
 ("FeesManager(0xd59c)", G3S+"/0xd59ce43e53d69f190e15d9822fb4540dccc91178/src/base/FeesManager.sol", "doppler", "whetstoneresearch/doppler", "src/base/FeesManager.sol", "0xd59ce43e53d69f190e15d9822fb4540dccc91178"),
 ("ZoraV4CoinHook", SRC+"/0x0469_ZoraV4CoinHook.sol", "zora-protocol", "ourzora/zora-protocol", "packages/coins/src/hooks/ZoraV4CoinHook.sol", "0x0469a4bd3724dc86c9542f4694c976da13c450c0"),
 ("CoinRewardsV4", SRC+"/0x0469a4/node_modules/@zoralabs/coins/src/libs/CoinRewardsV4.sol", "zora-protocol", "ourzora/zora-protocol", "packages/coins/src/libs/CoinRewardsV4.sol", "0x0469a4bd3724dc86c9542f4694c976da13c450c0"),
 ("UniV4SwapToCurrency", SRC+"/0x0469a4/node_modules/@zoralabs/coins/src/libs/UniV4SwapToCurrency.sol", "zora-protocol", "ourzora/zora-protocol", "packages/coins/src/libs/UniV4SwapToCurrency.sol", "0x0469a4bd3724dc86c9542f4694c976da13c450c0"),
 ("ZoraFactoryImpl", G3S+"/0xbbae128a65239c3328faa0c70b8d5f9c961a8038/node_modules/@zoralabs/coins/src/ZoraFactoryImpl.sol", "zora-protocol", "ourzora/zora-protocol", "packages/coins/src/ZoraFactoryImpl.sol", "0xbbae128a65239c3328faa0c70b8d5f9c961a8038"),
 ("ZoraLimitOrderBook", G3S+"/0x7777777c783bad88dacaf9a19e04238341e4497b/node_modules/@zoralabs/limit-orders/src/ZoraLimitOrderBook.sol", "zora-protocol", "ourzora/zora-protocol", "packages/limit-orders/src/ZoraLimitOrderBook.sol", "0x7777777c783bad88dacaf9a19e04238341e4497b"),
 ("LimitOrderFill", G3S+"/0x7777777c783bad88dacaf9a19e04238341e4497b/node_modules/@zoralabs/limit-orders/src/libs/LimitOrderFill.sol", "zora-protocol", "ourzora/zora-protocol", "packages/limit-orders/src/libs/LimitOrderFill.sol", "0x7777777c783bad88dacaf9a19e04238341e4497b"),
 ("LimitOrderLiquidity", G3S+"/0x7777777c783bad88dacaf9a19e04238341e4497b/node_modules/@zoralabs/limit-orders/src/libs/LimitOrderLiquidity.sol", "zora-protocol", "ourzora/zora-protocol", "packages/limit-orders/src/libs/LimitOrderLiquidity.sol", "0x7777777c783bad88dacaf9a19e04238341e4497b"),
 ("LimitOrderCommon", G3S+"/0x7777777c783bad88dacaf9a19e04238341e4497b/node_modules/@zoralabs/limit-orders/src/libs/LimitOrderCommon.sol", "zora-protocol", "ourzora/zora-protocol", "packages/limit-orders/src/libs/LimitOrderCommon.sol", "0x7777777c783bad88dacaf9a19e04238341e4497b"),
]
def git(d, *a): return subprocess.run(["git", "-C", GIT + "/" + d, *a], capture_output=True, text=True).stdout.strip()
rows = []
for key, f, d, url, path, addr in FILES:
    if not os.path.exists(f): rows.append([key, addr, path, "", "", "verified file missing"]); continue
    blob = subprocess.run(["git", "hash-object", f], capture_output=True, text=True).stdout.strip()
    commits = git(d, "log", "--all", "--format=%H", "--", path).split()
    hit = next((c for c in commits if git(d, "rev-parse", f"{c}:{path}") == blob), None)
    if not hit:  # file may live at another path (e.g. renamed); search all paths with same basename at those commits
        hit_path = None
        for c in git(d, "log", "--all", "--format=%H").split()[:3000]:
            for line in git(d, "ls-tree", "-r", c).splitlines():
                if line.split()[2] == blob: hit, hit_path = c, line.split("\t")[1]; break
            if hit: break
        if hit: path = hit_path
    link = f"https://github.com/{url}/blob/{hit}/{path}" if hit else f"https://sourcify.dev/server/v2/contract/8453/{addr}?fields=sources"
    rows.append([key, addr, path, hit or "", link, "blob match" if hit else "no matching commit; link = Sourcify"])
    print(key, hit[:10] if hit else None, path)
os.makedirs("/home/user/newlistings/data/g3", exist_ok=True)
with open("/home/user/newlistings/data/g3/source_links.csv", "w", newline="") as fh:
    w = csv.writer(fh); w.writerow(["file", "verified_address", "repo_path", "commit", "link_base", "status"]); w.writerows(rows)
