"""G3 practice (READ-ONLY): who calls permissionless launchpad functions and what the internal (hook) swaps do to the pool.
Window: 2026-10-12 00:00 .. 2026-11-11 00:00 UTC (Base). Inputs:
  scratchpad/step1/pools.parquet, swaps/*.parquet (local, from scripts/pull_30d.py), data/step1/eth_usd_hourly.csv,
  scratchpad/g3/pull_txs.json, pull_logs.json, pull_blocks.json (scripts/g3_pull.py), release.json, migrate_alltime.json (scripts/g3_pull2.py),
  GeckoTerminal ZORA/USDC daily OHLCV (pool 0xedc625b7..., cached), RPC receipts for limit-order fills with referral (cached).
Outputs: data/g3/practice.csv, data/g3/practice_details.json, data/g3/internal_swaps_by_pool.csv
Time always from block timestamps. 5-block windows are by block number (block time 2 s before 2026-11-05, 0.2 s after)."""
import glob, json, os, sys
from collections import Counter, defaultdict
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import g3_lib as L
from g3_pull import FUNCS

SCR = L.SCR; G3 = L.G3; OUT = "/home/user/newlistings/data/g3"
WIN0, WIN1 = 1791763200, 1794355200
WETH, USDC, ETH0 = "0x4200000000000000000000000000000000000006", "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913", "0x" + "0" * 40
ZORA = "0x1111111111166b7fe7bd91427724b487980afc69"
CLK_HOOK, ZORA_HOOK, DOP_HOOK = "0xb429d62f8f3bffb98cdb9569533ea23bf0ba28cc", "0x0469a4bd3724dc86c9542f4694c976da13c450c0", "0xbdf938149ac6a781f94faa0ed45e6a0e984c6544"
LOCKER, REHYPE, LOB = "0xffa37784d619f228d8b379d287a4d7282e500762", "0x9982538f41f2ae29ddb9d3d9307010052984fdbb", "0x7777777c783bad88dacaf9a19e04238341e4497b"
NB = 5
det = {}

def h(x): return int(x, 16) if isinstance(x, str) else int(x)
def q(a, ps=(25, 50, 75)):
    a = np.asarray(a, float); a = a[~np.isnan(a)]
    return [float(np.percentile(a, p)) for p in ps] if len(a) else [np.nan] * len(ps)

# ---------- prices ----------
eth = pd.read_csv("/home/user/newlistings/data/step1/eth_usd_hourly.csv")
EH0 = int(eth.hour.iloc[0]); EARR = eth.eth_usd.values
def eth_at(ts): return EARR[np.clip((np.asarray(ts, np.int64) - EH0) // 3600, 0, len(EARR) - 1)]
zf = G3 + "/zora_usd_daily.json"
if not os.path.exists(zf):
    j = L.http_json("https://api.geckoterminal.com/api/v2/networks/base/pools/0xedc625b74537ee3a10874f53d170e9c17a906b9c/ohlcv/day?limit=40&token=" + ZORA + "&currency=usd")
    json.dump(j["data"]["attributes"]["ohlcv_list"], open(zf, "w"))
zd = {int(r[0]): r[4] for r in json.load(open(zf))}
def zora_at(ts): return zd.get(int(ts) // 86400 * 86400, np.nan)

# ---------- pools & swaps ----------
P = pd.read_parquet(SCR + "/step1/pools.parquet", columns=["pool_id", "timestamp", "currency0", "currency1", "hooks", "quote", "decimals0", "decimals1", "sqrtPriceX96"])
P = P[P.hooks.isin([CLK_HOOK, ZORA_HOOK, DOP_HOOK])].copy()
qaddr = {"WETH": WETH, "USDC": USDC, "ETH": ETH0}
P["qaddr"] = P.quote.map(qaddr)
P["q_is0"] = P.currency0 == P.qaddr
P["token"] = np.where(P.q_is0, P.currency1, P.currency0)
P = P.rename(columns={"timestamp": "init_ts", "sqrtPriceX96": "init_sqrtP"}).set_index("pool_id")
cols = ["pool_id", "block_number", "log_index", "tx_hash", "timestamp", "sender", "amount0_f", "amount1_f", "sqrtPriceX96", "tx_from"]
S = pd.concat([pd.read_parquet(f, columns=cols) for f in sorted(glob.glob(SCR + "/step1/swaps/*.parquet"))])
S = S[S.pool_id.isin(P.index)].sort_values(["pool_id", "block_number", "log_index"]).reset_index(drop=True)
pp = P.loc[S.pool_id]
d0, d1, qis0 = pp.decimals0.values, pp.decimals1.values, pp.q_is0.values
a0, a1 = S.amount0_f.values / 10.0 ** d0, S.amount1_f.values / 10.0 ** d1
S["qamt"] = np.where(qis0, a0, a1); S["tamt"] = np.where(qis0, a1, a0)          # swapper view, + received
sp = np.array([float(int(x)) for x in S.sqrtPriceX96.values]) / 2 ** 96
p10 = sp ** 2 * 10.0 ** (d0 - d1)                                                # currency1 per currency0
S["px"] = np.where(qis0, 1 / p10, p10)                                           # quote per token after swap
ip = np.array([float(int(x)) for x in pp.init_sqrtP.values]) / 2 ** 96
ip10 = ip ** 2 * 10.0 ** (d0 - d1); ipx = np.where(qis0, 1 / ip10, ip10)
first = S.pool_id.values != np.roll(S.pool_id.values, 1); first[0] = True
S["px_before"] = np.where(first, ipx, np.roll(S.px.values, 1))
S["rate"] = np.where(pp.quote.values == "USDC", 1.0, eth_at(S.timestamp.values))
S["usd"] = np.abs(S.qamt.values) * S.rate.values
S["buy"] = S.tamt.values > 0
S["hook"] = pp.hooks.values
S["in_win"] = (S.timestamp >= WIN0) & (S.timestamp < WIN1)
print("swaps loaded", len(S), "in window", int(S.in_win.sum()), flush=True)
S_by_pool = {k: v for k, v in S.groupby("pool_id", sort=False)}
ARR = {k: (v.block_number.values, v.log_index.values) for k, v in S_by_pool.items()}

def aftermath(pool, blk, li, txh, p0, shock_buy):
    """Swaps from OTHER txs in the same pool within (blk, blk+NB] (plus same block, later log index) in the direction opposite to the shock.
    gain_usd = sum over those swaps of (qamt + tamt * p0) * rate: value received minus value given at the pre-shock price p0 (estimate, no gas)."""
    bn, lix = ARR[pool]
    i0, i1 = np.searchsorted(bn, blk, "left"), np.searchsorted(bn, blk + NB, "right")
    g = S_by_pool[pool].iloc[i0:i1]
    m = ((g.block_number.values > blk) | (g.log_index.values > li)) & (g.tx_hash.values != txh)
    w = g[m]
    if not len(w): return 0, 0.0, None, np.nan, len(w)
    opp = w[w.buy.values != shock_buy]
    gain = ((opp.qamt.values + opp.tamt.values * p0) * opp.rate.values)
    pos = gain[gain > 0]
    top = Counter(opp.tx_from.values).most_common(1)[0][0] if len(opp) else None
    return len(opp), float(pos.sum()), top, float(w.px.values[-1]), len(w)

# ---------- 1) internal (hook-triggered) swaps ----------
INTERNAL = {"Clanker locker fee conversion (sender=locker)": (CLK_HOOK, LOCKER), "Zora hook fee conversion (sender=hook)": (ZORA_HOOK, ZORA_HOOK),
            "Doppler Rehype buyback/rebalance (sender=Rehype)": (DOP_HOOK, REHYPE), "Zora LimitOrderBook payout swap (sender=LOB)": (ZORA_HOOK, LOB)}
rows_int, by_pool = [], []
for name, (hk, snd) in INTERNAL.items():
    I = S[(S.hook == hk) & (S.sender == snd) & S.in_win]
    if not len(I): rows_int.append({"name": name, "n": 0}); continue
    # group consecutive internal swaps of one tx in one pool into one shock
    grp = I.groupby(["pool_id", "tx_hash"], sort=False)
    shocks = []
    for (pool, txh), g in grp:
        g = g.sort_values("log_index"); p0 = g.px_before.values[0]; p1 = g.px.values[-1]
        blk, li = int(g.block_number.values[-1]), int(g.log_index.values[-1])
        bn, _ = ARR[pool]; i0, i1 = np.searchsorted(bn, blk, "left"), np.searchsorted(bn, blk, "right")
        whole = S_by_pool[pool].iloc[i0:i1]; same = whole[(whole.tx_hash == txh)]
        other = same[same.sender != snd]
        # user swap(s) in the same tx: direction relative to the shock
        shock_buy = p1 > p0
        user_after = other[other.log_index > g.log_index.values[0]]
        n_opp, gain, top, p_end, nw = aftermath(pool, blk, li, txh, p0, shock_buy)
        dev = (p1 - p0) / p0 if p0 > 0 else np.nan
        rev = (p1 - p_end) / (p1 - p0) if (p_end == p_end and p1 != p0) else np.nan
        shocks.append({"pool": pool, "tx": txh, "ts": int(g.timestamp.values[0]), "blk": blk, "usd": float(g.usd.sum()), "dev": dev, "buy": shock_buy,
                       "tx_from": g.tx_from.values[0], "user_same_tx_after_opposite": bool(len(user_after) and (user_after.buy.values[0] != shock_buy)),
                       "user_same_tx_after": bool(len(user_after)), "n_opp5": n_opp, "gain5": gain, "top_arb": top, "reversion5": rev, "n_after5": nw,
                       "age_s": int(g.timestamp.values[0]) - int(P.at[pool, "init_ts"])})
    D = pd.DataFrame(shocks)
    tf = Counter(D.tx_from)
    arb = Counter(D.top_arb.dropna())
    r = {"name": name, "n_swaps": int(len(I)), "n_shocks": int(len(D)), "n_pools": int(D.pool.nunique()), "usd_sum": D.usd.sum(),
         "usd_p50_p90_max": [*q(D.usd, (50, 90)), float(D.usd.max())], "abs_dev_p50_p90": q(np.abs(D.dev), (50, 90)), "share_buy": float(D.buy.mean()),
         "trigger_txfrom_distinct": len(tf), "trigger_top1_share": tf.most_common(1)[0][1] / len(D),
         "share_with_user_swap_after_in_same_tx": float(D.user_same_tx_after.mean()), "share_user_after_opposite": float(D.user_same_tx_after_opposite.mean()),
         "share_with_opposite_swap_5blk": float((D.n_opp5 > 0).mean()), "gain5_usd_sum": float(D.gain5.sum()), "gain5_usd_p50_p90_over_shocks_with_arb": q(D.gain5[D.n_opp5 > 0], (50, 90)),
         "arb_distinct": len(arb), "arb_top1": arb.most_common(1)[0] if arb else None, "arb_top1_share": (arb.most_common(1)[0][1] / sum(arb.values())) if arb else None,
         "reversion5_median": q(D.reversion5, (50,))[0]}
    if name.startswith("Clanker"):
        F = D.sort_values("ts").groupby("pool").head(1)      # first conversion per pool (accumulated MEV-phase fees)
        Fn = F[P.loc[F.pool, "init_ts"].values >= WIN0]     # pools created in window only
        r["first_conversion_per_pool"] = {"pools": int(len(Fn)), "age_s_p25_50_75": q(Fn.age_s), "usd_p50_p90_max": [*q(Fn.usd, (50, 90)), float(Fn.usd.max())],
                                          "usd_sum": float(Fn.usd.sum()), "abs_dev_p50_p90": q(np.abs(Fn.dev), (50, 90)), "gain5_sum": float(Fn.gain5.sum()),
                                          "share_with_opposite_5blk": float((Fn.n_opp5 > 0).mean()), "share_buy": float(Fn.buy.mean())}
        r["later_conversions"] = {"n": int(len(D) - len(F)), "usd_p50_p90": q(D.drop(F.index).usd, (50, 90))}
    rows_int.append(r)
    D.assign(name=name).to_csv(G3 + f"/shocks_{snd[:6]}_{hk[:6]}.csv", index=False)
    bp = D.groupby("pool").agg(n=("tx", "size"), usd=("usd", "sum"), gain5=("gain5", "sum")).reset_index().assign(kind=name)
    by_pool.append(bp)
    print(name, json.dumps({k: v for k, v in r.items() if k != "name"}, default=str)[:600], flush=True)
det["internal_swaps"] = rows_int
pd.concat(by_pool).sort_values("usd", ascending=False).to_csv(OUT + "/internal_swaps_by_pool.csv", index=False)

# ---------- 2) direct calls ----------
T = json.load(open(G3 + "/pull_txs.json")); BL = {int(k): h(v) for k, v in json.load(open(G3 + "/pull_blocks.json")).items()}
s2n = {(a, "0x" + L.sel(s)): s for a, ss in FUNCS.items() for s in ss}
REL = json.load(open(G3 + "/release.json"))
rel_by_tx = defaultdict(list)
for l in REL: rel_by_tx[l["transaction_hash"]].append(("0x" + l["topic2"][26:], l["address"]))
tok2pool = {}
for pid, r in P[P.hooks == CLK_HOOK].iterrows(): tok2pool[r.token] = pid
sw_by_tx = {k: v for k, v in S[S.hook == CLK_HOOK].groupby("tx_hash")}
calls = []
for t in T:
    key = (t["to"], t["input"][:10])
    if key not in s2n: continue
    ts = BL[h(t["block_number"])]
    gas_eth = (h(t["gas_used"]) * h(t["effective_gas_price"]) + h(t.get("l1_fee") or 0)) / 1e18
    c = {"to": t["to"], "fn": s2n[key], "hash": t["hash"], "from": t["from"], "ts": ts, "blk": h(t["block_number"]), "ok": h(t["status"]) == 1,
         "gas_usd": float(gas_eth * eth_at(ts))}
    arg = t["input"][10:]
    if c["fn"] == "claim(address,address)":
        c["fee_owner"] = "0x" + arg[24:64]; c["caller_is_owner"] = c["fee_owner"] == t["from"]
    if c["fn"].startswith("collectFees"):
        bens = [b for b, a in rel_by_tx.get(t["hash"], [])]
        c["release_to_caller"] = t["from"] in bens; c["n_release"] = len(bens)
    if c["fn"] == "collectRewards(address)":
        tok = "0x" + arg[24:64]; pool = tok2pool.get(tok); c["pool"] = pool
        sw = sw_by_tx.get(t["hash"])
        c["swap_usd"] = float(sw.usd.sum()) if sw is not None else 0.0; c["n_swaps_in_tx"] = 0 if sw is None else len(sw)
        if pool is not None and pool in S_by_pool:
            g = S_by_pool[pool]; prev = g[g.block_number < c["blk"]]
            mev_end = int(P.at[pool, "init_ts"]) + 120
            last = int(prev.timestamp.max()) if len(prev) else None
            c["t_possible"] = max(mev_end, last) if last else mev_end
            c["delay_s"] = ts - c["t_possible"]
            if sw is not None and len(sw):
                g0 = sw.sort_values("log_index").iloc[0]; p0 = g0.px_before; p1 = sw.sort_values("log_index").px.values[-1]
                n_opp, gain, top, pe, nw = aftermath(pool, c["blk"], int(sw.log_index.max()), t["hash"], p0, p1 > p0)
                c.update({"dev": (p1 - p0) / p0, "n_opp5": n_opp, "gain5": gain, "top_arb": top})
    calls.append(c)
C = pd.DataFrame(calls)
C = C[(C.ts >= WIN0) & (C.ts < WIN1)]
C.to_csv(G3 + "/direct_calls.csv", index=False)

# ---------- 3) limit-order fills (LimitOrderFilled) ----------
LG = json.load(open(G3 + "/pull_logs.json"))
txmap = {t["hash"]: t for t in T}
fills = []
for l in LG:
    if l["address"] != LOB: continue
    d = l["data"][2:]; w = [d[i:i + 64] for i in range(0, len(d), 64)]
    ts = BL[h(l["block_number"])]
    fills.append({"tx": l["transaction_hash"], "ts": ts, "coinOut": "0x" + w[0][24:], "amountOut": int(w[2], 16), "ref": "0x" + w[3][24:], "ref_amt": int(w[4], 16),
                  "tx_to": txmap.get(l["transaction_hash"], {}).get("to"), "tx_from": txmap.get(l["transaction_hash"], {}).get("from")})
F = pd.DataFrame(fills); F = F[(F.ts >= WIN0) & (F.ts < WIN1)]
F["ref_usd"] = [(r.ref_amt / 1e18 * zora_at(r.ts)) if r.coinOut == ZORA else ((r.ref_amt / 1e6) if r.coinOut == USDC else ((r.ref_amt / 1e18 * eth_at([r.ts])[0]) if r.coinOut == WETH else np.nan)) for r in F.itertuples()]
# receipts of txs with referral payment: did the tx also swap, and is the referral the userOp sender (self-referral)?
rc = G3 + "/fill_receipts.json"; RC = json.load(open(rc)) if os.path.exists(rc) else {}
UOE = "0x" + L.k256(b"UserOperationEvent(bytes32,address,address,uint256,bool,uint256,uint256)")
T_SWAP = "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f"
for txh in F[F.ref_amt > 0].tx.unique():
    if txh in RC: continue
    r = L.rpc("eth_getTransactionReceipt", [txh])
    RC[txh] = {"uop_senders": ["0x" + g["topics"][2][26:] for g in r["logs"] if g["topics"] and g["topics"][0] == UOE],
               "n_swaps": sum(1 for g in r["logs"] if g["topics"] and g["topics"][0] == T_SWAP),
               "gas_eth": (h(r["gasUsed"]) * h(r["effectiveGasPrice"]) + h(r.get("l1Fee") or "0x0")) / 1e18, "from": r["from"]}
json.dump(RC, open(rc, "w"))
RF = F[F.ref_amt > 0].copy()
RF["tx_has_swap"] = RF.tx.map(lambda x: RC[x]["n_swaps"] > 0)
RF["self_ref"] = [(r.ref in RC[r.tx]["uop_senders"]) or (r.ref == RC[r.tx]["from"]) for r in RF.itertuples()]
pure = RF[~RF.tx_has_swap]
pure_gas = sum(RC[x]["gas_eth"] * eth_at([RF[RF.tx == x].ts.iloc[0]])[0] for x in pure.tx.unique())
det["limit_order_fills"] = {"fills_total": int(len(F)), "fills_with_referral": int(len(RF)), "ref_usd_sum": float(RF.ref_usd.sum()),
    "ref_recipients": {k: {"fills": int(len(g)), "usd": float(g.ref_usd.sum()), "self_ref_share": float(g.self_ref.mean()), "in_swap_tx_share": float(g.tx_has_swap.mean())} for k, g in RF.groupby("ref")},
    "pure_fill_txs": int(pure.tx.nunique()), "pure_fill_ref_usd": float(pure.ref_usd.sum()), "pure_fill_gas_usd": float(pure_gas),
    "pure_fill_callers": dict(Counter(RC[x]["from"] for x in pure.tx.unique())),
    "direct_fill_calls_tx_to_LOB": int((C.to == LOB).sum())}
print("fills", json.dumps(det["limit_order_fills"], default=str)[:800])

# ---------- 4) Airlock.migrate ----------
M = json.load(open(G3 + "/migrate_alltime.json"))
det["airlock_migrate"] = {"alltime_events": len(M), "last_block": max(h(m["block_number"]) for m in M) if M else None,
                          "in_window": int(sum(1 for m in M if 52486927 <= h(m["block_number"]) < 55824122)), "direct_calls_in_window": int((C.fn == "migrate(address)").sum())}

# ---------- 5) practice table ----------
rows = []
def callstats(D):
    cf = Counter(D["from"]); n = len(D)
    return {"calls": n, "calls_ok": int(D.ok.sum()), "distinct_callers": len(cf), "top1_caller": cf.most_common(1)[0][0] if n else "", "top1_share": (cf.most_common(1)[0][1] / n) if n else np.nan,
            "gas_usd_total": float(D.gas_usd.sum()), "gas_usd_median": float(D.gas_usd.median()) if n else np.nan}
for (to, fn), D in C.groupby(["to", "fn"]):
    r = {"function": f"{to}.{fn}", **callstats(D)}
    if fn == "collectRewards(address)":
        dl = D.delay_s.dropna()
        r.update({"delay_s_q25_50_75": q(dl), "calls_with_conversion_swap": int((D.n_swaps_in_tx > 0).sum()), "conversion_swap_usd_sum": float(D.swap_usd.sum()),
                  "payment_to_caller_usd": 0.0, "arb_after_5blk_usd": float(D.gain5.fillna(0).sum()), "abs_dev_p50": q(np.abs(D.dev.dropna()), (50,))[0] if "dev" in D else np.nan})
    elif fn == "claim(address,address)":
        r.update({"caller_is_fee_owner_share": float(D.caller_is_owner.mean()), "payment_to_caller_usd": "self only (pays feeOwner)"})
    elif fn.startswith("collectFees"):
        r.update({"caller_is_beneficiary_share": float(D.release_to_caller.mean()), "payment_to_caller_usd": "beneficiary share only"})
    rows.append(r)
det["direct_calls"] = rows
for r in rows: print(json.dumps(r, default=str)[:500])
json.dump(det, open(OUT + "/practice_details.json", "w"), indent=1, default=lambda o: o.item() if hasattr(o, "item") else str(o))
print("written", OUT + "/practice_details.json")
