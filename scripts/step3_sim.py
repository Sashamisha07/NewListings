"""step3: backtest of "LP on new pools" (Uniswap v4, Base). READ-ONLY (local parquet + HyperSync reads; no transactions).

Strategy per pool: at T_init+N buy USD-200-equivalent of the token with the pool's quote, then place a one-sided
token-only position strictly above the price, range [1.02*P_entry, K*P_entry] (rounded to tick spacing),
exit on (A) price >= upper bound, (B) fees over last 30 min < thr*stake (only once position >= 30 min old),
(C) 6 h hard limit. Gas: 4 txs per pool.

Stages (python3 scripts/step3_sim.py <stage>):
  gas      : sample real tx gas_used / l1_fee / effective gas price via HyperSync (cached)
  prep     : load pools/swaps/modliq/pf, cut each pool's events to [init, init+600+6h+60] (cached pickle)
  train    : full grid on train half -> data/step3/train_grid.csv, chosen params (per group, by mean %)
  test     : test half ONCE with chosen params -> per_pool_test.csv
  summary  : summary.csv
  sanity   : buy-math check vs historical buys, hand trace, gas stats
Approximations are listed in docs/step3_sim.md.
"""
import asyncio, bisect, glob, json, math, os, pickle, random, sys, time
from collections import defaultdict, deque
import numpy as np
import pandas as pd

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
OUT = os.path.join(ROOT, "data", "step3")
SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad"
D = os.path.join(SCR, "step1")
CACHE = os.path.join(SCR, "step3")
ETHUSD = os.path.join(ROOT, "data", "step1", "eth_usd_hourly.csv")
HS = "https://base.hypersync.xyz"
TOKEN = "proxy-injected"
PM = "0x498581ff718922c3f8e6a244956af099b2652b2b"
POSM = "0x7c5f5a4bbd8fd63184577525326123b519429bdc"
UR = "0x6ff5693b99212da76ad316178a184ab56d299b43"
T_SWAP = "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f"
T_MOD = "0xf208f4912782fd25c7f114ca3723a2d5dd6f3bcc3ac8db5af63baa85f711d5ec"
ZERO = "0x" + "0" * 40
WETH = "0x4200000000000000000000000000000000000006"
USDC = "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"
ZORA_HOOK = "0x0469a4bd3724dc86c9542f4694c976da13c450c0"
REHYPE = "0x9982538f41f2ae29ddb9d3d9307010052984fdbb"
DYN = 0x800000
Q96 = 2 ** 96
MIN_TICK, MAX_TICK = -887272, 887272
MIN_SQRT, MAX_SQRT = 4295128739, 1461446703485210103287273052203988822378723970342
HOLD_MAX = 6 * 3600
WIN = 1800
STAKE_USD = 200.0
GRID_N = (30, 120, 600)
GRID_K = (3, 11)
GRID_THR = (0.0025, 0.005, 0.01)
N_TX = 4
os.makedirs(CACHE, exist_ok=True); os.makedirs(OUT, exist_ok=True)


def cached(name, fn):
    f = os.path.join(CACHE, name + ".pkl")
    if os.path.exists(f):
        return pickle.load(open(f, "rb"))
    v = fn()
    pickle.dump(v, open(f + ".tmp", "wb")); os.replace(f + ".tmp", f)
    return v


# =============================================================== gas sample (HyperSync)
def gas_sample():
    """Pick ~300 candidate txs per kind from local data, fetch tx receipts fields from HyperSync, keep clean ones:
    buy/sell: tx.to == Universal Router, exactly one PoolManager Swap log in the tx, status 1.
    mint: tx.to == PositionManager, one ModifyLiquidity (delta>0, sender PositionManager), no Swap, not a pool-init tx.
    burn: tx.to == PositionManager, one ModifyLiquidity (delta<0, sender PositionManager), no Swap."""
    from hypersync import (HypersyncClient, ClientConfig, Query, TransactionSelection, FieldSelection, TransactionField as TF,
                           BlockField as BF, LogField as LF, JoinMode)
    rnd = random.Random(7)
    pools = pd.read_parquet(os.path.join(D, "pools.parquet"), columns=["pool_id", "currency0", "currency1", "quote", "tx_hash"])
    pools = pools[pools.quote.isin(["ETH", "WETH", "USDC"])]
    qside = {r.pool_id: (0 if r.currency0 in (ZERO, WETH, USDC) and not (r.quote == "USDC" and r.currency0 != USDC) else 1)
             for r in pools.itertuples()}
    sw = pd.concat([pd.read_parquet(f, columns=["pool_id", "tx_hash", "block_number", "sender", "amount0_f", "amount1_f"])
                    for f in sorted(glob.glob(os.path.join(D, "swaps", "*.parquet")))])
    sw = sw[(sw.sender == UR) & sw.pool_id.isin(qside)]
    nlog = sw.groupby("tx_hash").size()
    sw = sw[sw.tx_hash.map(nlog) == 1]
    qs = sw.pool_id.map(qside)
    quote_paid = np.where(qs == 0, sw.amount0_f < 0, sw.amount1_f < 0)
    cand = {"buy": sw[quote_paid], "sell": sw[~quote_paid]}
    ml = pd.concat([pd.read_parquet(f, columns=["pool_id", "tx_hash", "block_number", "sender", "tx_to", "liquidityDelta_f"])
                    for f in sorted(glob.glob(os.path.join(D, "modliq", "*.parquet")))])
    ml = ml[(ml.sender == POSM) & (ml.tx_to == POSM) & ~ml.tx_hash.isin(set(pools.tx_hash))]
    nml = ml.groupby("tx_hash").size()
    ml = ml[ml.tx_hash.map(nml) == 1]
    cand["mint"] = ml[ml.liquidityDelta_f > 0]
    cand["burn"] = ml[ml.liquidityDelta_f < 0]
    pick = {}
    for k, df in cand.items():
        df = df.drop_duplicates("tx_hash")
        idx = rnd.sample(range(len(df)), min(300, len(df)))
        pick[k] = df.iloc[sorted(idx)][["tx_hash", "block_number"]]
        print(k, "candidates", len(df), "picked", len(pick[k]), flush=True)
    allh = pd.concat([v.assign(kind=k) for k, v in pick.items()])
    kind_of = dict(zip(allh.tx_hash, allh.kind))

    async def run():
        cl = HypersyncClient(ClientConfig(url=HS, api_token=TOKEN))
        fs = FieldSelection(transaction=[TF.HASH, TF.TO, TF.FROM, TF.GAS_USED, TF.L1_FEE, TF.EFFECTIVE_GAS_PRICE, TF.MAX_PRIORITY_FEE_PER_GAS,
                                         TF.GAS_PRICE, TF.STATUS, TF.BLOCK_NUMBER, TF.L1_GAS_USED, TF.L1_GAS_PRICE],
                            block=[BF.NUMBER, BF.TIMESTAMP, BF.BASE_FEE_PER_GAS], log=[LF.TRANSACTION_HASH, LF.ADDRESS, LF.TOPIC0])
        txs, logs, blks = {}, [], {}
        hashes = sorted(kind_of)
        # group hashes by block windows so each query scans a small range
        bl = allh.set_index("tx_hash").block_number.to_dict()
        hashes.sort(key=lambda h: bl[h])
        last = 0.0
        for i in range(0, len(hashes), 150):
            part = hashes[i:i + 150]
            cur, to = min(bl[h] for h in part), max(bl[h] for h in part) + 1
            while cur < to:
                q = Query(from_block=cur, to_block=to, transactions=[TransactionSelection(hash=part)], field_selection=fs,
                          join_mode=JoinMode.JOIN_ALL)
                for attempt in range(30):
                    w = last + 5.0 - time.time()
                    if w > 0: await asyncio.sleep(w)
                    last = time.time()
                    try:
                        r = await cl.get(q); break
                    except Exception as e:
                        print("retry", attempt, str(e)[:150], flush=True); await asyncio.sleep(10 + 5 * attempt)
                for t in r.data.transactions or []:
                    if t.hash in kind_of: txs[t.hash] = t
                for l in r.data.logs or []:
                    if l.transaction_hash in kind_of: logs.append((l.transaction_hash, (l.address or "").lower(), l.topics[0] if l.topics else None))
                for b in r.data.blocks or []: blks[b.number] = b
                print("page", cur, "->", r.next_block, "txs", len(txs), flush=True)
                if r.next_block <= cur: break
                cur = r.next_block
        return txs, logs, blks
    txs, logs, blks = asyncio.run(run())
    H = lambda x: int(x, 16) if isinstance(x, str) else (int(x) if x is not None else None)
    nsw, nmod = defaultdict(int), defaultdict(int)
    for h, a, t0 in logs:
        if a == PM and t0 == T_SWAP: nsw[h] += 1
        if a == PM and t0 == T_MOD: nmod[h] += 1
    rows = []
    for h, t in txs.items():
        k = kind_of[h]; b = blks.get(H(t.block_number))
        rows.append(dict(kind=k, tx_hash=h, block=H(t.block_number), ts=H(b.timestamp) if b else None, to=(t.to or "").lower(),
                         status=H(t.status), gas_used=H(t.gas_used), l1_fee=H(t.l1_fee), effective_gas_price=H(t.effective_gas_price),
                         max_priority=H(t.max_priority_fee_per_gas), base_fee=H(b.base_fee_per_gas) if b else None,
                         l1_gas_used=H(t.l1_gas_used), l1_gas_price=H(t.l1_gas_price), n_swap_logs=nsw[h], n_mod_logs=nmod[h]))
    g = pd.DataFrame(rows)
    g["priority"] = g.effective_gas_price - g.base_fee
    ok = (g.status == 1)
    ok &= np.where(g.kind.isin(["buy", "sell"]), (g.to == UR) & (g.n_swap_logs == 1),
                   (g.to == POSM) & (g.n_mod_logs == 1) & (g.n_swap_logs == 0))
    g["clean"] = ok
    g.to_csv(os.path.join(OUT, "gas_sample.csv"), index=False)
    return g


def gas_params():
    g = pd.read_csv(os.path.join(OUT, "gas_sample.csv"))
    c = g[g.clean]
    par = {}
    for k in ("buy", "mint", "burn", "sell"):
        x = c[c.kind == k]
        par[k] = dict(n=len(x), gas_used_median=float(x.gas_used.median()), l1_fee_median_wei=float(x.l1_fee.median()))
    par["priority_median_wei"] = float(c.priority.median())
    return par


# =============================================================== exact v4 math
_TM = [0xfffcb933bd6fad37aa2d162d1a594001, 0xfff97272373d413259a46990580e213a, 0xfff2e50f5f656932ef12357cf3c7fdcc,
       0xffe5caca7e10e4e61c3624eaa0941cd0, 0xffcb9843d60f6159c9db58835c926644, 0xff973b41fa98c081472e6896dfb254c0,
       0xff2ea16466c96a3843ec78b326b52861, 0xfe5dee046a99a2a811c461f1969c3053, 0xfcbe86c7900a88aedcffc83b479aa3a4,
       0xf987a7253ac413176f2b074cf7815e54, 0xf3392b0822b70005940c7a398e4b70f3, 0xe7159475a2c29b7443b29c7fa6e889d9,
       0xd097f3bdfd2022b8845ad8f792aa5825, 0xa9f746462d870fdf8a65dc1f90e061e5, 0x70d869a156d2a1b890bb3df62baf32f7,
       0x31be135f97d08fd981231505542fcfa6, 0x9aa508b5b7a84e1c677de54f3e99bc9, 0x5d6af8dedb81196699c329225ee604,
       0x2216e584f5fa1ea926041bedfe98, 0x48a170391f7dc42444e8fa2]
_SQ = {}


def sqrt_at_tick(tick):
    v = _SQ.get(tick)
    if v is not None: return v
    a = abs(tick)
    ratio = _TM[0] if a & 1 else 1 << 128
    for i in range(1, 20):
        if a & (1 << i): ratio = (ratio * _TM[i]) >> 128
    if tick > 0: ratio = ((1 << 256) - 1) // ratio
    v = (ratio >> 32) + (0 if ratio % (1 << 32) == 0 else 1)
    _SQ[tick] = v
    return v


def tick_at_sqrt(s):
    t = int(math.floor(math.log((s / Q96) ** 2) / math.log(1.0001)))
    while sqrt_at_tick(t) > s: t -= 1
    while sqrt_at_tick(t + 1) <= s: t += 1
    return t


def cdiv(a, b): return -((-a) // b)


def amt0_delta(sa, sb, L, up):
    if sa > sb: sa, sb = sb, sa
    num1, num2 = L << 96, sb - sa
    return cdiv(cdiv(num1 * num2, sb), sa) if up else (num1 * num2 // sb) // sa


def amt1_delta(sa, sb, L, up):
    if sa > sb: sa, sb = sb, sa
    return cdiv(L * (sb - sa), Q96) if up else L * (sb - sa) // Q96


def next_sqrt_from_input(s, L, amt, z41):
    if z41:  # token0 in, price down: L*s / (L + amt*s)  rounding up
        if amt == 0: return s
        num1 = L << 96
        return cdiv(num1 * s, num1 + amt * s)
    return s + (amt << 96) // L  # token1 in, price up, rounding down


def swap_step(s, target, L, rem, fee):
    """exact-in step (SwapMath.computeSwapStep, amountRemaining>0 = exact input). returns (s_next, amountIn, amountOut, feeAmount)"""
    z41 = s >= target
    less = rem * (10 ** 6 - fee) // 10 ** 6
    amt_in = amt0_delta(target, s, L, True) if z41 else amt1_delta(s, target, L, True)
    if less >= amt_in:
        nxt = target
        fee_amt = amt_in if fee == 10 ** 6 else cdiv(amt_in * fee, 10 ** 6 - fee)
    else:
        amt_in = less
        nxt = next_sqrt_from_input(s, L, less, z41)
        fee_amt = rem - amt_in
    amt_out = amt1_delta(nxt, s, L, False) if z41 else amt0_delta(s, nxt, L, False)
    return nxt, amt_in, amt_out, fee_amt


def amounts(L, sa, sb, s):
    if L == 0: return 0, 0
    if s <= sa: return amt0_delta(sa, sb, L, False), 0
    if s >= sb: return 0, amt1_delta(sa, sb, L, False)
    return amt0_delta(s, sb, L, False), amt1_delta(sa, s, L, False)


class TickMap:
    """per-tick liquidityNet from ModifyLiquidity, sorted initialized ticks, active L derived from current tick."""
    def __init__(self):
        self.net = {}; self.ticks = []

    def modify(self, tl, tu, d):
        for t, v in ((tl, d), (tu, -d)):
            n = self.net.get(t, 0) + v
            if n == 0 and t in self.net:
                del self.net[t]; self.ticks.pop(bisect.bisect_left(self.ticks, t))
            elif n != 0:
                if t not in self.net: bisect.insort(self.ticks, t)
                self.net[t] = n

    def active_L(self, tick):
        i = bisect.bisect_right(self.ticks, tick)
        return sum(self.net[t] for t in self.ticks[:i])

    def swap_exact_in(self, s, tick, L, amt, z41, fee, ours=None, pdir=0, max_steps=200000):
        """exact-in swap through the map (v4 Pool.swap loop, exact-input). ours=(tl,tu,Lo) -> also returns our LP-fee
        share (input-token raw, float) on steps where our position is in range (Lo is part of L in the map).
        Returns (s_end, amount_in_used, amount_out, fee_paid, filled(bool), L_end, tick_end, our_fee)."""
        rem = amt; out = 0; feep = 0; of = 0.0
        for _ in range(max_steps):
            if rem <= 0: return s, amt, out, feep, True, L, tick, of
            if z41:
                i = bisect.bisect_right(self.ticks, tick) - 1
                nt = self.ticks[i] if i >= 0 else None
                target = sqrt_at_tick(nt) if nt is not None else MIN_SQRT
                if nt is not None and target >= s:  # price exactly on initialized tick nt (tick==nt): cross it first
                    L -= self.net[nt]; tick = nt - 1
                    continue
            else:
                i = bisect.bisect_right(self.ticks, tick)
                nt = self.ticks[i] if i < len(self.ticks) else None
                target = sqrt_at_tick(nt) if nt is not None else MAX_SQRT
            if L == 0:
                if nt is None: return s, amt - rem, out, feep, False, L, tick, of
                s = target
            else:
                s2, ain, aout, f = swap_step(s, target, L, rem, fee)
                if ours is not None and ours[0] <= tick < ours[1] and f > 0:
                    lpf = f - ((ain + f) * pdir // 10 ** 6 if pdir else 0)
                    of += max(lpf, 0) * ours[2] / L
                rem -= ain + f; out += aout; feep += f; s = s2
                if s != target:
                    return s, amt, out, feep, True, L, tick_at_sqrt(s), of
                if nt is None: return s, amt - rem, out, feep, rem <= 0, L, tick, of
            # crossed tick nt
            if z41:
                L -= self.net[nt]; tick = nt - 1
            else:
                L += self.net[nt]; tick = nt
        raise RuntimeError("too many steps")


# =============================================================== data prep
CUT = 600 + HOLD_MAX + 120  # seconds after init needed per pool


def prep():
    P = pd.read_parquet(os.path.join(D, "pools.parquet"))
    init = P.set_index("pool_id").timestamp
    sw_parts, ml_parts, bf_parts = [], [], []
    for f in sorted(glob.glob(os.path.join(D, "swaps", "*.parquet"))):
        d = pd.read_parquet(f, columns=["pool_id", "block_number", "log_index", "timestamp", "sender", "amount0", "amount1",
                                        "sqrtPriceX96", "liquidity", "tick", "fee", "tx_from", "base_fee_per_gas"])
        bf_parts.append(d[["timestamp", "base_fee_per_gas"]])
        it = d.pool_id.map(init)
        sw_parts.append(d[(d.timestamp - it) <= CUT])
        print("swaps", f[-30:], len(d), flush=True)
    for f in sorted(glob.glob(os.path.join(D, "modliq", "*.parquet"))):
        d = pd.read_parquet(f, columns=["pool_id", "block_number", "log_index", "timestamp", "sender", "tickLower", "tickUpper", "liquidityDelta"])
        it = d.pool_id.map(init)
        ml_parts.append(d[(d.timestamp - it) <= CUT])
    pf = pd.concat([pd.read_parquet(f) for f in glob.glob(os.path.join(D, "pf", "*.parquet"))])
    sw = pd.concat(sw_parts, ignore_index=True).sort_values(["pool_id", "block_number", "log_index"])
    ml = pd.concat(ml_parts, ignore_index=True).sort_values(["pool_id", "block_number", "log_index"])
    bf = pd.concat(bf_parts).groupby("timestamp").base_fee_per_gas.median().sort_index()
    print("cut swaps", len(sw), "modliq", len(ml), "pf", len(pf), flush=True)
    sw_by = {k: list(zip(g.block_number, g.log_index, g.timestamp, g.sender, g.amount0, g.amount1, g.sqrtPriceX96, g.liquidity,
                         g.tick, g.fee, g.tx_from)) for k, g in sw.groupby("pool_id", sort=False)}
    ml_by = {k: list(zip(g.block_number, g.log_index, g.timestamp, g.sender, g.tickLower, g.tickUpper, g.liquidityDelta))
             for k, g in ml.groupby("pool_id", sort=False)}
    pf_by = {k: sorted(zip(g.block_number, g.log_index, g.timestamp, g.protocolFee)) for k, g in pf.groupby("pool_id")}
    for half in ("train", "test"):
        ids = P[P.half == half].pool_id.tolist()
        pickle.dump({i: (sw_by.get(i, []), ml_by.get(i, []), pf_by.get(i, [])) for i in ids},
                    open(os.path.join(CACHE, "ev_%s.pkl" % half), "wb"))
    pickle.dump((bf.index.values.astype(np.int64), bf.values.astype(np.float64)), open(os.path.join(CACHE, "basefee.pkl"), "wb"))


# =============================================================== per-pool simulation
class Ctx:
    def __init__(self, r):
        self.pid = r["pool_id"]; self.group = r["group"]; self.quote = r["quote"]
        self.c0, self.c1 = r["currency0"], r["currency1"]
        self.d0, self.d1 = int(r["decimals0"]), int(r["decimals1"])
        self.fee_key = int(r["fee"]); self.sp = int(r["tick_spacing"]); self.hooks = r["hooks"]
        self.init_ts = int(r["timestamp"]); self.s0 = int(r["sqrtPriceX96"]); self.tick0 = int(r["tick"])
        if self.quote == "ETH": self.qside = 0 if self.c0 == ZERO else 1
        elif self.quote == "WETH": self.qside = 0 if self.c0 == WETH else 1
        else: self.qside = 0 if self.c0 == USDC else 1
        self.qdec = self.d0 if self.qside == 0 else self.d1
        self.tdec = self.d1 if self.qside == 0 else self.d0
        self.qunit = "USDC" if self.quote == "USDC" else "ETH"

    def P(self, s):  # human quote per token
        p = (s / Q96) ** 2 * 10 ** (self.d0 - self.d1)
        return p if self.qside == 1 else (1 / p if p > 0 else float("inf"))

    def tok_to_quote_raw(self, tok_raw, s):  # value of raw token amount in raw quote at sqrt price s (float)
        r = (s / Q96) ** 2
        return tok_raw * r if self.qside == 1 else tok_raw / r

    def buy_z41(self): return self.qside == 0  # paying token0 (quote) -> zeroForOne


def pdir_at(pf, blk, li, z41):
    v = 0
    for b, l, t, f in pf:
        if (b, l) < (blk, li): v = f
        else: break
    return (v & 0xFFF) if z41 else (v >> 12)


def pdir_at_ts(pf, ts, z41):
    v = 0
    for b, l, t, f in pf:
        if t <= ts: v = f
        else: break
    return (v & 0xFFF) if z41 else (v >> 12)


def combine(pf, lp):
    return lp if pf == 0 else pf + lp - pf * lp // 10 ** 6


def trade_fee(ctx, swaps, pf, ts, z41):
    """(swapFee pips, lpFee pips, source) applied to OUR trade in direction z41 at time ts."""
    if ctx.fee_key != DYN:
        lp = ctx.fee_key; p = pdir_at_ts(pf, ts, z41)
        return combine(p, lp), lp, "static"
    cand = [e for e in swaps if not (ctx.group == "zora_0469" and e[3] == ZORA_HOOK)]
    same = [e for e in cand if (int(e[4]) < 0) == z41]
    for pool_, lab in ((same, "same_dir"), (cand, "any_dir")):
        after = [e for e in pool_ if e[2] >= ts]
        e = after[0] if after else (pool_[-1] if pool_ else None)
        if e is not None:
            swf = int(e[9]); p = pdir_at(pf, e[0], e[1], (int(e[4]) < 0))
            lp = (swf - p) * 10 ** 6 // (10 ** 6 - p) if p else swf
            return swf, lp, "observed_%s_%s" % (lab, "next" if after else "prev")
    if ctx.group == "zora_0469": return 10000, 10000, "default_zora_1pct"
    if ctx.group == "doppler_bdf9": return 7000, 7000, "default_doppler_0.7pct"
    if ctx.group == "clanker_v41": return 10000, 10000, "default_clanker_1pct_assumed"
    return None, None, "unknown"


def hook_cut(ctx, lp, ts, side):
    """extra hook fee (fraction) on OUR exact-in trades.
    side='buy_in'  : cut of the quote input of a buy   (Clanker: specified input reduced by amountIn*p/(1+p))
    side='buy_out' : cut of the token output of a buy  (Doppler Rehype: fee on unspecified = output)
    side='sell_out': cut of the quote output of a sell (Clanker: amountOut*p; Doppler Rehype: output*fee)"""
    if ctx.group == "clanker_v41":
        p = 0.2 * lp / 1e6
        return p / (1 + p) if side == "buy_in" else p if side == "sell_out" else 0.0
    if ctx.group == "doppler_bdf9" and ctx.fee_key == DYN and side in ("buy_out", "sell_out"):
        tau = ts - ctx.init_ts
        return 0.8 - (0.8 - 0.0105) * tau / 14 if tau < 14 else 0.0105
    return 0.0


def range_ticks(ctx, s_post, K):
    sp = ctx.sp
    tf = 2 * math.log(s_post / Q96) / math.log(1.0001)
    d_lo, d_hi = math.log(1.02) / math.log(1.0001), math.log(K) / math.log(1.0001)
    mx, mn = (MAX_TICK // sp) * sp, -((-MIN_TICK) // sp) * sp
    flags = []
    if ctx.qside == 1:
        tl = math.ceil((tf + d_lo) / sp) * sp
        tu = round((tf + d_hi) / sp) * sp
        if tu <= tl: tu = tl + sp; flags.append("upper_widened_to_1_spacing")
        if tu > mx: tu = mx; flags.append("upper_clipped_maxtick")
        if tl >= tu: return None, None, "range_beyond_tick_limits"
    else:
        tu = math.floor((tf - d_lo) / sp) * sp
        tl = round((tf - d_hi) / sp) * sp
        if tl >= tu: tl = tu - sp; flags.append("upper_widened_to_1_spacing")
        if tl < mn: tl = mn; flags.append("upper_clipped_maxtick")
        if tl >= tu: return None, None, "range_beyond_tick_limits"
    return tl, tu, ";".join(flags)


def path_fee(s0, s1, z41, swf, pdir, Lo, sa, sb, tm):
    """our fee (raw input-token units) from one historical swap moving s0->s1. Counterfactual: historical path, our share
    Lo/(L_seg+Lo) of LP fee of the pool input on each segment inside [sa,sb]."""
    lo, hi = (s1, s0) if s1 < s0 else (s0, s1)
    x0, y0 = max(lo, sa), min(hi, sb)
    if x0 >= y0 or swf <= pdir or swf >= 10 ** 6: return 0.0, 0.0
    t_lo = tick_at_sqrt(x0)
    i0 = bisect.bisect_right(tm.ticks, t_lo)
    pts = [x0]; inner = []
    j = i0
    while j < len(tm.ticks):
        st = sqrt_at_tick(tm.ticks[j])
        if st >= y0: break
        pts.append(st); inner.append(tm.ticks[j]); j += 1
    pts.append(y0)
    L = tm.active_L(t_lo)
    fee = 0.0; pool_in = 0.0
    rate = (swf - pdir) / (10 ** 6 - swf)
    for k in range(len(pts) - 1):
        if k > 0: L += tm.net[inner[k - 1]]
        x, y = pts[k], pts[k + 1]
        if L <= 0: continue
        amt = (L * Q96 * (y - x) / (x * y)) if z41 else (L * (y - x) / Q96)
        pool_in += amt
        fee += amt * rate * Lo / (L + Lo)
    return fee, pool_in


def sim_pool(r, ev, grid, gas, bfee, ethusd, trace=False, mode="hist"):
    """grid: list of (N, K, thr_tuple). returns list of rows (one per N,K,thr) and diagnostics."""
    ctx = Ctx(r)
    swaps, mods, pf = ev
    events = sorted([(e[0], e[1], 1, e) for e in swaps] + [(e[0], e[1], 0, e) for e in mods], key=lambda x: (x[0], x[1]))
    tsv = [e[3][2] for e in events]
    out = []
    # sellability: sells (swapper pays token) from >= 5 distinct tx_from within first hour
    sellers = set()
    for e in swaps:
        if e[2] - ctx.init_ts <= 3600:
            tok_amt = int(e[5]) if ctx.qside == 0 else int(e[4])
            if tok_amt < 0: sellers.add(e[10])
    sellable = len(sellers) >= 5
    rehype_evidence = any(e[3] == REHYPE for e in swaps) or any(e[3] == REHYPE for e in mods)
    base = dict(pool_id=ctx.pid, group=ctx.group, quote=ctx.quote, quote_unit=ctx.qunit, sellable=sellable,
                n_sellers_1h=len(sellers), rehype_assumed=(ctx.group == "doppler_bdf9" and ctx.fee_key == DYN),
                rehype_evidence=rehype_evidence)
    tr = []

    def gas_wei(ts, kinds):
        i = int(np.searchsorted(bfee[0], ts)); cand = [j for j in (i - 1, i) if 0 <= j < len(bfee[0])]
        j = min(cand, key=lambda j: abs(bfee[0][j] - ts)); b = bfee[1][j]
        return sum(gas[k]["gas_used_median"] * (b + gas["priority_median_wei"]) + gas[k]["l1_fee_median_wei"] for k in kinds), b

    def eu(ts): return ethusd.get(ts // 3600 * 3600, np.nan)

    for N in sorted({g[0] for g in grid}):
        T = ctx.init_ts + N
        # ---- state at entry
        tm = TickMap(); s, tick = ctx.s0, ctx.tick0; Lsw = None; i = 0
        while i < len(events) and tsv[i] <= T:
            e = events[i][3]
            if events[i][2] == 0: tm.modify(int(e[4]), int(e[5]), int(e[6]))
            else: s, tick, Lsw = int(e[6]), int(e[8]), int(e[7])
            i += 1
        i_entry = i
        L = tm.active_L(tick)
        eth_e = eu(T)
        stake = int(200e6) if ctx.qunit == "USDC" else int(STAKE_USD / eth_e * 1e18)
        z_buy = ctx.buy_z41()
        swf_b, lp_b, fsrc_b = trade_fee(ctx, swaps, pf, T, z_buy)
        common = dict(base, N=N, entry_ts=T, stake_quote=stake / 10 ** ctx.qdec, eth_usd_entry=eth_e, 
                      buy_fee_pips=swf_b, buy_fee_source=fsrc_b)
        Vq = 2 * (L * Q96 / s if ctx.qside == 0 else L * s / Q96)
        big = stake > 0.1 * Vq
        P_before = ctx.P(s)
        if swf_b is None:
            for (N_, K, thrs) in grid:
                if N_ != N: continue
                for th in thrs: out.append(dict(common, K=K, threshold=th, status="excluded_fee_unknown"))
            continue
        hc_in = hook_cut(ctx, lp_b, T, "buy_in"); hc_out = hook_cut(ctx, lp_b, T, "buy_out")
        amt_in = stake - int(stake * hc_in)
        s_post, used, tok_out, fee_paid, filled, _, tick_post, _ = tm.swap_exact_in(s, tick, L, amt_in, z_buy, swf_b)
        tok_recv = tok_out - int(tok_out * hc_out)
        common.update(big_vs_liq=big, active_L_entry=L, quote_value_virtual_reserves=Vq / 10 ** ctx.qdec, P_before=P_before,
                      lp_fee_pips_buy=lp_b, hook_fee_buy_frac=hc_in + hc_out)
        if not filled or tok_recv <= 0:
            for (N_, K, thrs) in grid:
                if N_ != N: continue
                for th in thrs: out.append(dict(common, K=K, threshold=th, status="not_enterable_buy_unfilled"))
            continue
        P_entry = ctx.P(s_post)
        avg_px = (stake / 10 ** ctx.qdec) / (tok_recv / 10 ** ctx.tdec)
        common.update(P_entry=P_entry, avg_exec_price=avg_px, buy_impact_pct=100 * (P_entry / P_before - 1), tokens_bought=tok_recv / 10 ** ctx.tdec)
        gas_in, bf_in = gas_wei(T, ("buy", "mint"))
        for (N_, K, thrs) in grid:
            if N_ != N: continue
            tl, tu, rflag = range_ticks(ctx, s_post, K)
            if tl is None:
                for th in thrs: out.append(dict(common, K=K, threshold=th, status="not_enterable_" + rflag))
                continue
            sa, sb = sqrt_at_tick(tl), sqrt_at_tick(tu)
            if ctx.qside == 1:
                Lo = tok_recv * sa * sb // (Q96 * (sb - sa))
                while Lo > 0 and amt0_delta(sa, sb, Lo, True) > tok_recv: Lo -= 1
                dep = amt0_delta(sa, sb, Lo, True)
                lo_m, hi_m = (sa / s_post) ** 2, (sb / s_post) ** 2
            else:
                Lo = tok_recv * Q96 // (sb - sa)
                while Lo > 0 and amt1_delta(sa, sb, Lo, True) > tok_recv: Lo -= 1
                dep = amt1_delta(sa, sb, Lo, True)
                lo_m, hi_m = (s_post / sb) ** 2, (s_post / sa) ** 2
            dust = tok_recv - dep
            if Lo <= 0:
                for th in thrs: out.append(dict(common, K=K, threshold=th, status="not_enterable_zero_L"))
                continue
            # ---- replay after entry (fresh copy of map state at entry)
            tmr = TickMap(); tmr.net = dict(tm.net); tmr.ticks = list(tm.ticks)
            if mode == "hist":
                ss, stk = s, tick          # historical path continues from the pre-buy state
            else:
                ss, stk = s_post, tick_post  # re-simulation: pool state includes our buy and our position
                tmr.modify(tl, tu, Lo)
            fee_q = 0.0; fee_t = 0.0  # raw
            fts, fval = [], []  # fee events (time, quote value raw)
            cum = [0.0]
            open_thr = list(thrs); exits = {}
            age_mark = T + WIN; t_end = T + HOLD_MAX
            n_sw_in = 0; t_last = T; fee_rows = []
            above = (lambda x: x >= sb) if ctx.qside == 1 else (lambda x: x <= sa)

            def wsum(c):
                a = bisect.bisect_right(fts, c - WIN); b = bisect.bisect_right(fts, c)
                return cum[b] - cum[a]

            def do_exit(rule, t_x, ss_, stk_, tm_, thr_list):
                a0, a1 = amounts(Lo, sa, sb, ss_)
                tok_pos, q_pos = (a1, a0) if ctx.qside == 0 else (a0, a1)
                tok_sell = tok_pos + int(fee_t) + dust
                swf_s, lp_s, fsrc_s = trade_fee(ctx, swaps, pf, t_x, not z_buy)
                if swf_s is None: swf_s, lp_s, fsrc_s = swf_b, lp_b, fsrc_b + "(buy_fee_reused)"
                proceeds = 0; sold_ok = True
                if mode != "hist": tm_.modify(tl, tu, -Lo)
                if tok_sell > 0:
                    Lx = tm_.active_L(stk_)
                    _, used_, outq, _, filled_, _, _, _ = tm_.swap_exact_in(ss_, stk_, Lx, tok_sell, not z_buy, swf_s)
                    proceeds = outq - int(outq * hook_cut(ctx, lp_s, t_x, "sell_out"))
                    sold_ok = filled_
                if mode != "hist": tm_.modify(tl, tu, Lo)
                g_out, bf_out = gas_wei(t_x, ("burn", "sell"))
                gas_tot = gas_in + g_out  # wei
                eth_x = eu(t_x)
                gas_q = gas_tot if ctx.qunit == "ETH" else gas_tot / 1e18 * eth_e * 1e6
                final = q_pos + fee_q + proceeds
                res = final - stake - gas_q
                fee_tok_val = ctx.tok_to_quote_raw(fee_t, ss_)
                for th in thr_list:
                    exits[th] = dict(common, K=K, threshold=th, status="entered", tick_lower=tl, tick_upper=tu, range_lo_mult=lo_m,
                                     range_hi_mult=hi_m, range_flag=rflag, L_ours=Lo, exit_rule=rule, exit_ts=t_x, hold_s=t_x - T,
                                     P_exit=ctx.P(ss_), fees_quote=fee_q / 10 ** ctx.qdec, fees_token=fee_t / 10 ** ctx.tdec,
                                     fees_token_value_at_exit_mid=fee_tok_val / 10 ** ctx.qdec,
                                     fees_total_quote_approx=(fee_q + fee_tok_val) / 10 ** ctx.qdec,
                                     token_sold_via_range_quote=q_pos / 10 ** ctx.qdec, token_left_in_position=tok_pos / 10 ** ctx.tdec,
                                     final_sell_tokens=tok_sell / 10 ** ctx.tdec, final_sell_proceeds=proceeds / 10 ** ctx.qdec,
                                     sell_fee_pips=swf_s, sell_fee_source=fsrc_s, sell_filled=sold_ok,
                                     gas_quote=gas_q / 10 ** ctx.qdec, gas_wei=gas_tot, base_fee_entry=bf_in, base_fee_exit=bf_out,
                                     result_quote=res / 10 ** ctx.qdec, result_pct=100 * res / stake,
                                     result_usd=(res / 10 ** ctx.qdec) * (eth_e if ctx.qunit == "ETH" else 1.0),
                                     n_swaps_in_range=n_sw_in, eth_usd_exit=eth_x, mode=mode)
                    open_thr.remove(th)

            def check_between(a, b):
                """B checks at candidate times c in [a, b) (window sum only decreases between swaps)."""
                if not open_thr: return
                cs = set()
                if a <= age_mark < b: cs.add(age_mark)
                j = bisect.bisect_left(fts, a - WIN)
                while j < len(fts) and fts[j] + WIN < b:
                    c = fts[j] + WIN
                    if c >= a and c >= age_mark: cs.add(c)
                    j += 1
                for c in sorted(cs):
                    if not open_thr: return
                    w = wsum(c)
                    hit = [th for th in open_thr if w < th * stake]
                    if hit: do_exit("B", c, ss, stk, tmr, hit)

            j = i_entry
            while open_thr:
                if j < len(events) and tsv[j] <= t_end:
                    te = tsv[j]
                    check_between(max(t_last, age_mark), te)
                    if not open_thr: break
                    kind, e = events[j][2], events[j][3]
                    if kind == 0:
                        tmr.modify(int(e[4]), int(e[5]), int(e[6]))
                    else:
                        post = int(e[6]); a0 = int(e[4]); z41 = a0 < 0
                        swf = int(e[9]); pdv = pdir_at(pf, e[0], e[1], z41)
                        if mode == "hist":
                            f, pin = path_fee(ss, post, z41, swf, pdv, Lo, sa, sb, tmr)
                        else:
                            gross = -a0 if z41 else -int(e[5])
                            if gross > 0:
                                post, _, _, _, _, _, ptick, f = tmr.swap_exact_in(ss, stk, tmr.active_L(stk), gross, z41, swf, ours=(tl, tu, Lo), pdir=pdv)
                            else:
                                post, ptick, f = ss, stk, 0.0
                        if f > 0:
                            n_sw_in += 1
                            is_quote = (z41 and ctx.qside == 0) or ((not z41) and ctx.qside == 1)
                            if is_quote: fee_q += f; v = f
                            else: fee_t += f; v = ctx.tok_to_quote_raw(f, post)
                            fts.append(te); fval.append(v); cum.append(cum[-1] + v)
                            if trace: fee_rows.append((te, "q" if is_quote else "t", f, v, ctx.P(post)))
                        ss, stk = (post, int(e[8])) if mode == "hist" else (post, ptick)
                        if above(ss):
                            do_exit("A", te, ss, stk, tmr, list(open_thr)); break
                        if te >= age_mark:
                            w = wsum(te); hit = [th for th in open_thr if w < th * stake]
                            if hit: do_exit("B", te, ss, stk, tmr, hit)
                    t_last = te; j += 1
                else:
                    check_between(max(t_last, age_mark), t_end)
                    if open_thr: do_exit("C", t_end, ss, stk, tmr, list(open_thr))
            for th in thrs: out.append(exits[th])
            if trace: tr.append(dict(N=N, K=K, fee_rows=fee_rows, sa=sa, sb=sb, tl=tl, tu=tu, Lo=Lo, s_post=s_post, s_entry=s, L_entry=L))
    return (out, tr) if trace else out


# =============================================================== runners
_G = {}


def load_ethusd():
    e = pd.read_csv(ETHUSD)
    return dict(zip(e.hour.astype(np.int64), e.eth_usd.astype(float)))


def pools_table():
    P = pd.read_parquet(os.path.join(D, "pools.parquet"))
    P["excl"] = ""
    P.loc[P.decimals0.isna() | P.decimals1.isna(), "excl"] = "decimals_null"
    P.loc[(P.excl == "") & ~P.quote.isin(["ETH", "WETH", "USDC"]), "excl"] = "quote_ambiguous(" + P.quote + ")"
    return P


def grid_for(group, chosen=None):
    if chosen is not None:
        N, K, th = chosen[group]; return [(N, K, (th,))]
    Ns = (120, 600) if group == "clanker_v41" else GRID_N
    return [(N, K, GRID_THR) for N in Ns for K in GRID_K]


def _work(pid):
    r = _G["rows"][pid]
    try:
        return sim_pool(r, _G["ev"][pid], _G["grid"][r["group"]], _G["gas"], _G["bfee"], _G["ethusd"], mode=_G["mode"])
    except Exception as ex:
        import traceback
        return [dict(pool_id=pid, group=r["group"], status="error:" + repr(ex)[:200], tb=traceback.format_exc()[-800:])]


def run_half(half, mode, chosen=None, limit=None):
    from multiprocessing import Pool
    P = pools_table()
    H = P[P.half == half]
    ok = H[H.excl == ""]
    _G["rows"] = {r["pool_id"]: r for r in ok.to_dict("records")}
    _G["ev"] = pickle.load(open(os.path.join(CACHE, "ev_%s.pkl" % half), "rb"))
    _G["grid"] = {g: grid_for(g, chosen) for g in P.group.unique()}
    _G["gas"] = gas_params(); _G["bfee"] = pickle.load(open(os.path.join(CACHE, "basefee.pkl"), "rb")); _G["ethusd"] = load_ethusd()
    _G["mode"] = mode
    ids = list(_G["rows"])
    if limit: ids = ids[:limit]
    rows = []; t0 = time.time()
    with Pool(4) as pool:
        for k, res in enumerate(pool.imap_unordered(_work, ids, chunksize=16)):
            rows += res
            if k % 2000 == 0: print(half, mode, k, len(ids), round(time.time() - t0), flush=True)
    df = pd.DataFrame(rows)
    df["half"] = half; df["mode"] = mode
    for c in ("L_ours", "active_L_entry", "gas_wei"):
        if c in df.columns: df[c] = df[c].map(lambda v: "" if v is None or (isinstance(v, float) and v != v) else str(v))
    ex = H[H.excl != ""][["pool_id", "group", "excl"]]
    return df, ex


def grid_table(df, ex):
    rows = []
    for (g, N, K, th), x in df.groupby(["group", "N", "K", "threshold"]):
        e = x[x.status == "entered"]
        rows.append(dict(group=g, N=int(N), K=int(K), threshold=th, n_pools_simulated=len(x), n_entered=len(e),
                         n_not_enterable=int(x.status.str.startswith("not_enterable").sum()),
                         n_excluded_fee_unknown=int((x.status == "excluded_fee_unknown").sum()),
                         n_error=int(x.status.str.startswith("error").sum()),
                         n_excluded_pre_sim=int((ex.group == g).sum()),
                         sum_pct=e.result_pct.sum(), mean_pct=e.result_pct.mean(), median_pct=e.result_pct.median(),
                         share_pos=(e.result_pct > 0).mean(), sum_usd=e.result_usd.sum(), n_big_vs_liq=int(e.big_vs_liq.sum()),
                         n_exit_A=int((e.exit_rule == "A").sum()), n_exit_B=int((e.exit_rule == "B").sum()), n_exit_C=int((e.exit_rule == "C").sum())))
    return pd.DataFrame(rows)


def stage_train(limit=None):
    chosen_all = {}
    for mode in ("hist", "resim"):
        df, ex = run_half("train", mode, limit=limit)
        errs = df[df.status.str.startswith("error")]
        if len(errs): print("ERRORS", len(errs)); print(errs.head(3).to_dict("records"))
        df.to_parquet(os.path.join(CACHE, "train_all_%s.parquet" % mode))
        ex.to_csv(os.path.join(OUT, "excluded_pools_train.csv"), index=False)
        print(mode, df.groupby(["group", "status"]).size().to_string())
        G = grid_table(df, ex)
        G.to_csv(os.path.join(OUT, "train_grid.csv" if mode == "hist" else "train_grid_resim.csv"), index=False)
        Gs = G.sort_values(["group", "N", "K", "threshold"])
        best = Gs.loc[Gs.groupby("group").mean_pct.idxmax()]   # ties: first in ascending (N,K,thr) order
        chosen = {r.group: (int(r.N), int(r.K), float(r.threshold)) for r in best.itertuples()}
        chosen_all[mode] = chosen
        print(G.to_string()); print("chosen", mode, chosen, flush=True)
        keep = [df[(df.group == g) & (df.N == c[0]) & (df.K == c[1]) & (df.threshold == c[2])] for g, c in chosen.items()]
        write_per_pool(pd.concat(keep), "train" if mode == "hist" else "train_resim")
    json.dump(chosen_all, open(os.path.join(OUT, "chosen_params.json"), "w"), indent=1)


PER_POOL_COLS = ["pool_id", "group", "half", "mode", "quote", "N", "K", "threshold", "status", "entry_ts", "stake_quote", "avg_exec_price", "P_before",
                 "P_entry", "tokens_bought", "buy_impact_pct", "big_vs_liq", "quote_value_virtual_reserves", "range_lo_mult", "range_hi_mult", "range_flag",
                 "exit_rule", "exit_ts", "hold_s", "P_exit", "fees_quote", "fees_token", "fees_token_value_at_exit_mid", "fees_total_quote_approx",
                 "token_sold_via_range_quote", "token_left_in_position", "final_sell_tokens", "final_sell_proceeds", "sell_filled", "gas_quote", "result_quote", "result_pct",
                 "result_usd", "sellable", "n_sellers_1h", "buy_fee_pips", "buy_fee_source", "sell_fee_pips", "sell_fee_source", "hook_fee_buy_frac",
                 "rehype_assumed", "rehype_evidence", "n_swaps_in_range", "eth_usd_entry"]


def write_per_pool(df, tag):
    cols = [c for c in PER_POOL_COLS if c in df.columns]
    df[cols].sort_values(["group", "result_pct"], ascending=[True, False]).to_csv(os.path.join(OUT, "per_pool_%s.csv" % tag), index=False)


def stage_test():
    ch = json.load(open(os.path.join(OUT, "chosen_params.json")))
    for mode in ("hist", "resim"):
        chosen = {k: tuple(v) for k, v in ch[mode].items()}
        f = os.path.join(CACHE, "test_all_%s.parquet" % mode)
        if os.path.exists(f): raise SystemExit("test already computed once; refusing to recompute")
        df, ex = run_half("test", mode, chosen=chosen)
        df.to_parquet(f)
        ex.to_csv(os.path.join(OUT, "excluded_pools_test.csv"), index=False)
        print(mode, df.groupby(["group", "status"]).size().to_string(), flush=True)
        write_per_pool(df, "test" if mode == "hist" else "test_resim")


def stage_summary():
    rows = []
    for mode, tags in (("hist", ("train", "test")), ("resim", ("train_resim", "test_resim"))):
        for tag in tags:
            f = os.path.join(OUT, "per_pool_%s.csv" % tag)
            if not os.path.exists(f): continue
            d = pd.read_csv(f, low_memory=False)
            half = tag.split("_")[0]
            ex = pd.read_csv(os.path.join(OUT, "excluded_pools_%s.csv" % half))
            for g, x in d.groupby("group"):
                e = x[x.status == "entered"]
                filt = {"all": e, "sellable_only": e[e.sellable == True], "excl_big_vs_liq": e[e.big_vs_liq == False],
                        "sellable_and_excl_big": e[(e.sellable == True) & (e.big_vs_liq == False)],
                        "excl_buy_impact_gt_100pct(extra)": e[e.buy_impact_pct <= 100]}
                for fn, y in filt.items():
                    top = y.sort_values("result_usd", ascending=False).head(5)
                    rest = y.drop(top.index)
                    rows.append(dict(mode=mode, half=half, group=g, N=int(x.N.iloc[0]), K=int(x.K.iloc[0]), threshold=x.threshold.iloc[0], filter=fn,
                                     n_pools_in_half=len(x) + int((ex.group == g).sum()), n_excluded_pre_sim=int((ex.group == g).sum()),
                                     n_not_enterable=int(x.status.str.startswith("not_enterable").sum()),
                                     n_other_status=int((~x.status.str.startswith("not_enterable") & (x.status != "entered")).sum()),
                                     n_entered_in_filter=len(y), sum_usd=y.result_usd.sum(), sum_pct_of_stakes=y.result_pct.sum(),
                                     mean_pct=y.result_pct.mean(), median_pct=y.result_pct.median(), share_profit=(y.result_pct > 0).mean(),
                                     n_exit_A=int((y.exit_rule == "A").sum()), n_exit_B=int((y.exit_rule == "B").sum()), n_exit_C=int((y.exit_rule == "C").sum()),
                                     top5_sum_usd=top.result_usd.sum(), top5_share_of_sum=(top.result_usd.sum() / y.result_usd.sum()) if y.result_usd.sum() else np.nan,
                                     sum_usd_without_top5=rest.result_usd.sum(), mean_pct_without_top5=rest.result_pct.mean(),
                                     NEGATIVE_WITHOUT_TOP5=bool(rest.result_usd.sum() < 0), top5_pool_ids=";".join(top.pool_id)))
    S_ = pd.DataFrame(rows)
    S_.to_csv(os.path.join(OUT, "summary.csv"), index=False)
    pd.set_option("display.width", 250)
    print(S_[S_["filter"].isin(["all", "sellable_only", "excl_big_vs_liq"])].drop(columns=["top5_pool_ids"]).to_string())


def stage_sanity():
    out = []
    def pr(*a):
        line = " ".join(str(x) for x in a); print(line, flush=True); out.append(line)
    P = pools_table(); ok = P[P.excl == ""].set_index("pool_id", drop=False)
    ev = pickle.load(open(os.path.join(CACHE, "ev_train.pkl"), "rb"))
    eu = load_ethusd()
    # ---- (0) map active liquidity vs Swap.liquidity over every swap of every train pool (cut window)
    n = bad = 0
    for pid, (sw, ml, pf) in ev.items():
        evs = sorted([(e[0], e[1], 1, e) for e in sw] + [(e[0], e[1], 0, e) for e in ml], key=lambda z: (z[0], z[1]))
        tm = TickMap()
        for b, l, k, e in evs:
            if k == 0: tm.modify(int(e[4]), int(e[5]), int(e[6]))
            else:
                n += 1; bad += tm.active_L(int(e[8])) != int(e[7])
    pr("(0) tick-map active L == Swap.liquidity: %d of %d train swaps (mismatch %d)" % (n - bad, n, bad))
    # ---- (1) buy math vs historical buys: re-execute historical buys exact-in from the reconstructed pre-swap state
    rnd = random.Random(11)
    def replay_check(pid, max_checks=None, want_size=None, near_ts=None):
        r = ok.loc[pid]; ctx = Ctx(r.to_dict()); sw, ml, pf = ev[pid]
        evs = sorted([(e[0], e[1], 1, e) for e in sw] + [(e[0], e[1], 0, e) for e in ml], key=lambda z: (z[0], z[1]))
        tm = TickMap(); s, tick = ctx.s0, ctx.tick0; res = []
        for b, l, k, e in evs:
            if k == 0: tm.modify(int(e[4]), int(e[5]), int(e[6])); continue
            a0, a1 = int(e[4]), int(e[5]); z41 = a0 < 0
            is_buy = (z41 == ctx.buy_z41())
            gin = -a0 if z41 else -a1; gout = a1 if z41 else a0
            if is_buy and gin > 0 and not (ctx.group == "zora_0469" and e[3] == ZORA_HOOK):
                s2, used, outp, feep, filled, _, t2, _ = tm.swap_exact_in(s, tick, tm.active_L(tick), gin, z41, int(e[9]))
                res.append(dict(pool=pid, group=ctx.group, ts=e[2], dt_init=e[2] - ctx.init_ts, quote_in=gin / 10 ** ctx.qdec,
                                usd_in=gin / 10 ** ctx.qdec * (eu.get(e[2] // 3600 * 3600) if ctx.qunit == "ETH" else 1),
                                out_sim=outp, out_actual=gout, s_sim=s2, s_actual=int(e[6]),
                                impact_sim_pct=100 * (ctx.P(s2) / ctx.P(s) - 1), impact_actual_pct=100 * (ctx.P(int(e[6])) / ctx.P(s) - 1)))
            s, tick = int(e[6]), int(e[8])
        return res
    allr = []
    for g in ("no_hook", "doppler_bdf9", "zora_0469", "clanker_v41"):
        ids = [p for p in ok[(ok.group == g) & (ok.half == "train")].pool_id if len(ev[p][0]) >= 20]
        for pid in rnd.sample(ids, min(60, len(ids))): allr += replay_check(pid)
    R = pd.DataFrame(allr)
    R["out_rel_err"] = (R.out_sim - R.out_actual) / R.out_actual.where(R.out_actual != 0)
    R["exact_out"] = R.out_sim == R.out_actual
    R["exact_s"] = R.s_sim == R.s_actual
    pr("(1a) historical buys re-executed exact-in from reconstructed state (240 random train pools with >=20 swaps):")
    pr(R.groupby("group").agg(n=("exact_out", "size"), share_out_exact=("exact_out", "mean"), share_sqrtP_exact=("exact_s", "mean"),
                              med_abs_rel_err=("out_rel_err", lambda x: x.abs().median()), p99_abs_rel_err=("out_rel_err", lambda x: x.abs().quantile(.99))).to_string())
    pr("    note: clanker buys: Swap amounts are pool-level (after the hook's 20% protocol fee taken from input), so pool math is checked;"
       " exact-out swaps re-executed as exact-in can differ by rounding.")
    # two concrete pools: historical buy of size closest to $200 near T_init+120s
    for g in ("no_hook", "doppler_bdf9", "zora_0469", "clanker_v41"):
        sub = R[(R.group == g) & R.dt_init.between(30, 3600)].copy(); sub["score"] = (np.log(sub.usd_in.clip(lower=1e-9) / 200)).abs() + (sub.dt_init - 120).abs() / 3600
        x = sub.sort_values("score").iloc[0]
        pr("(1b) %s pool %s buy at T_init+%ds: quote_in=%.6g (USD %.1f) | sim out=%d actual out=%d | impact sim %.6f%% actual %.6f%% | sqrtP exact %s"
           % (g, x.pool, x.dt_init, x.quote_in, x.usd_in, x.out_sim, x.out_actual, x.impact_sim_pct, x.impact_actual_pct, x.exact_s))
    # ---- (3) gas sample
    gs = pd.read_csv(os.path.join(OUT, "gas_sample.csv"))
    pr("(3) gas sample (clean txs):")
    pr(gs[gs.clean].groupby("kind").agg(n=("gas_used", "size"), gas_p10=("gas_used", lambda x: x.quantile(.1)), gas_median=("gas_used", "median"),
                                       gas_p90=("gas_used", lambda x: x.quantile(.9)), l1_fee_median_wei=("l1_fee", "median"),
                                       l1_fee_p90_wei=("l1_fee", lambda x: x.quantile(.9)), priority_median_wei=("priority", "median"),
                                       base_fee_median_wei=("base_fee", "median")).to_string())
    pr("    dropped (not clean):", gs[~gs.clean].groupby("kind").size().to_dict())
    pr("    params used:", json.dumps(gas_params()))
    # ---- (2) hand trace one pool (chosen params, hist mode) with nonzero fees
    ch = json.load(open(os.path.join(OUT, "chosen_params.json")))["hist"]
    pp = pd.read_csv(os.path.join(OUT, "per_pool_train.csv"), low_memory=False)
    cand = pp[(pp.status == "entered") & (pp.fees_quote > 0) & (pp.n_swaps_in_range.between(2, 12)) & (pp.sell_filled == True)
              & (pp.buy_impact_pct < 20)]
    pick = cand.sort_values("n_swaps_in_range").iloc[len(cand) // 2] if len(cand) else pp[pp.status == "entered"].iloc[0]
    pid = pick.pool_id; r = ok.loc[pid].to_dict(); N, K, th = ch[r["group"]]
    gas = gas_params(); bf = pickle.load(open(os.path.join(CACHE, "basefee.pkl"), "rb"))
    rows, tr = sim_pool(r, ev[pid], [(N, K, (th,))], gas, bf, eu, trace=True)
    x = rows[0]; t = tr[0]; ctx = Ctx(r)
    pr("(2) HAND TRACE pool", pid, "group", r["group"], "quote", r["quote"], "init_ts", r["timestamp"], "params N,K,thr", (N, K, th))
    pr("   entry ts %d; pre-buy sqrtP %d (P=%.6g quote/token), active L %d, quote-value of virtual reserves %.6g, big_vs_liq %s"
       % (x["entry_ts"], t["s_entry"], ctx.P(t["s_entry"]), t["L_entry"], x["quote_value_virtual_reserves"], x["big_vs_liq"]))
    pr("   stake %.8g %s (eth_usd %.2f); buy fee %s pips (%s), hook cut %.4f; tokens bought %.6g; avg exec %.6g; P_entry(post-buy marginal) %.6g; impact %.3f%%"
       % (x["stake_quote"], ctx.qunit, x["eth_usd_entry"], x["buy_fee_pips"], x["buy_fee_source"], x["hook_fee_buy_frac"], x["tokens_bought"],
          x["avg_exec_price"], x["P_entry"], x["buy_impact_pct"]))
    pr("   range ticks [%d,%d] -> price multiples [%.4f, %.4f] of P_entry; L_ours %d" % (t["tl"], t["tu"], x["range_lo_mult"], x["range_hi_mult"], t["Lo"]))
    for (ts, kind, f, v, px) in t["fee_rows"]:
        pr("     fee event t=+%ds side=%s amount_raw=%.6g value_quote=%.6g P_after=%.6g" % (ts - x["entry_ts"], kind, f, v / 10 ** ctx.qdec, px))
    pr("   exit rule %s at +%ds; P_exit %.6g; quote from range %.6g; token left %.6g; fees quote %.6g + token %.6g; sold %.6g tokens -> %.6g quote (fee %s pips, filled %s)"
       % (x["exit_rule"], x["hold_s"], x["P_exit"], x["token_sold_via_range_quote"], x["token_left_in_position"], x["fees_quote"], x["fees_token"],
          x["final_sell_tokens"], x["final_sell_proceeds"], x["sell_fee_pips"], x["sell_filled"]))
    pr("   gas %.6g quote (4 txs); result %.6g quote = %.3f%% of stake = USD %.4f" % (x["gas_quote"], x["result_quote"], x["result_pct"], x["result_usd"]))
    open(os.path.join(OUT, "sanity.txt"), "w").write("\n".join(out) + "\n")


if __name__ == "__main__":
    st = sys.argv[1]
    if st == "gas": print(gas_sample().groupby(["kind", "clean"]).size()); print(gas_params())
    elif st == "prep": prep()
    elif st == "train": stage_train(int(sys.argv[2]) if len(sys.argv) > 2 else None)
    elif st == "test": stage_test()
    elif st == "sanity": stage_sanity()
    elif st == "summary": stage_summary()
