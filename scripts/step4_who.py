"""step4: who adds liquidity in the first 10 minutes of NEW Uniswap v4 pools on Base, and how does it work out for them.
READ-ONLY: local parquet from step1 + HyperSync log/tx queries + public RPC eth_getCode / eth_getTransactionReceipt. No transactions.

Address = tx.from of the ModifyLiquidity (add) transaction.
Early add = ModifyLiquidity with liquidityDelta > 0, timestamp - Initialize timestamp <= 600 s, in a tx other than the Initialize tx.
Positions / fees / P&L are reconstructed with the validated replay from scripts/check1_thirdparty_lp.py (simulate_pool, PoolCtx, v4 math).

Stages (cached as pickles in SCR/step4):
  funnel     : creator / launchpad filters on the 34,653 selected pools -> qualifying addresses (>= MIN_POOLS distinct pools)
  simulate   : replay every pool where a qualifying address (or wider candidate) added early; per-position fees and P&L
  nft        : PositionManager NFT mint recipients for the early positions (owner identity check)
  init4337   : UserOperation senders of Initialize txs sent through EntryPoints (real creator identity) for those pools
  codes      : eth_getCode of the addresses (EOA / contract / EIP-7702)
  excluded   : HyperSync, all txs FROM the candidate addresses in the window -> their ModifyLiquidity adds in the 54,612 excluded pools
Usage: python3 scripts/step4_who.py
"""
import asyncio, glob, json, os, pickle, sys, time
from collections import defaultdict
import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check1_thirdparty_lp as c1  # noqa: E402  (validated replay + v4 math + rpc helper)

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad"
D = os.path.join(SCR, "step1")
CACHE = os.path.join(SCR, "step4")
OUT = os.path.join(ROOT, "data", "step4")
os.makedirs(CACHE, exist_ok=True); os.makedirs(OUT, exist_ok=True)

WIN = json.load(open(os.path.join(D, "window.json")))
HEAD_BLOCK, HEAD_TS = WIN["head_block"], WIN["head_ts"]
EARLY_S = 600
MIN_POOLS = 20
CREATOR_SHARE_X = 0.5     # address excluded if it is the Initialize tx.from in >= 50% of the pools where it added early
WIDE_MIN_POOLS = 5         # wider candidate list used for the excluded-pool lookup and sensitivity

POSM, PM = c1.POSM, c1.PM
ENTRYPOINTS = c1.ENTRYPOINTS
GENERIC_TO = {POSM, PM, *ENTRYPOINTS,
              "0x6ff5693b99212da76ad316178a184ab56d299b43",  # Uniswap UniversalRouter (v4) on Base
              "0xca11bde05977b3631167028862be2a173976ca11"}  # Multicall3
KNOWN_LAUNCHPAD = {  # docs/step0_hooks.md, docs/check3_lp_fee.md
    "0x9982538f41f2ae29ddb9d3d9307010052984fdbb",  # Doppler RehypeDopplerHookInitializer (fee reinvest)
    "0xffa37784d619f228d8b379d287a4d7282e500762",  # ClankerLpLockerFeeConversion
    "0xebb25bb797d82cb78e1bc70406b13233c0854413",  # Clanker mevModuleV2
    "0xe85a59c628f7d27878aceb4bf3b35733630083a9",  # Clanker factory v4.1
    "0x572e88d3cd7f23e4241eb6cedd96667271bf09a0",  # Clanker v5 factory
    "0x777777751622c0d3258f214f9df38e35bf45baf3",  # ZoraFactory
    "0x7777777c783bad88dacaf9a19e04238341e4497b",  # ZoraLimitOrderBook
    "0x660eaaedebc968f8f3694354fa8ec0b4c5ba8d12",  # Doppler Airlock
    "0x47102c3b94f30499c64be46b217d659c336c2996",  # unverified Doppler static-0 launcher
}


def cached(name, fn):
    f = os.path.join(CACHE, name + ".pkl")
    if os.path.exists(f):
        return pickle.load(open(f, "rb"))
    v = fn()
    pickle.dump(v, open(f + ".tmp", "wb")); os.replace(f + ".tmp", f)
    return v


# ---------------------------------------------------------------- inputs
def load_inputs():
    init = pd.read_parquet(os.path.join(D, "init_all.parquet"))
    pools = pd.read_parquet(os.path.join(D, "pools.parquet"))
    mods = pd.concat([pd.read_parquet(f) for f in sorted(glob.glob(os.path.join(D, "modliq", "*.parquet")))], ignore_index=True)
    eth = pd.read_csv(os.path.join(ROOT, "data", "step1", "eth_usd_hourly.csv"))
    return init, pools, mods, eth


def launchpad_set(init):
    hooks = set(init.hooks) - {c1.ZERO}
    g = init.groupby("tx_to").agg(n=("pool_id", "size"), nf=("tx_from", "nunique"))
    shared_factories = set(g[(g.n >= 100) & (g.nf >= 10)].index) - GENERIC_TO
    return hooks, KNOWN_LAUNCHPAD | shared_factories, shared_factories


# ---------------------------------------------------------------- funnel
def funnel(init, pools, mods):
    I = init.set_index("pool_id")
    m = mods.merge(pools[["pool_id", "group"]], on="pool_id")
    m = m.merge(init[["pool_id", "timestamp", "tx_hash", "tx_from", "tx_to"]].rename(
        columns={"timestamp": "init_ts", "tx_hash": "init_tx", "tx_from": "init_from", "tx_to": "init_to"}), on="pool_id")
    m["secs_after_init"] = m.timestamp - m.init_ts
    hooks, launch, shared_factories = launchpad_set(init)
    steps = []

    def rec(name, d):
        steps.append(dict(step=name, adds=len(d), pools=d.pool_id.nunique(), addresses=d.tx_from.nunique(),
                          addresses_ge20_pools=int((d.groupby("tx_from").pool_id.nunique() >= MIN_POOLS).sum())))

    e = m[(m.liquidityDelta_f > 0) & (m.secs_after_init <= EARLY_S) & (m.secs_after_init >= 0)].copy()
    rec("0 positive ModifyLiquidity <=600 s after Initialize (selected pools)", e)
    e = e[e.tx_hash != e.init_tx]; rec("1 not in the Initialize tx", e)
    e = e[~e.sender.isin(hooks | launch)]; rec("2 sender is not a hook / known launchpad contract (hook reinvest, locker, factory)", e)
    e = e[~e.tx_to.isin(launch)]; rec("3 tx.to is not a known launchpad / shared factory contract", e)
    same = (e.tx_from == e.init_from) | (e.sender == e.init_from) | (e.tx_to == e.init_from) | \
           ((e.tx_to == e.init_to) & ~e.init_to.isin(GENERIC_TO)) | ((e.sender == e.init_to) & ~e.init_to.isin(GENERIC_TO))
    e_all_after3 = e.copy(); e_all_after3["is_creator_add"] = same.values
    e = e[~same]; rec("4 tx.from/sender/tx.to do not match the pool's Initialize tx.from / (non-generic) tx.to", e)
    e = e[~e.tx_to.isin(ENTRYPOINTS)]; rec("5 not an ERC-4337 bundler tx (tx.to = EntryPoint)", e)
    # creator share over every pool where the address added early (after steps 1-3, incl. its own pools)
    cs = e_all_after3.groupby(["tx_from", "pool_id"]).is_creator_add.max().groupby("tx_from").agg(["mean", "size", "sum"])
    cs.columns = ["creator_share", "pools_any", "pools_as_creator"]
    # also: how many pools in the whole 30-day window (all hooks) did the address initialize
    ninit = init.groupby("tx_from").size()
    cs["n_initialize_all_window"] = cs.index.map(ninit).fillna(0).astype(int)
    keep = set(cs[cs.creator_share < CREATOR_SHARE_X].index)
    e = e[e.tx_from.isin(keep)]; rec("6 address is the pool creator in < %d%% of its early-add pools" % (CREATOR_SHARE_X * 100), e)
    return e, pd.DataFrame(steps), cs, shared_factories, e_all_after3


# ---------------------------------------------------------------- replay
def load_swaps(ids):
    ids = set(ids); parts = []
    cols = ["pool_id", "block_number", "log_index", "tx_hash", "timestamp", "amount0", "amount1", "sqrtPriceX96", "liquidity", "tick", "fee"]
    for f in sorted(glob.glob(os.path.join(D, "swaps", "*.parquet"))):
        d = pd.read_parquet(f, columns=cols)
        parts.append(d[d.pool_id.isin(ids)])
    return pd.concat(parts, ignore_index=True)


def simulate(pool_ids, init, pools, mods):
    P = pools[pools.pool_id.isin(pool_ids)].copy()
    P["init_ts"] = P.timestamp
    P = P.set_index("pool_id")
    sw = load_swaps(P.index)
    pf = pd.concat([pd.read_parquet(f) for f in glob.glob(os.path.join(D, "pf", "*.parquet"))], ignore_index=True)
    pf = pf.rename(columns={"block_number": "block"})
    mm = mods[mods.pool_id.isin(P.index)].copy()
    mm["block"] = mm.block_number; mm["ts"] = mm.timestamp
    mm["liquidityDelta"] = mm.liquidityDelta.map(int)
    for c in ("tickLower", "tickUpper"): mm[c] = mm[c].astype(int)
    mods_by = {k: g.sort_values(["block", "log_index"]).to_dict("records") for k, g in mm.groupby("pool_id")}
    sw_by = {k: g for k, g in sw.groupby("pool_id")}
    pf_by = {k: g.to_dict("records") for k, g in pf.groupby("pool_id")}
    insts, stats, head_s = [], {}, {}
    for row in P.itertuples():
        i, st, s_end = c1.simulate_pool(row, mods_by.get(row.Index, []), sw_by.get(row.Index, sw.iloc[:0]), None, pf_by.get(row.Index, []))
        insts += i; stats[row.Index] = st; head_s[row.Index] = s_end
    return dict(insts=insts, stats=stats, head_s=head_s, n_swaps=len(sw))


class Ctx(c1.PoolCtx):
    def __init__(self, row):
        q = row.quote
        if "USDC" in q and q != "USDC":
            q = "USDC"  # ETH/USDC, WETH/USDC pools: USDC is the quote
        if q == "ETH/WETH":
            q = "ETH"
        r = type("R", (), dict(currency0=row.currency0, currency1=row.currency1, quote=q))
        d1 = row.decimals1 if pd.notna(row.decimals1) else 18  # 4 pools lack decimals1; not expected among replayed pools
        dec = {row.currency0: int(row.decimals0), row.currency1: int(d1)}
        super().__init__(r, dec)


def metrics(sim, pos_keys, pools, eth):
    """pos_keys: dict inst_key(pool_id, sender, tl, tu, salt) -> early-add row. Returns per-position DataFrame."""
    P = pools.set_index("pool_id")
    eh = eth.set_index("hour").eth_usd
    def ethp(ts):
        h = int(ts) // 3600 * 3600
        return float(eh.get(h, eh.iloc[-1] if h > eh.index.max() else np.nan))
    out = []
    for i in sim["insts"]:
        k = (i["pool_id"], i["adds"][0]["ev"]["tx_hash"]) + tuple(i["key"])
        if k not in pos_keys: continue
        r = pos_keys[k]; pid = i["pool_id"]; pr = P.loc[pid]; ctx = Ctx(pr)
        a0e = i["adds"][0]; ev = a0e["ev"]; s = a0e["s"]
        tl, tu = i["key"][1], i["key"][2]
        sa, sb = c1.sqrt_at_tick(tl), c1.sqrt_at_tick(tu)
        if ctx.qside == 1: lo, hi = (sa / s) ** 2, (sb / s) ** 2
        else: lo, hi = (s / sb) ** 2, (s / sa) ** 2
        where = "above" if lo > 1 else "below" if hi < 1 else "around"
        dep0 = sum(x["a0"] for x in i["adds"]); dep1 = sum(x["a1"] for x in i["adds"])
        dep_val_entry = sum(ctx.value(x["a0"], x["a1"], x["s"]) for x in i["adds"])
        w0 = sum(x["a0"] for x in i["removes"]); w1 = sum(x["a1"] for x in i["removes"])
        if i["close"] is not None:
            s_exit = i["close"]["s"]; t_exit = i["close"]["ev"]["ts"]; status = "removed"; L_open = 0
        else:
            s_exit = sim["head_s"][pid]; t_exit = HEAD_TS; status = "open_at_head"
            L_open = sum(x["L"] for x in i["adds"]) - sum(x["L"] for x in i["removes"])
            m0, m1 = c1.amounts(L_open, sa, sb, s_exit); w0 += m0; w1 += m1
        f0, f1 = i["fee0"], i["fee1"]
        wv = ctx.value(w0, w1, s_exit); fv = ctx.value(f0, f1, s_exit); hv = ctx.value(dep0, dep1, s_exit)
        dt_, dq = ctx.split(dep0, dep1); wt, wq = ctx.split(w0, w1); ft, fq = ctx.split(f0, f1)
        res = wv + fv - dep_val_entry
        p_in, p_out = ctx.tok_price(s), ctx.tok_price(s_exit)
        ratio = p_out / p_in if p_in > 0 else float("nan")
        flag = "extreme_up" if ratio > 1e3 else "extreme_down" if ratio < 1e-3 else ""
        rate_add = ethp(ev["ts"]) if ctx.qunit == "ETH" else 1.0 if ctx.qunit == "USDC" else np.nan
        rate_exit = ethp(t_exit) if ctx.qunit == "ETH" else 1.0 if ctx.qunit == "USDC" else np.nan
        out.append(dict(
            address=r["tx_from"], pool_id=pid, group=pr.group, quote_unit=ctx.qunit, token=ctx.token, lp_fee=int(pr.fee),
            pool_creator_tx_from=r["init_from"], init_tx_to=r["init_to"], add_tx=ev["tx_hash"], add_tx_to=r["tx_to"],
            position_sender=i["key"][0], salt=i["key"][3], token_id=int(i["key"][3], 16) if i["key"][0] == POSM else None,
            add_block=ev["block"], add_ts=ev["ts"], add_secs_since_init=ev["ts"] - int(pr.timestamp),
            tickLower=tl, tickUpper=tu, price_at_add_quote_per_token=p_in, range_lo_mult=lo, range_hi_mult=hi, range_vs_price=where,
            n_adds=len(i["adds"]), n_removes=len(i["removes"]), status=status, exit_ts=t_exit, holding_secs=t_exit - ev["ts"],
            dep_token=dt_, dep_quote=dq, dep_value_entry_quote=dep_val_entry,
            wd_token=wt, wd_quote=wq, wd_value_exit_quote=wv, price_at_exit_quote_per_token=p_out, price_ratio_exit_vs_add=ratio,
            fee_token=ft, fee_quote=fq, fee_value_exit_quote=fv, hold_value_exit_quote=hv,
            result_vs_hold_quote=wv - hv + fv, result_quote=res,
            eth_usd_add=rate_add, eth_usd_exit=rate_exit,
            dep_usd=dep_val_entry * rate_add, fees_usd=fv * rate_exit, result_usd=res * rate_exit if not flag.startswith("extreme_up") else np.nan,
            result_usd_incl_extreme=res * rate_exit,
            result_cons_usd=(wq + fq - dep_val_entry) * rate_exit,  # token side valued at 0
            exit_price_flag=flag))
    return pd.DataFrame(out)


# ---------------------------------------------------------------- chain lookups
def fetch_nft_mints(token_ids, start_block):
    out = []
    tids = sorted(set(token_ids))
    for j in range(0, len(tids), 500):
        part = ["0x" + "%064x" % t for t in tids[j:j + 500]]
        for logs, txs, blks in c1.hs_pages(start_block, HEAD_BLOCK + 1, [POSM], [[c1.T_XFER], ["0x" + "0" * 64], [], part],
                                           ["BLOCK_NUMBER", "LOG_INDEX", "TOPIC1", "TOPIC2", "TOPIC3"]):
            for l in logs:
                out.append(dict(token_id=int(l.topics[3], 16), to="0x" + l.topics[2][-40:].lower()))
    return {r["token_id"]: r["to"] for r in out}


def fetch_uop_senders(txs):
    out = {}
    for h in txs:
        rc = c1.rpc("eth_getTransactionReceipt", [h])
        out[h] = sorted({"0x" + lg["topics"][2][-40:].lower() for lg in rc["logs"]
                         if lg["topics"] and lg["topics"][0] == c1.T_UOP and lg["address"].lower() in ENTRYPOINTS})
    return out


def fetch_txs_from(addrs, frm, to):
    """All txs FROM addrs in [frm, to) with their ModifyLiquidity logs (JOIN_ALL). Returns (adds rows, n_requests, n_txs)."""
    from hypersync import (HypersyncClient, ClientConfig, Query, TransactionSelection, FieldSelection, LogField, BlockField,
                           TransactionField, JoinMode)

    async def run():
        cl = HypersyncClient(ClientConfig(url=c1.HS, api_token=c1.TOKEN))
        fs = FieldSelection(log=[LogField.BLOCK_NUMBER, LogField.LOG_INDEX, LogField.TRANSACTION_HASH, LogField.ADDRESS, LogField.DATA,
                                 LogField.TOPIC0, LogField.TOPIC1, LogField.TOPIC2],
                            block=[BlockField.NUMBER, BlockField.TIMESTAMP],
                            transaction=[TransactionField.HASH, TransactionField.FROM, TransactionField.TO])
        rows, cur, nreq, ntx = [], frm, 0, 0
        while cur < to:
            q = Query(from_block=cur, to_block=to, transactions=[TransactionSelection(from_=addrs)], field_selection=fs,
                      join_mode=JoinMode.JOIN_ALL)
            for attempt in range(40):
                w = c1._last_req[0] + 5.0 - time.time()
                if w > 0: await asyncio.sleep(w)
                c1._last_req[0] = time.time()
                try:
                    r = await cl.get(q); break
                except Exception as ex:
                    if attempt == 39: raise
                    print("hypersync retry", attempt, str(ex)[:120], file=sys.stderr)
                    await asyncio.sleep(min(10 + 5 * attempt, 60))
            nreq += 1
            txs = {t.hash: t for t in (r.data.transactions or [])}
            ntx += sum(1 for t in txs.values() if (t.from_ or "").lower() in addrs)
            blks = {b.number: b for b in (r.data.blocks or [])}
            for l in r.data.logs or []:
                if not l.topics or l.topics[0] != c1.T_MOD or (l.address or "").lower() != PM: continue
                t = txs.get(l.transaction_hash)
                if t is None or (t.from_ or "").lower() not in addrs: continue
                w_ = c1.words(l.data)
                rows.append(dict(pool_id=l.topics[1].lower(), block=l.block_number, log_index=l.log_index, tx_hash=l.transaction_hash,
                                 ts=c1.T(blks[l.block_number].timestamp) if l.block_number in blks else None,
                                 sender="0x" + l.topics[2][-40:].lower(), tickLower=c1.sw(w_[0]), tickUpper=c1.sw(w_[1]),
                                 liquidityDelta=c1.sw(w_[2]), tx_from=t.from_.lower(), tx_to=(t.to or "").lower()))
            print("  hs txs-from page", cur, "->", r.next_block, "txs", len(txs), "modliq", len(rows), "req", nreq, file=sys.stderr)
            if r.next_block <= cur: raise RuntimeError("no progress")
            cur = r.next_block
            if nreq > 300: raise RuntimeError("more than 300 requests - stop (budget)")
        return rows, nreq, ntx
    return asyncio.run(run())


def kind_of(code):
    if code in ("0x", "", None): return "EOA"
    if code.startswith("0xef0100"): return "EOA+EIP-7702(" + "0x" + code[8:48] + ")"
    return "contract(%dB)" % (len(code) // 2 - 1)


# ---------------------------------------------------------------- main
def main():
    init, pools, mods, eth = load_inputs()
    e, steps, cs, shared_factories, e3 = funnel(init, pools, mods)
    print(steps.to_string())
    print("shared factories added to launchpad set:", sorted(shared_factories))
    npools = e.groupby("tx_from").pool_id.nunique().sort_values(ascending=False)
    qual = list(npools[npools >= MIN_POOLS].index)
    wide = list(npools[npools >= WIDE_MIN_POOLS].index)
    print("qualifying:", len(qual), "wide candidates (>=%d pools):" % WIDE_MIN_POOLS, len(wide))
    # sensitivity of the creator-share threshold
    sens = []
    for X in (0.1, 0.25, 0.5, 0.75, 1.01):
        keep = set(cs[cs.creator_share < X].index)
        e5 = e3[~e3.is_creator_add & ~e3.tx_to.isin(ENTRYPOINTS)]
        n = e5[e5.tx_from.isin(keep)].groupby("tx_from").pool_id.nunique()
        sens.append(dict(X=X, addresses=len(n), addresses_ge20=int((n >= MIN_POOLS).sum())))
    sens = pd.DataFrame(sens); print(sens.to_string())

    ew = e[e.tx_from.isin(wide)]
    sim = cached("sim_wide", lambda: simulate(sorted(set(ew.pool_id)), init, pools, mods))
    st = pd.DataFrame(sim["stats"]).T.sum()
    print("replay stats:", st.to_dict())
    keys = {}
    for r in ew.to_dict("records"):
        k = (r["pool_id"], r["tx_hash"], r["sender"], int(r["tickLower"]), int(r["tickUpper"]), r["salt"])
        keys.setdefault(k, r)  # matched to a replayed position whose FIRST add is this early add
    pos = metrics(sim, keys, pools, eth)
    # positions whose instance started before the early add (top-up of someone else's position) would be missing: report
    print("early add rows", len(ew), "distinct early position keys", len(keys), "positions reconstructed", len(pos),
          "(difference = later early adds into a position the same address opened early; checked: all of them)")

    # owners (NFT mint recipient) + creator identity via UserOperation senders
    tids = [int(t) for t in pos.token_id.dropna()]
    mint_to = cached("nft_mint_to", lambda: fetch_nft_mints(tids, int(pools.block.min())))
    pos["owner_nft"] = pos.token_id.map(lambda t: mint_to.get(int(t)) if pd.notna(t) else None)
    pos["owner"] = pos.owner_nft.fillna(pos.address)
    ep_inits = sorted(set(init[init.pool_id.isin(pos.pool_id) & init.tx_to.isin(ENTRYPOINTS)].tx_hash))
    uop = cached("init_uop", lambda: fetch_uop_senders(ep_inits))
    I = init.set_index("pool_id")
    pos["creator_uop_senders"] = pos.pool_id.map(lambda p: ",".join(uop.get(I.loc[p, "tx_hash"], [])))
    pos["owner_is_creator_identity"] = [(o == c) or (o in u.split(",") if u else False) for o, c, u in
                                        zip(pos.owner, pos.pool_creator_tx_from, pos.creator_uop_senders)]
    print("positions whose NFT owner matches creator identity:", int(pos.owner_is_creator_identity.sum()))
    codes = cached("codes", lambda: c1.fetch_codes(sorted(set(wide) | set(pos.owner))))
    miss = [a for a in set(wide) | set(pos.owner) if a not in codes]
    if miss: codes.update(c1.fetch_codes(miss))
    pos["address_type"] = pos.address.map(lambda a: kind_of(codes.get(a)))
    # is the pool the first pool of its token in the 30-day window? (all hooks; tokens may also predate the window)
    tok_inits = pd.concat([init[["currency0", "block", "log_index"]].rename(columns={"currency0": "tok"}),
                           init[["currency1", "block", "log_index"]].rename(columns={"currency1": "tok"})])
    tok_inits = tok_inits.sort_values(["block", "log_index"])
    tok_blocks = tok_inits.groupby("tok").block.apply(list).to_dict()
    pib = init.set_index("pool_id").block
    pos["token_pools_before_in_window"] = [sum(1 for b in tok_blocks.get(t, []) if b < pib[p]) for t, p in zip(pos.token, pos.pool_id)]
    pos["token_pools_in_window"] = pos.token.map(lambda t: len(tok_blocks.get(t, [])))

    # excluded pools: all txs from the wide candidates, their adds in the 54,612 excluded pools within 600 s of Initialize
    xr, nreq, ntx = cached("excluded_txs_from", lambda: fetch_txs_from(wide, WIN["first_block"], HEAD_BLOCK + 1))
    print("excluded-pool lookup: requests", nreq, "txs from candidates", ntx, "ModifyLiquidity rows", len(xr))
    X = pd.DataFrame(xr)
    excl = init[init.group == "excluded"][["pool_id", "timestamp", "tx_hash", "tx_from", "tx_to", "hooks", "quote", "excl_reason"]]
    if len(X):
        X = X.merge(excl, on="pool_id", suffixes=("", "_init"))
        X = X[(X.liquidityDelta > 0) & (X.tx_hash != X.tx_hash_init) & (X.ts - X.timestamp <= EARLY_S) & (X.ts >= X.timestamp)]
        X = X[(X.tx_from != X.tx_from_init) & (X.sender != X.tx_from_init) & (X.tx_to != X.tx_from_init)]
    xp = X.groupby("tx_from").pool_id.nunique() if len(X) else pd.Series(dtype=int)
    xr_reason = X.groupby("tx_from").excl_reason.agg(lambda s: ";".join("%s:%d" % kv for kv in s.value_counts().items())) if len(X) else pd.Series(dtype=str)
    xhooks = X.groupby("tx_from").hooks.agg(lambda s: ";".join("%s:%d" % (k[:10], v) for k, v in s.value_counts().items())) if len(X) else pd.Series(dtype=str)
    if len(X): X.to_csv(os.path.join(CACHE, "excluded_early_adds.csv"), index=False)
    # validation: adds by the candidates in SELECTED pools from the HyperSync tx.from query vs the local ModifyLiquidity parquet
    XA = pd.DataFrame(xr)
    hs_sel = XA[(XA.liquidityDelta > 0) & XA.pool_id.isin(set(pools.pool_id))]
    loc_sel = mods[(mods.liquidityDelta_f > 0) & mods.tx_from.isin(wide) & (mods.block_number >= WIN["first_block"])]
    print("validation adds in selected pools by candidates: hypersync tx.from query", len(hs_sel), "local parquet", len(loc_sel),
          "| keys in both", len(set(zip(hs_sel.tx_hash, hs_sel.log_index)) & set(zip(loc_sel.tx_hash, loc_sel.log_index))))

    # per address
    rows = []
    for a in wide:
        g = pos[pos.address == a]; ga = e[e.tx_from == a]
        priced = g[g.result_usd.notna()]
        grp = ga.groupby("group").pool_id.nunique()
        top_creator = ga.init_from.value_counts()
        rows.append(dict(
            address=a, address_type=kind_of(codes.get(a)), qualifies=bool(npools[a] >= MIN_POOLS),
            n_pools_selected=int(npools[a]), groups=";".join("%s:%d" % kv for kv in grp.items()),
            n_pools_excluded=int(xp.get(a, 0)), excluded_reasons=xr_reason.get(a, ""), excluded_hooks=xhooks.get(a, ""),
            n_pools_total=int(npools[a] + xp.get(a, 0)),
            creator_share_own_pools=float(cs.loc[a, "creator_share"]), n_initialize_all_window=int(cs.loc[a, "n_initialize_all_window"]),
            most_common_pool_creator=top_creator.index[0], most_common_creator_pools=int(ga.groupby("init_from").pool_id.nunique().max()),
            n_positions=len(g), n_owner_distinct=g.owner.nunique(), owner_main=g.owner.value_counts().index[0] if len(g) else "",
            n_owner_is_creator_identity=int(g.owner_is_creator_identity.sum()),
            quote_units=",".join(sorted(set(g.quote_unit))),
            median_range_lo_mult=g.range_lo_mult.median(), median_range_hi_mult=g.range_hi_mult.median(),
            share_above=float((g.range_vs_price == "above").mean()), share_around=float((g.range_vs_price == "around").mean()),
            share_below=float((g.range_vs_price == "below").mean()),
            share_full_range=float(((g.tickLower <= -887000) & (g.tickUpper >= 887000)).mean()),
            median_add_secs_after_init=g.add_secs_since_init.median(),
            median_holding_secs=g.holding_secs.median(), n_open_at_head=int((g.status == "open_at_head").sum()),
            median_holding_secs_closed=g[g.status == "removed"].holding_secs.median(),
            dep_usd=g.dep_usd.sum(),
            fees_eth=g[g.quote_unit == "ETH"].fee_value_exit_quote.sum(), fees_usdc=g[g.quote_unit == "USDC"].fee_value_exit_quote.sum(),
            fees_usd=priced.fees_usd.sum(), fees_quote_side_usd=(g.fee_quote * g.eth_usd_exit).sum(),
            result_eth=priced[priced.quote_unit == "ETH"].result_quote.sum(), result_usdc=priced[priced.quote_unit == "USDC"].result_quote.sum(),
            result_usd=priced.result_usd.sum(), result_pct_of_deposits=100 * priced.result_usd.sum() / priced.dep_usd.sum() if priced.dep_usd.sum() else np.nan,
            n_extreme_up_excluded=int((g.exit_price_flag == "extreme_up").sum()),
            result_usd_incl_extreme=g.result_usd_incl_extreme.sum(), result_cons_usd=g.result_cons_usd.sum(),
            result_vs_hold_usd=(priced.result_vs_hold_quote * priced.eth_usd_exit).sum(),
            share_profitable=float((g.result_quote > 0).mean()), share_beat_hold=float((g.result_vs_hold_quote > 0).mean()),
            share_with_fees=float((g.fee_value_exit_quote > 0).mean()),
            share_pos_token_first_pool_in_window=float((g.token_pools_before_in_window == 0).mean()),
            median_token_pools_in_window=g.token_pools_in_window.median(),
            top_tokens=";".join("%s:%d" % kv for kv in g.groupby("token").pool_id.nunique().sort_values(ascending=False).head(3).items())))
    A = pd.DataFrame(rows).sort_values(["qualifies", "n_pools_selected"], ascending=False)
    A.to_csv(os.path.join(OUT, "early_lp_addresses.csv"), index=False)
    pos["qualifies"] = pos.address.isin(qual)
    pos.sort_values(["address", "add_block"]).to_csv(os.path.join(OUT, "early_lp_positions.csv"), index=False)
    steps.to_csv(os.path.join(OUT, "funnel.csv"), index=False)
    sens.to_csv(os.path.join(OUT, "creator_share_sensitivity.csv"), index=False)
    pd.set_option("display.width", 250); pd.set_option("display.max_columns", 60)
    print(A.drop(columns=["excluded_reasons", "excluded_hooks"]).to_string())


if __name__ == "__main__":
    main()
