"""check1: reconstruct third-party LP positions in new Uniswap v4 pools on Base and estimate their results.
READ-ONLY: HyperSync log queries + public RPC eth_call / eth_getTransactionReceipt. No transactions.

Target sets (from step 0):
  A: hooks == 0x0 and n_pos_modify_noncreator > 0 (pools_7d.csv)
  B: Clanker v4.1 hook 0xb429d62f... pools with non-creator positive ModifyLiquidity not in the init tx

Stages (each cached as a pickle in the scratchpad so reruns do not re-query):
  fetch_mods   : every ModifyLiquidity (pos/neg/zero) of target pools with log_index, sender, salt, tx.from, tx.to
  fetch_nft    : ERC721 Transfer of PositionManager for every tokenId (=salt) used by PositionManager in target pools
  fetch_pfee   : ProtocolFeeUpdated for target pools
  fetch_4337   : UserOperationEvent senders in Initialize txs sent to ERC-4337 EntryPoints (real creator identity)
  decimals     : decimals() via eth_call
  simulate     : per pool, replay mods + swaps in (block, log_index) order with a full tick map; per swap walk
                 the price path across initialized ticks, split the LP fee across segments by segment input,
                 and credit each open position fee * L_pos / L_segment.
Usage: python3 scripts/check1_thirdparty_lp.py [--sanity]
"""
import argparse, asyncio, glob, json, os, pickle, statistics, sys, time, urllib.request
from collections import defaultdict
from decimal import Decimal, getcontext
import pandas as pd

getcontext().prec = 80
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
OUT = os.path.join(ROOT, "data", "step0")
SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad"
CACHE = os.path.join(SCR, "check1")
SWAPS = os.path.join(SCR, "swaps7d")
HS = "https://base.hypersync.xyz"
RPC = "https://base-rpc.publicnode.com"
TOKEN = "proxy-injected"
PM = "0x498581ff718922c3f8e6a244956af099b2652b2b"
POSM = "0x7c5f5a4bbd8fd63184577525326123b519429bdc"
T_MOD = "0xf208f4912782fd25c7f114ca3723a2d5dd6f3bcc3ac8db5af63baa85f711d5ec"
T_XFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
T_UOP = "0x49628fd1471006c1482da88028e9ce4dbb080b815c9b0344d39e5a8e6ec1419f"  # UserOperationEvent (EntryPoint v0.6/v0.7)
ENTRYPOINTS = {"0x5ff137d4b0fdcd49dca30c7cf57e578a026d2789", "0x0000000071727de22e5e9d8baf0edac6f37da032",
               "0x4337084d9e255ff0702461cf8895ce9e3b5ff108"}  # ERC-4337 EntryPoint v0.6 / v0.7 / v0.8
ZERO = "0x" + "0" * 40
WETH = "0x4200000000000000000000000000000000000006"
USDC = "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"
CLANKER_HOOK = "0xb429d62f8f3bffb98cdb9569533ea23bf0ba28cc"
HEAD_BLOCK = 56220009
HEAD_TS = 1794434377
ETH_USD = 2229.081663282932
Q96 = 2 ** 96
MIN_TICK, MAX_TICK = -887272, 887272

os.makedirs(CACHE, exist_ok=True)


def cached(name, fn):
    f = os.path.join(CACHE, name + ".pkl")
    if os.path.exists(f):
        return pickle.load(open(f, "rb"))
    v = fn()
    pickle.dump(v, open(f + ".tmp", "wb")); os.replace(f + ".tmp", f)
    return v


def keccak_hex(s):
    from Crypto.Hash import keccak
    k = keccak.new(digest_bits=256); k.update(s.encode()); return "0x" + k.hexdigest()


T_PFEE = keccak_hex("ProtocolFeeUpdated(bytes32,uint24)")


def sw(word):
    v = int(word, 16)
    return v - (1 << 256) if v >= 1 << 255 else v


def words(data):
    d = data[2:]
    return [d[i:i + 64] for i in range(0, len(d), 64)]


def rpc(m, p):
    for attempt in range(8):
        try:
            rq = urllib.request.Request(RPC, json.dumps({"jsonrpc": "2.0", "id": 1, "method": m, "params": p}).encode(),
                                        {"Content-Type": "application/json", "User-Agent": "python-rpc-client"})
            out = json.load(urllib.request.urlopen(rq, timeout=30))
            if "error" in out: raise RuntimeError(out["error"])
            return out["result"]
        except Exception:
            if attempt == 7: raise
            time.sleep(1 + 2 * attempt)


_last_req = [0.0]


def hs_pages(frm, to, address, topics, log_fields, tx_fields=(), block_fields=("NUMBER", "TIMESTAMP")):
    """HyperSync via the python client; to exclusive. Throttled to <= ~12 requests/min (limit 15/min)."""
    from hypersync import HypersyncClient, ClientConfig, Query, LogSelection, FieldSelection, LogField, BlockField, TransactionField

    async def run():
        cl = HypersyncClient(ClientConfig(url=HS, api_token=TOKEN))
        fs = FieldSelection(log=[getattr(LogField, f) for f in log_fields], block=[getattr(BlockField, f) for f in block_fields],
                            transaction=[getattr(TransactionField, f) for f in tx_fields])
        out, cur = [], frm
        while cur < to:
            q = Query(from_block=cur, to_block=to, logs=[LogSelection(address=address, topics=topics)], field_selection=fs)
            for attempt in range(40):
                w = _last_req[0] + 5.0 - time.time()
                if w > 0: await asyncio.sleep(w)
                _last_req[0] = time.time()
                try:
                    r = await cl.get(q); break
                except Exception as e:
                    if attempt == 39: raise
                    print("hypersync retry", attempt, str(e)[:120], file=sys.stderr)
                    await asyncio.sleep(min(10 + 5 * attempt, 60))
            txs = {t.hash: t for t in (r.data.transactions or [])}
            blks = {b.number: b for b in (r.data.blocks or [])}
            out.append((r.data.logs, txs, blks))
            print("  hs page", cur, "->", r.next_block, "logs", len(r.data.logs), file=sys.stderr)
            if r.next_block <= cur: raise RuntimeError("no progress")
            cur = r.next_block
        return out
    return asyncio.run(run())


def T(x):
    return int(x, 16) if isinstance(x, str) else int(x)


# ---------------------------------------------------------------- target pools
def load_targets():
    p = pd.read_csv(os.path.join(OUT, "pools_7d.csv"), dtype={"sqrtPriceX96": str})
    nc = pd.read_csv(os.path.join(OUT, "nonCreator_liquidity_7d.csv"))
    A = p[(p.hooks == ZERO) & (p.n_pos_modify_noncreator > 0)]
    ncB = nc[(nc.hooks == CLANKER_HOOK) & (nc.same_tx_as_initialize == 0)]
    B = p[p.pool_id.isin(ncB.pool_id)]
    A = A.assign(set="A"); B = B.assign(set="B")
    return pd.concat([A, B]).set_index("pool_id")


def fetch_mods(pools):
    ids = sorted(pools.index)
    start = int(pools.init_block.min())
    out = []
    for logs, txs, blks in hs_pages(start, HEAD_BLOCK + 1, [PM], [[T_MOD], ids],
                                    ["BLOCK_NUMBER", "LOG_INDEX", "TRANSACTION_HASH", "DATA", "TOPIC1", "TOPIC2"],
                                    tx_fields=("HASH", "FROM", "TO")):
        for l in logs:
            w = words(l.data)
            tx = txs.get(l.transaction_hash)
            out.append(dict(pool_id=l.topics[1].lower(), block=l.block_number, log_index=l.log_index, tx_hash=l.transaction_hash,
                            ts=T(blks[l.block_number].timestamp), sender="0x" + l.topics[2][-40:].lower(),
                            tickLower=sw(w[0]), tickUpper=sw(w[1]), liquidityDelta=sw(w[2]), salt="0x" + w[3],
                            tx_from=tx.from_.lower() if tx else None, tx_to=(tx.to or "").lower() if tx else None))
    return out


def fetch_nft(token_ids, start):
    out = []
    tids = sorted(token_ids)
    for i in range(0, len(tids), 500):
        part = ["0x" + "%064x" % t for t in tids[i:i + 500]]
        for logs, txs, blks in hs_pages(start, HEAD_BLOCK + 1, [POSM], [[T_XFER], [], [], part],
                                        ["BLOCK_NUMBER", "LOG_INDEX", "TRANSACTION_HASH", "TOPIC1", "TOPIC2", "TOPIC3"]):
            for l in logs:
                out.append(dict(block=l.block_number, log_index=l.log_index, tx_hash=l.transaction_hash, ts=T(blks[l.block_number].timestamp),
                                frm="0x" + l.topics[1][-40:].lower(), to="0x" + l.topics[2][-40:].lower(), token_id=int(l.topics[3], 16)))
    return out


def fetch_pfee(pools):
    out = []
    for logs, txs, blks in hs_pages(int(pools.init_block.min()), HEAD_BLOCK + 1, [PM], [[T_PFEE], sorted(pools.index)],
                                    ["BLOCK_NUMBER", "LOG_INDEX", "DATA", "TOPIC1"]):
        for l in logs:
            out.append(dict(pool_id=l.topics[1].lower(), block=l.block_number, log_index=l.log_index, protocolFee=int(l.data, 16)))
    return out


def fetch_init_identity(init_txs):
    """Per Initialize tx: ERC-4337 UserOperation senders and PositionManager NFT mint recipients (the creator's real identity)."""
    out = {}
    for h in init_txs:
        rc = rpc("eth_getTransactionReceipt", [h])
        uop = {"0x" + lg["topics"][2][-40:].lower() for lg in rc["logs"]
               if lg["topics"] and lg["topics"][0] == T_UOP and lg["address"].lower() in ENTRYPOINTS}
        nft = {"0x" + lg["topics"][2][-40:].lower() for lg in rc["logs"]
               if len(lg["topics"]) == 4 and lg["topics"][0] == T_XFER and lg["address"].lower() == POSM and int(lg["topics"][1], 16) == 0}
        out[h] = dict(uop_senders=sorted(uop), nft_mint_to=sorted(nft), tx_from=rc["from"].lower(), tx_to=(rc.get("to") or "").lower())
    return out


def fetch_decimals(tokens):
    out = {}
    for t in tokens:
        if t == ZERO: out[t] = 18; continue
        out[t] = int(rpc("eth_call", [{"to": t, "data": "0x313ce567"}, "latest"]), 16)
    return out


def fetch_codes(addrs):
    return {a: rpc("eth_getCode", [a, "latest"]) for a in addrs}


# ---------------------------------------------------------------- v4 math (exact TickMath port)
_TM = [0xfffcb933bd6fad37aa2d162d1a594001, 0xfff97272373d413259a46990580e213a, 0xfff2e50f5f656932ef12357cf3c7fdcc,
       0xffe5caca7e10e4e61c3624eaa0941cd0, 0xffcb9843d60f6159c9db58835c926644, 0xff973b41fa98c081472e6896dfb254c0,
       0xff2ea16466c96a3843ec78b326b52861, 0xfe5dee046a99a2a811c461f1969c3053, 0xfcbe86c7900a88aedcffc83b479aa3a4,
       0xf987a7253ac413176f2b074cf7815e54, 0xf3392b0822b70005940c7a398e4b70f3, 0xe7159475a2c29b7443b29c7fa6e889d9,
       0xd097f3bdfd2022b8845ad8f792aa5825, 0xa9f746462d870fdf8a65dc1f90e061e5, 0x70d869a156d2a1b890bb3df62baf32f7,
       0x31be135f97d08fd981231505542fcfa6, 0x9aa508b5b7a84e1c677de54f3e99bc9, 0x5d6af8dedb81196699c329225ee604,
       0x2216e584f5fa1ea926041bedfe98, 0x48a170391f7dc42444e8fa2]


def sqrt_at_tick(tick):
    a = abs(tick)
    ratio = _TM[0] if a & 1 else 1 << 128
    for i in range(1, 20):
        if a & (1 << i): ratio = (ratio * _TM[i]) >> 128
    if tick > 0: ratio = ((1 << 256) - 1) // ratio
    return (ratio >> 32) + (0 if ratio % (1 << 32) == 0 else 1)


def amounts(L, sa, sb, s):
    """token0, token1 raw amounts (floats-free, int floor) for liquidity L in [sa,sb] at sqrt price s (all Q96 ints)."""
    if L == 0: return 0, 0
    if s <= sa:
        return L * Q96 * (sb - sa) // (sa * sb), 0
    if s >= sb:
        return 0, L * (sb - sa) // Q96
    return L * Q96 * (sb - s) // (s * sb), L * (s - sa) // Q96


class PoolCtx:
    def __init__(self, row, dec):
        self.c0, self.c1 = row.currency0, row.currency1
        self.d0, self.d1 = dec[self.c0], dec[self.c1]
        q = row.quote
        if q in ("ETH", "WETH"): self.qside = 0 if self.c0 in (ZERO, WETH) else 1; self.qunit = "ETH"
        elif q == "USDC": self.qside = 0 if self.c0 == USDC else 1; self.qunit = "USDC"
        else: self.qside = 0; self.qunit = "OTHER:" + self.c0  # convention: currency0 is the unit for OTHER pools
        self.tside = 1 - self.qside
        self.token = self.c1 if self.qside == 0 else self.c0

    def p1per0(self, s):  # human token1 per token0
        return (s / Q96) ** 2 * 10 ** (self.d0 - self.d1)

    def tok_price(self, s):  # quote per token (human)
        p = self.p1per0(s)
        return (1 / p if p > 0 else float("inf")) if self.qside == 0 else p

    def value(self, a0, a1, s):  # raw amounts -> quote units at sqrt price s
        h0, h1 = a0 / 10 ** self.d0, a1 / 10 ** self.d1
        p = self.p1per0(s)
        return h0 + h1 / p if self.qside == 0 else h0 * p + h1

    def usd(self, v):
        return v * ETH_USD if self.qunit == "ETH" else v if self.qunit == "USDC" else None

    def split(self, a0, a1):  # (token amount, quote amount) human
        h0, h1 = a0 / 10 ** self.d0, a1 / 10 ** self.d1
        return (h1, h0) if self.qside == 0 else (h0, h1)


# ---------------------------------------------------------------- simulation
def load_swaps(ids):
    ids = set(ids); parts = []
    for f in sorted(glob.glob(os.path.join(SWAPS, "swaps_*.parquet"))):
        d = pd.read_parquet(f, columns=["pool_id", "block_number", "log_index", "tx_hash", "timestamp", "amount0", "amount1",
                                        "sqrtPriceX96", "liquidity", "tick", "fee"])
        parts.append(d[d.pool_id.isin(ids)])
    return pd.concat(parts, ignore_index=True)


def simulate_pool(row, mods, swaps, ctx, pfee_events):
    """Replays one pool. Returns (instances, stats). Every position instance (any owner) is tracked."""
    s = int(row.sqrtPriceX96)
    lp_static = None if int(row.fee) == 0x800000 else int(row.fee)
    ev = [(m["block"], m["log_index"], 0, m) for m in mods] + [(r.block_number, r.log_index, 1, r) for r in swaps.itertuples(index=False)]
    ev.sort(key=lambda e: (e[0], e[1]))
    pf = sorted(pfee_events, key=lambda e: (e["block"], e["log_index"]))
    open_pos = {}  # key -> dict(L, sa, sb, tl, tu, inst)
    insts = []
    st = dict(n_swaps=0, liq_match=0, liq_mismatch=0, no_liq_path=0, dir_mismatch=0, swapfee_below_lpfee=0)
    last_ts = int(row.init_ts)
    pfee = 0
    for blk, li, kind, e in ev:
        if kind == 0:
            key = (e["sender"], e["tickLower"], e["tickUpper"], e["salt"])
            d = e["liquidityDelta"]
            if d == 0:  # fee collection (PositionManager DECREASE 0 / collect) - record fees accrued since last checkpoint
                p = open_pos.get(key)
                if p is not None:
                    ins = p["inst"]
                    ins["collects"].append(dict(ev=e, L=0, s=s, a0=0, a1=0, fees_since=(ins["fee0"] - ins["ck"][0], ins["fee1"] - ins["ck"][1])))
                    ins["ck"] = (ins["fee0"], ins["fee1"])
                continue
            sa, sb = sqrt_at_tick(e["tickLower"]), sqrt_at_tick(e["tickUpper"])
            a0, a1 = amounts(abs(d), sa, sb, s)
            p = open_pos.get(key)
            if d > 0:
                if p is None:
                    inst = dict(key=key, pool_id=row.Index, adds=[], removes=[], collects=[], fee0=0.0, fee1=0.0, ck=(0.0, 0.0), close=None, L_max=0)
                    insts.append(inst)
                    p = open_pos[key] = dict(L=0, sa=sa, sb=sb, tl=e["tickLower"], tu=e["tickUpper"], inst=inst)
                p["L"] += d
                p["inst"]["L_max"] = max(p["inst"]["L_max"], p["L"])
                ins = p["inst"]
                ins["adds"].append(dict(ev=e, L=d, s=s, a0=a0, a1=a1, fees_since=(ins["fee0"] - ins["ck"][0], ins["fee1"] - ins["ck"][1])))
                ins["ck"] = (ins["fee0"], ins["fee1"])
            else:
                if p is None:
                    st.setdefault("remove_without_open", 0); st["remove_without_open"] += 1; continue
                p["L"] += d
                ins = p["inst"]
                ins["removes"].append(dict(ev=e, L=-d, s=s, a0=a0, a1=a1, fees_since=(ins["fee0"] - ins["ck"][0], ins["fee1"] - ins["ck"][1])))
                ins["ck"] = (ins["fee0"], ins["fee1"])
                if p["L"] <= 0:
                    p["inst"]["close"] = dict(ev=e, s=s); del open_pos[key]
            continue
        # ---- swap
        while pf and (pf[0]["block"], pf[0]["log_index"]) < (blk, li):
            pfee = pf.pop(0)["protocolFee"]
        st["n_swaps"] += 1
        post = int(e.sqrtPriceX96)
        a0, a1 = int(e.amount0), int(e.amount1)
        z41 = a0 < 0
        gross = -a0 if z41 else -a1
        if (post < s and not z41) or (post > s and z41): st["dir_mismatch"] += 1
        swf = int(e.fee)
        if lp_static is not None:
            if swf < lp_static: st["swapfee_below_lpfee"] += 1
            pdir = (swf - lp_static) * 1e6 / (1e6 - lp_static) if lp_static < 1e6 else 0.0
            lp_amt = gross * (swf - pdir) / 1e6  # = gross * lpFee * (1 - p/1e6) / 1e6
        else:
            pdir = (pfee % 4096) if z41 else (pfee // 4096)
            lp_amt = gross * max(swf - pdir, 0) / 1e6
        lo, hi = (post, s) if post < s else (s, post)
        if lo == hi:
            act = [p for p in open_pos.values() if p["tl"] <= e.tick < p["tu"]]
            Ls = sum(p["L"] for p in act)
            if Ls > 0 and lp_amt > 0:
                for p in act:
                    p["inst"]["fee0" if z41 else "fee1"] += lp_amt * p["L"] / Ls
        else:
            bounds = sorted({lo, hi} | {x for p in open_pos.values() for x in (p["sa"], p["sb"]) if lo < x < hi})
            segs = []
            for x, y in zip(bounds[:-1], bounds[1:]):
                cov = [p for p in open_pos.values() if p["sa"] <= x and p["sb"] >= y]
                L = sum(p["L"] for p in cov)
                amt = (L * Q96 * (y - x) / (x * y)) if z41 else (L * (y - x) / Q96)
                segs.append((amt, L, cov))
            tot = sum(sg[0] for sg in segs)
            if tot <= 0: st["no_liq_path"] += 1
            elif lp_amt > 0:
                for amt, L, cov in segs:
                    if amt <= 0: continue
                    f = lp_amt * amt / tot
                    for p in cov:
                        p["inst"]["fee0" if z41 else "fee1"] += f * p["L"] / L
        s = post
        act_L = sum(p["L"] for p in open_pos.values() if p["tl"] <= e.tick < p["tu"])
        if act_L == int(e.liquidity): st["liq_match"] += 1
        else: st["liq_mismatch"] += 1
        last_ts = e.timestamp
    return insts, st, s


def build():
    P = load_targets()
    mods = pd.DataFrame(cached("mods", lambda: fetch_mods(P)))
    pfee = pd.DataFrame(cached("pfee", lambda: fetch_pfee(P)))
    tids = set(int(x, 16) for x in mods[mods.sender == POSM].salt)
    nft = pd.DataFrame(cached("nft", lambda: fetch_nft(tids, int(P.init_block.min()))))
    ident = cached("init_identity", lambda: fetch_init_identity(sorted(set(P.init_tx))))
    toks = sorted(set(P.currency0) | set(P.currency1))
    dec = cached("decimals", lambda: fetch_decimals(toks))
    swaps = cached("swaps_targets", lambda: load_swaps(P.index))
    nft = nft.sort_values(["block", "log_index"])
    mint_to = {r.token_id: r.to for r in nft[nft.frm == ZERO].itertuples()}
    nft_hist = defaultdict(list)
    for r in nft.itertuples(): nft_hist[r.token_id].append((r.block, r.log_index, r.frm, r.to))
    mods_by = {k: g.to_dict("records") for k, g in mods.groupby("pool_id")}
    sw_by = {k: g for k, g in swaps.groupby("pool_id")}
    pf_by = {k: g.to_dict("records") for k, g in pfee.groupby("pool_id")} if len(pfee) else {}
    allinst, stats, head_s = [], {}, {}
    for row in P.itertuples():
        ctx = PoolCtx(row, dec)
        insts, st, s_end = simulate_pool(row, mods_by.get(row.Index, []), sw_by.get(row.Index, pd.DataFrame(columns=swaps.columns)),
                                         ctx, pf_by.get(row.Index, []))
        stats[row.Index] = st; head_s[row.Index] = s_end
        allinst += insts
    return dict(P=P, mods=mods, pfee=pfee, nft=nft, mint_to=mint_to, nft_hist=nft_hist, ident=ident, dec=dec,
                stats=stats, head_s=head_s, insts=allinst, swaps=swaps)


# ---------------------------------------------------------------- third-party filter + per-position metrics
STANDARD_TO = {POSM, PM} | ENTRYPOINTS


def positions_table(B):
    P, ident, codes = B["P"], B["ident"], B["codes"]
    census = pd.read_csv(os.path.join(OUT, "pools_7d.csv"), usecols=["pool_id", "creator", "tx_to"])
    init_to_creators = census.groupby("tx_to").creator.apply(set).to_dict()
    # owners of contracts minted by >= 2 distinct tx.from (shared contract: vault/locker)
    rows = []
    for i in B["insts"]:
        pid = i["pool_id"]; pr = P.loc[pid]; ctx = B["ctxs"][pid]
        snd, tl, tu, salt = i["key"]
        a = i["adds"][0]["ev"]
        tid = int(salt, 16) if snd == POSM else None
        owner = B["mint_to"].get(tid) if snd == POSM else a["tx_from"]
        idn = ident[pr.init_tx]
        rows.append(dict(_i=i, pool_id=pid, set=pr.set, quote=pr.quote, quote_unit=ctx.qunit, token=ctx.token, lp_fee_init=int(pr.fee),
                         owner=owner, owner_source="PositionManager NFT mint recipient" if snd == POSM else "tx.from (sender is not PositionManager)",
                         position_sender=snd, token_id=tid if tid is not None else "", salt=salt,
                         add_tx_from=a["tx_from"], add_tx_to=a["tx_to"], creator=pr.creator, init_tx_to=pr.tx_to,
                         creator_ids={pr.creator, *idn["uop_senders"], *idn["nft_mint_to"], pr.tx_to},
                         candidate=(a["tx_from"] != pr.creator) and (a["tx_hash"] != pr.init_tx)))
    d = pd.DataFrame(rows)
    shared = d[d.candidate].groupby("owner").add_tx_from.nunique()
    def excl(r):
        if not r.candidate: return "not_candidate"
        if r.owner in r.creator_ids: return "owner_is_creator_identity"
        if r.add_tx_to not in STANDARD_TO and (init_to_creators.get(r.add_tx_to, set()) - {r.add_tx_from}):
            return "add_via_contract_used_by_other_pool_creators(launchpad/shared-operator)"
        code = codes.get(r.owner, "0x")
        if code not in ("0x", "") and not code.startswith("0xef0100") and shared.get(r.owner, 0) >= 2:
            return "owner_contract_shared_by_multiple_EOAs(locker/vault)"
        return ""
    d["exclusion"] = d.apply(excl, axis=1)
    def okind(a):
        c = codes.get(a, "0x")
        return "EOA" if c in ("0x", "") else "EOA+7702" if c.startswith("0xef0100") else "contract(%dB)" % (len(c) // 2 - 1)
    d["owner_kind"] = d.owner.map(okind)
    return d


def metrics(B, d):
    out = []
    for _, r in d.iterrows():
        i = r["_i"]; pid = r.pool_id; ctx = B["ctxs"][pid]; pr = B["P"].loc[pid]
        a0e = i["adds"][0]; ev = a0e["ev"]; s = a0e["s"]
        tl, tu = i["key"][1], i["key"][2]
        sa, sb = sqrt_at_tick(tl), sqrt_at_tick(tu)
        if ctx.qside == 1: lo, hi = (sa / s) ** 2, (sb / s) ** 2
        else: lo, hi = (s / sb) ** 2, (s / sa) ** 2
        where = "above" if lo > 1 else "below" if hi < 1 else "around"
        dep0 = sum(x["a0"] for x in i["adds"]); dep1 = sum(x["a1"] for x in i["adds"])
        dep_val_entry = sum(ctx.value(x["a0"], x["a1"], x["s"]) for x in i["adds"])
        w0 = sum(x["a0"] for x in i["removes"]); w1 = sum(x["a1"] for x in i["removes"])
        if i["close"] is not None:
            s_exit = i["close"]["s"]; t_exit = i["close"]["ev"]["ts"]; status = "removed"
            rm_tx = i["close"]["ev"]["tx_hash"]; L_open = 0
        else:
            s_exit = B["head_s"][pid]; t_exit = HEAD_TS; status = "open_at_head"; rm_tx = ""
            L_open = sum(x["L"] for x in i["adds"]) - sum(x["L"] for x in i["removes"])
            m0, m1 = amounts(L_open, sa, sb, s_exit); w0 += m0; w1 += m1
        f0, f1 = i["fee0"], i["fee1"]
        wv = ctx.value(w0, w1, s_exit); fv = ctx.value(f0, f1, s_exit); hv = ctx.value(dep0, dep1, s_exit)
        dt, dq = ctx.split(dep0, dep1); wt, wq = ctx.split(w0, w1); ft, fq = ctx.split(f0, f1)
        res = wv + fv - dep_val_entry
        ratio = ctx.tok_price(s_exit) / ctx.tok_price(s)
        flag = "extreme_up(>1e3x entry; pool price pushed through empty ticks, token-side marks unreliable)" if ratio > 1e3 else \
               "extreme_down(<1e-3x entry)" if ratio < 1e-3 else ""
        own_hist = B["nft_hist"].get(r.token_id, []) if r.token_id != "" else []
        transferred = any(f != ZERO and t != ZERO for (_, _, f, t) in own_hist)
        out.append(dict(
            pool_id=pid, set=r.set, quote_unit=r.quote_unit, token=r.token, owner=r.owner, owner_kind=r.owner_kind, owner_source=r.owner_source,
            position_sender=r.position_sender, token_id=r.token_id, pool_creator=r.creator, add_tx_from=r.add_tx_from, add_tx_to=r.add_tx_to,
            candidate=r.candidate, exclusion=r.exclusion, third_party=(r.exclusion == ""),
            tickLower=tl, tickUpper=tu, lp_fee_pips=r.lp_fee_init if r.lp_fee_init != 0x800000 else "dynamic",
            price_at_add_quote_per_token=ctx.tok_price(s), range_lo_mult=lo, range_hi_mult=hi, range_vs_price=where,
            L_max=i["L_max"], n_adds=len(i["adds"]), n_removes=len(i["removes"]),
            add_block=ev["block"], add_ts=ev["ts"], add_tx=ev["tx_hash"], add_secs_since_init=ev["ts"] - int(pr.init_ts),
            status=status, remove_tx=rm_tx, exit_ts=t_exit, holding_secs=t_exit - ev["ts"], L_open_at_head=L_open,
            nft_transferred=transferred,
            dep_token=dt, dep_quote=dq, dep_value_entry_quote=dep_val_entry,
            wd_token=wt, wd_quote=wq, wd_value_exit_quote=wv, price_at_exit_quote_per_token=ctx.tok_price(s_exit),
            fee_token=ft, fee_quote=fq, fee_value_exit_quote=fv,
            hold_value_exit_quote=hv, il_quote=wv - hv, result_vs_hold_quote=wv - hv + fv, result_quote=res,
            result_usd=ctx.usd(res), fees_usd=ctx.usd(fv), result_vs_hold_usd=ctx.usd(wv - hv + fv), dep_value_usd=ctx.usd(dep_val_entry),
            exit_price_flag=flag,
            # conservative: every token-side amount at exit (withdrawn token, token fees) valued at 0; quote-side exact
            result_cons_quote=wq + fq - dep_val_entry, result_cons_usd=ctx.usd(wq + fq - dep_val_entry), fees_cons_usd=ctx.usd(fq)))
    return pd.DataFrame(out)


def by_address(pos):
    tp = pos[pos.third_party]
    rows = []
    for (st, o), g in tp.groupby(["set", "owner"]):
        priced = g[g.result_usd.notna() & ~g.exit_price_flag.fillna("").str.startswith("extreme_up")]
        pall = g[g.result_usd.notna()]
        rows.append(dict(set=st, owner=o, owner_kind=g.owner_kind.iloc[0], n_pools=g.pool_id.nunique(), n_positions=len(g),
                         n_open_at_head=int((g.status == "open_at_head").sum()),
                         quote_units=",".join(sorted(set(u if not u.startswith("OTHER") else "OTHER" for u in g.quote_unit))),
                         median_range_lo_mult=g.range_lo_mult.median(), median_range_hi_mult=g.range_hi_mult.median(),
                         n_above=int((g.range_vs_price == "above").sum()), n_around=int((g.range_vs_price == "around").sum()),
                         n_below=int((g.range_vs_price == "below").sum()),
                         median_holding_h=g.holding_secs.median() / 3600,
                         deposited_usd=priced.dep_value_usd.sum(), fees_usd=priced.fees_usd.sum(), result_usd=priced.result_usd.sum(),
                         result_vs_hold_usd=priced.result_vs_hold_usd.sum(),
                         fees_eth=priced[priced.quote_unit == "ETH"].fee_value_exit_quote.sum(), result_eth=priced[priced.quote_unit == "ETH"].result_quote.sum(),
                         fees_usdc=priced[priced.quote_unit == "USDC"].fee_value_exit_quote.sum(), result_usdc=priced[priced.quote_unit == "USDC"].result_quote.sum(),
                         n_unpriced_positions=int(g.result_usd.isna().sum()),
                         n_extreme_up_excluded_from_usd_mark=int(g.exit_price_flag.fillna("").str.startswith("extreme_up").sum()),
                         fees_cons_usd=pall.fees_cons_usd.sum(), result_cons_usd=pall.result_cons_usd.sum(),
                         share_profitable=float((g.result_quote > 0).mean()), share_beat_hold=float((g.result_vs_hold_quote > 0).mean())))
    return pd.DataFrame(rows)


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--rebuild", action="store_true")
    ap.add_argument("--sanity", nargs="*", default=None, help="pool_id:add_tx pairs to verify against tx receipts"); a = ap.parse_args()
    bf = os.path.join(CACHE, "build.pkl")
    if a.rebuild and os.path.exists(bf): os.remove(bf)
    B = cached("build", build)
    B["ctxs"] = {row.Index: PoolCtx(row, B["dec"]) for row in B["P"].itertuples()}  # not pickled (module-path independent)
    st = pd.DataFrame(B["stats"]).T
    print("replay stats (all target pools):", st.sum().to_dict())
    tmp = positions_table(dict(B, codes={}))
    owners = sorted(set(tmp[tmp.candidate].owner) | set(tmp[tmp.candidate].add_tx_from))
    B["codes"] = cached("owner_codes", lambda: fetch_codes(owners))
    missing = [o for o in owners if o not in B["codes"]]
    if missing: B["codes"].update(fetch_codes(missing))
    d = positions_table(B)
    pos = metrics(B, d[d.candidate])
    pos = pos.sort_values(["set", "owner", "add_block"])
    pos.to_csv(os.path.join(OUT, "check1_thirdparty_positions.csv"), index=False)
    ad = by_address(pos)
    ad = ad.reindex(ad.result_usd.abs().sort_values(ascending=False).index)
    ad.to_csv(os.path.join(OUT, "check1_thirdparty_by_address.csv"), index=False)
    for stt in ("A", "B"):
        c = pos[pos.set == stt]; t = c[c.third_party]
        print(stt, "candidates: positions", len(c), "pools", c.pool_id.nunique(), "owners", c.owner.nunique(),
              "| survivors: positions", len(t), "pools", t.pool_id.nunique(), "owners", t.owner.nunique())
        print("  exclusions:", c[~c.third_party].groupby("exclusion").agg(n=("owner", "size"), owners=("owner", "nunique")).to_dict("index"))
    if a.sanity:
        sanity(B, pos, [tuple(x.split(":")) for x in a.sanity])
    return B, d, pos, ad



def sanity(B, pos, picks):
    """picks: list of (pool_id, add_tx). Prints computed amounts vs ERC20 Transfer amounts into/out of the PoolManager."""
    for pid, add_tx in picks:
        r = pos[(pos.pool_id == pid) & (pos.add_tx == add_tx)].iloc[0]
        inst = next(i for i in B["insts"] if i["pool_id"] == pid and i["adds"][0]["ev"]["tx_hash"] == add_tx)
        pr = B["P"].loc[pid]
        print("=" * 100); print("pool", pid, "set", r.set, "owner", r.owner, "ticks", r.tickLower, r.tickUpper, "L", inst["L_max"])
        steps = sorted([("ADD", x) for x in inst["adds"]] + [("REMOVE", x) for x in inst["removes"]] + [("COLLECT", x) for x in inst["collects"]],
                       key=lambda t: (t[1]["ev"]["block"], t[1]["ev"]["log_index"]))
        for kind, x in steps:
            h = x["ev"]["tx_hash"]
            rc = rpc("eth_getTransactionReceipt", [h])
            got = defaultdict(int)
            for lg in rc["logs"]:
                if len(lg["topics"]) == 3 and lg["topics"][0] == T_XFER and lg["data"] not in ("0x", ""):
                    frm, to = "0x" + lg["topics"][1][-40:], "0x" + lg["topics"][2][-40:]
                    tok = lg["address"].lower(); v = int(lg["data"], 16)
                    if to.lower() == PM: got[(tok, "into_PM")] += v
                    if frm.lower() == PM: got[(tok, "out_of_PM")] += v
            n_mod = sum(1 for lg in rc["logs"] if lg["topics"] and lg["topics"][0] == T_MOD)
            sw_same = defaultdict(int); n_swap = n_swap_other = 0
            for lg in rc["logs"]:
                if lg["topics"] and lg["topics"][0] == "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f" and lg["address"].lower() == PM:
                    if lg["topics"][1].lower() == pid:
                        w = words(lg["data"]); sw_same[0] += sw(w[0]); sw_same[1] += sw(w[1]); n_swap += 1
                    else: n_swap_other += 1
            print("-", kind, h, "liquidityDelta", ("+" if kind == "ADD" else "-") + str(x["L"]),
                  "| ModifyLiquidity logs in tx:", n_mod, "| Swap logs same pool:", n_swap, "other pools:", n_swap_other)
            for side, tok, dec_ in ((0, pr.currency0, B["dec"][pr.currency0]), (1, pr.currency1, B["dec"][pr.currency1])):
                comp = x["a0"] if side == 0 else x["a1"]
                fee = x["fees_since"][side]  # fees accrued since the previous modify of this position (paid out by this modify)
                net_act = got.get((tok, "into_PM"), 0) - got.get((tok, "out_of_PM"), 0)
                # expected net ERC20 flow into PoolManager = (+principal on add | -principal-fees on remove) - sum(same-pool swap amounts, swapper view)
                exp = (comp - fee if kind == "ADD" else -(comp + fee)) - sw_same[side]
                print("   currency%d %s dec=%d principal_computed=%d fees_computed=%.0f | swaps_same_pool_net=%d | expected_net_into_PM=%.0f actual_net_ERC20_into_PM=%d | diff=%.6g%%"
                      % (side, tok, dec_, comp, fee, sw_same[side], exp, net_act, (100 * (net_act - exp) / exp) if exp else float("nan")))
        print("   computed fees accrued over life: fee0=%.6g fee1=%.6g (raw units)" % (inst["fee0"], inst["fee1"]))


if __name__ == "__main__":
    main()
