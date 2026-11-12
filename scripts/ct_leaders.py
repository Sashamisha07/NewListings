"""Copy-trade study, steps 2-3: search for "leader" wallets whose buys are followed by waves of copier buys.
READ-ONLY: local parquet + HyperSync read queries (no transactions).
Stages (cached in scratchpad):  python3 scripts/ct_leaders.py --stage stats|funding|final
 stats   : TRAIN half. Per (address, pool) first buy -> distinct other buyers in +1/+5/+30/+120 s; background = 20 random
           moments per (pool, life-hour); exact stratified randomization test per address; BH across addresses.
 funding : HyperSync: incoming native-ETH txs and ERC20 Transfer logs (7 days before) for candidate leaders + their
           +30 s wave buyers (train) and test-half wave buyers.
 final   : own-wallet exclusion, recomputed leader status, copier-cluster check, wave description (train + test by period),
           output CSVs.
Time: exact block time t(b) = 1686789347 + 2*b before block 53,556,128, then +0.2 s per block (Base 0.2 s blocks)."""
import argparse, json, os, sys, time, math
import numpy as np, pandas as pd

SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad"
SW = SCR + "/copytrade/swaps24h.parquet"
POOLS = SCR + "/step1/pools.parquet"
WORK = SCR + "/copytrade/leaders/"
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
OUT = ROOT + "/data/copytrade/"
os.makedirs(WORK, exist_ok=True)
ZORA_HOOK = "0x0469a4bd3724dc86c9542f4694c976da13c450c0"
QUOTES = {"0x0000000000000000000000000000000000000000", "0x4200000000000000000000000000000000000006",
          "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"}
B0 = 53_556_128; G = 1686789347; T0 = G + 2 * (B0 - 1) + 0.2  # 0.2 s blocks start right after the last 2 s block (checked: floor(t) == block timestamp for all swaps)
WS = [1, 5, 30, 120]
NANCH = 20
# age-matched bins (s since pool init): log-spaced in the first hour (launch rush), hourly afterwards
AGE_EDGES = np.array([0, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 3600] + [3600 * h for h in range(2, 25)], dtype=float)
SEED = 42
POOL_MUL = 10 ** 12  # composite key pool_idx*1e12 + block*4096 + tx_index

def t_exact(b):
    b = np.asarray(b, dtype=np.float64)
    return np.where(b < B0, G + 2 * b, T0 + 0.2 * (b - B0))

def max_block_at_or_before(t):
    """largest block with t_exact(block) <= t"""
    t = np.asarray(t, dtype=np.float64)
    b2 = np.floor((t - G) / 2)
    b02 = B0 + np.floor((t - T0) / 0.2 + 1e-6)  # float tolerance (t ~ 1.8e9)
    return np.where(t < T0, b2, b02).astype(np.int64)

def load():
    cols = ["pool_id", "block_number", "timestamp", "tx_index", "log_index", "tx_hash", "tx_to", "tx_from", "sender", "buyer",
            "is_buy", "half", "period", "currency0", "currency1", "quote", "group", "age_s", "init_ts", "sqrtPriceX96",
            "amount0", "amount1", "amount0_f", "amount1_f"]
    s = pd.read_parquet(SW, columns=cols)
    p = pd.read_parquet(POOLS, columns=["pool_id", "tx_hash"])
    s["init_tx"] = s.tx_hash.isin(set(p.tx_hash))
    s["token"] = np.where(s.currency0.isin(QUOTES), s.currency1, s.currency0)
    s["tok_is0"] = ~s.currency0.isin(QUOTES)
    s["texact"] = t_exact(s.block_number.values)
    # sanity: exact time agrees with integer block timestamp
    assert (np.floor(s.texact.values + 1e-6).astype(np.int64) == s.timestamp.values).all()
    s = s.sort_values(["pool_id", "block_number", "tx_index", "log_index"]).reset_index(drop=True)
    return s

def price_token_in_quote(s):
    """raw quote units per raw token unit from post-swap sqrtPriceX96 (decimals cancel in ratios)."""
    sq = s.sqrtPriceX96.astype(float).values / 2 ** 96
    p1per0 = sq * sq
    return np.where(s.tok_is0.values, p1per0, 1.0 / p1per0)

def exclusion_masks(s):
    hook = (s.sender == ZORA_HOOK).values
    init = s.init_tx.values
    create = s.tx_to.isna().values & ~init
    nab = s.is_buy.isna().values
    return hook, init, create, nab

def distinct_counts(prev, l, rs):
    """for each query q: #{i in [l_q, r_q[k]) : prev_i < l_q} for every k (rs: list of arrays, nondecreasing)."""
    rmax = rs[-1]
    out = [np.zeros(len(l), dtype=np.int64) for _ in rs]
    L = np.maximum(rmax - l, 0)
    order = np.arange(len(l))
    CH = 20_000_000
    start = 0
    cs_L = np.cumsum(L)
    while start < len(l):
        # chunk by total pair count
        base = cs_L[start - 1] if start > 0 else 0
        end = int(np.searchsorted(cs_L, base + CH, side="right"))
        end = max(end, start + 1)
        q = order[start:end]
        Lq = L[q]
        tot = int(Lq.sum())
        if tot:
            seg = np.repeat(np.arange(len(q)), Lq)
            offs = np.arange(tot) - np.repeat(np.cumsum(Lq) - Lq, Lq)
            idx = l[q][seg] + offs
            ok = (prev[idx] < l[q][seg]).astype(np.int64)
            cs = np.concatenate([[0], np.cumsum(ok)])
            segstart = np.cumsum(Lq) - Lq
            for k, r in enumerate(rs):
                n = np.clip(r[q] - l[q], 0, None)
                out[k][q] = cs[segstart + n] - cs[segstart]
        start = end
    return out

def stratified_exact_p(obs, strata):
    """obs: (n,) int; strata: (n, m) int values (obs included). H0: observed value uniform within its stratum.
    returns one-sided exact P(T >= T_obs) for T = sum."""
    strata = np.asarray(strata, dtype=np.int64)
    lo = strata.min(1); sh = strata - lo[:, None]
    tobs = int((np.asarray(obs) - lo).sum())
    if sh.max(1).sum() > 60000:  # too wide for direct convolution -> normal approximation (CLT, many events)
        mu = sh.mean(1).sum(); var = sh.var(1).sum()
        if var == 0: return 1.0, "normal"
        z = (tobs - 0.5 - mu) / math.sqrt(var)
        return 0.5 * math.erfc(z / math.sqrt(2)), "normal"
    pmf = np.array([1.0])
    for row in sh:
        v = np.bincount(row) / len(row)
        pmf = np.convolve(pmf, v)
    pmf = pmf / pmf.sum()
    return (float(pmf[tobs:].sum()) if tobs < len(pmf) else 0.0), "exact"

def bh(p):
    p = np.asarray(p, float); m = len(p)
    o = np.argsort(p); q = np.empty(m)
    r = p[o] * m / np.arange(1, m + 1)
    q[o] = np.minimum.accumulate(r[::-1])[::-1]
    return np.minimum(q, 1)

# ------------------------------------------------------------------------------------------------ core wave engine
class Engine:
    """buys of one half, sorted by (pool, block, tx_index, log_index), with distinct-buyer window counting."""
    def __init__(self, b):
        self.b = b.reset_index(drop=True)
        b = self.b
        self.pidx = pd.factorize(b.pool_id)[0].astype(np.int64)
        self.key = self.pidx * POOL_MUL + b.block_number.values * 4096 + b.tx_index.values
        assert (np.diff(self.key) >= 0).all()
        g = pd.factorize(b.pool_id + "|" + b.buyer)[0].astype(np.int64)
        self.g = g
        idx = np.arange(len(b))
        prev = pd.Series(idx).groupby(g).shift(1).fillna(-1).astype(np.int64).values
        self.prev = prev
        self.gkey = np.sort(g * len(b) + idx)
        self.n = len(b)

    def r_for(self, pidx, t_end):
        bmax = max_block_at_or_before(t_end)
        return np.searchsorted(self.key, pidx * POOL_MUL + (bmax + 1) * 4096, side="left")

    def r_for_blocks(self, pidx, bmax):
        return np.searchsorted(self.key, pidx * POOL_MUL + (bmax + 1) * 4096, side="left")

    def a_in(self, g, l, r):
        """does group g (pool,buyer) have a buy with index in [l, r)?"""
        lo = np.searchsorted(self.gkey, g * self.n + l, side="left")
        hi = np.searchsorted(self.gkey, g * self.n + r, side="left")
        return hi > lo


def wave_members(E, ev, w):
    """distinct other buyers strictly after buy index ev within +w s: DataFrame(ev, j = member's first buy index in window)."""
    b = E.b
    l = ev + 1
    r = E.r_for(E.pidx[ev], b.texact.values[ev] + w)
    L = np.maximum(r - l, 0)
    seg = np.repeat(np.arange(len(ev)), L)
    j = l[seg] + (np.arange(L.sum()) - np.repeat(np.cumsum(L) - L, L))
    ok = (E.prev[j] < l[seg]) & (E.g[j] != E.g[ev][seg])
    return pd.DataFrame({"ev": ev[seg][ok], "j": j[ok]})

def build_buys(s, half, funnel=None):
    hook, init, create, nab = exclusion_masks(s)
    tr = s.half.values == half
    if funnel is not None:
        for nm, m in [("zora_hook_internal", hook), ("initialize_tx", init), ("contract_creation_tx_not_init", create), ("is_buy_NA", nab)]:
            funnel["%s_swaps_excluded_%s" % (half, nm)] = int((m & tr).sum())
            funnel["%s_buys_excluded_%s" % (half, nm)] = int((m & tr & (s.is_buy.fillna(False).values)).sum())
        funnel["%s_swaps_total" % half] = int(tr.sum())
    keep = tr & ~hook & ~init & ~create & ~nab
    b = s[keep & s.is_buy.fillna(False).values].copy()
    b["sidx"] = b.index.values
    if funnel is not None: funnel["%s_buys_used" % half] = len(b)
    return Engine(b)

# ------------------------------------------------------------------------------------------------ stage stats
def stage_stats():
    s = load()
    funnel = {}
    E = build_buys(s, "train", funnel)
    b = E.b
    assert (b.period == "2s").all()
    first = E.prev < 0
    ev = np.nonzero(first)[0]
    funnel["train_first_buys_(address,pool)"] = len(ev)
    funnel["train_buyers"] = int(b.buyer.nunique())
    # observed counts for ALL first-buy events (needed for leave-one-out "random other buyer" baseline)
    obs = {}
    for w in WS:
        r = E.r_for(E.pidx[ev], b.texact.values[ev] + w)
        obs[w] = distinct_counts(E.prev, ev + 1, [r])[0] - E.a_in(E.g[ev], ev + 1, r)
    evdf = pd.DataFrame({"i": ev, "address": b.buyer.values[ev], "pool_id": b.pool_id.values[ev], "token": b.token.values[ev],
                         "group": b.group.values[ev], "block": b.block_number.values[ev], "tx_index": b.tx_index.values[ev],
                         "ts": b.timestamp.values[ev], "tx_hash": b.tx_hash.values[ev], "tx_to": b.tx_to.values[ev],
                         "life_h": (b.age_s.values[ev] // 3600).astype(int)})
    for w in WS: evdf["obs%d" % w] = obs[w]
    evdf["age_s"] = b.age_s.values[ev]
    evdf["hbin"] = evdf.life_h
    evdf["abin"] = np.searchsorted(AGE_EDGES, evdf.age_s.values, side="right") - 1
    ntok = evdf.groupby("address").token.nunique()
    cand = ntok[ntok >= 10].index
    funnel["addresses_ge10_tokens"] = len(cand)
    ce = evdf[evdf.address.isin(cand)].sort_values("i").reset_index(drop=True)
    funnel["candidate_events"] = len(ce)
    funnel["candidate_events_life_hour0"] = int((ce.life_h == 0).sum())
    bs = s.groupby("block_number").tx_index.max() + 1   # block-size proxy (max tx_index seen in the dataset, +1)
    pidx_of = pd.Series(E.pidx, index=b.pool_id.values).groupby(level=0).first()
    init_of = pd.Series(b.init_ts.values, index=b.pool_id.values).groupby(level=0).first()
    anc_all = {}
    for bg, col, edges in [("H", "hbin", None), ("A", "abin", AGE_EDGES)]:
        # baseline "random other buyer": leave-one-out mean of other addresses' first-buy counts in the same (pool, bin)
        grp = evdf.groupby(["pool_id", col])
        for w in WS:
            sm = grp["obs%d" % w].transform("sum"); n = grp["obs%d" % w].transform("size")
            ce["bgbuy%s%d" % (bg, w)] = (np.where(n > 1, (sm - evdf["obs%d" % w]) / (n - 1).clip(lower=1), np.nan))[ce.i.map(pd.Series(np.arange(len(evdf)), index=evdf.i)).values]
        # baseline "random moment": NANCH uniform moments in the same pool and bin of pool life
        ph = ce[["pool_id", col]].drop_duplicates().reset_index(drop=True)
        lo = ph[col].values * 3600.0 if edges is None else edges[ph[col].values]
        hi = lo + 3600.0 if edges is None else edges[ph[col].values + 1]
        rng = np.random.default_rng(SEED + (0 if bg == "H" else 1))
        k = np.repeat(np.arange(len(ph)), NANCH)
        t = init_of.reindex(ph.pool_id).values[k] + lo[k] + rng.uniform(0, 1, len(k)) * (hi - lo)[k]
        blk = max_block_at_or_before(t)               # block in whose slot the moment falls
        nb = bs.reindex(blk).fillna(1).values
        thr = np.floor(rng.uniform(0, 1, len(k)) * nb).astype(np.int64)  # random position in the block: later = tx_index >= thr
        pid = pidx_of.reindex(ph.pool_id).values[k]
        l = np.searchsorted(E.key, pid * POOL_MUL + blk * 4096 + thr, side="left")
        rs = [E.r_for(pid, t_exact(blk) + w) for w in WS]
        D = distinct_counts(E.prev, l, rs)
        phk = ce[["pool_id", col]].merge(ph.reset_index(), on=["pool_id", col], how="left")["index"].values
        rows = phk[:, None] * NANCH + np.arange(NANCH)[None, :]
        gi = np.repeat(E.g[ce.i.values], NANCH)
        for j, w in enumerate(WS):
            ain = E.a_in(gi, l[rows].ravel(), rs[j][rows].ravel()).reshape(rows.shape)  # count others than A only
            av = D[j][rows] - ain
            anc_all["%s%d" % (bg, w)] = av
            anc_all["l%s" % bg] = l[rows]; anc_all["r%s%d" % (bg, w)] = rs[j][rows]  # window bounds (buy-array indices) per event x anchor
            ce["bg%s%d" % (bg, w)] = av.mean(1)
            ce["exc%s%d" % (bg, w)] = ce["obs%d" % w] - ce["bg%s%d" % (bg, w)]
            ce["excbuy%s%d" % (bg, w)] = ce["obs%d" % w] - ce["bgbuy%s%d" % (bg, w)]
        funnel["anchors_%s" % bg] = int(len(k))
    np.savez(WORK + "anchor_vals_train.npz", i=ce.i.values, **anc_all)
    ce.to_parquet(WORK + "cand_events_train.parquet")
    evdf.to_parquet(WORK + "all_first_buys_train.parquet")
    c = address_tests(ce, anc_all)
    for bg in ["H", "A"]:
        sig = (c["q%s30" % bg] < 0.05) & (c["median_exc%s30" % bg] > 0)
        funnel["%s_q30<0.05" % bg] = int((c["q%s30" % bg] < 0.05).sum())
        funnel["%s_q30<0.05_and_median_excess30>0" % bg] = int(sig.sum())
        funnel["%s_sig_and_>=10_tokens_with_positive_excess30" % bg] = int((sig & (c["tokens_pos%s30" % bg] >= 10)).sum())
        funnel["%s_sig_>=10pos_and_also_vs_random_buyer" % bg] = int((sig & (c["tokens_pos%s30" % bg] >= 10) & (c["q_sign_buy%s30" % bg] < 0.05) & (c["median_excbuy%s30" % bg] > 0)).sum())
    c.to_parquet(WORK + "candidates_stats.parquet")
    json.dump(funnel, open(WORK + "funnel_stats.json", "w"), indent=1)
    print(json.dumps(funnel, indent=1))

def sign_p(x):
    x = x[~np.isnan(x)]
    npos, nneg = int((x > 0).sum()), int((x < 0).sum()); nn = npos + nneg
    if nn == 0: return 1.0, npos, nneg
    return min(1.0, sum(math.comb(nn, k) for k in range(npos, nn + 1)) / 2 ** nn), npos, nneg

def address_tests(ce, anc_all, bgs=("H", "A")):
    rows = []
    for a, d in ce.groupby("address"):
        r = {"address": a, "tokens": d.token.nunique(), "pools": d.pool_id.nunique(), "events": len(d),
             "median_age_s": d.age_s.median(), "share_events_life_hour0": (d.life_h == 0).mean(),
             "top_tx_to": d.tx_to.value_counts().index[0], "share_top_tx_to": d.tx_to.value_counts(normalize=True).iloc[0]}
        ix = d.index.values
        for w in WS: r["median_obs%d" % w] = d["obs%d" % w].median()
        for bg in bgs:
            for w in WS:
                r["median_bg%s%d" % (bg, w)] = d["bg%s%d" % (bg, w)].median()
                r["median_exc%s%d" % (bg, w)] = d["exc%s%d" % (bg, w)].median()
                r["mean_exc%s%d" % (bg, w)] = d["exc%s%d" % (bg, w)].mean()
                v = anc_all["%s%d" % (bg, w)][ix]
                r["p%s%d" % (bg, w)], r["pmethod%s%d" % (bg, w)] = stratified_exact_p(d["obs%d" % w].values, np.column_stack([d["obs%d" % w].values, v]))
            r["tokens_pos%s30" % bg] = d.loc[d["exc%s30" % bg] > 0, "token"].nunique()
            r["median_excbuy%s30" % bg] = d["excbuy%s30" % bg].median()
            r["p_sign_buy%s30" % bg], r["npos_buy%s30" % bg], r["nneg_buy%s30" % bg] = sign_p(d["excbuy%s30" % bg].values)
        rows.append(r)
    c = pd.DataFrame(rows)
    for bg in bgs:
        for w in WS: c["q%s%d" % (bg, w)] = bh(c["p%s%d" % (bg, w)].values)
        c["q_sign_buy%s30" % bg] = bh(c["p_sign_buy%s30" % bg].values)
    return c

# ------------------------------------------------------------------------------------------------ stage funding (HyperSync)
T_TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
DAY7 = 7 * 86400
HS_BUDGET = 182  # ~115 requests were spent in probes and aborted earlier runs (scans completed there are cached)
_hs = {"n": 0, "last": 0.0}

def hs(body):
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import census_7d as K
    w = _hs["last"] + 4.2 - time.time()   # rate limit 15 req/min
    if w > 0: time.sleep(w)
    _hs["last"] = time.time(); _hs["n"] += 1
    if _hs["n"] > HS_BUDGET: raise RuntimeError("HyperSync request budget exceeded")
    return K.hs_query(body, "ct_leaders")

def hs_scan(name, lo, hi, make_body, kind, cap, drop_spam=False):
    """paginate [lo, hi); cache pages; returns (rows, reached_block, dropped_addresses)."""
    f = WORK + "hs_%s.json" % name
    if os.path.exists(f):
        d = json.load(open(f)); return d["rows"], d["reached"], d["dropped"]
    fp = f + ".partial"   # checkpoint after every request (resumable)
    if os.path.exists(fp):
        d = json.load(open(fp)); rows, cur, dropped, n = d["rows"], d["reached"], d["dropped"], d["requests"]
    else:
        rows, cur, dropped, n = [], lo, [], 0
    while cur < hi and n < cap:
        j = hs(make_body(cur, hi, dropped)); n += 1
        page = [x for dd in j["data"] for x in dd.get(kind, [])]
        rows += page
        if drop_spam and len(page) >= 500:   # one address flooding the page (self-txs etc.) -> drop it, record it
            vc = pd.Series([x["to"] for x in page]).value_counts()
            if vc.iloc[0] > 0.5 * len(page): dropped.append(vc.index[0])
        cur = j["next_block"]
        json.dump({"rows": rows, "reached": cur, "dropped": dropped, "lo": lo, "hi": hi, "requests": n}, open(fp, "w"))
        print(name, "req", n, "rows", len(rows), "block", cur, "/", hi, "dropped", len(dropped), flush=True)
    json.dump({"rows": rows, "reached": cur, "dropped": dropped, "lo": lo, "hi": hi, "requests": n}, open(f, "w"))
    return rows, cur, dropped

def get_codes(addrs):
    """eth_getCode (latest) via public Base RPC, JSON-RPC batches of 100; cached. Read-only."""
    import urllib.request
    f = WORK + "codes.json"
    have = json.load(open(f)) if os.path.exists(f) else {}
    todo = [a for a in addrs if a not in have]
    rpc_url = os.environ.get("BASE_RPC", "https://base-rpc.publicnode.com")
    for k in range(0, len(todo), 100):
        chunk = todo[k:k + 100]
        body = [{"jsonrpc": "2.0", "id": i, "method": "eth_getCode", "params": [a, "latest"]} for i, a in enumerate(chunk)]
        for attempt in range(6):
            try:
                rq = urllib.request.Request(rpc_url, json.dumps(body).encode(), {"Content-Type": "application/json", "User-Agent": "python-rpc-client"})
                out = json.load(urllib.request.urlopen(rq, timeout=60))
                for o in out: have[chunk[o["id"]]] = o["result"][:10] if "result" in o else "ERR"
                break
            except Exception as e:
                time.sleep(2 + 2 * attempt)
        json.dump(have, open(f, "w"))
    return have

def is_contract(code):
    return code not in ("0x", "ERR") and not code.startswith("0xef0100")   # EIP-7702 delegated EOAs count as EOAs

def block_at_time(t):
    return int(max_block_at_or_before(np.array([float(t)]))[0])

def known_hubs():
    r = pd.read_csv(OUT + "routers.csv")
    h = set(r.address.dropna().str.lower())
    h |= {"0x498581ff718922c3f8e6a244956af099b2652b2b", "0x0000000000000000000000000000000000000000", ZORA_HOOK,
          "0x4200000000000000000000000000000000000006", "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913",
          "0x0000000071727de22e5e9d8baf0edac6f37da032", "0x5ff137d4b0fdcd49dca30c7cf57e578a026d2789",
          "0x4337084d9e255ff0702461cf8895ce9e3b5ff108", "0x000000000022d473030f116ddee9f6b43ac78ba3"}  # +Permit2
    return h

def leader_list():
    c = pd.read_parquet(WORK + "candidates_stats.parquet")
    return sorted(c[(c.qA30 < 0.05) & (c.median_excA30 > 0) & (c.tokens_posA30 >= 10)].address)

def leader_waves(s, L, half, w):
    E = build_buys(s, half)
    ev = np.nonzero((E.prev < 0) & E.b.buyer.isin(set(L)).values)[0]
    m = wave_members(E, ev, w)
    return E, ev, m

def stage_funding():
    s = load()
    L = leader_list()
    Etr, evtr, mtr = leader_waves(s, L, "train", 120)
    Ete, evte, mte = leader_waves(s, L, "test", 30)
    memtr = sorted(set(Etr.b.buyer.values[mtr.j]) - set(L))
    memte = sorted(set(Ete.b.buyer.values[mte.j]) - set(L) - set(memtr))
    tr_lo = block_at_time(Etr.b.texact.values[evtr].min() - DAY7); tr_hi = int(Etr.b.block_number.values[evtr].max()) + 61
    te_lo = block_at_time(Ete.b.texact.values[evte].min() - DAY7); te_hi = int(Ete.b.block_number.values[evte].max()) + 1
    print("leaders", len(L), "train members", len(memtr), "test-only members", len(memte), "train range", tr_lo, tr_hi, "test range", te_lo, te_hi, flush=True)
    P = lambda a: "0x" + "0" * 24 + a[2:]
    TXF = {"transaction": ["block_number", "from", "to", "value", "hash"]}
    LOGF = {"log": ["block_number", "address", "topic1", "topic2", "data", "transaction_hash"]}
    def eth_body(addrs):
        return lambda a, b, dropped: {"from_block": a, "to_block": b, "transactions": [{"to": [x for x in addrs if x not in dropped]}], "field_selection": TXF}
    # 1. ETH to leaders (train..test)
    hs_scan("eth_to_leaders", tr_lo, te_hi, eth_body(L), "transactions", 30, True)
    # 2. ERC20 received by leaders (train range)
    hs_scan("erc20_leaders", tr_lo, tr_hi, lambda a, b, d: {"from_block": a, "to_block": b, "logs": [
        {"topics": [[T_TRANSFER], [], [P(x) for x in L]]}], "field_selection": LOGF}, "logs", 70)   # tokens received by leaders
    # 3. ETH to train wave members (train range)
    hs_scan("eth_to_train_members", tr_lo, tr_hi, eth_body(memtr), "transactions", 60, True)
    # 4. ERC20 from non-hub token senders of leaders to train members
    rows, _, _ = hs_scan("erc20_leaders", 0, 0, None, "logs", 0)
    hubs = known_hubs()
    X = pd.DataFrame(rows)
    X["frm"] = "0x" + X.topic1.str[-40:]; X["to"] = "0x" + X.topic2.str[-40:]
    xin = X[X.to.isin(set(L)) & ~X.frm.isin(hubs | set(L))]
    fan = xin.groupby("frm").to.nunique()
    codes = get_codes(sorted(fan.index))
    eoa = [x for x in fan[fan <= 50].index if not is_contract(codes.get(x, "ERR"))]   # >50-leader fan-out and contracts = hubs
    xs = sorted(set(eoa) | set(L))   # EOA token senders to leaders + leaders themselves (direct leader -> member transfers)
    print("erc20 senders to leaders", len(fan), ">50-leader fan-out", int((fan > 50).sum()),
          "contracts", sum(is_contract(codes.get(x, "ERR")) for x in fan.index), "rpc errors", sum(codes.get(x) == "ERR" for x in fan.index),
          "EOA senders used", len(eoa), flush=True)
    if xs:
        hs_scan("erc20_x_to_members", tr_lo, tr_hi, lambda a, b, d: {"from_block": a, "to_block": b, "logs": [
            {"topics": [[T_TRANSFER], [P(x) for x in xs], [P(x) for x in memtr]]}], "field_selection": LOGF}, "logs", 100)
    # 5. ETH to test-only wave members (test range)
    hs_scan("eth_to_test_members", te_lo, te_hi, eth_body(memte), "transactions", 40, True)
    print("hypersync requests this run", _hs["n"])

# ------------------------------------------------------------------------------------------------ stage final
def transfers():
    """all fetched transfers as one table: time, frm, to, kind (eth / erc20), token."""
    out = []
    for nm in ["eth_to_leaders", "eth_to_train_members", "eth_to_test_members"]:
        f = WORK + "hs_%s.json" % nm
        if not os.path.exists(f): continue
        d = pd.DataFrame(json.load(open(f))["rows"])
        if not len(d): continue
        d = d[d.value.apply(lambda x: int(x, 16) > 0) & (d["from"] != d["to"])]
        out.append(pd.DataFrame({"block": d.block_number.astype(np.int64), "frm": d["from"].str.lower(), "to": d["to"].str.lower(), "kind": "eth", "token": "ETH"}))
    for nm in ["erc20_leaders", "erc20_x_to_members"]:
        f = WORK + "hs_%s.json" % nm
        if not os.path.exists(f): continue
        d = pd.DataFrame(json.load(open(f))["rows"])
        if not len(d): continue
        d = d[d.topic2.notna() & d.topic1.notna()]
        d = d[d.data.apply(lambda x: x not in (None, "0x") and int(x[:66], 16) > 0)]
        out.append(pd.DataFrame({"block": d.block_number.astype(np.int64), "frm": "0x" + d.topic1.str[-40:].str.lower(), "to": "0x" + d.topic2.str[-40:].str.lower(), "kind": "erc20", "token": d.address.str.lower()}))
    T = pd.concat(out, ignore_index=True).drop_duplicates()
    T["t"] = t_exact(T.block.values)
    return T

def own_links(pairs, T, hubs):
    """pairs: DataFrame(e, A, m, t). Returns per pair: direct (A<->m transfer in [t-7d, t]) and common (non-hub X -> A and X -> m)."""
    pairs = pairs.reset_index(drop=True)
    pairs["pid"] = np.arange(len(pairs))
    d1 = pairs.merge(T[["frm", "to", "t"]].rename(columns={"frm": "A", "to": "m", "t": "tt"}), on=["A", "m"])
    d2 = pairs.merge(T[["frm", "to", "t"]].rename(columns={"frm": "m", "to": "A", "t": "tt"}), on=["A", "m"])
    dd = pd.concat([d1, d2])
    dd = dd[(dd.tt <= dd.t) & (dd.tt >= dd.t - DAY7)]
    direct = set(dd.pid)
    Tn = T[~T.frm.isin(hubs)]
    sm = pairs.merge(Tn[["frm", "to", "t"]].rename(columns={"to": "m", "t": "tm"}), on="m")
    sm = sm[(sm.tm <= sm.t) & (sm.tm >= sm.t - DAY7) & (sm.frm != sm.A)]
    sa = sm.merge(Tn[["frm", "to", "t"]].rename(columns={"to": "A", "t": "ta"}), on=["frm", "A"])
    sa = sa[(sa.ta <= sa.t) & (sa.ta >= sa.t - DAY7)]
    common = set(sa.pid)
    pairs["own_direct"] = pairs.pid.isin(direct); pairs["own_common"] = pairs.pid.isin(common)
    pairs["own"] = pairs.own_direct | pairs.own_common
    src = sa.groupby("pid").frm.first()
    pairs["own_common_source"] = pairs.pid.map(src)
    return pairs.drop(columns="pid")

def router_labels():
    r = pd.read_csv(OUT + "routers.csv")
    lab = dict(zip(r.address.dropna().str.lower(), r.loc[r.address.notna(), "label"] + " [" + r.loc[r.address.notna(), "category"] + "]"))
    return lab

def q(x, p): return float(np.nanpercentile(x, p)) if len(x) else np.nan

def stage_final():
    s = load()
    s_price = price_token_in_quote(s)
    spool = pd.factorize(s.pool_id)[0].astype(np.int64)
    skey_t = s.texact.values
    L = leader_list()
    hubs0 = known_hubs()
    T = transfers()
    fund_meta = {}
    for nm in ["eth_to_leaders", "erc20_leaders", "eth_to_train_members", "erc20_x_to_members", "eth_to_test_members"]:
        f = WORK + "hs_%s.json" % nm
        if os.path.exists(f):
            d = json.load(open(f)); fund_meta[nm] = {k: d[k] for k in ["lo", "hi", "reached", "requests"]} | {"rows": len(d["rows"]), "dropped_spam_addresses": d["dropped"]}
    # hubs: known contracts + senders fanning out to > HUB_FAN distinct addresses inside the fetched data
    fan = T.groupby("frm").to.nunique()
    HUB_FAN = 50
    # contracts never count as a "common source" (token distributors, launchpads, routers, fee splitters...)
    multi = sorted(fan[fan >= 2].index)
    codes = get_codes(multi)
    contracts = {x for x in multi if is_contract(codes.get(x, "ERR"))}
    # ETH distributors: global fan-out probe (hub_probe.json: tx.from in the top linking senders, first requests of the
    # train window); >= PROBE_HUB distinct recipients there -> hub (CEX / bridge / bot-platform style distributor)
    PROBE_HUB = 200
    probe = json.load(open(WORK + "hub_probe.json")) if os.path.exists(WORK + "hub_probe.json") else {"recipients": {}}
    probe_hubs = {k for k, v in probe["recipients"].items() if v >= PROBE_HUB}
    hubs = hubs0 | set(fan[fan > HUB_FAN].index) | contracts | probe_hubs
    if os.environ.get("CT_NO_PROBE_HUBS"): hubs -= probe_hubs - hubs0 - set(fan[fan > HUB_FAN].index) - contracts
    hub_tab = pd.DataFrame({"fanout_in_fetched_data": fan[fan.index.isin(hubs)]})
    hub_tab["reason"] = ["known_contract" if x in hubs0 else "fanout>%d" % HUB_FAN if fan[x] > HUB_FAN else "probe>=%d" % PROBE_HUB if x in probe_hubs else "contract" for x in hub_tab.index]
    hub_tab["probe_recipients"] = [probe["recipients"].get(x, np.nan) for x in hub_tab.index]
    hub_tab = hub_tab.sort_values("fanout_in_fetched_data", ascending=False)
    cands = pd.read_parquet(WORK + "candidates_stats.parquet")
    ce = pd.read_parquet(WORK + "cand_events_train.parquet")
    av = np.load(WORK + "anchor_vals_train.npz")
    res = {}
    for half in ["train", "test"]:
        E = build_buys(s, half)
        b = E.b
        ev = np.nonzero((E.prev < 0) & b.buyer.isin(set(L)).values)[0]
        m = wave_members(E, ev, 120)
        m["A"] = b.buyer.values[m.ev]; m["m"] = b.buyer.values[m.j]
        m["t"] = b.texact.values[m.ev]
        m["delay_s"] = b.texact.values[m.j] - b.texact.values[m.ev]
        m["delay_blocks"] = b.block_number.values[m.j] - b.block_number.values[m.ev]
        m["in30"] = m.delay_s <= 30
        if half == "test": m = m[m.in30].copy()   # funding fetched for +30 s members in test
        m = own_links(m.rename(columns={"ev": "e"}), T, hubs).rename(columns={"e": "ev"})
        res[half] = (E, ev, m)
    # ---- recompute train leader stats with own wallets removed (obs and the 20 matched anchors)
    E, ev, m = res["train"]
    b = E.b
    ce = ce.reset_index(drop=True)
    pos = pd.Series(np.arange(len(ce)), index=ce.i.values)
    own = m[m.own][["ev", "j", "m"]].copy()
    own["row"] = pos.reindex(own.ev).values
    own = own[own.row.notna()]; own["row"] = own.row.astype(int)
    own["g"] = E.g[own.j.values]
    adj = {}
    for w in WS:
        o_obs = m[m.own & (m.delay_s <= w)].groupby("ev").size()
        ce["obsX%d" % w] = ce["obs%d" % w] - o_obs.reindex(ce.i).fillna(0).values
        lA = av["lA"]; rA = av["rA%d" % w]
        sub = np.zeros_like(av["A%d" % w])
        if len(own):
            rr = own.row.values
            hit = E.a_in(np.repeat(own.g.values, NANCH), lA[rr].ravel(), rA[rr].ravel()).reshape(len(rr), NANCH)
            np.add.at(sub, rr, hit.astype(np.int64))
        adj["A%d" % w] = av["A%d" % w] - sub
        ce["bgX%d" % w] = adj["A%d" % w].mean(1)
        ce["excX%d" % w] = ce["obsX%d" % w] - ce["bgX%d" % w]
    lead_rows = []
    for a, d in ce[ce.address.isin(L)].groupby("address"):
        r = {"address": a}
        ix = d.index.values
        for w in WS:
            r["median_excess_ex_own%d" % w] = d["excX%d" % w].median()
            r["p_ex_own%d" % w], _ = stratified_exact_p(d["obsX%d" % w].values.astype(int), np.column_stack([d["obsX%d" % w].values, adj["A%d" % w][ix]]))
        r["tokens_pos_ex_own30"] = d.loc[d.excX30 > 0, "token"].nunique()
        r["median_wave30_ex_own"] = d.obsX30.median()
        lead_rows.append(r)
    lr = pd.DataFrame(lead_rows)
    # BH across all tested addresses: recomputed p for the leader candidates, original p for the rest
    allp = cands[["address", "pA30"]].merge(lr[["address", "p_ex_own30"]], on="address", how="left")
    allp["p"] = allp.p_ex_own30.fillna(allp.pA30)
    allp["q"] = bh(allp.p.values)
    lr = lr.merge(allp[["address", "q"]].rename(columns={"q": "q_ex_own30"}), on="address")
    lr["leader_after_own_exclusion"] = (lr.q_ex_own30 < 0.05) & (lr.median_excess_ex_own30 > 0) & (lr.tokens_pos_ex_own30 >= 10)
    # ---- copier cluster check (shared non-hub ETH/token funders among a leader's non-own copiers, any time in fetched range)
    Tn = T[~T.frm.isin(hubs)]
    clus = []
    for half in ["train", "test"]:
        E2, ev2, m2 = res[half]
        mm = m2[m2.in30 & ~m2.own]
        for a, d in mm.groupby("A"):
            cop = set(d.m)
            f = Tn[Tn.to.isin(cop)][["frm", "to"]].drop_duplicates()
            # union-find over copiers sharing a funder (or funding each other)
            parent = {c: c for c in cop}
            def fnd(x):
                while parent[x] != x: parent[x] = parent[parent[x]]; x = parent[x]
                return x
            for fr, g in f.groupby("frm"):
                tos = list(g.to)
                if fr in cop: tos.append(fr)
                for x in tos[1:]: parent[fnd(x)] = fnd(tos[0])
            comp = pd.Series({c: fnd(c) for c in cop})
            sizes = comp.value_counts()
            big = sizes.index[0]
            wave_share = d.m.map(comp).eq(big).mean()
            nfund = f.to.nunique()
            clus.append({"address": a, "half": half, "copiers": len(cop), "copiers_with_nonhub_funder_in_data": nfund,
                         "largest_cluster": int(sizes.iloc[0]), "largest_cluster_share_of_copiers": sizes.iloc[0] / len(cop),
                         "largest_cluster_share_of_wave_buys": wave_share, "clusters_ge2": int((sizes >= 2).sum()),
                         "top_copier_share_of_events": d.groupby("m").ev.nunique().max() / d.ev.nunique()})
    clus = pd.DataFrame(clus)
    # ---- wave description (all leader candidates; final leaders flagged)
    lab = router_labels()
    evrows = []
    for half in ["train", "test"]:
        E2, ev2, m2 = res[half]
        b2 = E2.b
        si = b2.sidx.values[ev2]
        tA = b2.texact.values[ev2]
        pA = s_price[si]
        # fill price (raw quote per raw token) of the leader's buy swap
        a0 = s.amount0_f.values[si]; a1 = s.amount1_f.values[si]; tok0 = s.tok_is0.values[si]
        fill = np.where(tok0, np.abs(a1) / np.abs(a0), np.abs(a0) / np.abs(a1))
        # pre-trade price = post price of previous swap in the pool (nan if first)
        prevsame = (si > 0) & (spool[np.maximum(si - 1, 0)] == spool[si])
        ppre = np.where(prevsame, s_price[np.maximum(si - 1, 0)], np.nan)
        # peak: max post-swap price among pool swaps after the leader's swap within +120 s
        bmax = max_block_at_or_before(tA + 120)
        skey = spool * POOL_MUL + s.block_number.values * 4096 + s.tx_index.values
        rr = np.searchsorted(skey, spool[si] * POOL_MUL + (bmax + 1) * 4096, side="left")
        Lg = np.maximum(rr - (si + 1), 0)
        peak = pA.copy(); peak_i = si.copy()
        seg = np.repeat(np.arange(len(si)), Lg)
        jj = (si + 1)[seg] + (np.arange(Lg.sum()) - np.repeat(np.cumsum(Lg) - Lg, Lg))
        if len(jj):
            dfp = pd.DataFrame({"seg": seg, "p": s_price[jj], "j": jj})
            top = dfp.sort_values(["seg", "p", "j"], ascending=[True, False, True]).drop_duplicates("seg")
            better = top.p.values > pA[top.seg.values]
            peak[top.seg.values[better]] = top.p.values[better]; peak_i[top.seg.values[better]] = top.j.values[better]
        tpeak = skey_t[peak_i]
        # leader first sell in this pool after the first buy (24 h data; Zora-hook swaps excluded)
        # token-level: a sell of the same token by the leader in any pool of the dataset (first 24 h of each pool)
        sells = s[(s.is_buy == False) & (s.sender != ZORA_HOOK)][["token", "buyer", "texact", "pool_id"]]
        sells = sells.assign(sidx=sells.index.values)
        key = pd.Series(np.arange(len(ev2)), index=b2.token.values[ev2] + "|" + b2.buyer.values[ev2])
        key = key[~key.index.duplicated()]
        sk = sells.token + "|" + sells.buyer
        sl = sells[sk.isin(key.index)].assign(k=sk[sk.isin(key.index)].map(key))
        sl = sl[sl.texact.values >= tA[sl.k.values]]
        sl = sl[(sl.texact.values > tA[sl.k.values]) | (sl.sidx.values > si[sl.k.values])].sort_values(["texact", "sidx"]).drop_duplicates("k")
        tsell = np.full(len(ev2), np.nan); tsell[sl.k.values] = sl.texact.values
        hs_ = np.full(len(ev2), "", dtype=object); hs_[sl.k.values] = s.tx_hash.values[sl.sidx.values]
        sell_rel = np.where(np.isnan(tsell), "no_sell_observed", np.where(tsell < tpeak, "before_peak", np.where(tsell <= tpeak + 2, "at_peak(<=2s after)", "after_peak")))
        mm = m2[m2.in30]
        g = mm.groupby("ev")
        ownc = mm[mm.own].groupby("ev").size()
        nonown = mm[~mm.own]
        evd = pd.DataFrame({"half": half, "leader": b2.buyer.values[ev2], "pool_id": b2.pool_id.values[ev2], "token": b2.token.values[ev2],
                            "group": b2.group.values[ev2], "period": b2.period.values[ev2], "ts": b2.timestamp.values[ev2],
                            "block": b2.block_number.values[ev2], "tx_index": b2.tx_index.values[ev2], "tx_hash": b2.tx_hash.values[ev2],
                            "leader_tx_to": b2.tx_to.values[ev2], "age_s": b2.age_s.values[ev2],
                            "wave30_all": g.size().reindex(ev2).fillna(0).astype(int).values,
                            "wave30_own_wallets": ownc.reindex(ev2).fillna(0).astype(int).values,
                            "price_post_leader_raw": pA, "leader_fill_price_raw": fill, "price_pre_leader_raw": ppre,
                            "peak_ratio_vs_post_leader": peak / pA, "peak_ratio_vs_pre_leader": peak / ppre, "peak_ratio_vs_leader_fill": peak / fill,
                            "leader_impact_post_vs_pre": pA / ppre,
                            "peak_ts_delay_s": tpeak - tA, "leader_first_sell_delay_s": tsell - tA, "leader_first_sell_tx": hs_,
                            "leader_sell_vs_peak": sell_rel, "ev": ev2})
        evd["wave30_ex_own"] = evd.wave30_all - evd.wave30_own_wallets
        if half == "train":
            x = ce.set_index("i")
            for w in WS:
                evd["obs%d" % w] = x["obs%d" % w].reindex(ev2).values; evd["bg%d" % w] = x["bgA%d" % w].reindex(ev2).values
                evd["obs_ex_own%d" % w] = x["obsX%d" % w].reindex(ev2).values; evd["bg_ex_own%d" % w] = x["bgX%d" % w].reindex(ev2).values
        evrows.append((evd, nonown.assign(router=b2.tx_to.values[nonown.j].astype(str), period=b2.period.values[nonown.ev], tx=b2.tx_hash.values[nonown.j])))
    evall = pd.concat([e for e, _ in evrows], ignore_index=True)
    cop = pd.concat([c.assign(half=h) for (_, c), h in zip(evrows, ["train", "test"])], ignore_index=True)
    cop["router_label"] = cop.router.map(lambda x: lab.get(x, "other/unlabelled") if x != "None" else "contract creation")
    pickle_out = {"lr": lr, "clus": clus, "evall": evall, "cop": cop, "hub_tab": hub_tab, "fund_meta": fund_meta, "m_train": res["train"][2], "m_test": res["test"][2]}
    pd.to_pickle(pickle_out, WORK + "final.pkl")
    write_outputs(pickle_out, cands, s)

def write_outputs(P, cands, s):
    lr, clus, evall, cop = P["lr"], P["clus"], P["evall"], P["cop"]
    rows = []
    for a, d in evall[evall.half == "train"].groupby("leader"):
        c = cop[(cop.half == "train") & (cop.A == a)]
        r = {"address": a}
        cc = cands.set_index("address").loc[a]
        r["tokens"] = int(cc.tokens); r["buys_first_per_pool"] = int(cc.events)
        r["buys_all_train"] = int(((s.half == "train") & (s.buyer == a) & (s.is_buy == True)).sum())
        for w in WS: r["median_excess%d" % w] = cc["median_excA%d" % w]
        r["p30"] = cc.pA30; r["q30"] = cc.qA30
        for w in WS: r["median_excess_ex_own%d" % w] = lr.set_index("address").loc[a, "median_excess_ex_own%d" % w]
        r["q30_ex_own"] = lr.set_index("address").loc[a, "q_ex_own30"]
        r["tokens_pos_ex_own30"] = lr.set_index("address").loc[a, "tokens_pos_ex_own30"]
        r["leader_after_own_exclusion"] = bool(lr.set_index("address").loc[a, "leader_after_own_exclusion"])
        r["robust_vs_random_other_buyer"] = bool((cc.q_sign_buyA30 < 0.05) and (cc.median_excbuyA30 > 0))
        r["median_wave30"] = d.wave30_all.median(); r["median_wave30_ex_own"] = d.wave30_ex_own.median()
        r["own_wallet_share_of_wave30"] = d.wave30_own_wallets.sum() / max(d.wave30_all.sum(), 1)
        r["copier_delay_s_median"] = c.delay_s.median(); r["copier_delay_blocks_median"] = c.delay_blocks.median()
        vc = c.router_label.value_counts(normalize=True)
        r["top_copier_routers"] = "; ".join("%s %.0f%%" % (k, 100 * v) for k, v in vc.head(3).items())
        r["price_rise_to_peak_median"] = d.peak_ratio_vs_post_leader.median() - 1
        r["price_rise_to_peak_vs_pre_leader_median"] = d.peak_ratio_vs_pre_leader.median() - 1
        r["price_rise_to_peak_vs_fill_median"] = d.peak_ratio_vs_leader_fill.median() - 1
        vs = d.leader_sell_vs_peak.value_counts(normalize=True)
        for k in ["before_peak", "at_peak(<=2s after)", "after_peak", "no_sell_observed"]: r["sell_" + k] = vs.get(k, 0.0)
        r["share_sold_within_60s"] = (d.leader_first_sell_delay_s <= 60).mean()
        r["median_first_sell_delay_s"] = d.leader_first_sell_delay_s.median()
        cl = clus[(clus.address == a) & (clus.half == "train")]
        r["copiers_train"] = int(cl.copiers.iloc[0]) if len(cl) else 0
        r["largest_copier_cluster_share"] = float(cl.largest_cluster_share_of_copiers.iloc[0]) if len(cl) else np.nan
        dt = evall[(evall.half == "test") & (evall.leader == a)]
        r["test_events"] = len(dt); r["test_median_wave30_ex_own"] = dt.wave30_ex_own.median() if len(dt) else np.nan
        rows.append(r)
    out = pd.DataFrame(rows).sort_values(["leader_after_own_exclusion", "q30_ex_own"], ascending=[False, True])
    out.to_csv(OUT + "leaders.csv", index=False)
    ev = evall.drop(columns=["ev"])
    ev.to_csv(OUT + "leader_events.csv", index=False)
    cands.to_csv(OUT + "candidates_all.csv", index=False)
    # 10 random waves for manual verification (final leaders, train, waves with >= 1 non-own copier)
    fl = set(out[out.leader_after_own_exclusion].address) or set(out.address)
    pool = evall[(evall.half == "train") & evall.leader.isin(fl) & (evall.wave30_ex_own > 0)]
    pick = pool.sample(min(10, len(pool)), random_state=SEED)
    vr = []
    for _, r in pick.iterrows():
        c = cop[(cop.half == "train") & (cop.ev == r.ev) & (cop.A == r.leader)].sort_values("j").head(5)
        d = {"pool_id": r.pool_id, "token": r.token, "leader": r.leader, "leader_tx": r.tx_hash, "leader_tx_link": "https://basescan.org/tx/" + r.tx_hash,
             "block": r.block, "wave30_ex_own": r.wave30_ex_own}
        for k, (_, x) in enumerate(c.iterrows()):
            d["copier%d_tx" % (k + 1)] = x.tx; d["copier%d_link" % (k + 1)] = "https://basescan.org/tx/" + x.tx; d["copier%d_delay_s" % (k + 1)] = round(x.delay_s, 1)
        vr.append(d)
    pd.DataFrame(vr).to_csv(OUT + "waves_to_verify.csv", index=False)
    print(out.to_string())

# ------------------------------------------------------------------------------------------------ stage report (numbers for the doc)
def stage_report():
    P = pd.read_pickle(WORK + "final.pkl")
    Ld = pd.read_csv(OUT + "leaders.csv")
    ev, cop, clus = P["evall"], P["cop"], P["clus"]
    final = set(Ld[Ld.leader_after_own_exclusion].address)
    allc = set(Ld.address)
    R = {}
    # co-buying among leader candidates: another candidate's first buy in the same pool within +-30 s
    x = ev[["half", "leader", "pool_id", "ts", "ev"]]
    j = x.merge(x, on=["half", "pool_id"])
    j = j[(j.leader_x != j.leader_y) & ((j.ts_x - j.ts_y).abs() <= 30)]
    co = j.groupby(["half", "leader_x", "ev_x"]).size().rename("n_co").reset_index()
    pre = j[(j.ev_y < j.ev_x)].groupby(["half", "leader_x", "ev_x"]).size().rename("n_pre").reset_index()  # another candidate bought EARLIER (<=30 s)
    ev = ev.merge(co.rename(columns={"leader_x": "leader", "ev_x": "ev"}), on=["half", "leader", "ev"], how="left").fillna({"n_co": 0})
    ev = ev.merge(pre.rename(columns={"leader_x": "leader", "ev_x": "ev"}), on=["half", "leader", "ev"], how="left").fillna({"n_pre": 0})
    ev["co_bought"] = ev.n_co > 0; ev["preceded"] = ev.n_pre > 0
    rows = []
    for a in sorted(final):
        d = ev[(ev.half == "train") & (ev.leader == a)]
        c = cop[(cop.half == "train") & (cop.A == a)]
        cl = clus[(clus.half == "train") & (clus.address == a)]
        rows.append({"address": a, "copiers": c.m.nunique(), "top_copier_share_of_events": c.groupby("m").ev.nunique().max() / max(d.ev.nunique(), 1),
                     "largest_cluster_share": float(cl.largest_cluster_share_of_copiers.iloc[0]) if len(cl) else np.nan,
                     "share_events_co_bought_by_other_candidate": d.co_bought.mean(),
                     "share_events_preceded_by_other_candidate": d.preceded.mean(),
                     "same_block_copier_share": (c.delay_blocks == 0).mean()})
    ext = pd.DataFrame(rows)
    Ld = Ld[[c for c in Ld.columns if c == "address" or (c not in ext.columns and not c.endswith(("_x", "_y")))]]   # idempotent re-run
    Ld = Ld.merge(ext, on="address", how="left")
    Ld.to_csv(OUT + "leaders.csv", index=False)
    F = Ld[Ld.leader_after_own_exclusion]
    R["n_final"] = len(F); R["n_final_robust_vs_random_buyer"] = int(F.robust_vs_random_other_buyer.sum())
    R["final_desc"] = F[["tokens", "median_wave30_ex_own", "copiers", "top_copier_share_of_events", "largest_cluster_share", "share_events_co_bought_by_other_candidate",
                         "share_events_preceded_by_other_candidate", "copier_delay_s_median", "price_rise_to_peak_median", "share_sold_within_60s", "sell_no_sell_observed", "own_wallet_share_of_wave30"]].describe().round(4).to_dict()
    # per period wave description for final leaders
    per = []
    for (half, period), d in ev[ev.leader.isin(final)].groupby(["half", "period"]):
        c = cop[(cop.half == half) & cop.A.isin(final) & (cop.period == period)]
        sv = d.leader_sell_vs_peak.value_counts(normalize=True)
        rt = c.router_label.value_counts(normalize=True).head(5)
        per.append({"half": half, "period": period, "events": len(d), "leaders": d.leader.nunique(),
                    "wave30_median": d.wave30_ex_own.median(), "wave30_mean": d.wave30_ex_own.mean(), "own_wallet_share": d.wave30_own_wallets.sum() / max(d.wave30_all.sum(), 1),
                    "copier_buys": len(c), "delay_s_q25": q(c.delay_s, 25), "delay_s_med": q(c.delay_s, 50), "delay_s_q75": q(c.delay_s, 75),
                    "delay_blk_q25": q(c.delay_blocks, 25), "delay_blk_med": q(c.delay_blocks, 50), "delay_blk_q75": q(c.delay_blocks, 75),
                    "same_block_share": (c.delay_blocks == 0).mean(),
                    "routers": "; ".join("%s %.1f%%" % (k, 100 * v) for k, v in rt.items()),
                    "rise_to_peak_med": d.peak_ratio_vs_post_leader.median() - 1, "rise_to_peak_q75": d.peak_ratio_vs_post_leader.quantile(.75) - 1,
                    "rise_pre_to_peak_med": d.peak_ratio_vs_pre_leader.median() - 1,
                    "peak_delay_s_med": d.peak_ts_delay_s.median(),
                    "sell_before_peak": sv.get("before_peak", 0), "sell_at_peak": sv.get("at_peak(<=2s after)", 0), "sell_after_peak": sv.get("after_peak", 0),
                    "no_sell_observed": sv.get("no_sell_observed", 0), "sold_within_60s": (d.leader_first_sell_delay_s <= 60).mean(),
                    "sold_within_120s": (d.leader_first_sell_delay_s <= 120).mean()})
    per = pd.DataFrame(per)
    per.to_csv(WORK + "report_periods.csv", index=False)
    R["periods"] = per.round(4).to_dict("records")
    # own-wallet totals
    for half in ["train", "test"]:
        m = P["m_" + half]; m = m[m.in30]
        R["own_" + half] = {"pairs": len(m), "own": int(m.own.sum()), "direct": int(m.own_direct.sum()), "common": int(m.own_common.sum()),
                            "share": float(m.own.mean()), "events": int(m.ev.nunique()), "events_with_own": int(m[m.own].ev.nunique())}
    R["hub_reasons"] = P["hub_tab"].reason.value_counts().to_dict()
    R["fund_meta"] = P["fund_meta"]
    R["clusters_final_train"] = clus[(clus.half == "train") & clus.address.isin(final)][["copiers", "largest_cluster_share_of_copiers", "largest_cluster_share_of_wave_buys", "clusters_ge2"]].describe().round(3).to_dict()
    R["clusters_final_test"] = clus[(clus.half == "test") & clus.address.isin(final)][["copiers", "largest_cluster_share_of_copiers", "largest_cluster_share_of_wave_buys", "clusters_ge2"]].describe().round(3).to_dict()
    json.dump(R, open(WORK + "report.json", "w"), indent=1, default=float)
    pd.set_option("display.width", 250); pd.set_option("display.max_columns", 40)
    print(per.T.to_string())
    print(json.dumps({k: v for k, v in R.items() if k not in ("periods",)}, indent=1, default=float)[:6000])

if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--stage", required=True)
    a = ap.parse_args()
    {"stats": stage_stats, "funding": stage_funding, "final": stage_final, "report": stage_report}[a.stage]()
