"""Copy-trade backtest (step 4). READ-ONLY: local parquet only, no transactions, no network.

Strategy: copy a leader's first buy in a pool D seconds later (D = 1/3/10 s -> blocks), stake USD 200 in the pool's quote,
exit by rule A (leader's first sell -> next block), B (buys in last 10 s <= pool background at same age bin),
C60 / C300 (fixed hold). Execution model = "resim" from scripts/step3_sim.py: tick map rebuilt from ModifyLiquidity,
our buy inserted, every later historical swap re-executed exact-in with its historical input and Swap.fee on the
modified pool, our sell executed on the modified pool. Fees/hook fees/gas as in step3_sim.

Stages (python3 scripts/ct_sim.py <stage>):
  prep    : per-pool event cache for all leader-event pools (scratchpad/ct_sim/ev.pkl)
  train   : all train events, full grid -> sim_trades_train.csv, sim_train_grid.csv, chosen params json
  test    : test ONCE with fixed params (all cells computed in the same single run; refuses to rerun)
  summary : sim_summary.csv
  sanity  : hand traces + entry-buy check vs historical buy -> scratchpad/ct_sim/sanity.txt
"""
import bisect, glob, json, math, os, pickle, sys, time
import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import step3_sim as S3  # reuse: TickMap (exact swap loop), sqrt_at_tick, Ctx, pdir_at, combine, hook_cut, gas_params, constants
from step3_sim import TickMap, Ctx, DYN, ZORA_HOOK, Q96

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
OUT = os.path.join(ROOT, "data", "copytrade")
SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad"
CACHE = os.path.join(SCR, "ct_sim")
SW24 = os.path.join(SCR, "copytrade", "swaps24h.parquet")
D1 = os.path.join(SCR, "step1")
os.makedirs(CACHE, exist_ok=True)

B0 = 53556128            # first block of the 0.2 s period
T_GEN = 1686789347       # t = T_GEN + 2 b for b < B0
DS = (1, 3, 10)
VARIANTS = ("start", "end")
RULES = ("A", "B", "C60", "C300")
HORIZON = 86400
STAKE_USD = 200.0
WIN_B = 10.0
AGE_EDGES = [0, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 3600] + [3600 * h for h in range(2, 25)]


def bt(b):
    """exact block time (s)."""
    return T_GEN + 2 * b if b < B0 else T_GEN + 2 * B0 + 0.2 * (b - B0)


def bt_arr(b):
    b = np.asarray(b, dtype=np.float64)
    return np.where(b < B0, T_GEN + 2 * b, T_GEN + 2 * B0 + 0.2 * (b - B0))


def block_at_or_after(t):
    """first block whose exact time >= t."""
    t2 = T_GEN + 2 * B0
    if t < t2: return int(math.ceil((t - T_GEN) / 2 - 1e-9))
    return B0 + int(math.ceil((t - t2) / 0.2 - 1e-6))


def delay_blocks(D, period):
    return -(-D // 2) if period == "2s" else D * 5   # ceil(D/2) ; ceil(D/0.2) = 5D exactly


# =============================================================== prep
def stage_prep():
    E = pd.read_csv(os.path.join(OUT, "leader_events.csv"))
    ids = set(E.pool_id)
    P = pd.read_parquet(os.path.join(D1, "pools.parquet"))
    P = P[P.pool_id.isin(ids)]
    init_t = {r.pool_id: bt(int(r.block)) for r in P.itertuples()}
    cols = ["pool_id", "block_number", "log_index", "timestamp", "sender", "amount0", "amount1", "sqrtPriceX96", "liquidity",
            "tick", "fee", "tx_from", "is_buy", "tx_hash", "base_fee_per_gas", "tx_index"]
    sw = pd.read_parquet(SW24, columns=cols)
    # global block -> base fee (all pools in swaps24h)
    bf = sw.groupby("block_number").base_fee_per_gas.median().sort_index()
    sells = set(E.leader_first_sell_tx.dropna())
    sell_blk = sw[sw.tx_hash.isin(sells)].groupby("tx_hash").agg(block=("block_number", "min"), txi=("tx_index", "min"))
    sw = sw[sw.pool_id.isin(ids)].sort_values(["pool_id", "block_number", "log_index"])
    ml = pd.concat([pd.read_parquet(f, columns=["pool_id", "block_number", "log_index", "timestamp", "sender", "tickLower", "tickUpper",
                                                "liquidityDelta"]) for f in sorted(glob.glob(os.path.join(D1, "modliq", "*.parquet")))])
    ml = ml[ml.pool_id.isin(ids)]
    ml = ml[bt_arr(ml.block_number.values) - ml.pool_id.map(init_t).values < HORIZON].sort_values(["pool_id", "block_number", "log_index"])
    pf = pd.concat([pd.read_parquet(f) for f in glob.glob(os.path.join(D1, "pf", "*.parquet"))])
    pf = pf[pf.pool_id.isin(ids)]
    ev = {}
    swg = {k: g for k, g in sw.groupby("pool_id", sort=False)}
    mlg = {k: g for k, g in ml.groupby("pool_id", sort=False)}
    pfg = {k: g for k, g in pf.groupby("pool_id")}
    for pid in ids:
        g = swg.get(pid)
        s_ = [] if g is None else list(zip(g.block_number, g.log_index, g.timestamp, g.sender, g.amount0, g.amount1, g.sqrtPriceX96,
                                            g.liquidity, g.tick, g.fee, g.tx_from, g.is_buy.fillna(False).astype(bool), g.tx_hash, g.tx_index))
        m = mlg.get(pid)
        m_ = [] if m is None else list(zip(m.block_number, m.log_index, m.timestamp, m.sender, m.tickLower, m.tickUpper, m.liquidityDelta))
        f = pfg.get(pid)
        f_ = [] if f is None else sorted(zip(f.block_number, f.log_index, f.timestamp, f.protocolFee))
        ev[pid] = (s_, m_, f_)
    pickle.dump(dict(ev=ev, pools=P.to_dict("records"), bf=(bf.index.values.astype(np.int64), bf.values.astype(np.float64)),
                     sell_blk={h: (int(r.block), int(r.txi)) for h, r in sell_blk.iterrows()}),
                open(os.path.join(CACHE, "ev.pkl"), "wb"))
    print("prep pools", len(ev), "swaps", len(sw), "modliq", len(ml), "pf", len(pf), "sell tx found", len(sell_blk), "of", len(sells), flush=True)


# =============================================================== fees
def fee_for(ctx, swaps, pf, block, z41):
    """(swapFee pips, lpFee pips, source) for OUR trade at the start of `block` in direction z41."""
    if ctx.fee_key != DYN:
        lp = ctx.fee_key
        v = 0
        for b, l, t, f in pf:
            if b < block: v = f
            else: break
        p = (v & 0xFFF) if z41 else (v >> 12)
        return S3.combine(p, lp), lp, "static"
    fc = _G.get("cur_fee")
    if fc is None or fc[0] is not swaps:
        cand = [e for e in swaps if e[3] != ZORA_HOOK]
        lists = {}
        for z in (True, False):
            same = [e for e in cand if (int(e[4]) < 0) == z]
            lists[z] = (same, [e[0] for e in same])
        lists["any"] = (cand, [e[0] for e in cand])
        fc = _G["cur_fee"] = (swaps, lists)
    for key, lab in ((z41, "same_dir"), ("any", "any_dir")):
        pool_, blks = fc[1][key]
        i = bisect.bisect_left(blks, block)
        after = i < len(pool_)
        e = pool_[i] if after else (pool_[-1] if pool_ else None)
        if e is not None:
            swf = int(e[9]); p = S3.pdir_at(pf, e[0], e[1], int(e[4]) < 0)
            lp = (swf - p) * 10 ** 6 // (10 ** 6 - p) if p else swf
            nxt = "same_block" if (after and e[0] == block) else ("next" if after else "prev")
            return swf, lp, "observed_%s_%s" % (lab, nxt)
    if ctx.group == "zora_0469": return 10000, 10000, "default_zora_1pct"
    if ctx.group == "doppler_bdf9": return 7000, 7000, "default_doppler_0.7pct"
    if ctx.group == "clanker_v41": return 10000, 10000, "default_clanker_1pct_assumed"
    return None, None, "unknown"


# =============================================================== background for rule B
def background(buy_age):
    """bg[bin] = E over anchor a ~ U[lo,hi) of #buys with age in [a-10, a) (exact expectation of the random-anchor count)."""
    t = np.asarray(buy_age, dtype=np.float64)
    out = []
    for lo, hi in zip(AGE_EDGES[:-1], AGE_EDGES[1:]):
        ov = np.clip(np.minimum(hi, t + WIN_B) - np.maximum(lo, t), 0, None)
        out.append(float(ov.sum()) / (hi - lo))
    return np.array(out)


def bin_of(age):
    return np.clip(np.searchsorted(AGE_EDGES, age, side="right") - 1, 0, len(AGE_EDGES) - 2)


def rule_b_block(entry_block, last_block, buy_t, bg, t_init):
    """first block b > entry_block (b <= last_block) whose start time c has #buys in [c-10, c) <= bg(bin(age c)). None if never."""
    start = entry_block + 1
    for span in (600, None):
        hi = last_block if span is None else min(last_block, start + span - 1)
        if hi < start: return None
        bl = np.arange(start, hi + 1)
        c = bt_arr(bl)
        n = np.searchsorted(buy_t, c, side="left") - np.searchsorted(buy_t, c - WIN_B - 1e-9, side="left")
        ok = n <= bg[bin_of(c - t_init)] + 1e-12
        if ok.any(): return int(bl[np.argmax(ok)])
        start = hi + 1
    return None


# =============================================================== core simulation
_G = {}


def gas_wei(block, kind):
    bfb, bfv = _G["bf"]
    i = int(np.searchsorted(bfb, block)); cand = [j for j in (i - 1, i) if 0 <= j < len(bfb)]
    j = min(cand, key=lambda j: abs(bfb[j] - block)); b = bfv[j]
    g = _G["gas"]
    return g[kind]["gas_used_median"] * (b + g["priority_median_wei"]) + g[kind]["l1_fee_median_wei"], b


def eu(t):
    return _G["ethusd"].get(int(t) // 3600 * 3600, np.nan)


def sim_event(pool, evp, evr, D, variant, trace=None):
    """one (leader event, D, variant) -> list of trade rows (one per rule)."""
    ctx = Ctx(pool)
    swaps, mods, pf = evp
    t_init = bt(int(pool["block"]))
    lb = int(evr["block"]); period = evr["period"]
    eb = lb + delay_blocks(D, period)
    ce = _G.get("cur_events")
    if ce is None or ce[0] is not swaps:
        ce = _G["cur_events"] = (swaps, sorted([(e[0], e[1], 1, e) for e in swaps] + [(e[0], e[1], 0, e) for e in mods], key=lambda x: (x[0], x[1])))
    events = ce[1]
    end_t = t_init + HORIZON
    last_block = max(e[0] for e in swaps) if swaps else lb   # last swap block in 24 h data
    base = dict(half=evr["half"], leader=evr["leader"], pool_id=ctx.pid, group=ctx.group, period=period, quote=ctx.quote,
                in_strict=evr["in_strict"], D=D, variant=variant, leader_block=lb, entry_block=eb, entry_ts=bt(eb),
                entry_age_s=bt(eb) - t_init)
    rows = []

    def fail(st):
        return [dict(base, rule=r, status=st) for r in RULES]
    if bt(eb) >= end_t:
        return fail("excluded_entry_after_24h")
    # ---- state at entry (historical); verify map L vs Swap.liquidity
    tm = TickMap(); s, tick = ctx.s0, ctx.tick0; i = 0; nchk = nbad = 0
    lim = (lambda b: b < eb) if variant == "start" else (lambda b: b <= eb)
    while i < len(events) and lim(events[i][0]):
        e = events[i][3]
        if events[i][2] == 0: tm.modify(int(e[4]), int(e[5]), int(e[6]))
        else:
            s, tick = int(e[6]), int(e[8]); nchk += 1; nbad += tm.active_L(tick) != int(e[7])
        i += 1
    i0 = i
    base.update(n_L_checks=nchk, n_L_mismatch=nbad)
    eth_e = eu(bt(eb))
    stake = int(200e6) if ctx.qunit == "USDC" else int(STAKE_USD / eth_e * 1e18)
    z_buy = ctx.buy_z41()
    swf_b, lp_b, src_b = fee_for(ctx, swaps, pf, eb, z_buy)
    if swf_b is None: return fail("excluded_fee_unknown")
    hc_in = S3.hook_cut(ctx, lp_b, bt(eb), "buy_in"); hc_out = S3.hook_cut(ctx, lp_b, bt(eb), "buy_out")
    amt_in = stake - int(stake * hc_in)
    L = tm.active_L(tick)
    P_before = ctx.P(s)
    s_post, used, tok_out, fee_b, filled, _, tick_post, _ = tm.swap_exact_in(s, tick, L, amt_in, z_buy, swf_b)
    tok = tok_out - int(tok_out * hc_out)
    if not filled or tok <= 0: return fail("not_enterable_buy_unfilled")
    g_in, bf_in = gas_wei(eb, "buy")
    base.update(eth_usd_entry=eth_e, stake_quote=stake / 10 ** ctx.qdec, tokens=tok / 10 ** ctx.tdec, buy_fee_pips=swf_b,
                buy_fee_source=src_b, hook_cut_buy=hc_in + hc_out, P_before=P_before, P_after_buy=ctx.P(s_post),
                buy_impact_pct=100 * (ctx.P(s_post) / P_before - 1), avg_buy_price=(stake / 10 ** ctx.qdec) / (tok / 10 ** ctx.tdec),
                base_fee_entry=bf_in)
    buy_fees_q = fee_b + stake * hc_in + (stake * hc_out)  # LP+protocol fee (quote input) + hook cut; Rehype token cut valued at avg buy price
    if trace is not None:
        trace.append("entry block %d (leader %d + %d), t=%.1f age %.1fs; pre-buy sqrtP %d tick %d L %d P %.6g; stake %d raw (%.6g %s, eth_usd %.2f);"
                     " fee %s pips (%s), hook cut in %.5f out %.5f; amt_in %d; token out %d -> recv %d; post sqrtP %d P %.6g (impact %.3f%%)"
                     % (eb, lb, eb - lb, bt(eb), bt(eb) - t_init, s, tick, L, P_before, stake, stake / 10 ** ctx.qdec, ctx.qunit, eth_e,
                        swf_b, src_b, hc_in, hc_out, amt_in, tok_out, tok, s_post, ctx.P(s_post), base["buy_impact_pct"]))
    # ---- exit blocks per rule
    ex = {}
    st = evr.get("sell_blk")
    if st is None:
        ex["A"] = (None, "end_of_data_leader_sell_tx_not_in_data" if isinstance(evr.get("leader_first_sell_tx"), str) else "end_of_data_no_leader_sell")
    else:
        sb_, stx = st
        pre = (sb_ < eb) or (variant == "end" and sb_ == eb)
        xb = eb + 1 if pre else sb_ + 1
        flag = "leader_sold_before_entry" if pre else "fired"
        ex["A"] = (None, "end_of_data_leader_sell_after_24h") if bt(xb) >= end_t else (xb, flag)
    bb = rule_b_block(eb, block_at_or_after(end_t) - 1, _G["cur_buy_t"], _G["cur_bg"], t_init)
    ex["B"] = (bb, "fired") if bb is not None else (None, "end_of_data_B_not_fired")
    for r, h in (("C60", 60), ("C300", 300)):
        xb = block_at_or_after(bt(eb) + h)
        ex[r] = (xb, "fired") if bt(xb) < end_t else (None, "end_of_data_C_beyond_24h")
    order = sorted([(xb if xb is not None else 10 ** 12, r) for r, (xb, _) in ex.items()])
    # ---- resim forward
    ss, stk = s_post, tick_post
    k = 0; j = i0; nre = 0

    def do_exit(rule, xb):
        swf_s, lp_s, src_s = fee_for(ctx, swaps, pf, xb if xb is not None else last_block + 1, not z_buy)
        Lx = tm.active_L(stk)
        s2, usedq, outq, fee_s, filled_s, _, _, _ = tm.swap_exact_in(ss, stk, Lx, tok, not z_buy, swf_s)
        t_x = bt(xb) if xb is not None else bt(last_block)
        xb_eff = xb if xb is not None else last_block
        hcs = S3.hook_cut(ctx, lp_s, t_x, "sell_out")
        proceeds = outq - int(outq * hcs)
        g_out, bf_out = gas_wei(xb_eff, "sell")
        gas_tot = g_in + g_out
        gas_q = gas_tot if ctx.qunit == "ETH" else gas_tot / 1e18 * eth_e * 1e6
        res = proceeds - stake - gas_q
        fees_q = buy_fees_q + (fee_s * outq / max(usedq - fee_s, 1)) + outq * hcs  # sell LP fee (token input) valued at our avg sell price
        usd = (1.0 if ctx.qunit == "USDC" else eth_e)
        row = dict(base, rule=rule, status="entered", exit_reason=ex[rule][1], exit_block=xb_eff, exit_ts=t_x, hold_s=t_x - bt(eb),
                   P_exit_pre=ctx.P(ss), sell_fee_pips=swf_s, sell_fee_source=src_s, hook_cut_sell=hcs, sell_filled=filled_s,
                   proceeds_quote=proceeds / 10 ** ctx.qdec, fees_quote_approx=fees_q / 10 ** ctx.qdec, fees_usd_approx=fees_q / 10 ** ctx.qdec * usd,
                   gas_quote=gas_q / 10 ** ctx.qdec, gas_usd=gas_q / 10 ** ctx.qdec * usd, base_fee_exit=bf_out,
                   result_quote=res / 10 ** ctx.qdec, result_usd=res / 10 ** ctx.qdec * usd, result_pct=100 * res / stake, n_resim_swaps=nre)
        rows.append(row)
        if trace is not None:
            trace.append("exit %s at block %s (%s) t=+%.1fs after %d re-executed swaps: pre-sell sqrtP %d tick %d L %d P %.6g; sell %d tokens fee %s (%s)"
                         " -> out %d, hook cut %.5f -> proceeds %d (%.6g); gas %.6g quote; fees(approx) %.6g; result %.6g quote = %.3f%% = USD %.4f"
                         % (rule, xb_eff, ex[rule][1], t_x - bt(eb), nre, ss, stk, Lx, ctx.P(ss), tok, swf_s, src_s, outq, hcs, proceeds,
                            proceeds / 10 ** ctx.qdec, gas_q / 10 ** ctx.qdec, fees_q / 10 ** ctx.qdec, res / 10 ** ctx.qdec, row["result_pct"], row["result_usd"]))

    while k < len(order):
        xb, r = order[k]
        if j < len(events) and events[j][0] < xb:
            kind, e = events[j][2], events[j][3]
            if kind == 0: tm.modify(int(e[4]), int(e[5]), int(e[6]))
            else:
                a0 = int(e[4]); z41 = a0 < 0
                gross = -a0 if z41 else -int(e[5])
                if gross > 0:
                    ss, _, _, _, _, _, stk, _ = tm.swap_exact_in(ss, stk, tm.active_L(stk), gross, z41, int(e[9]))
                    nre += 1
                    if trace is not None and nre <= 3:
                        trace.append("   resim swap #%d block %d log %d: hist in %d z41=%s fee %d -> sim sqrtP %d (hist %s)" % (nre, e[0], e[1], gross, z41, int(e[9]), ss, e[6]))
            j += 1
        else:
            do_exit(r, xb if xb < 10 ** 12 else None); k += 1
    return rows


def _work(pid):
    pool = _G["pools"][pid]; evp = _G["ev"][pid]
    swaps = evp[0]; t_init = bt(int(pool["block"]))
    init_tx = pool["tx_hash"]
    buys = [bt(e[0]) for e in swaps if e[11] and e[3] != ZORA_HOOK and e[12] != init_tx]
    _G["cur_buy_t"] = np.array(sorted(buys)); _G["cur_bg"] = background(np.array(buys) - t_init)
    out = []
    for evr in _G["byp"][pid]:
        for D in DS:
            for v in VARIANTS:
                try:
                    out += sim_event(pool, evp, evr, D, v)
                except Exception as ex_:
                    out += [dict(half=evr["half"], leader=evr["leader"], pool_id=pid, D=D, variant=v, rule=r, status="error:" + repr(ex_)[:150]) for r in RULES]
    return out


def setup():
    C = pickle.load(open(os.path.join(CACHE, "ev.pkl"), "rb"))
    _G["ev"] = C["ev"]; _G["bf"] = C["bf"]
    _G["pools"] = {r["pool_id"]: r for r in C["pools"]}
    _G["gas"] = S3.gas_params(); _G["ethusd"] = S3.load_ethusd()
    L = pd.read_csv(os.path.join(OUT, "leaders.csv"))
    F = set(L[L.leader_after_own_exclusion == True].address)
    St = set(L[(L.leader_after_own_exclusion == True) & (L.robust_vs_random_other_buyer == True)].address)
    E = pd.read_csv(os.path.join(OUT, "leader_events.csv"))
    n_all = len(E)
    E = E[E.leader.isin(F)].copy()
    E["in_strict"] = E.leader.isin(St)
    E["sell_blk"] = E.leader_first_sell_tx.map(lambda h: C["sell_blk"].get(h) if isinstance(h, str) else None)
    return E, n_all, len(F), len(St), C


def run(half):
    from multiprocessing import Pool
    E, n_all, nF, nS, C = setup()
    E = E[E.half == half]
    pools = _G["pools"]
    excl = []
    keep = []
    for r in E.to_dict("records"):
        p = pools.get(r["pool_id"])
        reason = None
        if p is None: reason = "pool_not_in_pools_table"
        elif p["quote"] not in ("ETH", "WETH", "USDC"): reason = "quote_ambiguous(%s)" % p["quote"]
        elif p["decimals1"] != p["decimals1"]: reason = "decimals_null"
        (excl if reason else keep).append(dict(r, excl=reason) if reason else r)
    byp = {}
    for r in keep: byp.setdefault(r["pool_id"], []).append(r)
    _G["byp"] = byp
    print(half, "events (formal leaders)", len(E), "excluded pre-sim", len(excl), "pools", len(byp), flush=True)
    rows = []; t0 = time.time()
    ids = sorted(byp, key=lambda p: -len(_G["ev"][p][0]) * len(byp[p]))
    with Pool(4) as pool:
        for k, res in enumerate(pool.imap_unordered(_work, ids, chunksize=1)):
            rows += res
            if k % 100 == 0: print(half, k, len(ids), round(time.time() - t0), flush=True)
    df = pd.DataFrame(rows)
    ex = pd.DataFrame(excl)
    return df, ex


def dedup_mask(df):
    """first leader event per pool (by leader block, tx_index) within each leader set -> columns dedup_formal, dedup_strict."""
    E = pd.read_csv(os.path.join(OUT, "leader_events.csv"))[["leader", "pool_id", "block", "tx_index"]]
    k = df[["leader", "pool_id"]].drop_duplicates().merge(E, on=["leader", "pool_id"], how="left")
    k = k.sort_values(["pool_id", "block", "tx_index", "leader"])
    first_f = set(map(tuple, k.drop_duplicates("pool_id")[["leader", "pool_id"]].values))
    ks = k[k.leader.isin(set(df[df.in_strict == True].leader))]
    first_s = set(map(tuple, ks.drop_duplicates("pool_id")[["leader", "pool_id"]].values))
    lp = list(zip(df.leader, df.pool_id))
    df["dedup_formal"] = [x in first_f for x in lp]
    df["dedup_strict"] = [x in first_s for x in lp]
    return df


def metrics(y):
    e = y[y.status == "entered"]
    top5 = e.sort_values("result_usd", ascending=False).head(5)
    byl = e.groupby("leader").result_usd.sum().sort_values(ascending=False)
    top3 = byl.head(3); top2 = byl.head(2)
    s = e.result_usd.sum()
    return dict(n_events=y[["leader", "pool_id"]].drop_duplicates().shape[0], n_trades=len(e),
                n_not_enterable=int(y.status.str.startswith("not_enterable").sum()),
                n_excluded_other=int((~y.status.str.startswith("not_enterable") & (y.status != "entered")).sum()),
                n_end_of_data=int(e.exit_reason.str.startswith("end_of_data").sum()) if len(e) else 0,
                n_leader_sold_before_entry=int((e.exit_reason == "leader_sold_before_entry").sum()) if len(e) else 0,
                n_leaders=e.leader.nunique(), sum_usd=s, mean_pct=e.result_pct.mean(), median_pct=e.result_pct.median(),
                share_pos=(e.result_usd > 0).mean() if len(e) else np.nan,
                sum_without_top5_trades=s - top5.result_usd.sum(), sum_without_top3_leaders=s - top3.sum(),
                sum_without_top2_leaders=s - top2.sum(), top3_leaders=";".join("%s:%.0f" % (a[:10], v) for a, v in top3.items()),
                sum_usd_excl_buy_impact_gt100pct=e[e.buy_impact_pct <= 100].result_usd.sum(),
                n_buy_impact_gt100pct=int((e.buy_impact_pct > 100).sum()),
                sum_fees_usd=e.fees_usd_approx.sum() if len(e) else 0.0, sum_gas_usd=e.gas_usd.sum() if len(e) else 0.0)


def cells(df, extra_keys=()):
    rows = []
    for ls in ("formal", "strict"):
        a = df if ls == "formal" else df[df.in_strict == True]
        for dd in (False, True):
            b = a[a["dedup_" + ls]] if dd else a
            for key, y in b.groupby(list(extra_keys) + ["D", "rule", "variant"]):
                key = key if isinstance(key, tuple) else (key,)
                rows.append(dict(dict(zip(list(extra_keys) + ["D", "rule", "variant"], key)), leader_set=ls, dedup_one_per_pool=dd, **metrics(y)))
    return pd.DataFrame(rows)


TRADE_COLS = ["half", "leader", "in_strict", "pool_id", "group", "period", "quote", "D", "variant", "rule", "status", "leader_block", "entry_block",
              "entry_ts", "entry_age_s", "stake_quote", "eth_usd_entry", "tokens", "avg_buy_price", "buy_impact_pct", "buy_fee_pips", "buy_fee_source",
              "hook_cut_buy", "exit_reason", "exit_block", "exit_ts", "hold_s", "sell_fee_pips", "sell_fee_source", "hook_cut_sell", "sell_filled",
              "proceeds_quote", "fees_quote_approx", "fees_usd_approx", "gas_quote", "gas_usd", "result_quote", "result_usd", "result_pct",
              "dedup_formal", "dedup_strict", "n_resim_swaps", "n_L_checks", "n_L_mismatch"]


def stage_train():
    df, ex = run("train")
    errs = df[df.status.str.startswith("error")]
    print("errors", len(errs), errs.status.head(3).tolist(), flush=True)
    df = dedup_mask(df)
    df.to_parquet(os.path.join(CACHE, "train_all.parquet"))
    df[[c for c in TRADE_COLS if c in df.columns]].to_csv(os.path.join(OUT, "sim_trades_train.csv"), index=False)
    ex.to_csv(os.path.join(CACHE, "excluded_train.csv"), index=False)
    G = cells(df)
    G.to_csv(os.path.join(OUT, "sim_train_grid.csv"), index=False)
    # selection: start-of-block, independent events; criterion = max sum USD without top-5 trades (robust to outliers)
    cand = G[(G.variant == "start") & (~G.dedup_one_per_pool)].sort_values(["sum_without_top5_trades", "sum_usd"], ascending=False)
    b = cand.iloc[0]
    ch = dict(leader_set=b.leader_set, D=int(b.D), rule=b.rule, variant="start", dedup_one_per_pool=False,
              criterion="max train sum_usd without top-5 trades (variant start, independent events)",
              train_sum_usd=float(b.sum_usd), train_sum_without_top5=float(b.sum_without_top5_trades),
              by_sum_usd=cand.sort_values("sum_usd", ascending=False).iloc[0][["leader_set", "D", "rule"]].astype(str).to_dict())
    json.dump(ch, open(os.path.join(OUT, "sim_chosen_params.json"), "w"), indent=1)
    pd.set_option("display.width", 250)
    print(G[~G.dedup_one_per_pool & (G.variant == "start")].drop(columns=["top3_leaders"]).to_string())
    print("CHOSEN", ch, flush=True)


def stage_test():
    f = os.path.join(CACHE, "test_all.parquet")
    if os.path.exists(f): raise SystemExit("test already computed once; refusing to recompute")
    assert os.path.exists(os.path.join(OUT, "sim_chosen_params.json")), "run train first"
    df, ex = run("test")
    print("errors", int(df.status.str.startswith("error").sum()), flush=True)
    df = dedup_mask(df)
    df.to_parquet(f)
    df[[c for c in TRADE_COLS if c in df.columns]].to_csv(os.path.join(OUT, "sim_trades_test.csv"), index=False)
    ex.to_csv(os.path.join(CACHE, "excluded_test.csv"), index=False)


def stage_summary():
    tr = pd.read_parquet(os.path.join(CACHE, "train_all.parquet")); te = pd.read_parquet(os.path.join(CACHE, "test_all.parquet"))
    tr["sample"] = "train_2s"; te["sample"] = "test_" + te.period
    al = pd.concat([tr, te.assign(sample="test_all")])
    al = pd.concat([al, te], ignore_index=True)
    Sm = cells(al, extra_keys=("sample",))
    ch = json.load(open(os.path.join(OUT, "sim_chosen_params.json")))
    Sm["chosen"] = (Sm.leader_set == ch["leader_set"]) & (Sm.D == ch["D"]) & (Sm.rule == ch["rule"]) & (Sm.variant == "start") & (~Sm.dedup_one_per_pool)
    Sm["all_plus_from_1_2_leaders"] = (Sm.sum_usd > 0) & (Sm.sum_without_top2_leaders <= 0)
    Sm["STOP_cell"] = (Sm.D >= 3) & Sm["sample"].str.startswith("test") & ((Sm.sum_usd < 0) | Sm.all_plus_from_1_2_leaders)
    Sm.to_csv(os.path.join(OUT, "sim_summary.csv"), index=False)
    pd.set_option("display.width", 300); pd.set_option("display.max_rows", 500)
    m = Sm[(Sm.variant == "start") & (~Sm.dedup_one_per_pool)]
    print(m[["sample", "leader_set", "D", "rule", "n_trades", "sum_usd", "median_pct", "share_pos", "sum_without_top5_trades",
             "sum_without_top3_leaders", "sum_without_top2_leaders", "n_end_of_data", "STOP_cell"]].sort_values(["leader_set", "D", "rule", "sample"]).to_string())


def stage_sanity():
    out = []
    def pr(*a):
        line = " ".join(str(x) for x in a); print(line, flush=True); out.append(line)
    E, n_all, nF, nS, C = setup()
    tr = pd.read_parquet(os.path.join(CACHE, "train_all.parquet"))
    pr("events in file", n_all, "formal leaders", nF, "strict", nS)
    pr("pre-entry tick-map active L vs Swap.liquidity: checks %d mismatches %d (all trades, train)" % (tr.n_L_checks.sum(), tr.n_L_mismatch.sum()))
    e = tr[(tr.status == "entered") & (tr.variant == "start")]
    picks = [e[(e.rule == "A") & (e.exit_reason == "fired") & (e.D == 3)].sort_values("n_resim_swaps").iloc[len(e[(e.rule == "A") & (e.exit_reason == "fired") & (e.D == 3)]) // 2],
             e[(e.rule == "C300") & (e.D == 3) & (e.group == "no_hook") & (e.buy_impact_pct < 100)].sort_values("result_usd").iloc[-1]]
    for p in picks:
        evr = E[(E.leader == p.leader) & (E.pool_id == p.pool_id)].iloc[0].to_dict()
        pool = _G["pools"][p.pool_id]; evp = _G["ev"][p.pool_id]
        swaps = evp[0]; t_init = bt(int(pool["block"]))
        buys = [bt(x[0]) for x in swaps if x[11] and x[3] != ZORA_HOOK and x[12] != pool["tx_hash"]]
        _G["cur_buy_t"] = np.array(sorted(buys)); _G["cur_bg"] = background(np.array(buys) - t_init)
        trc = []; ctx0 = Ctx(pool)
        rows = sim_event(pool, evp, evr, int(p.D), "start", trace=trc)
        pr("=== HAND TRACE leader %s pool %s group %s quote %s fee_key %s; leader block %d tx %s; D=%d s" %
           (p.leader, p.pool_id, pool["group"], pool["quote"], pool["fee"], evr["block"], evr["tx_hash"], p.D))
        pr("   background bg per age bin (buys per 10 s):", np.round(_G["cur_bg"], 3).tolist())
        for line in trc: pr("  ", line)
        for r in rows:
            hs = [x for x in swaps if x[0] < r.get("exit_block", 0)]
            if hs: pr("   rule %s: historical (no-us) price before exit block %.6g vs resim pre-sell %.6g; historical price before entry %.6g" % (
                r["rule"], ctx0.P(int(hs[-1][6])), r.get("P_exit_pre", float("nan")), r.get("P_before", float("nan"))))
        for r in rows: pr("   rule %s: %s exit_block %s result USD %.4f (%.3f%%)" % (r["rule"], r.get("exit_reason"), r.get("exit_block"), r.get("result_usd", np.nan), r.get("result_pct", np.nan)))
        # independent check: no-hook/static fee math of entry: avg price vs nearest historical buy of similar size
        ctx = Ctx(pool)
        hb = []
        for x in swaps:
            a0, a1 = int(x[4]), int(x[5]); z41 = a0 < 0
            if z41 == ctx.buy_z41() and x[3] != ZORA_HOOK:
                qin = (-a0 if z41 else -a1); tout = (a1 if z41 else a0)
                if qin > 0 and tout > 0: hb.append((abs(x[0] - p.entry_block), x[0], x[1], qin, tout))
        hb.sort()
        near = [h for h in hb if 0.25 < h[3] / (p.stake_quote * 10 ** ctx.qdec) < 4][:1]
        for h in near:
            pr("   nearest historical buy of similar size: block %d log %d quote_in %.6g token_out %.6g avg price %.6g | our avg price %.6g (ratio %.4f)" %
               (h[1], h[2], h[3] / 10 ** ctx.qdec, h[4] / 10 ** ctx.tdec, (h[3] / 10 ** ctx.qdec) / (h[4] / 10 ** ctx.tdec), p.avg_buy_price,
                p.avg_buy_price / ((h[3] / 10 ** ctx.qdec) / (h[4] / 10 ** ctx.tdec))))
    # exact check: re-execute a historical buy of size close to USD 200 near a leader event from the reconstructed state
    pr("=== exact replay of historical buys near leader events (USD 50-800, within 30 blocks after leader block), train, up to 300 checks")
    nok = nt = 0; ex_line = None; rels = []
    Et = E[E.half == "train"]
    for evr in Et.sample(frac=1, random_state=3).to_dict("records"):
        if nt >= 300: break
        pool = _G["pools"].get(evr["pool_id"])
        if pool is None: continue
        ctx = Ctx(pool); sw, ml, pf = _G["ev"][evr["pool_id"]]
        evs = sorted([(x[0], x[1], 1, x) for x in sw] + [(x[0], x[1], 0, x) for x in ml], key=lambda z: (z[0], z[1]))
        tm = TickMap(); s, tick = ctx.s0, ctx.tick0
        for b, l, k, x in evs:
            if b > evr["block"] + 30: break
            if k == 0: tm.modify(int(x[4]), int(x[5]), int(x[6])); continue
            a0, a1 = int(x[4]), int(x[5]); z41 = a0 < 0
            if b > evr["block"] and z41 == ctx.buy_z41() and x[3] != ZORA_HOOK:
                qin = -a0 if z41 else -a1; usd = qin / 10 ** ctx.qdec * (1 if ctx.qunit == "USDC" else eu(bt(b)))
                if 50 <= usd <= 800:
                    s2, _, o, _, _, _, _, _ = tm.swap_exact_in(s, tick, tm.active_L(tick), qin, z41, int(x[9]))
                    hist_out = a1 if z41 else a0
                    nt += 1; nok += (o == hist_out); rels.append(abs(o - hist_out) / max(hist_out, 1))
                    if ex_line is None and o == hist_out:
                        ex_line = "e.g. pool %s block %d (leader block %d) group %s: in %d (USD %.1f) sim out %d hist out %d sqrtP sim %d hist %s" % (
                            evr["pool_id"], b, evr["block"], ctx.group, qin, usd, o, hist_out, s2, x[6])
            s, tick = int(x[6]), int(x[8])
    pr("   exact token-out match: %d of %d; |rel err| median %.3g, p99 %.3g, max %.3g (non-exact = exact-out swaps re-executed exact-in)" % (
        nok, nt, np.median(rels), np.quantile(rels, .99), max(rels))); pr("  ", ex_line)
    open(os.path.join(CACHE, "sanity.txt"), "w").write("\n".join(out) + "\n")


if __name__ == "__main__":
    st = sys.argv[1]
    if st == "prep": stage_prep()
    elif st == "train": stage_train()
    elif st == "test": stage_test()
    elif st == "summary": stage_summary()
    elif st == "sanity": stage_sanity()
