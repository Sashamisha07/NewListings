"""Cluster-follow backtest. READ-ONLY: local parquet only, no transactions, no network.

Strategy: follow cluster C (4 addresses, Uniswap v4 no-hook pools on Base). One trade per pool:
trigger = FIRST buy by any cluster address in the pool (swaps24h.buyer in C, is_buy, earliest by block/tx_index/log_index).
Entry delay D (3 s, 10 s) -> blocks via ct_sim.delay_blocks ('2s' period: ceil(D/2); '0.2s': 5D), entry at the END of
the entry block (all historical events of that block applied first). Stake USD 50/100/200 (ETH via hourly eth_usd at entry).
Exits (all at END of the exit block): C60 / C300 / C1800 = first block with time >= entry time + h;
CS = first sell by any cluster address in the pool -> end of the next block (if that sell is at/before our entry block:
end of entry block + 1). Exit beyond available data -> exit at the last available state (data end block), flagged.
Execution model = ct_sim/step3_sim 'resim': tick map from ModifyLiquidity, our buy inserted, every later historical swap
re-executed exact-in with its historical input and Swap.fee on the modified pool, our sell on the modified pool.
Fees / hook cuts / gas: ct_sim.fee_for, step3_sim.hook_cut, ct_sim.gas_wei (gas_sample medians x base fee at block).

Usage: python3 scripts/cluster_sim.py run | sanity
"""
import glob, math, os, sys
import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ct_sim as CT          # bt, bt_arr, block_at_or_after, delay_blocks, fee_for, gas_wei, eu, _G
import step3_sim as S3       # TickMap (exact v4 swap loop), Ctx, hook_cut, gas_params, load_ethusd
from step3_sim import TickMap, Ctx

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
OUT = os.path.join(ROOT, "data", "cluster")
SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad"
SRC = {"hist": os.path.join(SCR, "step1"), "fwd": os.path.join(SCR, "forward")}
SW24 = {"hist": os.path.join(SCR, "copytrade", "swaps24h.parquet"), "fwd": os.path.join(SCR, "forward", "swaps24h.parquet")}
CL = ["0x3be898e54e76edc34b9d4eaf4775402432b4f29b", "0xf8e5dd597ffdc9f82b10d816303a34b73d31f749",
      "0x7c4541193a4928d14eb37e645adee082bce84ab9", "0x8da79c8c7488a59f193954ca9b26675fe6614e56"]
DS = (3, 10)
STAKES = (50.0, 100.0, 200.0)
RULES = (("C60", 60), ("C300", 300), ("C1800", 1800), ("CS", None))
HORIZON = 86400
T_FWD = 1794355200          # 2026-11-11 00:00 UTC
T_TEST = 1793059200         # 2026-10-27 00:00 UTC
T_D1110 = 1794268800        # 2026-11-10 00:00 UTC
T_TRAIN0 = 1791763200       # 2026-10-12 00:00 UTC
HEAD_FWD = 56924445         # forward pull head block (window.json)


def period_of(ts):
    if ts < T_TRAIN0: return None
    if ts < T_TEST: return "train"
    if ts < T_FWD: return "test"
    return "forward"


def load(src):
    """cluster pools of one data source -> (pools dict, events per pool, trigger/sell info, global base-fee series)."""
    P = pd.read_parquet(os.path.join(SRC[src], "pools.parquet"))
    cols = ["pool_id", "block_number", "log_index", "timestamp", "sender", "amount0", "amount1", "sqrtPriceX96", "liquidity",
            "tick", "fee", "tx_from", "is_buy", "tx_hash", "base_fee_per_gas", "tx_index", "buyer", "buyer_ambiguous", "period"]
    sw = pd.read_parquet(SW24[src], columns=cols)
    bf = sw.groupby("block_number").base_fee_per_gas.median().sort_index()
    cs = sw[sw.buyer.isin(CL)]
    ids = sorted(set(cs[cs.is_buy == True].pool_id))
    sw = sw[sw.pool_id.isin(ids)].sort_values(["pool_id", "block_number", "log_index"])
    ml = pd.concat([pd.read_parquet(f, columns=["pool_id", "block_number", "log_index", "timestamp", "sender", "tickLower", "tickUpper",
                                                "liquidityDelta"]) for f in sorted(glob.glob(os.path.join(SRC[src], "modliq", "*.parquet")))])
    ml = ml[ml.pool_id.isin(ids)].sort_values(["pool_id", "block_number", "log_index"])
    pff = glob.glob(os.path.join(SRC[src], "pf", "*.parquet"))
    pf = pd.concat([pd.read_parquet(f) for f in pff]) if pff else pd.DataFrame(columns=["pool_id", "block_number", "log_index", "timestamp", "protocolFee"])
    pf = pf[pf.pool_id.isin(ids)]
    P = P[P.pool_id.isin(ids)]
    out = {}
    for pid in ids:
        pr = P[P.pool_id == pid].iloc[0].to_dict()
        g = sw[sw.pool_id == pid]
        ib = int(pr["block"])
        hz = CT.block_at_or_after(CT.bt(ib) + HORIZON) - 1          # last block of 24 h window
        data_end = min(hz, HEAD_FWD) if src == "fwd" else hz
        m = ml[(ml.pool_id == pid) & (ml.block_number <= data_end)]
        f = pf[pf.pool_id == pid]
        s_ = list(zip(g.block_number, g.log_index, g.timestamp, g.sender, g.amount0, g.amount1, g.sqrtPriceX96, g.liquidity, g.tick,
                      g.fee, g.tx_from, g.is_buy.fillna(False).astype(bool), g.tx_hash, g.tx_index))
        m_ = list(zip(m.block_number, m.log_index, m.timestamp, m.sender, m.tickLower, m.tickUpper, m.liquidityDelta))
        f_ = sorted(zip(f.block_number, f.log_index, f.timestamp, f.protocolFee))
        c = g[g.buyer.isin(CL)].sort_values(["block_number", "tx_index", "log_index"])
        b1 = c[c.is_buy == True].iloc[0]
        s1 = c[(c.is_buy == False) & ((c.block_number > b1.block_number) | ((c.block_number == b1.block_number) & (c.tx_index > b1.tx_index)))]
        out[pid] = dict(pool=pr, ev=(s_, m_, f_), data_end=data_end, trig_block=int(b1.block_number), trig_ts=int(b1.timestamp),
                        trig_txi=int(b1.tx_index), trig_tx=b1.tx_hash, trig_addr=b1.buyer, trig_ambiguous=bool(b1.buyer_ambiguous),
                        trig_period=b1.period, n_cluster_buys=int((c.is_buy == True).sum()),
                        sell_block=int(s1.iloc[0].block_number) if len(s1) else None, sell_tx=s1.iloc[0].tx_hash if len(s1) else None)
    return out, (bf.index.values.astype(np.int64), bf.values.astype(np.float64))


def sim(pd_, D, stake_usd, trace=None):
    pool = pd_["pool"]; ctx = Ctx(pool)
    swaps, mods, pf = pd_["ev"]
    lb = pd_["trig_block"]; per2 = "2s" if lb < CT.B0 else "0.2s"
    ts = lambda b: pd_["trig_ts"] + (CT.bt(b) - CT.bt(lb))     # anchored on the trigger swap's real timestamp
    eb = lb + CT.delay_blocks(D, per2)
    de = pd_["data_end"]
    tok_addr = pool["currency1"] if ctx.qside == 0 else pool["currency0"]
    base = dict(pool_id=ctx.pid, token=tok_addr, quote=ctx.quote, D=D, stake_usd=stake_usd, block_period=per2,
                trigger_block=lb, trigger_ts=pd_["trig_ts"], trigger_addr=pd_["trig_addr"], entry_block=eb, entry_ts=ts(eb),
                entry_age_s=ts(eb) - int(pool["timestamp"]), data_end_block=de)
    if eb > de:
        return [dict(base, rule=r, status="excluded_entry_beyond_data") for r, _ in RULES]
    events = sorted([(e[0], e[1], 1, e) for e in swaps] + [(e[0], e[1], 0, e) for e in mods], key=lambda x: (x[0], x[1]))
    tm = TickMap(); s, tick = ctx.s0, ctx.tick0; i = 0; nchk = nbad = 0; last_hist = None
    while i < len(events) and events[i][0] <= eb:          # END of entry block: every event of block eb applied first
        e = events[i][3]
        if events[i][2] == 0: tm.modify(int(e[4]), int(e[5]), int(e[6]))
        else:
            s, tick = int(e[6]), int(e[8]); nchk += 1; nbad += tm.active_L(tick) != int(e[7]); last_hist = (e[0], e[1], e[13])
        i += 1
    i0 = i
    n_same_block_before = sum(1 for e in swaps if e[0] == eb)
    eth_e = CT.eu(ts(eb))
    stake = int(stake_usd * 1e6) if ctx.qunit == "USDC" else int(stake_usd / eth_e * 1e18)
    z_buy = ctx.buy_z41()
    swf_b, lp_b, src_b = CT.fee_for(ctx, swaps, pf, eb, z_buy)
    if swf_b is None: return [dict(base, rule=r, status="excluded_fee_unknown") for r, _ in RULES]
    hc_in = S3.hook_cut(ctx, lp_b, ts(eb), "buy_in"); hc_out = S3.hook_cut(ctx, lp_b, ts(eb), "buy_out")
    amt_in = stake - int(stake * hc_in)
    L = tm.active_L(tick); P0 = ctx.P(s)
    s_post, used, tok_out, fee_b, filled, _, tick_post, _ = tm.swap_exact_in(s, tick, L, amt_in, z_buy, swf_b)
    tok = tok_out - int(tok_out * hc_out)
    if not filled or tok <= 0: return [dict(base, rule=r, status="not_enterable_buy_unfilled") for r, _ in RULES]
    g_in, bf_in = CT.gas_wei(eb, "buy")
    usd = 1.0 if ctx.qunit == "USDC" else eth_e
    base.update(eth_usd_entry=eth_e, stake_quote=stake / 10 ** ctx.qdec, tokens_bought=tok / 10 ** ctx.tdec, buy_fee_pips=swf_b,
                buy_fee_source=src_b, P_before=P0, P_after_buy=ctx.P(s_post), buy_impact_pct=100 * (ctx.P(s_post) / P0 - 1),
                n_hist_swaps_in_entry_block_before_us=n_same_block_before, last_hist_event_before_us=str(last_hist),
                n_L_checks=nchk, n_L_mismatch=nbad)
    buy_fees_q = fee_b + stake * hc_in + stake * hc_out
    if trace is not None:
        trace.append("trigger block %d (%s, tx_index %d) -> entry block %d (+%d, %s), entry ts %.1f, end-of-block: applied events up to %s; "
                     "%d historical swaps of block %d applied before us. pre-buy sqrtP %d tick %d L %d P %.6g; stake %d wei (USD %.0f @ %.2f); "
                     "fee %d pips (%s); token out %d; post sqrtP %d P %.6g impact %.3f%%" % (
                         lb, pd_["trig_addr"], pd_["trig_txi"], eb, eb - lb, per2, ts(eb), last_hist, n_same_block_before, eb, s, tick, L, P0,
                         stake, stake_usd, eth_e, swf_b, src_b, tok, s_post, ctx.P(s_post), base["buy_impact_pct"]))
    ex = {}
    for r, h in RULES:
        if h is not None:
            xb = CT.block_at_or_after(CT.bt(eb) + h); flag = "fired"
        else:
            sb = pd_["sell_block"]
            if sb is None: xb, flag = None, "no_cluster_sell_in_data"
            else:
                xb = max(sb, eb) + 1; flag = "fired" if sb > eb else "cluster_sold_at_or_before_entry"
        if xb is None or xb > de:
            ex[r] = (de, "end_of_data_" + (flag if xb is None else "exit_beyond_data"))
        else: ex[r] = (xb, flag)
    order = sorted((xb, r) for r, (xb, _) in ex.items())
    ss, stk = s_post, tick_post; j = i0; k = 0; nre = 0; rows = []
    while k < len(order):
        xb, r = order[k]
        if j < len(events) and events[j][0] <= xb:           # END of exit block: all its historical events first
            kind, e = events[j][2], events[j][3]
            if kind == 0: tm.modify(int(e[4]), int(e[5]), int(e[6]))
            else:
                a0 = int(e[4]); z41 = a0 < 0
                gross = -a0 if z41 else -int(e[5])
                if gross > 0:
                    ss, _, _, _, _, _, stk, _ = tm.swap_exact_in(ss, stk, tm.active_L(stk), gross, z41, int(e[9])); nre += 1
            j += 1
            continue
        swf_s, lp_s, src_s = CT.fee_for(ctx, swaps, pf, xb + 1, not z_buy)
        Lx = tm.active_L(stk)
        s2, usedq, outq, fee_s, filled_s, _, _, _ = tm.swap_exact_in(ss, stk, Lx, tok, not z_buy, swf_s)
        hcs = S3.hook_cut(ctx, lp_s, ts(xb), "sell_out")
        proceeds = outq - int(outq * hcs)
        g_out, bf_out = CT.gas_wei(xb, "sell")
        gas_q = (g_in + g_out) if ctx.qunit == "ETH" else (g_in + g_out) / 1e18 * eth_e * 1e6
        res = proceeds - stake - gas_q
        fees_q = buy_fees_q + fee_s * outq / max(usedq - fee_s, 1) + outq * hcs
        q = 10 ** ctx.qdec
        rows.append(dict(base, rule=r, status="entered", exit_reason=ex[r][1], end_of_data=ex[r][1].startswith("end_of_data"),
                         exit_block=xb, exit_ts=ts(xb), hold_s=ts(xb) - ts(eb), P_exit_pre=ctx.P(ss), sell_fee_pips=swf_s, sell_filled=filled_s,
                         proceeds_quote=proceeds / q, proceeds_usd=proceeds / q * usd, fees_usd_approx=fees_q / q * usd, gas_usd=gas_q / q * usd,
                         result_usd=res / q * usd, result_pct=100 * res / stake, n_resim_swaps=nre))
        if trace is not None:
            trace.append("exit %s block %d (%s) +%.1fs after %d re-executed swaps: pre-sell sqrtP %d P %.6g; sell %d tok fee %d -> out %d wei; "
                         "gas %.3g wei; result %.6g ETH = %.3f%% = USD %.4f" % (r, xb, ex[r][1], ts(xb) - ts(eb), nre, ss, ctx.P(ss), tok, swf_s,
                                                                             outq, gas_q, res / q, 100 * res / stake, res / q * usd))
        k += 1
    return rows


def setup_globals(bfs):
    b = np.concatenate([x[0] for x in bfs]); v = np.concatenate([x[1] for x in bfs])
    o = np.argsort(b, kind="stable"); b, v = b[o], v[o]
    keep = np.r_[True, b[1:] != b[:-1]]
    CT._G["bf"] = (b[keep], v[keep])
    CT._G["gas"] = S3.gas_params()
    e = S3.load_ethusd()
    f = pd.read_csv(os.path.join(OUT, "eth_usd_hourly_forward.csv"))
    for h, x in zip(f.hour.astype(np.int64), f.eth_usd.astype(float)): e.setdefault(int(h), x)
    CT._G["ethusd"] = e


def summarize(T):
    rows = []
    for key, y in T.groupby(["period", "D", "stake_usd", "rule"]):
        e = y[y.status == "entered"].sort_values("result_usd", ascending=False)
        s = e.result_usd.sum()
        rows.append(dict(zip(["period", "D", "stake_usd", "rule"], key), n_pools=y.pool_id.nunique(), n=len(e),
                         n_not_entered=int((y.status != "entered").sum()), n_end_of_data=int(e.end_of_data.sum()),
                         sum_usd=s, median_pct=e.result_pct.median(), mean_pct=e.result_pct.mean(), share_pos=(e.result_usd > 0).mean(),
                         worst_usd=e.result_usd.min(), worst_pct=e.result_pct.min(), best_usd=e.result_usd.max(),
                         sum_without_best3=s - e.result_usd.head(3).sum(), sum_without_best1=s - e.result_usd.head(1).sum(),
                         sum_fees_usd=e.fees_usd_approx.sum(), sum_gas_usd=e.gas_usd.sum()))
    return pd.DataFrame(rows)


def build():
    H, bfh = load("hist"); F, bff = load("fwd")
    setup_globals([bfh, bff])
    jobs = []
    for pid, d in H.items():
        per = period_of(int(d["pool"]["timestamp"]))
        jobs.append((per, "step1", pid, d))
    for pid, d in F.items():
        t = int(d["pool"]["timestamp"])
        if t >= T_FWD: jobs.append(("forward", "forward", pid, d))
        elif t >= T_D1110: jobs.append(("overlap_1110_fwd_data", "forward", pid, d))
        else: jobs.append(("fwd_pull_pre_1110", "forward", pid, d))
    return jobs


def run():
    jobs = build()
    rows = []
    for per, src, pid, d in jobs:
        for D in DS:
            for st in STAKES:
                for r in sim(d, D, st):
                    r.update(period=per, data_src=src, pool_created_utc=pd.to_datetime(int(d["pool"]["timestamp"]), unit="s").strftime("%Y-%m-%d %H:%M:%S"),
                             pool_censored=bool(d["pool"].get("censored", False)), trigger_ambiguous=d["trig_ambiguous"],
                             n_cluster_buys=d["n_cluster_buys"], cluster_sell_block=d["sell_block"])
                    rows.append(r)
    T = pd.DataFrame(rows)
    cols = ["pool_id", "token", "period", "data_src", "pool_created_utc", "quote", "D", "stake_usd", "rule", "status", "trigger_block", "trigger_ts",
            "trigger_addr", "trigger_ambiguous", "block_period", "entry_block", "entry_ts", "entry_age_s", "eth_usd_entry", "stake_quote", "tokens_bought",
            "buy_fee_pips", "buy_impact_pct", "n_hist_swaps_in_entry_block_before_us", "exit_reason", "end_of_data", "exit_block", "exit_ts", "hold_s",
            "sell_fee_pips", "sell_filled", "proceeds_quote", "proceeds_usd", "fees_usd_approx", "gas_usd", "result_usd", "result_pct",
            "cluster_sell_block", "data_end_block", "pool_censored", "n_resim_swaps", "n_L_checks", "n_L_mismatch"]
    T[[c for c in cols if c in T.columns]].to_csv(os.path.join(OUT, "sim_trades.csv"), index=False)
    S = summarize(T)
    S.to_csv(os.path.join(OUT, "sim_summary.csv"), index=False)
    pd.set_option("display.width", 250); pd.set_option("display.max_columns", 40)
    print(T.groupby(["period", "status"]).size().to_string())
    print("L checks", T.drop_duplicates(["pool_id", "data_src", "D"]).n_L_checks.sum(), "mismatch", T.drop_duplicates(["pool_id", "data_src", "D"]).n_L_mismatch.sum())
    print(S[(S.D == 3) & (S.stake_usd == 100)].round(2).to_string())


def sanity():
    jobs = build()
    per, src, pid, d = sorted([j for j in jobs if j[0] == "test"], key=lambda j: j[2])[0]
    tr = []
    rows = sim(d, 3, 100.0, trace=tr)
    print("pool", pid, per, src); print("\n".join(tr))
    # independent check of entry state: last historical swap with block <= entry block must define our pre-buy price
    eb = rows[0]["entry_block"]
    sw = [e for e in d["ev"][0] if e[0] <= eb]
    print("last hist swap <= entry block:", sw[-1][0], sw[-1][1], "sqrtP", sw[-1][6], "| swaps in entry block:", [(e[0], e[1], e[13]) for e in sw if e[0] == eb])
    nxt = [e for e in d["ev"][0] if e[0] > eb][:1]
    print("first hist swap after us:", [(e[0], e[1]) for e in nxt])
    # entry after all txs of entry block, across all trades
    T = pd.read_csv(os.path.join(OUT, "sim_trades.csv"))
    e = T[T.status == "entered"]
    print("trades with hist swaps in entry block (all applied before us):", int((e.n_hist_swaps_in_entry_block_before_us > 0).sum()), "of", len(e))


if __name__ == "__main__":
    {"run": run, "sanity": sanity}[sys.argv[1]]()
