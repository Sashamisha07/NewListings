"""Check 2 (часть 4): вход во ВСЕ 337 пулов оператора через 3 с после СОЗДАНИЯ пула (вариант P), выход через 5 мин.
READ-ONLY: локальные parquet + локальный форк anvil (в реальную сеть ничего не отправляется).

Вариант P: блок входа = блок Initialize + ceil(3 / время блока) (2 блока до 53 556 128, 15 блоков после), вход в КОНЦЕ блока,
$100; выход = конец первого блока с ts >= entry_ts + 300 с. Модель исполнения: cluster_sim.sim (resim, как у варианта C),
форк: cluster_fork (Universal Router V4_SWAP, Quoter, продажа на форке блока выхода, токены переносятся transfer от PoolManager).
Для 41 пула с котировкой WETH покупка/продажа идёт в WETH (в cluster_fork были только пулы с нативным ETH).
Вариант C берётся готовым: data/cluster/sim_trades.csv (D=3, 100, C300) и fork scratch/fork/results.jsonl + fork_result_main.csv.

Стадии: sim | forkprep | fork [--n N] | report
"""
import os, sys, json, math, time, subprocess
import numpy as np
import pandas as pd
from eth_abi import encode

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cluster_sim as CS
import cluster_fork as CF
import ct_sim as CT
import step3_sim as S3

ROOT = CS.ROOT
OUT = CS.OUT
SCR = CS.SCR
WD = SCR + "/check2_p"
os.makedirs(WD, exist_ok=True)
OP = OUT + "/operator_pools_337.csv"
WETH = "0x4200000000000000000000000000000000000006"
ZERO = CF.ZERO
STAKE = 100.0
PRIO = CF.PRIORITY_WEI
T_TEST = CS.T_TEST


def operator():
    o = pd.read_csv(OP)
    P = pd.read_parquet(CS.SRC["hist"] + "/pools.parquet")
    P = P.drop_duplicates("pool_id")[["pool_id", "tx_hash", "fee", "tick_spacing", "hooks", "decimals0", "decimals1", "group", "sqrtPriceX96", "tick", "log_index"]]
    o = o.merge(P, on="pool_id", how="left", suffixes=("", "_p"))
    assert o.fee.notna().all()
    o["init_ts"] = o.timestamp
    return o


# ============================================================ SIM
def load_all(ids):
    P = pd.read_parquet(CS.SRC["hist"] + "/pools.parquet").drop_duplicates("pool_id")
    cols = ["pool_id", "block_number", "log_index", "timestamp", "sender", "amount0", "amount1", "sqrtPriceX96", "liquidity",
            "tick", "fee", "tx_from", "is_buy", "tx_hash", "base_fee_per_gas", "tx_index", "buyer", "buyer_ambiguous", "period"]
    sw = pd.read_parquet(CS.SW24["hist"], columns=cols)
    bf = sw.groupby("block_number").base_fee_per_gas.median().sort_index()
    sw = sw[sw.pool_id.isin(ids)].sort_values(["pool_id", "block_number", "log_index"])
    import glob
    ml = pd.concat([pd.read_parquet(f, columns=["pool_id", "block_number", "log_index", "timestamp", "sender", "tickLower", "tickUpper", "liquidityDelta"])
                    for f in sorted(glob.glob(CS.SRC["hist"] + "/modliq/*.parquet"))])
    ml = ml[ml.pool_id.isin(ids)].sort_values(["pool_id", "block_number", "log_index"])
    pff = glob.glob(CS.SRC["hist"] + "/pf/*.parquet")
    pf = pd.concat([pd.read_parquet(f) for f in pff]) if pff else pd.DataFrame(columns=["pool_id", "block_number", "log_index", "timestamp", "protocolFee"])
    pf = pf[pf.pool_id.isin(ids)]
    P = P[P.pool_id.isin(ids)].set_index("pool_id")
    out = {}
    for pid in ids:
        pr = P.loc[pid].to_dict(); pr["pool_id"] = pid
        g = sw[sw.pool_id == pid]; ib = int(pr["block"])
        hz = CT.block_at_or_after(CT.bt(ib) + CS.HORIZON) - 1
        m = ml[(ml.pool_id == pid) & (ml.block_number <= hz)]; f = pf[pf.pool_id == pid]
        s_ = list(zip(g.block_number, g.log_index, g.timestamp, g.sender, g.amount0, g.amount1, g.sqrtPriceX96, g.liquidity, g.tick,
                      g.fee, g.tx_from, g.is_buy.fillna(False).astype(bool), g.tx_hash, g.tx_index))
        m_ = list(zip(m.block_number, m.log_index, m.timestamp, m.sender, m.tickLower, m.tickUpper, m.liquidityDelta))
        f_ = sorted(zip(f.block_number, f.log_index, f.timestamp, f.protocolFee))
        c = g[g.buyer.isin(CS.CL)].sort_values(["block_number", "tx_index", "log_index"])
        c = c[c.is_buy == True]
        out[pid] = dict(pool=pr, ev=(s_, m_, f_), data_end=hz, trig_block=ib, trig_ts=int(pr["timestamp"]), trig_txi=0, trig_tx=pr.get("tx_hash"),
                        trig_addr="POOL_INIT", trig_ambiguous=False, trig_period=None, n_cluster_buys=len(c), sell_block=None, sell_tx=None,
                        cl_first_block=int(c.iloc[0].block_number) if len(c) else None, cl_first_ts=int(c.iloc[0].timestamp) if len(c) else None)
    return out, (bf.index.values.astype(np.int64), bf.values.astype(np.float64))


def stage_sim():
    o = operator()
    D, bf = load_all(list(o.pool_id))
    CS.setup_globals([bf])
    CS.RULES = (("C300", 300),)
    rows = []
    for _, r in o.iterrows():
        d = D[r.pool_id]
        res = CS.sim(d, 3, STAKE)[0]
        mods = d["ev"][1]
        eb = res["entry_block"]
        tot_e = sum(int(m[6]) for m in mods if m[0] <= eb)
        res["total_L_entry"] = tot_e
        if res["status"] == "entered":
            xb = int(res["exit_block"])
            tot_x = sum(int(m[6]) for m in mods if m[0] <= xb)
            rem = -sum(int(m[6]) for m in mods if eb < m[0] <= xb and int(m[6]) < 0)
            res["total_L_exit"] = tot_x; res["liq_removed_frac"] = rem / tot_e if tot_e > 0 else np.nan
        if res["status"] != "entered" and tot_e <= 0:
            res["status_detail"] = "no_liquidity_at_entry"
        res.update(cl=bool(r.cl), farm=bool(r.farm), half=r.half, cl_first_block=d["cl_first_block"], cl_first_ts=d["cl_first_ts"],
                   init_block=int(r.block), init_ts=int(r.timestamp))
        rows.append(res)
    T = pd.DataFrame(rows)
    T.to_csv(WD + "/sim_P.csv", index=False)
    print(T.groupby(["status"]).size().to_dict(), T.get("status_detail", pd.Series()).value_counts().to_dict())
    # sanity: sell_filled
    e = T[T.status == "entered"]
    print("entered", len(e), "sum", e.result_usd.sum().round(2), "L mismatches", int(e.n_L_mismatch.sum()), "of checks", int(e.n_L_checks.sum()))
    # sanity trace of one pool
    tr = []
    pid = e.pool_id.iloc[len(e) // 2]
    CS.sim(D[pid], 3, STAKE, trace=tr)
    open(WD + "/trace_sim.txt", "w").write(pid + "\n" + "\n".join(tr))


# ============================================================ FORK
def _pool_blocks(r):
    ib = int(r.block); bt = 2.0 if ib < CF.SWITCH_BLOCK else 0.2
    eb = ib + (2 if bt == 2.0 else 15)
    ets, ebf = CF.header(eb)
    target = ets + 300
    g = CT.block_at_or_after(CT.bt(eb) + 300)
    ts_g, sbf = CF.header(g)
    while ts_g < target:
        g += 1; ts_g, sbf = CF.header(g)
    while True:
        t2, b2 = CF.header(g - 1)
        if t2 >= target: g -= 1; ts_g, sbf = t2, b2
        else: break
    return dict(pool_id=r.pool_id, token=r.token, quote=r.quote, currency0=r.currency0, currency1=r.currency1, fee=r.fee,
                tick_spacing=r.tick_spacing, hooks=r.hooks, init_ts=int(r.timestamp), block_time=bt, init_block=ib,
                entry_block=eb, entry_ts=ets, entry_base_fee=ebf, sell_block=g, sell_ts=ts_g, sell_base_fee=sbf)


def fork_pools():
    from concurrent.futures import ThreadPoolExecutor
    o = operator()
    with ThreadPoolExecutor(8) as ex:
        rows = list(ex.map(_pool_blocks, [r for _, r in o.iterrows()]))
    P = pd.DataFrame(rows)
    P.to_csv(WD + "/pools.csv", index=False)
    print("pools", len(P), "sell-entry ts diff", (P.sell_ts - P.entry_ts).value_counts().head().to_dict())


def do_sell2(p, token, amount, QT, skip_quote=False):
    zfo = token == p["currency0"]
    gas = []
    r1 = CF.send(CF.ME, token, CF.sel("approve(address,uint256)") + encode(["address", "uint256"], [CF.PERMIT2, 2 ** 256 - 1]))
    if not r1["ok"]:
        return {"ok": False, "reason": "approve:" + str(r1["reason"]), "gas": gas}
    gas.append(r1)
    gas.append(CF.send(CF.ME, CF.PERMIT2, CF.sel("approve(address,address,uint160,uint48)") +
                       encode(["address", "address", "uint160", "uint48"], [token, CF.UR, 2 ** 160 - 1, 2 ** 48 - 1])))
    exp, qerr = (None, "skipped: active L=0") if skip_quote else CF.quote(p, zfo, amount)
    e0 = CF.bal(QT, CF.ME); t0 = CF.bal(token, CF.ME)
    r = CF.send(CF.ME, CF.UR, CF.ur_swap_calldata(p, zfo, amount))
    out = {"ok": r["ok"], "reason": r.get("reason"), "expected": exp, "quoter_err": qerr, "hash": r.get("hash")}
    if r["ok"]:
        gas.append(r)
        cost = r["gas_used"] * r["egp"] if QT == ZERO else 0
        out["received"] = CF.bal(QT, CF.ME) - e0 + cost
        out["token_spent"] = t0 - CF.bal(token, CF.ME)
    out["gas"] = gas
    return out


def run_pool2(p):
    res = {"pool_id": p["pool_id"], "token": p["token"]}
    tok = p["token"]; QT = ZERO if p["quote"] == "ETH" else WETH
    zbuy = p["currency0"] == QT            # платим котировочной валютой: zeroForOne, если она currency0
    assert tok in (p["currency0"], p["currency1"]) and QT in (p["currency0"], p["currency1"])
    t = time.time()
    ts, bf = CF.reset(int(p["entry_block"]), int(p["entry_ts"]))
    res["entry_fork_ts"] = ts; res["entry_base_fee"] = bf
    sp, tick, pf, lp = CF.slot0(p["pool_id"])
    res.update(buy_slot0_lpfee=lp, buy_slot0_protocolfee=pf, buy_sqrtp=str(sp), buy_active_L=CF.liquidity(p["pool_id"]),
               buy_pm_token_balance=CF.bal(tok, CF.POOLMANAGER))
    if res["buy_active_L"] == 0:
        res["buy_total_L"], res["buy_n_modliq"] = CF.total_liquidity(p, int(p["entry_block"]))
        if res["buy_total_L"] == 0:
            res.update(buy_ok=False, buy_reason="POOL_EMPTY: active L=0 and sum(ModifyLiquidity delta)=0 at entry (no liquidity yet / removed); swap not attempted")
            return res
    eu = CF.eth_usd_csv(ts); res["eth_usd_source"] = "csv"
    if eu is None:
        eu = CF.eth_usd_ref(); res["eth_usd_source"] = "ref_pool_slot0"
    res["eth_usd"] = eu
    amt_in = int(STAKE / eu * 1e18); res["stake_wei"] = amt_in
    val = amt_in if QT == ZERO else 0
    if QT == WETH:   # WETH на счёт (обёртка), approve в Permit2/UR; газ этих шагов не учитывается
        CF.send(CF.ME, WETH, CF.sel("deposit()"), value=amt_in)
        CF.send(CF.ME, WETH, CF.sel("approve(address,uint256)") + encode(["address", "uint256"], [CF.PERMIT2, 2 ** 256 - 1]))
        CF.send(CF.ME, CF.PERMIT2, CF.sel("approve(address,address,uint160,uint48)") + encode(["address", "address", "uint160", "uint48"], [WETH, CF.UR, 2 ** 160 - 1, 2 ** 48 - 1]))
    exp, qerr = CF.quote(p, zbuy, amt_in)
    res["buy_expected"] = exp; res["buy_quoter_err"] = qerr
    b0 = CF.bal(tok, CF.ME); q0 = CF.bal(QT, CF.ME)
    r = CF.send(CF.ME, CF.UR, CF.ur_swap_calldata(p, zbuy, amt_in), value=val)
    res["buy_ok"] = r["ok"]; res["buy_reason"] = r.get("reason"); res["buy_hash"] = r.get("hash")
    if r["ok"]:
        got = CF.bal(tok, CF.ME) - b0
        res["buy_received"] = got
        res["buy_eth_spent"] = q0 - CF.bal(QT, CF.ME) - (r["gas_used"] * r["egp"] if QT == ZERO else 0)
        res["buy_gas_used"] = r["gas_used"]; res["buy_l1_fee"] = r["l1"]
        res["buy_tax"] = (1 - got / exp) if exp else None
        if got > 0:
            res["buy_fork_transfer_loss"], res["buy_fork_transfer_err"] = CF.transfer_test(tok, got)
            sid = CF.an("evm_snapshot")
            s = do_sell2(p, tok, got, QT)
            res.update(sell_now_ok=s["ok"], sell_now_reason=s.get("reason"), sell_now_expected=s.get("expected"), sell_now_received=s.get("received"))
            CF.an("evm_revert", [sid])
    res["t_buy_s"] = round(time.time() - t, 1)
    if not r["ok"] or not res.get("buy_received"):
        return res
    t = time.time()
    amount = res["buy_received"]
    ts, bf = CF.reset(int(p["sell_block"]), int(p["sell_ts"]))
    res["sell_fork_ts"] = ts; res["sell_base_fee"] = bf
    sp, tick, pf, lp = CF.slot0(p["pool_id"])
    res.update(sell_slot0_lpfee=lp, sell_slot0_protocolfee=pf, sell_active_L=CF.liquidity(p["pool_id"]), sell_pm_token_balance=CF.bal(tok, CF.POOLMANAGER))
    method, notes, _ = CF.fund_tokens(tok, amount)
    res["fund_method"] = method; res["fund_notes"] = notes
    if method is None:
        res["sell_ok"] = None; res["sell_reason"] = "could not fund tokens"; return res
    res["sell_transfer_loss"], res["sell_transfer_err"] = CF.transfer_test(tok, amount)
    if res["sell_active_L"] == 0:
        res["sell_total_L"], res["sell_n_modliq"] = CF.total_liquidity(p, int(p["sell_block"]))
        if res["sell_total_L"] == 0:
            res.update(sell_ok=True, sell_received=0, sell_expected=0, sell_token_spent=0, sell_gas=[],
                       sell_reason="POOL_EMPTY: active L=0 and sum(ModifyLiquidity delta)=0 at sell block; swap not attempted, proceeds = 0")
            return res
    s = do_sell2(p, tok, amount, QT, skip_quote=res["sell_active_L"] == 0)
    res.update(sell_ok=s["ok"], sell_reason=s.get("reason"), sell_expected=s.get("expected"), sell_quoter_err=s.get("quoter_err"),
               sell_received=s.get("received"), sell_token_spent=s.get("token_spent"), sell_hash=s.get("hash"))
    res["sell_gas"] = [(g["gas_used"], g["l1"]) for g in s["gas"] if g.get("ok")]
    if s["ok"] and s.get("expected"):
        res["sell_tax"] = 1 - s["received"] / s["expected"]
    res["t_sell_s"] = round(time.time() - t, 1)
    return res


def run_retry(p, tries=5):
    for a in range(tries):
        try:
            r = run_pool2(p); r["attempts"] = a + 1; return r
        except Exception as e:
            msg = repr(e)
            print("pool retry", a, msg[:200], file=sys.stderr, flush=True)
            if a == tries - 1 or not any(k in msg for k in ("Fork Error", "personal token", "429", "rpc failed", "Transport", "Connection")):
                return {"pool_id": p["pool_id"], "token": p["token"], "harness_error": msg[:400], "attempts": a + 1}
            time.sleep(30 * (a + 1))


def stage_fork(n=None):
    P = pd.read_csv(WD + "/pools.csv")
    out = WD + "/results.jsonl"
    done = set()
    if os.path.exists(out):
        done = {json.loads(l)["pool_id"] for l in open(out) if "harness_error" not in l}
    todo = P[~P.pool_id.isin(done)]
    if n: todo = todo.head(n)
    print("todo", len(todo), flush=True)
    pr = CF.start_anvil(int(todo.iloc[0].entry_block))
    try:
        for i, (_, p) in enumerate(todo.iterrows()):
            t = time.time()
            res = run_retry(p.to_dict()); res["t_total_s"] = round(time.time() - t, 1)
            with open(out, "a") as f: f.write(json.dumps(res, default=str) + "\n")
            print(i, p.pool_id[:10], {k: res.get(k) for k in ("buy_ok", "buy_tax", "sell_ok", "sell_tax", "harness_error", "t_total_s")}, flush=True)
    finally:
        pr.terminate(); pr.wait(30)


# ============================================================ REPORT
def metrics(r):
    """r: Series результатов USD (по входам)."""
    s = r.dropna().sort_values(ascending=False)
    if len(s) == 0: return dict(n=0, sum=np.nan, median=np.nan, share_pos=np.nan, worst=np.nan, sum_wo_best3=np.nan)
    return dict(n=len(s), sum=s.sum(), median=s.median(), share_pos=(s > 0).mean(), worst=s.min(), sum_wo_best3=s.iloc[3:].sum())


def fork_table():
    P = pd.read_csv(WD + "/pools.csv")
    R = pd.DataFrame([json.loads(l) for l in open(WD + "/results.jsonl")]).drop_duplicates("pool_id", keep="last")
    d = P.merge(R.drop(columns=[c for c in R.columns if c in P.columns and c != "pool_id"]), on="pool_id", how="left")
    rows = []
    for _, r in d.iterrows():
        o = dict(pool_id=r.pool_id, fork_entry_block=r.entry_block, fork_entry_ts=r.entry_ts, fork_exit_block=r.sell_block, fork_exit_ts=r.sell_ts)
        if pd.notna(r.get("harness_error")):
            o.update(fork_status="not_enterable", fork_reason="harness_error:" + str(r.harness_error)[:80])
        elif r.get("buy_ok") is not True:
            reason = str(r.get("buy_reason"))
            o.update(fork_status="not_enterable", fork_reason="no_liquidity_at_entry" if reason.startswith("POOL_EMPTY") else "buy_reverted:" + reason[:120])
        elif not r.get("buy_received"):
            o.update(fork_status="not_enterable", fork_reason="buy_zero_tokens")
        else:
            gas = r.buy_gas_used * (r.entry_base_fee + PRIO) + (r.buy_l1_fee or 0)
            sg = r.sell_gas if isinstance(r.sell_gas, list) else []
            for gu, l1 in sg: gas += gu * (r.sell_base_fee + PRIO) + (l1 or 0)
            sold = r.get("sell_ok") is True and bool(r.get("sell_received"))
            recv = int(r.sell_received) if sold else 0
            stake = int(r.stake_wei)
            res_wei = recv - stake - gas
            reason = None if sold else ("pool_empty_at_exit" if r.get("sell_active_L") == 0 else ("sell_reverted:" + str(r.get("sell_reason"))[:100] if r.get("sell_ok") is False else "not_funded/other"))
            o.update(fork_status="entered", fork_reason=reason, fork_sellable=bool(sold), fork_result_usd=res_wei / 1e18 * r.eth_usd,
                     fork_buy_tax_pct=r.buy_tax * 100 if pd.notna(r.get("buy_tax")) else np.nan,
                     fork_sell_tax_pct=r.sell_tax * 100 if pd.notna(r.get("sell_tax")) else np.nan, fork_fund=r.get("fund_method"),
                     fork_sell_now_ok=r.get("sell_now_ok"))
        rows.append(o)
    return pd.DataFrame(rows), d


def c_tables(op):
    """Вариант C: sim (sim_trades.csv) и форк (results.jsonl исходного прогона) для пулов cl=1."""
    T = pd.read_csv(OUT + "/sim_trades.csv")
    T = T[(T.D == 3) & (T.stake_usd == 100) & (T.rule == "C300") & T.pool_id.isin(op[op.cl].pool_id)]
    T = T.sort_values("period").drop_duplicates("pool_id")
    c = T[["pool_id", "status", "entry_block", "entry_ts", "result_usd", "sell_filled", "proceeds_usd"]].copy()
    c.columns = ["pool_id", "C_sim_status", "C_entry_block", "C_entry_ts", "C_sim_result_usd", "C_sim_sellable", "C_sim_proceeds_usd"]
    R = pd.DataFrame([json.loads(l) for l in open(SCR + "/fork/results.jsonl")]).drop_duplicates("pool_id", keep="last")
    R = R[R.pool_id.isin(op[op.cl].pool_id)]
    rows = []
    for _, r in R.iterrows():
        if r.get("buy_ok") is not True or not r.get("buy_received"):
            rows.append(dict(pool_id=r.pool_id, C_fork_status="not_enterable", C_fork_result_usd=np.nan, C_fork_sellable=np.nan)); continue
        gas = r.buy_gas_used * (r.entry_base_fee + PRIO) + (r.buy_l1_fee or 0)
        sg = r.sell_gas if isinstance(r.sell_gas, list) else []
        for gu, l1 in sg: gas += gu * (r.sell_base_fee + PRIO) + (l1 or 0)
        sold = r.get("sell_ok") is True and bool(r.get("sell_received"))
        recv = int(r.sell_received) if sold else 0
        rows.append(dict(pool_id=r.pool_id, C_fork_status="entered", C_fork_sellable=sold,
                         C_fork_result_usd=(recv - int(r.stake_wei) - gas) / 1e18 * r.eth_usd))
    return c.merge(pd.DataFrame(rows), on="pool_id", how="outer")


def stage_report():
    op = operator()
    S = pd.read_csv(WD + "/sim_P.csv")
    if "status_detail" not in S: S["status_detail"] = np.nan
    S = S.drop(columns=["quote"]).merge(op[["pool_id", "quote"]], on="pool_id")
    F, Fd = fork_table()
    C = c_tables(op)
    S["entry_ts_sim"] = S.entry_ts
    df = S[["pool_id", "token", "cl", "farm", "half", "init_block", "init_ts", "entry_block", "entry_ts", "status", "status_detail", "result_usd", "sell_filled",
            "proceeds_usd", "buy_fee_pips", "buy_impact_pct", "total_L_entry", "total_L_exit", "liq_removed_frac", "cl_first_block", "cl_first_ts", "quote",
            "exit_block", "exit_ts"]].rename(columns={"entry_block": "sim_entry_block", "entry_ts": "sim_entry_ts", "status": "sim_status",
                                                      "result_usd": "sim_result_usd", "sell_filled": "sim_sell_filled", "proceeds_usd": "sim_proceeds_usd",
                                                      "exit_block": "sim_exit_block", "exit_ts": "sim_exit_ts"})
    df["sim_not_enterable_reason"] = np.where(df.sim_status == "entered", None, df.status_detail.fillna(df.sim_status))
    df["sim_sellable"] = np.where(df.sim_status == "entered", (df.sim_sell_filled == True) & (df.sim_proceeds_usd > 0), np.nan)
    df["liquidity_removed_before_exit"] = np.where(df.sim_status == "entered", (df.liq_removed_frac >= 0.5), np.nan)
    df = df.merge(F, on="pool_id", how="left").merge(C, on="pool_id", how="left")
    df["entry_vs_cluster_first_buy_s"] = np.where(df.cl, df.fork_entry_ts - df.cl_first_ts, np.nan)
    df["entry_vs_cluster_first_buy_blocks"] = np.where(df.cl, df.fork_entry_block - df.cl_first_block, np.nan)
    df["entry_age_after_creation_s"] = df.fork_entry_ts - df.init_ts
    df["period"] = np.where(df.init_ts < T_TEST, "train", "test")
    assert (df.period == df.half).all()
    df["sim_result_usd"] = np.where(df.sim_status == "entered", df.sim_result_usd, np.nan)
    df["notes"] = ""
    df.loc[df.sim_entry_block != df.fork_entry_block, "notes"] += "entry_block_sim!=fork;"
    df.loc[df.quote == "WETH", "notes"] += "WETH_quote(fork:wrapped);"
    df.to_csv(OUT + "/check2_enter_all.csv", index=False)

    # ---------------- сводка
    groups = [("all 337", df.index == df.index), ("cl=1", df.cl), ("cl=0 farm traded", ~df.cl & df.farm), ("cl=0 no farm trades", ~df.cl & ~df.farm)]
    def summ(x, kind):
        st, res, sell = ("sim_status", "sim_result_usd", "sim_sellable") if kind == "sim" else ("fork_status", "fork_result_usd", "fork_sellable")
        e = x[x[st] == "entered"]
        m = metrics(e[res])
        un = (e[sell] == False).sum()
        return dict(model=kind, n_total=len(x), n_entered=m["n"], not_enterable=int((x[st] != "entered").sum()), sum_usd=m["sum"], median_usd=m["median"],
                    share_pos=m["share_pos"], worst_usd=m["worst"], sum_wo_best3=m["sum_wo_best3"], unsellable_n=int(un),
                    unsellable_share=un / m["n"] if m["n"] else np.nan)
    rows = []
    for per in ("all", "train", "test"):
        for gname, mask in groups:
            x = df[mask & ((df.period == per) if per != "all" else True)]
            for k in ("sim", "fork"):
                rows.append(dict(period=per, group=gname) | summ(x, k))
    SM = pd.DataFrame(rows)
    SM.to_csv(OUT + "/check2_enter_all_summary.csv", index=False)
    # ---------------- P vs C на cl=1
    cl = df[df.cl]
    pc = []
    for per in ("all", "train", "test"):
        x = cl if per == "all" else cl[cl.period == per]
        for k, pr, cr, ps, cs, pst in (("sim", "sim_result_usd", "C_sim_result_usd", "sim_sellable", "C_sim_sellable", "sim_status"),
                                       ("fork", "fork_result_usd", "C_fork_result_usd", "fork_sellable", "C_fork_sellable", "fork_status")):
            for var, rc, sc in (("P (+3 s after creation)", pr, ps), ("C (+3 s after cluster buy)", cr, cs)):
                e = x[x[rc].notna()]
                m = metrics(e[rc]); un = (e[sc] == False).sum()
                pc.append(dict(period=per, model=k, variant=var, n_entered=m["n"], not_enterable=len(x) - m["n"], sum_usd=m["sum"], median_usd=m["median"],
                               share_pos=m["share_pos"], worst_usd=m["worst"], sum_wo_best3=m["sum_wo_best3"], unsellable_n=int(un),
                               unsellable_share=un / m["n"] if m["n"] else np.nan))
    PC = pd.DataFrame(pc)
    PC.to_csv(OUT + "/check2_enter_all_P_vs_C.csv", index=False)
    pd.set_option("display.width", 250); pd.set_option("display.max_columns", 40)
    print(SM.round(3).to_string()); print(PC.round(3).to_string())
    # причины
    print("sim not enterable:", df[df.sim_status != "entered"].sim_not_enterable_reason.value_counts().to_dict())
    print("fork not enterable:", df[df.fork_status != "entered"].fork_reason.value_counts().to_dict())
    print("fork entered but unsellable reasons:", df[(df.fork_status == "entered") & (df.fork_sellable == False)].fork_reason.value_counts().to_dict())
    both = df[(df.sim_status == "entered") & (df.fork_status == "entered")]
    print("both entered", len(both), "corr", both[["sim_result_usd", "fork_result_usd"]].corr().iloc[0, 1].round(4),
          "diff fork-sim median", (both.fork_result_usd - both.sim_result_usd).median().round(3), "min/max",
          (both.fork_result_usd - both.sim_result_usd).min().round(2), (both.fork_result_usd - both.sim_result_usd).max().round(2))
    print("status mismatch (enterable sim vs fork):", int(((df.sim_status == "entered") != (df.fork_status == "entered")).sum()),
          "sellable mismatch:", int((both.sim_sellable != both.fork_sellable).sum()))
    print("entry block sim vs fork mismatch", int((df.sim_entry_block != df.fork_entry_block).sum()))
    print("entry_age_after_creation_s", df.entry_age_after_creation_s.describe().round(2).to_dict())
    print("entry vs cluster first buy (s), cl=1:", df[df.cl].entry_vs_cluster_first_buy_s.describe().round(1).to_dict())
    print("fork buy tax >1% n", int((df.fork_buy_tax_pct > 1).sum()), "sell tax >1% n", int((df.fork_sell_tax_pct > 1).sum()))
    print("liq removed before exit (sim entered):", int((df.liquidity_removed_before_exit == True).sum()))


if __name__ == "__main__":
    st = sys.argv[1]
    if st == "sim": stage_sim()
    elif st == "forkprep": fork_pools()
    elif st == "fork": stage_fork(int(sys.argv[2]) if len(sys.argv) > 2 else None)
    elif st == "report": stage_report()
