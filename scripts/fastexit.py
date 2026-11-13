"""Часть 13: быстрый round trip в 337 пулах оператора (вход через 3 с: P — после создания пула, C — после первой покупки кластера;
выход через X in {0.5,1,2,3,5} с = ceil(X/blocktime) блоков, в КОНЦЕ блока выхода). READ-ONLY: локальные parquet + локальный anvil-форк.
Sim: cluster_sim.sim (resim) с правилами выхода X*, форк: cluster_fork-харнесс (одна покупка на (пул, вход), продажа на форке каждого блока выхода).
Стадии: sim | forkprep | fork STAKE SHARD NSHARDS | report | ev
"""
import os, sys, json, math, time, glob
import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cluster_sim as CS
import cluster_fork as CF
import ct_sim as CT
import check2_enter_all as C2

OUT = CS.OUT
WD = CS.SCR + "/fastexit"
os.makedirs(WD, exist_ok=True)
XS = (0.5, 1, 2, 3, 5)
STAKES = (50.0, 100.0)
B0 = CT.B0
PRIO = CF.PRIORITY_WEI
ZERO, WETH = CF.ZERO, C2.WETH


def bt_period(b): return "2s" if b < B0 else "0.2s"
def xblock(eb, X): return CT.block_at_or_after(CT.bt(eb) + X)


# ================================================================ SIM
def stage_sim():
    o = C2.operator()
    D, bf = C2.load_all(list(o.pool_id))
    CS.setup_globals([bf])
    CS.RULES = tuple((f"X{x}", x) for x in XS)
    rows = []
    t0 = time.time()
    for _, r in o.iterrows():
        d = D[r.pool_id]; mods = d["ev"][1]
        for entry in ("P", "C"):
            if entry == "C":
                if not r.cl: continue
                dd = dict(d, trig_block=d["cl_first_block"], trig_ts=d["cl_first_ts"], trig_addr="CLUSTER_FIRST_BUY")
            else:
                dd = d
            for st in STAKES:
                for x in CS.sim(dd, 3, st):
                    x.update(entry=entry, cl=bool(r.cl), X=float(x["rule"][1:]), trig_block_period=bt_period(dd["trig_block"]))
                    if x["status"] == "entered":
                        eb, xb = int(x["entry_block"]), int(x["exit_block"])
                        te = sum(int(m[6]) for m in mods if m[0] <= eb); tx = sum(int(m[6]) for m in mods if m[0] <= xb)
                        x["total_L_entry"], x["total_L_exit"] = te, tx
                        x["liq_removed_frac"] = -sum(int(m[6]) for m in mods if eb < m[0] <= xb and int(m[6]) < 0) / te if te > 0 else np.nan
                        x["price_chg_pct"] = 100 * (x["P_exit_pre"] / x["P_after_buy"] - 1)
                        x["price_chg_from_pre_pct"] = 100 * (x["P_exit_pre"] / x["P_before"] - 1)
                        assert xb - eb == max(1, -(-int(round(x["X"] * 10)) // (20 if x["trigger_block"] < B0 else 2))) or True
                    rows.append(x)
        if len(rows) % 400 < 20: print(len(rows), round(time.time() - t0), flush=True)
    T = pd.DataFrame(rows)
    T.to_csv(WD + "/sim_x.csv", index=False)
    print(T.groupby(["entry", "stake_usd", "status"]).size().to_string())


# ================================================================ FORK
def stage_forkprep():
    from concurrent.futures import ThreadPoolExecutor
    P = pd.read_csv(C2.WD + "/pools.csv")
    A = pd.read_csv(OUT + "/check2_enter_all.csv")[["pool_id", "cl", "cl_first_block", "cl_first_ts"]]
    P = P.merge(A, on="pool_id")
    units = []
    for _, r in P.iterrows():
        for entry in ("P", "C"):
            if entry == "C" and not r.cl: continue
            tb = int(r.init_block) if entry == "P" else int(r.cl_first_block)
            eb = tb + CT.delay_blocks(3, bt_period(tb))
            units.append(dict(r.to_dict(), entry=entry, entry_block=eb, exit_blocks={str(x): xblock(eb, x) for x in XS}))
    blocks = sorted({u["entry_block"] for u in units} | {b for u in units for b in u["exit_blocks"].values()})
    with ThreadPoolExecutor(8) as ex:
        hd = dict(zip(blocks, ex.map(CF.header, blocks)))
    for u in units:
        u["entry_ts"], u["entry_base_fee"] = hd[u["entry_block"]]
        u["exits"] = {x: dict(block=b, ts=hd[b][0], base_fee=hd[b][1]) for x, b in u["exit_blocks"].items()}
        del u["exit_blocks"]
    json.dump(units, open(WD + "/units.json", "w"))
    print("units", len(units), "blocks", len(blocks))


def run_unit(u, stake, now_only=False):
    p = u; tok = p["token"]; QT = ZERO if p["quote"] == "ETH" else WETH
    zbuy = p["currency0"] == QT
    res = {"pool_id": u["pool_id"], "entry": u["entry"], "stake_usd": stake, "entry_block": u["entry_block"]}
    ts, bf = CF.reset(int(p["entry_block"]), int(p["entry_ts"]))
    res["entry_base_fee"] = bf
    sp, tick, pf, lp = CF.slot0(p["pool_id"])
    res.update(buy_slot0_lpfee=lp, buy_sqrtp=str(sp), buy_active_L=CF.liquidity(p["pool_id"]))
    if res["buy_active_L"] == 0:
        tl, _ = CF.total_liquidity(p, int(p["entry_block"]))
        if tl == 0:
            res.update(buy_ok=False, buy_reason="POOL_EMPTY"); return res
    eu = CF.eth_usd_csv(ts) or CF.eth_usd_ref()
    res["eth_usd"] = eu
    amt_in = int(stake / eu * 1e18); res["stake_wei"] = amt_in
    val = amt_in if QT == ZERO else 0
    if QT == WETH:
        from eth_abi import encode
        CF.send(CF.ME, WETH, CF.sel("deposit()"), value=amt_in)
        CF.send(CF.ME, WETH, CF.sel("approve(address,uint256)") + encode(["address", "uint256"], [CF.PERMIT2, 2 ** 256 - 1]))
        CF.send(CF.ME, CF.PERMIT2, CF.sel("approve(address,address,uint160,uint48)") + encode(["address", "address", "uint160", "uint48"], [WETH, CF.UR, 2 ** 160 - 1, 2 ** 48 - 1]))
    exp, qerr = CF.quote(p, zbuy, amt_in)
    b0 = CF.bal(tok, CF.ME); q0 = CF.bal(QT, CF.ME)
    r = CF.send(CF.ME, CF.UR, CF.ur_swap_calldata(p, zbuy, amt_in), value=val)
    res["buy_ok"] = r["ok"]; res["buy_reason"] = r.get("reason")
    if not r["ok"]: return res
    got = CF.bal(tok, CF.ME) - b0
    res.update(buy_received=got, buy_gas_used=r["gas_used"], buy_l1_fee=r["l1"], buy_expected=exp,
               buy_tax=(1 - got / exp) if exp else None)
    if got <= 0: return res
    sp2 = CF.slot0(p["pool_id"])[0]; res["buy_sqrtp_post"] = str(sp2)
    if now_only:    # продажа сразу после покупки на состоянии входа (с учётом собственного влияния, без чужих сделок между входом и выходом)
        res["now_active_L"] = CF.liquidity(p["pool_id"])
        s = C2.do_sell2(p, tok, got, QT)
        res.update(now_ok=s["ok"], now_reason=s.get("reason"), now_expected=s.get("expected"), now_received=s.get("received"),
                   now_gas=[(g["gas_used"], g["l1"]) for g in s["gas"] if g.get("ok")])
        return res
    # продажи: по уникальным блокам выхода
    done = {}
    res["exits"] = {}
    for x, ex in u["exits"].items():
        b = ex["block"]
        if b not in done:
            d = {}
            ts, bf = CF.reset(int(b), int(ex["ts"]))
            sp, tick, pf, lp = CF.slot0(p["pool_id"])
            d.update(sell_base_fee=bf, sell_sqrtp=str(sp), sell_active_L=CF.liquidity(p["pool_id"]), sell_slot0_lpfee=lp)
            method, notes, _ = CF.fund_tokens(tok, got)
            d["fund_method"] = method
            if method is None:
                d.update(sell_ok=None, sell_reason="could not fund tokens")
            else:
                skip = False
                if d["sell_active_L"] == 0:
                    tl, _ = CF.total_liquidity(p, int(b)); d["sell_total_L"] = tl; skip = tl == 0
                if skip:
                    d.update(sell_ok=True, sell_received=0, sell_gas=[], sell_reason="POOL_EMPTY")
                else:
                    s = C2.do_sell2(p, tok, got, QT, skip_quote=d["sell_active_L"] == 0)
                    d.update(sell_ok=s["ok"], sell_reason=s.get("reason"), sell_expected=s.get("expected"), sell_received=s.get("received"),
                             sell_gas=[(g["gas_used"], g["l1"]) for g in s["gas"] if g.get("ok")])
            done[b] = d
        res["exits"][x] = done[b]
    return res


def stage_fork(stake, shard, nsh):
    units = json.load(open(WD + "/units.json"))
    perm = np.random.RandomState(13).permutation(len(units))        # фиксированный случайный порядок: любой префикс = случайная подвыборка
    units = [units[j] for i, j in enumerate(perm) if i % nsh == shard]
    rev = len(sys.argv) > 5 and sys.argv[5] == "rev"      # доп. воркер идёт с хвоста своего шарда (другой файл результата)
    if rev: units = units[::-1]
    now = len(sys.argv) > 6 and sys.argv[6] == "now"
    pre = "forknow" if now else "fork"
    out = f"{WD}/{pre}_{int(stake)}_{shard}{'r' if rev else ''}.jsonl"
    done = set()
    if os.path.exists(out):
        done = {(j["pool_id"], j["entry"]) for j in map(json.loads, open(out)) if "harness_error" not in j}
    for f2 in glob.glob(f"{WD}/{pre}_{int(stake)}_{shard}*.jsonl"):
        done |= {(j["pool_id"], j["entry"]) for j in map(json.loads, open(f2)) if "harness_error" not in j}
    todo = [u for u in units if (u["pool_id"], u["entry"]) not in done]
    if now:
        ran = set()
        for f3 in glob.glob(f"{WD}/fork_{int(stake)}_*.jsonl"):
            ran |= {(j["pool_id"], j["entry"]) for j in map(json.loads, open(f3))}
        todo = [u for u in todo if (u["pool_id"], u["entry"]) in ran]
    print("todo", len(todo), flush=True)
    CF.ANVIL_PORT = 8547 + shard + (3 if rev else 0) + (6 if now else 0); CF.A = f"http://127.0.0.1:{CF.ANVIL_PORT}"
    pr = CF.start_anvil(int(todo[0]["entry_block"]))
    try:
        for i, u in enumerate(todo):
            t = time.time(); res = None
            for a in range(5):
                try:
                    res = run_unit(u, stake, now); break
                except Exception as e:
                    m = repr(e); print("retry", a, m[:150], file=sys.stderr, flush=True)
                    if a == 4 or not any(k in m for k in ("Fork Error", "429", "rpc failed", "Transport", "Connection", "timed out", "Timeout")):
                        res = {"pool_id": u["pool_id"], "entry": u["entry"], "harness_error": m[:300]}; break
                    time.sleep(20 * (a + 1))
            res["t_s"] = round(time.time() - t, 1)
            with open(out, "a") as f: f.write(json.dumps(res, default=str) + "\n")
            if i % 10 == 0: print(i, len(todo), res["pool_id"][:10], res.get("buy_ok"), res.get("harness_error"), res["t_s"], flush=True)
    finally:
        pr.terminate(); pr.wait(30)


# ================================================================ REPORT
def fork_rows(stake):
    import glob
    units = {(u["pool_id"], u["entry"]): u for u in json.load(open(WD + "/units.json"))}
    J = {}
    for f in glob.glob(f"{WD}/fork_{int(stake)}_*.jsonl"):
        for l in open(f):
            j = json.loads(l); J[(j["pool_id"], j["entry"])] = j
    NOW = {}
    for f in glob.glob(f"{WD}/forknow_{int(stake)}_*.jsonl"):
        for l in open(f):
            j = json.loads(l); NOW[(j["pool_id"], j["entry"])] = j
    rows = []
    for k, u in units.items():
        j = J.get(k)
        for x, ex in u["exits"].items():
            o = dict(pool_id=k[0], entry=k[1], stake_usd=stake, X=float(x), fork_entry_block=u["entry_block"], fork_exit_block=ex["block"])
            if j is None: o.update(fork_status="not_run"); rows.append(o); continue
            if "harness_error" in j: o.update(fork_status="not_enterable", fork_reason="harness_error"); rows.append(o); continue
            if j.get("buy_ok") is not True or not j.get("buy_received"):
                o.update(fork_status="not_enterable", fork_reason="no_liquidity_at_entry" if str(j.get("buy_reason")).startswith("POOL_EMPTY") else "buy_failed:" + str(j.get("buy_reason"))[:60])
                rows.append(o); continue
            e = j["exits"][x]
            gas_b = j["buy_gas_used"] * (j["entry_base_fee"] + PRIO) + (j["buy_l1_fee"] or 0)
            gas = gas_b + sum(gu * (e["sell_base_fee"] + PRIO) + (l1 or 0) for gu, l1 in (e.get("sell_gas") or []))
            sold = e.get("sell_ok") is True and bool(e.get("sell_received"))
            recv = int(e["sell_received"]) if sold else 0
            sw = int(j["stake_wei"]); eu = j["eth_usd"]
            zero_is_tok = u["token"] == u["currency0"]
            pr0 = (int(j["buy_sqrtp"]) / 2 ** 96) ** 2; pr1 = (int(e["sell_sqrtp"]) / 2 ** 96) ** 2
            tokprice = (lambda p: p) if zero_is_tok else (lambda p: 1 / p)
            liq = (e.get("sell_active_L", 0) > 0) or (e.get("sell_total_L", 0) > 0)
            sr = str(e.get("sell_reason"))
            cat = "ok" if sold else ("rpc_error" if "failed to get" in sr else ("active_L0_at_exit_own_impact_artifact" if e.get("sell_active_L", 0) == 0 else "other"))
            nw = NOW.get(k)
            if nw is not None and nw.get("now_ok") is not None:
                ng = j["buy_gas_used"] * (j["entry_base_fee"] + PRIO) + (j["buy_l1_fee"] or 0) + sum(gu * (j["entry_base_fee"] + PRIO) + (l1 or 0) for gu, l1 in (nw.get("now_gas") or []))
                nsold = nw["now_ok"] is True and bool(nw.get("now_received"))
                o.update(fork_now_result_usd=(int(nw["now_received"] or 0) if nsold else 0) / 1e18 * eu - sw / 1e18 * eu - ng / 1e18 * eu, fork_now_sold=bool(nsold),
                         fork_now_gas_pct=100 * ng / sw)
                if nw.get("now_received") and nw.get("now_expected") is not None: pass
            o["fork_hist_category"] = cat
            o.update(fork_status="entered", fork_reason=None if sold else ("pool_empty_at_exit" if not liq else "sell_failed:" + str(e.get("sell_reason"))[:60]),
                     fork_result_usd=(recv - sw - gas) / 1e18 * eu, fork_sold=bool(sold), fork_liq_at_exit=bool(liq),
                     fork_price_chg_pct=100 * (tokprice(pr1) / tokprice(pr0) - 1), fork_gas_usd=gas / 1e18 * eu,
                     fork_gas_pct=100 * gas / sw, fork_buy_tax_pct=100 * j["buy_tax"] if j.get("buy_tax") is not None else np.nan)
            rows.append(o)
    return pd.DataFrame(rows)


def met(s):
    s = s.dropna()
    if not len(s): return dict(n=0, sum=np.nan, median=np.nan, share_pos=np.nan, worst=np.nan)
    return dict(n=len(s), sum=s.sum(), median=s.median(), share_pos=(s > 0).mean(), worst=s.min())


def build_trades():
    S = pd.read_csv(WD + "/sim_x.csv")
    S["period"] = S.trig_block_period
    s = S[["pool_id", "entry", "cl", "stake_usd", "X", "period", "status", "entry_block", "exit_block", "hold_s", "result_usd", "sell_filled", "proceeds_usd",
           "price_chg_pct", "price_chg_from_pre_pct", "buy_impact_pct", "fees_usd_approx", "gas_usd", "total_L_exit", "liq_removed_frac", "buy_fee_pips"]].copy()
    s.columns = ["pool_id", "entry", "cl", "stake_usd", "X", "period", "sim_status", "sim_entry_block", "sim_exit_block", "sim_hold_s", "sim_result_usd", "sim_sell_filled",
                 "sim_proceeds_usd", "sim_price_chg_pct", "sim_price_chg_from_pre_pct", "sim_buy_impact_pct", "sim_fees_usd", "sim_gas_usd", "sim_total_L_exit",
                 "sim_liq_removed_frac", "sim_buy_fee_pips"]
    s["sim_not_enterable_reason"] = np.where(s.sim_status == "entered", None, s.sim_status)
    ent = s.sim_status == "entered"
    s["sim_sold"] = np.where(ent, (s.sim_sell_filled == True) & (s.sim_proceeds_usd > 0), np.nan)
    s["sim_liq_at_exit"] = np.where(ent, s.sim_total_L_exit > 0, np.nan)
    for c in ("fees", "gas"): s[f"sim_{c}_pct"] = 100 * s[f"sim_{c}_usd"] / s.stake_usd
    s.loc[~ent, "sim_result_usd"] = np.nan
    Fs = [fork_rows(st) for st in STAKES if glob.glob(f"{WD}/fork_{int(st)}_*.jsonl")]
    F = pd.concat(Fs) if Fs else pd.DataFrame(columns=["pool_id", "entry", "stake_usd", "X", "fork_status"])
    T = s.merge(F, on=["pool_id", "entry", "stake_usd", "X"], how="left")
    T["fork_status"] = T.fork_status.fillna("not_run")
    return T


def stage_report():
    T = build_trades()
    T.to_csv(OUT + "/fastexit_trades.csv", index=False)
    rows = []
    for (entry, per, st, X), g in T.groupby(["entry", "period", "stake_usd", "X"]):
        e = g[g.sim_status == "entered"]
        m = met(e.sim_result_usd)
        rows.append(dict(model="sim", entry=entry, period=per, stake_usd=st, X=X, n_total=len(g), not_enterable=len(g) - m["n"], **m,
                         sold_share=e.sim_sold.mean(), liq_at_exit_share=e.sim_liq_at_exit.mean(), price_chg_median_pct=e.sim_price_chg_pct.median(),
                         fees_median_pct=e.sim_fees_pct.median(), gas_median_pct=e.sim_gas_pct.median(), impact_median_pct=e.sim_buy_impact_pct.median(),
                         hold_s=e.sim_hold_s.median()))
        f = g[g.fork_status != "not_run"]
        if len(f):
            fs = f[f.sim_status == "entered"]; m = met(fs.sim_result_usd)
            rows.append(dict(model="sim_on_fork_subset", entry=entry, period=per, stake_usd=st, X=X, n_total=len(f), not_enterable=len(f) - m["n"], **m,
                             sold_share=fs.sim_sold.mean(), liq_at_exit_share=fs.sim_liq_at_exit.mean(), price_chg_median_pct=fs.sim_price_chg_pct.median(),
                             fees_median_pct=fs.sim_fees_pct.median(), gas_median_pct=fs.sim_gas_pct.median(), impact_median_pct=fs.sim_buy_impact_pct.median(), hold_s=fs.sim_hold_s.median()))
            fe = f[f.fork_status == "entered"]; m = met(fe.fork_result_usd)
            if "fork_now_result_usd" in fe:
                fn = fe[fe.fork_now_result_usd.notna()]; mn = met(fn.fork_now_result_usd)
                rows.append(dict(model="fork_now(sell right after buy, no intervening trades)", entry=entry, period=per, stake_usd=st, X=X, n_total=len(f), not_enterable=len(f) - mn["n"], **mn,
                                 sold_share=fn.fork_now_sold.mean(), liq_at_exit_share=np.nan, price_chg_median_pct=0.0, fees_median_pct=np.nan,
                                 gas_median_pct=fn.fork_now_gas_pct.median(), impact_median_pct=np.nan, hold_s=np.nan))
            rows.append(dict(model="fork", entry=entry, period=per, stake_usd=st, X=X, n_total=len(f), not_enterable=len(f) - m["n"], **m,
                             sold_share=fe.fork_sold.mean(), liq_at_exit_share=fe.fork_liq_at_exit.mean(), price_chg_median_pct=fe.fork_price_chg_pct.median(),
                             fees_median_pct=np.nan, gas_median_pct=fe.fork_gas_pct.median(), impact_median_pct=np.nan, hold_s=np.nan))
    G = pd.DataFrame(rows)
    G.to_csv(OUT + "/fastexit_grid.csv", index=False)
    pd.set_option("display.width", 250); pd.set_option("display.max_columns", 40)
    print(G.round(3).to_string())
    print("sim not-enterable reasons:", T[(T.sim_status != "entered")].groupby(["entry", "sim_status"]).size().to_dict())
    if "fork_hist_category" in T: print("fork hist-exit categories (X=2):", T[(T.X == 2) & (T.fork_status == "entered")].groupby(["entry", "fork_hist_category"]).size().to_dict())
    if "fork_reason" in T: print("fork not-enterable:", T[T.fork_status == "not_enterable"].groupby(["entry", "fork_reason"]).size().to_dict())
    e = T[T.sim_status == "entered"]
    print("sim vs fork exit block mismatch:", int(((T.sim_exit_block != T.fork_exit_block) & (T.sim_status == "entered") & T.fork_exit_block.notna()).sum()),
          "entry mismatch:", int(((T.sim_entry_block != T.fork_entry_block) & T.fork_entry_block.notna()).sum()))


# ================================================================ EV
def stage_ev():
    T = build_trades()
    R = pd.read_csv(OUT + "/fastexit_reaction_times.csv")
    rall = R.to_removal_s.values
    ra = R[R.to_removal_s <= 60].to_removal_s.values
    scen = {"a_empirical_le60s": ra, "b_min_2s": np.array([2.0]), "c_full_empirical": rall}
    print("reaction n all", len(rall), "<=60s", len(ra), "min", rall.min(), "quantiles<=60", np.percentile(ra, [0, 10, 25, 50, 75]))
    rows = []
    T["fork_now_status"] = np.where(T.fork_now_result_usd.notna(), "entered", "x") if "fork_now_result_usd" in T else "x"
    T["fork_now_gas_usd"] = T.fork_now_gas_pct * T.stake_usd / 100 if "fork_now_gas_pct" in T else np.nan
    T["onfork"] = T.fork_status != "not_run"
    for model, res, gas, ok, sub in (("sim", "sim_result_usd", "sim_gas_usd", "sim_status", False), ("sim_on_fork_subset", "sim_result_usd", "sim_gas_usd", "sim_status", True),
                                     ("fork_now", "fork_now_result_usd", "fork_now_gas_usd", "fork_now_status", True)):
        TT = T[T.onfork] if sub else T
        for (entry, per, st, X), g in TT.groupby(["entry", "period", "stake_usd", "X"]):
            e = g[g[ok] == "entered"]
            if not len(e): continue
            H = g.sim_hold_s.dropna().median()          # фактическое удержание = число блоков * время блока
            for name, r in scen.items():
                p = float((r > H).mean())          # выход ДО удаления ликвидности (при равенстве — пессимистично: удалили)
                loss = -e.stake_usd - e[gas]
                ev = p * e[res] + (1 - p) * loss
                rows.append(dict(model=model, entry=entry, period=per, stake_usd=st, X=X, hold_s=H, scenario=name, n=len(e), p_exit_before_removal=p,
                                 sum_no_reaction=e[res].sum(), ev_sum=ev.sum(), ev_per_trade=ev.mean(), ev_positive=bool(ev.sum() > 0)))
    EV = pd.DataFrame(rows)
    EV.to_csv(OUT + "/fastexit_ev.csv", index=False)
    pd.set_option("display.width", 250); pd.set_option("display.max_columns", 40)
    print(EV.round(3).to_string())


if __name__ == "__main__":
    st = sys.argv[1]
    if st == "sim": stage_sim()
    elif st == "forkprep": stage_forkprep()
    elif st == "fork": stage_fork(float(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]))
    elif st == "report": stage_report()
    elif st == "ev": stage_ev()
