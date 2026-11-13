"""Проверка 2, пункт 2: реагирует ли оператор на посторонних. ТОЛЬКО ЧТЕНИЕ: локальные parquet, без сети и транзакций.

Ферма = адрес из списков оператора (whitelist-реестры 0x7ca37c3f и 0x4229033d + рассылки газа; 18 000 адресов,
operator_lists.pkl из cluster_identity.py). В 337 пулах это совпадает с правилом «tx.to = роутер 0xe264/0xf736»
(расхождений 0). Посторонняя покупка = своп is_buy, у которого buyer не из фермы и не создатель пула, и блок <= блока
снятия LP. Снятие LP = первый ModifyLiquidity с liquidityDelta < 0 (в каждом из 337 пулов ровно одно снятие, всё L).

Выход: data/cluster/check2_reaction_pools.csv, check2_reaction_events.csv; печать сводных таблиц.
Запуск: python3 scripts/check2_reaction.py
"""
import glob, os, pickle
import numpy as np
import pandas as pd

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
DATA = os.path.join(ROOT, "data", "cluster")
SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad"
ROUTERS = {"0xe264430807f0b62688420ac17faad06b3ed40873", "0xf7360bda0c4fbf11a9a3b898eed829fc54e71711"}
TX = "https://basescan.org/tx/"
RNG = np.random.default_rng(20261113)
NB = 2000


def load():
    W = set(pickle.load(open(SCR + "/cluster/operator_lists.pkl", "rb")).addr)
    op = pd.read_csv(os.path.join(DATA, "operator_pools_337.csv")).set_index("pool_id")
    cr = pd.read_csv(os.path.join(DATA, "creator_links.csv")).set_index("pool_id")
    ml = pd.concat([pd.read_parquet(f, columns=["pool_id", "block_number", "log_index", "timestamp", "liquidityDelta", "tx_hash", "tx_from"])
                    for f in glob.glob(SCR + "/step1/modliq/*.parquet")])
    ml = ml[ml.pool_id.isin(op.index)]
    rem = ml[ml.liquidityDelta.map(int) < 0].sort_values(["block_number", "log_index"]).groupby("pool_id").first()
    s = pd.read_parquet(SCR + "/copytrade/swaps24h.parquet", columns=["pool_id", "block_number", "tx_index", "log_index", "timestamp", "tx_hash",
                                                                      "amount0_f", "amount1_f", "tx_from", "tx_to", "buyer", "is_buy", "quote", "currency0"])
    s = s[s.pool_id.isin(op.index)].sort_values(["pool_id", "block_number", "tx_index", "log_index"])
    s["farm"] = s.buyer.isin(W) | s.tx_from.isin(W) | s.tx_to.isin(ROUTERS)
    chk = int((s.buyer.isin(W) != s.tx_to.isin(ROUTERS)).sum())
    s["creator"] = s.buyer.isin(set(cr.pool_creator))
    # котировка: ETH/WETH — currency0 у ETH-пулов (0x0) и у WETH-пулов, если WETH < токен
    q0 = s.currency0.isin(["0x0000000000000000000000000000000000000000", "0x4200000000000000000000000000000000000006"])
    s["q_amt"] = np.where(q0, s.amount0_f, s.amount1_f) / 1e18          # вид свопера: < 0 — заплатил в пул
    s["age"] = s.timestamp - s.pool_id.map(op.timestamp)
    s["rem_ts"] = s.pool_id.map(rem.timestamp); s["rem_b"] = s.pool_id.map(rem.block_number)
    s["pre_rem"] = s.block_number < s.rem_b
    return W, op, cr, rem, s, chk


def pool_table(op, rem, s):
    P = op[["block", "timestamp", "quote", "half", "cl", "farm"]].copy()
    P["created_utc"] = pd.to_datetime(P.timestamp, unit="s")
    P["hour_utc"] = P.created_utc.dt.hour
    P["rem_block"] = rem.block_number; P["rem_ts"] = rem.timestamp; P["rem_tx"] = TX + rem.tx_hash
    P["life_s"] = P.rem_ts - P.timestamp
    P["removed_5m"] = P.life_s <= 300
    pre = s[s.pre_rem]
    ob = pre[~pre.farm & ~pre.creator & (pre.is_buy == True)]
    fb = pre[pre.farm]
    P["n_outsider_buys"] = ob.groupby("pool_id").size().reindex(P.index).fillna(0).astype(int)
    P["n_outsider_buyers"] = ob.groupby("pool_id").buyer.nunique().reindex(P.index).fillna(0).astype(int)
    P["outsider_buy_eth"] = (-ob.q_amt.clip(upper=0)).groupby(ob.pool_id).sum().reindex(P.index).fillna(0)
    P["first_outsider_buy_age_s"] = ob.groupby("pool_id").age.min()
    P["first_farm_buy_age_s"] = fb[fb.is_buy == True].groupby("pool_id").age.min()
    P["n_farm_swaps_pre_removal"] = fb.groupby("pool_id").size().reindex(P.index).fillna(0).astype(int)
    P["n_farm_swaps_60s"] = fb[fb.age <= 60].groupby("pool_id").size().reindex(P.index).fillna(0).astype(int)
    P["farm_eth_60s"] = fb[fb.age <= 60].q_amt.abs().groupby(fb[fb.age <= 60].pool_id).sum().reindex(P.index).fillna(0)
    P["has_outsider"] = P.n_outsider_buys > 0
    for a in (10, 30, 60):
        P[f"outsider_by_{a}s"] = ob[ob.age <= a].groupby("pool_id").size().reindex(P.index).fillna(0) > 0
    return P


def boot_ci(f, groups, nb=NB):
    """Кластерный бутстрап по пулам: f(idx_array) -> число."""
    u = np.unique(groups); idx = {g: np.where(groups == g)[0] for g in u}
    v = []
    for _ in range(nb):
        pick = RNG.choice(u, len(u))
        v.append(f(np.concatenate([idx[g] for g in pick])))
    return np.nanpercentile(v, [2.5, 97.5])


def mh_rd(df, expo, outc, strata):
    """Риск-разность Мантеля–Хензеля (веса n1*n0/n)."""
    num = den = 0.0
    for _, g in df.groupby(strata):
        n1 = g[expo].sum(); n0 = (~g[expo]).sum()
        if n1 == 0 or n0 == 0: continue
        w = n1 * n0 / len(g)
        num += w * (g.loc[g[expo], outc].mean() - g.loc[~g[expo], outc].mean()); den += w
    return num / den if den else np.nan


def landmark(P, s, ob):
    """Пулы, живые на возрасте a: экспозиция = посторонняя покупка в [0, a] (или в (a-30, a]); исход = снятие в (a, a+h]."""
    rows = []
    for a in (10, 30, 60, 120, 300):
        D = P[P.life_s > a].copy()
        fa = s[s.farm & (s.age <= a)].groupby("pool_id").size()
        D["act"] = pd.qcut(np.log1p(fa.reindex(D.index).fillna(0)), 3, labels=False, duplicates="drop")
        D["hbin"] = D.hour_utc // 8
        for kind, lo in (("[0,a]", -1), ("(a-30,a]", a - 30)):
            e = ob[(ob.age <= a) & (ob.age > lo)].groupby("pool_id").size()
            D["E"] = D.index.isin(e.index)
            for h in (60, 300):
                D["Y"] = D.life_s <= a + h
                r1 = D.loc[D.E, "Y"].mean(); r0 = D.loc[~D.E, "Y"].mean()
                f = lambda ix: D.Y.values[ix][D.E.values[ix]].mean() - D.Y.values[ix][~D.E.values[ix]].mean()
                ci = boot_ci(f, D.index.values, 1000) if D.E.sum() and (~D.E).sum() else (np.nan, np.nan)
                rows.append(dict(age_a=a, exposure=kind, horizon_s=h, n_alive=len(D), n_exposed=int(D.E.sum()), n_unexposed=int((~D.E).sum()),
                                 p_removed_exposed=r1, p_removed_unexposed=r0, rd=r1 - r0, rd_ci_lo=ci[0], rd_ci_hi=ci[1],
                                 rd_mh_cl_half_act=mh_rd(D, "E", "Y", ["cl", "half", "act"]),
                                 rd_mh_cl_half_hour=mh_rd(D, "E", "Y", ["cl", "half", "hbin"])))
    return pd.DataFrame(rows)


def events(P, s, ob):
    """Посторонние покупки до снятия: время до снятия против плацебо (покупки фермы в других пулах того же слоя
    cl × half, на возрасте пула ±20 % (не меньше ±2 с), пул жив на этом возрасте)."""
    fb = s[s.farm & (s.is_buy == True) & s.pre_rem][["pool_id", "age", "timestamp", "rem_ts", "q_amt"]].copy()
    fb["eth"] = -fb.q_amt
    fb["cl"] = fb.pool_id.map(P.cl); fb["half"] = fb.pool_id.map(P.half)
    fb = fb.sort_values("age")
    fs = s[s.farm & (s.is_buy == False)]
    fs_by = {p: g.timestamp.values for p, g in fs.groupby("pool_id")}
    ob_by = {p: g.timestamp.values for p, g in ob.groupby("pool_id")}
    rows = []
    for r in ob.itertuples():
        to_rem = r.rem_ts - r.timestamp
        tol = max(2.0, 0.2 * r.age)
        c = fb[(fb.cl == P.cl[r.pool_id]) & (fb.half == P.half[r.pool_id]) & (fb.pool_id != r.pool_id) &
               (fb.age >= r.age - tol) & (fb.age <= r.age + tol)]
        if len(c) > 200: c = c.sample(200, random_state=int(RNG.integers(1e9)))
        ptr = (c.rem_ts - c.timestamp).values
        e_ = -min(r.q_amt, 0)
        c2 = fb[(fb.cl == P.cl[r.pool_id]) & (fb.half == P.half[r.pool_id]) & (fb.pool_id != r.pool_id) &
                (fb.age >= r.age - 2 * tol) & (fb.age <= r.age + 2 * tol) & (fb.eth >= e_ / 3) & (fb.eth <= e_ * 3)] if e_ >= 1e-4 else fb.iloc[:0]
        ptr2 = (c2.rem_ts - c2.timestamp).values
        # farm sell within 30 s after the outsider buy (strictly later timestamp, or same block later? -> ts in [t, t+30], after tx)
        st = fs_by.get(r.pool_id, np.array([]))
        fsell30 = bool(((st > r.timestamp) & (st <= r.timestamp + 30)).any()) or bool(
            ((s.pool_id == r.pool_id) & s.farm & (s.is_buy == False) & (s.block_number == r.block_number) & (s.tx_index > r.tx_index)).any())
        n_fsell30 = int(((st > r.timestamp) & (st <= r.timestamp + 30)).sum())
        # baseline: random 30-s windows in the same pool at similar age (±60 s), pool alive to window end, not within 30 s after any outsider buy
        lo = max(0, r.age - 60); hi = min(r.age + 60, r.rem_ts - 30 - P.timestamp[r.pool_id])
        base = np.nan; nbw = 0
        if hi > lo:
            t0 = P.timestamp[r.pool_id] + RNG.uniform(lo, hi, 200)
            ot = ob_by[r.pool_id]
            ok = ~np.array([((ot <= t) & (ot > t - 30)).any() for t in t0])
            t0 = t0[ok]; nbw = len(t0)
            if nbw: base = np.mean([((st > t) & (st <= t + 30)).any() for t in t0])
        rows.append(dict(pool_id=r.pool_id, outsider=r.buyer, tx=TX + r.tx_hash, block=r.block_number, ts=r.timestamp, pool_age_s=r.age,
                         eth=-min(r.q_amt, 0), cl=P.cl[r.pool_id], half=P.half[r.pool_id], to_removal_s=to_rem,
                         removed_30s=to_rem <= 30, removed_60s=to_rem <= 60, removed_300s=to_rem <= 300,
                         placebo_n=len(ptr), placebo_median_to_removal_s=np.median(ptr) if len(ptr) else np.nan,
                         placebo_p_removed_30s=(ptr <= 30).mean() if len(ptr) else np.nan,
                         placebo_p_removed_60s=(ptr <= 60).mean() if len(ptr) else np.nan,
                         placebo_p_removed_300s=(ptr <= 300).mean() if len(ptr) else np.nan,
                         placebo_size_n=len(ptr2), placebo_size_p_removed_60s=(ptr2 <= 60).mean() if len(ptr2) else np.nan,
                         farm_sell_30s=fsell30, n_farm_sells_30s=n_fsell30, baseline_p_farm_sell_30s=base, baseline_windows=nbw))
    return pd.DataFrame(rows)


def main():
    W, op, cr, rem, s, chk = load()
    ob = s[s.pre_rem & ~s.farm & ~s.creator & (s.is_buy == True)].copy()
    P = pool_table(op, rem, s)
    P.to_csv(os.path.join(DATA, "check2_reaction_pools.csv"))
    pd.set_option("display.width", 250); pd.set_option("display.max_columns", 40)
    print("farm rule mismatch (buyer in W vs tx_to router):", chk, "| outsider buys pre-removal", len(ob), "pools", ob.pool_id.nunique(),
          "| outsider buys after removal", int((~s.pre_rem & ~s.farm & (s.is_buy == True)).sum()))
    # 1) pool level
    q = lambda v: pd.Series(np.percentile(v, [10, 25, 50, 75, 90]), index=["p10", "p25", "p50", "p75", "p90"]) if len(v) else None
    rows = []
    for lab, m in (("с посторонней покупкой до снятия", P.has_outsider), ("без", ~P.has_outsider),
                   ("посторонний в первые 30 с", P.outsider_by_30s), ("нет постороннего в первые 30 с", ~P.outsider_by_30s)):
        g = P[m]
        rows.append(dict(group=lab, n=len(g), **q(g.life_s).to_dict(), share_removed_5m=g.removed_5m.mean()))
    PL = pd.DataFrame(rows); print(PL.round(3).to_string())
    for st in (["cl"], ["half"], ["cl", "half"]):
        print(P.groupby(st + ["has_outsider"]).agg(n=("life_s", "size"), med_life=("life_s", "median"), rem5=("removed_5m", "mean")).round(3).to_string())
    # 2) landmark
    LM = landmark(P, s, ob); print(LM.round(3).to_string())
    # 3) events
    E = events(P, s, ob)
    E.to_csv(os.path.join(DATA, "check2_reaction_events.csv"), index=False)
    g = E.pool_id.values
    out = []
    for h in (30, 60, 300):
        y = E[f"removed_{h}s"].values.astype(float); pl = E[f"placebo_p_removed_{h}s"].values
        ok = ~np.isnan(pl)
        f = lambda ix: np.nanmean(y[ix][ok[ix]]) - np.nanmean(pl[ix][ok[ix]])
        ci = boot_ci(f, g)
        out.append(dict(metric=f"снятие LP в течение {h} с", outsider=np.mean(y[ok]), placebo=np.nanmean(pl[ok]), diff=f(np.arange(len(E))),
                        ci_lo=ci[0], ci_hi=ci[1], n_events=int(ok.sum()), n_pools=E[ok].pool_id.nunique()))
    # first outsider buy per pool only
    F = E.sort_values("ts").groupby("pool_id").first()
    for h in (60, 300):
        y = F[f"removed_{h}s"].values.astype(float); pl = F[f"placebo_p_removed_{h}s"].values; ok = ~np.isnan(pl)
        d = y[ok] - pl[ok]
        bs = [RNG.choice(d, len(d)).mean() for _ in range(NB)]
        out.append(dict(metric=f"[первая посторонняя покупка в пуле] снятие в течение {h} с", outsider=y[ok].mean(), placebo=pl[ok].mean(),
                        diff=d.mean(), ci_lo=np.percentile(bs, 2.5), ci_hi=np.percentile(bs, 97.5), n_events=int(ok.sum()), n_pools=int(ok.sum())))
    # median time to removal (log ratio)
    ok = ~np.isnan(E.placebo_median_to_removal_s.values)
    lr = np.log(E.to_removal_s.values[ok] + 1) - np.log(E.placebo_median_to_removal_s.values[ok] + 1)
    gg = g[ok]
    ci = boot_ci(lambda ix: np.median(lr[ix]), gg)
    out.append(dict(metric="медиана log((время до снятия+1)/(плацебо+1))", outsider=np.median(E.to_removal_s[ok]),
                    placebo=np.median(E.placebo_median_to_removal_s[ok]), diff=np.median(lr), ci_lo=ci[0], ci_hi=ci[1],
                    n_events=int(ok.sum()), n_pools=len(set(gg))))
    # farm sells within 30 s
    ok = ~E.baseline_p_farm_sell_30s.isna().values
    y = E.farm_sell_30s.values.astype(float); b = E.baseline_p_farm_sell_30s.values
    f = lambda ix: np.mean(y[ix][ok[ix]]) - np.mean(b[ix][ok[ix]])
    ci = boot_ci(f, g)
    out.append(dict(metric="продажа фермы в течение 30 с", outsider=y[ok].mean(), placebo=b[ok].mean(), diff=f(np.arange(len(E))), ci_lo=ci[0],
                    ci_hi=ci[1], n_events=int(ok.sum()), n_pools=E[ok].pool_id.nunique()))
    # by size of outsider buy (>= 0.001 ETH), and by cl
    for lab, m in (("покупка >= 0.002 ETH", E.eth >= 0.002), ("покупка < 0.002 ETH", E.eth < 0.002), ("пулы кластера", E.cl), ("прочие пулы", ~E.cl)):
        Z = E[m & ~E.placebo_p_removed_60s.isna()]
        y = Z.removed_60s.values.astype(float); pl = Z.placebo_p_removed_60s.values
        ci = boot_ci(lambda ix: y[ix].mean() - pl[ix].mean(), Z.pool_id.values, 1000)
        out.append(dict(metric=f"снятие в течение 60 с, {lab}", outsider=y.mean(), placebo=pl.mean(), diff=y.mean() - pl.mean(), ci_lo=ci[0],
                        ci_hi=ci[1], n_events=len(Z), n_pools=Z.pool_id.nunique()))
    # size gradient: outsider buy size vs removal within 60 s (age-matched placebo), first outsider buy per pool
    F = E.sort_values("ts").groupby("pool_id").first()
    for lab, m in (("пыль < 1e-5 ETH", F.eth < 1e-5), ("1e-5..5e-4 ETH", (F.eth >= 1e-5) & (F.eth < 5e-4)), (">= 5e-4 ETH", F.eth >= 5e-4)):
        Z = F[m & ~F.placebo_p_removed_60s.isna()]
        d = Z.removed_60s.values - Z.placebo_p_removed_60s.values
        bs = [RNG.choice(d, len(d)).mean() for _ in range(NB)]
        out.append(dict(metric=f"[первая покупка в пуле] снятие в течение 60 с, {lab}", outsider=Z.removed_60s.mean(), placebo=Z.placebo_p_removed_60s.mean(),
                        diff=d.mean(), ci_lo=np.percentile(bs, 2.5), ci_hi=np.percentile(bs, 97.5), n_events=len(Z), n_pools=len(Z)))
    # placebo matched on age AND size (farm buys of 1/3..3x the outsider's ETH), outsider buys >= 1e-4 ETH
    Z = E[~E.placebo_size_p_removed_60s.isna() & (E.placebo_size_n >= 5)]
    y = Z.removed_60s.values.astype(float); pl = Z.placebo_size_p_removed_60s.values
    ci = boot_ci(lambda ix: y[ix].mean() - pl[ix].mean(), Z.pool_id.values)
    out.append(dict(metric="снятие в течение 60 с, плацебо по возрасту и размеру (>=1e-4 ETH)", outsider=y.mean(), placebo=pl.mean(),
                    diff=y.mean() - pl.mean(), ci_lo=ci[0], ci_hi=ci[1], n_events=len(Z), n_pools=Z.pool_id.nunique()))
    EV = pd.DataFrame(out); print(EV.round(4).to_string())
    E["age_bin"] = pd.cut(E.pool_age_s, [-1, 30, 60, 300, 3600, 1e6]); E["big"] = E.eth >= 5e-4
    print("by size (>=5e-4 ETH) x pool age:"); print(E.groupby(["big", "age_bin"], observed=True).agg(n=("tx", "size"), pools=("pool_id", "nunique"),
          r60=("removed_60s", "mean"), pl60=("placebo_p_removed_60s", "mean")).round(3).to_string())
    # farm buys: removal within 60 s by size quintile (no age matching) -- does size matter for the farm?
    fbq = s[s.farm & (s.is_buy == True) & s.pre_rem].copy(); fbq["eth"] = -fbq.q_amt; fbq["r60"] = (fbq.rem_ts - fbq.timestamp) <= 60
    fbq["q"] = pd.qcut(fbq.eth, 5)
    print("farm buys, removal <=60 s by size quintile:"); print(fbq.groupby("q", observed=True).r60.agg(["size", "mean"]).round(4).to_string())
    # pools sniped before the farm's first buy: aborted (farm never traded) vs max sniper ETH
    pre = ob.merge(P[["first_farm_buy_age_s"]], left_on="pool_id", right_index=True)
    pre = pre[pre.age < pre.first_farm_buy_age_s.fillna(1e9)]
    mx = (-pre.q_amt).groupby(pre.pool_id).max()
    A = pd.DataFrame({"big": mx >= 5e-4, "abort": P.loc[mx.index, "first_farm_buy_age_s"].isna()})
    ct = pd.crosstab(A.big, A.abort); print("sniped before farm: big(>=5e-4 ETH) x aborted(no farm trade before removal)"); print(ct)
    from math import comb
    a, b_, c_, d_ = int(ct.loc[True, True]), int(ct.loc[True, False]), int(ct.loc[False, True]), int(ct.loc[False, False])
    n1, K, N = a + b_, a + c_, a + b_ + c_ + d_
    pf = sum(comb(K, k) * comb(N - K, n1 - k) for k in range(a, min(K, n1) + 1)) / comb(N, n1)
    print("Fisher one-sided p =", pf)
    # 0x042029b3: binomial tail vs its own placebo probabilities (Poisson-binomial via DP)
    Z = E[E.outsider == "0x042029b3b632c5fcecaf4da57fbd83e1b52af58f"]
    pr = Z.placebo_p_removed_60s.values; k = int(Z.removed_60s.sum())
    dp = np.zeros(len(pr) + 1); dp[0] = 1
    for p_ in pr: dp[1:] = dp[1:] * (1 - p_) + dp[:-1] * p_; dp[0] *= (1 - p_)
    print("0x042029b3: removed<=60s", k, "of", len(pr), "placebo mean p", pr.mean(), "P(X>=k) =", dp[k:].sum())
    LM.to_csv(SCR + "/check2/landmark.csv", index=False); EV.to_csv(SCR + "/check2/event_summary.csv", index=False)
    PL.to_csv(SCR + "/check2/pool_level.csv", index=False)


if __name__ == "__main__":
    main()
