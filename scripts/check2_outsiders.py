"""Проверка 2, пункт 1: почему посторонние не заработали. ТОЛЬКО ЧТЕНИЕ: локальные parquet, без сети и транзакций.

Для 13 посторонних из competitors.csv (farm_wallet = False) берутся все их свопы в 337 пулах оператора (первые 24 ч пула).
Позиция = (адрес, пул). Реальный результат — по свопам (сторона котировки, вид свопера), остаток токена: 0, если создатель
снял LP раньше конца окна (в пуле продать нельзя), иначе по последней цене окна. Газ в реальном результате не учтён.
Симуляция — модель cluster_sim (resim, вход в конце блока): вход в блоке первой покупки постороннего, его собственные
свопы из истории убраны (мы «встаём на его место»), ставка = его сумма и $100; выход: в блоке его первой продажи
(конец блока; если продажа в блоке входа — следующий блок) и через 5 мин (C300).

Запуск: python3 scripts/check2_outsiders.py
"""
import glob, os, sys
import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ct_sim as CT
import step3_sim as S3
import cluster_sim as CS
from step3_sim import TickMap, Ctx

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
DATA = os.path.join(ROOT, "data", "cluster")
SCR = CS.SCR
TX = "https://basescan.org/tx/"
QA = {"ETH": "0x0000000000000000000000000000000000000000", "WETH": "0x4200000000000000000000000000000000000006"}


def load_pools(ids, sw):
    P = pd.read_parquet(os.path.join(SCR, "step1", "pools.parquet"))
    P = P[P.pool_id.isin(ids)]
    ml = pd.concat([pd.read_parquet(f, columns=["pool_id", "block_number", "log_index", "timestamp", "sender", "tickLower", "tickUpper",
                                                "liquidityDelta"]) for f in sorted(glob.glob(os.path.join(SCR, "step1", "modliq", "*.parquet")))])
    ml = ml[ml.pool_id.isin(ids)].sort_values(["pool_id", "block_number", "log_index"])
    pf = pd.concat([pd.read_parquet(f) for f in glob.glob(os.path.join(SCR, "step1", "pf", "*.parquet"))])
    pf = pf[pf.pool_id.isin(ids)]
    out = {}
    for pid in ids:
        pr = P[P.pool_id == pid].iloc[0].to_dict()
        g = sw[sw.pool_id == pid]
        hz = CT.block_at_or_after(CT.bt(int(pr["block"])) + CS.HORIZON) - 1
        m = ml[(ml.pool_id == pid) & (ml.block_number <= hz)]
        f = pf[pf.pool_id == pid]
        out[pid] = dict(pool=pr, data_end=hz, g=g,
                        m_=list(zip(m.block_number, m.log_index, m.timestamp, m.sender, m.tickLower, m.tickUpper, m.liquidityDelta)),
                        f_=sorted(zip(f.block_number, f.log_index, f.timestamp, f.protocolFee)))
    return out


def sim_at(d, eb, stake_usd, exits, excl_tx):
    """Вход в КОНЦЕ блока eb, ставка stake_usd; exits: {имя: блок выхода}; свопы с tx в excl_tx убраны из истории."""
    pool = d["pool"]; ctx = Ctx(pool); g = d["g"]
    g = g[~g.tx_hash.isin(excl_tx)]
    swaps = list(zip(g.block_number, g.log_index, g.timestamp, g.sender, g.amount0, g.amount1, g.sqrtPriceX96, g.liquidity, g.tick,
                     g.fee, g.tx_from, g.is_buy.fillna(False).astype(bool), g.tx_hash, g.tx_index))
    mods, pf, de = d["m_"], d["f_"], d["data_end"]
    t0 = int(pool["timestamp"]); b0 = int(pool["block"])
    ts = lambda b: t0 + (CT.bt(b) - CT.bt(b0))
    if eb > de: return {k: dict(status="entry_beyond_data") for k in exits}
    events = sorted([(e[0], e[1], 1, e) for e in swaps] + [(e[0], e[1], 0, e) for e in mods], key=lambda x: (x[0], x[1]))
    tm = TickMap(); s, tick = ctx.s0, ctx.tick0; i = 0
    while i < len(events) and events[i][0] <= eb:
        e = events[i][3]
        if events[i][2] == 0: tm.modify(int(e[4]), int(e[5]), int(e[6]))
        else: s, tick = int(e[6]), int(e[8])
        i += 1
    eth_e = CT.eu(ts(eb))
    stake = int(stake_usd / eth_e * 1e18)
    z_buy = ctx.buy_z41()
    swf_b, lp_b, _ = CT.fee_for(ctx, swaps, pf, eb, z_buy)
    if swf_b is None: return {k: dict(status="fee_unknown") for k in exits}
    L = tm.active_L(tick); P0 = ctx.P(s)
    s_post, used, tok, fee_b, filled, _, tick_post, _ = tm.swap_exact_in(s, tick, L, stake, z_buy, swf_b)
    if not filled or tok <= 0: return {k: dict(status="buy_unfilled_no_liquidity") for k in exits}
    g_in, _ = CT.gas_wei(eb, "buy")
    imp = 100 * (ctx.P(s_post) / P0 - 1)
    order = sorted((min(max(xb, eb + 1), de), k) for k, xb in exits.items() if xb is not None)
    res = {k: dict(status="no_exit") for k, xb in exits.items() if xb is None}
    ss, stk = s_post, tick_post; j = i; kk = 0
    while kk < len(order):
        xb, k = order[kk]
        if j < len(events) and events[j][0] <= xb:
            kind, e = events[j][2], events[j][3]
            if kind == 0: tm.modify(int(e[4]), int(e[5]), int(e[6]))
            else:
                a0 = int(e[4]); z41 = a0 < 0
                gross = -a0 if z41 else -int(e[5])
                if gross > 0: ss, _, _, _, _, _, stk, _ = tm.swap_exact_in(ss, stk, tm.active_L(stk), gross, z41, int(e[9]))
            j += 1; continue
        swf_s, _, _ = CT.fee_for(ctx, swaps, pf, xb + 1, not z_buy)
        Lx = tm.active_L(stk)
        _, usedq, outq, fee_s, filled_s, _, _, _ = tm.swap_exact_in(ss, stk, Lx, tok, not z_buy, swf_s)
        g_out, _ = CT.gas_wei(xb, "sell")
        r = outq - stake - g_in - g_out
        res[k] = dict(status="entered", exit_block=xb, exit_ts=ts(xb), L_at_exit=Lx, sell_filled=filled_s, impact_pct=imp,
                      result_usd=r / 1e18 * eth_e, result_pct=100 * r / stake, gas_usd=(g_in + g_out) / 1e18 * eth_e,
                      fee_usd=(fee_b + fee_s) / 1e18 * eth_e)
        kk += 1
    return res


def main():
    comp = pd.read_csv(os.path.join(DATA, "competitors.csv"))
    OUTS = comp[~comp.farm_wallet].address.tolist()
    op = pd.read_csv(os.path.join(DATA, "operator_pools_337.csv")).set_index("pool_id")
    cr = pd.read_csv(os.path.join(DATA, "creator_links.csv")).set_index("pool_id")
    ml = pd.concat([pd.read_parquet(f, columns=["pool_id", "block_number", "timestamp", "liquidityDelta", "tx_hash"])
                    for f in glob.glob(os.path.join(SCR, "step1", "modliq", "*.parquet"))])
    ml = ml[ml.pool_id.isin(op.index)]
    rem = ml[ml.liquidityDelta.map(int) < 0].sort_values("block_number").groupby("pool_id").first()
    cols = ["pool_id", "block_number", "log_index", "timestamp", "sender", "amount0", "amount1", "amount0_f", "amount1_f", "sqrtPriceX96",
            "liquidity", "tick", "fee", "tx_from", "is_buy", "tx_hash", "base_fee_per_gas", "tx_index", "buyer", "tx_to"]
    sw = pd.read_parquet(CS.SW24["hist"], columns=cols)
    bf = sw.groupby("block_number").base_fee_per_gas.median().sort_index()
    CS.setup_globals([(bf.index.values.astype(np.int64), bf.values.astype(np.float64))])
    sw = sw[sw.pool_id.isin(op.index)].sort_values(["pool_id", "block_number", "tx_index", "log_index"])
    x = sw[sw.buyer.isin(OUTS)]
    pools = load_pools(sorted(set(x.pool_id)), sw)
    rows = []
    for (a, pid), g in x.groupby(["buyer", "pool_id"], sort=False):
        d = pools[pid]; ctx = Ctx(d["pool"]); pr = op.loc[pid]
        qcol = "amount0_f" if ctx.qside == 0 else "amount1_f"; tcol = "amount1_f" if ctx.qside == 0 else "amount0_f"
        q = 10 ** ctx.qdec; tq = 10 ** ctx.tdec
        b = g[g.is_buy == True]; sl = g[g.is_buy == False]
        if not len(b): continue
        b1 = b.iloc[0]
        allp = sw[sw.pool_id == pid]
        c = allp[allp.buyer.isin(CS.CL) & (allp.is_buy == True)]
        fm = allp[allp.tx_to.isin(["0xe264430807f0b62688420ac17faad06b3ed40873", "0xf7360bda0c4fbf11a9a3b898eed829fc54e71711"]) & (allp.is_buy == True)]
        ref = c.iloc[0] if len(c) else None; fref = fm.iloc[0] if len(fm) else None
        rel = lambda r_: (None, None, None) if r_ is None else (int(b1.timestamp - r_.timestamp), int(b1.block_number - r_.block_number),
                          "до" if (b1.block_number, b1.tx_index) < (r_.block_number, r_.tx_index) else "после")
        rc, rf = rel(ref), rel(fref)
        paid = -b[qcol].clip(upper=0).sum() / q
        recv = sl[qcol].clip(lower=0).sum() / q
        tok_net = g[tcol].sum() / tq
        rts = rem.timestamp.get(pid); rbl = rem.block_number.get(pid)
        end_ts = int(d["pool"]["timestamp"]) + 86400
        removed = rts is not None and rts <= end_ts
        last_s = int(allp.sqrtPriceX96.iloc[-1]); Plast = ctx.P(last_s)
        resid_val = 0.0 if removed else max(tok_net, 0) * Plast
        eu = CT.eu(int(b1.timestamp))
        real_q = recv - paid + resid_val
        if tok_net <= max(b[tcol].sum() / tq, 1e-30) * 1e-6: state = "всё продано"
        elif removed and len(sl): state = "продал часть; остаток застрял: LP снята"
        elif removed: state = "не продавал; токен застрял: LP снята"
        else: state = "открыто; LP на месте до конца окна 24 ч"
        excl = set(g.tx_hash)
        xs = int(sl.iloc[0].block_number) if len(sl) else None
        c300 = CT.block_at_or_after(int(b1.timestamp) + 300)
        exits = {"their": xs, "5m": c300}
        sim_same = sim_at(d, int(b1.block_number), paid * eu, exits, excl) if paid > 0 else {}
        sim_100 = sim_at(d, int(b1.block_number), 100.0, exits, excl)
        imp_same = (sim_same.get("5m") or {}).get("impact_pct")
        row = dict(address=a, pool_id=pid, quote=pr.quote, cl_pool=bool(pr.cl), half=pr.half,
                   pool_created_utc=pd.to_datetime(int(d["pool"]["timestamp"]), unit="s"),
                   first_buy_utc=pd.to_datetime(int(b1.timestamp), unit="s"), first_buy_tx=TX + b1.tx_hash, first_buy_block=int(b1.block_number),
                   age_at_buy_s=int(b1.timestamp - d["pool"]["timestamp"]), n_buys=len(b), n_sells=len(sl), via=b1.tx_to,
                   rel_cluster_s=rc[0], rel_cluster_blocks=rc[1], vs_cluster=rc[2], rel_farm_s=rf[0], rel_farm_blocks=rf[1], vs_farm=rf[2],
                   paid_quote=paid, paid_usd=paid * eu,
                   first_sell_utc=pd.to_datetime(int(sl.iloc[0].timestamp), unit="s") if len(sl) else None,
                   hold_to_first_sell_s=int(sl.iloc[0].timestamp - b1.timestamp) if len(sl) else None,
                   last_sell_tx=TX + sl.iloc[-1].tx_hash if len(sl) else None,
                   buy_price=paid / max(b[tcol].sum() / tq, 1e-30),
                   sell_price=recv / max(-sl[tcol].sum() / tq, 1e-30) if len(sl) else None,
                   received_quote=recv, tokens_left=max(tok_net, 0), lp_removed_utc=pd.to_datetime(rts, unit="s") if rts is not None else None,
                   lp_remove_tx=TX + rem.tx_hash.get(pid) if rts is not None else None,
                   buy_to_lp_removal_s=int(rts - b1.timestamp) if rts is not None else None,
                   sold_before_removal=bool(len(sl) and (rbl is None or sl.iloc[-1].block_number <= rbl)),
                   state=state, real_result_quote=real_q, real_result_usd=real_q * eu, real_result_pct=100 * real_q / paid if paid else None,
                   real_mark_last_usd=(recv - paid + max(tok_net, 0) * Plast) * eu)
        for tag, R in (("same", sim_same), ("100", sim_100)):
            for k in ("their", "5m"):
                r = R.get(k, {})
                row[f"sim{tag}_{k}_status"] = r.get("status")
                row[f"sim{tag}_{k}_usd"] = r.get("result_usd")
                row[f"sim{tag}_{k}_pct"] = r.get("result_pct")
                row[f"sim{tag}_{k}_gas_usd"] = r.get("gas_usd")
        row["sim_impact_same_pct"] = imp_same
        row["sim_impact_100_pct"] = (sim_100.get("5m") or {}).get("impact_pct")
        row["sim_5m_L_at_exit"] = (sim_100.get("5m") or {}).get("L_at_exit")
        row["removed_within_5m_of_buy"] = rts is not None and rts - b1.timestamp <= 300
        rows.append(row)
    T = pd.DataFrame(rows)
    T["reason"] = T.apply(reason, axis=1)
    T.sort_values(["address", "first_buy_utc"]).to_csv(os.path.join(DATA, "check2_outsider_trades.csv"), index=False)
    pd.set_option("display.width", 250); pd.set_option("display.max_columns", 50); pd.set_option("display.max_rows", 200)
    print(T[["address", "pool_id", "rel_cluster_s", "rel_farm_s", "paid_usd", "hold_to_first_sell_s", "state", "real_result_usd",
             "simsame_their_usd", "simsame_5m_usd", "sim100_5m_pct", "buy_to_lp_removal_s", "reason"]].round(2).to_string())


def reason(r):
    out = []
    if r.vs_farm == "до" or (r.rel_farm_s is None):
        out.append("вход до фермы (снайп в блоке создания)" if r.vs_farm == "до" else "ферма в пуле не покупала")
    elif r.vs_cluster == "после" and r.rel_cluster_s is not None and r.rel_cluster_s > 0:
        out.append("вход после кластера")
    if r.state.startswith("не продавал"): out.append("не продал до снятия LP")
    elif "застрял" in r.state: out.append("продал не всё до снятия LP")
    if r.removed_within_5m_of_buy: out.append("LP снята в течение 5 мин после покупки")
    if r.hold_to_first_sell_s is not None and r.hold_to_first_sell_s > 300 and (r.simsame_5m_usd or 0) > (r.simsame_their_usd or 0) + 0.01:
        out.append("поздний выход (5 мин было бы лучше)")
    if r.hold_to_first_sell_s is not None and r.hold_to_first_sell_s < 300 and (r.simsame_5m_usd or 0) > (r.simsame_their_usd or 0) + 0.01:
        out.append("ранний выход (через 5 мин было бы лучше)")
    if r.sim_impact_same_pct is not None and r.sim_impact_same_pct > 5: out.append("крупная сделка: проскальзывание")
    g = r.simsame_5m_gas_usd
    if g is not None and r.paid_usd and g > 0.2 * r.paid_usd: out.append("мелкая сумма: газ съедает")
    if not out: out.append("рост цены за время удержания мал")
    return "; ".join(out)


if __name__ == "__main__":
    main()
