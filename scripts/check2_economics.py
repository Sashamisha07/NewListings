"""Проверка 2, пункт 3: экономика оператора 0x1ca0abb8 по 337 пулам (Base, Uniswap v4 без хука, 12.10–10.11.2026).

Только чтение. Входы:
  - локальные parquet: свопы и ModifyLiquidity (scratchpad/step1), пулы, свопы первых 24 ч (tx_to);
  - кэш HyperSync / RPC в scratchpad/check2 (получен hsq.py и этим скриптом, см. fetch_*):
      farm_gas_sample.json  — 10 окон блоков, все tx с адресов whitelist (gas_used, effective_gas_price, l1_fee);
      creator_receipts.pkl  — квитанции всех 1 849 tx, отправленных создателями (publicnode);
      qE_sys.json           — tx казны (8 EOA) и оператора с блока 52 486 927 (HyperSync);
      qA_cp.json            — контрагенты казны вне сети оператора;
      qB_tokpools.json      — все события с токеном оператора в indexed-поле (создание пулов на других DEX).
Правило фермы: своп принадлежит ферме, если tx.from есть в whitelist-реестрах оператора 0x7ca37c3f/0x4229033d
(18 000 адресов). В данных это совпадает с tx.to ∈ {0xe2644308, 0xf7360bda} без единого исключения.
Выход: data/cluster/check2_operator_pnl.csv, data/cluster/check2_treasury_flows.csv.
"""
import glob, json, math, sys
import numpy as np, pandas as pd

SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad"
C2 = SCR + "/check2"
OUTD = "/home/user/newlistings/data/cluster"
B0, B1 = 52486927, 55824121            # 12.10.2026 00:00 – 10.11.2026 23:59:59 UTC
ROUTERS = {"0xe264430807f0b62688420ac17faad06b3ed40873", "0xf7360bda0c4fbf11a9a3b898eed829fc54e71711"}
TREAS = ['0x07f190037c9248557b040b0a04b908243ac1ea55', '0xf608dddbd65c107e13d4a20d7fe2a8803afee33b',
         '0x8d2ef2bdd96b91b873cc3327b8fdada003cc761d', '0x0a7eb55a44cc92e1db2c4e513f0960748f5df67d',
         '0x4d7ac729ab7d83a87d7fa3d9e586391dbee6e0ff', '0x3ab66da5737b5940c9fda4f8b5aa471513577b60',
         '0x03310a73a20edc337a7e3ff361061a4ecb9e343b', '0xb999f3b84fde4979907109ded4537d6c98aa315b']
OP = "0x1ca0abb8a5457f6cf1de99fc5f5a8b763d88e18e"
PAYOUT = "0xf4ff6e743dc6c4acb91c98ffaa578ebb5cfc27db"
WETH = "0x4200000000000000000000000000000000000006"; ZERO = "0x" + "0" * 40
Q96 = 2 ** 96
TX = "https://basescan.org/tx/"
hx = lambda x: int(x, 16) if isinstance(x, str) else (x or 0)


def load():
    P = pd.read_csv(OUTD + "/operator_pools_337.csv")
    ids = list(P.pool_id)
    S = pd.concat([pd.read_parquet(f, filters=[("pool_id", "in", ids)]) for f in glob.glob(SCR + "/step1/swaps/*.parquet")])
    M = pd.concat([pd.read_parquet(f, filters=[("pool_id", "in", ids)]) for f in glob.glob(SCR + "/step1/modliq/*.parquet")])
    PP = pd.read_parquet(SCR + "/step1/pools.parquet").set_index("pool_id")
    L = pd.read_pickle(SCR + "/cluster/operator_lists.pkl")
    W = set(L[L.kind == "whitelist"].addr)
    tt = pd.read_parquet(SCR + "/copytrade/swaps24h.parquet", columns=["tx_hash", "tx_to"]).drop_duplicates("tx_hash")
    S = S.merge(tt, on="tx_hash", how="left")
    return P, S.sort_values(["block_number", "log_index"]), M.sort_values(["block_number", "log_index"]), PP, W


def sq(t):
    return math.sqrt(1.0001 ** t)


def amounts(L, tl, tu, sp):
    """Uniswap v3/v4: количества токенов позиции L в диапазоне [tl, tu] при sqrtP = sp."""
    sa, sb = sq(tl), sq(tu)
    if sp <= sa: return L * (sb - sa) / (sa * sb), 0.0
    if sp >= sb: return 0.0, L * (sb - sa)
    return L * (sb - sp) / (sp * sb), L * (sp - sa)


def farm_gas_model(S):
    """Газ фермы: выборка 10 окон (HyperSync), стоимость tx = gas_used·effective_gas_price + l1_fee."""
    T = pd.DataFrame(json.load(open(C2 + "/farm_gas_sample.json")))
    for c in ["gas_used", "effective_gas_price", "l1_fee"]: T[c] = T[c].apply(hx)
    T["cost"] = (T.gas_used * T.effective_gas_price + T.l1_fee) / 1e18
    sw = S.drop_duplicates("tx_hash").set_index("tx_hash")
    T["in337"] = T.hash.isin(sw.index)
    t = T[T.in337].copy(); t["base"] = t.hash.map(sw.base_fee_per_gas)
    tip = float((t.effective_gas_price - t.base).median()); gas = float(t.gas_used.median()); l1 = float(t.l1_fee.median())
    # проверка модели на выборке
    est = ((gas * (t.base + tip) + l1) / 1e18).sum()
    inner = T[(T.win_start > B0) & (T.win_start < B1 - 30000)]          # окна 2–9 целиком внутри периода
    overhead = inner.cost.sum() / inner[inner.in337].cost.sum()        # approve/transfer/прочие tx фермы
    info = dict(sample_tx=len(T), sample_in337=int(T.in337.sum()), gas_median=gas, tip_median_wei=tip, l1_median_wei=l1,
                sample_actual_eth=float(t.cost.sum()), sample_model_eth=float(est), overhead_factor=float(overhead),
                failed_share=float((T.status == 0).mean()))
    return (gas, tip, l1), info


def pools(P, S, M, PP, W):
    S = S.copy()
    S["farm"] = S.tx_from.isin(W)
    qi = {r.pool_id: (0 if r.currency0 in (ZERO, WETH) else 1) for r in P.itertuples()}
    q = [int(a0) if qi[p] == 0 else int(a1) for p, a0, a1 in zip(S.pool_id, S.amount0, S.amount1)]
    S["qe"] = np.array(q, dtype=float) / 1e18                      # <0: свопер платит ETH (покупка токена)
    S["buy"] = S.qe < 0
    S["eth_in"] = np.where(S.buy, -S.qe, 0.0); S["eth_out"] = np.where(~S.buy, S.qe, 0.0)
    pf = np.where(S.fee == 125, 25 / 1e6, 0.0)                     # Swap.fee=125 → protocolFee 25 pips + lpFee 100
    S["proto_eth"] = np.where(S.buy, S.eth_in * pf, 0.0)
    S["lpfee_eth"] = np.where(S.buy, S.eth_in * 100 / 1e6 * (1 - pf), 0.0)
    (gas, tip, l1), ginfo = farm_gas_model(S)
    S["gas_est"] = np.where(S.farm, (gas * (S.base_fee_per_gas + tip) + l1) / 1e18, 0.0)
    cr = pd.read_pickle(C2 + "/creator_receipts.pkl").merge(pd.read_pickle(C2 + "/creator_sent.pkl")[["hash", "from"]], on="hash")
    cr["cost"] = (cr.gas_used * cr.egp + cr.l1_fee) / 1e18
    cgas = cr.groupby("from").cost.sum()
    gS = dict(tuple(S.groupby("pool_id"))); gM = dict(tuple(M.groupby("pool_id")))
    rows = []
    for r in P.itertuples():
        s = gS.get(r.pool_id, S.iloc[:0]); m = gM[r.pool_id]; k = qi[r.pool_id]
        lp_in = lp_out = fee_alloc = 0.0; last = (0, 0); adds, rems = [], []
        key = s.block_number * 100000 + s.log_index
        for e in m.itertuples():
            ek = e.block_number * 100000 + e.log_index
            prev = s[key < ek]
            spx = int(prev.sqrtPriceX96.iloc[-1]) if len(prev) else int(PP.loc[r.pool_id, "sqrtPriceX96"])
            a = amounts(abs(int(e.liquidityDelta)), e.tickLower, e.tickUpper, spx / Q96)
            eth = a[k] / 1e18
            if int(e.liquidityDelta) > 0:
                lp_in += eth; adds.append(e.tx_hash)
            else:
                lp_out += eth; rems.append(e.tx_hash)
                fee_alloc += s[(key > last[0] * 100000 + last[1]) & (key < ek)].lpfee_eth.sum()   # единственный LP
            last = (e.block_number, e.log_index)
        f = s[s.farm]; o = s[~s.farm]
        rows.append(dict(
            pool_id=r.pool_id, token=r.token, quote=r.quote, creator=r.tx_from,
            created_utc=pd.to_datetime(r.timestamp, unit="s"), cl4=r.cl, farm_traded=r.farm,
            n_farm_swaps=len(f), n_farm_tx=f.tx_hash.nunique(), n_ext_swaps=len(o), n_ext_addr=o.tx_from.nunique(),
            lp_eth_in=lp_in, farm_buy_eth=f.eth_in.sum(), farm_sell_eth=f.eth_out.sum(),
            lp_eth_out_principal=lp_out, lp_fee_eth=fee_alloc,
            ext_buy_eth=o.eth_in.sum(), ext_sell_eth=o.eth_out.sum(), proto_fee_eth=s.proto_eth.sum(),
            gas_farm_eth=f.drop_duplicates("tx_hash").gas_est.sum(), gas_creator_eth=cgas.get(r.tx_from, np.nan),
            n_removes=len(rems), add_tx=TX + adds[0], remove_tx=TX + rems[-1]))
    D = pd.DataFrame(rows)
    D["gas_creator_eth"] = D.gas_creator_eth.fillna(cgas.median())        # 9 пулов без кэша tx создателя: медиана
    D["op_eth_in"] = D.lp_eth_in + D.farm_buy_eth
    D["op_eth_out"] = D.farm_sell_eth + D.lp_eth_out_principal + D.lp_fee_eth
    D["op_net_before_gas"] = D.op_eth_out - D.op_eth_in
    D["gas_eth"] = D.gas_farm_eth + D.gas_creator_eth
    D["op_net_eth"] = D.op_net_before_gas - D.gas_eth
    D["ext_net_eth"] = D.ext_sell_eth - D.ext_buy_eth
    # нулевая сумма в пуле: всё ETH, вошедшее в пул, вышло из него (остаток — пыль округления)
    D["residual_in_pool_eth"] = (D.lp_eth_in + D.farm_buy_eth + D.ext_buy_eth - D.farm_sell_eth - D.ext_sell_eth
                                 - D.proto_fee_eth - D.lp_eth_out_principal - D.lp_fee_eth)
    D["check_op_vs_ext"] = D.op_net_before_gas - (-D.ext_net_eth - D.proto_fee_eth)   # = −residual
    return D, ginfo, cr


def treasury_flows(P):
    """Top-level ETH казны и оператора 12.10–13.11 (HyperSync qE_sys) с метками контрагентов."""
    r = json.load(open(C2 + "/qE_sys.json"))
    blk = {hx(b["number"]): hx(b["timestamp"]) for b in r["blocks"]}
    t = pd.DataFrame(r["transactions"])
    for c in ["block_number", "value", "gas_used", "effective_gas_price", "l1_fee"]: t[c] = t[c].apply(hx)
    A = set(TREAS + [OP])
    t = t[t["from"].isin(A) | t["to"].isin(A)].copy()
    t["eth"] = t.value / 1e18
    t["gas_eth"] = np.where(t["from"].isin(A), (t.gas_used * t.effective_gas_price + t.l1_fee) / 1e18, 0.0)
    PA = pd.read_pickle(SCR + "/cluster/payouts_all.pkl"); NET = set(PA.payer) | set(PA.rcpt)
    CR = set(P.tx_from)
    BR = {"0x97986b0865e3cae56d82a21a4ea5ca6e088e65a1":
          "EOA-транзит: за 1–3 мин пересылает ETH в контракты с вызовами depositNative(...) / store(...) (по 4byte — депозиты моста), получатель вне Base не установлен"}

    def lab(a):
        if a in ROUTERS: return "роутер оператора"
        if a in TREAS: return "казна (своя)"
        if a == OP: return "оператор 0x1ca0abb8"
        if a == PAYOUT: return "контракт выплат 0xf4ff"
        if a in CR: return "создатель пула из 337"
        if a in NET: return "сеть создателей (выплаты 0xf4ff)"
        if a in BR: return BR[a]
        return "не установлено"
    rows = []
    t = t.rename(columns={"from": "frm"})
    for x in t.itertuples():
        if x.frm in A and x.to in A:
            d, me, cp = "внутри", x.frm, x.to
        elif x.frm in A:
            d, me, cp = "out", x.frm, x.to
        else:
            d, me, cp = "in", x.to, x.frm
        rows.append(dict(utc=pd.to_datetime(blk.get(x.block_number, 0), unit="s"), block=x.block_number,
                         in_period=B0 <= x.block_number <= B1, direction=d, address=me, counterparty=cp,
                         counterparty_label=lab(cp), eth=x.eth, gas_eth=x.gas_eth, status=x.status,
                         selector=(x.input or "")[:10], tx=TX + x.hash))
    return pd.DataFrame(rows).sort_values("block")


def main():
    P, S, M, PP, W = load()
    nr = ((~S.tx_from.isin(W)) & S.tx_to.isin(ROUTERS)).sum(); nw = (S.tx_from.isin(W) & S.tx_to.notna() & ~S.tx_to.isin(ROUTERS)).sum()
    print("правило фермы: не-whitelist через роутер", nr, "| whitelist мимо роутера", nw)
    D, ginfo, cr = pools(P, S, M, PP, W)
    D.to_csv(OUTD + "/check2_operator_pnl.csv", index=False, float_format="%.9g")
    cols = ["lp_eth_in", "farm_buy_eth", "farm_sell_eth", "lp_eth_out_principal", "lp_fee_eth", "op_eth_in", "op_eth_out",
            "op_net_before_gas", "gas_farm_eth", "gas_creator_eth", "op_net_eth", "ext_buy_eth", "ext_sell_eth",
            "ext_net_eth", "proto_fee_eth", "residual_in_pool_eth"]
    print(D[cols].sum().to_string())
    print("пулов с op_net_eth<0:", (D.op_net_eth < 0).sum(), "| |residual| max", D.residual_in_pool_eth.abs().max())
    print("газ-модель:", json.dumps(ginfo))
    print("газ создателей, все tx:", cr.cost.sum(), "| tx:", len(cr))
    F = treasury_flows(P)
    F.to_csv(OUTD + "/check2_treasury_flows.csv", index=False, float_format="%.9g")
    p = F[F.in_period & (F.status == 1)]
    print(p.groupby(["direction", "counterparty_label"]).agg(n=("tx", "size"), eth=("eth", "sum")).to_string())
    print("газ казны/оператора в периоде:", p.gas_eth.sum())
    # другие пулы с токенами оператора
    L = pd.DataFrame(json.load(open(C2 + "/qB_tokpools.json"))["logs"])
    ini = L[L.topic0 == "0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438"]
    extra = ini[~ini.topic1.isin(set(P.pool_id))]
    print("событий с токеном оператора:", len(L), "| v4 Initialize вне 337:", len(extra),
          "| v2 PairCreated / v3 PoolCreated:", L.topic0.isin(["0x0d3648bd0f6ba80134a33ba9275ac585d9d315f0ad8355cddefde31afa28d0e9",
                                                                 "0x783cca1c0412dd0d695e784568c96da2e9c22ff989357a2e8b1d9b2b4e6b7118"]).sum())
    ids = list(extra.topic1)
    X = pd.concat([pd.read_parquet(f, filters=[("pool_id", "in", ids)]) for f in glob.glob(SCR + "/step1/swaps/*.parquet")])
    PPx = PP[PP.index.isin(ids)]
    PAy = pd.read_pickle(SCR + "/cluster/payouts_all.pkl")
    print("из них в данных:", len(PPx), "| создатель из сети оператора:", PPx.tx_from.isin(set(PAy.payer) | set(PAy.rcpt) | set(P.tx_from) | W).sum(),
          "| свопов:", len(X), "| свопов фермы:", X.tx_from.isin(W).sum())


if __name__ == "__main__":
    main()
