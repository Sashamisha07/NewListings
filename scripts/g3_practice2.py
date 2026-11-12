"""G3 practice, part 2 (READ-ONLY, local data only): attributable re-alignment value of hook internal swaps, and final data/g3/practice.csv.
For a shock that moves the pool price by relative d with quote volume X (USD), an arbitrageur who trades it back pays the pool LP fee f;
with locally linear impact the extractable value is ~ 0.5*X*(d-f)^2/d for d>f, else 0, capped at X (upper-bound style estimate, gas ignored).
f = median Swap.fee of non-internal swaps in the pool over the window (Swap.fee = applied LP fee, see docs/check3_lp_fee.md; Rehype/Clanker hook fees on top are ignored -> estimate is an upper bound)."""
import glob, json, os
import numpy as np, pandas as pd
SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad"; G3 = SCR + "/g3"; OUT = "/home/user/newlistings/data/g3"
WIN0, WIN1 = 1791763200, 1794355200
INT = {"0xffa37784d619f228d8b379d287a4d7282e500762", "0x0469a4bd3724dc86c9542f4694c976da13c450c0", "0x9982538f41f2ae29ddb9d3d9307010052984fdbb", "0x7777777c783bad88dacaf9a19e04238341e4497b"}
S = pd.concat([pd.read_parquet(f, columns=["pool_id", "sender", "fee", "timestamp"]) for f in sorted(glob.glob(SCR + "/step1/swaps/*.parquet"))])
S = S[(S.timestamp >= WIN0) & (S.timestamp < WIN1) & ~S.sender.isin(INT)]
fee = S.groupby("pool_id").fee.median() / 1e6
det = json.load(open(OUT + "/practice_details.json"))
res = {}
for f, key in [("shocks_0xffa3_0xb429.csv", "clanker_conv"), ("shocks_0x0469_0x0469.csv", "zora_conv"), ("shocks_0x9982_0xbdf9.csv", "rehype")]:
    D = pd.read_csv(G3 + "/" + f); D["f"] = D.pool.map(fee).fillna(0.0); d = D.dev.abs()
    D["ev"] = np.minimum(np.where(d > D.f, 0.5 * D.usd * (d - D.f) ** 2 / d.replace(0, np.nan), 0.0), D.usd)  # capped at shock volume: linear approximation fails for |d|>>1 (near-empty pools)
    res[key] = {"shocks": len(D), "share_dev_gt_fee": float((d > D.f).mean()), "ev_usd_30d": float(D.ev.sum()), "ev_max": float(D.ev.max()),
                "ev_top5": D.nlargest(5, "ev")[["pool", "tx", "usd", "dev", "f", "ev"]].to_dict("records"),
                "fee_p50": float(D.f.median()), "naive_lin_bound_usd": float((0.5 * d * D.usd).sum())}
    print(key, json.dumps(res[key], default=float)[:900])
det["attributable"] = res
json.dump(det, open(OUT + "/practice_details.json", "w"), indent=1, default=float)

C = pd.read_csv(G3 + "/direct_calls.csv")
def cs(D):
    n = len(D); vc = D["from"].value_counts()
    return n, len(vc), (vc.iloc[0] / n if n else np.nan)
def qq(x):
    x = pd.Series(x).dropna(); return "/".join(f"{v:.0f}" for v in np.percentile(x, [25, 50, 75])) if len(x) else ""
rows = []
def add(fn, calls, dist, top1, delay, pay, arb, verdict, usd30, note):
    rows.append({"function": fn, "calls": calls, "distinct_callers": dist, "top1_share": "" if top1 != top1 or top1 == "" else round(top1, 3), "delay_s_q25_med_q75": delay,
                 "payment_minus_gas_usd": pay, "arb_after_5_blocks_usd": arb, "verdict": verdict, "usd_30d": usd30, "note": note})
D = C[C.fn == "collectRewards(address)"]; n, k, t = cs(D)
add("Clanker LpLockerFeeConversion.collectRewards(address) [direct tx]", n, k, t, qq(D.delay_s), round(-D.gas_usd.sum(), 2), 0.0, "денег нет (занято одним ботом, без выплаты)", 0.0,
    f"выплаты вызывающему нет по коду; {int((D.n_swaps_in_tx>0).sum())} вызовов со свопом конвертации на ${D.swap_usd.sum():.2f}; delay = от max(создание+120 с, последний своп пула до блока вызова); delay и свопы известны только для {int(D.delay_s.notna().sum())} вызовов по {D["pool"].nunique()} пулам, созданным в окне (локальные свопы есть только для них)")
for key, name, trig in [("clanker_conv", "Clanker: внутренний своп конвертации комиссий (beforeSwap -> collectRewardsWithoutUnlock)", 0),
                        ("zora_conv", "Zora hook: внутренний своп комиссий в payout-валюту (afterSwap)", 1), ("rehype", "Doppler Rehype: buyback/rebalance свопы (afterSwap)", 2)]:
    r = det["internal_swaps"][trig]; a = res[key]
    add(name, r["n_shocks"], r["trigger_txfrom_distinct"], r["trigger_top1_share"], "0 (в той же tx)", "", round(a["ev_usd_30d"], 2),
        "денег нет" if a["ev_usd_30d"] < 500 else "свободно", round(a["ev_usd_30d"], 2),
        f"объём ${r['usd_sum']:.0f} за 30 дн, медиана ${r['usd_p50_p90_max'][0]:.3f}; |Δp| p50 {r['abs_dev_p50_p90'][0]:.2e}, p90 {r['abs_dev_p50_p90'][1]:.2e}; доля |Δp|>LP fee {a['share_dev_gt_fee']:.3%}; callers = tx.from триггерных свопов")
lf = det["limit_order_fills"]
add("ZoraLimitOrderBook.fill(...) с fillReferral (все пути)", lf["fills_with_referral"], len(lf["ref_recipients"]), max(v["fills"] for v in lf["ref_recipients"].values()) / lf["fills_with_referral"], "не установлено",
    round(lf["ref_usd_sum"], 2), "", "денег нет (≈$58/30 дн, 4 получателя)", round(lf["ref_usd_sum"], 2),
    f"получатели = fillReferral; чистые fill-tx без свопа: {lf['pure_fill_txs']} tx, реферал ${lf['pure_fill_ref_usd']:.2f} минус газ ${lf['pure_fill_gas_usd']:.2f}")
for fn, lab, note in [("0xbdf938149ac6a781f94faa0ed45e6a0e984c6544", "Doppler DopplerHookInitializer.collectFees(bytes32)", "caller_is_beneficiary"),
                      ("0xd59ce43e53d69f190e15d9822fb4540dccc91178", "Doppler DecayMulticurveInitializer.collectFees(bytes32)", "caller_is_beneficiary"),
                      ("0x9982538f41f2ae29ddb9d3d9307010052984fdbb", "Doppler Rehype.collectFees(address|bytes32)", "caller_is_beneficiary"),
                      ("0xf3622742b1e446d92e45e22923ef11c2fcd55d68", "Clanker FeeLocker.claim(address,address)", "caller_is_owner")]:
    D = C[C.to == fn]; n, k, t = cs(D)
    col = "release_to_caller" if note == "caller_is_beneficiary" else "caller_is_owner"
    share = D[col].astype(str).eq("True").mean()
    add(lab, n, k, t, "не применимо", f"0 постороннему (газ ${D.gas_usd.sum():.2f})", "", "денег нет (платит только бенефициару/feeOwner)", 0.0,
        f"доля вызовов, где вызывающий сам получатель: {share:.1%}")
add("Doppler Airlock.migrate(address)", 0, 0, "", "", "", "", "денег нет (0 вызовов; для пулов 0xbdf9/0xbb77 с бенефициарами невозможно)", 0.0,
    f"Migrate событий за всё время {det['airlock_migrate']['alltime_events']}, последнее в блоке {det['airlock_migrate']['last_block']} (до окна)")
add("Doppler DopplerHookInitializer.graduate(address)", 0, 0, "", "", "", "", "денег нет (0 вызовов)", 0.0, "Rehype не имеет флага ON_GRADUATION -> revert")
add("Clanker HookV2.mevModuleOperational / initializePoolOpen", 0, 0, "", "", "", "", "денег нет (0 прямых вызовов)", 0.0, "")
pd.DataFrame(rows).to_csv(OUT + "/practice.csv", index=False)
print(pd.DataFrame(rows)[["function", "calls", "distinct_callers", "top1_share", "usd_30d", "verdict"]].to_string())
