"""Step 1 summary + checks for the 30-day pull (reads parquet written by pull_30d.py; no network)."""
import glob, json, os
import pandas as pd

SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad/step1"
REPO = "/home/user/newlistings/data/step1"
os.makedirs(REPO, exist_ok=True)
CENSUS_LAST_BLOCK = 56_220_009
W = json.load(open(SCR + "/window.json"))
init = pd.read_parquet(SCR + "/init_all.parquet")
pools = pd.read_parquet(SCR + "/pools.parquet")
tok = pd.read_parquet(SCR + "/tokens.parquet")
def load(d): return pd.concat([pd.read_parquet(f) for f in sorted(glob.glob(SCR + "/%s/*.parquet" % d))], ignore_index=True)
sw, ml, pf = load("swaps"), load("modliq"), load("pf")
print("rows swaps", len(sw), "modliq", len(ml), "pf", len(pf))
S = {"window": W}

# --- final pools.parquet (already has decimals) + observed age
pools.to_parquet(SCR + "/pools.parquet", index=False)

# --- consistency / uniqueness
chk = {}
for name, d in (("init", init.rename(columns={"block": "block_number"})), ("swap", sw), ("modliq", ml), ("protocol_fee", pf)):
    chk[name] = {"rows": int(len(d)), "dup_block_logindex": int(d.duplicated(["block_number", "log_index"]).sum()),
                 "null_timestamp": int(d.timestamp.isna().sum()),
                 "null_tx_from": int(d.tx_from.isna().sum()) if "tx_from" in d else None}
chk["swap"]["null_base_fee"] = int(sw.base_fee_per_gas.isna().sum())
chk["modliq"]["null_tx_to"] = int(ml.tx_to.isna().sum())
chk["init"]["null_tx_to"] = int(init.tx_to.isna().sum())
sel_ids = set(pools.pool_id)
chk["swap"]["pools_not_selected"] = int((~sw.pool_id.isin(sel_ids)).sum())
chk["modliq"]["pools_not_selected"] = int((~ml.pool_id.isin(sel_ids)).sum())
pb = dict(zip(pools.pool_id, pools.block)); pt = dict(zip(pools.pool_id, pools.timestamp))
chk["swap"]["before_pool_init_block"] = int((sw.block_number < sw.pool_id.map(pb)).sum())
chk["swap"]["max_block"] = int(sw.block_number.max()); chk["swap"]["max_ts"] = int(sw.timestamp.max())
chk["swap"]["ts_nonmonotonic_vs_block"] = int((sw.sort_values(["block_number", "log_index"]).timestamp.diff() < 0).sum())
S["checks"] = chk

# --- tokens
S["tokens"] = {"n": int(len(tok)), "missing_decimals": int(tok.decimals.isna().sum()),
               "missing_list": tok[tok.decimals.isna()][["address", "error"]].to_dict("records")}
S["pools_with_missing_decimals"] = int((pools.decimals0.isna() | pools.decimals1.isna()).sum())

# --- counts
nsw = sw.groupby("pool_id").size(); nml = ml.groupby("pool_id").size()
pools["n_swaps"] = pools.pool_id.map(nsw).fillna(0).astype(int); pools["n_modliq"] = pools.pool_id.map(nml).fillna(0).astype(int)
g = pools.groupby(["group", "half", "quote"]).agg(n_pools=("pool_id", "size"), n_swaps=("n_swaps", "sum"), n_modliq=("n_modliq", "sum"),
                                                   n_pools_zero_swaps=("n_swaps", lambda x: int((x == 0).sum()))).reset_index()
g.to_csv(REPO + "/pools_by_group.csv", index=False)
S["init_total"] = int(len(init)); S["init_by_group"] = init.group.value_counts().to_dict(); S["init_excl_reason"] = init.excl_reason.value_counts().to_dict()
S["selected_pools"] = int(len(pools))
S["selected_by_group_half"] = {f"{k[0]}|{k[1]}": int(v) for k, v in pools.groupby(["group", "half"]).size().items()}
S["selected_by_quote"] = pools.quote.value_counts().to_dict()
S["selected_by_group_quote"] = {f"{k[0]}|{k[1]}": int(v) for k, v in pools.groupby(["group", "quote"]).size().items()}
S["totals"] = {"swaps": int(len(sw)), "modliq": int(len(ml)), "protocol_fee_events": int(len(pf)), "pools_zero_swaps": int((pools.n_swaps == 0).sum())}
S["observed_age_hours"] = pools.observed_age_hours.describe().round(2).to_dict()
pools.drop(columns=["n_swaps", "n_modliq"]).to_parquet(SCR + "/pools.parquet", index=False)
sw_tok = pools[["pool_id", "n_swaps", "n_modliq"]]

# --- excluded hooks top 10
ex = init[init.excl_reason == "hook_not_selected"]
top = ex.groupby("hooks").agg(n_pools=("pool_id", "size"), n_quote_eth_weth_usdc=("quote", lambda x: int((x != "OTHER").sum())),
                              first_ts=("timestamp", "min"), last_ts=("timestamp", "max")).sort_values("n_pools", ascending=False).head(10).reset_index()
fm = lambda t: pd.to_datetime(t, unit="s", utc=True).dt.strftime("%Y-%m-%dT%H:%M:%SZ")
top["first_init_utc"], top["last_init_utc"] = fm(top.first_ts), fm(top.last_ts)
top.drop(columns=["first_ts", "last_ts"]).to_csv(REPO + "/excluded_top_hooks.csv", index=False)
S["excluded_top_hooks"] = top.drop(columns=["first_ts", "last_ts"]).to_dict("records")
S["n_distinct_hooks_all"] = int(init.hooks.nunique())

# --- consistency with the 7-day census
c = pd.read_csv(REPO + "/../step0/pools_7d.csv")
c["pool_id"] = c.pool_id.str.lower()
ov = pools[(pools.timestamp >= 1793750400) & (pools.timestamp < 1794355200)]
swc = sw[sw.block_number <= CENSUS_LAST_BLOCK].groupby("pool_id").size()
mlc = ml[ml.block_number <= CENSUS_LAST_BLOCK].groupby("pool_id").size()
m = ov[["pool_id", "group"]].merge(c[["pool_id", "n_swaps", "n_modify_events"]], on="pool_id", how="left", indicator=True)
in_c = m[m._merge == "both"].copy()
in_c["mine_swaps"] = in_c.pool_id.map(swc).fillna(0).astype(int); in_c["mine_mod"] = in_c.pool_id.map(mlc).fillna(0).astype(int)
bad = in_c[in_c.mine_swaps != in_c.n_swaps]; badm = in_c[in_c.mine_mod != in_c.n_modify_events]
# census pools that fall in selection rules but are missing on my side
c_ids = set(c.pool_id)
init7 = init[(init.timestamp >= 1793750400) & (init.timestamp < 1794355200)]
S["census_consistency"] = {"overlap_selected_pools_2026-11-04..11-10": int(len(ov)), "found_in_census": int(len(in_c)), "not_in_census": int((m._merge == "left_only").sum()),
                           "census_pools_total": int(len(c)), "init_in_window_overlap_all_hooks": int(len(init7)),
                           "swap_count_mismatch_pools": int(len(bad)), "modliq_count_mismatch_pools": int(len(badm)),
                           "sum_swaps_mine_vs_census": [int(in_c.mine_swaps.sum()), int(in_c.n_swaps.sum())],
                           "sum_modliq_mine_vs_census": [int(in_c.mine_mod.sum()), int(in_c.n_modify_events.sum())],
                           "init_ids_match_census": bool(set(init7.pool_id) == c_ids),
                           "mismatch_examples": bad.head(10).to_dict("records")}
json.dump(S, open(REPO + "/summary.json", "w"), indent=1, default=str)
print(json.dumps(S, indent=1, default=str)[:6000])
