"""Step 2 of the cluster forward study: cluster activity + new same-block co-buyers in forward no_hook pools (first 24 h). Local only (parquet)."""
import itertools, json, os, sys
from collections import Counter, defaultdict
import pandas as pd, numpy as np

SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad"
FWD = SCR + "/forward"; PRI = SCR + "/copytrade/swaps24h.parquet"
OUT = "/home/user/newlistings/data/cluster"; os.makedirs(OUT, exist_ok=True)
CL = ["0x3be898e54e76edc34b9d4eaf4775402432b4f29b", "0xf8e5dd597ffdc9f82b10d816303a34b73d31f749", "0x7c4541193a4928d14eb37e645adee082bce84ab9", "0x8da79c8c7488a59f193954ca9b26675fe6614e56"]
MIN_POOLS = 5; MAX_GROUP = 40   # co-buy groups bigger than MAX_GROUP buyers in one pool-block are not pair-expanded (counted in stats)
ZERO = "0x" + "0" * 40; WETH = "0x4200000000000000000000000000000000000006"; USDC = "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"
Q = {ZERO, WETH, USDC}

w = json.load(open(FWD + "/window.json"))
init = pd.read_parquet(FWD + "/init_all.parquet"); pools = pd.read_parquet(FWD + "/pools.parquet")
sw = pd.read_parquet(FWD + "/swaps24h.parquet")
pools["token"] = np.where(pools.currency0.isin(Q), pools.currency1, pools.currency0)
meta = pools.set_index("pool_id")[["token", "censored", "observed_age_hours", "in_prior_dataset", "timestamp"]].rename(columns={"timestamp": "init_ts"})
buys = sw[sw.is_buy.fillna(False).astype(bool)].copy()
buys["day"] = pd.to_datetime(buys.init_ts, unit="s", utc=True).dt.strftime("%Y-%m-%d")
print("forward pools", len(pools), "first-24h swaps", len(sw), "buys", len(buys))

# ---------------- cluster activity -----------------
cb = buys[buys.buyer.isin(CL)].sort_values(["block_number", "log_index"])
rows = []
for pid, g in cb.groupby("pool_id"):
    f = g.iloc[0]; same = g[g.block_number == f.block_number]
    # same-block among cluster: any block in the pool with >=2 distinct cluster addresses
    blk = g.groupby("block_number").buyer.nunique()
    rows.append(dict(pool_id=pid, token=meta.token[pid], init_utc=pd.Timestamp(meta.init_ts[pid], unit="s", tz="UTC").strftime("%Y-%m-%dT%H:%M:%SZ"),
                     init_day=pd.Timestamp(meta.init_ts[pid], unit="s", tz="UTC").strftime("%Y-%m-%d"), first_cluster_buy_block=int(f.block_number), first_cluster_buy_ts=int(f.timestamp),
                     first_cluster_buy_utc=pd.Timestamp(f.timestamp, unit="s", tz="UTC").strftime("%Y-%m-%dT%H:%M:%SZ"), secs_after_init=int(f.timestamp - f.init_ts),
                     addresses=";".join(sorted(g.buyer.unique())), n_addresses=g.buyer.nunique(), n_buys=len(g),
                     addresses_first_block=";".join(sorted(same.buyer.unique())), same_block=bool(blk.max() >= 2), max_addrs_same_block=int(blk.max()),
                     censored=bool(meta.censored[pid]), observed_age_hours=round(float(meta.observed_age_hours[pid]), 2), in_prior_dataset=bool(meta.in_prior_dataset[pid])))
cp = pd.DataFrame(rows).sort_values("first_cluster_buy_block")
cp.to_csv(OUT + "/forward_cluster_pools.csv", index=False)
print("cluster pools", len(cp))

# ---------------- daily -----------------
ia = init.copy()
ia["day"] = ia.day_utc
d = ia.groupby("day").agg(init_total=("pool_id", "size")).join(ia[ia.group == "no_hook"].groupby("day").size().rename("new_no_hook_pools")) \
      .join(ia[ia.fee_zero].groupby("day").size().rename("fee_zero_no_hook_pools")).fillna(0).astype(int)
pp = pools.copy(); pp["day"] = pp.day_utc
d = d.join(pp[pp.censored].groupby("day").size().rename("censored_pools")).join(pp[pp.in_prior_dataset].groupby("day").size().rename("in_prior_dataset")).fillna(0).astype(int)
d = d.join(cp.groupby("init_day").size().rename("pools_with_cluster_buy_first24h")).join(cp[cp.same_block].groupby("init_day").size().rename("pools_cluster_same_block_cobuy"))
for a in CL:
    d = d.join(cp[cp.addresses.str.contains(a)].groupby("init_day").size().rename("pools_" + a[:8]))
# by buy day (calendar day of the cluster buy) as well
cb2 = cb.copy(); cb2["buy_day"] = pd.to_datetime(cb2.timestamp, unit="s", utc=True).dt.strftime("%Y-%m-%d")
d = d.join(cb2.groupby("buy_day").size().rename("cluster_buy_txs_by_buy_day")).fillna(0).astype(int)
d["share_pools_with_cluster_buy"] = (d.pools_with_cluster_buy_first24h / d.new_no_hook_pools.replace(0, np.nan)).round(4)
d.index.name = "day_utc"; d.to_csv(OUT + "/forward_activity_daily.csv")
print(d.to_string())
per_addr = {a: dict(pools=int(cp.addresses.str.contains(a).sum()), buy_swaps=int((cb.buyer == a).sum())) for a in CL}
print("per address", per_addr)
print("same-block cobuy pools", int(cp.same_block.sum()), "of", len(cp), "; by n addresses:", cp.n_addresses.value_counts().to_dict())
# prior-period benchmark (same definition): pools with cluster buy in prior swaps24h
pr = pd.read_parquet(PRI, columns=["pool_id", "block_number", "log_index", "timestamp", "init_ts", "is_buy", "buyer", "group"])
pr = pr[pr.is_buy.fillna(False).astype(bool)]
pr_cl = pr[pr.buyer.isin(CL)]
pr_pools_n = pr_cl.pool_id.nunique(); pr_days = (pr.init_ts.max() - pr.init_ts.min()) / 86400

# ---------------- new co-buyers -----------------
def cobuy_groups(b, label):
    """b: buys with pool_id, block_number, buyer. Returns (edges df, stats). pair weight = #distinct pools with both buying in the same block."""
    g = b.drop_duplicates(["pool_id", "block_number", "buyer"]).groupby(["pool_id", "block_number"]).buyer.agg(list)
    g = g[g.map(len) >= 2]
    big = int((g.map(len) > MAX_GROUP).sum())
    pair_pools = defaultdict(set)
    for (pid, blk), lst in g[g.map(len) <= MAX_GROUP].items():
        for x, y in itertools.combinations(sorted(set(lst)), 2): pair_pools[(x, y)].add(pid)
    e = pd.DataFrame([(x, y, len(s)) for (x, y), s in pair_pools.items()], columns=["a", "b", "n_pools"])
    return e, dict(multi_buyer_blocks=int(len(g)), skipped_blocks_gt_max=big)

fe, fst = cobuy_groups(buys, "fwd")
print("forward co-buy stats", fst, "pairs", len(fe))
edges = fe[fe.n_pools >= MIN_POOLS]
# connected components over edges (union-find)
par = {}
def find(x):
    par.setdefault(x, x)
    while par[x] != x: par[x] = par[par[x]]; x = par[x]
    return x
for a, b in zip(edges.a, edges.b): par[find(a)] = find(b)
comp = defaultdict(set)
for x in list(par): comp[find(x)].add(x)
# per-address: pools bought in forward, pools with co-buy in same block with any edge partner
bp = buys.groupby("buyer").pool_id.nunique()
# prior-period membership: same rule on prior swaps
pe, pst = cobuy_groups(pr, "prior"); pedges = pe[pe.n_pools >= MIN_POOLS]
prior_nodes = set(pedges.a) | set(pedges.b)
prior_buy_pools = pr.groupby("buyer").pool_id.nunique()
prior_cl_partners = set(pe[(pe.a.isin(CL)) | (pe.b.isin(CL))].pipe(lambda x: pd.concat([x.a, x.b])).unique()) - set(CL)
rows = []
for k, members in comp.items():
    members = sorted(members)
    sub = edges[edges.a.isin(members) & edges.b.isin(members)]
    has_cl = [m for m in members if m in CL]
    # pools where >=2 members bought in the same block
    mb = buys[buys.buyer.isin(members)].drop_duplicates(["pool_id", "block_number", "buyer"]).groupby(["pool_id", "block_number"]).buyer.nunique()
    n_group_pools = int(mb[mb >= 2].reset_index().pool_id.nunique())
    rows.append(dict(group_id=0, n_addresses=len(members), n_cluster_members=len(has_cl), n_pairs=len(sub), max_pair_pools=int(sub.n_pools.max()), n_pools_cobuy_same_block=n_group_pools,
                     members=";".join(members), members_in_prior_buyers=";".join(m for m in members if m in prior_buy_pools.index),
                     members_in_prior_cobuy_groups=";".join(m for m in members if m in prior_nodes), is_cluster_group=bool(has_cl),
                     forward_pools_bought=";".join(f"{m[:10]}:{int(bp.get(m, 0))}" for m in members), prior_pools_bought=";".join(f"{m[:10]}:{int(prior_buy_pools.get(m, 0))}" for m in members)))
gr = pd.DataFrame(rows).sort_values(["n_pools_cobuy_same_block", "n_addresses"], ascending=False).reset_index(drop=True)
gr["group_id"] = gr.index + 1
gr.to_csv(OUT + "/forward_new_cobuyers.csv", index=False)
# address-level list
arows = []
for _, r in gr.iterrows():
    for m in r.members.split(";"):
        partners = pd.concat([edges[edges.a == m].b, edges[edges.b == m].a]).tolist()
        arows.append(dict(group_id=r.group_id, address=m, is_cluster=m in CL, forward_pools_bought=int(bp.get(m, 0)), n_partners=len(partners),
                          partners_with_cluster=int(sum(p in CL for p in partners)), in_prior_buyers=m in prior_buy_pools.index, prior_pools_bought=int(prior_buy_pools.get(m, 0)),
                          in_prior_cobuy_groups=m in prior_nodes, prior_partner_of_cluster=m in prior_cl_partners))
pd.DataFrame(arows).to_csv(OUT + "/forward_new_cobuyers_addresses.csv", index=False)
print("groups", len(gr), "cluster-containing", int(gr.is_cluster_group.sum()))
print(gr.head(20)[["group_id", "n_addresses", "n_cluster_members", "n_pairs", "n_pools_cobuy_same_block", "is_cluster_group"]].to_string())
new_addr = [r for r in arows if not r["is_cluster"]]
print("non-cluster addresses in groups", len(new_addr), "not in prior buyers", sum(not r["in_prior_buyers"] for r in new_addr), "not in prior cobuy groups", sum(not r["in_prior_cobuy_groups"] for r in new_addr))
json.dump(dict(per_addr=per_addr, cluster_pools=len(cp), same_block_pools=int(cp.same_block.sum()), fwd_stats=fst, prior_stats=pst, prior_cluster_pools=int(pr_pools_n), prior_days=float(pr_days),
               n_groups=len(gr), n_new_addr=len(new_addr)), open(OUT + "/forward_stats.json", "w"), indent=1)
