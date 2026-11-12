"""Copy-trade study, step 2: enrich first-24h swaps of the 30d Uniswap v4 (Base) dataset. READ-ONLY (HyperSync + public RPC reads).
Stages (resumable, cached on disk):  python3 scripts/ct_enrich.py --stage subset|txscan|userops|build|routers_stats|verify
 subset : first-24h swaps (timestamp - pool init ts < 86400) -> subset.parquet, per-pool block windows
 txscan : re-scan Swap logs (topic1 = pools whose 24h window overlaps the chunk) with joined tx TO and TRANSACTION_INDEX
 userops: for txs to EntryPoint v0.6/v0.7 pull UserOperationEvent (+ all-tx logs via JOIN_ALL) and map swaps to ops
 build  : swaps24h.parquet (all original columns + tx_to, tx_index, buyer, bundled, period, group, half, quote, is_buy ...)
Time comes from block timestamps only."""
import argparse, asyncio, glob, json, os, pickle, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import census_7d as C
import numpy as np, pandas as pd, pyarrow as pa, pyarrow.parquet as pq
from Crypto.Hash import keccak

SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad"
D = SCR + "/step1/"
OUT = SCR + "/copytrade/"
CACHE = OUT + "cache/"
EP07 = "0x0000000071727de22e5e9d8baf0edac6f37da032"
EP06 = "0x5ff137d4b0fdcd49dca30c7cf57e578a026d2789"
EP08 = "0x4337084d9e255ff0702461cf8895ce9e3b5ff108"  # EntryPoint v0.8 (README of eth-infinitism/account-abstraction); not in the task list, handled as an extra
UOE_SIG = b"UserOperationEvent(bytes32,address,address,uint256,bool,uint256,uint256)"
T_UOE = "0x" + keccak.new(digest_bits=256, data=UOE_SIG).hexdigest()
WETH = "0x4200000000000000000000000000000000000006"
USDC = "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"
lock = threading.Lock()
RS = {"requests": 0, "n429": 0, "errors": 0, "logs": 0}

def subset():
    f = OUT + "subset.parquet"
    if os.path.exists(f): return pd.read_parquet(f)
    p = pd.read_parquet(D + "pools.parquet")
    s = pd.concat([pd.read_parquet(x) for x in sorted(glob.glob(D + "swaps/*.parquet"))], ignore_index=True)
    s = s.merge(p[["pool_id", "timestamp"]].rename(columns={"timestamp": "init_ts"}), on="pool_id", how="left", validate="m:1")
    assert s.init_ts.notna().all()
    s["age_s"] = s.timestamp - s.init_ts
    n_all = len(s)
    s = s[s.age_s < 86400].sort_values(["block_number", "log_index"]).reset_index(drop=True)
    assert (s.age_s >= 0).all()
    print("all swaps", n_all, "first-24h", len(s), flush=True)
    s.to_parquet(OUT + "subset.parquet.tmp", index=False); os.replace(OUT + "subset.parquet.tmp", f)
    return s

async def get_retry(cl, q):
    from hypersync import HypersyncClient
    for attempt in range(100):
        w = C._pause_until[0] - time.time()
        if w > 0: await asyncio.sleep(w)
        try:
            with lock: RS["requests"] += 1
            return await cl.get(q)
        except Exception as e:
            msg = str(e)
            with lock:
                RS["errors"] += 1
                if "429" in msg or "rate" in msg.lower(): RS["n429"] += 1
            if attempt == 99: raise
            C._pause_until[0] = max(C._pause_until[0], time.time() + (min(5 + 2 * attempt, 30) if ("429" in msg or "rate" in msg.lower()) else min(2 ** attempt, 30)))

def scan_chunk(frm, to, ids):
    from hypersync import HypersyncClient, ClientConfig, Query, LogSelection, FieldSelection, LogField, TransactionField
    async def run():
        cl = HypersyncClient(ClientConfig(url=C.HS, api_token=C.TOKEN))
        fs = FieldSelection(log=[LogField.BLOCK_NUMBER, LogField.LOG_INDEX, LogField.TRANSACTION_HASH],
                            transaction=[TransactionField.HASH, TransactionField.TO, TransactionField.TRANSACTION_INDEX])
        rows = []; cur = frm
        while cur < to:
            q = Query(from_block=cur, to_block=to, logs=[LogSelection(address=[C.PM], topics=[[C.T_SWAP], ids])], field_selection=fs,
                      max_num_logs=5_000_000, max_num_transactions=5_000_000)
            r = await get_retry(cl, q)
            tx = {t.hash: (t.to.lower() if t.to else None, t.transaction_index) for t in (r.data.transactions or [])}
            with lock: RS["logs"] += len(r.data.logs)
            if os.environ.get("CT_VERBOSE"): print("  req", cur, "->", r.next_block, len(r.data.logs), time.strftime("%H:%M:%S"), flush=True)
            for l in r.data.logs:
                t = tx.get(l.transaction_hash)
                rows.append((l.block_number, l.log_index, l.transaction_hash, t[0] if t else None, t[1] if t else None, t is not None))
            if r.next_block <= cur: raise RuntimeError("no progress at %d" % cur)
            cur = r.next_block
        return rows
    return asyncio.run(run())

def stage_txscan(s, chunk, workers):
    os.makedirs(CACHE, exist_ok=True)
    g = s.groupby("pool_id").block_number.agg(["min", "max"])
    lo, hi = g["min"].values, g["max"].values; pid = g.index.values
    b0, b1 = int(s.block_number.min()), int(s.block_number.max()) + 1
    ranges = C.split_ranges(b0, b1, chunk)
    def work(r):
        f = CACHE + "tx_%d_%d.parquet" % r
        if os.path.exists(f): return
        m = (lo < r[1]) & (hi >= r[0])
        ids = sorted(pid[m].tolist())
        if not ids: rows = []
        else: rows = scan_chunk(r[0], r[1], ids)
        df = pd.DataFrame(rows, columns=["block_number", "log_index", "tx_hash", "tx_to", "tx_index", "has_tx"])
        df.to_parquet(f + ".tmp", index=False); os.replace(f + ".tmp", f)
        print("done", r, "ids", len(ids), "logs", len(df), "req", RS["requests"], "n429", RS["n429"], time.strftime("%H:%M:%S"), flush=True)
    with ThreadPoolExecutor(workers) as ex: list(ex.map(work, ranges))

def load_tx():
    fs = sorted(glob.glob(CACHE + "tx_*.parquet"))
    return pd.concat([pd.read_parquet(f) for f in fs], ignore_index=True).drop_duplicates(["block_number", "log_index"])

def rpc_batch(calls):
    import urllib.request
    for attempt in range(10):
        try:
            rq = urllib.request.Request(C.RPC, json.dumps(calls).encode(), {"Content-Type": "application/json", "User-Agent": "python-rpc-client"})
            o = json.load(urllib.request.urlopen(rq, timeout=90))
            if isinstance(o, list): return o
        except Exception as e:
            pass
        time.sleep(1 + 2 * attempt)
    return None

def stage_userops(s, workers, batch=40, eps=(EP06, EP07), tag="uo", fname="userops.parquet"):
    """UserOperationEvent logs of every first-24h swap tx whose tx.to is an EntryPoint, via eth_getTransactionReceipt (RPC) -
    HyperSync cannot filter logs by tx hash and scanning all EntryPoint events would be tens of millions of logs.
    Log indices in receipts are block-level, identical to HyperSync log_index."""
    f = OUT + fname
    if os.path.exists(f): return pd.read_parquet(f)
    tx = load_tx()[["block_number", "log_index", "tx_to"]]
    b = s.merge(tx, on=["block_number", "log_index"])
    hs = sorted(b[b.tx_to.isin(list(eps))].tx_hash.unique())
    print("bundled txs", len(hs), flush=True)
    os.makedirs(CACHE, exist_ok=True)
    batches = [hs[i:i + batch] for i in range(0, len(hs), batch)]
    fails = []
    def one(i):
        cf = CACHE + tag + "_%05d.pkl" % i
        if os.path.exists(cf): return pickle.load(open(cf, "rb"))
        o = rpc_batch([{"jsonrpc": "2.0", "id": j, "method": "eth_getTransactionReceipt", "params": [h]} for j, h in enumerate(batches[i])])
        rows = []
        if o is None: fails.append(i); return None
        got = {e["id"]: e for e in o}
        for j, h in enumerate(batches[i]):
            r = (got.get(j) or {}).get("result")
            if not r: rows.append((h, None, None, None, None, None, None, "no_receipt")); continue
            n = 0
            for l in r["logs"]:
                if l["address"].lower() in (EP06, EP07, EP08) and l["topics"][0].lower() == T_UOE:
                    n += 1
                    rows.append((h, int(l["logIndex"], 16), l["topics"][1], "0x" + l["topics"][2][-40:].lower(), "0x" + l["topics"][3][-40:].lower(),
                                 int(l["data"][2 + 64:2 + 128], 16) == 1, l["address"].lower(), ""))
            if n == 0: rows.append((h, None, None, None, None, None, None, "no_uoe"))
        pickle.dump(rows, open(cf + ".tmp", "wb")); os.replace(cf + ".tmp", cf)
        if i % 50 == 0: print("uo batch", i, "/", len(batches), time.strftime("%H:%M:%S"), flush=True)
        return rows
    with ThreadPoolExecutor(workers) as ex: res = list(ex.map(one, range(len(batches))))
    if fails: raise RuntimeError("failed batches %s" % fails[:10])
    rows = [r for x in res for r in x]
    df = pd.DataFrame(rows, columns=["tx_hash", "uoe_log_index", "user_op_hash", "uo_sender", "uo_paymaster", "uo_success", "entry_point", "note"])
    df.to_parquet(f, index=False)
    return df

BLOCK_02S_FIRST = 53_556_128   # first 0.2 s block, verified from block timestamps via RPC (53556127 -> +2 s, 53556128 same ts as 53556127, then ~5 blocks per second)

def stage_build(s):
    p = pd.read_parquet(D + "pools.parquet")[["pool_id", "group", "half", "quote", "currency0", "currency1"]]
    tx = load_tx()[["block_number", "log_index", "tx_hash", "tx_to", "tx_index"]]
    m = s.merge(tx, on=["block_number", "log_index"], how="left", suffixes=("", "_hs"), validate="1:1")
    assert (m.tx_hash == m.tx_hash_hs).all(); m = m.drop(columns="tx_hash_hs")
    m["tx_index"] = m.tx_index.astype("Int64")
    m = m.merge(p, on="pool_id", how="left", validate="m:1")
    m["period"] = np.where(m.block_number >= BLOCK_02S_FIRST, "0.2s", "2s")
    # is_buy: swapper paid the quote asset (amount of the quote side < 0).  Both sides quote assets -> null.
    isq = lambda c: c in (C.ZERO, WETH, USDC)
    q0, q1 = m.currency0.map(isq), m.currency1.map(isq)
    a0, a1 = m.amount0_f.values, m.amount1_f.values
    ib = pd.array([pd.NA] * len(m), dtype="boolean")
    only0, only1 = (q0 & ~q1).values, (~q0 & q1).values
    ib[only0] = a0[only0] < 0; ib[only1] = a1[only1] < 0
    m["is_buy"] = ib
    # ERC-4337 resolution
    uo = pd.concat([pd.read_parquet(OUT + f) for f in ("userops.parquet", "userops_v08.parquet")], ignore_index=True)
    m["bundled"] = m.tx_to.isin([EP06, EP07, EP08])
    m["buyer"] = m.tx_from; m["buyer_method"] = np.where(m.bundled, "", "tx_from")
    uo = uo[uo.note == ""].sort_values(["tx_hash", "uoe_log_index"])
    nops = uo.groupby("tx_hash").size()
    m["n_userops"] = m.tx_hash.map(nops).fillna(0).astype(int)
    b = m[m.bundled].copy()
    res_buyer, res_meth = {}, {}
    ops = {h: g for h, g in uo.groupby("tx_hash")}
    for h, g in b.groupby("tx_hash"):
        o = ops.get(h)
        if o is None:
            for i in g.index: res_buyer[i] = None; res_meth[i] = "ambiguous_no_uoe"
            continue
        li = o.uoe_log_index.values; sd = o.uo_sender.values
        for i, l in zip(g.index, g.log_index.values):
            k = np.searchsorted(li, l)   # first UOE with log_index > swap log_index (a log index never equals a swap's)
            if k < len(li):
                res_buyer[i] = sd[k]; res_meth[i] = "single_userop" if len(li) == 1 else "multi_op_by_log_order"
            else:
                res_buyer[i] = sd[-1]; res_meth[i] = "ambiguous_swap_after_last_uoe"
    ix = list(res_buyer.keys())
    m.loc[ix, "buyer"] = pd.Series(res_buyer); m.loc[ix, "buyer_method"] = pd.Series(res_meth)
    m.loc[m.buyer.isna(), "buyer"] = m.tx_from   # fallback, flagged by buyer_method
    m["buyer_ambiguous"] = m.buyer_method.str.startswith("ambiguous")
    m = m.drop(columns=["init_ts", "age_s"]) if False else m
    m.to_parquet(OUT + "swaps24h.parquet.tmp", index=False); os.replace(OUT + "swaps24h.parquet.tmp", OUT + "swaps24h.parquet")
    return m

GH_UNI = "https://raw.githubusercontent.com/Uniswap/universal-router/main/deploy-addresses/base.json"
SRCF = lambda a: "https://sourcify.dev/server/v2/contract/8453/%s?fields=compilation" % a
EP_DOC = "https://raw.githubusercontent.com/eth-infinitism/account-abstraction/develop/README.md"
LABELS = {  # address -> (label, category, source link, basis).  Only entries with documented evidence; everything else is unknown_router / pattern-based MEV-bot.
 "0x6ff5693b99212da76ad316178a184ab56d299b43": ("Uniswap UniversalRouter V2", "uniswap_router", GH_UNI, "Listed as UniversalRouterV2 on Base in Uniswap/universal-router deploy-addresses/base.json; Sourcify (Base) verified source UniversalRouter.sol; sampled tx selector 0x3593564c = execute(bytes,bytes[],uint256)"),
 "0xd6145b2d3f379919e8cdeda7b97e37c4b2ca9c40": ("Uniswap UniversalRouter V2.1.2", "uniswap_router", GH_UNI, "Listed as UniversalRouterV2_1_2 on Base in Uniswap/universal-router deploy-addresses/base.json; Sourcify verified UniversalRouter"),
 "0x67d03631fe51b741c0c00c4e16eb662ac84381df": ("OKX DEX Router (DexRouter)", "aggregator", "https://web3.okx.com/onchainos/dev-docs/trade/dex-smart-contract", "OKX official docs table 'DEX router address' lists Base = this address (via page fetch); Sourcify verified source contract DexRouter"),
 "0x6131b5fae19ea4f9d964eac0408e4408b66337b5": ("KyberSwap MetaAggregationRouterV2", "aggregator", "https://docs.kyberswap.com/developer-guide/aggregator-api/contracts", "Address listed in official KyberSwap aggregator contracts page (same address on many chains); Sourcify (Base) verified MetaAggregationRouterV2"),
 "0x0000000000001ff3684f28c67538d4d072c22734": ("0x AllowanceHolder", "aggregator", "https://raw.githubusercontent.com/0xProject/0x-settler/master/README.md", "0x-settler README lists AllowanceHolder at this address for Cancun chains; Sourcify (Base) verified AllowanceHolder.sol"),
 "0xe85a59c628f7d27878aceb4bf3b35733630083a9": ("Clanker v4 factory", "launchpad", "https://raw.githubusercontent.com/clanker-devco/v4-contracts/main/README.md", "clanker-devco/v4-contracts README lists Clanker at this address (Base); Sourcify verified src/Clanker.sol; nonce >1.1M (token deployer). Swaps are the factory's initial dev buy"),
 "0x5ff137d4b0fdcd49dca30c7cf57e578a026d2789": ("ERC-4337 EntryPoint v0.6", "erc4337_entrypoint", EP_DOC, "Address from task / eth-infinitism v0.6; Sourcify exact_match EntryPoint.sol. Buyer resolved from UserOperationEvent.sender"),
 "0x0000000071727de22e5e9d8baf0edac6f37da032": ("ERC-4337 EntryPoint v0.7", "erc4337_entrypoint", EP_DOC, "Address from task / eth-infinitism v0.7; Sourcify exact_match EntryPoint.sol"),
 "0x4337084d9e255ff0702461cf8895ce9e3b5ff108": ("ERC-4337 EntryPoint v0.8", "erc4337_entrypoint", EP_DOC, "eth-infinitism README: 'EntryPoint v0.8 is always deployed at 0x4337084d...'; Sourcify exact_match EntryPoint. NOT in the task's list; treated as bundled as well (flag in report)"),
 "0xca11bde05977b3631167028862be2a173976ca11": ("Multicall3", "multicall_generic", "https://raw.githubusercontent.com/mds1/multicall/main/README.md", "Canonical Multicall3 address (mds1/multicall README); Sourcify exact_match Multicall3.sol. Generic batcher, not a trading router: the real router is unknown"),
 "0x5567954cd026cebfe486062cb75848e0f1c12e58": ("Relay ApprovalProxy v3.2", "aggregator", "https://docs.relay.link/references/api/api_resources/contract-addresses", "Relay docs list this address as 'v3.2 ApprovalProxy' (table not chain-specific); Sourcify (Base) verified src/RelayApprovalProxy.sol"),
 "0xccc88a9d1b4ed6b0eaba998850414b24f1c315be": ("Relay ApprovalProxy v3", "aggregator", "https://docs.relay.link/references/api/api_resources/contract-addresses", "Relay docs list this address as 'v3 ApprovalProxy' (table not chain-specific); Sourcify (Base) verified src/v3/RelayApprovalProxyV3.sol"),
}

def stage_routers(m):
    u = m.drop_duplicates("tx_hash")
    a = u.groupby(u.tx_to.fillna("NULL")).agg(n_txs=("tx_hash", "size"), n_senders=("tx_from", "nunique")).sort_values("n_txs", ascending=False)
    a["share"] = a.n_txs / len(u)
    onc = json.load(open(OUT + "bs/onchain_sourcify.json"))
    rows = []
    for ad, r in a.head(41).iterrows():
        o = onc.get(ad, {})
        sy = o.get("sourcify"); sy = (sy.get("name") if isinstance(sy, dict) else sy)
        facts = "code_bytes=%s; nonce=%s; sample_selector=%s; sourcify=%s" % (o.get("code_bytes"), o.get("nonce"), o.get("sample_sig"), sy)
        if ad == "NULL":
            lab, cat, src, basis = ("contract creation (tx.to null)", "contract_creation", "https://base-rpc.publicnode.com (eth_getTransactionByHash: to=null)", "Swaps emitted inside a contract-creation tx, i.e. logic runs from a constructor; the deployed contract is per-tx and was not identified")
        elif ad in LABELS: lab, cat, src, basis = LABELS[ad]; basis += "; " + facts
        elif r.n_senders <= 100 and r.n_txs / r.n_senders >= 100:
            lab, cat, src = ("unidentified", "MEV-bot", "pattern only")
            basis = "No public label found. Usage pattern only (n_senders<=100 and >=100 txs/sender; unverified or proxy/7702-style code): %s" % facts
        else:
            lab, cat, src, basis = ("unidentified", "unknown_router", "Sourcify https://sourcify.dev/server/v2/contract/8453/%s" % ad, "Not identified from Sourcify, GitHub deployment lists, docs or web search (Blockscout API blocked by Cloudflare challenge from this host); %s" % facts)
        rows.append(dict(address=ad, n_txs=int(r.n_txs), n_senders=int(r.n_senders), share=round(r.share, 6), label=lab, category=cat, source=src, basis=basis))
    os.makedirs("/home/user/newlistings/data/copytrade", exist_ok=True)
    df = pd.DataFrame(rows); df.to_csv("/home/user/newlistings/data/copytrade/routers.csv", index=False)
    return df

def stage_verify(seed=7):
    m = pd.read_parquet(OUT + "swaps24h.parquet", columns=["tx_hash", "tx_to", "tx_index", "block_number"]).drop_duplicates("tx_hash")
    pick = pd.concat([m.sample(3, random_state=seed), m[m.tx_to.isna()].sample(1, random_state=seed)])  # 3 random + 1 contract-creation tx
    o = rpc_batch([{"jsonrpc": "2.0", "id": i, "method": "eth_getTransactionByHash", "params": [h]} for i, h in enumerate(pick.tx_hash)])
    for e, (_, r) in zip(sorted(o, key=lambda x: x["id"]), pick.iterrows()):
        res = e["result"]; to = res["to"].lower() if res["to"] else None
        print(r.tx_hash, "ours to/idx", r.tx_to, r.tx_index, "| rpc", to, int(res["transactionIndex"], 16), "| OK" if (to == r.tx_to and int(res["transactionIndex"], 16) == r.tx_index) else "| MISMATCH")

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="subset"); ap.add_argument("--workers", type=int, default=2); ap.add_argument("--chunk", type=int, default=100_000)
    a = ap.parse_args()
    os.makedirs(OUT, exist_ok=True); t0 = time.time()
    s = subset()
    if a.stage == "userops":
        stage_userops(s, a.workers)
        stage_userops(s, a.workers, eps=(EP08,), tag="uo8", fname="userops_v08.parquet")
        print("userops done wall", round(time.time() - t0, 1), flush=True)
    if a.stage == "build":
        m = stage_build(s); print(len(m), m.columns.tolist())
    if a.stage == "routers":
        m = pd.read_parquet(OUT + "swaps24h.parquet", columns=["tx_hash", "tx_from", "tx_to"]); df = stage_routers(m)
        print(df.drop(columns=["basis", "source"]).head(45).to_string())
    if a.stage == "verify": stage_verify()
    if a.stage == "txscan":
        stage_txscan(s, a.chunk, a.workers)
        print("txscan stats", RS, "wall", round(time.time() - t0, 1), flush=True)
        json.dump({"stats": RS, "wall": round(time.time() - t0, 1)}, open(OUT + "txscan_meta_%d.json" % int(t0), "w"))

if __name__ == "__main__":
    main()
