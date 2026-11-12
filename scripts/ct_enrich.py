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

def stage_userops(s, workers, batch=40):
    """UserOperationEvent logs of every first-24h swap tx whose tx.to is an EntryPoint, via eth_getTransactionReceipt (RPC) -
    HyperSync cannot filter logs by tx hash and scanning all EntryPoint events would be tens of millions of logs.
    Log indices in receipts are block-level, identical to HyperSync log_index."""
    f = OUT + "userops.parquet"
    if os.path.exists(f): return pd.read_parquet(f)
    tx = load_tx()[["block_number", "log_index", "tx_to"]]
    b = s.merge(tx, on=["block_number", "log_index"])
    hs = sorted(b[b.tx_to.isin([EP06, EP07])].tx_hash.unique())
    print("bundled txs", len(hs), flush=True)
    os.makedirs(CACHE, exist_ok=True)
    batches = [hs[i:i + batch] for i in range(0, len(hs), batch)]
    fails = []
    def one(i):
        cf = CACHE + "uo_%05d.pkl" % i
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
                if l["address"].lower() in (EP06, EP07) and l["topics"][0].lower() == T_UOE:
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

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="subset"); ap.add_argument("--workers", type=int, default=2); ap.add_argument("--chunk", type=int, default=100_000)
    a = ap.parse_args()
    os.makedirs(OUT, exist_ok=True); t0 = time.time()
    s = subset()
    if a.stage == "userops":
        stage_userops(s, a.workers)
        print("userops done wall", round(time.time() - t0, 1), flush=True)
    if a.stage == "txscan":
        stage_txscan(s, a.chunk, a.workers)
        print("txscan stats", RS, "wall", round(time.time() - t0, 1), flush=True)
        json.dump({"stats": RS, "wall": round(time.time() - t0, 1)}, open(OUT + "txscan_meta_%d.json" % int(t0), "w"))

if __name__ == "__main__":
    main()
