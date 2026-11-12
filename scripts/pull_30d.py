"""Step 1 of the 'LP on new pools' backtest: 30-day pull of Uniswap v4 (Base) events for selected pool groups. READ-ONLY.
Stages (resumable; each stage is cached on disk):  python3 scripts/pull_30d.py --stage init|decimals|scan|summary|all
Time always comes from block timestamps (Base block time changed 2s -> 0.2s on 2026-11-05); block numbers are never converted to time.
Reuses helpers from census_7d.py (HyperSync JSON + Arrow client, rate-limit backoff)."""
import argparse, asyncio, glob, json, os, pickle, sys, threading, time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import census_7d as C
import pandas as pd, pyarrow as pa, pyarrow.parquet as pq, requests
from Crypto.Hash import keccak

SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad"
OUT = SCR + "/step1"
CACHE = OUT + "/cache"
REPO_OUT = "/home/user/newlistings/data/step1"
T_PF = "0x" + keccak.new(digest_bits=256, data=b"ProtocolFeeUpdated(bytes32,uint24)").hexdigest()  # verified vs v4-core IProtocolFees.sol: event ProtocolFeeUpdated(PoolId indexed id, uint24 protocolFee)
WIN_START = int(datetime(2026, 10, 12, tzinfo=timezone.utc).timestamp())
SPLIT = int(datetime(2026, 10, 27, tzinfo=timezone.utc).timestamp())
WIN_END = int(datetime(2026, 11, 11, tzinfo=timezone.utc).timestamp())
GROUP_HOOK = {"0xb429d62f8f3bffb98cdb9569533ea23bf0ba28cc": "clanker_v41", "0xbdf938149ac6a781f94faa0ed45e6a0e984c6544": "doppler_bdf9",
              "0x0469a4bd3724dc86c9542f4694c976da13c450c0": "zora_0469", C.ZERO: "no_hook"}
FEE0_EXCLUDED = {"no_hook", "doppler_bdf9"}
lock = threading.Lock()
RS = {"requests": 0, "n429": 0, "errors": 0, "logs": 0}   # this-invocation request stats for scans

def ts_iso(t): return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def pkl(name, fn):
    os.makedirs(CACHE, exist_ok=True)
    f = CACHE + "/" + name + ".pkl"
    if os.path.exists(f): return pickle.load(open(f, "rb"))
    v = fn(); pickle.dump(v, open(f + ".tmp", "wb")); os.replace(f + ".tmp", f); return v

def bsearch(ts, lo, hi):
    """first block with timestamp >= ts, bracket [lo,hi]; verified, falls back to wide bracket."""
    if not (C.block_ts(lo) < ts <= C.block_ts(hi)):
        lo, hi = 1, hi + 5_000_000
    while lo < hi:
        mid = (lo + hi) // 2
        if C.block_ts(mid) >= ts: hi = mid
        else: lo = mid + 1
    return lo

def stage_window():
    def snap():
        h = requests.get(C.HS + "/height", headers={"Authorization": "Bearer " + C.TOKEN}, timeout=30).json()["height"]
        return {"head": h, "head_ts": C.block_ts(h), "run_started_utc": ts_iso(int(time.time()))}
    s = pkl("headsnap", snap)
    # estimates only to bracket the search (verified inside bsearch); the answer itself is purely timestamp based
    b0 = pkl("b_start", lambda: bsearch(WIN_START, 52_300_000, 52_700_000))
    b1 = pkl("b_end", lambda: bsearch(WIN_END, 55_700_000, 55_950_000))
    w = {"start_utc": ts_iso(WIN_START), "end_utc_exclusive": ts_iso(WIN_END), "first_block": b0, "first_block_ts": C.block_ts(b0), "prev_block_ts": C.block_ts(b0 - 1),
         "end_block_exclusive": b1, "last_block_in_window": b1 - 1, "last_block_ts": C.block_ts(b1 - 1), "first_block_after_ts": C.block_ts(b1),
         "head_block": s["head"], "head_ts": s["head_ts"], "head_utc": ts_iso(s["head_ts"]), "run_started_utc": s["run_started_utc"]}
    assert w["prev_block_ts"] < WIN_START <= w["first_block_ts"] and w["last_block_ts"] < WIN_END <= w["first_block_after_ts"], w
    return w

def classify(c0, c1): return C.classify(c0, c1)

def stage_init(w, workers):
    b0, b1, head = w["first_block"], w["end_block_exclusive"], w["head_block"]
    # Initialize only over the creation window [b0, b1)
    def chunk(r):
        f = CACHE + "/init_%d_%d.pkl" % r
        if os.path.exists(f): return pickle.load(open(f, "rb"))
        rows = []
        for logs, txs, blks in C.hs_client_pages(r[0], r[1], [[C.T_INIT]], "Initialize",
                                                 ["BLOCK_NUMBER", "LOG_INDEX", "TRANSACTION_HASH", "DATA", "TOPIC1", "TOPIC2", "TOPIC3"], tx_fields=("HASH", "FROM", "TO")):
            for l in logs:
                wd = C.words(l.data); t = txs.get(l.transaction_hash)
                rows.append(dict(pool_id=l.topics[1].lower(), block=l.block_number, log_index=l.log_index, timestamp=C.T(blks[l.block_number].timestamp),
                                 tx_hash=l.transaction_hash, tx_from=t.from_.lower() if t and t.from_ else None, tx_to=t.to.lower() if t and t.to else None,
                                 currency0=C.addr(l.topics[2]), currency1=C.addr(l.topics[3]), fee=int(wd[0], 16), tick_spacing=C.sw(wd[1]),
                                 hooks=C.addr(wd[2]), sqrtPriceX96=str(int(wd[3], 16)), tick=C.sw(wd[4])))
        pickle.dump(rows, open(f + ".tmp", "wb")); os.replace(f + ".tmp", f)
        return rows
    rows = []
    with ThreadPoolExecutor(workers) as ex:
        for r in ex.map(chunk, C.split_ranges(b0, b1, 400_000)): rows.extend(r)
    df = pd.DataFrame(rows)
    ndup = int(df.duplicated(["block", "log_index"]).sum()); dup_pid = int(df.pool_id.duplicated().sum())
    df = df.sort_values(["block", "log_index"]).reset_index(drop=True)
    df["quote"] = [classify(a, b) for a, b in zip(df.currency0, df.currency1)]
    grp, why = [], []
    for h, f, q in zip(df.hooks, df.fee, df.quote):
        g = GROUP_HOOK.get(h)
        if g is None: grp.append("excluded"); why.append("hook_not_selected")
        elif q == "OTHER": grp.append("excluded"); why.append("quote_other")
        elif g in FEE0_EXCLUDED and f == 0: grp.append("excluded"); why.append("fee_zero")
        else: grp.append(g); why.append("")
    df["group"], df["excl_reason"] = grp, why
    assert df.timestamp.between(WIN_START, WIN_END - 1).all()
    os.makedirs(OUT, exist_ok=True)
    df.to_parquet(OUT + "/init_all.parquet", index=False)
    return df, ndup, dup_pid

def rpc_batch(calls):
    import urllib.request
    for attempt in range(8):
        try:
            rq = urllib.request.Request(C.RPC, json.dumps(calls).encode(), {"Content-Type": "application/json", "User-Agent": "python-rpc-client"})
            return json.load(urllib.request.urlopen(rq, timeout=60))
        except Exception as e:
            time.sleep(1 + 2 * attempt)
    return None

def stage_decimals(pools):
    toks = sorted({c for c in list(pools.currency0) + list(pools.currency1) if c != C.ZERO})
    res = {}
    def one(batch):
        calls = [{"jsonrpc": "2.0", "id": i, "method": "eth_call", "params": [{"to": a, "data": "0x313ce567"}, "latest"]} for i, a in enumerate(batch)]
        out = rpc_batch(calls)
        r = {}
        for i, a in enumerate(batch):
            if out is None: r[a] = (None, "batch_failed"); continue
            e = next((x for x in out if isinstance(x, dict) and x.get("id") == i), None)
            if e is None: r[a] = (None, "missing_response")
            elif "error" in e: r[a] = (None, "rpc_error:" + str(e["error"])[:80])
            else:
                v = e.get("result", "0x")
                if v and len(v) >= 66 and int(v, 16) < 256: r[a] = (int(v, 16), None)
                else: r[a] = (None, "bad_result:" + str(v)[:40])
        return r
    batches = [toks[i:i + 50] for i in range(0, len(toks), 50)]
    with ThreadPoolExecutor(4) as ex:
        for r in ex.map(one, batches): res.update(r)
    # retry failures once, single batches
    fail = [a for a, (d, e) in res.items() if d is None]
    for i in range(0, len(fail), 20): res.update(one(fail[i:i + 20]))
    df = pd.DataFrame([{"address": a, "decimals": d, "error": e} for a, (d, e) in res.items()])
    df["decimals"] = df.decimals.astype("Int64")
    # native ETH is not a token; 18 is a protocol fact not a guess, recorded explicitly
    df = pd.concat([df, pd.DataFrame([{"address": C.ZERO, "decimals": 18, "error": "native_eth_by_definition"}])], ignore_index=True)
    df.to_parquet(OUT + "/tokens.parquet", index=False)
    return df

SW_SCHEMA = pa.schema([("pool_id", pa.string()), ("block_number", pa.int64()), ("log_index", pa.int64()), ("tx_hash", pa.string()), ("timestamp", pa.int64()),
                       ("sender", pa.string()), ("amount0", pa.string()), ("amount1", pa.string()), ("amount0_f", pa.float64()), ("amount1_f", pa.float64()),
                       ("sqrtPriceX96", pa.string()), ("liquidity", pa.string()), ("tick", pa.int32()), ("fee", pa.int64()), ("tx_from", pa.string()),
                       ("base_fee_per_gas", pa.int64())])
ML_SCHEMA = pa.schema([("pool_id", pa.string()), ("block_number", pa.int64()), ("log_index", pa.int64()), ("tx_hash", pa.string()), ("timestamp", pa.int64()),
                       ("sender", pa.string()), ("tickLower", pa.int32()), ("tickUpper", pa.int32()), ("liquidityDelta", pa.string()), ("liquidityDelta_f", pa.float64()),
                       ("salt", pa.string()), ("tx_from", pa.string()), ("tx_to", pa.string())])
PF_SCHEMA = pa.schema([("pool_id", pa.string()), ("block_number", pa.int64()), ("log_index", pa.int64()), ("tx_hash", pa.string()), ("timestamp", pa.int64()), ("protocolFee", pa.int64())])

def pull_range(frm, to, ids, tag):
    from hypersync import HypersyncClient, ClientConfig, Query, LogSelection, FieldSelection, LogField, BlockField, TransactionField
    async def run():
        cl = HypersyncClient(ClientConfig(url=C.HS, api_token=C.TOKEN))
        fs = FieldSelection(log=[LogField.BLOCK_NUMBER, LogField.LOG_INDEX, LogField.TRANSACTION_HASH, LogField.DATA, LogField.TOPIC0, LogField.TOPIC1, LogField.TOPIC2],
                            block=[BlockField.NUMBER, BlockField.TIMESTAMP, BlockField.BASE_FEE_PER_GAS],
                            transaction=[TransactionField.HASH, TransactionField.FROM, TransactionField.TO])
        sw_, ml_, pf_ = [], [], []
        cur = frm
        while cur < to:
            q = Query(from_block=cur, to_block=to, logs=[LogSelection(address=[C.PM], topics=[[C.T_SWAP, C.T_MOD, T_PF], ids])], field_selection=fs)
            for attempt in range(100):
                w = C._pause_until[0] - time.time()
                if w > 0: await asyncio.sleep(w)
                try:
                    with lock: RS["requests"] += 1
                    r = await cl.get(q); break
                except Exception as e:
                    msg = str(e)
                    with lock:
                        RS["errors"] += 1
                        if "429" in msg or "rate" in msg.lower(): RS["n429"] += 1
                    if attempt == 99: raise
                    C._pause_until[0] = max(C._pause_until[0], time.time() + (min(5 + 2 * attempt, 30) if ("429" in msg or "rate" in msg.lower()) else min(2 ** attempt, 30)))
            txs = {t.hash: t for t in (r.data.transactions or [])}
            blks = {b.number: b for b in (r.data.blocks or [])}
            with lock: RS["logs"] += len(r.data.logs)
            if os.environ.get("P30_VERBOSE"): print("  req", cur, "->", r.next_block, "logs", len(r.data.logs), "t", time.strftime("%H:%M:%S"), flush=True)
            for l in r.data.logs:
                b = blks[l.block_number]; t = txs.get(l.transaction_hash); ts = C.T(b.timestamp)
                txf = t.from_.lower() if t and t.from_ else None
                d = l.data[2:]; wd = [d[i:i + 64] for i in range(0, len(d), 64)]
                t0 = l.topics[0].lower(); pid = l.topics[1].lower()
                if t0 == C.T_SWAP:
                    assert len(wd) == 6
                    a0, a1 = C.sw(wd[0]), C.sw(wd[1])
                    sw_.append((pid, l.block_number, l.log_index, l.transaction_hash, ts, "0x" + l.topics[2][-40:].lower(), str(a0), str(a1), float(a0), float(a1),
                                str(int(wd[2], 16)), str(int(wd[3], 16)), C.sw(wd[4]), int(wd[5], 16), txf, C.T(b.base_fee_per_gas)))
                elif t0 == C.T_MOD:
                    assert len(wd) == 4
                    dl = C.sw(wd[2])
                    ml_.append((pid, l.block_number, l.log_index, l.transaction_hash, ts, "0x" + l.topics[2][-40:].lower(), C.sw(wd[0]), C.sw(wd[1]), str(dl), float(dl),
                                "0x" + wd[3], txf, t.to.lower() if t and t.to else None))
                elif t0 == T_PF:
                    pf_.append((pid, l.block_number, l.log_index, l.transaction_hash, ts, int(wd[0], 16)))
                else: raise RuntimeError("unexpected topic0 " + t0)
            if r.next_block <= cur: raise RuntimeError("no progress at %d" % cur)
            cur = r.next_block
        return sw_, ml_, pf_
    return asyncio.run(run())

def write_tbl(rows, schema, path):
    cols = list(zip(*rows)) if rows else [[]] * len(schema.names)
    t = pa.table({n: pa.array(list(v), type=schema.field(n).type) for n, v in zip(schema.names, cols)}, schema=schema)
    pq.write_table(t, path + ".tmp", compression="zstd"); os.replace(path + ".tmp", path)

def stage_scan(w, pools, workers, chunk):
    for d in ("swaps", "modliq", "pf"): os.makedirs(OUT + "/" + d, exist_ok=True)
    head = w["head_block"]
    pb = dict(zip(pools.pool_id, pools.block))
    def work(r):
        tag = "%d_%d" % r
        fs = OUT + "/swaps/swaps_%s.parquet" % tag
        if os.path.exists(fs): return 0
        ids = sorted(p for p, b in pb.items() if b < r[1])  # pools created before the chunk end only (smaller id list)
        sw_, ml_, pf_ = pull_range(r[0], r[1], ids, tag)
        write_tbl(ml_, ML_SCHEMA, OUT + "/modliq/modliq_%s.parquet" % tag)
        write_tbl(pf_, PF_SCHEMA, OUT + "/pf/pf_%s.parquet" % tag)
        write_tbl(sw_, SW_SCHEMA, fs)  # swaps written last = completion marker
        print("done", r, "ids", len(ids), "swaps", len(sw_), "modliq", len(ml_), "pf", len(pf_), "req_total", RS["requests"], "n429", RS["n429"], time.strftime("%H:%M:%S"), flush=True)
        return len(sw_)
    ranges = C.split_ranges(w["first_block"], head + 1, chunk)
    with ThreadPoolExecutor(workers) as ex: list(ex.map(work, ranges))

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="all"); ap.add_argument("--workers", type=int, default=3); ap.add_argument("--chunk", type=int, default=250_000)
    ap.add_argument("--probe", action="store_true")
    a = ap.parse_args()
    os.makedirs(CACHE, exist_ok=True)
    t0 = time.time()
    w = stage_window(); print("window", json.dumps(w), flush=True)
    json.dump(w, open(OUT + "/window.json", "w"), indent=1)
    df, ndup, dup_pid = stage_init(w, a.workers)
    print("Initialize total", len(df), "dup(block,log_index)", ndup, "dup pool_id", dup_pid, "wall", round(time.time() - t0, 1), flush=True)
    print(df.group.value_counts().to_dict()); print(df.excl_reason.value_counts().to_dict())
    sel = df[df.group != "excluded"].copy()
    sel["half"] = ["train" if t < SPLIT else "test" for t in sel.timestamp]
    sel["observed_age_hours"] = (w["head_ts"] - sel.timestamp) / 3600
    sel.to_parquet(OUT + "/pools_tmp.parquet", index=False)
    print(sel.groupby(["group", "half"]).size().unstack().to_string(), flush=True)
    if a.stage == "init": return
    if a.stage in ("decimals", "all"):
        tk = stage_decimals(sel); print("tokens", len(tk), "missing", int(tk.decimals.isna().sum()), flush=True)
    tk = pd.read_parquet(OUT + "/tokens.parquet"); dm = dict(zip(tk.address, tk.decimals))
    sel["decimals0"] = sel.currency0.map(dm); sel["decimals1"] = sel.currency1.map(dm)
    sel.to_parquet(OUT + "/pools.parquet", index=False)
    if a.stage in ("scan", "all"):
        stage_scan(w, sel, a.workers, a.chunk)
        json.dump({"stats": RS, "wall_seconds": round(time.time() - t0, 1)}, open(OUT + "/scan_meta_%d.json" % int(t0), "w"))
        print("scan stats", RS, "wall", round(time.time() - t0, 1), flush=True)

if __name__ == "__main__":
    main()
