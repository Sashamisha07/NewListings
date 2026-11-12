"""READ-ONLY: download all Uniswap v4 Swap events on Base for the pools in data/step0/pools_7d.csv,
blocks 53,480,527..56,220,009 inclusive, via HyperSync (Arrow client). Writes one parquet per block-range chunk.
Resumable: finished chunks are kept on disk. Timestamps and base_fee come from HyperSync block data.
Usage: python3 scripts/pull_swaps_7d.py [--workers 3] [--chunk 100000]"""
import argparse, asyncio, csv, glob, json, os, sys, threading, time
import pyarrow as pa, pyarrow.parquet as pq
from concurrent.futures import ThreadPoolExecutor

HS = "https://base.hypersync.xyz"
PM = "0x498581ff718922c3f8e6a244956af099b2652b2b"
T_SWAP = "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f"
TOKEN = os.environ.get("HYPERSYNC_TOKEN", "proxy-injected")
FROM_BLOCK, TO_BLOCK_INCL = 53_480_527, 56_220_009
POOLS = "/home/user/newlistings/data/step0/pools_7d.csv"
OUT = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad/swaps7d"

_lock = threading.Lock()
_pause_until = [0.0]
STATS = {"requests": 0, "errors": 0, "n429": 0, "logs": 0}

def T(x):
    if x is None: return None
    return int(x, 16) if isinstance(x, str) else int(x)

def sw(word):
    v = int(word, 16)
    return v - (1 << 256) if v >= 1 << 255 else v

def pull_range(frm, to, ids):
    """to exclusive. Returns list of row tuples."""
    from hypersync import HypersyncClient, ClientConfig, Query, LogSelection, FieldSelection, LogField, BlockField, TransactionField
    async def run():
        cl = HypersyncClient(ClientConfig(url=HS, api_token=TOKEN))
        fs = FieldSelection(
            log=[LogField.BLOCK_NUMBER, LogField.LOG_INDEX, LogField.TRANSACTION_HASH, LogField.DATA, LogField.TOPIC1, LogField.TOPIC2],
            block=[BlockField.NUMBER, BlockField.TIMESTAMP, BlockField.BASE_FEE_PER_GAS],
            transaction=[TransactionField.HASH, TransactionField.FROM])
        rows = []
        cur = frm
        while cur < to:
            q = Query(from_block=cur, to_block=to, logs=[LogSelection(address=[PM], topics=[[T_SWAP], ids])], field_selection=fs)
            for attempt in range(100):
                w = _pause_until[0] - time.time()
                if w > 0: await asyncio.sleep(w)
                try:
                    with _lock: STATS["requests"] += 1
                    r = await cl.get(q)
                    break
                except Exception as e:
                    msg = str(e)
                    with _lock:
                        STATS["errors"] += 1
                        if "429" in msg or "rate" in msg.lower(): STATS["n429"] += 1
                    if attempt == 99: raise
                    _pause_until[0] = max(_pause_until[0], time.time() + (min(5 + 2 * attempt, 30) if ("429" in msg or "rate" in msg.lower()) else min(2 ** attempt, 30)))
            txs = {t.hash: t for t in (r.data.transactions or [])}
            blks = {b.number: b for b in (r.data.blocks or [])}
            with _lock: STATS["logs"] += len(r.data.logs)
            for l in r.data.logs:
                d = l.data[2:]
                w = [d[i:i + 64] for i in range(0, len(d), 64)]
                assert len(w) == 6, (l.block_number, l.log_index, len(w))
                b = blks[l.block_number]
                t = txs.get(l.transaction_hash)
                a0, a1 = sw(w[0]), sw(w[1])
                rows.append((l.topics[1].lower(), l.block_number, l.log_index, l.transaction_hash, T(b.timestamp),
                             "0x" + l.topics[2][-40:].lower(), str(a0), str(a1), float(a0), float(a1),
                             str(int(w[2], 16)), str(int(w[3], 16)), sw(w[4]), int(w[5], 16),
                             t.from_.lower() if t and t.from_ else None, T(b.base_fee_per_gas)))
            if r.next_block <= cur: raise RuntimeError("no progress at %d" % cur)
            cur = r.next_block
        return rows
    return asyncio.run(run())

COLS = ["pool_id", "block_number", "log_index", "tx_hash", "timestamp", "sender", "amount0", "amount1", "amount0_f", "amount1_f",
        "sqrtPriceX96", "liquidity", "tick", "fee", "tx_from", "base_fee_per_gas"]
SCHEMA = pa.schema([("pool_id", pa.string()), ("block_number", pa.int64()), ("log_index", pa.int64()), ("tx_hash", pa.string()),
                    ("timestamp", pa.int64()), ("sender", pa.string()), ("amount0", pa.string()), ("amount1", pa.string()),
                    ("amount0_f", pa.float64()), ("amount1_f", pa.float64()), ("sqrtPriceX96", pa.string()), ("liquidity", pa.string()),
                    ("tick", pa.int32()), ("fee", pa.int64()), ("tx_from", pa.string()), ("base_fee_per_gas", pa.int64())])

def work(args):
    r, ids = args
    f = os.path.join(OUT, "swaps_%d_%d.parquet" % r)
    if os.path.exists(f): return f
    rows = pull_range(r[0], r[1], ids)
    cols = list(zip(*rows)) if rows else [[]] * len(COLS)
    tbl = pa.table({c: pa.array(list(v), type=SCHEMA.field(c).type) for c, v in zip(COLS, cols)}, schema=SCHEMA)
    pq.write_table(tbl, f + ".tmp", compression="zstd"); os.replace(f + ".tmp", f)
    print("done", r, len(rows), flush=True)
    return f

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--chunk", type=int, default=100000)
    a = ap.parse_args()
    t0 = time.time()
    os.makedirs(OUT, exist_ok=True)
    ids = sorted({r["pool_id"].lower() for r in csv.DictReader(open(POOLS))})
    print("pools", len(ids), flush=True)
    end = TO_BLOCK_INCL + 1
    ranges = [(x, min(x + a.chunk, end)) for x in range(FROM_BLOCK, end, a.chunk)]
    with ThreadPoolExecutor(a.workers) as ex:
        list(ex.map(work, [(r, ids) for r in ranges]))
    meta = dict(stats=STATS, wall_seconds=round(time.time() - t0, 1), note="stats cover only this invocation (chunks already on disk are skipped)")
    json.dump(meta, open(os.path.join(OUT, "pull_meta_%d.json" % int(t0)), "w"))
    print(meta)

if __name__ == "__main__":
    main()
