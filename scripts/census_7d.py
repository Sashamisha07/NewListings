"""7-day census of Uniswap v4 pools initialized on Base. READ-ONLY (HyperSync queries + public RPC eth_* reads).
Usage: python3 scripts/census_7d.py [--workers 8] [--chunk 100000] [--swap-mode all|filter]
Timestamps always come from block timestamps (Base block time changed 2s -> 0.2s on 2026-11-05)."""
import argparse, csv, json, os, statistics, sys, threading, time, urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
import requests

HS = "https://base.hypersync.xyz"
RPC = os.environ.get("BASE_RPC", "https://base-rpc.publicnode.com")
PM = "0x498581ff718922c3f8e6a244956af099b2652b2b"
T_INIT = "0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438"
T_SWAP = "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f"
T_MOD = "0xf208f4912782fd25c7f114ca3723a2d5dd6f3bcc3ac8db5af63baa85f711d5ec"
ZERO = "0x" + "0" * 40
WETH = "0x4200000000000000000000000000000000000006"
USDC = "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"
DYN = 0x800000
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "step0")
TOKEN = os.environ.get("HYPERSYNC_TOKEN", "proxy-injected")  # proxy overwrites the header

STATS = defaultdict(lambda: {"requests": 0, "events": 0, "bytes_decoded": 0, "bytes_wire": 0, "req_seconds": 0.0, "wall_seconds": 0.0})
_lock = threading.Lock()
_tls = threading.local()

def sess():
    if not hasattr(_tls, "s"):
        _tls.s = requests.Session()
        _tls.s.headers.update({"Authorization": "Bearer " + TOKEN, "Content-Type": "application/json", "User-Agent": "python-rpc-client"})
    return _tls.s

def hs_query(body, kind):
    for attempt in range(8):
        t0 = time.time()
        try:
            r = sess().post(HS + "/query", data=json.dumps(body), timeout=120)
            if r.status_code == 200:
                dt = time.time() - t0
                j = r.json()
                n = sum(len(d.get("logs", [])) for d in j["data"])
                with _lock:
                    s = STATS[kind]
                    s["requests"] += 1; s["events"] += n; s["bytes_decoded"] += len(r.content)
                    s["bytes_wire"] += int(r.headers.get("Content-Length", 0) or 0) or len(r.content)
                    s["req_seconds"] += dt
                return j
            err = "HTTP %s %s" % (r.status_code, r.text[:200])
        except Exception as e:
            err = repr(e)
        time.sleep(min(2 ** attempt, 30))
    raise RuntimeError("HyperSync query failed: " + err)

def hs_paginate(frm, to, logsel, fields, kind):
    """to is exclusive. Yields response data entries."""
    cur = frm
    while cur < to:
        j = hs_query({"from_block": cur, "to_block": to, "logs": [logsel], "field_selection": fields}, kind)
        for d in j["data"]:
            yield d
        nb = j["next_block"]
        if nb <= cur:
            raise RuntimeError("no progress at block %d" % cur)
        cur = nb

def rpc(m, p):
    for attempt in range(6):
        try:
            rq = urllib.request.Request(RPC, json.dumps({"jsonrpc": "2.0", "id": 1, "method": m, "params": p}).encode(),
                                        {"Content-Type": "application/json", "User-Agent": "python-rpc-client"})
            out = json.load(urllib.request.urlopen(rq, timeout=30))
            if "error" in out: raise RuntimeError(out["error"])
            return out["result"]
        except Exception:
            if attempt == 5: raise
            time.sleep(1 + attempt)

def block_ts(n):
    return int(rpc("eth_getBlockByNumber", [hex(n), False])["timestamp"], 16)

def first_block_at_or_after(ts, hi):
    lo = 1
    while lo < hi:
        mid = (lo + hi) // 2
        if block_ts(mid) >= ts: hi = mid
        else: lo = mid + 1
    return lo

def sw(word, bits=256):
    v = int(word, 16)
    return v - (1 << 256) if v >= 1 << 255 else v

def words(data):
    d = data[2:]
    return [d[i:i + 64] for i in range(0, len(d), 64)]

def addr(word_or_topic):
    return "0x" + word_or_topic[-40:].lower()

def parse_entries(data_entries):
    """Flatten response into logs with tx/block joined."""
    for d in data_entries:
        txs = {t["hash"]: t for t in d.get("transactions", [])}
        blks = {b["number"]: b for b in d.get("blocks", [])}
        for l in d.get("logs", []):
            yield l, txs.get(l.get("transaction_hash")), blks.get(l["block_number"])

def split_ranges(a, b, chunk):
    return [(x, min(x + chunk, b)) for x in range(a, b, chunk)]

def ts_iso(t): return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def classify(c0, c1):
    def lab(c): return "ETH" if c == ZERO else "WETH" if c == WETH else "USDC" if c == USDC else None
    l0, l1 = lab(c0), lab(c1)
    if l0 and l1: return l0 + "/" + l1
    return l0 or l1 or "OTHER"

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--chunk", type=int, default=100000)
    ap.add_argument("--swap-mode", default="all", choices=["all", "filter"])
    ap.add_argument("--pool-limit", type=int, default=0, help="debug: limit pools")
    a = ap.parse_args()
    T0 = time.time()
    meta = {"script": "scripts/census_7d.py", "workers": a.workers, "chunk_blocks": a.chunk, "swap_mode": a.swap_mode}

    # ---- head & window
    hs_height = requests.get(HS + "/height", headers={"Authorization": "Bearer " + TOKEN}, timeout=30).json()["height"]
    rpc_head = int(rpc("eth_blockNumber", []), 16)
    head = min(hs_height, rpc_head)  # scan until the HyperSync archive height (exclusive upper bound = head+1)
    now = datetime.now(timezone.utc)
    end_dt = now.replace(hour=0, minute=0, second=0, microsecond=0)
    start_dt = end_dt - timedelta(days=7)
    start_ts, end_ts = int(start_dt.timestamp()), int(end_dt.timestamp())
    t = time.time()
    b_start = first_block_at_or_after(start_ts, head)
    b_end = first_block_at_or_after(end_ts, head)  # first block of the next day => exclusive end
    meta["block_search_seconds"] = round(time.time() - t, 2)
    meta["window"] = {"start_utc": ts_iso(start_ts), "end_utc_exclusive": ts_iso(end_ts), "start_ts": start_ts, "end_ts": end_ts,
                      "first_block": b_start, "first_block_ts": block_ts(b_start), "end_block_exclusive": b_end,
                      "last_block_in_window": b_end - 1, "last_block_ts": block_ts(b_end - 1), "first_block_after_ts": block_ts(b_end)}
    meta["chain_head"] = {"hypersync_height": hs_height, "rpc_head": rpc_head, "scan_to_block_inclusive": head, "head_ts": block_ts(head),
                          "run_started_utc": ts_iso(int(now.timestamp()))}
    head_ts = meta["chain_head"]["head_ts"]
    print("window", meta["window"], "head", meta["chain_head"], flush=True)

    # ---- 1. Initialize
    t = time.time()
    pools = {}
    dup = 0
    def init_chunk(r):
        out = []
        for d in hs_paginate(r[0], r[1], {"address": [PM], "topics": [[T_INIT]]},
                             {"log": ["block_number", "log_index", "transaction_hash", "data", "topic1", "topic2", "topic3"],
                              "transaction": ["hash", "from", "to"], "block": ["number", "timestamp"]}, "Initialize"):
            out.extend(parse_entries([d]))
        return out
    with ThreadPoolExecutor(a.workers) as ex:
        for res in ex.map(init_chunk, split_ranges(b_start, b_end, a.chunk)):
            for l, tx, blk in res:
                w = words(l["data"])
                pid = l["topic1"].lower()
                if pid in pools: dup += 1; continue
                fee = int(w[0], 16)
                hooks = addr(w[2])
                pools[pid] = dict(pool_id=pid, init_block=l["block_number"], init_ts=blk["timestamp"] if blk else None, init_tx=l["transaction_hash"],
                                  creator=tx["from"].lower(), tx_to=(tx.get("to") or "").lower(), currency0=addr(l["topic2"]), currency1=addr(l["topic3"]),
                                  fee=fee, dynamic_fee=int(fee == DYN), tick_spacing=sw(w[1]), hooks=hooks, sqrtPriceX96=int(w[3], 16), init_tick=sw(w[4]))
    STATS["Initialize"]["wall_seconds"] = time.time() - t
    # normalise timestamps (hex/int)
    for p in pools.values():
        if isinstance(p["init_ts"], str): p["init_ts"] = int(p["init_ts"], 16)
        p["init_block"] = int(p["init_block"]) if not isinstance(p["init_block"], int) else p["init_block"]
        p["quote"] = classify(p["currency0"], p["currency1"])
        p["age_hours"] = round((head_ts - p["init_ts"]) / 3600, 3)
    if a.pool_limit:
        pools = dict(list(pools.items())[:a.pool_limit])
    print("pools", len(pools), "dup", dup, "init wall", round(time.time() - t, 1), flush=True)
    quote_counts = defaultdict(int)
    for p in pools.values(): quote_counts[p["quote"]] += 1
    print(dict(quote_counts))

    # ---- 6a. ETH/USD reference candidates (any time): ETH|WETH / USDC pools on this PoolManager
    t = time.time()
    ref_pools = {}
    for d in hs_paginate(1, head + 1, {"address": [PM], "topics": [[T_INIT], [], [ZERO.replace("0x", "0x" + "0" * 24), "0x" + "0" * 24 + WETH[2:]], ["0x" + "0" * 24 + USDC[2:]]]},
                         {"log": ["block_number", "data", "topic1", "topic2", "topic3"]}, "Initialize_refcands") if False else []:
        pass
    ref_chunks = split_ranges(b_start - 20_000_000, head + 1, 5_000_000)  # Uniswap v4 on Base live since ~Jan 2025 (block ~25M)
    def ref_chunk(r):
        out = []
        for d in hs_paginate(max(r[0], 1), r[1], {"address": [PM], "topics": [[T_INIT], [], ["0x" + "0" * 64, "0x" + "0" * 24 + WETH[2:]], ["0x" + "0" * 24 + USDC[2:]]]},
                             {"log": ["block_number", "data", "topic1", "topic2", "topic3"]}, "Initialize_refcands"):
            out.extend(l for l, _, _ in parse_entries([d]))
        return out
    with ThreadPoolExecutor(a.workers) as ex:
        for res in ex.map(ref_chunk, ref_chunks):
            for l in res:
                ref_pools[l["topic1"].lower()] = (addr(l["topic2"]), addr(l["topic3"]))
    STATS["Initialize_refcands"]["wall_seconds"] = time.time() - t
    print("ETH|WETH/USDC pools on PM (all time):", len(ref_pools), flush=True)

    # ---- 3. Swaps
    pool_ids = set(pools) | set(ref_pools)
    side = {}  # pool -> (eth-side idx, usdc idx) for volume
    for pid, p in pools.items():
        cs = (p["currency0"], p["currency1"])
        side[pid] = ([i for i, c in enumerate(cs) if c in (ZERO, WETH)], [i for i, c in enumerate(cs) if c == USDC])
    for pid, (c0, c1) in ref_pools.items():
        side.setdefault(pid, ([0], [1]))
    t = time.time()
    SWAP_FIELDS = {"log": ["block_number", "data", "topic1"], "block": ["number", "timestamp"]}
    def swap_chunk(r):
        agg = {}
        prices = defaultdict(list)
        blkts = {}
        sel = {"address": [PM], "topics": [[T_SWAP]]}
        if a.swap_mode == "filter":
            sel["topics"].append(sorted(pool_ids))
        cur = r[0]
        for d in hs_paginate(r[0], r[1], sel, SWAP_FIELDS, "Swap"):
            for b in d.get("blocks", []):
                blkts[b["number"]] = b["timestamp"]
            for l in d.get("logs", []):
                pid = l["topic1"].lower()
                if pid not in pool_ids: continue
                w = words(l["data"])
                a0, a1 = abs(sw(w[0])), abs(sw(w[1]))
                e = agg.get(pid)
                bn = l["block_number"]
                if e is None:
                    agg[pid] = [1, a0, a1, bn, bn]
                else:
                    e[0] += 1; e[1] += a0; e[2] += a1
                    if bn < e[3]: e[3] = bn
                    if bn > e[4]: e[4] = bn
                if pid in ref_pools and a0 and a1:
                    c0, c1 = ref_pools[pid]
                    prices[pid].append((bn, (a1 / 1e6) / (a0 / 1e18)))
        return agg, prices, blkts
    swagg, prices, blkts = {}, defaultdict(list), {}
    with ThreadPoolExecutor(a.workers) as ex:
        for agg, pr, bt in ex.map(swap_chunk, split_ranges(b_start, head + 1, a.chunk)):
            blkts.update(bt)
            for pid, e in agg.items():
                x = swagg.get(pid)
                if x is None: swagg[pid] = e
                else:
                    x[0] += e[0]; x[1] += e[1]; x[2] += e[2]; x[3] = min(x[3], e[3]); x[4] = max(x[4], e[4])
            for pid, l in pr.items(): prices[pid].extend(l)
    STATS["Swap"]["wall_seconds"] = time.time() - t
    print("swaps done; pools with swaps", len(swagg), "wall", round(time.time() - t, 1), flush=True)

    # ---- 6b. ETH/USD
    # swaps of ref candidates inside the window
    ref_stats = []
    for pid in ref_pools:
        e = swagg.get(pid)
        if not e: continue
        ref_stats.append((e[1] / 1e18 if True else 0, pid))
    # volume in ETH units = abs amount0 (currency0 = ETH/WETH)
    ref_stats.sort(reverse=True)
    eth_usd = None
    if ref_stats:
        top_vol, top = ref_stats[0]
        # only swaps within the window days (timestamp < end_ts)
        pr = [p for bn, p in prices[top] if blkts.get(bn) is not None and start_ts <= blkts[bn] < end_ts]
        eth_usd = {"pool_id": top, "currency0": ref_pools[top][0], "currency1": ref_pools[top][1], "n_swaps_used": len(pr),
                   "median_price_usd_per_eth": statistics.median(pr) if pr else None,
                   "window_eth_volume_incl_through_head": top_vol,
                   "note": "median of per-swap |USDC|/|ETH| over swaps with block ts in the 7-day window; unweighted; pool = highest abs ETH-side volume among ETH|WETH/USDC v4 pools (volume measured window start..head)",
                   "runner_ups": [{"pool_id": p, "eth_volume": v} for v, p in ref_stats[1:4]]}
    meta["eth_usd_reference"] = eth_usd
    print("ETH/USD", eth_usd, flush=True)

    # ---- 4. ModifyLiquidity
    t = time.time()
    MOD_FIELDS = {"log": ["block_number", "log_index", "transaction_hash", "data", "topic1"], "transaction": ["hash", "from"], "block": ["number", "timestamp"]}
    def mod_chunk(r):
        out = []
        sel = {"address": [PM], "topics": [[T_MOD]]}
        if a.swap_mode == "filter":
            sel["topics"].append(sorted(pools))
        for d in hs_paginate(r[0], r[1], sel, MOD_FIELDS, "ModifyLiquidity"):
            for l, tx, blk in parse_entries([d]):
                pid = l["topic1"].lower()
                if pid not in pools: continue
                w = words(l["data"])
                delta = sw(w[2])
                out.append((pid, l["block_number"], blk["timestamp"] if blk else None, l["transaction_hash"], tx["from"].lower() if tx else None,
                            sw(w[0]), sw(w[1]), delta))
        return out
    mods = []
    with ThreadPoolExecutor(a.workers) as ex:
        for res in ex.map(mod_chunk, split_ranges(b_start, head + 1, a.chunk)):
            mods.extend(res)
    STATS["ModifyLiquidity"]["wall_seconds"] = time.time() - t
    print("modify events for pools", len(mods), "wall", round(time.time() - t, 1), flush=True)

    # ---- per-pool assembly
    pos_mod = defaultdict(int); nc_events = []; nc_by_pool = defaultdict(list); same_tx = defaultdict(int); all_mod = defaultdict(int); neg_mod = defaultdict(int)
    for pid, bn, ts, txh, frm, tl, tu, delta in mods:
        all_mod[pid] += 1
        p = pools[pid]
        if delta > 0:
            pos_mod[pid] += 1
            if frm != p["creator"]:
                same = int(txh == p["init_tx"])
                nc_events.append(dict(pool_id=pid, hooks=p["hooks"], block=bn, timestamp=ts, ts_iso=ts_iso(ts), seconds_since_init=ts - p["init_ts"],
                                      tx_hash=txh, tx_from=frm, tickLower=tl, tickUpper=tu, liquidityDelta=delta, same_tx_as_initialize=same))
                nc_by_pool[pid].append(frm)
                same_tx[pid] += same
        elif delta < 0:
            neg_mod[pid] += 1
    rows = []
    for pid, p in pools.items():
        e = swagg.get(pid)
        eth_i, usdc_i = side[pid]
        raw = lambda i: (e[1 + i] if e else 0)
        eth_vol = sum(raw(i) for i in eth_i) / 1e18 if eth_i else None
        usdc_vol = sum(raw(i) for i in usdc_i) / 1e6 if usdc_i else None
        qv = eth_vol if eth_vol is not None else usdc_vol
        qunit = "ETH" if eth_vol is not None else ("USDC" if usdc_vol is not None else "")
        r = dict(p)
        r.update(ts_iso=ts_iso(p["init_ts"]), n_swaps=e[0] if e else 0, quote_unit=qunit, quote_volume=qv if (p["quote"] != "OTHER") else "",
                 eth_side_volume_eth=eth_vol if eth_vol is not None else "", usdc_volume=usdc_vol if usdc_vol is not None else "",
                 first_swap_ts=blkts.get(e[3], "") if e else "", last_swap_ts=blkts.get(e[4], "") if e else "",
                 n_modify_events=all_mod[pid], n_positive_modify=pos_mod[pid], n_negative_modify=neg_mod[pid],
                 n_pos_modify_noncreator=len(nc_by_pool[pid]), n_distinct_noncreator_addrs=len(set(nc_by_pool[pid])),
                 n_pos_noncreator_same_tx_as_init=same_tx[pid])
        r["first_swap_iso"] = ts_iso(r["first_swap_ts"]) if r["first_swap_ts"] != "" else ""
        r["last_swap_iso"] = ts_iso(r["last_swap_ts"]) if r["last_swap_ts"] != "" else ""
        rows.append(r)
    rows.sort(key=lambda r: (r["init_block"], r["pool_id"]))
    pcols = ["pool_id", "init_block", "init_ts", "ts_iso", "init_tx", "creator", "tx_to", "currency0", "currency1", "quote", "fee", "dynamic_fee", "tick_spacing", "hooks",
             "sqrtPriceX96", "init_tick", "age_hours", "n_swaps", "quote_unit", "quote_volume", "eth_side_volume_eth", "usdc_volume", "first_swap_ts", "first_swap_iso",
             "last_swap_ts", "last_swap_iso", "n_modify_events", "n_positive_modify", "n_negative_modify", "n_pos_modify_noncreator", "n_distinct_noncreator_addrs",
             "n_pos_noncreator_same_tx_as_init"]
    os.makedirs(OUT, exist_ok=True)
    def wcsv(name, cols, rs):
        with open(os.path.join(OUT, name), "w", newline="") as f:
            wr = csv.DictWriter(f, cols, extrasaction="ignore"); wr.writeheader(); wr.writerows(rs)
    wcsv("pools_7d.csv", pcols, rows)
    nc_events.sort(key=lambda r: (r["timestamp"], r["block"]))
    nccols = ["pool_id", "hooks", "block", "timestamp", "ts_iso", "seconds_since_init", "tx_hash", "tx_from", "tickLower", "tickUpper", "liquidityDelta", "same_tx_as_initialize"]
    wcsv("nonCreator_liquidity_7d.csv", nccols, nc_events)

    # ---- 5. hooks aggregate
    H = defaultdict(list)
    for r in rows: H[r["hooks"]].append(r)
    hrows = []
    for h, rs in H.items():
        fees = {r["fee"] for r in rs if not r["dynamic_fee"]}
        ndyn = sum(r["dynamic_fee"] for r in rs)
        ftype = "dynamic" if ndyn == len(rs) else ("static" if ndyn == 0 else "mixed")
        ncaddrs = set(); npool_nc = 0
        for r in rs:
            if r["n_pos_modify_noncreator"]: npool_nc += 1; ncaddrs |= set(nc_by_pool[r["pool_id"]])
        hrows.append(dict(hooks=h, n_pools=len(rs), n_ETH=sum(r["quote"] == "ETH" for r in rs), n_WETH=sum(r["quote"] == "WETH" for r in rs),
                          n_USDC=sum(r["quote"] == "USDC" for r in rs), n_other=sum(r["quote"] == "OTHER" for r in rs),
                          n_combo=sum("/" in r["quote"] for r in rs),
                          n_ge20_swaps=sum(r["n_swaps"] >= 20 for r in rs), share_ge20_swaps=round(sum(r["n_swaps"] >= 20 for r in rs) / len(rs), 4),
                          total_swaps=sum(r["n_swaps"] for r in rs),
                          eth_side_volume_eth=sum(r["eth_side_volume_eth"] or 0 for r in rs), usdc_volume=sum(r["usdc_volume"] or 0 for r in rs),
                          fee_type=ftype, static_fees=";".join(map(str, sorted(fees))), n_dynamic=ndyn,
                          n_pools_noncreator_pos_liq=npool_nc, n_distinct_noncreator_addrs=len(ncaddrs)))
    hrows.sort(key=lambda r: (-r["n_pools"], r["hooks"]))
    wcsv("hooks_7d.csv", list(hrows[0].keys()), hrows)

    # ---- timing & meta
    for k, s in STATS.items():
        for f in ("req_seconds", "wall_seconds"): s[f] = round(s[f], 2)
    meta["timing_per_query_type"] = STATS
    meta["total_wall_seconds"] = round(time.time() - T0, 1)
    meta["totals"] = dict(n_pools=len(rows), duplicates_skipped=dup, by_quote=dict(quote_counts), n_pools_with_swaps=sum(r["n_swaps"] > 0 for r in rows),
                          total_swaps=sum(r["n_swaps"] for r in rows), n_modify_events_for_pools=len(mods),
                          n_positive_modify=sum(pos_mod.values()), n_positive_noncreator=len(nc_events),
                          n_noncreator_same_tx_as_init=sum(e["same_tx_as_initialize"] for e in nc_events), n_distinct_hooks=len(hrows))
    json.dump(meta, open(os.path.join(OUT, "meta.json"), "w"), indent=2, default=str)
    print(json.dumps(meta["timing_per_query_type"], indent=1)); print(meta["totals"], "total wall", meta["total_wall_seconds"])

if __name__ == "__main__":
    main()
