"""Forward pull for the cluster study: Uniswap v4 (Base) pools created since 2026-11-10T00:00:00Z until head. READ-ONLY.
Reuses pull_30d.py (Initialize/Swap/ModifyLiquidity/ProtocolFeeUpdated scan, decimals, bsearch) and ct_enrich.py (tx_to, tx_index,
ERC-4337 buyer resolution, period, is_buy) with their output paths redirected to scratchpad/forward/.
Stages (resumable): python3 scripts/cluster_forward_pull.py [--stage all|window|init|scan|enrich] [--interval 6.0] [--workers 2]
Group rule (same as before): hooks==0x0 and fee!=0 and quote in ETH/WETH/USDC -> 'no_hook'; hooks==0 & fee==0 -> excluded, fee_zero=True.
HyperSync is rate limited (15 req/min shared): every HyperSync request (client and JSON) passes a global throttle, 429 -> shared backoff."""
import argparse, asyncio, json, os, shutil, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from datetime import datetime, timezone
import census_7d as C
import pull_30d as P
import ct_enrich as E
import hypersync
import pandas as pd

SCR = P.SCR
FWD = SCR + "/forward"
PRIOR = SCR + "/step1"
WIN_START = int(datetime(2026, 11, 10, tzinfo=timezone.utc).timestamp())
PRIOR_END = int(datetime(2026, 11, 11, tzinfo=timezone.utc).timestamp())   # prior dataset covered Initialize events up to this ts (exclusive)
INTERVAL = [6.0]
_tl = threading.Lock(); _next = [0.0]
THR = {"slots": 0}

def throttle_wait():
    with _tl:
        now = time.time(); slot = max(now, _next[0]); _next[0] = slot + INTERVAL[0]; THR["slots"] += 1
    return slot - now

# --- global throttle on both HyperSync paths --------------------------------------------------
_real_client = hypersync.HypersyncClient
class ThrottledClient:
    def __init__(self, cfg): self._c = _real_client(cfg)
    async def get(self, q):
        w = throttle_wait()
        if w > 0: await asyncio.sleep(w)
        return await self._c.get(q)
hypersync.HypersyncClient = ThrottledClient
_orig_hs_query = C.hs_query
def _hs_query(body, kind):
    w = throttle_wait()
    if w > 0: time.sleep(w)
    return _orig_hs_query(body, kind)
C.hs_query = _hs_query
_orig_get = requests_get = None
import requests
_rg = requests.get
def _rget(*a, **k):
    if "hypersync" in str(a[0] if a else k.get("url", "")):
        w = throttle_wait()
        if w > 0: time.sleep(w)
    return _rg(*a, **k)
P.requests.get = _rget

# --- redirect module paths ----------------------------------------------------------------------
P.OUT = FWD; P.CACHE = FWD + "/cache"
P.WIN_START = WIN_START
E.D = FWD + "/"; E.OUT = FWD + "/ct/"; E.CACHE = E.OUT + "cache/"

def stage_window():
    def snap():
        h = requests.get(C.HS + "/height", headers={"Authorization": "Bearer " + C.TOKEN}, timeout=30).json()["height"]
        return {"head": h, "head_ts": C.block_ts(h), "run_started_utc": P.ts_iso(int(time.time()))}
    s = P.pkl("headsnap", snap)
    # prior dataset: block 55824122 has ts 1794355200 (2026-11-11T00:00Z) at 0.2 s blocks -> 2026-11-10T00:00Z ~ 55392122 (bracket only, result verified by timestamps)
    b0 = P.pkl("b_start", lambda: P.bsearch(WIN_START, 55_392_122 - 6000, 55_392_122 + 6000))
    w = {"start_utc": P.ts_iso(WIN_START), "first_block": b0, "first_block_ts": C.block_ts(b0), "prev_block_ts": C.block_ts(b0 - 1),
         "end_block_exclusive": s["head"] + 1, "head_block": s["head"], "head_ts": s["head_ts"], "head_utc": P.ts_iso(s["head_ts"]), "run_started_utc": s["run_started_utc"]}
    assert w["prev_block_ts"] < WIN_START <= w["first_block_ts"], w
    return w

def stage_init_forward(w, workers):
    P.WIN_END = w["head_ts"] + 1   # only used by stage_init's assertion
    df, ndup, dup_pid = P.stage_init(w, workers)
    df = df.drop(columns=["group", "excl_reason"])
    grp, why, f0 = [], [], []
    for h, f, q in zip(df.hooks, df.fee, df.quote):
        if h != C.ZERO: g, r = "excluded", "hook"
        elif q == "OTHER": g, r = "excluded", "quote_other"
        elif f == 0: g, r = "excluded", "fee_zero"
        else: g, r = "no_hook", ""
        grp.append(g); why.append(r); f0.append(h == C.ZERO and f == 0 and q != "OTHER")
    df["group"], df["excl_reason"], df["fee_zero"] = grp, why, f0
    df["in_prior_dataset"] = df.timestamp < PRIOR_END
    df["day_utc"] = pd.to_datetime(df.timestamp, unit="s", utc=True).dt.strftime("%Y-%m-%d")
    df.to_parquet(FWD + "/init_all.parquet", index=False)
    return df, ndup, dup_pid

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="all"); ap.add_argument("--workers", type=int, default=2)
    ap.add_argument("--chunk", type=int, default=250_000); ap.add_argument("--interval", type=float, default=6.0)
    a = ap.parse_args(); INTERVAL[0] = a.interval
    os.makedirs(P.CACHE, exist_ok=True); os.makedirs(E.OUT, exist_ok=True)
    t0 = time.time()
    w = stage_window(); print("window", json.dumps(w), flush=True)
    json.dump(w, open(FWD + "/window.json", "w"), indent=1)
    df, ndup, dup_pid = stage_init_forward(w, a.workers)
    print("Initialize total", len(df), "dup(block,log_index)", ndup, "dup pool_id", dup_pid, "wall", round(time.time() - t0, 1), flush=True)
    print("group", df.group.value_counts().to_dict(), "excl", df.excl_reason.value_counts().to_dict(), "fee_zero", int(df.fee_zero.sum()), flush=True)
    sel = df[df.group == "no_hook"].copy()
    sel["half"] = "forward"
    sel["observed_age_hours"] = (w["head_ts"] - sel.timestamp) / 3600
    sel["censored"] = sel.observed_age_hours < 24
    tk_path = FWD + "/tokens.parquet"
    tk = P.stage_decimals(sel) if not os.path.exists(tk_path) else pd.read_parquet(tk_path)
    print("tokens", len(tk), "missing decimals", int(tk.decimals.isna().sum()), flush=True)
    dm = dict(zip(tk.address, tk.decimals))
    sel["decimals0"] = sel.currency0.map(dm); sel["decimals1"] = sel.currency1.map(dm)
    sel.to_parquet(FWD + "/pools.parquet", index=False)
    nblk = w["head_block"] + 1 - w["first_block"]
    print("ESTIMATE: no_hook pools %d (censored<24h: %d, in prior dataset: %d); scan blocks %d -> %d chunks of %d; ~%d-%d HyperSync requests "
          "(prior run: 0.28 req/1000 blocks incl. more ids) at %.1fs/request throttle => ~%d-%d min scan, + txscan/userops enrichment"
          % (len(sel), int(sel.censored.sum()), int(sel.in_prior_dataset.sum()), nblk, len(C.split_ranges(w["first_block"], w["head_block"] + 1, a.chunk)), a.chunk,
             int(nblk / 1000 * 0.1), int(nblk / 1000 * 0.3), INTERVAL[0], int(nblk / 1000 * 0.1 * INTERVAL[0] / 60), int(nblk / 1000 * 0.3 * INTERVAL[0] / 60)), flush=True)
    if a.stage in ("scan", "all"):
        P.stage_scan(w, sel, a.workers, a.chunk)
        print("scan stats", P.RS, "wall", round(time.time() - t0, 1), flush=True)
    if a.stage in ("enrich", "all"):
        s = E.subset()
        E.stage_txscan(s, 100_000, a.workers)
        print("txscan stats", E.RS, "wall", round(time.time() - t0, 1), flush=True)
        E.stage_userops(s, a.workers)
        E.stage_userops(s, a.workers, eps=(E.EP08,), tag="uo8", fname="userops_v08.parquet")
        m = E.stage_build(s)
        shutil.copy(E.OUT + "swaps24h.parquet", FWD + "/swaps24h.parquet")
        print("swaps24h", len(m), "wall", round(time.time() - t0, 1), flush=True)
    json.dump({"scan_stats": P.RS, "enrich_stats": E.RS, "throttle_slots": THR["slots"], "interval_s": INTERVAL[0], "wall_seconds": round(time.time() - t0, 1)},
              open(FWD + "/run_meta_%d.json" % int(t0), "w"))
    print("ALL DONE wall", round(time.time() - t0, 1), "hs slots", THR["slots"], flush=True)

if __name__ == "__main__":
    main()
