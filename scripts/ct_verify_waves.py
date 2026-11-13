#!/usr/bin/env python3
"""Read-only on-chain verification of copy-trading waves (Base RPC). No transactions sent."""
import csv, json, time, urllib.request, sys
import pandas as pd
RPC = "https://base-rpc.publicnode.com"
HDR = {"User-Agent": "python-rpc-client", "content-type": "application/json"}
PM = "0x498581ff718922c3f8e6a244956af099b2652b2b"
SWAP_T0 = "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f"
UOP_T0 = "0x49628fd1471006c1482da88028e9ce4dbb080b815c9b0344d39e5a8e6ec1419f"

SW = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad/copytrade/swaps24h.parquet"
D = "/home/user/newlistings/data/copytrade/"

def rpc(method, params, tries=5):
    for i in range(tries):
        try:
            req = urllib.request.Request(RPC, json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(), HDR)
            r = json.load(urllib.request.urlopen(req, timeout=30))
            if r.get("error"): raise RuntimeError(r["error"])
            return r["result"]
        except Exception as e:
            err = e; time.sleep(1.5 * (i + 1))
    raise err

def s128(h):
    v = int(h, 16)
    return v - (1 << 256) if v >= 1 << 255 else v  # words are sign-extended to 256 bits

def is_ep(a):
    a = (a or "").lower()
    return a.startswith("0x5ff137d4") or a.startswith("0x0000000071727de2") or a.startswith("0x4337084d")

def main():
    w = pd.read_csv(D + "waves_to_verify.csv")
    sw = pd.read_parquet(SW)
    le = pd.read_csv(D + "leader_events.csv")
    cache = {}
    def fetch(h):
        if h not in cache:
            cache[h] = (rpc("eth_getTransactionByHash", [h]), rpc("eth_getTransactionReceipt", [h]))
        return cache[h]
    blkts = {}
    def bts(bn):
        if bn not in blkts: blkts[bn] = int(rpc("eth_getBlockByNumber", [hex(bn), False])["timestamp"], 16)
        return blkts[bn]
    rows = []; ours = {}
    for wi, r in w.iterrows():
        pid = r.pool_id.lower(); tok = r.token.lower()
        wid = f"W{wi+1}"
        txs = [("leader", r.leader_tx, 0.0)] + [(f"copier{i}", r[f"copier{i}_tx"], r[f"copier{i}_delay_s"]) for i in range(1, 6)]
        pool = sw[sw.pool_id == pid]
        lead_chain = None
        for role, h, dly in txs:
            if not isinstance(h, str): continue  # wave has fewer than 5 copiers
            notes = []; c = {}
            o = pool[pool.tx_hash == h]
            if o.empty:
                rows.append(dict(wave=wid, role=role, tx=h, pool_id=pid, notes="not in our dataset")); continue
            o = o.sort_values("log_index")
            ob = o.iloc[0]
            tx, rc = fetch(h)
            c["c1_exists"] = bool(tx and rc and rc.get("status") == "0x1")
            if not c["c1_exists"]:
                notes.append("tx/receipt missing or failed"); rows.append(dict(wave=wid, role=role, tx=h, pool_id=pid, **c, notes="; ".join(notes))); continue
            bn = int(tx["blockNumber"], 16); ti = int(tx["transactionIndex"], 16); ts = bts(bn)
            ok = (tx["from"].lower() == ob.tx_from.lower() and (tx["to"] or "").lower() == ob.tx_to.lower()
                  and bn == int(ob.block_number) and ti == int(ob.tx_index) and ts == int(ob.timestamp))
            c["c1_match_ours"] = ok
            if not ok: notes.append(f"chain from={tx['from']} to={tx['to']} blk={bn} idx={ti} ts={ts} vs ours {ob.tx_from} {ob.tx_to} {ob.block_number} {ob.tx_index} {ob.timestamp}")
            # 2 swap log
            logs = [l for l in rc["logs"] if l["address"].lower() == PM and l["topics"][0] == SWAP_T0 and l["topics"][1].lower() == pid]
            c["c2_swap_log"] = len(logs) > 0
            c["c2_buy_dir"] = False
            if logs:
                bys = []
                for l in logs:
                    d = l["data"][2:]; a0, a1 = s128(d[0:64]), s128(d[64:128])
                    t_amt, q_amt = (a0, a1) if tok == ob.currency0.lower() else (a1, a0)
                    bys.append(t_amt > 0 and q_amt < 0)
                c["c2_buy_dir"] = all(bys) == bool(ob.is_buy) and bool(ob.is_buy) and any(bys)
                if len(logs) != len(o): notes.append(f"{len(logs)} chain swap logs vs {len(o)} ours")
            # 4 buyer
            c["c4_buyer_ok"] = True
            sender = []
            if is_ep(tx["to"]):
                sender = [("0x" + l["topics"][2][-40:]).lower() for l in rc["logs"] if l["topics"][0] == UOP_T0]
                c["c4_buyer_ok"] = ob.buyer.lower() in sender
                notes.append(f"bundled; UserOp senders={sender}")
            else:
                c["c4_buyer_ok"] = ob.buyer.lower() == tx["from"].lower()
            if role == "leader":
                lead_chain = (bn, ti, ts); lead_buyer = ob.buyer.lower()
                c["c3_order"] = True; c["c4_not_leader"] = True
                if ob.buyer.lower() != r.leader.lower(): notes.append(f"our buyer {ob.buyer} != leader col {r.leader}")
                c["c4_buyer_ok"] = c["c4_buyer_ok"] and ob.buyer.lower() == r.leader.lower()
            else:
                after = (bn, ti) > lead_chain[:2]
                dsec = ts - lead_chain[2]
                c["c3_order"] = after and abs(dsec - dly) < 1e-9
                notes.append(f"delay {dsec}s/{bn-lead_chain[0]}blk vs csv {dly}s")
                bset = set(sender) if sender else {tx["from"].lower()}
                c["c4_not_leader"] = r.leader.lower() not in bset and ob.buyer.lower() != r.leader.lower()
            rows.append(dict(wave=wid, role=role, tx=h, pool_id=pid, **c, notes="; ".join(notes)))
    out = pd.DataFrame(rows)
    # check 5: explorer
    for i, x in out.iterrows():
        try:
            rq = urllib.request.Request(f"https://basescan.org/tx/{x.tx}", headers={"User-Agent": "python-rpc-client"})
            resp = urllib.request.urlopen(rq, timeout=20); body = resp.read(4000).decode("utf8", "ignore").lower()
            out.loc[i, "c5_explorer"] = "challenge" not in body and "just a moment" not in body and resp.status == 200
        except Exception as e:
            out.loc[i, "c5_explorer"] = False
    ck = [c for c in out.columns if c.startswith("c")]
    out.to_csv(D + "waves_verified.csv", index=False)
    print(out.drop(columns=["notes", "pool_id"]).to_string())

main()
