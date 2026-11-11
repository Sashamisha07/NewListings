"""Check sign of Swap.amount0/amount1 and meaning of Swap.liquidity on real Base txs.
Read-only: eth_getLogs / eth_getTransactionReceipt / eth_call via public RPC."""
import json, sys, urllib.request
import os
RPC = os.environ.get("BASE_RPC", "https://base-rpc.publicnode.com")
PM = "0x498581ff718922c3f8e6a244956af099b2652b2b"
STATEVIEW = "0xa3c0c9b65bad0b08107aa264b0f3db444b867a71"
SWAP = "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f"
TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

def rpc(m, p):
    r = urllib.request.Request(RPC, json.dumps({"jsonrpc":"2.0","id":1,"method":m,"params":p}).encode(), {"Content-Type":"application/json","User-Agent":"python-rpc-client"})
    out = json.load(urllib.request.urlopen(r, timeout=30))
    if "error" in out: raise RuntimeError(out["error"])
    return out["result"]

def s(word, bits):
    v = int(word, 16)
    return v - (1 << 256) if v >= 1 << 255 else v

head = int(rpc("eth_blockNumber", []), 16)
logs = rpc("eth_getLogs", [{"address": PM, "topics": [SWAP], "fromBlock": hex(head-40), "toBlock": hex(head-10)}])
by_tx = {}
for l in logs: by_tx.setdefault(l["transactionHash"], []).append(l)
per_block_pool = {}
for l in logs: per_block_pool[(l["blockNumber"], l["topics"][1])] = per_block_pool.get((l["blockNumber"], l["topics"][1]), 0) + 1

done = 0
for tx, sl in by_tx.items():
    if len(sl) != 1 or done >= 3: continue
    l = sl[0]
    if per_block_pool[(l["blockNumber"], l["topics"][1])] != 1: continue
    d = l["data"][2:]; w = [d[i:i+64] for i in range(0, len(d), 64)]
    a0, a1 = s(w[0],128), s(w[1],128)
    liq, fee = int(w[3],16), int(w[5],16)
    rc = rpc("eth_getTransactionReceipt", [tx])
    pmflow = {}
    for t in rc["logs"]:
        if t["topics"][0] != TRANSFER or len(t["topics"]) != 3: continue
        fr, to = "0x"+t["topics"][1][-40:], "0x"+t["topics"][2][-40:]
        amt = int(t["data"], 16); tok = t["address"].lower()
        if to == PM: pmflow[tok] = pmflow.get(tok, 0) + amt
        if fr == PM: pmflow[tok] = pmflow.get(tok, 0) - amt
    if not pmflow: continue
    # liquidity reported vs StateView.getLiquidity(poolId) at that block (only swap of this pool in block)
    call = "0xfa6793d5" + l["topics"][1][2:]  # getLiquidity(bytes32)
    sv = int(rpc("eth_call", [{"to": STATEVIEW, "data": call}, l["blockNumber"]]), 16)
    print(json.dumps({"tx": tx, "block": int(l["blockNumber"],16), "poolId": l["topics"][1],
        "amount0": a0, "amount1": a1, "fee": fee, "swap_liquidity": liq, "stateview_liquidity_after_block": sv,
        "erc20_net_into_PoolManager": pmflow}, indent=1))
    done += 1
print("checked", done)
