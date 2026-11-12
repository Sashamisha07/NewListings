"""Hourly ETH/USD from swaps of the most liquid v4 ETH/USDC pool on Base (read-only, HyperSync)."""
import json, urllib.request, pandas as pd, sys
POOL="0xe070797535b13431808f8fc81fdbe7b41362960ed0b55bc2b6117c49c51b7eb9"  # native ETH / USDC, step 0 reference
PM="0x498581ff718922c3f8e6a244956af099b2652b2b"; SWAP="0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f"
FROM,TO=int(sys.argv[1]),int(sys.argv[2]); OUT=sys.argv[3]
import time
def q(b):
    time.sleep(4.2)
    r=urllib.request.Request("https://base.hypersync.xyz/query",json.dumps(b).encode(),{"Content-Type":"application/json"})
    return json.load(urllib.request.urlopen(r,timeout=120))
def s(w): v=int(w,16); return v-(1<<256) if v>=1<<255 else v
rows=[]; fb=FROM
while fb<TO:
    d=q({"from_block":fb,"to_block":TO,"logs":[{"address":[PM],"topics":[[SWAP],[POOL]]}],"field_selection":{"log":["block_number","data"],"block":["number","timestamp"]}})
    ts={}
    for b in d["data"]:
        for bl in b.get("blocks",[]): ts[bl["number"]]=int(bl["timestamp"],16) if isinstance(bl["timestamp"],str) else bl["timestamp"]
        for l in b.get("logs",[]):
            w=l["data"][2:]; a0,a1=s(w[:64]),s(w[64:128])
            if a0 and a1: rows.append((l["block_number"],abs(a1)/1e6/(abs(a0)/1e18)))
    for k in range(len(rows)):
        if len(rows[k])==2 and rows[k][0] in ts: rows[k]=(rows[k][0],rows[k][1],ts[rows[k][0]])
    fb=d["next_block"]; print(fb,len(rows),flush=True)
df=pd.DataFrame([r for r in rows if len(r)==3],columns=["block","price","timestamp"])
df["hour"]=df.timestamp//3600*3600
h=df.groupby("hour").price.median().reset_index().rename(columns={"price":"eth_usd_median"})
h.to_csv(OUT,index=False); print("swaps",len(df),"dropped_no_ts",sum(1 for r in rows if len(r)==2),"hours",len(h),h.eth_usd_median.describe().to_dict())
