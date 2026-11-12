"""Shared helpers for g3_* scripts (READ-ONLY: eth_call / getLogs-free RPC reads, Sourcify/Blockscout source fetch, HyperSync queries)."""
import json, os, time, urllib.request
from Crypto.Hash import keccak
RPC = "https://base-rpc.publicnode.com"
SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad"
G3 = SCR + "/g3"
os.makedirs(G3, exist_ok=True)
def k256(b): k = keccak.new(digest_bits=256); k.update(b); return k.hexdigest()
def sel(sig): return k256(sig.encode())[:8]
def rpc(method, params, url=RPC):
    for a in range(6):
        try:
            req = urllib.request.Request(url, data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
                                         headers={"Content-Type": "application/json", "User-Agent": "research-client"})
            j = json.load(urllib.request.urlopen(req, timeout=60))
            if "error" in j: return {"error": j["error"]}
            return j["result"]
        except Exception as e:
            err = e; time.sleep(1 + 2 * a)
    raise RuntimeError(err)
def call(to, sig, args_hex="", block="latest"):
    return rpc("eth_call", [{"to": to, "data": "0x" + sel(sig) + args_hex}, block])
def addr_word(a): return a.lower().replace("0x", "").rjust(64, "0")
def word_addr(h, i=0): return "0x" + h[2 + 64 * i + 24: 2 + 64 * (i + 1)]
def http_json(url):
    req = urllib.request.Request(url, headers={"User-Agent": "research-client", "Accept": "application/json"})
    return json.load(urllib.request.urlopen(req, timeout=120))
def fetch_sources(addr, chain=8453):
    """Sourcify v2 sources -> scratchpad/g3/src/<addr>/<path>; returns (match, compilation name, files)."""
    d = G3 + "/src/" + addr.lower()
    meta = d + "/_meta.json"
    if os.path.exists(meta): return json.load(open(meta))
    j = http_json(f"https://sourcify.dev/server/v2/contract/{chain}/{addr}?fields=sources,compilation")
    files = []
    for p, v in (j.get("sources") or {}).items():
        fp = os.path.join(d, p.lstrip("/").replace("..", "_"))
        os.makedirs(os.path.dirname(fp), exist_ok=True)
        open(fp, "w").write(v["content"]); files.append(p)
    m = {"match": j.get("match"), "name": (j.get("compilation") or {}).get("name"), "path": (j.get("compilation") or {}).get("fullyQualifiedName"), "files": files}
    os.makedirs(d, exist_ok=True); json.dump(m, open(meta, "w")); return m
