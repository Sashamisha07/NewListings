"""Помощники для cluster_identity.py: HyperSync (сырые JSON-запросы) и публичный RPC. Только чтение."""
import json, time, sys, os, urllib.request, urllib.error
from Crypto.Hash import keccak

SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad"
OUT = SCR + "/cluster"
HS = "https://base.hypersync.xyz/query"
RPC = "https://base-rpc.publicnode.com"
TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
NREQ = [0]
LOG = OUT + "/hs_requests.log"

def pad(a):
    return "0x" + "0" * 24 + a.lower()[2:]

def hs_query(q, max_pages=40, sleep=4.5, tag=""):
    """Пагинация HyperSync; возвращает dict {transactions, logs, blocks}."""
    q = json.loads(json.dumps(q))
    res = {"transactions": [], "logs": [], "blocks": []}
    for page in range(max_pages):
        body = json.dumps(q).encode()
        for attempt in range(8):
            try:
                req = urllib.request.Request(HS, data=body, headers={"Content-Type": "application/json", "User-Agent": "hypersync-client"})
                r = json.load(urllib.request.urlopen(req, timeout=180))
                break
            except urllib.error.HTTPError as e:
                print("hs err", e.code, file=sys.stderr); time.sleep(20 + 10 * attempt)
            except Exception as e:
                print("hs exc", e, file=sys.stderr); time.sleep(20)
        else:
            raise RuntimeError("hypersync failed")
        NREQ[0] += 1
        with open(LOG, "a") as f:
            f.write(f"{time.time():.0f} {tag} page={page}\n")
        for d in r.get("data", []):
            for k in res:
                res[k] += d.get(k, []) or []
        nb = r.get("next_block"); arch = r.get("archive_height")
        tb = q.get("to_block")
        print(f"[{tag}] page {page} next {nb} arch {arch} tx {len(res['transactions'])} logs {len(res['logs'])}", file=sys.stderr)
        if nb is None or (tb is not None and nb >= tb) or (arch is not None and nb >= arch):
            res["reached"] = nb; break
        q["from_block"] = nb
        time.sleep(sleep)
    else:
        res["reached"] = q["from_block"]; res["truncated"] = True
    return res

def cached(name, fn):
    p = f"{OUT}/{name}.json"
    if os.path.exists(p):
        return json.load(open(p))
    r = fn(); json.dump(r, open(p, "w")); return r

def rpc(calls, batch=50):
    """calls: list of (method, params). Возвращает результаты в том же порядке."""
    out = []
    for i in range(0, len(calls), batch):
        chunk = calls[i:i + batch]
        body = json.dumps([{"jsonrpc": "2.0", "id": j, "method": m, "params": p} for j, (m, p) in enumerate(chunk)]).encode()
        for attempt in range(6):
            try:
                req = urllib.request.Request(RPC, data=body, headers={"Content-Type": "application/json", "User-Agent": "python-rpc-client"})
                r = json.load(urllib.request.urlopen(req, timeout=120)); break
            except Exception as e:
                print("rpc exc", e, file=sys.stderr); time.sleep(5 + 5 * attempt)
        else:
            raise RuntimeError("rpc failed")
        r = sorted(r, key=lambda x: x["id"])
        out += [x.get("result") for x in r]
        time.sleep(0.3)
    return out

def keccak_hex(h):
    k = keccak.new(digest_bits=256); k.update(bytes.fromhex(h[2:] if h.startswith("0x") else h)); return "0x" + k.hexdigest()

ARCH = "https://mainnet.base.org"    # архивные eth_getBalance
TRACE = "https://base.drpc.org"      # debug_trace*

def rpc1(url, method, params, timeout=120):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    for attempt in range(6):
        try:
            req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json", "User-Agent": "python-rpc-client"})
            r = json.load(urllib.request.urlopen(req, timeout=timeout))
            if "error" in r:
                print("rpc error", r["error"], file=sys.stderr); time.sleep(3 + 3 * attempt); continue
            return r["result"]
        except Exception as e:
            print("rpc exc", e, file=sys.stderr); time.sleep(5 + 5 * attempt)
    return None

def balance(a, b):
    return int(rpc1(ARCH, "eth_getBalance", [a, hex(b)]), 16)

def first_funded_block(a, lo, hi):
    """Минимальный блок, где баланс > 0 (бинарный поиск по архивному RPC). Баланс(lo)=0, баланс(hi)>0."""
    while hi - lo > 1:
        mid = (lo + hi) // 2
        if balance(a, mid) > 0: hi = mid
        else: lo = mid
        time.sleep(0.15)
    return hi

def walk_calls(c, path=()):
    """Плоский список вызовов callTracer."""
    out = [dict(from_=c.get("from"), to=c.get("to"), value=int(c.get("value", "0x0"), 16), type=c.get("type"), depth=len(path))]
    for s in c.get("calls", []) or []:
        out += walk_calls(s, path + (1,))
    return out

def eth_in_tx(txh, addr):
    """Входящие (в т.ч. внутренние) переводы ETH на addr в транзакции txh."""
    tr = rpc1(TRACE, "debug_traceTransaction", [txh, {"tracer": "callTracer"}])
    if not tr: return None
    return [c for c in walk_calls(tr) if (c["to"] or "").lower() == addr.lower() and c["value"] > 0]
