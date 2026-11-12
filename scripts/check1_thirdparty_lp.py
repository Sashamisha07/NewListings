"""check1: reconstruct third-party LP positions in new Uniswap v4 pools on Base and estimate their results.
READ-ONLY: HyperSync log queries + public RPC eth_call / eth_getTransactionReceipt. No transactions.

Target sets (from step 0):
  A: hooks == 0x0 and n_pos_modify_noncreator > 0 (pools_7d.csv)
  B: Clanker v4.1 hook 0xb429d62f... pools with non-creator positive ModifyLiquidity not in the init tx

Stages (each cached as a pickle in the scratchpad so reruns do not re-query):
  fetch_mods   : every ModifyLiquidity (pos/neg/zero) of target pools with log_index, sender, salt, tx.from, tx.to
  fetch_nft    : ERC721 Transfer of PositionManager for every tokenId (=salt) used by PositionManager in target pools
  fetch_pfee   : ProtocolFeeUpdated for target pools
  fetch_4337   : UserOperationEvent senders in Initialize txs sent to ERC-4337 EntryPoints (real creator identity)
  decimals     : decimals() via eth_call
  simulate     : per pool, replay mods + swaps in (block, log_index) order with a full tick map; per swap walk
                 the price path across initialized ticks, split the LP fee across segments by segment input,
                 and credit each open position fee * L_pos / L_segment.
Usage: python3 scripts/check1_thirdparty_lp.py [--sanity]
"""
import argparse, asyncio, glob, json, os, pickle, statistics, sys, time, urllib.request
from collections import defaultdict
from decimal import Decimal, getcontext
import pandas as pd

getcontext().prec = 80
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
OUT = os.path.join(ROOT, "data", "step0")
SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad"
CACHE = os.path.join(SCR, "check1")
SWAPS = os.path.join(SCR, "swaps7d")
HS = "https://base.hypersync.xyz"
RPC = "https://base-rpc.publicnode.com"
TOKEN = "proxy-injected"
PM = "0x498581ff718922c3f8e6a244956af099b2652b2b"
POSM = "0x7c5f5a4bbd8fd63184577525326123b519429bdc"
T_MOD = "0xf208f4912782fd25c7f114ca3723a2d5dd6f3bcc3ac8db5af63baa85f711d5ec"
T_XFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
T_UOP = "0x49628fd1471006c1482da88028e9ce4dbb080b815c9b0344d39e5a8e6ec1419f"  # UserOperationEvent (EntryPoint v0.6/v0.7)
ENTRYPOINTS = {"0x5ff137d4b0fdcd49dca30c7cf57e578a026d2789", "0x0000000071727de22e5e9d8baf0edac6f37da032"}
ZERO = "0x" + "0" * 40
WETH = "0x4200000000000000000000000000000000000006"
USDC = "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"
CLANKER_HOOK = "0xb429d62f8f3bffb98cdb9569533ea23bf0ba28cc"
HEAD_BLOCK = 56220009
HEAD_TS = 1794434377
ETH_USD = 2229.081663282932
Q96 = 2 ** 96
MIN_TICK, MAX_TICK = -887272, 887272

os.makedirs(CACHE, exist_ok=True)


def cached(name, fn):
    f = os.path.join(CACHE, name + ".pkl")
    if os.path.exists(f):
        return pickle.load(open(f, "rb"))
    v = fn()
    pickle.dump(v, open(f + ".tmp", "wb")); os.replace(f + ".tmp", f)
    return v


def keccak_hex(s):
    from Crypto.Hash import keccak
    k = keccak.new(digest_bits=256); k.update(s.encode()); return "0x" + k.hexdigest()


T_PFEE = keccak_hex("ProtocolFeeUpdated(bytes32,uint24)")


def sw(word):
    v = int(word, 16)
    return v - (1 << 256) if v >= 1 << 255 else v


def words(data):
    d = data[2:]
    return [d[i:i + 64] for i in range(0, len(d), 64)]


def rpc(m, p):
    for attempt in range(8):
        try:
            rq = urllib.request.Request(RPC, json.dumps({"jsonrpc": "2.0", "id": 1, "method": m, "params": p}).encode(),
                                        {"Content-Type": "application/json", "User-Agent": "python-rpc-client"})
            out = json.load(urllib.request.urlopen(rq, timeout=30))
            if "error" in out: raise RuntimeError(out["error"])
            return out["result"]
        except Exception:
            if attempt == 7: raise
            time.sleep(1 + 2 * attempt)


_last_req = [0.0]


def hs_pages(frm, to, address, topics, log_fields, tx_fields=(), block_fields=("NUMBER", "TIMESTAMP")):
    """HyperSync via the python client; to exclusive. Throttled to <= ~12 requests/min (limit 15/min)."""
    from hypersync import HypersyncClient, ClientConfig, Query, LogSelection, FieldSelection, LogField, BlockField, TransactionField

    async def run():
        cl = HypersyncClient(ClientConfig(url=HS, api_token=TOKEN))
        fs = FieldSelection(log=[getattr(LogField, f) for f in log_fields], block=[getattr(BlockField, f) for f in block_fields],
                            transaction=[getattr(TransactionField, f) for f in tx_fields])
        out, cur = [], frm
        while cur < to:
            q = Query(from_block=cur, to_block=to, logs=[LogSelection(address=address, topics=topics)], field_selection=fs)
            for attempt in range(40):
                w = _last_req[0] + 5.0 - time.time()
                if w > 0: await asyncio.sleep(w)
                _last_req[0] = time.time()
                try:
                    r = await cl.get(q); break
                except Exception as e:
                    if attempt == 39: raise
                    print("hypersync retry", attempt, str(e)[:120], file=sys.stderr)
                    await asyncio.sleep(min(10 + 5 * attempt, 60))
            txs = {t.hash: t for t in (r.data.transactions or [])}
            blks = {b.number: b for b in (r.data.blocks or [])}
            out.append((r.data.logs, txs, blks))
            print("  hs page", cur, "->", r.next_block, "logs", len(r.data.logs), file=sys.stderr)
            if r.next_block <= cur: raise RuntimeError("no progress")
            cur = r.next_block
        return out
    return asyncio.run(run())


def T(x):
    return int(x, 16) if isinstance(x, str) else int(x)


# ---------------------------------------------------------------- target pools
def load_targets():
    p = pd.read_csv(os.path.join(OUT, "pools_7d.csv"), dtype={"sqrtPriceX96": str})
    nc = pd.read_csv(os.path.join(OUT, "nonCreator_liquidity_7d.csv"))
    A = p[(p.hooks == ZERO) & (p.n_pos_modify_noncreator > 0)]
    ncB = nc[(nc.hooks == CLANKER_HOOK) & (nc.same_tx_as_initialize == 0)]
    B = p[p.pool_id.isin(ncB.pool_id)]
    A = A.assign(set="A"); B = B.assign(set="B")
    return pd.concat([A, B]).set_index("pool_id")


def fetch_mods(pools):
    ids = sorted(pools.index)
    start = int(pools.init_block.min())
    out = []
    for logs, txs, blks in hs_pages(start, HEAD_BLOCK + 1, [PM], [[T_MOD], ids],
                                    ["BLOCK_NUMBER", "LOG_INDEX", "TRANSACTION_HASH", "DATA", "TOPIC1", "TOPIC2"],
                                    tx_fields=("HASH", "FROM", "TO")):
        for l in logs:
            w = words(l.data)
            tx = txs.get(l.transaction_hash)
            out.append(dict(pool_id=l.topics[1].lower(), block=l.block_number, log_index=l.log_index, tx_hash=l.transaction_hash,
                            ts=T(blks[l.block_number].timestamp), sender="0x" + l.topics[2][-40:].lower(),
                            tickLower=sw(w[0]), tickUpper=sw(w[1]), liquidityDelta=sw(w[2]), salt="0x" + w[3],
                            tx_from=tx.from_.lower() if tx else None, tx_to=(tx.to or "").lower() if tx else None))
    return out


def fetch_nft(token_ids, start):
    out = []
    tids = sorted(token_ids)
    for i in range(0, len(tids), 500):
        part = ["0x" + "%064x" % t for t in tids[i:i + 500]]
        for logs, txs, blks in hs_pages(start, HEAD_BLOCK + 1, [POSM], [[T_XFER], [], [], part],
                                        ["BLOCK_NUMBER", "LOG_INDEX", "TRANSACTION_HASH", "TOPIC1", "TOPIC2", "TOPIC3"]):
            for l in logs:
                out.append(dict(block=l.block_number, log_index=l.log_index, tx_hash=l.transaction_hash, ts=T(blks[l.block_number].timestamp),
                                frm="0x" + l.topics[1][-40:].lower(), to="0x" + l.topics[2][-40:].lower(), token_id=int(l.topics[3], 16)))
    return out


def fetch_pfee(pools):
    out = []
    for logs, txs, blks in hs_pages(int(pools.init_block.min()), HEAD_BLOCK + 1, [PM], [[T_PFEE], sorted(pools.index)],
                                    ["BLOCK_NUMBER", "LOG_INDEX", "DATA", "TOPIC1"]):
        for l in logs:
            out.append(dict(pool_id=l.topics[1].lower(), block=l.block_number, log_index=l.log_index, protocolFee=int(l.data, 16)))
    return out


def fetch_4337(init_txs):
    out = {}
    for h in init_txs:
        rc = rpc("eth_getTransactionReceipt", [h])
        out[h] = sorted({"0x" + lg["topics"][2][-40:].lower() for lg in rc["logs"]
                         if lg["topics"] and lg["topics"][0] == T_UOP and lg["address"].lower() in ENTRYPOINTS})
    return out


def fetch_decimals(tokens):
    out = {}
    for t in tokens:
        if t == ZERO: out[t] = 18; continue
        out[t] = int(rpc("eth_call", [{"to": t, "data": "0x313ce567"}, "latest"]), 16)
    return out
