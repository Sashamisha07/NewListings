"""G3 practice pull (READ-ONLY): HyperSync, Base, window 2026-10-12..2026-11-11 UTC (blocks 52486927..55824121, from data/step1/summary.json).
1) direct transactions to permissionless functions (selection by tx.to + sighash);
2) logs: ZoraLimitOrderBook.LimitOrderFilled, Airlock.Migrate, Clanker locker FeesSwapped is NOT pulled (emitted on almost every Clanker swap; hook-path conversion swaps are taken from local step1 swaps with sender = locker).
Output: scratchpad/g3/pull_{txs,logs,blocks}.json"""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import census_7d as C
from g3_lib import G3, sel, k256
B0, B1 = 52486927, 55824122
FUNCS = {  # address -> list of signatures (only permissionless ones, see docs/g3_functions.md)
 "0xffa37784d619f228d8b379d287a4d7282e500762": ["collectRewards(address)"],
 "0xb429d62f8f3bffb98cdb9569533ea23bf0ba28cc": ["mevModuleOperational(bytes32)", "initializePoolOpen(address,address,int24,int24,bytes)"],
 "0xf3622742b1e446d92e45e22923ef11c2fcd55d68": ["claim(address,address)"],
 "0x660eaaedebc968f8f3694354fa8ec0b4c5ba8d12": ["migrate(address)"],
 "0xbdf938149ac6a781f94faa0ed45e6a0e984c6544": ["collectFees(bytes32)", "graduate(address)"],
 "0xd59ce43e53d69f190e15d9822fb4540dccc91178": ["collectFees(bytes32)"],
 "0x9982538f41f2ae29ddb9d3d9307010052984fdbb": ["collectFees(address)", "collectFees(bytes32)"],
 "0x7777777c783bad88dacaf9a19e04238341e4497b": ["fill((address,address,uint24,int24,address),bool,int24,int24,uint256,address)",
                                                "fill(((address,address,uint24,int24,address),bool,bytes32[])[],address)"],
}
T_FILLED = "0x" + k256(b"LimitOrderFilled(address,address,address,uint128,uint128,address,uint128,bytes32,int24,bytes32)")
T_MIGRATE = "0x" + k256(b"Migrate(address,address)")
def main():
    txsel = [{"to": [a], "sighash": ["0x" + sel(s) for s in sigs]} for a, sigs in FUNCS.items()]
    logsel = [{"address": ["0x7777777c783bad88dacaf9a19e04238341e4497b"], "topics": [[T_FILLED]]},
              {"address": ["0x660eaaedebc968f8f3694354fa8ec0b4c5ba8d12"], "topics": [[T_MIGRATE]]}]
    fields = {"transaction": ["block_number", "transaction_index", "hash", "from", "to", "input", "gas_used", "effective_gas_price", "l1_fee", "status"],
              "log": ["block_number", "log_index", "transaction_hash", "address", "topic0", "topic1", "topic2", "topic3", "data"],
              "block": ["number", "timestamp"]}
    txs, logs, blocks, cur, nreq = [], [], {}, B0, 0
    while cur < B1:
        j = C.hs_query({"from_block": cur, "to_block": B1, "transactions": txsel, "logs": logsel, "field_selection": fields}, "g3"); nreq += 1
        for d in j["data"]:
            txs += d.get("transactions", []) or []; logs += d.get("logs", []) or []
            for b in d.get("blocks", []) or []: blocks[int(b["number"], 16) if isinstance(b["number"], str) else b["number"]] = b["timestamp"]
        assert j["next_block"] > cur; cur = j["next_block"]
        print("req", nreq, "next", cur, "txs", len(txs), "logs", len(logs), flush=True)
    json.dump(txs, open(G3 + "/pull_txs.json", "w")); json.dump(logs, open(G3 + "/pull_logs.json", "w")); json.dump(blocks, open(G3 + "/pull_blocks.json", "w"))
    print("done requests", nreq, "txs", len(txs), "logs", len(logs), "blocks", len(blocks))
if __name__ == "__main__": main()
