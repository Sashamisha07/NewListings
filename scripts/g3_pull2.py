"""G3 pull 2 (READ-ONLY, HyperSync): FeesManager Release logs of Doppler initializers/Rehype in the window (who received fees from collectFees),
and Airlock Migrate logs over the whole chain history (sanity check that 0 migrations in window is not a selection error)."""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import census_7d as C
from g3_lib import G3, k256
from g3_pull import B0, B1, T_MIGRATE
T_REL = "0x" + k256(b"Release(bytes32,address,uint256,uint256)")
def pull(frm, to, logsel, name):
    fields = {"log": ["block_number", "log_index", "transaction_hash", "address", "topic0", "topic1", "topic2", "data"],
              "transaction": ["hash", "from", "to", "input"], "block": ["number", "timestamp"]}
    out, cur, n = [], frm, 0
    while cur < to:
        j = C.hs_query({"from_block": cur, "to_block": to, "logs": logsel, "field_selection": fields}, "g3b"); n += 1
        for d in j["data"]:
            txs = {t["hash"]: t for t in d.get("transactions", []) or []}
            for l in d.get("logs", []) or []:
                t = txs.get(l["transaction_hash"], {}); l["tx_from"] = t.get("from"); l["tx_to"] = t.get("to"); l["tx_sig"] = (t.get("input") or "")[:10]; out.append(l)
        cur = j["next_block"]
    json.dump(out, open(G3 + f"/{name}.json", "w")); print(name, "requests", n, "logs", len(out))
pull(B0, B1, [{"address": ["0xbdf938149ac6a781f94faa0ed45e6a0e984c6544", "0xd59ce43e53d69f190e15d9822fb4540dccc91178", "0x9982538f41f2ae29ddb9d3d9307010052984fdbb"], "topics": [[T_REL]]}], "release")
pull(0, B1, [{"address": ["0x660eaaedebc968f8f3694354fa8ec0b4c5ba8d12"], "topics": [[T_MIGRATE]]}], "migrate_alltime")
