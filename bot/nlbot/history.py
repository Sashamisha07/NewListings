"""Исторические данные для replay: HyperSync (JSON API), кэш ответов в игнорируемой папке.

Только чтение. Лимит HyperSync 15 запросов/мин — минимальный интервал между запросами из конфига.
"""

from __future__ import annotations

import hashlib
import json
import logging
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import requests

from .chain import LogDecoder, funding_from_tx
from .config import Config
from .model import Event, FundingTx, TxRef

log = logging.getLogger(__name__)

LOG_FIELDS = ["block_number", "transaction_index", "log_index", "transaction_hash", "address", "topic0", "topic1", "topic2",
              "topic3", "data"]
TX_FIELDS = ["block_number", "transaction_index", "hash", "from", "to", "value", "input", "status"]
REPLAY_TX_FIELDS = TX_FIELDS + ["gas", "type", "nonce"]


@dataclass(frozen=True)
class HistTx:
    """Историческая транзакция для переигрывания на форке."""

    block: int
    tx_index: int
    hash: str
    sender: str
    to: str
    value: int
    input: str
    gas: int
    type: int
    status: int


def _hex_int(v: Any) -> int:
    if v is None:
        return 0
    if isinstance(v, int):
        return v
    s = str(v)
    return int(s, 16) if s.startswith("0x") else int(s)


def _rpc_log(lg: dict[str, Any]) -> dict[str, Any]:
    topics = [lg[k] for k in ("topic0", "topic1", "topic2", "topic3") if lg.get(k)]
    return {"address": lg["address"], "topics": topics, "data": lg.get("data") or "0x", "blockNumber": lg["block_number"],
            "transactionIndex": lg["transaction_index"], "logIndex": lg["log_index"], "transactionHash": lg["transaction_hash"]}


class HyperSync:
    _lock = threading.Lock()
    _next_slot = 0.0

    def __init__(self, cfg: Config) -> None:
        self.url = cfg.network.hypersync_url.rstrip("/") + "/query"
        self.interval = cfg.network.hypersync_min_interval_s
        self.cache = cfg.replay.cache_dir / "hypersync"
        self.cache.mkdir(parents=True, exist_ok=True)
        self.s = requests.Session()
        self.s.headers.update({"Authorization": "Bearer " + cfg.network.hypersync_token, "User-Agent": "nlbot-replay"})
        self.requests_made = 0

    def _throttle(self) -> None:
        with HyperSync._lock:
            now = time.time()
            slot = max(now, HyperSync._next_slot)
            HyperSync._next_slot = slot + self.interval
        if slot > now:
            time.sleep(slot - now)

    def _post(self, q: dict[str, Any]) -> dict[str, Any]:
        for attempt in range(8):
            self._throttle()
            try:
                r = self.s.post(self.url, json=q, timeout=180)
                self.requests_made += 1
                if r.status_code == 200:
                    out: dict[str, Any] = r.json()
                    return out
                log.warning("hypersync HTTP %s, retry", r.status_code)
            except requests.RequestException as e:
                log.warning("hypersync %s, retry", e)
            time.sleep(15 + 10 * attempt)
        raise RuntimeError("hypersync failed")

    def query(self, q: dict[str, Any], cache: bool = True) -> dict[str, list[dict[str, Any]]]:
        """Запрос с пагинацией до to_block (исключительно) и кэшем по содержимому запроса (cache=False — без кэша)."""
        key = hashlib.sha256(json.dumps(q, sort_keys=True).encode()).hexdigest()[:24]
        p: Path = self.cache / f"{key}.json"
        if cache and p.exists():
            cached: dict[str, list[dict[str, Any]]] = json.loads(p.read_text())
            return cached
        res: dict[str, list[dict[str, Any]]] = {"logs": [], "transactions": [], "blocks": []}
        qq = json.loads(json.dumps(q))
        while True:
            r = self._post(qq)
            for d in r.get("data", []):
                for k in res:
                    res[k] += d.get(k) or []
            nb = r.get("next_block")
            if nb is None or nb >= qq["to_block"]:
                break
            qq["from_block"] = nb
        if cache:
            p.write_text(json.dumps(res))
        return res


class History:
    """События окна блоков в формате модели (для детектора) и транзакции пула (для переигрывания)."""

    def __init__(self, cfg: Config, hs: HyperSync | None = None) -> None:
        self.cfg = cfg
        self.hs = hs or HyperSync(cfg)
        self.dec = LogDecoder(cfg)

    def funding(self, contracts: list[str], from_block: int, to_block: int, cache: bool = True) -> list[FundingTx]:
        q = {"from_block": from_block, "to_block": to_block, "transactions": [{"to": contracts}],
             "field_selection": {"transaction": TX_FIELDS}}
        txs = self.hs.query(q, cache)["transactions"]
        out = []
        for t in txs:
            if _hex_int(t.get("status")) != 1:
                continue
            out.append(funding_from_tx({"hash": t["hash"], "from": t["from"], "to": t.get("to"), "blockNumber": t["block_number"],
                                        "transactionIndex": t["transaction_index"], "input": t.get("input") or "0x"}))
        return sorted(out, key=lambda f: f.pos)

    def window(self, from_block: int, to_block: int, routers: list[str]) -> tuple[list[Event], dict[int, int]]:
        """Initialize и ModifyLiquidity всех пулов + свопы с Swap.sender в routers; -> (события, {блок: timestamp})."""
        pm, t = self.cfg.contracts.pool_manager, self.cfg.topics
        q = {"from_block": from_block, "to_block": to_block,
             "logs": [{"address": [pm], "topics": [[t.initialize]]}, {"address": [pm], "topics": [[t.modify_liquidity]]},
                      {"address": [pm], "topics": [[t.swap], [], ["0x" + "0" * 24 + r[2:] for r in routers]]}],
             "field_selection": {"block": ["number", "timestamp"], "log": LOG_FIELDS, "transaction": TX_FIELDS}}
        res = self.hs.query(q)
        txs = {str(x["hash"]).lower(): x for x in res["transactions"]}
        events: list[Event] = []
        for lg in res["logs"]:
            tx = txs.get(str(lg["transaction_hash"]).lower())
            if tx is None:
                raise RuntimeError(f"no tx for log {lg['transaction_hash']}")
            ref = TxRef(str(tx["hash"]).lower(), str(tx["from"]).lower(), str(tx.get("to") or "").lower())
            ev = self.dec.decode(_rpc_log(lg), ref)
            if ev is not None:
                events.append(ev)
        ts = {int(b["number"]): _hex_int(b["timestamp"]) for b in res["blocks"]}
        return sorted(events, key=lambda e: e.pos), ts

    def pool_txs(self, pool_id: str, token: str, from_block: int, to_block: int) -> tuple[list[HistTx], dict[int, int]]:
        """Транзакции блоков [from, to), касающиеся пула: логи PoolManager с topic1 = pool_id или логи токена."""
        pm = self.cfg.contracts.pool_manager
        q = {"from_block": from_block, "to_block": to_block, "include_all_blocks": True,
             "logs": [{"address": [pm], "topics": [[], [pool_id]]}, {"address": [token]}],
             "field_selection": {"block": ["number", "timestamp"], "log": LOG_FIELDS, "transaction": REPLAY_TX_FIELDS}}
        res = self.hs.query(q)
        out = {}
        for t in res["transactions"]:
            h = str(t["hash"]).lower()
            out[h] = HistTx(int(t["block_number"]), int(t["transaction_index"]), h, str(t["from"]).lower(),
                            str(t.get("to") or "").lower(), _hex_int(t.get("value")), t.get("input") or "0x", _hex_int(t.get("gas")),
                            _hex_int(t.get("type")), _hex_int(t.get("status")))
        ts = {int(b["number"]): _hex_int(b["timestamp"]) for b in res["blocks"]}
        return sorted(out.values(), key=lambda x: (x.block, x.tx_index)), ts
