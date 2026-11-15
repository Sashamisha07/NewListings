"""Подключение к сети: JSON-RPC клиент, декодирование логов Uniswap v4, чтение состояния (StateView, курс ETH/USD).

Отправка транзакций (eth_sendRawTransaction / eth_sendTransaction) разрешена только на локальный узел
(127.0.0.1 / localhost). Для сети — только с объектом LiveAuthorization, который создаёт cli live после
флага --live, ввода фразы подтверждения и наличия ключа в окружении.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

import requests
from eth_abi.abi import decode, encode
from eth_utils.crypto import keccak

from .config import Config
from .model import FundingTx, LiquidityModified, PoolInitialized, PoolKey, Pos, Swapped, TxRef
from .throttle import Throttle, parse_retry_after

log = logging.getLogger(__name__)

SEND_METHODS = {"eth_sendRawTransaction", "eth_sendTransaction"}
LOCAL_HOSTS = {"127.0.0.1", "localhost"}
RETRY_STATUS = {403, 429}  # плюс все 5xx


class RpcError(Exception):
    def __init__(self, method: str, error: Any) -> None:
        super().__init__(f"{method}: {error}")
        self.error = error

    @property
    def data(self) -> str | None:
        e = self.error
        if isinstance(e, dict):
            d = e.get("data")
            if isinstance(d, str):
                return d
            if isinstance(d, dict) and isinstance(d.get("data"), str):
                return str(d["data"])
        return None


@dataclass(frozen=True)
class LiveAuthorization:
    """Маркер явного разрешения на отправку транзакций в сеть (создаётся только cli live)."""

    confirmed_phrase: str


def is_local(url: str) -> bool:
    return (urlparse(url).hostname or "") in LOCAL_HOSTS


class RpcFailure(RuntimeError):
    """Запрос не удался после всех попыток (429/5xx/таймаут/сеть): ошибка временная, вызывающий решает, что делать."""


class RpcClient:
    def __init__(self, url: str, user_agent: str = "nlbot", retries: int = 6, timeout: float = 120.0,
                 live: LiveAuthorization | None = None, throttle: Throttle | None = None) -> None:
        self.url = url
        self.retries = retries
        self.timeout = timeout
        self.live = live
        self.throttle = throttle or Throttle()
        self.retried = 0  # повторные попытки за всё время (для heartbeat)
        self.s = requests.Session()
        self.s.headers.update({"Content-Type": "application/json", "User-Agent": user_agent})

    def call(self, method: str, params: list[Any] | None = None) -> Any:
        if method in SEND_METHODS and not is_local(self.url) and self.live is None:
            raise PermissionError(f"{method} to non-local RPC {self.url} is forbidden without LiveAuthorization")
        body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params or []}
        last: Exception | None = None
        for attempt in range(self.retries):
            self.throttle.wait()
            retry_after: float | None = None
            try:
                r = self.s.post(self.url, json=body, timeout=self.timeout)
                if r.status_code in RETRY_STATUS or r.status_code >= 500:
                    retry_after = parse_retry_after(r.headers.get("Retry-After"))
                    raise requests.HTTPError(f"HTTP {r.status_code}")
                j = r.json()
            except (requests.RequestException, ValueError) as e:
                last = e
                if attempt + 1 < self.retries:
                    self.retried += 1
                    d = self.throttle.backoff(attempt, retry_after)
                    log.debug("rpc %s attempt %d failed (%s), pause %.1f s", method, attempt + 1, e, d)
                continue
            if "error" in j:
                raise RpcError(method, j["error"])
            return j["result"]
        raise RpcFailure(f"rpc {method} failed after {self.retries} attempts: {last}")


def selector(sig: str) -> bytes:
    return bytes(keccak(text=sig))[:4]


def eth_call(rpc: RpcClient, to: str, data: bytes, block: str = "latest", sender: str | None = None) -> bytes:
    tx: dict[str, str] = {"to": to, "data": "0x" + data.hex()}
    if sender:
        tx["from"] = sender
    return bytes.fromhex(str(rpc.call("eth_call", [tx, block]))[2:])


def _addr(topic: str) -> str:
    return "0x" + topic[-40:].lower()


class LogDecoder:
    """Логи PoolManager (формат JSON-RPC: topics[], data) -> события модели."""

    def __init__(self, cfg: Config) -> None:
        self.t = cfg.topics
        self.pm = cfg.contracts.pool_manager

    def decode(self, lg: dict[str, Any], tx: TxRef) -> PoolInitialized | LiquidityModified | Swapped | None:
        if str(lg["address"]).lower() != self.pm:
            return None
        topics = [str(x).lower() for x in lg["topics"]]
        pos = Pos(int(lg["blockNumber"]), int(lg["transactionIndex"]), int(lg["logIndex"]))
        data = bytes.fromhex(str(lg["data"])[2:])
        t0, pid = topics[0], topics[1]
        if t0 == self.t.initialize:
            fee, ts, hooks, sp, tick = decode(["uint24", "int24", "address", "uint160", "int24"], data)
            key = PoolKey(_addr(topics[2]), _addr(topics[3]), int(fee), int(ts), str(hooks).lower())
            return PoolInitialized(pos, tx, pid, key, int(sp), int(tick))
        if t0 == self.t.modify_liquidity:
            tl, tu, dl, _salt = decode(["int24", "int24", "int256", "bytes32"], data)
            return LiquidityModified(pos, tx, pid, _addr(topics[2]), int(tl), int(tu), int(dl))
        if t0 == self.t.swap:
            a0, a1, sp, liq, tick, fee = decode(["int128", "int128", "uint160", "uint128", "int24", "uint24"], data)
            return Swapped(pos, tx, pid, _addr(topics[2]), int(a0), int(a1), int(sp), int(liq), int(tick), int(fee))
        return None


def get_logs(rpc: RpcClient, flt: dict[str, Any], lo: int, hi: int, chunk: int) -> list[dict[str, Any]]:
    """eth_getLogs по [lo, hi] кусками по chunk блоков (лимит диапазона у провайдеров)."""
    out: list[dict[str, Any]] = []
    for a in range(lo, hi + 1, chunk):
        out += rpc.call("eth_getLogs", [{**flt, "fromBlock": hex(a), "toBlock": hex(min(hi, a + chunk - 1))}])
    return out


def normalize_log(lg: dict[str, Any]) -> dict[str, Any]:
    """Лог JSON-RPC (hex-поля) -> поля blockNumber/transactionIndex/logIndex как int (формат LogDecoder)."""
    return {**lg, "blockNumber": int(lg["blockNumber"], 16), "transactionIndex": int(lg["transactionIndex"], 16),
            "logIndex": int(lg["logIndex"], 16)}


def funding_from_tx(tx: dict[str, Any]) -> FundingTx:
    """Транзакция (формат JSON-RPC) -> FundingTx (log_index = -1: раньше логов этой же tx)."""
    ref = TxRef(str(tx["hash"]).lower(), str(tx["from"]).lower(), str(tx.get("to") or "").lower())
    return FundingTx(Pos(int(tx["blockNumber"]), int(tx["transactionIndex"]), -1), ref, str(tx["input"]))


class ChainState:
    """Чтение состояния v4 через StateView и Quoter (на любом узле: сеть или форк)."""

    KEY_T = "(address,address,uint24,int24,address)"

    def __init__(self, rpc: RpcClient, cfg: Config) -> None:
        self.rpc = rpc
        self.c = cfg.contracts
        self.ref = cfg.reference

    def slot0(self, pool_id: str, block: str = "latest") -> tuple[int, int]:
        r = eth_call(self.rpc, self.c.state_view, selector("getSlot0(bytes32)") + bytes.fromhex(pool_id[2:]), block)
        sp, tick, _pf, _lp = decode(["uint160", "int24", "uint24", "uint24"], r)
        return int(sp), int(tick)

    def liquidity(self, pool_id: str, block: str = "latest") -> int:
        r = eth_call(self.rpc, self.c.state_view, selector("getLiquidity(bytes32)") + bytes.fromhex(pool_id[2:]), block)
        return int(decode(["uint128"], r)[0])

    def eth_usd(self, block: str = "latest") -> float:
        sp, _ = self.slot0(self.ref.eth_usd_pool_id, block)
        return float((sp / 2**96) ** 2 * 10**self.ref.eth_usd_decimals_shift)

    def quote_exact_in(self, key: PoolKey, zero_for_one: bool, amount: int, block: str = "latest") -> int | None:
        t = f"({self.KEY_T},bool,uint128,bytes)"
        data = selector(f"quoteExactInputSingle({t})") + encode([t], [(key.as_tuple(), zero_for_one, amount, b"")])
        try:
            r = eth_call(self.rpc, self.c.quoter, data, block)
        except RpcError:
            return None
        return int(decode(["uint256", "uint256"], r)[0])

    def erc20_balance(self, token: str, who: str) -> int:
        r = eth_call(self.rpc, token, selector("balanceOf(address)") + encode(["address"], [who]))
        return int(decode(["uint256"], r)[0])

    def decimals(self, token: str) -> int:
        return int(decode(["uint8"], eth_call(self.rpc, token, selector("decimals()")))[0])

    def eth_balance(self, who: str, block: str = "latest") -> int:
        return int(str(self.rpc.call("eth_getBalance", [who, block])), 16)

    def l1_fee(self, raw_tx: bytes) -> int:
        """L1-комиссия Base для подписанной транзакции (GasPriceOracle.getL1Fee)."""
        r = eth_call(self.rpc, self.c.gas_price_oracle, selector("getL1Fee(bytes)") + encode(["bytes"], [raw_tx]))
        return int(decode(["uint256"], r)[0])

    def header(self, block: str = "latest") -> dict[str, Any]:
        b = self.rpc.call("eth_getBlockByNumber", [block, False])
        return {"number": int(b["number"], 16), "timestamp": int(b["timestamp"], 16), "base_fee": int(b.get("baseFeePerGas") or "0x0", 16)}
