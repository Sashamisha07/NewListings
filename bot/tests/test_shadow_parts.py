"""Части shadow без сети: снятие ликвидности, описание пула для sim, дозаполнение пропусков feed, детектор
в нестрогом режиме, «готово к отправке» с поддельным RPC (подпись есть, отправки нет)."""

from __future__ import annotations

import threading
from typing import Any

import pytest
from eth_abi.abi import encode

from nlbot.chain import ChainState, RpcClient
from nlbot.config import Config
from nlbot.detector import Detector
from nlbot.executor import DryBackend, SignedTx
from nlbot.feed import LiveFeed
from nlbot.hypo import liquidity_removals, sim_pool_dict
from nlbot.model import LiquidityModified, OperatorPool, Pos, TxRef
from nlbot.readiness import ReadyProbe
from nlbot.strategy import load_strategy

from .test_detector import CREATOR, funding, init, mint, swap

NOTE = lambda *a, **k: None  # noqa: E731


def operator_pool(cfg: Config) -> OperatorPool:
    det = Detector(load_strategy(cfg))
    ini = init(cfg, 10)
    for ev in (funding(cfg, 5, [CREATOR]), ini, mint(ini)):
        det.on_event(ev)
    return det.pools[ini.pool_id]


def mod(block: int, delta: int) -> LiquidityModified:
    return LiquidityModified(Pos(block, 0, 0), TxRef(f"0x{block}", "", ""), "0xp", "0xs", 0, 10, delta)


def test_liquidity_removals_window_is_entry_to_exit_exclusive() -> None:
    mods = [mod(99, -5), mod(100, -1), mod(110, 7), mod(119, -2), mod(120, -3)]
    assert [m.pos.block for m in liquidity_removals(mods, 100, 120)] == [100, 119]  # блок X — уже после продажи
    assert [m.pos.block for m in liquidity_removals(mods, 91, 100)] == [99]  # до входа
    assert liquidity_removals([mod(105, 10**20)], 100, 120) == []


def test_sim_pool_dict_orientation(cfg: Config) -> None:
    pool = operator_pool(cfg)
    d = sim_pool_dict(pool, 1_700_000_000, 9)
    assert d["currency0"] == pool.quote and d["decimals0"] == 18 and d["decimals1"] == 9
    assert d["quote"] == "ETH" and d["group"] == "no_hook" and d["block"] == 10 and d["sqrtPriceX96"] == pool.init.sqrt_price_x96


def test_detector_lenient_order_and_prune(cfg: Config) -> None:
    det = Detector(load_strategy(cfg), strict=False)
    ini = init(cfg, 10)
    det.on_event(ini)
    det.on_event(mint(ini))
    det.on_event(swap(cfg, 20, idx=1))
    det.on_event(init(cfg, 19, pool="0x" + "22" * 32))  # пришло позже события блока 20
    assert det.stats.out_of_order == 1 and len(det.pending) == 1
    assert det.prune(19) == 0 and det.prune(20) == 1 and det.pending == {}
    with pytest.raises(ValueError):
        strict = Detector(load_strategy(cfg))
        strict.on_event(swap(cfg, 20))
        strict.on_event(swap(cfg, 19))


class FakeRpc:
    def __init__(self, handler: Any) -> None:
        self.handler = handler
        self.calls: list[tuple[str, Any]] = []
        self.url = "https://example.invalid"

    def call(self, method: str, params: list[Any] | None = None) -> Any:
        self.calls.append((method, params))
        return self.handler(method, params or [])


def rpc_log(block: int, idx: int) -> dict[str, Any]:
    return {"blockNumber": hex(block), "logIndex": hex(idx), "transactionIndex": "0x0", "transactionHash": "0x" + "ab" * 32}


def test_feed_gap_fill_and_dedupe(cfg: Config) -> None:
    def h(method: str, params: list[Any]) -> Any:
        f = params[0]
        lo, hi = int(f["fromBlock"], 16), int(f["toBlock"], 16)
        return [rpc_log(b, 1) for b in range(lo, hi + 1)]

    rpc = FakeRpc(h)
    feed = LiveFeed(cfg.shadow, "ua", rpc, {"x": {"address": "0x1"}}, threading.Event(), NOTE)  # type: ignore[arg-type]
    assert list(feed._advance(100)) == [] and feed.cursor == 100
    assert list(feed._advance(101)) == []  # следующий блок — без пропуска
    got = list(feed._advance(105))  # пропуск: дозаполнение с курсора 101 по 104
    assert [(it.block, it.channel) for it in got] == [(101, "gap"), (102, "gap"), (103, "gap"), (104, "gap")]
    assert feed.cursor == 105 and feed.stats.gaps == 1 and feed.stats.gap_blocks == 4
    assert not feed._fresh(rpc_log(103, 1)) and feed._fresh(rpc_log(105, 1)) and not feed._fresh(rpc_log(105, 1))


def test_ready_probe_signs_without_sending(cfg: Config) -> None:
    def h(method: str, params: list[Any]) -> Any:
        if method == "eth_call":
            return "0x" + encode(["uint256", "uint256"], [12345 * 10**18, 100000]).hex()
        if method == "eth_estimateGas":
            assert params[2][params[0]["from"]]["balance"] == hex(cfg.shadow.signer_balance_wei)
            return hex(150_000)
        raise AssertionError(method)

    rpc = FakeRpc(h)
    r = ReadyProbe(cfg, rpc, ChainState(rpc, cfg)).run(operator_pool(cfg), 10**15, 10**7, 1_700_000_000)  # type: ignore[arg-type]
    assert r.quote_out == 12345 * 10**18 and r.est_gas == 150_000 and r.est_status == "ok"
    assert r.signed_bytes > 0 and r.buy_hash.startswith("0x") and r.quoted_ms <= r.estimated_ms <= r.signed_ms
    assert [m for m, _ in rpc.calls] == ["eth_call", "eth_estimateGas"]  # ни nonce, ни отправки
    with pytest.raises(PermissionError):
        DryBackend(RpcClient("https://example.invalid")).send(SignedTx("buy", 0, b"", "0x", "0x", 0, 0))


def test_feed_ws_loop_ends_on_close_or_silence(cfg: Config) -> None:
    from dataclasses import replace
    from queue import Queue

    from nlbot.wsrpc import WsMsg

    feed = LiveFeed(replace(cfg.shadow, head_stale_s=0.05), "ua", FakeRpc(lambda m, p: []), {}, threading.Event(), NOTE)  # type: ignore[arg-type]
    q: Queue[WsMsg] = Queue()
    q.put(WsMsg("heads", 1.0, {"number": hex(7), "timestamp": "0x1"}))
    q.put(WsMsg("liq", 2.0, {**rpc_log(7, 3), "removed": True}))
    q.put(WsMsg("liq", 3.0, rpc_log(7, 4)))
    q.put(WsMsg("closed", 4.0, {"reason": "eof"}))
    got = list(feed._ws_loop(q))
    assert [(it.kind, it.block, it.recv_ms) for it in got] == [("head", 7, 1.0), ("log", 7, 3.0)]  # removed=true отброшен
    assert list(feed._ws_loop(q)) == []  # тишина дольше head_stale_s -> выход на переподключение
