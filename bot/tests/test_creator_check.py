"""Пропуск пулов в live (без сети): выплата создателю позже/раньше обновления реестра, проверка создателя по требованию на
покупке кластера, Initialize, не доставленный WS (поиск по pool id и сверка logs), и что лишние пулы не принимаются.

Живой путь прогоняется тем же циклом Shadow.loop, что у run_live: заголовки и логи в формате JSON-RPC, часы подменены
(модельное время), реестр выплат — фейковый History: отдаёт выплаты строго из запрошенного диапазона блоков, т. е. «на момент».
"""

from __future__ import annotations

import threading
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from queue import Queue
from typing import Any

import pytest
from eth_abi.abi import encode

from nlbot.config import Config
from nlbot.detector import Detector
from nlbot.feed import FeedItem, FeedStats, LiveFeed
from nlbot.journal import Journal
from nlbot.logaudit import LogAudit
from nlbot.model import FundingTx, Signal
from nlbot.shadow import Shadow
from nlbot.strategy import load_strategy
from nlbot.wsrpc import WsMsg

from .test_detector import CREATOR, MAX_TICK, POOL, TOKEN, funding, init, mint, swap
from .test_shadow_parts import FakeRpc

INIT_TX, SWAP_TX = "0x" + "a1" * 32, "0x" + "b2" * 32
T0 = 1_800_000_000.0  # метка блока 0 модельного времени, блок 0,2 с


def topic(a: str) -> str:
    return "0x" + "0" * 24 + a[2:]


def logs_of_pool(cfg: Config, block: int) -> list[dict[str, Any]]:
    """Initialize + mint в одной tx (блок block) — шаблон фермы."""
    t, pm = cfg.topics, cfg.contracts.pool_manager
    base = {"address": pm, "blockNumber": hex(block), "transactionIndex": "0x3", "transactionHash": INIT_TX, "removed": False}
    ini = {**base, "logIndex": "0x1", "topics": [t.initialize, POOL, topic("0x" + "00" * 20), topic(TOKEN)],
           "data": "0x" + encode(["uint24", "int24", "address", "uint160", "int24"], [100, 1, "0x" + "00" * 20, 2**96, 191147]).hex()}
    liq = {**base, "logIndex": "0x2", "topics": [t.modify_liquidity, POOL, topic(cfg.contracts.position_manager)],
           "data": "0x" + encode(["int24", "int24", "int256", "bytes32"], [191147, MAX_TICK, 10**22, b"\0" * 32]).hex()}
    return [ini, liq]


def swap_log(cfg: Config, block: int) -> dict[str, Any]:
    data = encode(["int128", "int128", "uint160", "uint128", "int24", "uint24"], [-10**16, 10**20, 2**96, 10**22, 191200, 100])
    return {"address": cfg.contracts.pool_manager, "blockNumber": hex(block), "transactionIndex": "0x5", "logIndex": "0x9",
            "transactionHash": SWAP_TX, "topics": [cfg.topics.swap, POOL, topic(cfg.strategy["farm_swap_sender"])],
            "data": "0x" + data.hex(), "removed": False}


class Rpc(FakeRpc):
    retried = 0


class Hist:
    """Реестр выплат «на момент»: только выплаты с блоком в [lo, hi)."""

    def __init__(self, payouts: list[FundingTx]) -> None:
        self.payouts, self.calls = payouts, []  # type: list[FundingTx], list[tuple[int, int]]

    def funding(self, contracts: list[str], lo: int, hi: int, cache: bool = True) -> list[FundingTx]:
        self.calls.append((lo, hi))
        return [p for p in self.payouts if lo <= p.pos.block < hi]


class Clock:
    def __init__(self) -> None:
        self.t = T0

    def __call__(self) -> float:
        return self.t


class ListFeed:
    def __init__(self, items: list[FeedItem], clock: Clock) -> None:
        self.items_, self.clock, self.stats = items, clock, FeedStats(channel="test")

    def items(self) -> Iterator[FeedItem]:
        for it in self.items_:
            if it.kind == "head":
                self.clock.t = T0 + it.block * 0.2
            yield it


def stream(cfg: Config, lo: int, hi: int, extra: dict[int, list[dict[str, Any]]]) -> list[FeedItem]:
    out = []
    for n in range(lo, hi + 1):
        out.append(FeedItem("head", 1.0, {"number": hex(n), "timestamp": hex(int(T0 + n * 0.2)), "baseFeePerGas": "0x1"}, "ws"))
        out += [FeedItem("log", 1.0, lg, "ws") for lg in extra.get(n, [])]
    return out


def rpc_handler(cfg: Config, chain_logs: list[dict[str, Any]]) -> Any:
    s = cfg.strategy

    def h(method: str, params: list[Any]) -> Any:
        if method == "eth_getTransactionByHash":
            return ({"from": CREATOR, "to": cfg.contracts.position_manager} if params[0] == INIT_TX
                    else {"from": s["cluster"][0], "to": s["farm_router"]})
        if method == "eth_getLogs":
            f = params[0]
            lo, hi = int(f["fromBlock"], 16), int(f["toBlock"], 16)
            return [lg for lg in chain_logs if lo <= int(lg["blockNumber"], 16) <= hi and lg["topics"][0] == f["topics"][0]
                    and lg["topics"][1] == f["topics"][1]]
        raise AssertionError(method)
    return h


def live_run(cfg: Config, tmp_path: Path, payout_block: int, registry_at: int, items: list[FeedItem], chain_logs: list[dict[str, Any]],
             t_last_refresh_block: int, start_block: int = 1, gated: bool = True) -> tuple[Shadow, list[Signal], Hist]:
    """Состояние live в момент старта: реестр дочитан до registry_at, последнее чтение — на блоке t_last_refresh_block."""
    sd = Shadow(replace(cfg, shadow=replace(cfg.shadow, sim=False)), Journal(tmp_path / "j.sqlite"), threading.Event())
    hist = Hist([funding(cfg, payout_block, [CREATOR])])
    clock = Clock()
    sd.hist, sd.clock, sd.rpc = hist, clock, Rpc(rpc_handler(cfg, chain_logs))  # type: ignore[assignment]
    sigs: list[Signal] = []
    sd._on_signal = lambda sig, *a: sigs.append(sig)  # type: ignore[method-assign]
    sd.run_id = sd.j.insert("runs", mode="shadow", source="live", started_ts=1.0)  # как _start, без SNTP (сеть)
    sd.start_block, sd.funded_to, sd.checks.gated = start_block, 1, gated
    clock.t = T0 + t_last_refresh_block * 0.2
    sd._refresh_funding(registry_at, cache=False)
    feed = ListFeed(items, clock)
    sd._finish(sd.loop(feed), feed.stats)
    return sd, sigs, hist


@pytest.fixture
def pool_logs(cfg: Config) -> list[dict[str, Any]]:
    return logs_of_pool(cfg, 1000)


def test_payout_after_last_refresh_and_ondemand_gated_is_deferred_not_lost(cfg: Config, tmp_path: Path,
                                                                            pool_logs: list[dict[str, Any]]) -> None:
    # реестр дочитан на блоке 990 (2 с до Initialize: интервал funding_ondemand_min_s 20 с не вышел), выплата — в блоке 995;
    # раньше проверка по требованию отменялась и пул терялся навсегда, теперь откладывается до блока 990 + 100
    items = stream(cfg, 999, 1200, {1000: pool_logs, 1150: [swap_log(cfg, 1150)]})
    sd, sigs, hist = live_run(cfg, tmp_path, 995, 990, items, pool_logs, 990)
    assert [s.block for s in sigs] == [1150] and POOL in sd.detector.pools
    lo, hi = hist.calls[1]  # отложенная проверка: на первом заголовке через 20 с (100 блоков) после чтения на блоке 990
    assert sd.detector.stats.promoted == 1 and lo == 991 and 1090 <= hi <= 1092 and len(hist.calls) == 2
    hb = sd.j.all_rows("runs")[0]
    assert hb["unfunded"] == 1 and hb["promoted"] == 1 and hb["logs_liq"] == 2 and hb["logs_swap"] == 1


def test_historical_mode_checks_creator_without_interval(cfg: Config, tmp_path: Path, pool_logs: list[dict[str, Any]]) -> None:
    items = [it for it in stream(cfg, 999, 1200, {1000: pool_logs}) if it.kind == "log"]  # исторический поток: без заголовков
    sd, _, hist = live_run(cfg, tmp_path, 995, 990, items, pool_logs, 999, gated=False)
    assert POOL in sd.detector.pools and hist.calls[1] == (991, 1001)


def test_payout_before_last_refresh_accepted_at_once(cfg: Config, tmp_path: Path, pool_logs: list[dict[str, Any]]) -> None:
    items = stream(cfg, 999, 1200, {1000: pool_logs, 1150: [swap_log(cfg, 1150)]})
    sd, sigs, hist = live_run(cfg, tmp_path, 980, 990, items, pool_logs, 990)
    assert [s.block for s in sigs] == [1150] and sd.detector.stats.unfunded == 0 and len(hist.calls) == 1


def test_cluster_buy_forces_creator_check_on_signal_path(cfg: Config, tmp_path: Path, pool_logs: list[dict[str, Any]]) -> None:
    # покупка через 2 с после Initialize, интервал не вышел: реестр дочитывается синхронно до свопа, сигнал на первой покупке
    items = stream(cfg, 999, 1020, {1000: pool_logs, 1010: [swap_log(cfg, 1010)]})
    sd, sigs, hist = live_run(cfg, tmp_path, 995, 990, items, pool_logs, 995)
    assert [s.block for s in sigs] == [1010] and hist.calls[-1] == (991, 1011)
    assert len(sd.checks.signal_path_ms) == 1


def test_payout_after_initialize_still_rejected(cfg: Config, tmp_path: Path, pool_logs: list[dict[str, Any]]) -> None:
    items = stream(cfg, 999, 1200, {1000: pool_logs, 1150: [swap_log(cfg, 1150)]})
    sd, sigs, _ = live_run(cfg, tmp_path, 1001, 990, items, pool_logs, 900)
    assert sigs == [] and not sd.detector.pools and not sd.detector.unfunded
    assert sd.detector.stats.rejects == {"creator not funded via payout contract": 1}


def test_initialize_missing_from_feed_is_looked_up_on_cluster_buy(cfg: Config, tmp_path: Path, pool_logs: list[dict[str, Any]]) -> None:
    items = stream(cfg, 999, 1200, {1150: [swap_log(cfg, 1150)]})  # WS не доставил Initialize и mint
    sd, sigs, _ = live_run(cfg, tmp_path, 980, 990, items, pool_logs, 990)
    assert [s.block for s in sigs] == [1150] and sd.checks.lookups == sd.checks.lookups_found == 1
    assert [e["kind"] for e in sd.j.all_rows("feed_events")] == ["pool_lookup"]


def test_lookup_ignores_pools_created_before_run(cfg: Config, tmp_path: Path) -> None:
    old = logs_of_pool(cfg, 900)
    items = stream(cfg, 999, 1010, {1005: [swap_log(cfg, 1005)]})
    sd, sigs, _ = live_run(cfg, tmp_path, 800, 990, items, old, 990, start_block=1000)
    assert sigs == [] and sd.checks.lookups == 1 and sd.checks.lookups_found == 0


def test_detector_promotes_on_late_payout_and_keeps_default(cfg: Config) -> None:
    i = init(cfg, 100)
    late = Detector(load_strategy(cfg), strict=False, keep_unfunded_blocks=1500)
    late.on_event(i), late.on_event(mint(i))
    late.preload_funding([funding(cfg, 101, [CREATOR])])  # выплата после Initialize не считается
    assert POOL in late.unfunded and late.expire_unfunded(102, 0) == [POOL] and not late.pools
    d = Detector(load_strategy(cfg), strict=False, keep_unfunded_blocks=1500)
    d.on_event(i), d.on_event(mint(i))
    assert POOL in d.unfunded and not d.pools
    d.preload_funding([funding(cfg, 50, [CREATOR])])
    assert POOL in d.pools and not d.unfunded and d.on_event(swap(cfg, 120)) is not None
    plain = Detector(load_strategy(cfg))  # replay/runner: без ожидания, как раньше
    plain.on_event(i), plain.on_event(mint(i))
    assert not plain.unfunded and plain.stats.rejects == {"creator not funded via payout contract": 1}


def test_log_audit_feeds_only_logs_missed_by_ws(cfg: Config, pool_logs: list[dict[str, Any]]) -> None:
    q: Queue[WsMsg] = Queue()
    rpc = FakeRpc(lambda m, p: [lg for lg in pool_logs if p[0]["topics"][0][0] == lg["topics"][0]])
    sh = replace(cfg.shadow, log_audit_lag_blocks=0)
    filters = {"liq": {"address": "0x1", "topics": [[cfg.topics.initialize]]},
               "mliq": {"address": "0x1", "topics": [[cfg.topics.modify_liquidity]]}}
    feed = LiveFeed(sh, "ua", rpc, filters, threading.Event(), lambda *a, **k: None)  # type: ignore[arg-type]
    feed.cursor = 999
    audit = LogAudit(sh, rpc, filters, lambda: feed.cursor, q, feed.note, feed._audit_tick)  # type: ignore[arg-type]
    audit.tick()  # первый такт только запоминает начало
    feed.cursor = 1000
    assert feed._fresh(pool_logs[0])  # Initialize пришёл по WS, mint — нет
    audit.tick()
    q.put(WsMsg("closed", 0.0, {"reason": "test"}))
    got = list(feed._ws_loop(q))
    assert [(it.channel, it.data["logIndex"]) for it in got] == [("audit", "0x2")] and feed.stats.audit_missed == 1
    assert feed.stats.audits == 1
