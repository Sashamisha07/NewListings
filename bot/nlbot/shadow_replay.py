"""Реплей живого пути shadow по истории (диагностика пропусков live): `nlbot shadow --replay-live --from-block A --to-block B`.

Идёт тот же главный цикл, что у run_live (Shadow.loop → _on_head / _on_log, реестр выплат, проверки создателя), только
источник другой: вместо WS — события HyperSync по тем же фильтрам, что у подписок logs, и заголовок каждого блока диапазона
(сначала заголовок блока, затем его логи). Часы модельные: метка блока (блок lo + (n − lo) · block_time) плюс реальное время
обработки после выдачи заголовка, поэтому таймеры funding_refresh_s, funding_ondemand_min_s и heartbeat идут, как в live.
Реестр выплат на старте — до блока lo − 1 (как у live, запущенного на блоке lo); дальше он дочитывается по таймеру и по
требованию запросами HyperSync с to_block = текущий блок, т. е. «на момент блока». Метки «получено» модельные, поэтому
строки сигналов пишутся как historical (вход B — с historical_feed_ms), а запуск в runs — с source = live-replay.
without — имена подписок (Shadow.filters: liq, swaps), чьи логи не выдаются: модель подписки WS, которая их не доставляет.
"""

from __future__ import annotations

import time
from collections import defaultdict
from collections.abc import Iterator
from typing import Any

from .chain import RpcClient
from .feed import FeedItem, FeedStats
from .history import LOG_FIELDS, HyperSync, hex_int
from .shadow import Shadow


class ReplayClock:
    """Модельное время: последняя выставленная метка + реальное время с момента выставления."""

    def __init__(self) -> None:
        self._base, self._mark = 0.0, time.monotonic()

    def set(self, t: float) -> None:
        self._base, self._mark = t, time.monotonic()

    def __call__(self) -> float:
        return self._base + (time.monotonic() - self._mark)


def hs_filter(f: dict[str, Any]) -> dict[str, Any]:
    """Фильтр eth_subscribe/eth_getLogs -> выборка логов HyperSync (None в topics -> любой)."""
    return {"address": [f["address"]], "topics": [[] if t is None else (t if isinstance(t, list) else [t]) for t in f["topics"]]}


def rpc_log(lg: dict[str, Any]) -> dict[str, Any]:
    topics = [lg[k] for k in ("topic0", "topic1", "topic2", "topic3") if lg.get(k)]
    return {"address": lg["address"], "topics": topics, "data": lg.get("data") or "0x", "blockNumber": hex(hex_int(lg["block_number"])),
            "transactionIndex": hex(hex_int(lg["transaction_index"])), "logIndex": hex(hex_int(lg["log_index"])),
            "transactionHash": lg["transaction_hash"], "removed": False}


class ReplayFeed:
    def __init__(self, hs: HyperSync, filters: dict[str, dict[str, Any]], lo: int, hi: int, t0: float, block_s: float, chunk: int,
                 clock: ReplayClock) -> None:
        self.hs, self.lo, self.hi, self.t0, self.block_s, self.chunk, self.clock = hs, lo, hi, t0, block_s, chunk, clock
        self.logs = [hs_filter(f) for f in filters.values()]
        self.stats = FeedStats(channel="replay")

    def model_ts(self, n: int) -> float:
        return self.t0 + (n - self.lo) * self.block_s

    def items(self) -> Iterator[FeedItem]:
        for a in range(self.lo, self.hi + 1, self.chunk):
            b = min(self.hi, a + self.chunk - 1)
            q = {"from_block": a, "to_block": b + 1, "include_all_blocks": True, "logs": self.logs,
                 "field_selection": {"block": ["number", "base_fee_per_gas"], "log": LOG_FIELDS}}
            res = self.hs.query(q)
            fee = {hex_int(x["number"]): hex_int(x.get("base_fee_per_gas")) for x in res["blocks"]}
            by_block: dict[int, list[dict[str, Any]]] = defaultdict(list)
            for lg in res["logs"]:
                by_block[hex_int(lg["block_number"])].append(lg)
            for n in range(a, b + 1):
                t = self.model_ts(n)
                self.clock.set(t)
                yield FeedItem("head", None, {"number": hex(n), "timestamp": hex(int(t)), "timestampMs": hex(int(t * 1000)),
                                              "baseFeePerGas": hex(fee.get(n, 0))}, "replay")
                for lg in sorted(by_block.get(n, []), key=lambda x: (hex_int(x["transaction_index"]), hex_int(x["log_index"]))):
                    yield FeedItem("log", None, rpc_log(lg), "replay")


def block_ts(rpc: RpcClient, n: int) -> float:
    b = rpc.call("eth_getBlockByNumber", [hex(n), False])
    ms = b.get("timestampMs")
    return int(str(ms), 16) / 1000 if ms else float(int(str(b["timestamp"]), 16))


def run_live_replay(sd: Shadow, lo: int, hi: int, without: tuple[str, ...] = ()) -> str:
    """Реплей live-пути [lo, hi] в журнал sd.j; -> причина остановки."""
    clock = ReplayClock()
    sd.clock = clock
    filters = {k: f for k, f in sd.filters.items() if k not in without}
    feed = ReplayFeed(sd.hist.hs, filters, lo, hi, block_ts(sd.rpc, lo), sd.cfg.network.block_time_at(lo), sd.sh.replay_chunk_blocks,
                      clock)
    clock.set(feed.model_ts(lo - 1))
    sd._start("live-replay" + "".join(f" -{k}" for k in without), from_block=lo, to_block=hi, head_start=lo)
    sd._refresh_funding(lo - 1, cache=True)
    reason = sd.loop(feed)
    sd._heartbeat(feed.stats)
    sd._finish("live-replay range done" if reason == "feed ended" else reason, feed.stats)
    return reason
