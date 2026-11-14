"""Поток данных shadow: заголовки блоков и логи по фильтрам.

LiveFeed — WebSocket (eth_subscribe newHeads + logs) с переподключением (пауза удваивается от reconnect_min_s до
reconnect_max_s). Пока WS недоступен, работает запасной HTTP-опрос (eth_blockNumber, eth_getLogs, заголовок головы).
WS считается мёртвым, если нет сообщений head_stale_s секунд. Пропуск блоков (обрыв, скачок головы) дозаполняется
eth_getLogs по HTTP с блока курсора включительно; дубликаты (блок, logIndex) отбрасываются.
HistoricalFeed — логи диапазона блоков по HTTP (реплей живого режима на истории), без заголовков.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass
from queue import Empty, Queue
from typing import Any

from .chain import RpcClient, get_logs
from .config import ShadowCfg
from .wsrpc import WsMsg, WsSubscriber

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class FeedItem:
    kind: str  # "head" | "log"
    recv_ms: float | None  # момент получения (None — исторические данные)
    data: dict[str, Any]
    channel: str  # "ws" | "http" | "gap" | "hist"

    @property
    def block(self) -> int:
        return int(self.data["number" if self.kind == "head" else "blockNumber"], 16)


@dataclass
class FeedStats:
    ws_connects: int = 0
    ws_failures: int = 0
    ws_drops: int = 0
    gaps: int = 0
    gap_blocks: int = 0
    gap_truncated_blocks: int = 0
    http_heads: int = 0
    channel: str = "none"


def _now_ms() -> float:
    return time.time() * 1000.0


class LiveFeed:
    def __init__(self, sh: ShadowCfg, user_agent: str, rpc: RpcClient, filters: dict[str, dict[str, Any]], stop: threading.Event) -> None:
        self.sh, self.ua, self.rpc, self.filters, self.stop = sh, user_agent, rpc, filters, stop
        self.stats = FeedStats()
        self.cursor: int | None = None  # последний блок, логи которого начали выдаваться
        self._seen: dict[int, set[int]] = {}

    def items(self) -> Iterator[FeedItem]:
        backoff = self.sh.reconnect_min_s
        while not self.stop.is_set():
            q: Queue[WsMsg] = Queue()
            ws = WsSubscriber(self.sh.ws_url, self.ua, self.sh.connect_timeout_s, q)
            try:
                ws.open({"heads": ["newHeads"], **{n: ["logs", f] for n, f in self.filters.items()}})
            except Exception as e:  # noqa: BLE001  любая ошибка подключения -> HTTP на время паузы
                self.stats.ws_failures += 1
                log.warning("ws connect failed (%s); http fallback for %.0f s", e, backoff)
                yield from self._http_for(backoff)
                backoff = min(backoff * 2, self.sh.reconnect_max_s)
                continue
            self.stats.ws_connects += 1
            self.stats.channel = "ws"
            backoff = self.sh.reconnect_min_s
            log.info("ws connected: %s", self.sh.ws_url)
            try:
                yield from self._ws_loop(q)
            finally:
                ws.close()
            if not self.stop.is_set():
                self.stats.ws_drops += 1

    def _ws_loop(self, q: Queue[WsMsg]) -> Iterator[FeedItem]:
        while not self.stop.is_set():
            try:
                m = q.get(timeout=self.sh.head_stale_s)
            except Empty:
                log.warning("ws: no messages for %.1f s, reconnect", self.sh.head_stale_s)
                return
            if m.kind == "closed":
                log.warning("ws closed: %s", m.data.get("reason"))
                return
            it = FeedItem("head" if m.kind == "heads" else "log", m.recv_ms, m.data, "ws")
            if it.kind == "log" and m.data.get("removed"):
                continue
            yield from self._advance(it.block)
            if it.kind == "head" or self._fresh(m.data):
                yield it

    def _fresh(self, lg: dict[str, Any]) -> bool:
        b, i = int(lg["blockNumber"], 16), int(lg["logIndex"], 16)
        s = self._seen.setdefault(b, set())
        if i in s:
            return False
        s.add(i)
        if len(self._seen) > 600:
            for k in sorted(self._seen)[:300]:
                del self._seen[k]
        return True

    def _advance(self, block: int) -> Iterator[FeedItem]:
        """Блок block пришёл по WS: если между курсором и им пропуск — дозаполнить по HTTP."""
        if self.cursor is None:
            self.cursor = block
        elif block > self.cursor + 1:
            yield from self._fill(self.cursor, block - 1)
        self.cursor = max(self.cursor, block)

    def _fill(self, lo: int, hi: int) -> Iterator[FeedItem]:
        if hi - lo + 1 > self.sh.max_gap_blocks:
            self.stats.gap_truncated_blocks += hi - lo + 1 - self.sh.max_gap_blocks
            lo = hi - self.sh.max_gap_blocks + 1
        self.stats.gaps += 1
        self.stats.gap_blocks += hi - lo + 1
        log.info("gap fill blocks %d..%d", lo, hi)
        yield from self._fetch(lo, hi, "gap")

    def _fetch(self, lo: int, hi: int, channel: str) -> Iterator[FeedItem]:
        try:
            logs = [lg for f in self.filters.values() for lg in get_logs(self.rpc, f, lo, hi, self.sh.getlogs_chunk_blocks)]
        except Exception as e:  # noqa: BLE001  пропуск пишется в лог, работа продолжается
            log.error("eth_getLogs %d..%d failed: %s", lo, hi, e)
            return
        now = _now_ms()
        for lg in sorted(logs, key=lambda x: (int(x["blockNumber"], 16), int(x["logIndex"], 16))):
            if not lg.get("removed") and self._fresh(lg):
                yield FeedItem("log", now, lg, channel)

    def _http_for(self, seconds: float) -> Iterator[FeedItem]:
        self.stats.channel = "http"
        end = time.time() + seconds
        while not self.stop.is_set() and time.time() < end:
            try:
                head = int(str(self.rpc.call("eth_blockNumber")), 16)
                if self.cursor is None:
                    self.cursor = head - 1
                if head <= self.cursor:
                    self.stop.wait(self.sh.http_poll_s)
                    continue
                yield from self._fetch(self.cursor + 1, min(head, self.cursor + self.sh.max_gap_blocks), "http")
                hdr = self.rpc.call("eth_getBlockByNumber", [hex(head), False])
                self.cursor = head
                self.stats.http_heads += 1
                yield FeedItem("head", _now_ms(), dict(hdr), "http")
            except Exception as e:  # noqa: BLE001  HTTP тоже может падать: пауза и повтор
                log.warning("http poll failed: %s", e)
                self.stop.wait(1.0)


class HistoricalFeed:
    """Логи блоков [lo, hi] по HTTP в хронологии (реплей живого режима)."""

    def __init__(self, rpc: RpcClient, filters: dict[str, dict[str, Any]], chunk: int, stop: threading.Event) -> None:
        self.rpc, self.filters, self.chunk, self.stop = rpc, filters, chunk, stop
        self.stats = FeedStats(channel="hist")

    def items(self, lo: int, hi: int) -> Iterator[FeedItem]:
        for a in range(lo, hi + 1, self.chunk):
            if self.stop.is_set():
                return
            b = min(hi, a + self.chunk - 1)
            logs = [lg for f in self.filters.values() for lg in get_logs(self.rpc, f, a, b, self.chunk)]
            for lg in sorted(logs, key=lambda x: (int(x["blockNumber"], 16), int(x["logIndex"], 16))):
                if not lg.get("removed"):
                    yield FeedItem("log", None, lg, "hist")
