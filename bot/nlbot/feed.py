"""Поток данных shadow: заголовки блоков и логи по фильтрам.

LiveFeed — WebSocket (eth_subscribe newHeads + logs) с переподключением (пауза удваивается от reconnect_min_s до
reconnect_max_s). Подключение, подписка и закрытие идут в потоках (wsrpc), главный цикл их не ждёт: пока WS подключается,
в паузе перед переподключением или не ответил за ws_open_deadline_s, работает запасной HTTP-опрос (eth_blockNumber,
eth_getLogs, заголовок головы), а пустой такт и сбой HTTP дают kind="tick" (heartbeat и --seconds не зависят от сети).
WS считается мёртвым, если нет сообщений head_stale_s секунд. Пропуск блоков (обрыв, скачок головы) дозаполняется
eth_getLogs по HTTP с блока курсора включительно порциями getlogs_chunk_blocks (частоту запросов держит RpcClient), дубликаты
(блок, tx, logIndex) отбрасываются. Дозаполненные логи идут в канале "gap" (запоздалые: shadow не смешивает их с живыми).
Пропуск длиннее max_gap_blocks (процесс стоял) не дочитывается: он пропускается целиком, событие gap_skipped с from/to блоком
уходит в журнал через note. Очередь WS длиннее ws_backlog_msgs сбрасывается с переподключением (тот же путь пропуска).
Неудавшийся eth_getLogs не роняет поток: событие rpc_error в журнал, следующая порция.
Пока WS подключён, поток сверки (logaudit) раз в log_audit_s читает те же логи по HTTP: лог, которого WS не доставил, выдаётся
в канале "audit" (запоздалый, счётчик audit_missed).
HistoricalFeed — логи диапазона блоков по HTTP (реплей живого режима на истории), без заголовков.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from queue import Empty, Queue
from typing import Any, Protocol

from websockets.sync.client import connect

from .chain import RpcClient, RpcError, RpcFailure, get_logs
from .config import ShadowCfg
from .logaudit import LogAudit
from .wsrpc import WsMsg, WsSubscriber

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class FeedItem:
    kind: str  # "head" | "log" | "tick" (ничего не пришло: цикл проверяет heartbeat и остановку)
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
    gaps_skipped: int = 0
    gap_skipped_blocks: int = 0
    http_heads: int = 0
    channel: str = "none"
    audits: int = 0  # тактов сверки logs WS с eth_getLogs (logaudit)
    audit_missed: int = 0  # логов, которых WS не доставил, а сверка нашла


class Feed(Protocol):
    """Источник событий главного цикла shadow (LiveFeed, реплей live-пути)."""

    stats: FeedStats

    def items(self) -> Iterator[FeedItem]: ...


def _now_ms() -> float:
    return time.time() * 1000.0


class LiveFeed:
    def __init__(self, sh: ShadowCfg, user_agent: str, rpc: RpcClient, filters: dict[str, dict[str, Any]], stop: threading.Event,
                 note: Callable[..., None], connect_fn: Callable[..., Any] = connect) -> None:
        """note(kind, block_from=, block_to=, detail=) — запись события канала в журнал (gap_skipped, rpc_error);
        connect_fn — фабрика WS-соединения (в тестах поддельный транспорт)."""
        self.sh, self.ua, self.rpc, self.filters, self.stop, self.note = sh, user_agent, rpc, filters, stop, note
        self.connect_fn = connect_fn
        self.stats = FeedStats()
        self.cursor: int | None = None  # последний блок, логи которого начали выдаваться
        self._seen: dict[int, set[tuple[str, int]]] = {}
        self._t_missed = 0.0

    def items(self) -> Iterator[FeedItem]:
        backoff = self.sh.reconnect_min_s
        while not self.stop.is_set():
            q: Queue[WsMsg] = Queue()
            ws = WsSubscriber(self.sh.ws_url, self.ua, self.sh.connect_timeout_s, self.sh.ws_close_timeout_s, q, self.sh.ws_backlog_msgs,
                              self.connect_fn)
            ws.start({"heads": ["newHeads"], **{n: ["logs", f] for n, f in self.filters.items()}})
            yield from self._http_for(self.sh.ws_open_deadline_s, q.empty)  # HTTP-опрос, пока WS подключается
            m = None if q.empty() else q.get()
            if m is None or m.kind != "opened":
                self.stats.ws_failures += 1
                why = f"no answer in {self.sh.ws_open_deadline_s:.0f} s" if m is None else m.data.get("reason")
                log.warning("ws connect failed (%s); http fallback for %.0f s", why, backoff)
                ws.close()
                yield from self._http_for(backoff)
                backoff = min(backoff * 2, self.sh.reconnect_max_s)
                continue
            self.stats.ws_connects += 1
            self.stats.channel = "ws"
            backoff = self.sh.reconnect_min_s
            log.info("ws connected: %s", self.sh.ws_url)
            audit = LogAudit(self.sh, self.rpc, self.filters, lambda: self.cursor, q, self.note, self._audit_tick)
            audit.start()
            try:
                yield from self._ws_loop(q)
            finally:
                audit.stop()
                ws.close()
            if not self.stop.is_set():
                self.stats.ws_drops += 1
                yield from self._http_for(backoff)  # пауза перед переподключением тоже на HTTP

    def _ws_loop(self, q: Queue[WsMsg]) -> Iterator[FeedItem]:
        while not self.stop.is_set():
            try:
                m = q.get(timeout=self.sh.head_stale_s)
            except Empty:
                log.warning("ws: no messages for %.1f s, reconnect", self.sh.head_stale_s)
                return
            if q.qsize() > self.sh.ws_backlog_msgs:
                log.warning("ws backlog %d messages (process was stalled): queue dropped, reconnect, gap will be re-read", q.qsize())
                return
            if m.kind == "closed":
                log.warning("ws closed: %s", m.data.get("reason"))
                return
            if m.kind == "audit":
                if not m.data.get("removed") and self._fresh(m.data):
                    yield self._missed(m)
                continue
            it = FeedItem("head" if m.kind == "heads" else "log", m.recv_ms, m.data, "ws")
            if it.kind == "log" and m.data.get("removed"):
                continue
            yield from self._advance(it.block)
            if it.kind == "head" or self._fresh(m.data):
                yield it

    def _audit_tick(self) -> None:
        self.stats.audits += 1

    def _missed(self, m: WsMsg) -> FeedItem:
        """Лог нашла сверка, а WS не доставил: канал audit (запоздалый); WARNING не чаще раза в heartbeat_s."""
        self.stats.audit_missed += 1
        if time.time() - self._t_missed >= self.sh.heartbeat_s:
            self._t_missed = time.time()
            log.warning("ws subscription missed log block %d tx %s topic0 %s (missed so far %d): taken from eth_getLogs audit",
                        int(m.data["blockNumber"], 16), m.data["transactionHash"], str(m.data["topics"][0])[:10], self.stats.audit_missed)
        return FeedItem("log", m.recv_ms, m.data, "audit")

    def _fresh(self, lg: dict[str, Any]) -> bool:
        """Дубликат — тот же (блок, tx, logIndex): ключ не теряет лог, даже если узел нумерует logIndex внутри транзакции."""
        b, i = int(lg["blockNumber"], 16), (str(lg["transactionHash"]).lower(), int(lg["logIndex"], 16))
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

    def _fill(self, lo: int, hi: int, channel: str = "gap") -> Iterator[FeedItem]:
        n = hi - lo + 1
        if n > self.sh.max_gap_blocks:
            self.stats.gaps_skipped += 1
            self.stats.gap_skipped_blocks += n
            log.warning("gap %d..%d (%d blocks) is longer than max_gap_blocks %d: skipped", lo, hi, n, self.sh.max_gap_blocks)
            self.note("gap_skipped", block_from=lo, block_to=hi, detail=f"{n} blocks > max_gap_blocks {self.sh.max_gap_blocks}")
            return
        if channel == "gap":
            self.stats.gaps += 1
            self.stats.gap_blocks += n
            log.info("gap fill blocks %d..%d", lo, hi)
        yield from self._fetch(lo, hi, channel)

    def _fetch(self, lo: int, hi: int, channel: str) -> Iterator[FeedItem]:
        """Логи [lo, hi] порциями getlogs_chunk_blocks; порция, которая не удалась, пишется как rpc_error и пропускается."""
        step = self.sh.getlogs_chunk_blocks
        for a in range(lo, hi + 1, step):
            if self.stop.is_set():
                return
            b = min(hi, a + step - 1)
            logs: list[dict[str, Any]] = []
            for f in self.filters.values():
                try:
                    logs += get_logs(self.rpc, f, a, b, step)
                except (RpcFailure, RpcError) as e:
                    log.warning("eth_getLogs %d..%d failed: %s", a, b, e)
                    self.note("rpc_error", block_from=a, block_to=b, detail=f"eth_getLogs: {e}"[:300])
            now = _now_ms()
            for lg in sorted(logs, key=lambda x: (int(x["blockNumber"], 16), int(x["logIndex"], 16))):
                if not lg.get("removed") and self._fresh(lg):
                    yield FeedItem("log", now, lg, channel)

    def _http_for(self, seconds: float, until: Callable[[], bool] = lambda: True) -> Iterator[FeedItem]:
        """Запасной HTTP-опрос не дольше seconds, пока until() истинно; пустой такт и сбой HTTP дают kind="tick"."""
        self.stats.channel = "http"
        end = time.time() + seconds
        while not self.stop.is_set() and time.time() < end and until():
            try:
                head = int(str(self.rpc.call("eth_blockNumber")), 16)
                if self.cursor is None:
                    self.cursor = head - 1
                if head <= self.cursor:
                    self.stop.wait(min(self.sh.http_poll_s, max(0.0, end - time.time())))
                    yield FeedItem("tick", _now_ms(), {}, "http")
                    continue
                yield from self._fill(self.cursor + 1, head, "http" if head - self.cursor <= self.sh.late_gap_blocks else "gap")
                hdr = self.rpc.call("eth_getBlockByNumber", [hex(head), False])
                self.cursor = head
                self.stats.http_heads += 1
                yield FeedItem("head", _now_ms(), dict(hdr), "http")
            except Exception as e:  # noqa: BLE001  HTTP тоже может падать: пауза и повтор
                log.warning("http poll failed: %s", e)
                self.stop.wait(min(1.0, max(0.0, end - time.time())))
                yield FeedItem("tick", _now_ms(), {}, "http")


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
