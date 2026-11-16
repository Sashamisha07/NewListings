"""Сверка подписки logs WS с eth_getLogs (shadow, отдельный поток на время соединения WS, остановка не блокирует).

Раз в log_audit_s поток читает по HTTP логи тех же фильтров за блоки [от, курсор − log_audit_lag_blocks] (отставание даёт WS
доставить свои логи раньше) и кладёт их в очередь WS как kind="audit". Главный поток (LiveFeed) отбрасывает уже полученные
по WS логи (дубликаты) и выдаёт остальные в канале "audit": так пропущенный подпиской Initialize или своп всё равно попадает
в детектор (через 2–7 с), а число пропусков видно в heartbeat (audit_missed). Сбой eth_getLogs — rpc_error, повтор на следующем
такте с того же блока. log_audit_s = 0 — сверка выключена.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from queue import Queue
from typing import Any

from .chain import RpcClient, RpcError, RpcFailure, get_logs
from .config import ShadowCfg
from .wsrpc import WsMsg

log = logging.getLogger(__name__)


class LogAudit:
    def __init__(self, sh: ShadowCfg, rpc: RpcClient, filters: dict[str, dict[str, Any]], cursor: Callable[[], int | None],
                 out: Queue[WsMsg], note: Callable[..., None], on_tick: Callable[[], None]) -> None:
        """cursor() — последний блок потока WS; on_tick() — такт сверки выполнен (счётчик FeedStats.audits)."""
        self.sh, self.rpc, self.filters, self.cursor, self.out, self.note, self.on_tick = sh, rpc, filters, cursor, out, note, on_tick
        self._done = threading.Event()
        self._thread: threading.Thread | None = None
        self._lo: int | None = None

    def start(self) -> None:
        if self.sh.log_audit_s > 0:
            self._thread = threading.Thread(target=self._run, name="log-audit", daemon=True)
            self._thread.start()

    def stop(self) -> None:
        """Не ждёт поток: он может сидеть в HTTP-запросе; демон завершится сам (результат уйдёт в брошенную очередь)."""
        self._done.set()
        self._thread = None

    def _run(self) -> None:
        while not self._done.wait(self.sh.log_audit_s):
            self.tick()

    def tick(self) -> None:
        """Один такт сверки (в тестах вызывается напрямую)."""
        cur = self.cursor()
        if cur is None:
            return
        hi = cur - self.sh.log_audit_lag_blocks
        if self._lo is None:
            self._lo = hi + 1
            return
        if hi < self._lo:
            return
        chunk = self.sh.getlogs_chunk_blocks
        lo = max(self._lo, hi - chunk + 1)  # после долгого пропуска сверяется только хвост: остальное — дозаполнение пропуска
        try:
            logs = [lg for f in self.filters.values() for lg in get_logs(self.rpc, f, lo, hi, chunk)]
        except (RpcFailure, RpcError) as e:
            log.warning("log audit eth_getLogs %d..%d failed: %s", lo, hi, e)
            self.note("rpc_error", block_from=lo, block_to=hi, detail=f"log audit: {e}"[:300])
            return
        now = time.time() * 1000.0
        for lg in sorted(logs, key=lambda x: (int(x["blockNumber"], 16), int(x["logIndex"], 16))):
            self.out.put(WsMsg("audit", now, lg))
        self.on_tick()
        self._lo = hi + 1
