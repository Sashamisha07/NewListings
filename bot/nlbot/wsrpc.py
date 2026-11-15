"""WebSocket JSON-RPC: подписки eth_subscribe, чтение в отдельном потоке, сообщения в очередь с моментом получения.

Только чтение: отправляются лишь eth_subscribe. Момент получения (time.time() в мс) снимается сразу после recv(),
до разбора JSON. Обрыв, ошибка или закрытие сокета кладут в очередь сообщение kind="closed". Если потребитель стоит и в очереди
больше max_queue сообщений, поток закрывает сокет (kind="closed", причина backlog): память не растёт, пропуск дочитывается по HTTP.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from dataclasses import dataclass
from queue import Queue
from typing import Any

from websockets.exceptions import WebSocketException
from websockets.sync.client import ClientConnection, connect

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class WsMsg:
    kind: str  # имя подписки или "closed"
    recv_ms: float
    data: dict[str, Any]


class WsSubscriber:
    def __init__(self, url: str, user_agent: str, timeout_s: float, out: Queue[WsMsg], max_queue: int) -> None:
        self.url, self.ua, self.timeout, self.out, self.max_queue = url, user_agent, timeout_s, out, max_queue
        self._ws: ClientConnection | None = None
        self._subs: dict[str, str] = {}  # id подписки -> имя
        self._thread: threading.Thread | None = None

    def open(self, subs: dict[str, list[Any]]) -> None:
        """Подключиться и оформить подписки {имя: params eth_subscribe}; ответы ждать синхронно."""
        ws = connect(self.url, open_timeout=self.timeout, close_timeout=2, user_agent_header=self.ua, max_size=2**24)
        self._ws = ws
        try:
            for i, (name, params) in enumerate(subs.items(), start=1):
                ws.send(json.dumps({"jsonrpc": "2.0", "id": i, "method": "eth_subscribe", "params": params}))
                while True:
                    m = json.loads(ws.recv(timeout=self.timeout))
                    if m.get("id") == i:
                        break
                if "error" in m:
                    raise ConnectionError(f"eth_subscribe {name}: {m['error']}")
                self._subs[str(m["result"])] = name
        except Exception:
            self.close()
            raise
        self._thread = threading.Thread(target=self._reader, name="ws-reader", daemon=True)
        self._thread.start()

    def _reader(self) -> None:
        ws = self._ws
        assert ws is not None
        reason = "eof"
        try:
            for raw in ws:
                now = time.time() * 1000.0
                if self.out.qsize() > self.max_queue:
                    reason = f"backlog: {self.out.qsize()} messages unread"
                    break
                m = json.loads(raw)
                p = m.get("params")
                if isinstance(p, dict) and p.get("subscription") in self._subs:
                    self.out.put(WsMsg(self._subs[p["subscription"]], now, p["result"]))
        except (WebSocketException, OSError, ValueError) as e:
            reason = f"{type(e).__name__}: {e}"
        self.out.put(WsMsg("closed", time.time() * 1000.0, {"reason": reason}))

    def close(self) -> None:
        ws, self._ws = self._ws, None
        if ws is not None:
            try:
                ws.close()
            except (WebSocketException, OSError) as e:
                log.debug("ws close: %s", e)
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None
        self._subs.clear()
