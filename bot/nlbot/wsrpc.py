"""WebSocket JSON-RPC: подписки eth_subscribe, чтение в отдельном потоке, сообщения в очередь с моментом получения.

Только чтение: отправляются лишь eth_subscribe. Момент получения (time.time() в мс) снимается сразу после recv(),
до разбора JSON. Ни одна сетевая операция не выполняется в вызывающем потоке: подключение, подписка и чтение идут в потоке
соединения, закрытие — в отдельном потоке-«мусорщике», поэтому зависание DNS/connect/handshake/close не блокирует главный цикл.
Успешное подключение кладёт в очередь kind="opened", обрыв, ошибка (в том числе подключения) или закрытие — kind="closed".
Если потребитель стоит и в очереди
больше max_queue сообщений, поток закрывает сокет (kind="closed", причина backlog): память не растёт, пропуск дочитывается по HTTP.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from collections.abc import Callable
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
    def __init__(self, url: str, user_agent: str, timeout_s: float, close_timeout_s: float, out: Queue[WsMsg], max_queue: int,
                 connect_fn: Callable[..., ClientConnection] = connect) -> None:
        """timeout_s — open_timeout рукопожатия и recv ответа подписки; close_timeout_s — ожидание закрытия; connect_fn — для тестов."""
        self.url, self.ua, self.timeout, self.close_timeout = url, user_agent, timeout_s, close_timeout_s
        self.out, self.max_queue = out, max_queue
        self.connect_fn = connect_fn
        self._ws: ClientConnection | None = None
        self._subs: dict[str, str] = {}  # id подписки -> имя
        self._lock = threading.Lock()
        self._abandoned = False

    def start(self, subs: dict[str, list[Any]]) -> None:
        """Подключиться и оформить подписки {имя: params eth_subscribe} в потоке соединения; сразу вернуть управление."""
        threading.Thread(target=self._run, args=(subs,), name="ws-conn", daemon=True).start()

    def _run(self, subs: dict[str, list[Any]]) -> None:
        try:
            ws = self.connect_fn(self.url, open_timeout=self.timeout, close_timeout=self.close_timeout, user_agent_header=self.ua,
                                 max_size=2**24)
            with self._lock:
                abandoned = self._abandoned
                if not abandoned:
                    self._ws = ws
            if abandoned:  # пока шло подключение, соединение бросили: закрыть сразу
                self._close_ws(ws)
                return
            self._subscribe(ws, subs)
        except Exception as e:  # noqa: BLE001  любая ошибка подключения/подписки -> closed (причина в логе)
            self._put_closed(f"connect failed: {type(e).__name__}: {e}")
            return
        self.out.put(WsMsg("opened", time.time() * 1000.0, {}))
        self._reader(ws)

    def _subscribe(self, ws: ClientConnection, subs: dict[str, list[Any]]) -> None:
        for i, (name, params) in enumerate(subs.items(), start=1):
            ws.send(json.dumps({"jsonrpc": "2.0", "id": i, "method": "eth_subscribe", "params": params}))
            while True:
                m = json.loads(ws.recv(timeout=self.timeout))
                if m.get("id") == i:
                    break
            if "error" in m:
                raise ConnectionError(f"eth_subscribe {name}: {m['error']}")
            self._subs[str(m["result"])] = name

    def _put_closed(self, reason: str) -> None:
        self.out.put(WsMsg("closed", time.time() * 1000.0, {"reason": reason}))

    def _reader(self, ws: ClientConnection) -> None:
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
        self._put_closed(reason)

    def _close_ws(self, ws: ClientConnection) -> None:
        try:
            ws.close()
        except Exception as e:  # noqa: BLE001  закрытие мёртвого соединения: ошибка не важна
            log.debug("ws close: %s", e)

    def close(self) -> None:
        """Не блокирует: соединение закрывается в отдельном потоке (close() может зависнуть), подключение в процессе — отменяется."""
        with self._lock:
            self._abandoned = True
            ws, self._ws = self._ws, None
        if ws is not None:
            threading.Thread(target=self._close_ws, args=(ws,), name="ws-close", daemon=True).start()
