"""Зависание WS (connect/handshake, close, recv) не блокирует главный цикл: HTTP-опрос и heartbeat идут, WS потом возвращается."""

from __future__ import annotations

import json
import threading
import time
from dataclasses import replace
from pathlib import Path
from queue import Queue
from typing import Any

from nlbot.config import Config
from nlbot.feed import FeedItem, LiveFeed
from nlbot.journal import Journal
from nlbot.shadow import Shadow
from nlbot.wsrpc import WsMsg, WsSubscriber

from .test_shadow_parts import FakeRpc

NOTE: Any = lambda *a, **k: None  # noqa: E731


class FakeWs:
    """Поддельный сокет: подписки подтверждает, потом отдаёт блоки; hang_close/hang_recv — зависание close()/чтения."""

    def __init__(self, hang_close: bool = False, hang_recv: bool = False) -> None:
        self.hang_close, self.hang_recv = hang_close, hang_recv
        self.gate = threading.Event()  # тест отпускает зависшие потоки в конце
        self._ids: list[int] = []
        self.closed = threading.Event()

    def send(self, raw: str) -> None:
        self._ids.append(json.loads(raw)["id"])

    def recv(self, timeout: float | None = None) -> str:
        i = self._ids.pop(0)
        return json.dumps({"jsonrpc": "2.0", "id": i, "result": f"sub{i}"})

    def __iter__(self) -> Any:
        if self.hang_recv:
            self.gate.wait(30)
            return
        n = 100
        while not self.closed.is_set():
            n += 1
            yield json.dumps({"params": {"subscription": "sub1", "result": {"number": hex(n), "timestamp": "0x1"}}})
            time.sleep(0.02)

    def close(self) -> None:
        self.closed.set()
        if self.hang_close:
            self.gate.wait(30)


def http_rpc() -> FakeRpc:
    n = [1000]

    def h(method: str, params: list[Any]) -> Any:
        if method == "eth_blockNumber":
            n[0] += 1
            return hex(n[0])
        if method == "eth_getBlockByNumber":
            return {"number": params[0], "timestamp": "0x1"}
        return []

    return FakeRpc(h)


def feed_with(cfg: Config, conns: list[Any], stop: threading.Event, **over: Any) -> LiveFeed:
    """Каждое подключение берёт следующий элемент conns: FakeWs, либо Event (connect виснет до его set), либо Exception."""
    it = iter(conns)
    n = [0]

    def connect(*a: Any, **k: Any) -> Any:
        n[0] += 1
        c = next(it)
        if isinstance(c, threading.Event):
            c.wait(30)
            return FakeWs()
        if isinstance(c, Exception):
            raise c
        return c

    sh = replace(cfg.shadow, ws_open_deadline_s=0.3, reconnect_min_s=0.05, reconnect_max_s=0.1, http_poll_s=0.01, head_stale_s=0.3,
                 log_audit_s=0.0, **over)
    return LiveFeed(sh, "ua", http_rpc(), {}, stop, NOTE, connect)  # type: ignore[arg-type]


def collect(feed: LiveFeed, stop: threading.Event, until: Any, limit_s: float = 10.0) -> list[FeedItem]:
    """Читает ленту до until(items); цикл, который завис бы, обрывается проверкой времени в самом тесте (поток-сторож)."""
    got: list[FeedItem] = []
    threading.Timer(limit_s, stop.set).start()
    t0 = time.time()
    for it in feed.items():
        got.append(it)
        if until(got):
            break
    stop.set()
    assert time.time() - t0 < limit_s - 0.5, "цикл завис"
    return got


def test_connect_hang_http_continues_then_ws_returns(cfg: Config) -> None:
    hang = threading.Event()
    stop = threading.Event()
    feed = feed_with(cfg, [hang, FakeWs()], stop)
    got = collect(feed, stop, lambda g: any(i.channel == "ws" for i in g))
    hang.set()
    first_ws = next(i for i, it in enumerate(got) if it.channel == "ws")
    assert any(it.kind == "head" and it.channel == "http" for it in got[:first_ws])  # пока connect висел — головы по HTTP
    assert feed.stats.ws_failures == 1 and feed.stats.ws_connects == 1


def test_connect_error_falls_back_with_backoff_and_recovers(cfg: Config) -> None:
    stop = threading.Event()
    feed = feed_with(cfg, [OSError("dns"), OSError("refused"), FakeWs()], stop)
    got = collect(feed, stop, lambda g: any(i.channel == "ws" for i in g))
    assert feed.stats.ws_failures == 2 and feed.stats.ws_connects == 1
    assert any(it.channel == "http" and it.kind == "head" for it in got)


def test_close_hang_does_not_block_reconnect(cfg: Config) -> None:
    stop = threading.Event()
    bad = FakeWs(hang_close=True)
    bad_closed_stream = FakeWs()
    feed = feed_with(cfg, [bad, bad_closed_stream], stop)
    it = feed.items()
    for x in it:  # дождаться головы по WS, затем принудительно оборвать: тишина -> close() висит -> всё равно переподключение
        if x.channel == "ws":
            bad.closed.set()  # поток чтения кончится -> closed в очереди
            break
    t0 = time.time()
    threading.Timer(8, stop.set).start()
    for _x in it:
        if feed.stats.ws_connects == 2:
            break
    stop.set()
    bad.gate.set()
    assert time.time() - t0 < 6 and feed.stats.ws_connects == 2 and feed.stats.ws_drops >= 1


def test_recv_hang_triggers_reconnect_and_heartbeat_ticks(cfg: Config) -> None:
    stop = threading.Event()
    stuck = FakeWs(hang_recv=True)
    feed = feed_with(cfg, [stuck, FakeWs()], stop)
    got = collect(feed, stop, lambda g: feed.stats.ws_connects == 2 and any(i.channel == "ws" for i in g))
    stuck.gate.set()
    assert feed.stats.ws_drops >= 1
    assert any(it.kind == "tick" or it.channel == "http" for it in got)


def test_abandoned_connect_closes_socket_when_it_finally_returns() -> None:
    ws = FakeWs()
    gate = threading.Event()

    def connect(*a: Any, **k: Any) -> FakeWs:
        gate.wait(10)
        return ws

    q: Queue[WsMsg] = Queue()
    sub = WsSubscriber("wss://x", "ua", 1.0, 1.0, q, 10, connect)  # type: ignore[arg-type]
    sub.start({"heads": ["newHeads"]})
    sub.close()  # бросили, пока connect висит
    gate.set()
    assert ws.closed.wait(5) and q.empty()


def test_shadow_loop_writes_heartbeat_while_ws_down(cfg: Config, tmp_path: Path) -> None:
    sh = replace(cfg.shadow, heartbeat_s=0.2)
    cfg2 = replace(cfg, shadow=sh)
    j = Journal(tmp_path / "j.db")
    stop = threading.Event()
    sd = Shadow(cfg2, j, stop)
    sd.rpc = http_rpc()  # type: ignore[assignment]
    hang = threading.Event()
    feed = feed_with(cfg2, [hang, hang, hang, hang, hang, hang, hang, hang], stop, heartbeat_s=0.2)
    beats: list[float] = []
    sd._heartbeat = lambda fs: beats.append(time.time())  # type: ignore[method-assign]
    reason = sd.loop(feed, max_seconds=1.5)
    hang.set()
    assert reason.startswith("--seconds") and len(beats) >= 3  # WS не подключился ни разу, heartbeat идёт
