"""Устойчивость shadow без сети: бэкофф и ограничитель RPC, rpc_error не роняет цикл, сторож, дозаполнение и пропуск разрыва,
запоздалые сигналы, неблокирующая консоль, RSS."""

from __future__ import annotations

import logging
import sys
import threading
import time
from dataclasses import replace
from pathlib import Path
from queue import Queue
from typing import Any

import pytest
import requests
from eth_abi.abi import encode

from nlbot.chain import ChainState, RpcClient, RpcError, RpcFailure
from nlbot.config import Config
from nlbot.feed import FeedItem, LiveFeed
from nlbot.journal import Journal
from nlbot.logsetup import DropQueueHandler, setup_logging
from nlbot.readiness import Ready
from nlbot.shadow import Shadow
from nlbot.sysinfo import rss_mb
from nlbot.throttle import Throttle, parse_retry_after
from nlbot.watchdog import Watchdog
from nlbot.wsrpc import WsMsg

from .test_detector import CREATOR, funding, init, mint, run, swap
from .test_shadow_parts import FakeRpc, rpc_log


class Clock:
    def __init__(self) -> None:
        self.t = 0.0
        self.sleeps: list[float] = []

    def now(self) -> float:
        return self.t

    def sleep(self, d: float) -> None:
        self.sleeps.append(d)
        self.t += d


class Resp:
    def __init__(self, status: int, body: dict[str, Any] | None = None, headers: dict[str, str] | None = None) -> None:
        self.status_code, self.body, self.headers = status, body or {}, headers or {}

    def json(self) -> dict[str, Any]:
        return self.body


class Session:
    def __init__(self, script: list[Any]) -> None:
        self.script, self.calls = script, 0

    def post(self, url: str, json: Any, timeout: float) -> Resp:
        self.calls += 1
        x = self.script.pop(0)
        if isinstance(x, Exception):
            raise x
        return x  # type: ignore[no-any-return]


def client(script: list[Any], clock: Clock, retries: int = 4, min_interval: float = 0.0) -> tuple[RpcClient, Session]:
    th = Throttle(min_interval, 1.0, 30.0, 0.3, 120.0, clock=clock.now, sleep=clock.sleep, rng=lambda: 0.0)
    c = RpcClient("https://example.invalid", retries=retries, throttle=th)
    s = Session(script)
    c.s = s  # type: ignore[assignment]
    return c, s


def test_throttle_limiter_spaces_requests() -> None:
    ck = Clock()
    th = Throttle(0.1, clock=ck.now, sleep=ck.sleep)
    for _ in range(4):
        th.wait()
    assert ck.sleeps == pytest.approx([0.1, 0.1, 0.1]) and ck.t == pytest.approx(0.3)  # не чаще 10 запросов/с


def test_backoff_exponential_jitter_and_retry_after() -> None:
    lo = Throttle(backoff_base_s=1.0, backoff_max_s=30.0, jitter=0.3, rng=lambda: 0.0)
    hi = Throttle(backoff_base_s=1.0, backoff_max_s=30.0, jitter=0.3, rng=lambda: 1.0)
    assert [lo.delay(k) for k in range(7)] == [1, 2, 4, 8, 16, 30, 30]
    assert hi.delay(2) == pytest.approx(4 * 0.7)  # джиттер уменьшает паузу не больше чем на 30 %
    assert lo.delay(0, retry_after=7.0) == 7.0 and lo.delay(3, retry_after=2.0) == 8.0  # не меньше Retry-After
    assert lo.delay(0, retry_after=9999.0) == 120.0  # но не больше retry_after_max_s
    assert parse_retry_after("7") == 7.0 and parse_retry_after("Wed, 21 Oct 2026 07:28:00 GMT") is None and parse_retry_after(None) is None


def test_rpc_client_retries_429_with_retry_after_then_succeeds() -> None:
    ck = Clock()
    c, s = client([Resp(429, headers={"Retry-After": "7"}), Resp(502), requests.Timeout("t"), Resp(200, {"result": "0x10"})], ck)
    assert c.call("eth_blockNumber") == "0x10"
    assert s.calls == 4 and c.retried == 3
    assert ck.sleeps == [7.0, 2.0, 4.0]  # Retry-After, затем экспонента 1·2^k


def test_rpc_client_gives_up_with_rpcfailure_and_rpc_error_is_not_retried() -> None:
    ck = Clock()
    c, s = client([Resp(429)] * 3, ck, retries=3)
    with pytest.raises(RpcFailure, match="after 3 attempts") as ei:
        c.call("eth_getTransactionByHash", ["0x1"])
    assert isinstance(ei.value, RuntimeError) and s.calls == 3 and len(ck.sleeps) == 2  # после последней попытки не спим
    c2, s2 = client([Resp(200, {"error": {"code": -32000, "message": "x"}})], ck)
    with pytest.raises(RpcError):
        c2.call("eth_call")
    assert s2.calls == 1


def make_shadow(cfg: Config, tmp_path: Path) -> Shadow:
    sd = Shadow(replace(cfg, shadow=replace(cfg.shadow, sim=False)), Journal(tmp_path / "j.sqlite"), threading.Event())
    sd.run_id = sd.j.insert("runs", mode="shadow", source="live", started_ts=1.0)
    return sd


def swap_log(cfg: Config, block: int) -> dict[str, Any]:
    return {**rpc_log(block, 1), "address": cfg.contracts.pool_manager, "topics": [cfg.topics.swap, "0x" + "11" * 32, "0x" + "00" * 32]}


def test_rpc_failure_on_event_is_journaled_and_loop_survives(cfg: Config, tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    sd = make_shadow(cfg, tmp_path)

    def boom(method: str, params: list[Any]) -> Any:
        raise RpcFailure(f"rpc {method} failed after 6 attempts: HTTP 429")

    class Down(FakeRpc):
        retried = 5

    sd.rpc = Down(boom)  # type: ignore[assignment]
    with caplog.at_level(logging.WARNING):
        sd._on_log(FeedItem("log", 1.0, swap_log(cfg, 77), "ws"))  # не бросает
        sd._on_log(FeedItem("log", 2.0, swap_log(cfg, 78), "ws"))
    ev = sd.j.all_rows("feed_events")
    assert [(e["kind"], e["block_from"]) for e in ev] == [("rpc_error", 77), ("rpc_error", 78)] and "HTTP 429" in ev[0]["detail"]
    assert sd.events["rpc_error"] == 2 and any("rpc error on log" in r.message for r in caplog.records)
    sd._heartbeat(LiveFeed(sd.sh, "ua", sd.rpc, {}, sd.stop, sd.event).stats)
    hb = sd.j.all_rows("heartbeat")[0]
    assert (hb["rpc_errors"], hb["rpc_retries"]) == (2, 5) and hb["rss_mb"] > 1
    sd.queue.finish()


def test_late_signal_from_gap_is_marked_and_not_live(cfg: Config, tmp_path: Path) -> None:
    sd = make_shadow(cfg, tmp_path)

    def h(method: str, params: list[Any]) -> Any:
        if method == "eth_getBlockByNumber":
            return {"number": params[0], "timestamp": hex(1_700_000_000), "baseFeePerGas": "0x1"}
        if method == "eth_call":
            return "0x" + encode(["uint160", "int24", "uint24", "uint24"], [2**96, 0, 0, 0]).hex()
        raise AssertionError(method)

    class Probe:
        def run(self, *a: Any, **k: Any) -> Ready:
            return Ready(5.0, 6.0, 7.0, 10**15, 1, 150_000, "ok", 300, "0xab")

    sd.rpc = FakeRpc(h)  # type: ignore[assignment]
    sd.state, sd.probe = ChainState(sd.rpc, cfg), Probe()  # type: ignore[assignment]
    i = init(cfg, 100)
    _, sigs = run(cfg, [funding(cfg, 50, [CREATOR]), i, mint(i), swap(cfg, 120)])
    it = FeedItem("log", 9e12, {**rpc_log(120, 1), "blockTimestamp": hex(1_700_000_000)}, "gap")
    sd._on_signal(sigs[0], it, 1000.0, 1001.0)
    row, sig = sd.j.rows("shadow")[0], sd.j.rows("signals")[0]
    assert row["source"] == "late" and row["channel"] == "gap"
    assert row["recv_ms"] == 1000.0  # «получено» = начало обработки, а не время дозаполнения
    assert sig["detect_lag_s"] is None
    sd.queue.finish()


def gap_feed(cfg: Config, handler: Any, **over: Any) -> tuple[LiveFeed, FakeRpc, list[tuple[str, dict[str, Any]]]]:
    notes: list[tuple[str, dict[str, Any]]] = []
    rpc = FakeRpc(handler)
    sh = replace(cfg.shadow, **over)
    feed = LiveFeed(sh, "ua", rpc, {"a": {"address": "0x1"}}, threading.Event(), lambda kind, **kw: notes.append((kind, kw)))  # type: ignore[arg-type]
    return feed, rpc, notes


def logs_in_range(method: str, params: list[Any]) -> Any:
    lo, hi = int(params[0]["fromBlock"], 16), int(params[0]["toBlock"], 16)
    return [rpc_log(b, 1) for b in range(lo, hi + 1)]


def test_gap_within_limit_is_read_in_chunks_and_marked_late(cfg: Config) -> None:
    feed, rpc, notes = gap_feed(cfg, logs_in_range, getlogs_chunk_blocks=4, max_gap_blocks=100)
    list(feed._advance(100))
    got = list(feed._advance(111))  # пропуск: с блока курсора 100 по 110
    assert [it.block for it in got] == list(range(100, 111)) and {it.channel for it in got} == {"gap"}
    spans = [(int(p[0]["fromBlock"], 16), int(p[0]["toBlock"], 16)) for _, p in rpc.calls]
    assert spans == [(100, 103), (104, 107), (108, 110)]  # порциями по 4 блока
    assert notes == [] and feed.stats.gaps == 1 and feed.stats.gap_blocks == 11


def test_gap_longer_than_limit_is_skipped_with_event(cfg: Config) -> None:
    feed, rpc, notes = gap_feed(cfg, logs_in_range, max_gap_blocks=100)
    list(feed._advance(1000))
    assert list(feed._advance(1000 + 270_000)) == [] and rpc.calls == []  # 15 часов: ни одного запроса
    assert notes[0][0] == "gap_skipped" and notes[0][1]["block_from"] == 1000 and notes[0][1]["block_to"] == 1000 + 269_999
    assert feed.stats.gaps_skipped == 1 and feed.stats.gap_skipped_blocks == 270_000 and feed.cursor == 1000 + 270_000


def test_gap_chunk_failure_is_journaled_and_next_chunk_is_read(cfg: Config) -> None:
    def h(method: str, params: list[Any]) -> Any:
        if params[0]["fromBlock"] == hex(100):
            raise RpcFailure("rpc eth_getLogs failed after 6 attempts: HTTP 429")
        return logs_in_range(method, params)

    feed, _, notes = gap_feed(cfg, h, getlogs_chunk_blocks=4, max_gap_blocks=100)
    list(feed._advance(100))
    got = list(feed._advance(111))
    assert [it.block for it in got] == [104, 105, 106, 107, 108, 109, 110]  # 100..103 потеряна, остальные дочитаны
    assert [(k, kw["block_from"], kw["block_to"]) for k, kw in notes] == [("rpc_error", 100, 103)]


def test_ws_backlog_is_dropped_and_triggers_reconnect(cfg: Config) -> None:
    feed, _, _ = gap_feed(cfg, logs_in_range, ws_backlog_msgs=3, head_stale_s=0.05)
    q: Queue[WsMsg] = Queue()
    for b in range(10):
        q.put(WsMsg("heads", 1.0, {"number": hex(b), "timestamp": "0x1"}))
    assert list(feed._ws_loop(q)) == []  # накопленные сообщения не обрабатываются как живые
    assert feed.cursor is None


def test_watchdog_warns_then_exits_with_injected_clock(cfg: Config, caplog: pytest.LogCaptureFixture) -> None:
    ck, exits = Clock(), list[int]()
    wd = Watchdog(cfg.shadow, clock=ck.now, exit_fn=exits.append)
    assert (cfg.shadow.watchdog_warn_s, cfg.shadow.watchdog_kill_s) == (300.0, 900.0)
    with caplog.at_level(logging.WARNING):
        ck.t = 299
        assert wd.check() == "ok"
        ck.t = 300
        assert wd.check() == "warn"
        ck.t = 400
        assert wd.check() == "ok"  # WARNING не чаще раза в warn_s
        ck.t = 600
        assert wd.check() == "warn"
        wd.beat()  # heartbeat пришёл
        ck.t = 700
        assert wd.check() == "ok" and exits == []
        ck.t = 600 + 900  # молчание 900 с
        assert wd.check() == "kill"
    assert exits == [cfg.shadow.watchdog_exit_code] and cfg.shadow.watchdog_exit_code != 0
    assert [r.levelname for r in caplog.records if "watchdog" in r.message] == ["WARNING", "WARNING", "CRITICAL"]


def test_watchdog_thread_calls_check(cfg: Config) -> None:
    hits = threading.Event()
    wd = Watchdog(replace(cfg.shadow, watchdog_check_s=0.01, watchdog_warn_s=0.0, watchdog_kill_s=0.0), exit_fn=lambda code: hits.set())
    wd.start()
    assert hits.wait(2.0)
    wd.stop()


def test_rss_mb_is_plausible() -> None:
    v = rss_mb()
    assert 5.0 < v < 100_000.0
    blob = bytearray(60 * 1024 * 1024)
    blob[::4096] = b"x" * len(blob[::4096])
    assert rss_mb() > v + 30  # замер реагирует на выделение памяти
    del blob


def test_drop_queue_handler_never_blocks() -> None:
    q: Queue[logging.LogRecord] = Queue(maxsize=2)
    h = DropQueueHandler(q)
    for i in range(5):
        h.handle(logging.LogRecord("x", logging.INFO, "f", 1, f"m{i}", None, None))
    assert q.qsize() == 2


def test_blocked_console_does_not_block_file_log(cfg: Config, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    release = threading.Event()

    class Stuck:
        def write(self, s: str) -> int:
            release.wait(10)
            return len(s)

        def flush(self) -> None:
            pass

    monkeypatch.setattr(sys, "stderr", Stuck())
    sh = replace(cfg.shadow, log_file=tmp_path / "logs" / "shadow.log", console_queue_size=5)
    root = logging.getLogger()
    before = list(root.handlers)
    listener = setup_logging(logging.INFO, "%(message)s", sh, to_file=True)
    try:
        t0 = time.time()
        for i in range(50):
            logging.getLogger("t").info("line %d", i)
        assert time.time() - t0 < 2.0  # консоль завешена, а логирование не блокируется
        assert "line 49" in sh.log_file.read_text(encoding="utf-8")  # и файл получил все строки
    finally:
        release.set()
        listener.stop()
        for hd in list(root.handlers):
            if hd not in before:
                root.removeHandler(hd)
                hd.close()
