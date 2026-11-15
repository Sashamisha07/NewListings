"""Сторож heartbeat: отдельный поток следит за временем последней записи heartbeat.

Нет heartbeat дольше warn_s — WARNING в лог (раз в warn_s), дольше kill_s — CRITICAL и завершение процесса с ненулевым
кодом (os._exit: основной поток может быть заблокирован), чтобы Планировщик задач Windows / systemd перезапустил shadow.
Часы и функция завершения подставляются снаружи (тесты без реального ожидания).
"""

from __future__ import annotations

import logging
import os
import threading
import time
from collections.abc import Callable

from .config import ShadowCfg

log = logging.getLogger(__name__)


def hard_exit(code: int) -> None:
    logging.shutdown()
    os._exit(code)


class Watchdog:
    def __init__(self, sh: ShadowCfg, clock: Callable[[], float] = time.monotonic, exit_fn: Callable[[int], None] = hard_exit) -> None:
        self.warn_s, self.kill_s, self.check_s, self.code = sh.watchdog_warn_s, sh.watchdog_kill_s, sh.watchdog_check_s, sh.watchdog_exit_code
        self.clock, self.exit_fn = clock, exit_fn
        self._last = self._warned = clock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def beat(self) -> None:
        self._last = self._warned = self.clock()

    def check(self) -> str:
        """Одна проверка: "ok" | "warn" | "kill"."""
        now = self.clock()
        silent = now - self._last
        if silent >= self.kill_s:
            log.critical("watchdog: no heartbeat for %.0f s (limit %.0f s): exit with code %d", silent, self.kill_s, self.code)
            self.exit_fn(self.code)
            return "kill"
        if silent >= self.warn_s and now - self._warned >= self.warn_s:
            self._warned = now
            log.warning("watchdog: no heartbeat for %.0f s (warn %.0f s, exit at %.0f s)", silent, self.warn_s, self.kill_s)
            return "warn"
        return "ok"

    def start(self) -> None:
        self.beat()
        self._thread = threading.Thread(target=self._run, name="watchdog", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.wait(self.check_s):
            self.check()

    def stop(self) -> None:
        self._stop.set()
