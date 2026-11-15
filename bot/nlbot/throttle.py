"""Ограничитель частоты запросов к HTTP RPC и экспоненциальный бэкофф с джиттером и учётом Retry-After.

Часы, сон и генератор случайных чисел подставляются снаружи (тесты идут без реального ожидания).
"""

from __future__ import annotations

import random
import threading
import time
from collections.abc import Callable


def parse_retry_after(value: str | None) -> float | None:
    """Заголовок Retry-After в секундах (формат «число секунд»; дата и мусор -> None)."""
    try:
        return max(0.0, float(value)) if value else None
    except ValueError:
        return None


class Throttle:
    def __init__(self, min_interval_s: float = 0.0, backoff_base_s: float = 2.0, backoff_max_s: float = 30.0, jitter: float = 0.3,
                 retry_after_max_s: float = 120.0, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], object] = time.sleep, rng: Callable[[], float] = random.random) -> None:
        self.min_interval, self.base, self.max = min_interval_s, backoff_base_s, backoff_max_s
        self.jitter, self.ra_max = jitter, retry_after_max_s
        self.clock, self.sleep, self.rng = clock, sleep, rng
        self._lock = threading.Lock()
        self._next = 0.0

    def wait(self) -> None:
        """Глобальный ограничитель: не чаще одного запроса в min_interval_s на все потоки."""
        with self._lock:
            now = self.clock()
            at = max(now, self._next)
            self._next = at + self.min_interval
        if at > now:
            self.sleep(at - now)

    def delay(self, attempt: int, retry_after: float | None = None) -> float:
        """Пауза после неудачной попытки attempt (с нуля): base·2^attempt до max, джиттер вниз до jitter, не меньше Retry-After."""
        d = min(self.max, self.base * 2.0**attempt)
        d *= 1.0 - self.jitter * self.rng()
        return max(d, min(retry_after, self.ra_max)) if retry_after is not None else d

    def backoff(self, attempt: int, retry_after: float | None = None) -> float:
        d = self.delay(attempt, retry_after)
        self.sleep(d)
        return d
