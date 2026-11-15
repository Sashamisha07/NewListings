"""Логирование shadow: файл пишется напрямую, консоль — через неблокирующую очередь (QueueHandler/QueueListener).

Если консоль завесила процесс (QuickEdit в Windows, закрытый канал), блокируется только поток слушателя: очередь
переполняется, консольные строки теряются, файл лога и основной поток работают.
"""

from __future__ import annotations

import logging
import queue
from logging.handlers import QueueHandler, QueueListener, RotatingFileHandler

from .config import ShadowCfg


class DropQueueHandler(QueueHandler):
    def enqueue(self, record: logging.LogRecord) -> None:
        try:
            self.queue.put_nowait(record)
        except queue.Full:
            pass  # консоль не успевает: строка теряется только в консоли, в файле она есть


class ConsoleListener(QueueListener):
    def stop(self) -> None:
        """Остановка без ожидания завешенной консоли: поток слушателя — демон, ждём его не дольше 2 с."""
        t = getattr(self, "_thread", None)
        if t is None:
            return
        try:
            self.enqueue_sentinel()
        except queue.Full:
            pass
        t.join(timeout=2.0)
        self._thread = None


def setup_logging(level: int, fmt: str, sh: ShadowCfg, to_file: bool) -> ConsoleListener:
    root = logging.getLogger()
    root.setLevel(level)
    formatter = logging.Formatter(fmt)
    console = logging.StreamHandler()
    console.setFormatter(formatter)
    q: queue.Queue[logging.LogRecord] = queue.Queue(maxsize=sh.console_queue_size)
    root.addHandler(DropQueueHandler(q))
    if to_file:
        sh.log_file.parent.mkdir(parents=True, exist_ok=True)
        fh = RotatingFileHandler(sh.log_file, maxBytes=sh.log_max_bytes, backupCount=sh.log_backups, encoding="utf-8")
        fh.setFormatter(formatter)
        root.addHandler(fh)
    listener = ConsoleListener(q, console, respect_handler_level=True)
    listener.start()
    return listener
