"""Часы: SNTP-сверка при старте и разница «получено − метка блока» по всем заголовкам.

Метка блока Base (timestampMs) — часы секвенсора. d = recv_ms − timestampMs = задержка доставки + смещение
наших часов. Задержка доставки не может быть отрицательной, поэтому min(d) — верхняя граница смещения часов
(«наши часы отстают не больше чем на −min(d), если min(d) < 0»). Отделить смещение от задержки без внешнего
эталона нельзя: SNTP (если UDP/123 доступен) даёт такой эталон с точностью ~RTT/2.
"""

from __future__ import annotations

import socket
import struct
import time

from .latency import percentile

NTP_EPOCH = 2208988800


def sntp_offset(server: str, timeout_s: float = 2.0) -> tuple[float, float] | None:
    """(смещение наших часов относительно сервера, мс; RTT, мс) или None, если сервер недоступен."""
    if not server:
        return None
    pkt = b"\x23" + 47 * b"\0"  # LI=0, VN=4, mode=3 (client)
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.settimeout(timeout_s)
            t0 = time.time()
            s.sendto(pkt, (server, 123))
            data, _ = s.recvfrom(48)
            t3 = time.time()
    except OSError:
        return None
    if len(data) < 48:
        return None
    rs, rf, ts, tf = struct.unpack("!II", data[32:40]) + struct.unpack("!II", data[40:48])
    t1 = rs - NTP_EPOCH + rf / 2**32
    t2 = ts - NTP_EPOCH + tf / 2**32
    server_minus_local = ((t1 - t0) + (t2 - t3)) / 2
    return -server_minus_local * 1000.0, ((t3 - t0) - (t2 - t1)) * 1000.0


class HeadDeltas:
    """Выборка d = recv_ms − timestampMs по заголовкам за интервал heartbeat (сбрасывается после сводки)."""

    def __init__(self) -> None:
        self.xs: list[float] = []

    def add(self, recv_ms: float, ts_ms: float) -> None:
        self.xs.append(recv_ms - ts_ms)

    def take(self) -> dict[str, float | None]:
        xs, self.xs = self.xs, []
        if not xs:
            return {"n": 0, "min": None, "p50": None, "p90": None, "max": None}
        return {"n": len(xs), "min": min(xs), "p50": percentile(xs, 0.5), "p90": percentile(xs, 0.9), "max": max(xs)}
