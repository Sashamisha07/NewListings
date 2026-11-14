"""Задержка по сигналу: моменты (мс, часы этой машины) -> стадии; статистика; блок гипотетического входа.

Моменты одной строки журнала shadow:
  block_ts_ms  — метка блока сигнала (timestampMs узла; без него — timestamp * 1000, точность 1 с);
  recv_ms      — получен лог сигнала (сразу после recv() сокета);
  detected_ms  — детектор выдал сигнал (включая eth_getTransactionByHash для tx.from);
  quoted_ms    — котировка Quoter (eth_call) получена;
  estimated_ms — calldata собран и eth_estimateGas вернулся (или отказал);
  signed_ms    — покупка, approve и Permit2.approve подписаны эфемерным ключом: «готово к отправке».
block_to_recv включает смещение часов этой машины относительно часов секвенсора (см. clock.py).
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from typing import Any

STAGES: tuple[tuple[str, str, str], ...] = (
    ("block_to_recv", "block_ts_ms", "recv_ms"),
    ("recv_to_detected", "recv_ms", "detected_ms"),
    ("detected_to_quoted", "detected_ms", "quoted_ms"),
    ("quoted_to_estimated", "quoted_ms", "estimated_ms"),
    ("estimated_to_signed", "estimated_ms", "signed_ms"),
    ("recv_to_ready", "recv_ms", "signed_ms"),
    ("block_to_ready", "block_ts_ms", "signed_ms"),
)


def stages(row: Mapping[str, Any]) -> dict[str, float | None]:
    """Длительность каждой стадии в мс (None, если одного из моментов нет)."""
    out: dict[str, float | None] = {}
    for name, a, b in STAGES:
        x, y = row.get(a), row.get(b)
        out[name] = None if x is None or y is None else float(y) - float(x)
    return out


def percentile(xs: Sequence[float], q: float) -> float:
    """Линейная интерполяция между порядковыми статистиками (как numpy по умолчанию)."""
    if not xs:
        raise ValueError("empty sample")
    s = sorted(xs)
    k = (len(s) - 1) * q
    lo, hi = math.floor(k), math.ceil(k)
    return s[lo] + (s[hi] - s[lo]) * (k - lo)


def summary(xs: Sequence[float]) -> dict[str, float] | None:
    """n, медиана, p90, max (None для пустой выборки)."""
    if not xs:
        return None
    return {"n": float(len(xs)), "median": percentile(xs, 0.5), "p90": percentile(xs, 0.9), "max": max(xs)}


def block_ts_ms(obj: Mapping[str, Any], ts_key: str = "timestamp", ms_key: str = "timestampMs") -> tuple[float, bool]:
    """(метка блока в мс, точная ли): timestampMs, если узел его отдаёт, иначе timestamp * 1000."""
    v = obj.get(ms_key)
    if v is not None:
        return float(int(str(v), 16) if str(v).startswith("0x") else int(v)), True
    t = obj[ts_key]
    return float(int(str(t), 16) if str(t).startswith("0x") else int(t)) * 1000.0, False


def entry_block(signal_block: int, signal_ts_ms: float, ready_ms: float, block_ms: float, send_overhead_ms: float = 0.0) -> int:
    """Блок, в который попала бы покупка: первый блок с меткой строго позже момента готовности (+ отправка).

    Метки блоков идут ровно через block_ms (Base: 200 мс). Готовность раньше метки блока сигнала (часы) -> S + 1.
    """
    dt = ready_ms + send_overhead_ms - signal_ts_ms
    if dt < 0:
        return signal_block + 1
    return signal_block + int(dt // block_ms) + 1
