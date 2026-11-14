"""Задержка по стадиям, перцентили, блок гипотетического входа, метки блока, часы (без сети)."""

from __future__ import annotations

import pytest

from nlbot.clock import HeadDeltas, sntp_offset
from nlbot.latency import block_ts_ms, entry_block, percentile, stages, summary


def test_stages_from_moments() -> None:
    row = {"block_ts_ms": 1000.0, "recv_ms": 1080.0, "detected_ms": 1200.0, "quoted_ms": 1350.0, "estimated_ms": 1500.0, "signed_ms": 1504.0}
    s = stages(row)
    assert s == {"block_to_recv": 80.0, "recv_to_detected": 120.0, "detected_to_quoted": 150.0, "quoted_to_estimated": 150.0,
                 "estimated_to_signed": 4.0, "recv_to_ready": 424.0, "block_to_ready": 504.0}
    assert stages({**row, "recv_ms": None})["block_to_recv"] is None


def test_percentile_and_summary() -> None:
    xs = [5.0, 1.0, 3.0, 2.0, 4.0]
    assert percentile(xs, 0.5) == 3.0 and percentile(xs, 0.9) == pytest.approx(4.6) and percentile(xs, 0.0) == 1.0
    assert summary(xs) == {"n": 5.0, "median": 3.0, "p90": pytest.approx(4.6), "max": 5.0}
    assert summary([]) is None
    with pytest.raises(ValueError):
        percentile([], 0.5)


def test_entry_block_first_block_after_ready() -> None:
    # блок сигнала S с меткой 10_000 мс, блоки через 200 мс
    assert entry_block(100, 10_000, 10_150, 200) == 101  # готово до метки S+1 -> в S+1
    assert entry_block(100, 10_000, 10_200, 200) == 102  # ровно на метке S+1 -> уже S+2
    assert entry_block(100, 10_000, 12_999, 200) == 115
    assert entry_block(100, 10_000, 9_950, 200) == 101  # часы: готово «раньше» блока
    assert entry_block(100, 10_000, 10_150, 200, send_overhead_ms=100) == 102


def test_block_ts_ms_exact_or_seconds() -> None:
    assert block_ts_ms({"timestamp": "0x10", "timestampMs": "0x3e81"}) == (16001.0, True)
    assert block_ts_ms({"timestamp": "0x10"}) == (16000.0, False)
    assert block_ts_ms({"blockTimestamp": "0x10", "blockTimestampMs": "0x3e85"}, "blockTimestamp", "blockTimestampMs") == (16005.0, True)


def test_head_deltas_window_resets() -> None:
    d = HeadDeltas()
    for r, t in ((1000.0, 1050.0), (2000.0, 1990.0), (3000.0, 2970.0)):
        d.add(r, t)
    s = d.take()
    assert s["n"] == 3 and s["min"] == -50.0 and s["max"] == 30.0 and s["p50"] == 10.0
    assert d.take()["n"] == 0
    assert sntp_offset("") is None
