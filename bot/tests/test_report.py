"""Отчёт shadow по журналу: задержка по стадиям, гипотетический результат, снятие ликвидности, стопы (без сети)."""

from __future__ import annotations

from pathlib import Path

from nlbot.journal import Journal
from nlbot.report import report


def test_shadow_report(tmp_path: Path) -> None:
    j = Journal(tmp_path / "j.sqlite")
    run = j.insert("runs", mode="shadow", source="live", started_ts=1_794_000_000.0, ws_url="wss://x", http_url="https://x")
    j.update("runs", run, stopped_ts=1_794_000_600.0, stop_reason="--seconds 600", heads=3000, ws_connects=2, ws_drops=1, gaps=1,
             gap_blocks=7)
    j.insert("heartbeat", run_id=run, ts=1.0, head=10, heads=300, channel="ws", d_n=300, d_min=-40.0, d_p50=10.0, d_p90=60.0,
             d_max=250.0, rss_mb=120.0)
    base = {"run_id": run, "source": "live", "status": "done", "block_ts_ms": 1000.0, "recv_ms": 1100.0, "detected_ms": 1300.0,
            "quoted_ms": 1500.0, "estimated_ms": 1700.0, "signed_ms": 1710.0, "risk_reason": "ok", "l_entry": "100", "l_exit": "100"}
    j.insert("shadow", **base, pool_id="0xaaaa", signal_block=100, entry_block=104, exit_block=124, hyp_net_usd=1.5, sim_usd=2.0,
             risk_decision="would_enter", liq_removed=0, liq_removed_before_entry=0)
    j.insert("shadow", **{**base, "signed_ms": 2010.0, "l_exit": "0"}, pool_id="0xbbbb", signal_block=200, entry_block=205,
             exit_block=225, hyp_net_usd=-9.0, sim_usd=-8.0, risk_decision="would_enter", liq_removed=1, liq_removed_block=210,
             liq_removed_after_entry_ms=1000.0, liq_removed_before_entry=0, stops="liquidity_removed_before_exit")
    j.insert("shadow", run_id=run, source="synthetic", status="latency_only", block_ts_ms=0.0, recv_ms=50.0, detected_ms=150.0,
             quoted_ms=250.0, estimated_ms=350.0, signed_ms=353.0)
    j.risk_event(2.0, "shadow", "would_halt", "liquidity_removed_before_exit", 2)
    txt = report(j, "shadow")
    assert "| 1 | live | 2026-" in txt and "2 / 1" in txt and "1 (7)" in txt
    assert "по 300 заголовкам: min -40 мс" in txt and "отстают от секвенсора не меньше чем на 40 мс" in txt
    assert "Сигналы: live 2, synthetic 1" in txt
    assert "| block_to_ready | 2 | 860 | 980 | 1010 |" in txt  # 710 и 1010 мс
    assert "| recv_to_ready | 1 | 303 | 303 | 303 |" in txt  # синтетика
    assert "Quoter, без нашего влияния (консервативно), за вычетом газа: сумма -7.50 $, медиана -3.750 $, в плюсе 1/2" in txt
    assert "sim, с нашим влиянием: сумма -6.00 $" in txt and "Quoter − sim: в среднем -0.750 $" in txt
    assert "раньше выхода (ModifyLiquidity < 0 в блоках [B, X)): **1 из 2**" in txt and "блок 210, через 1000 мс" in txt
    assert "меньше, чем на конце B−1: 1" in txt and "liquidity_removed_before_exit x1" in txt
    j.close()
