"""Журнал SQLite и отчёт."""

from __future__ import annotations

from pathlib import Path

import pytest

from nlbot.journal import Journal
from nlbot.report import report


def test_journal_roundtrip_and_report(tmp_path: Path) -> None:
    j = Journal(tmp_path / "j.sqlite")
    sid = j.signal(mode="replay", strategy="s", pool_id="0xabc", token="0xt", pool_init_block=1, signal_block=10, signal_ts=1.0,
                   signal_tx="0x1", signal_addr="0xa", detect_lag_s=0.0, decision="enter", decision_reason="ok")
    tid = j.trade(signal_id=sid, mode="replay", pool_id="0xabc", signal_block=10, buy_block=25, sell_block=45, result_usd=1.5,
                  expected_usd=1.4, sold=1, exit_reason="timer", signal_to_buy_s=3.0, stake_wei=str(10**30))
    j.update_trade(tid, stop_reason="x")
    j.risk_event(2.0, "replay", "halt", "sell_execution_error", tid)
    t = j.rows("trades", "replay")[0]
    assert t["stake_wei"] == str(10**30) and t["stop_reason"] == "x"
    txt = report(j, "replay")
    assert "Сигналов 1, сделок 1, событий риска 1" in txt and "+1.50" in txt and "+1.40" in txt
    j.clear_mode("replay")
    assert j.rows("trades") == [] and j.rows("signals") == []
    with pytest.raises(KeyError):
        j.trade(bogus=1)
    j.close()
