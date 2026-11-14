"""Правило выхода «через N с после сигнала»: блок выхода, запрет входа не раньше выхода, варианты в журнале и CSV."""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

from nlbot.config import Config
from nlbot.journal import Journal
from nlbot.report import exit_rows, exits_section, write_exits_csv
from nlbot.risk import BLOCK_ENTRY_AFTER_EXIT, entry_vs_exit, exit_block

FAST = 57_000_000  # период блоков 0,2 с
SLOW = 53_000_000  # до block_time_switch_block: 2 с


@pytest.mark.parametrize(("n", "blocks"), [(3.0, 15), (4.0, 20), (5.0, 25), (6.0, 30), (7.0, 35), (8.0, 40), (0.1, 1)])
def test_exit_block_from_signal(cfg: Config, n: float, blocks: int) -> None:
    assert exit_block(cfg.network, FAST, n) == FAST + blocks


def test_exit_block_slow_period(cfg: Config) -> None:
    assert exit_block(cfg.network, SLOW, 4.0) == SLOW + 2
    assert exit_block(cfg.network, SLOW, 5.0) == SLOW + 3  # вверх


def test_config_exit_rule(cfg: Config) -> None:
    assert cfg.trading.exit_after_signal_s > 0
    assert cfg.shadow.exit_variants_s == (3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 12.0)


def test_entry_vs_exit() -> None:
    assert entry_vs_exit(FAST + 4, FAST + 20).allowed
    assert entry_vs_exit(FAST + 19, FAST + 20).allowed
    for b in (FAST + 20, FAST + 21):
        d = entry_vs_exit(b, FAST + 20)
        assert not d.allowed and d.reason == BLOCK_ENTRY_AFTER_EXIT


def test_exit_variants_csv(tmp_path: Path) -> None:
    j = Journal(tmp_path / "j.sqlite")
    sid = j.insert("shadow", source="historical", status="done", pool_id="0xaa", signal_block=100, block_ts_ms=1_794_268_800_000.0,
                   recv_ms=10.0, signed_ms=330.0, entry_block=104, exit_block=115, risk_decision="would_enter", risk_reason="ok",
                   liq_removed_before_entry=0)
    j.insert("shadow_exits", shadow_id=sid, exit_after_signal_s=3.0, exit_block=115, exit_status="evaluated", hyp_net_usd=-0.02,
             sim_usd=-0.01, liq_removed=0)
    j.insert("shadow_exits", shadow_id=sid, exit_after_signal_s=4.0, exit_block=120, exit_status="evaluated", hyp_net_usd=1.0,
             sim_usd=1.2, liq_removed=1, liq_removed_block=110, liq_removed_after_entry_ms=1200.0)
    rows = exit_rows(j, 300.0)
    assert [r["hold_blocks"] for r in rows] == [11, 16] and rows[0]["entry_offset_blocks"] == 4
    assert rows[0]["ready_after_block_ms"] == 620.0 and rows[0]["signal_utc"] == "2026-11-10 00:00:00"
    txt = "\n".join(exits_section(rows))
    assert "| 4 | 1 | 1 | сумма +1.00 $" in txt and "| 1 (1200) |" in txt
    out = tmp_path / "x.csv"
    write_exits_csv(rows, out)
    got = list(csv.DictReader(out.open(encoding="utf-8")))
    assert len(got) == 2 and got[1]["liq_removed_after_entry_ms"] == "1200.0"
    j.close()
