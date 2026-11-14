"""Риск: лимиты, стопы, kill switch (без сети)."""

from __future__ import annotations

import dataclasses
from pathlib import Path

import pytest

from nlbot.config import Config, RiskCfg
from nlbot.risk import (
    BLOCK_DAILY,
    BLOCK_KILL,
    BLOCK_OPEN,
    BLOCK_TURNOVER,
    STOP_LIQUIDITY,
    STOP_SELL_ERROR,
    STOP_SIM,
    Outcome,
    RiskManager,
    clear_kill,
    sim_shortfall,
    write_kill,
)

DAY = 1794000000.0  # 2026-11-11 ...


@pytest.fixture
def rc(cfg: Config, tmp_path: Path) -> RiskCfg:
    return dataclasses.replace(cfg.risk, kill_file=tmp_path / "KILL")


def trade(rm: RiskManager, i: int, res: float, exp: float | None = None, ts: float = DAY, **kw: bool) -> list[str]:
    assert rm.can_enter(ts).allowed
    rm.on_open(i, rm.cfg.stake_usd)
    return rm.on_close(Outcome(i, ts, rm.cfg.stake_usd, res, exp, True, **kw))


def test_config_values(rc: RiskCfg) -> None:
    assert (rc.stake_usd, rc.total_turnover_limit_usd, rc.daily_loss_limit_usd) == (10.0, 200.0, 30.0)
    assert (rc.sim_check_min_trades, rc.sim_shortfall_limit) == (5, 0.30)


def test_turnover_limit_20_trades(rc: RiskCfg) -> None:
    rm = RiskManager(rc)
    for i in range(20):
        trade(rm, i, +1.0, ts=DAY + i)
    d = rm.can_enter(DAY + 100)
    assert not d.allowed and d.reason == BLOCK_TURNOVER
    assert rm.turnover_usd == 200.0


def test_one_position_at_a_time(rc: RiskCfg) -> None:
    rm = RiskManager(rc)
    rm.on_open(1, 10.0)
    assert rm.can_enter(DAY).reason == BLOCK_OPEN
    with pytest.raises(RuntimeError):
        rm.on_open(2, 10.0)


def test_daily_loss_blocks_until_next_utc_day(rc: RiskCfg) -> None:
    rm = RiskManager(rc)
    trade(rm, 1, -10.0)
    trade(rm, 2, -10.0)
    assert rm.can_enter(DAY).allowed  # -20 > -30
    trade(rm, 3, -10.0)
    assert rm.can_enter(DAY + 60).reason == BLOCK_DAILY
    assert rm.can_enter(DAY + 86400).allowed  # следующие сутки
    assert rm.halted is None and not rc.kill_file.exists()  # дневной лимит не выключает бота


def test_liquidity_removed_halts_immediately(rc: RiskCfg) -> None:
    rm = RiskManager(rc)
    rm.on_open(1, 10.0)
    assert rm.on_liquidity_removed(1, DAY) == STOP_LIQUIDITY
    stops = rm.on_close(Outcome(1, DAY, 10.0, -10.0, 0.0, False, liquidity_removed=True))
    assert STOP_LIQUIDITY in stops and rm.halted == STOP_LIQUIDITY
    assert not rm.can_enter(DAY).allowed and rc.kill_file.exists()


def test_sell_error_halts(rc: RiskCfg) -> None:
    rm = RiskManager(rc)
    assert trade(rm, 1, -10.0, sell_error=True) == [STOP_SELL_ERROR]
    assert not rm.can_enter(DAY).allowed


def test_sim_shortfall_formula() -> None:
    os_ = [Outcome(i, DAY, 10.0, r, e, True) for i, (r, e) in enumerate([(1.0, 2.0), (0.0, 1.0), (5.0, 5.0)])]
    n, m = sim_shortfall(os_)
    assert n == 3 and m == pytest.approx((-0.1 - 0.1 + 0.0) / 3)
    assert sim_shortfall([Outcome(1, DAY, 10.0, 1.0, None, True)]) == (0, None)


def test_sim_shortfall_needs_5_trades(rc: RiskCfg) -> None:
    rm = RiskManager(rc)
    for i in range(4):
        assert trade(rm, i, -4.0, 0.0, ts=DAY + i * 86400) == []  # -40 % каждая, но сделок < 5
    assert trade(rm, 4, -4.0, 0.0, ts=DAY + 4 * 86400) == [STOP_SIM]
    assert rm.halted == STOP_SIM


def test_sim_shortfall_at_threshold_not_triggered(rc: RiskCfg) -> None:
    rm = RiskManager(rc)
    for i in range(6):
        assert trade(rm, i, 0.0, 3.0, ts=DAY + i * 86400) == []  # ровно -30 % — не хуже порога


def test_kill_switch_file_and_clear(rc: RiskCfg) -> None:
    rm = RiskManager(rc)
    write_kill(rc.kill_file, "manual")
    assert rm.can_enter(DAY).reason == BLOCK_KILL
    assert clear_kill(rc.kill_file) and rm.can_enter(DAY).allowed
    assert not clear_kill(rc.kill_file)


def test_observe_mode_records_but_does_not_write_kill(rc: RiskCfg) -> None:
    rm = RiskManager(rc, enforce=False)
    rm.on_open(1, 10.0)
    rm.on_close(Outcome(1, DAY, 10.0, 0.0, 0.0, False, sell_error=True))
    assert rm.halted == STOP_SELL_ERROR and not rc.kill_file.exists()
    assert [e[1:3] for e in rm.events] == [("halt", STOP_SELL_ERROR)]
