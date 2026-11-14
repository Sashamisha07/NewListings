"""Риск-модуль: лимиты, стопы и kill switch. Не зависит от сети — чистая логика, покрыта тестами.

Определения (docs/ARCHITECTURE.md, раздел «Риск»):
- ставка stake_usd на сделку; одна позиция одновременно;
- лимит теста total_turnover_limit_usd — это ОБОРОТ: сумма ставок всех открытых за тест сделок
  (а не капитал на руках и не убыток). При $10 и $200 — не больше 20 входов;
- дневной лимит убытка: сумма реализованных результатов сделок, закрытых в текущие сутки UTC, <= -daily_loss_limit_usd
  -> вход закрыт до следующих суток UTC (без выключения);
- стопы с выключением (halt: вход закрыт, kill-файл записан с причиной, снять — только вручную `nlbot kill --clear`):
  (1) ликвидность пула снята до нашего выхода — сразу, с первого случая;
  (2) после >= sim_check_min_trades сделок со значением симуляции: mean((факт_i - сим_i) / ставка_i) < -sim_shortfall_limit;
  (3) любая ошибка исполнения продажи;
- kill switch: существование kill-файла немедленно закрывает вход;
- правило выхода: продажа первой в блоке X = S + exit_after_signal_s / время блока (от блока сигнала S, не от
  покупки); если покупка попала бы в блок B >= X, вход не делается (entry_after_exit).
В режиме enforce=False (replay) решения только записываются («сработал бы стоп»), kill-файл не трогается.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from .config import Network, RiskCfg

STOP_LIQUIDITY = "liquidity_removed_before_exit"
STOP_SIM = "actual_worse_than_sim"
STOP_SELL_ERROR = "sell_execution_error"
BLOCK_KILL = "kill_switch"
BLOCK_HALTED = "halted"
BLOCK_OPEN = "position_open"
BLOCK_TURNOVER = "turnover_limit"
BLOCK_DAILY = "daily_loss_limit"
BLOCK_ENTRY_AFTER_EXIT = "entry_after_exit"


@dataclass(frozen=True)
class Decision:
    allowed: bool
    reason: str


@dataclass(frozen=True)
class Outcome:
    trade_id: int
    closed_ts: float
    stake_usd: float
    result_usd: float
    expected_usd: float | None
    sold: bool
    sell_error: bool = False
    liquidity_removed: bool = False


def exit_block(net: Network, signal_block: int, exit_after_signal_s: float) -> int:
    """Блок продажи X: через exit_after_signal_s после блока сигнала (в блоках — вверх, по времени блока сигнала)."""
    return signal_block + net.seconds_to_blocks(exit_after_signal_s, signal_block)


def entry_vs_exit(entry_block: int, exit_blk: int) -> Decision:
    """Вход в блоке entry_block допустим, только если он раньше блока выхода."""
    if entry_block >= exit_blk:
        return Decision(False, BLOCK_ENTRY_AFTER_EXIT)
    return Decision(True, "ok")


def utc_day(ts: float) -> str:
    return datetime.fromtimestamp(ts, UTC).strftime("%Y-%m-%d")


def sim_shortfall(outcomes: list[Outcome]) -> tuple[int, float | None]:
    """(число сделок с симуляцией, mean((факт - сим) / ставка)) по закрытым сделкам."""
    xs = [(o.result_usd - o.expected_usd) / o.stake_usd for o in outcomes if o.expected_usd is not None and o.stake_usd > 0]
    return len(xs), (sum(xs) / len(xs) if xs else None)


@dataclass
class RiskManager:
    cfg: RiskCfg
    enforce: bool = True
    outcomes: list[Outcome] = field(default_factory=list)
    turnover_usd: float = 0.0
    open_trade: int | None = None
    halted: str | None = None
    events: list[tuple[float, str, str, int | None]] = field(default_factory=list)  # (ts, kind, reason, trade_id)

    @property
    def kill_file(self) -> Path:
        return self.cfg.kill_file

    def daily_pnl(self, ts: float) -> float:
        d = utc_day(ts)
        return sum(o.result_usd for o in self.outcomes if utc_day(o.closed_ts) == d)

    def can_enter(self, now_ts: float | None = None) -> Decision:
        now = time.time() if now_ts is None else now_ts
        if self.kill_file.exists() and self.enforce:
            return Decision(False, BLOCK_KILL)
        if self.halted:
            return Decision(False, f"{BLOCK_HALTED}:{self.halted}")
        if self.open_trade is not None:
            return Decision(False, BLOCK_OPEN)
        if self.turnover_usd + self.cfg.stake_usd > self.cfg.total_turnover_limit_usd + 1e-9:
            return Decision(False, BLOCK_TURNOVER)
        if self.daily_pnl(now) <= -self.cfg.daily_loss_limit_usd:
            return Decision(False, BLOCK_DAILY)
        return Decision(True, "ok")

    def on_open(self, trade_id: int, stake_usd: float) -> None:
        if self.open_trade is not None and self.enforce:
            raise RuntimeError("one position at a time")
        self.open_trade = trade_id
        self.turnover_usd += stake_usd

    def release_position(self, trade_id: int) -> None:
        """Позиция закрыта по времени (блок выхода X пройден), результат ещё считается: вход следующему сигналу открыт."""
        if self.open_trade == trade_id:
            self.open_trade = None

    def on_liquidity_removed(self, trade_id: int, ts: float) -> str:
        """Ликвидность снята до выхода: стоп сразу; вызывающий должен немедленно продать."""
        self.halt(STOP_LIQUIDITY, ts, trade_id)
        return STOP_LIQUIDITY

    def on_close(self, o: Outcome) -> list[str]:
        """Записать закрытую сделку; вернуть сработавшие стопы."""
        self.outcomes.append(o)
        if self.open_trade == o.trade_id:
            self.open_trade = None
        stops: list[str] = []
        if o.liquidity_removed:
            stops.append(STOP_LIQUIDITY)
        if o.sell_error:
            stops.append(STOP_SELL_ERROR)
        n, mean = sim_shortfall(self.outcomes)
        if n >= self.cfg.sim_check_min_trades and mean is not None and mean < -self.cfg.sim_shortfall_limit:
            stops.append(STOP_SIM)
        for s in stops:
            self.halt(s, o.closed_ts, o.trade_id)
        if self.daily_pnl(o.closed_ts) <= -self.cfg.daily_loss_limit_usd:
            self.events.append((o.closed_ts, "block", BLOCK_DAILY, o.trade_id))
        return stops

    def halt(self, reason: str, ts: float, trade_id: int | None = None) -> None:
        self.events.append((ts, "halt", reason, trade_id))
        if self.halted is None:
            self.halted = reason
        if self.enforce:
            write_kill(self.kill_file, f"halt: {reason} (trade {trade_id})")


def write_kill(path: Path, reason: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"{datetime.now(UTC).isoformat()} {reason}\n", encoding="utf-8")


def clear_kill(path: Path) -> bool:
    if path.exists():
        path.unlink()
        return True
    return False
