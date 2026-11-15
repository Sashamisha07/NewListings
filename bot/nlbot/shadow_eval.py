"""Очередь оценок shadow: сигнал ждёт, пока голова пройдёт самый дальний нужный блок (max X, X_v, конец окна liq_win) + 2,
затем оценка (hypo.Evaluator) идёт в одном фоновом потоке, результат пишется в журнал (shadow, shadow_exits) и в risk.

Очередь не блокирует приём новых сигналов: ожидающие оценки лежат в списке, поток один, но обработка логов идёт в
основном потоке. «Одна позиция» привязана к основному выходу X, а не к дальнему варианту: позиция освобождается, когда
голова дошла до X (release_due), оценка и стопы приходят позже.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

from .chain import RpcError, RpcFailure
from .config import Config
from .hypo import Evaluator, Window
from .journal import Journal
from .risk import Outcome, RiskManager

log = logging.getLogger(__name__)
MODE = "shadow"
EVAL_MARGIN_BLOCKS = 2  # оценка начинается, когда голова >= последний нужный блок + 2


@dataclass
class Pending:
    row_id: int
    signal_id: int
    window: Window
    entered: bool
    future: Future[dict[str, Any]] | None = None
    released: bool = False  # позиция в risk уже освобождена по блоку основного выхода


class EvalQueue:
    def __init__(self, cfg: Config, journal: Journal, risk: RiskManager, evaluator: Evaluator, note: Callable[..., None]) -> None:
        """note(kind, detail=) — запись события (rpc_error) в журнал и счётчик heartbeat."""
        self.cfg, self.j, self.risk, self.eval, self.note = cfg, journal, risk, evaluator, note
        self.workers = ThreadPoolExecutor(1, thread_name_prefix="eval")
        self.pending: list[Pending] = []

    def add(self, p: Pending) -> None:
        self.pending.append(p)

    def on_head(self, n: int) -> None:
        for p in self.pending:
            if p.entered and not p.released and n >= p.window.exit_block:
                self.risk.release_position(p.signal_id)
                p.released = True
            if p.future is None and n >= p.window.last_block + EVAL_MARGIN_BLOCKS:
                p.future = self.workers.submit(self.eval.evaluate, p.window)
        for p in [p for p in self.pending if p.future is not None and p.future.done()]:
            self._collect(p)

    def run_all_now(self) -> None:
        """Исторический режим: все ожидающие оценить сразу (блоки уже в прошлом)."""
        for p in list(self.pending):
            p.future = self.workers.submit(self.eval.evaluate, p.window)
            self._collect(p, wait=True)

    def finish(self) -> None:
        for p in list(self.pending):
            if p.future is not None:
                self._collect(p, wait=True)
            else:
                self.j.update("shadow", p.row_id, status="aborted_on_stop")
        self.pending.clear()
        self.workers.shutdown(wait=True)

    def _collect(self, p: Pending, wait: bool = False) -> None:
        assert p.future is not None
        self.pending.remove(p)
        try:
            res = p.future.result(timeout=120 if wait else 0)
        except Exception as e:  # noqa: BLE001  ошибка оценки одной строки не останавливает shadow
            log.error("evaluation of row %d failed: %s", p.row_id, e)
            rpc = isinstance(e, (RpcFailure, RpcError))  # временный сбой RPC: строка получает статус rpc_error, не error
            self.j.update("shadow", p.row_id, status="rpc_error" if rpc else "error", error=str(e)[:300])
            if rpc:
                self.note("rpc_error", detail=f"evaluation of shadow row {p.row_id}: {e}"[:300])
            if p.entered:
                self.risk.release_position(p.signal_id)
            return
        variants: dict[float, dict[str, Any]] = res.pop("variants")
        status = "done" if res.pop("exit_status") == "evaluated" else "entry_after_exit"
        for v, vr in variants.items():
            self.j.insert("shadow_exits", shadow_id=p.row_id, exit_after_signal_s=v, **vr)
        stops: list[str] = []
        if p.entered and status == "done":
            fact = res["hyp_net_usd"] if res["hyp_net_usd"] is not None else (res["hyp_gross_usd"] or 0.0)
            o = Outcome(p.signal_id, float(res["exit_ts"]), self.cfg.risk.stake_usd, fact, res.get("sim_usd"), True,
                        liquidity_removed=bool(res["liq_removed"]))
            stops = self.risk.on_close(o)
            for s in stops:
                self.j.risk_event(o.closed_ts, MODE, "would_halt", s, p.signal_id)
        self.j.update("shadow", p.row_id, status=status, stops=";".join(stops) or None, **res)
        log.info("evaluated row %d: quoter net %s $, sim %s $, liquidity removed %s, in window %s, stops %s", p.row_id,
                 res["hyp_net_usd"], res.get("sim_usd"), res["liq_removed"], res.get("liq_win_removed"), stops or "-")
