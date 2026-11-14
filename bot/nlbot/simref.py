"""Ожидание по симуляции исследования: импортирует sim из scripts/cluster_sim.py (не копия).

Каталог scripts/ задаётся в конфиге (replay.research_scripts_dir) и добавляется в sys.path только здесь;
нужен опциональный набор зависимостей `replay` (pandas, numpy, pyarrow) и локальные parquet исследования.
Модель: cluster_sim.sim (resim), вход D секунд после блока сигнала в КОНЦЕ блока, выход в конце блока
entry + exit_after_s; ставка в $; газ и комиссии — как в исследовании.
"""

from __future__ import annotations

import importlib
import sys
from pathlib import Path
from types import ModuleType
from typing import Any


class SimReference:
    def __init__(self, scripts_dir: Path) -> None:
        if str(scripts_dir) not in sys.path:
            sys.path.insert(0, str(scripts_dir))
        self.cs: ModuleType = importlib.import_module("cluster_sim")
        self.c2: ModuleType = importlib.import_module("check2_enter_all")
        self._data: dict[str, Any] = {}

    def prepare(self, pool_ids: list[str]) -> None:
        """Загрузить события пулов из parquet исследования (check2_enter_all.load_all) и глобалы sim."""
        d, bf = self.c2.load_all(list(pool_ids))
        self.cs.setup_globals([bf])
        self._data.update(d)

    def expect(self, pool_id: str, signal_block: int, signal_ts: int, entry_delay_s: float, exit_after_s: float,
               stake_usd: float) -> dict[str, Any]:
        d = self._data[pool_id]
        rule = f"H{exit_after_s:g}"
        setattr(self.cs, "RULES", ((rule, exit_after_s),))  # noqa: B010  правило выхода sim задаётся глобалом модуля
        dd = dict(d, trig_block=signal_block, trig_ts=signal_ts, trig_addr="BOT_SIGNAL")
        rows: list[dict[str, Any]] = self.cs.sim(dd, entry_delay_s, stake_usd)
        r = rows[0]
        mods = d["ev"][1]
        if r.get("status") == "entered":
            eb, xb = int(r["entry_block"]), int(r["exit_block"])
            r["liq_removed_before_exit"] = any(eb < int(m[0]) <= xb and int(m[6]) < 0 for m in mods)
        return r
