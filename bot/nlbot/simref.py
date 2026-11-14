"""Ожидание по симуляции исследования: импортирует sim из scripts/cluster_sim.py (не копия).

Каталог scripts/ задаётся в конфиге (replay.research_scripts_dir) и добавляется в sys.path только здесь;
нужен опциональный набор зависимостей `replay` (pandas, numpy, pyarrow) и локальные parquet исследования.
Модель: cluster_sim.sim (resim), вход D секунд после блока сигнала в КОНЦЕ блока, выход в конце блока
entry + hold (несколько удержаний за один вызов — expect_many); ставка в $; газ и комиссии — как в исследовании.
Shadow (expect_live): события пула берутся из логов сети, а не из parquet; base fee — заголовки блоков входа и
выхода; курс ETH/USD часа, которого нет в CSV исследования, — курс референсного пула. Протокольная комиссия
(ProtocolFeeUpdated) не читается и принимается равной 0, как у пулов фермы без хука.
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
        self._data: dict[str, Any] = {}
        self._live_globals = False

    def prepare(self, pool_ids: list[str]) -> None:
        """Загрузить события пулов из parquet исследования (check2_enter_all.load_all) и глобалы sim."""
        d, bf = importlib.import_module("check2_enter_all").load_all(list(pool_ids))
        self.cs.setup_globals([bf])
        self._data.update(d)

    def expect(self, pool_id: str, signal_block: int, signal_ts: int, entry_delay_s: float, hold_s: float,
               stake_usd: float) -> dict[str, Any]:
        return self.expect_many(pool_id, signal_block, signal_ts, entry_delay_s, [hold_s], stake_usd)[0]

    def expect_many(self, pool_id: str, signal_block: int, signal_ts: int, entry_delay_s: float, holds_s: list[float],
                    stake_usd: float) -> list[dict[str, Any]]:
        """Строка sim на каждое удержание holds_s (секунд от конца блока входа), в том же порядке."""
        d = self._data[pool_id]
        rules = tuple((f"H{h:g}", h) for h in holds_s)
        setattr(self.cs, "RULES", rules)  # noqa: B010  правило выхода sim задаётся глобалом модуля
        dd = dict(d, trig_block=signal_block, trig_ts=signal_ts, trig_addr="BOT_SIGNAL")
        by_rule = {str(r["rule"]): r for r in self.cs.sim(dd, entry_delay_s, stake_usd)}
        mods = d["ev"][1]
        out = []
        for name, _ in rules:
            r = by_rule[name]
            if r.get("status") == "entered":
                eb, xb = int(r["entry_block"]), int(r["exit_block"])
                r["liq_removed_before_exit"] = any(eb < int(m[0]) <= xb and int(m[6]) < 0 for m in mods)
            out.append(r)
        return out

    def expect_live(self, d: dict[str, Any], base_fees: dict[int, int], eth_usd_by_hour: dict[int, float], entry_delay_s: float,
                    holds_s: list[float], stake_usd: float) -> list[dict[str, Any]]:
        """sim по событиям пула из сети (формат check2_enter_all.load_all); глобалы sim дополняются данными сети."""
        np: Any = importlib.import_module("numpy")
        g = self.cs.CT._G
        if not self._live_globals:
            self.cs.setup_globals([(np.array([0], dtype=np.int64), np.array([0.0]))])
            self._live_globals = True
        b = sorted(base_fees)
        g["bf"] = (np.array(b, dtype=np.int64), np.array([float(base_fees[k]) for k in b]))
        for h, v in eth_usd_by_hour.items():
            g["ethusd"].setdefault(h, v)
        pid = str(d["pool"]["pool_id"])
        self._data[pid] = d
        try:
            return self.expect_many(pid, int(d["trig_block"]), int(d["trig_ts"]), entry_delay_s, holds_s, stake_usd)
        finally:
            del self._data[pid]
