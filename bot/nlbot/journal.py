"""Журнал SQLite: каждый сигнал, каждая сделка и каждое событие риска; отчёт одной командой."""

from __future__ import annotations

import sqlite3
import statistics
import threading
import time
from pathlib import Path
from typing import Any

SCHEMA = """
CREATE TABLE IF NOT EXISTS signals (
  id INTEGER PRIMARY KEY, logged_ts REAL, mode TEXT, strategy TEXT, pool_id TEXT, token TEXT, pool_init_block INTEGER,
  signal_block INTEGER, signal_ts REAL, signal_tx TEXT, signal_addr TEXT, detect_lag_s REAL, decision TEXT, decision_reason TEXT
);
CREATE TABLE IF NOT EXISTS trades (
  id INTEGER PRIMARY KEY, signal_id INTEGER REFERENCES signals(id), mode TEXT, pool_id TEXT, token TEXT,
  signal_block INTEGER, entry_state_block INTEGER, buy_block INTEGER, buy_ts REAL, buy_tx TEXT, signal_to_buy_s REAL,
  signal_to_buy_blocks INTEGER, stake_usd REAL, eth_usd REAL, stake_wei TEXT, buy_min_out TEXT, tokens TEXT,
  sell_block INTEGER, sell_ts REAL, sell_tx TEXT, hold_blocks INTEGER, hold_s REAL, proceeds_wei TEXT, l2_gas_wei TEXT,
  l1_fee_wei TEXT, result_usd REAL, expected_usd REAL, expected_source TEXT, sold INTEGER, exit_reason TEXT,
  stop_reason TEXT, n_replayed INTEGER, n_replay_ok INTEGER, n_replay_reverted INTEGER, notes TEXT
);
CREATE TABLE IF NOT EXISTS risk_events (
  id INTEGER PRIMARY KEY, ts REAL, mode TEXT, kind TEXT, reason TEXT, trade_id INTEGER
);
"""

TRADE_COLS = ["signal_id", "mode", "pool_id", "token", "signal_block", "entry_state_block", "buy_block", "buy_ts", "buy_tx",
              "signal_to_buy_s", "signal_to_buy_blocks", "stake_usd", "eth_usd", "stake_wei", "buy_min_out", "tokens", "sell_block",
              "sell_ts", "sell_tx", "hold_blocks", "hold_s", "proceeds_wei", "l2_gas_wei", "l1_fee_wei", "result_usd", "expected_usd",
              "expected_source", "sold", "exit_reason", "stop_reason", "n_replayed", "n_replay_ok", "n_replay_reverted", "notes"]
SIGNAL_COLS = ["mode", "strategy", "pool_id", "token", "pool_init_block", "signal_block", "signal_ts", "signal_tx", "signal_addr",
               "detect_lag_s", "decision", "decision_reason"]


class Journal:
    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self._lock = threading.Lock()
        self.db = sqlite3.connect(str(path), check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(SCHEMA)

    def _insert(self, table: str, cols: list[str], row: dict[str, Any]) -> int:
        unknown = set(row) - set(cols)
        if unknown:
            raise KeyError(f"unknown {table} columns: {sorted(unknown)}")
        keys = [c for c in cols if c in row]
        vals = [str(row[k]) if isinstance(row[k], int) and abs(row[k]) >= 2**63 else row[k] for k in keys]
        with self._lock:
            cur = self.db.execute(f"INSERT INTO {table} ({','.join(keys)}) VALUES ({','.join('?' * len(keys))})", vals)
            self.db.commit()
            assert cur.lastrowid is not None
            return int(cur.lastrowid)

    def signal(self, **row: Any) -> int:
        return self._insert("signals", ["logged_ts"] + SIGNAL_COLS, {"logged_ts": time.time(), **row})

    def trade(self, **row: Any) -> int:
        return self._insert("trades", TRADE_COLS, row)

    def update_trade(self, trade_id: int, **row: Any) -> None:
        unknown = set(row) - set(TRADE_COLS)
        if unknown:
            raise KeyError(f"unknown trades columns: {sorted(unknown)}")
        with self._lock:
            self.db.execute(f"UPDATE trades SET {', '.join(k + ' = ?' for k in row)} WHERE id = ?", [*row.values(), trade_id])
            self.db.commit()

    def risk_event(self, ts: float, mode: str, kind: str, reason: str, trade_id: int | None) -> int:
        return self._insert("risk_events", ["ts", "mode", "kind", "reason", "trade_id"],
                            {"ts": ts, "mode": mode, "kind": kind, "reason": reason, "trade_id": trade_id})

    def rows(self, table: str, mode: str | None = None) -> list[dict[str, Any]]:
        q = f"SELECT * FROM {table}" + (" WHERE mode = ?" if mode else "") + " ORDER BY id"
        with self._lock:
            return [dict(r) for r in self.db.execute(q, (mode,) if mode else ())]

    def clear_mode(self, mode: str) -> None:
        with self._lock:
            for t in ("trades", "signals", "risk_events"):
                self.db.execute(f"DELETE FROM {t} WHERE mode = ?", (mode,))
            self.db.commit()

    def close(self) -> None:
        self.db.close()


def _fmt(x: float | None) -> str:
    return "—" if x is None else f"{x:+.2f}"


def report(j: Journal, mode: str | None = None) -> str:
    sig = j.rows("signals", mode)
    tr = j.rows("trades", mode)
    ev = j.rows("risk_events", mode)
    lines = [f"журнал {j.path} режим {mode or 'все'}: сигналов {len(sig)}, сделок {len(tr)}, событий риска {len(ev)}"]
    res = [t["result_usd"] for t in tr if t["result_usd"] is not None]
    exp = [t["expected_usd"] for t in tr if t["expected_usd"] is not None]
    if res:
        lines.append(f"факт: сумма {sum(res):+.2f} $, медиана {statistics.median(res):+.3f} $, в плюсе {sum(r > 0 for r in res)}/{len(res)}, "
                     f"продано {sum(1 for t in tr if t['sold'])}/{len(tr)}")
    if exp:
        lines.append(f"симуляция: сумма {sum(exp):+.2f} $, медиана {statistics.median(exp):+.3f} $")
    lat = [t["signal_to_buy_s"] for t in tr if t["signal_to_buy_s"] is not None]
    if lat:
        lines.append(f"задержка сигнал -> покупка: медиана {statistics.median(lat):.2f} с, макс {max(lat):.2f} с")
    lines.append("")
    lines.append("id | пул | блок сигнала | покупка | продажа | факт $ | сим $ | продано | выход | стоп")
    for t in tr:
        lines.append(f"{t['id']} | {str(t['pool_id'])[:10]} | {t['signal_block']} | {t['buy_block']} | {t['sell_block']} | "
                     f"{_fmt(t['result_usd'])} | {_fmt(t['expected_usd'])} | {'да' if t['sold'] else 'нет'} | {t['exit_reason']} | "
                     f"{t['stop_reason'] or ''}")
    if ev:
        lines.append("")
        kinds: dict[str, int] = {}
        for e in ev:
            k = f"{e['kind']}:{e['reason']}"
            kinds[k] = kinds.get(k, 0) + 1
        lines.append("события риска: " + "; ".join(f"{k} x{n}" for k, n in kinds.items()))
    rej = [s for s in sig if s["decision"] != "enter"]
    if rej:
        lines.append(f"сигналы без входа: {len(rej)} (" + ", ".join(sorted({str(s['decision_reason']) for s in rej})) + ")")
    return "\n".join(lines)
