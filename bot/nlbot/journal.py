"""Журнал SQLite: сигналы, сделки, события риска; для shadow — запуски, задержка и гипотетический результат
(основной выход — shadow, варианты выхода — shadow_exits), heartbeat.

Отчёт по журналу — nlbot.report.
"""

from __future__ import annotations

import sqlite3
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
CREATE TABLE IF NOT EXISTS runs (
  id INTEGER PRIMARY KEY, mode TEXT, source TEXT, started_ts REAL, stopped_ts REAL, stop_reason TEXT, ws_url TEXT, http_url TEXT,
  head_start INTEGER, head_end INTEGER, from_block INTEGER, to_block INTEGER, sntp_offset_ms REAL, sntp_rtt_ms REAL,
  ws_connects INTEGER, ws_failures INTEGER, ws_drops INTEGER, gaps INTEGER, gap_blocks INTEGER,
  http_heads INTEGER, heads INTEGER, signals INTEGER, pools INTEGER, out_of_order INTEGER
);
CREATE TABLE IF NOT EXISTS shadow (
  id INTEGER PRIMARY KEY, run_id INTEGER REFERENCES runs(id), signal_id INTEGER REFERENCES signals(id), source TEXT, pool_id TEXT,
  token TEXT, signal_block INTEGER, signal_tx TEXT, signal_tx_index INTEGER, channel TEXT, block_ts_ms REAL, ts_ms_exact INTEGER,
  recv_ms REAL, detected_ms REAL, quoted_ms REAL, estimated_ms REAL, signed_ms REAL, est_status TEXT, est_gas INTEGER,
  quote_out TEXT, stake_wei TEXT, signed_bytes INTEGER, entry_block INTEGER, exit_block INTEGER, risk_decision TEXT,
  risk_reason TEXT, status TEXT, error TEXT, eth_usd REAL, quote_tokens TEXT, sell_proceeds_wei TEXT, hyp_gross_usd REAL,
  gas_usd REAL, hyp_net_usd REAL, l_entry TEXT, l_exit TEXT, liq_removed INTEGER, liq_removed_before_entry INTEGER,
  liq_removed_block INTEGER, liq_removed_after_entry_ms REAL, n_window_swaps INTEGER, entry_ts INTEGER, exit_ts INTEGER,
  sim_status TEXT, sim_usd REAL, sim_liq_removed INTEGER, stops TEXT
);
CREATE TABLE IF NOT EXISTS shadow_exits (
  id INTEGER PRIMARY KEY, shadow_id INTEGER REFERENCES shadow(id), exit_after_signal_s REAL, exit_block INTEGER, exit_status TEXT,
  sell_proceeds_wei TEXT, hyp_gross_usd REAL, gas_usd REAL, hyp_net_usd REAL, l_exit TEXT, liq_removed INTEGER,
  liq_removed_block INTEGER, liq_removed_after_entry_ms REAL, n_window_swaps INTEGER, exit_ts INTEGER, sim_status TEXT,
  sim_usd REAL, sim_liq_removed INTEGER
);
CREATE TABLE IF NOT EXISTS feed_events (
  id INTEGER PRIMARY KEY, run_id INTEGER REFERENCES runs(id), ts REAL, kind TEXT, block_from INTEGER, block_to INTEGER, tx TEXT, detail TEXT
);
CREATE TABLE IF NOT EXISTS heartbeat (
  id INTEGER PRIMARY KEY, run_id INTEGER REFERENCES runs(id), ts REAL, head INTEGER, heads INTEGER, channel TEXT, d_n INTEGER,
  d_min REAL, d_p50 REAL, d_p90 REAL, d_max REAL, ws_connects INTEGER, ws_drops INTEGER, gaps INTEGER, rss_mb REAL,
  pending INTEGER, signals INTEGER, pools INTEGER, out_of_order INTEGER
);
"""

TRADE_COLS = ["signal_id", "mode", "pool_id", "token", "signal_block", "entry_state_block", "buy_block", "buy_ts", "buy_tx",
              "signal_to_buy_s", "signal_to_buy_blocks", "stake_usd", "eth_usd", "stake_wei", "buy_min_out", "tokens", "sell_block",
              "sell_ts", "sell_tx", "hold_blocks", "hold_s", "proceeds_wei", "l2_gas_wei", "l1_fee_wei", "result_usd", "expected_usd",
              "expected_source", "sold", "exit_reason", "stop_reason", "n_replayed", "n_replay_ok", "n_replay_reverted", "notes"]
SIGNAL_COLS = ["mode", "strategy", "pool_id", "token", "pool_init_block", "signal_block", "signal_ts", "signal_tx", "signal_addr",
               "detect_lag_s", "decision", "decision_reason"]


# Счётчики shadow: логи потока, Initialize, ждущие проверки создателя, поиски Initialize (shadow_pools), сверка logs WS (logaudit).
POOL_COUNTS = {k: "INTEGER" for k in ("pools_seen", "unfunded", "promoted", "lookups", "lookups_found", "logs_liq", "logs_swap",
                                       "audits", "audit_missed")}

# Колонки, добавленные после первой версии схемы: ALTER TABLE ADD COLUMN для существующих журналов (данные сохраняются,
# у старых строк NULL = «не оценивалось»; в runs старая колонка gap_truncated_blocks остаётся пустой).
# Окно liq_win_*: снятие ликвидности в блоках [B + from, B + to] включительно.
ADDED_COLUMNS: dict[str, dict[str, str]] = {
    "runs": {"gaps_skipped": "INTEGER", "gap_skipped_blocks": "INTEGER", "rpc_errors": "INTEGER", "rpc_retries": "INTEGER", **POOL_COUNTS},
    "heartbeat": {"gaps_skipped": "INTEGER", "rpc_errors": "INTEGER", "rpc_retries": "INTEGER", **POOL_COUNTS},
    "shadow": {"liq_win_from_block": "INTEGER", "liq_win_to_block": "INTEGER", "liq_win_removed": "INTEGER",
               "liq_win_block": "INTEGER", "liq_win_after_entry_ms": "REAL"},
}

SHADOW_TABLES = ("runs", "shadow", "shadow_exits", "heartbeat", "feed_events")


class Journal:
    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self._lock = threading.Lock()
        self.db = sqlite3.connect(str(path), check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(SCHEMA)
        self._migrate()
        self._cols = {t: [str(r[1]) for r in self.db.execute(f"PRAGMA table_info({t})")][1:] for t in SHADOW_TABLES}

    def _migrate(self) -> None:
        for table, cols in ADDED_COLUMNS.items():
            have = {str(r[1]) for r in self.db.execute(f"PRAGMA table_info({table})")}
            for col, typ in cols.items():
                if col not in have:
                    self.db.execute(f"ALTER TABLE {table} ADD COLUMN {col} {typ}")
        self.db.commit()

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

    def insert(self, table: str, **row: Any) -> int:
        """Строка в таблицу shadow-части журнала (SHADOW_TABLES); неизвестные колонки — ошибка."""
        return self._insert(table, self._cols[table], row)

    def update(self, table: str, row_id: int, **row: Any) -> None:
        unknown = set(row) - set(self._cols[table])
        if unknown:
            raise KeyError(f"unknown {table} columns: {sorted(unknown)}")
        vals = [str(v) if isinstance(v, int) and abs(v) >= 2**63 else v for v in row.values()]
        with self._lock:
            self.db.execute(f"UPDATE {table} SET {', '.join(k + ' = ?' for k in row)} WHERE id = ?", [*vals, row_id])
            self.db.commit()

    def rows(self, table: str, mode: str | None = None) -> list[dict[str, Any]]:
        q = f"SELECT * FROM {table}" + (" WHERE mode = ?" if mode else "") + " ORDER BY id"
        with self._lock:
            return [dict(r) for r in self.db.execute(q, (mode,) if mode else ())]

    def all_rows(self, table: str) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(r) for r in self.db.execute(f"SELECT * FROM {table} ORDER BY id")]

    def clear_mode(self, mode: str) -> None:
        with self._lock:
            for t in ("trades", "signals", "risk_events"):
                self.db.execute(f"DELETE FROM {t} WHERE mode = ?", (mode,))
            self.db.commit()

    def close(self) -> None:
        self.db.close()

