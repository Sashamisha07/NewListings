"""Окно снятия ликвидности 6–10 с после входа, ожидание дальнего варианта выхода, миграция журнала, отчёт и CSV (без сети)."""

from __future__ import annotations

import csv
import sqlite3
from pathlib import Path
from typing import Any

from nlbot.config import Config
from nlbot.hypo import Evaluator, Window, liq_window_blocks, liquidity_removals_in
from nlbot.journal import SCHEMA, Journal
from nlbot.report import exit_rows, report, write_exits_csv
from nlbot.risk import RiskManager
from nlbot.shadow_eval import EvalQueue, Pending

from .test_shadow_parts import mod, operator_pool

S, B = 57_000_000, 57_000_004


def window(cfg: Config) -> Window:
    return Window(operator_pool(cfg), S, 0, 1_000.0, B, S + 40, 10**16, None,
                  tuple((v, S + round(v * 5)) for v in cfg.shadow.exit_variants_s), liq_window_blocks(cfg.network, B, 6.0, 10.0))


def test_liq_window_blocks_inclusive(cfg: Config) -> None:
    assert liq_window_blocks(cfg.network, B, 6.0, 10.0) == (B + 30, B + 50)
    assert liq_window_blocks(cfg.network, 53_000_000, 6.0, 10.0) == (53_000_003, 53_000_005)  # блок 2 с
    assert (cfg.shadow.liq_window_from_s, cfg.shadow.liq_window_to_s) == (6.0, 10.0)
    mods = [mod(B + 29, -1), mod(B + 30, -1), mod(B + 40, 5), mod(B + 50, -2), mod(B + 51, -3)]
    assert [m.pos.block for m in liquidity_removals_in(mods, B + 30, B + 50)] == [B + 30, B + 50]


def test_liq_window_result_ms(cfg: Config) -> None:
    ev = Evaluator.__new__(Evaluator)
    ev._header = lambda block: {"ts_ms": 1_000.0 + (block - B) * 200.0}  # type: ignore[method-assign]
    w = window(cfg)
    hit = ev._liq_window(w, [mod(B + 44, -7), mod(B + 46, -1)], {"ts_ms": 1_000.0})
    assert hit == {"liq_win_from_block": B + 30, "liq_win_to_block": B + 50, "liq_win_removed": 1, "liq_win_block": B + 44,
                   "liq_win_after_entry_ms": 8800.0}
    none = ev._liq_window(w, [mod(B + 29, -7), mod(B + 51, -1), mod(B + 35, 9)], {"ts_ms": 1_000.0})
    assert none["liq_win_removed"] == 0 and none["liq_win_block"] is None and none["liq_win_after_entry_ms"] is None


class Stub:
    def __init__(self) -> None:
        self.calls = 0

    def evaluate(self, w: Window) -> dict[str, Any]:
        self.calls += 1
        return {"exit_status": "evaluated", "variants": {}, "hyp_net_usd": 0.1, "hyp_gross_usd": 0.1, "exit_ts": 5, "liq_removed": 0,
                "liq_win_removed": 1}


def test_waits_for_farthest_variant_and_releases_position_at_x(cfg: Config, tmp_path: Path) -> None:
    w = window(cfg)
    assert w.last_block == S + 60 and max(cfg.shadow.exit_variants_s) == 12.0  # 12 с = 60 блоков от сигнала
    j, risk, stub = Journal(tmp_path / "j.sqlite"), RiskManager(cfg.risk, enforce=False), Stub()
    q = EvalQueue(cfg, j, risk, stub, lambda *a, **k: None)  # type: ignore[arg-type]
    sid = j.signal(mode="shadow", pool_id="0xaa")
    row = j.insert("shadow", pool_id="0xaa", status="pending")
    risk.on_open(sid, 10.0)
    q.add(Pending(row, sid, w, True))
    q.on_head(S + 39)
    assert risk.open_trade == sid and not risk.can_enter(1.0).allowed  # до X позиция занята
    q.on_head(S + 40)
    assert risk.open_trade is None and risk.can_enter(1.0).allowed  # основной выход пройден: следующий сигнал допустим
    q.on_head(S + 61)
    assert stub.calls == 0 and len(q.pending) == 1  # ждём вариант 12 с (S + 60) + 2 блока
    q.on_head(S + 62)
    q.finish()
    assert stub.calls == 1 and not q.pending
    assert j.all_rows("shadow")[0]["status"] == "done" and j.all_rows("shadow")[0]["liq_win_removed"] == 1
    j.close()


def test_migration_adds_columns_keeps_data(tmp_path: Path) -> None:
    path = tmp_path / "old.sqlite"
    old = sqlite3.connect(path)
    old.executescript(SCHEMA)
    for col in ("liq_win_from_block", "liq_win_to_block", "liq_win_removed", "liq_win_block", "liq_win_after_entry_ms"):
        assert col not in {r[1] for r in old.execute("PRAGMA table_info(shadow)")}
    old.execute("INSERT INTO shadow (pool_id, status, hyp_net_usd) VALUES ('0xold', 'done', 1.5)")
    old.commit()
    old.close()
    for i in range(2):  # повторное открытие идемпотентно
        j = Journal(path)
        row = j.all_rows("shadow")[0]
        assert row["pool_id"] == "0xold" and row["hyp_net_usd"] == 1.5 and row["liq_win_removed"] == (None if i == 0 else 1)
        j.update("shadow", row["id"], liq_win_removed=1, liq_win_block=B + 31, liq_win_after_entry_ms=6200.0)
        j.close()


def test_report_and_csv_show_window(tmp_path: Path) -> None:
    j = Journal(tmp_path / "j.sqlite")
    base: dict[str, Any] = {"source": "historical", "status": "done", "block_ts_ms": 1_794_268_800_000.0, "recv_ms": 10.0,
                            "signed_ms": 330.0, "entry_block": B, "exit_block": S + 40, "risk_decision": "would_enter",
                            "risk_reason": "ok", "liq_removed": 0, "liq_removed_before_entry": 0, "liq_win_from_block": B + 30,
                            "liq_win_to_block": B + 50, "signal_block": S}
    a = j.insert("shadow", **base, pool_id="0xaa", liq_win_removed=1, liq_win_block=B + 33, liq_win_after_entry_ms=6600.0)
    b = j.insert("shadow", **base, pool_id="0xbb", liq_win_removed=0)
    j.insert("shadow", **{**base, "liq_win_from_block": None, "liq_win_to_block": None}, pool_id="0xold")  # старая строка без окна
    for sid in (a, b):
        j.insert("shadow_exits", shadow_id=sid, exit_after_signal_s=12.0, exit_block=S + 60, exit_status="evaluated", liq_removed=0)
    txt = report(j, "shadow")
    assert "блоки B+30 … B+50 включительно: **1 из 2**" in txt and "блок 57000037, через 6600 мс" in txt
    rows = exit_rows(j, 300.0)
    out = tmp_path / "x.csv"
    write_exits_csv(rows, out)
    got = list(csv.DictReader(out.open(encoding="utf-8")))
    assert [(g["liq_win_removed"], g["liq_win_block"], g["liq_win_after_entry_ms"]) for g in got] == [("1", str(B + 33), "6600.0"),
                                                                                                    ("0", "", "")]
    j.close()
