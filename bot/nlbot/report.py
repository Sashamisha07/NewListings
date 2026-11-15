"""Отчёт по журналу (markdown): сделки replay/live и раздел shadow (задержка, гипотетический результат, ликвидность, стопы,
варианты выхода); CSV вариантов выхода (exit_rows / write_exits_csv)."""

from __future__ import annotations

import csv
import statistics
from collections import Counter
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .journal import Journal
from .latency import STAGES, stages, summary

BLOCK_STAGES = {"block_to_recv", "block_to_ready"}  # для исторического реплея не определены (получено = локальный момент)


def _fmt(x: float | None, nd: int = 2) -> str:
    return "—" if x is None else f"{x:+.{nd}f}"


def _ms(x: float | None) -> str:
    return "—" if x is None else f"{x:.0f}"


def _utc(ts: float | None) -> str:
    return "—" if ts is None else datetime.fromtimestamp(ts, UTC).strftime("%Y-%m-%d %H:%M:%S")


def trades_section(j: Journal, mode: str | None) -> list[str]:
    sig = [s for s in j.rows("signals", mode) if s["mode"] != "shadow"]
    tr = j.rows("trades", mode)
    ev = [e for e in j.rows("risk_events", mode) if e["mode"] != "shadow"]
    lines = [f"Сигналов {len(sig)}, сделок {len(tr)}, событий риска {len(ev)} (режимы replay/live)."]
    res = [t["result_usd"] for t in tr if t["result_usd"] is not None]
    exp = [t["expected_usd"] for t in tr if t["expected_usd"] is not None]
    if res:
        lines.append(f"- факт: сумма {sum(res):+.2f} $, медиана {statistics.median(res):+.3f} $, в плюсе {sum(r > 0 for r in res)}/{len(res)}, "
                     f"продано {sum(1 for t in tr if t['sold'])}/{len(tr)}")
    if exp:
        lines.append(f"- симуляция: сумма {sum(exp):+.2f} $, медиана {statistics.median(exp):+.3f} $")
    lat = [t["signal_to_buy_s"] for t in tr if t["signal_to_buy_s"] is not None]
    if lat:
        lines.append(f"- задержка сигнал -> покупка: медиана {statistics.median(lat):.2f} с, макс {max(lat):.2f} с")
    if tr:
        lines += ["", "| id | пул | блок сигнала | покупка | продажа | факт $ | сим $ | продано | выход | стоп |",
                  "|---|---|---|---|---|---|---|---|---|---|"]
        for t in tr:
            lines.append(f"| {t['id']} | {str(t['pool_id'])[:10]} | {t['signal_block']} | {t['buy_block']} | {t['sell_block']} | "
                         f"{_fmt(t['result_usd'])} | {_fmt(t['expected_usd'])} | {'да' if t['sold'] else 'нет'} | {t['exit_reason']} | "
                         f"{t['stop_reason'] or ''} |")
    if ev:
        kinds = Counter(f"{e['kind']}:{e['reason']}" for e in ev)
        lines.append("- события риска: " + "; ".join(f"{k} x{n}" for k, n in kinds.items()))
    rej = [s for s in sig if s["decision"] != "enter"]
    if rej:
        lines.append(f"- сигналы без входа: {len(rej)} (" + ", ".join(sorted({str(s['decision_reason']) for s in rej})) + ")")
    return lines


def latency_table(rows: Sequence[dict[str, Any]], source: str) -> list[str]:
    st = [stages(r) for r in rows]
    out = [f"Задержка, мс — {source} ({len(rows)} сигналов):", "", "| стадия | n | медиана | p90 | max |", "|---|---|---|---|---|"]
    for name, _a, _b in STAGES:
        if source in ("historical", "late") and name in BLOCK_STAGES:
            continue
        s = summary([v for x in st if (v := x[name]) is not None])
        out.append(f"| {name} | 0 | — | — | — |" if s is None else
                   f"| {name} | {int(s['n'])} | {s['median']:.0f} | {s['p90']:.0f} | {s['max']:.0f} |")
    return out + [""]


def money(xs: Sequence[float]) -> str:
    if not xs:
        return "нет данных"
    return f"сумма {sum(xs):+.2f} $, медиана {statistics.median(xs):+.3f} $, в плюсе {sum(x > 0 for x in xs)}/{len(xs)}"


def result_lines(done: Sequence[dict[str, Any]], label: str) -> list[str]:
    q = [r["hyp_net_usd"] for r in done if r["hyp_net_usd"] is not None]
    s = [r["sim_usd"] for r in done if r["sim_usd"] is not None]
    both = [(r["hyp_net_usd"], r["sim_usd"]) for r in done if r["hyp_net_usd"] is not None and r["sim_usd"] is not None]
    out = [f"- {label}: оценено {len(done)}", f"  - Quoter, без нашего влияния (консервативно), за вычетом газа: {money(q)}",
           f"  - sim, с нашим влиянием: {money(s)}"]
    if both:
        out.append(f"  - Quoter − sim: в среднем {statistics.mean(a - b for a, b in both):+.3f} $ на сигнал ({len(both)} пар)")
    return out


def liquidity_lines(done: Sequence[dict[str, Any]]) -> list[str]:
    rem = [r for r in done if r["liq_removed"]]
    before = sum(1 for r in done if r["liq_removed_before_entry"])
    ldrop = sum(1 for r in done if r["l_entry"] is not None and r["l_exit"] is not None and int(r["l_exit"]) < int(r["l_entry"]))
    out = [f"- ликвидность снята раньше выхода (ModifyLiquidity < 0 в блоках [B, X)): **{len(rem)} из {len(done)}**"]
    for r in rem:
        out.append(f"  - строка {r['id']}, пул {str(r['pool_id'])[:10]}: блок {r['liq_removed_block']}, "
                   f"через {_ms(r['liq_removed_after_entry_ms'])} мс после блока входа")
    win = [r for r in done if r["liq_win_removed"] is not None]
    wrem = [r for r in win if r["liq_win_removed"]]
    if win:
        lo, hi = win[0]["liq_win_from_block"] - win[0]["entry_block"], win[0]["liq_win_to_block"] - win[0]["entry_block"]
        out.append(f"- снятие в окне после входа (shadow.liq_window_*_s, по умолчанию 6–10 с): блоки B+{lo} … B+{hi} включительно: "
                   f"**{len(wrem)} из {len(win)}** оценённых с окном")
        out += [f"  - строка {r['id']}, пул {str(r['pool_id'])[:10]}: блок {r['liq_win_block']}, через {_ms(r['liq_win_after_entry_ms'])} мс "
                f"после блока входа" for r in wrem]
    out += [f"- снята до нашего входа (блоки (S, B)): {before}", f"- активная L на конце X−1 меньше, чем на конце B−1: {ldrop}"]
    return out


def shadow_section(j: Journal) -> list[str]:
    runs, rows, hb = j.all_rows("runs"), j.all_rows("shadow"), j.all_rows("heartbeat")
    ev = [e for e in j.rows("risk_events", "shadow")]
    out = ["## Shadow", "", "| run | источник | старт UTC | длит., мин | причина остановки | заголовков | WS подключений / обрывов | "
           "дозаполнений (блоков) | gap_skipped (блоков) | rpc_error | HTTP-голов | SNTP смещение, мс |",
           "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for r in runs:
        dur = (r["stopped_ts"] - r["started_ts"]) / 60 if r["stopped_ts"] else None
        rng = f" {r['from_block']}..{r['to_block']}" if r["from_block"] else ""
        out.append(f"| {r['id']} | {r['source']}{rng} | {_utc(r['started_ts'])} | {'—' if dur is None else f'{dur:.1f}'} | "
                   f"{r['stop_reason'] or 'не завершён'} | {r['heads'] or 0} | {r['ws_connects'] or 0} / {r['ws_drops'] or 0} | "
                   f"{r['gaps'] or 0} ({r['gap_blocks'] or 0}) | {r['gaps_skipped'] or 0} ({r['gap_skipped_blocks'] or 0}) | "
                   f"{r['rpc_errors'] or 0} | {r['http_heads'] or 0} | {_fmt(r['sntp_offset_ms'], 1)} |")
    d_n = sum(h["d_n"] or 0 for h in hb)
    mins = [h["d_min"] for h in hb if h["d_min"] is not None]
    p50s = [h["d_p50"] for h in hb if h["d_p50"] is not None]
    if d_n and mins:
        lo = min(mins)
        out += ["", f"Канал (WS newHeads), d = получено − timestampMs по {d_n} заголовкам: min {lo:.0f} мс, медиана интервальных p50 "
                f"{statistics.median(p50s):.0f} мс, max {max(h['d_max'] for h in hb if h['d_max'] is not None):.0f} мс. "
                f"d включает смещение наших часов; доставка не бывает < 0, поэтому "
                + (f"наши часы отстают от секвенсора не меньше чем на {-lo:.0f} мс." if lo < 0
                   else f"смещение часов + минимальная доставка = {lo:.0f} мс."),
                f"RSS процесса по heartbeat: {min(h['rss_mb'] for h in hb if h['rss_mb']):.0f}–"
                f"{max(h['rss_mb'] for h in hb if h['rss_mb']):.0f} МБ ({len(hb)} отметок)."]
    by_src = Counter(r["source"] for r in rows)
    out += ["", "Сигналы: " + (", ".join(f"{k} {n}" for k, n in sorted(by_src.items())) or "нет")
            + "; late — найдены при дозаполнении пропуска (запоздалые); статусы: "
            + ", ".join(f"{k} {n}" for k, n in sorted(Counter(r["status"] for r in rows).items())), ""]
    for src in ("live", "late", "synthetic", "historical"):
        sr = [r for r in rows if r["source"] == src]
        if sr:
            out += latency_table(sr, src)
    for src in ("live", "late", "historical"):
        done = [r for r in rows if r["source"] == src and r["status"] == "done"]
        if not done:
            continue
        out += [f"### Гипотетический результат и ликвидность — {src}", ""]
        out += result_lines(done, "все сигналы")
        out += result_lines([r for r in done if r["risk_decision"] == "would_enter"], "вход разрешён risk")
        out += liquidity_lines(done)
        stops = Counter(s for r in done if r["stops"] for s in str(r["stops"]).split(";"))
        out += ["- стопы, которые сработали бы: " + (", ".join(f"{k} x{n}" for k, n in stops.items()) or "нет"), ""]
        out += ["| id | пул | S | B | X | recv→ready, мс | block→ready, мс | Quoter $ | sim $ | снятие L | risk | стопы |",
                "|---|---|---|---|---|---|---|---|---|---|---|---|"]
        for r in done:
            s = stages(r)
            out.append(f"| {r['id']} | {str(r['pool_id'])[:10]} | {r['signal_block']} | {r['entry_block']} | {r['exit_block']} | "
                       f"{_ms(s['recv_to_ready'])} | {_ms(s['block_to_ready']) if src == 'live' else '—'} | {_fmt(r['hyp_net_usd'], 3)} | "
                       f"{_fmt(r['sim_usd'], 3)} | {r['liq_removed_block'] or ''} | {r['risk_reason']} | {r['stops'] or ''} |")
        out.append("")
    out += exits_section([r for r in exit_rows(j, 0.0) if r["source"] != "late"])  # запоздалые не смешиваются с живыми
    fe = j.all_rows("feed_events")
    if fe:
        out += ["", "События канала (таблица feed_events): " + "; ".join(f"{k} x{n}" for k, n in Counter(e["kind"] for e in fe).items()), ""]
        out += [f"- {_utc(e['ts'])} {e['kind']} блоки {e['block_from']}..{e['block_to']} tx {e['tx'] or '—'}: {e['detail']}" for e in fe[-20:]]
    if ev:
        out.append("События risk (shadow): " + "; ".join(f"{k} x{n}" for k, n in Counter(f"{e['kind']}:{e['reason']}" for e in ev).items()))
    return out


EXIT_COLS = ["shadow_id", "source", "pool_id", "signal_block", "signal_utc", "risk_decision", "risk_reason", "proc_ms",
             "ready_after_block_ms", "entry_block", "entry_offset_blocks", "exit_after_signal_s", "exit_block", "hold_blocks",
             "exit_status", "n_window_swaps", "hyp_net_usd", "hyp_gross_usd", "gas_usd", "sim_status", "sim_usd", "liq_removed",
             "liq_removed_block", "liq_removed_after_entry_ms", "liq_removed_before_entry", "liq_win_removed", "liq_win_block",
             "liq_win_after_entry_ms"]


def exit_rows(j: Journal, historical_feed_ms: float) -> list[dict[str, Any]]:
    """Строка на (сигнал shadow, вариант выхода). ready_after_block_ms — момент «готово» от метки блока S, по которому
    выбран B: live — signed − block_ts; historical — historical_feed_ms + (signed − recv)."""
    sh = {r["id"]: r for r in j.all_rows("shadow")}
    out = []
    for e in j.all_rows("shadow_exits"):
        r = sh[e["shadow_id"]]
        proc = r["signed_ms"] - r["recv_ms"] if r["signed_ms"] is not None and r["recv_ms"] is not None else None
        ready = (r["signed_ms"] - r["block_ts_ms"] if r["source"] == "live" else None if proc is None else historical_feed_ms + proc)
        out.append({"source": r["source"], "pool_id": r["pool_id"], "signal_block": r["signal_block"],
                    "signal_utc": _utc(r["block_ts_ms"] / 1000), "risk_decision": r["risk_decision"], "risk_reason": r["risk_reason"],
                    "proc_ms": proc, "ready_after_block_ms": ready, "entry_block": r["entry_block"],
                    "entry_offset_blocks": r["entry_block"] - r["signal_block"], "hold_blocks": e["exit_block"] - r["entry_block"],
                    "liq_removed_before_entry": r["liq_removed_before_entry"], "liq_win_removed": r["liq_win_removed"],
                    "liq_win_block": r["liq_win_block"], "liq_win_after_entry_ms": r["liq_win_after_entry_ms"],
                    **{k: v for k, v in e.items() if k != "id"}})
    return out


def write_exits_csv(rows: Sequence[dict[str, Any]], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, EXIT_COLS, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def exits_section(rows: Sequence[dict[str, Any]]) -> list[str]:
    """Сводка вариантов выхода «через N с после сигнала» (все источники, кроме synthetic)."""
    if not rows:
        return []
    out = ["### Варианты выхода (через N с после сигнала S)", "",
           "| N, с | сигналов | оценено | Quoter нетто | sim | снятий L до выхода (мс после блока входа) |", "|---|---|---|---|---|---|"]
    for v in sorted({r["exit_after_signal_s"] for r in rows}):
        rs = [r for r in rows if r["exit_after_signal_s"] == v]
        ok = [r for r in rs if r["exit_status"] == "evaluated"]
        rem = [_ms(r["liq_removed_after_entry_ms"]) for r in ok if r["liq_removed"]]
        out.append(f"| {v:g} | {len(rs)} | {len(ok)} | {money([r['hyp_net_usd'] for r in ok if r['hyp_net_usd'] is not None])} | "
                   f"{money([r['sim_usd'] for r in ok if r['sim_usd'] is not None])} | {len(rem)} ({', '.join(rem) or '—'}) |")
    return out + [""]


def report(j: Journal, mode: str | None = None) -> str:
    lines = [f"# Отчёт nlbot: журнал `{j.path.name}`, режим {mode or 'все'}", ""]
    if mode != "shadow":
        lines += trades_section(j, mode) + [""]
    if mode in (None, "shadow"):
        lines += shadow_section(j)
    return "\n".join(lines) + "\n"
