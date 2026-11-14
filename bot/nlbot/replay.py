"""Режим replay (этап 1): исторические пулы фермы от сигнала до продажи на anvil-форке.

1. Отбор пулов (targets_csv, вход C, период из конфига). Детектору передаётся только окно блоков вокруг
   создания пула; пул и сигнал он находит сам по логам (Initialize/ModifyLiquidity/Swap + выплаты 0xf4ff).
2. Покупка в блоке сигнал + ceil(entry_delay_target_s / blocktime), продажа в блоке S + exit_after_signal_s / blocktime
   (risk.exit_block); покупка не раньше продажи — пропуск (entry_after_exit).
3. Форк, переигрывание tx пула между входом и выходом, продажа (forkrun). Пулы — параллельно на разных портах.
4. Ожидание sim (simref) для тех же блоков; risk — по хронологии, без принуждения (что сработало бы).
5. Журнал SQLite + CSV в data/bot/.
"""

from __future__ import annotations

import csv
import logging
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from queue import Queue
from typing import Any

from .config import Config
from .detector import Detector
from .forkrun import ForkPlan, ForkResult, ForkRunner
from .history import History
from .journal import Journal
from .model import OperatorPool, Signal
from .risk import Outcome, RiskManager, entry_vs_exit, exit_block
from .strategy import load_strategy

log = logging.getLogger(__name__)
MODE = "replay"


@dataclass
class Target:
    pool_id: str
    init_block: int
    period: str
    ref: dict[str, float | None]  # X=3/X=5 из fastexit_trades.csv (ставка $50, D=3 с)


@dataclass
class Job:
    """Один сигнал детектора (и сделка по нему, если вход не пропущен)."""

    signal: Signal
    target: Target | None
    skipped: str | None = None  # причина пропуска входа (позиция открыта, entry_after_exit)
    plan: ForkPlan | None = None
    result: ForkResult | None = None
    sim: dict[str, Any] | None = None
    error: str | None = None


@dataclass
class Detection:
    windows: list[tuple[int, int]]
    signals: list[Signal]
    stats: dict[str, Any]
    pools: list[OperatorPool]


def select_targets(cfg: Config) -> list[Target]:
    rc = cfg.replay
    with open(rc.targets_csv, newline="") as f:
        rows = [r for r in csv.DictReader(f) if r["entry"] == "C" and r["stake_usd"] == "50.0"]
    with open(cfg.replay.targets_csv.parent / "operator_pools_337.csv", newline="") as f:
        init = {r["pool_id"]: int(r["block"]) for r in csv.DictReader(f)}
    ref: dict[str, dict[str, float | None]] = {}
    per: dict[str, str] = {}
    for r in rows:
        x = r["X"]
        if x in ("3.0", "5.0"):
            v = r["sim_result_usd"]
            ref.setdefault(r["pool_id"], {})[f"X{x[0]}"] = float(v) if v else None
            per[r["pool_id"]] = r["period"]

    def take(period: str, n: int) -> list[Target]:
        ids = sorted((p for p in ref if per[p] == period), key=lambda p: init[p])
        return [Target(p, init[p], period, ref[p]) for p in ids[:n]]

    out = take(rc.targets_period, rc.max_pools)
    if len(out) < rc.min_pools:
        out += take(rc.targets_fallback_period, rc.min_pools - len(out))
    return out


def merged_windows(cfg: Config, targets: list[Target]) -> list[tuple[int, int]]:
    """Окна сканирования [init - before, init + after) вокруг отобранных пулов, пересекающиеся — слиты."""
    rc = cfg.replay
    ws = sorted((t.init_block - rc.window_before_init_blocks, t.init_block + rc.window_after_init_blocks) for t in targets)
    out: list[tuple[int, int]] = []
    for lo, hi in ws:
        if out and lo <= out[-1][1]:
            out[-1] = (out[-1][0], max(out[-1][1], hi))
        else:
            out.append((lo, hi))
    return out


def detect(cfg: Config, hist: History, targets: list[Target]) -> Detection:
    """Один детектор по всем окнам в хронологии; реестр выплат — из всей истории выплат до конца окон."""
    strat = load_strategy(cfg)
    windows = merged_windows(cfg, targets)
    funding = hist.funding(strat.funding_contracts(), int(cfg.strategy["payout_scan_from_block"]), windows[-1][1])
    events: list[Any] = list(funding)
    ts: dict[int, int] = {}
    for lo, hi in windows:
        ev, t = hist.window(lo, hi, strat.signal_routers())
        events += ev
        ts.update(t)
    det = Detector(strat)
    sigs = [Signal(x.pool, x.swap, float(ts[x.block])) for x in det.run(events)]
    stats = {"windows": len(windows), "window_blocks": sum(hi - lo for lo, hi in windows), "funding_txs": len(funding),
             "pools_seen": det.stats.pools_seen, "pools_accepted": det.stats.pools_accepted, "signals": len(sigs),
             "rejects": det.stats.rejects}
    return Detection(windows, sigs, stats, list(det.pools.values()))


def plan_job(cfg: Config, hist: History, job: Job) -> None:
    s = job.signal
    assert s is not None
    net = cfg.network
    buy_block = s.block + net.seconds_to_blocks(cfg.trading.entry_delay_target_s, s.block)
    sell_block = exit_block(net, s.block, cfg.trading.exit_after_signal_s)
    if not (ok := entry_vs_exit(buy_block, sell_block)).allowed:
        job.skipped = ok.reason
        return
    txs, ts = hist.pool_txs(s.pool.pool_id, s.pool.token, buy_block, sell_block + 1)
    txs = [x for x in txs if x.block < sell_block]
    missing = [b for b in range(buy_block, sell_block + 1) if b not in ts]
    if missing:
        raise RuntimeError(f"no block timestamps for {missing[:3]}")
    job.plan = ForkPlan(s.pool, s.block, buy_block, sell_block, ts, txs, cfg.risk.stake_usd)


def _fork_worker(cfg: Config, ports: Queue[int], job: Job) -> Job:
    port = ports.get()
    try:
        assert job.plan is not None
        for attempt in range(3):
            try:
                job.result = ForkRunner(cfg, port).run(job.plan)
                job.error = None
                break
            except Exception as e:  # сетевые сбои апстрима форка: повтор пула целиком
                job.error = f"{type(e).__name__}: {str(e)[:300]}"
                log.warning("pool %s attempt %d: %s", job.signal.pool.pool_id, attempt + 1, job.error)
        log.info("pool %s done: %s", job.signal.pool.pool_id, job.result.reason if job.result else job.error)
        return job
    finally:
        ports.put(port)


def run_replay(cfg: Config, limit: int | None = None) -> tuple[list[Job], list[Target], Detection]:
    targets = select_targets(cfg)[:limit] if limit else select_targets(cfg)
    by_pool = {t.pool_id: t for t in targets}
    hist = History(cfg)
    d = detect(cfg, hist, targets)
    jobs: list[Job] = []
    busy_until = -1
    for s in d.signals:  # одна позиция одновременно: сигнал во время открытой позиции пропускается
        job = Job(s, by_pool.get(s.pool.pool_id))
        if s.block < busy_until:
            job.skipped = "position_open"
        else:
            plan_job(cfg, hist, job)
            busy_until = job.plan.sell_block if job.plan is not None else busy_until
        jobs.append(job)
        log.info("signal %s block %d target=%s skipped=%s", s.pool.pool_id[:10], s.block, job.target is not None, job.skipped)
    ports: Queue[int] = Queue()
    for i in range(cfg.fork.workers):
        ports.put(cfg.fork.base_port + i)
    with ThreadPoolExecutor(cfg.fork.workers) as pool:
        list(pool.map(lambda j: _fork_worker(cfg, ports, j), [j for j in jobs if j.plan is not None]))
    add_sim(cfg, jobs)
    log.info("hypersync requests: %d", hist.hs.requests_made)
    return jobs, targets, d


def add_sim(cfg: Config, jobs: list[Job]) -> None:
    from .simref import SimReference

    sim = SimReference(cfg.replay.research_scripts_dir)
    sim.prepare(sorted({j.signal.pool.pool_id for j in jobs}))
    for j in jobs:
        if j.plan is None:
            continue
        bt = cfg.network.block_time_at(j.signal.block)
        d_sim = round((j.plan.buy_block - 1 - j.signal.block) * bt, 6)  # конец блока buy_block - 1 = наше состояние входа
        hold = round((j.plan.sell_block - j.plan.buy_block) * bt, 6)
        assert j.signal.block_ts is not None
        j.sim = sim.expect(j.signal.pool.pool_id, j.signal.block, int(j.signal.block_ts), d_sim, hold, cfg.risk.stake_usd)
        if int(j.sim.get("entry_block", -1)) != j.plan.buy_block - 1:
            raise AssertionError(f"sim entry block {j.sim.get('entry_block')} != {j.plan.buy_block - 1}")


def journal_and_risk(cfg: Config, jobs: list[Job], targets: list[Target], journal: Journal) -> list[dict[str, Any]]:
    """Записать сигналы и сделки; прогнать risk по хронологии в режиме «что сработало бы»."""
    journal.clear_mode(MODE)
    risk = RiskManager(cfg.risk, enforce=False)
    rows = []
    for j in sorted(jobs, key=lambda j: j.signal.pos_key()):
        s, r, p = j.signal, j.result, j.plan
        row = row_for(j)
        ts = float(s.block_ts or 0)
        dec = risk.can_enter(ts)
        row["risk_entry_decision"] = dec.reason
        if not dec.allowed:
            journal.risk_event(ts, MODE, "would_block_entry", dec.reason, None)
        reason = j.skipped or (r.reason if r else str(j.error))
        sid = journal.signal(mode=MODE, strategy=cfg.strategy["name"], pool_id=s.pool.pool_id, token=s.pool.token,
                             pool_init_block=s.pool.init.pos.block, signal_block=s.block, signal_ts=ts, signal_tx=s.swap.tx.hash,
                             signal_addr=s.swap.tx.sender, detect_lag_s=0.0, decision="enter" if r and r.entered else "no_entry",
                             decision_reason=reason + ("" if dec.allowed else f"; risk would block: {dec.reason}"))
        if r is not None and r.entered and p is not None:
            tid = journal.trade(**trade_row(cfg, j, sid))
            risk.on_open(tid, cfg.risk.stake_usd)
            close_ts = float(p.block_ts.get(r.sell_block or p.sell_block, ts))
            n_ev = len(risk.events)
            stops = risk.on_close(Outcome(tid, close_ts, cfg.risk.stake_usd, float(r.result_usd or 0.0),
                                          None if j.sim is None else float(j.sim["result_usd"]), r.sold, r.sell_error is not None,
                                          r.liquidity_removed_block is not None))
            for ts_, kind, reason_, trade_id in risk.events[n_ev:]:
                journal.risk_event(ts_, MODE, kind, reason_, trade_id)
            row["risk_stops"] = ";".join(stops)
            row["risk_turnover_usd"] = risk.turnover_usd
        rows.append(row)
    found = {j.signal.pool.pool_id for j in jobs}
    for t in targets:
        if t.pool_id not in found:
            rows.append({"pool_id": t.pool_id, "is_target": True, "period": t.period, "init_block": t.init_block,
                         "fork_reason": "detector: no signal in window", "ref_X3_usd50": t.ref.get("X3"), "ref_X5_usd50": t.ref.get("X5")})
    return rows


def trade_row(cfg: Config, j: Job, signal_id: int) -> dict[str, Any]:
    s, r, p = j.signal, j.result, j.plan
    assert s is not None and r is not None and p is not None
    bt = cfg.network.block_time_at(s.block)
    sell_b = r.sell_block or p.sell_block
    n_ok = sum(x["status"] == "ok" for x in r.replayed)
    return dict(signal_id=signal_id, mode=MODE, pool_id=s.pool.pool_id, token=s.pool.token, signal_block=s.block,
                entry_state_block=p.buy_block - 1, buy_block=p.buy_block, buy_ts=p.block_ts[p.buy_block], buy_tx=r.buy_tx,
                signal_to_buy_s=round((p.buy_block - s.block) * bt, 3), signal_to_buy_blocks=p.buy_block - s.block,
                stake_usd=cfg.risk.stake_usd, eth_usd=r.eth_usd, stake_wei=str(r.stake_wei), buy_min_out=str(r.buy_min_out),
                tokens=str(r.tokens), sell_block=sell_b, sell_ts=p.block_ts.get(sell_b), sell_tx=r.sell_tx, hold_blocks=sell_b - p.buy_block,
                hold_s=round((sell_b - p.buy_block) * bt, 3), proceeds_wei=str(r.proceeds_wei), l2_gas_wei=str(r.l2_gas_wei),
                l1_fee_wei=str(r.l1_fee_wei), result_usd=r.result_usd, expected_usd=None if j.sim is None else float(j.sim["result_usd"]),
                expected_source="cluster_sim.sim (resim)", sold=int(r.sold),
                exit_reason="liquidity_removed" if r.liquidity_removed_block else "timer",
                stop_reason=r.sell_error or ("liquidity_removed" if r.liquidity_removed_block else None),
                n_replayed=len(r.replayed), n_replay_ok=n_ok, n_replay_reverted=sum(x["status"] == "reverted" for x in r.replayed),
                notes=r.reason)


def row_for(j: Job) -> dict[str, Any]:
    s, r, p, sim, t = j.signal, j.result, j.plan, j.sim or {}, j.target
    row: dict[str, Any] = {"pool_id": s.pool.pool_id, "is_target": t is not None, "period": t.period if t else None,
                           "init_block": s.pool.init.pos.block, "signal_block": s.block, "signal_addr": s.swap.tx.sender,
                           "skipped": j.skipped, "buy_block": p.buy_block if p else None, "sell_block_planned": p.sell_block if p else None,
                           "n_hist_txs": len(p.hist) if p else None, "fork_error": j.error}
    if r is not None:
        row.update(entered=r.entered, fork_reason=r.reason, eth_usd=r.eth_usd, sold=r.sold, sell_error=r.sell_error,
                   sell_block=r.sell_block, result_usd=r.result_usd, l1_fee_usd=r.l1_fee_wei / 1e18 * (r.eth_usd or 0),
                   l2_gas_usd=r.l2_gas_wei / 1e18 * (r.eth_usd or 0), liquidity_removed_block=r.liquidity_removed_block,
                   pool_liquidity_at_sell=r.pool_liquidity_at_sell, n_replayed=len(r.replayed),
                   n_replay_ok=sum(x["status"] == "ok" for x in r.replayed),
                   n_replay_reverted=sum(x["status"] == "reverted" for x in r.replayed),
                   n_replay_not_sent=sum(x["status"] == "not_sent" for x in r.replayed),
                   n_replay_topped_up=sum(bool(x["note"]) and x["status"] != "not_sent" for x in r.replayed),
                   tokens_raw=str(r.tokens))
    row.update(sim_status=sim.get("status"), sim_result_usd=sim.get("result_usd"), sim_tokens_bought=sim.get("tokens_bought"),
               sim_sell_filled=sim.get("sell_filled"),
               sim_n_resim_swaps=sim.get("n_resim_swaps"), sim_liq_removed=sim.get("liq_removed_before_exit"),
               ref_X3_usd50=t.ref.get("X3") if t else None, ref_X5_usd50=t.ref.get("X5") if t else None)
    return row


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    cols: list[str] = []
    for r in rows:
        cols += [k for k in r if k not in cols]
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)


def write_outputs(cfg: Config, jobs: list[Job], rows: list[dict[str, Any]], det: Detection) -> None:
    out = cfg.replay.out_dir
    write_csv(out / "replay_trades.csv", rows)
    txs = [dict(pool_id=j.signal.pool.pool_id, **x) for j in jobs if j.result for x in j.result.replayed]
    write_csv(out / "replay_hist_txs.csv", txs)
    st = {k: v for k, v in det.stats.items() if k != "rejects"}
    st.update({f"reject: {k}": v for k, v in sorted(det.stats["rejects"].items())})
    write_csv(out / "replay_detector.csv", [{"metric": k, "value": v} for k, v in st.items()])
    sig = {s.pool.pool_id: s.block for s in det.signals}
    write_csv(out / "replay_detector_pools.csv", [{"pool_id": p.pool_id, "init_block": p.init.pos.block, "token": p.token, "creator": p.creator,
                                                   "signal_block": sig.get(p.pool_id)} for p in det.pools])
