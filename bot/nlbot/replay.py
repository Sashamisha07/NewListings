"""Режим replay (этап 1): исторические пулы фермы от сигнала до продажи на anvil-форке.

1. Отбор пулов (targets_csv, вход C, период из конфига). Детектору передаётся только окно блоков вокруг
   создания пула; пул и сигнал он находит сам по логам (Initialize/ModifyLiquidity/Swap + выплаты 0xf4ff).
2. Покупка в блоке сигнал + ceil(entry_delay_target_s / blocktime), продажа в блоке S + exit_after_signal_s / blocktime
   (risk.exit_block); покупка не раньше продажи — пропуск (entry_after_exit).
3. Форк, переигрывание tx пула между входом и выходом, продажа (forkrun). Пулы — параллельно на разных портах.
4. Ожидание sim (simref) для тех же блоков; risk — по хронологии, без принуждения (что сработало бы).
5. Журнал SQLite + CSV в data/bot/ (replay_output.py).
"""

from __future__ import annotations

import csv
import logging
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from queue import Queue
from typing import Any

from .config import Config
from .detector import Detector
from .forkrun import ForkPlan, ForkResult, ForkRunner
from .history import History
from .model import OperatorPool, Signal
from .risk import entry_vs_exit, exit_block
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
