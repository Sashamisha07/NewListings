"""Результаты replay: журнал и risk по хронологии («что сработало бы»), строки и CSV в data/bot/."""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

from .config import Config
from .journal import Journal
from .replay import MODE, Detection, Job, Target
from .risk import Outcome, RiskManager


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
