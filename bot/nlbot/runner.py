"""Работа в реальном времени: подписка на новые блоки/логи через RPC (shadow — без сделок, live — со сделками).

Этап 1: shadow — каркас (реальная подписка, детектор, журнал сигналов, решение risk; сделок нет).
live собран из тех же частей, запускается только через cli live (флаг --live, фраза, ключ из env) и на этапе 1 не запускался.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Any

from .chain import ChainState, LogDecoder, RpcClient, funding_from_tx
from .config import Config
from .detector import Detector
from .executor import Executor
from .history import History
from .journal import Journal
from .model import Event, LiquidityModified, Signal, TxRef
from .risk import Outcome, RiskManager
from .strategy import load_strategy

log = logging.getLogger(__name__)


class RpcEventSource:
    """События блоков [lo, hi] через eth_getLogs + транзакции выплат из полных блоков."""

    def __init__(self, cfg: Config, rpc: RpcClient, routers: list[str], funding_contracts: list[str]) -> None:
        self.cfg, self.rpc = cfg, rpc
        self.dec = LogDecoder(cfg)
        self.routers = ["0x" + "0" * 24 + r[2:] for r in routers]
        self.funding = set(funding_contracts)
        self._tx: dict[str, TxRef] = {}

    def _txref(self, h: str) -> TxRef:
        if h not in self._tx:
            t = self.rpc.call("eth_getTransactionByHash", [h])
            self._tx[h] = TxRef(h, str(t["from"]).lower(), str(t.get("to") or "").lower())
        return self._tx[h]

    def events(self, lo: int, hi: int) -> list[Event]:
        pm, t = self.cfg.contracts.pool_manager, self.cfg.topics
        logs: list[dict[str, Any]] = []
        for topics in ([[t.initialize, t.modify_liquidity]], [[t.swap], None, self.routers]):
            logs += self.rpc.call("eth_getLogs", [{"address": pm, "fromBlock": hex(lo), "toBlock": hex(hi), "topics": topics}])
        out: list[Event] = []
        for lg in logs:
            norm = {**lg, "blockNumber": int(lg["blockNumber"], 16), "transactionIndex": int(lg["transactionIndex"], 16),
                    "logIndex": int(lg["logIndex"], 16)}
            ev = self.dec.decode(norm, self._txref(str(lg["transactionHash"]).lower()))
            if ev is not None:
                out.append(ev)
        for b in range(lo, hi + 1):
            blk = self.rpc.call("eth_getBlockByNumber", [hex(b), True])
            for tx in blk["transactions"]:
                if str(tx.get("to") or "").lower() in self.funding:
                    out.append(funding_from_tx({**tx, "blockNumber": b, "transactionIndex": int(tx["transactionIndex"], 16)}))
        if len(self._tx) > 50_000:
            self._tx.clear()
        return sorted(out, key=lambda e: e.pos)


@dataclass
class Position:
    signal: Signal
    trade_id: int
    buy_block: int
    sell_block: int
    tokens: int
    liquidity_removed: bool = False


class Runner:
    def __init__(self, cfg: Config, mode: str, rpc: RpcClient, journal: Journal, executor: Executor | None = None) -> None:
        if mode not in ("shadow", "live"):
            raise ValueError(mode)
        if mode == "live" and executor is None:
            raise ValueError("live needs an executor")
        self.cfg, self.mode, self.rpc, self.journal, self.ex = cfg, mode, rpc, journal, executor
        self.strategy = load_strategy(cfg)
        self.detector = Detector(self.strategy)
        self.risk = RiskManager(cfg.risk, enforce=True)
        self.src = RpcEventSource(cfg, rpc, self.strategy.signal_routers(), self.strategy.funding_contracts())
        self.state = ChainState(rpc, cfg)
        self.pos: Position | None = None

    def preload(self, head: int) -> None:
        """Реестр выплат оператора — из истории HyperSync до текущего блока."""
        hist = History(self.cfg)
        self.detector.preload_funding(hist.funding(self.strategy.funding_contracts(), int(self.cfg.strategy["payout_scan_from_block"]), head))

    def run(self, max_seconds: float | None = None, poll_s: float = 1.0) -> None:
        head = int(str(self.rpc.call("eth_blockNumber")), 16)
        self.preload(head)
        last = start = head
        t0 = time.time()
        log.info("%s: start at block %d, funded addresses %d", self.mode, head, len(self.detector.funded))
        while max_seconds is None or time.time() - t0 < max_seconds:
            head = int(str(self.rpc.call("eth_blockNumber")), 16)
            if head > last:
                hi = min(head, last + 50)
                for ev in self.src.events(last + 1, hi):
                    self._on_event(ev, head)
                last = hi
                self._tick(last)
            else:
                time.sleep(poll_s)
        log.info("%s: stop; blocks %d..%d processed, head %d, signals %d, operator pools %d", self.mode, start + 1, last, head,
                 self.detector.stats.signals, self.detector.stats.pools_accepted)

    def _on_event(self, ev: Event, head: int) -> None:
        if self.pos and isinstance(ev, LiquidityModified) and ev.pool_id == self.pos.signal.pool.pool_id and ev.liquidity_delta < 0:
            self.pos.liquidity_removed = True
            self.risk.on_liquidity_removed(self.pos.trade_id, time.time())
        sig = self.detector.on_event(ev)
        if sig is None:
            return
        dec = self.risk.can_enter()
        lag = (head - sig.block) * self.cfg.network.block_time_at(sig.block)
        decision = "shadow_no_trade" if self.mode == "shadow" else ("enter" if dec.allowed else "blocked")
        sid = self.journal.signal(mode=self.mode, strategy=self.strategy.name, pool_id=sig.pool.pool_id, token=sig.pool.token,
                                  pool_init_block=sig.pool.init.pos.block, signal_block=sig.block, signal_ts=time.time(),
                                  signal_tx=sig.swap.tx.hash, signal_addr=sig.swap.tx.sender, detect_lag_s=lag,
                                  decision=decision, decision_reason=dec.reason)
        log.info("signal %s block %d lag %.1fs -> %s (%s)", sig.pool.pool_id, sig.block, lag, decision, dec.reason)
        if self.mode == "live" and dec.allowed:
            self._enter(sig, sid)

    def _enter(self, sig: Signal, sid: int) -> None:
        assert self.ex is not None
        stake_wei = int(self.cfg.risk.stake_usd / self.state.eth_usd() * 10**18)
        min_out = self.ex.buy_min_out(sig.pool, stake_wei)
        if min_out is None:
            return
        hdr = self.state.header()
        txs = self.ex.prepare_entry(sig.pool, stake_wei, min_out, hdr["base_fee"], hdr["timestamp"])
        for t in txs:
            self.ex.submit(t)
        rc = self.ex.backend.receipt(txs[0].hash)
        for _ in range(100):
            if rc:
                break
            time.sleep(0.1)
            rc = self.ex.backend.receipt(txs[0].hash)
        if not rc or int(str(rc["status"]), 16) != 1:
            log.warning("buy failed: %s", txs[0].hash)
            return
        bb = int(str(rc["blockNumber"]), 16)
        tid = self.journal.trade(signal_id=sid, mode=self.mode, pool_id=sig.pool.pool_id, token=sig.pool.token, signal_block=sig.block,
                                 buy_block=bb, buy_tx=txs[0].hash, stake_usd=self.cfg.risk.stake_usd, stake_wei=str(stake_wei))
        self.risk.on_open(tid, self.cfg.risk.stake_usd)
        tokens = self.state.erc20_balance(sig.pool.token, self.ex.wallet.address)
        hold = self.cfg.network.seconds_to_blocks(self.strategy.exit_after_s(), bb)
        self.pos = Position(sig, tid, bb, bb + hold, tokens)

    def _tick(self, block: int) -> None:
        p = self.pos
        if p is None or self.ex is None:
            return
        if block + 1 < p.sell_block and not p.liquidity_removed:
            return
        hdr = self.state.header()
        eth0 = self.state.eth_balance(self.ex.wallet.address)
        sell = self.ex.prepare_sell(p.signal.pool, p.tokens, hdr["base_fee"], hdr["timestamp"])
        self.ex.submit(sell)
        rc = None
        for _ in range(100):
            rc = self.ex.backend.receipt(sell.hash)
            if rc:
                break
            time.sleep(0.1)
        ok = bool(rc) and int(str(rc["status"]), 16) == 1 if rc else False
        got = self.state.eth_balance(self.ex.wallet.address) - eth0
        res = got / 1e18 * self.state.eth_usd() - self.cfg.risk.stake_usd
        stops = self.risk.on_close(Outcome(p.trade_id, time.time(), self.cfg.risk.stake_usd, res, None, ok and got > 0, not ok,
                                           p.liquidity_removed))
        self.journal.update_trade(p.trade_id, sell_tx=sell.hash, sell_block=int(str(rc["blockNumber"]), 16) if rc else None,
                                  proceeds_wei=str(got), result_usd=res, sold=int(ok and got > 0),
                                  exit_reason="liquidity_removed" if p.liquidity_removed else "timer",
                                  stop_reason=";".join(stops) or None, expected_source="none (live: sim недоступен)")
        for s in stops:
            self.journal.risk_event(time.time(), self.mode, "halt", s, p.trade_id)
        self.pos = None
