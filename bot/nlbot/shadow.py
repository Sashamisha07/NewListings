"""Режим shadow: живая сеть, только чтение. Сигнал -> задержка до «готово к отправке» -> гипотетический результат.

Поток: feed (WS newHeads + logs, HTTP запасной канал) -> детектор -> на сигнал: решение risk (без принуждения:
что сделал бы бот), стадии готовности (readiness), блок гипотетического входа B (latency.entry_block) и выхода
X = S + exit_after_signal_s (risk.exit_block; B >= X -> не входить, entry_after_exit) и вариантов X_v
(shadow.exit_variants_s). Когда голова доходит до max(X, X_v) + 2, оценка (hypo.Evaluator) идёт в отдельном
потоке, результат — в журнал (shadow, shadow_exits) и в risk (стопы «сработали бы»). Heartbeat раз в heartbeat_s: блоки, задержка канала, переподключения, RSS.
Остановка: stop (SIGINT/SIGTERM из cli), --seconds или kill-файл (kill switch). Транзакции не отправляются.
Исторический реплей (run_historical): тот же путь по логам прошедших блоков; метки «получено» — локальные,
поэтому стадии от метки блока для него не считаются, а вход B берётся с принятой задержкой канала historical_feed_ms.
"""

from __future__ import annotations

import logging
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

from .chain import ChainState, LogDecoder, RpcClient, get_logs, normalize_log
from .clock import HeadDeltas, sntp_offset
from .config import Config
from .detector import Detector
from .feed import FeedItem, FeedStats, HistoricalFeed, LiveFeed
from .history import History
from .hypo import Evaluator, Window
from .journal import Journal
from .latency import block_ts_ms, entry_block
from .model import LiquidityModified, OperatorPool, PoolInitialized, Signal, TxRef
from .readiness import ReadyProbe, now_ms
from .risk import Outcome, RiskManager, entry_vs_exit, exit_block
from .simref import SimReference
from .strategy import load_strategy

log = logging.getLogger(__name__)
MODE = "shadow"


@dataclass
class Pending:
    row_id: int
    signal_id: int
    window: Window
    entered: bool
    future: Future[dict[str, Any]] | None = None


def rss_mb() -> float | None:
    try:
        with open("/proc/self/status", encoding="ascii") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024.0
    except OSError:
        return None
    return None


class Shadow:
    def __init__(self, cfg: Config, journal: Journal, stop: threading.Event) -> None:
        self.cfg, self.j, self.stop, self.sh = cfg, journal, stop, cfg.shadow
        self.rpc = RpcClient(self.sh.http_url, cfg.network.rpc_user_agent, retries=3, timeout=15.0)
        self.state = ChainState(self.rpc, cfg)
        self.strategy = load_strategy(cfg)
        self.detector = Detector(self.strategy, strict=False)
        self.dec = LogDecoder(cfg)
        self.risk = RiskManager(cfg.risk, enforce=False)
        self.probe = ReadyProbe(cfg, self.rpc, self.state)
        self.eval = Evaluator(cfg, self.rpc, self.state, self._load_sim())
        self.hist = History(cfg)
        self.workers = ThreadPoolExecutor(1, thread_name_prefix="eval")
        self.pending: list[Pending] = []
        self.deltas = HeadDeltas()
        self.run_id = 0
        self.head = self.heads = 0
        self.base_fee = 0
        self.funded_to = 0
        self._eth_usd: tuple[float, float] = (0.0, 0.0)  # (момент, курс)
        self._t_funding = self._t_heartbeat = self._t_synth = 0.0
        self.synthetic: tuple[OperatorPool, float] | None = None
        t, pm = cfg.topics, cfg.contracts.pool_manager
        routers = ["0x" + "0" * 24 + r[2:] for r in self.strategy.signal_routers()]
        self.filters: dict[str, dict[str, Any]] = {"liq": {"address": pm, "topics": [[t.initialize, t.modify_liquidity]]},
                                                   "swaps": {"address": pm, "topics": [[t.swap], None, routers]}}

    def _load_sim(self) -> SimReference | None:
        if not self.cfg.shadow.sim:
            return None
        try:
            return SimReference(self.cfg.replay.research_scripts_dir)
        except Exception as e:  # noqa: BLE001  нет pandas/scripts -> shadow работает без sim
            log.warning("sim unavailable (%s): sim_status=unavailable", e)
            return None

    # ---------- запуск
    def _start(self, source: str, **extra: Any) -> None:
        if self.cfg.risk.kill_file.exists():
            raise SystemExit(f"kill-файл {self.cfg.risk.kill_file} существует: shadow не запускается (nlbot kill --clear)")
        off = sntp_offset(self.sh.sntp_server)
        self.run_id = self.j.insert("runs", mode=MODE, source=source, started_ts=time.time(), ws_url=self.sh.ws_url,
                                    http_url=self.sh.http_url, sntp_offset_ms=off[0] if off else None,
                                    sntp_rtt_ms=off[1] if off else None, **extra)
        log.info("shadow run %d (%s); sntp %s", self.run_id, source, f"offset {off[0]:+.1f} ms rtt {off[1]:.1f} ms" if off else "unavailable")

    def _refresh_funding(self, to_block: int, cache: bool) -> None:
        lo = self.funded_to or int(self.cfg.strategy["payout_scan_from_block"])
        if to_block >= lo:
            self.detector.preload_funding(self.hist.funding(self.strategy.funding_contracts(), lo, to_block + 1, cache))
            self.funded_to = to_block + 1
        self._t_funding = time.time()

    def _finish(self, reason: str, stats: FeedStats) -> None:
        for p in self.pending:
            if p.future is not None:
                self._collect(p, wait=True)
            else:
                self.j.update("shadow", p.row_id, status="aborted_on_stop")
        self.pending.clear()
        self.workers.shutdown(wait=True)
        st = self.detector.stats
        self.j.update("runs", self.run_id, stopped_ts=time.time(), stop_reason=reason, head_end=self.head, heads=self.heads,
                      signals=st.signals, pools=st.pools_accepted, out_of_order=st.out_of_order, ws_connects=stats.ws_connects,
                      ws_failures=stats.ws_failures, ws_drops=stats.ws_drops, gaps=stats.gaps, gap_blocks=stats.gap_blocks,
                      gap_truncated_blocks=stats.gap_truncated_blocks, http_heads=stats.http_heads)
        log.info("shadow stop (%s): heads %d, head %d, operator pools %d, signals %d", reason, self.heads, self.head,
                 st.pools_accepted, st.signals)

    def run_live(self, max_seconds: float | None = None, synthetic: OperatorPool | None = None, synthetic_every_s: float = 30.0) -> None:
        head = int(str(self.rpc.call("eth_blockNumber")), 16)
        self._start("live", head_start=head)
        self._refresh_funding(head, cache=False)
        self.synthetic = (synthetic, synthetic_every_s) if synthetic else None
        feed = LiveFeed(self.sh, self.cfg.network.rpc_user_agent, self.rpc, self.filters, self.stop)
        t0, reason = time.time(), "stop signal"
        for it in feed.items():
            if it.kind == "head":
                self._on_head(it, feed)
            else:
                self._on_log(it)
            if max_seconds is not None and time.time() - t0 >= max_seconds:
                reason = f"--seconds {max_seconds:g}"
                break
            if self.cfg.risk.kill_file.exists():
                reason = "kill switch"
                break
        self.stop.set()
        self._heartbeat(feed.stats)
        self._finish(reason, feed.stats)

    def run_historical(self, lo: int, hi: int) -> None:
        self._start("historical", from_block=lo, to_block=hi, head_start=lo)
        self._refresh_funding(lo - 1, cache=True)
        feed = HistoricalFeed(self.rpc, self.filters, self.sh.getlogs_chunk_blocks, self.stop)
        for it in feed.items(lo, hi):
            self.head = it.block
            self._on_log(it)
            for p in list(self.pending):
                p.future = self.workers.submit(self.eval.evaluate, p.window)
                self._collect(p, wait=True)
        self._finish("historical range done" if not self.stop.is_set() else "stop signal", feed.stats)

    # ---------- события
    def _on_head(self, it: FeedItem, feed: LiveFeed) -> None:
        n = it.block
        ts_ms, exact = block_ts_ms(it.data)
        self.head, self.heads = n, self.heads + 1
        self.base_fee = int(it.data.get("baseFeePerGas") or "0x0", 16)
        if it.recv_ms is not None and exact and it.channel == "ws":
            self.deltas.add(it.recv_ms, ts_ms)
        for p in self.pending:
            if p.future is None and n >= p.window.last_block + 2:
                p.future = self.workers.submit(self.eval.evaluate, p.window)
        for p in [p for p in self.pending if p.future is not None and p.future.done()]:
            self._collect(p)
        self.detector.prune(n - self.sh.pending_init_max_blocks)
        now = time.time()
        if now - self._t_funding >= self.sh.funding_refresh_s:
            self._refresh_funding(n, cache=False)
        if self.synthetic and it.recv_ms is not None and now - self._t_synth >= self.synthetic[1]:
            self._t_synth = now
            self._synthetic(it, ts_ms, exact)
        if now - self._t_heartbeat >= self.sh.heartbeat_s:
            self._t_heartbeat = now
            self._heartbeat(feed.stats)

    def _txref(self, h: str) -> TxRef:
        t = self.rpc.call("eth_getTransactionByHash", [h])
        return TxRef(h, str(t["from"]).lower(), str(t.get("to") or "").lower())

    def _on_log(self, it: FeedItem) -> None:
        start = now_ms()
        n = normalize_log(it.data)
        h = str(it.data["transactionHash"]).lower()
        need_tx = str(it.data["topics"][0]).lower() in (self.cfg.topics.initialize, self.cfg.topics.swap)
        ev = self.dec.decode(n, self._txref(h) if need_tx else TxRef(h, "", ""))
        if ev is None:
            return
        if isinstance(ev, LiquidityModified):
            self._funding_on_demand(ev)
        sig = self.detector.on_event(ev)
        if sig is not None:
            self._on_signal(sig, it, start, now_ms())

    def _funding_on_demand(self, liq: LiquidityModified) -> None:
        """Пул подходит под шаблон, а создатель ещё не в реестре выплат — дочитать выплаты до этого блока."""
        init: PoolInitialized | None = self.detector.pending.get(liq.pool_id)
        if init is None or init.tx.sender in self.detector.funded:
            return
        same = liq if liq.tx.hash == init.tx.hash else None
        if self.strategy.classify_pool(init, same, True).accepted and time.time() - self._t_funding >= self.sh.funding_ondemand_min_s:
            log.info("template pool %s by unknown creator: refresh funding", init.pool_id)
            self._refresh_funding(init.pos.block, cache=False)

    def _eth_usd_now(self) -> float:
        t, v = self._eth_usd
        if time.time() - t > 60:
            v = self.state.eth_usd()
            self._eth_usd = (time.time(), v)
        return v

    def _on_signal(self, sig: Signal, it: FeedItem, start_ms: float, detected_ms: float) -> None:
        """start_ms — начало обработки лога (для исторического реплея это и есть «получено»)."""
        live = it.recv_ms is not None
        src = it.data if "blockTimestamp" in it.data else self.rpc.call("eth_getBlockByNumber", [hex(sig.block), False])
        ts_ms, exact = block_ts_ms(src, "blockTimestamp" if src is it.data else "timestamp",
                                   "blockTimestampMs" if src is it.data else "timestampMs")
        hdr = None if live else self.state.header(hex(sig.block))
        eth_usd = self._eth_usd_now() if live else self.state.eth_usd(hex(sig.block))
        recv = it.recv_ms if it.recv_ms is not None else start_ms
        dec = self.risk.can_enter(ts_ms / 1000)
        stake_wei = int(self.cfg.risk.stake_usd / eth_usd * 10**18)
        base_fee = self.base_fee if live else (hdr["base_fee"] if hdr else 0)
        r = self.probe.run(sig.pool, stake_wei, base_fee, int(ts_ms // 1000), "latest" if live else hex(sig.block))
        ready = r.signed_ms if live else ts_ms + self.sh.historical_feed_ms + (r.signed_ms - recv)
        net = self.cfg.network
        b = entry_block(sig.block, ts_ms, ready, net.block_time_at(sig.block) * 1000, self.sh.send_overhead_ms)
        x = exit_block(net, sig.block, self.cfg.trading.exit_after_signal_s)
        dec = entry_vs_exit(b, x) if dec.allowed else dec  # B >= X: не входить (risk_reason = entry_after_exit)
        sid = self.j.signal(mode=MODE, strategy=self.strategy.name, pool_id=sig.pool.pool_id, token=sig.pool.token,
                            pool_init_block=sig.pool.init.pos.block, signal_block=sig.block, signal_ts=ts_ms / 1000,
                            signal_tx=sig.swap.tx.hash, signal_addr=sig.swap.tx.sender,
                            detect_lag_s=(recv - ts_ms) / 1000 if live else None,
                            decision="would_enter" if dec.allowed else "would_skip", decision_reason=dec.reason)
        if dec.allowed:
            self.risk.on_open(sid, self.cfg.risk.stake_usd)
        row = self.j.insert("shadow", run_id=self.run_id, signal_id=sid, source="live" if live else "historical", pool_id=sig.pool.pool_id,
                            token=sig.pool.token, signal_block=sig.block, signal_tx=sig.swap.tx.hash, signal_tx_index=sig.swap.pos.tx_index,
                            channel=it.channel, block_ts_ms=ts_ms, ts_ms_exact=int(exact), recv_ms=recv, detected_ms=detected_ms,
                            quoted_ms=r.quoted_ms, estimated_ms=r.estimated_ms, signed_ms=r.signed_ms, est_status=r.est_status,
                            est_gas=r.est_gas, quote_out=str(r.quote_out) if r.quote_out is not None else None, stake_wei=str(stake_wei),
                            signed_bytes=r.signed_bytes, entry_block=b, exit_block=x,
                            risk_decision="would_enter" if dec.allowed else "would_skip", risk_reason=dec.reason, status="pending")
        log.info("SIGNAL pool %s block %d (%s): recv->ready %.0f ms, entry %d exit %d, risk %s", sig.pool.pool_id, sig.block, it.channel,
                 r.signed_ms - recv, b, x, dec.reason)
        w = Window(sig.pool, sig.block, sig.swap.pos.tx_index, ts_ms, b, x, stake_wei, r.est_gas,
                   tuple((v, exit_block(net, sig.block, v)) for v in self.sh.exit_variants_s))
        self.pending.append(Pending(row, sid, w, dec.allowed))

    def _collect(self, p: Pending, wait: bool = False) -> None:
        assert p.future is not None
        self.pending.remove(p)
        try:
            res = p.future.result(timeout=120 if wait else 0)
        except Exception as e:  # noqa: BLE001  ошибка оценки одной строки не останавливает shadow
            log.error("evaluation of row %d failed: %s", p.row_id, e)
            self.j.update("shadow", p.row_id, status="error", error=str(e)[:300])
            if p.entered:
                self.risk.open_trade = None
            return
        variants: dict[float, dict[str, Any]] = res.pop("variants")
        status = "done" if res.pop("exit_status") == "evaluated" else "entry_after_exit"
        for v, vr in variants.items():
            self.j.insert("shadow_exits", shadow_id=p.row_id, exit_after_signal_s=v, **vr)
        stops: list[str] = []
        if p.entered and status == "done":
            fact = res["hyp_net_usd"] if res["hyp_net_usd"] is not None else (res["hyp_gross_usd"] or 0.0)
            o = Outcome(p.signal_id, float(res["exit_ts"]), self.cfg.risk.stake_usd, fact, res.get("sim_usd"), True,
                        liquidity_removed=bool(res["liq_removed"]))
            stops = self.risk.on_close(o)
            for s in stops:
                self.j.risk_event(o.closed_ts, MODE, "would_halt", s, p.signal_id)
        self.j.update("shadow", p.row_id, status=status, stops=";".join(stops) or None, **res)
        log.info("evaluated row %d: quoter net %s $, sim %s $, liquidity removed %s, stops %s", p.row_id, res["hyp_net_usd"],
                 res.get("sim_usd"), res["liq_removed"], stops or "-")

    def _synthetic(self, it: FeedItem, ts_ms: float, exact: bool) -> None:
        """Синтетика: свежий заголовок как «сигнал» по известному пулу — те же стадии на живом блоке, без оценки результата."""
        assert self.synthetic is not None and it.recv_ms is not None
        pool = self.synthetic[0]
        self.rpc.call("eth_getTransactionByBlockNumberAndIndex", [hex(it.block), "0x0"])  # замена поиска tx.from сигнала
        det = now_ms()
        stake_wei = int(self.cfg.risk.stake_usd / self._eth_usd_now() * 10**18)
        r = self.probe.run(pool, stake_wei, self.base_fee, int(ts_ms // 1000))
        b = entry_block(it.block, ts_ms, r.signed_ms, self.cfg.network.block_time_at(it.block) * 1000, self.sh.send_overhead_ms)
        self.j.insert("shadow", run_id=self.run_id, source="synthetic", pool_id=pool.pool_id, token=pool.token, signal_block=it.block,
                      channel=it.channel, block_ts_ms=ts_ms, ts_ms_exact=int(exact), recv_ms=it.recv_ms, detected_ms=det,
                      quoted_ms=r.quoted_ms, estimated_ms=r.estimated_ms, signed_ms=r.signed_ms, est_status=r.est_status,
                      est_gas=r.est_gas, quote_out=str(r.quote_out) if r.quote_out is not None else None, stake_wei=str(stake_wei),
                      signed_bytes=r.signed_bytes, entry_block=b, status="latency_only")

    def _heartbeat(self, fs: FeedStats) -> None:
        d, st = self.deltas.take(), self.detector.stats
        self.j.insert("heartbeat", run_id=self.run_id, ts=time.time(), head=self.head, heads=self.heads, channel=fs.channel,
                      d_n=d["n"], d_min=d["min"], d_p50=d["p50"], d_p90=d["p90"], d_max=d["max"], ws_connects=fs.ws_connects,
                      ws_drops=fs.ws_drops, gaps=fs.gaps, rss_mb=rss_mb(), pending=len(self.pending), signals=st.signals,
                      pools=st.pools_accepted, out_of_order=st.out_of_order)
        log.info("heartbeat head %d heads %d channel %s recv-ts p50 %s ms, pools %d signals %d, rss %.0f MB", self.head, self.heads,
                 fs.channel, None if d["p50"] is None else round(d["p50"]), st.pools_accepted, st.signals, rss_mb() or 0)

    def load_pool(self, pool_id: str, init_block: int) -> OperatorPool:
        """Пул по id и блоку Initialize (для синтетики): Initialize + ModifyLiquidity той же tx -> стратегия."""
        t = self.cfg.topics
        flt = {"address": self.cfg.contracts.pool_manager, "topics": [[t.initialize, t.modify_liquidity], pool_id.lower()]}
        evs = [self.dec.decode(normalize_log(lg), self._txref(str(lg["transactionHash"]).lower()))
               for lg in get_logs(self.rpc, flt, init_block, init_block, 1)]
        init = next(e for e in evs if isinstance(e, PoolInitialized))
        liq = next(e for e in evs if isinstance(e, LiquidityModified) and e.tx.hash == init.tx.hash)
        return self.strategy.make_pool(init, liq)
