"""Режим shadow: живая сеть, только чтение. Сигнал -> задержка до «готово к отправке» -> гипотетический результат.

Поток: feed (WS newHeads + logs, HTTP запасной канал) -> детектор -> на сигнал: решение risk (без принуждения:
что сделал бы бот), стадии готовности (readiness), блок гипотетического входа B (latency.entry_block) и выхода
X = S + exit_after_signal_s (risk.exit_block; B >= X -> не входить, entry_after_exit) и вариантов X_v
(shadow.exit_variants_s). Когда голова доходит до max(X, X_v, конец окна liq_win) + 2, оценка идёт в отдельном потоке
(shadow_eval.EvalQueue), результат — в журнал (shadow, shadow_exits) и в risk (стопы «сработали бы»). Позиция risk освобождается по X.
Пул по шаблону от создателя не из реестра выплат и своп кластера в непринятом пуле — проверки по требованию (shadow_pools).
Heartbeat раз в heartbeat_s (и на пустой такт ленты tick, при любом состоянии WS): блоки, задержка, RSS. Временные ошибки RPC (RpcFailure
после повторов клиента) события не роняют: запись в feed_events (rpc_error), WARNING, работа продолжается. Сторож (watchdog)
завершает процесс с ненулевым кодом, если heartbeat не писался дольше watchdog_kill_s.
Сигналы, найденные при дозаполнении пропуска (канал gap), — запоздалые: source = late, живой замер задержки они не портят.
Остановка: stop (SIGINT/SIGTERM из cli), --seconds или kill-файл (kill switch). Транзакции не отправляются.
Исторический реплей (run_historical): тот же путь по логам прошедших блоков; метки «получено» — локальные,
поэтому стадии от метки блока для него не считаются, а вход B берётся с принятой задержкой канала historical_feed_ms.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import Counter
from collections.abc import Callable
from typing import Any

import requests

from .chain import ChainState, LogDecoder, RpcClient, RpcError, RpcFailure, normalize_log
from .clock import HeadDeltas, sntp_offset
from .config import Config
from .detector import Detector
from .feed import Feed, FeedItem, FeedStats, HistoricalFeed, LiveFeed
from .history import History
from .hypo import Evaluator, Window, liq_window_blocks
from .journal import Journal
from .latency import block_ts_ms, entry_block
from .model import LiquidityModified, OperatorPool, Signal, Swapped, TxRef
from .readiness import ReadyProbe, now_ms
from .risk import RiskManager, entry_vs_exit, exit_block
from .shadow_eval import MODE, EvalQueue, Pending
from .shadow_pools import CreatorChecks
from .shadow_synth import synthetic_signal
from .simref import SimReference
from .strategy import load_strategy
from .sysinfo import rss_mb
from .throttle import Throttle
from .watchdog import Watchdog

log = logging.getLogger(__name__)


class Shadow:
    def __init__(self, cfg: Config, journal: Journal, stop: threading.Event) -> None:
        self.cfg, self.j, self.stop, self.sh = cfg, journal, stop, cfg.shadow
        sh = self.sh
        throttle = Throttle(sh.rpc_min_interval_s, sh.rpc_backoff_base_s, sh.rpc_backoff_max_s, sh.rpc_backoff_jitter, sh.rpc_retry_after_max_s,
                            sleep=stop.wait)
        self.rpc = RpcClient(sh.http_url, cfg.network.rpc_user_agent, retries=sh.rpc_retries, timeout=sh.rpc_timeout_s, throttle=throttle)
        self.watchdog = Watchdog(sh)
        self.events: Counter[str] = Counter()  # события канала запуска по видам (feed_events)
        self.state, self.strategy = ChainState(self.rpc, cfg), load_strategy(cfg)
        self.detector = Detector(self.strategy, strict=False, keep_unfunded_blocks=sh.creator_check_window_blocks)
        self.dec, self.risk = LogDecoder(cfg), RiskManager(cfg.risk, enforce=False)
        self.probe = ReadyProbe(cfg, self.rpc, self.state)
        self.queue = EvalQueue(cfg, journal, self.risk, Evaluator(cfg, self.rpc, self.state, self._load_sim()), self.event)
        self.hist, self.deltas = History(cfg), HeadDeltas()
        self.run_id = self.start_block = 0
        self.log_counts: Counter[str] = Counter()  # логи потока по видам (liq: Initialize/ModifyLiquidity, swap)
        self.head = self.heads = self.base_fee = self.funded_to = 0
        self._eth_usd: tuple[float, float] = (0.0, 0.0)  # (момент, курс)
        self._t_funding = self._t_heartbeat = self._t_synth = 0.0
        self.clock: Callable[[], float] = time.time  # таймеры реестра выплат и heartbeat (реплей: модельное время)
        self.synthetic: tuple[OperatorPool, float] | None = None
        self.checks = CreatorChecks(self)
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
        self.start_block = int(extra.get("head_start") or 0)
        self.run_id = self.j.insert("runs", mode=MODE, source=source, started_ts=time.time(), ws_url=self.sh.ws_url,
                                    http_url=self.sh.http_url, sntp_offset_ms=off[0] if off else None,
                                    sntp_rtt_ms=off[1] if off else None, **extra)
        log.info("shadow run %d (%s); sntp %s", self.run_id, source, f"offset {off[0]:+.1f} ms rtt {off[1]:.1f} ms" if off else "unavailable")

    def event(self, kind: str, block_from: int | None = None, block_to: int | None = None, tx: str | None = None, detail: str = "") -> None:
        """Событие канала/RPC в журнал (feed_events) и в счётчики heartbeat."""
        self.events[kind] += 1
        self.j.insert("feed_events", run_id=self.run_id, ts=time.time(), kind=kind, block_from=block_from, block_to=block_to, tx=tx,
                      detail=detail)

    def _refresh_funding(self, to_block: int, cache: bool, tolerant: bool = False) -> None:
        """tolerant: в живом цикле сбой HyperSync (сеть, 5xx) не роняет shadow — повтор через funding_refresh_s; на старте — ошибка."""
        lo = self.funded_to or int(self.cfg.strategy["payout_scan_from_block"])
        try:
            if to_block >= lo:
                self.detector.preload_funding(self.hist.funding(self.strategy.funding_contracts(), lo, to_block + 1, cache))
                self.funded_to = to_block + 1
                for pid in self.detector.expire_unfunded(self.funded_to, 0):
                    log.info("template pool %s: creator not funded before Initialize, rejected", pid)
        except (requests.RequestException, RuntimeError) as e:
            if not tolerant:
                raise
            log.warning("funding refresh failed (%s): retry in %.0f s", e, self.sh.funding_refresh_s)
            self.event("funding_error", block_to=to_block, detail=str(e)[:300])
        self._t_funding = self.clock()

    def _finish(self, reason: str, stats: FeedStats) -> None:
        self.queue.finish()
        st = self.detector.stats
        self.j.update("runs", self.run_id, stopped_ts=time.time(), stop_reason=reason, head_end=self.head, heads=self.heads,
                      signals=st.signals, pools=st.pools_accepted, out_of_order=st.out_of_order, ws_connects=stats.ws_connects,
                      ws_failures=stats.ws_failures, ws_drops=stats.ws_drops, gaps=stats.gaps, gap_blocks=stats.gap_blocks,
                      gaps_skipped=stats.gaps_skipped, gap_skipped_blocks=stats.gap_skipped_blocks, rpc_errors=self.events["rpc_error"],
                      rpc_retries=self.rpc.retried, http_heads=stats.http_heads, **self.checks.counts(stats))
        log.info("shadow stop (%s): heads %d, head %d, operator pools %d, signals %d", reason, self.heads, self.head,
                 st.pools_accepted, st.signals)

    def run_live(self, max_seconds: float | None = None, synthetic: OperatorPool | None = None, synthetic_every_s: float = 30.0) -> None:
        head = int(str(self.rpc.call("eth_blockNumber")), 16)
        self._start("live", head_start=head)
        self._refresh_funding(head, cache=False)
        self.synthetic = (synthetic, synthetic_every_s) if synthetic else None
        feed = LiveFeed(self.sh, self.cfg.network.rpc_user_agent, self.rpc, self.filters, self.stop, self.event)
        self.watchdog.start()
        reason = self.loop(feed, max_seconds)
        self.watchdog.stop()
        self._heartbeat(feed.stats)
        self._finish(reason, feed.stats)

    def loop(self, feed: Feed, max_seconds: float | None = None) -> str:
        """Главный цикл живого пути (run_live и реплей live-пути shadow_replay); -> причина остановки."""
        t0 = time.time()
        for it in feed.items():
            if it.kind == "head":
                self._on_head(it, feed.stats)
            elif it.kind == "tick":
                self._beat(feed.stats)
            else:
                self._on_log(it)
            if max_seconds is not None and time.time() - t0 >= max_seconds:
                reason = f"--seconds {max_seconds:g}"
                break
            if self.cfg.risk.kill_file.exists():
                reason = "kill switch"
                break
        else:
            reason = "stop signal" if self.stop.is_set() else "feed ended"
        self.stop.set()
        return reason

    def run_historical(self, lo: int, hi: int) -> None:
        self._start("historical", from_block=lo, to_block=hi, head_start=lo)
        self.checks.gated = False  # заголовков нет: отложенная проверка не наступила бы, реестр дочитывается сразу
        self._refresh_funding(lo - 1, cache=True)
        feed = HistoricalFeed(self.rpc, self.filters, self.sh.getlogs_chunk_blocks, self.stop)
        for it in feed.items(lo, hi):
            self.head = it.block
            self._on_log(it)
            self.queue.run_all_now()
        self._finish("historical range done" if not self.stop.is_set() else "stop signal", feed.stats)

    # ---------- события
    def _on_head(self, it: FeedItem, fs: FeedStats) -> None:
        n = it.block
        ts_ms, exact = block_ts_ms(it.data)
        self.head, self.heads, self.base_fee = n, self.heads + 1, int(it.data.get("baseFeePerGas") or "0x0", 16)
        if it.recv_ms is not None and exact and it.channel == "ws":
            self.deltas.add(it.recv_ms, ts_ms)
        self.queue.on_head(n)
        self.detector.prune(n - self.sh.pending_init_max_blocks, n - self.sh.creator_check_window_blocks)
        now = self.clock()
        if now - self._t_funding >= self.sh.funding_refresh_s:
            self._refresh_funding(n, cache=False, tolerant=True)
        self.checks.on_head(n)
        if self.synthetic and it.recv_ms is not None and now - self._t_synth >= self.synthetic[1]:
            self._t_synth = now
            synthetic_signal(self, it, ts_ms, exact)
        self._beat(fs)

    def _beat(self, fs: FeedStats) -> None:
        if self.clock() - self._t_heartbeat >= self.sh.heartbeat_s:
            self._t_heartbeat = self.clock()
            self._heartbeat(fs)

    def txref(self, h: str) -> TxRef:
        t = self.rpc.call("eth_getTransactionByHash", [h])
        if t is None:
            raise RpcFailure(f"eth_getTransactionByHash {h}: node returned null")
        return TxRef(h, str(t["from"]).lower(), str(t.get("to") or "").lower())

    def _on_log(self, it: FeedItem) -> None:
        """Сбой RPC на этом логе (после повторов клиента) не роняет цикл: rpc_error в журнал, WARNING, дальше."""
        try:
            self._handle_log(it)
        except (RpcFailure, RpcError) as e:
            h = str(it.data.get("transactionHash"))
            log.warning("rpc error on log of block %d tx %s (%s): event skipped", it.block, h, it.channel)
            self.event("rpc_error", block_from=it.block, block_to=it.block, tx=h, detail=str(e)[:300])

    def _handle_log(self, it: FeedItem) -> None:
        start = now_ms()
        n = normalize_log(it.data)
        h = str(it.data["transactionHash"]).lower()
        t0 = str(it.data["topics"][0]).lower()
        self.log_counts["swap" if t0 == self.cfg.topics.swap else "liq"] += 1
        ev = self.dec.decode(n, self.txref(h) if t0 in (self.cfg.topics.initialize, self.cfg.topics.swap) else TxRef(h, "", ""))
        if ev is None:
            return
        if isinstance(ev, Swapped):
            self.checks.before_swap(ev)  # пул ещё не принят: создатель по требованию, Initialize не из потока — поиск
        sig = self.detector.on_event(ev)
        if isinstance(ev, LiquidityModified):
            self.checks.after_liq(ev)  # пул по шаблону, создатель не в реестре: дочитать реестр (или отложить)
        if sig is not None:
            self._on_signal(sig, it, start, now_ms())

    def eth_usd_now(self) -> float:
        t, v = self._eth_usd
        if time.time() - t > 60:
            try:
                v = self.state.eth_usd()
            except (RpcFailure, RpcError) as e:
                if v == 0.0:
                    raise
                log.warning("eth/usd refresh failed (%s): previous rate %.2f kept", e, v)
            self._eth_usd = (time.time(), v)
        return v

    def _on_signal(self, sig: Signal, it: FeedItem, start_ms: float, detected_ms: float) -> None:
        """start_ms — начало обработки лога (для исторического реплея это и есть «получено»)."""
        late = it.channel in ("gap", "audit")  # дозаполнение пропуска или сверка logs WS: запоздалый, считается как исторический
        live = it.recv_ms is not None and not late
        source = "late" if late else "live" if live else "historical"
        src = it.data if "blockTimestamp" in it.data else self.rpc.call("eth_getBlockByNumber", [hex(sig.block), False])
        ts_ms, exact = block_ts_ms(src, "blockTimestamp" if src is it.data else "timestamp",
                                   "blockTimestampMs" if src is it.data else "timestampMs")
        hdr = None if live else self.state.header(hex(sig.block))
        eth_usd = self.eth_usd_now() if live else self.state.eth_usd(hex(sig.block))
        recv = it.recv_ms if live and it.recv_ms is not None else start_ms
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
        row = self.j.insert("shadow", run_id=self.run_id, signal_id=sid, source=source, pool_id=sig.pool.pool_id,
                            token=sig.pool.token, signal_block=sig.block, signal_tx=sig.swap.tx.hash, signal_tx_index=sig.swap.pos.tx_index,
                            channel=it.channel, block_ts_ms=ts_ms, ts_ms_exact=int(exact), recv_ms=recv, detected_ms=detected_ms,
                            quoted_ms=r.quoted_ms, estimated_ms=r.estimated_ms, signed_ms=r.signed_ms, est_status=r.est_status,
                            est_gas=r.est_gas, quote_out=str(r.quote_out) if r.quote_out is not None else None, stake_wei=str(stake_wei),
                            signed_bytes=r.signed_bytes, entry_block=b, exit_block=x,
                            risk_decision="would_enter" if dec.allowed else "would_skip", risk_reason=dec.reason, status="pending")
        log.info("SIGNAL pool %s block %d (%s): recv->ready %.0f ms, entry %d exit %d, risk %s", sig.pool.pool_id, sig.block, it.channel,
                 r.signed_ms - recv, b, x, dec.reason)
        w = Window(sig.pool, sig.block, sig.swap.pos.tx_index, ts_ms, b, x, stake_wei, r.est_gas,
                   tuple((v, exit_block(net, sig.block, v)) for v in self.sh.exit_variants_s),
                   liq_window_blocks(net, b, self.sh.liq_window_from_s, self.sh.liq_window_to_s))
        self.queue.add(Pending(row, sid, w, dec.allowed))

    def _heartbeat(self, fs: FeedStats) -> None:
        d, st, rss, rpc_err = self.deltas.take(), self.detector.stats, rss_mb(), self.events["rpc_error"]
        self.j.insert("heartbeat", run_id=self.run_id, ts=time.time(), head=self.head, heads=self.heads, channel=fs.channel,
                      d_n=d["n"], d_min=d["min"], d_p50=d["p50"], d_p90=d["p90"], d_max=d["max"], ws_connects=fs.ws_connects,
                      ws_drops=fs.ws_drops, gaps=fs.gaps, gaps_skipped=fs.gaps_skipped, rpc_errors=rpc_err, rpc_retries=self.rpc.retried,
                      rss_mb=rss, pending=len(self.queue.pending), signals=st.signals, pools=st.pools_accepted, out_of_order=st.out_of_order,
                      **(pc := self.checks.counts(fs)))
        log.info("heartbeat head %d heads %d channel %s recv-ts p50 %s ms, pools %d signals %d, rss %.0f MB, rpc_error %d, retries %d, "
                 "gap_skipped %d; logs liq %d swap %d, ws missed %d (audits %d), inits %d, template unfunded %d (waiting %d, "
                 "promoted %d), lookups %d (found %d)", self.head, self.heads, fs.channel, None if d["p50"] is None else round(d["p50"]),
                 st.pools_accepted, st.signals, rss, rpc_err, self.rpc.retried, fs.gaps_skipped, pc["logs_liq"], pc["logs_swap"],
                 fs.audit_missed, fs.audits, pc["pools_seen"], pc["unfunded"], len(self.detector.unfunded), pc["promoted"], pc["lookups"],
                 pc["lookups_found"])
        self.watchdog.beat()
