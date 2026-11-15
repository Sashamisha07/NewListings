"""Проверка создателя пула по требованию (shadow): реестр выплат дочитывается с опозданием, а Initialize мог не прийти по WS.

- Пул по шаблону, создатель которого ещё не в реестре, ждёт в detector.unfunded. Реестр дочитывается сразу; если с прошлого
  чтения прошло меньше funding_ondemand_min_s — на первом заголовке после этого интервала (проверка откладывается, а не
  отменяется). Выплата раньше Initialize нашлась — пул принят; реестр покрыл блок Initialize, а выплаты нет — отказ.
- Покупка кластера в ждущем пуле, пока реестр не покрыл его Initialize: реестр дочитывается синхронно до обработки свопа.
  Это путь сигнала, поэтому обычно проверка успевает раньше: от Initialize до первой покупки кластера проходят десятки секунд.
- Покупка кластера в пуле, чьего Initialize в потоке не было (подписка WS не доставила лог): Initialize и mint пула ищутся
  eth_getLogs по pool id за creator_check_window_blocks до свопа, не раньше блока старта запуска. Найден — классификация, дальше
  как выше. Один поиск на пул. Сбой RPC поиска не теряет своп: rpc_error в журнал, своп обрабатывается дальше.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from .chain import RpcError, RpcFailure, get_logs, normalize_log
from .feed import FeedStats
from .model import LiquidityModified, PoolInitialized, Swapped, TxRef
from .readiness import now_ms

if TYPE_CHECKING:
    from .shadow import Shadow

log = logging.getLogger(__name__)

LOOKED_MAX = 50_000  # память отметок «пул уже искали» (пулов, где торгует кластер, в сутки сотни)


class CreatorChecks:
    def __init__(self, sd: Shadow) -> None:
        self.sd = sd
        self.window = sd.sh.creator_check_window_blocks
        self.due = False  # есть ждущие пулы, реестр ещё не дочитан до их Initialize
        self.gated = True  # интервал funding_ondemand_min_s; исторический реплей (без заголовков и живых часов) — без него
        self.looked: dict[str, int] = {}  # пул -> блок свопа, на котором искали его Initialize (один поиск на пул)
        self.lookups = self.lookups_found = 0
        self.signal_path_ms: list[float] = []  # время проверок на пути свопа кластера (мс)

    def _uncovered(self) -> int | None:
        """Самый поздний блок Initialize среди ждущих пулов, ещё не покрытый реестром (None — таких нет)."""
        blocks = [i.pos.block for i, _l in self.sd.detector.unfunded.values() if i.pos.block >= self.sd.funded_to]
        return max(blocks) if blocks else None

    def refresh(self, force: bool) -> None:
        """Дочитать реестр до головы (и не меньше Initialize ждущих); force — без интервала funding_ondemand_min_s."""
        sd, top = self.sd, self._uncovered()
        if top is None:
            self.due = False
            return
        if not force and self.gated and sd.clock() - sd._t_funding < sd.sh.funding_ondemand_min_s:
            self.due = True
            return
        log.info("payout registry refresh on demand: %d template pool(s) wait for creator check", len(sd.detector.unfunded))
        sd._refresh_funding(max(sd.head, top), cache=False, tolerant=True)  # там же отказ пулам, чей Initialize реестр покрыл
        self.due = self._uncovered() is not None

    def counts(self, fs: FeedStats) -> dict[str, int]:
        """Счётчики для heartbeat и runs: логи потока, сверка logs WS, Initialize, ждущие проверки создателя, поиски Initialize."""
        st, lc = self.sd.detector.stats, self.sd.log_counts
        return {"pools_seen": st.pools_seen, "unfunded": st.unfunded, "promoted": st.promoted, "lookups": self.lookups,
                "lookups_found": self.lookups_found, "logs_liq": lc["liq"], "logs_swap": lc["swap"], "audits": fs.audits,
                "audit_missed": fs.audit_missed}

    def after_liq(self, liq: LiquidityModified) -> None:
        if liq.pool_id in self.sd.detector.unfunded:
            self.refresh(force=False)

    def on_head(self, n: int) -> None:
        if self.due:
            self.refresh(force=False)
        for pid in self.sd.detector.expire_unfunded(0, n - self.window):
            log.info("template pool %s: creator check window expired, rejected", pid)

    def before_swap(self, ev: Swapped) -> None:
        """Своп кластера через роутер фермы в пуле, который детектор ещё не принял: проверить пул до детектора."""
        det = self.sd.detector
        if ev.pool_id in det.pools or not det.strategy.signal_candidate(ev):
            return
        t0, did = now_ms(), False
        if ev.pool_id not in det.unfunded and ev.pool_id not in det.seen and ev.pool_id not in self.looked:
            self._lookup(ev)
            did = True
        init = det.candidate(ev)
        if init is not None and init.pos.block >= self.sd.funded_to:
            self.refresh(force=True)
            did = True
        if did:
            dt = now_ms() - t0
            self.signal_path_ms.append(dt)
            log.info("cluster swap in pool %s block %d: on-demand check %.0f ms, operator pool %s", ev.pool_id, ev.pos.block, dt,
                     ev.pool_id in det.pools)

    def _lookup(self, ev: Swapped) -> None:
        sd, b, pid = self.sd, ev.pos.block, ev.pool_id
        if len(self.looked) > LOOKED_MAX:
            self.looked.clear()
        self.looked[pid] = b
        self.lookups += 1
        lo = max(sd.start_block, b - self.window)
        pm, t = sd.cfg.contracts.pool_manager, sd.cfg.topics
        try:
            found = get_logs(sd.rpc, {"address": pm, "topics": [t.initialize, pid]}, lo, b, sd.sh.getlogs_chunk_blocks)
            if not found:
                return
            init = self._decode(found[0], sd.txref(str(found[0]["transactionHash"]).lower()))
            if not isinstance(init, PoolInitialized):
                return
            liqs = get_logs(sd.rpc, {"address": pm, "topics": [t.modify_liquidity, pid]}, init.pos.block, init.pos.block, 1)
        except (RpcFailure, RpcError) as e:
            log.warning("lookup of pool %s failed (%s): swap processed without it", pid, e)
            sd.event("rpc_error", block_from=lo, block_to=b, tx=ev.tx.hash, detail=f"pool lookup: {e}"[:300])
            return
        same = [x for x in (self._decode(lg, None) for lg in liqs) if isinstance(x, LiquidityModified) and x.tx.hash == init.tx.hash]
        self.lookups_found += 1
        log.warning("pool %s: Initialize (block %d) was not in the feed, found by lookup", pid, init.pos.block)
        sd.event("pool_lookup", block_from=init.pos.block, block_to=b, tx=init.tx.hash, detail=pid)
        sd.detector.add_late(init, min(same, key=lambda x: x.pos) if same else None)

    def _decode(self, lg: dict[str, Any], tx: TxRef | None) -> PoolInitialized | LiquidityModified | Swapped | None:
        return self.sd.dec.decode(normalize_log(lg), tx or TxRef(str(lg["transactionHash"]).lower(), "", ""))
