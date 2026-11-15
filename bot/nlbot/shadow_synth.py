"""Синтетика shadow: сигнал по свежему заголовку для известного пула (замер задержки стадий на живом блоке) и загрузка пула
по id и блоку Initialize. Оценка результата для синтетики не делается."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from .chain import RpcError, RpcFailure, get_logs, normalize_log
from .feed import FeedItem
from .latency import entry_block
from .model import LiquidityModified, OperatorPool, PoolInitialized
from .readiness import now_ms

if TYPE_CHECKING:
    from .shadow import Shadow

log = logging.getLogger(__name__)


def synthetic_signal(sd: Shadow, it: FeedItem, ts_ms: float, exact: bool) -> None:
    """Свежий заголовок как «сигнал» по известному пулу: те же стадии на живом блоке. Сбой RPC — rpc_error и дальше."""
    assert sd.synthetic is not None and it.recv_ms is not None
    pool = sd.synthetic[0]
    try:
        sd.rpc.call("eth_getTransactionByBlockNumberAndIndex", [hex(it.block), "0x0"])  # замена поиска tx.from сигнала
        det = now_ms()
        stake_wei = int(sd.cfg.risk.stake_usd / sd.eth_usd_now() * 10**18)
        r = sd.probe.run(pool, stake_wei, sd.base_fee, int(ts_ms // 1000))
    except (RpcFailure, RpcError) as e:
        log.warning("synthetic signal at block %d: rpc error (%s)", it.block, e)
        sd.event("rpc_error", block_from=it.block, block_to=it.block, detail=f"synthetic: {e}"[:300])
        return
    b = entry_block(it.block, ts_ms, r.signed_ms, sd.cfg.network.block_time_at(it.block) * 1000, sd.sh.send_overhead_ms)
    sd.j.insert("shadow", run_id=sd.run_id, source="synthetic", pool_id=pool.pool_id, token=pool.token, signal_block=it.block,
                channel=it.channel, block_ts_ms=ts_ms, ts_ms_exact=int(exact), recv_ms=it.recv_ms, detected_ms=det,
                quoted_ms=r.quoted_ms, estimated_ms=r.estimated_ms, signed_ms=r.signed_ms, est_status=r.est_status,
                est_gas=r.est_gas, quote_out=str(r.quote_out) if r.quote_out is not None else None, stake_wei=str(stake_wei),
                signed_bytes=r.signed_bytes, entry_block=b, status="latency_only")


def load_pool(sd: Shadow, pool_id: str, init_block: int) -> OperatorPool:
    """Пул по id и блоку Initialize (для синтетики): Initialize + ModifyLiquidity той же tx -> стратегия."""
    t = sd.cfg.topics
    flt = {"address": sd.cfg.contracts.pool_manager, "topics": [[t.initialize, t.modify_liquidity], pool_id.lower()]}
    logs = get_logs(sd.rpc, flt, init_block, init_block, 1)
    evs = [sd.dec.decode(normalize_log(lg), sd.txref(str(lg["transactionHash"]).lower())) for lg in logs]
    init = next(e for e in evs if isinstance(e, PoolInitialized))
    liq = next(e for e in evs if isinstance(e, LiquidityModified) and e.tx.hash == init.tx.hash)
    return sd.strategy.make_pool(init, liq)
