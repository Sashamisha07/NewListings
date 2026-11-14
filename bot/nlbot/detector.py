"""Детектор: по потоку событий сети находит пулы оператора и сигналы на вход.

Состояние строится только из уже обработанных событий (ничего из «будущего»):
- реестр адресов, получивших ETH через контракт выплат (до блока события);
- Initialize ждёт первого ModifyLiquidity пула в той же транзакции, затем стратегия классифицирует пул;
- первый своп-сигнал в пуле оператора выдаётся один раз.
События нужно подавать в порядке (блок, индекс tx, индекс лога). strict=False (shadow: логи двух подписок WS могут
прийти вперемешку) — событие не по порядку считается в stats.out_of_order и обрабатывается.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field

from .model import Event, FundingTx, LiquidityModified, OperatorPool, PoolInitialized, Pos, Signal, Swapped
from .strategy import Strategy

log = logging.getLogger(__name__)


@dataclass
class DetectorStats:
    events: int = 0
    funding_txs: int = 0
    pools_seen: int = 0
    pools_accepted: int = 0
    rejects: dict[str, int] = field(default_factory=dict)
    swaps_in_operator_pools: int = 0
    signals: int = 0
    out_of_order: int = 0


class Detector:
    def __init__(self, strategy: Strategy, strict: bool = True) -> None:
        self.strategy = strategy
        self.strict = strict
        self.funded: dict[str, Pos] = {}  # адрес -> позиция первой выплаты
        self.pending: dict[str, PoolInitialized] = {}
        self.pools: dict[str, OperatorPool] = {}
        self.signalled: set[str] = set()
        self.stats = DetectorStats()
        self._last: Pos | None = None

    def preload_funding(self, txs: Iterable[FundingTx]) -> None:
        """Заполнить реестр выплат историей (только события строго до первого события окна)."""
        for t in txs:
            self._on_funding(t)

    def _on_funding(self, t: FundingTx) -> None:
        self.stats.funding_txs += 1
        for a in self.strategy.funded_addresses(t):
            self.funded.setdefault(a, t.pos)

    def _funded_before(self, addr: str, pos: Pos) -> bool:
        p = self.funded.get(addr)
        return p is not None and p < pos

    def _reject(self, reason: str) -> None:
        self.stats.rejects[reason] = self.stats.rejects.get(reason, 0) + 1

    def _classify(self, init: PoolInitialized, liq: LiquidityModified | None) -> None:
        v = self.strategy.classify_pool(init, liq, self._funded_before(init.tx.sender, init.pos))
        if not v.accepted or liq is None:
            self._reject(v.reason)
            return
        pool = self.strategy.make_pool(init, liq)
        self.pools[init.pool_id] = pool
        self.stats.pools_accepted += 1
        log.info("operator pool %s token %s creator %s (block %d)", init.pool_id, pool.token, pool.creator, init.pos.block)

    def on_event(self, ev: Event) -> Signal | None:
        pos = ev.pos
        if self._last is not None and pos < self._last:
            if self.strict:
                raise ValueError(f"events out of order: {pos} after {self._last}")
            self.stats.out_of_order += 1
        else:
            self._last = pos
        self.stats.events += 1
        if isinstance(ev, FundingTx):
            self._on_funding(ev)
            return None
        if isinstance(ev, PoolInitialized):
            self.stats.pools_seen += 1
            self.pending[ev.pool_id] = ev
            return None
        if isinstance(ev, LiquidityModified):
            init = self.pending.pop(ev.pool_id, None)
            if init is not None:
                self._classify(init, ev if ev.tx.hash == init.tx.hash else None)
            return None
        return self._on_swap(ev)

    def prune(self, before_block: int) -> int:
        """Забыть Initialize без ModifyLiquidity, созданные раньше before_block (память долгого shadow)."""
        old = [k for k, v in self.pending.items() if v.pos.block < before_block]
        for k in old:
            del self.pending[k]
        return len(old)

    def _on_swap(self, ev: Swapped) -> Signal | None:
        init = self.pending.pop(ev.pool_id, None)
        if init is not None:  # своп раньше mint в той же tx — не шаблон
            self._classify(init, None)
        pool = self.pools.get(ev.pool_id)
        if pool is None:
            return None
        self.stats.swaps_in_operator_pools += 1
        if ev.pool_id in self.signalled:
            return None
        if not self.strategy.is_signal(pool, ev).accepted:
            return None
        self.signalled.add(ev.pool_id)
        self.stats.signals += 1
        return Signal(pool=pool, swap=ev)

    def run(self, events: Iterable[Event]) -> Iterator[Signal]:
        for ev in sorted(events, key=lambda e: e.pos):
            s = self.on_event(ev)
            if s is not None:
                yield s
