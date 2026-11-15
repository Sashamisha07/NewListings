"""Детектор: по потоку событий сети находит пулы оператора и сигналы на вход.

Состояние строится только из уже обработанных событий (ничего из «будущего»):
- реестр адресов, получивших ETH через контракт выплат (до блока события);
- Initialize ждёт первого ModifyLiquidity пула в той же транзакции, затем стратегия классифицирует пул;
- первый своп-сигнал в пуле оператора выдаётся один раз.
Shadow (keep_unfunded_blocks > 0): реестр выплат там дочитывается с опозданием, поэтому пул по шаблону от создателя, которого
ещё нет в реестре, не отбрасывается, а ждёт в unfunded: выплата ему раньше Initialize, найденная позже, принимает пул
(_promote); реестр покрыл блок Initialize, а выплаты нет — отказ (expire_unfunded); старше keep_unfunded_blocks — тоже отказ.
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
    unfunded: int = 0  # пулов по шаблону ждали проверки создателя
    promoted: int = 0  # из них приняты после дочитывания реестра


class Detector:
    def __init__(self, strategy: Strategy, strict: bool = True, keep_unfunded_blocks: int = 0) -> None:
        self.strategy = strategy
        self.strict = strict
        self.keep_unfunded_blocks = keep_unfunded_blocks
        self.unfunded: dict[str, tuple[PoolInitialized, LiquidityModified]] = {}  # пул по шаблону, создатель ещё не в реестре
        self.seen: dict[str, int] = {}  # пул -> блок Initialize (shadow: пулы, чей Initialize уже был в потоке)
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
        if self.unfunded:
            self._promote()

    def _promote(self) -> None:
        for pid, (init, liq) in list(self.unfunded.items()):
            if self._funded_before(init.tx.sender, init.pos):
                del self.unfunded[pid]
                self.stats.promoted += 1
                self._accept(init, liq)

    def expire_unfunded(self, covered_to: int, before_block: int) -> list[str]:
        """Отказ ждущим пулам: реестр покрыл блок Initialize (блоки < covered_to), а выплаты нет, или Initialize < before_block."""
        old = [k for k, (i, _l) in self.unfunded.items() if i.pos.block < covered_to or i.pos.block < before_block]
        for k in old:
            del self.unfunded[k]
            self._reject("creator not funded via payout contract")
        return old

    def _funded_before(self, addr: str, pos: Pos) -> bool:
        p = self.funded.get(addr)
        return p is not None and p < pos

    def _reject(self, reason: str) -> None:
        self.stats.rejects[reason] = self.stats.rejects.get(reason, 0) + 1

    def _classify(self, init: PoolInitialized, liq: LiquidityModified | None) -> None:
        funded = self._funded_before(init.tx.sender, init.pos)
        v = self.strategy.classify_pool(init, liq, funded)
        if v.accepted and liq is not None:
            self._accept(init, liq)
        elif not funded and liq is not None and self.keep_unfunded_blocks > 0 and self.strategy.classify_pool(init, liq, True).accepted:
            self.unfunded[init.pool_id] = (init, liq)
            self.stats.unfunded += 1
            log.info("template pool %s by creator %s not in payout registry yet: waiting for creator check", init.pool_id, init.tx.sender)
        else:
            self._reject(v.reason)

    def add_late(self, init: PoolInitialized, liq: LiquidityModified | None) -> None:
        """Initialize пула, найденный не в потоке (по требованию на сигнале): классифицировать вне порядка событий."""
        self.stats.pools_seen += 1
        self.seen[init.pool_id] = init.pos.block
        self._classify(init, liq)

    def candidate(self, ev: Swapped) -> PoolInitialized | None:
        """Своп был бы сигналом в пуле, который ждёт проверки создателя -> его Initialize (проверить реестр до сигнала)."""
        c = self.unfunded.get(ev.pool_id)
        if c is None or ev.pool_id in self.signalled or not self.strategy.is_signal(self.strategy.make_pool(*c), ev).accepted:
            return None
        return c[0]

    def _accept(self, init: PoolInitialized, liq: LiquidityModified) -> None:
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
            if self.keep_unfunded_blocks > 0:
                self.seen[ev.pool_id] = ev.pos.block
            return None
        if isinstance(ev, LiquidityModified):
            init = self.pending.pop(ev.pool_id, None)
            if init is not None:
                self._classify(init, ev if ev.tx.hash == init.tx.hash else None)
            return None
        return self._on_swap(ev)

    def prune(self, before_block: int, seen_before_block: int | None = None) -> int:
        """Забыть Initialize без ModifyLiquidity раньше before_block и отметки seen раньше seen_before_block (память shadow)."""
        old = [k for k, v in self.pending.items() if v.pos.block < before_block]
        for k in old:
            del self.pending[k]
        if seen_before_block is not None:
            for k in [k for k, b in self.seen.items() if b < seen_before_block]:
                del self.seen[k]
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
