"""Нормализованные события сети и решения бота (общие для replay, shadow и live)."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, order=True)
class Pos:
    """Позиция события в цепочке: сортировка по (блок, индекс tx, индекс лога)."""

    block: int
    tx_index: int
    log_index: int


@dataclass(frozen=True)
class PoolKey:
    currency0: str
    currency1: str
    fee: int
    tick_spacing: int
    hooks: str

    def as_tuple(self) -> tuple[str, str, int, int, str]:
        return (self.currency0, self.currency1, self.fee, self.tick_spacing, self.hooks)


@dataclass(frozen=True)
class TxRef:
    hash: str
    sender: str  # tx.from
    to: str  # tx.to ("" для деплоя)


@dataclass(frozen=True)
class PoolInitialized:
    pos: Pos
    tx: TxRef
    pool_id: str
    key: PoolKey
    sqrt_price_x96: int
    tick: int


@dataclass(frozen=True)
class LiquidityModified:
    pos: Pos
    tx: TxRef
    pool_id: str
    sender: str
    tick_lower: int
    tick_upper: int
    liquidity_delta: int


@dataclass(frozen=True)
class Swapped:
    pos: Pos
    tx: TxRef
    pool_id: str
    sender: str  # Swap.sender (в v4 — роутер)
    amount0: int  # со стороны свопера: < 0 — заплачено в пул
    amount1: int
    sqrt_price_x96: int
    liquidity: int
    tick: int
    fee: int


@dataclass(frozen=True)
class FundingTx:
    """Транзакция в контракт выплат оператора (входной calldata декодирует стратегия)."""

    pos: Pos
    tx: TxRef
    input: str


Event = PoolInitialized | LiquidityModified | Swapped | FundingTx


@dataclass(frozen=True)
class OperatorPool:
    init: PoolInitialized
    first_liquidity: LiquidityModified
    token: str
    quote: str
    creator: str

    @property
    def pool_id(self) -> str:
        return self.init.pool_id


@dataclass(frozen=True)
class Signal:
    pool: OperatorPool
    swap: Swapped
    block_ts: float | None = None

    @property
    def block(self) -> int:
        return self.swap.pos.block

    def pos_key(self) -> Pos:
        return self.swap.pos
