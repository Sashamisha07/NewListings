"""Интерфейс стратегии: правила одной фермы/сети. Детектор и исполнитель от конкретной фермы не зависят."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass

from ..model import FundingTx, LiquidityModified, OperatorPool, PoolInitialized, Swapped


@dataclass(frozen=True)
class Verdict:
    accepted: bool
    reason: str


class Strategy(ABC):
    """Правила фермы: какие пулы её, что считать сигналом, как выходить."""

    name: str

    @abstractmethod
    def funding_contracts(self) -> list[str]:
        """Адреса, транзакции в которые финансируют создателей пулов (подписка детектора)."""

    @abstractmethod
    def funded_addresses(self, tx: FundingTx) -> list[str]:
        """Получатели ETH в транзакции финансирования."""

    @abstractmethod
    def classify_pool(self, init: PoolInitialized, liq: LiquidityModified | None, creator_funded: bool) -> Verdict:
        """Пул оператора или нет; liq — первый ModifyLiquidity пула в той же транзакции (или None)."""

    @abstractmethod
    def make_pool(self, init: PoolInitialized, liq: LiquidityModified) -> OperatorPool:
        """Описание принятого пула (токен, котировка, создатель)."""

    @abstractmethod
    def is_signal(self, pool: OperatorPool, swap: Swapped) -> Verdict:
        """Своп — сигнал на вход?"""

    @abstractmethod
    def signal_candidate(self, swap: Swapped) -> bool:
        """Своп мог бы быть сигналом в пуле оператора (проверки без пула: кто и через что): повод проверить неизвестный пул."""

    @abstractmethod
    def signal_routers(self) -> list[str]:
        """Swap.sender, по которым фильтровать подписку на свопы."""

    @abstractmethod
    def exit_after_signal_s(self) -> float:
        """Выход: секунд после блока сигнала (не после покупки)."""
