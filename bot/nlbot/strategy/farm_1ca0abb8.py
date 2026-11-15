"""Ферма оператора 0x1ca0abb8 на Base (docs/cluster.md, docs/cluster_identity.md).

Пул оператора = (а) создатель пула (tx.from Initialize) получил ETH через контракт выплат 0xf4ff…27db
и (б) шаблон: Initialize через PositionManager, fee 0,01 % / tickSpacing 1, без хука, mint в той же tx,
односторонний диапазон от тика init до края. В исследовании оба фильтра дают точность 97 % / полноту 100 %.
Сигнал = покупка токена адресом кластера (tx.from) через роутер фермы (tx.to = 0xe264…;
в логе Swap.sender = UniversalRouter 0xd614…, который вызывает роутер).
"""

from __future__ import annotations

from typing import Any

from eth_abi.abi import decode

from ..model import FundingTx, LiquidityModified, OperatorPool, PoolInitialized, Swapped
from .base import Strategy, Verdict


class Farm1ca0abb8(Strategy):
    name = "farm_1ca0abb8"

    def __init__(self, params: dict[str, Any], position_manager: str, exit_after_signal_s: float) -> None:
        self.payout_contract = str(params["payout_contract"]).lower()
        self.payout_selector = str(params["payout_selector"]).lower()
        self.fee = int(params["pool_fee"])
        self.tick_spacing = int(params["pool_tick_spacing"])
        self.hooks = str(params["pool_hooks"]).lower()
        self.max_tick = int(params["max_tick"])
        self.tol = int(params["template_tick_tolerance"])
        self.quotes = {str(q).lower() for q in params["quote_currencies"]}
        self.router = str(params["farm_router"]).lower()
        self.swap_sender = str(params["farm_swap_sender"]).lower()
        self.cluster = {str(a).lower() for a in params["cluster"]}
        self.position_manager = position_manager.lower()
        self._exit_after_signal_s = exit_after_signal_s

    def funding_contracts(self) -> list[str]:
        return [self.payout_contract]

    def funded_addresses(self, tx: FundingTx) -> list[str]:
        if tx.tx.to != self.payout_contract or not tx.input.lower().startswith(self.payout_selector):
            return []
        try:
            rcpts, _amounts = decode(["address[]", "uint256[]"], bytes.fromhex(tx.input[10:]))
        except Exception:
            return []
        return [str(a).lower() for a in rcpts]

    def _one_sided(self, init: PoolInitialized, liq: LiquidityModified) -> bool:
        t = init.tick
        return (liq.tick_lower == -self.max_tick and abs(liq.tick_upper - t) <= self.tol) or (
            liq.tick_upper == self.max_tick and abs(liq.tick_lower - t) <= self.tol
        )

    def classify_pool(self, init: PoolInitialized, liq: LiquidityModified | None, creator_funded: bool) -> Verdict:
        k = init.key
        if k.fee != self.fee or k.tick_spacing != self.tick_spacing or k.hooks != self.hooks:
            return Verdict(False, "template: fee/tickSpacing/hooks")
        if init.tx.to != self.position_manager:
            return Verdict(False, "template: not via PositionManager")
        if liq is None or liq.tx.hash != init.tx.hash or liq.liquidity_delta <= 0:
            return Verdict(False, "template: no mint in the Initialize tx")
        if not self._one_sided(init, liq):
            return Verdict(False, "template: range is not one-sided from init tick")
        if k.currency0 not in self.quotes and k.currency1 not in self.quotes:
            return Verdict(False, "quote currency not supported")
        if not creator_funded:
            return Verdict(False, "creator not funded via payout contract")
        return Verdict(True, "operator pool: template + creator funded")

    def make_pool(self, init: PoolInitialized, liq: LiquidityModified) -> OperatorPool:
        k = init.key
        quote, token = (k.currency0, k.currency1) if k.currency0 in self.quotes else (k.currency1, k.currency0)
        return OperatorPool(init=init, first_liquidity=liq, token=token, quote=quote, creator=init.tx.sender)

    def signal_candidate(self, swap: Swapped) -> bool:
        return swap.sender == self.swap_sender and swap.tx.to == self.router and swap.tx.sender in self.cluster

    def is_signal(self, pool: OperatorPool, swap: Swapped) -> Verdict:
        if swap.sender != self.swap_sender or swap.tx.to != self.router:
            return Verdict(False, "swap not via farm router")
        if swap.tx.sender not in self.cluster:
            return Verdict(False, "tx.from not in cluster")
        token_is_1 = pool.token == pool.init.key.currency1
        tok_amt, quote_amt = (swap.amount1, swap.amount0) if token_is_1 else (swap.amount0, swap.amount1)
        if not (tok_amt > 0 and quote_amt < 0):
            return Verdict(False, "not a buy")
        return Verdict(True, "cluster buy via farm router")

    def signal_routers(self) -> list[str]:
        return [self.swap_sender]

    def exit_after_signal_s(self) -> float:
        return self._exit_after_signal_s
