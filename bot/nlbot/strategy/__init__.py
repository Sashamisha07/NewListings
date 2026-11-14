"""Стратегии ферм. Новая ферма = новый модуль + запись в STRATEGIES + свой конфиг."""

from __future__ import annotations

from ..config import Config
from .base import Strategy, Verdict
from .farm_1ca0abb8 import Farm1ca0abb8

STRATEGIES: dict[str, type[Farm1ca0abb8]] = {Farm1ca0abb8.name: Farm1ca0abb8}


def load_strategy(cfg: Config) -> Strategy:
    name = str(cfg.strategy["name"])
    if name not in STRATEGIES:
        raise ValueError(f"unknown strategy {name!r}; known: {sorted(STRATEGIES)}")
    return STRATEGIES[name](cfg.strategy, cfg.contracts.position_manager, cfg.trading.exit_after_signal_s)


__all__ = ["Strategy", "Verdict", "load_strategy"]
