"""Детектор и стратегия фермы на синтетических событиях (без сети)."""

from __future__ import annotations

from eth_abi.abi import encode

from nlbot.config import Config
from nlbot.detector import Detector
from nlbot.model import Event, FundingTx, LiquidityModified, PoolInitialized, PoolKey, Pos, Signal, Swapped, TxRef
from nlbot.strategy import load_strategy

ETH = "0x0000000000000000000000000000000000000000"
TOKEN = "0x00000000000000000000000000000000000000aa"
CREATOR = "0x00000000000000000000000000000000000000c1"
POOL = "0x" + "11" * 32
MAX_TICK = 887272


def funding(cfg: Config, block: int, rcpts: list[str]) -> FundingTx:
    s = cfg.strategy
    data = s["payout_selector"] + encode(["address[]", "uint256[]"], [rcpts, [10**15] * len(rcpts)]).hex()
    return FundingTx(Pos(block, 0, -1), TxRef("0xf" + str(block), "0x00000000000000000000000000000000000000f0", s["payout_contract"]), data)


def init(cfg: Config, block: int, *, fee: int = 100, ts: int = 1, tx_to: str | None = None, pool: str = POOL,
         creator: str = CREATOR) -> PoolInitialized:
    tx = TxRef("0xinit" + pool[-4:] + str(block), creator, tx_to or cfg.contracts.position_manager)
    return PoolInitialized(Pos(block, 3, 1), tx, pool, PoolKey(ETH, TOKEN, fee, ts, ETH), 2**96, 191147)


def mint(ini: PoolInitialized, tl: int = 191147, tu: int = MAX_TICK, same_tx: bool = True) -> LiquidityModified:
    tx = ini.tx if same_tx else TxRef("0xother", ini.tx.sender, ini.tx.to)
    pos = Pos(ini.pos.block, ini.pos.tx_index, 2) if same_tx else Pos(ini.pos.block + 1, 0, 0)
    return LiquidityModified(pos, tx, ini.pool_id, ini.tx.to, tl, tu, 10**22)


def swap(cfg: Config, block: int, *, sender: str | None = None, frm: str | None = None, to: str | None = None,
         buy: bool = True, pool: str = POOL, idx: int = 0) -> Swapped:
    s = cfg.strategy
    tx = TxRef(f"0xs{block}{idx}", frm or s["cluster"][0], to or s["farm_router"])
    a0, a1 = (-10**16, 10**20) if buy else (10**16, -10**20)
    return Swapped(Pos(block, 5 + idx, 0), tx, pool, sender or s["farm_swap_sender"], a0, a1, 2**96, 10**22, 191200, 100)


def run(cfg: Config, events: list[Event]) -> tuple[Detector, list[Signal]]:
    d = Detector(load_strategy(cfg))
    return d, list(d.run(events))


def test_operator_pool_and_signal(cfg: Config) -> None:
    i = init(cfg, 100)
    d, sigs = run(cfg, [funding(cfg, 50, [CREATOR]), i, mint(i), swap(cfg, 120), swap(cfg, 130)])
    assert POOL in d.pools and d.pools[POOL].token == TOKEN and d.pools[POOL].creator == CREATOR
    assert len(sigs) == 1 and sigs[0].block == 120  # только первый сигнал в пуле


def test_lower_range_variant_accepted(cfg: Config) -> None:
    i = init(cfg, 100)
    d, _ = run(cfg, [funding(cfg, 50, [CREATOR]), i, mint(i, tl=-MAX_TICK, tu=191148)])
    assert POOL in d.pools


def test_creator_not_funded_rejected(cfg: Config) -> None:
    i = init(cfg, 100)
    d, sigs = run(cfg, [funding(cfg, 50, ["0x00000000000000000000000000000000000000c2"]), i, mint(i), swap(cfg, 120)])
    assert not d.pools and not sigs
    assert d.stats.rejects == {"creator not funded via payout contract": 1}


def test_funding_after_pool_does_not_count(cfg: Config) -> None:
    i = init(cfg, 100)
    d, sigs = run(cfg, [i, mint(i), funding(cfg, 101, [CREATOR]), swap(cfg, 120)])
    assert not d.pools and not sigs


def test_template_violations_rejected(cfg: Config) -> None:
    f = funding(cfg, 50, [CREATOR])
    for ini in (init(cfg, 100, fee=3000), init(cfg, 100, ts=60), init(cfg, 100, tx_to="0x00000000000000000000000000000000000000dd")):
        d, _s = run(cfg, [f, ini, mint(ini)])
        assert not d.pools
    ini = init(cfg, 100)
    d, _s = run(cfg, [f, ini, mint(ini, same_tx=False)])
    assert not d.pools and "template: no mint in the Initialize tx" in d.stats.rejects
    d, _s = run(cfg, [f, ini, mint(ini, tl=100, tu=200)])
    assert not d.pools and "template: range is not one-sided from init tick" in d.stats.rejects


def test_signal_filters(cfg: Config) -> None:
    i = init(cfg, 100)
    base: list[Event] = [funding(cfg, 50, [CREATOR]), i, mint(i)]
    stranger = "0x00000000000000000000000000000000000000ee"
    for bad in (swap(cfg, 120, frm=stranger), swap(cfg, 120, sender=stranger), swap(cfg, 120, to=stranger), swap(cfg, 120, buy=False)):
        _d, sigs = run(cfg, [*base, bad])
        assert sigs == [], bad
    _d, sigs = run(cfg, [*base, swap(cfg, 120, buy=False), swap(cfg, 121, frm=cfg.strategy["cluster"][-1])])
    assert [s.block for s in sigs] == [121]  # адрес из расширения кластера


def test_swap_in_unknown_pool_ignored(cfg: Config) -> None:
    _d, sigs = run(cfg, [swap(cfg, 120, pool="0x" + "22" * 32)])
    assert sigs == []


def test_out_of_order_events_rejected(cfg: Config) -> None:
    d = Detector(load_strategy(cfg))
    d.on_event(swap(cfg, 120))
    try:
        d.on_event(swap(cfg, 110))
    except ValueError:
        return
    raise AssertionError("expected ValueError")


def test_bad_funding_calldata_ignored(cfg: Config) -> None:
    s = load_strategy(cfg)
    t = FundingTx(Pos(1, 0, -1), TxRef("0x1", "0x2", cfg.strategy["payout_contract"]), cfg.strategy["payout_selector"] + "00")
    assert s.funded_addresses(t) == []
