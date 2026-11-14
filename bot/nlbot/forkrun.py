"""Один проход сделки на anvil-форке: покупка, переигрывание исторических транзакций пула, продажа.

Порядок (блоки как в истории, временные метки — исторические):
  форк на блоке entry_state = блок покупки - 1;
  блок покупки: наши buy, approve(Permit2), Permit2.approve(UR), затем исторические tx пула этого блока;
  следующие блоки до выхода: исторические tx пула (impersonate отправителей, те же to/data/value/gas);
  блок выхода: наша продажа первой (= «в конце предыдущего блока», как в sim).
Если переигранная tx снимает ликвидность нашего пула (ModifyLiquidity < 0) — продажа сразу в следующем блоке.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

from .anvil import ANVIL_DEV_KEY, Anvil
from .chain import ChainState, RpcError
from .config import Config
from .executor import Executor, ForkBackend, SignedTx, Wallet
from .history import HistTx
from .model import OperatorPool

log = logging.getLogger(__name__)


@dataclass
class ForkPlan:
    pool: OperatorPool
    signal_block: int
    buy_block: int
    sell_block: int
    block_ts: dict[int, int]
    hist: list[HistTx]
    stake_usd: float


@dataclass
class ForkResult:
    entered: bool = False
    reason: str = ""
    eth_usd: float | None = None
    stake_wei: int = 0
    buy_min_out: int | None = None
    tokens: int = 0
    buy_tx: str | None = None
    sell_tx: str | None = None
    sell_block: int | None = None
    sold: bool = False
    sell_error: str | None = None
    proceeds_wei: int = 0
    l2_gas_wei: int = 0
    l1_fee_wei: int = 0
    result_wei: int = 0
    result_usd: float | None = None
    liquidity_removed_block: int | None = None
    pool_liquidity_at_sell: int | None = None
    replayed: list[dict[str, Any]] = field(default_factory=list)


def _status(rc: dict[str, Any] | None) -> int | None:
    return None if rc is None else int(str(rc["status"]), 16)


def _removes_liquidity(rc: dict[str, Any], pm: str, topic: str, pool_id: str) -> bool:
    for lg in rc.get("logs", []):
        t = [str(x).lower() for x in lg["topics"]]
        if str(lg["address"]).lower() == pm and t[0] == topic and t[1] == pool_id:
            delta = int.from_bytes(bytes.fromhex(str(lg["data"])[2:])[64:96], "big", signed=True)
            if delta < 0:
                return True
    return False


class ForkRunner:
    def __init__(self, cfg: Config, port: int) -> None:
        self.cfg = cfg
        self.port = port
        self.wallet = Wallet(ANVIL_DEV_KEY)

    def run(self, plan: ForkPlan) -> ForkResult:
        with Anvil(self.cfg, self.port, plan.buy_block - 1) as a:
            return self._run(a, plan)

    def _replay(self, a: Anvil, txs: list[HistTx], base_fee: int) -> list[tuple[HistTx, str | None, str]]:
        sent: list[tuple[HistTx, str | None, str]] = []
        for t in txs:
            if not t.to:
                sent.append((t, None, "skipped: contract creation"))
                continue
            max_fee = max(base_fee, 1) * 4
            need = t.value + t.gas * max_fee
            note = ""
            if int(str(a.rpc.call("eth_getBalance", [t.sender, "latest"])), 16) < need:
                a.set_balance(t.sender, need + 10**15)
                note = "balance topped up for gas"
            try:
                sent.append((t, a.send_as(t.sender, t.to, t.input, t.value, t.gas, max_fee), note))
            except RpcError as e:
                sent.append((t, None, f"rejected: {str(e)[:160]}"))
        return sent

    def _run(self, a: Anvil, p: ForkPlan) -> ForkResult:
        cfg, r = self.cfg, ForkResult()
        state = ChainState(a.rpc, cfg)
        ex = Executor(cfg, self.wallet, ForkBackend(a.rpc), state)
        me = self.wallet.address
        a.clear_code(me)
        a.set_balance(me, cfg.fork.dev_balance_wei)
        r.eth_usd = state.eth_usd()
        r.stake_wei = int(p.stake_usd / r.eth_usd * 10**18)
        r.buy_min_out = ex.buy_min_out(p.pool, r.stake_wei)
        if r.buy_min_out is None:
            r.reason = "quoter failed at entry"
            return r
        base_fee = state.header()["base_fee"]
        entry = ex.prepare_entry(p.pool, r.stake_wei, r.buy_min_out, base_fee, p.block_ts[p.buy_block])
        eth0 = state.eth_balance(me)
        ours: list[SignedTx] = list(entry)
        for t in entry:
            ex.submit(t)
        by_block: dict[int, list[HistTx]] = {}
        for x in p.hist:
            by_block.setdefault(x.block, []).append(x)
        sell_at = p.sell_block
        b = p.buy_block
        sell: SignedTx | None = None
        while b < sell_at:
            sent = self._replay(a, by_block.get(b, []), base_fee)
            blk = a.mine(p.block_ts[b])
            base_fee = blk["base_fee"]
            for ht, h, note in sent:
                rc = a.receipt(h) if h else None
                st = _status(rc)
                r.replayed.append({"block": ht.block, "tx_index": ht.tx_index, "hash": ht.hash, "from": ht.sender, "to": ht.to,
                                   "status": "not_sent" if h is None else ("ok" if st == 1 else "reverted"), "note": note,
                                   "gas_used": int(str(rc["gasUsed"]), 16) if rc else None})
                if rc and st == 1 and r.liquidity_removed_block is None and _removes_liquidity(
                        rc, cfg.contracts.pool_manager, cfg.topics.modify_liquidity, p.pool.pool_id):
                    r.liquidity_removed_block = b
            if b == p.buy_block:
                rcs = [a.receipt(t.hash) for t in entry]
                if _status(rcs[0]) != 1:
                    r.reason = "buy reverted"
                    return r
                r.entered, r.buy_tx = True, entry[0].hash
                r.l2_gas_wei += sum(int(str(x["gasUsed"]), 16) * int(str(x["effectiveGasPrice"]), 16) for x in rcs if x)
                r.tokens = state.erc20_balance(p.pool.token, me)
                if any(_status(x) != 1 for x in rcs[1:]):
                    r.reason = "approve/permit2 reverted"
                sell = ex.prepare_sell(p.pool, r.tokens, base_fee, p.block_ts[p.buy_block], deadline_extra_s=60)
            if r.liquidity_removed_block is not None and sell_at > b + 1:
                sell_at = b + 1  # стоп: ликвидность снята — продаём в следующем блоке
            b += 1
        assert sell is not None
        ex.submit(sell)
        ours.append(sell)
        a.mine(p.block_ts.get(sell_at, p.block_ts[p.sell_block]))
        rc = a.receipt(sell.hash)
        r.sell_tx, r.sell_block = sell.hash, sell_at
        r.pool_liquidity_at_sell = state.liquidity(p.pool.pool_id)
        if _status(rc) != 1:
            r.sell_error = "sell reverted" if rc else "sell not mined"
        else:
            assert rc is not None
            r.l2_gas_wei += int(str(rc["gasUsed"]), 16) * int(str(rc["effectiveGasPrice"]), 16)
        eth1 = state.eth_balance(me)
        r.l1_fee_wei = sum(state.l1_fee(t.raw) for t in ours)
        r.proceeds_wei = eth1 - eth0 + r.stake_wei + r.l2_gas_wei
        r.sold = r.sell_error is None and r.proceeds_wei > 0
        r.result_wei = eth1 - eth0 - r.l1_fee_wei
        r.result_usd = r.result_wei / 10**18 * r.eth_usd
        r.reason = r.reason or "ok"
        return r
