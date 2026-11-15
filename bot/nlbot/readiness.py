"""«Готово к отправке» в shadow: котировка, calldata, eth_estimateGas, подпись эфемерным ключом. Без отправки.

Ключ — случайный, создаётся в памяти на каждый сигнал (Wallet.ephemeral) и выбрасывается после подписи; адрес
пустой. Для eth_estimateGas баланс адреса подставляется state override (третий параметр), без него покупка
с value > 0 не оценивается. Если узел не принимает override или оценка ревертится — статус пишется в журнал,
газ берётся из конфига (trading.buy_gas_limit). Подписанные транзакции никуда не отправляются: бэкенд DryBackend
отказывает в отправке, а RpcClient — в eth_sendRawTransaction к сети без LiveAuthorization.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass

from .chain import ChainState, RpcClient, RpcError, RpcFailure
from .config import Config
from .executor import DryBackend, Executor, Wallet
from .model import OperatorPool

log = logging.getLogger(__name__)


def now_ms() -> float:
    return time.time() * 1000.0


@dataclass(frozen=True)
class Ready:
    quoted_ms: float
    estimated_ms: float
    signed_ms: float
    stake_wei: int
    quote_out: int | None
    est_gas: int | None
    est_status: str
    signed_bytes: int
    buy_hash: str


class ReadyProbe:
    def __init__(self, cfg: Config, rpc: RpcClient, state: ChainState) -> None:
        self.cfg, self.rpc, self.state = cfg, rpc, state

    def _estimate(self, ex: Executor, pool: OperatorPool, stake_wei: int, min_out: int, now_ts: int, block: str) -> tuple[int | None, str]:
        if not self.cfg.shadow.estimate_gas:
            return None, "disabled"
        data = ex.buy_calldata(pool, stake_wei, min_out, now_ts)
        tx = {"from": ex.wallet.address, "to": self.cfg.contracts.universal_router, "value": hex(stake_wei), "data": "0x" + data.hex()}
        override = {ex.wallet.address: {"balance": hex(self.cfg.shadow.signer_balance_wei)}}
        try:
            return int(str(self.rpc.call("eth_estimateGas", [tx, block, override])), 16), "ok"
        except RpcError as e:
            return None, f"rpc_error: {str(e.error)[:120]}"
        except RuntimeError as e:
            return None, f"failed: {str(e)[:120]}"

    def run(self, pool: OperatorPool, stake_wei: int, base_fee: int, now_ts: int, block: str = "latest") -> Ready:
        """Все стадии подряд от текущего момента; block — состояние для eth_call (live: latest, реплей: блок сигнала)."""
        ex = Executor(self.cfg, Wallet.ephemeral(), DryBackend(self.rpc), self.state)
        ex.set_nonce(0)
        try:
            q = ex.buy_quote(pool, stake_wei, block)
        except RpcFailure as e:  # котировка недоступна: сигнал не теряется, стадии идут дальше с quote_out = NULL
            log.warning("quote failed (%s): continue without quote", e)
            q = None
        t_q = now_ms()
        min_out = ex.min_out(q) if q is not None else 0
        gas, status = self._estimate(ex, pool, stake_wei, min_out, now_ts, block)
        t_e = now_ms()
        txs = ex.prepare_entry(pool, stake_wei, min_out, base_fee, now_ts, buy_gas=int(gas * 1.25) if gas else None)
        t_s = now_ms()
        return Ready(t_q, t_e, t_s, stake_wei, q, gas, status, sum(len(t.raw) for t in txs), txs[0].hash)
