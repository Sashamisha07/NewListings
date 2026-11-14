"""Исполнитель: сборка и подпись транзакций (покупка, approve + Permit2, продажа), nonce, отправка через бэкенд.

Ключ берётся только из переменной окружения (имя — trading.key_env в конфиге); на форке — публичный ключ
anvil-dev (nlbot.anvil). В логах и журнале ключ не появляется.
Бэкенды: ForkBackend — локальный anvil (127.0.0.1); LiveBackend — сеть, только с LiveAuthorization.
"""

from __future__ import annotations

import os
import secrets
from dataclasses import dataclass
from typing import Any

from eth_account import Account
from eth_utils.address import to_checksum_address

from .calldata import erc20_approve, permit2_approve, ur_swap_exact_in
from .chain import ChainState, LiveAuthorization, RpcClient, is_local
from .config import Config
from .model import OperatorPool


@dataclass(frozen=True)
class SignedTx:
    kind: str
    nonce: int
    raw: bytes
    hash: str
    to: str
    value: int
    gas: int


class Wallet:
    """Подписант. Ключ не хранится в атрибутах в открытом виде — только объект eth_account."""

    def __init__(self, private_key: str) -> None:
        self._acct = Account.from_key(private_key)
        self.address: str = str(self._acct.address).lower()

    @classmethod
    def from_env(cls, var: str) -> Wallet:
        k = os.environ.get(var)
        if not k:
            raise RuntimeError(f"private key env var {var} is not set")
        return cls(k)

    @classmethod
    def ephemeral(cls) -> Wallet:
        """Случайный ключ в памяти (shadow: замер подписи). Адрес пустой, ключ нигде не сохраняется."""
        return cls("0x" + secrets.token_hex(32))

    def sign(self, tx: dict[str, Any]) -> tuple[bytes, str]:
        s = self._acct.sign_transaction(tx)
        return bytes(s.raw_transaction), "0x" + bytes(s.hash).hex()

    def __repr__(self) -> str:
        return f"Wallet({self.address})"


class Backend:
    """Куда отправлять подписанные транзакции."""

    def __init__(self, rpc: RpcClient) -> None:
        self.rpc = rpc

    def send(self, tx: SignedTx) -> str:
        return str(self.rpc.call("eth_sendRawTransaction", ["0x" + tx.raw.hex()]))

    def receipt(self, tx_hash: str) -> dict[str, Any] | None:
        r = self.rpc.call("eth_getTransactionReceipt", [tx_hash])
        return dict(r) if r else None


class ForkBackend(Backend):
    def __init__(self, rpc: RpcClient) -> None:
        if not is_local(rpc.url):
            raise PermissionError("ForkBackend works only with a local anvil (127.0.0.1)")
        super().__init__(rpc)


class LiveBackend(Backend):
    def __init__(self, rpc: RpcClient, auth: LiveAuthorization) -> None:
        if rpc.live is not auth:
            raise PermissionError("LiveBackend requires the RpcClient created with the same LiveAuthorization")
        super().__init__(rpc)


class DryBackend(Backend):
    """Shadow: чтение через rpc, отправка запрещена."""

    def send(self, tx: SignedTx) -> str:
        raise PermissionError("shadow: sending transactions is disabled")


class Executor:
    def __init__(self, cfg: Config, wallet: Wallet, backend: Backend, state: ChainState) -> None:
        self.cfg = cfg
        self.t = cfg.trading
        self.c = cfg.contracts
        self.wallet = wallet
        self.backend = backend
        self.state = state
        self._nonce: int | None = None

    def sync_nonce(self) -> int:
        self._nonce = int(str(self.backend.rpc.call("eth_getTransactionCount", [self.wallet.address, "pending"])), 16)
        return self._nonce

    def set_nonce(self, nonce: int) -> None:
        """Nonce известен заранее (эфемерный адрес shadow: 0) — без запроса к узлу."""
        self._nonce = nonce

    def _next_nonce(self) -> int:
        if self._nonce is None:
            self.sync_nonce()
        assert self._nonce is not None
        n = self._nonce
        self._nonce += 1
        return n

    def _sign(self, kind: str, to: str, data: bytes, value: int, gas: int, base_fee: int) -> SignedTx:
        nonce = self._next_nonce()
        tx = {"chainId": self.cfg.network.chain_id, "nonce": nonce, "to": self._checksum(to), "value": value, "data": data,
              "gas": gas, "maxPriorityFeePerGas": self.t.priority_fee_wei,
              "maxFeePerGas": base_fee * self.t.max_fee_multiplier + self.t.priority_fee_wei, "type": 2}
        raw, h = self.wallet.sign(tx)
        return SignedTx(kind, nonce, raw, h, to, value, gas)

    @staticmethod
    def _checksum(a: str) -> str:
        return str(to_checksum_address(a))

    def _zfo_buy(self, pool: OperatorPool) -> bool:
        return pool.quote == pool.init.key.currency0  # платим currency0 (ETH) -> zeroForOne

    def buy_quote(self, pool: OperatorPool, stake_wei: int, block: str = "latest") -> int | None:
        return self.state.quote_exact_in(pool.init.key, self._zfo_buy(pool), stake_wei, block)

    def min_out(self, quote: int) -> int:
        return quote * (10_000 - self.t.buy_slippage_bps) // 10_000

    def buy_min_out(self, pool: OperatorPool, stake_wei: int) -> int | None:
        q = self.buy_quote(pool, stake_wei)
        return None if q is None else self.min_out(q)

    def buy_calldata(self, pool: OperatorPool, stake_wei: int, min_out: int, now_ts: int) -> bytes:
        if pool.quote != self.c.native:
            raise ValueError("only native-ETH quoted pools are supported")
        return ur_swap_exact_in(pool.init.key, self._zfo_buy(pool), stake_wei, min_out, now_ts + self.t.deadline_s)

    def prepare_entry(self, pool: OperatorPool, stake_wei: int, min_out: int, base_fee: int, now_ts: int,
                      buy_gas: int | None = None) -> list[SignedTx]:
        """Покупка + подготовка продажи (approve токена в Permit2 и Permit2 -> UniversalRouter), подряд по nonce."""
        data = self.buy_calldata(pool, stake_wei, min_out, now_ts)
        buy = self._sign("buy", self.c.universal_router, data, stake_wei, buy_gas or self.t.buy_gas_limit, base_fee)
        ap = self._sign("approve", pool.token, erc20_approve(self.c.permit2), 0, self.t.approve_gas_limit, base_fee)
        p2 = self._sign("permit2", self.c.permit2, permit2_approve(pool.token, self.c.universal_router), 0, self.t.approve_gas_limit,
                        base_fee)
        return [buy, ap, p2]

    def prepare_sell(self, pool: OperatorPool, amount: int, base_fee: int, now_ts: int, deadline_extra_s: int = 0) -> SignedTx:
        """Продажа всего количества: подписывается сразу после покупки, отправляется в момент выхода."""
        data = ur_swap_exact_in(pool.init.key, not self._zfo_buy(pool), amount, self.t.sell_min_out_wei,
                                now_ts + self.t.deadline_s + deadline_extra_s)
        return self._sign("sell", self.c.universal_router, data, 0, self.t.sell_gas_limit, base_fee)

    def submit(self, tx: SignedTx) -> str:
        return self.backend.send(tx)
