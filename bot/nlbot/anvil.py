"""Локальный anvil-форк Base: запуск/остановка процесса и чит-методы (impersonate, баланс, майнинг блоков).

Только 127.0.0.1. Процесс всегда останавливается в __exit__ (контекстный менеджер).
"""

from __future__ import annotations

import logging
import subprocess
import time
from typing import Any

from .chain import RpcClient
from .config import Config

log = logging.getLogger(__name__)

# anvil-dev: публичный тестовый ключ anvil (аккаунт #1 из стандартной мнемоники "test test ... junk").
# Только для локального форка; LiveBackend и cli live его не принимают.
ANVIL_DEV_KEY = "0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d"
ANVIL_DEV_ADDRESS = "0x70997970c51812dc3a010c7d01b50e0d17dc79c8"


class Anvil:
    def __init__(self, cfg: Config, port: int, fork_block: int) -> None:
        self.cfg = cfg
        self.port = port
        self.fork_block = fork_block
        self.url = f"http://127.0.0.1:{port}"
        self.proc: subprocess.Popen[bytes] | None = None
        self.rpc = RpcClient(self.url, retries=3, timeout=600)

    def __enter__(self) -> Anvil:
        f = self.cfg.fork
        f.cache_dir.mkdir(parents=True, exist_ok=True)
        f.log_dir.mkdir(parents=True, exist_ok=True)
        logf = (f.log_dir / f"anvil_{self.port}.log").open("ab")
        cmd = [str(f.anvil_bin), "--fork-url", self.cfg.network.rpc_url, "--fork-block-number", str(self.fork_block),
               "--fork-header", f"User-Agent: {self.cfg.network.rpc_user_agent}", "--port", str(self.port), "--host", "127.0.0.1",
               "--chain-id", str(self.cfg.network.chain_id), "--no-mining", "--order", "fifo", "--auto-impersonate",
               "--retries", "20", "--timeout", "120000", "--compute-units-per-second", "200",
               "--cache-path", str(f.cache_dir), "--silent"]
        self.proc = subprocess.Popen(cmd, stdout=logf, stderr=logf)
        logf.close()
        for _ in range(240):
            try:
                self.rpc.call("eth_blockNumber")
                return self
            except Exception:
                if self.proc.poll() is not None:
                    raise RuntimeError(f"anvil exited with {self.proc.returncode}") from None
                time.sleep(0.5)
        self.__exit__(None, None, None)
        raise RuntimeError("anvil did not start")

    def __exit__(self, *_: Any) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)
        self.proc = None

    # ---- чит-методы
    def set_balance(self, who: str, wei: int) -> None:
        self.rpc.call("anvil_setBalance", [who, hex(wei)])

    def clear_code(self, who: str) -> None:
        """Снять код (напр. 7702-делегацию) с адреса на форке."""
        self.rpc.call("anvil_setCode", [who, "0x"])

    def next_timestamp(self, ts: int) -> None:
        self.rpc.call("evm_setNextBlockTimestamp", [ts])

    def mine(self, ts: int | None = None) -> dict[str, Any]:
        if ts is not None:
            self.next_timestamp(ts)
        self.rpc.call("evm_mine", [])
        b = self.rpc.call("eth_getBlockByNumber", ["latest", False])
        return {"number": int(b["number"], 16), "timestamp": int(b["timestamp"], 16), "base_fee": int(b["baseFeePerGas"], 16),
                "txs": list(b["transactions"])}

    def send_as(self, sender: str, to: str, data: str, value: int, gas: int, max_fee: int) -> str:
        """Отправить транзакцию от имени исторического адреса (auto-impersonate), priority fee 0 (порядок — fifo)."""
        tx = {"from": sender, "to": to, "data": data, "value": hex(value), "gas": hex(gas), "maxFeePerGas": hex(max_fee),
              "maxPriorityFeePerGas": "0x0"}
        return str(self.rpc.call("eth_sendTransaction", [tx]))

    def receipt(self, h: str) -> dict[str, Any] | None:
        r = self.rpc.call("eth_getTransactionReceipt", [h])
        return dict(r) if r else None
