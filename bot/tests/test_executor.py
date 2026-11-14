"""Calldata, подпись и запреты отправки (без сети)."""

from __future__ import annotations

import pytest
from eth_abi.abi import decode

from nlbot.anvil import ANVIL_DEV_ADDRESS, ANVIL_DEV_KEY
from nlbot.calldata import ur_swap_exact_in
from nlbot.chain import RpcClient, selector
from nlbot.executor import ForkBackend, Wallet
from nlbot.forkrun import _removes_liquidity
from nlbot.model import PoolKey

KEY = PoolKey("0x0000000000000000000000000000000000000000", "0x00000000000000000000000000000000000000aa", 100, 1,
              "0x0000000000000000000000000000000000000000")


def test_ur_swap_calldata_decodes() -> None:
    data = ur_swap_exact_in(KEY, True, 123, 45, 999)
    assert data[:4] == selector("execute(bytes,bytes[],uint256)")
    cmds, inputs, deadline = decode(["bytes", "bytes[]", "uint256"], data[4:])
    assert cmds == b"\x10" and deadline == 999
    actions, params = decode(["bytes", "bytes[]"], inputs[0])
    assert actions == bytes([0x06, 0x0C, 0x0F])
    (key, zfo, amt, min_out, _hook), = decode(["((address,address,uint24,int24,address),bool,uint128,uint128,bytes)"], params[0])
    assert (zfo, amt, min_out, key[2], key[3]) == (True, 123, 45, 100, 1)


def test_wallet_dev_key_address_and_no_key_in_repr() -> None:
    w = Wallet(ANVIL_DEV_KEY)  # anvil-dev
    assert w.address == ANVIL_DEV_ADDRESS
    assert ANVIL_DEV_KEY[2:12] not in repr(w)


def test_wallet_from_env_requires_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("NLBOT_TEST_KEY", raising=False)
    with pytest.raises(RuntimeError):
        Wallet.from_env("NLBOT_TEST_KEY")


def test_send_to_remote_rpc_forbidden() -> None:
    rpc = RpcClient("https://base-rpc.publicnode.com")
    with pytest.raises(PermissionError):
        rpc.call("eth_sendRawTransaction", ["0x00"])
    with pytest.raises(PermissionError):
        ForkBackend(rpc)


def test_liquidity_removal_detected_in_receipt() -> None:
    pm, topic, pool = "0xpm", "0xtopic", "0x" + "11" * 32

    def rc(delta: int) -> dict[str, object]:
        data = "0x" + (b"\x00" * 64 + delta.to_bytes(32, "big", signed=True) + b"\x00" * 32).hex()
        return {"logs": [{"address": pm, "topics": [topic, pool, "0x00"], "data": data}]}

    assert _removes_liquidity(rc(-5), pm, topic, pool)
    assert not _removes_liquidity(rc(5), pm, topic, pool)
    assert not _removes_liquidity(rc(-5), pm, topic, "0x" + "22" * 32)
