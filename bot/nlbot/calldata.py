"""Calldata: UniversalRouter V4_SWAP (exact in, single pool), Permit2.approve, ERC20.approve."""

from __future__ import annotations

from eth_abi.abi import encode

from .chain import selector
from .model import PoolKey

V4_SWAP = 0x10
SWAP_EXACT_IN_SINGLE = 0x06
SETTLE_ALL = 0x0C
TAKE_ALL = 0x0F
KEY_T = "(address,address,uint24,int24,address)"
MAX_UINT160 = 2**160 - 1
MAX_UINT48 = 2**48 - 1
MAX_UINT256 = 2**256 - 1


def ur_swap_exact_in(key: PoolKey, zero_for_one: bool, amount_in: int, min_out: int, deadline: int) -> bytes:
    """execute(commands=[V4_SWAP], inputs=[(actions, params)], deadline); actions = SWAP_EXACT_IN_SINGLE, SETTLE_ALL, TAKE_ALL."""
    c_in, c_out = (key.currency0, key.currency1) if zero_for_one else (key.currency1, key.currency0)
    actions = bytes([SWAP_EXACT_IN_SINGLE, SETTLE_ALL, TAKE_ALL])
    params = [
        encode([f"({KEY_T},bool,uint128,uint128,bytes)"], [(key.as_tuple(), zero_for_one, amount_in, min_out, b"")]),
        encode(["address", "uint256"], [c_in, amount_in]),
        encode(["address", "uint256"], [c_out, min_out]),
    ]
    v4_input = encode(["bytes", "bytes[]"], [actions, params])
    return selector("execute(bytes,bytes[],uint256)") + encode(["bytes", "bytes[]", "uint256"], [bytes([V4_SWAP]), [v4_input], deadline])


def erc20_approve(spender: str, amount: int = MAX_UINT256) -> bytes:
    return selector("approve(address,uint256)") + encode(["address", "uint256"], [spender, amount])


def permit2_approve(token: str, spender: str, amount: int = MAX_UINT160, expiration: int = MAX_UINT48) -> bytes:
    return selector("approve(address,address,uint160,uint48)") + encode(["address", "address", "uint160", "uint48"],
                                                                        [token, spender, amount, expiration])
