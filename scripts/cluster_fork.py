"""Шаг 5: продаваемость токенов кластера на локальном форке Base (anvil).

Только локальный форк: ничего не отправляется в реальную сеть, реальных ключей нет
(тестовые адреса через --auto-impersonate). Один процесс anvil, переключение блоков anvil_reset.

Стадии:
  pools                      — список пулов (первая покупка кластера), блоки входа/продажи -> scratch/fork/pools.csv
  run [--only id,..] [--n N] — форки покупки и продажи, результат дописывается в scratch/fork/results.jsonl
  trace POOL_ID              — полный callTracer обеих сделок для валидации (scratch/fork/trace_<pool>.json)
  report                     — data/cluster/fork_sellability.csv, fork_result_main.csv, сводка
"""
import sys, os, json, time, math, subprocess, argparse
import requests
import pandas as pd
from eth_abi import encode, decode
from eth_utils import keccak

ROOT = "/home/user/newlistings"
SCR = "/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad"
WD = SCR + "/fork"
os.makedirs(WD, exist_ok=True)
RPC = "https://base-rpc.publicnode.com"
UA = "Mozilla/5.0 (fork-research)"
ANVIL_PORT = 8547
A = f"http://127.0.0.1:{ANVIL_PORT}"

CLUSTER = ["0x3be898e54e76edc34b9d4eaf4775402432b4f29b", "0xf8e5dd597ffdc9f82b10d816303a34b73d31f749",
           "0x7c4541193a4928d14eb37e645adee082bce84ab9", "0x8da79c8c7488a59f193954ca9b26675fe6614e56"]
UR = "0x6ff5693b99212da76ad316178a184ab56d299b43"
PERMIT2 = "0x000000000022d473030f116ddee9f6b43ac78ba3"
QUOTER = "0x0d5e0f971ed27fbff6c2837bf31316121532048d"
STATEVIEW = "0xa3c0c9b65bad0b08107aa264b0f3db444b867a71"
POOLMANAGER = "0x498581ff718922c3f8e6a244956af099b2652b2b"
GPO = "0x420000000000000000000000000000000000000f"
REF_POOL = "0xe070797535b13431808f8fc81fdbe7b41362960ed0b55bc2b6117c49c51b7eb9"
SWITCH_BLOCK = 53556128
ZERO = "0x" + "0" * 40
# свежие адреса без истории на Base (0xf39F… anvil #0 на Base имеет 7702-делегацию, его не используем)
ME = "0x" + keccak(text="cluster_fork_test_trader").hex()[-40:]
ME2 = "0x" + keccak(text="cluster_fork_test_receiver").hex()[-40:]
STAKE_USD = 100.0
PRIORITY_WEI = 1_100_000
GAS_LIMIT = 30_000_000  # пустой пул с tickSpacing=1 перебирает битмап тиков до MAX_TICK -> OOG при 5M  # медиана priority fee из step3 (0.0011 gwei)


def sel(sig):
    return keccak(text=sig)[:4]


ERRS = {sel(s).hex(): s for s in [
    "ExecutionFailed(uint256,bytes)", "WrappedError(address,bytes4,bytes,bytes)", "CurrencyNotSettled()",
    "V4TooLittleReceived(uint256,uint256)", "V4TooMuchRequested(uint256,uint256)", "DeltaNotNegative(address)",
    "DeltaNotPositive(address)", "ERC20TransferFailed()", "NativeTransferFailed()", "TransferFailed()",
    "TransferFromFailed()", "InsufficientBalance()", "ERC20InsufficientBalance(address,uint256,uint256)",
    "ERC20InsufficientAllowance(address,uint256,uint256)", "AllowanceExpired(uint256)", "InsufficientAllowance(uint256)",
    "PoolNotInitialized()", "PriceLimitAlreadyExceeded(uint160,uint160)", "TransactionDeadlinePassed()",
    "Panic(uint256)", "Error(string)", "InvalidEthSender()", "NotEnoughLiquidity(bytes32)", "UnexpectedRevertBytes(bytes)",
    "UnexpectedCallSuccess()", "QuoteSwap(uint256)", "ERC20InvalidSender(address)", "ERC20InvalidReceiver(address)",
    "Unauthorized()", "TradingNotOpen()", "TradingNotEnabled()", "MaxTxAmountExceeded()", "MaxWalletExceeded()",
    "OwnableUnauthorizedAccount(address)", "EnforcedPause()"]}


# ------------------------------------------------------------------ RPC
def rpc(url, method, params, timeout=300, retries=6):
    for a in range(retries):
        try:
            r = requests.post(url, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
                              headers={"User-Agent": UA}, timeout=timeout).json()
            return r
        except Exception as e:
            print("rpc exc", method, e, file=sys.stderr)
            time.sleep(3 + 5 * a)
    raise RuntimeError(f"rpc failed {method}")


def pub(method, params):
    for a in range(8):
        r = rpc(RPC, method, params)
        if "result" in r:
            return r["result"]
        print("pub err", r.get("error"), file=sys.stderr); time.sleep(5 + 5 * a)
    raise RuntimeError(f"public rpc failed {method} {params}")


def an(method, params=None):
    r = rpc(A, method, params or [])
    if "error" in r:
        raise RpcError(r["error"])
    return r["result"]


class RpcError(Exception):
    def __init__(self, e):
        super().__init__(json.dumps(e)[:500]); self.e = e


def header(b, url=None):
    r = pub("eth_getBlockByNumber", [hex(b), False]) if url is None else an("eth_getBlockByNumber", [hex(b), False])
    return int(r["timestamp"], 16), int(r.get("baseFeePerGas", "0x0"), 16)


# ------------------------------------------------------------------ revert decoding
def decode_revert(data, depth=0):
    if not data or data == "0x":
        return "empty revert"
    if isinstance(data, str):
        data = bytes.fromhex(data[2:] if data.startswith("0x") else data)
    s = data[:4].hex(); name = ERRS.get(s, "0x" + s)
    try:
        if name == "Error(string)":
            return "Error(" + decode(["string"], data[4:])[0] + ")"
        if name == "Panic(uint256)":
            return f"Panic({decode(['uint256'], data[4:])[0]:#x})"
        if name == "ExecutionFailed(uint256,bytes)" and depth < 5:
            i, inner = decode(["uint256", "bytes"], data[4:]); return f"ExecutionFailed[{i}]>" + decode_revert(inner, depth + 1)
        if name == "WrappedError(address,bytes4,bytes,bytes)" and depth < 5:
            t, sl, reason, det = decode(["address", "bytes4", "bytes", "bytes"], data[4:])
            return f"WrappedError(target={t},fn=0x{sl.hex()},details={ERRS.get(det[:4].hex(), det[:4].hex())})>" + decode_revert(reason, depth + 1)
        if name in ("V4TooLittleReceived(uint256,uint256)",):
            a, b = decode(["uint256", "uint256"], data[4:]); return f"{name}({a},{b})"
    except Exception:
        pass
    return name + ("" if len(data) <= 4 else f" +{len(data) - 4}B")


def err_data(e):
    d = e.e.get("data") if isinstance(e.e, dict) else None
    if isinstance(d, dict):
        d = d.get("data") or d.get("message")
    return d


# ------------------------------------------------------------------ encoding
def call(to, data, frm=ME, value=0, block="latest"):
    return an("eth_call", [{"from": frm, "to": to, "data": "0x" + data.hex(), "value": hex(value), "gas": hex(GAS_LIMIT)}, block])


def bal(token, who):
    if token == ZERO:
        return int(an("eth_getBalance", [who, "latest"]), 16)
    return decode(["uint256"], bytes.fromhex(call(token, sel("balanceOf(address)") + encode(["address"], [who]))[2:]))[0]


KEY_T = "(address,address,uint24,int24,address)"


def pkey(p):
    return (p["currency0"], p["currency1"], int(p["fee"]), int(p["tick_spacing"]), p["hooks"])


def quote(p, zfo, amt):
    data = sel(f"quoteExactInputSingle(({KEY_T},bool,uint128,bytes))") + encode([f"({KEY_T},bool,uint128,bytes)"], [(pkey(p), zfo, amt, b"")])
    try:
        r = call(QUOTER, data)
        return decode(["uint256", "uint256"], bytes.fromhex(r[2:]))[0], None
    except RpcError as e:
        return None, decode_revert(err_data(e))


def slot0(pool_id):
    r = call(STATEVIEW, sel("getSlot0(bytes32)") + bytes.fromhex(pool_id[2:]))
    sp, tick, pf, lp = decode(["uint160", "int24", "uint24", "uint24"], bytes.fromhex(r[2:]))
    return sp, tick, pf, lp


def liquidity(pool_id):
    r = call(STATEVIEW, sel("getLiquidity(bytes32)") + bytes.fromhex(pool_id[2:]))
    return decode(["uint128"], bytes.fromhex(r[2:]))[0]


MODLIQ_T0 = "0x" + keccak(text="ModifyLiquidity(bytes32,address,int24,int24,int256,bytes32)").hex()


def total_liquidity(p, to_block):
    """Сумма liquidityDelta всех ModifyLiquidity пула от Initialize до to_block (публичный RPC, eth_getLogs).
    0 => в пуле не осталось ни одной позиции (ликвидность снята целиком)."""
    bt = float(p["block_time"])
    fr = int(int(p["entry_block"]) - (int(p["entry_ts"]) - int(p["init_ts"])) / bt) - 200
    logs = pub("eth_getLogs", [{"address": POOLMANAGER, "fromBlock": hex(fr), "toBlock": hex(to_block),
                                "topics": [MODLIQ_T0, p["pool_id"]]}])
    tot = 0
    for lg in logs:
        tl, tu, dl, salt = decode(["int24", "int24", "int256", "bytes32"], bytes.fromhex(lg["data"][2:]))
        tot += dl
    return tot, len(logs)


def ur_swap_calldata(p, zfo, amt):
    cin, cout = (p["currency0"], p["currency1"]) if zfo else (p["currency1"], p["currency0"])
    actions = bytes([0x06, 0x0c, 0x0f])  # SWAP_EXACT_IN_SINGLE, SETTLE_ALL, TAKE_ALL
    params = [encode([f"({KEY_T},bool,uint128,uint128,bytes)"], [(pkey(p), zfo, amt, 0, b"")]),
              encode(["address", "uint256"], [cin, amt]),
              encode(["address", "uint256"], [cout, 0])]
    v4in = encode(["bytes", "bytes[]"], [actions, params])
    return sel("execute(bytes,bytes[],uint256)") + encode(["bytes", "bytes[]", "uint256"], [bytes([0x10]), [v4in], 2 ** 255])


def l1_fee(calldata):
    """Base L1 fee: GasPriceOracle.getL1Fee(bytes) на форке; на вход calldata + 100 байт (оценка RLP-обёртки и подписи)."""
    try:
        r = call(GPO, sel("getL1Fee(bytes)") + encode(["bytes"], [calldata + b"\x01" * 100]))
        return decode(["uint256"], bytes.fromhex(r[2:]))[0]
    except Exception:
        return None


def send(frm, to, data, value=0, simulate=True):
    """eth_call для причины реверта, затем реальная (локальная) транзакция. -> dict"""
    tx = {"from": frm, "to": to, "data": "0x" + data.hex(), "value": hex(value), "gas": hex(GAS_LIMIT)}
    if simulate:
        try:
            an("eth_call", [tx, "latest"])
        except RpcError as e:
            return {"ok": False, "reason": decode_revert(err_data(e)) if err_data(e) else str(e)[:200]}
    h = an("eth_sendTransaction", [tx])
    rc = None
    for _ in range(50):  # automine асинхронный: до майнинга anvil спрашивает квитанцию у апстрима (403) — ждём
        try:
            rc = an("eth_getTransactionReceipt", [h])
        except RpcError:
            rc = None
        if rc:
            break
        time.sleep(0.2)
    if not rc:
        raise RuntimeError("Transport: no receipt " + h)
    ok = int(rc["status"], 16) == 1
    return {"ok": ok, "hash": h, "gas_used": int(rc["gasUsed"], 16), "egp": int(rc["effectiveGasPrice"], 16),
            "reason": None if ok else "reverted onchain (sim ok)", "l1": l1_fee(data)}


def reset(block, ts_next):
    an("anvil_reset", [{"forking": {"jsonRpcUrl": RPC, "blockNumber": block}}])
    ts, bf = header(block, url=A)
    try:
        an("evm_setNextBlockTimestamp", [ts_next])
    except RpcError:
        an("evm_setNextBlockTimestamp", [ts + 1])
    for who in (ME, ME2, POOLMANAGER):
        an("anvil_setBalance", [who, hex(10 ** 21)])
    return ts, bf


# ------------------------------------------------------------------ eth/usd
_ETH = None


def eth_usd_csv(ts):
    global _ETH
    if _ETH is None:
        e = pd.read_csv(ROOT + "/data/step1/eth_usd_hourly.csv")
        f2 = ROOT + "/data/cluster/eth_usd_hourly_forward.csv"
        if os.path.exists(f2):
            e = pd.concat([e, pd.read_csv(f2)]).drop_duplicates("hour", keep="first")
        _ETH = dict(zip(e.hour, e.eth_usd))
    return _ETH.get(ts // 3600 * 3600)


def eth_usd_ref():
    """ETH/USD из референсного пула ETH/USDC (currency0=ETH 18, currency1=USDC 6) через StateView на форке."""
    sp = slot0(REF_POOL)[0]
    return (sp / 2 ** 96) ** 2 * 1e12


# ------------------------------------------------------------------ stage: pools
def stage_pools():
    cols = ["pool_id", "block_number", "tx_index", "log_index", "timestamp", "buyer", "is_buy", "period", "half"]
    fr = []
    for src in ("copytrade", "forward"):
        d = pd.read_parquet(f"{SCR}/{src}/swaps24h.parquet", columns=cols)
        d = d[d.buyer.isin(CLUSTER) & (d.is_buy == True)].copy(); d["src"] = src; fr.append(d)
    d = pd.concat(fr).sort_values(["block_number", "tx_index", "log_index"])
    n_all = d.pool_id.nunique()
    first = d.groupby("pool_id").head(1).copy()
    # период/half: из copytrade, если пул есть в обоих наборах
    lab = d.sort_values("src").groupby("pool_id")[["period", "half"]].first()
    first = first.drop(columns=["period", "half"]).join(lab, on="pool_id")
    pk = pd.concat([pd.read_parquet(f"{SCR}/step1/pools.parquet"), pd.read_parquet(f"{SCR}/forward/pools.parquet")])
    pk = pk.drop_duplicates("pool_id")[["pool_id", "currency0", "currency1", "fee", "tick_spacing", "hooks", "timestamp", "quote", "decimals0", "decimals1"]]
    pk = pk.rename(columns={"timestamp": "init_ts"})
    p = first.merge(pk, on="pool_id", how="left")
    assert p.currency0.notna().all() and len(p) == n_all
    p["token"] = p.currency1.where(p.currency0 == ZERO, p.currency0)
    rows = []
    for _, r in p.iterrows():
        b0 = int(r.block_number)
        bt = 2.0 if b0 < SWITCH_BLOCK else 0.2
        eb = b0 + math.ceil(3 / bt - 1e-9)
        ets, ebf = header(eb)
        target = ets + 300
        # блок продажи: последний блок с ts <= entry_ts + 300
        g = eb + (150 if eb + 150 < SWITCH_BLOCK else 1500)
        ts_g, _ = header(g)
        while ts_g > target:
            g -= 1; ts_g, _ = header(g)
        while True:
            t2, _ = header(g + 1)
            if t2 > target:
                break
            g += 1; ts_g = t2
        sts, sbf = header(g)
        rows.append(dict(r) | dict(first_buy_block=b0, first_buy_ts=int(r.timestamp), block_time=bt, entry_block=eb, entry_ts=ets,
                                   entry_base_fee=ebf, sell_block=g, sell_ts=sts, sell_base_fee=sbf))
        print(r.pool_id[:10], b0, eb, g, sts - ets, flush=True)
    out = pd.DataFrame(rows).drop(columns=["timestamp", "block_number", "log_index", "is_buy"])
    out.to_csv(WD + "/pools.csv", index=False)
    print("pools", len(out), out.groupby(["period", "half"]).size().to_dict(), "quote", out.quote.value_counts().to_dict())


# ------------------------------------------------------------------ helpers: getting tokens on the sell fork
def fund_tokens(token, amount):
    """1) реалистичный путь: transfer от PoolManager (имперсонация) — как выплата при покупке из пула;
       при налоге на получение досылаем «брутто», чтобы на счёте было ровно amount.
       2) иначе — запись баланса в storage (ключ ищем через eth_createAccessList для balanceOf)."""
    notes = []
    pm_bal = bal(token, POOLMANAGER)
    if pm_bal >= amount:
        got0 = bal(token, ME)
        r = send(POOLMANAGER, token, sel("transfer(address,uint256)") + encode(["address", "uint256"], [ME, amount]))
        if r["ok"]:
            got = bal(token, ME) - got0
            if got < amount and got > 0:
                extra = (amount - got) * amount // got + 1
                if bal(token, POOLMANAGER) >= extra:
                    r2 = send(POOLMANAGER, token, sel("transfer(address,uint256)") + encode(["address", "uint256"], [ME, extra]))
                    notes.append(f"pm_transfer_tax_on_receive={1 - got / amount:.4f}; topped_up={r2['ok']}")
            if bal(token, ME) >= amount:
                return "pm_transfer", ";".join(notes), (got / amount if amount else None)
            notes.append(f"pm_transfer_short got={bal(token, ME)}")
        else:
            notes.append(f"pm_transfer_revert={r['reason']}")
    else:
        notes.append(f"pm_balance_insufficient {pm_bal}<{amount}")
    # storage
    data = "0x" + (sel("balanceOf(address)") + encode(["address"], [ME])).hex()
    try:
        al = an("eth_createAccessList", [{"from": ME, "to": token, "data": data}, "latest"])["accessList"]
    except RpcError as e:
        al = []; notes.append("accesslist_err")
    keys = [k for it in al if it["address"].lower() == token.lower() for k in it["storageKeys"]]
    for k in keys:
        old = an("eth_getStorageAt", [token, k, "latest"])
        an("anvil_setStorageAt", [token, k, "0x" + amount.to_bytes(32, "big").hex()])
        if bal(token, ME) == amount:
            return "storage_set", ";".join(notes + [f"slot={k}"]), None
        an("anvil_setStorageAt", [token, k, old])
    return None, ";".join(notes + ["storage_slot_not_found"]), None


def transfer_test(token, amount):
    """Перевод ME -> ME2 всей суммы: доля потерь при обычном transfer (налог/лимиты). На snapshot, с откатом."""
    sid = an("evm_snapshot")
    try:
        b0 = bal(token, ME2)
        r = send(ME, token, sel("transfer(address,uint256)") + encode(["address", "uint256"], [ME2, amount]))
        if not r["ok"]:
            return None, r["reason"]
        return 1 - (bal(token, ME2) - b0) / amount, None
    finally:
        an("evm_revert", [sid])


def do_sell(p, token, amount, skip_quote=False):
    """approve -> Permit2.approve -> UR V4_SWAP (token->ETH, exact in = amount). -> dict"""
    zfo = token == p["currency0"]  # продаём currency0 -> zeroForOne
    gas = []
    r1 = send(ME, token, sel("approve(address,uint256)") + encode(["address", "uint256"], [PERMIT2, 2 ** 256 - 1]))
    if not r1["ok"]:
        return {"ok": False, "reason": "approve:" + str(r1["reason"]), "gas": gas}
    gas.append(r1)
    r2 = send(ME, PERMIT2, sel("approve(address,address,uint160,uint48)") + encode(["address", "address", "uint160", "uint48"], [token, UR, 2 ** 160 - 1, 2 ** 48 - 1]))
    gas.append(r2)
    exp, qerr = (None, "skipped: active L=0") if skip_quote else quote(p, zfo, amount)
    q0 = ZERO if not zfo else p["currency1"]
    e0 = bal(q0, ME)
    t0 = bal(token, ME)
    r = send(ME, UR, ur_swap_calldata(p, zfo, amount))
    out = {"ok": r["ok"], "reason": r.get("reason"), "expected": exp, "quoter_err": qerr, "hash": r.get("hash")}
    if r["ok"]:
        gas.append(r)
        cost = r["gas_used"] * r["egp"] if q0 == ZERO else 0
        out["received"] = bal(q0, ME) - e0 + cost
        out["token_spent"] = t0 - bal(token, ME)
    out["gas"] = gas
    return out


# ------------------------------------------------------------------ stage: run
def run_pool(p):
    res = {"pool_id": p["pool_id"], "token": p["token"]}
    tok = p["token"]
    assert p["quote"] == "ETH" and p["currency0"] == ZERO, "только ETH-пулы с нативным ETH поддержаны"
    # ---------- BUY fork
    t = time.time()
    ts, bf = reset(int(p["entry_block"]), int(p["entry_ts"]))
    res["entry_fork_ts"] = ts; res["entry_base_fee"] = bf
    sp, tick, pf, lp = slot0(p["pool_id"])
    res.update(buy_slot0_lpfee=lp, buy_slot0_protocolfee=pf, buy_sqrtp=str(sp), buy_active_L=liquidity(p["pool_id"]),
               buy_pm_token_balance=bal(tok, POOLMANAGER))
    if res["buy_active_L"] == 0:
        res["buy_total_L"], res["buy_n_modliq"] = total_liquidity(p, int(p["entry_block"]))
        if res["buy_total_L"] == 0:
            res.update(buy_ok=False, buy_reason="POOL_EMPTY: active L=0 and sum(ModifyLiquidity delta)=0 at entry; swap not attempted")
            return res
    eu = eth_usd_csv(ts); res["eth_usd_source"] = "csv"
    if eu is None:
        eu = eth_usd_ref(); res["eth_usd_source"] = "ref_pool_slot0"
    res["eth_usd"] = eu
    amt_in = int(STAKE_USD / eu * 1e18)
    res["stake_wei"] = amt_in
    exp, qerr = quote(p, True, amt_in)
    res["buy_expected"] = exp; res["buy_quoter_err"] = qerr
    b0 = bal(tok, ME); e0 = bal(ZERO, ME)
    r = send(ME, UR, ur_swap_calldata(p, True, amt_in), value=amt_in)
    res["buy_ok"] = r["ok"]; res["buy_reason"] = r.get("reason"); res["buy_hash"] = r.get("hash")
    if r["ok"]:
        got = bal(tok, ME) - b0
        res["buy_received"] = got
        res["buy_eth_spent"] = e0 - bal(ZERO, ME) - r["gas_used"] * r["egp"]
        res["buy_gas_used"] = r["gas_used"]; res["buy_l1_fee"] = r["l1"]
        res["buy_tax"] = (1 - got / exp) if exp else None
        if got > 0:
            # дополнительно: немедленная продажа на том же форке (с нашим собственным влиянием на цену) и тест transfer
            res["buy_fork_transfer_loss"], res["buy_fork_transfer_err"] = transfer_test(tok, got)
            sid = an("evm_snapshot")
            s = do_sell(p, tok, got)
            res.update(sell_now_ok=s["ok"], sell_now_reason=s.get("reason"), sell_now_expected=s.get("expected"), sell_now_received=s.get("received"))
            an("evm_revert", [sid])
    res["t_buy_s"] = round(time.time() - t, 1)
    if not r["ok"] or not res.get("buy_received"):
        return res
    # ---------- SELL fork
    t = time.time()
    amount = res["buy_received"]
    ts, bf = reset(int(p["sell_block"]), int(p["sell_ts"]))
    res["sell_fork_ts"] = ts; res["sell_base_fee"] = bf
    sp, tick, pf, lp = slot0(p["pool_id"])
    res.update(sell_slot0_lpfee=lp, sell_slot0_protocolfee=pf, sell_active_L=liquidity(p["pool_id"]),
               sell_pm_token_balance=bal(tok, POOLMANAGER))
    res["sell_eth_usd_ref"] = eth_usd_ref()
    method, notes, recv_frac = fund_tokens(tok, amount)
    res["fund_method"] = method; res["fund_notes"] = notes
    if method is None:
        res["sell_ok"] = None; res["sell_reason"] = "could not fund tokens"; return res
    res["sell_transfer_loss"], res["sell_transfer_err"] = transfer_test(tok, amount)
    if res["sell_active_L"] == 0:
        res["sell_total_L"], res["sell_n_modliq"] = total_liquidity(p, int(p["sell_block"]))
        if res["sell_total_L"] == 0:
            res.update(sell_ok=True, sell_received=0, sell_expected=0, sell_token_spent=0, sell_gas=[],
                       sell_reason="POOL_EMPTY: active L=0 and sum(ModifyLiquidity delta)=0 at sell block (all liquidity removed); "
                                   "swap not attempted, proceeds = 0 (validated by full swap on 3 pools: 0 in / 0 out, ~15M gas)")
            res["t_sell_s"] = round(time.time() - t, 1)
            return res
    s = do_sell(p, tok, amount, skip_quote=res["sell_active_L"] == 0)
    res.update(sell_ok=s["ok"], sell_reason=s.get("reason"), sell_expected=s.get("expected"), sell_quoter_err=s.get("quoter_err"),
               sell_received=s.get("received"), sell_token_spent=s.get("token_spent"), sell_hash=s.get("hash"))
    res["sell_gas"] = [(g["gas_used"], g["l1"]) for g in s["gas"] if g.get("ok")]
    if s["ok"] and s.get("expected"):
        res["sell_tax"] = 1 - s["received"] / s["expected"]
    res["t_sell_s"] = round(time.time() - t, 1)
    return res


def run_pool_retry(p, tries=5):
    """Публичный RPC иногда отвечает 403 «Archive requests require a personal token» / 429: повторяем пул целиком."""
    for a in range(tries):
        try:
            r = run_pool(p); r["attempts"] = a + 1; return r
        except Exception as e:
            msg = repr(e)
            print("pool retry", a, msg[:200], file=sys.stderr, flush=True)
            if a == tries - 1 or not any(k in msg for k in ("Fork Error", "personal token", "429", "rpc failed", "Transport")):
                return {"pool_id": p["pool_id"], "token": p["token"], "harness_error": msg[:400], "attempts": a + 1}
            time.sleep(30 * (a + 1))


def start_anvil(block):
    log = open(WD + "/anvil.log", "a")
    pr = subprocess.Popen([os.path.expanduser("~/.foundry/bin/anvil"), "--fork-url", RPC, "--fork-block-number", str(block),
                           "--fork-header", f"User-Agent: {UA}", "--port", str(ANVIL_PORT), "--auto-impersonate",
                           "--chain-id", "8453", "--silent", "--retries", "10", "--timeout", "120000",
                           "--compute-units-per-second", "200"], stdout=log, stderr=log)
    for _ in range(120):
        try:
            an("eth_blockNumber"); return pr
        except Exception:
            time.sleep(1)
    raise RuntimeError("anvil did not start")


def stage_run(only=None, n=None):
    P = pd.read_csv(WD + "/pools.csv")
    out = WD + "/results.jsonl"
    done = set()
    if os.path.exists(out):
        done = {json.loads(l)["pool_id"] for l in open(out)}
    todo = P[~P.pool_id.isin(done)]
    if only:
        todo = P[P.pool_id.str[:len(only[0])].isin(only)]
    if n:
        todo = todo.head(n)
    print("todo", len(todo), flush=True)
    pr = start_anvil(int(todo.iloc[0].entry_block))
    try:
        for i, (_, p) in enumerate(todo.iterrows()):
            t = time.time()
            res = run_pool_retry(p.to_dict())
            res["t_total_s"] = round(time.time() - t, 1)
            with open(out, "a") as f:
                f.write(json.dumps(res, default=str) + "\n")
            print(i, p.pool_id[:10], {k: res.get(k) for k in ("buy_ok", "buy_tax", "sell_ok", "sell_tax", "sell_reason", "fund_method", "harness_error", "t_total_s")}, flush=True)
    finally:
        pr.terminate(); pr.wait(30)


def stage_trace(pid):
    """Повтор одного пула с callTracer обеих свопов (валидация харнесса)."""
    P = pd.read_csv(WD + "/pools.csv"); p = P[P.pool_id.str.startswith(pid)].iloc[0].to_dict()
    pr = start_anvil(int(p["entry_block"]))
    try:
        res = run_pool_retry(p)
        tr = {}
        # перезапуск, чтобы получить трассы: покупка
        reset(int(p["entry_block"]), int(p["entry_ts"]))
        amt_in = int(res["stake_wei"])
        r = send(ME, UR, ur_swap_calldata(p, True, amt_in), value=amt_in)
        tr["buy"] = an("debug_traceTransaction", [r["hash"], {"tracer": "callTracer", "tracerConfig": {"withLog": True}}])
        reset(int(p["sell_block"]), int(p["sell_ts"]))
        fund_tokens(p["token"], int(res["buy_received"]))
        s = do_sell(p, p["token"], int(res["buy_received"]))
        if s.get("hash"):
            tr["sell"] = an("debug_traceTransaction", [s["hash"], {"tracer": "callTracer", "tracerConfig": {"withLog": True}}])
        else:
            data = ur_swap_calldata(p, p["token"] == p["currency0"], int(res["buy_received"]))
            tr["sell_failed"] = an("debug_traceCall", [{"from": ME, "to": UR, "data": "0x" + data.hex(), "gas": hex(5_000_000)}, "latest", {"tracer": "callTracer", "tracerConfig": {"withLog": True}}])
        json.dump({"result": res, "trace": tr}, open(f"{WD}/trace_{pid[:10]}.json", "w"), default=str)
        print(json.dumps(res, default=str, indent=1))

        def walk(c, d=0):
            print("  " * d + f"{c.get('type')} {c.get('from','')[:10]}->{c.get('to','')[:10]} in={c.get('input','')[:10]} val={int(c.get('value','0x0'),16)} gas={int(c.get('gasUsed','0x0'),16)} err={c.get('error','')} {c.get('revertReason','')}")
            for lg in c.get("logs", []) or []:
                print("  " * d + f"   log {lg['address'][:10]} t0={lg['topics'][0][:10]} data={lg['data'][:66]}")
            for cc in c.get("calls", []) or []:
                walk(cc, d + 1)
        for k, v in tr.items():
            print("=====", k); walk(v)
    finally:
        pr.terminate(); pr.wait(30)


# ------------------------------------------------------------------ stage: report
def stage_report():
    P = pd.read_csv(WD + "/pools.csv")
    R = pd.DataFrame([json.loads(l) for l in open(WD + "/results.jsonl")]).drop_duplicates("pool_id", keep="last")
    d = P.merge(R.drop(columns=[c for c in R.columns if c in P.columns and c != "pool_id"]), on="pool_id", how="left")
    n = lambda c: pd.to_numeric(d[c], errors="coerce") if c in d else pd.Series([None] * len(d))
    def status(r):
        if pd.notna(r.get("harness_error")):
            return "harness_error"
        if r.get("buy_ok") is not True:
            return "buy_failed"
        if not r.get("buy_received"):
            return "buy_zero_tokens"
        if r.get("sell_ok") is not True:
            return "sell_reverted" if r.get("sell_ok") is False else "not_funded"
        if not r.get("sell_received"):
            return "sold_zero_pool_empty" if r.get("sell_active_L") == 0 else "sold_zero"
        return "sold"
    d["status"] = d.apply(status, axis=1)
    out = pd.DataFrame({
        "pool_id": d.pool_id, "token": d.token, "period": d.period, "half": d.half, "status": d.status,
        "first_cluster_buy_block": d.first_buy_block, "entry_block": d.entry_block, "entry_ts": d.entry_ts,
        "sell_block": d.sell_block, "sell_ts": d.sell_ts, "sell_minus_entry_s": d.sell_ts - d.entry_ts,
        "eth_usd": d.eth_usd, "eth_usd_source": d.eth_usd_source, "stake_wei": d.stake_wei,
        "buy_expected_tokens": d.buy_expected, "buy_received_tokens": d.buy_received, "buy_tax_pct": n("buy_tax") * 100,
        "buy_reverted": d.buy_ok.map({True: False, False: True}), "buy_revert_reason": d.buy_reason,
        "sell_expected_quote_wei": d.sell_expected, "sell_received_quote_wei": d.sell_received, "sell_tax_pct": n("sell_tax") * 100,
        "sell_reverted": d.sell_ok.map({True: False, False: True}), "sell_revert_reason": d.sell_reason,
        "transfer_loss_pct_sell_fork": n("sell_transfer_loss") * 100, "transfer_err_sell_fork": d.get("sell_transfer_err"),
        "sell_now_reverted": d.get("sell_now_ok").map({True: False, False: True}), "sell_now_reason": d.get("sell_now_reason"),
        "fee_field": d.fee, "fee_type": d.fee.map(lambda f: "dynamic" if int(f) & 0x800000 else "static"),
        "lp_fee_entry": d.buy_slot0_lpfee, "lp_fee_sell": d.sell_slot0_lpfee,
        "protocol_fee_entry": d.buy_slot0_protocolfee, "protocol_fee_sell": d.sell_slot0_protocolfee,
        "active_L_entry": d.buy_active_L, "active_L_sell": d.sell_active_L, "pm_token_balance_sell": d.sell_pm_token_balance,
        "sell_swap_gas_used": d.sell_gas.map(lambda g: g[-1][0] if isinstance(g, list) and len(g) == 3 else None),
        "sell_now_received_quote_wei": d.get("sell_now_received"),
        "token_funding_method": d.fund_method, "funding_notes": d.fund_notes, "harness_error": d.get("harness_error"),
    })
    out.to_csv(ROOT + "/data/cluster/fork_sellability.csv", index=False)
    # ---- результат основного варианта
    rows = []
    for _, r in d.iterrows():
        if r.status != "sold":
            continue
        gas_wei = 0; parts = []
        gas_wei += r.buy_gas_used * (r.entry_base_fee + PRIORITY_WEI) + (r.buy_l1_fee or 0)
        for gu, l1 in r.sell_gas:
            gas_wei += gu * (r.sell_base_fee + PRIORITY_WEI) + (l1 or 0)
        recv = int(r.sell_received); stake = int(r.stake_wei)
        res_wei = recv - stake - gas_wei
        rows.append(dict(pool_id=r.pool_id, token=r.token, period=r.period, half=r.half, eth_usd=r.eth_usd,
                         stake_usd=STAKE_USD, sell_received_usd=recv / 1e18 * r.eth_usd, gas_usd=gas_wei / 1e18 * r.eth_usd,
                         n_sell_txs=len(r.sell_gas), result_usd=res_wei / 1e18 * r.eth_usd, result_pct=res_wei / stake * 100,
                         buy_tax_pct=r.buy_tax * 100 if pd.notna(r.buy_tax) else None,
                         sell_tax_pct=r.sell_tax * 100 if pd.notna(r.get("sell_tax")) else None, funding=r.fund_method))
    M = pd.DataFrame(rows)
    simf = ROOT + "/data/cluster/sim_trades.csv"
    if os.path.exists(simf):
        S = pd.read_csv(simf)
        S = S[(S.D == 3) & (S.stake_usd == 100) & (S.rule == "C300")]
        S = S.sort_values("period").drop_duplicates("pool_id")  # пул из перекрытия 11-10 — одна строка
        S = S[["pool_id", "status", "entry_block", "exit_block", "tokens_bought", "proceeds_usd", "result_usd"]].rename(
            columns={"status": "sim_status", "entry_block": "sim_entry_block", "exit_block": "sim_exit_block",
                     "tokens_bought": "sim_tokens_bought", "proceeds_usd": "sim_proceeds_usd", "result_usd": "sim_result_usd"})
        if len(M):
            M = M.merge(S, on="pool_id", how="left")
            print("sim compare: n", M.sim_result_usd.notna().sum(), "fork sum", M.result_usd.sum().round(2),
                  "sim sum (same pools)", M.sim_result_usd.sum().round(2), "corr", M[["result_usd", "sim_result_usd"]].corr().iloc[0, 1].round(3))
            print("entry block equal", (M.sim_entry_block == d.set_index("pool_id").loc[M.pool_id, "entry_block"].values).mean())
    else:
        print("sim_trades.csv отсутствует — сравнение пропущено")
    M.to_csv(ROOT + "/data/cluster/fork_result_main.csv", index=False)
    # ---- сводка
    print("pools", len(d), "with results", d.buy_ok.notna().sum(), "harness errors", d.get("harness_error", pd.Series()).notna().sum())
    print("status", d.status.value_counts().to_dict())
    print(d.groupby(["period", "half"]).status.value_counts().unstack(fill_value=0).to_string())
    print("buy reverted", (d.buy_ok == False).sum(), "sell reverted", (d.sell_ok == False).sum(), "sell ok", (d.sell_ok == True).sum())
    print(out.buy_revert_reason.value_counts(dropna=True).to_string())
    print(out.sell_revert_reason.value_counts(dropna=True).to_string())
    for c in ("buy_tax_pct", "sell_tax_pct", "transfer_loss_pct_sell_fork"):
        print(c, out[c].describe(percentiles=[.1, .5, .9]).round(3).to_dict())
    print(out.token_funding_method.value_counts(dropna=False).to_dict())
    print("fee", out.fee_type.value_counts().to_dict(), out.fee_field.value_counts().to_dict(), "pf", out.protocol_fee_entry.value_counts().to_dict(), out.protocol_fee_sell.value_counts().to_dict())

    def summ(x):
        s = x.result_usd.sort_values(ascending=False)
        return pd.Series(dict(n=len(s), sum=s.sum(), median=s.median(), mean=s.mean(), share_pos=(s > 0).mean(), sum_wo_best3=s.iloc[3:].sum()))
    if len(M):
        print(M.groupby(["period", "half"]).apply(summ).round(3).to_string())
        print(summ(M).round(3).to_dict())
        if "sim_result_usd" in M:
            Z = M.dropna(subset=["sim_result_usd"]).copy(); Z["result_usd"] = Z.sim_result_usd
            print("SIM same pools:"); print(Z.groupby(["period", "half"]).apply(summ).round(3).to_string())


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("stage"); ap.add_argument("arg", nargs="?")
    ap.add_argument("--only"); ap.add_argument("--n", type=int)
    a = ap.parse_args()
    if a.stage == "pools":
        stage_pools()
    elif a.stage == "run":
        stage_run(a.only.split(",") if a.only else None, a.n)
    elif a.stage == "trace":
        stage_trace(a.arg)
    elif a.stage == "report":
        stage_report()
