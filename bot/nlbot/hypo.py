"""Гипотетический результат сигнала shadow по реальным следующим блокам (после того как блок выхода вышел).

Блоки: S — сигнал, B — гипотетическая покупка (первая в блоке B, latency.entry_block), X = S + N / время блока —
продажа первой в блоке X (правило выхода «через N с после сигнала», risk.exit_block). Состояние «перед покупкой» —
конец B − 1, «перед продажей» — конец X − 1. Кроме основного X (trading.exit_after_signal_s) оцениваются варианты
shadow.exit_variants_s — те же формулы для каждого X_v; вариант с X_v <= B получает статус entry_after_exit.

Два способа, оба — eth_call/логи реальной сети, без транзакций:
1. Quoter (консервативно, БЕЗ нашего влияния): токены = quoteExactInputSingle(ставка) на конце B − 1; выручка =
   quoteExactInputSingle(токены, обратно) на конце X − 1. Реальное состояние X − 1 не содержит нашей покупки: цена
   там ниже, чем была бы с ней, и продажа идёт по участку кривой ниже нашего входа. Поэтому результат занижен
   примерно на влияние нашей покупки на цену (на тонком пуле — заметно).
2. sim (С нашим влиянием): cluster_sim.sim по реальным логам пула от Initialize до X — тик-карта из
   ModifyLiquidity, наша покупка в конце B − 1, каждый реальный своп окна переисполняется exact-in с тем же
   входом на изменённом пуле, наша продажа в конце X − 1. Газ — медианы исследования × base fee блока.
Газ к Quoter-результату: eth_estimateGas покупки × 2 (продажа принята равной покупке) × (base fee B + priority);
approve/Permit2 и L1-комиссия не учитываются (на этапе 1 вместе ≈ $0,001).
Окно liq_win (shadow.liq_window_*_s): первое снятие в блоках [B + 30, B + 50] включительно (6–10 с после входа) — для
каждого сигнала, независимо от выхода; время — от метки блока B.
Снятие ликвидности: ModifyLiquidity пула с отрицательной дельтой в блоках [B, X) — после нашей покупки и до
продажи (для каждого X); отдельно — в (S, B), то есть до входа. Плюс активная L (StateView) на конце B − 1 и X − 1.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

from .chain import ChainState, LogDecoder, RpcClient, get_logs, normalize_log
from .config import Config, Network
from .latency import block_ts_ms
from .model import LiquidityModified, OperatorPool, PoolInitialized, Swapped, TxRef
from .simref import SimReference

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Window:
    pool: OperatorPool
    signal_block: int
    signal_tx_index: int
    signal_ts_ms: float
    entry_block: int
    exit_block: int
    stake_wei: int
    est_gas: int | None
    variants: tuple[tuple[float, int], ...] = ()  # (секунд после сигнала, блок X_v)
    liq_win: tuple[int, int] | None = None  # блоки [lo, hi] включительно: окно «снятие через 6–10 с после входа»

    @property
    def last_block(self) -> int:
        return max([self.exit_block] + [x for _, x in self.variants] + ([self.liq_win[1]] if self.liq_win else []))


def liquidity_removals(mods: list[LiquidityModified], lo: int, hi: int) -> list[LiquidityModified]:
    """ModifyLiquidity с отрицательной дельтой в блоках [lo, hi)."""
    return [m for m in mods if lo <= m.pos.block < hi and m.liquidity_delta < 0]


def liq_window_blocks(net: Network, entry_block: int, from_s: float, to_s: float) -> tuple[int, int]:
    """Окно снятия ликвидности после входа B: блоки B + ceil(from_s / время блока) … B + ceil(to_s / время блока), обе границы
    включительно (0,2 с, 6–10 с: B+30 … B+50; блок B + k имеет метку B + k · 0,2 с)."""
    return (entry_block + net.seconds_to_blocks(from_s, entry_block), entry_block + net.seconds_to_blocks(to_s, entry_block))


def liquidity_removals_in(mods: list[LiquidityModified], lo: int, hi: int) -> list[LiquidityModified]:
    """ModifyLiquidity с отрицательной дельтой в блоках [lo, hi] (обе границы включительно)."""
    return liquidity_removals(mods, lo, hi + 1)


def sim_pool_dict(pool: OperatorPool, init_ts: int, decimals: int) -> dict[str, Any]:
    """Описание пула в формате cluster_sim (Ctx): котировка — нативный ETH (18 знаков), пул без хука."""
    k = pool.init.key
    tok_is_1 = pool.token == k.currency1
    return {"pool_id": pool.pool_id, "group": "no_hook", "quote": "ETH", "currency0": k.currency0, "currency1": k.currency1,
            "decimals0": 18 if tok_is_1 else decimals, "decimals1": decimals if tok_is_1 else 18, "fee": k.fee,
            "tick_spacing": k.tick_spacing, "hooks": k.hooks, "timestamp": init_ts, "sqrtPriceX96": pool.init.sqrt_price_x96,
            "tick": pool.init.tick, "block": pool.init.pos.block}


class Evaluator:
    def __init__(self, cfg: Config, rpc: RpcClient, state: ChainState, sim: SimReference | None) -> None:
        self.cfg, self.rpc, self.state, self.sim = cfg, rpc, state, sim
        self.dec = LogDecoder(cfg)

    def _pool_logs(self, w: Window) -> tuple[list[Swapped], list[LiquidityModified], dict[int, int]]:
        flt = {"address": self.cfg.contracts.pool_manager, "topics": [None, w.pool.pool_id]}
        raw = get_logs(self.rpc, flt, w.pool.init.pos.block, w.last_block, self.cfg.shadow.getlogs_chunk_blocks)
        swaps: list[Swapped] = []
        mods: list[LiquidityModified] = []
        ts: dict[int, int] = {}
        for lg in raw:
            n = normalize_log(lg)
            if "blockTimestamp" in lg:
                ts[n["blockNumber"]] = int(lg["blockTimestamp"], 16)
            ev = self.dec.decode(n, TxRef(str(lg["transactionHash"]).lower(), "", ""))
            if isinstance(ev, Swapped):
                swaps.append(ev)
            elif isinstance(ev, LiquidityModified):
                mods.append(ev)
        return swaps, mods, ts

    def evaluate(self, w: Window) -> dict[str, Any]:
        """Результат основного выхода (колонки таблицы shadow) + "variants": {секунды: результат варианта}."""
        key = w.pool.init.key
        zfo = w.pool.quote == key.currency0
        hb = self._header(w.entry_block)
        swaps, mods, ts = self._pool_logs(w)
        pre_b = hex(w.entry_block - 1)
        eth_usd = self.state.eth_usd(pre_b)
        tokens = self.state.quote_exact_in(key, zfo, w.stake_wei, pre_b)
        before = liquidity_removals(mods, w.signal_block + 1, w.entry_block)
        xs = sorted({w.exit_block} | {x for _, x in w.variants if x > w.entry_block})
        hx = {x: self._header(x) for x in xs if x > w.entry_block}
        sims = self._sim(w, swaps, mods, ts, {w.entry_block: hb["base_fee"]} | {x: h["base_fee"] for x, h in hx.items()}, eth_usd,
                         [x for x in xs if x in hx])
        common = {"eth_usd": eth_usd, "quote_tokens": str(tokens) if tokens is not None else None,
                  "l_entry": str(self.state.liquidity(w.pool.pool_id, pre_b)), "liq_removed_before_entry": int(bool(before)),
                  "entry_ts": hb["timestamp"]} | self._liq_window(w, mods, hb)
        res = {x: self._exit(w, x, hb, hx[x], swaps, mods, tokens, eth_usd, zfo) | sims.get(x, {}) for x in hx}
        out: dict[str, Any] = common | (res[w.exit_block] if w.exit_block in res else {"exit_status": "entry_after_exit"})
        out["variants"] = {s: res.get(x, {"exit_status": "entry_after_exit"}) | {"exit_block": x} for s, x in w.variants}
        return out

    def _exit(self, w: Window, x: int, hb: dict[str, Any], hx: dict[str, Any], swaps: list[Swapped], mods: list[LiquidityModified],
              tokens: int | None, eth_usd: float, zfo: bool) -> dict[str, Any]:
        pre_x = hex(x - 1)
        proceeds = self.state.quote_exact_in(w.pool.init.key, not zfo, tokens, pre_x) if tokens else None
        gas_wei = 2 * w.est_gas * (hb["base_fee"] + self.cfg.trading.priority_fee_wei) if w.est_gas else None
        gross = (proceeds - w.stake_wei) / 1e18 * eth_usd if proceeds is not None else None
        rem = liquidity_removals(mods, w.entry_block, x)
        return {
            "exit_status": "evaluated", "sell_proceeds_wei": str(proceeds) if proceeds is not None else None, "hyp_gross_usd": gross,
            "gas_usd": gas_wei / 1e18 * eth_usd if gas_wei is not None else None,
            "hyp_net_usd": gross - gas_wei / 1e18 * eth_usd if gross is not None and gas_wei is not None else None,
            "l_exit": str(self.state.liquidity(w.pool.pool_id, pre_x)), "liq_removed": int(bool(rem)),
            "liq_removed_block": rem[0].pos.block if rem else None,
            "liq_removed_after_entry_ms": (self._header(rem[0].pos.block)["ts_ms"] - hb["ts_ms"]) if rem else None,
            "n_window_swaps": sum(1 for s in swaps if w.entry_block <= s.pos.block < x), "exit_ts": hx["timestamp"],
        }

    def _liq_window(self, w: Window, mods: list[LiquidityModified], hb: dict[str, Any]) -> dict[str, Any]:
        """Первое снятие ликвидности в окне w.liq_win: блок и время после метки блока входа B, мс."""
        if w.liq_win is None:
            return {}
        rem = liquidity_removals_in(mods, *w.liq_win)
        return {"liq_win_from_block": w.liq_win[0], "liq_win_to_block": w.liq_win[1], "liq_win_removed": int(bool(rem)),
                "liq_win_block": rem[0].pos.block if rem else None,
                "liq_win_after_entry_ms": (self._header(rem[0].pos.block)["ts_ms"] - hb["ts_ms"]) if rem else None}

    def _header(self, block: int) -> dict[str, Any]:
        h = self.rpc.call("eth_getBlockByNumber", [hex(block), False])
        return {"timestamp": int(h["timestamp"], 16), "ts_ms": block_ts_ms(h)[0], "base_fee": int(h.get("baseFeePerGas") or "0x0", 16)}

    def _sim(self, w: Window, swaps: list[Swapped], mods: list[LiquidityModified], ts: dict[int, int], base_fees: dict[int, int],
             eth_usd: float, exits: list[int]) -> dict[int, dict[str, Any]]:
        """sim для каждого блока выхода из exits: {X: {sim_status, sim_usd, sim_liq_removed}}."""
        if self.sim is None:
            return {x: {"sim_status": "disabled"} for x in exits}
        if not exits:
            return {}
        init: PoolInitialized = w.pool.init
        init_ts = ts.get(init.pos.block) or self._header(init.pos.block)["timestamp"]
        sig_ts = int(w.signal_ts_ms // 1000)
        s_ = [(s.pos.block, s.pos.log_index, ts.get(s.pos.block, 0), s.sender, s.amount0, s.amount1, s.sqrt_price_x96, s.liquidity,
               s.tick, s.fee, "", False, s.tx.hash, s.pos.tx_index) for s in swaps]
        m_ = [(m.pos.block, m.pos.log_index, ts.get(m.pos.block, 0), m.sender, m.tick_lower, m.tick_upper, m.liquidity_delta)
              for m in mods]
        d = {"pool": sim_pool_dict(w.pool, init_ts, self.state.decimals(w.pool.token)), "ev": (s_, m_, []), "data_end": max(exits),
             "trig_block": w.signal_block, "trig_ts": sig_ts, "trig_txi": w.signal_tx_index}
        bt = self.cfg.network.block_time_at(w.signal_block)
        delay = round((w.entry_block - 1 - w.signal_block) * bt, 6)
        holds = [round((x - w.entry_block) * bt, 6) for x in exits]  # конец B − 1 -> конец X − 1
        rows = self.sim.expect_live(d, base_fees, {sig_ts // 3600 * 3600: eth_usd}, delay, holds, self.cfg.risk.stake_usd)
        out: dict[int, dict[str, Any]] = {}
        for x, r in zip(exits, rows, strict=True):
            if r.get("status") == "entered":
                if int(round(float(r["entry_block"]))) != w.entry_block - 1 or int(r["exit_block"]) != x - 1:
                    raise AssertionError(f"sim blocks {r['entry_block']}/{r['exit_block']} != {w.entry_block - 1}/{x - 1}")
            out[x] = {"sim_status": str(r.get("status")), "sim_usd": r.get("result_usd"),
                      "sim_liq_removed": int(bool(r.get("liq_removed_before_exit"))) if "liq_removed_before_exit" in r else None}
        return out
