"""Загрузка конфига (TOML): одна сеть + одна ферма = один файл в bot/configs/."""

from __future__ import annotations

import math
import os
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]


def _lower(a: str) -> str:
    return a.lower()


@dataclass(frozen=True)
class Network:
    name: str
    chain_id: int
    rpc_url: str
    rpc_user_agent: str
    hypersync_url: str
    hypersync_token: str
    hypersync_min_interval_s: float
    block_time_s: float
    block_time_before_s: float
    block_time_switch_block: int

    def block_time_at(self, block: int) -> float:
        return self.block_time_s if block >= self.block_time_switch_block else self.block_time_before_s

    def seconds_to_blocks(self, seconds: float, at_block: int) -> int:
        """Сколько блоков занимают seconds секунд (вверх, минимум 1) при времени блока на at_block."""
        return max(1, math.ceil(round(seconds / self.block_time_at(at_block), 9)))


@dataclass(frozen=True)
class Contracts:
    pool_manager: str
    state_view: str
    position_manager: str
    universal_router: str
    quoter: str
    permit2: str
    gas_price_oracle: str
    native: str


@dataclass(frozen=True)
class Topics:
    swap: str
    initialize: str
    modify_liquidity: str


@dataclass(frozen=True)
class Reference:
    eth_usd_pool_id: str
    eth_usd_decimals_shift: int


@dataclass(frozen=True)
class Trading:
    key_env: str
    entry_delay_target_s: float
    buy_slippage_bps: int
    sell_min_out_wei: int
    exit_after_signal_s: float
    priority_fee_wei: int
    max_fee_multiplier: int
    buy_gas_limit: int
    approve_gas_limit: int
    sell_gas_limit: int
    deadline_s: int


@dataclass(frozen=True)
class RiskCfg:
    stake_usd: float
    total_turnover_limit_usd: float
    daily_loss_limit_usd: float
    sim_check_min_trades: int
    sim_shortfall_limit: float
    kill_file: Path


@dataclass(frozen=True)
class ForkCfg:
    anvil_bin: Path
    base_port: int
    workers: int
    cache_dir: Path
    log_dir: Path
    dev_balance_wei: int


@dataclass(frozen=True)
class ReplayCfg:
    research_scripts_dir: Path
    targets_csv: Path
    targets_period: str
    targets_fallback_period: str
    min_pools: int
    max_pools: int
    window_before_init_blocks: int
    window_after_init_blocks: int
    cache_dir: Path
    out_dir: Path


@dataclass(frozen=True)
class ShadowCfg:
    ws_url: str
    http_url: str
    connect_timeout_s: float
    ws_open_deadline_s: float
    ws_close_timeout_s: float
    reconnect_min_s: float
    reconnect_max_s: float
    head_stale_s: float
    http_poll_s: float
    getlogs_chunk_blocks: int
    max_gap_blocks: int
    late_gap_blocks: int
    funding_refresh_s: float
    funding_ondemand_min_s: float
    pending_init_max_blocks: int
    replay_chunk_blocks: int
    creator_check_window_blocks: int
    log_audit_s: float
    log_audit_lag_blocks: int
    heartbeat_s: float
    log_file: Path
    log_max_bytes: int
    log_backups: int
    report_path: Path
    estimate_gas: bool
    signer_balance_wei: int
    send_overhead_ms: float
    historical_feed_ms: float
    sim: bool
    sntp_server: str
    exit_variants_s: tuple[float, ...]
    liq_window_from_s: float
    liq_window_to_s: float
    rpc_timeout_s: float
    rpc_retries: int
    rpc_min_interval_s: float
    rpc_backoff_base_s: float
    rpc_backoff_max_s: float
    rpc_backoff_jitter: float
    rpc_retry_after_max_s: float
    ws_backlog_msgs: int
    console_queue_size: int
    watchdog_check_s: float
    watchdog_warn_s: float
    watchdog_kill_s: float
    watchdog_exit_code: int


@dataclass(frozen=True)
class Config:
    path: Path
    network: Network
    contracts: Contracts
    topics: Topics
    reference: Reference
    strategy: dict[str, Any]
    trading: Trading
    risk: RiskCfg
    journal_path: Path
    fork: ForkCfg
    replay: ReplayCfg
    shadow: ShadowCfg


def _path(p: str) -> Path:
    q = Path(p).expanduser()
    return q if q.is_absolute() else REPO_ROOT / q


def load_config(path: str | Path) -> Config:
    p = Path(path)
    raw = tomllib.loads(p.read_text(encoding="utf-8"))
    contracts = {k: _lower(v) for k, v in raw["contracts"].items()}
    topics = {k: _lower(v) for k, v in raw["topics"].items()}
    risk = dict(raw["risk"])
    risk["kill_file"] = _path(risk["kill_file"])
    fork = dict(raw["fork"])
    for k in ("anvil_bin", "cache_dir", "log_dir"):
        fork[k] = _path(fork[k])
    rep = dict(raw["replay"])
    for k in ("research_scripts_dir", "targets_csv", "cache_dir", "out_dir"):
        rep[k] = _path(rep[k])
    sh = dict(raw["shadow"])
    for k in ("log_file", "report_path"):
        sh[k] = _path(sh[k])
    sh["exit_variants_s"] = tuple(float(x) for x in sh["exit_variants_s"])
    net = dict(raw["network"])
    env_token = os.environ.get("ENVIO_API_TOKEN", "").strip()
    if env_token:  # токен HyperSync — из окружения сервера, не из репозитория
        net["hypersync_token"] = env_token
    return Config(
        path=p.resolve(),
        network=Network(**net),
        contracts=Contracts(**contracts),
        topics=Topics(**topics),
        reference=Reference(**raw["reference"]),
        strategy=dict(raw["strategy"]),
        trading=Trading(**raw["trading"]),
        risk=RiskCfg(**risk),
        journal_path=_path(raw["journal"]["path"]),
        fork=ForkCfg(**fork),
        replay=ReplayCfg(**rep),
        shadow=ShadowCfg(**sh),
    )
