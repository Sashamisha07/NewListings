from __future__ import annotations

from pathlib import Path

import pytest

from nlbot.config import Config, load_config
from nlbot.strategy import load_strategy


def test_config_loads_and_blocks(cfg: Config) -> None:
    n = cfg.network
    assert n.seconds_to_blocks(4.0, n.block_time_switch_block) == 20
    assert n.seconds_to_blocks(3.0, n.block_time_switch_block) == 15
    assert n.seconds_to_blocks(4.0, n.block_time_switch_block - 1) == 2
    assert cfg.journal_path.parts[-2] == "var" and cfg.risk.kill_file.parts[-2] == "var"
    s = load_strategy(cfg)
    assert s.name == "farm_1ca0abb8" and s.exit_after_signal_s() == 8.0
    assert len(cfg.strategy["cluster"]) == 28 and len(set(cfg.strategy["cluster"])) == 28



def test_hypersync_token_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg_path = Path(__file__).resolve().parents[1] / "configs" / "base_farm_1ca0abb8.toml"
    monkeypatch.delenv("ENVIO_API_TOKEN", raising=False)
    assert load_config(cfg_path).network.hypersync_token == "proxy-injected"
    monkeypatch.setenv("ENVIO_API_TOKEN", "test-token")
    assert load_config(cfg_path).network.hypersync_token == "test-token"
