from __future__ import annotations

from pathlib import Path

import pytest

from nlbot.config import Config, load_config

CONFIG = Path(__file__).resolve().parents[1] / "configs" / "base_farm_1ca0abb8.toml"


@pytest.fixture(scope="session")
def cfg() -> Config:
    return load_config(CONFIG)
