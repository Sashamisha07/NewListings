"""Кроссплатформенный замер памяти процесса (Linux, Windows, macOS) через psutil."""

from __future__ import annotations

import psutil


def rss_mb() -> float:
    """Резидентная память текущего процесса, МиБ."""
    return float(psutil.Process().memory_info().rss) / (1024.0 * 1024.0)
