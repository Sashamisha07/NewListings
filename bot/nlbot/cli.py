"""Командная строка: replay | shadow | live | report | kill."""

from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path

from .chain import LiveAuthorization, RpcClient
from .config import REPO_ROOT, Config, load_config
from .journal import Journal, report
from .risk import clear_kill, write_kill

DEFAULT_CONFIG = REPO_ROOT / "bot" / "configs" / "base_farm_1ca0abb8.toml"
LIVE_PHRASE = "I ACCEPT REAL LOSSES"


def cmd_replay(cfg: Config, a: argparse.Namespace) -> int:
    from .replay import journal_and_risk, run_replay, write_outputs

    jobs, targets, det = run_replay(cfg, a.limit)
    j = Journal(cfg.journal_path)
    rows = journal_and_risk(cfg, jobs, targets, j)
    write_outputs(cfg, jobs, rows, det)
    print(report(j, "replay"))
    j.close()
    return 0


def cmd_shadow(cfg: Config, a: argparse.Namespace) -> int:
    from .runner import Runner

    rpc = RpcClient(cfg.network.rpc_url, cfg.network.rpc_user_agent)
    j = Journal(cfg.journal_path)
    Runner(cfg, "shadow", rpc, j).run(max_seconds=a.seconds)
    j.close()
    return 0


def cmd_live(cfg: Config, a: argparse.Namespace) -> int:
    """Реальные сделки: только --live + фраза в консоли + ключ из env (не anvil-dev)."""
    from .anvil import ANVIL_DEV_ADDRESS
    from .chain import ChainState
    from .executor import Executor, LiveBackend, Wallet
    from .risk import RiskManager
    from .runner import Runner

    if not a.live:
        print("live: нужен явный флаг --live", file=sys.stderr)
        return 2
    if not os.environ.get(cfg.trading.key_env):
        print(f"live: нет ключа в переменной окружения {cfg.trading.key_env} — отказ", file=sys.stderr)
        return 2
    wallet = Wallet.from_env(cfg.trading.key_env)
    if wallet.address == ANVIL_DEV_ADDRESS:
        print("live: публичный ключ anvil-dev запрещён", file=sys.stderr)
        return 2
    if not RiskManager(cfg.risk).can_enter().allowed:
        print("live: вход закрыт (kill switch / risk) — отказ", file=sys.stderr)
        return 2
    print(f"РЕАЛЬНЫЕ транзакции в сеть {cfg.network.name} с адреса {wallet.address}, ставка ${cfg.risk.stake_usd}.")
    print(f"Для подтверждения введите фразу: {LIVE_PHRASE}")
    if not sys.stdin.isatty() or input("> ").strip() != LIVE_PHRASE:
        print("live: подтверждение не получено — отказ", file=sys.stderr)
        return 2
    auth = LiveAuthorization(LIVE_PHRASE)
    rpc = RpcClient(cfg.network.rpc_url, cfg.network.rpc_user_agent, live=auth)
    j = Journal(cfg.journal_path)
    ex = Executor(cfg, wallet, LiveBackend(rpc, auth), ChainState(rpc, cfg))
    Runner(cfg, "live", rpc, j, ex).run(max_seconds=a.seconds)
    j.close()
    return 0


def cmd_report(cfg: Config, a: argparse.Namespace) -> int:
    if not cfg.journal_path.exists():
        print(f"журнал {cfg.journal_path} не найден", file=sys.stderr)
        return 1
    j = Journal(cfg.journal_path)
    print(report(j, a.mode))
    j.close()
    return 0


def cmd_kill(cfg: Config, a: argparse.Namespace) -> int:
    f: Path = cfg.risk.kill_file
    if a.clear:
        print("kill-файл снят" if clear_kill(f) else "kill-файла не было", f)
        return 0
    write_kill(f, "manual: " + (a.reason or "cli kill"))
    print("вход остановлен, kill-файл:", f)
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="nlbot", description=__doc__)
    p.add_argument("--config", default=str(DEFAULT_CONFIG))
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("replay", help="исторические пулы на anvil-форке")
    r.add_argument("--limit", type=int, default=None, help="только первые N пулов (отладка)")
    s = sub.add_parser("shadow", help="реальная подписка на блоки, без сделок")
    s.add_argument("--seconds", type=float, default=None)
    lv = sub.add_parser("live", help="РЕАЛЬНЫЕ сделки (флаг --live + фраза + ключ в env)")
    lv.add_argument("--live", action="store_true")
    lv.add_argument("--seconds", type=float, default=None)
    rp = sub.add_parser("report", help="отчёт по журналу")
    rp.add_argument("--mode", default=None)
    k = sub.add_parser("kill", help="немедленно остановить вход (kill-файл)")
    k.add_argument("--clear", action="store_true", help="снять kill-файл")
    k.add_argument("--reason", default=None)
    a = p.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if a.verbose else logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_config(a.config)
    handlers = {"replay": cmd_replay, "shadow": cmd_shadow, "live": cmd_live, "report": cmd_report, "kill": cmd_kill}
    return handlers[a.cmd](cfg, a)


if __name__ == "__main__":
    raise SystemExit(main())
