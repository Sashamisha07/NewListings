"""Командная строка: replay | shadow | live | report | kill."""

from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import threading
from dataclasses import replace
from pathlib import Path

from .chain import LiveAuthorization, RpcClient
from .config import REPO_ROOT, Config, load_config
from .journal import Journal
from .logsetup import setup_logging
from .report import report
from .risk import clear_kill, write_kill

DEFAULT_CONFIG = REPO_ROOT / "bot" / "configs" / "base_farm_1ca0abb8.toml"
LIVE_PHRASE = "I ACCEPT REAL LOSSES"
LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"


def cmd_replay(cfg: Config, a: argparse.Namespace) -> int:
    from .replay import run_replay
    from .replay_output import journal_and_risk, write_outputs

    if a.entry_delay_s is not None:
        cfg = replace(cfg, trading=replace(cfg.trading, entry_delay_target_s=a.entry_delay_s))
    jobs, targets, det = run_replay(cfg, a.limit)
    j = Journal(cfg.journal_path)
    rows = journal_and_risk(cfg, jobs, targets, j)
    write_outputs(cfg, jobs, rows, det)
    print(report(j, "replay"))
    j.close()
    return 0


def cmd_shadow(cfg: Config, a: argparse.Namespace) -> int:
    """Shadow: живая сеть или исторический диапазон; SIGINT/SIGTERM — мягкая остановка с записью итогов запуска."""
    from .shadow import Shadow
    from .shadow_synth import load_pool

    sh = cfg.shadow
    stop = threading.Event()
    for s in (signal.SIGINT, signal.SIGTERM):
        signal.signal(s, lambda *_: stop.set())
    j = Journal(cfg.journal_path)
    sd = Shadow(cfg, j, stop)
    if a.replay_live:
        from .shadow_replay import run_live_replay

        if a.from_block is None or a.to_block is None:
            raise SystemExit("--replay-live: нужны --from-block и --to-block")
        run_live_replay(sd, a.from_block, a.to_block, tuple(a.replay_without))
    elif a.from_block is not None:
        sd.run_historical(a.from_block, a.to_block if a.to_block is not None else a.from_block)
    else:
        synth = None
        if a.synthetic:
            pid, blk = a.synthetic.split(":")
            synth = load_pool(sd, pid, int(blk))
        sd.run_live(a.seconds, synth, a.synthetic_every_s)
    out = sh.report_path
    out.write_text(report(j, "shadow"), encoding="utf-8")
    print("отчёт:", out)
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
    Runner(cfg, rpc, j, ex).run(max_seconds=a.seconds)
    j.close()
    return 0


def cmd_report(cfg: Config, a: argparse.Namespace) -> int:
    if not cfg.journal_path.exists():
        print(f"журнал {cfg.journal_path} не найден", file=sys.stderr)
        return 1
    j = Journal(cfg.journal_path)
    out = Path(a.out) if a.out else (cfg.shadow.report_path if a.mode == "shadow" else REPO_ROOT / "var" / f"report_{a.mode or 'all'}.md")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(report(j, a.mode), encoding="utf-8")
    print(f"отчёт: {out}")
    if a.exits_csv:
        from .report import exit_rows, write_exits_csv

        write_exits_csv(exit_rows(j, cfg.shadow.historical_feed_ms), Path(a.exits_csv))
        print(f"варианты выхода: {a.exits_csv}")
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
    r.add_argument("--entry-delay-s", type=float, default=None, help="вход от блока сигнала, с (по умолчанию trading.entry_delay_target_s)")
    s = sub.add_parser("shadow", help="живая сеть без сделок: сигналы, задержка, гипотетический результат")
    s.add_argument("--seconds", type=float, default=None, help="остановиться через столько секунд (по умолчанию — до SIGINT/SIGTERM/kill)")
    s.add_argument("--from-block", type=int, default=None, help="исторический реплей живого режима: первый блок")
    s.add_argument("--to-block", type=int, default=None, help="исторический реплей: последний блок")
    s.add_argument("--replay-live", action="store_true",
                   help="с --from-block/--to-block: реплей живого пути (заголовки, модельные часы, реестр выплат на момент блока)")
    s.add_argument("--replay-without", nargs="*", default=[], choices=["liq", "swaps"],
                   help="реплей живого пути без логов этих подписок (модель подписки WS, которая их не доставляет)")
    s.add_argument("--synthetic", default=None, metavar="POOL_ID:INIT_BLOCK",
                   help="синтетический сигнал по свежему заголовку для этого пула (замер задержки, помечается synthetic)")
    s.add_argument("--synthetic-every-s", type=float, default=30.0)
    lv = sub.add_parser("live", help="РЕАЛЬНЫЕ сделки (флаг --live + фраза + ключ в env)")
    lv.add_argument("--live", action="store_true")
    lv.add_argument("--seconds", type=float, default=None)
    rp = sub.add_parser("report", help="отчёт по журналу")
    rp.add_argument("--mode", default=None)
    rp.add_argument("--out", default=None, help="файл markdown (по умолчанию shadow.report_path или var/report_<режим>.md)")
    rp.add_argument("--exits-csv", default=None, help="CSV вариантов выхода shadow (строка на сигнал × N)")
    k = sub.add_parser("kill", help="немедленно остановить вход (kill-файл)")
    k.add_argument("--clear", action="store_true", help="снять kill-файл")
    k.add_argument("--reason", default=None)
    a = p.parse_args(argv)
    cfg = load_config(a.config)
    listener = setup_logging(logging.DEBUG if a.verbose else logging.INFO, LOG_FORMAT, cfg.shadow, to_file=a.cmd == "shadow")
    handlers = {"replay": cmd_replay, "shadow": cmd_shadow, "live": cmd_live, "report": cmd_report, "kill": cmd_kill}
    try:
        return handlers[a.cmd](cfg, a)
    except Exception:
        logging.getLogger(__name__).critical("fatal error", exc_info=True)  # traceback попадает и в файл лога
        raise
    finally:
        listener.stop()


if __name__ == "__main__":
    raise SystemExit(main())
