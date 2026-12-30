import argparse
from pathlib import Path

from .catalog import PORTS, PROFILES, inventory, render
from .checks import Failure
from .smoke import smoke


def main():
    parser = argparse.ArgumentParser(prog="python3 -m scripts.presets")
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("render")
    build.add_argument("profile", choices=PROFILES)
    build.add_argument("--out", type=Path, required=True)
    build.add_argument("--tenant")
    build.add_argument("--job")
    build.add_argument("--cluster", default="")
    build.add_argument("--target", action="append", default=[], metavar="HOST=PID")
    issue = commands.add_parser("allocate")
    for name in ("inventory", "requests", "ledger", "out"):
        issue.add_argument("--" + name, type=Path, required=True)
    check = commands.add_parser("smoke")
    check.add_argument("--dir", type=Path, required=True)
    check.add_argument("--role", choices=(*PORTS, "doctor", "report", "local"), required=True)
    check.add_argument("--node")
    check.add_argument("--diagnose", action="store_true", help="submit and verify a diagnosis against real targets")
    check.add_argument("--html", type=Path)
    args = parser.parse_args()
    try:
        if args.command == "allocate":
            from .grant_store import allocate
            return allocate(args)
        if args.command == "smoke":
            return 0 if smoke(args.dir, args.role, args.node, args.diagnose, args.html) else 1
        plan = inventory(args.profile, args.tenant, args.job, args.target, args.cluster)
        render(plan, args.out)
    except (Failure, ValueError, OSError, RecursionError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
