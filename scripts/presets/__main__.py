import argparse
import http.client
from pathlib import Path
import subprocess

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
    build.add_argument("--sample-percent", type=int)
    build.add_argument("--event-rate", type=int)
    cal = commands.add_parser("calibrate")
    cal.add_argument("--candidates", type=Path, required=True)
    cal.add_argument("--scope", type=Path, required=True)
    cal.add_argument("--out", type=Path)
    issue = commands.add_parser("allocate")
    for name in ("inventory", "requests", "ledger", "out"):
        issue.add_argument("--" + name, type=Path, required=True)
    revision = commands.add_parser("revision")
    revision.add_argument("--name", required=True)
    revision.add_argument("--uid", required=True)
    revision.add_argument("--scope", type=Path, required=True)
    revision.add_argument("--binary", type=Path, required=True)
    revision.add_argument("--replica", type=Path, action="append", required=True)
    revision.add_argument("--operation", type=Path)
    lease = commands.add_parser("lease")
    watch = commands.add_parser("grant-watch")
    for command in (lease, watch):
        command.add_argument("--name", required=True)
        command.add_argument("--uid", required=True)
        command.add_argument("--clock", type=Path, required=command is watch)
    lease.add_argument("--operation", type=Path)
    lease.add_argument("--inventory", type=Path)
    watch.add_argument("--receipt-uid", required=True)
    watch.add_argument("--agent", type=Path, required=True)
    watch.add_argument("--config", type=Path, required=True)
    check = commands.add_parser("smoke")
    check.add_argument("--dir", type=Path, required=True)
    check.add_argument("--role", choices=(*PORTS, "doctor", "report", "local"), required=True)
    check.add_argument("--node")
    check.add_argument("--diagnose", action="store_true", help="submit and verify a diagnosis against real targets")
    check.add_argument("--html", type=Path)
    args = parser.parse_args()
    try:
        if args.command == "revision":
            from .revisions import publish
            return publish(args)
        if args.command == "allocate":
            from .grant_store import allocate
            return allocate(args)
        if args.command == "lease":
            from .grant_leases import manage
            if args.operation and (not args.inventory or not args.clock):
                parser.error("lease updates require --inventory and --clock")
            return manage(args)
        if args.command == "grant-watch":
            from .grant_watch import watch as supervise
            return supervise(args)
        if args.command == "smoke":
            return 0 if smoke(args.dir, args.role, args.node, args.diagnose, args.html) else 1
        if args.command == "calibrate":
            from .calibrate import run_cli
            return run_cli(args)
        overrides = {}
        if args.sample_percent is not None:
            overrides["sample_percent"] = args.sample_percent
        if args.event_rate is not None:
            overrides["event_rate"] = args.event_rate
        plan = inventory(
            args.profile,
            args.tenant,
            args.job,
            args.target,
            args.cluster,
            overrides=overrides or None,
        )
        render(plan, args.out)
    except (Failure, ValueError, OSError, RecursionError, http.client.HTTPException,
            subprocess.TimeoutExpired) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
