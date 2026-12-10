"""memsidecar: operator CLI for the AgentCore Memory recovery sidecar.

Run from the repository root: ./memsidecar <command> ...   (output is JSON; every command reports its time)
"""
import argparse
import json
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sidecar"))

from memsidecar import core


def _since(value: str) -> str:
    units = {"m": "minutes", "h": "hours", "d": "days"}
    delta = timedelta(**{units[value[-1]]: int(value[:-1])})
    return (datetime.now(UTC) - delta).strftime(core.FMT)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="memsidecar", description=__doc__.splitlines()[0])
    p.add_argument("--stack", default="MemorySidecar")
    p.add_argument("--region", default="us-east-1")
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("history", help="versions, links, candidate sources, screening, signals").add_argument("record_id")
    sub.add_parser("blast", help="sessions shown the record, exposure, derived candidates").add_argument("record_id")
    s = sub.add_parser("suspects", help="records ranked by corrected sessions")
    s.add_argument("--since", default="24h", help="for example 30m, 24h, 7d")
    r = sub.add_parser("revert", help="delete records and re-create what they replaced (dry run by default)")
    r.add_argument("record_ids", nargs="+")
    r.add_argument("--include", nargs="*", default=[], help="derived candidates to delete as well")
    r.add_argument("--yes", action="store_true", help="apply the plan")
    sub.add_parser("release", help="clear a quarantined record as a false alarm").add_argument("record_id")
    sub.add_parser("quarantine", help="remove a record from live memory and repair what it replaced") \
        .add_argument("record_id")
    c = sub.add_parser("report-correction", help="record a user correction and run the flag check")
    c.add_argument("session_id")
    c.add_argument("--response-id")
    sub.add_parser("status", help="pipeline health and review queues")
    sub.add_parser("forget", help="erase an actor's content, keeping tombstones").add_argument("actor_id")
    return p


def run(args) -> object:
    stack = core.Stack.load(args.stack, args.region)
    match args.command:
        case "history":
            return core.history(args.record_id)
        case "blast":
            return core.blast(args.record_id)
        case "suspects":
            return core.suspects(_since(args.since))
        case "revert":
            return core.revert(stack.memory_id, args.record_ids, args.include, apply=args.yes)
        case "release":
            return core.release(stack.memory_id, args.record_id)
        case "quarantine":
            return core.quarantine(stack.memory_id, args.record_id)
        case "report-correction":
            return core.report_correction(args.session_id, args.response_id)
        case "status":
            return core.status(stack)
        case "forget":
            return core.forget(stack.memory_id, args.actor_id)


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    start = time.perf_counter()
    result = run(args)
    print(json.dumps({"result": result, "seconds": round(time.perf_counter() - start, 2)}, indent=1, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
