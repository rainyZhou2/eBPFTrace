#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Collect signed-off node manifests through explicitly provisioned scheduler tasks."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import re
import sys
import time

from scheduler import PHASES, exchange, request_for, validate, inventory, slot
from allocation import private
from assurance import digest, encoded, parse, publish, read, require, save


def coordinate(plan, duration, directory, root):
    validate(plan, duration)
    private(root)
    directory.mkdir(mode=0o700)
    key = digest(encoded(plan))
    save(directory / "plan.json", plan)
    save(directory / "run.json", inventory(plan))
    receipts, errors, bundles = [], [], {}
    start = time.monotonic()
    stop = start + min(duration + 120, (plan["expires_ns"] - time.time_ns()) / 1e9)
    cleanup = min(10, (stop - start - duration) / 2)
    require(cleanup > 0, "expired plan")

    def phase(pool, name):
        ceiling = stop if name == "Close" else stop - cleanup
        deadline = min(ceiling, time.monotonic() + (duration if name == "Seal" else 0) + 20)
        futures = {}
        for host in plan["nodes"]:
            request = request_for(plan, host, duration, name, key)
            allocation = slot(plan, host)
            futures[allocation] = pool.submit(exchange, root, request, deadline, allocation)
        for node, future in futures.items():
            try:
                row = future.result()
                receipts.append(row)
                if name == "Seal":
                    bundles[node] = {k: row[k] for k in ("size_bytes", "bundle_digest")}
                elif name == "Collect":
                    require(all(row[k] == v for k, v in bundles[node].items()), "changed bundle")
            except (KeyError, TypeError, ValueError, OSError, RecursionError) as error:
                errors.append(dict(phase=name, node_uid=node.split("/")[0], slot=node, reason=type(error).__name__))

    aborted = False
    with ThreadPoolExecutor(max_workers=min(32, len(plan["nodes"]))) as pool:
        try:
            for name in PHASES[:-1]:
                phase(pool, name)
                if errors:
                    break
        except KeyboardInterrupt:
            aborted = True
        finally:
            phase(pool, "Close")
            receipts_digest = publish(directory / "capture_receipts.jsonl", b"".join(map(encoded, receipts)))
            result = dict(
                status="FAILED" if errors or aborted else "COLLECTED",
                errors=errors,
                interrupted=aborted,
                run_id=plan["run_id"],
                attempt_id=plan["attempt_id"],
                plan_digest=key,
                bundles=bundles,
                receipts_digest=receipts_digest,
                restored=not any(e["phase"] == "Close" for e in errors),
            )
            save(directory / "manifest.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cluster-plan", type=Path, required=True)
    parser.add_argument("--duration", required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"[1-9][0-9]{0,3}s", args.duration):
        parser.error("duration must be 1s to 3600s")
    if "ETRACE_SCHEDULER_ROOT" not in os.environ:
        print("ETRACE_SCHEDULER_ROOT is required", file=sys.stderr)
        return 3
    try:
        root = Path(os.environ["ETRACE_SCHEDULER_ROOT"])
        result = coordinate(parse(read(args.cluster_plan)), int(args.duration[:-1]), args.out_dir, root)
    except (ValueError, TypeError, KeyError, RecursionError) as error:
        parser.error(str(error))
    except OSError as error:
        print(str(error), file=sys.stderr)
        return 1
    print(encoded(result).decode(), end="")
    if result["interrupted"]:
        return 130
    reasons = {item["reason"] for item in result["errors"]}
    if reasons & {"TimeoutError", "timeout"}:
        return 4
    if reasons & {"FileNotFoundError", "ConnectionRefusedError", "PermissionError"}:
        return 3
    return int(bool(reasons))


if __name__ == "__main__":
    raise SystemExit(main())
