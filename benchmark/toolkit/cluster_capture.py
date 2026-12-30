#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Collect signed-off node manifests through explicitly provisioned scheduler tasks."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import re
import sys
from threading import Event
import time

from scheduler import PHASES, exchange, request_for, validate, inventory, slot
from scheduler_tls import Endpoints
from kubernetes_job import KubernetesJobs
from bundle_transfer import MAX_TOTAL, PROTOCOL, retrieve
from allocation import private
from assurance import digest, encoded, number, parse, publish, read, require, save


def coordinate(
    plan, duration, directory, root, *, fetch_ranks=(), max_fetch_bytes=MAX_TOTAL, tls=None, jobs=None
):
    validate(plan, duration)
    require(jobs is None or tls is not None, "Kubernetes Jobs require pinned TLS endpoints")
    number(max_fetch_bytes, "fetch budget", 1, MAX_TOTAL)
    targets = {host["rank"]: host for host in plan["nodes"]}
    selected = [number(rank, "fetch rank", 0, len(targets) - 1) for rank in fetch_ranks]
    require(len(set(selected)) == len(selected), "duplicate fetch rank")
    selected.sort()
    slots = {slot(plan, host): host for host in plan["nodes"]}
    require(len(slots) == len(targets), "ambiguous endpoint")
    key = digest(encoded(plan))
    root = Endpoints(tls, key, slots, server=False) if tls else private(root)
    kubernetes = KubernetesJobs(jobs, key, root, plan["expires_ns"]) if jobs else None
    checks = {}
    directory.mkdir(mode=0o700)
    if selected:
        directory = private(directory.absolute())
    save(directory / "plan.json", plan)
    inventory_digest = save(directory / "run.json", inventory(plan))
    receipts, errors, bundles = [], [], {}
    failed, eligible, verified = set(), set(), {}
    transfers = {}
    cancelled = Event()
    start = time.monotonic()
    stop = start + min(duration + 120, (plan["expires_ns"] - time.time_ns()) / 1e9)
    cleanup = min(10, (stop - start - duration) / 2)
    require(cleanup > 0, "expired plan")

    def fail(name, allocation, reason):
        failed.add(allocation)
        errors.append(
            dict(phase=name, node_uid=slots[allocation]["node_uid"], slot=allocation, reason=reason)
        )

    def verify_jobs(name):
        deadline = min(stop - cleanup, time.monotonic() + 20)
        checks[name] = {}
        with ThreadPoolExecutor(max_workers=min(4, len(slots))) as queries:
            pending = {
                node: queries.submit(kubernetes.verify, node, host, deadline)
                for node, host in slots.items()
                if node not in failed
            }
            for node, future in pending.items():
                try:
                    checks[name][node] = future.result()
                except (
                    AttributeError,
                    KeyError,
                    TypeError,
                    ValueError,
                    OSError,
                    RecursionError,
                    OverflowError,
                ) as error:
                    fail(name, node, type(error).__name__)
        return len(checks[name]) == len(pending)

    def phase(pool, name):
        ceiling = stop if name == "Close" else stop - cleanup
        deadline = min(ceiling, time.monotonic() + (duration if name == "Seal" else 0) + 20)
        futures = {}
        for allocation, host in slots.items():
            if name != "Close" and allocation in failed:
                continue
            request = request_for(plan, host, duration, name, key)
            futures[allocation] = pool.submit(exchange, root, request, deadline, allocation)
        for node, future in futures.items():
            try:
                row = future.result()
                if name == "Seal":
                    bundles[node] = {k: row[k] for k in ("size_bytes", "bundle_digest")}
                elif name == "Collect":
                    require(all(row[k] == v for k, v in bundles[node].items()), "changed bundle")
                    if row.get("protocol") == PROTOCOL and row.get("inventory_digest") == inventory_digest:
                        eligible.add(node)
                receipts.append(row)
            except (KeyError, TypeError, ValueError, OSError, RecursionError) as error:
                fail(name, node, type(error).__name__)

    def fetch(pool):
        remaining = max_fetch_bytes
        for rank in selected:
            host = targets[rank]
            node = slot(plan, host)
            if node in failed:
                continue
            if node not in eligible:
                fail("Fetch", node, "DownloadUnavailable")
                continue
            if bundles[node]["size_bytes"] > remaining:
                fail("Fetch", node, "FetchBudgetExceeded")
                continue
            remaining -= bundles[node]["size_bytes"]
            transfers[node] = pool.submit(
                retrieve,
                root,
                directory,
                plan,
                host,
                duration,
                key,
                inventory_digest,
                bundles[node],
                stop - cleanup,
                cancelled,
            )

    def finish_transfers():
        for node, future in list(transfers.items()):
            try:
                verified[slots[node]["rank"]] = future.result()
            except (KeyError, TypeError, ValueError, OSError, RecursionError) as error:
                fail("Fetch", node, type(error).__name__)
            del transfers[node]

    aborted = False
    with ThreadPoolExecutor(max_workers=min(32, len(plan["nodes"]))) as pool:
        try:
            for name in PHASES[:-1]:
                if kubernetes and name in ("Capture", "Collect") and not verify_jobs(name):
                    break
                phase(pool, name)
                if errors and (not selected or name in ("Prepare", "Arm")):
                    break
            else:
                fetch(pool)
                finish_transfers()
        except KeyboardInterrupt:
            aborted = True
            cancelled.set()
            finish_transfers()
        finally:
            phase(pool, "Close")
            receipts_digest = publish(directory / "capture_receipts.jsonl", b"".join(map(encoded, receipts)))
            result = dict(
                status=("PARTIAL" if verified else "FAILED") if errors or aborted else "COLLECTED",
                errors=errors,
                interrupted=aborted,
                run_id=plan["run_id"],
                attempt_id=plan["attempt_id"],
                plan_digest=key,
                bundles=bundles,
                receipts_digest=receipts_digest,
                restored=not any(e["phase"] == "Close" for e in errors),
            )
            if kubernetes:
                evidence = dict(plan_digest=key, namespace=kubernetes.namespace, checks=checks)
                matched = set(checks.get("Capture", {})) & set(checks.get("Collect", {}))
                result["kubernetes"] = dict(
                    verified_slots=len(matched),
                    digest=save(directory / "kubernetes.json", evidence),
                )
            if selected:
                retrieval = dict(
                    schema="etrace.retrieval/v1",
                    plan_digest=key,
                    inventory_digest=inventory_digest,
                    requested_ranks=selected,
                    max_fetch_bytes=max_fetch_bytes,
                    completed=[verified[rank] for rank in sorted(verified)],
                    missing_ranks=sorted(set(selected) - verified.keys()),
                    unrequested_ranks=sorted(targets.keys() - set(selected)),
                )
                result["retrieval_digest"] = save(directory / "retrieval.json", retrieval)
                result["retrieved_ranks"] = sorted(verified)
            save(directory / "manifest.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cluster-plan", type=Path, required=True)
    parser.add_argument("--duration", required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--scheduler-tls", type=Path, help="private plan-bound TLS endpoint configuration")
    parser.add_argument(
        "--kubernetes-jobs", type=Path, help="private bindings for pre-authorized Kubernetes Jobs"
    )
    parser.add_argument(
        "--fetch-rank", action="append", type=int, default=[], help="retrieve this rank (repeatable)"
    )
    parser.add_argument("--fetch-max-bytes", type=int, default=MAX_TOTAL, help="total verified file budget")
    args = parser.parse_args()
    if not re.fullmatch(r"[1-9][0-9]{0,3}s", args.duration):
        parser.error("duration must be 1s to 3600s")
    if args.kubernetes_jobs and not args.scheduler_tls:
        parser.error("--kubernetes-jobs requires --scheduler-tls")
    if not args.scheduler_tls and "ETRACE_SCHEDULER_ROOT" not in os.environ:
        print("ETRACE_SCHEDULER_ROOT is required", file=sys.stderr)
        return 3
    try:
        root = None if args.scheduler_tls else Path(os.environ["ETRACE_SCHEDULER_ROOT"])
        result = coordinate(
            parse(read(args.cluster_plan)),
            int(args.duration[:-1]),
            args.out_dir,
            root,
            fetch_ranks=args.fetch_rank,
            max_fetch_bytes=args.fetch_max_bytes,
            tls=args.scheduler_tls,
            jobs=args.kubernetes_jobs,
        )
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
