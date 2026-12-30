# SPDX-License-Identifier: Apache-2.0
"""Publish one verified merge revision through a dedicated Kubernetes Lease."""

import json
import os
import re
import stat
import subprocess

from .allocation import digest, encoded, fields, integer, require, token
from .grant_store import read, unique
from .lease_store import LeaseStore

ROUTE = "etrace.io/merge-route"
SCOPE = "etrace.io/merge-scope"


def archive_id(value):
    require(isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value), "invalid archive id")
    return value


def validate_candidate(candidate):
    fields(candidate, "archive_id revision parent status")
    archive_id(candidate["archive_id"])
    revision = integer(candidate["revision"], "revision")
    require(candidate["status"] in ("COMPLETE", "PARTIAL"), "invalid archive status")
    if revision == 1:
        require(candidate["parent"] == "", "unexpected ancestor")
    else:
        require(archive_id(candidate["parent"]) != candidate["archive_id"], "invalid parent")


def validate_route(route):
    fields(route, "generation head active previous request_id operation")
    token(route["request_id"])
    archive_id(route["operation"])
    sequence = integer(route["generation"], "generation")
    for key in ("head", "active"):
        validate_candidate(route[key])
    prior = route["previous"]
    require((sequence == 1) == (prior is None), "invalid prior publication")
    if prior is not None:
        validate_candidate(prior)
    head = route["head"]
    require(sequence >= head["revision"] >= route["active"]["revision"]
            and (head == route["active"] or head == prior), "invalid publication history")


def inspect_copy(binary, root, expected, scope):
    info = root.lstat()
    require(root.is_absolute() and root.resolve() == root and stat.S_ISDIR(info.st_mode)
            and info.st_uid in (0, os.geteuid()) and not info.st_mode & 0o022, "unsafe replica root")
    path = root / (archive_id(expected) + ".etrace")
    before = path.lstat()
    require(stat.S_ISREG(before.st_mode) and before.st_uid in (0, os.geteuid())
            and not before.st_mode & 0o022 and 0 < before.st_size <= 4 << 30, "invalid replica")
    run = subprocess.run([binary, "inspect", "--input", path, "--verify", "--timeout-ms", "30000"],
                         stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                         env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"}, timeout=32)
    after = path.lstat()
    require(not run.returncode and len(run.stdout) <= 8 << 20 and before.st_ino == after.st_ino
            and before.st_ctime_ns == after.st_ctime_ns, "changed or invalid replica")
    report = json.loads(run.stdout, object_pairs_hook=unique)
    require(isinstance(report, dict) and isinstance(report.get("metadata"), dict)
            and isinstance(report.get("frames"), dict), "malformed verification")
    meta = report["metadata"]
    require(report.get("verified") is True and report.get("schema") == "etrace.inspect/v1"
            and report.get("archive_id") == expected and report.get("status") in ("PARTIAL", "COMPLETE")
            and report.get("unknown_kinds") == [] and meta.get("host_id") == "merged"
            and meta.get("scope") == "derived" and all(meta.get(k) == v for k, v in scope.items())
            and all(report.get("frames", {}).get(k) == "1" for k in
                    ("MERGE_PROVENANCE", "RUN_INVENTORY", "COVERAGE_LEDGER")), "unverified merge scope")
    require(isinstance(meta.get("revision"), str) and re.fullmatch("[1-9][0-9]{0,18}", meta["revision"]),
            "invalid revision")
    revision = integer(int(meta["revision"]), "archive revision")
    parents = meta.get("parent_digests", [])
    require(isinstance(parents, list) and parents, "missing ancestry")
    return dict(archive_id=expected, revision=revision, parent=archive_id(parents[-1]) if revision > 1 else "",
                status=report["status"]), (before.st_dev, before.st_ino)


def advance(current, operation, candidate):
    fields(operation, "action request_id generation archive_id")
    validate_candidate(candidate)
    action = operation["action"]
    generation = integer(operation["generation"], "expected generation", 0, 2**63 - 3)
    request = token(operation["request_id"])
    require(archive_id(operation["archive_id"]) == candidate["archive_id"], "unexpected artifact")
    if current is not None:
        validate_route(current)
        if current["request_id"] == request:
            require(current["operation"] == digest(operation) and current["active"] == candidate,
                    "operation identity conflict")
            return current
        require(generation == integer(current["generation"], "generation"), "stale publication")
    else:
        require(generation == 0, "missing prior publication")
    previous = current["active"] if current else None
    if action == "publish":
        head = current["head"] if current else None
        require(candidate["revision"] == (head["revision"] + 1 if head else 1)
                and candidate["parent"] == (head["archive_id"] if head else ""), "revision lineage conflict")
        head = candidate
    elif action == "rollback":
        require(current and current["previous"] == candidate and previous != candidate, "unknown rollback target")
        head = current["head"]
    else:
        raise ValueError("unknown publication operation")
    return dict(generation=generation + 1, head=head, active=candidate, previous=previous,
                request_id=request, operation=digest(operation))


def read_route(store, scope):
    doc, route = store.fetch(ROUTE)
    require(doc["metadata"].get("annotations", {}).get(SCOPE) == digest(scope), "publication scope changed")
    if route is not None:
        validate_route(route)
    return doc, route


def resolve(store, scope, roots, binary, operation):
    fields(scope, "tenant job_id run_id inventory_digest")
    for name in ("tenant", "job_id", "run_id"):
        token(scope[name])
    archive_id(scope["inventory_digest"])
    require(2 <= len(roots) <= 4 and len(set(roots)) == len(roots), "need distinct replica roots")
    require(binary.is_absolute() and binary.is_file() and os.access(binary, os.X_OK), "invalid verifier")
    doc, current = read_route(store, scope)
    if operation is None:
        require(current, "no published revision")
        for root in roots:
            try:
                candidate, _ = inspect_copy(binary, root, current["active"]["archive_id"], scope)
                require(candidate == current["active"], "unexpected replica")
            except (OSError, ValueError, subprocess.TimeoutExpired):
                continue
            _, confirmed = read_route(store, scope)
            require(confirmed == current, "publication changed during verification")
            return dict(generation=current["generation"], active=candidate, replica=str(root))
        raise ValueError("no verified replica for active revision")
    fields(operation, "action request_id generation archive_id")
    copies = [inspect_copy(binary, root, operation["archive_id"], scope) for root in roots]
    require(len({key for _, key in copies}) == len(copies)
            and all(value == copies[0][0] for value, _ in copies), "replica conflict or alias")
    next_route = advance(current, operation, copies[0][0])
    if next_route != current:
        store.commit(doc, ROUTE, next_route)
    _, confirmed = read_route(store, scope)
    require(confirmed == next_route, "publication changed during verification")
    return next_route


def publish(args):
    operation = read(args.operation, trusted=True) if args.operation else None
    result = resolve(LeaseStore(args.name, args.uid), read(args.scope, trusted=True),
                     args.replica, args.binary, operation)
    print(encoded(result).decode())
