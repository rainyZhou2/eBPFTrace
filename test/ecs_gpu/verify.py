"""Cross-check the two host archives against native NCCL and the observed CUDA records."""

import base64
import collections
import hashlib
import json
import re
import statistics
import struct
import sys
import tarfile
from collections import Counter
from pathlib import Path


def check(condition, *err):
    if not condition:
        raise ValueError(err)


def verify(job):
    n = int(re.search(r"\d+$", job).group())
    count = 32768
    width = n // 2
    manifest = json.loads(Path(job + ".json").read_text())
    check(manifest["exit"] == [0, 0], job)
    hosts = set()
    uuids = set()
    comm = set()
    tokens = set()
    operations = []
    metrics = Counter()
    groups = set()
    kinds = Counter()
    errors = Counter()
    copies = Counter()
    drops = []
    data = []
    for h in range(2):
        with tarfile.open(f"{job}-{h}.tgz") as ar:

            def get(name):
                item = ar.getmember(job + "/" + name)
                check(item.isfile() and item.size < 64 << 20)
                return ar.extractfile(item).read()

            owners = json.loads(get("owners.json"))
            check(len(owners) == width and get("owners.json") == get("owners-end.json"))
            for i, owner in enumerate(owners):
                r = h * width + i
                check(owner["rank"] == r)
                root = f"{r}/"
                log = get(root + "nccl.log").decode()
                ids = re.findall(r" rank (\d+) nranks (\d+) .*?commId (0x[0-9a-f]+) - Init COMPLETE", log)
                check(
                    len(ids) == 1 and ids[0][:2] == (str(r), str(n)) and "Using network Socket" in log,
                    job,
                    r,
                    ids,
                )
                comm.add(ids[0][2])
                rows = list(map(json.loads, get(root + "operations.jsonl").splitlines()))
                check(len(rows) == 18)
                for seq, row in enumerate(rows):
                    k, j = divmod(seq, 3)
                    check(
                        row["op"] == ("AllReduce", "AllGather", "ReduceScatter")[j]
                        and row["seq"] == k
                        and row["rank"] == r
                        and row["nranks"] == n
                    )
                    check(row["pid"] == owner["pid"] and row["gpu"] == owner["uuid"])
                    base = 30 * k + j * 5
                    v = n * base + n * (n + 1) // 2
                    expected = ([v], list(range(base + 1, base + n + 1)), [v + n * r])[j]
                    buf = b"".join(struct.pack("<f", float(a)) * count for a in expected)
                    check(
                        row["verified"]
                        and row["output_bytes"] == len(buf)
                        and row["output_sha256"] == row["expected_sha256"] == hashlib.sha256(buf).hexdigest()
                    )
                    check(row["start_ns"] == manifest["start"] + 900000000 * k + 285000000 * j)
                    check(
                        row["injected_ns"]
                        == (120000000 if r in [[], [], [0], [n - 1], [1, n - 2], []][k] else 0)
                    )
                    uuids.add(row["gpu"])
                    hosts.add(row["host"])
                    tokens.add(row["comm_digest"])
                    operations.append(row)
                if job.startswith("native"):
                    continue
                stats = json.loads(get(root + "stats.json"))
                streams = list(map(json.loads, get(root + "streams.jsonl").splitlines()))
                final = {s["source"]: s for s in streams if s["closed"]}
                events = list(map(json.loads, get(root + "events.jsonl").splitlines()))
                check(
                    stats["events"] == len(events)
                    and stats["closed"]
                    and not stats["errors"]
                    and not stats["shutdown_error"]
                )
                metrics.update(
                    cupti_dropped=stats["cupti_dropped"], events=len(events), closed_streams=len(final)
                )
                seqs = collections.defaultdict(list)
                phases = Counter()
                kernel = []
                ready = []
                for e in events:
                    check(e["host_id"] == rows[0]["host"] and e["job_id"] == job)
                    seqs[e["id"]["source_instance"]].append(e["id"]["sequence"])
                    kinds[e["provider"]] += 1
                    c = e.get("collective", {})
                    tok = [
                        (v["scope"], v["opaque_id"], v["generation"])
                        for v in e.get("resources", [])
                        if v["kind"] == "cuda_external"
                    ]
                    if c:
                        groups.add(c["group_uuid"])
                        check(c["rank"] == r and c["members"] == list(range(n)))
                        if c["phase"] != "TRANSFER":
                            phases[c["phase"], c["operation"]["name"], c["sequence"]] += 1
                        if c["phase"] == "DEVICE_READY":
                            ready.extend(tok)
                    kind = e.get("activity", {}).get("activity_kind")
                    if kind == "cuda_nccl_kernel":
                        metrics["kernels"] += 1
                        kernel.extend(tok)
                    if kind == "cuda_api_error":
                        metrics["cuda_api_error"] += 1
                    for resource in e.get("resources", []):
                        typ = resource["kind"]
                        if typ in ("cuda_api_result", "cuda_memcpy_kind"):
                            value = base64.b64decode(resource["opaque_id"], validate=True).decode()
                            (errors if typ == "cuda_api_result" else copies)[value] += 1
                metrics["matched_kernel_tokens"] += sum(
                    1 for v in set(ready) if ready.count(v) == kernel.count(v) == 1
                )
                metrics["sdk_missing_phases"] += sum(
                    phases[p, row["op"], row["seq"]] != 1
                    for p in ["HOST_ARRIVAL", "ENQUEUED", "DEVICE_READY", "DEVICE_COMPLETE"]
                    for row in rows
                )
                check(set(seqs) == set(final), r, seqs.keys(), final.keys())
                for src, s in final.items():
                    if (
                        sorted(seqs[src]) != list(range(1, s["last"] + 1))
                        or int(s["dropped"])
                        or s["sent"] != len(seqs[src])
                    ):
                        drops.append([r, src, s["last"], len(seqs[src]), s["dropped"]])
                data.extend(events)
    check(len(comm) == len(tokens) == 1 and len(uuids) == n and len(hosts) == 2)
    if data:
        check(len(groups) == 1, groups)
        if not job.startswith("old"):
            check(
                not metrics["sdk_missing_phases"] and not drops and not metrics["cupti_dropped"], metrics, drops
            )
            check(metrics["matched_kernel_tokens"] == len(operations), metrics)
            check(sum(errors.values()) == metrics["cuda_api_error"], errors, metrics)
    cases = []
    for seq in range(6):
        for op in ["AllReduce", "AllGather", "ReduceScatter"]:
            rows = [row for row in operations if row["op"] == op and row["seq"] == seq]
            actual = max(row["arrival_ns"] for row in rows)
            peers = [v["host_elapsed_ns"] for v in rows if not v["injected_ns"]]
            cases.append(
                dict(
                    seq=seq,
                    op=op,
                    late=[row["rank"] for row in rows if row["injected_ns"]],
                    latest_20ms=[v["rank"] for v in rows if actual - v["arrival_ns"] <= 20000000],
                    spread_ns=actual - min(v["arrival_ns"] for v in rows),
                    median_peer_host_ns=statistics.median(peers),
                )
            )
    return dict(
        job=job,
        world=n,
        comm=sorted(comm),
        groups=sorted(groups),
        hosts=sorted(hosts),
        gpus=len(uuids),
        rows=len(operations),
        measured_rows=sum(not v["warmup"] for v in operations),
        metrics=metrics,
        providers=kinds,
        stream_anomalies=drops,
        api_errors=errors,
        copies=copies,
        cases=cases,
        device_stall_ns=None,
        release_eligible=False,
    )


if __name__ == "__main__":
    for name in sys.argv[1:] or ["old16", "trace16", "recover16"]:
        doc = verify(name)
        path = Path(name + "-audit.json")
        if path.exists():
            check(json.loads(path.read_text()) == doc, name, "report mismatch")
        else:
            path.write_text(json.dumps(doc, indent=2))
        print(
            name,
            doc["comm"],
            doc["rows"],
            doc["metrics"],
            len(doc["stream_anomalies"]),
            [v["latest_20ms"] for v in doc["cases"] if v["late"]],
        )
