"""Read a bounded, read-only SDK capture. Never unpack archive paths to disk."""

import hashlib
import json
import re
import tarfile
from pathlib import Path

MAX_STREAM = 64 * 1024 * 1024
MAX_TOTAL = 256 * 1024 * 1024


def require(condition, message):
    if not condition:
        raise ValueError(message)


def encode(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False).encode()


def save(path, value):
    with path.open("x") as file:
        json.dump(value, file, indent=2, sort_keys=True, allow_nan=False)
        file.write("\n")


def identity(event):
    return event["id"]["source_instance"], int(event["id"]["sequence"])


def capture(directory: Path, job: str):
    require(re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", job), "invalid job")
    archives = sorted(directory.glob(job + "-[0-9].tgz"))
    require(2 <= len(archives) <= 8, "expected 2-8 hosts")
    sources = {}
    digests = {}
    size = 0
    hosts = set()
    ids = set()
    for archive in archives:
        require(not archive.is_symlink() and archive.is_file(), "invalid archive")
        rank_host = set()
        with tarfile.open(archive, "r|gz") as entries:
            for entry in entries:
                match = re.fullmatch(job + r"/([0-9]{1,3})/events.jsonl", entry.name)
                if not match:
                    continue
                size += entry.size
                require(
                    entry.isfile()
                    and not entry.issparse()
                    and 0 < entry.size <= MAX_STREAM
                    and size <= MAX_TOTAL,
                    "bad event stream type or size",
                )
                rank = int(match[1])
                require(rank not in sources, "duplicate rank")
                with entries.extractfile(entry) as file:
                    data = file.read()
                digests[entry.name] = hashlib.sha256(data).hexdigest()
                events = [json.loads(line) for line in data.splitlines()]
                require(events, "empty rank")
                for event in events:
                    host = event["host_id"]
                    require(re.fullmatch(r"[a-zA-Z0-9._-]{1,128}", host), "invalid host")
                    rank_host.add(host)
                    require(event["job_id"] == job, "wrong job")
                    require(event["provider"] in ("etrace-nccl", "etrace-cupti"), "unexpected provider")
                    require(identity(event) not in ids, "duplicate event identity")
                    ids.add(identity(event))
                    if "collective" in event:
                        require(event["collective"]["rank"] == rank, "inconsistent rank")
                sources[rank] = events
        require(len(rank_host) == 1 and not hosts.intersection(rank_host), "host ownership")
        hosts.update(rank_host)
    require(sorted(sources) == list(range(len(sources))), "incomplete ranks")
    require(
        all(
            event["collective"]["members"] == sorted(sources)
            for events in sources.values()
            for event in events
            if "collective" in event
        ),
        "inconsistent communicator membership",
    )
    return sources, dict(
        job=job, files_sha256=digests, hosts=len(hosts), ranks=len(sources), events=len(ids), bytes=size
    )


def targets(events):
    result = {}
    for event in events:
        c = event.get("collective", {})
        if c.get("phase") != "DEVICE_COMPLETE" or not c["sequence"]:
            continue
        key = (c["operation"]["name"], c["sequence"])
        require(re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", key[0]) and 0 < key[1] <= 1000000, "invalid operation")
        require(key not in result, "ambiguous target")
        result[key] = event
    require(result, "no measured collectives")
    require(len(result) <= 64, "too many targets")
    return result
