"""Independent checks of persisted identities in an ephemeral, network-isolated ClickHouse."""

import base64
from collections import Counter
import hashlib
import json
import os
import urllib.request

from inputs import identity, require, save


FIELDS = {"cuda_api_result", "cuda_memcpy_kind", "cuda_memcpy_bytes"}


def tags(resources):
    return {
        r["kind"]: base64.b64decode(r["opaque_id"], validate=True) for r in resources if r["kind"] in FIELDS
    }


def field_targets(events):
    chosen = {}
    for event in events:
        attrs = tags(event.get("resources", []))
        for kind in ("cuda_api_result", "cuda_memcpy_kind"):
            if kind in attrs:
                chosen.setdefault((kind, attrs[kind]), event)
    require(0 < len(chosen) <= 32, "no fields or too many field variants")
    return list(chosen.values())


def verify_storage(sources, folder, *, identities_only=False):
    # This private database receives exactly one capture. No SQL comes from the capture.
    sql = b"SELECT source, sequence, base64Encode(data) AS payload FROM etrace.causality_events_v1 FORMAT JSONEachRow"
    headers = {"X-ClickHouse-User": "etrace", "X-ClickHouse-Key": os.environ["CLICKHOUSE_PASSWORD"]}
    client = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    request = urllib.request.Request("http://127.0.0.1:8123/", sql, headers)
    pending = {
        identity(event): tags(event.get("resources", [])) for events in sources.values() for event in events
    }
    count = len(pending)
    fields = Counter()
    with client.open(request, timeout=20) as stream, (folder / "storage.jsonl").open("x") as out:
        while line := stream.readline(256 * 1024):
            row = json.loads(line)
            key = row["source"], int(row["sequence"])
            require(key in pending, "unexpected or duplicate persisted id")
            attrs = pending.pop(key)
            blob = base64.b64decode(row["payload"], validate=True)
            for kind, value in attrs.items():
                # Identity.kind and opaque_id are adjacent length-delimited fields 1 and 2.
                require(0 < len(value) < 128, "unexpected resource value length")
                marker = bytes((10, len(kind))) + kind.encode() + bytes((18, len(value))) + value
                require(blob.count(marker) == 1, "resource bytes changed or absent")
                fields[kind] += 1
            require(blob, "empty persisted payload")
            if attrs or identities_only:
                row = dict(
                    source=key[0],
                    sequence=key[1],
                    fields={k: v.decode() for k, v in attrs.items()},
                    stored_sha256=hashlib.sha256(blob).hexdigest(),
                )
                out.write(json.dumps(row, sort_keys=True) + "\n")
    require(not pending and (identities_only or fields.keys() == FIELDS), "missing persisted event or field")
    save(folder / "storage.json", dict(status="PASS", events=count, fields=fields, sql=sql.decode()))
