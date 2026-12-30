"""Transport for isolated Compose scale tests."""
import json
import os
import ssl
import time
import urllib.error
import urllib.request
import uuid


tls = ssl.create_default_context(cafile="/keys/ca.pem")


def read(request):
    with urllib.request.urlopen(request, context=tls, timeout=6) as response:
        return response.read(8 << 20).decode()


def api(path, body=None):
    headers = {"Authorization": "Bearer " + os.environ["ETRACE_QUERY_TOKEN"],
               "Content-Type": "application/json", "Idempotency-Key": uuid.uuid4().hex}
    payload = json.dumps(body).encode() if body else None
    return json.loads(read(urllib.request.Request("https://query:8080/api/v1/" + path, payload, headers)))


def until(probe, interval=.05):
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        result = probe()
        if result:
            return result
        time.sleep(interval)
    raise TimeoutError(probe.__name__)


def metrics(service, port):
    data = read(f"http://{service}:{port}/metrics")
    return {line.split()[0]: float(line.split()[1]) for line in data.splitlines()
            if line.startswith("etrace_") and len(line.split()) == 2 and "{" not in line}


def ready():
    try:
        return metrics("worker", 9434) and all(metrics(f"agent{i}", 9431) for i in range(2))
    except urllib.error.URLError as error:
        if not isinstance(error.reason, ConnectionRefusedError):
            raise
        return False


def query_storage(sql):
    req = urllib.request.Request("http://clickhouse:8123/", sql.encode(),
                                 {"X-ClickHouse-User": "etrace",
                                  "X-ClickHouse-Key": os.environ["CLICKHOUSE_PASSWORD"]})
    return read(req)


def verify_input(job, begin, end, cutoff, expected, accepted):
    if job not in ("training-1", "training-2"):
        raise ValueError("unexpected scale job")
    sql = ("SELECT uniqExactIf(tuple(source,sequence),capability=0), "
           "uniqExactIf(tuple(source,sequence),capability=1) FROM etrace.causality_events_v1 "
           f"WHERE tenant='isolated' AND job='{job}' AND normalized=1 "
           f"AND event_time >= {begin} AND event_time < {end} AND received_ns <= {cutoff}")
    facts, snapshots = map(int, query_storage(sql).split())
    if facts != expected or facts + snapshots != accepted:
        raise ValueError("normalized input at cutoff disagrees with the measured workload or coverage")
    return snapshots
