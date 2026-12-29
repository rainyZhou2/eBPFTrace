import base64
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import ssl
import subprocess
import tempfile
import time
import urllib.error
import urllib.request


def credentials(name):
    return {key: base64.b64decode(value).decode()
            for key, value in json.loads(Path(f"/keys/{name}.json").read_text()).items()}


def ready(port):
    for _ in range(150):
        try:
            with socket.create_connection(("127.0.0.1", port), 1):
                return
        except OSError:
            time.sleep(0.2)
    raise AssertionError(f"service unavailable on {port}")


def request(token, path, expected, body=None):
    req = urllib.request.Request("https://127.0.0.1:8080/api/v1/" + path,
                                 data=None if body is None else json.dumps(body).encode(),
                                 headers={"Authorization": "Bearer " + token,
                                          "Content-Type": "application/json",
                                          "Idempotency-Key": "fleet-test"})
    try:
        response = urllib.request.urlopen(req, context=context, timeout=8)
    except urllib.error.HTTPError as exc:
        response = exc
    with response:
        assert response.status == expected, (path, response.status, expected)
        return json.load(response)


def run_contract():
    first, second = credentials("one"), credentials("two")
    reader, writer = first["read-only-token"], first["read-write-token"]
    other, job = second["read-write-token"], first["job-id"]
    now = time.time_ns() - 1000000000
    command = dict(job_id=job, begin_ns=str(now-10000), end_ns=str(now),
                   target=dict(source_instance="fleet", sequence="1"))
    assert request(reader, "targets?job_id=" + job, 200)["read_only"]
    request(reader, "diagnoses", 403, command)
    request(other, "diagnoses", 403, command)
    item = request(writer, "diagnoses", 202, command)
    assert request(writer, "diagnoses", 202, command)["id"] == item["id"]
    path = "diagnoses/" + item["id"]
    request(reader, path, 200)
    for operation in ("/cancel", "/simulate"):
        request(reader, path+operation, 403, {})
    assert request(other, path, 404) == request(other, "diagnoses/absent", 404)
    request(other, path + "/cancel", 404, {})
    assert request("unlisted", path, 401) == request("unlisted", "diagnoses/absent", 401)
    request(writer, path + "/cancel", 200, {})


with tempfile.TemporaryDirectory() as directory:
    os.chdir(directory)
    etc = Path("/etc/etrace")
    for subdir in ("clickhouse", "scopes", "tls"):
        (etc / subdir).mkdir(parents=True, exist_ok=True)
    for index, name in enumerate(("one", "two")):
        (etc / "scopes" / f"{index}.yaml").symlink_to(f"/keys/{name}.yaml")
    (etc / "clickhouse/ca.crt").symlink_to("/keys/db.crt")
    ready(9440)
    storage = dict(driver="clickhouse", options=dict(
        addrs=["localhost:9440"], tls_ca_file="/keys/db.crt", username="$CLICKHOUSE_USER", password="$CLICKHOUSE_PASSWORD",
        causality_enabled=True, auto_migrate=True))
    migrate = ["/build/etrace", "migrate", "-config", "migrate.yaml"]
    wrong_host = dict(storage=dict(driver="clickhouse", options=dict(storage["options"], addrs=["127.0.0.1:9440"])))
    Path("migrate.yaml").write_text(json.dumps(wrong_host))
    assert subprocess.run(migrate, timeout=20).returncode == 1
    Path("migrate.yaml").write_bytes(Path("/keys/migrate.yaml").read_bytes())
    assert subprocess.run(migrate + ["-config-sha256", "0"*64], timeout=5).returncode == 1
    migrate.extend(["-config-sha256", hashlib.sha256(Path("migrate.yaml").read_bytes()).hexdigest()])
    wrong = dict(os.environ, CLICKHOUSE_PASSWORD="incorrect")
    assert subprocess.run(migrate, env=wrong, timeout=20).returncode == 1
    results = [json.loads(subprocess.check_output(migrate, timeout=30)) for _ in range(2)]
    assert results[0] == results[1] and results[0]["status"] == "succeeded"
    assert results[0]["statements"] > 0
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                    "-keyout", "key", "-out", "cert", "-days", "1", "-subj", "/CN=localhost",
                    "-addext", "subjectAltName=IP:127.0.0.1"], check=True, stderr=subprocess.DEVNULL)
    context = ssl.create_default_context(cafile="cert")
    for name, source in (("tls.crt", "cert"), ("ca.crt", "cert"), ("tls.key", "key")):
        (etc / "tls" / name).symlink_to(Path.cwd() / source)
    env = dict(os.environ, ETRACE_CAUSALITY_TENANT="default", ETRACE_QUERY_TOKEN=secrets.token_hex(24),
               ETRACE_QUERY_USER="query", ETRACE_QUERY_PASSWORD=secrets.token_hex(24))
    with subprocess.Popen(["/build/etrace", "query", "-config", "/keys/query.yaml"], env=env) as server:
        try:
            ready(8080)
            run_contract()
        finally:
            server.terminate()
            server.wait(timeout=10)
    assert server.returncode == 0
