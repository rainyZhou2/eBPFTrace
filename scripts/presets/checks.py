import html
import http.client
import json
import os
import re
import socket
import ssl
import stat
import subprocess
import tempfile
from pathlib import Path
from urllib.parse import urlsplit


class Failure(Exception):
    pass


def require(condition, message):
    if not condition:
        raise Failure(message)


def setting(name):
    value = os.environ.get(name, "")
    require(value and len(value) <= 4096 and all(32 < ord(c) < 127 for c in value), f"Check {name}")
    return value


def read_local(path):
    fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        entry = os.fstat(fd)
        require(stat.S_ISREG(entry.st_mode) and entry.st_uid in (0, os.geteuid()) and
                not entry.st_mode & 0o022 and 0 < entry.st_size <= 1 << 20, "Unsafe or oversized file")
        data = stream.read(entry.st_size + 1)
        require(len(data) == entry.st_size, "File changed while reading")
    return json.loads(data)


def check_socket(path, profile):
    parent, entry = path.parent.lstat(), path.lstat()
    require(stat.S_ISDIR(parent.st_mode) and parent.st_uid == os.geteuid() and not parent.st_mode & 0o022,
            "Expected an Agent-owned socket directory without group or public write access")
    require(stat.S_ISSOCK(entry.st_mode) and entry.st_uid == os.geteuid() and not entry.st_mode & 0o007,
            "Check the SDK socket type, owner and access mode")
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as client:
        client.settimeout(2)
        client.connect(str(path))
    doc = read_local(str(path) + ".capabilities")
    tags = doc.get("payload_tags") if isinstance(doc, dict) else None
    require(isinstance(tags, list) and len(tags) <= 64 and all(type(tag) is int for tag in tags) and
            set(profile.tags).issubset(tags) and
            all(type(doc.get(key)) is int and doc[key] == 1 for key in ("contract_revision", "stream_receipts")),
            "SDK protocol mismatch. Verify Agent and Collector versions and advertised payload tags")


def check_clock(metrics):
    values = re.findall(r"^etrace_agent_clock_synced\s+(\S+)", metrics, re.MULTILINE)
    require(len(values) == 1 and float(values[0]) == 1, "Agent cannot verify kernel time. Check NTP or PTP")


def gpu_device():
    require(any(stat.S_ISCHR(p.stat().st_mode) and os.access(p, os.R_OK | os.W_OK)
                for p in Path("/dev").glob("nvidia[0-9]*")), "GPU unavailable. Check devices and permissions")


def mapped_library(pid, name):
    with Path(f"/proc/{pid}/maps").open("rb") as stream:
        data = stream.read(8 << 20)
    require(re.search(rb"/" + re.escape(name.encode()) + rb"\.so(?:\.[0-9.]+)?$", data, re.MULTILINE),
            f"{name} not mapped in target. Check adapter loading and runtime compatibility")


def doctor_probe():
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "probe.html"
        command = [os.environ.get("ETRACE_BINARY", "etrace"), "doctor", "-pid", str(os.getpid()),
                   "-duration", "1s", "-o", str(path)]
        result = subprocess.run(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30)
        require(result.returncode == 0 and path.is_file(),
                "Doctor could not capture the check process. Verify BPF permissions, kernel support and memory limits")
        with path.open("rb") as report:
            require(report.read(15) == b"<!DOCTYPE html>", "Doctor did not write a valid HTML report")


def native(role, config, flag):
    result = subprocess.run([os.environ.get("ETRACE_BINARY", "etrace"), role, "-config", str(config), flag],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30)
    if flag == "-check-storage":
        require(result.returncode == 0, "ClickHouse unavailable or schema incomplete. Verify TLS, SELECT and migration")
    else:
        require(result.returncode == 0, f"Invalid {role} configuration. Check environment and run -check-config")


def exchange(connection, path, headers=None, data=None, expected=200, limit=2 << 20):
    try:
        connection.request("GET" if data is None else "POST", path, body=data, headers=headers or {})
        response = connection.getresponse()
        require(response.status == expected, f"Expected HTTP {expected}, received {response.status}")
        result = response.read(limit + 1)
        require(len(result) <= limit, "Response exceeds smoke check budget")
        return result
    finally:
        connection.close()


def local_admin(port, path="/readyz"):
    return exchange(http.client.HTTPConnection("127.0.0.1", port, timeout=3), path).decode()


def endpoint(url):
    parts = urlsplit(url)
    require(parts.scheme == "https" and parts.hostname and not parts.username and not parts.password and
            parts.path in ("", "/") and not parts.query and not parts.fragment and parts.port != 0,
            "Expected an HTTPS endpoint without credentials or a path")
    return parts.hostname, parts.port or 443


class SecureAPI:
    def __init__(self, url, ca):
        self.host, self.port = endpoint(url)
        self.context = ssl.create_default_context(cafile=str(ca))

    def request(self, path, token="", data=None, expected=200, key=None, timeout=5):
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = "Bearer " + token
        if key:
            headers["Idempotency-Key"] = key
        payload = json.dumps(data).encode() if data is not None else None
        conn = http.client.HTTPSConnection(self.host, self.port, context=self.context, timeout=timeout)
        raw = exchange(conn, path, headers, payload, expected)
        if expected >= 400:
            return None
        result = json.loads(raw)
        require(isinstance(result, dict), "Expected JSON object")
        return result


def collector_tls():
    target = setting("ETRACE_COLLECTOR").removeprefix("dns:///")
    host, port = endpoint("https://" + target)
    context = ssl.create_default_context(cafile="/keys/ca.pem")
    context.set_alpn_protocols(["h2"])
    with socket.create_connection((host, port), timeout=4) as stream:
        with context.wrap_socket(stream, server_hostname=host) as session:
            require(session.selected_alpn_protocol() == "h2", "Collector TLS did not negotiate HTTP/2")


def lease_access():
    host = setting("KUBERNETES_SERVICE_HOST")
    if ":" in host and not host.startswith("["):
        host = "[" + host + "]"
    port = os.getenv("KUBERNETES_SERVICE_PORT") or "443"
    root = Path("/var/run/secrets/kubernetes.io/serviceaccount")
    api = SecureAPI(f"https://{host}:{port}", root / "ca.crt")
    token = (root / "token").read_text().strip()
    ns = (root / "namespace").read_text().strip()
    require(token and ns, "Missing service account identity")
    for verb in ("get", "create", "update"):
        attributes = dict(namespace=ns, verb=verb, group="coordination.k8s.io", resource="leases")
        body = dict(apiVersion="authorization.k8s.io/v1", kind="SelfSubjectAccessReview",
                    spec=dict(resourceAttributes=attributes))
        status = api.request("/apis/authorization.k8s.io/v1/selfsubjectaccessreviews", token,
                             body, expected=201)["status"]
        require(status.get("allowed") is True and not status.get("denied") and not status.get("evaluationError"),
                f"Lease {verb} denied. Check the service account RoleBinding")


def render_result(rows):
    def cell(value):
        return "<td>" + html.escape(str(value)) + "</td>"
    table = "".join('<tr class="' + row["status"] + '">' +
                    "".join(cell(row[k]) for k in ("check", "status", "detail")) + "</tr>" for row in rows)
    return ('<!doctype html><html lang="en"><meta charset="utf-8"><title>eTrace installation</title>'
            '<style>body{font:16px system-ui;margin:4% auto;width:90%;max-width:64rem}'
            'table{width:100%;text-align:left;border-collapse:collapse}td,th{padding:.75rem;border-bottom:1px solid #ddd}'
            '.FAIL{color:#9d271a;background:#fff4ef}.OK td:nth-child(2){color:#006945}</style>'
            '<h1>eTrace installation</h1><table><tr><th>Check</th><th>Result</th><th>Details</th></tr>'
            + table + '</table></html>')
