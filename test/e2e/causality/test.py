"""Two agents, one tenant, a controlled collective, and a real ClickHouse backend."""
import json
import os
import ssl
import time
import urllib.request
import urllib.error

from etrace_flight_recorder import Collective, EventSender

context = ssl.create_default_context(cafile="/keys/ca.pem")
headers = {"Authorization": "Bearer " + os.environ["ETRACE_QUERY_TOKEN"],
           "Content-Type": "application/json", "Idempotency-Key": "rank-skew-1"}


def api(path, body=None, token=None):
    credentials = headers if not token else {**headers, "Authorization": "Bearer " + token}
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request("https://query:8080/api/v1/" + path, data, credentials)
    with urllib.request.urlopen(req, timeout=4, context=context) as r:
        return json.load(r)


def eventually(fn):
    end = time.monotonic() + 45
    error = None
    while time.monotonic() < end:
        try:
            value = fn()
            if value:
                return value
        except (OSError, urllib.error.HTTPError) as exc:
            error = str(exc)
        time.sleep(.4)
    raise RuntimeError(f"timeout waiting for {fn.__name__}, last error {error}")


def emit(rank, phase, t):
    op = Collective("g1", 1, 7, rank, (0, 1), "all_reduce", 32, "float32", 128)
    with EventSender(f"/sockets/a{rank}.sock", job_id="training-1",
                     clock_error_ns=1000) as sender:
        assert sender.emit(op, phase, t), sender.dropped


def ready():
    return all(os.path.exists(f"/sockets/a{i}.sock") for i in range(2))


eventually(ready)
if os.environ.get("ETRACE_SEND_OFFLINE") == "1":
    op = Collective("recovered", 1, 1, 1, (0, 1), "all_reduce", 32, "float32", 128)
    with EventSender("/sockets/a1.sock", job_id="training-1", clock_error_ns=1000000) as sender:
        captured = time.time_ns()
        assert sender.emit(op, "HOST_ARRIVAL", captured)
    with open("/sockets/offline_ns", "x", encoding="ascii") as stamp:
        stamp.write(str(captured))
    raise SystemExit(0)

if os.environ.get("ETRACE_FAILURES") == "1":
    with open("/sockets/offline_ns", encoding="ascii") as stamp:
        captured = int(stamp.read())

    def recovered():
        data = api(f"targets?job_id=training-1&begin_ns={captured-1}&end_ns={captured+1}")
        return [r for r in data["targets"]
                if r.get("group") == "recovered" and int(r["time_ns"]) == captured]

    assert len(eventually(recovered)) == 1
    print("PASS: persisted fact delivered after collector outage, agent crash and database restart")

base = time.time_ns() - 1_000_000_000
emit(0, "HOST_ARRIVAL", base)
emit(0, "DEVICE_READY", base+10_000_000)
emit(0, "TRANSFER", base+50_000_000)
start, end = str(base-1_000_000_000), str(base+500_000_000)


def transfer():
    targets = api(f"targets?job_id=training-1&begin_ns={start}&end_ns={end}")
    return next((t["event"] for t in targets["targets"] if t.get("phase") == "TRANSFER"), None)


request = dict(job_id="training-1", begin_ns=start, end_ns=end, target=eventually(transfer))
result = api("diagnoses", request)
assert api("diagnoses", request)["id"] == result["id"]
try:
    api("diagnoses", dict(request, begin_ns=str(int(start)-1)))
    raise AssertionError("reused idempotency key accepted a different window")
except urllib.error.HTTPError as conflict:
    assert conflict.code == 409
path = "diagnoses/" + result["id"]


reader = os.environ["ETRACE_READ_TOKEN"]
other = os.environ["ETRACE_OTHER_TOKEN"]
assert api(path, token=reader)["read_only"]
assert result["id"] in {d["id"] for d in api("diagnoses?job_id=training-1", token=reader)["items"]}
assert not api("diagnoses?job_id=training-2", token=other)["items"]
assert api(path + "/followups", token=reader)["children"] == []
assert api("targets?job_id=training-1", token=reader)["read_only"]
for route, payload, credential, expected in (
        (path + "/cancel", {}, reader, 403),
        (path + "/simulate", {}, reader, 403),
        ("diagnoses", request, other, 403),
        ("diagnoses?job_id=training-1", None, other, 403),
        ("diagnoses", dict(request, round=1), None, 400),
        ("targets?job_id=training-1", None, other, 403),
        ("capabilities?node=node-0", None, reader, 403),
        *((path + suffix, None, other, 404) for suffix in
          ("", "/followups", "/graph", "/critical-path", "/collectives")),
        (path + "/cancel", {}, other, 404)):
    try:
        api(route, payload, credential)
        raise AssertionError("unauthorized access to " + route)
    except urllib.error.HTTPError as exc:
        assert exc.code == expected, (exc, route)
print("PASS: job ownership and read-only enforcement on TLS APIs")


def published():
    report = api(path)
    if report["status"] != "QUEUED":
        return report


first = eventually(published)
assert first["status"] == "PARTIAL", first
def group(d):
    return next(c for c in d["collectives"] if c["group_uuid"] == "g1")


assert group(api(path + "/collectives"))["missing_ranks"] == [1]
if os.environ.get("ETRACE_HA") == "1":
    with open("/sockets/committed", "x", encoding="ascii") as marker:
        marker.write(first["graph_revision"])
    eventually(lambda: os.path.isfile("/sockets/replaced"))
emit(1, "HOST_ARRIVAL", base+40_000_000)
emit(1, "DEVICE_READY", base+45_000_000)


def arrived():
    d = api(path + "/collectives")
    c = group(d)
    if "device_ready_skew" in c and "host_arrival_skew" in c:
        return d


final = eventually(arrived)
assert int(final["graph_revision"]) > int(first["graph_revision"])
assert group(api(path + "/collectives?revision=" + first["graph_revision"]))["missing_ranks"] == [1]
c = group(final)
assert int(c["host_arrival_skew"]["lower_ns"]) == 39998000, c
assert int(c["device_ready_skew"]["upper_ns"]) == 35002000, c
assert not c["propagation"], "skew alone cannot prove a cross-rank wait"
assert api(path + "/graph?type=nodes&revision=" + first["graph_revision"])["nodes"]
scenario = dict(graph_revision=final["graph_revision"], interventions=[dict(event=request["target"], reduction_ns="1")])
simulation = api(path + "/simulate?calibrated=true", scenario)
assert simulation["status"] == "model_unvalidated" and simulation["benefit_ns"] is None, simulation
assert api(path + "/cancel", {})["status"] == "CANCELLED"
assert api(path)["status"] == "CANCELLED"
print("PASS: scoped TLS ingest, two ranks, partial -> late revision, skew, calibration guard, cancellation")


if os.environ.get("ETRACE_KERNEL") == "1":
    def latest():
        observations = api("capabilities?node=node-0&job_id=training-1", token=reader)["observations"]
        return max(observations, key=lambda item: int(item["event"]["sequence"]), default=None)

    def active(observation):
        return {p["name"] for p in observation["capabilities"]["sources"] if p["active"]}

    def wait_baseline():
        current = eventually(latest)
        sequence = int(current["event"]["sequence"])

        def restored():
            observation = latest()
            return (observation and int(observation["event"]["sequence"]) > sequence
                    and observation["capabilities"]["telemetry"]["policy_state"] == "BASELINE"
                    and active(observation) == {"sched_base"})

        eventually(restored)

    # Keep the first scenario's policy changes outside this diagnosis.
    scenario_begin = time.time_ns()
    wait_baseline()
    with open("/sockets/scheduler-ready", "x", encoding="ascii") as marker:
        marker.write("start")
    headers["Idempotency-Key"] = "scheduler-to-rank"
    # Freeze the target page before later scheduler events can displace the measured arrival.
    eventually(lambda: os.path.exists("/sockets/arrival"))
    with open("/sockets/arrival", encoding="ascii") as marker:
        arrival_end = int(marker.read())
    arrival_page = f"targets?job_id=training-1&begin_ns={scenario_begin}&end_ns={arrival_end}"

    def kernel_target():
        data = api(arrival_page)
        waits = [r for r in data["targets"] if r.get("relation") == "SCHED_WAKE"]
        arrivals = [r for r in data["targets"] if r.get("group") == "linux" and r.get("phase") == "HOST_ARRIVAL"]
        if waits:
            return next((t for t in arrivals if t["collective_sequence"] == "9"), None)

    target = eventually(kernel_target)
    eventually(lambda: any(t.get("group") == "linux" and t.get("phase") == "DEVICE_READY"
                           for t in api(arrival_page)["targets"]))
    peer = Collective("linux", 1, int(target["collective_sequence"]), 1, (0, 1),
                      "all_reduce", 32, "float32", 128)
    with EventSender("/sockets/a1.sock", job_id="training-1", clock_error_ns=1000000) as sender:
        assert sender.emit(peer, "HOST_ARRIVAL")
        time.sleep(.01)
        assert sender.emit(peer, "TRANSFER", transfer_id="step9")

    def receiver():
        rows = api("targets?job_id=training-1")["targets"]
        return next((r["event"] for r in rows if r.get("group") == "linux"
                     and r.get("rank") == 1 and r.get("phase") == "TRANSFER"), None)

    destination = eventually(receiver)
    end = time.time_ns()
    def scheduler_advanced():
        rows = api(f"targets?job_id=training-1&begin_ns={end}")["targets"]
        return any(r["host"] == "node-0" and r.get("relation") == "SCHED_WAKE" for r in rows)

    eventually(scheduler_advanced)
    req = dict(job_id="training-1", begin_ns=str(scenario_begin), end_ns=str(end), target=target["event"])
    path = "diagnoses/" + api("diagnoses", req)["id"]
    report = eventually(published)
    rev = report["graph_revision"]
    graph = api(path + "/graph?type=edges&limit=500&revision=" + rev)
    links = [e for e in graph["edges"] if e["grade"] == "SEMANTIC"]
    assert any(e["relation"] == "THREAD_ORDER" and e["dependent"] == target["event"] for e in links), (target, report, graph["edges"][:4])
    assert any(e["relation"] == "SCHED_WAKE" for e in links), (report, links[:5])
    collectives = api(path + "/collectives?revision=" + rev)["collectives"]
    assert any(c["group_uuid"] == "linux" and c["sequence"] == target["collective_sequence"]
               and "host_arrival_skew" in c for c in collectives), collectives[:3]
    plan = report["suggested_probe_plan"]

    def plan_enabled():
        observation = latest()
        return (observation["capabilities"]["telemetry"]["policy_state"] == "TARGETED"
                and set(plan["sources"]) <= active(observation))

    assert set(plan["sources"]) <= {"block_io", "vm_reclaim", "cgroup_quota", "pthread_lock", "futex_sync"}
    assert plan["sources"]
    eventually(plan_enabled)
    children = eventually(lambda: api(path + "/followups", token=reader)["children"])
    assert len(children) == 1 and children[0]["round"] == 1, children
    child = "diagnoses/" + children[0]["id"]
    def followup():
        item = api(child, token=reader)
        return item if int(item["graph_revision"]) > 0 else None
    observed = eventually(followup)
    assert observed["parent_id"] == path.split("/")[-1] and observed["target"] != target["event"]
    caps = api("capabilities?node=node-0&job_id=training-1", token=reader)
    assert any(o["capabilities"]["telemetry"]["clock_source"] for o in caps["observations"])
    assert api(path + "/cancel", {})["status"] == "CANCELLED"
    assert api(child)["status"] == "CANCELLED"
    print("PASS: fresh wait under probe plan created a scoped followup and inherited cancellation")
    wait_baseline()
    print("PASS: plan applied by the Linux agent and reverted on cancellation")
    print("PASS: eBPF sleep/wake -> same-thread SDK arrival -> rank skew in the published graph")

    headers["Idempotency-Key"] = "receiver"
    path = "diagnoses/" + api("diagnoses", dict(req, target=destination))["id"]
    receiver_report = eventually(published)
    rev = receiver_report["graph_revision"]
    received = api(path + "/collectives?revision=" + rev)["collectives"]
    assert any(c["group_uuid"] == "linux" and len(c["propagation"]) == 1 for c in received), received[:2]
    graph = api(path + "/graph?type=edges&limit=500&revision=" + rev)
    relations = {e["relation"] for e in graph["edges"] if e["grade"] == "SEMANTIC"}
    assert {"COLLECTIVE_PHASE", "THREAD_ORDER", "SCHED_WAKE"} <= relations, (relations, receiver_report)
    assert receiver_report["root_candidates"] and int(receiver_report["thread_blocked_ns"]) > 0, receiver_report
    assert receiver_report["peer_gpu_impact_ns"] is None
    print("PASS: remote transfer target -> protocol binding -> Linux root, no invented GPU impact")
    assert api(path + "/cancel", {})["status"] == "CANCELLED"

    wait_baseline()
    with EventSender("/sockets/a0.sock", job_id="training-1", clock_error_ns=1000000) as sender:
        started = time.time_ns()
        time.sleep(.015)
        assert sender.emit_latency("TTFT", started, time.time_ns())

    def triggered():
        items = api("diagnoses?job_id=training-1", token=reader)["items"]
        return next((row for row in items if row["automatic"]), None)

    automatic = eventually(triggered)
    path = "diagnoses/" + automatic["id"]
    report = eventually(published)
    assert report["round"] == 0 and report["peer_gpu_impact_ns"] is None
    nodes = api(path + "/graph?type=nodes&revision=" + report["graph_revision"])["nodes"]
    assert any(n["kind"] == "TTFT" and n["event"] == report["target"] for n in nodes), nodes[:1]
    print("PASS: local TTFT threshold -> durable job -> read-only discovery of automatic diagnosis")
