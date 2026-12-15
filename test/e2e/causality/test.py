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


def api(path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request("https://query:8080/api/v1/" + path, data, headers)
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
        assert sender.emit(op, "HOST_ARRIVAL")
    raise SystemExit(0)

if os.environ.get("ETRACE_FAILURES") == "1":
    def recovered():
        data = api("targets?job_id=training-1")
        return [r for r in data["targets"] if r.get("group") == "recovered"]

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
    headers["Idempotency-Key"] = "scheduler-to-rank"
    # Join an arrival emitted by the process that was actually scheduled.
    def kernel_target():
        data = api("targets?job_id=training-1")
        waits = [r for r in data["targets"] if r.get("relation") == "SCHED_WAKE"]
        arrivals = [r for r in data["targets"] if r.get("group") == "linux" and r.get("phase") == "HOST_ARRIVAL"]
        if waits and any(t["collective_sequence"] == "9" for t in arrivals):
            return arrivals[0]

    target = eventually(kernel_target)
    eventually(lambda: any(t.get("group") == "linux" and t.get("phase") == "DEVICE_READY"
                           for t in api("targets?job_id=training-1")["targets"]))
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
    req = dict(job_id="training-1", begin_ns=str(end - 60_000_000_000), end_ns=str(end), target=target["event"])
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

    def active():
        snapshots = api("capabilities?node=node-0")["observations"]
        last = max(snapshots, key=lambda s: int(s["event"]["sequence"]))
        return {s["name"] for s in last["capabilities"]["sources"] if s["active"]}

    assert set(plan["sources"]) <= {"block_io", "vm_reclaim", "cgroup_quota", "pthread_lock", "futex_sync"}
    assert plan["sources"]
    eventually(lambda: set(plan["sources"]) <= active())
    assert api(path + "/cancel", {})["status"] == "CANCELLED"
    eventually(lambda: active() == {"sched_base"})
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
