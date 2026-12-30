"""Two agents, one tenant, a controlled collective, and a real ClickHouse backend."""
import base64
import json
import multiprocessing
import os
import socket
import ssl
import tempfile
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


def emit(rank, phase, t, group_id="g1", epoch=1, error=1000):
    op = Collective(group_id, epoch, 7, rank, (0, 1), "all_reduce", 32, "float32", 128)
    with EventSender(f"/sockets/a{rank}.sock", job_id="training-1",
                     clock_error_ns=error) as sender:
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
    print("PASS: persisted fact delivered after collector outage, agent crash and database restart",
          "capture_to_query_ms", (time.time_ns() - captured) // 1_000_000)

base = time.time_ns() - 1_000_000_000
survivor_start = time.monotonic_ns()
emit(0, "DEVICE_READY", base+10_000_000)
if os.environ.get("ETRACE_KERNEL") == "1":
    emit(1, "HOST_ARRIVAL", base+1_000_000, group_id="parallel")
    emit(1, "HOST_ARRIVAL", base+2_000_000, epoch=2)
emit(0, "HOST_ARRIVAL", base)
emit(0, "TRANSFER", base+50_000_000)
start, end = str(base-1_000_000_000), str(base+500_000_000)


def transfer():
    targets = api(f"targets?job_id=training-1&begin_ns={start}&end_ns={end}")
    return next((t["event"] for t in targets["targets"] if t.get("phase") == "TRANSFER"), None)


request = dict(job_id="training-1", begin_ns=start, end_ns=end, target=eventually(transfer))
if os.environ.get("ETRACE_FAILURES") == "1":
    elapsed_ms = (time.monotonic_ns() - survivor_start) // 1_000_000
    assert elapsed_ms < 45_000, elapsed_ms
    assert len(recovered()) == 1
    print("PASS: surviving Agent published a new transfer", "emit_to_query_ms", elapsed_ms)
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
assert api("site-route?job_id=training-1", token=reader) == {
    "job_id": "training-1", "cluster_uid": "west", "routing_epoch": "12", "query_origin": "https://query:8080"}
assert result["id"] in {d["id"] for d in api("diagnoses?job_id=training-1", token=reader)["items"]}
assert not api("diagnoses?job_id=training-2", token=other)["items"]
assert api(path + "/followups", token=reader)["children"] == []
assert api("targets?job_id=training-1", token=reader)["read_only"]
for route, payload, credential, expected in (
        ("site-route?job_id=training-1", None, other, 404),
        ("site-route?job_id=training-1&job_id=training-2", None, reader, 400),
        ("site-route?job_id=training-1&routing_epoch=11", None, reader, 409),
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
page = path + "/graph?revision=1&limit=1&snapshot_ref="
assert api(page + first["snapshot_ref"], token=reader)["snapshot_ref"] == first["snapshot_ref"]
try:
    api(page + "0" * 64, token=reader)
    raise AssertionError("stale snapshot accepted")
except urllib.error.HTTPError as exc:
    assert exc.code == 409
def group(d):
    return next(c for c in d["collectives"] if c["group_uuid"] == "g1" and
                c["membership_epoch"] == "1" and c["sequence"] == "7")


assert group(api(path + "/collectives"))["missing_ranks"] == [1]
if os.environ.get("ETRACE_HA") == "1":
    with open("/sockets/committed", "x", encoding="ascii") as marker:
        marker.write(first["graph_revision"])
    eventually(lambda: os.path.isfile("/sockets/replaced"))
late_start = time.monotonic_ns()
emit(1, "HOST_ARRIVAL", base+40_000_000)
emit(1, "DEVICE_READY", base+45_000_000)

if os.environ.get("ETRACE_HA") == "1":
    def late_visible():
        rows = api(f"targets?job_id=training-1&begin_ns={start}&end_ns={end}")["targets"]
        return any(r.get("phase") == "DEVICE_READY" and r.get("rank") == 1 for r in rows)

    eventually(late_visible)
    def poll_pending():
        with urllib.request.urlopen("http://replacement:9434/metrics", timeout=3) as response:
            return next((int(float(line.split()[1])) for line in response.read().decode().splitlines()
                         if line.startswith("etrace_worker_pending ")), 0)

    peak_pending = eventually(poll_pending)
    for _ in range(3):
        time.sleep(.6)
        assert api(path)["graph_revision"] == first["graph_revision"]
        peak_pending = max(peak_pending, poll_pending())
    recovery_start = time.monotonic_ns()
    with open("/sockets/pending", "x", encoding="ascii") as marker:
        marker.write(result["id"])


def arrived():
    d = api(path + "/collectives")
    c = group(d)
    if "device_ready_skew" in c and "host_arrival_skew" in c:
        return d


def late_phases():
    rows = api(f"targets?job_id=training-1&begin_ns={start}&end_ns={end}")["targets"]
    return sorted((r["phase"], int(r["time_ns"]) - base) for r in rows
                  if r.get("rank") == 1 and r.get("group") == "g1")


try:
    final = eventually(arrived)
except RuntimeError:
    latest = api(path + "/collectives")
    state = group(latest)
    print(json.dumps(dict(fault="late_revision_timeout", phases=late_phases(),
                          revision=latest["graph_revision"], missing=state.get("missing_ranks"),
                          conflict=state.get("descriptor_conflict"), reported=len(state["phases"]),
                          gaps=[gap.get("reason") for gap in api(path).get("gaps", [])])))
    raise
if os.environ.get("ETRACE_FAILURES") == "1":
    assert late_phases() == [("DEVICE_READY", 45_000_000), ("HOST_ARRIVAL", 40_000_000)]
    print("PASS: late rank present at source and in the new revision",
          "emit_to_revision_ms", (time.monotonic_ns() - late_start) // 1_000_000)
assert int(final["graph_revision"]) > int(first["graph_revision"])
if os.environ.get("ETRACE_HA") == "1":
    print(json.dumps(dict(fault="lease_disconnect", diagnosis_id=result["id"], revision=final["graph_revision"],
                          peak_pending_batch=peak_pending, recovery_ns=time.monotonic_ns()-recovery_start)))
    with open("/sockets/revised", "x", encoding="ascii") as marker:
        marker.write(final["graph_revision"])
    eventually(lambda: os.path.isfile("/sockets/resumed"))
    time.sleep(2)
    assert api(path + "/collectives") == final
    assert api(path + "?revision=" + first["graph_revision"]) == first
assert group(api(path + "/collectives?revision=" + first["graph_revision"]))["missing_ranks"] == [1]
c = group(final)
assert int(c["host_arrival_skew"]["lower_ns"]) == 39998000, c
assert int(c["device_ready_skew"]["upper_ns"]) == 35002000, c
assert len(c["phases"]) == 5 and not c["descriptor_conflict"], c
assert not c["propagation"], "skew alone cannot prove a cross-rank wait"
assert api(path + "/graph?type=nodes&revision=" + first["graph_revision"])["nodes"]
assert first["metric_semantics_version"] == 2 and len(first["snapshot_ref"]) == 64
for endpoint in ("claims", "coverage", "plans"):
    detail = api(path + "/" + endpoint + "?revision=" + first["graph_revision"], token=reader)
    assert detail["graph_revision"] == first["graph_revision"], detail
scenario = dict(graph_revision=final["graph_revision"], interventions=[dict(event=request["target"], reduction_ns="1")])
simulation = api(path + "/simulate?calibrated=true", scenario)
assert simulation["status"] == "model_unvalidated" and simulation["benefit_ns"] is None, simulation
impact = dict(resource=dict(kind="collective_group", scope="training-1", generation="1",
                            opaque_id=base64.b64encode(b"g1").decode("ascii")),
              job_ids=["training-1"], begin_ns=start, end_ns=end,
              direction="downstream", include_exposures=True, max_targets=1)
impact_path = "impacts/" + api("impacts", impact)["impact_id"]


def impact_ready():
    page = api(impact_path)
    return page if page["status"] in ("COMPLETE", "PARTIAL") else None


page = eventually(impact_ready)
assert len(page["targets"]) == 1 and page["targets"][0]["strongest_claim"] == "L0", page
assert page["next_cursor"] and page["input_cutoff_ns"], page
second = api(impact_path+"?cursor="+page["next_cursor"])
assert second["targets"][0]["target"] != page["targets"][0]["target"]
assert second["input_cutoff_ns"] == page["input_cutoff_ns"]
assert second["index_status"] == page["index_status"]
assert page["index_status"]["processed_until_ns"] == page["input_cutoff_ns"]
for route, body, token, code in [
        ("impacts", impact, reader, 403), ("impacts", impact, other, 403),
        (impact_path, None, other, 404), (impact_path+"?cursor="+"a"*64, None, None, 400),
        ("impacts", dict(impact, job_ids=["training-1", "training-2"]), None, 403),
        ("impacts", dict(impact, input_cutoff_ns="1"), None, 400),
        ("impacts", dict(impact, index_status={"used_fallback": True}), None, 400),
        ("diagnoses", dict(request, impact={"resource":impact["resource"]}), None, 400)]:
    try:
        api(route, body, token)
        raise AssertionError("impact authorization or validation bypass")
    except urllib.error.HTTPError as exc:
        assert exc.code == code, (exc, route)
print("PASS: resource exposure, immutable cursor and scoped authorization")
assert api(path + "/cancel", {})["status"] == "CANCELLED"
assert api(path)["status"] == "CANCELLED"
if os.environ.get("ETRACE_HA") == "1":
    emit(1, "TRANSFER", base+60_000_000)
    eventually(lambda: any(r.get("phase") == "TRANSFER" and r.get("rank") == 1
                           for r in api(f"targets?job_id=training-1&begin_ns={start}&end_ns={end}")["targets"]))
    time.sleep(2)
    assert api(path)["status"] == "CANCELLED"
    assert api(path + "/followups")["children"] == []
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
    ready_event = eventually(lambda: next((t["event"] for t in api(arrival_page)["targets"]
                                         if t.get("group") == "linux" and t.get("phase") == "DEVICE_READY"
                                         and t["collective_sequence"] == "9" and t["rank"] == 0), None))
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
    def plan_published():
        current = published()
        if current and current.get("suggested_probe_plan"):
            return current

    report = eventually(plan_published)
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

    assert set(plan["sources"]) <= {"block_io", "sched_detail", "cgroup_quota", "pthread_lock", "futex_sync"}
    if "cgroup_quota" in plan["sources"]:
        assert "sched_detail" in plan["sources"]
    assert plan["sources"]
    eventually(plan_enabled)

    def applied_receipt():
        latest_revision = int(api(path)["graph_revision"])
        for revision in range(latest_revision, max(0, latest_revision - 4), -1):
            receipts = api(path + "/plans?revision=" + str(revision), token=reader)["outcomes"]
            for receipt in receipts:
                if receipt["state"] == "APPLIED":
                    assert receipt["host"] == "node-0" and receipt["revision"] == str(revision)
                    assert receipt["active_probes"] and len(receipt["plan_id"]) == 64
                    return receipt
        return None

    applied = eventually(applied_receipt)
    print("PASS: scoped plan outcome bound to applied probes and immutable revision")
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
    def revoked():
        outcomes = api(path + "/plans?revision=" + applied["revision"], token=reader)["outcomes"]
        states = {r["state"] for r in outcomes if r["plan_id"] == applied["plan_id"]}
        return {"ACCEPTED", "APPLIED", "REVOKED"} <= states
    eventually(revoked)
    print("PASS: plan applied, withdrawn and audited on the pinned revision after cancellation")
    print("PASS: eBPF sleep/wake -> same-thread SDK arrival -> rank skew in the published graph")

    headers["Idempotency-Key"] = "receiver"
    path = "diagnoses/" + api("diagnoses", dict(req, target=destination))["id"]
    receiver_report = eventually(published)
    rev = receiver_report["graph_revision"]
    received = api(path + "/collectives?revision=" + rev)["collectives"]
    summary = next(c for c in received if c["group_uuid"] == "linux" and
                   c["sequence"] == "9" and c["membership_epoch"] == "1")
    propagation, = summary["propagation"]
    assert propagation["prerequisite"] == ready_event and propagation["dependent"] == destination, propagation
    assert propagation["grade"] == "SEMANTIC" and propagation["relation"] == "COLLECTIVE_PHASE"
    graph = api(path + "/graph?type=edges&limit=500&revision=" + rev)
    relations = {e["relation"] for e in graph["edges"] if e["grade"] == "SEMANTIC"}
    assert {"COLLECTIVE_PHASE", "THREAD_ORDER", "SCHED_WAKE"} <= relations, (relations, receiver_report)
    assert receiver_report["root_candidates"] and int(receiver_report["thread_blocked_ns"]) > 0, receiver_report
    assert receiver_report["peer_gpu_impact_ns"] is None
    with open("/sockets/controller.json", encoding="ascii") as marker:
        truth = json.load(marker)
    assert truth["direction"] == "0->1" and truth["request"] == "linux:1:9"
    nodes = api(path + "/graph?type=nodes&limit=500&revision=" + rev)["nodes"]
    first_cause = receiver_report["ranked_causes"][0]
    assert first_cause["event"] == receiver_report["root_candidates"][0] and first_cause["grade"] == "SEMANTIC"
    root = next(node for node in nodes if node["event"] == first_cause["event"])
    assert root["host"] == truth["host"] and root["operation"] == "CPU_RUNNABLE", root
    assert base64.b64decode(root["actor"]["opaque_id"]).decode() == f'{truth["task"]}:{truth["task"]}'
    assert int(root["actor"]["generation"]) == truth["generation"] > 0
    assert int(root["begin"]["raw_ns"]) >= truth["end_ns"] > truth["start_ns"]
    chain = first_cause["path"]
    assert chain[0] == root["event"] and chain[-3:] == [target["event"], ready_event, destination], chain
    assert all(any(e["prerequisite"] == a and e["dependent"] == b and e["grade"] == "SEMANTIC"
                   for e in graph["edges"]) for a, b in zip(chain, chain[1:])), chain
    print(json.dumps(dict(cpu_truth=truth, root=root["event"], revision=rev)))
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

    base = time.time_ns() - 1_000_000_000
    for epoch in (1, 2):
        sender_process = multiprocessing.get_context("fork").Process(
            target=emit, args=(0, "HOST_ARRIVAL", base, "restart", epoch, 1_000_000))
        sender_process.start()
        sender_process.join(5)
        if sender_process.is_alive():
            sender_process.kill()
            sender_process.join(5)
        assert sender_process.exitcode == 0
        sender_process.close()
    with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as relay:
        address = directory + "/relay"
        relay.bind(address)
        relay.settimeout(3)
        op = Collective("restart", 2, 7, 1, (0, 1), "all_reduce", 32, "float32", 128)
        with EventSender(address, job_id="training-1", clock_error_ns=1_000_000) as sender:
            assert sender.emit(op, "HOST_ARRIVAL", base + 500_000)
        frame = relay.recv(65536)
        for _ in range(2):
            assert relay.sendto(frame, "/sockets/a1.sock") == len(frame)

    start, end = str(base - 50_000_000), str(base + 50_000_000)

    def restarted():
        rows = api(f"targets?job_id=training-1&begin_ns={start}&end_ns={end}")["targets"]
        arrivals = [row for row in rows if row.get("group") == "restart"]
        if len(arrivals) >= 3:
            assert len(arrivals) == 3, arrivals
            return next(row["event"] for row in arrivals if row["rank"] == 1)

    headers["Idempotency-Key"] = "restart-overlap"
    req = dict(job_id="training-1", begin_ns=start, end_ns=end, target=eventually(restarted))
    path = "diagnoses/" + api("diagnoses", req)["id"]
    revision = eventually(published)["graph_revision"]
    groups = api(path + "/collectives?revision=" + revision)["collectives"]
    restarted_group = next(item for item in groups if item["group_uuid"] == "restart")
    assert restarted_group["membership_epoch"] == "2" and not restarted_group["descriptor_conflict"]
    assert not restarted_group["propagation"] and len(restarted_group["phases"]) == 2
    assert restarted_group["host_arrival_skew"] == {"lower_ns": "0", "upper_ns": "2500000"}
    assert api(path + "/cancel", {})["status"] == "CANCELLED"
    print("PASS: restarted publisher, isolated epochs, identical retransmission and overlapping clocks")
