"""Exercise the production CLI, gRPC grants, immutable windows and scoped HTTP reads."""
import base64
import json
import os
import secrets
import ssl
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path

from etrace_device_coverage import coverage_manifests

BASE = time.time_ns() - 2_000_000_000
JOB = "training-1"
WINDOW = dict(begin_ns=str(BASE), end_ns=str(BASE + 200_000_000))
TLS = ssl.create_default_context(cafile="/keys/ca.pem")


def stamp(ms):
    t = BASE + ms * 1_000_000
    return dict(domain="unix", raw_ns=str(t), normalized_ns=str(t), calibration_epoch=1, uncertainty_ns=0)


def identity(kind, value, scope="node-0"):
    return dict(kind=kind, scope=scope, generation=1, opaque_id=base64.b64encode(value.encode()).decode("ascii"))


def event(source, seq, ms, provider, host="node-0", **fields):
    return dict(id=dict(source_instance=source, sequence=seq), stamp=stamp(ms), provider=provider,
                job_id=JOB, host_id=host, schema_version=1, contract_revision=1,
                point_predecessors_complete=True, **fields)


def push(events, *, trusted=True, denied=False):
    env = "ETRACE_ATTESTOR_TOKEN" if trusted else "ETRACE_INGEST_TOKEN"
    cfg = dict(input="-", input_format="json", collector=dict(target="collector:4317", token="${"+env+"}",
               tls=dict(enabled=True, ca_file="/keys/ca.pem")))
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "push.yaml"
        path.write_text(json.dumps(cfg))
        batch = dict(batch_id=secrets.token_hex(16), events=events)
        proc = subprocess.run(["etrace", "causality-push", "-config", str(path)],
                              input=json.dumps(batch), capture_output=True, text=True, timeout=12)
    if denied:
        assert proc.returncode and "untrusted" in proc.stderr, proc.stderr
    else:
        assert proc.returncode == 0, proc.stderr


def api(path, body=None):
    token = os.environ["ETRACE_IMPACT_TOKEN"]
    headers = {"Authorization": "Bearer "+token, "Content-Type":"application/json",
               "Idempotency-Key": secrets.token_hex(16)}
    data = json.dumps(body).encode() if body else None
    request = urllib.request.Request("https://query:8080/api/v1/"+path, data, headers)
    with urllib.request.urlopen(request, context=TLS, timeout=5) as response:
        return json.load(response)


def published(path):
    for _ in range(80):
        result = api(path)
        if result["status"] in ("COMPLETE", "PARTIAL"):
            return result
        assert result["status"] in ("QUEUED", "RETRYING", "RUNNING"), result
        time.sleep(.25)
    raise AssertionError(path)


def submit(target):
    return "diagnoses/" + api("diagnoses", dict(**WINDOW, job_id=JOB, target=target))["id"]


def diagnose(target):
    return published(submit(target))


gpu = identity("gpu", "gpu0")
group = identity("collective_group", "g", JOB)


def phase(rank, seq, ms, name):
    host = f"node-{rank}"
    op = dict(name="all_reduce", dtype="float32", count=1)
    collective = dict(rank=rank, members=[0, 1], group_uuid="g", membership_epoch=1,
                      sequence_namespace="torch_pg:all_reduce", outcome="SATISFIED", bytes=4,
                      operation=op, phase=name, device=identity("gpu", "gpu0", host))
    return event("rank"+str(rank), seq, ms, "etrace-pytorch", host, resources=[group], collective=collective)


context = identity("cuda_context", "session:22")
process = dict(host_boot_id="boot", host_tgid=11, namespace_tgid=1, pid_namespace=77,
               process=identity("process", "boot:11"))
activities = [event("activities", i, t, "etrace-cupti", resources=[gpu, context],
                    execution_scope=dict(process, device=gpu, physical_device=gpu, context=context),
                    activity=dict(activity_kind="cuda_kernel", end=stamp(t+10))) for i, t in enumerate([25, 50], 1)]
opened, closed = coverage_manifests(activities, host_id="node-0", job_id=JOB, device=gpu, source="activities",
                                   attestor="proof", first_seq=1, last_seq=2, event_count=2, epoch=3,
                                   opened=stamp(1), closed=stamp(100), watermark=stamp(99), sampled=False,
                                   exclusive=True, dropped=0, classes=["compute","copy","communication"])
sync = event("session", 1, 97, "etrace-cupti", resources=[context],
             execution_scope=dict(process, context=context), activity=dict(activity_kind="cuda_sync", end=stamp(99)))
for marker in (opened, closed):
    marker["coverage_manifest"]["contexts"] = [dict(id=22, completion=sync["id"])]
pulse = event("session", 2, 99, "etrace-cupti", resources=[gpu],
              execution_scope=dict(process, device=gpu, physical_device=gpu),
              activity=dict(activity_kind="coverage_heartbeat",
                            coverage_heartbeat=dict(source="activities", epoch=3, last_seq=2, event_count=2,
                                                    agent_received=2, agent_persisted=2, watermark=stamp(99))))
peer = phase(1, 1, 90, "DEVICE_READY")
done = phase(0, 2, 95, "DEVICE_COMPLETE")
blocked = event("proof", 3, 20, "etrace-device-coverage", device_stall=dict(
    interval_kind="PROTOCOL_BLOCKED", evidence_version=1, device=gpu, physical_device=gpu,
    end=stamp(80), upstream_phase=peer["id"], blocked_phase=done["id"], coverage_refs=[opened["id"],closed["id"]]))
push([opened,closed], trusted=False, denied=True)
push([peer], trusted=False)
push([phase(0, 1, 10, "DEVICE_READY"),done,*activities,sync,pulse], trusted=False)
push([closed,blocked,opened])
gpu_path = submit(done["id"])
report = published(gpu_path)
assert int(report["peer_gpu_impact_ns"]) == 40_000_000, report
assessment, = report["coverage_assessments"]
assert [(int(x["begin_ns"]) - BASE, int(x["end_ns"]) - BASE)
        for x in assessment["intervals"] if x["kind"] == "EXPOSED"] == [
            (20_000_000, 25_000_000), (35_000_000, 50_000_000), (60_000_000, 80_000_000)]
assert len(report["aggregate_nodes"]) == 1 and report["aggregate_nodes"][0]["complete"]
revision = report["graph_revision"]
coverage = api(gpu_path + "/coverage?revision=" + revision)
assert coverage["coverage_assessments"] == [assessment], coverage
gate = report["aggregate_nodes"][0]
members_path = gpu_path + "/aggregates/" + gate["aggregate_id"] + "?revision=" + revision + "&limit=1"
first = api(members_path)
assert first["member_count"] == 2 and first["next_offset"] == 1, first
second = api(members_path + "&offset=1")
assert second["next_offset"] is None and second["graph_revision"] == revision, second
assert {row.get("rank", 0) for row in first["members"] + second["members"]} == {0, 1}
print("PASS: attested GPU stream, paged contributors, two work intervals, 40 ms exposed lower bound")


def transfer(index, host, previous=None):
    t = dict(transfer_id="wire", connection_epoch=1, src=identity("rdma_qp", "qp"),
             dst=identity("rdma_qp", "qp", "node-1"), direction="0_to_1", bytes=512, transport="RDMA",
             operation="SEND", outcome="SATISFIED", channel=0, segment=0, exclusive_cq=True,
             signaled=True, wr_generation=1, wr_id=0, stage=["LOCAL_POST","REMOTE_VISIBLE","REMOTE_CONSUME"][index],
             proof=["posted","recv_cqe","consumed"][index])
    if previous:
        t["previous"] = previous["id"]
    return event("transport"+str(index), 1, 110+index, "etrace-transport", host,
                 resources=[identity("rdma_transfer","wire",JOB)], transfer_segment=t)


post = transfer(0,"node-0")
visible = transfer(1,"node-1",post)
consumer = transfer(2,"node-1",visible)
push([post], trusted=False, denied=True)
push([post])
push([visible,consumer])
report = diagnose(consumer["id"])
assert len(report["evidence_refs"]) == 3 and report["peer_gpu_impact_ns"] is None, report
print("PASS: scoped transport grant and independent remote consumption")


disk = identity("nvme","disk")
target = identity("storage_target","t")
shard = identity("checkpoint_shard","s",JOB)
future = identity("checkpoint_future","f",JOB)
records = []
for i, (kind, resources) in enumerate([("DEVICE_SERVICE",[disk,target]),("REPLICA_ACK",[disk,target,shard]),
                                       ("COMMIT",[shard,future]),("CONSUME",[future])]):
    io = dict(phase=kind, request_id="r", attempt=1, checkpoint_id="checkpoint", commit_generation=1,
              shard_id="s", future_id="f", cluster="cluster", placement_version="placement", length=4096,
              outcome="SATISFIED", snapshot_ref="topology", valid_from_ns=BASE, valid_until_ns=BASE+200_000_000)
    if i < 2:
        io.update(actual_hit=True,device=disk,target=target,fragment_id="a")
    if i == 0:
        io.update(end=stamp(130))
    else:
        io.update(accepted=[records[-1]["id"]])
    if i == 2:
        io.update(acknowledgement="ALL",required=1)
    if i == 3:
        io.update(joined=True)
    records.append(event("storage",i+1,120+i*15,"etrace-storage",resources=resources,storage_io=io))
push(records,trusted=False,denied=True)
push(records)
impact = api("impacts", dict(**WINDOW, job_ids=[JOB,"training-2"],resource=disk,direction="downstream"))
page = published("impacts/"+impact["impact_id"])
match, = page["targets"]
assert match["strongest_claim"] == "L1" and match["target"]["source_instance"] == "storage", page
assert match["target"]["sequence"] == "4" and len(match["witness_refs"]) == 4, page
assert page["topology_refs"] == ["topology"] and page["status"] == "PARTIAL", page
print("PASS: cross-job role, NVMe generation, acknowledged replica, commit and joined checkpoint")
