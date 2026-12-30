#!/usr/bin/env bash
set -euo pipefail
umask 077
suite=$PWD/test/e2e/local
bin=${1:?supply the Linux executable}
export PYTHONPATH="$PWD/sdk/capture/python"
work=$(mktemp -d)
target=
agent=
cleanup() {
    local status=$?
    if [[ -n "$agent" ]]; then kill -TERM "$agent" 2>/dev/null || true; wait "$agent" || true; fi
    if [[ -n "$target" ]]; then kill "$target" 2>/dev/null || true; wait "$target" || true; fi
    if (( status != 0 )) && [[ -f "$work/agent.log" ]]; then tail -n 12 "$work/agent.log" >&2; fi
    rm -rf "$work"
}
trap cleanup EXIT
trap 'printf "local e2e failed at %s:%d (exit %d)\n" "$0" "$LINENO" "$?" >&2' ERR
for dev in /sys/class/net/*/flags; do
    if [[ $dev != */lo/flags ]] && (( $(cat "$dev") & 1 )); then
        echo "run without external networking" >&2
        exit 3
    fi
done
gcc -O1 -pthread -fno-omit-frame-pointer test/scenario/lockchain.c -o "$work/lockchain"
cd "$work"
echo x | ./lockchain 2000 > tids &
target=$!
"$bin" doctor -pid "$target" -duration 2s -o legacy.html -pprof legacy.pprof > legacy.log
"$bin" doctor -pid "$target" -duration 2s -o current.html -pprof current.pprof --bundle wait.etrace > current.log
gzip -t legacy.pprof current.pprof
grep -q lockchain legacy.html
grep -q lockchain current.html
"$bin" record --pid "$target" --duration 6s --job hold --out run.etrace --format json > receipt.json
"$bin" record --pid "$target" --duration 30s --job hold --out stopped.etrace --format json > stopped.receipt &
agent=$!
sleep 3
kill -INT "$agent"
rc=0
wait "$agent" || rc=$?
agent=
test "$rc" -eq 130
"$bin" inspect --input stopped.etrace --verify > stopped.inspect
cat > local.yaml <<EOF
schema: etrace.local/v1
host_id: $(hostname)
tenant: local
state_dir: $work/state
control: {socket: $work/control.sock, allowed_uids: [$(id -u)]}
baseline: {sample_percent: 10}
causality: {job_id: hold, target_pid: $target, linux_events: false}
EOF
chmod 0600 local.yaml
"$bin" agent --local --config local.yaml --check-config
"$bin" agent --local --config local.yaml > agent.log 2>&1 &
agent=$!
for _ in $(seq 100); do
    if [[ -S $work/control.sock ]]; then break; fi
    kill -0 "$agent"
    sleep 0.1
done
if [[ ! -S "$work/control.sock" ]]; then
    echo "local control socket unavailable after 10s" >&2
    exit 1
fi
sleep 4
"$bin" capabilities --socket "$work/control.sock" > caps.json
"$bin" top --socket "$work/control.sock" --once --format json > top.json
"$bin" snapshot --socket "$work/control.sock" --before 3s --after 1s --out snapshot.etrace
"$bin" status --socket "$work/control.sock" > status.json
python3 -B - "$work/control.sock" "$bin" <<'PY'
import json, os, subprocess, sys, time
from etrace_capture import CaptureClient, ControlError

client = CaptureClient(sys.argv[1], job="hold", agent_uid=os.getuid())
capabilities = client.get_capabilities()
limits = capabilities["effective_limits"]
assert client.get_status()["job"] == "hold"
def snapshot(before):
    return client.snapshot(request_id="sdk-pin", before_ms=before, after_ms=500)["incident_id"]

incident = snapshot(3000)
assert incident == snapshot(3000)
try:
    snapshot(2000)
except ControlError as error:
    assert error.code == 2
else:
    raise AssertionError("request replay accepted changed parameters")
for _ in range(75):
    if client.get_status(incident)["state"] == "published":
        break
    time.sleep(0.2)
page = client.read_index(incident, limit=1)
assert len(page["frames"]) == 1 and page["next_cursor"]
second = client.read_index(incident, cursor=page["next_cursor"], limit=1)
assert second["frames"][0]["ordinal"] > page["frames"][0]["ordinal"]
with client.read_result(incident) as file:
    report = subprocess.check_output([sys.argv[2], "analyze", "--input-fd", str(file.fileno())],
                                     pass_fds=[file.fileno()], timeout=10)
    assert int(json.loads(report)["profile"]["closed_waits"]) > 0
baseline = client.get_capabilities()["baseline_budget"]
try:
    client.start_capture(request_id="over", ttl_ms=1000, events_per_second=limits["events_per_second"],
                         budget={"rss_bytes": 1})
except ControlError as error:
    assert error.code == 3
else:
    raise AssertionError("underfunded capture accepted")
started = client.start_capture(request_id="sdk-baseline", ttl_ms=60000,
                               events_per_second=limits["events_per_second"], budget=baseline)
assert started["budget"] == baseline
for _ in range(2):
    assert client.cancel(started["incident_id"], request_id="sdk-stop")["state"] == "cancel_requested"
    assert client.cancel(started["incident_id"], request_id="sdk-stop", confirm=True)["state"] == "cancelled"
    assert client.get_status(started["incident_id"])["state"] == "cancelled"
try:
    client.cancel("missing", request_id="sdk-unknown", confirm=True)
except ControlError as error:
    assert error.code == 2
else:
    raise AssertionError("unknown incident acknowledged")
PY
kill -TERM "$agent"
wait "$agent"
agent=
for file in wait run snapshot; do
    "$bin" inspect --input "$file.etrace" --verify > "$file.inspect"
    "$bin" analyze --input "$file.etrace" --format json > "$file.json"
done
python3 - <<'PY'
import json
from pathlib import Path

def read(path):
    return json.loads(Path(path).read_bytes())

for name in ("wait", "run", "snapshot"):
    info = read(name+".inspect")
    assert info["verified"]
    for kind in ("BATCH", "FACT_BATCH", "WINDOW_INPUT"):
        assert int(info["frames"][kind]) > 0
    result = read(name+".json")
    assert result["windows"] and not result["provenance_verified"]
    assert int(result["profile"]["closed_waits"]) > 0
    assert any(o.get("original_wait", {}).get("comm") == "lockchain"
               for w in result["windows"] for o in w["observations"])
    assert result["metrics"]["peer_gpu_impact_ns"] is None
    print(name, result["profile"]["closed_waits"], result["status"], result["missing_evidence"][:4])
assert read("status.json")["etrace_local_capture_total"]["published"] == 1
assert read("stopped.receipt")["interrupted"] and read("stopped.inspect")["metadata"]["interrupted"]
assert read("receipt.json")["archive_id"] == read("run.inspect")["archive_id"]
assert "snapshot" in read("caps.json")["supported_features"]
assert read("top.json")["top"]
assert not read("status.json")["host_budget"]["enabled"]
assert int(read("run.inspect")["frames"]["CLOCK_EVIDENCE"]) >= 3
PY
python3 -B "$suite/host_budget.py" "$bin"
