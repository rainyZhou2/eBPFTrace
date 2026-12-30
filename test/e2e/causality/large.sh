#!/bin/sh
set -eu
net="${KIND_EXPERIMENTAL_DOCKER_NETWORK:?}"
test "$(kubectl config current-context)" = "kind-$net"
case "$net" in etrace-ha-*) ;; *) exit 1 ;; esac
export CLICKHOUSE_PASSWORD="$(openssl rand -hex 24)"
export ETRACE_CLICKHOUSE_PASSWORD="$CLICKHOUSE_PASSWORD"
db=""
writer=""
leader=""
follower=""
helper=""
cleanup_large() {
    for node in "$leader" "$follower" "$helper" "$writer" "$db"; do
        if [ -n "$node" ]; then
            docker rm -f "$node" >/dev/null
        fi
    done
}
trap cleanup_large EXIT
db="$(docker run -d --network "$net" --network-alias window-db -e CLICKHOUSE_USER=etrace -e CLICKHOUSE_PASSWORD clickhouse/clickhouse-server:24.8)"
query() {
    docker exec "$db" sh -ec 'clickhouse-client --user etrace --password "$CLICKHOUSE_PASSWORD" --receive_timeout 10 -q "$1"' sh "$1"
}
for i in $(seq 1 60); do
    if query "SELECT 1" >/dev/null 2>&1; then break; fi
    sleep 1
done
query "SELECT 1" >/dev/null
writer="$(docker run -d --network "$net" -e ETRACE_CLICKHOUSE_ADDR=window-db:9000 -e ETRACE_CLICKHOUSE_USER=etrace -e ETRACE_CLICKHOUSE_PASSWORD -e ETRACE_LARGE_HA=1 -e ETRACE_MILLION -e ETRACE_LATE_BRANCH -e ETRACE_FAN_IN -v etrace-build:/build:ro etrace-cpp-builder /build/etrace_tests --gtest_filter=WindowStorage.ConcurrentLargeRevisionAndLateDelivery)"
for i in $(seq 1 60); do
    database=$(query "SELECT name FROM system.databases WHERE startsWith(name,'etrace_win_') LIMIT 1")
    if [ -n "$database" ]; then break; fi
    sleep 1
done
printf '%s' "$database" | grep -Eq '^etrace_win_[0-9]+$'
sed -e "s/database: etrace/database: $database/" -e 's/partition_shards: 2/partition_shards: 16/' -e '/partition_publish: true/a\
partition_large_windows: true\
task_timeout: 150s
' "$ETRACE_LEASE_DIR/worker.yaml" > "$ETRACE_LEASE_DIR/large.yaml"
mv "$ETRACE_LEASE_DIR/large.yaml" "$ETRACE_LEASE_DIR/worker.yaml"
start_worker(){
    docker run -d --hostname "$1" --network "$net" -e CLICKHOUSE_ADDR=window-db:9000 -e CLICKHOUSE_USER=etrace -e CLICKHOUSE_PASSWORD -e ETRACE_CAUSALITY_TENANT=t \
        -v "$ETRACE_LEASE_DIR:/lease:ro" -v "$PWD/../../../bin/etrace-linux-${HOST_ARCH:-$(uname -m | sed -e 's/x86_64/amd64/' -e 's/aarch64/arm64/')}:/usr/local/bin/etrace:ro" \
        python:3.12-slim etrace graph-worker -config /lease/worker.yaml
}
leader="$(start_worker window-leader)"
leaves=0
for i in $(seq 1 450); do
    leaves=$(query "SELECT uniqExact(digest) FROM $database.causality_artifacts_v1 WHERE kind=9 AND revision=1")
    if [ "$leaves" -gt 0 ]; then break; fi
    sleep 0.2
done
if [ "$leaves" -lt 1 ] || [ "$leaves" -ge 16 ]; then docker logs --tail 10 "$leader"; exit 1; fi
docker pause "$leader" >/dev/null
echo "Suspended leader after $leaves staged leaves"
query "SELECT throwIf(count()!=0) FROM $database.causality_diagnoses_v1 WHERE kind=2"
follower="$(start_worker window-follower)"
helper="$(start_worker window-helper)"
for i in $(seq 1 175); do
    if [ "$(query "SELECT count() FROM $database.causality_diagnoses_v1 WHERE kind=2")" -ge 1 ]; then break; fi
    sleep 1
done
prior_token=0
if [ "${ETRACE_LATE_BRANCH:-0}" = 1 ]; then
    docker pause "$follower" "$helper" >/dev/null
    prior_token="$(kubectl --request-timeout=10s -n etrace get leases -o json | python3 -c '
import json,sys
records=[json.loads(item["metadata"].get("annotations",{}).get("etrace.io/publication","{}")) for item in json.load(sys.stdin)["items"]]
roots=[p for p in records if p.get("root")]
assert len(roots)==1 and roots[0]["revision"]==1 and roots[0]["token"]>=2
print(roots[0]["token"])')"
    echo "Paused both takeover workers after revision 1 at token $prior_token"
    docker exec "$writer" touch /tmp/etrace-allow-late
fi
docker unpause "$leader" >/dev/null
result="$(docker wait "$writer")"
docker logs "$writer"
if [ "$result" != 0 ]; then
    for worker in "$leader" "$follower" "$helper"; do docker logs --tail 8 "$worker"; done
    exit 1
fi
active="$(docker logs "$writer" 2>&1 | awk '/^large_window / {for(i=1;i<=NF;i++)if($i~/^active=/){split($i,a,"=");print a[2]}}')"
test "$active" -gt 0
kubectl --request-timeout=10s -n etrace get leases -o json | python3 -c '
import json,sys
leases=json.load(sys.stdin)["items"]
proofs=[json.loads(x["metadata"]["annotations"]["etrace.io/publication"]) for x in leases if "etrace.io/publication" in x["metadata"].get("annotations",{})]
roots=[p for p in proofs if p.get("root")]
assert len(roots)==1 and roots[0]["revision"]==2 and roots[0]["token"]>=2 and roots[0]["token"]>int(sys.argv[2]),roots
assert len(proofs)==int(sys.argv[1])+4,(len(proofs),sys.argv[1])
assert len([p for p in proofs if not p.get("root") and p["revision"]==2])==2, len(proofs)
print("Large window takeover verified",len(proofs),"committed leases", "final token", roots[0]["token"])' "$active" "$prior_token"
