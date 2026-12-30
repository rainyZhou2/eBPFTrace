#!/bin/sh
set -eu
cd "$(dirname "$0")"
export HOST_ARCH="${HOST_ARCH:-$(uname -m | sed -e 's/x86_64/amd64/' -e 's/aarch64/arm64/')}"
selected=0
for flag in "${ETRACE_KERNEL:-0}" "${ETRACE_CPU_BENCH:-0}" "${ETRACE_SCALE:-0}" "${ETRACE_FLEET_SCALE:-0}" "${ETRACE_HA:-0}" "${ETRACE_REPLICATED:-0}" "${ETRACE_SHARDED:-0}" "${ETRACE_FAILURES:-0}" "${ETRACE_EVIDENCE:-0}"; do
    case "$flag" in 1) selected=$((selected + 1)) ;; 0) ;; *) exit 2 ;; esac
done
if [ "$selected" -gt 1 ]; then echo "Select one causality test mode" >&2; exit 2; fi
if [ "${ETRACE_KERNEL:-0}" = 1 ] || [ "${ETRACE_CPU_BENCH:-0}" = 1 ]; then export COMPOSE_FILE=compose.yaml:kernel.yaml; fi
if [ "${ETRACE_SCALE:-0}" = 1 ]; then
    export COMPOSE_FILE=compose.yaml:scale.yaml
    if [ "${SCALE_RECEIVE_BATCH:-1}" != 1 ]; then
        case "$SCALE_RECEIVE_BATCH" in [2-9]|1[0-6]) ;; *) exit 2 ;; esac
        export FLEET_RECEIVE_BATCH="$SCALE_RECEIVE_BATCH"
        export COMPOSE_FILE="$COMPOSE_FILE:sdk-batch.yaml"
    fi
    if [ "${SCALE_BUFFERED_BURST:-0}" = 1 ]; then export COMPOSE_FILE="$COMPOSE_FILE:fleet-pid.yaml"; fi
fi
if [ "${ETRACE_FLEET_SCALE:-0}" = 1 ]; then
    export COMPOSE_FILE=compose.yaml:sdk-batch.yaml:fleet.yaml
    if [ "${FLEET_SHARED_PID:-0}" = 1 ]; then export COMPOSE_FILE="$COMPOSE_FILE:fleet-pid.yaml"; fi
fi
if [ "${ETRACE_HA:-0}" = 1 ]; then export COMPOSE_FILE=compose.yaml:ha.yaml; fi
if [ "${ETRACE_EVIDENCE:-0}" = 1 ]; then export COMPOSE_FILE=compose.yaml:evidence.yaml; fi
if [ "${ETRACE_REPLICATED:-0}" = 1 ]; then
    export COMPOSE_FILE=compose.yaml:replicas.yaml
fi
if [ "${ETRACE_SHARDED:-0}" = 1 ]; then
    export COMPOSE_FILE=compose.yaml:replicas.yaml:two-shards.yaml
fi
export COMPOSE_PROJECT_NAME="et-causal-$(openssl rand -hex 8)"
plan_lease=false
if [ "${ETRACE_HA:-0}" = 1 ] || [ "${ETRACE_PLAN_LEASE:-0}" = 1 ]; then
    test "$(kubectl config current-context)" = "kind-${KIND_EXPERIMENTAL_DOCKER_NETWORK:?}"
    case "$KIND_EXPERIMENTAL_DOCKER_NETWORK" in etrace-ha-*) ;; *) exit 1 ;; esac
    if [ "${ETRACE_PLAN_LEASE:-0}" = 1 ]; then
        test "${ETRACE_KERNEL:-0}" = 1
        export COMPOSE_FILE=compose.yaml:kernel.yaml:plan-lease.yaml
        plan_lease=true
    else
        test "$COMPOSE_FILE" = compose.yaml:ha.yaml
        if [ "${ETRACE_QUOTA_HA:-0}" = 1 ]; then export COMPOSE_FILE="$COMPOSE_FILE:plan-lease.yaml"; fi
    fi
fi
export KEYS="$(mktemp -d)"
export CLICKHOUSE_PASSWORD="$(openssl rand -hex 20)"
export ETRACE_INGEST_TOKEN="$(openssl rand -hex 20)"
export ETRACE_QUERY_TOKEN="$(openssl rand -hex 20)"
export ETRACE_READ_TOKEN="$(openssl rand -hex 20)"
export ETRACE_OTHER_TOKEN="$(openssl rand -hex 20)"
awk '/^auth:$/ {print; print "  scoped_tokens:"
    print "    - {token: \"${ETRACE_READ_TOKEN}\", jobs: [training-1]}"
    print "    - {token: \"${ETRACE_OTHER_TOKEN}\", jobs: [training-2], read_only: false}"
    next} {print}' ../../../configs/causality/query.yaml > "$KEYS/query.yaml"
sed '/^fact_policy:/,$d' ../../../configs/causality/collector.yaml > "$KEYS/collector.yaml"
cp ../../../configs/causality/agent.yaml "$KEYS/agent.yaml"
if [ "${ETRACE_SCALE:-0}" = 1 ]; then
    case "${SCALE_WORKER_CONCURRENCY:-1}" in 1|2|3|4) ;; *) exit 2 ;; esac
    case "${SCALE_WORKER_BATCH_LIMIT:-8}" in 8|32) ;; *) exit 2 ;; esac
    cp ../../../configs/causality/graph-worker.yaml "$KEYS/worker.yaml"
    printf 'task_concurrency: %s\n' "${SCALE_WORKER_CONCURRENCY:-1}" >> "$KEYS/worker.yaml"
    printf 'batch_limit: %s\n' "${SCALE_WORKER_BATCH_LIMIT:-8}" >> "$KEYS/worker.yaml"
fi
if [ "${ETRACE_FLEET_SCALE:-0}" = 1 ] || { [ "${ETRACE_SCALE:-0}" = 1 ] && [ "${SCALE_RECEIVE_BATCH:-1}" != 1 ]; }; then
    cp ../../../configs/causality/sdk-agent.yaml "$KEYS/agent.yaml"
    echo '  sdk_receive_batch: "${FLEET_RECEIVE_BATCH}"' >> "$KEYS/agent.yaml"
fi
if [ "${ETRACE_KERNEL:-0}" = 1 ]; then
    echo "  auto_followups: true" >> "$KEYS/agent.yaml"
    echo "  trigger_ttft_ns: 10000000" >> "$KEYS/agent.yaml"
fi
if [ "${ETRACE_REPLICATED:-0}" = 1 ] || [ "${ETRACE_SHARDED:-0}" = 1 ]; then
    cp ../../../configs/causality/graph-worker.yaml "$KEYS/worker.yaml"
    echo "    retain_batch_ref: true" >> "$KEYS/collector.yaml"
    for service in collector query worker; do
        echo "    cluster: diagnostics" >> "$KEYS/$service.yaml"
    done
fi
echo 'site_routes: [{job: training-1, cluster_uid: west, routing_epoch: 12, query_origin: "https://query:8080"}]' >> "$KEYS/query.yaml"
if [ "${ETRACE_EVIDENCE:-0}" = 1 ]; then
    export ETRACE_ATTESTOR_TOKEN="$(openssl rand -hex 24)"
    sed '/^fact_policy:/,$d; /^tokens:/s/]$/, "${ETRACE_ATTESTOR_TOKEN}"]/' ../../../configs/causality/collector.yaml > "$KEYS/collector.yaml"
    cat >> "$KEYS/collector.yaml" <<'EOF'
fact_policy:
  coverage_tokens: ["${ETRACE_ATTESTOR_TOKEN}"]
  evidence_grants:
    - {job: training-1, host: node-0, provider: etrace-device-coverage, token: "${ETRACE_ATTESTOR_TOKEN}"}
    - {job: training-1, host: node-0, provider: etrace-storage, token: "${ETRACE_ATTESTOR_TOKEN}"}
    - {job: training-1, host: node-0, provider: etrace-transport, token: "${ETRACE_ATTESTOR_TOKEN}"}
    - {job: training-1, host: node-1, provider: etrace-transport, token: "${ETRACE_ATTESTOR_TOKEN}"}
EOF
    cp ../../../configs/causality/graph-worker.yaml "$KEYS/worker.yaml"
    cat >> "$KEYS/worker.yaml" <<'EOF'
device_sources:
  - {job: training-1, host: node-0, device: gpu0, generation: 1, source: activities, epoch: 3, attestor: proof}
EOF
    awk '/^  scoped_tokens:$/ {print; print "    - {token: \"${ETRACE_IMPACT_TOKEN}\", jobs: [training-1, training-2], read_only: false, cross_job_impacts: true}"; next} {print}' "$KEYS/query.yaml" > "$KEYS/scoped.yaml"
    mv "$KEYS/scoped.yaml" "$KEYS/query.yaml"
    export ETRACE_IMPACT_TOKEN="$(openssl rand -hex 24)"
fi
{
    if [ "${ETRACE_EVIDENCE:-0}" != 1 ]; then
        echo 'fact_policy:'
        if [ "${ETRACE_KERNEL:-0}" = 1 ]; then
            echo '  auto_diagnose: true'
            echo '  trigger_ttft_ns: 10000000'
            echo "  plan_k8s_enabled: $plan_lease"
        fi
        if [ "${ETRACE_HA:-0}" = 1 ] && [ "${ETRACE_QUOTA_HA:-0}" = 1 ]; then
            echo '  plan_k8s_enabled: true'
            echo '  quota_slots: 2'
            echo '  tenant_quota: {bytes_per_second: 33554432, burst_bytes: 33554432, events_per_second: 20000, burst_events: 20000}'
        fi
        echo '  evidence_grants:'
    fi
    for host in node-0 node-1; do
        for provider in etrace-agent etrace.offcpu etrace-pytorch etrace-pytorch-fr etrace-cupti etrace-workload etrace-nccl; do
            printf '    - {job: training-1, host: %s, provider: %s, token: "${ETRACE_INGEST_TOKEN}"}\n' "$host" "$provider"
        done
    done
    if [ "${ETRACE_FLEET_SCALE:-0}" = 1 ]; then
        for provider in etrace-agent etrace-pytorch; do
            printf '    - {job: training-2, host: node-1, provider: %s, token: "${ETRACE_INGEST_TOKEN}"}\n' "$provider"
        done
    fi
    if [ "${ETRACE_KERNEL:-0}" = 1 ] || [ "${ETRACE_CPU_BENCH:-0}" = 1 ]; then
        echo '    - {job: training-1, host: node-0, provider: etrace-linux, token: "${ETRACE_INGEST_TOKEN}"}'
    fi
    if [ "${ETRACE_CPU_BENCH:-0}" = 1 ]; then
        for mode in sched_base futex_sync; do
            for provider in etrace-linux etrace.offcpu etrace-agent; do
                printf '    - {job: benchmark-%s, host: node-0, provider: %s, token: "${ETRACE_INGEST_TOKEN}"}\n' "$mode" "$provider"
            done
        done
    fi
} >> "$KEYS/collector.yaml"
cleanup() {
    if [ "${paused:-0}" = 1 ]; then docker compose unpause worker || echo "Worker unpause failed" >&2; fi
    docker compose down --volumes --timeout 10
    rm -f "$KEYS/ca.pem" "$KEYS/server.pem" "$KEYS/server.key" "$KEYS/query.yaml" "$KEYS/agent.yaml" "$KEYS/collector.yaml" "$KEYS/worker.yaml"
    rmdir "$KEYS"
}
trap cleanup EXIT
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=collector \
    -addext 'subjectAltName=DNS:collector,DNS:query' \
    -keyout "$KEYS/server.key" -out "$KEYS/ca.pem" 2>/dev/null
cp "$KEYS/ca.pem" "$KEYS/server.pem"
if [ "${ETRACE_CPU_BENCH:-0}" = 1 ]; then
    docker compose up -d --wait --wait-timeout 60 collector
    docker compose run --rm --no-deps agent0 python -B /cpu.py
    exit 0
fi
docker compose up -d --wait --wait-timeout 60 collector query worker agent0 agent1 || {
    docker compose logs --tail 15
    exit 1
}
if [ "${ETRACE_FAILURES:-0}" = 1 ]; then
    docker compose stop collector worker
    docker compose run --rm --no-deps -e ETRACE_SEND_OFFLINE=1 client
    # Wait for the agent's durable commit before killing the process.
    docker compose exec -T agent1 sh -ec '
        for i in $(seq 1 60); do
            for f in /var/lib/etrace/spool/facts-*/*.rec; do
                if test -s "$f" && grep -aq recovered "$f"; then exit 0; fi
            done
            sleep .25
        done
        exit 1'
    case "${ETRACE_OUTAGE_SECONDS:-0}" in
        0) ;;
        120) sleep 120 ;;
        *) echo "ETRACE_OUTAGE_SECONDS must be 0 or 120" >&2; exit 2 ;;
    esac
    docker compose kill -s SIGKILL agent1
    docker compose stop clickhouse
    docker compose start clickhouse
    docker compose up -d --wait --wait-timeout 60 --no-recreate collector worker agent1 || {
        docker compose logs --tail 12 collector worker agent1
        exit 1
    }
fi
run_client() {
    docker compose run --rm --no-deps -e ETRACE_FAILURES="${ETRACE_FAILURES:-0}" client
}
wait_marker() {
    docker compose exec -T agent1 sh -ec '
        for i in $(seq 1 180); do
            if test -s "/sockets/$1"; then exit 0; fi
            sleep .25
        done
        exit 1' sh "$1"
}
read_results() {
    docker compose exec -T "$1" sh -ec '
        if test -n "$2"; then
            clickhouse-client --user etrace --password "$CLICKHOUSE_PASSWORD" --receive_timeout 30 --query "SYSTEM SYNC REPLICA etrace.causality_diagnoses_v1_local"
        fi
        clickhouse-client --user etrace --password "$CLICKHOUSE_PASSWORD" --receive_timeout 20 --query "$1"
    ' sh "SELECT tenant,id,revision,anyIf(input_hash,kind=2) AS input_sha256,
            lower(hex(SHA256(anyIf(data,kind=2)))) AS output_sha256,
            lower(hex(SHA256(concat(anyIf(input_hash,kind=2),anyIf(data,kind=2))))) AS publication_sha256,
            minIf(cutoff,kind=2) AS input_cutoff,
            uniqExactIf(tuple(input_hash,data,cutoff),kind=2) AS variants,
            maxIf(toUInt32OrZero(input_hash),kind=5) AS retries
          FROM etrace.causality_diagnoses_v1$2 WHERE kind IN (2,5,6)
          GROUP BY tenant,id,revision ORDER BY tenant,id,revision FORMAT JSONEachRow" "$2"
}
if [ "${ETRACE_HA:-0}" = 1 ]; then
    if [ "${ETRACE_QUOTA_HA:-0}" = 1 ]; then
        docker compose up -d --no-deps --scale collector=2 collector
        first="$(docker compose ps -q collector | head -1)"
        second="$(docker compose ps -q collector | tail -1)"
        test "$first" != "$second"
        ready() {
            docker exec "$1" python -c '
import http.client,sys,time
for _ in range(35):
    conn=http.client.HTTPConnection("127.0.0.1",9432,timeout=2)
    try:
        conn.request("GET","/readyz")
        response=conn.getresponse()
        body=response.read()
        if response.status==int(sys.argv[1]) and (response.status==200 or b"fact-quota" in body):
            sys.exit(0)
    except OSError:
        pass
    finally:
        conn.close()
    time.sleep(1)
sys.exit("Collector quota readiness timeout")' "$2"
        }
        ready "$first" 200
        ready "$second" 200
        docker network disconnect "$KIND_EXPERIMENTAL_DOCKER_NETWORK" "$first"
        ready "$first" 503
        ready "$second" 200
        docker network connect "$KIND_EXPERIMENTAL_DOCKER_NETWORK" "$first"
        ready "$first" 200
        echo "Verified quota expiry during isolation and recovery"
    fi
    run_client &
    client=$!
    wait_marker committed || { docker compose logs --tail 10 worker; exit 1; }
    docker compose pause worker
    paused=1
    docker compose up -d --no-deps replacement
    replacement="$(docker compose ps -q replacement)"
    test -n "$replacement"
    docker network disconnect "$KIND_EXPERIMENTAL_DOCKER_NETWORK" "$replacement"
    docker compose exec -T agent1 touch /sockets/replaced
    wait_marker pending
    docker network connect "$KIND_EXPERIMENTAL_DOCKER_NETWORK" "$replacement"
    wait_marker revised
    docker compose kill -s SIGKILL replacement
    docker compose unpause worker
    paused=0
    docker compose exec -T agent1 touch /sockets/resumed
    wait "$client" || { docker compose logs --tail 10 replacement; exit 1; }
else
    run_client || {
        docker compose logs --tail 15 agent0 agent1 collector query worker
        exit 1
    }
fi
if [ "${ETRACE_HA:-0}" = 1 ] || [ "${ETRACE_REPLICATED:-0}" = 1 ] || [ "${ETRACE_SHARDED:-0}" = 1 ] || [ "${ETRACE_FAILURES:-0}" = 1 ]; then
    suffix=""
    if [ "${ETRACE_REPLICATED:-0}" = 1 ]; then suffix="_local"; fi
    results="$(read_results clickhouse "$suffix")"
    printf '%s\n' "$results" | python3 -c '
import json, sys
rows = [json.loads(line) for line in sys.stdin]
by_id = {}
for row in rows:
    by_id.setdefault(row["id"], []).append(row)
assert len(by_id) == 2, rows
pinned, live = sorted(by_id.values(), key=len)
assert len(pinned) == 1 and len(live) >= 2, rows
for group in (pinned, live):
    for revision, row in enumerate(group, 1):
        assert row["tenant"] == "isolated" and int(row["revision"]) == revision, row
        assert int(row["variants"]) == 1 and len(row["input_sha256"]) == len(row["output_sha256"]) == 64, row
        print(json.dumps(row, sort_keys=True))
'
fi
if [ "${ETRACE_HA:-0}" = 1 ]; then
    artifacts=""
    if [ "${ETRACE_SHARD_HA:-0}" = 1 ]; then
        artifacts="$(docker compose exec -T clickhouse sh -ec '
            clickhouse-client --user etrace --password "$CLICKHOUSE_PASSWORD" --receive_timeout 20 --query "$1"
        ' sh 'SELECT DISTINCT kind,digest FROM etrace.causality_artifacts_v1 WHERE kind IN (6,7,8,9) AND digest=lower(hex(SHA256(data))) FORMAT JSONEachRow')"
        test -n "$artifacts"
    fi
    kubectl --request-timeout=15s -n etrace get leases -o json | python3 -c '
import json, sys
items = json.load(sys.stdin)["items"]
commits = [json.loads(item["metadata"]["annotations"]["etrace.io/publication"]) for item in items]
if sys.argv[2]:
    artifacts = {}
    for row in map(json.loads, sys.argv[2].splitlines()):
        artifacts.setdefault(row["kind"], set()).add(row["digest"])
    plans = artifacts[7]
    assert len(plans) >= 2 and len(artifacts[9]) == 2 * len(plans)
    assert len(artifacts[8]) >= 2
    assert plans | artifacts[9] == {c["digest"] for c in commits if not c.get("root")}
    commits = [c for c in commits if c.get("root")]
    assert all(c["root"] in artifacts[6] for c in commits)
    print("Verified plans, leased shards and staged publications",len(plans),len(artifacts[9]),len(artifacts[6]))
assert len(commits) == 2
latest_by_id = {}
for row in map(json.loads, sys.argv[1].splitlines()):
    latest_by_id[row["id"]] = row
for latest in latest_by_id.values():
    commit, = [entry for entry in commits if entry["digest"] == latest["publication_sha256"]]
    assert commit["revision"] == int(latest["revision"])
    if commit["revision"] >= 2:
        assert commit["token"] >= 2
    assert commit["cutoff"] == int(latest["input_cutoff"])
print("PASS: visible revision, cutoff and publication digest match Kubernetes Lease CAS")
' "$results" "$artifacts"
fi
if [ "${ETRACE_REPLICATED:-0}" = 1 ]; then
    docker compose exec -T replica sh -ec '
        for kind in events diagnoses artifacts; do
            table="etrace.causality_${kind}_v1_local"
            clickhouse-client --user etrace --password "$CLICKHOUSE_PASSWORD" --receive_timeout 30 --query "SYSTEM SYNC REPLICA $table"
            rows=$(clickhouse-client --user etrace --password "$CLICKHOUSE_PASSWORD" --query "SELECT count() FROM $table")
            test "$rows" -gt 0
        done'
    replica_results="$(read_results replica _local)"
    test "$results" = "$replica_results"
    echo "PASS: replicas agree on tenant, revision and all input and result digests"
fi
if [ "${ETRACE_REPLICATED:-0}" = 1 ] || [ "${ETRACE_SHARDED:-0}" = 1 ]; then
    sh ./route.sh
fi
