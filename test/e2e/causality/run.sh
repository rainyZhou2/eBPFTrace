#!/bin/sh
set -eu
cd "$(dirname "$0")"
export HOST_ARCH="${HOST_ARCH:-$(uname -m | sed -e 's/x86_64/amd64/' -e 's/aarch64/arm64/')}"
if [ "${ETRACE_KERNEL:-0}" = 1 ] || [ "${ETRACE_CPU_BENCH:-0}" = 1 ]; then export COMPOSE_FILE=compose.yaml:kernel.yaml; fi
if [ "${ETRACE_HA:-0}" = 1 ]; then export COMPOSE_FILE=compose.yaml:ha.yaml; fi
if [ "${ETRACE_REPLICATED:-0}" = 1 ]; then
    export COMPOSE_FILE=compose.yaml:replicas.yaml
fi
export COMPOSE_PROJECT_NAME="et-causal-$$"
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
cp ../../../configs/causality/collector.yaml "$KEYS/collector.yaml"
cp ../../../configs/causality/agent.yaml "$KEYS/agent.yaml"
if [ "${ETRACE_KERNEL:-0}" = 1 ]; then
    echo "fact_policy: {auto_diagnose: true}" >> "$KEYS/collector.yaml"
    echo "  auto_followups: true" >> "$KEYS/agent.yaml"
    echo "  trigger_ttft_ns: 10000000" >> "$KEYS/agent.yaml"
fi
if [ "${ETRACE_REPLICATED:-0}" = 1 ]; then
    cp ../../../configs/causality/graph-worker.yaml "$KEYS/worker.yaml"
    for service in collector query worker; do
        echo "    cluster: diagnostics" >> "$KEYS/$service.yaml"
    done
fi
cleanup() {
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
if [ "${ETRACE_HA:-0}" = 1 ]; then
    run_client &
    client=$!
    docker compose exec -T agent1 sh -ec '
        for i in $(seq 1 180); do
            if test -s /sockets/committed; then exit 0; fi
            sleep .25
        done
        exit 1' || { docker compose logs --tail 10 worker; exit 1; }
    docker compose kill -s SIGKILL worker
    docker compose up -d --no-deps replacement
    docker compose exec -T agent1 touch /sockets/replaced
    wait "$client" || { docker compose logs --tail 10 replacement; exit 1; }
else
    run_client || {
        docker compose logs --tail 15 agent0 agent1 collector query worker
        exit 1
    }
fi
if [ "${ETRACE_REPLICATED:-0}" = 1 ]; then
    docker compose exec -T replica sh -ec '
        for kind in events diagnoses artifacts; do
            table="etrace.causality_${kind}_v1_local"
            clickhouse-client --user etrace --password "$CLICKHOUSE_PASSWORD" --receive_timeout 30 --query "SYSTEM SYNC REPLICA $table"
            rows=$(clickhouse-client --user etrace --password "$CLICKHOUSE_PASSWORD" --query "SELECT count() FROM $table")
            test "$rows" -gt 0
        done'
    echo "PASS: second ClickHouse replica received facts, requests, results and pinned inputs"
fi
