#!/bin/sh
set -eu

sql() {
    docker compose exec -T "$1" sh -ec '
        clickhouse-client --user etrace --password "$CLICKHOUSE_PASSWORD" --receive_timeout 30 --query "$1"
    ' sh "$2"
}

if [ "${ETRACE_TEST_DISTRIBUTED_ROUTES:-0}" = 1 ]; then
    export ETRACE_CLICKHOUSE_PASSWORD="$CLICKHOUSE_PASSWORD"
    docker run --rm --network "${COMPOSE_PROJECT_NAME}_default" -e ETRACE_CLICKHOUSE_PASSWORD -e ETRACE_CLICKHOUSE_ADDR=clickhouse:9000 -e ETRACE_CLICKHOUSE_USER=etrace -e ETRACE_TEST_DISTRIBUTED_ROUTES=1 \
        -v etrace-build:/build:ro etrace-cpp-builder /build/etrace_tests --gtest_filter=WindowStorage.FactAuthorityRejectsHolesAndReversesNewBatches
fi
scope="tenant='isolated' AND job='training-1'"
last=$(sql clickhouse "SELECT max(received_ns) FROM etrace.causality_events_v1 WHERE $scope")
test "$last" -gt 0
begin=$((last - 30000000000))
end=$((last + 1))
range="$scope AND received_ns >= $begin AND received_ns < $end"
expected=$(sql clickhouse "SELECT count() FROM (SELECT DISTINCT * FROM etrace.causality_events_v1 WHERE $range)")
test "$expected" -gt 0
buckets=4
if [ "${ETRACE_SHARDED:-0}" = 1 ]; then buckets=64; fi
docker compose exec -T collector sh -eu -c '
    config=$(mktemp)
    trap "rm -f \"$config\"" EXIT
    cat > "$config"
    etrace migrate -config "$config"
    etrace migrate -config "$config"
' <<EOF_ROUTE
storage:
  driver: clickhouse
  options:
    addrs: ["clickhouse:9000"]
    database: etrace
    cluster: diagnostics
    username: "\${CLICKHOUSE_USER}"
    password: "\${CLICKHOUSE_PASSWORD}"
    causality_enabled: true
    auto_migrate: true
fact_routes:
  - {tenant: isolated, job: training-1, cluster_uid: isolated, epoch: 1, buckets: $buckets, begin_ns: $begin, end_ns: $end, verify_reverse: true}
EOF_ROUTE
if [ "${ETRACE_SHARDED:-0}" = 1 ]; then
    shard=0
    total=0
    for server in clickhouse replica; do
        table=etrace.causality_events_v2_local
        sql "$server" "SELECT throwIf(count()!=0) FROM $table WHERE $range AND (cityHash64(tenant,job,cluster_uid,route_epoch,virtual_bucket)%2!=$shard OR virtual_bucket!=cityHash64(tenant,job,source)%$buckets OR length(ingest_batch_ref)!=64)"
        actual=$(sql "$server" "SELECT count() FROM $table WHERE $range")
        echo "Physical shard $shard verified $actual routed rows"
        total=$((total + actual))
        shard=$((shard + 1))
    done
    test "$total" = "$expected"
    test "$(sql replica "SELECT count() FROM etrace.causality_events_restore_v1 WHERE $range")" = "$expected"
    echo "Verified $total routed and reverse-copied rows across two physical shards"
    exit 0
fi
for name in causality_events_v2 causality_events_restore_v1; do
    table="etrace.${name}_local"
    sql replica "SYSTEM SYNC REPLICA $table"
    actual=$(sql replica "SELECT count() FROM $table WHERE $range AND virtual_bucket < 4 AND length(ingest_batch_ref) = 64")
    test "$actual" = "$expected"
done
echo "Verified $expected routed and reverse-copied rows on the second replica after two migrations"
