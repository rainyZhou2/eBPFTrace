#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/../.."
only=${1:-}
case "$only" in ""|Jaeger|Tempo|Pyroscope) ;; *) exit 2 ;; esac
network=$(docker network create --internal "etrace-interop-$$")
id=
stop_backend() {
  if [[ -n "$id" ]]; then
    docker stop -t 3 "$id" >/dev/null
    docker rm -v "$id" >/dev/null
    id=
  fi
}
cleanup() {
  if [[ -n "$id" ]]; then docker logs --tail 35 "$id" >&2; fi
  stop_backend
  docker network rm "$network" >/dev/null
}
trap cleanup EXIT
run_backend() {
  local name=$1
  if [[ -n "$only" && "$name" != "$only" ]]; then return; fi
  shift
  id=$(docker run -d --network "$network" "$@")
  docker run --rm --network "container:$id" -v "${BUILD_VOLUME:-etrace-build}:/build:ro" \
    "${BUILDER:-etrace-cpp-builder}" /build/etrace_interop_tests "--gtest_filter=External.$name"
  stop_backend
}
run_backend Jaeger -e COLLECTOR_OTLP_ENABLED=true jaegertracing/all-in-one:1.62.0
run_backend Tempo -v "$PWD/test/interop/tempo.yaml:/etc/tempo.yaml:ro" grafana/tempo:2.8.2 -config.file=/etc/tempo.yaml
run_backend Pyroscope grafana/pyroscope:2.5.1 -target=all -server.http-listen-port=4040 -usage-stats.enabled=false -architecture.storage=v1 -write-path=ingester
