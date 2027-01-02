#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
umask 077
if (( $# < 4 )); then
    echo "usage: $0 LINUX_ETRACE ARCHIVE_DIRECTORY ARCHIVE_STEM NEW_OUTPUT_DIRECTORY [--waves N] [--width N]" >&2
    exit 2
fi
here=$(cd "$(dirname "$0")" && pwd -P)
root=$(cd "$here/../.." && pwd -P)
binary=$(cd "$(dirname "$1")" && pwd -P)/$(basename "$1")
data=$(cd "$2" && pwd -P)
stem=$3
[[ -x $binary && -f $binary && ! -L $binary && $stem =~ ^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}-[01]$ ]]
mkdir -m 700 "$4"
out=$(cd "$4" && pwd -P)
shift 4
builder=${BUILDER:-etrace-cpp-builder}
image=${CLICKHOUSE_IMAGE:-clickhouse/clickhouse-server:24.8}
docker image inspect --format '{{.Id}}' "$image" "$builder" > "$out/images"
db=
cleanup() {
    if [[ -n "$db" ]]; then docker rm -fv "$db" >/dev/null; fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM
CLICKHOUSE_PASSWORD=$(openssl rand -hex 32)
export CLICKHOUSE_PASSWORD
db=$(docker run --pull never -d --network none -e CLICKHOUSE_USER=etrace -e CLICKHOUSE_PASSWORD "$image")
ready=0
for _ in {1..60}; do
    if docker exec "$db" sh -ec 'clickhouse-client --user etrace --password "$CLICKHOUSE_PASSWORD" -q "SELECT 1"' \
        >/dev/null 2>&1; then
        ready=1
        break
    fi
    sleep 1
done
if (( ! ready )); then echo "ClickHouse unavailable" >&2; exit 1; fi
docker run --pull never --rm --network "container:$db" --tmpfs /keys:mode=0700 -e CLICKHOUSE_PASSWORD \
    -e PYTHONPATH=/support/replay:/support -v "$root/configs/causality:/configs:ro" \
    -v "$root/test/ecs_gpu:/support:ro" -v "$here/local_replay.py:/local_replay.py:ro" \
    -v "$binary:/build/etrace:ro" -v "$data:/data:ro" -v "$out:/result" "$builder" \
    timeout -k 10s 900s python3 -B /local_replay.py "$stem" "$@" 2>&1 | tee "$out/run.log"
