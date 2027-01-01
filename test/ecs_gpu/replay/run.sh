#!/usr/bin/env bash
# Build in a private volume and run both readers without publishing network ports.
set -euo pipefail
umask 077
if [[ $# != 3 ]]; then
    echo "usage: $0 ARCHIVE_DIRECTORY JOB NEW_RESULT_DIRECTORY" >&2
    exit 2
fi
here=$(cd "$(dirname "$0")" && pwd -P)
repo=$(cd "$here/../../.." && pwd -P)
raw=$(cd "$1" && pwd -P)
job=$2
[[ $job =~ ^[a-zA-Z0-9_-]{1,64}$ ]] || exit 2
mkdir -m 700 "$3"
out=$(cd "$3" && pwd -P)
builder=${BUILDER:-etrace-cpp-builder}
image=${CLICKHOUSE_IMAGE:-clickhouse/clickhouse-server:24.8}
version=$(git -C "$repo" rev-parse HEAD)
mode=${REPLAY_MODE:-all}
[[ $mode == all || $mode == query || $mode == scale || $mode == fields || $mode == inference || $mode == serving || $mode == rdma || $mode == cupti ]] || exit 2
if [[ $mode == inference || $mode == serving || $mode == cupti ]]; then
    [[ ${REPLAY_ARCHIVE:-} =~ ^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}-[01]$ ]] || exit 2
fi
if [[ $mode == serving ]]; then
    [[ ${REPLAY_GATEWAY_SHA256:-} =~ ^[a-f0-9]{64}$ ]] || exit 2
fi
test_id="etrace-replay-$(openssl rand -hex 10)"
volume=${REPLAY_PRIVATE_BUILD:-}
db=
cleanup() {
    if [[ -n $db ]]; then
        docker rm -fv "$db" >/dev/null
    fi
    if [[ -n $volume && -z ${REPLAY_PRIVATE_BUILD:-} ]]; then
        docker volume rm "$volume" >/dev/null
    fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM
if [[ -z $volume ]]; then
    volume=$(docker volume create)
else
    [[ $volume == etrace-l20-query-* ]] || exit 2
    docker volume inspect "$volume" >/dev/null
fi
echo "$version" > "$out/revision"
docker image inspect --format '{{.Id}}' "$builder" > "$out/builder.id"
docker run --rm --network none -v "$repo:/src:ro" -v "$volume:/build" -e "VERSION=$version" \
    "$builder" sh -ec '
        cmake -S /src -B /build -G Ninja \
          -DCMAKE_TOOLCHAIN_FILE=/opt/vcpkg/scripts/buildsystems/vcpkg.cmake \
          -DVCPKG_INSTALLED_DIR=/opt/vcpkg_installed -DVCPKG_MANIFEST_INSTALL=OFF \
          -DETRACE_VERSION="$VERSION"
        ninja -C /build -j4 etrace etrace_replay_tests
        /build/etrace_replay_tests
        sha256sum /build/etrace
        uname -m
    ' > "$out/build.log" 2>&1
mounts=(-v "$volume:/build:ro" -v "$here:/replay:ro" -v "$raw:/data:ro" -v "$out:/result")
if [[ $mode == scale || $mode == all ]]; then
    docker run --rm --network none "${mounts[@]}" -v "$repo/sdk/framework:/sdk:ro" -e PYTHONPATH=/sdk "$builder" \
        python3 -B /replay/scale.py --job "$job" --repeat "${REPLAY_TRIALS:-3}" | tee "$out/scale.log"
fi
if [[ $mode != scale ]]; then
    docker image inspect --format '{{.Id}}' "$image" > "$out/clickhouse.id"
    CLICKHOUSE_PASSWORD=$(openssl rand -hex 32)
    export CLICKHOUSE_PASSWORD
    db=$(docker run -d --name "$test_id" --network none -e CLICKHOUSE_USER=etrace -e CLICKHOUSE_PASSWORD "$image")
    ready=false
    for _ in {1..60}; do
        if docker exec "$db" sh -ec 'clickhouse-client --user etrace --password "$CLICKHOUSE_PASSWORD" -q "SELECT 1"' \
                >/dev/null 2>&1; then
            ready=true
            break
        fi
        sleep 1
    done
    if [[ $ready != true ]]; then
        echo "ClickHouse not ready" >&2
        exit 1
    fi
    command=(python3 -B /replay/query.py --job "$job" --rank "${REPLAY_RANK:-2}"
             --before-ms "${REPLAY_BEFORE_MS:-210}" --after-ms "${REPLAY_AFTER_MS:-100}")
    if [[ $mode == fields ]]; then
        command+=(--fields)
    elif [[ $mode == cupti ]]; then
        command+=(--cupti-archive "$REPLAY_ARCHIVE")
        for module in evidence metrics full_proof; do
            mounts+=(-v "$repo/test/ecs_gpu/$module.py:/support/$module.py:ro")
        done
        mounts+=(-e PYTHONPATH=/support)
    elif [[ $mode == rdma ]]; then
        command+=(--rdma)
        mounts+=(-v "$repo/test/ecs_gpu/evidence.py:/support/evidence.py:ro"
                 -v "$repo/test/ecs_gpu/fabric:/support/fabric:ro" -e PYTHONPATH=/support)
    elif [[ $mode == inference || $mode == serving ]]; then
        command+=(--inference-archive "$REPLAY_ARCHIVE")
        mounts+=(-v "$repo/test/ecs_gpu/evidence.py:/support/evidence.py:ro" -e PYTHONPATH=/support:/sdk)
        if [[ $mode == serving ]]; then
            command+=(--gateway-sha256 "$REPLAY_GATEWAY_SHA256")
            mounts+=(-v "$repo/sdk/framework:/sdk:ro")
        fi
    fi
    docker run --rm --network "container:$db" --tmpfs /keys:mode=0700 -e CLICKHOUSE_PASSWORD \
        -v "$repo/configs/causality:/configs:ro" "${mounts[@]}" "$builder" \
        "${command[@]}" | tee "$out/query.log"
fi
python3 -B "$here/report.py" "$out"
