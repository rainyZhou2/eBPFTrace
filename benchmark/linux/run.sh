#!/usr/bin/env bash
set -euo pipefail

volume=${BUILD_VOLUME:-etrace-build}
image=${BUILDER:-etrace-cpp-builder}
binary=${PRESSURE_BINARY:-/build/etrace_linux_pressure}
cycles=${CYCLES:-6}

if [[ ! $cycles =~ ^[1-9][0-9]?$ ]]; then
    echo 'CYCLES must be in [1,99]' >&2
    exit 2
fi
modes=(control baseline single adaptive targeted)
for ((i=0; i<cycles; ++i)); do
    for ((j=0; j<${#modes[@]}; ++j)); do
        mode=${modes[$(((i+j)%${#modes[@]}))]}
        docker run --rm --network none --privileged --pid host --cpus 0.50 --memory 256m \
            -v "$volume:/build:ro" "$image" "$binary" "$mode"
    done
done
