#!/usr/bin/env bash
set -euo pipefail
build=${1:?supply the full build directory}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cmake --install "$build" --prefix "$work/install" >/dev/null
export ETRACE_TEST_CLI="$build/etrace"
if [[ ! -x $ETRACE_TEST_CLI ]]; then export ETRACE_TEST_CLI="$build/etrace-tool"; fi
export ETRACE_TEST_ARCHIVE="$PWD/test/toolkit/golden/wait.etrace"
export LD_LIBRARY_PATH="$work/install/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export PKG_CONFIG_PATH="$work/install/lib/pkgconfig"
PYTHONPATH="$PWD/sdk/analyze/python" python3 -B -m unittest discover -s sdk/analyze/python/tests
PYTHONPATH="$PWD/sdk/capture/python" python3 -B -m unittest discover -s sdk/capture/python/tests
cd sdk/analyze/go
export GOTOOLCHAIN=local
go test -mod=readonly -race -count=1 -tags etrace_native ./...
go vet -mod=readonly -tags etrace_native ./...
