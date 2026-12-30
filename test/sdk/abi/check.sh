#!/usr/bin/env bash
set -euo pipefail
build=${1:?supply the build directory}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cmake --install "$build" --prefix "$work/install"
cmake -S test/sdk/abi -B "$work/client" -DCMAKE_PREFIX_PATH="$work/install"
cmake --build "$work/client"
export PKG_CONFIG_PATH="$work/install/lib/pkgconfig"
pkg-config --exists etrace-analyze
if nm -D --defined-only "$work/install/lib/libetrace_analyze.so.1" | grep -Ev ' (ETRACE_1.0|et_[a-z_0-9]+@@ETRACE_1.0)$'; then
    exit 1
fi
fixture=test/toolkit/golden/wait.etrace
"$work/client/abi_client" "$fixture" > "$work/c.json"
"$work/client/cpp_client" "$fixture" > "$work/cpp.json"
cmp "$work/c.json" "$work/cpp.json"
impact=test/sdk/abi/impact.json
options=$(printf '{"schema":"etrace.analyze/v1","mode":"derive","input_kind":"archive","impact":%s}' "$(cat "$impact")")
"$work/client/abi_client" "$fixture" "$options" > "$work/impact-c.json"
"$work/client/cpp_client" "$fixture" "$options" > "$work/impact-cpp.json"
cmp "$work/impact-c.json" "$work/impact-cpp.json"
"$work/client/abi_stress" "$work/install/lib/libetrace_analyze.so.1" "$fixture"
cli=$build/etrace
if [[ ! -x $cli ]]; then cli=$build/etrace-tool; fi
if [[ -x $cli ]]; then
    "$cli" analyze --input "$fixture" --format json > "$work/cli.json"
    python3 test/toolkit/semantic_diff.py --input "$fixture" --baseline-build C --candidate-build CLI "$work/c.json" "$work/cli.json"
    "$cli" analyze --input "$fixture" --derive --impact "$impact" > "$work/impact-cli.json"
    python3 test/toolkit/semantic_diff.py --input "$fixture" --baseline-build C --candidate-build CLI "$work/impact-c.json" "$work/impact-cli.json"
fi
