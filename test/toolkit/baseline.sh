#!/usr/bin/env bash
set -euo pipefail
umask 077
candidate=${1:?supply the candidate CLI}
shift
baseline=1ad117f05c862838dfb49747cea76cbd371651bf
client=b68592f25a8a8f6f8eb757daa2b7d06101d9821e
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
extract() {
    local destination=$1
    shift
    mkdir "$destination"
    git -c safe.directory=/src archive "$@" | tar -x -C "$destination"
}

if [[ -z ${TOOLKIT_BASELINE:-} ]]; then
    extract "$work/source" "$baseline"
    cmake -S "$work/source" -B "$work/legacy" "$@" -DETRACE_VERSION="${baseline:0:7}" \
        -DETRACE_BUILD_TESTS=OFF -DCMAKE_BUILD_TYPE=Debug -DCMAKE_CXX_FLAGS_DEBUG=-O0
    cmake --build "$work/legacy" --target etrace --parallel "${TOOLKIT_JOBS:-3}"
    TOOLKIT_BASELINE=$work/legacy/etrace
fi
python3 -B test/toolkit/compat.py "$candidate" --baseline "$TOOLKIT_BASELINE" --baseline-version "${baseline:0:7}"

# The analysis ABI was introduced after the replay baseline. Compile the first shipped clients unchanged.
extract "$work/client" "$client" sdk/analyze/include test/sdk/abi
export LD_LIBRARY_PATH=/build/sdk/analyze
input=test/toolkit/golden/wait.etrace
"$candidate" analyze --input "$input" > "$work/cli.json"
for source in abi.c client.cpp; do
    compiler=(cc -std=c11)
    if [[ $source == *.cpp ]]; then compiler=(c++ -std=c++20); fi
    "${compiler[@]}" -I"$work/client/sdk/analyze/include" "$work/client/test/sdk/abi/$source" \
        -L"$LD_LIBRARY_PATH" -letrace_analyze -o "$work/consumer"
    "$work/consumer" "$input" > "$work/client.json"
    python3 -B test/toolkit/semantic_diff.py --input "$input" --baseline-build "${client:0:7}/$source" \
        --candidate-build "$("$candidate" version)" "$work/client.json" "$work/cli.json"
done
