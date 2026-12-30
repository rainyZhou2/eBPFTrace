#!/usr/bin/env bash
set -euo pipefail
full=${1:?full build directory}
tool=${2:?local tool build directory}
out=${3:?output directory}
arch=${4:?linux architecture}
case "$arch:$(uname -m)" in
    amd64:x86_64|arm64:aarch64) ;;
    *) echo "host architecture mismatch" >&2; exit 2 ;;
esac

test "$("$full/etrace" version)" = "$("$tool/etrace-tool" version)"
mkdir -p "$out"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
dest="$work/etrace"
cmake --install "$tool" --prefix "$dest" >/dev/null
install -m 755 "$full/etrace" "$dest/bin/etrace"
install -m 644 LICENSE NOTICE "$dest/"
sdk="$dest/share/etrace/sdk"
mkdir -p "$sdk/go" "$sdk/python/etrace_analyze" "$sdk/python/tests" "$dest/share/etrace/archive/v1"
install -m 644 sdk/analyze/go/{go.mod,README.md,*.go} "$sdk/go/"
install -m 644 sdk/analyze/python/{pyproject.toml,README.md} "$sdk/python/"
install -m 644 sdk/analyze/python/etrace_analyze/*.py "$sdk/python/etrace_analyze/"
install -m 644 sdk/analyze/python/tests/*.py "$sdk/python/tests/"
mkdir -p "$sdk/capture/python/etrace_capture" "$sdk/capture/python/tests"
install -m 644 sdk/capture/python/{pyproject.toml,README.md} "$sdk/capture/python/"
install -m 644 sdk/capture/python/etrace_capture/*.py "$sdk/capture/python/etrace_capture/"
install -m 644 sdk/capture/python/tests/*.py "$sdk/capture/python/tests/"
install -m 644 api/proto/etrace/archive/v1/{*.proto,README.md} "$dest/share/etrace/archive/v1/"
cp scripts/presets/README.md "$dest/share/etrace/local.md"
install -m 644 scripts/presets/GRANTS.md "$dest/share/etrace/"
cp docs/reliability.md "$dest/share/etrace/"
tools="$dest/share/etrace"
mkdir -p "$tools/scripts/presets" "$tools/benchmark/diagnosis" "$tools/benchmark/toolkit"
install -m 644 scripts/presets/{README.md,GRANTS.md,*.py} "$tools/scripts/presets/"
install -m 644 benchmark/diagnosis/{allocation,assurance,bounded}.py "$tools/benchmark/diagnosis/"
install -m 644 benchmark/toolkit/{README.md,scheduler.py,scheduler_tls.py,bundle_transfer.py,kubernetes_job.py} "$tools/benchmark/toolkit/"
install -m 755 benchmark/toolkit/{cluster_capture,cluster_node}.py "$tools/benchmark/toolkit/"
(cd "$tools" && python3 -B -m scripts.presets --help >/dev/null && python3 -B -m scripts.presets allocate --help >/dev/null && python3 -B -m scripts.presets revision --help >/dev/null && python3 -B benchmark/toolkit/cluster_capture.py --help >/dev/null && python3 -B benchmark/toolkit/cluster_node.py --help >/dev/null)
(
    cd "$dest"
    bin/etrace version > VERSION
    for artifact in bin/etrace bin/etrace-tool lib/libetrace_analyze.so.1; do
        echo "$artifact"
        readelf -d "$artifact" | grep 'NEEDED' | sed -E 's/.*\[(.*)\].*/  \1/'
    done > DEPENDENCIES
    for exe in etrace etrace-tool; do
        "bin/$exe" inspect --input share/etrace/examples/wait.etrace --verify > "$work/$exe.inspect"
        "bin/$exe" analyze --input share/etrace/examples/wait.etrace > "$work/$exe.json"
    done
    cmp "$work/etrace.json" "$work/etrace-tool.json"
    cmp "$work/etrace.inspect" "$work/etrace-tool.inspect"
    find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS
    sha256sum --check --quiet SHA256SUMS
)
name="etrace-toolkit-linux-$arch.tar.gz"
tar --sort=name --mtime="@${SOURCE_DATE_EPOCH:-0}" --owner=0 --group=0 --numeric-owner -C "$work" -cf - etrace | gzip -n > "$work/$name"
(cd "$work" && sha256sum "$name" > "$name.sha256")
install -m 644 "$work/$name" "$work/$name.sha256" "$out/"
(cd "$out" && sha256sum --check "$name.sha256")
