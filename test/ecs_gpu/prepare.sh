#!/usr/bin/env bash
# Run inside a private staging directory. Never replace the system compiler or loader.
set -euo pipefail
umask 077
export HOME=$PWD TMPDIR=$PWD
mkdir -p extra/nlohmann toolchain rt
download() {
    local url=$1 output=$2 hash=$3 partial="$2.part" attempt rc
    if ! echo "$hash  $output" | sha256sum -c --status - 2>/dev/null; then
        for attempt in 1 2 3; do
            if [[ -f "$partial" ]] && echo "$hash  $partial" | sha256sum -c --status -; then
                break
            fi
            if curl --proto '=https' --proto-redir '=https' -fsSL --connect-timeout 12 \
                --max-time 360 --max-filesize 67108864 --continue-at - "$url" -o "$partial"; then
                echo "$hash  $partial" | sha256sum -c --status - && break
                mv -- "$partial" "$output.rejected.$$"
                echo "digest mismatch for $output" >&2
                return 1
            else
                rc=$?
            fi
            case "$rc" in
                6|7|18|28|52|56) ;;
                *) return "$rc" ;;
            esac
            if (( attempt == 3 )); then return "$rc"; fi
            sleep "$(( attempt * 2 + RANDOM % 3 ))"
        done
        mv -- "$partial" "$output"
    fi
    echo "$hash  $output" | sha256sum -c -
}
export -f download
xargs -n2 -P5 bash -euc 'download "https://archive.ubuntu.com/ubuntu/$2" "$1.deb" "$1"' _ <toolchain.lock
while read -r digest location; do
    dpkg-deb -x "$digest.deb" toolchain
done <toolchain.lock
cp -L toolchain/usr/lib/x86_64-linux-gnu/{ld-linux-x86-64.so.2,libstdc++.so.6,libgcc_s.so.1,libc.so.6,libm.so.6,libisl.so.23,libzstd.so.1} rt/
download https://codeload.github.com/NVIDIA/nccl/tar.gz/refs/tags/v2.29.3-1 nccl-src.tar.gz d1dffc5e9dd059985704f98ff3d8b7e6cf62d20c10a181d427a4e3233f8148f1
tar xzf nccl-src.tar.gz nccl-2.29.3-1/ext-profiler/example
download https://raw.githubusercontent.com/nlohmann/json/v3.12.0/single_include/nlohmann/json.hpp extra/nlohmann/json.hpp aaf127c04cb31c406e5b04a63f1ae89369fccde6d8fa7cdda1ed4f32dfc5de63
