#!/usr/bin/env bash
# Run inside a private staging directory. Never replace the system compiler or loader.
set -euo pipefail
umask 077
export HOME=$PWD TMPDIR=$PWD
mkdir -p extra/nlohmann toolchain rt
download() {
    local url=$1 output=$2 hash=$3
    if ! echo "$hash  $output" | sha256sum -c --status - 2>/dev/null; then
        curl --proto '=https' --proto-redir '=https' -fsSL --connect-timeout 12 --max-time 160 --retry 2 "$url" -o "$output"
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
