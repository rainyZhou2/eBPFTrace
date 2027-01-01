#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
umask 077
[[ $# == 1 || $# == 2 ]] || { echo "usage: $0 NEW_DIRECTORY [BASE_COMMIT]" >&2; exit 2; }
mkdir -m 0700 -- "$1"
out=$(cd -- "$1" && pwd -P)
cd "$(dirname "$0")/../../.."
flags=(-g -O2 -Wall -Werror -target bpfel -D__TARGET_ARCH_x86 "-I/usr/include/$(uname -m)-linux-gnu")
clang "${flags[@]}" -c src/agent/source/offcpu/bpf/offcpu.bpf.c -o "$out/offcpu.bpf.o"
clang "${flags[@]}" -c src/agent/source/linux/linux.bpf.c -o "$out/linux.bpf.o"
cpp=("${CXX:-g++}" -std=c++20 -O1 -Wall -Wextra -Werror -I src test/ecs_gpu/bpf/mapcheck.cpp)
source_file=src/agent/source/offcpu/bpf_object.cpp
"${cpp[@]}" "$source_file" -lbpf -lelf -lz -o "$out/fixed"
if [[ $# == 2 ]]; then
    [[ $2 =~ ^[0-9a-f]{40}$ ]] || { echo "expected a full commit ID" >&2; exit 2; }
    git show "$2:$source_file" | "${cpp[@]}" -x c++ - -lbpf -lelf -lz -o "$out/baseline"
    printf '%s\n' "$2" > "$out/baseline.txt"
fi
sha256sum "$source_file" test/ecs_gpu/bpf/mapcheck.cpp > "$out/sources.sha256"
(cd "$out" && sha256sum fixed *.bpf.o > artifacts.sha256 && if [[ -f baseline ]]; then sha256sum baseline >> artifacts.sha256; fi)
