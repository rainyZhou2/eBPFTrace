#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Execute inside the private ECS staging directory containing tensor/ and deps/.
set -euo pipefail
umask 077
base=$(cd "$(dirname "$0")" && pwd)
export HOME=$PWD TMPDIR=$PWD PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1
export PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_NO_CACHE_DIR=1
mkdir -p vllm-wheels
wheelhouse=$PWD/vllm-wheels
[[ ! -e vllm-python ]] || { echo "Choose a fresh staging directory" >&2; exit 2; }
while read -r sha bytes url; do
    name=${url##*/}
    target=$wheelhouse/$name
    if [[ $name == triton-* && ( -d tensor/triton || -d deps/triton ) ]]; then
        continue
    fi
    if [[ ! -e $target ]]; then
        if [[ ! -f $target.part || $(stat -c %s "$target.part") != "$bytes" ]]; then
            curl --proto '=https' --proto-redir '=https' -fsSL --connect-timeout 10 --max-time 1800 \
                --speed-limit 1024 --speed-time 60 --max-filesize "$bytes" --continue-at - \
                --output "$target.part" "$url"
        fi
        echo "$sha  $target.part" | sha256sum -c -
        mv "$target.part" "$target"
    fi
    echo "$sha  $target" | sha256sum -c -
done < "$base/large-wheels.lock"
download=(python3 -m pip download --only-binary=:all: --timeout 60 --retries 2 -d "$wheelhouse")
# Install consumers of torch without recursively fetching a second CUDA runtime.
"${download[@]}" --no-deps torchvision==0.22.1 torchaudio==2.7.1 \
    compressed-tensors==0.10.2 xgrammar==0.1.21
"${download[@]}" -r "$base/requirements.txt"
# Keep a replayable record of the resolved wheels, including transitive dependencies.
sha256sum "$wheelhouse"/*.whl > vllm-sha256.txt
python3 -m pip install --no-index --no-deps --no-compile --target "$PWD/vllm-python" "$wheelhouse"/*.whl
du -sh vllm-python vllm-wheels
