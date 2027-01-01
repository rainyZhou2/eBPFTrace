#!/bin/bash
# Keep eTrace's host locks in one shared test directory across all measurement arms.
set -euo pipefail
umask 077
root=$(cd -- "$(dirname -- "$0")" && pwd -P)
[[ -O $root && ! -L $root && $(stat -c %a "$root") == 700 && ! -e /run/etrace ]]
mkdir -p "$root/locks" "$root/tmp"
export TMPDIR="$root/tmp" PYTHONDONTWRITEBYTECODE=1
exec unshare --mount --propagation private -- sh -ec '
    test "$(readlink /proc/self/ns/mnt)" != "$1"
    mount --bind "$2" /run
    shift 2
    exec "$@"
' sh "$(readlink /proc/self/ns/mnt)" "$root/locks" "$@"
