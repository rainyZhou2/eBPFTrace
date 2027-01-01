#!/bin/bash
# A fresh sysfs mount reflects the interfaces of the new network namespace.
set -euo pipefail
exec unshare --mount --propagation private --net -- sh -ec '
    test "$(readlink /proc/self/ns/mnt)" != "$1"
    test "$(readlink /proc/self/ns/net)" != "$2"
    mount -t sysfs -o ro,nosuid,nodev,noexec sysfs /sys
    shift 2
    exec "$@"
' sh "$(readlink /proc/self/ns/mnt)" "$(readlink /proc/self/ns/net)" "$@"
