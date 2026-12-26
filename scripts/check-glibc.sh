#!/usr/bin/env bash
set -euo pipefail

if [ $# -lt 1 ]; then
	echo "usage: $0 <elf-binary> [max-glibc-version]" >&2
	exit 2
fi

BIN="$1"
MAX_GLIBC="${2:-2.36}"

if [ ! -f "$BIN" ]; then
	echo "check-glibc: missing binary $BIN" >&2
	exit 1
fi

if command -v readelf >/dev/null 2>&1; then
	VERSIONS=$(readelf --version-info -W "$BIN" 2>/dev/null | grep -oE 'GLIBC_[0-9]+\.[0-9]+(\.[0-9]+)?' | sed 's/^GLIBC_//' | sort -uV || true)
elif command -v objdump >/dev/null 2>&1; then
	VERSIONS=$(objdump -T "$BIN" 2>/dev/null | grep -oE 'GLIBC_[0-9]+\.[0-9]+(\.[0-9]+)?' | sed 's/^GLIBC_//' | sort -uV || true)
else
	echo "check-glibc: neither readelf nor objdump is available" >&2
	exit 1
fi

if [ -z "$VERSIONS" ]; then
	echo "check-glibc: $BIN has no dynamic GLIBC version symbols (static or non-glibc)"
	exit 0
fi

HIGHEST=$(printf '%s\n' "$VERSIONS" | tail -n 1)
TOP=$(printf '%s\n%s\n' "$HIGHEST" "$MAX_GLIBC" | sort -V | tail -n 1)

if [ "$TOP" != "$MAX_GLIBC" ]; then
	echo "check-glibc: FAIL $BIN requires GLIBC_$HIGHEST (exceeds max GLIBC_$MAX_GLIBC)" >&2
	exit 1
fi

echo "check-glibc: OK $BIN max GLIBC_$HIGHEST <= GLIBC_$MAX_GLIBC"
