#!/bin/bash
# Use a verified Ubuntu perf executable only for self-launched test commands.
set -euo pipefail
umask 077
export HOME=$PWD TMPDIR=$PWD/tmp
mkdir -p perf-runtime
base=https://archive.ubuntu.com/ubuntu
download() {
    curl --proto '=https' --proto-redir '=https' -fsSL --connect-timeout 10 --max-time 90 --retry 1 "$base/$1" -o "$2"
}
cd perf-runtime
if [[ ! -e InRelease ]]; then download dists/jammy/InRelease InRelease; fi
gpgv --keyring /usr/share/keyrings/ubuntu-archive-keyring.gpg InRelease
index=main/binary-amd64/Packages.xz
digest=$(awk -v f="$index" 'length($1)==64 && $3==f {print $1}' InRelease)
[[ $digest =~ ^[a-f0-9]{64}$ ]]
if [[ ! -e Packages.xz ]]; then download "dists/jammy/$index" Packages.xz; fi
echo "$digest  Packages.xz" | sha256sum -c -
for pkg in linux-tools-5.15.0-25 "$@"; do
    [[ $pkg =~ ^[[:alnum:]_.+-]+$ ]]
    meta=$(xzcat Packages.xz | awk -v RS='' -v name="$pkg" '$2==name {print}')
    file=$(awk '$1=="Filename:" {print $2}' <<<"$meta")
    sum=$(awk '$1=="SHA256:" {print $2}' <<<"$meta")
    [[ $file =~ ^pool/main/ && $sum =~ ^[a-f0-9]{64}$ ]]
    echo "$sum $file"
    if [[ ! -e "$pkg.deb" ]]; then download "$file" "$pkg.deb"; fi
    echo "$sum  $pkg.deb" | sha256sum -c -
    dpkg-deb -x "$pkg.deb" .
done
cd ..
perf=$PWD/perf-runtime/usr/lib/linux-tools-5.15.0-25/perf
export LD_LIBRARY_PATH="$PWD/perf-runtime/usr/lib/x86_64-linux-gnu"
ldd "$perf" | awk '/not found/'
"$perf" --version
test ! -e data/modes.log
mkdir data/perf
printf xq | "$perf" stat -x, -e task-clock,context-switches,cpu-migrations,page-faults,minor-faults,major-faults,cycles,instructions \
    -o data/perf/control.csv -- python3 -B test/ecs_gpu/host/workload.py data/perf >data/perf/timeline.json
cat data/perf/control.csv
