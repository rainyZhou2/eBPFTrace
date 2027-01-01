#!/bin/bash
# Read and write only an ordinary file under the private acceptance root.
set -euo pipefail
umask 077
export HOME=$PWD TMPDIR=$PWD/tmp
fio=$PWD/fio-src/src/fio
root=$PWD/data/fio
mkdir "$root"
findmnt -n -o SOURCE,FSTYPE -T "$root" > "$root/filesystem.txt"
lsblk -b -o NAME,TYPE,SIZE,MODEL,ROTA > "$root/devices.txt"
work=$(mktemp -d "$TMPDIR/fio-XXXXXXXX")
trap 'rm -f -- "$work/test.dat" "$work/local-etrace-host-0-verify.state"; rmdir -- "$work"' EXIT
cd "$work"
iostat -yx 1 12 > "$root/iostat.txt" &
stats=$!
args=(--name=etrace-host --filename="$work/test.dat" --size=32M --thread=1 --direct=1 --ioengine=io_uring
      --output-format=json --numjobs=1 --group_reporting --randseed=493 --eta=never --exitall_on_error=1)
"$fio" "${args[@]}" --rw=write --bs=128k --verify=crc32c --do_verify=1 --verify_state_save=0 --end_fsync=1 --output="$root/preflight.json"
for rw in write read randwrite randread; do
    for depth in 1 8; do
        bs=128k
        if [[ $rw == rand* ]]; then bs=4k; fi
        "$fio" "${args[@]}" "--rw=$rw" "--bs=$bs" "--iodepth=$depth" --runtime=1 --time_based \
            --rate=32M --end_fsync=1 --output="$root/$rw-$depth.json"
    done
done
wait "$stats"
python3 - "$root" <<'PY'
import json,sys
from pathlib import Path
rows = []
for path in sorted(Path(sys.argv[1]).glob('*.json')):
    job = json.loads(path.read_text())['jobs'][0]
    if job['error'] or not (job['write']['io_bytes'] + job['read']['io_bytes']):
        raise ValueError('empty or failed job', path.name)
    for mode in ('read','write'):
        stat = job[mode]
        if stat['io_bytes']:
            rows.append(dict(job=path.name,mode=mode,bytes=stat['io_bytes'],iops=stat['iops'],
                             bw_bytes=stat['bw_bytes'],p99_clat_ns=stat['clat_ns']['percentile']['99.000000']))
if len(rows) < 10:
    raise ValueError('incomplete fio matrix')
Path(sys.argv[1], 'summary.json').write_text(json.dumps(rows,indent=2))
PY
