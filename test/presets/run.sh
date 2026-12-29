#!/usr/bin/env bash
set -euo pipefail
export ETRACE_PRESET_TEST_PROFILE="${ETRACE_PRESET_TEST_PROFILE:-sdk-only}"
options=(--cap-drop ALL)
case "$ETRACE_PRESET_TEST_PROFILE" in
  sdk-only) ;;
  cpu) options+=(--pid host --cap-add BPF --cap-add PERFMON) ;;
  *) echo "Expected sdk-only or cpu" >&2; exit 2 ;;
esac
export CLICKHOUSE_USER=etrace
export CLICKHOUSE_PASSWORD="$(openssl rand -hex 24)"
database=
control=
cleanup() {
  local result=$?
  if [[ "$result" -ne 0 && -n "$control" ]]; then docker logs --tail 40 "$control" >&2 || true; fi
  for id in "$control" "$database"; do
    if [[ -n "$id" ]]; then docker stop -t 3 "$id" >/dev/null; fi
  done
}
trap cleanup EXIT
database=$(docker run --rm -d --network none -v /certs -e CLICKHOUSE_USER -e CLICKHOUSE_PASSWORD \
  --entrypoint sh "${CLICKHOUSE_IMAGE:-clickhouse/clickhouse-server:24.8}" -ec '
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost -addext subjectAltName=DNS:localhost -keyout /tmp/db.key -out /certs/clickhouse-ca.pem
  chown clickhouse /tmp/db.key
  echo "<clickhouse><tcp_port_secure>9440</tcp_port_secure><openSSL><server><certificateFile>/certs/clickhouse-ca.pem</certificateFile><privateKeyFile>/tmp/db.key</privateKeyFile></server></openSSL></clickhouse>" > /etc/clickhouse-server/config.d/tls.xml
  exec /entrypoint.sh')
control=$(docker run --rm -d --network "container:$database" -v /var/run/secrets/kubernetes.io/serviceaccount \
  -v "$PWD/test/presets/control-plane.sh:/control-plane.sh:ro" --entrypoint sh \
  "${KIND_IMAGE:-kindest/node:v1.35.0}" /control-plane.sh)

for n in $(seq 1 65); do
  docker inspect "$control" >/dev/null || exit 1
  if docker exec "$control" test -s /var/run/secrets/kubernetes.io/serviceaccount/token; then break; fi
  sleep 1
done
docker exec "$control" test -s /var/run/secrets/kubernetes.io/serviceaccount/token || exit 1
binary="${BUILD_VOLUME:-etrace-build}:/build:ro"
if [[ -n "${ETRACE_E2E_BINARY:-}" ]]; then binary="$ETRACE_E2E_BINARY:/build/etrace:ro"; fi
docker run --rm "${options[@]}" -e ETRACE_PRESET_TEST_PROFILE --network "container:$database" --volumes-from "$control:ro" --volumes-from "$database:ro" \
  -v "$PWD:/src:ro" -v "$binary" -w /src -e PYTHONPATH=/src/sdk/framework:/src -e PYTHONDONTWRITEBYTECODE=1 \
  -e ETRACE_BINARY=/build/etrace -e KUBERNETES_SERVICE_HOST=127.0.0.1 -e KUBERNETES_SERVICE_PORT=6443 \
  -e CLICKHOUSE_USER -e CLICKHOUSE_PASSWORD "${BUILDER:-etrace-cpp-builder}" python3 test/presets/integration.py
docker exec -w /tmp "$control" kubectl --request-timeout=5s --server=https://127.0.0.1:6443 \
  --certificate-authority=ca.crt --client-certificate=bootstrap.crt --client-key=bootstrap.key \
  get leases.coordination.k8s.io -n default -o json | python3 -c '
import json, re, sys
annotations = (lease["metadata"].get("annotations", {}) for lease in json.load(sys.stdin)["items"])
records = [json.loads(a["etrace.io/publication"]) for a in annotations if "etrace.io/publication" in a]
if len(records) != 1:
    raise SystemExit("Expected a single published Lease")
record = records[0]
if (record["revision"] != 1 or record["cutoff"] <= 0 or record["token"] <= 0 or
        not re.fullmatch("[0-9a-f]{64}", record["digest"])):
    raise SystemExit("Invalid Lease publication")
print("Verified first revision, cutoff, fencing token and digest in Kubernetes")'
