#!/usr/bin/env bash
set -euo pipefail
control=$(docker run --rm -d --network none -v /var/run/secrets/kubernetes.io/serviceaccount \
  -v "$PWD/test/presets/control-plane.sh:/control-plane.sh:ro" --entrypoint sh \
  "${KIND_IMAGE:-kindest/node:v1.35.0}" /control-plane.sh)
cleanup() {
  local status=$?
  if [[ "$status" -ne 0 ]]; then docker logs --tail 15 "$control" >&2 || true; fi
  docker stop -t 3 "$control" >/dev/null
}
trap cleanup EXIT
for n in $(seq 1 65); do
  docker inspect "$control" >/dev/null
  if docker exec "$control" test -s /var/run/secrets/kubernetes.io/serviceaccount/token; then break; fi
  sleep 1
done
docker exec "$control" test -s /var/run/secrets/kubernetes.io/serviceaccount/token
docker run --rm --cap-drop ALL --network "container:$control" --volumes-from "$control:ro" \
  -v "$PWD:/src:ro" -w /src -e PYTHONPATH=/src -e PYTHONDONTWRITEBYTECODE=1 \
  -e KUBERNETES_SERVICE_HOST=127.0.0.1 -e KUBERNETES_SERVICE_PORT=6443 \
  "${BUILDER:-etrace-cpp-builder}" python3 test/presets/grant_lease_integration.py
