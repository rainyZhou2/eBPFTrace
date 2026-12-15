#!/bin/sh
set -eu
cd "$(dirname "$0")"
umask 077
tmp="$(mktemp -d)"
export KUBECONFIG="$tmp/cluster"
export ETRACE_LEASE_DIR="$tmp/lease"
mkdir "$ETRACE_LEASE_DIR"
cluster="etrace-ha-$$"
export KIND_EXPERIMENTAL_DOCKER_NETWORK="$cluster"
docker network create "$cluster" >/dev/null
cleanup() {
    kind delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG"
    docker network rm "$cluster" >/dev/null
    rm -f "$ETRACE_LEASE_DIR/worker.yaml" "$ETRACE_LEASE_DIR/token" "$ETRACE_LEASE_DIR/ca.pem" "$KUBECONFIG"
    rmdir "$ETRACE_LEASE_DIR" "$tmp"
}
trap cleanup EXIT
kind create cluster --name "$cluster" --image "${KIND_IMAGE:-kindest/node:v1.35.0}" \
    --kubeconfig "$KUBECONFIG" --wait 60s
test "$(kubectl config current-context)" = "kind-$cluster"
kubectl apply -f ../../../deploy/k8s/namespace.yaml -f ../../../deploy/k8s/ha/lease-rbac.yaml
kubectl -n etrace create token etrace-graph-worker --duration=10m > "$ETRACE_LEASE_DIR/token"
kubectl -n etrace get configmap kube-root-ca.crt -o 'jsonpath={.data.ca\.crt}' > "$ETRACE_LEASE_DIR/ca.pem"
cp ../../../configs/causality/graph-worker.yaml "$ETRACE_LEASE_DIR/worker.yaml"
cat >> "$ETRACE_LEASE_DIR/worker.yaml" <<EOF
lease:
  k8s_enabled: true
  k8s_namespace: etrace
  k8s_api_server: https://$cluster-control-plane:6443
  k8s_token_file: /lease/token
  k8s_ca_file: /lease/ca.pem
  ttl: 8s
EOF
ETRACE_HA=1 ./run.sh
kubectl -n etrace get leases -o json | python3 -c '
import json, sys
items = json.load(sys.stdin)["items"]
assert len(items) == 1
lease = items[0]
commit = json.loads(lease["metadata"]["annotations"]["etrace.io/publication"])
assert commit["revision"] >= 2 and commit["token"] >= 2 and len(commit["digest"]) == 64
print("PASS: replacement worker published the late revision using Kubernetes Lease CAS")
'
