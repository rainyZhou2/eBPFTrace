#!/bin/sh
set -eu
cd "$(dirname "$0")"
umask 077
tmp="$(mktemp -d)"
export KUBECONFIG="$tmp/cluster"
export ETRACE_LEASE_DIR="$tmp/lease"
mkdir "$ETRACE_LEASE_DIR"
cluster="etrace-ha-$(openssl rand -hex 8)"
export KIND_EXPERIMENTAL_DOCKER_NETWORK="$cluster"
docker network create "$cluster" >/dev/null
cleanup() {
    kind delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG" || echo "Kind cleanup failed for $cluster" >&2
    docker network rm "$cluster" >/dev/null || echo "Network cleanup failed for $cluster" >&2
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
ETRACE_HA=1 ETRACE_SCALE=0 ETRACE_REPLICATED=0 ETRACE_KERNEL=0 ETRACE_CPU_BENCH=0 ETRACE_FAILURES=0 ./run.sh
