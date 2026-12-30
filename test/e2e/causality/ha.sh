#!/bin/sh
set -eu
cd "$(dirname "$0")"
umask 077
case "${ETRACE_HA_SCOPE:-full}" in
    full) ;;
    services) test "${ETRACE_LARGE_HA:-0}" = 0 ;;
    *) exit 2 ;;
esac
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
    rm -f "$ETRACE_LEASE_DIR/collector-token" "$ETRACE_LEASE_DIR/namespace"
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
if [ "${ETRACE_SHARD_HA:-0}" = 1 ]; then
    cat >> "$ETRACE_LEASE_DIR/worker.yaml" <<EOF
stage_results: true
partition_shards: 2
partition_min_events: 1
partition_cluster_uid: $cluster
partition_routing_epoch: 1
partition_publish: true
EOF
fi
cat >> "$ETRACE_LEASE_DIR/worker.yaml" <<EOF
lease:
  k8s_enabled: true
  k8s_namespace: etrace
  k8s_api_server: https://$cluster-control-plane:6443
  k8s_token_file: /lease/token
  k8s_ca_file: /lease/ca.pem
  ttl: 8s
EOF
if [ "${ETRACE_LARGE_HA:-0}" = 1 ]; then
    test "${ETRACE_SHARD_HA:-0}" = 1
    sh large.sh
    exit 0
fi
export ETRACE_SCALE=0 ETRACE_REPLICATED=0 ETRACE_CPU_BENCH=0 ETRACE_FAILURES=0 ETRACE_EVIDENCE=0
if [ "${ETRACE_QUOTA_HA:-0}" = 1 ]; then
    quota() {
        python3 ../../../deploy/k8s/ha/plan-budget.py --tenant isolated --namespace etrace-quota "$1"
    }
    kubectl create namespace etrace-quota
    quota rbac | kubectl apply -f -
    quota_lease=$(quota lease | kubectl create -f - -o jsonpath='{.metadata.name}')
    quota_account=$(quota patch | python3 -c 'import json,sys;print(json.load(sys.stdin)["spec"]["template"]["spec"]["serviceAccountName"])')
    kubectl -n etrace-quota create token "$quota_account" --duration=10m > "$ETRACE_LEASE_DIR/collector-token"
    printf 'etrace-quota' > "$ETRACE_LEASE_DIR/namespace"
fi
ETRACE_HA=1 ETRACE_KERNEL=0 ETRACE_PLAN_LEASE=0 ./run.sh
if [ "${ETRACE_QUOTA_HA:-0}" = 1 ]; then
    kubectl --request-timeout=15s -n etrace-quota get lease "$quota_lease" -o json | python3 -c '
import json,sys
annotations=json.load(sys.stdin)["metadata"]["annotations"]
owners=json.loads(annotations["etrace.io/fact-slots"])["slots"]
assert len(owners)==2 and len(set(s[:32] for s in owners))==2 and all(len(s)==64 for s in owners)
assert json.loads(annotations["etrace.io/plan-budget"])["slots"]==[]
print("Verified two Collector grants and the independent probe budget")'
fi

if [ "${ETRACE_HA_SCOPE:-full}" = services ]; then
    echo "Completed service fault checks. Kernel probe reservations require the full Linux suite."
    exit 0
fi

budget() {
    python3 ../../../deploy/k8s/ha/plan-budget.py --tenant isolated --namespace etrace-plans "$1"
}
kubectl create namespace etrace-plans
budget rbac | kubectl apply -f -
lease=$(budget lease | kubectl create -f - -o jsonpath='{.metadata.name}')
account=$(budget patch | python3 -c 'import json,sys;print(json.load(sys.stdin)["spec"]["template"]["spec"]["serviceAccountName"])')
identity="system:serviceaccount:etrace-plans:$account"
kubectl -n etrace-plans auth can-i update "leases.coordination.k8s.io/$lease" --as="$identity"
test "$(kubectl -n etrace-plans auth can-i update leases.coordination.k8s.io/unrelated --as="$identity")" = no
test "$(kubectl -n etrace-plans auth can-i create leases.coordination.k8s.io --as="$identity")" = no
kubectl -n etrace-plans create token "$account" --duration=10m > "$ETRACE_LEASE_DIR/collector-token"
printf 'etrace-plans' > "$ETRACE_LEASE_DIR/namespace"
ETRACE_HA=0 ETRACE_KERNEL=1 ETRACE_PLAN_LEASE=1 ./run.sh
kubectl --request-timeout=15s -n etrace-plans get lease "$lease" -o json | python3 -c '
import json,sys
ledger = json.loads(json.load(sys.stdin)["metadata"]["annotations"]["etrace.io/plan-budget"])
if ledger["limit"] != 16 or ledger["fence"] < 1 or not ledger["slots"]:
    sys.exit("missing Collector probe reservation")
print("PASS: tenant-scoped Kubernetes probe lease, restricted RBAC and persisted fence")'
