"""Render a tenant-scoped Collector identity and its one-time probe budget."""

import argparse
import hashlib
import json
import re


def render(tenant, namespace, limit, output):
    suffix = hashlib.sha256(tenant.encode()).hexdigest()[:40]
    account = "etrace-plan-" + suffix
    lease = "etrace-budget-" + suffix
    if output == "lease":
        ledger = json.dumps({"limit": limit, "fence": 0, "slots": []}, separators=(",", ":"))
        return {"apiVersion": "coordination.k8s.io/v1", "kind": "Lease", "spec": {},
                "metadata": {"namespace": namespace, "name": lease,
                             "annotations": {"etrace.io/plan-budget": ledger}}}
    if output == "patch":
        return {"spec": {"template": {"spec": {"serviceAccountName": account,
                                               "automountServiceAccountToken": True}}}}
    metadata = {"name": account, "namespace": namespace}
    group = "rbac.authorization.k8s.io"
    return {"apiVersion": "v1", "kind": "List", "items": [
        {"apiVersion": "v1", "kind": "ServiceAccount", "metadata": metadata,
         "automountServiceAccountToken": False},
        {"apiVersion": group + "/v1", "kind": "Role", "metadata": metadata,
         "rules": [{"apiGroups": ["coordination.k8s.io"], "resources": ["leases"],
                    "resourceNames": [lease], "verbs": ["get", "update"]}]},
        {"apiVersion": group + "/v1", "kind": "RoleBinding", "metadata": metadata,
         "subjects": [{"kind": "ServiceAccount", **metadata}],
         "roleRef": {"apiGroup": group, "kind": "Role", "name": account}},
    ]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", choices=("rbac", "lease", "patch"))
    parser.add_argument("--tenant", required=True)
    parser.add_argument("--namespace", default="etrace")
    parser.add_argument("--limit", type=int, default=16)
    args = parser.parse_args()
    if not args.tenant.strip() or len(args.tenant.encode()) > 128 or not args.tenant.isprintable():
        parser.error("invalid tenant")
    if not re.fullmatch(r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?", args.namespace):
        parser.error("invalid namespace")
    if not 1 <= args.limit <= 256:
        parser.error("limit must be between 1 and 256")
    print(json.dumps(render(args.tenant, args.namespace, args.limit, args.output)))


if __name__ == "__main__":
    main()
