# eTrace Helm Chart

Production Kubernetes Helm Chart for **eTrace** (`agent`, `collector`, `graph-worker`, and `query`), compliant with CNCF / Artifact Hub packaging standards.

## Key Features

- **mTLS & cert-manager Hot Rotation by Default**: `tls.enabled: true` and `tls.certManager.enabled: true` provision and automatically rotate server/client X.509 certificates for `Agent ↔ Collector` and `Query`, backed by gRPC `FileWatcherCertificateProvider` zero-downtime reloads. Plaintext credentials fail closed unless `tls.allowInsecure: true` is explicitly set.
- **External Secret Integration**: Reference pre-provisioned Kubernetes Secrets via `auth.existingSecret`, `clickhouse.existingSecret`, `causality.existingSecret`, and `tls.*.existingSecret`.
- **Single-Knob Fleet Sizing (`global.clusterTier`)**:
  - `small` (`<= 32` nodes): Single-replica control plane, single-writer `graph-worker` (`lease.k8s_enabled: false`), 256 MiB agent spool.
  - `medium` (`32..512` nodes, default): 3 collectors (HPA 3–12, PDB), 2 query replicas, 2 HA `graph-worker` replicas with auto-mounted `coordination.k8s.io/leases` RBAC.
  - `large` (`512+` nodes): 5 collectors (HPA 5–24, PDB), 3 query replicas (HPA 3–10), 3 HA `graph-worker` replicas, 1 GiB agent spool.
- **Kernel Capability Preflight**: The `kernel-preflight` InitContainer verifies `/sys/kernel/btf/vmlinux` and cgroup v2 on each host. Incompatible nodes emit a `Warning` Event (`reason: KernelIncompatible`) and park cleanly without `CrashLoopBackOff` noise.
- **Prometheus & Grafana Out of the Box**: Toggle `observability.serviceMonitor.enabled`, `observability.prometheusRule.enabled`, and `observability.grafanaDashboard.enabled`.

## Quick Install

```sh
helm install etrace oci://ghcr.io/rainyzhou2/charts/etrace \
  --namespace etrace --create-namespace \
  --set global.clusterTier=medium \
  --set auth.existingSecret=etrace-secrets \
  --set clickhouse.existingSecret=etrace-clickhouse
```

## Multi-process controls

Multi-binding is opt-in. Upgrade the CRDs, Operator and full Linux agents together using a dedicated collector tenant. Keep the controller in single mode during the upgrade. Create a versioned, immutable ConfigMap in the agent namespace with a key for each Kubernetes Node name and the corresponding Node UID as its value. Restrict writes to the infrastructure administrator. Set `agent.control.multiBindings.enabled=true`, `agent.control.multiBindings.nodeUIDConfigMap` to this ConfigMap name, `agent.control.multiBindings.clusterUID` to the trusted cluster identity, and `agent.control.multiBindings.tenant` to the tenant associated with the ingest credential. Control must use client certificates and a separate token.

The agent reads only its named entry on startup and refuses to start if it is absent. Replace the map and roll the DaemonSet when a Node is recreated. Ensure the agent can see the host PID namespace and the unified cgroup hierarchy under the same paths as the host. A private cgroup namespace that obscures the workload path prevents activation. Test this on a single authorized node before enabling a multi policy. Follow [binding protocol and rollback](../../src/agent/bindings.md) and [Fleet policy guidance](../../docs/fleet.md).
