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
