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

## Admission, recovery and device inventory

* Set `agent.recoveryBytesPerSecond` only with the gRPC exporter. Zero retains FIFO dispatch. A positive limit meters retries and backlog across the Agent. Reserve capacity for current traffic and monitor WAL age and `etrace_agent_recovery_charged_bytes_total`.
* Follow the [host budget](../../scripts/presets/README.md) resource keys under `agent.hostBudget`. Set all seven `capacity` and `base` dimensions and the six dynamic session limits under `agent.control.sessionBudget` when control is enabled. Pre-create a persistent private `host-budget` directory under `agent.hostSpoolPath`, with mode 0700 and the service UID. Use the same host ledger for every participating instance.
* Set `agent.planPermits` only with multi-binding identity and a host budget. Configure `authority`, `site`, `rack`, `domains` and `topologyVersion` for a homogeneous placement. Pre-provision the [static grants](../../scripts/presets/GRANTS.md) under /var/lib/etrace-permits on each host. The Agent mounts them read-only. Check the v2 permit scope digest and stop new activations before rolling back. Retain the consumed-grant ledger.
* Enable `graphWorker.partition.devicePages` with `graphWorker.inventoryClaim` pointing to the trusted journal volume. Each replica needs the same immutable cutoff records. The mount is read-only. Use UID 65532, a 0700 directory and 0600 files. Configure leased partition publication separately for large windows.
* `graphWorker.workerJobs` restricts ClickHouse job selection. Set `graphWorker.costScheduling.enabled` and optional `weights` entries with a unique job and integer weight from 1 to 64. Keep `batchLimit` within `capacity`. The default cost units are 1 MiB of server reads and 10 ms of thread CPU. Dispatch accounting is local to each worker. It cannot enforce a global cross-tenant quota.

Roll out the supporting binaries before enabling these options. Check metrics and admitted scopes on a single node and worker pool, then expand. Disable optional fields before a binary downgrade and retain journals and unacknowledged WAL records.
