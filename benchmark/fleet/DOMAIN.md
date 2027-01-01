# Read-only cross-zone exercise

The observer checks one non-staged graph publication on a dedicated deployment.
It needs three independently verified physical hosts in three availability zones,
one Worker pod, one Keeper voter and one ClickHouse replica per host. The monitored
shard uses the local table `etrace.causality_diagnoses_v1_local`. The intended
failure removes the original publisher and Keeper leader together. Only a
separately authorized site operator can perform the exercise and provide the
workload. The observer issues read requests only. It cannot create a cluster,
isolate a node, trigger a revision or restore service.

## Registration

Before the first publication, have the infrastructure authority seal a private
JSON plan. Retain the exact-byte SHA-256 independently. The verifier requires
the following fields. All times are UTC Unix nanoseconds.

| Fields | Required content |
| --- | --- |
| `schema`, `environment` | `etrace.zone-exercise/v1`, `dedicated_hardware` |
| `run_id`, `attempt_id`, `authority`, `observer`, `injector` | Fresh run and attempt IDs, three distinct operator identities |
| `start_ns`, `expires_ns`, `clock_error_ns` | Observation window and measured upper bound for observer to audit clock skew (1 ns to 1 s) |
| `tenant`, `job`, `window_begin_ns`, `window_end_ns`, `diagnosis_id` | Exact job scope and 64-character lowercase hex diagnosis ID used by the graph worker |
| `api`, `api_port`, `cluster_uid`, `namespace` | Kubernetes API DNS name and integer HTTPS port, kube-system namespace UID, Worker namespace |
| `keeper_port`, `clickhouse_port`, `victim` | Secure Keeper client port, ClickHouse HTTPS port and registered victim node name |
| `hosts` | Array of three host records described below |

Each host record needs unique `node`, `node_uid`, `provider_id` (exact Kubernetes
providerID), `physical_host`, `zone` (topology.kubernetes.io/zone), `worker` (Pod
name), `pod_uid`, `holder` (configured Worker ID), `keeper` (direct voter DNS name),
`server_id` (positive integer), `clickhouse` (direct replica DNS name), and
`replica` (ClickHouse replica name). Use the scheduler or provider inventory
to attest physical placement, DNS mapping and ensemble membership. A VM UID,
node label or Pod name alone cannot prove physical independence. Share the
plan with the observer only through the trusted registration channel.

Use a POSIX host with Python 3.10+ outside all three failure domains. Supply
`kube`, `clickhouse` and `keeper` client identities in a private directory.
For each service provide `SERVICE-ca.pem`, `SERVICE.pem` and `SERVICE.key`.
Use dedicated, least-privilege identities. The API identity needs get access to
kube-system namespace, the three nodes, Worker pods and the single graph Lease.
Use [ClickHouse X.509](https://clickhouse.com/docs/concepts/features/security/external-authenticators/ssl-x509)
with SELECT on the local table and
[system.replicas](https://clickhouse.com/docs/operations/system-tables/replicas).
Bound the read-only user's execution time, rows and memory on the server.
The [Keeper client endpoint](https://clickhouse.com/docs/guides/oss/deployment-and-scaling/keeper)
must support TLS and read-only `conf` and `mntr` commands. Each network operation
has a three-second timeout and each phase a 60-second deadline. Avoid ingress
proxies and virtual IPs. Require a direct route to each registered service.

## Capture and review

Keep all artifacts and keys outside version control. Run from the repository
root. Set `DIR` to a new private directory and retain each returned pin externally.
Each command runs once, after the relevant external action. No automatic
retry, injection or rollback occurs.

```sh
capture_phase() {
  python3 benchmark/fleet/domain_capture.py "$PLAN" "$1" "$DIR" \
    --plan-sha256 "$PLAN_SHA256" --certs "$CERTS" --clickhouse-user "$READER" "${@:2}"
}

# After the registered victim publishes the first revision.
capture_phase healthy

# After the external operator isolates that host and both survivors converge.
capture_phase isolated --prior-sha256 "$HEALTHY_SHA256"

# After the workload produces the next revision while isolation persists.
capture_phase takeover --prior-sha256 "$ISOLATED_SHA256"

# After the site restores the host and its replica catches up.
capture_phase restored --prior-sha256 "$TAKEOVER_SHA256"
```

Use Bash for the helper above. The victim's API Ready condition must be Unknown
or False. Its two direct client ports must time out or refuse TCP connections.
All survivors must agree on one Keeper leader and the expected synchronized
follower count, exact active replica map and revision history. The same Pod and
Lease UIDs must survive the exercise. An endpoint returning invalid TLS, an
expired session on a survivor, a missing Pod, a staged publication root, a
changing Lease during a phase or more than 128 revisions prevents acceptance.
Keep all failed attempts and start a newly registered run after recovery.

The Worker clears holderIdentity on release. Have the independent API auditor
export the two successful Lease commit updates from the Kubernetes
RequestResponse audit stream as individual JSON objects. Preserve auditID,
request and completion timestamps, objectRef, responseStatus, requestObject,
responseObject and authenticated Pod UID in user.extra. Require a bound
service account token with Pod UID evidence. The evaluator needs both pins
from the audit authority. Protect the exports like other control-plane logs.

```sh
python3 benchmark/fleet/domain_review.py "$PLAN" "$DIR" \
  --plan-sha256 "$PLAN_SHA256" --restored-sha256 "$RESTORED_SHA256" \
  --commits "$FIRST_EVENT" "$NEXT_EVENT" \
  --commit-sha256 "$FIRST_EVENT_SHA256" "$NEXT_EVENT_SHA256" --out "$DIR/review.json"
```

A successful review reports `OBSERVED` and keeps `release_eligible=false`.
It establishes a sampled change of publisher and a surviving Keeper majority
with storage convergence for this job. It cannot prove continuous availability,
an entire zone outage, stale-write rejection, control-plane HA, recovery after
loss of a Keeper majority, or service-wide RTO/RPO. Retain the independent
failure-controller log and run the separate [fleet exercises](SCALE.md).
Offline regression runs with
`python3 -m unittest discover -s benchmark/fleet -p 'test_domain_review.py'`.
