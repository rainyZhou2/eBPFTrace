# Trace and profile interoperability

## Choose the data path

The eTrace Collector accepts OTLP **traces**. For OTLP **profiles**, deploy an external endpoint. The [agent configuration](agent.yaml) sends HTTP protobuf to Pyroscope. The agent has one exporter. Switching an existing agent from `grpc` to this configuration stops delivery of its native batches to eTrace. Keep the native exporter for installations that need job facts, control sessions, graph evidence or ClickHouse-backed wait queries.

| Path | Destination | What to verify |
| --- | --- | --- |
| Native agent `grpc` | eTrace Collector and ClickHouse | Wait events, scoped evidence and graph reports |
| Agent `otlp` with profiles enabled | Pyroscope `POST /v1development/profiles` | Stack frames and wait duration in the correct tenant |
| Agent `pyroscope` | Pyroscope `POST /push.v1.PusherService/Push` | Aggregated pprof series |
| Application or agent OTLP spans | Jaeger or Tempo `POST /v1/traces` | Application span and waiting child share a trace |
| Query `trace_backend` | Jaeger query API, Tempo API or stored spans | Trace and span identifiers match the captured context |

For a shared OTLP gateway, enable both signals only if it routes the two paths to their respective backends. Use separate queues and limits at the gateway. Query reads wait evidence from its configured eTrace storage. It does not fetch historical stacks from Pyroscope.

## External profiles deployment

1. Run [Pyroscope 2.5.1](https://github.com/grafana/pyroscope/releases/tag/v2.5.1) behind a trusted HTTPS gateway. Forward the profile path to its HTTP listener on port 4040. Authenticate the agent, authorize the tenant and replace any untrusted `X-Scope-OrgID` at the gateway. Block direct client access to the backend. The isolated test pins the ingester write path and v1 storage. Its single-process configuration is for compatibility validation only.
2. On a supported Linux node, provision the normal agent permissions, BTF and a separate persistent spool directory. Set `NODE_NAME`, `ETRACE_PROFILES_URL` (HTTPS base URL without the signal path), `ETRACE_PROFILES_TENANT` and a secret-backed `ETRACE_PROFILES_TOKEN`. Use the system trust store or set `exporter.options.tls.ca_file` to the mounted CA. Keep the token out of URLs and logs.
3. Start `etrace agent -config deploy/interop/agent.yaml` on a canary. For span links, instrument the workload with the context SDK and publish the active trace and span IDs. Check the `etrace-offcpu` service in the tenant. Review the 16 MiB request budget, five-second timeout and 512 MiB spool against measured batch sizes and expected outage duration.
4. Use aggregate types `off_cpu` and `gpu_wait` for totals. The new types `off_cpu_event` and `gpu_wait_event` hold event details. Never add event samples to aggregate totals. Older agents used the aggregate type names for both granularities. During rollout, compare separate service names or nonoverlapping time windows. Old data is unchanged. Pyroscope 1.18.0 rejected the tested OTLP profile payload. Retest the [development schema](../../api/proto/opentelemetry/proto/profiles/v1development/profiles.proto) on every receiver upgrade.

## Trace lookup and evidence

Set `trace_backend.driver` in [query.yaml](../../configs/query.yaml) to `jaeger` or `tempo`. Set `options.url` to the query service base URL, including any reverse proxy prefix. Use HTTPS and secret-backed `options.token` for authenticated endpoints. Tempo accepts `options.tenant_id`. Keep the Query storage and trace credentials in the same tenant. A job-scoped credential can resolve evidence within an authorized diagnosis and cannot use the global trace or wait endpoints.

`GET /api/v1/traces/{trace_id}/offcpu` reports independent outcomes.

| Field | Values and action |
| --- | --- |
| `trace_status` | `AVAILABLE`, `NOT_CONFIGURED`, `NOT_FOUND`, `PERMISSION_DENIED`, `PARTIAL`, `TRACE_BACKEND_UNAVAILABLE`. Check authorization, response integrity or connectivity before inferring a missing span. |
| `profile_status` | `AVAILABLE`, `NOT_FOUND`, `PROFILE_BACKEND_UNAVAILABLE`. A failed storage read drops incomplete wait totals and retains validated spans. |
| `correlation_status` | `LINKED`, `PARTIAL`, `UNLINKED`, `UNKNOWN`. Only validated spans participate in attribution. `details_truncated` applies to the returned event list. |

Open an event in Graph or Timeline and follow **Open trace**, **Open span** or **Wait profile**. Trace rows expose captured events. Return links retain the diagnosis revision and exact source sequence. The pprof file contains one recorded blocked stack, its duration, trace context when present and an `etrace.origin` fragment relative to the Query UI. Query generates this file from the recorded wait and does not retain the original OTLP wire payload. A missing stack produces no fabricated sample.

- Scoped downloads use `/api/v1/diagnoses/{id}/evidence?revision={rev}&ref={ref}&format=pprof`. Old reports without IDs can still load the original wait when a reference exists.
- Global downloads use `/api/v1/offcpu/profile?node={node}&pid={pid}&tid={tid}&at_ns={start_ns}`. Use the decimal string verbatim. With `format=json` this returns the event. HTTP 409 signals ambiguity, 404 missing evidence and 410 expired evidence.
- Service, host, container and Kubernetes identity travel with resource attributes. `etrace.provider`, `etrace.conversion.version` and `etrace.evidence.kind` describe the conversion. Native Push uses underscore label names. Correlation and converted stacks are observations and cannot promote graph confidence.

## Verification and rollback

Run `make builder` if needed, then `make test-interop`. The [harness](../../test/interop/run.sh) creates a temporary internal Docker network without published ports. Jaeger 1.62.0 and Tempo 2.8.2 receive an application span and a child through OTLP. A loopback proxy injects partial responses, access denial and a disconnected listener before restoring the route. The test verifies recovery with the same backend instance. Pyroscope receives native Push and OTLP separately. The test reads service names, stacks and nanoseconds through the [query API](https://github.com/grafana/pyroscope/blob/v2.5.1/api/querier/v1/querier.proto).

Observe `etrace_agent_batches_exported_total` by `result`, `etrace_agent_queue_bytes` and `etrace_agent_queue_evicted_total`. Investigate sustained retries, any rejected batches or evictions, and changes in correlation coverage. [OTLP partial rejection](https://opentelemetry.io/docs/specs/otlp/#partial-success) is terminal for that signal. During serial retry the exporter retains completed signals for the pending batch in memory. A restart or lost acknowledgement can duplicate delivery. Drain or preserve the dedicated spool before restoring the previous agent and configuration. Do not reuse an undrained spool for a different destination. The additive graph fields require no database migration.
