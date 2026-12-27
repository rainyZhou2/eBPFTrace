# Workload callback contract v1

Put `sdk/framework` on `PYTHONPATH`. Import `EventSender` from `etrace_flight_recorder` and `InferenceCallbacks`, `TrainingCallbacks` and `TrainingUnit` from `inference`. Use a fresh sender and callback instance after a fork. Stop producers and close the callbacks before closing their sender. Both support context managers.

By default only positive, observed STEP, TTFT and two-token TPOT intervals are sent. Enable `contract_revision=1` after the Agent advertises the workload and membership payloads. Roll back to `contract_revision=0` to stop those payloads. Each instance exposes its callback version, configured engine version, clock domain and accepted phases through `manifest()`. Enable callbacks only at boundaries available in that specific runtime. These hooks require application or scheduler integration. They do not patch SGLang or vLLM or infer membership from aggregate metrics.

## Inference

Construct `InferenceCallbacks(sender, engine, run_key=..., engine_epoch=..., engine_version=..., measurement_scope="server", contract_revision=1)` with `engine` set to `"sglang"` or `"vllm"`. Give every process incarnation a distinct engine epoch. Supply Unix nanoseconds from one consistent clock. Use separate instances for server, gateway and client observations. Use opaque identifiers up to 64 ASCII characters. Never pass prompts, cache contents or user identifiers.

| Observed boundary | Callback and requirements |
|---|---|
| Request accepted | `request(unit_key, at_ns, attempt=1, branch="main")` returns the request handle. Preserve that object through completion. |
| Scheduling | `stage(handle, phase, begin_ns, end_ns)` records a measured phase. Preemption and requeue end the previous batch association. |
| Batch completed | `batch(handles, phase, begin_ns, end_ns, batch_id=..., generation=...)` records one server-side PREFILL, DECODE or MIXED execution. Supply 1–256 actual members. Advance the generation on reuse. Omit the callback if membership is unavailable. |
| Output emitted | `output(handle, at_ns, token_index=..., tokens=1)` uses the zero-based first token index of each emission. Optionally pass `batch_id` and `generation` for the matching observed batch or `boundary_ref=(source_instance, sequence)` for an independently observed boundary. |
| Cache activity | `kv(handle, phase, begin_ns, end_ns, model_version=..., cache_namespace=..., shard=..., generation=...)` requires the weight version, namespace, shard and block generation. Supply positive reused tokens only for a successful KV_VERIFIED_HIT. A transfer completion does not establish consumption. |
| Termination | `finish(handle, at_ns)` or `cancel(handle, at_ns)` retires the handle. Retry with a higher attempt number. |

Returned measurements use integer nanoseconds for TTFT and the latest inter-emission interval. TPOT is the exact fraction of first-to-last output time divided by the number of tokens after the first. It is absent for zero or one token. Partial measurements at cancellation describe only the observed prefix. Multi-token packets carry their token count. No individual token arrival times inside a packet are inferred.

## Training

Construct `TrainingCallbacks(sender, run_key=..., engine_epoch=..., engine_version=..., contract_revision=1)`. Pass a `TrainingUnit(global_step, microbatch, pipeline_stage, parallel_group, rank)` to `phase(unit, phase, begin_ns, end_ns, attempt=1, result="SATISFIED")`. Its opaque token preserves the full tuple. Use a unique run key per job attempt. Publish STEP only at the application's observed completion boundary. Checkpoint initiation and waiting are separate phases. A local STEP makes no claim about other ranks.

## Failure handling

One worker serializes nonblocking datagrams outside the callback lock. The queue defaults to 1,024 entries and permits at most 16,384 total waiting member records. Queue saturation increments `dropped` and produces a workload coverage gap when revision 1 is enabled. Inspect `delivery_errors` and `EventSender.dropped` after closing. A lost final datagram may leave no later sequence discontinuity, so these observations cannot prove complete coverage.

Invalid identifiers, phase names, membership, token order and intervals raise `ValueError`. At most 16,384 requests can be active per instance. Further admissions raise `BufferError`. Retired attempts and batch generations have separate 16,384-entry duplicate detection windows. The scheduler must maintain lifetime uniqueness beyond these windows. Keep telemetry failures isolated from application decisions. The default close timeout is five seconds.
