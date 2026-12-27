# Workload callback contract v1

Put `sdk/framework` on `PYTHONPATH`. Import `EventSender` from `etrace_flight_recorder` and `InferenceCallbacks`, `TrainingCallbacks` and `TrainingUnit` from `inference`. Use a fresh sender and callback instance after a fork. Stop producers and close the callbacks before closing their sender. Both support context managers.

At initialization, the SDK reads `ETRACE_CAPABILITIES_FILE` or the Agent's `<socket>.capabilities` file. Workload phases require tag 35 and inference also requires batch tag 37. Without a valid revision 1 manifest it increments `unsupported_contract` for omitted facts and sends only positive, observed STEP, TTFT and two-token TPOT intervals. Use an explicit `contract_revision=1` only after independently checking support. Roll back to `contract_revision=0` to stop those payloads. Each instance exposes its callback version, configured engine version, clock domain and accepted phases through `manifest()`. Enable callbacks only at boundaries available in that specific runtime. These hooks require application or scheduler integration. They do not patch SGLang or vLLM or infer membership from aggregate metrics.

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

## Versioned schedulers

`SchedulerCallbacks` takes the same configuration as the server-side `InferenceCallbacks`. The adapter reads the host scheduler object at dispatch and copies the request handles and participation counters. It retains no engine object, prompt or token sequence. Supply the actual installed version. Unknown versions fail closed. The integration requires an explicit dispatch call and an independent completion callback on the same owner.

| Exact engine version | Membership source | Phase and coverage |
| --- | --- | --- |
| [SGLang 0.5.6](https://github.com/sgl-project/sglang/blob/v0.5.6/python/sglang/srt/managers/schedule_batch.py) | `ScheduleBatch.reqs[*].rid` | `forward_mode.name` must be EXTEND, DECODE or MIXED. Other modes are unsupported. |
| [vLLM 0.11.0](https://github.com/vllm-project/vllm/blob/v0.11.0/vllm/v1/core/sched/output.py) | `SchedulerOutput.num_scheduled_tokens` keys, checked against the scheduled total | Supply the observed PREFILL, DECODE or MIXED phase explicitly. A single scheduled token does not identify a phase. |

Call `scheduled(native, handles, begin_ns, batch_id=..., generation=..., phase=...)` at dispatch. The application owns the mapping from native IDs to the exact handles returned by `request`. Pass the resulting snapshot to `completed(snapshot, end_ns, result=..., boundary_ref=...)` at the matching completion. A preemption, requeue or retired request invalidates the snapshot. Record QUEUE, ADMISSION, MODEL_LOAD and PREFILL chunks through `stage`. For speculative decoding supply independently measured `draft_tokens` and `accepted_tokens` to `output`. The batch, request, output and optional execution reference must describe the same attempt. These are host observations in Unix nanoseconds. A scheduler dispatch or GPU launch alone cannot establish completion.

## KV provenance

For block-level evidence, create `CacheBlock(model_id, model_version, cache_namespace, shard, block_id, generation, reuse_token)` with opaque identifiers and a trusted reuse token. Call `cache(handle, block, phase, begin_ns, end_ns, ...)` at real cache boundaries. Use a new generation after eviction. A lookup or prefix similarity cannot establish a hit. Record positive `reused_tokens` and a sufficient `input_tokens` count only for a verified hit.

The receiving protocol observer records KV_TRANSFER_START when it begins waiting for that transfer, KV_TRANSFER_END when received and KV_AVAILABLE only after the cache becomes usable. Supply the same `transfer_id`, `producer` and `consumer` to all three and to the first KV_CONSUME if the transfer wins. For KV_CONSUME set `winner` to TRANSFER, RECOMPUTE or VERIFIED_HIT according to actual use. A recomputation may finish while a transfer is in flight. Neither finish order nor lookup timing determines the winner. Missing prerequisites reject the binding. The original `kv` callback remains available for partial observations.

## Training

Construct `TrainingCallbacks(sender, run_key=..., engine_epoch=..., engine_version=..., contract_revision=1)`. Pass a `TrainingUnit(global_step, microbatch, pipeline_stage, parallel_group, rank)` to `phase(unit, phase, begin_ns, end_ns, attempt=1, result="SATISFIED")`. Its opaque token preserves the full tuple. Use a unique run key per job attempt. Publish STEP only at the application's observed completion boundary. Checkpoint initiation and waiting are separate phases. A local STEP makes no claim about other ranks.

For distributed training use `DistributedTraining.from_torch(sender, run_key=..., engine_epoch=..., parallel_mode=..., step_contract=...)` after process-group initialization. It reads the actual global rank, world size and PyTorch version. Other runtimes can supply these explicitly to the constructor. Set `parallel_mode` to DDP, FSDP, TP, PP or MOE. Give each training attempt one common run key and epoch. Use `TrainingUnit` to identify the actual step, microbatch, stage, parallel group and global rank. Set `step_contract="LOCAL"` for local completion or `"ALL"` only when every global rank is required. The rank digest is SHA-256 of the compact JSON rank list. This contract covers at most 65,536 global ranks.

Wrap synchronous host work with `with callbacks.span(unit, phase)` or send measured intervals with `phase`. Phase names include DATALOADER, H2D, FORWARD, BACKWARD, OPTIMIZER, COLLECTIVE, CHECKPOINT_START, CHECKPOINT_WAIT and STEP. A thrown exception reports ERROR and propagates. No implicit barrier or device synchronization is inserted. For asynchronous work, publish the completion boundary separately with the application-observed `boundary_ref=(source_instance, sequence)`. A local step cannot prove completion of missing ranks. Run the opt-in CPU integration with `ETRACE_TORCH_TEST=1 PYTHONPATH=sdk/framework python3 -m unittest discover -s test/sdk -p test_scheduler.py`.

## Failure handling

One worker serializes nonblocking datagrams outside the callback lock. The queue defaults to 1,024 entries and permits at most 16,384 total waiting member records. Queue saturation increments `dropped` and produces a workload coverage gap when revision 1 is enabled. Inspect `delivery_errors` and `EventSender.dropped` after closing. A lost final datagram may leave no later sequence discontinuity, so these observations cannot prove complete coverage.

Invalid identifiers, phase names, membership, token order and intervals raise `ValueError`. Each instance tracks at most 16,384 active requests and 16,384 cache records across those requests. Cache state retires when its request ends. Further admissions raise `BufferError`. Retired attempts and batch generations have separate 16,384-entry duplicate detection windows. The scheduler must maintain lifetime uniqueness beyond these windows. Keep telemetry failures isolated from application decisions. The default close timeout is five seconds.
