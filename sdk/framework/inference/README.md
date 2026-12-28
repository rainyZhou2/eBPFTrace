# Workload callback contract v1

Put `sdk/framework` on `PYTHONPATH`. Import `EventSender` from `etrace_flight_recorder` and `InferenceCallbacks`, `TrainingCallbacks` and `TrainingUnit` from `inference`. Use a fresh sender and callback instance after a fork. Stop producers and close the callbacks before closing their sender. Both support context managers.

At initialization, the SDK reads `ETRACE_CAPABILITIES_FILE` or the Agent's `<socket>.capabilities` file. Workload phases require tag 35 and inference also requires batch tag 37. Without a valid revision 1 manifest it increments `unsupported_contract` for omitted facts and sends only positive, observed STEP, TTFT and two-token TPOT intervals. Use an explicit `contract_revision=1` only after independently checking support. Roll back to `contract_revision=0` to stop those payloads. Each instance exposes its callback version, configured engine version, clock domain and accepted phases through `manifest()`. Enable callbacks only at boundaries available in that specific runtime. The optional scheduler context manager below installs callbacks on one scheduler instance. Aggregate metrics cannot establish membership.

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

`SchedulerCallbacks` takes the same configuration as the server-side `InferenceCallbacks`. The adapter reads the host scheduler object at dispatch and copies request handles and participation counters. A snapshot retains no engine object, prompt or token sequence. Supply the actual installed version. Unknown versions fail closed. Use explicit dispatch and completion callbacks or attach the context manager below.

| Exact engine version | Membership source | Phase and coverage |
| --- | --- | --- |
| [SGLang 0.5.6](https://github.com/sgl-project/sglang/blob/v0.5.6/python/sglang/srt/managers/schedule_batch.py) | `ScheduleBatch.reqs[*].rid` | `forward_mode.name` must be EXTEND, DECODE or MIXED. Other modes are unsupported. |
| [vLLM 0.11.0](https://github.com/vllm-project/vllm/blob/v0.11.0/vllm/v1/core/sched/output.py) | `SchedulerOutput.num_scheduled_tokens` keys, checked against the scheduled total | Supply the observed PREFILL, DECODE or MIXED phase explicitly. A single scheduled token does not identify a phase. |

Call `scheduled(native, handles, begin_ns, batch_id=..., generation=..., phase=...)` at dispatch. The application owns the mapping from native IDs to the exact handles returned by `request`. Pass the resulting snapshot to `completed(snapshot, end_ns, result=..., boundary_ref=...)` at the matching completion. A preemption, requeue or retired request invalidates the snapshot. Record QUEUE, ADMISSION, MODEL_LOAD and PREFILL chunks through `stage`. For speculative decoding supply independently measured `draft_tokens` and `accepted_tokens` to `output`. The batch, request, output and optional execution reference must describe the same attempt. These are host observations in Unix nanoseconds. A scheduler dispatch or GPU launch alone cannot establish completion.

### Automatic scheduler callbacks

Use `with callbacks.attach(scheduler) as hooks:` around the existing event loop after creating a `SchedulerCallbacks` instance on the scheduler thread. Attach and detach while quiescent. Installation checks the installed distribution version. Exiting the context restores the methods on that instance and marks outstanding requests incomplete. A nested attach or unsupported version fails at setup. Scheduler return values and exceptions propagate unchanged. Check `hooks.errors`, `callbacks.dropped` and `delivery_errors` before accepting an experiment.

| Pinned source | Host observations |
|---|---|
| [SGLang 0.5.6](https://github.com/sgl-project/sglang/blob/v0.5.6/python/sglang/srt/managers/scheduler.py) | Queue entry, retraction, run_batch, process_batch_result, abort. Completion matches a weak reference to the returned result even when overlap mode copies the batch. |
| [vLLM V1 0.11.0](https://github.com/vllm-project/vllm/blob/v0.11.0/vllm/v1/core/sched/scheduler.py) | add_request, schedule, update_from_output, finish_requests. The scheduler's updated token count minus scheduled tokens identifies the start of the iteration. The resume flag proves a transition only. |

When a request is cancelled, retired or requeued between dispatch and completion, the adapter emits `workload_unverified_batch`. It keeps independent outputs from members whose request identity and participation generation still match, omitting the batch reference. A reused request ID cannot consume the previous attempt's outputs. [vLLM completion reasons](https://github.com/vllm-project/vllm/blob/v0.11.0/vllm/v1/engine/__init__.py) distinguish a stop or length limit from an abort. Unknown reasons and [SGLang completion errors](https://github.com/sgl-project/sglang/blob/v0.5.6/python/sglang/srt/managers/schedule_batch.py) produce an error outcome. Hook failures emit `scheduler_callback_error`. Publisher saturation emits `workload_queue_overflow`.

The adapter retains at most 64 outstanding dispatch tickets. Dispatch to result processing includes host scheduling. Each batch contributes one membership observation. Only output counts enter telemetry. Default request IDs are random. Supply `request_identity(rid) -> (opaque_unit_key, attempt, branch)` to correlate independently instrumented hosts. The scope starts at scheduler queue admission, so timings exclude ingress preceding that boundary. Obtain independent anchors from a measured completion if a device attribution is needed.

For successful requests with three or more tokens and a positive inter-output duration the SDK emits a revision 1 TPOT phase containing the original first and last output times and total count. The Agent and Collector compare the integer floor of duration divided by count minus one against integer thresholds. Reports preserve floor and ceiling and recheck the output sequence. Unbound TPOT still supports observation. The legacy two-token interval stays unchanged. Stage durations use per-stage unions, with a separate union across observed stages. Shared batch times are elapsed host observations. Never sum them across requests as device work.

## KV provenance

For block-level evidence, create `CacheBlock(model_id, model_version, cache_namespace, shard, block_id, generation, reuse_token)` with opaque identifiers and a trusted reuse token. Call `cache(handle, block, phase, begin_ns, end_ns, ...)` at real cache boundaries. Use a new generation after eviction. A lookup or prefix similarity cannot establish a hit. Record positive `reused_tokens` and a sufficient `input_tokens` count only for a verified hit.

The receiving protocol observer records KV_TRANSFER_START when it begins waiting for that transfer, KV_TRANSFER_END when received and KV_AVAILABLE only after the cache becomes usable. Supply the same `transfer_id`, `producer` and `consumer` to all three and to the first KV_CONSUME if the transfer wins. For KV_CONSUME set `winner` to TRANSFER, RECOMPUTE or VERIFIED_HIT according to actual use. A recomputation may finish while a transfer is in flight. Neither finish order nor lookup timing determines the winner. Missing prerequisites reject the binding. The original `kv` callback remains available for partial observations.

For split prefill and decode, set `producer_epoch` to the sending engine epoch and identify `producer` and `consumer` by their distinct host IDs on every transfer phase. Record KV_TRANSFER_START on the producer and the remaining phases on the consumer. Use one shared request identity, run, version, transfer ID and complete block identity. The producer may supply `requires` referencing a measured prefill operation. Record `operation_id` on KV_CONSUME and reference it in the consuming stage or output through `requires`. The solver rejects ambiguous transfers, clock overlap and missing evidence. A receive callback by itself cannot establish this chain.

## Training

Construct `TrainingCallbacks(sender, run_key=..., engine_epoch=..., engine_version=..., contract_revision=1)`. Pass a `TrainingUnit(global_step, microbatch, pipeline_stage, parallel_group, rank)` to `phase(unit, phase, begin_ns, end_ns, attempt=1, result="SATISFIED")`. Its opaque token preserves the full tuple. Use a unique run key per job attempt. Publish STEP only at the application's observed completion boundary. Checkpoint initiation and waiting are separate phases. A local STEP makes no claim about other ranks.

For distributed training use `DistributedTraining.from_torch(sender, run_key=..., engine_epoch=..., parallel_mode=..., step_contract=...)` after process-group initialization. It reads the actual global rank, world size and PyTorch version. Other runtimes can supply these explicitly to the constructor. Set `parallel_mode` to DDP, FSDP, TP, PP or MOE. Give each training attempt one common run key and epoch. Use `TrainingUnit` to identify the actual step, microbatch, stage, parallel group and global rank. Set `step_contract="LOCAL"` for local completion or `"ALL"` only when every global rank is required. The rank digest is SHA-256 of the compact JSON rank list. This contract covers at most 65,536 global ranks.

Wrap synchronous host work with `with callbacks.span(unit, phase)` or send measured intervals with `phase`. Phase names include DATALOADER, H2D, FORWARD, BACKWARD, OPTIMIZER, COLLECTIVE, CHECKPOINT_START, CHECKPOINT_WAIT and STEP. A thrown exception reports ERROR and propagates. No implicit barrier or device synchronization is inserted. For asynchronous work, publish the completion boundary separately with the application-observed `boundary_ref=(source_instance, sequence)`. A local step cannot prove completion of missing ranks. Run the opt-in CPU integration with `ETRACE_TORCH_TEST=1 PYTHONPATH=sdk/framework python3 -m unittest discover -s test/sdk -p test_scheduler.py`.

### Explicit dependencies

On `DistributedTraining.phase`, set `operation_id` unique across the entire run, engine epoch and attempt. Name up to 64 required operations in `requires`. Reuse across ranks is ambiguous. Dependencies cross microbatches only through explicit observations. GRADIENT_ACCUMULATION consumes distinct BACKWARD microbatches. A PIPELINE_BUBBLE can wait on the adjacent pipeline rank's FORWARD or BACKWARD at the same microbatch. MOE_ROUTE and MOE_EXPERT must agree on `expert_id` and positive `routed_tokens`. MOE_COMBINE consumes distinct experts. Record CHECKPOINT_WRITE with `checkpoint_id` and a stable generation-scoped `resource_id`. A CHECKPOINT_WAIT must join the same checkpoint. CHECKPOINT_CONTENTION additionally requires evidence of waiting for that exact resource to be released. A write on its own creates no dependency on later steps.

Deployment order is Worker, Collector and Agent, followed by producers. Older JSON readers can reject unknown fields. Keep explicit operation bindings and remote transfers disabled until all readers support tags 41–47 of WorkloadPhase. Roll back by detaching the scheduler and disabling the workload contract. Missing external anchors still yield partial diagnoses where applicable.

## Failure handling

One worker serializes nonblocking datagrams outside the callback lock. The queue defaults to 1,024 entries and permits at most 16,384 total waiting member records. Queue saturation increments `dropped` and produces a workload coverage gap when revision 1 is enabled. Inspect `delivery_errors` and `EventSender.dropped` after closing. A lost final datagram may leave no later sequence discontinuity, so these observations cannot prove complete coverage.

Invalid identifiers, phase names, membership, token order and intervals raise `ValueError`. Each instance tracks at most 16,384 active requests and 16,384 cache records across those requests. Cache state retires when its request ends. Further admissions raise `BufferError`. Retired attempts and batch generations have separate 16,384-entry duplicate detection windows. The scheduler must maintain lifetime uniqueness beyond these windows. Keep telemetry failures isolated from application decisions. The default close timeout is five seconds.
