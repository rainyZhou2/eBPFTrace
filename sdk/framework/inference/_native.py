# SPDX-License-Identifier: Apache-2.0
"""Instance-local host callbacks for the scheduler versions in _scheduler.SCHEDULERS."""

from contextlib import ExitStack
from dataclasses import dataclass
from functools import wraps
import importlib.metadata
import secrets
import threading
import time
import weakref

from etrace_flight_recorder import _number
from ._native_cache import NativeCache


@dataclass(frozen=True)
class _Stage:
    phase: str
    computed: int = 0
    prior: int = 0
    reused: int = 0
    drafts: int = 0


def _arg(args, kwargs, name, index=0):
    return args[index] if len(args) > index else kwargs[name]


def _vllm_outcome(reason):
    if reason is None:
        return None
    if isinstance(reason, bool) or not isinstance(reason, int):
        return "ERROR"
    return {0: "SATISFIED", 1: "SATISFIED", 2: "CANCELLED"}.get(reason, "ERROR")


def _sglang_outcome(req):
    if not req.finished():
        return None
    reason = getattr(req, "finished_reason", None)
    return "SATISFIED" if getattr(reason, "is_error", None) is False else "ERROR"


class SchedulerHooks:
    """Attach on a quiescent, single-threaded scheduler. No model or token objects are retained."""

    def __init__(self, callbacks, scheduler, request_identity, cache=None, split=None, model_loader=None,
                 load_requests=None):
        if split is not None and (cache is None or not callable(request_identity)):
            raise ValueError("split execution requires cache scope and a shared request identity")
        self._cb = callbacks
        self._cache = NativeCache(callbacks, cache, split) if cache is not None else None
        self._split = split
        self._scheduler = scheduler
        self._identity = request_identity
        if (model_loader is not None and not callable(load_requests)) or (model_loader is None and load_requests is not None):
            raise ValueError("a model loader requires a request membership reader")
        self._loader = model_loader
        self._load_requests = load_requests
        self._loaded = {}
        self._owner = threading.get_ident()
        self._handles = {}
        self._queued = {}
        self._counts = {}
        self._spec = {}
        self._cached = {}
        self._computed = {}
        self._pending = {}
        self._generation = 0
        self._batch = secrets.token_hex(16)
        self._restore = None
        self.errors = 0

    def __enter__(self):
        self._cb._check_owner()
        if self._restore is not None:
            raise RuntimeError("scheduler hooks already active")
        engine = self._cb._kind
        if importlib.metadata.version(engine) != self._cb._run["engine_version"]:
            raise ValueError("installed scheduler version mismatch")
        names = (("_add_request_to_queue", "run_batch", "process_batch_result", "abort_request")
                 if engine == "sglang" else ("add_request", "schedule", "update_from_output", "finish_requests"))
        with ExitStack() as stack:
            targets = [(self._scheduler, name) for name in names]
            if self._loader is not None:
                targets.append((self._loader, "load_model"))
            for obj, name in self._optional_targets():
                if obj is not None and hasattr(obj, name):
                    targets.append((obj, name))
            for obj, name in targets:
                original = getattr(obj, name)
                if not callable(original) or getattr(original, "_etrace_attached", False):
                    raise ValueError("unsupported or already instrumented scheduler")
                wrapper = self._wrap(name, original)
                owned = name in vars(obj)
                setattr(obj, name, wrapper)
                stack.callback(self._undo, obj, name, wrapper, original, owned)
            self._restore = stack.pop_all()
        return self

    def _optional_targets(self):
        scheduler = self._scheduler
        if self._cb._kind == "sglang":
            yield scheduler, "process_batch_result_disagg_prefill"
            yield scheduler, "process_disagg_prefill_inflight_queue"
            if self._cache:
                yield getattr(scheduler, "tree_cache", None), "_delete_leaf"
            if self._split:
                yield scheduler, "send_kv_chunk"
                queue = getattr(scheduler, "disagg_decode_transfer_queue", None)
                yield queue, "_commit_transfer_to_req"
                yield queue, "pop_transferred"
        elif self._cache:
            manager = getattr(scheduler, "kv_cache_manager", None)
            yield manager, "get_computed_blocks"
            yield manager, "allocate_slots"
            yield getattr(manager, "block_pool", None), "_maybe_evict_cached_block"
            if self._split:
                yield scheduler, "_update_from_kv_xfer_finished"
                yield scheduler, "_update_waiting_for_remote_kv"
                yield getattr(scheduler, "connector", None), "update_state_after_alloc"

    def _undo(self, obj, name, wrapper, original, owned):
        if getattr(obj, name, None) is not wrapper:
            self.errors += 1
        elif owned:
            setattr(obj, name, original)
        else:
            delattr(obj, name)

    def __exit__(self, *args):
        self._restore.close()
        self._restore = None
        self._pending.clear()
        for rid in tuple(self._handles):
            self._observe(self._retire, rid, time.time_ns(), "ERROR")

    def _observe(self, function, *args):
        try:
            if threading.get_ident() != self._owner:
                raise RuntimeError("scheduler thread changed")
            return function(*args)
        except Exception:
            # Library callbacks must preserve both scheduler return values and scheduler exceptions.
            self._gap("scheduler_callback_error")

    def _gap(self, reason):
        self.errors += 1
        self._cb._drop(reason)

    def _wrap(self, name, original):
        @wraps(original)
        def wrapped(*args, **kwargs):
            begin = time.time_ns()
            prior = None
            if name in ("update_from_output", "send_kv_chunk", "load_model"):
                prior = self._observe(self._before, name, args, kwargs)
            try:
                result = original(*args, **kwargs)
            except BaseException:
                if name == "load_model" and prior:
                    self._observe(self._model_load, prior, begin, time.time_ns(), "ERROR")
                raise
            self._observe(self._after, name, args, kwargs, result, begin, time.time_ns(), prior)
            return result

        wrapped._etrace_attached = True
        return wrapped

    def _before(self, name, args, kwargs):
        if name == "load_model":
            requests = self._load_requests(*args, **kwargs)
            if (not isinstance(requests, (list, tuple)) or len(requests) > 256
                    or len(set(requests)) != len(requests)):
                raise ValueError("invalid model load membership")
            return tuple((rid, self._handles[rid]) for rid in requests)
        if name == "send_kv_chunk":
            return _arg(args, kwargs, "req").start_send_idx
        scheduled = _arg(args, kwargs, "scheduler_output")
        drafts = getattr(scheduled, "scheduled_spec_decode_tokens", {})
        if not drafts:
            return {}
        if len(drafts) > 256:
            raise ValueError("oversized speculative result")
        # vLLM trims sampled_token_ids in place when a stop token is encountered.
        runner = _arg(args, kwargs, "model_runner_output", 1)
        return {rid: len(runner.sampled_token_ids[runner.req_id_to_index[rid]]) - 1 for rid in drafts}

    def _model_load(self, requests, begin, end, outcome):
        for rid, key in requests:
            if self._handles.get(rid) is not key:
                raise ValueError("retired model load participant")
            operation = secrets.token_hex(16)
            self._cb.stage(key, "MODEL_LOAD", begin, end, operation_id=operation, result=outcome)
            self._loaded.pop(key, None)
            if outcome == "SATISFIED":
                self._loaded[key] = end, operation

    def _after(self, name, args, kwargs, result, begin, end, prior):
        if name == "load_model":
            if prior:
                self._model_load(prior, begin, end, "SATISFIED")
            return
        if name in ("_add_request_to_queue", "add_request"):
            sgl = name == "_add_request_to_queue"
            request = _arg(args, kwargs, "req" if sgl else "request")
            rid = request.rid if sgl else request.request_id
            if not isinstance(rid, str) or not 1 <= len(rid) <= 256:
                raise ValueError("invalid native request")
            if rid in self._handles:
                if not sgl:
                    raise ValueError("duplicate request")
                self._cb.stage(self._handles[rid], "PREEMPT", begin, begin)
                self._cb.stage(self._handles[rid], "REQUEUE", end, end)
                if self._cache:
                    self._cache.retire(self._handles[rid])
            else:
                key, attempt, branch = self._identity(rid) if self._identity else (secrets.token_hex(16), 1, "main")
                self._handles[rid] = self._cb.request(key, begin, attempt=attempt, branch=branch)
                self._counts[rid] = 0
                self._cb.stage(self._handles[rid], "ADMISSION", begin, end)
            if sgl:
                self._spec[rid] = (getattr(request, "spec_verify_ct", 0), getattr(request, "spec_accepted_tokens", 0))
            self._queued[rid] = end
        elif name == "abort_request":
            signal = _arg(args, kwargs, "recv_req")
            for rid in tuple(self._handles):
                if signal.abort_all or rid.startswith(signal.rid):
                    self._retire(rid, end, "CANCELLED")
        elif name == "finish_requests":
            ids = _arg(args, kwargs, "request_ids")
            if isinstance(ids, str):
                ids = (ids,)
            if not isinstance(ids, (list, tuple, set, frozenset)):
                raise ValueError("unavailable cancellation membership")
            for rid in ids:
                if rid in self._handles:
                    self._retire(rid, end, "CANCELLED")
        elif name == "run_batch":
            batch = _arg(args, kwargs, "batch")
            if len(batch.reqs) > 256:
                raise ValueError("scheduler batch capacity")
            if batch.reqs and batch.forward_mode.name != "PREBUILT":
                self._sglang_dispatch(batch, result, begin)
        elif name == "schedule":
            self._vllm_schedule(result, end)
        elif name in ("process_batch_result", "process_batch_result_disagg_prefill"):
            batch = _arg(args, kwargs, "batch")
            if len(batch.reqs) > 256:
                raise ValueError("scheduler batch capacity")
            if getattr(getattr(batch, "forward_mode", None), "name", None) == "PREBUILT":
                for req in batch.reqs:
                    if req.rid in self._handles and req.finished():
                        self._retire(req.rid, end, _sglang_outcome(req))
                return
            if batch.reqs:
                outputs = [(r.rid, len(r.output_ids) - self._counts.get(r.rid, 0), _sglang_outcome(r))
                           for r in batch.reqs]
                self._complete(_arg(args, kwargs, "result", 1), outputs, end,
                               sglang={r.rid: r for r in batch.reqs})
        elif name == "process_disagg_prefill_inflight_queue":
            for req in result:
                if req.rid in self._handles:
                    self._retire(req.rid, end, _sglang_outcome(req) or "ERROR")
        elif name == "update_from_output":
            batch = _arg(args, kwargs, "scheduler_output")
            if batch.num_scheduled_tokens:
                rows = [o for group in result.values() for o in group.outputs]
                outputs = [(o.request_id, len(o.new_token_ids), _vllm_outcome(o.finish_reason)) for o in rows]
                transfers = {o.request_id: o.kv_transfer_params for o in rows if getattr(o, "kv_transfer_params", None)}
                self._complete(batch, outputs, end, accepts=prior, transfers=transfers)
        else:
            self._cache_event(name, args, kwargs, result, begin, end, prior)

    def _cache_event(self, name, args, kwargs, result, begin, end, prior):
        if name == "_maybe_evict_cached_block":
            if result:
                self._cache.evict(_arg(args, kwargs, "block").block_id, begin, end)
        elif name == "_delete_leaf":
            self._cache.evict(_arg(args, kwargs, "node").id, begin, end)
        elif name == "send_kv_chunk":
            req = _arg(args, kwargs, "req")
            final = args[1] if len(args) > 1 else kwargs.get("last_chunk")
            if final and prior is not None and req.start_send_idx > prior:
                self._cache.send(self._handles[req.rid], req, end)
        elif name == "_commit_transfer_to_req":
            req = _arg(args, kwargs, "decode_req").req
            self._cache.receive(self._handles[req.rid], end, req)
        elif name == "pop_transferred":
            for req in result:
                key = self._handles[req.rid]
                self._cache.available(key, end)
                # The prefill token arrives with the metadata. PREBUILT does no model work.
                if len(req.output_ids) == 1 and not self._counts[req.rid]:
                    self._cb.output(key, end, token_index=0)
                    self._counts[req.rid] = 1
        elif name == "_update_from_kv_xfer_finished":
            for rid in _arg(args, kwargs, "kv_connector_output").finished_recving or ():
                if rid in self._handles:
                    self._cache.receive(self._handles[rid], end)
        else:
            req = _arg(args, kwargs, "request")
            key = self._handles[req.request_id]
            if name == "get_computed_blocks":
                self._cache.lookup(key, result, begin, end)
            elif name == "allocate_slots":
                matched = args[2] if len(args) > 2 else kwargs.get("num_new_computed_tokens", 0)
                computed = args[3] if len(args) > 3 else kwargs.get("new_computed_blocks")
                self._cache.allocated(key, result, matched, begin, end, computed)
            elif name == "update_state_after_alloc":
                self._cache.allocate_remote(key, req, _arg(args, kwargs, "num_external_tokens", 2))
            elif name == "_update_waiting_for_remote_kv" and result:
                self._cache.available(key, end, req)

    def _sglang_dispatch(self, batch, ticket, begin):
        mode = batch.forward_mode.name
        decoding = set()
        if mode == "MIXED":
            if not batch.decoding_reqs or len(batch.decoding_reqs) > len(batch.reqs):
                raise ValueError("ambiguous mixed batch")
            decoding = {r.rid for r in batch.decoding_reqs}
            if not decoding.issubset(r.rid for r in batch.reqs):
                raise ValueError("unknown mixed-batch decode member")
        stages = {}
        for req in batch.reqs:
            rid = req.rid
            if mode == "DECODE" or rid in decoding:
                stages[rid] = _Stage("DECODE")
                continue
            if rid not in self._handles:
                raise ValueError("unknown scheduler request")
            cached = _number(getattr(req, "cached_tokens", 0), 32)
            reused = max(0, cached - self._cached.get(rid, 0))
            computed = _number(getattr(req, "extend_input_len", 0), 32)
            stages[rid] = _Stage("PREFILL", computed, len(getattr(req, "prefix_indices", ())) or reused, reused)
            if self._cache:
                key = self._handles[rid]
                self._observe(self._cache.sglang_prefix, key, req, reused, begin)
                if computed and getattr(batch, "out_cache_loc", None) is not None:
                    self._cache.partial(key, "KV_ALLOCATE", begin, begin)
            self._cached[rid] = cached
        self._dispatch(batch, ticket, begin, None, stages)

    def _vllm_schedule(self, native, begin):
        counts = native.num_scheduled_tokens
        if not counts:
            return
        if len(counts) > 256:
            raise ValueError("scheduler batch capacity")
        cached = native.scheduled_cached_reqs
        if len(cached.req_ids) > 256 or len(cached.req_ids) != len(cached.resumed_from_preemption):
            raise ValueError("invalid preemption evidence")
        for rid, resumed in zip(cached.req_ids, cached.resumed_from_preemption):
            if resumed:
                # The resume flag proves a transition, but carries no preemption duration.
                self._cb.stage(self._handles[rid], "PREEMPT", begin, begin)
                self._cb.stage(self._handles[rid], "REQUEUE", begin, begin)
        stages = {}
        drafts = getattr(native, "scheduled_spec_decode_tokens", {})
        for rid, count in counts.items():
            request = self._scheduler.requests[rid]
            # vLLM 0.11.0 updates the computed count before schedule() returns.
            prior = request.num_computed_tokens - count
            if prior < 0:
                raise ValueError("invalid computed token delta")
            phase = "PREFILL" if prior < request.num_prompt_tokens else "DECODE"
            stages[rid] = _Stage(phase, count, prior, drafts=len(drafts.get(rid, ())))
        modes = {stage.phase for stage in stages.values()}
        phase = next(iter(modes)) if len(modes) == 1 else "MIXED"
        self._dispatch(native, native, begin, phase, stages)

    def _dispatch(self, native, ticket, begin, phase, stages):
        if len(self._pending) >= 64:
            self._pending = {k: v for k, v in self._pending.items() if v[0]() is not None}
        if len(self._pending) >= 64 or (id(ticket) in self._pending and self._pending[id(ticket)][0]() is ticket):
            raise BufferError("scheduler dispatch capacity or reused ticket")
        self._generation += 1
        snapshot = self._cb.scheduled(native, self._handles, begin, batch_id=self._batch,
                                      generation=self._generation, phase=phase)
        self._pending[id(ticket)] = weakref.ref(ticket), snapshot, stages
        for rid in stages:
            queued = self._queued.pop(rid, None)
            if queued is not None:
                self._cb.stage(self._handles[rid], "QUEUE", queued, begin)

    def _stage(self, rid, key, stage, begin, end):
        op = secrets.token_hex(16)
        parents = ()
        reused = stage.reused
        if self._cache:
            observed = self._observe(self._cache.consume, key, begin, stage.prior, secrets.token_hex(16))
            if observed:
                tokens, parents = observed
                reused = max(reused, tokens)
        counts = {}
        load = self._loaded.get(key)
        if load and load[0] <= begin:
            parents += (self._loaded.pop(key)[1],)
        if stage.phase == "PREFILL":
            counts = dict(input_tokens=stage.computed + reused, reused_tokens=reused)
            high = self._computed.get(rid, 0)
            if self._cache and stage.prior < high:
                self._cache.partial(key, "KV_RECOMPUTE", begin, end,
                                    input_tokens=min(high - stage.prior, stage.computed))
            self._computed[rid] = max(high, stage.prior + stage.computed)
        self._cb.stage(key, stage.phase, begin, end, operation_id=op, requires=parents, **counts)
        return (op,)

    def _speculation(self, rid, stage, count, accepts, sglang):
        if sglang is None:
            if not stage.drafts or accepts is None or rid not in accepts:
                return {}
            drafts, accepted = stage.drafts, accepts[rid]
        else:
            req = sglang[rid]
            old_verify, old_accepted = self._spec[rid]
            verify = getattr(req, "spec_verify_ct", 0)
            total = getattr(req, "spec_accepted_tokens", 0)
            self._spec[rid] = verify, total
            if verify == old_verify or not self._scheduler.spec_algorithm.is_eagle():
                return {}
            if verify != old_verify + 1:
                raise ValueError("ambiguous speculative verification")
            # EAGLE reserves one slot for the root token in each verification tree.
            drafts = self._scheduler.draft_worker.speculative_num_draft_tokens - 1
            accepted = total - old_accepted
        if not 0 <= _number(accepted, 32) <= min(_number(drafts, 32, 1), count):
            raise ValueError("inconsistent speculative verification")
        return dict(draft_tokens=drafts, accepted_tokens=accepted)

    def _complete(self, ticket, outputs, end, *, accepts=None, transfers=None, sglang=None):
        ref, snapshot, stages = self._pending.pop(id(ticket))
        if ref() is not ticket or len({row[0] for row in outputs}) != len(outputs):
            raise ValueError("ambiguous completion")
        members = dict(zip(stages, snapshot.members))
        current = self._cb._current_members(snapshot)
        active = {rid for rid, member in members.items() if member in current and self._handles.get(rid) is member}
        if any(rid not in members or (rid in active and count < 0) for rid, count, _ in outputs):
            raise ValueError("invalid scheduler output")
        binding = {}
        if len(active) == len(stages):
            self._cb.completed(snapshot, end)
            binding = dict(batch_id=snapshot.batch_id, generation=snapshot.generation)
        else:
            self._gap("workload_unverified_batch")
        failed = {rid for rid, _, outcome in outputs if outcome not in (None, "SATISFIED")}
        requirements = {}
        for rid in stages:
            if rid in active and rid not in failed:
                requirements[rid] = self._observe(self._stage, rid, members[rid], stages[rid],
                                                  snapshot.begin_ns, end) or ()
        for rid, count, outcome in outputs:
            if rid not in active:
                continue
            parents = requirements.get(rid, ())
            if (self._split and transfers and rid in transfers and outcome == "SATISFIED"
                    and transfers[rid].get("do_remote_prefill")):
                self._observe(self._cache.send, members[rid], transfers[rid], end, parents)
            if count:
                spec = self._observe(self._speculation, rid, stages[rid], count, accepts, sglang) or {}
                self._cb.output(members[rid], end, token_index=self._counts[rid], tokens=count,
                                requires=parents, **binding, **spec)
                self._counts[rid] += count
            if outcome is not None:
                self._retire(rid, end, outcome)

    def _retire(self, rid, end, result):
        self._loaded.pop(self._handles[rid], None)
        self._cb.finish(self._handles[rid], end, result=result)
        if self._cache:
            self._cache.retire(self._handles[rid])
        del self._handles[rid], self._counts[rid]
        self._spec.pop(rid, None)
        self._cached.pop(rid, None)
        self._computed.pop(rid, None)
        self._queued.pop(rid, None)
