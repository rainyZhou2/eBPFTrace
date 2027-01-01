# SPDX-License-Identifier: Apache-2.0
"""vLLM V1 host-side batch and output observations, version pinned by runner.py."""

from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass, field
import json
import math
import time


def percentiles(samples):
    values = sorted(samples)
    if not values:
        return None
    return {f"p{q}": values[math.ceil(len(values) * q / 100) - 1] for q in (50, 95, 99)}


def describe(output, prompts):
    counts = dict(output.num_scheduled_tokens)
    cached = output.scheduled_cached_reqs
    positions = [(req.req_id, req.num_computed_tokens) for req in output.scheduled_new_reqs]
    if len(cached.req_ids) != len(cached.num_computed_tokens):
        raise ValueError("incomplete cached request positions")
    positions.extend(zip(cached.req_ids, cached.num_computed_tokens))
    offsets = dict(positions)
    if (
        len(offsets) != len(positions)
        or counts.keys() != offsets.keys()
        or sum(counts.values()) != output.total_num_scheduled_tokens
        or output.scheduled_spec_decode_tokens
    ):
        raise ValueError("ambiguous scheduler snapshot")
    phases = set()
    for key, count in counts.items():
        if count <= 0 or offsets[key] < 0 or key not in prompts:
            raise ValueError("invalid scheduler member")
        if offsets[key] < prompts[key]:
            phases.add("PREFILL")
        if offsets[key] + count > prompts[key]:
            phases.add("DECODE")
    return dict(
        counts=counts, offsets=offsets, phase="MIXED" if len(phases) > 1 else next(iter(phases), None)
    )


@contextmanager
def observe(scheduler, prompts):
    # Snapshot the pinned scheduler's dispatch, including requests still in chunked prefill.
    schedule = scheduler.schedule
    batches = []

    def recording_schedule(*args, **kwargs):
        output = schedule(*args, **kwargs)
        stamp = time.time_ns()
        snapshot = describe(output, prompts)
        snapshot.update(
            begin_ns=stamp,
            kv_usage=scheduler.kv_cache_manager.usage,
            waiting=len(scheduler.waiting),
            running=len(scheduler.running),
        )
        batches.append(snapshot)
        return output

    if "schedule" in vars(scheduler):
        raise RuntimeError("scheduler already instrumented")
    scheduler.schedule = recording_schedule
    try:
        yield batches
    finally:
        del scheduler.schedule


@dataclass
class Request:
    prompt: int
    limit: int
    arrival: int
    handle: object
    first_dispatch: int = 0
    times: list = field(default_factory=list)

    def metrics(self):
        if not self.first_dispatch or len(self.times) != self.limit:
            raise ValueError("incomplete request")
        gaps = [b - a for a, b in zip(self.times, self.times[1:])]
        if not self.arrival <= self.first_dispatch <= self.times[0] or any(v <= 0 for v in gaps):
            raise ValueError("non-monotonic inference timestamps")
        return dict(
            prompt_tokens=self.prompt,
            output_tokens=self.limit,
            arrival_ns=self.arrival,
            dispatch_ns=self.first_dispatch,
            output_ns=self.times,
            itl_ns=gaps,
            admission_to_dispatch_ns=self.first_dispatch - self.arrival,
            ttft_ns=self.times[0] - self.arrival,
            tpot_ns=sum(gaps) / len(gaps),
        )


def submit(engine, cb, key, prompt, limit):
    from vllm import SamplingParams

    params = SamplingParams(temperature=0, max_tokens=limit, ignore_eos=True, detokenize=False)
    tokens = {"prompt_token_ids": [5 + i % 1000 for i in range(prompt)]}
    arrival = time.time_ns()
    handle = cb.request(key, arrival) if cb else None
    engine.add_request(key, tokens, params)
    return Request(prompt, limit, arrival, handle)


def run(engine, scenario, cb, file):
    # Admission step, prompt length, output count. Later arrivals join ongoing decode.
    plan = [(0, 480, 28), (0, 320, 38), (3, 96, 44), (4, 64, 48), (4, 32, 28), (5, 160, 16)]
    pending, records, prompts = {}, {}, {}
    scheduler = engine.engine_core.engine_core.scheduler
    fault = None
    start = time.monotonic_ns()
    with observe(scheduler, prompts) as batches:
        for step in range(400):
            if time.monotonic_ns() - start > 60_000_000_000:
                raise TimeoutError("inference budget exceeded")
            for n, (when, length, limit) in enumerate(plan):
                if when == step:
                    key = f"{scenario}-{n}"
                    pending[key] = submit(engine, cb, key, length, limit)
                    prompts[key] = length
            if scenario == "stall" and step == 12:
                fault = dict(
                    type="host_step_pause",
                    begin_ns=time.time_ns(),
                    requested_ns=80_000_000,
                    active=list(pending),
                    decoding=[k for k, r in pending.items() if r.times],
                )
                time.sleep(0.08)
                fault["end_ns"] = time.time_ns()
                file.write(json.dumps(dict(scenario=scenario, fault=fault)) + "\n")
            previous = len(batches)
            results = engine.step()
            end = time.time_ns()
            if len(batches) != previous + 1:
                raise RuntimeError("unsupported scheduler execution mode")
            batch = batches[-1]
            batch.update(scenario=scenario, step=step, end_ns=end)
            batch_id = f"{scenario}-step-{step}"
            file.write(json.dumps(batch) + "\n")
            members = [pending[k] for k in batch["counts"]]
            for item in members:
                if not item.first_dispatch:
                    item.first_dispatch = batch["begin_ns"]
                    if cb:
                        cb.stage(item.handle, "QUEUE", item.arrival, item.first_dispatch)
            if members and cb:
                cb.batch(
                    [r.handle for r in members],
                    batch["phase"],
                    batch["begin_ns"],
                    end,
                    batch_id=batch_id,
                    generation=1,
                )
            for result in results:
                key = result.request_id
                item = pending[key]
                (output,) = result.outputs
                count = len(output.token_ids)
                if count == len(item.times) and not result.finished:
                    continue
                if key not in batch["counts"] or count != len(item.times) + 1:
                    raise RuntimeError("missing membership, packed, or discontinuous output")
                if cb:
                    cb.output(item.handle, end, token_index=count - 1, batch_id=batch_id, generation=1)
                item.times.append(end)
                if result.finished:
                    if output.finish_reason != "length":
                        raise RuntimeError("unexpected request completion")
                    row = item.metrics()
                    if cb:
                        observed = cb.finish(item.handle, end)
                        if (
                            observed.ttft_ns != row["ttft_ns"]
                            or float(observed.tpot_ns) != row["tpot_ns"]
                            or observed.itl_ns != row["itl_ns"][-1]
                        ):
                            raise ValueError("eTrace and host output timings disagree")
                    records[key] = row
                    del pending[key]
            if len(records) == len(plan):
                break
        else:
            raise TimeoutError("inference step bound reached")
    elapsed = time.monotonic_ns() - start
    if pending or engine.has_unfinished_requests():
        raise RuntimeError("workload did not drain")
    return dict(
        scenario=scenario,
        duration_ns=elapsed,
        requests=records,
        fault=fault,
        batches=Counter(b["phase"] for b in batches if b["phase"]),
        peak_kv_fraction=max(b["kv_usage"] for b in batches),
        peak_waiting=max(b["waiting"] for b in batches),
        tokens_per_s=sum(row["output_tokens"] for row in records.values()) * 1e9 / elapsed,
        ttft_ns=percentiles(row["ttft_ns"] for row in records.values()),
        tpot_ns=percentiles(row["tpot_ns"] for row in records.values()),
        itl_ns=percentiles(t for row in records.values() for t in row["itl_ns"]),
    )
