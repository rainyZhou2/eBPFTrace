# SPDX-License-Identifier: Apache-2.0
"""One bounded trial on a dedicated allocation. Started by fault_matrix.py."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from datetime import timedelta
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import stat
import sys
import tempfile
import time

if __package__:
    from .fault_reference import CASES, PROFILES
else:
    from fault_reference import CASES, PROFILES


def _request(trial):
    request = dict(trial, version=1)
    family = trial["family"]
    if family == "T1":
        request.update(nodes=2, gpu_per_node=1, transport=trial["profile"], payload_bytes=65536,
                       direction=[0, 1], require_consumer=True, require_local_cqe=trial["profile"] == "rdma")
    elif family == "T4":
        request.update(input_lengths=[16, 512], output_tokens=8, batch_size=2, temperature=0,
                       prefix_tokens=8 if trial["case"] == "prefix_hit" else 0,
                       speculative=trial["case"] == "speculative")
    elif family == "T5":
        request.update(io_id=trial["id"], payload_bytes=8192, private_objects=True, consume_after_commit=True,
                       targets=3 if trial["case"] == "ec_quorum" else 2,
                       required_acks=2 if trial["case"] == "ec_quorum" else 1)
    else:
        request.update(ranks=2, effective_batch=64, width=64, private_cgroup=True)
    workload = {k: v for k, v in request.items() if k not in ("id", "attempt", "io_id", "mode")}
    request["replay_digest"] = hashlib.sha256(json.dumps(workload, sort_keys=True).encode()).hexdigest()
    return request


def _fixture(trial, path):
    if path is None:
        return None
    info, parent = path.lstat(), path.parent.stat()
    if (not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077
            or parent.st_uid != os.geteuid() or parent.st_mode & 0o077):
        raise ValueError("fixture must be a private, owned Unix socket in a private directory")
    request = _request(trial)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(60)
        client.connect(os.fspath(path))
        client.sendall(json.dumps(request).encode() + b"\n")
        with client.makefile("rb") as stream:
            raw = stream.readline((1 << 20) + 1)
    if len(raw) > 1 << 20 or not raw.endswith(b"\n"):
        raise ValueError("incomplete fixture result")
    result = json.loads(raw)
    if any(result.get(key) != trial[key] for key in ("id", "attempt", "profile")):
        raise ValueError("foreign fixture attempt")
    if result.get("status") == "UNAVAILABLE" and result.get("started") is False:
        return None
    if result["observations"]["replay_digest"] != request["replay_digest"]:
        raise ValueError("fixture replay mismatch")
    return {**trial, **result}


def _delay(trial, stage):
    start = time.monotonic_ns()
    time.sleep(trial["delay_ms"] / 1000)
    return dict(stage=stage, begin_ns=start, end_ns=time.monotonic_ns())


def _gpu_step(torch, dist, groups, rank, device, case, cause):
    with torch.cuda.device(device):
        compute, consumer = torch.cuda.Stream(), torch.cuda.Stream()
        ready = torch.cuda.Event()
        with torch.cuda.stream(compute):
            a = torch.full((128, 128), rank + 1., device=device)
            b = torch.ones_like(a)
            cause("stream")
            result = a @ b
            ready.record()
        with torch.cuda.stream(consumer):
            consumer.wait_event(ready)
            output = result.clone()
        with torch.cuda.stream(compute):
            cause("event_rerecord")
            ready.record()
        torch.cuda.synchronize()
        if case == "graph_replay":
            graph = torch.cuda.CUDAGraph()
            with torch.cuda.graph(graph, stream=compute):
                output.copy_(a @ b)
            cause("graph_replay")
            graph.replay()
            graph.replay()
            torch.cuda.synchronize()
        if case == "multi_device" and rank == 0:
            cause("multi_device")
            other = output.to("cuda:1")
            if not torch.equal(other.to(device), output):
                raise RuntimeError("cross-device mismatch")
        cause("delayed_rank")
        n = dist.get_world_size()
        for group in groups:
            reduced = output.clone()
            dist.all_reduce(reduced, group=group)
            if not torch.all(reduced == 128 * n * (n + 1) // 2).item():
                raise RuntimeError("collective mismatch")


def _model(torch, profile, device, rank, seed):
    torch.manual_seed(seed + (rank if profile == "tp" else 0))
    width = 32 if profile == "tp" else 64
    model = torch.nn.Sequential(torch.nn.Linear(64, width, bias=False), torch.nn.ReLU(),
                                torch.nn.Linear(width, 64, bias=False)).to(device)
    if profile == "ddp":
        model = torch.nn.parallel.DistributedDataParallel(model, device_ids=[rank])
    if profile == "fsdp":
        from torch.distributed.fsdp import FullyShardedDataParallel
        model = FullyShardedDataParallel(model, device_id=device)
    return model, torch.optim.SGD(model.parameters(), lr=.01)


def _rank(rank, world, trial, root, cgroup):
    measurements = {}
    if cgroup and rank == world - 1:
        from training_limits import attach
        attach(cgroup)
    import torch
    import torch.distributed as dist
    torch.set_num_threads(1)
    torch.cuda.set_device(rank)
    device = torch.device("cuda", rank)
    dist.init_process_group("nccl", init_method=(root / "store").as_uri(), rank=rank, world_size=world,
                            timeout=timedelta(seconds=45))
    try:
        groups = [dist.group.WORLD, dist.new_group(list(range(world)), timeout=timedelta(seconds=45))]
        profile, seed = trial["profile"], trial["workload_seed"]
        if trial["family"] != "T0":
            model, optimizer = _model(torch, profile, device, rank, seed)
        spans = []
        with ThreadPoolExecutor(max_workers=1) as writes:
            for iteration in range(2):
                case = trial["case"] if iteration else "control"

                def cause(stage):
                    selected = case == stage or (case == "multi" and stage in ("dataloader", "compute"))
                    if selected and rank == (0 if stage == "multi_device" else world - 1):
                        spans.append(_delay(trial, stage))

                dist.barrier()
                torch.cuda.synchronize()
                start = time.monotonic_ns()
                pending = None
                if trial["family"] == "T0":
                    _gpu_step(torch, dist, groups, rank, device, case, cause)
                else:
                    torch.manual_seed(seed + (0 if profile == "tp" else rank))
                    if cgroup and rank == world - 1 and iteration:
                        from training_limits import measure
                        span, counters = measure(cgroup, trial)
                        spans.append(span)
                        measurements[case] = counters
                    cause("dataloader")
                    inputs = torch.randn((64 if profile == "tp" else 32, 64), device=device)
                    optimizer.zero_grad(set_to_none=True)
                    if case == "tied":
                        spans.append(_delay(trial, "worker-" + str(rank)))
                    cause("data_skew")
                    cause("compute")
                    result = model(inputs)
                    if profile == "tp":
                        from torch.distributed.nn.functional import all_reduce
                        cause("different_group")
                        transfer = dist.all_reduce(inputs.detach().clone(), group=groups[0], async_op=True)
                        result = all_reduce(result, group=groups[int(case == "different_group")])
                        transfer.wait()
                    loss = result.square().mean()
                    if not torch.isfinite(loss).item():
                        raise RuntimeError("nonfinite loss")
                    loss.backward()
                    optimizer.step()
                    if case.startswith("checkpoint_"):
                        state = model.state_dict()
                        if rank == world - 1:
                            snapshot = {key: value.detach().cpu() for key, value in state.items()}

                            def checkpoint():
                                cause(case)
                                torch.save(snapshot, root / "checkpoint.pt")

                            if case == "checkpoint_async":
                                pending = writes.submit(checkpoint)
                            else:
                                checkpoint()
                torch.cuda.synchronize()
                dist.barrier()
                torch.cuda.synchronize()
                end = time.monotonic_ns()
                if pending:
                    pending.result()
        record = dict(rank=rank, begin_ns=start, end_ns=end, injected=spans, **measurements,
                      device=torch.cuda.get_device_name(rank), torch=str(torch.__version__))
        (root / f"rank-{rank}").write_text(json.dumps(record))
    finally:
        dist.destroy_process_group()


def _native(trial, limits=None):
    if not os.environ.get("CUDA_VISIBLE_DEVICES"):
        return None
    import torch
    world = int(trial["profile"][-1]) if trial["family"] == "T0" else 2
    if not torch.distributed.is_nccl_available() or torch.cuda.device_count() < world:
        return None
    before = dict(files=sorted(os.listdir()), delay_ms=0)
    with tempfile.TemporaryDirectory(dir=Path.cwd()) as private:
        root = Path(private)
        group = nullcontext(None)
        if limits:
            from training_limits import child
            group = child(limits, trial)
        with group as cgroup:
            torch.multiprocessing.spawn(_rank, args=(world, trial, root, cgroup), nprocs=world)
        ranks = [json.loads((root / f"rank-{rank}").read_text()) for rank in range(world)]
    after = dict(files=sorted(os.listdir()), delay_ms=0)
    spans = [span for row in ranks for span in row.pop("injected")]
    observations = dict(operation_id=trial["id"], operations=ranks)
    if limits:
        observations.update(replay_digest=_request(trial)["replay_digest"], counters=ranks[-1][trial["case"]])
        before.update(cgroup_present=False)
        after.update(cgroup_present=cgroup.exists())
    return dict(**trial, restored=before == after, before=before, after=after,
                start_ns=min(r["begin_ns"] for r in ranks), completion_ns=max(r["end_ns"] for r in ranks),
                restored_ns=time.monotonic_ns(), injected=spans,
                observations=observations)


def validate(trial):
    family = trial["family"]
    if (family not in PROFILES or trial["profile"] not in PROFILES[family] or trial["case"] not in CASES[family]
            or trial["mode"] not in ("off", "host", "baseline", "targeted", "framework")
            or any(not re.fullmatch("[a-f0-9]{32}", trial[name]) for name in ("id", "attempt"))
            or trial["warmup"] != 1 or trial["measure"] != 1 or type(trial["workload_seed"]) is not int
            or not 0 <= trial["workload_seed"] < 1 << 31 or type(trial["delay_ms"]) is not int
            or not 0 <= trial["delay_ms"] <= 2000 or (trial["case"] == "control") != (trial["delay_ms"] == 0)):
        raise ValueError("invalid isolated trial")


def _dedicated(trial, params):
    family = trial["family"]
    if family == "T1":
        import transfer_trial as workload
    elif family == "T4":
        import engine_trial as workload
    elif family == "T5":
        import storage_trial as workload
    else:
        if not params.get("delegated_cgroup"):
            return None
        return _native(trial, params)
    return workload.run(trial, _request(trial), params)


def main():
    from allocation import lease, unique
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--fixture", type=Path)
    group.add_argument("--allocation", type=Path)
    parser.add_argument("--timeout", type=int, default=60)
    args = parser.parse_args()
    raw = sys.stdin.buffer.read(4097)
    if len(raw) > 4096:
        raise ValueError("oversized trial")
    trial = json.loads(raw, object_pairs_hook=unique)
    validate(trial)
    os.environ.update(ETRACE_TRIAL_ID=trial["id"], ETRACE_TRIAL_ATTEMPT=trial["attempt"],
                      ETRACE_TRIAL_MODE=trial["mode"])
    dedicated = trial["family"] in ("T1", "T4", "T5") or trial["case"] in ("cpu_quota", "memory_reclaim")
    params = lease(args.allocation, trial, args.timeout)
    if args.allocation and params is None:
        return 77
    with os.fdopen(os.dup(1), "w") as output:
        os.dup2(2, 1)
        try:
            if dedicated:
                result = _dedicated(trial, params) if params is not None else _fixture(trial, args.fixture)
            else:
                result = _native(trial)
        except ModuleNotFoundError as error:
            if error.name == "torch":
                return 77
            raise
        if result is None:
            return 77
        print(json.dumps(result, allow_nan=False), file=output)
        return 0


if __name__ == "__main__":
    sys.exit(main())
