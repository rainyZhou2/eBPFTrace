# SPDX-License-Identifier: Apache-2.0
"""Check an independent observation against a preregistered isolated attempt."""

PROFILES = {
    "T0": ("cuda2", "cuda4", "cuda8"),
    "T1": ("rdma", "socket"),
    "T2": ("ddp", "fsdp"),
    "T3": ("tp",),
    "T4": ("sglang", "vllm"),
    "T5": ("3fs", "object"),
}
CASES = {
    "T0": ("control", "stream", "event_rerecord", "delayed_rank", "multi_device", "graph_replay"),
    "T1": ("control", "slow_sender", "slow_consumer", "one_way", "recovery"),
    "T2": ("control", "dataloader", "cpu_quota", "memory_reclaim", "compute", "checkpoint_sync", "checkpoint_async"),
    "T3": ("control", "data_skew", "different_group", "tied", "multi"),
    "T4": ("control", "long_input", "short_input", "prefix_hit", "prefix_miss", "mixed_batch", "queue",
           "prefill", "decode", "kv_transfer", "preempt", "speculative"),
    "T5": ("control", "slow_target", "bypass", "metadata", "ec_quorum", "retry"),
}


def _require(ok):
    if not ok:
        raise ValueError("independent observation contradicts the registered attempt")


def _count(value):
    _require(type(value) is int and 0 <= value < (1 << 63))
    return value


def _recorded(rows):
    _require(isinstance(rows, list) and 0 < len(rows) <= 4096)
    return rows


def _time(value, begin, end):
    _require(begin <= _count(value) <= end)
    return value


def _ranks(rows, count, begin, end):
    _require(len(_recorded(rows)) == count and {_count(row["rank"]) for row in rows} == set(range(count)))
    for row in rows:
        _require(_time(row["begin_ns"], begin, end) < _time(row["end_ns"], begin, end))


def _transport(ref, profile, observations, begin, end, error):
    _require(ref["sender"] and ref["receiver"] and ref["sender"] != ref["receiver"])
    _require(ref["transport"] == profile == observations["transport"])
    sent, delivered, consumed = (_time(ref[field], begin, end)
                                 for field in ("send_ns", "delivered_ns", "consumed_ns"))
    _require(sent + 2 * error <= delivered <= consumed)
    if profile == "rdma":
        _time(ref["local_cqe_ns"], sent, end)
    else:
        _require(ref.get("local_cqe_ns") is None)
    for item in ref["observed_stages"]:
        if item["stage"] == "slow_sender":
            _require(item["end_ns"] <= sent + error)
        if item["stage"] == "slow_consumer":
            _require(delivered <= item["begin_ns"] + error and item["end_ns"] <= consumed + error)


def _inference(ref, case, begin, end):
    _require(ref["engine_version"] and ref["replay_digest"])
    clients = _recorded(ref["requests"])
    events = _recorded(ref["engine_events"])
    keys = {row["request_id"] for row in clients}
    _require(len(keys) == len(clients) and keys == {row["request_id"] for row in events})
    for request in clients:
        times = [_time(request[key], begin, end) for key in ("arrival_ns", "first_ns", "last_ns")]
        _require(times[0] <= times[1] <= times[2] and _count(request["tokens"]) > 0)
    lengths = [_count(row["input_tokens"]) for row in clients]
    _require(all(lengths))
    if case in ("long_input", "short_input", "mixed_batch"):
        _require(min(lengths) < max(lengths))
    if case in ("prefix_hit", "prefix_miss", "mixed_batch", "preempt", "speculative", "kv_transfer"):
        _require(any(event["phase"] == case for event in events))


def _storage(ref, case, begin, end):
    io_id = ref["operation_id"]
    logs = _recorded(ref["target_logs"])
    _require(all(item["io_id"] == io_id for item in logs))
    committed = _time(ref["commit_ns"], begin, end)
    _time(ref["consumed_ns"], committed, end)
    completed = {item["target"] for item in logs if _time(item["ack_ns"], begin, ref["restored_ns"]) <= committed
                 and item.get("status", "SATISFIED") == "SATISFIED"}
    _require(0 < _count(ref["required_acks"]) <= len(completed))
    if case in ("ec_quorum", "bypass"):
        _require(len(completed) < len({item["target"] for item in logs}))
    if case == "retry":
        _require(len({row["attempt"] for row in logs}) >= 2)


def _compare(operations, independent, keys, times, error):
    def keyed(rows):
        result = {tuple(row[k] for k in keys): row for row in _recorded(rows)}
        _require(len(result) == len(rows))
        return result
    actual, observed = keyed(operations), keyed(independent)
    _require(actual.keys() == observed.keys())
    for k, row in actual.items():
        for field in times:
            _require(abs(_count(row[field]) - _count(observed[k][field])) <= error)


def _check_measurements(family, case, observations, ref, error):
    operations = observations.get("operations")
    if operations is None:
        return
    if family == "T1":
        _require(ref.get("observed_transport") is True)
        _compare(operations, [ref], (), ("send_ns", "delivered_ns", "consumed_ns"), error)
    elif family == "T4":
        _compare(operations, ref["requests"], ("request_id", "tokens", "input_tokens"),
                 ("arrival_ns", "first_ns", "last_ns"), error)
        if "injected_request_id" in observations:
            selected = observations["injected_request_id"]
            if case == "control":
                _require(selected is None)
            else:
                _require(selected in {item["request_id"] for item in operations})
                client = next(item for item in ref["requests"] if item["request_id"] == selected)
                injection = next(item for item in ref["observed_stages"] if item["stage"] == case)
                _require(any(event["phase"] == case and event["request_id"] == selected and
                             client["arrival_ns"] - error <= _count(event["at_ns"]) <= injection["begin_ns"] + error
                             for event in ref["engine_events"]))
        elif case in ("queue", "prefill", "decode"):
            _require(any(event["phase"] == case for event in ref["engine_events"]))
    elif family == "T5":
        _require(observations["required_acks"] == ref["required_acks"])
        _compare(operations, ref["target_logs"], ("target", "attempt", "status"), ("ack_ns",), error)
        for field in ("commit_ns", "consumed_ns"):
            _require(abs(_count(observations[field]) - _count(ref[field])) <= error)
        if case == "retry":
            _require(any(r["attempt"] == 1 and r["status"] != "SATISFIED" for r in operations))
            _require(any(r["attempt"] == 2 and r["status"] == "SATISFIED" for r in operations))
    else:
        _compare(operations, ref["timeline"] if family == "T0" else ref["steps"], ("rank",),
                 ("begin_ns", "end_ns"), error)
        if "counters" in observations:
            counters = observations["counters"]
            _require(_count(counters["after"]) - _count(counters["before"]) == ref[case + "_delta"])


def verdict(trial, result, ref):
    """A match records agreement with a separate observer, never a release decision."""
    _require(isinstance(ref, dict) and ref.get("recovered") is True and trial.get("attempt"))
    _require(all(ref.get(k) == trial[k] for k in ("id", "attempt", "mode", "profile")))
    _require(ref["operation_id"] and ref["operation_id"] == result["observations"]["operation_id"])
    if "replay_digest" in result["observations"]:
        _require(ref.get("replay_digest") == result["observations"]["replay_digest"])
    _require((_count(ref["capture_count"]) == 0) == (trial["mode"] == "off"))
    error = _count(ref["clock_error_ns"])
    begin, end = result["start_ns"], result["completion_ns"]
    _require(2 * error < end - begin)
    expected = {row["stage"]: row for row in result["injected"]}
    stages = ref["observed_stages"]
    _require(isinstance(stages, list) and len(stages) == len(expected) and
             {row["stage"] for row in stages} == set(expected))
    for observed in stages:
        original = expected[observed["stage"]]
        _require(2 * error < trial["delay_ms"] * 1000000)
        for key in ("begin_ns", "end_ns"):
            _require(abs(_time(observed[key], begin, result["restored_ns"]) - original[key]) <= error)
    family, profile, case = trial["family"], trial["profile"], trial["case"]
    if family == "T0":
        _ranks(ref["timeline"], int(profile[-1]), begin, end)
        _require(len(set(ref["groups"])) == 2 and ref["gemm_verified"] is True and ref["framework_version"])
    elif family == "T1":
        _transport(ref, profile, result["observations"], begin, end, error)
    elif family in ("T2", "T3"):
        _ranks(ref["steps"], _count(ref["world_size"]), begin, end)
        _require(ref["world_size"] >= 2 and ref["hardware"] and ref["model_digest"] and ref["data_digest"])
        _require(_count(ref["effective_batch"]) > 0)
        if family == "T3":
            _require(ref["schedule"] and set(ref["members"]) == set(range(ref["world_size"])))
        if case in ("cpu_quota", "memory_reclaim"):
            _require(_count(ref[case + "_delta"]) > 0)
    elif family == "T4":
        _inference(ref, case, begin, end)
    elif family == "T5":
        _require(abs(_count(ref["restored_ns"]) - result["restored_ns"]) <= error)
        _storage(ref, case, begin, end)
    else:
        raise ValueError("unknown experiment tier")
    _check_measurements(family, case, result["observations"], ref, error)
    confirmed = ref["confirmed_stages"]
    _require(isinstance(confirmed, list) and len(confirmed) == len(set(confirmed)))
    expected_causes = set() if case in ("control", "bypass", "ec_quorum", "checkpoint_async") else set(expected)
    if trial["mode"] == "off":
        _require(not confirmed)
    else:
        _require(set(confirmed) == expected_causes)
    return "REFERENCE_MATCH"
