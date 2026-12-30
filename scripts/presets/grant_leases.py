# SPDX-License-Identifier: Apache-2.0
"""Fenced control operations for the local recorder's enhancement permits."""

from copy import deepcopy
import json
import time

from .allocation import (Inventory, RESOURCES, SECOND, digest, fields, grant, integer,
                         require, select, token, vector)
from .grant_store import read
from .lease_store import LeaseStore, RECEIPT, RECORD


LEASE_SECONDS = 15
SCHEMA = "etrace.grant-ledger/v1"


def bounded_time(path, error):
    sample = read(path, trusted=True)
    fields(sample, "source observed_ns offset_ns uncertainty_ns")
    now = time.time_ns()
    require(sample["source"] in ("chrony", "ptp") and
            0 <= now - integer(sample["observed_ns"], "observation") <= 30 * SECOND and
            type(sample["offset_ns"]) is int and
            abs(sample["offset_ns"]) + integer(sample["uncertainty_ns"], "uncertainty") <= error,
            "unverified allocation clock")
    return now


def receipt_name(uid, binding):
    return "etrace-stop-" + digest([token(uid), token(binding)])[:40]


def receipt_for(uid, permit):
    return dict(schema="etrace.grant-stopped/v1", lease_uid=uid, grant_id=permit["grant_id"],
                binding_id=permit["binding_id"], binding_generation=permit["binding_generation"],
                boot_id=permit["boot_id"], fence=permit["fence"])


def checked(state, uid):
    fields(state, "schema lease_uid inventory_digest holder term sequence duration_seconds pulse_ns "
           "clock_error_ns slots capacities waiting command_digest state_digest")
    payload = dict(state)
    checksum = payload.pop("state_digest")
    require(checksum == digest(payload) and state["schema"] == SCHEMA and state["lease_uid"] == uid and
            state["duration_seconds"] == LEASE_SECONDS and isinstance(state["slots"], dict) and
            isinstance(state["waiting"], dict) and isinstance(state["capacities"], dict), "invalid grant ledger")
    token(state["holder"])
    integer(state["term"], "term", 1, 2**31 - 1)
    integer(state["sequence"], "sequence")
    integer(state["clock_error_ns"], "clock bound", 1, SECOND)
    return integer(state["pulse_ns"], "pulse") + LEASE_SECONDS * SECOND


def validate_budget(inventory, slots):
    from collections import Counter
    used = Counter()
    for binding, slot in slots.items():
        fields(slot, "permit revoked")
        require(binding in inventory.bindings and type(slot["revoked"]) is bool, "invalid reservation")
        row = inventory.bindings[binding]
        data = slot["permit"]
        require(isinstance(data, dict), "invalid permit")
        plan = dict(inventory.plan)
        for key in ("allocation_epoch", "not_before_ns", "not_after_ns"):
            plan[key] = integer(data.get(key), key)
        require(inventory.plan["not_before_ns"] <= plan["not_before_ns"] < plan["not_after_ns"]
                <= inventory.plan["not_after_ns"] and data == grant(plan, row), "changed reservation")
        for key, amount, capacity in inventory.budgets(row):
            require(amount <= capacity - used[key], "committed capacity exceeded: " + key[0])
            used[key] += amount


def rebalance(capacities, command):
    source, destination = token(command["from_cluster"]), token(command["to_cluster"])
    require(source != destination and source in capacities and destination in capacities, "invalid transfer scope")
    slots = integer(command["slots"], "slots", 1, 10000)
    amount = vector(command["resource_vector"])
    donor, recipient = capacities[source], capacities[destination]
    require(slots < donor["slots"] and all(amount[k] < donor["resource_vector"][k] for k in RESOURCES),
            "insufficient donor quota")
    donor["slots"] -= slots
    recipient["slots"] += slots
    for key, value in amount.items():
        donor["resource_vector"][key] -= value
        recipient["resource_vector"][key] += value


def advance(plan, previous, command, uid, now, receipt=None):
    inventory = Inventory(plan)
    error = plan["clock_error_ns"]
    holder = token(command.get("holder"))
    term = integer(command.get("term"), "term", 1, 2**31 - 1)
    sequence = integer(command.get("sequence"), "sequence")
    action = command.get("op")
    args = {"claim": "", "renew": "", "allocate": "requests", "revoke": "binding_id grant_id",
            "release": "binding_id grant_id receipt_uid",
            "rebalance": "from_cluster to_cluster slots resource_vector"}
    require(isinstance(action, str) and action in args, "unknown lease action")
    fields(command, "holder term sequence op " + args[action])
    fingerprint = digest(command)
    if previous is None:
        require((action, term, sequence) == ("claim", 1, 1), "missing grant ledger")
        state = dict(schema=SCHEMA, lease_uid=token(uid), inventory_digest=digest(plan), duration_seconds=LEASE_SECONDS,
                     clock_error_ns=error, slots={}, waiting={}, capacities=deepcopy(inventory.clusters))
    else:
        expiry = checked(previous, uid)
        require(previous["inventory_digest"] == digest(plan), "inventory changed under active authority")
        if previous["sequence"] == sequence:
            require(previous["command_digest"] == fingerprint, "conflicting retry")
            return previous
        require(sequence == previous["sequence"] + 1, "stale or missing authority sequence")
        state = deepcopy(previous)
        state.pop("state_digest")
        if action == "claim":
            require(term == previous["term"] + 1 and holder != previous["holder"] and now - error > expiry + error,
                    "previous holder may still be live")
            for slot in state["slots"].values():
                slot["revoked"] = True
        else:
            require(term == previous["term"] and holder == previous["holder"] and
                    previous["pulse_ns"] <= now and now + 2 * error < expiry, "expired or stale holder")
    if action == "rebalance":
        rebalance(state["capacities"], command)
    inventory = Inventory(dict(plan, clusters=list(state["capacities"].values())))
    slots = state["slots"]
    validate_budget(inventory, slots)
    if action == "allocate":
        require(plan["not_before_ns"] <= now - error and now + 5 * SECOND + 2 * error < plan["not_after_ns"],
                "allocation outside inventory window")
        reservations = [inventory.bindings[key] for key in slots]
        selected, waiting, _ = select(inventory, command["requests"], state["waiting"], reservations)
        require(len(waiting) <= 1024, "too many waiting targets")
        state["waiting"] = waiting
        epoch = integer(plan["allocation_epoch"] + sequence, "fence")
        window = dict(plan, allocation_epoch=epoch, not_before_ns=now - error,
                      not_after_ns=min(plan["not_after_ns"], now + (plan["max_ttl_seconds"] + 5) * SECOND))
        for row in selected:
            slots[row["binding_id"]] = dict(permit=grant(window, row), revoked=False)
    elif action in ("revoke", "release"):
        binding = token(command["binding_id"])
        slot = slots.get(binding)
        require(slot and slot["permit"]["grant_id"] == command["grant_id"], "stale permit")
        if action == "revoke":
            slot["revoked"] = True
        else:
            require(slot["revoked"] and receipt == receipt_for(uid, slot["permit"]),
                    "unconfirmed withdrawal")
            del slots[binding]
    state.update(holder=holder, term=term, sequence=sequence, pulse_ns=now, command_digest=fingerprint)
    return dict(state, state_digest=digest(state))


def transact(store, plan, command, clock):
    obj, previous = store.fetch(RECORD)
    if previous is None:
        require(not obj.get("spec", {}).get("holderIdentity") and
                obj["metadata"].get("annotations", {}).get("etrace.io/grant-inventory") == digest(plan),
                "not an unused provisioned grant Lease")
    receipt = None
    if command.get("op") == "release":
        name = receipt_name(store.uid, command.get("binding_id"))
        _, receipt = LeaseStore(name, command.get("receipt_uid")).fetch(RECEIPT)
    error = integer(plan.get("clock_error_ns"), "clock bound", 1, SECOND)
    now = bounded_time(clock, error)
    state = advance(plan, previous, command, store.uid, now, receipt)
    if state is not previous:
        ready = bounded_time(clock, error)
        require(0 <= ready - now <= 2 * SECOND, "authority transaction exceeded its time budget")
        if previous and command["op"] != "claim":
            require(ready + 2 * error + 2 * SECOND < checked(previous, store.uid),
                    "lease too close to expiry to commit")
        store.commit(obj, RECORD, state)
    return state


def manage(args):
    store = LeaseStore(args.name, args.uid)
    if args.operation:
        command = read(args.operation, trusted=True)
        policy = read(args.inventory, trusted=True)
        require(isinstance(policy, dict) and isinstance(command, dict), "invalid grant inputs")
        state = transact(store, policy, command, args.clock)
    else:
        _, state = store.fetch(RECORD)
    if state is None:
        print("{}")
        return
    expiry = checked(state, store.uid)
    print(json.dumps(dict(holder=state["holder"], term=state["term"], sequence=state["sequence"],
                          expires_ns=expiry, reserved={key: dict(grant_id=value["permit"]["grant_id"],
                                                                revoked=value["revoked"])
                                                       for key, value in state["slots"].items()})))
