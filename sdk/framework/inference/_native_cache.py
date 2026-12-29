# SPDX-License-Identifier: Apache-2.0
"""Bounded host-side cache observations for the pinned schedulers."""

from collections import OrderedDict
from dataclasses import dataclass
import hashlib
import json

from etrace_flight_recorder import _number
from ._cache import CacheBlock
from ._publisher import label


@dataclass(frozen=True)
class CacheScope:
    model_id: str
    model_version: str
    cache_namespace: str
    shard: int
    generation: int

    def __post_init__(self):
        label(self.model_id)
        label(self.model_version)
        label(self.cache_namespace)
        _number(self.shard, 32)
        _number(self.generation, minimum=1)


@dataclass(frozen=True)
class SplitKV:
    producer: str
    consumer: str
    producer_epoch: int

    def __post_init__(self):
        if label(self.producer) == label(self.consumer):
            raise ValueError("cache transfer requires distinct hosts")
        _number(self.producer_epoch, minimum=1)


def _digest(*parts):
    return hashlib.sha256(json.dumps(parts, separators=(",", ":")).encode()).hexdigest()


def _block_ids(values):
    if not isinstance(values, (list, tuple)) or not 1 <= len(values) <= 4096:
        raise ValueError("invalid block set")
    ids = tuple(_number(v, 32) for v in values)
    if len(set(ids)) != len(ids):
        raise ValueError("duplicate block identity")
    return ids


def _block_groups(groups):
    if not isinstance(groups, (list, tuple)) or not 1 <= len(groups) <= 64:
        raise ValueError("invalid KV group count")
    if any(not isinstance(ids, (list, tuple)) for ids in groups) or sum(map(len, groups)) > 4096:
        raise ValueError("invalid KV block groups")
    # Preserve empty groups and positions. A pool eviction addresses the physical ID across all groups.
    return tuple(_block_ids(ids) if ids else () for ids in groups)


@dataclass(frozen=True)
class _Hit:
    block: CacheBlock
    tokens: int
    ids: tuple
    groups: tuple


@dataclass(frozen=True)
class _Candidate:
    block: CacheBlock
    at: int
    prior: int
    reused: int
    groups: tuple
    transfer: dict

    def matches(self, groups):
        return (len(self.groups) == len(groups)
                and all(actual[:len(prefix)] == prefix for prefix, actual in zip(self.groups, groups)))


class NativeCache:
    def __init__(self, cb, scope, split):
        if not isinstance(scope, CacheScope):
            raise ValueError("invalid cache scope")
        self.cb, self.scope, self.split = cb, scope, split
        if split is not None and not callable(split):
            self._validate_pair(split)
        self._matched = {}
        self._blocks = OrderedDict()
        self._generation = scope.generation
        self._by_id = {}
        self._links = 0
        self._received = {}
        self._available = {}
        self._allocated_remote = set()

    def _validate_pair(self, pair):
        if (not isinstance(pair, SplitKV) or self.cb._sender.host not in (pair.producer, pair.consumer)
                or (self.cb._sender.host == pair.producer
                    and str(pair.producer_epoch) != self.cb._run["engine_epoch"])):
            raise ValueError("invalid split prefill/decode endpoint")
        return pair

    def _block(self, key, native, origin, *, generation=None):
        generation = self.scope.generation if generation is None else generation
        identity = _digest(self.cb._kind, native, origin)
        token = _digest(identity, key.member(), self.cb._run["run_key"], generation)
        return CacheBlock(self.scope.model_id, self.scope.model_version, self.scope.cache_namespace,
                          self.scope.shard, identity, generation, token)

    def _local(self, key, groups, tokens):
        ids = tuple(dict.fromkeys(i for group in groups for i in group))
        if not ids:
            raise ValueError("missing physical KV block identity")
        block = self._block(key, groups[0] if len(groups) == 1 else groups, self.cb._run["engine_epoch"],
                            generation=self._generation)
        return _Hit(block, tokens, ids, groups)

    def partial(self, key, phase, begin, end, **counts):
        self.cb.kv(key, phase, begin, end, model_version=self.scope.model_version,
                   cache_namespace=self.scope.cache_namespace, shard=self.scope.shard,
                   generation=self.scope.generation, **counts)

    def lookup(self, key, result, begin, end):
        blocks, matched = result
        self._clear_lookup(key)
        self.partial(key, "KV_LOOKUP", begin, end)
        if _number(matched, 32):
            hit = self._local(key, _block_groups(blocks.get_block_ids()), matched)
            self._track(key, hit)
            self._matched[key] = hit

    def _clear_lookup(self, key):
        hit = self._matched.get(key)
        if hit:
            self._forget((key, hit.block))
        return hit

    def allocated(self, key, result, matched, begin, end, computed=None):
        hit = self._clear_lookup(key)
        if result is None:
            return
        groups = _block_groups(result.get_block_ids())
        if any(groups):
            allocation = self._local(key, groups, 0)
            self._track(key, allocation)
            self.cb.cache(key, allocation.block, "KV_ALLOCATE", begin, end)
        if matched:
            if (not hit or hit.tokens != _number(matched, 32) or computed is None or
                    self._local(key, _block_groups(computed.get_block_ids()), matched).block.block_id
                    != hit.block.block_id):
                raise ValueError("unverified allocated prefix")
            self._verified(key, hit, end)

    def sglang_prefix(self, key, req, reused, begin):
        # Reading the tree node identity avoids synchronizing device-resident prefix_indices.
        node = getattr(getattr(req, "last_node", None), "id", None)
        if reused and node is not None:
            ids = (_number(node),)
            self._verified(key, self._local(key, (ids,), reused), begin)
        elif reused:
            self.partial(key, "KV_VERIFIED_HIT", begin, begin, input_tokens=reused, reused_tokens=reused)

    def _verified(self, key, hit, at):
        self._track(key, hit)
        self.cb.cache(key, hit.block, "KV_VERIFIED_HIT", at, at, input_tokens=hit.tokens,
                      reused_tokens=hit.tokens)
        self._available.setdefault(key, {})["VERIFIED_HIT"] = _Candidate(
            hit.block, at, hit.tokens, hit.tokens, hit.groups, {})

    def recomputed(self, key, begin, end, prior, tokens, groups):
        if not groups or not any(groups):
            self.partial(key, "KV_RECOMPUTE", begin, end, input_tokens=tokens)
            return
        self._generation += 1
        rebuilt = self._local(key, groups, tokens)
        self._track(key, rebuilt)
        self.cb.cache(key, rebuilt.block, "KV_RECOMPUTE", begin, end, input_tokens=tokens)
        self._available.setdefault(key, {})["RECOMPUTE"] = _Candidate(
            rebuilt.block, end, prior + tokens, 0, groups, {})

    def _track(self, key, hit):
        ref = key, hit.block
        if ref in self._blocks:
            return
        while self._links + len(hit.ids) > 16384:
            self._forget(next(iter(self._blocks)))
            self.cb._drop("kv_lifecycle_capacity")
        self._blocks[ref] = hit.ids
        for block in hit.ids:
            self._by_id.setdefault(block, set()).add(ref)
        self._links += len(hit.ids)

    def _forget(self, ref):
        ids = self._blocks.pop(ref)
        for block in ids:
            keys = self._by_id[block]
            keys.discard(ref)
            if not keys:
                del self._by_id[block]
        self._links -= len(ids)
        key, block = ref
        if key in self._matched and self._matched[key].block == block:
            self._matched.pop(key)
            return False
        ready = self._available.get(key, {})
        for kind, candidate in tuple(ready.items()):
            if candidate.block == block:
                del ready[kind]
        received = self._received.get(key)
        if received and received[0] == block:
            self._received.pop(key)
            self._allocated_remote.discard(key)
        return True

    def evict(self, block_id, begin, end):
        _number(block_id)
        self._generation += 1
        for key, block in tuple(self._by_id.get(block_id, ())):
            if self._forget((key, block)):
                self.cb._observed_eviction(key, block, begin, end)

    def _transfer(self, key, native):
        pair = self._validate_pair(self.split(key, native) if callable(self.split) else self.split)
        if self.cb._kind == "vllm":
            engine = native["remote_engine_id"]
            if not isinstance(engine, str) or not 1 <= len(engine) <= 256:
                raise ValueError("invalid remote engine")
            ids = native["remote_block_ids"]
            if not isinstance(ids, (list, tuple)) or not ids:
                raise ValueError("empty remote KV groups")
            groups = _block_groups(ids if isinstance(ids[0], (tuple, list)) else (ids,))
            if not any(groups):
                raise ValueError("missing remote blocks")
            protocol = (engine, groups[0] if len(groups) == 1 else groups)
        else:
            protocol = _number(native.bootstrap_room)
        block = self._block(key, protocol, str(pair.producer_epoch))
        return block, dict(transfer_id=_digest("transfer", block.reuse_token),
                           producer=pair.producer, consumer=pair.consumer, producer_epoch=pair.producer_epoch)

    def send(self, key, native, at, requires=()):
        block, details = self._transfer(key, native)
        self.cb.cache(key, block, "KV_TRANSFER_START", at, at, requires=requires, **details)

    def allocate_remote(self, key, request, count, blocks):
        if _number(count, 32) and request.kv_transfer_params:
            if key in self._received:
                raise ValueError("ambiguous remote allocation")
            block, details = self._transfer(key, request.kv_transfer_params)
            groups = _block_groups(blocks.get_block_ids()) if hasattr(blocks, "get_block_ids") else ()
            if any(groups):
                ids = tuple(dict.fromkeys(i for group in groups for i in group))
                self._track(key, _Hit(block, count, ids, groups))
            self._received[key] = block, details, count, groups
            self._allocated_remote.add(key)

    def receive(self, key, at, req=None):
        if req is not None:
            block, details = self._transfer(key, req)
            self._received[key] = block, details, None, ()
        elif key in self._allocated_remote:
            self._allocated_remote.remove(key)
            block, details, _, _ = self._received[key]
        else:
            raise ValueError("unmatched remote completion")
        self.cb.cache(key, block, "KV_TRANSFER_END", at, at, **details)

    def available(self, key, at, request=None):
        block, details, count, groups = self._received.pop(key)
        self.cb.cache(key, block, "KV_AVAILABLE", at, at, **details)
        if request is not None:
            # NIXL transfers the full prefix, then vLLM recomputes its last token for logits.
            local = _number(request.num_prompt_tokens, 32) - count
            confirmed = _number(request.num_computed_tokens, 32) - local
            if local < 0 or confirmed <= 0:
                return
            count = min(count, confirmed)
        self._available.setdefault(key, {})["TRANSFER"] = _Candidate(
            block, at, count or 0, count or 0, groups, details)

    def consume(self, key, at, prior, op, groups):
        ready = self._available.get(key, {})
        candidates = [(name, c) for name, c in ready.items() if c.at <= at and prior >= c.prior]
        if not candidates:
            return 0, ()
        for name, _ in candidates:
            del ready[name]
        if len(candidates) > 1 and (not groups or any(not any(c.groups) for _, c in candidates)):
            raise ValueError("missing KV winner evidence")
        selected = [(name, c) for name, c in candidates if
                    (c.matches(groups) if groups and any(c.groups) else name != "RECOMPUTE")]
        if not selected:
            return 0, ()
        if len(selected) != 1:
            raise ValueError("ambiguous KV winner")
        name, winner = selected[0]
        self.cb.cache(key, winner.block, "KV_CONSUME", at, at, winner=name, operation_id=op, **winner.transfer)
        return winner.reused, (op,)

    def retire(self, key):
        # A physical block may outlive the request that allocated or used it.
        self._clear_lookup(key)
        self._received.pop(key, None)
        self._available.pop(key, None)
        self._allocated_remote.discard(key)
