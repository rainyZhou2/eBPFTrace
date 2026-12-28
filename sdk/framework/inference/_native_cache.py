# SPDX-License-Identifier: Apache-2.0
"""Bounded host-side cache observations for the pinned schedulers."""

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


@dataclass(frozen=True)
class _Hit:
    block: CacheBlock
    tokens: int
    ids: tuple


class NativeCache:
    def __init__(self, cb, scope, split):
        if not isinstance(scope, CacheScope):
            raise ValueError("invalid cache scope")
        if split is not None:
            if (not isinstance(split, SplitKV) or cb._sender.host not in (split.producer, split.consumer)
                    or (cb._sender.host == split.producer and str(split.producer_epoch) != cb._run["engine_epoch"])):
                raise ValueError("invalid split prefill/decode endpoint")
        self.cb, self.scope, self.split = cb, scope, split
        self._matched = {}
        self._hits = {}
        self._by_id = {}
        self._links = 0
        self._received = {}
        self._available = {}
        self._allocated_remote = set()

    def _block(self, key, native, origin):
        identity = _digest(self.cb._kind, native, origin)
        token = _digest(identity, key.member(), self.cb._run["run_key"], self.scope.generation)
        return CacheBlock(self.scope.model_id, self.scope.model_version, self.scope.cache_namespace,
                          self.scope.shard, identity, self.scope.generation, token)

    def partial(self, key, phase, begin, end, **counts):
        self.cb.kv(key, phase, begin, end, model_version=self.scope.model_version,
                   cache_namespace=self.scope.cache_namespace, shard=self.scope.shard,
                   generation=self.scope.generation, **counts)

    def lookup(self, key, result, begin, end):
        blocks, matched = result
        self._matched.pop(key, None)
        self.partial(key, "KV_LOOKUP", begin, end)
        if _number(matched, 32):
            groups = blocks.get_block_ids()
            if len(groups) != 1:
                raise ValueError("unsupported multi-group KV cache")
            ids = _block_ids(groups[0])
            block = self._block(key, ids, self.cb._run["engine_epoch"])
            self._matched[key] = _Hit(block, matched, ids)

    def allocated(self, key, result, matched, begin, end):
        hit = self._matched.pop(key, None)
        if result is None:
            return
        if any(result.get_block_ids()):
            self.partial(key, "KV_ALLOCATE", begin, end)
        if matched:
            if not hit or hit.tokens != matched:
                raise ValueError("unverified allocated prefix")
            self._verified(key, hit, end)

    def sglang_prefix(self, key, req, reused, begin):
        # Reading the tree node identity avoids synchronizing device-resident prefix_indices.
        node = getattr(getattr(req, "last_node", None), "id", None)
        if reused and node is not None:
            ids = (_number(node),)
            block = self._block(key, ids, self.cb._run["engine_epoch"])
            self._verified(key, _Hit(block, reused, ids), begin)
        elif reused:
            self.partial(key, "KV_VERIFIED_HIT", begin, begin, input_tokens=reused, reused_tokens=reused)

    def _verified(self, key, hit, at):
        if self._links + len(hit.ids) > 16384:
            raise BufferError("active cache membership capacity")
        self.cb.cache(key, hit.block, "KV_VERIFIED_HIT", at, at, input_tokens=hit.tokens,
                      reused_tokens=hit.tokens)
        self._forget(key)
        self._hits[key] = hit
        for block in hit.ids:
            self._by_id.setdefault(block, set()).add(key)
        self._links += len(hit.ids)
        self._available[key] = hit.block, {}, hit.tokens, at

    def _forget(self, key):
        hit = self._hits.pop(key, None)
        if hit:
            for block in hit.ids:
                keys = self._by_id[block]
                keys.discard(key)
                if not keys:
                    del self._by_id[block]
            self._links -= len(hit.ids)

    def evict(self, block_id, begin, end):
        for key in tuple(self._by_id.get(block_id, ())):
            block = self._hits[key].block
            self._forget(key)
            ready = self._available.get(key)
            if ready and ready[0] == block:
                self._available.pop(key)
            self.cb.cache(key, block, "KV_EVICT", begin, end)

    def _transfer(self, key, native):
        if self.cb._kind == "vllm":
            engine = native["remote_engine_id"]
            if not isinstance(engine, str) or not 1 <= len(engine) <= 256:
                raise ValueError("invalid remote engine")
            protocol = (engine, _block_ids(native["remote_block_ids"]))
        else:
            protocol = _number(native.bootstrap_room)
        block = self._block(key, protocol, str(self.split.producer_epoch))
        return block, dict(transfer_id=_digest("transfer", block.reuse_token), producer=self.split.producer,
                           consumer=self.split.consumer, producer_epoch=self.split.producer_epoch)

    def send(self, key, native, at, requires=()):
        block, details = self._transfer(key, native)
        self.cb.cache(key, block, "KV_TRANSFER_START", at, at, requires=requires, **details)

    def allocate_remote(self, key, request, count):
        if _number(count, 32) and request.kv_transfer_params:
            block, details = self._transfer(key, request.kv_transfer_params)
            self._received[key] = block, details, count
            self._allocated_remote.add(key)

    def receive(self, key, at, req=None):
        if req is not None:
            block, details = self._transfer(key, req)
            self._received[key] = block, details, None
        elif key in self._allocated_remote:
            self._allocated_remote.remove(key)
            block, details, _ = self._received[key]
        else:
            raise ValueError("unmatched remote completion")
        self.cb.cache(key, block, "KV_TRANSFER_END", at, at, **details)

    def available(self, key, at, request=None):
        block, details, count = self._received.pop(key)
        self.cb.cache(key, block, "KV_AVAILABLE", at, at, **details)
        if request is not None:
            # NIXL transfers the full prefix, then vLLM recomputes its last token for logits.
            local = _number(request.num_prompt_tokens, 32) - count
            confirmed = _number(request.num_computed_tokens, 32) - local
            if local < 0 or confirmed <= 0:
                return
            count = min(count, confirmed)
        self._available[key] = block, details, count, at

    def consume(self, key, at, prior, op):
        ready = self._available.get(key)
        if ready is None or ready[3] > at:
            return 0, ()
        block, details, tokens, _ = self._available.pop(key)
        if tokens is not None and prior < tokens:
            raise ValueError("request does not use the verified prefix")
        self.cb.cache(key, block, "KV_CONSUME", at, at, winner="TRANSFER" if details else "VERIFIED_HIT",
                      operation_id=op, **details)
        return tokens or 0, (op,)

    def retire(self, key):
        self._forget(key)
        self._matched.pop(key, None)
        self._received.pop(key, None)
        self._available.pop(key, None)
        self._allocated_remote.discard(key)
