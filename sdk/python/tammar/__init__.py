"""Async Tammar clients for native and distributed Valkey queues."""
from __future__ import annotations

import asyncio
from base64 import urlsafe_b64encode
from collections.abc import Sequence
from dataclasses import dataclass, field
from functools import lru_cache
from hashlib import sha256
from struct import pack_into
from uuid import uuid4

from ._codec import MAX_BYTES, SUFFIX, Codec, DeadLetter, Delivery, FanoutBlock, FanoutEvent
from ._protocol import KIND, UUID, Engine, ack_count, flag, lane_id, name, number, subscriber

__all__ = ["Queue", "Event", "Delivery", "DeadLetter", "FanoutBlock", "FanoutEvent"]
_MAX_TIME = 49_999_999_999_999
_BATCH_BYTES = 64 << 20


def _uuid(value):
    if not UUID.fullmatch(value):
        raise ValueError("Invalid UUID")
    return value.lower()


def _required_groups(groups, extra=None):
    if not isinstance(groups, Sequence) or isinstance(groups, (str, bytes, bytearray)):
        raise ValueError("Expected a sequence of consumer group names")
    names = set(extra or ())
    for group in groups:
        if not isinstance(group, str):
            raise ValueError("Expected a consumer group name")
        names.add(name(group))
    return tuple(sorted(names)) if names else None


@lru_cache(128)
def _valid_kind(kind):
    # Most batches repeat a few short types. Keep only the validation result.
    return bool(KIND.fullmatch(kind))


@dataclass(frozen=True, slots=True)
class Event:
    event_id: str
    type: str
    payload: bytes
    scheduled_at_ms: int | None = None
    required_groups: Sequence[str] | None = None
    _binary: bytes = field(init=False, repr=False, compare=False)

    def __post_init__(self):
        token = _uuid(self.event_id)
        object.__setattr__(self, "event_id", token)
        object.__setattr__(self, "_binary", bytes.fromhex(token.replace("-", "")))
        if len(self.type) > 128 or not _valid_kind(self.type):
            raise ValueError("Invalid event type")
        if not isinstance(self.payload, bytes) or len(self.payload) > MAX_BYTES:
            raise ValueError("Expected up to 16 MiB of bytes")
        if self.scheduled_at_ms is not None:
            number(self.scheduled_at_ms, -_MAX_TIME, _MAX_TIME)
        if self.required_groups is not None:
            object.__setattr__(self, "required_groups", _required_groups(self.required_groups))


def _digest(lane, event):
    # Encode the complete single-event prefix once. Required groups are a
    # publication precondition and do not change the event's identity.
    at = event.scheduled_at_ms
    h = sha256(f"{lane}|{event.type}|{'false' if at is None else at}|".encode())
    h.update(event.payload)
    return h.digest()


def _item(event, signature, body, index):
    at = event.scheduled_at_ms
    return [event.event_id, signature.decode(), event.type, False if at is None else at,
            index, False, body is not event.payload]


def _digest_seed(prefix, at):
    return sha256(prefix + (b"false|" if at is None else f"{at}|".encode()))


def _digests(prefix, events, uniform):
    # Reuse the hashed lane/type/time prefix without concatenating payloads.
    digests = []
    if uniform:
        seed = _digest_seed(prefix, events[0].scheduled_at_ms)
        for event in events:
            h = seed.copy()
            h.update(event.payload)
            digests.append(h.digest())
    else:
        seeds = {}
        for event in events:
            due = event.scheduled_at_ms
            seed = seeds.get(due)
            if seed is None:
                h = _digest_seed(prefix, due)
                if len(seeds) < 64:
                    seeds[due] = h.copy()
            else:
                h = seed.copy()
            h.update(event.payload)
            digests.append(h.digest())
    return b"".join(digests)


def _tokens(ids, compact=False):
    count = number(len(ids), 1, 1000)
    if count == 1:
        return [_uuid(ids[0])]
    if not compact:
        return list(dict.fromkeys(map(_uuid, ids)))
    # Only compact complete prefixes. Sparse receipts need individual checks.
    runs, roots, i = [], set(), 0
    while i < count:
        token = _uuid(ids[i])
        if token[14] != "8":
            return list(dict.fromkeys(map(_uuid, ids)))
        root = token[:34]
        if not token.endswith("00") or root in roots:
            return list(dict.fromkeys(map(_uuid, ids)))
        roots.add(root)
        n, end = 1, min(count - i, 64)
        while n < end and ids[i + n] == root + SUFFIX[n]:
            n += 1
        runs.append(f"{root}#{n}")
        i += n
    return runs


def _packed_turn(ids, limit):
    return limit > 1 and len(ids) <= 96 and all(token[34] == "#" for token in ids)


def _schedule(params, times, bodies):
    # Each 24-bit word combines the due-time delta and the original frame slot.
    low, high, words = [], [], []
    start = 0
    for _, count in params["frames"]:
        frame = times[start:start + count]
        start += count
        first, last = min(frame), max(frame)
        if last - first > 0x3FFFF:
            params["times"] = times
            return
        low.append(first)
        high.append(last)
        words.extend(sorted([((at - first) << 6) | i for i, at in enumerate(frame)]))
    params.update(mins=low, maxes=high)
    # Pack all words in C, then remove the known zero high byte of each.
    vector = bytearray(4 * len(words))
    pack_into(f">{len(words)}I", vector, 0, *words)
    del vector[::4]
    bodies.append(bytes(vector))


def _ttl(value):
    return False if value is None else number(value, 1, _MAX_TIME)


@dataclass(slots=True)
class _Cohort:
    keys: dict = field(default_factory=dict)
    count: int = 0
    flush: asyncio.Handle | None = None


@dataclass(slots=True)
class _Batch:
    timer: asyncio.Handle
    required_groups: tuple[str, ...] | None
    events: list[Event] = field(default_factory=list)
    futures: dict[str, asyncio.Future] = field(default_factory=dict)
    size: int = 0


class Queue(Engine):
    def __init__(self, url: str, *, namespace="default", completion_grace_ms=60000,
                 compression=True, packing=True, auto_batch=True, cluster=False,
                 persistent_history=False, max_connections=32, timeout=10, connect_timeout=None,
                 require_aof=False, ca=None):
        super().__init__(url, namespace, cluster, persistent_history, max_connections, timeout,
                         connect_timeout=connect_timeout, require_aof=require_aof, ca=ca)
        self._grace = number(completion_grace_ms, 0, 31_536_000_000)
        self._codec = Codec(flag(compression))
        self._pack, self._auto = flag(packing), flag(auto_batch)
        self._writers = asyncio.Semaphore(max_connections)
        self._pending = {}
        self._cohorts = {}
        self._tasks = set()
        self._count = self._bytes = 0
        self._max_pending, self._max_bytes = 8192, _BATCH_BYTES
        self._items, self._size, self._wait = 512, 1 << 20, 0
        self._width, self._fanout = 1, None
        self._adaptive = False
        self._early_flush = False
        self._targets = {}
        self._closing = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        await self.aclose()

    async def aclose(self):
        self._closing = True
        for key in tuple(self._pending):
            self._flush(key)
        if self._tasks:
            await asyncio.gather(*self._tasks)
        self._closed = True
        self._codec.partial.clear()
        await self.client.aclose()

    async def publish_event(self, lane: int, event: Event, *, ttl_ms=None,
                            required_groups: Sequence[str] | None = None) -> bool:
        if self._closing:
            raise RuntimeError("Queue closing")
        if type(event) is not Event:
            raise TypeError("Expected an Event")
        route, ttl = lane_id(lane), _ttl(ttl_ms)
        groups = event.required_groups
        if required_groups is not None:
            groups = _required_groups(required_groups, groups)
        if not self._auto:
            return await self._publish_one(route, event, ttl, groups)
        size = len(event.payload)
        if size > self._codec.limit:
            raise ValueError("Oversized payload")
        if self._count >= self._max_pending or self._bytes + size > self._max_bytes:
            raise BufferError("Await outstanding publishes before adding more")
        loop = asyncio.get_running_loop()
        key = (route, ttl, event.type, event.scheduled_at_ms is None)
        if groups:
            # A rejected publish must not also reject calls with different requirements.
            key += (groups,)
        cohort_key = key
        distributed = self._width > 1
        if distributed:
            key += (self._event_shard(event),)
        batch = self._pending.get(key)
        if batch and event.event_id in batch.futures:
            self._flush(key)
            batch = None
        if not batch:
            timer = (loop.call_later(self._wait, self._flush, key) if self._wait else
                     loop.call_soon(self._flush, key))
            self._pending[key] = batch = _Batch(timer, groups)
        future = loop.create_future()
        batch.events.append(event)
        batch.futures[event.event_id] = future
        batch.size += size
        self._count += 1
        self._bytes += size
        if distributed and not self._fanout and (not self._adaptive or self._early_flush):
            # A full route can be ready even when its shards each hold a partial batch.
            cohort = self._cohorts.get(cohort_key)
            if cohort is None:
                self._cohorts[cohort_key] = cohort = _Cohort()
            cohort.count += 1
            cohort.keys[key] = None
            if cohort.count >= self._items and cohort.flush is None and len(cohort.keys) > 1:
                cohort.flush = loop.call_soon(self._flush_cohort, cohort_key)
        target = self._targets.get(key[-1], self._items) if self._adaptive else self._items
        if len(batch.events) >= target or batch.size >= self._size:
            self._flush(key)
        elif self._early_flush and (self._count == 1 or len(batch.events) == self._items):
            loop.call_soon(self._flush_ready, key, batch)
        return await future

    def _flush_ready(self, key, batch):
        # Give concurrent submissions this loop turn to fill a larger window.
        # Neither a lone sender nor a full burst needs to wait for the timer.
        if self._pending.get(key) is batch and (self._count == 1 or len(batch.events) >= self._items):
            self._flush(key)

    def _flush_cohort(self, key):
        for part in tuple(self._cohorts[key].keys):
            self._flush(part)

    def _flush(self, key):
        batch = self._pending.pop(key, None)
        if batch:
            if self._cohorts:
                cohort_key = key[:-1]
                cohort = self._cohorts[cohort_key]
                cohort.count -= len(batch.events)
                del cohort.keys[key]
                if not cohort.keys:
                    del self._cohorts[cohort_key]
                    if cohort.flush is not None:
                        cohort.flush.cancel()
            if self._adaptive:
                shard = key[-1]
                target = self._targets.get(shard, self._items)
                if len(batch.events) >= target:
                    self._targets[shard] = min(1000, target * 2)
                elif len(batch.events) * 2 < target:
                    self._targets[shard] = max(self._items, target // 2)
            batch.timer.cancel()
            task = asyncio.create_task(self._send_batch(key, batch))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _send_batch(self, key, batch):
        try:
            async with self._writers:
                mask = await self._publish(key[0], batch.events, key[1], grouped=True,
                                           required_groups=batch.required_groups)
            if not isinstance(mask, list) or len(mask) != len(batch.events):
                raise RuntimeError("Invalid publish reply length")
            for future, result in zip(batch.futures.values(), mask):
                if not future.done():
                    future.set_result(bool(result))
        except Exception as exc:
            for future in batch.futures.values():
                if not future.done():
                    future.set_exception(exc)
        finally:
            self._bytes -= batch.size
            self._count -= len(batch.events)

    async def publish_events(self, lane: int, events: Sequence[Event], *, ttl_ms=None,
                             required_groups: Sequence[str] | None = None) -> int:
        if self._closing:
            raise RuntimeError("Queue closing")
        number(len(events), 1, 1000)
        if required_groups is not None:
            required_groups = _required_groups(required_groups)
        events = tuple(events)
        ids = set()
        size, largest = 0, 0
        for event in events:
            if type(event) is not Event:
                raise TypeError("Expected Events")
            ids.add(event.event_id)
            length = len(event.payload)
            size += length
            if length > largest:
                largest = length
        if len(ids) != len(events):
            raise ValueError("Duplicate ID in batch")
        del ids
        if largest > self._codec.limit:
            raise ValueError("Oversized payload")
        if self._count + len(events) > self._max_pending or self._bytes + size > self._max_bytes:
            raise BufferError("Await outstanding publishes before adding more")
        self._count += len(events)
        self._bytes += size
        try:
            return sum(await self._publish(lane_id(lane), events, _ttl(ttl_ms), required_groups=required_groups))
        finally:
            self._count -= len(events)
            self._bytes -= size

    async def _publish_one(self, lane, event, ttl, required_groups=None, wire=None, signature=None):
        if self._pack and self._fanout:
            return bool((await self._publish(lane, (event,), ttl, grouped=True, required_groups=required_groups))[0])
        if wire is None:
            wire = self._codec.encode(event.payload)
            signature = urlsafe_b64encode(_digest(lane, event))[:-1]
        params = {"lane": lane, "ttl": ttl, "grace": self._grace}
        if required_groups:
            params["requiredGroups"] = required_groups
        result = await self._publish_items(params, (event,), [_item(event, signature, wire, 1)], (wire,))
        return bool(result[0])

    async def _publish(self, lane, events, ttl, *, check=False, grouped=False, required_groups=None):
        params = {"lane": lane, "ttl": ttl, "grace": self._grace}
        kind = events[0].type
        homogeneous = True
        if not grouped:
            # One type means one recipient set. Check its union once, even for mixed schedules.
            names = None
            for event in events:
                if event.type != kind:
                    homogeneous = False
                    break
                if event.required_groups:
                    if names is None:
                        names = set(required_groups or ())
                    names.update(event.required_groups)
            if homogeneous and names:
                required_groups = tuple(sorted(names))
        if required_groups:
            params["requiredGroups"] = required_groups
        if check:
            params["validateOnly"] = True
            if homogeneous:
                raw = b"".join([e._binary for e in events])
                result = await self._run("e:pack", dict(params, vector=len(events), kind=kind, unique=True), raw)
                if result == 1:
                    return [1] * len(events)
        elif self._pack and (len(events) > 1 or self._fanout) and homogeneous:
            packed = await self._packed(params, events, kind)
            if packed in (1, 2):
                return [2 - packed] * len(events)
        items, bodies = [], []
        for i, event in enumerate(events, 1):
            digest = _digest(lane, event)
            body = event.payload if check else self._codec.encode(event.payload)
            if not check:
                bodies.append(body)
            item = _item(event, urlsafe_b64encode(digest)[:-1], body, i)
            if not homogeneous and event.required_groups:
                item.extend((False, event.required_groups))
            items.append(item)
        return await self._publish_items(params, events, items, bodies)

    async def _publish_items(self, params, events, items, bodies):
        params["items"] = items
        # A live packed ID can lack a digest. Verify its bytes, then recheck ownership in Lua.
        verified = 0
        while True:
            reply = await self._run("e:publish", params, *bodies)
            if reply[0] != -2:
                return reply
            for key, wire, slots in reply[1]:
                original = self._codec.unpack(wire)
                for idx, pos in slots:
                    if original[pos] != events[idx - 1].payload:
                        raise ValueError("Conflicting event ID")
                    items[idx - 1][7:8] = [key.decode()]
            if len(reply) == 3 and reply[2] == 0:
                return [0] * len(events)
            verified += 1
            if verified > len(events):
                raise RuntimeError("Unstable frame ownership")

    async def _packed(self, params, events, kind):
        count = len(events)
        times = [e.scheduled_at_ms for e in events]
        immediate = times.count(None)
        mixed = 0 < immediate < count
        if mixed:
            events = sorted(events, key=lambda e: e.scheduled_at_ms is not None)
            times = [e.scheduled_at_ms or 0 for e in events]
        at = False if immediate else times[0]
        frames, bodies = [], [b"".join([e._binary for e in events])]
        p = dict(params, vector=count, kind=kind, at=at, frames=frames, unique=True)
        i = 0
        while i < count:
            remaining = (immediate if i < immediate else count) - i
            n = 63 if remaining == 65 else min(64, remaining)
            part = events[i:i + n]
            body = self._codec.pack(part)
            if body is None:
                return 0
            frames.append((str(uuid4()), n))
            bodies.append(body)
            i += n
            if mixed and i == immediate:
                p["immediateFrames"] = len(frames)
        uniform = immediate == count or (not immediate and times.count(at) == count)
        if self._grace:
            prefix = f"{params['lane']}|{kind}|".encode()
            bodies.append(_digests(prefix, events, uniform))
            p["digestVector"] = True
        if not uniform:
            _schedule(p, times, bodies)
        return await self._run("e:pack", p, *bodies)

    async def consume_event(self, lane: int, group: str, *, scheduled=False, worker=None) -> Delivery | None:
        rows = await self.consume_events(lane, group, scheduled=scheduled, worker=worker)
        return rows[0] if rows else None

    async def consume_events(self, lane: int, group: str, limit=1, *,
                             scheduled=False, worker=None) -> list[Delivery]:
        _, rows = await self.turn_event_blocks(lane, group, (), limit, scheduled=scheduled, worker=worker)
        return rows

    async def turn_event_blocks(self, lane: int, group: str, previous: Sequence[Delivery],
                                limit=512, *, scheduled=False, worker=None) -> tuple[int, list[Delivery]]:
        route = subscriber(lane, group)
        claim = dict(route, limit=number(limit, 1, 1000), scheduled=flag(scheduled),
                     seed=str(uuid4()), decode=True)
        if worker is not None:
            claim["worker"] = name(worker)
        cache = self._codec.snapshot(route["lane"], scheduled) if self._codec.partial else None
        if cache:
            claim["cache"] = list(cache)
        expected = len(previous)
        number(expected, 0, 1000)
        if expected == 1 and limit == 1:
            claim["previous"] = _uuid(previous[0].receipt)
            rows = await self._run("e:claim", claim)
            return (0, []) if rows is None else (1, self._codec.rows(rows, cache=cache, limit=limit))
        if expected:
            ids = _tokens([row.receipt for row in previous], True)
            if _packed_turn(ids, limit):
                rows = await self._run("e:claim", dict(claim, ids=ids, expected=expected))
                if isinstance(rows, list):
                    return expected, self._codec.rows(rows, cache=cache, limit=limit)
                if rows != -4:
                    return ack_count(rows, expected), []
            ack = ack_count(await self._run("e:ack", dict(route, ids=ids, turn=True)), expected)
            if ack != expected:
                return ack, []
        return expected, self._codec.rows(await self._run("e:claim", claim), cache=cache, limit=limit)

    async def consume_fanout_blocks(self, lane: int, groups: Sequence[str], limit=512, *,
                                    scheduled=False, worker=None) -> list[FanoutBlock] | None:
        """Return None when subscribers require independent claims."""
        if isinstance(groups, str) or not 2 <= len(groups) <= 16 or len(set(groups)) != len(groups):
            raise ValueError("Expected 2..16 distinct groups")
        groups = tuple(map(name, groups))
        params = dict(lane=lane_id(lane), groups=groups, limit=number(limit, 1, 1000),
                      scheduled=flag(scheduled), seed=str(uuid4()))
        if worker is not None:
            params["worker"] = name(worker)
        cache = self._codec.fanout_cache(params)
        rows = await self._run("e:joint", params)
        return None if rows == -4 else list(self._codec.fanout(rows, groups, cache))

    async def ack_fanout_blocks(self, lane: int, blocks: Sequence[FanoutBlock]) -> int:
        number(sum(len(b.events) for b in blocks), 1, 1000)
        groups = blocks[0].groups
        if any(b.groups != groups or len(b.roots) != 34 * len(groups) for b in blocks):
            raise ValueError("Expected blocks for the same groups")
        ids = list(dict.fromkeys(b.roots + str(len(b.events)) for b in blocks))
        return await self._run("e:jointAck", dict(lane=lane_id(lane), groups=groups, ids=ids))

    async def ack_event(self, lane: int, group: str, receipt: str) -> bool:
        return await self.ack_events(lane, group, (receipt,)) == 1

    async def ack_events(self, lane: int, group: str, receipts: Sequence[str]) -> int:
        return await self._run("e:ack", dict(subscriber(lane, group), ids=_tokens(receipts, True)))

    async def fail_event(self, lane: int, group: str, receipt: str, reason: str) -> bool:
        return await self.fail_events(lane, group, (receipt,), reason) == 1

    async def fail_events(self, lane: int, group: str, receipts: Sequence[str], reason: str) -> int:
        if not reason.strip() or "\0" in reason or len(reason.encode()) > 2048:
            raise ValueError("Invalid failure reason")
        return await self._run("e:fail", dict(subscriber(lane, group),
                                             ids=_tokens(receipts, True), reason=reason))

    async def dead_letters(self, lane: int, group: str, limit=100) -> list[DeadLetter]:
        rows = await self._run("e:dead", dict(subscriber(lane, group), limit=number(limit, 1, 1000)))
        return self._codec.rows(rows, dead=True)

    async def redrive_events(self, lane: int, group: str, event_ids: Sequence[str]) -> int:
        return await self._run("e:redrive", dict(subscriber(lane, group), ids=_tokens(event_ids)))

    async def discard_events(self, lane: int, group: str, event_ids: Sequence[str]) -> int:
        return await self._run("e:discard", dict(subscriber(lane, group), ids=_tokens(event_ids)))


from ._router import RuntimeFailure, UnknownOutcomeError
from .distributed import DeliveryUncertainError, DistributedQueue
from ._persistence import MemoryPersistenceStore, S3PersistenceStore

__all__ += ["DistributedQueue", "DeliveryUncertainError", "RuntimeFailure", "UnknownOutcomeError",
            "MemoryPersistenceStore", "S3PersistenceStore"]
