"""Async Tammar clients for native and distributed Valkey queues."""
from __future__ import annotations

import asyncio
from base64 import urlsafe_b64encode
from dataclasses import dataclass, field
from hashlib import sha256
from typing import Sequence
from uuid import uuid4

from ._codec import MAX_BYTES, SUFFIX, Codec, DeadLetter, Delivery, FanoutBlock, FanoutEvent
from ._protocol import KIND, UUID, Engine, flag, lane_id, name, number, subscriber

__all__ = ["Queue", "Event", "Delivery", "DeadLetter", "FanoutBlock", "FanoutEvent"]
_MAX_TIME = 49_999_999_999_999
_BATCH_BYTES = 64 << 20


def _uuid(value):
    if not UUID.fullmatch(value):
        raise ValueError("Invalid UUID")
    return value.lower()


@dataclass(frozen=True, slots=True)
class Event:
    event_id: str
    type: str
    payload: bytes
    scheduled_at_ms: int | None = None
    _binary: bytes = field(init=False, repr=False, compare=False)

    def __post_init__(self):
        token = _uuid(self.event_id)
        object.__setattr__(self, "event_id", token)
        object.__setattr__(self, "_binary", bytes.fromhex(token.replace("-", "")))
        if len(self.type) > 128 or not KIND.fullmatch(self.type):
            raise ValueError("Invalid event type")
        if not isinstance(self.payload, bytes) or len(self.payload) > MAX_BYTES:
            raise ValueError("Expected up to 16 MiB of bytes")
        if self.scheduled_at_ms is not None:
            number(self.scheduled_at_ms, -_MAX_TIME, _MAX_TIME)


def _digest(prefix, event):
    h = _digest_seed(prefix, event.scheduled_at_ms)
    h.update(event.payload)
    return h.digest()


def _digest_seed(prefix, at):
    return sha256(prefix + (b"false|" if at is None else f"{at}|".encode()))


def _hash_payload(seed, payload):
    h = seed.copy()
    h.update(payload)
    return h.digest()


def _tokens(ids, compact=False):
    number(len(ids), 1, 1000)
    if len(ids) == 1:
        return [_uuid(ids[0])]
    if not compact:
        return list(dict.fromkeys(map(_uuid, ids)))
    # Only compact complete prefixes. Sparse receipts need individual checks.
    runs, roots, i = [], set(), 0
    while i < len(ids):
        token = _uuid(ids[i])
        if token[14] != "8":
            return list(dict.fromkeys(map(_uuid, ids)))
        root = token[:34]
        if not token.endswith("00") or root in roots:
            return list(dict.fromkeys(map(_uuid, ids)))
        roots.add(root)
        n = 1
        while n < 64 and i + n < len(ids) and ids[i + n] == root + SUFFIX[n]:
            n += 1
        runs.append(f"{root}#{n}")
        i += n
    return runs


def _schedule(params, times, bodies):
    # Each 24-bit word combines the due-time delta and the original frame slot.
    low, high, chunks = [], [], []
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
        words = sorted(((at - first) << 6) | i for i, at in enumerate(frame))
        chunks.extend(word.to_bytes(3, "big") for word in words)
    params.update(mins=low, maxes=high)
    bodies.append(b"".join(chunks))


def _ttl(value):
    return False if value is None else number(value, 1, _MAX_TIME)


@dataclass(slots=True)
class _Cohort:
    keys: dict = field(default_factory=dict)
    count: int = 0
    flush: asyncio.Handle | None = None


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

    async def publish_event(self, lane: int, event: Event, *, ttl_ms=None) -> bool:
        if self._closing:
            raise RuntimeError("Queue closing")
        if type(event) is not Event:
            raise TypeError("Expected an Event")
        route, ttl = lane_id(lane), _ttl(ttl_ms)
        if not self._auto:
            return bool((await self._publish(route, (event,), ttl))[0])
        size = len(event.payload)
        if size > self._codec.limit:
            raise ValueError("Oversized payload")
        if self._count >= self._max_pending or self._bytes + size > self._max_bytes:
            raise BufferError("Await outstanding publishes before adding more")
        loop = asyncio.get_running_loop()
        key = (route, ttl, event.type, event.scheduled_at_ms is None)
        cohort_key = key
        distributed = self._width > 1
        if distributed:
            key += (self._event_shard(event),)
        batch = self._pending.get(key)
        if batch and event.event_id in batch[0]:
            self._flush(key)
            batch = None
        if not batch:
            timer = (loop.call_later(self._wait, self._flush, key) if self._wait else
                     loop.call_soon(self._flush, key))
            self._pending[key] = batch = [{}, 0, timer]
        future = loop.create_future()
        batch[0][event.event_id] = (event, future)
        batch[1] += size
        self._count += 1
        self._bytes += size
        if distributed and not self._adaptive and not self._fanout:
            # A full route can be ready even when its shards each hold a partial batch.
            cohort = self._cohorts.get(cohort_key)
            if cohort is None:
                self._cohorts[cohort_key] = cohort = _Cohort()
            cohort.count += 1
            cohort.keys[key] = None
            if cohort.count >= self._items and cohort.flush is None and len(cohort.keys) > 1:
                cohort.flush = loop.call_soon(self._flush_cohort, cohort_key)
        target = self._targets.get(key[-1], self._items) if self._adaptive else self._items
        if len(batch[0]) >= target or batch[1] >= self._size:
            self._flush(key)
        return await future

    def _flush_cohort(self, key):
        for part in tuple(self._cohorts[key].keys):
            self._flush(part)

    def _flush(self, key):
        batch = self._pending.pop(key, None)
        if batch:
            if len(key) == 5 and self._cohorts:
                cohort_key = key[:-1]
                cohort = self._cohorts[cohort_key]
                cohort.count -= len(batch[0])
                del cohort.keys[key]
                if not cohort.keys:
                    del self._cohorts[cohort_key]
                    if cohort.flush is not None:
                        cohort.flush.cancel()
            if self._adaptive:
                shard = key[-1]
                target = self._targets.get(shard, self._items)
                if len(batch[0]) >= target:
                    self._targets[shard] = min(1000, target * 2)
                elif len(batch[0]) * 2 < target:
                    self._targets[shard] = max(self._items, target // 2)
            batch[2].cancel()
            task = asyncio.create_task(self._send_batch(key, batch[0], batch[1]))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _send_batch(self, key, batch, size):
        try:
            events = [e for e, _ in batch.values()]
            async with self._writers:
                mask = await self._publish(key[0], events, key[1])
            for (_, future), result in zip(batch.values(), mask, strict=True):
                if not future.done():
                    future.set_result(bool(result))
        except Exception as exc:
            for _, future in batch.values():
                if not future.done():
                    future.set_exception(exc)
        finally:
            self._bytes -= size
            self._count -= len(batch)

    async def publish_events(self, lane: int, events: Sequence[Event], *, ttl_ms=None) -> int:
        if self._closing:
            raise RuntimeError("Queue closing")
        number(len(events), 1, 1000)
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
            return sum(await self._publish(lane_id(lane), events, _ttl(ttl_ms)))
        finally:
            self._count -= len(events)
            self._bytes -= size

    async def _publish(self, lane, events, ttl, *, check=False):
        params = dict(lane=lane, ttl=ttl, grace=self._grace)
        kind = events[0].type
        homogeneous = len(events) == 1 or all(e.type == kind for e in events)
        if check:
            params["validateOnly"] = True
            if homogeneous:
                raw = b"".join(e._binary for e in events)
                result = await self._run("e:pack", dict(params, vector=len(events), kind=kind, unique=True), raw)
                if result == 1:
                    return [1] * len(events)
        elif self._pack and (len(events) > 1 or self._fanout) and homogeneous:
            packed = await self._packed(params, events, kind)
            if packed in (1, 2):
                return [2 - packed] * len(events)
        items, bodies = [], []
        for i, event in enumerate(events, 1):
            at = event.scheduled_at_ms
            digest = _digest(f"{lane}|{event.type}|".encode(), event)
            body = event.payload if check else self._codec.encode(event.payload)
            if not check:
                bodies.append(body)
            items.append([event.event_id, urlsafe_b64encode(digest)[:-1].decode(),
                          event.type, False if at is None else at, i, False, body is not event.payload])
        params["items"] = items
        # A live packed ID can lack a digest. Verify its bytes, then recheck ownership in Lua.
        for _ in range(len(events) + 1):
            reply = await self._run("e:publish", params, *bodies)
            if reply[0] != -2:
                return reply
            for key, wire, slots in reply[1]:
                original = self._codec.unpack(wire)
                for idx, pos in slots:
                    if original[pos] != events[idx - 1].payload:
                        raise ValueError("Conflicting event ID")
                    items[idx - 1][7:] = [key.decode()]
            if len(reply) == 3 and reply[2] == 0:
                return [0] * len(events)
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
        frames, bodies = [], [b"".join(e._binary for e in events)]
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
        if self._grace:
            prefix = f"{params['lane']}|{kind}|".encode()
            if immediate == count:
                seed = prefix + b"false|"
                if all(len(e.payload) <= 2048 for e in events):
                    bodies.append(b"".join(sha256(seed + e.payload).digest() for e in events))
                else:
                    h = sha256(seed)
                    bodies.append(b"".join(_hash_payload(h, e.payload) for e in events))
            else:
                seeds = {}
                digests = []
                for event in events:
                    due = event.scheduled_at_ms
                    seed = seeds.get(due)
                    if seed is None:
                        if len(seeds) >= 64:
                            digests.append(_digest(prefix, event))
                            continue
                        seeds[due] = seed = _digest_seed(prefix, due)
                    digests.append(_hash_payload(seed, event.payload))
                bodies.append(b"".join(digests))
                del digests, seeds
            p["digestVector"] = True
        if mixed or (not immediate and times.count(at) != count):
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
        cache = self._codec.snapshot(route["lane"], scheduled) if limit < 64 else None
        if cache:
            claim["cache"] = list(cache)
        expected = len(previous)
        number(expected, 0, 1000)
        if expected == 1 and limit == 1:
            claim["previous"] = _uuid(previous[0].receipt)
            rows = await self._run("e:claim", claim)
            return (0, []) if rows is None else (1, self._codec.rows(rows, cache=cache))
        if expected:
            ids = _tokens([row.receipt for row in previous], True)
            if limit > 64 and len(ids) <= 96 and all(token[34] == "#" for token in ids):
                rows = await self._run("e:claim", dict(claim, ids=ids, expected=expected))
                if isinstance(rows, list):
                    return expected, self._codec.rows(rows)
                if rows != -4:
                    return rows, []
            ack = await self._run("e:ack", dict(route, ids=ids, turn=True))
            if ack != expected:
                return ack, []
        return expected, self._codec.rows(await self._run("e:claim", claim), cache=cache)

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
        cache = None
        if limit < 64 or self._codec.partial:
            cache = self._codec.snapshot(params["lane"], scheduled, joint=True)
            params["cache"] = list(cache)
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
