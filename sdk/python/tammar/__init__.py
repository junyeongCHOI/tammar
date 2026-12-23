"""Async Tammar clients for native and distributed Valkey queues."""
from __future__ import annotations

import asyncio
from base64 import urlsafe_b64encode
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, field
from functools import lru_cache
from hashlib import sha256
from itertools import chain
from operator import le
from struct import pack_into
from typing import NamedTuple
from uuid import uuid4

from ._codec import MAX_BYTES, SUFFIX, Codec, DeadLetter, Delivery, FanoutBlock, FanoutEvent
from ._protocol import KIND, UUID, Engine, ack_count, fair_read, fair_type, flag, lane_id, name, number, signed_type, subscriber

__all__ = ["Queue", "Event", "Delivery", "DeadLetter", "FanoutBlock", "FanoutEvent"]
_MAX_TIME = 49_999_999_999_999
_BATCH_BYTES = 64 << 20
_MAX_ROUTES = 32
_MAX_SHARED = 512
_REFUSED = {"conflicting event id", "duplicate id in batch", "no subscriber for event type",
            "required consumer group missing or not subscribed"}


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
    fair_key: str | None = None
    cost: int = 1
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
        if self.fair_key is not None:
            name(self.fair_key)
        number(self.cost, 1, 1_000_000)
        if self.required_groups is not None:
            object.__setattr__(self, "required_groups", _required_groups(self.required_groups))


def _digest(lane, event):
    # Encode the complete single-event prefix once. Required groups are a
    # publication precondition and do not change the event's identity.
    at = event.scheduled_at_ms
    h = sha256(f"{lane}|{signed_type(fair_type(event))}|{'false' if at is None else at}|".encode())
    h.update(event.payload)
    return h.digest()


def _item(event, signature, body, index):
    at = event.scheduled_at_ms
    return [event.event_id, signature.decode(), fair_type(event), False if at is None else at,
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


def _dead_page(lane, group, limit, before):
    params = dict(subscriber(lane, group), limit=number(limit, 1, 1000))
    if before is not None:
        params["before"] = [number(before.failed_at_ms, -_MAX_TIME, _MAX_TIME), _uuid(before.event_id)]
    return params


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


def _by_type(lane, events, ttl, required_groups):
    # Each type has one recipient set. Check its union once, even for mixed schedules.
    kinds = defaultdict(list)
    if len({event.type for event in events}) == 1:
        kinds[events[0].type] = events
    else:
        for event in events:
            kinds[event.type].append(event)
    common = required_groups or ()
    return [_Section(lane, kind, ttl, tuple(sorted({*common}.union(
        *[event.required_groups for event in rows if event.required_groups]))), rows) for kind, rows in kinds.items()]


def _cuts(start, end):
    # A last frame of one event would cost more than its own record.
    while start < end:
        n = 63 if end - start == 65 else min(64, end - start)
        yield start, start + n
        start += n


def _due_order(events):
    # Neighbors in time share a frame, so a claim never reads far ahead. One frame ranks its own schedule.
    # Events that already came in order stay as they are.
    times = [event.scheduled_at_ms for event in events]
    immediate = times.count(None)
    if times.count(times[0]) == len(times):
        return events, [times[0] or 0] * len(times), immediate, True
    due = [at for at in times if at is not None] if immediate else times
    if len(due) > 64 and not all(map(le, due, due[1:])):
        events = sorted(events, key=lambda e: -_MAX_TIME - 1 if e.scheduled_at_ms is None else e.scheduled_at_ms)
        due = sorted(due)
    elif None in times[immediate:]:
        events = sorted(events, key=lambda e: e.scheduled_at_ms is not None)
    return events, [0] * immediate + due, immediate, False


def _schedule(params, times, bodies):
    # Each 24-bit word combines the due-time delta and the original frame slot.
    low, high, words = [], [], []
    start = 0
    for _, count, *_ in params["frames"]:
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


def _conflict(error):
    return str(error).lower() in ("conflicting event id", "conflicting message id")


async def _isolate(send, rows):
    """Return one outcome per row, so that a conflicting ID fails only its own call."""
    try:
        return await send(rows)
    except Exception as exc:
        # The store refuses a conflict before writing. Halve the batch until only that call fails.
        if len(rows) == 1 or not _conflict(exc):
            return [exc] * len(rows)
    half = len(rows) // 2
    first, rest = await asyncio.gather(_isolate(send, rows[:half]), _isolate(send, rows[half:]))
    return [*first, *rest]


def _resolve(futures, outcomes):
    for future, outcome in zip(futures, outcomes, strict=True):
        if future.done():
            continue
        if isinstance(outcome, Exception):
            future.set_exception(outcome)
        else:
            future.set_result(bool(outcome))


class _Section(NamedTuple):
    """Events that share a lane, a type and a lifetime."""
    lane: str
    kind: str
    ttl: int | bool
    required_groups: tuple[str, ...] | None
    events: Sequence[Event]


@dataclass(slots=True)
class _Cohort:
    keys: dict = field(default_factory=dict)
    count: int = 0
    flush: asyncio.Handle | None = None


@dataclass(slots=True)
class _Batch:
    lane: str
    ttl: int | bool
    required_groups: tuple[str, ...] | None
    shard: int
    due: float
    keyed: bool
    events: list[Event] = field(default_factory=list)
    futures: dict[str, asyncio.Future] = field(default_factory=dict)
    size: int = 0


@dataclass(slots=True)
class _Request:
    """Batches that one command stores."""
    framed: bool
    batches: list[_Batch] = field(default_factory=list)
    ids: set[str] = field(default_factory=set)
    size: int = 0

    def add(self, batch):
        self.batches.append(batch)
        self.ids.update(batch.futures)
        self.size += batch.size


class Queue(Engine):
    def __init__(self, url: str, *, namespace="default", completion_grace_ms=60000,
                 compression=True, packing=True, auto_batch=True, cluster=False,
                 persistent_history=False, max_connections=32, timeout=10, connect_timeout=None,
                 require_aof=False, ca=None, strict_fair=False):
        super().__init__(url, namespace, cluster, persistent_history, max_connections, timeout,
                         connect_timeout=connect_timeout, require_aof=require_aof, ca=ca)
        self._grace = number(completion_grace_ms, 0, 31_536_000_000)
        self._codec = Codec(flag(compression))
        self._pack, self._auto = flag(packing), flag(auto_batch)
        # Up to 64 events of one fair_key in a publish command share a frame, unless strict_fair keeps them apart.
        self._share_frames = self._pack and not flag(strict_fair)
        self._writers = asyncio.Semaphore(max_connections)
        self._pending = {}
        self._timer = None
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
        self._release(tuple(self._pending))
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
        keyed = event.fair_key is not None or event.cost != 1
        # Frames of keyed events are cut by customer, so their types and schedules can mix.
        key = (route, ttl, None, True) if keyed else (route, ttl, event.type, event.scheduled_at_ms is None)
        if groups:
            # A rejected publish must not also reject calls with different requirements.
            key += (groups,)
        cohort_key = key
        distributed = self._width > 1
        shard = self._event_shard(event) if distributed else 0
        if distributed:
            key += (shard,)
        batch = self._pending.get(key)
        if batch and event.event_id in batch.futures:
            self._flush(key)
            batch = None
        if not batch:
            due = loop.time() + self._wait
            self._pending[key] = batch = _Batch(route, ttl, groups, shard, due, keyed)
            if self._timer is None:
                self._timer = loop.call_at(due, self._expire) if self._wait else loop.call_soon(self._expire)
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

    def _expire(self):
        # Batches fall due in arrival order. Those of one burst are less than a millisecond apart.
        self._timer = None
        loop = asyncio.get_running_loop()
        limit = loop.time() + min(.001, self._wait / 2)
        ready = []
        for key, batch in self._pending.items():
            if batch.due > limit:
                self._timer = loop.call_at(batch.due, self._expire)
                break
            ready.append(key)
        self._release(ready)

    def _release(self, keys):
        # Batches for one shard share a command even if their types, lifetimes or required groups differ.
        requests = {}
        limit = _MAX_SHARED if self._adaptive else self._items
        for key in keys:
            batch = self._take(key)
            framed = self._pack and not batch.keyed and (bool(self._fanout) or len(batch.events) > 1)
            # Separate records also need the same lane.
            target = batch.shard, None if framed else batch.lane
            request = requests.get(target)
            if request and (len(request.ids) + len(batch.events) > limit or request.size + batch.size > self._size
                            or len(request.batches) == _MAX_ROUTES and framed
                            or not request.ids.isdisjoint(batch.futures)):
                self._submit(request)
                request = None
            if request is None:
                requests[target] = request = _Request(framed)
            request.add(batch)
        for request in requests.values():
            self._submit(request)

    def _flush(self, key):
        if key in self._pending:
            self._release((key,))

    def _take(self, key):
        batch = self._pending.pop(key)
        if not self._pending and self._timer:
            self._timer.cancel()
            self._timer = None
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
        return batch

    def _submit(self, request):
        task = asyncio.create_task(self._send(request))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _send(self, request):
        batches = request.batches
        try:
            async with self._writers:
                if len(batches) == 1:
                    outcomes = await self._send_batch(batches[0])
                else:
                    outcomes = await self._share(request)
                    if outcomes is None:
                        outcomes = [*chain.from_iterable(await asyncio.gather(*map(self._send_batch, batches)))]
        except Exception as exc:
            outcomes = [exc] * len(request.ids)
        finally:
            self._bytes -= request.size
            self._count -= len(request.ids)
        _resolve([future for batch in batches for future in batch.futures.values()], outcomes)

    async def _send_batch(self, batch):
        async def send(events):
            mask = await self._publish(batch.lane, events, batch.ttl, grouped=True,
                                       required_groups=batch.required_groups, keyed=batch.keyed)
            if not isinstance(mask, list) or len(mask) != len(events):
                raise RuntimeError("Invalid publish reply length")
            return mask

        return await _isolate(send, batch.events)

    async def _share(self, request):
        """Store several batches with one command. Return None if it was refused, which writes nothing."""
        batches = request.batches
        params = {"lane": batches[0].lane, "ttl": batches[0].ttl if request.framed else False, "grace": self._grace}
        if request.framed:
            packed = await self._packed(params, [_Section(b.lane, b.events[0].type, b.ttl, b.required_groups, b.events)
                                                 for b in batches])
            return [2 - packed] * len(request.ids) if packed in (1, 2) else None
        rows = [(batch, event) for batch in batches for event in batch.events]
        items, bodies = [], []
        for i, (batch, event) in enumerate(rows, 1):
            bodies.append(self._codec.encode(event.payload))
            signature = urlsafe_b64encode(_digest(batch.lane, event))[:-1]
            items.append([*_item(event, signature, bodies[-1], i), False, batch.required_groups or False, batch.ttl])
        try:
            mask = await self._publish_items(params, [event for _, event in rows], items, bodies)
        except Exception as exc:
            if str(exc).lower() in _REFUSED:
                return None
            raise
        if len(mask) != len(rows):
            raise RuntimeError("Invalid publish reply length")
        return mask

    async def publish_events(self, lane: int, events: Sequence[Event], *, ttl_ms=None,
                             required_groups: Sequence[str] | None = None) -> int:
        if self._closing:
            raise RuntimeError("Queue closing")
        number(len(events), 1, 1000)
        if required_groups is not None:
            required_groups = _required_groups(required_groups)
        events = tuple(events)
        ids = set()
        size, largest, keyed = 0, 0, False
        for event in events:
            if type(event) is not Event:
                raise TypeError("Expected Events")
            ids.add(event.event_id)
            length = len(event.payload)
            size += length
            if length > largest:
                largest = length
            if event.fair_key is not None or event.cost != 1:
                keyed = True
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
            return sum(await self._publish(lane_id(lane), events, _ttl(ttl_ms), required_groups=required_groups,
                                           keyed=keyed))
        finally:
            self._count -= len(events)
            self._bytes -= size

    async def _publish_one(self, lane, event, ttl, required_groups=None, wire=None, signature=None):
        if self._pack and self._fanout and event.fair_key is None and event.cost == 1:
            return bool((await self._publish(lane, (event,), ttl, grouped=True, required_groups=required_groups))[0])
        if wire is None:
            wire = self._codec.encode(event.payload)
            signature = urlsafe_b64encode(_digest(lane, event))[:-1]
        params = {"lane": lane, "ttl": ttl, "grace": self._grace}
        if required_groups:
            params["requiredGroups"] = required_groups
        result = await self._publish_items(params, (event,), [_item(event, signature, wire, 1)], (wire,))
        return bool(result[0])

    async def _publish(self, lane, events, ttl, *, check=False, grouped=False, required_groups=None, keyed=False):
        params = {"lane": lane, "ttl": ttl, "grace": self._grace}
        # The automatic batcher already separates types and required groups.
        sections = ([_Section(lane, events[0].type, ttl, required_groups, events)] if grouped
                    else _by_type(lane, events, ttl, required_groups))
        if keyed:
            stored = await self._bundled(params, events, required_groups, check) if self._share_frames else None
            if stored:
                return [1] * len(events)
            if stored == 0 and not check:
                fresh = await self._publish_each(dict(params), sections, events, required_groups, True)
                if not any(fresh):
                    return fresh
                if not all(fresh):
                    added = iter(await self._publish(lane, [e for e, new in zip(events, fresh) if new], ttl, keyed=True,
                                                     grouped=grouped, required_groups=required_groups))
                    return [next(added) if new else 0 for new in fresh]
            return await self._publish_each(params, sections, events, required_groups, check)
        if check:
            if len(sections) <= _MAX_ROUTES and await self._unused(params, sections):
                return [1] * len(events)
        elif self._pack and (len(events) > 1 or self._fanout):
            packed = await self._packed(params, sections)
            if packed in (1, 2):
                return [2 - packed] * len(events)
            if packed is not None:
                # A replay mixed with new events would store each new one separately. Pack only those.
                fresh = await self._publish_each(params, sections, events, required_groups, True)
                if not any(fresh):
                    return fresh
                if not all(fresh):
                    added = iter(await self._publish(lane, [e for e, new in zip(events, fresh) if new], ttl,
                                                     grouped=grouped, required_groups=required_groups))
                    return [next(added) if new else 0 for new in fresh]
        return await self._publish_each(params, sections, events, required_groups, check)

    async def _bundled(self, params, events, required_groups, check):
        """Store each customer's events in frames of their own. Return 1 if all are new, 0 if refused, None if not tried."""
        customers = {}
        for event in events:
            if event.fair_key is None:
                return None
            customers.setdefault((event.type, event.fair_key, event.scheduled_at_ms), []).append(event)
        if len(customers) == len(events):
            return None
        frames, wires, fair, ordered, lone = [], [], [], [], []
        for (kind, key, at), rows in customers.items():
            names = set(required_groups or ())
            for event in rows:
                names.update(event.required_groups or ())
            due, names = False if at is None else at, sorted(names) or False
            if check:
                fair.append((kind, key, 1, due, names))
                continue
            for low, high in _cuts(0, len(rows)):
                part = rows[low:high]
                wire = self._codec.pack(part) if len(part) > 1 else None
                # Large raw frames would be read as a whole for a few events.
                if wire is None or wire[9] == 2 and len(wire) > 65536 + 18:
                    lone += [(event, due, names) for event in part]
                    continue
                costs = [event.cost for event in part]
                frames.append((str(uuid4()), len(part)))
                wires.append(wire)
                fair.append((kind, key, costs[0] if costs.count(costs[0]) == len(costs) else costs, due, names))
                ordered += part
        p = dict(params, vector=len(events), unique=True, fair=fair)
        if check:
            return await self._run("e:pack", dict(p, validateOnly=True), b"".join([e._binary for e in events]))
        if not frames:
            return None
        lane = params["lane"]
        for event, due, names in lone:
            wire = self._codec.encode(event.payload)
            wires.append(wire)
            fair.append((event.type, event.fair_key, event.cost, due, names, wire is not event.payload,
                         urlsafe_b64encode(_digest(lane, event))[:-1].decode()))
            ordered.append(event)
        p["frames"] = frames
        bodies = [b"".join([e._binary for e in ordered]), *wires]
        if self._grace:
            p["digestVector"] = True
            bodies.append(b"".join([_digest(lane, event) for event in ordered]))
        return 1 if await self._run("e:pack", p, *bodies) == 1 else 0

    async def _publish_each(self, params, sections, events, required_groups, check):
        homogeneous = len(sections) == 1
        if homogeneous:
            required_groups = sections[0].required_groups
        if required_groups:
            params = dict(params, requiredGroups=required_groups)
        if check:
            params = dict(params, validateOnly=True)
        items, bodies = [], []
        for i, event in enumerate(events, 1):
            digest = _digest(params["lane"], event)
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
        if any("#" in item[2] for item in items):
            params["fair"] = True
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

    def _packet(self, params, sections, events, routes):
        # One command stores or checks every section, so a shard still accepts all or nothing.
        first, *others = sections
        p = dict(params, vector=len(events), kind=first.kind, unique=True)
        if others:
            p["routes"] = [[*route, s.required_groups] if s.required_groups else route
                           for route, s in zip(routes, sections)]
        elif first.required_groups:
            p["requiredGroups"] = first.required_groups
        return p, b"".join([e._binary for e in events])

    async def _unused(self, params, sections):
        """Report whether no ID is taken and every section has its recipients."""
        events = [event for section in sections for event in section.events]
        p, ids = self._packet(params, sections, events, [[s.lane, s.kind, False, 0, 0] for s in sections])
        return await self._run("e:pack", dict(p, validateOnly=True), ids) == 1

    async def _packed(self, params, sections):
        """Store sections in frames of their own. Return 1 if all are new, 2 for a replay, 0 if refused, None if not tried."""
        parts, times = [], []
        for section in sections:
            rows, due, immediate, same = _due_order(section.events)
            times += due
            parts.append((section, rows, immediate, same, (*_cuts(0, immediate), *_cuts(immediate, len(rows)))))
        events = parts[0][1] if len(parts) == 1 else [event for _, rows, *_ in parts for event in rows]
        # A frame of one event costs more than its own record.
        if len(parts) > 1 and (len(parts) > _MAX_ROUTES or
                               not self._fanout and len(events) < 2 * sum(len(cuts) for *_, cuts in parts)):
            return None
        frames, wires, digests, routes, uniform = [], [], [], [], True
        for section, rows, immediate, same, cuts in parts:
            split = len(frames)
            for low, high in cuts:
                wire = self._codec.pack(rows[low:high])
                if wire is None:
                    return None
                frame = str(uuid4()), high - low
                frames.append(frame if section.ttl == params["ttl"] else (*frame, section.ttl))
                wires.append(wire)
                if high == immediate < len(rows):
                    split = len(frames)
            at = False if immediate else rows[0].scheduled_at_ms
            uniform = uniform and same
            routes.append([section.lane, section.kind, at, split, len(frames)])
            if self._grace:
                digests.append(_digests(f"{section.lane}|{section.kind}|".encode(), rows, same))
        p, ids = self._packet(params, sections, events, routes)
        p.update(at=routes[0][2], frames=frames)
        if len(parts) == 1 and split:
            p["immediateFrames"] = split
        bodies = [ids, *wires]
        if self._grace:
            bodies.append(b"".join(digests))
            p["digestVector"] = True
        if not uniform:
            _schedule(p, times, bodies)
        return await self._run("e:pack", p, *bodies)

    async def consume_event(self, lane: int, group: str, *, scheduled=False, worker=None, fair=False,
                            max_cost=None) -> Delivery | None:
        rows = await self.consume_events(lane, group, scheduled=scheduled, worker=worker, fair=fair, max_cost=max_cost)
        return rows[0] if rows else None

    async def consume_events(self, lane: int, group: str, limit=1, *,
                             scheduled=False, worker=None, fair=False, max_cost=None) -> list[Delivery]:
        """A fair read returns only events with a fair_key, the least served key first. max_cost bounds their total
        cost, but a larger event is still delivered, alone."""
        if flag(fair) or max_cost is not None:
            if not fair:
                raise ValueError("max_cost requires a fair read")
            claim = dict(subscriber(lane, group), limit=number(limit, 1, 1000), seed=str(uuid4()), decode=True,
                         **fair_read(max_cost))
            if worker is not None:
                claim["worker"] = name(worker)
            return self._codec.rows(await self._run("e:claim", claim), limit=limit)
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

    async def release_events(self, lane: int, group: str, receipts: Sequence[str]) -> int:
        """Give back deliveries that were not processed. They become ready at once and use no attempt."""
        return await self._run("e:fail", dict(subscriber(lane, group), ids=_tokens(receipts, True), reason=False))

    async def dead_letters(self, lane: int, group: str, limit=100, before: DeadLetter | None = None) -> list[DeadLetter]:
        """Newest first. Pass the last letter of a page as before to read the next one. An empty page is the end."""
        rows = await self._run("e:dead", _dead_page(lane, group, limit, before))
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
