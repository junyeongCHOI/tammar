"""Native distributed queues with per-shard routing and shared limits."""
from __future__ import annotations

import asyncio
import re
from contextvars import ContextVar
from hashlib import sha256
from time import time_ns
from uuid import uuid4

import orjson

from . import _dead_page, _packed_turn, _uuid, Event
from ._protocol import Engine, ack_count, fair_read, flag, lane_id, name, number, subscriber, _key, _rate, _route
from ._archive import Archive
from ._pages import Pages, event_dict
from ._legacy import Legacy, milliseconds
from ._persistence import Persistence, forget_pages, persistence_options, restore_pages
from ._probes import rounds
from ._repair import Repair
from ._single import Single
from ._router import Router, _seed, scatter
from ._workers import Seats, _call, poll, process

_HANDLER = ContextVar("tammar_handler", default=None)


def _camel(key):
    first, *rest = key.split("_")
    return first + "".join(word[:1].upper() + word[1:] for word in rest)


def _options(values):
    return {_camel(k): _options(v) if isinstance(v, dict) else v for k, v in values.items()}


def _distinct(keys, group=True):
    if isinstance(keys, str) or len(set(keys)) != len(keys):
        raise ValueError("Expected distinct keys")
    return [_key(k, group) for k in keys]


class DeliveryUncertainError(RuntimeError):
    def __init__(self, key):
        self.key = key
        super().__init__("Reconcile the pending delivery before retrying")


class DistributedQueue(Single, Pages, Legacy, Archive, Repair, Router):
    def __init__(self, shards=None, *, max_pending=16384, timeout=30, options=None, **settings):
        config = dict(options or {})
        config.update(_options(settings))
        if shards is not None:
            config["shards"] = shards
        super().__init__(config, timeout, max_pending)
        self._handle_owner = object()
        self._scans = {}
        if "fanoutGroups" in config:
            number(len(self._fanout), 2, 16)
            if len(set(map(name, self._fanout))) != len(self._fanout):
                raise ValueError("Expected distinct fanout groups")
        self._retention = "retention" in config or "s3" in config
        self._setup_archive()
        if settings := persistence_options(config.get("persistence")):
            self._persister = Persistence(self, dict(settings, namespace=self._namespace))
        self._processing = set()
        self._publications = set()
        self._stop_task = None
        self._channels = set()
        self._legacy_writes = {}
        self._fence = None
        if spec := config.get("deliveryFence"):
            ns = spec.get("namespace", self._namespace)
            self._fence = Engine(spec["url"], ns, spec.get("cluster", False), True, 32, timeout).client
            self._prefix = "tammar:delivery:" + ns + ":"
            ttl = spec.get("retentionMs")
            self._expiry = () if ttl is None else ("PX", number(ttl, 1, 2**53 - 1))

    async def _track(self, coro):
        if self._stop.is_set():
            coro.close()
            raise RuntimeError("Queue closed")
        done = asyncio.get_running_loop().create_future()
        self._processing.add(done)
        token = _HANDLER.set(self)
        try:
            return await coro
        finally:
            _HANDLER.reset(token)
            self._processing.discard(done)
            done.set_result(None)

    async def publish_events(self, lane, events, *, ttl_ms=None, required_groups=None):
        done = asyncio.get_running_loop().create_future()
        self._publications.add(done)
        try:
            return await super().publish_events(lane, events, ttl_ms=ttl_ms, required_groups=required_groups)
        finally:
            self._publications.discard(done)
            done.set_result(None)

    async def flush(self):
        self._release(tuple(self._pending))
        if self._publications:
            await asyncio.wait(self._publications.copy())
        tasks = [*self._tasks, *(chan.flush() for chan in self._channels)]
        await scatter(tasks, len(tasks) or 1)

    async def _drain(self):
        self._stop.set()
        self._closing = True
        try:
            if self._processing:
                await asyncio.wait(self._processing.copy())
            await self.flush()
            await scatter(chan.aclose() for chan in self._channels.copy())
        finally:
            if self._fence:
                await self._fence.aclose()
            await self._shutdown()
            if self._s3:
                self._s3.close()

    async def aclose(self):
        if _HANDLER.get() is self:
            raise RuntimeError("Close the queue outside the handler")
        if self._stop_task is None:
            self._stop_task = asyncio.create_task(self._drain())
        await asyncio.shield(self._stop_task)

    close = aclose

    async def _claim(self, lane, group, limit, scheduled=False, worker=None, read_shard=None, timed=False,
                     fair=False, max_cost=None):
        _, rows, clock = await self._turn_claim(lane, group, limit, scheduled=scheduled, worker=worker,
                                                read_shard=read_shard, timed=timed, fair=fair, max_cost=max_cost)
        return rows, clock

    async def _turn_claim(self, lane, group, limit, tokens=(), expected=0, *, scheduled=False, worker=None,
                          read_shard=None, timed=False, fair=False, max_cost=None, _probe=False):
        await self.start()
        route = subscriber(lane, group)
        args = dict(route, limit=number(limit, 1, 1000), scheduled=flag(scheduled), decode=True)
        if flag(fair):
            args.update(fair_read(max_cost))
        elif max_cost is not None:
            raise ValueError("max_cost requires a fair read")
        if timed:
            args["leaseClock"] = True
        if worker is not None:
            args["worker"] = name(worker)
        cache = self._codec.snapshot(args["lane"], scheduled) if self._codec.partial and not fair else None
        if cache:
            args["cache"] = list(cache)
        preferred = self._hinted_shard(args["lane"], scheduled) if limit == 1 and read_shard is None and not fair else None
        active = self._cycle(read_shard, preferred=preferred)
        if tokens:
            # Settle in the first claim only if it is already targeting the receipt owner.
            same = active and all(self._receipt(t) == active[0] for t in tokens)
            if same and expected == limit == len(tokens) == 1 and tokens[0][34] != "#":
                args["previous"] = tokens[0]
            elif same and _packed_turn(tokens, limit):
                args.update(ids=tokens, expected=expected)
            else:
                # A turn requires live receipts even if the next poll targets a different shard.
                count = ack_count(await self._run("e:ack", dict(route, ids=tokens, turn=True)), expected)
                if count != expected:
                    return count, [], None
                tokens = ()
        if _probe:
            args["cold"] = "turn" if tokens else "probe"
        suffix = str(uuid4())[2:] if len(active) > 1 else None
        target = f"{args['lane']}|{2 if fair else int(scheduled)}|{group}"
        for part in rounds(active):
            for i in await self._due_shards(part, target):
                args["seed"] = f"{i:02x}" + suffix if suffix else _seed(i)
                if timed:
                    start = asyncio.get_running_loop().time()
                rows = await self._local(i, "e:claim", args)
                if _probe and rows == -1:
                    # The server found a compact queue before settling any receipt.
                    return 0, None, None
                if tokens:
                    # Later probes must never submit an ACK again.
                    single = args.pop("previous", None)
                    args.pop("ids", None)
                    args.pop("expected", None)
                    if rows is None and single:
                        return 0, [], None
                    if not single and rows == -4:
                        # The combined operation declined a range without settling it.
                        count = ack_count(await self._run("e:ack", dict(route, ids=tokens, turn=True)), expected)
                        if count != expected:
                            return count, [], None
                        rows = await self._local(i, "e:claim", args)
                    elif not single and not isinstance(rows, list):
                        return ack_count(rows, expected), [], None
                    tokens = ()
                if not isinstance(rows, list):
                    raise RuntimeError("Invalid claim reply")
                if rows:
                    if timed and (len(rows) < 2 or type(rows[-1]) is not int or rows[-1] < 0):
                        raise RuntimeError("Invalid claim clock")
                    clock = start - rows.pop() / 1000 if timed else None
                    return expected, self._codec.rows(rows, cache=cache, limit=limit), clock
        return expected, [], None

    async def consume_events(self, lane, group, limit=1, *, scheduled=False, worker=None, read_shard=None,
                             fair=False, max_cost=None):
        # Keep the same strict integer check as number(): True and 1.0 also compare equal to 1.
        if self._fast and type(limit) is int and limit == 1 and read_shard is None and not fair and max_cost is None:
            _, event, fallback = await self._single(lane, group, None, scheduled, worker)
            if not fallback:
                return [event] if event is not None else []
        return (await self._claim(lane, group, limit, scheduled, worker, read_shard, fair=fair, max_cost=max_cost))[0]

    async def consume_event(self, lane, group, **options):
        if set(options) - {"worker", "read_shard", "scheduled", "fair", "max_cost"}:
            raise TypeError("Unexpected event read option")
        rows = await self.consume_events(lane, group, 1, **options)
        return rows[0] if rows else None

    async def dead_letters(self, lane, group, limit=100, before=None):
        await self.start()
        if self._width == 1:
            return await super().dead_letters(lane, group, limit, before)
        p = _dead_page(lane, group, limit, before)
        headers = []
        for start in range(0, self._width, 16):
            heads = await scatter(self._local(i, "e:dead", dict(p, peek=True)) for i in self._all[start:start + 16])
            for offset, rows in enumerate(heads):
                headers.extend((key, start + offset, size) for key, _, size in orjson.loads(rows))
            # The index order, so that the last letter of a page continues every shard.
            headers.sort(reverse=True)
            del headers[limit:]
        remaining, pages = 64 << 20, {}
        for key, i, size in headers:
            if size > remaining and pages:
                break
            page = pages.setdefault(i, dict(p, keys=[], budget=0))
            page["keys"].append(key)
            page["budget"] += size
            remaining -= size
        batches = await scatter(self._local(i, "e:dead", page) for i, page in pages.items())
        return sorted((d for rows in batches for d in self._codec.rows(rows, dead=True)),
                      key=lambda d: (d.failed_at_ms, d.event_id), reverse=True)

    async def redrive_event(self, lane, group, event_id):
        return await self.redrive_events(lane, group, [event_id]) == 1

    async def discard_event(self, lane, group, event_id):
        return await self.discard_events(lane, group, [event_id]) == 1

    async def _maintenance_tick(self):
        busy = await super()._maintenance_tick()
        # Finish restores whose jobs waited for another subscription.
        for shard in self._active() if self._readable() else ():
            pages = await self._local(shard, "p:restores", dict(shard=shard), indexes=("restores",))
            busy = busy or len(pages) > 0
            for raw in pages:
                pid = raw.decode()
                split = pid.index(":", 2)
                if self._stop.is_set():
                    return
                # A failed restore waits for its retry time. It does not hold up the others.
                try:
                    await restore_pages(self, self._read_page, shard, pid[2:split], pid[split + 1:], False)
                except Exception as error:
                    await self._report(error)
        if busy:
            self._retention_idle.reset()
        else:
            self._retention_idle.rest()

    async def maintain_persistence(self, *, sweep=False):
        """Run one persistence pass now. A sweep also deletes objects whose jobs are gone."""
        if not self._persister:
            raise RuntimeError("Persistence is not configured")
        await self.start()
        await self._track(self._persister.run_pass(flag(sweep)))

    async def restore_consumer_group(self, lane, group):
        """Restore the jobs that the subscription's archive policy saved while it was paused."""
        if not self._readable():
            raise RuntimeError("Restoring requires an archive sink with read_page")
        await self.start()
        sub = subscriber(lane, group)
        result = dict(restored=0, pending=0)
        for shard in range(self._width):
            part = await self._track(restore_pages(self, self._read_page, shard, sub["lane"], sub["name"], True))
            result["restored"] += part["restored"]
            result["pending"] += part["pending"]
        return result

    async def resume_consumer_group(self, lane, group, *, restore=False):
        """With restore, jobs archived during the pause return ahead of waiting jobs. Otherwise they stay archived."""
        await super().resume_consumer_group(lane, group)
        if restore:
            await self.restore_consumer_group(lane, group)
            return
        sub = subscriber(lane, group)
        for shard in range(self._width):
            await forget_pages(self, shard, sub["lane"], sub["name"])

    async def delete_consumer_group(self, lane, group):
        sub = subscriber(lane, group)
        await self._run("g:deleteConsumer", sub)
        self._declared.discard(sub)
        # A deleted subscription cannot restore its archived pages.
        for shard in range(self._width):
            await forget_pages(self, shard, sub["lane"], sub["name"])

    async def pause_group(self, key):
        await self.set_group_state(key, "PAUSED")

    async def resume_group(self, key, **limit):
        if not limit:
            return await self.set_group_state(key, "ACTIVE")
        await self._run("g:rate", dict(key=_key(key), resume=True,
                                      **_rate(limit["capacity"], limit.get("window_seconds", 1))))

    async def create_lane(self, lane, keys=()):
        await self._run("g:lane", dict(_route(lane), keys=_distinct(keys, False)))

    async def delete_group(self, key):
        await self._run("g:delete", dict(key=_key(key)))

    async def delete_quota(self, key):
        await self._run("g:deleteQuota", dict(key=_key(key, False)))

    async def configure_group_scale(self, key, quantum):
        await self._run("g:scale", dict(key=_key(key), quantum=number(quantum, 0, 65536)))

    async def set_lane_groups(self, lane, keys):
        await self._run("g:groups", dict(_route(lane), keys=_distinct(keys)))

    async def lane_groups(self, lane):
        return await self._run("g:list", {"lane": lane_id(lane)}) or []

    async def group_lanes(self, key, page=None):
        args = page or {}
        limit = number(args.get("limit", 10000), 1, 10000)
        after = args.get("after")
        lanes = []
        while True:
            ordinal = _route(after)["ordinal"] if after is not None else None
            row = await self._run("g:members", dict(key=_key(key), limit=limit, after=ordinal))
            lanes.extend(map(int, row or ()))
            if not row or len(row) < limit or page is not None:
                return lanes
            after = lanes[-1]

    async def maintain_groups(self, limit=1000):
        row = await super().maintain_groups(limit)
        if row:
            row["laneId"] = int(row["laneId"])
        return row

    async def group_hibernation(self, key):
        row = await super().group_hibernation(key)
        if row:
            row["groupKey"] = key
            for k in ("lanes", "sleeping", "pending"):
                row[k] = int(row[k])
        return row

    async def group_info(self, key):
        await self.start()
        for _ in range(2):
            rows = await scatter(self._local(i, "g:info", dict(keys=[_key(key)], totals=i > 0)) for i in self._all)
            if any(row[1] != rows[0][1] for row in rows):
                continue
            if all(row[0] is None for row in rows):
                return None
            if any(row[0] is None for row in rows):
                continue
            info = orjson.loads(rows[0][0])
            used = int(info["used"]) + sum(int(row[0]) for row in rows[1:])
            return dict(groupKey=key, state=info["state"], capacity=int(info["capacity"]) if info.get("capacity") else None,
                        used=used, windowSeconds=info["seconds"], holdUntil=info.get("hold"))
        raise RuntimeError("Group configuration changed while reading")

    async def delivery_key(self, lane, group, destination, event_id):
        if (not destination or destination.strip() != destination or len(destination.encode()) > 512
                or re.search(r"[\x00-\x1f\x7f-\x9f]", destination)):
            raise ValueError("Invalid destination")
        scope = ["tammar-delivery-v1", self._namespace, lane_id(lane), name(group), destination]
        return sha256(orjson.dumps(scope) + _uuid(event_id).encode()).hexdigest()

    def _fence_key(self, key):
        if self._fence is None or not re.fullmatch("[0-9a-f]{64}", key):
            raise ValueError("Invalid key or missing delivery_fence")
        return self._prefix + key

    async def reserve_delivery(self, key):
        await self.start()
        full = self._fence_key(key)
        state = await self._fence.execute_command("SET", full, "pending", "NX", "GET", get=True)
        if state is None:
            return "reserved"
        if state not in (b"pending", b"completed"):
            raise RuntimeError("Invalid delivery state")
        return state.decode()

    async def complete_delivery(self, key):
        await self.start()
        full = self._fence_key(key)
        previous = await self._fence.execute_command("SET", full, "completed", "IFEQ", "pending", "GET",
                                                     *self._expiry, get=True)
        if previous not in (b"pending", b"completed"):
            raise RuntimeError("Invalid reservation")

    def create_delivery_handler(self, lane, group, destination, send, *, mode="idempotency-key"):
        if not callable(send) or mode not in ("idempotency-key", "fenced"):
            raise ValueError("Expected a callback and idempotency-key or fenced mode")

        async def handle(event):
            key = await self.delivery_key(lane, group, destination, event.event_id)
            if event.ack_due_at_ms <= time_ns() // 1000000:
                raise TimeoutError("Delivery lease expired before send")
            if mode == "fenced":
                state = await self.reserve_delivery(key)
                if state == "completed":
                    return
                if state != "reserved":
                    raise DeliveryUncertainError(key)
                if event.ack_due_at_ms <= time_ns() // 1000000:
                    raise TimeoutError("Delivery lease expired after reservation")
            try:
                await _call(send, event, key)
            except Exception as error:
                raise RuntimeError("Delivery send failed") from error
            if mode == "fenced":
                await self.complete_delivery(key)

        return handle

    async def process_events(self, lane, group, handler, *, limit=64, concurrency=1, **options) -> int:
        return await self._track(process(self, lane, group, handler, limit, concurrency, options))

    async def run_event_workers(self, lane, group, handler, *, stop=None, interval_ms=1000, idle_ms=25,
                                max_idle_ms=1000, min_workers=1, max_workers=16, initial=None, workers_per_unit=1,
                                target_latency_ms=25, read_load=None, on_sample=None, limit=64,
                                concurrency=1, max_in_flight=None, on_error=None, **options):
        """Keep polling after handler, settlement and connection errors, which go to on_error (default on_idle_error).
        The pool stops when on_error raises. max_in_flight bounds the deliveries held by the whole pool."""
        number(limit, 1, 1000)
        if on_error is not None and not callable(on_error):
            raise TypeError("Expected worker callbacks")
        report = on_error or self._report
        seats = None if max_in_flight is None else Seats(number(max_in_flight, 1, 2**53 - 1))
        controller = dict(min=min_workers, max=max_workers, workersPerUnit=workers_per_unit,
                          targetLatencyMs=target_latency_ms)
        if initial is not None:
            controller["initial"] = initial

        def claim():
            return process(self, lane, group, handler, limit, concurrency, options, report, seats)

        await self._track(poll(self, claim, stop, controller, interval_ms, idle_ms, max_idle_ms, read_load, on_sample,
                               report, seats))

    async def workers_for_capacity(self, capacity, workers_per_unit=1, minimum=1, maximum=16):
        from ._workers import workers_for_capacity
        return workers_for_capacity(capacity, workers_per_unit, minimum, maximum)

    async def worker_shards(self, worker_id, workers):
        number(worker_id, 0, number(workers, 1, 16) - 1)
        return list(range(worker_id, 16, workers))

    async def invoke(self, method, *args):
        """Call a public queue operation with positional camelCase arguments."""
        if not re.fullmatch("[a-z][A-Za-z0-9]+", method) or method in ("invoke", "open", "aclose", "start", "close"):
            raise ValueError("Invalid queue operation")
        op = _snake(method)
        fn = getattr(type(self), op, None)
        if not asyncio.iscoroutinefunction(fn):
            raise ValueError("Unknown queue operation")
        if op in ("publish_event", "publish_events"):
            lane, data, *ttl = args
            if op == "publish_event":
                data = _event(data)
            else:
                data = [_event(e) for e in data]
            options = ttl[0] if ttl else None
            if isinstance(options, dict):
                return await fn(self, lane, data, **{_snake(k): v for k, v in options.items()})
            return await fn(self, lane, data, ttl_ms=options)
        if op == "release":
            return await self.release(*args[0])
        kwargs = {}
        if op in _KEYWORDS and len(args) > _KEYWORDS[op]:
            *args, options = args
            if options is not None:
                kwargs = {_snake(k): v for k,v in options.items()}
        result = await fn(self, *args, **kwargs)
        if op == "consume_event":
            return event_dict(result) if result else None
        if op == "consume_events":
            return [event_dict(r) for r in result]
        if op == "dead_letters":
            return [dict(eventId=r.event_id, type=r.type, payload=r.payload, scheduledAt=r.scheduled_at_ms,
                         expiresAt=r.expires_at_ms, attempt=r.attempt, reason=r.reason, failedAt=r.failed_at_ms,
                         worker=r.worker, **{k: v for k, v in (("fairKey", r.fair_key), ("cost", r.cost)) if v is not None})
                    for r in result]
        if op in ("turn_event_pages", "turn_event_blocks", "turn_ready_fanout_pages"):
            field = "blocks" if op.endswith("blocks") else "pages"
            return {"acknowledged": result[0], field: result[1]}
        return result


_KEYWORDS = {
    "create_consumer_group": 2, "resume_group": 1, "resume_consumer_group": 2, "maintain_persistence": 0,
    "consume_event": 2, "consume_events": 3,
    "consume_event_blocks": 3, "turn_event_blocks": 4, "consume_event_pages": 3, "turn_event_pages": 4,
    "consume_fanout_blocks": 2, "consume_ready_fanout_blocks": 1, "consume_ready_fanout_pages": 1,
    "turn_ready_fanout_pages": 2, "ready_event_lanes": 2, "wait_scheduled": 1, "buffered": 1, "buffered_at": 2,
    "turn_event": 3, "turn_fanout": 2,
}


def _snake(key):
    return re.sub(r"([A-Z])", r"_\1", key).lower()


def _event(row):
    if isinstance(row, Event):
        return row
    at = row.get("scheduledAt")
    return Event(row["eventId"], row["type"], bytes(row["payload"]), milliseconds(at) if at is not None else None,
                 required_groups=row.get("requiredGroups"), fair_key=row.get("fairKey"), cost=row.get("cost", 1))
