"""Valkey routing, worker leases and recoverable quota edits."""
from __future__ import annotations

import asyncio
import os
import secrets
import warnings
from collections import defaultdict
from itertools import islice
from math import inf
from base64 import urlsafe_b64encode
from binascii import crc_hqx
from functools import lru_cache
from hashlib import sha256
from time import monotonic
from urllib.parse import urlsplit
from uuid import uuid4

import orjson
from redis.exceptions import NoScriptError, OutOfMemoryError, ReadOnlyError, ResponseError
from redis.exceptions import ConnectionError as RedisConnectionError, TimeoutError as RedisTimeoutError

from . import Queue, _uuid
from ._codec import _uuid as format_id, _uuids
from ._probes import DEADLINE, DEADLINE_KEYS, DUE, DUE_KEYS, Backoff
from ._protocol import _CONTROL, _EVENT, _CHANGE, FAIR, Engine, leave_replica, number, script, flag
from ._workers import _call

_EDITS = set("""g:retention g:delete g:deleteQuota g:deleteConsumer g:lane g:quota g:quotas
    g:create g:rate g:state g:scale g:delay g:groups g:attach g:detach
    e:create e:pause e:rate e:filters""".split())
# The server refused the call before any effect because the shard has no configuration.
_LOST = "missing shard configuration"
_CLAIMS = {"e:claim", "e:joint", "e:dispatch", "e:ready", "l:get", "e:pages"}
_VERSION4 = bytes((n & 15) | 64 for n in range(256))
_VARIANT = bytes((n & 63) | 128 for n in range(256))


class RuntimeFailure(RuntimeError):
    """A server-side operation was rejected."""

    def __init__(self, name, message):
        super().__init__(message)
        self.name = name


class UnknownOutcomeError(ConnectionError):
    """A submitted operation may have committed."""


async def scatter(jobs, width=32):
    # Bounded waves share a cluster pool without exceeding its connection cap.
    source = iter(jobs)
    results = []
    while batch := tuple(islice(source, width)):
        results.extend(await asyncio.gather(*batch, return_exceptions=True))
    for result in results:
        if isinstance(result, BaseException):
            raise result
    return results


def slots(n, namespace=None):
    number(n, 1, 256)
    offset = int.from_bytes(sha256(namespace.encode()).digest()[:2], "big") if namespace else 0
    return [(8192 * (2 * i + 1) // n + offset) & 16383 for i in range(n)]


@lru_cache(64)
def _tags(namespace, count, rotate):
    # CRC16(prefix || suffix) = CRC16(prefix || zeroes) XOR CRC16(suffix).
    prefix = f"tammar:{namespace}~"
    needed = {slot: i for i, slot in enumerate(slots(count, namespace if rotate else None))}
    tags = [None] * count
    state = crc_hqx(prefix.encode(), 0)
    for n in range(1000):
        slot = crc_hqx(str(n).encode(), state) & 16383
        if slot in needed:
            tags[needed.pop(slot)] = prefix + str(n)
    suffixes = {crc_hqx(f"{n:03}".encode(), 0) & 16383: f"{n:03}" for n in reversed(range(1000))}
    n = 1
    while needed:
        delta = crc_hqx(str(n).encode() + b"\0\0\0", state) & 16383
        for slot in tuple(needed):
            suffix = suffixes.get(delta ^ slot)
            if suffix:
                tags[needed.pop(slot)] = prefix + str(n) + suffix
        n += 1
    return tags


def _identity(url):
    parsed = urlsplit(url)
    host = parsed.hostname
    if ":" in host:
        host = f"[{host}]"
    return f"{host}:{parsed.port or 6379}"


def _random_ids(count):
    data = bytearray(os.urandom(16 * count))
    data[6::16] = data[6::16].translate(_VERSION4)
    data[8::16] = data[8::16].translate(_VARIANT)
    return data


def _seed(index):
    # Receipt UUIDs reserve the first byte for the owning shard.
    data = bytearray(os.urandom(16))
    data[0] = index
    data[6] = _VERSION4[data[6]]
    data[8] = _VARIANT[data[8]]
    return format_id(data)


def _seeds(index, count):
    if count == 1:
        return [_seed(index)]
    data = _random_ids(count)
    data[::16] = bytes([index]) * count
    return _uuids(data)


def ids(index, width, count):
    number(index, 0, number(width, 1, 256) - 1)
    data = _random_ids(number(count, 1, 1000))
    mask = width - 1
    if width & mask:
        for i in range(0, len(data), 16):
            raw = int.from_bytes(data[i + 12:i + 16], "big")
            suffix = raw - raw % width + index
            data[i + 12:i + 16] = (suffix - width if suffix >= 2**32 else suffix).to_bytes(4, "big")
    elif mask:
        for i in range(15, len(data), 16):
            data[i] = (data[i] & ~mask) | index
    return _uuids(data)


async def _eval(client, source, keys, *args):
    lua, sha = script(source) if isinstance(source, str) else source
    try:
        try:
            return await client.evalsha(sha, len(keys), *keys, *args)
        except NoScriptError:
            return await client.eval(lua, len(keys), *keys, *args)
    except (RedisConnectionError, RedisTimeoutError, OSError) as exc:
        raise UnknownOutcomeError("Connection lost during execution. Reconcile before retrying.") from exc
    except ResponseError as exc:
        if isinstance(exc, ReadOnlyError):
            await leave_replica(client)
        # A script refused over maxmemory has written nothing. Any other script error can follow a write.
        if not isinstance(exc, OutOfMemoryError) and ("user_script:" in str(exc) or "Error running script" in str(exc)):
            raise UnknownOutcomeError("Script interrupted. Reconcile before retrying.") from exc
        raise RuntimeFailure(type(exc).__name__, str(exc)) from exc


class _Node:
    __slots__ = ("client", "control", "events", "compact", "legacy", "retention", "prefix", "extra", "file", "legacy_file", "due", "deadline")

    def __init__(self, client, tag, extra, sharded, dispatch):
        self.client = client
        self.prefix = prefix = "{" + tag + "}:"
        suffix = " dueLanes single fifo" if dispatch else " single fifo"
        legacy = _CONTROL + " legacy:ready legacy:dead"
        retention = legacy + " retention:expiry"
        names = {key: (prefix + key).encode() for key in (retention + suffix).split()}
        self.events, self.control, self.legacy, self.retention = [
            tuple(names[key] for key in (keys + suffix).split())
            for keys in (_EVENT, _CONTROL, legacy, retention)]
        self.due, self.deadline = [tuple(prefix + key for key in keys) for keys in (DUE_KEYS, DEADLINE_KEYS)]
        self.compact = (*self.events[-2:], self.control[4]) if sharded else self.events[-2:]
        self.extra = extra
        self.file = "sharded.lua" if sharded else "events.lua"
        self.legacy_file = "sharded-legacy.lua" if sharded else "legacy.lua"

    async def execute(self, op, p, *bodies, indexes=()):
        if op.startswith("l:"):
            keys, file = self.legacy, self.legacy_file
        else:
            keys = self.events if op.startswith("e:") and op != "e:stats" else self.control
            file = self.file
        if op.startswith("r:") or op in ("l:retire", "e:retire"):
            keys = self.retention
        if p.get("fair"):
            indexes = FAIR
        if indexes:
            # Index keys follow the 14 fixed keys, as idx(i) expects.
            keys = self.control[:14] + tuple((self.prefix + k).encode() for k in indexes) + self.control[14:]
        return await _eval(self.client, file, keys, op, orjson.dumps(p | self.extra), *bodies)


class Router(Queue):
    _persister = None

    def __init__(self, config, timeout, max_pending):
        self._config = c = config
        self._namespace = ns = c.get("namespace", "default")
        urls = c.get("shards")
        self._sharded = urls is not None
        if "url" in c and "connectionString" in c and c["url"] != c["connectionString"]:
            raise ValueError("Conflicting endpoints")
        if self._sharded:
            if not isinstance(urls, (list, tuple)) or "url" in c or "connectionString" in c:
                raise ValueError("Expected a list of shards without url")
        else:
            if any(k in c for k in ("workerGroup", "readShard", "namespaceSlots", "quotaBatchSize")):
                raise ValueError("Shard options require shards")
            urls = [c.get("url") or c.get("connectionString") or os.getenv("VALKEY_URL", "redis://127.0.0.1:6379")]
        width = number(len(urls), 1, 256)
        mask = width - 1
        self._shard_mask = mask if (width & mask) == 0 else None
        self._rotate = flag(c.get("namespaceSlots", False))
        self._cluster = flag(c.get("cluster", False))
        self._aof = flag(c.get("requireAof", False))
        if self._cluster and self._aof:
            raise ValueError("requireAof requires standalone Valkey")
        connect = number(c.get("connectTimeoutMs", 5000), 1, 2147483647) / 1000
        extras = dict(connect_timeout=connect, require_aof=self._aof, ca=c.get("ca"))
        self._chunk = number(c.get("quotaBatchSize", 32768), 1, 65536)
        timeout = c.get("commandTimeoutMs", timeout * 1000) / 1000
        self._connections = connections = c.get("maxConnections", 32)
        persist = c.get("persistentHistory", self._cluster)
        compression = c.get("compression", "pack")
        pack = compression.get("mode", "pack") == "pack" if isinstance(compression, dict) else compression == "pack"
        auto = c.get("autoBatch", True)
        super().__init__(urls[0], namespace=ns, cluster=self._cluster, persistent_history=persist,
                         timeout=timeout, max_connections=connections, completion_grace_ms=c.get("completionGraceMs", 60000),
                         compression=compression not in (False, "decode"), packing=pack, auto_batch=auto is not False,
                         strict_fair=c.get("strictFair", False), **extras)
        self._width = width
        self._fanout = tuple(c.get("fanoutGroups", ()))
        if not isinstance(auto, (dict, bool)):
            raise TypeError("Expected a boolean or auto_batch options")
        if isinstance(compression, dict):
            if compression.get("mode", "pack") not in ("pack", "individual"):
                raise ValueError("Invalid compression mode")
        elif not isinstance(compression, bool) and compression not in ("pack", "decode"):
            raise ValueError("Invalid compression")
        self._dispatch = flag(c.get("readyFanout", False))
        if self._dispatch and not (pack and self._auto and self._fanout):
            raise ValueError("readyFanout requires automatic batching, packing and fanout groups")
        self._fast = flag(c.get("fastSingle", bool(self._fanout)))
        self._regular_reads = bytearray(width)
        self._offer_after = [0] * width
        a = auto if isinstance(auto, dict) else {}
        self._items = number(a.get("maxItems", 64), 1, 1000)
        self._adaptive = flag(a.get("adaptive", "maxItems" not in a))
        self._early_flush = self._adaptive and not self._fanout and "maxWaitMs" not in a
        if isinstance(compression, dict):
            self._codec.configure(compression)
        self._size = number(a.get("maxBytes", self._size), 1, 64 << 20)
        self._wait = number(a.get("maxWaitMs", 2), 1, 2147483647) / 1000
        if self._fanout:
            self._wait = max(self._wait, number(c.get("fanoutCoalesceMs", 0), 0, 25) / 1000)
        self._max_pending = number(min(c.get("maxPending", max_pending), a.get("maxPending", max_pending)), 1, 2**53 - 1)
        self._max_bytes = number(min(c.get("maxPendingBytes", self._max_bytes),
                                     a.get("maxPendingBytes", self._max_bytes)), 1, 2**53 - 1)
        self._pools = {urls[0]: self.client}
        for url in urls[1:]:
            if url not in self._pools:
                self._pools[url] = Engine(url, ns, self._cluster, persist, connections, timeout, **extras).client
        self._layout = None
        tags = [f"tammar:{ns}"]
        if self._sharded:
            topology = [_identity(u) for u in urls]
            if self._rotate:
                topology = [topology, slots(width, ns)]
            self._layout = ("v2-" if self._rotate else "v1-") + sha256(orjson.dumps(topology)).hexdigest()[:24]
            tags = _tags(ns, width, self._rotate)
        self._nodes = []
        for i, url in enumerate(urls):
            extra = dict(shardIndex=i, layout=self._layout) if self._sharded else {}
            if self._persist:
                extra["persist"] = True
            if self._dispatch:
                extra["dispatch"] = True
            self._nodes.append(_Node(self._pools[url], tags[i], extra, self._sharded, self._dispatch))
        fixed = c.get("readShard")
        self._all = tuple(range(width))
        self._owned = self._all if fixed is None else (number(fixed, 0, width - 1),)
        self._worker = c.get("workerGroup")
        self._lease = number(c.get("workerLeaseMs", 6000), 300, 300000)
        if self._worker is not None:
            if fixed is not None or not self._worker.strip() or len(self._worker.encode()) > 128:
                raise ValueError("Invalid workerGroup or conflicting readShard")
            self._member = str(uuid4())
            self._owned = ()
            self._until = 0
        elif "workerLeaseMs" in c:
            raise ValueError("workerLeaseMs requires workerGroup")
        self._interval = number(c.get("maintenanceIntervalMs", 500), 0, 2147483647) / 1000
        self._on_error = c.get("onIdleError")
        self._starting = asyncio.Lock()
        self._changing = asyncio.Lock()
        self._renewing = asyncio.Lock()
        self._running = False
        self._stop = asyncio.Event()
        self._background = set()
        self._sweep = self._repairing = None
        self._idle = [Backoff(self._interval) for _ in urls]
        self._retention_idle = Backoff(self._interval)
        self._cursor = 0
        self._claim_hint = None
        self._hint_budget = 8
        self._publisher = secrets.randbelow(width)
        pipeline = c.get("pipelineDepth", "auto")
        if pipeline != "auto":
            depth = number(pipeline, 1, 64)
            width = number(c.get("pipelineConnections", 1), 1, 32)
            self._writers = asyncio.Semaphore(min(connections, depth * width))

    async def __aenter__(self):
        try:
            await self.start()
            return self
        except BaseException:
            await self.aclose()
            raise

    async def start(self):
        if self._closed:
            raise RuntimeError("Queue closed")
        if self._running:
            return self
        async with self._starting:
            if not self._running:
                if self._aof:
                    await scatter(client.ping() for client in self._pools.values())
                if self._sharded:
                    await self._configure()
                if self._worker:
                    await self._membership(self._lease)
                    self._spawn(self._periodic(self._lease / 3000, self._heartbeat))
                if self._interval:
                    self._spawn(self._periodic(self._interval, self._maintain))
                if self._persister:
                    self._spawn(self._persister.run())
                self._running = True
        return self

    async def warmup(self):
        await self.start()
        await scatter(self._command(c.ping) for c in self._pools.values())
        scripts = [script(self._nodes[0].file)[0], script(self._nodes[0].legacy_file)[0]]
        if self._fast:
            scripts.extend(script(name)[0] for name in ("offer.lua", "turn.lua", "fanout.lua"))
        if self._sharded:
            scripts.extend((script("membership.lua")[0], script("planner.lua")[0], DUE[0], DEADLINE[0]))
        await scatter((self._command(c.script_load, lua) for c in self._pools.values() for lua in scripts), self._connections)

    async def _command(self, command, *args):
        async with self._inflight:
            return await command(*args)

    def _script(self, i, text, keys, *args):
        return self._command(_eval, self._nodes[i].client, text, keys, *args)

    async def _membership(self, lease):
        async with self._renewing, self._inflight:
            start = monotonic()
            key = self._nodes[0].prefix + "workers:" + urlsafe_b64encode(self._worker.encode()).rstrip(b"=").decode()
            value = await _eval(self.client, "membership.lua", (key, key + ":plan"), self._member, lease, self._width)
            self._owned = tuple(map(int, value.split(b","))) if value else ()
            self._until = start + lease / 1000

    def _active(self, fixed=None):
        active = self._owned if not self._worker or monotonic() < self._until else ()
        if fixed is None:
            return active
        number(fixed, 0, self._width - 1)
        return (fixed,) if fixed in active else ()

    async def assigned_shards(self):
        await self.start()
        return list(self._active())

    async def refresh_assignment(self):
        await self.start()
        if self._worker:
            await self._membership(self._lease)
        return list(self._active())

    async def _heartbeat(self):
        await self._membership(self._lease)

    def _spawn(self, coro):
        task = asyncio.create_task(coro)
        self._background.add(task)
        task.add_done_callback(self._background.discard)
        return task

    async def _safe(self, job):
        try:
            await job()
        except Exception as error:
            await self._report(error)

    async def _report(self, error):
        if self._on_error:
            try:
                await _call(self._on_error, error)
                return
            except Exception:
                pass
        warnings.warn(f"Background queue task failed: {type(error).__name__}", RuntimeWarning)

    async def _periodic(self, delay, job):
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), delay)
            except asyncio.TimeoutError:
                await self._safe(job)

    async def _deadline(self, i):
        """Return the kinds of due work on a shard and, with none, the seconds until its next timer."""
        try:
            mask, *soon = await self._script(i, DEADLINE, self._nodes[i].deadline, self._layout)
            return mask, soon[0] / 1000 if soon and soon[0] is not None else inf
        except Exception:
            return 7, inf  # The sweeps report their own errors.

    async def _maintain(self):
        async def run(i):
            due = 7
            if self._sharded:
                if self._idle[i].resting:
                    return
                due, soon = await self._deadline(i)
                if due:
                    self._idle[i].reset()
                else:
                    self._idle[i].rest(soon)
            if due & 1:
                for _ in range(8):
                    if await self._local(i, "e:sweep", {"limit":256}) < 256:
                        break
            if due & 2:
                await self._local(i, "g:maintain", {"limit":256, "background":True})
            if due & 4:
                await self._local(i, "l:tick", {"limit":1000})
        await scatter(run(i) for i in (self._active() if self._worker else self._all))
        if self._retention and (not self._sweep or self._sweep.done()) and not self._retention_idle.resting:
            self._sweep = self._spawn(self._safe(self._maintenance_tick))

    async def _change(self, op=None, params=None):
        request = op and dict(id=str(uuid4()), op=op, params=params)
        while True:
            try:
                return await self._plan(request)
            except RuntimeFailure as error:
                if str(error) != _LOST:
                    raise
            await self._repair()

    async def _plan(self, request=None):
        state = dict(layout=self._layout, size=self._width, rotate=self._rotate)
        if request:
            state["request"] = request
        raw = orjson.dumps(state)
        replies = ()
        key = (self._nodes[0].control[4],)
        async def send(index, command, args):
            node = self._nodes[int(index)]
            return await self._script(int(index), node.file, node.control, command, args)
        async with self._changing:
            while True:
                try:
                    response = await self._script(0, "planner.lua", key, raw, *replies)
                except UnknownOutcomeError as error:
                    # The planner checks its shard's gate before it writes.
                    if "Shard topology mismatch" in str(error.__cause__):
                        raise RuntimeFailure("ResponseError", _LOST) from error
                    raise
                if response[0] == b"done":
                    return response[1] if len(response) > 1 else None
                if response[0] != b"run" or len(response) % 3 != 2:
                    raise RuntimeError("Invalid planner action")
                raw = response[1]
                if len(response) == 5:
                    replies = (await send(*response[2:]),)
                else:
                    replies = await scatter((send(*response[j:j + 3]) for j in range(2, len(response), 3)), self._connections)

    async def _local(self, index, op, p, *bodies, indexes=()):
        node = self._nodes[index]
        if not self._sharded:
            if op in _CHANGE:
                p = dict(p, change=str(uuid4()))
            for resent in (False, True):
                try:
                    async with self._inflight:
                        return await node.execute(op, p, *bodies, indexes=indexes)
                except RuntimeFailure as error:
                    if resent or not await self._declared.recover(error):
                        raise
        moved = resent = False
        previous = p.get("prev")
        while True:
            # A planner retry or repair needs its own connection, even with a pool size of one.
            try:
                async with self._inflight:
                    if self._worker and op in _CLAIMS and index not in self._active():
                        if op == "l:get":
                            if not p.get("prev"):
                                return [int(bool(previous)), []]
                            p = dict(p, limit=0)
                        elif op == "e:claim" and (p.get("previous") or p.get("ids")):
                            p = dict(p, limit=0)
                        elif op == "e:pages" and p.get("ids"):
                            return -4
                        elif op == "e:dispatch" and p.get("pages"):
                            # The lease expired while waiting for a connection. Only settle.
                            op, p = "e:jointAck", dict(groups=p["groups"], pages=p["pages"])
                        else:
                            return []
                    reply = await node.execute(op, p, *bodies, indexes=indexes)
            except RuntimeFailure as error:
                if not resent and await self._declared.recover(error):
                    resent = True
                    continue
                if str(error) != _LOST:
                    raise
                await self._repair()
                continue
            if reply == -8:
                await self._change()
                continue
            if reply == -10 and op == "e:claim" and not p.get("rebalanced"):
                await asyncio.sleep(.002)
                p = dict(p, rebalanced=True)
                p.pop("previous", None)
                p.pop("cold", None)
                p.pop("ids", None)
                p.pop("expected", None)
                continue
            if reply != -7:
                if moved and previous:
                    reply[0] = 1
                return reply
            if moved:
                if op == "l:get":
                    return [int(bool(previous)), []]
                return -4 if op == "e:joint" else []
            moved = True
            p = dict(p, rebalanced=True)
            for k in ("previous", "prev", "pages", "expected", "ids", "cold"):
                p.pop(k, None)
            credit = dict(target=index, chunk=self._chunk, required=p["limit"], lane=p["lane"])
            if "name" in p:
                credit["name"] = p["name"]
            if op == "e:joint":
                credit["groups"] = p["groups"]
            if op == "e:claim":
                credit["scheduled"] = p["scheduled"]
            for _ in range(len(credit.get("groups", [0]))):
                result = await self._change("m:credit", credit)
                if result == b"recheck":
                    moved = False
                if result != b"more":
                    break

    def _cycle(self, fixed=None, preferred=None):
        active = self._active(fixed)
        if len(active) <= 1:
            return active
        start = self._cursor % len(active)
        ordered = active[start:] + active[:start]
        if preferred in active:
            return (preferred, *(i for i in ordered if i != preferred))
        self._cursor = start + 1
        return ordered

    async def _due_shards(self, shards, route):
        """Drop the shards that hold no work for this poll. Asked together, they cost one round trip."""
        if len(shards) == 1:
            return shards

        async def ask(i):
            try:
                return await self._script(i, DUE, self._nodes[i].due, self._layout, route)
            except Exception:
                return 1  # The claim reports the error.

        found = await asyncio.gather(*map(ask, shards))
        due = [i for i, hit in zip(shards, found) if hit]
        active = self._active()
        if len(due) > 1 and due[1] in active:
            # The next poll starts where this one already saw work.
            self._cursor = active.index(due[1])
        return due

    def _hinted_shard(self, lane, scheduled):
        hint = self._claim_hint
        if hint is not None and hint[0] == lane and hint[1] == scheduled:
            self._claim_hint = None
            self._hint_budget -= 1
            if self._hint_budget:
                return hint[2]
            # Periodically give the independent round-robin cursor its next turn.
            self._hint_budget = 8
        return None

    def _owner(self, uid):
        return int(uid[-8:], 16) % self._width

    def _event_shard(self, event):
        if self._shard_mask is not None:
            return event._binary[15] & self._shard_mask
        return int.from_bytes(event._binary[-4:], "big") % self._width

    def _receipt(self, token):
        return int(token[:2], 16) % self._width

    async def _settle(self, op, p, route, field="ids"):
        if self._width == 1:
            return await self._local(0, op, p)
        items = p[field]
        if len(items) == 1:
            return await self._local(route(items[0]), op, p)
        parts = defaultdict(list)
        for item in items:
            parts[route(item)].append(item)
        if len(parts) == 1:
            return await self._local(next(iter(parts)), op, p)
        return sum(await scatter(self._local(i, op, p | {field: rows}) for i, rows in parts.items()))

    async def _publish(self, lane, events, ttl, *, grouped=False, required_groups=None, keyed=False):
        publish = super()._publish
        if grouped or self._width == 1 or len(events) == 1:
            return await publish(lane, events, ttl, grouped=grouped, required_groups=required_groups, keyed=keyed)
        parts = defaultdict(list)
        mask = self._shard_mask
        if mask is None:
            for event in events:
                i = int.from_bytes(event._binary[-4:], "big") % self._width
                parts[i].append(event)
        else:
            for event in events:
                parts[event._binary[15] & mask].append(event)
        if len(parts) == 1:
            return await publish(lane, events, ttl, required_groups=required_groups, keyed=keyed)
        groups = list(parts.values())
        checks = await scatter(publish(lane, part, ttl, check=True, required_groups=required_groups, keyed=keyed)
                                for part in groups)
        # The automatic batcher already groups by shard. Explicit batches only need the sum.
        masks = await scatter(publish(lane, [e for e, new in zip(part, mask) if new], ttl,
                                      required_groups=required_groups, keyed=keyed)
                              for part, mask in zip(groups, checks) if any(mask))
        return [value for mask in masks for value in mask]

    async def _run(self, op, p, *bodies):
        if not self._running or self._closed:
            await self.start()
        if op == "e:pack":
            index = (bodies[0][15] & self._shard_mask if self._shard_mask is not None
                     else int.from_bytes(bodies[0][12:16], "big") % self._width)
            return await self._local(index, op, p, *bodies)
        if op == "e:publish":
            index = 0 if self._width == 1 else self._owner(p["items"][0][0])
            return await self._local(index, op, p, *bodies)
        if op in ("e:ack", "e:fail", "e:jointAck"):
            return await self._settle(op, p, self._receipt)
        if op in ("e:redrive", "e:discard"):
            return await self._settle(op, p, self._owner)
        if self._sharded and op in _EDITS:
            for resent in (False, True):
                try:
                    value = await self._change(op, p)
                    if not isinstance(value, bytes) or not value.startswith(b"!"):
                        break
                    raise RuntimeFailure("Error", value[1:].decode())
                except RuntimeFailure as error:
                    if resent or not await self._declared.recover(error):
                        raise
        elif op in {"e:stats", "g:maintain", "g:sleep", "e:sweep", "l:tick"}:
            rows = await scatter(self._local(i, op, p) for i in self._all)
            if op in ("e:sweep", "l:tick"):
                return sum(rows)
            rows = [orjson.loads(row) if isinstance(row, bytes) else row for row in rows]
            if op == "e:stats":
                totals = {}
                for row in rows:
                    for k, v in row.items():
                        totals[k] = totals.get(k, 0) + v
                return totals
            if op == "g:sleep":
                return max(rows, key=lambda r: (int(r["pending"]), r["phase"] == "PAUSED") if r else (-1, False))
            return next((r for r in rows if r), None)
        else:
            value = await self._local(0, op, p, *bodies)
        if isinstance(value, bytes) and op.startswith("g:"):
            return orjson.loads(value)
        return value

    async def new_event_ids(self, count):
        result = ids(self._publisher, self._width, count)
        self._publisher = (self._publisher + 1) % self._width
        return result

    async def shard_slots(self, count, namespace=None):
        return slots(count, namespace)

    async def shard_index(self, uid, count):
        return int(_uuid(uid)[-8:], 16) % number(count, 1, 256)

    async def generate_shard_id(self, index, count):
        return ids(index, count, 1)[0]

    async def _shutdown(self):
        self._stop.set()
        while self._background:
            await asyncio.gather(*self._background.copy(), return_exceptions=True)
        try:
            if self._worker and self._until:
                await self._membership(0)
        finally:
            await scatter(client.aclose() for client in self._pools.values())
            self._closed = True
            self._codec.partial.clear()
