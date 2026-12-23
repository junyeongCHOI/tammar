from __future__ import annotations

import asyncio
import hashlib
import re
from functools import lru_cache
from pathlib import Path
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import orjson
from redis.asyncio import Redis, RedisCluster
from redis.asyncio.connection import Connection, SSLConnection
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import NoScriptError, ReadOnlyError, RedisError, ResponseError

from ._groups import DeclaredGroups

try:
    from hiredis import pack_command as _pack_command
except ImportError:  # redis-py also runs without its optional native extension.
    _pack_command = None

_EVENT = "state bodies history timers groups subscriptions ready dead"
_CONTROL = _EVENT + " groupTimers legacy legacyTimers legacyBodies legacyHistory members"
_CHANGE = {"g:state", "g:rate", "g:detach", "g:groups", "g:quotas", "e:pause", "e:rate"}
_WEEK = 604800000
KIND = re.compile(r"[a-zA-Z0-9_-]+(?:\.[a-zA-Z0-9_-]+)*")
UUID = re.compile(r"[a-fA-F0-9]{8}(?:-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}")
_CONTROL_CHARS = re.compile(r"[\x00-\x1f\x7f-\x9f]")


class _ScriptCommands:
    __slots__ = ()

    def pack_command(self, *args):
        # redis.asyncio packs every field in Python. Use hiredis for small
        # scripts, leaving large bodies in redis-py's zero-copy chunks.
        if args and args[0] == "EVALSHA":
            try:
                if sum(map(len, args[3:])) <= 65536:
                    return [_pack_command(args)]
            except TypeError:
                pass  # Non-string arguments use the driver's normal validation.
        return super().pack_command(*args)


class _Connection(_ScriptCommands, Connection):
    __slots__ = ()


class _SSLConnection(_ScriptCommands, SSLConnection):
    __slots__ = ()


def source(text):
    data = text.encode() if isinstance(text, str) else text
    return data, hashlib.sha1(data, usedforsecurity=False).hexdigest()


@lru_cache(10)
def script(file="events.lua"):
    base = Path(__file__).parent
    path = base / "protocol" / file
    if not path.is_file():
        path = base.resolve().parents[1] / "internal/protocol" / file
    return source(path.read_bytes())


def number(value, low, high):
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"Expected an integer in {low}..{high}")
    return value


def ack_count(value, expected):
    if type(value) is not int or not 0 <= value <= expected:
        raise RuntimeError("Invalid acknowledgement count")
    return value


def flag(value):
    if type(value) is not bool:
        raise TypeError("Expected a boolean")
    return value


def lane_id(value):
    return str(number(value, -(1 << 63), (1 << 63) - 1))


def name(value):
    if (not value or value.strip() != value or len(value.encode()) > 128
            or _CONTROL_CHARS.search(value)):
        raise ValueError("Invalid consumer group or worker name")
    return value


def fair_type(event):
    """The stored type carries the key and cost. Event types cannot contain #."""
    if event.fair_key is None and event.cost == 1:
        return event.type
    return f"{event.type}#{event.cost}#{event.fair_key or ''}"


def signed_type(kind):
    """Fields are joined by |, so a | in a fair key becomes a control character, which no key can contain."""
    return kind.replace("|", "\x1f")


def fair_read(max_cost):
    params = dict(fair=True, scheduled=False)
    if max_cost is not None:
        params["maxCost"] = number(max_cost, 1, 2**53 - 1)
    return params


def subscriber(lane, group):
    return {"lane": lane_id(lane), "name": name(group)}


def _filters(filters):
    if isinstance(filters, str) or len(filters) > 256:
        raise ValueError("Expected 0..256 filters")
    for f in filters:
        if f != "*" and (len(f) > 128 or not KIND.fullmatch(f.removesuffix(".*"))):
            raise ValueError("Invalid event filter")
    return sorted(set(filters))


def _rate(capacity, seconds, unlimited=None):
    return {"capacity": unlimited if capacity is None else str(number(capacity, 1, 2**63 - 2)),
            "seconds": number(seconds, 1, 2147483647)}


def _key(value, group=True):
    if not value.strip() or "\0" in value or len(value.encode()) > 256:
        raise ValueError("Invalid key")
    if group and (not value.startswith(("customer:", "channel:", "campaign:"))
                  or not value.partition(":")[2].strip()):
        raise ValueError("Expected customer:ID, channel:ID or campaign:ID")
    return value


def _route(lane):
    return {"lane": lane_id(lane), "ordinal": f"{lane + 2**63:020d}"}


async def leave_replica(client):
    """A demoted primary keeps its connections but refuses every write. Connect again on the next call."""
    if pool := getattr(client, "connection_pool", None):
        await pool.disconnect(inuse_connections=False)


async def _durable(connection):
    # Verify every new socket before a mutation can reach it.
    await connection.on_connect_check_health(check_health=True)
    required = {b"appendonly": b"yes", b"appendfsync": b"always", b"no-appendfsync-on-rewrite": b"no",
                b"maxmemory-policy": b"noeviction"}
    await connection.send_command("CONFIG", "GET", *required)
    values = await connection.read_response()
    config = dict(zip(values[::2], values[1::2], strict=True))
    await connection.send_command("INFO", "persistence")
    stats = (await connection.read_response()).splitlines()
    if config != required or b"aof_enabled:1" not in stats or b"aof_last_write_status:ok" not in stats:
        raise RedisError("Expected synchronous AOF and noeviction")


# The customers with work, ordered by the cost served so far, and their positions.
FAIR = "fair", "fairKeys"


class Engine:
    def __init__(self, url, namespace, cluster, persistent_history, max_connections, timeout, *,
                 connect_timeout=None, require_aof=False, ca=None):
        try:
            if not isinstance(url, str) or re.search(r"[\s\\\x00-\x1f\x7f]|%(?![0-9a-fA-F]{2})", url):
                raise ValueError
            endpoint = urlsplit(url)
            unquote(endpoint.netloc, errors="strict")
            if endpoint.port == 0:
                raise ValueError
        except ValueError:
            raise ValueError("Invalid Valkey endpoint or credentials") from None
        if (endpoint.scheme not in ("redis", "rediss") or not endpoint.hostname
                or "%" in endpoint.hostname or endpoint.query or endpoint.fragment or endpoint.path not in ("", "/", "/0")):
            raise ValueError("Expected redis:// or rediss:// URL for database 0")
        if re.search(r"\.serverless\.[^.]+\.cache\.amazonaws\.com(?:\.cn)?\.?$", endpoint.hostname):
            if not cluster or endpoint.scheme != "rediss" or endpoint.port not in (None, 6379):
                raise ValueError("ElastiCache Serverless requires cluster=True and rediss:// on port 6379")
        if type(timeout) not in (int, float) or not 0 < timeout < float("inf"):
            raise ValueError("Expected a positive timeout in seconds")
        if not re.fullmatch(r"[a-zA-Z0-9._-]{1,96}", namespace):
            raise ValueError("Invalid namespace")
        tls = {"ssl_cert_reqs": "required", "ssl_check_hostname": True} if endpoint.scheme == "rediss" else {}
        if ca is not None:
            if not tls:
                raise ValueError("ca requires a TLS endpoint")
            tls["ssl_ca_data"] = ca
        if require_aof:
            if cluster:
                raise ValueError("require_aof requires standalone Valkey")
            tls["redis_connect_func"] = _durable
        driver = RedisCluster if flag(cluster) else Redis
        self.client = driver.from_url(url, protocol=2, retry=Retry(NoBackoff(), 0),
            max_connections=number(max_connections, 1, 1024), socket_timeout=timeout,
            socket_connect_timeout=min(connect_timeout or timeout, timeout), **tls)
        if not cluster and _pack_command is not None:
            pool = self.client.connection_pool
            if pool.connection_class is Connection:
                pool.connection_class = _Connection
            elif pool.connection_class is SSLConnection:
                pool.connection_class = _SSLConnection
        self._inflight = asyncio.Semaphore(max_connections)
        self._persist = flag(persistent_history) or cluster
        self._lua, self._sha = script()
        prefix = "{tammar:" + namespace + "}:"
        self._events, self._control = [
            tuple((prefix + k).encode() for k in (keys + " single fifo").split())
            for keys in (_EVENT, _CONTROL)]
        self._fair = self._control[:14] + tuple((prefix + k).encode() for k in FAIR) + self._control[14:]
        self._closed = False
        self._declared = DeclaredGroups(lambda op, p: self._run(op, dict(p)))

    async def _run(self, op, params, *bodies):
        if self._closed:
            raise RuntimeError("Queue closed")
        keys = self._control if op.startswith("g:") or op == "e:stats" else self._events
        if params.get("fair"):
            keys = self._fair
        if op in _CHANGE:
            params["change"] = str(uuid4())
        if self._persist:
            params["persist"] = True
        args = (*keys, op, orjson.dumps(params), *bodies)
        for resent in (False, True):
            try:
                async with self._inflight:
                    try:
                        reply = await self.client.evalsha(self._sha, len(keys), *args)
                    except NoScriptError:
                        reply = await self.client.eval(self._lua, len(keys), *args)
                break
            except ReadOnlyError:
                await leave_replica(self.client)
                raise
            except ResponseError as error:
                if resent or not await self._declared.recover(error):
                    raise
        return orjson.loads(reply) if keys is self._control and isinstance(reply, bytes) else reply

    async def create_consumer_group(self, lane, group, *, filters=("*",), ack_timeout_ms=900000,
                                    max_retries=0, retry_delay_ms=1000, retry_max_ms=300000,
                                    required=False, capacity=None, window_seconds=1) -> int:
        config = dict(filters=_filters(filters), ackTimeoutMs=number(ack_timeout_ms, 1, _WEEK),
                      maxRetries=number(max_retries, 0, 100),
                      retryDelayMs=number(retry_delay_ms, 0, _WEEK),
                      retryMaxMs=number(retry_max_ms, retry_delay_ms, _WEEK),
                      required=flag(required), paused=False, used="0",
                      **_rate(capacity, window_seconds, False))
        definition = dict(subscriber(lane, group), config=config)
        gid = int(await self._run("e:create", definition))
        await self._declared.add(definition)
        return gid

    async def _edit_group(self, op, lane, group, **edit):
        sub = subscriber(lane, group)
        await self._run(op, dict(sub, **edit))
        self._declared.edit(sub, **edit)

    async def set_consumer_filters(self, lane, group, filters):
        await self._edit_group("e:filters", lane, group, filters=_filters(filters))

    async def set_consumer_rate(self, lane, group, capacity, window_seconds=1):
        await self._edit_group("e:rate", lane, group, **_rate(capacity, window_seconds, False))

    async def pause_consumer_group(self, lane, group):
        await self._edit_group("e:pause", lane, group, paused=True)

    async def resume_consumer_group(self, lane, group):
        await self._edit_group("e:pause", lane, group, paused=False)

    async def create_group(self, key, capacity=None, window_seconds=1):
        await self._run("g:create", dict(key=_key(key), **_rate(capacity, window_seconds)))

    async def set_group_rate(self, key, capacity, window_seconds=1):
        await self._run("g:rate", dict(key=_key(key), **_rate(capacity, window_seconds)))

    async def set_group_state(self, key, state):
        if state not in ("ACTIVE", "PAUSED", "DRAINING", "STOPPED", "CANCELLED"):
            raise ValueError("Invalid group state")
        await self._run("g:state", dict(key=_key(key), state=state))

    async def set_group_hibernation(self, key, after_seconds=3600):
        if after_seconds is not None:
            number(after_seconds, 0, 2147483647)
        await self._run("g:delay", dict(key=_key(key), afterSeconds=after_seconds))

    async def group_hibernation(self, key):
        return await self._run("g:sleep", dict(key=_key(key)))

    async def attach_group(self, lane, key):
        await self._run("g:attach", dict(_route(lane), key=_key(key)))

    async def detach_group(self, lane, key):
        await self._run("g:detach", dict(_route(lane), key=_key(key)))

    async def group_info(self, key):
        return await self._run("g:info", dict(key=_key(key)))

    async def set_quota(self, key, window_seconds, capacity):
        if capacity is None:
            raise ValueError("Expected a finite quota")
        await self._run("g:quota", dict(key=_key(key, False), **_rate(capacity, window_seconds)))

    async def set_lane_quotas(self, lane, keys):
        if isinstance(keys, str) or len(set(keys)) != len(keys):
            raise ValueError("Expected distinct quota keys")
        await self._run("g:quotas", dict(_route(lane), keys=[_key(k, False) for k in keys]))

    async def storage_stats(self) -> dict:
        return await self._run("e:stats", {})

    async def maintain_consumer_events(self, limit=5000) -> int:
        number(limit, 1, 50000)
        count = 0
        while count < limit:
            step = min(1024, limit - count)
            done = await self._run("e:sweep", {"limit": step})
            count += done
            if done < min(step, 256):
                break
        return count

    async def maintain_groups(self, limit=1000):
        return await self._run("g:maintain", {"limit": number(limit, 1, 10000)})
