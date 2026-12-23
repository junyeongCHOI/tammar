"""Save ready jobs older than an age limit to an object store and restore them after data loss."""
from __future__ import annotations

import asyncio
import hmac
import os
import re
import threading
import time
from base64 import urlsafe_b64encode
from datetime import datetime
from hashlib import sha256
from struct import Struct
from typing import NamedTuple
from uuid import uuid4

import orjson

from ._archive import _LIMIT, _bounded, _decode, _status
from ._codec import _ARRAY, _U32, Codec, _uuids
from ._protocol import FAIR, UUID, number, signed_type

_MIB = 1 << 20
_OBJECT_BYTES = 8 * _MIB
_CACHE_BYTES = 16 * _MIB
_OBJECT_LIMIT = 1 << 30
_MAGIC = b"TAMMAR-PERSIST/1\n"
# A signed object is this prefix, an HMAC-SHA256 of its key and content, and then the content.
_SIGNED = b"TAMMAR-PERSIST/2\n"
_SIZE = Struct(">I")
_PROGRESS = ("persist:restoring",)
_NONE = -1
_LOST = object()
# Each fair key orders its own members, so it is part of their base.
_BASE = re.compile(r"\d+\|(?:[013]\||2\|[^\x01]*\x01)")
_NON_XML = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]")
_DIGITS = "0123456789abcdefghijklmnopqrstuvwxyz"


def _now():
    return time.time_ns() // 1000000


def _base36(n):
    out = ""
    while n:
        n, r = divmod(n, 36)
        out = _DIGITS[r] + out
    return out or "0"


def _base(member):
    first = member.find(b"|")
    second = member.find(b"|", first + 1) if first >= 0 else -1
    if second < 0:
        return member
    return member[:(member.find(1, second) if member[first + 1] == 50 else second) + 1]


def _wire(key):
    """Cursors hold member bytes as latin-1, which keeps the server's order. Parameters are UTF-8."""
    return key if key.isascii() else key.encode("latin-1").decode()


def _params(**values):
    # Lua treats JSON null as truthy, so omit unset values.
    return {k: v for k, v in values.items() if v is not None}


def persistence_options(c):
    if c is None:
        return None
    store = c.get("store")
    if store is None or any(not callable(getattr(store, m, None)) for m in ("put", "get", "list", "delete")):
        raise TypeError("Expected a persistence store")
    interval = number(c.get("intervalMs", 5000), 100, 3600000)
    secret = c.get("secret")
    if secret is not None:
        secret = secret.encode() if isinstance(secret, str) else bytes(memoryview(secret))
        if len(secret) < 32:
            raise ValueError("Expected a persistence secret of at least 32 bytes")
    return dict(store=store, secret=secret, interval=interval, age=number(c.get("ageMs", 60000), 1, 7 * 86400000),
                sweep=number(c.get("sweepMs", 30000), interval, 86400000), ttl=max(30000, 5 * interval))


class MemoryPersistenceStore:
    def __init__(self):
        self.objects = {}

    async def put(self, key, body):
        self.objects[key] = bytes(body)

    async def get(self, key):
        return self.objects.get(key)

    async def list(self, prefix):
        return sorted(k for k in self.objects if k.startswith(prefix))

    async def delete(self, key):
        self.objects.pop(key, None)


class S3PersistenceStore:
    """Short-lived objects under one prefix. S3 Standard keeps them cheapest."""

    def __init__(self, bucket, prefix="tammar/persist/v1/", *, client=None, region=None, endpoint=None,
                 force_path_style=False):
        if not bucket or not isinstance(prefix, str):
            raise ValueError("Expected an S3 bucket and prefix")
        self.bucket, self.prefix, self._client = bucket, prefix, client
        self._settings = dict(region=region, endpoint=endpoint, path=force_path_style)
        self._lock = threading.Lock()

    def _connect(self):
        # Every call builds the client in a worker thread, so a lock keeps it to one.
        with self._lock:
            if self._client is None:
                import boto3
                from botocore.config import Config
                s3 = {"addressing_style": "path"} if self._settings["path"] else {}
                self._client = boto3.session.Session().client("s3", region_name=self._settings["region"],
                    endpoint_url=self._settings["endpoint"],
                    config=Config(connect_timeout=5, read_timeout=60, retries={"total_max_attempts": 3}, s3=s3))
            return self._client

    def _send(self, method, key, **args):
        return getattr(self._connect(), method)(Bucket=self.bucket, Key=self.prefix + key, **args)

    async def put(self, key, body):
        await asyncio.to_thread(self._send, "put_object", key, Body=body)

    def _get(self, key):
        try:
            response = self._send("get_object", key)
        except Exception as error:
            if _status(error) == 404:
                return None
            raise
        body = response["Body"]
        try:
            if response.get("ContentLength", 0) > _OBJECT_LIMIT:
                raise ValueError(f"Persistence object {key} exceeds 1 GiB")
            return body.read()
        finally:
            body.close()

    async def get(self, key):
        return await asyncio.to_thread(self._get, key)

    def _list(self, prefix):
        keys, token = [], None
        while True:
            args = dict(Bucket=self.bucket, Prefix=self.prefix + prefix)
            if token:
                args["ContinuationToken"] = token
            page = self._connect().list_objects_v2(**args)
            keys.extend(item["Key"][len(self.prefix):] for item in page.get("Contents", ()))
            if not page.get("IsTruncated"):
                return sorted(keys)
            token = page["NextContinuationToken"]

    async def list(self, prefix):
        return await asyncio.to_thread(self._list, prefix)

    async def delete(self, key):
        await asyncio.to_thread(self._send, "delete_object", key)

    def _delete_many(self, keys):
        # DeleteObjects serializes keys as XML 1.0. Never change a key to make it fit.
        if _NON_XML.search(self.prefix) or any(map(_NON_XML.search, keys)):
            return False
        delete = getattr(self._connect(), "delete_objects", None)
        if not callable(delete):
            return False
        objects = [{"Key": self.prefix + key} for key in keys]
        try:
            reply = delete(Bucket=self.bucket, Delete={"Objects": objects, "Quiet": True})
        except Exception as error:
            if isinstance(error, NotImplementedError) or _status(error) in (405, 501):
                return False
            raise
        # A successful HTTP status can still include per-key failures.
        if errors := reply.get("Errors"):
            raise RuntimeError("S3 delete failed: " + errors[0].get("Code", "unknown"))
        return True


class _Draft:
    """One object under construction. Each body is fetched once, and a finished job's body is gone."""
    __slots__ = ("entries", "frames", "dues", "bodies", "gids", "marks", "cursors", "sources", "index", "bytes")

    def __init__(self):
        self.entries, self.frames, self.dues, self.bodies, self.gids, self.marks = [], [], [], [], [], []
        self.cursors, self.sources, self.index = {}, {}, {}
        self.bytes = 0

    def _source(self, gid):
        n = self.sources.get(gid)
        if n is None:
            self.gids.append(gid.decode())
            n = self.sources[gid] = len(self.gids)
        return n

    async def add(self, members, lines, packs, dues, fetch):
        self.dues.extend(dues)
        rows = []
        wanted = {}
        for row in lines.split(b"\n") if lines else ():
            a = row.index(b"|")
            b = row.index(b"|", a + 1)
            key = row[a + 1:b]
            if key not in self.index:
                wanted[key] = None
            rows.append((row[:a], key, row[b + 1:]))
        frames = [packs[i].split(b"|", 7) for i in range(0, len(packs), 2)]
        for desc in frames:
            if desc[1] not in self.index:
                wanted[desc[1]] = None
        keys = list(wanted)
        for i in range(0, len(keys), 1000):
            part = keys[i:i + 1000]
            for key, body in zip(part, await fetch([k.decode() for k in part]), strict=True):
                if body is not None:
                    self.bodies.append(body)
                    self.bytes += len(body)
                self.index[key] = len(self.bodies) if body is not None else 0
        for gid, key, head in rows:
            if n := self.index[key]:
                text = b"[%s,%d,%d]" % (head, n, self._source(gid))
                self.entries.append(text)
                self.bytes += len(text)
        # A frame keeps its raw IDs as one more body. Restore expands it.
        for i, (gid, key, old, width, at, ex, enc, kind) in enumerate(frames):
            if n := self.index[key]:
                ids = packs[2 * i + 1]
                self.bodies.append(ids)
                text = b"[%d,%d,%d,%s,%s,%s,%s,%s,%s]" % (n, self._source(gid), len(self.bodies), width, old, at, ex,
                                                          enc, kind)
                self.frames.append(text)
                self.bytes += len(ids) + len(text)
        for member in members.split(b"\n") if members else ():
            self.marks.append(hash(member))
            self.cursors[_base(member).decode("latin-1")] = member.decode("latin-1")


def _encode(shard, sources, draft):
    header = b'{"shard":%d,"sources":%s,"sizes":%s,"entries":[%s],"frames":[%s]}' % (
        shard, orjson.dumps(sources), orjson.dumps([len(b) for b in draft.bodies]),
        b",".join(draft.entries), b",".join(draft.frames))
    return b"".join((_MAGIC, _SIZE.pack(len(header)), header, *draft.bodies))


def _mac(secret, key, content):
    h = hmac.new(secret, key.encode() + b"\0", sha256)
    h.update(content)
    return h.digest()


def _seal_object(content, key, secret):
    return b"".join((_SIGNED, _mac(secret, key, content), content)) if secret else content


def _open_object(data, key, secret):
    """Without a secret, signed objects are read unverified, so workers can receive the secret one by one."""
    start = len(_SIGNED) + 32
    signed = len(data) >= start and data[:len(_SIGNED)] == _SIGNED
    content = data[start:] if signed else data
    if secret and not (signed and hmac.compare_digest(_mac(secret, key, content), data[len(_SIGNED):start])):
        raise ValueError("Persistence object has no valid signature")
    return content


def _decode_object(data):
    data = bytes(data)
    start = len(_MAGIC) + 4
    if len(data) < start or not data.startswith(_MAGIC):
        raise ValueError("Invalid persistence object")
    end = start + _SIZE.unpack_from(data, len(_MAGIC))[0]
    header = orjson.loads(data[start:end])
    bodies, at = [], end
    for n in header["sizes"]:
        bodies.append(data[at:at + n])
        at += n
    sources, entries, frames = header.get("sources"), header.get("entries"), header.get("frames")
    if at != len(data) or not all(isinstance(x, list) for x in (sources, entries, frames)):
        raise ValueError("Invalid persistence object")
    return sources, entries, bodies, frames


def _time(value):
    if type(value) is int:
        return value
    try:
        return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000)
    except (AttributeError, TypeError, ValueError):
        return False


def _marked(page, slot, count=1):
    """Whether the recovery already restored these slots."""
    marks = page["marks"][page["key"]] if "marks" in page else b""
    return all(i >> 3 < len(marks) and marks[i >> 3] & 1 << (i & 7) for i in range(slot, slot + count))


def _mark(page, key, slot, count=1):
    marks = page.get("marks", {}).get(key)
    # An object that an earlier version finished takes no marks.
    if marks is not None and marks != b"+":
        for i in range(slot, slot + count):
            marks[i >> 3] |= 1 << (i & 7)


async def restore_items(q, shard, lane, names, items, page=None, front=None):
    """Restore jobs under their original IDs. With a page, each item applies once.

    Items are (id, type, at, expires, payload, targets, slot). Statuses: 0 present, 1 restored,
    2 busy, 3 no subscription, 4 expired, 5 conflicting ID, 6 closed lane. None means the page is already finished,
    or that a recovery lost its shard.
    """
    statuses = [None] * len(items)
    batches = {}
    for i, item in enumerate(items):
        if page and _marked(page, item[6]):
            continue
        batches.setdefault(q._owner(item[0]) if q._width > 1 else shard, []).append(i)
    for to, indexes in batches.items():
        # A reshard moves ID ownership. Those items cannot share the page's progress map.
        local = page if to == shard else None
        first = 0
        while first < len(indexes):
            args, bodies, size, batch = [], [], 0, first
            while first < len(indexes) and len(args) < 256 and size < 4 * _MIB:
                uid, kind, at, ex, raw, targets, slot = items[indexes[first]]
                wire = q._codec.encode(raw)
                h = sha256(f"{lane}|{signed_type(kind)}|{'false' if at is False else at}|".encode())
                h.update(raw)
                args.append([uid, urlsafe_b64encode(h.digest())[:-1].decode(), kind, at, ex, wire is not raw, targets,
                             slot if local and slot is not None else False])
                bodies.append(wire)
                size += len(wire)
                first += 1
            p = _params(shard=to, lane=lane, names=names, items=args, front=front is not None, grace=q._grace,
                        page=local and local["key"], size=local and local["size"], due=(front or {}).get("due"),
                        recover=(page or {}).get("recover"))
            reply = await q._local(to, "e:restore", p, *bodies, indexes=(local["index"],) if local else ())
            if not reply:
                return None
            due = reply.pop()
            if front is not None and isinstance(due, int):
                front["due"] = due
            for j, status in enumerate(reply):
                i = indexes[batch + j]
                statuses[i] = status
                if local and status != 2:
                    _mark(page, page["key"], items[i][6])
    return statuses


def _damaged(text, cause):
    error = RuntimeError(text)
    error.__cause__ = cause
    return error


async def _ensure(q, sources, ensured):
    for source in sources:
        if not source or (source[0], source[1]) in ensured:
            continue
        ensured.add((source[0], source[1]))
        lane, group, raw, filters = source
        row = orjson.loads(raw)
        capacity = row.get("capacity")
        try:
            await q.create_consumer_group(
                int(lane), group, filters=orjson.loads(filters) if filters else row.get("filters", ["*"]),
                ack_timeout_ms=row.get("ackTimeoutMs", 900000), max_retries=row.get("maxRetries", 0),
                retry_delay_ms=row.get("retryDelayMs", 1000), retry_max_ms=row.get("retryMaxMs", 300000),
                required=row.get("required", False), capacity=int(capacity) if capacity else None,
                window_seconds=row.get("seconds", 1))
        except Exception as error:
            if "already has" not in str(error):
                raise


class _Pack(NamedTuple):
    lane: str
    name: str
    body: int
    raw: bytes
    parts: tuple
    first: int
    ids: list
    at: int | bool
    ex: int | bool
    kind: str
    slot: int


def _object_items(data, limit):
    """Decode a saved object into items per lane and packs. Raises when any part is damaged.
    It runs in a thread, so it uses its own codec: a Zstd decompressor must not be shared across threads."""
    sources, entries, bodies, frames = _decode_object(data)
    codec = Codec(False)
    codec.limit = limit
    lanes, unpacked = {}, {}

    def unpack(index):
        if index not in unpacked:
            unpacked[index] = codec.unpack(bodies[index - 1])
        return unpacked[index]
    slot = 0
    for header, index, src in entries:
        source = sources[src - 1] if type(src) is int and 1 <= src <= len(sources) else None
        uid, kind, at, ex, _, _, _, _, encoded, pos = header[:10]
        if type(uid) is not str or not UUID.fullmatch(uid):
            raise ValueError("Invalid job ID")
        if source and isinstance(kind, str) and 1 <= index <= len(bodies):
            raw = bodies[index - 1]
            if pos is not False:
                raw = unpack(index)[pos]
            elif encoded:
                raw = codec.decode(raw, True)
            names, items = lanes.setdefault(source[0], ([], []))
            if source[1] not in names:
                names.append(source[1])
            items.append((uid, kind, at, ex, raw, [names.index(source[1]) + 1], slot))
        slot += 1
    # Frames stay packed. Each holds the unread suffix of one subscription's packet.
    packs = []
    for body, src, vector, w, first, at, ex, _, kind in frames:
        ids = bodies[vector - 1] if 1 <= vector <= len(bodies) else b""
        n, rest = divmod(len(ids), w) if w in (16, 36) else (0, 0)
        if not 1 <= body <= len(bodies) or rest or n < 1:
            raise ValueError("Invalid persistence object")
        parts = unpack(body)
        if type(first) is not int or first < 0 or first + n != len(parts) or not isinstance(kind, str):
            raise ValueError("Invalid persistence object")
        uids = _uuids(ids) if w == 16 else [ids[k:k + w].decode("latin-1") for k in range(0, len(ids), w)]
        if not all(UUID.fullmatch(uid) for uid in uids):
            raise ValueError("Invalid job ID")
        source = sources[src - 1] if type(src) is int and 1 <= src <= len(sources) else None
        if source:
            packs.append(_Pack(source[0], source[1], body, bodies[body - 1], parts, first, uids, at, ex, kind, slot))
        slot += n
    return sources, lanes, packs, slot


class _Planned:
    __slots__ = ("object", "first", "targets", "copies")

    def __init__(self, key, first):
        self.object, self.first, self.targets, self.copies = key, first, {}, []


_NOBODY = (), ()


class _Plan:
    """Every saved copy of a packet, by its last ID. The object holding the longest suffix restores it
    for every subscription and marks each copy, so no other object restores it again.

    jobs holds an audience for each separately saved job, by lane and ID: the subscriptions still waiting for it, then
    all that saved it. Its first restore takes everyone waiting. Jobs with the same audience share one."""

    def __init__(self):
        self.packets, self.sizes, self.jobs, self.audiences = {}, {}, {}, {}

    def _join(self, jobs, uid, name, finished):
        audience = jobs.get(uid, _NOBODY)
        step = audience, name, finished
        grown = self.audiences.get(step)
        if grown is None:
            waiting, saved = audience
            if name not in saved:
                audience = waiting if finished else (*waiting, name), (*saved, name)
            grown = self.audiences[step] = audience
        jobs[uid] = grown

    def waiting(self, lane, uid):
        return self.jobs.get(lane, {}).get(uid, _NOBODY)[0]

    def take(self, lane, uid):
        return self.jobs.get(lane, {}).pop(uid, _NOBODY)[0]

    def add(self, key, items, finished=False):
        """Plan an object. With finished, an earlier version already restored everything in it."""
        _, lanes, packs, self.sizes[key] = items
        for lane, (names, rows) in lanes.items():
            jobs = self.jobs.setdefault(lane, {})
            for uid, *_, (target,), _ in rows:
                self._join(jobs, uid, names[target - 1], finished)
        for pack in packs:
            first = pack.first
            if finished:
                # No other suffix is longer, so no object restores this packet again.
                first, jobs = -1, self.jobs.setdefault(pack.lane, {})
                for uid in pack.ids:
                    self._join(jobs, uid, pack.name, True)
            planned = self.packets.get(pack.ids[-1])
            if planned is None:
                planned = self.packets[pack.ids[-1]] = _Planned(key, first)
            elif first < planned.first:
                planned.object, planned.first = key, first
            planned.targets[pack.name] = min(planned.targets.get(pack.name, pack.first), pack.first)
            planned.copies.append((pack.name, key, pack.slot, pack.first))


async def _restore_jobs(q, shard, page, lanes, plan):
    """Restore the separately saved jobs of one object that no packet or earlier object restored."""
    for lane, (_, rows) in lanes.items():
        names, left = {}, []
        for uid, kind, at, ex, raw, _, slot in rows:
            if waiting := plan.take(lane, uid):
                targets = [names.setdefault(name, len(names) + 1) for name in waiting]
                left.append((uid, kind, at, ex, raw, targets, slot))
        await restore_items(q, shard, lane, list(names), left, page)


_RAW = Codec(False)


def _seal(parts):
    return _RAW.encode(b"".join((_ARRAY.pack(1, 0, 17, len(parts), 1), *(_U32.pack(len(x)) + x for x in parts))), True)


async def _restore_packs(q, shard, page, packs, plan):
    """Restore saved frames as packets. Subscriptions at different offsets split a packet into segments
    (pack, from, to, names, marks, slot), so no ID lands in two packets. A packet cannot take another delivery of its
    jobs, so a job that another subscription saved separately stays out of it. A declined call restores its jobs
    one by one."""
    groups, calls, fallback = {}, {}, []
    for pack in packs:
        groups.setdefault(pack.body, []).append(pack)
    for group in groups.values():
        group.sort(key=lambda p: p.first)
        head, n = group[0], len(group[0].parts)
        planned = plan.packets[head.ids[-1]]
        if planned.object != page["key"] or planned.first != head.first:
            continue
        # Every saved suffix must be the tail of the longest one.
        same = all(p.lane == head.lane and p.kind == head.kind and p.at == head.at and p.ex == head.ex
                   and p.ids == head.ids[p.first - head.first:] for p in group)
        owned = q._width < 2 or all(q._owner(uid) == shard for uid in head.ids)
        firsts = sorted(set(planned.targets.values()))
        for low, high in zip(firsts, [*firsts[1:], n]):
            names = [name for name, first in planned.targets.items() if first <= low]
            apart = {pos for pos in range(low, high) if plan.waiting(head.lane, head.ids[pos - head.first])}
            cuts = sorted({low, high, *apart, *(pos + 1 for pos in apart)})
            for start, end in zip(cuts, cuts[1:]):
                marks = [(obj, slot + max(start, first) - first, end - max(start, first))
                         for _, obj, slot, first in planned.copies if max(start, first) < end]
                # Only this object's copy can be marked item by item.
                _, _, slot, first = next(c for c in planned.copies if c[1] == page["key"] and c[3] <= start)
                segment = (head, start, end, names, marks, slot + start - first)
                if same and owned and start not in apart:
                    if _marked(page, segment[5], end - start):
                        continue
                    calls.setdefault((head.lane, head.kind, head.at, tuple(names)), []).append(segment)
                else:
                    fallback.append(segment)
    for segments in calls.values():
        i = 0
        while i < len(segments):
            batch, count, size = [], 0, 0
            while i < len(segments) and len(batch) < 96 and size < 4 * _MIB:
                pack, start, end = segments[i][:3]
                if count + end - start > 1000:
                    break
                batch.append(segments[i])
                count += end - start
                size += len(pack.raw)
                i += 1
            lane, kind, at = batch[0][0].lane, batch[0][0].kind, batch[0][0].at
            pages = {page["key"]: []}
            for *_, marks, _ in batch:
                for obj, slot, length in marks:
                    pages.setdefault(obj, []).extend((slot, length))
            ids = [uid for pack, start, end, *_ in batch for uid in pack.ids[start - pack.first:end - pack.first]]
            p = dict(shard=shard, lane=lane, kind=kind, at=at, grace=q._grace, vector=len(ids),
                     frames=[[str(uuid4()), end - start] for _, start, end, *_ in batch],
                     restore=dict(token=page["recover"], names=batch[0][3], expires=[s[0].ex for s in batch],
                                  pages=[[k, plan.sizes[k], slots] for k, slots in pages.items()]))
            # A partly read packet gets a new frame holding only its unread payloads.
            bodies = [bytes.fromhex("".join(ids).replace("-", ""))]
            bodies += [pack.raw if start == 0 and end == len(pack.parts) else _seal(pack.parts[start:end])
                       for pack, start, end, *_ in batch]
            if q._grace:
                prefix = f"{lane}|{signed_type(kind)}|{'false' if at is False else at}|".encode()
                bodies.append(b"".join(sha256(prefix + part).digest()
                                       for pack, start, end, *_ in batch for part in pack.parts[start:end]))
                p["digestVector"] = True
            if await q._local(shard, "e:pack", p, *bodies, indexes=(page["index"],)) in (1, 3):
                for *_, marks, _ in batch:
                    for copy in marks:
                        _mark(page, *copy)
            else:
                fallback += batch
    # Declined segments go item by item, which handles existing IDs, closed lanes and other shards.
    lanes = {}
    for segment in fallback:
        lanes.setdefault(segment[0].lane, []).append(segment)
    for lane, segments in lanes.items():
        names, items = {}, []
        for pack, start, end, dest, _, slot in segments:
            for pos in range(start, end):
                uid = pack.ids[pos - pack.first]
                waiting = dict.fromkeys((*dest, *plan.take(lane, uid)))
                targets = [names.setdefault(name, len(names) + 1) for name in waiting]
                items.append((uid, pack.kind, pack.at, pack.ex, pack.parts[pos], targets, slot + pos - start))
        await restore_items(q, shard, lane, list(names), items, page)


async def forget_pages(q, shard, lane, name):
    """Drop the receipts of archived pages. The pages stay in the archive."""
    pid = f"p:{lane}:{name}"
    await q._local(shard, "p:pages", dict(shard=shard, id=pid, forget=True),
                   indexes=("archived:" + pid, "restoring:" + pid, "restores", *FAIR))


async def restore_pages(q, read, shard, lane, name, start):
    """Restore archived pages of one paused subscription in commit order."""
    pid = f"p:{lane}:{name}"
    indexes = ("archived:" + pid, "restoring:" + pid, "restores")
    front, result, offset, done = {}, dict(restored=0, pending=0), 0, []
    limit = q._s3.max_bytes if q._s3 else _LIMIT
    while True:
        pages = await q._local(shard, "p:pages", dict(shard=shard, id=pid, lane=lane, name=name, offset=offset,
                                                      start=start, done=done), indexes=indexes)
        done = []
        # Another worker's timer continues a restore that nobody waits for.
        if not pages or (not start and q._stop.is_set()):
            return result
        for raw in pages:
            page = raw.decode()
            data = await read(orjson.loads(page))
            left, items = 0, None
            if data:
                try:
                    archive = await asyncio.to_thread(_decode, data, limit)
                    items = []
                    for slot, record in enumerate(archive["records"]):
                        source = record.get("source") or archive["source"]
                        m = record.get("metadata", {})
                        if (source.get("kind") == "group" and source.get("queue") == lane
                                and source.get("group") == name and isinstance(m.get("type"), str)):
                            items.append((record["id"], m["type"], _time(m.get("scheduledAt")),
                                          _time(m.get("expiresAt")), record["payload"], [1], slot))
                except Exception as error:
                    # Retrying cannot repair a damaged page. Report it and restore the rest.
                    await q._report(_damaged(f"Skipped damaged archive page {page}", error))
                    items = None
            if items is not None:
                statuses = await restore_items(q, shard, lane, [name], items,
                                               dict(index=indexes[1], key=page, size=len(archive["records"])), front)
                for status in statuses or ():
                    if status == 1:
                        result["restored"] += 1
                    elif status == 2:
                        left += 1
            if left:
                result["pending"] += left
                offset += 1
            else:
                done.append(page)


class _Shard:
    """Save ready jobs older than the age limit for one logical shard."""

    def __init__(self, q, settings, shard):
        self.q, self.s, self.shard = q, settings, shard
        self.token = str(uuid4())
        self.prefix = f"{settings['namespace']}/{shard}/"
        self.held, self.epoch, self.started, self.seq = False, "", 0, 0
        self.table, self.objects, self.cursors, self.dues = {}, {}, {}, {}
        self.sources, self.names = {}, None
        self.discover = self.next_sweep = self.cleanups = self.renew_at = 0
        self.orphaned = False
        self.recovery = None

    def _run(self, op, indexes=(), bodies=(), **p):
        return self.q._local(self.shard, op, _params(shard=self.shard, **p), *bodies, indexes=indexes)

    async def renew(self, now=False):
        """A tick that finds nothing due sends no command. Renew the lease before it lapses."""
        if not self.held or self.recovery or (not now and _now() < self.renew_at):
            return True
        granted, marker = await self._lease()
        if granted and marker == self.epoch:
            self.renew_at = _now() + self.s["ttl"] // 3
        else:
            self._reset()
        return self.held

    async def step(self, sweep):
        if not self.held and not await self._acquire():
            return
        try:
            if not await self.renew():
                return
            if self.recovery:
                await self._recover()
            elif sweep or _now() >= self.next_sweep:
                await self._sweep()
            elif _now() >= self.discover:
                await self._scan()
            else:
                await self._probe()
        except BaseException:
            self.discover = 0
            raise

    async def release(self):
        if self.held:
            self._reset()
            await self._run("p:lease", token=self.token, release=True)

    def _reset(self):
        self.held, self.epoch = False, ""
        self.table = {}
        for state in (self.objects, self.cursors, self.dues, self.sources):
            state.clear()
        self.discover = 0
        self.names = self.recovery = None

    async def _lease(self, held=True, marks=None, **extra):
        marks = marks or {}
        granted, marker = await self._run("p:lease", _PROGRESS, map(bytes, marks.values()), token=self.token,
                                          ttl=self.s["ttl"], held=held, fields=[*marks], **extra)
        return granted == 1, marker.decode() if marker else False

    async def _acquire(self):
        granted, marker = await self._lease(held=False)
        if not granted:
            return False
        # A missing marker with saved objects means the shard lost its data.
        if not marker:
            keys = await _bounded(self.s["store"].list, self.prefix)
            if keys:
                self.held, self.recovery = True, keys
                return True
        return await self._begin(marker)

    async def _begin(self, expect, marks=None):
        """With marks, this ends a recovery. The shard must still hold everything that was restored."""
        epoch = _base36(_now()).rjust(9, "0") + os.urandom(3).hex()
        granted, marker = await self._lease(marks=marks, epoch=epoch, expect=expect)
        if not granted or marker != epoch:
            return False
        self.held, self.epoch, self.started, self.seq = True, epoch, _now(), 0
        self.renew_at = self.started + self.s["ttl"] // 3
        # Older epochs stay until this one has saved everything old enough.
        self.cleanups = 2 if expect or marks else 0
        self.next_sweep = self.started + self.s["sweep"]
        return True

    async def _recover(self):
        # A job's subscriptions can be saved in different objects. Find every copy before restoring any.
        ensured, plan, packed, separate, single = set(), _Plan(), [], [], None
        # Restoring reads an object again, unless all of them fit in memory.
        cached, size = {}, 0

        def decode(key, data):
            def run():
                return _object_items(_open_object(data, key, self.s.get("secret")), self.q._codec.limit)
            return asyncio.to_thread(run)

        async def load(key):
            return cached.get(key) or await _bounded(self.s["store"].get, key)

        marks = dict(zip(self.recovery, await self._run("p:progress", _PROGRESS, fields=self.recovery)))
        # Only an earlier version finishes one object before the others. Plan what it restored first.
        finished = {key for key, state in marks.items() if state == b"+"}
        left = [key for key in self.recovery if key not in finished]
        for key in [*sorted(finished), *left] if left else ():
            granted, _ = await self._lease()
            if not granted:
                return self._reset()
            data = await load(key)
            if not data:
                continue
            try:
                items = await decode(key, data)
            except Exception as error:
                # Retrying cannot repair a damaged object. Report it and restore the rest.
                await self.q._report(_damaged(f"Skipped damaged persistence object {key}", error))
                continue
            plan.add(key, items, key in finished)
            if key in finished:
                continue
            marks[key] = bytearray(marks[key].ljust(max(2, (plan.sizes[key] + 7) // 8), b"\0"))
            # A planned job can reach subscriptions listed only in a later object.
            await _ensure(self.q, items[0], ensured)
            size += len(data)
            if len(self.recovery) == 1:
                # No other subscription copy can change this object's plan.
                single = items
            elif size <= _CACHE_BYTES:
                cached[key] = data
            else:
                cached.clear()
            if items[2]:
                packed.append(key)
            if items[1]:
                separate.append(key)
        for restore, keys, part in (_restore_packs, packed, 2), (_restore_jobs, separate, 1):
            for key in keys:
                granted, _ = await self._lease()
                if not granted:
                    return self._reset()
                items = single
                if not items:
                    data = await load(key)
                    # Its jobs were planned from this object. Without it, their other copies need a new plan.
                    if not data:
                        return self._reset()
                    items = await decode(key, data)
                page = dict(index=_PROGRESS[0], key=key, size=plan.sizes[key], recover=self.token, marks=marks)
                await restore(self.q, self.shard, page, items[part], plan)
        # Finish every object at once. A job can have copies in several, and each needs the mark of the one restored.
        self.recovery = None
        if not await self._begin(False, marks):
            self._reset()

    def _schedule(self, dues):
        for i in range(0, len(dues), 2):
            if dues[i + 1]:
                self.dues[dues[i]] = int(dues[i + 1]) + self.s["age"]
            else:
                self.dues.pop(dues[i], None)

    async def _page(self, draft, **params):
        reply = await self._run("p:scan", token=self.token, epoch=self.epoch, age=self.s["age"], ttl=self.s["ttl"],
                                entries=1024, bytes=_OBJECT_BYTES - draft.bytes, **params)
        if reply[0] == -1:
            self._reset()
            return _LOST
        self.renew_at = _now() + self.s["ttl"] // 3
        after, members, lines, packs, dues = reply
        await draft.add(members, lines, packs, dues, lambda keys: self._run("p:bodies", keys=keys))
        return after

    async def _probe(self):
        """Read only the subscriptions whose next member has turned old."""
        now = _now()
        bases = [base.decode("latin-1") for base, at in self.dues.items() if at <= now]
        draft, i = _Draft(), 0
        while i < len(bases):
            batch = []
            for b in bases[i:i + 256]:
                cursor = draft.cursors.get(b) or self.cursors.get(b)
                batch.append([_wire(b), cursor and _wire(cursor) or False])
            done = await self._page(draft, bases=batch, read=True, limit=4096)
            if done is _LOST:
                return
            i += done
            if draft.bytes >= _OBJECT_BYTES:
                await self._flush(draft, self.table)
                draft = _Draft()
        await self._flush(draft, self.table)

    async def _scan(self):
        """Visit every subscription with ready jobs and save members that became old since its cursor."""
        started = _now()
        ordered = sorted(self.cursors)
        position, at = "", 0
        draft = _Draft()
        while True:
            stop = min(len(ordered), at + 512)
            reply = await self._page(draft, read=True,
                                     cursors={_wire(b): _wire(self.cursors[b]) for b in ordered[at:stop]},
                                     upto=_wire(ordered[stop - 1]) if stop < len(ordered) else None, limit=4096, steps=1024,
                                     **{"from": _wire(position)})
            if reply is _LOST:
                return
            if draft.bytes >= _OBJECT_BYTES:
                await self._flush(draft, self.table)
                draft = _Draft()
            if reply is None:
                break
            # No progress means every base up to the window's end is empty. Move the window.
            after = reply.decode("latin-1")
            if after == position:
                at = stop
                continue
            position = after
            match = _BASE.match(position)
            key = position if position.endswith("~") or not match else match.group(0)
            while at < len(ordered) and ordered[at] < key:
                at += 1
        await self._flush(draft, self.table)
        self.discover = started + self.s["age"]

    async def _flush(self, draft, table, live=None):
        """Write one object, then record its members. A failed write leaves cursors and dues unchanged."""
        n = _NONE
        if draft.entries or draft.frames:
            sources = await self._resolve(draft.gids)
            self.seq += 1
            key = f"{self.prefix}{self.epoch}/{self.seq:010d}"
            try:
                body = _seal_object(_encode(self.shard, sources, draft), key, self.s.get("secret"))
                await _bounded(self.s["store"].put, key, body)
            except BaseException:
                self.orphaned = True
                raise
            n = self.seq
            self.objects[n] = key
            if live is not None:
                live.add(n)
        for mark in draft.marks:
            table[mark] = n
        if table is self.table:
            self.cursors.update(draft.cursors)
            self._schedule(draft.dues)

    async def _resolve(self, gids):
        missing = [gid for gid in gids if gid not in self.sources]
        if missing:
            rows = await self._run("p:sources", gids=missing)
            for gid, (raw, filters) in zip(missing, rows, strict=True):
                row = orjson.loads(raw) if raw else None
                lane = row.get("lane") if row else None
                if row and lane is None:
                    # Subscriptions created before lanes were stored in their rows.
                    if self.names is None or gid not in self.names:
                        await self._load_names()
                    lane = self.names.get(gid, (None,))[0]
                self.sources[gid] = ([lane, row["name"], raw.decode(), filters.decode() if filters else False]
                                     if row and lane is not None and row.get("name") else None)
        return [self.sources[gid] for gid in gids]

    async def _load_names(self):
        names, cursor = {}, "0"
        while True:
            cursor, flat = await self._run("p:names", cursor=cursor)
            cursor = cursor.decode()
            for i in range(0, len(flat), 2):
                field = flat[i].decode()
                split = field.index(":", 2)
                names[flat[i + 1].decode()] = (field[2:split], field[split + 1:])
            if cursor == "0":
                break
        self.names = names

    async def _sweep(self):
        """Reconcile every old member: save stragglers, then delete objects with no live member."""
        started = _now()
        table, cursors, live, stray, position, draft = {}, {}, set(), [], "", _Draft()
        while True:
            reply = await self._run("p:scan", token=self.token, epoch=self.epoch, age=self.s["age"], ttl=self.s["ttl"],
                                    limit=8192, steps=2048, entries=1, **{"from": _wire(position)})
            if reply[0] == -1:
                return self._reset()
            after, members, _, _, dues = reply
            self._schedule(dues)
            for member in members.split(b"\n") if members else ():
                mark = hash(member)
                n = self.table.get(mark)
                if n is not None:
                    table[mark] = n
                    live.add(n)
                else:
                    stray.append(member.decode())
                cursors[_base(member).decode("latin-1")] = member.decode("latin-1")
            if len(stray) >= 1024 or after is None:
                # Strays share objects up to the size limit.
                while stray:
                    read = len(draft.marks)
                    if await self._page(draft, members=stray[:4096]) is _LOST:
                        return
                    stray = stray[len(draft.marks) - read:]
                    if draft.bytes >= _OBJECT_BYTES:
                        await self._flush(draft, table, live)
                        draft = _Draft()
            if after is None:
                break
            position = after.decode("latin-1")
        await self._flush(draft, table, live)
        self.table, self.cursors = table, cursors
        self.discover = started + self.s["age"]
        # A delete that keeps failing must not force a full sweep on every tick.
        self.next_sweep = _now() + max(self.s["sweep"], 10 * (_now() - started))
        dead = [n for n in self.objects if n not in live]
        # This sweep may have moved their jobs to newer objects. A recovery that began meanwhile does not know those.
        if dead and not await self.renew(now=True):
            return
        # A failed delete keeps the rest listed, so the next sweep retries them.
        await self._remove([self.objects[n] for n in dead])
        for n in dead:
            del self.objects[n]
        aged = self.cleanups > 0 and started >= self.started + self.s["age"]
        if aged or self.orphaned:
            # Keys listed while this epoch still holds the marker cannot belong to a later epoch.
            keys = await _bounded(self.s["store"].list, self.prefix)
            if not await self.renew(now=True):
                return
            mine, own = set(self.objects.values()), f"{self.prefix}{self.epoch}/"
            # Older epochs go only after this one has saved every job they hold.
            await self._remove([k for k in keys if k not in mine and (aged or k.startswith(own))])
            self.orphaned = False
            if aged:
                self.cleanups -= 1
                if not self.cleanups:
                    await self._run("p:progress", _PROGRESS, epoch=self.epoch, clear=True)
        self.sources.clear()
        self.names = None

    async def _remove(self, keys):
        store = self.s["store"]
        # Respect custom delete hooks and clients supporting only single-key deletes.
        if (len(keys) > 1 and isinstance(store, S3PersistenceStore)
                and getattr(store.delete, "__func__", None) is S3PersistenceStore.delete):
            for i in range(0, len(keys), 1000):
                batch = keys[i:i + 1000]
                if len(batch) == 1 or not await _bounded(store._delete_many, batch, timeout=30):
                    keys = keys[i:]
                    break
            else:
                return
        for i in range(0, len(keys), 16):
            await asyncio.gather(*(_bounded(store.delete, key, timeout=30) for key in keys[i:i + 16]))


class Persistence:
    def __init__(self, q, settings):
        self.q, self.s = q, settings
        self.shards = {}
        self.lock = asyncio.Lock()

    async def run_pass(self, sweep=False):
        """One pass over the assigned shards. Passes never overlap, and a pass after close releases every lease."""
        async with self.lock:
            assigned = set(() if self.q._stop.is_set() else self.q._active())
            errors = []
            for shard in [s for s in self.shards if s not in assigned]:
                try:
                    await self.shards.pop(shard).release()
                except Exception as error:
                    errors.append(error)
            # A long step on one shard must not let the others lapse.
            for shard in sorted(assigned):
                if shard in self.shards:
                    try:
                        await self.shards[shard].renew()
                    except Exception as error:
                        errors.append(error)
            for shard in sorted(assigned):
                persister = self.shards.get(shard) or self.shards.setdefault(shard, _Shard(self.q, self.s, shard))
                try:
                    await persister.step(sweep)
                except Exception as error:
                    errors.append(error)
            if len(errors) == 1:
                raise errors[0]
            if errors:
                raise RuntimeError(f"Persistence failed on {len(errors)} shards") from errors[0]

    async def run(self):
        stop = self.q._stop
        while not stop.is_set():
            started = _now()
            await self.q._safe(self.run_pass)
            try:
                await asyncio.wait_for(stop.wait(), max(0, self.s["interval"] - (_now() - started)) / 1000)
            except asyncio.TimeoutError:
                pass
        await self.q._safe(self.run_pass)
