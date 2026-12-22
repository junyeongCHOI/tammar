"""Text, binary and block queue operations."""
from __future__ import annotations

import asyncio
from base64 import b64encode
from datetime import datetime, timezone
from hashlib import sha256
from uuid import uuid4

import orjson

from . import _isolate, _resolve, _uuid, _MAX_TIME
from ._codec import MAX_BYTES
from ._pages import Handle
from ._protocol import number, lane_id, flag
from ._router import _seeds, scatter
from ._workers import _call, _reason as _error_text, _settled

_TIMEOUT = 900000


def milliseconds(value):
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise ValueError("Expected timezone-aware datetime")
        dt = value - datetime(1970, 1, 1, tzinfo=timezone.utc)
        value = (dt.days * 86400 + dt.seconds) * 1000 + dt.microseconds // 1000
    return number(value, -_MAX_TIME, _MAX_TIME)


def _shard(uid):
    return sha256(bytes.fromhex(_uuid(uid).replace("-", ""))).digest()[0] & 15


def _ticket(kind, uid, token):
    return dict(d=f"{kind}:{_uuid(uid)}", r=_uuid(token))


def _reason(s):
    if not s.strip() or "\0" in s:
        raise ValueError("Invalid failure reason")
    return s[:1024]


class Legacy:
    async def shard_for(self, uid):
        return _shard(uid)

    async def _put(self, lane, mode, ids, bodies, dates, ttl):
        await self.start()
        lane = lane_id(lane)
        n = number(len(bodies), 1, 10000 if mode == "t" else 1000)
        fixed = mode == "b"
        if len(ids) != (1 if fixed else n):
            raise ValueError("Mismatched ID and payload counts")
        if isinstance(dates, (list, tuple)):
            if len(dates) != n:
                raise ValueError("Mismatched schedule length")
            dates = list(map(milliseconds, dates))
        else:
            dates = [None if dates is None else milliseconds(dates)] * n
        params = dict(lane=lane, grace=self._grace)
        if ttl is not None:
            params["ttl"] = number(ttl, 1, _MAX_TIME)
        rows, encoded, parts, blocks = [], [], {}, {}
        size = 0
        for i, body in enumerate(bodies):
            if mode == "t":
                if "\0" in body:
                    raise ValueError("Invalid text")
                body = body.encode()
            size += len(body)
            if not isinstance(body, bytes) or len(body) > MAX_BYTES or size > self._max_bytes:
                raise ValueError("Invalid message length")
            uid = _uuid(ids[0 if fixed else i])
            at = dates[i]
            kind = mode if at is None else mode.upper()
            digest = sha256(orjson.dumps([lane, kind, at]))
            digest.update(body)
            row = dict(d=mode + ":" + uid, sig=b64encode(digest.digest()).decode(), m=kind)
            if at is not None:
                row["at"] = at
            if not fixed:
                row["id"] = uid
            if fixed or mode == "u":
                if at not in blocks:
                    blocks[at] = uid if fixed else str(uuid4())
                row["b"] = blocks[at]
            row["s"] = _shard(row.get("b", uid))
            wire = self._codec.encode_text(body) if mode == "t" else self._codec.encode(body)
            if wire is not body:
                row["enc"] = True
            encoded.append(wire)
            rows.append(row)
            parts.setdefault(self._owner(uid), []).append(i)
        if fixed:
            rows[0]["sig"] = b64encode(sha256("".join(r["sig"] for r in rows).encode()).digest()).decode()
            params["fixed"] = rows[0]
            rows = [{"enc": True} if r.get("enc") else {} for r in rows]
        if len(parts) == 1:
            return await self._local(next(iter(parts)), "l:put", dict(params, rows=rows), *encoded)
        grouped = {i:dict(params, rows=[rows[j] for j in positions]) for i, positions in parts.items()}
        await scatter(self._local(i, "l:put", dict(grouped[i], validateOnly=True)) for i in parts)
        masks = await scatter(self._local(i, "l:put", grouped[i], *(encoded[j] for j in pos))
                              for i, pos in parts.items())
        out = [0] * n
        for positions, mask in zip(parts.values(), masks):
            for j, val in zip(positions, mask, strict=True):
                out[j] = val
        return out

    async def _one(self, lane, mode, uid, payload, at, ttl):
        if not self._auto:
            return bool((await self._put(lane, mode, [uid], [payload], at, ttl))[0])
        key = lane, mode, at, ttl
        chan = self._legacy_writes.get(key)
        if chan is None:
            chan = BufferedLane(self, lane, at, mode=mode, ttl_ms=ttl, max_items=self._items,
                                max_wait_ms=self._wait * 1000, automatic=True)
            self._legacy_writes[key] = chan
        try:
            return await chan.enqueue(uid, payload)
        finally:
            if not chan.pending:
                self._legacy_writes.pop(key, None)

    async def put_one(self, lane, uid, payload, at=None, ttl_ms=None):
        return await self._one(lane, "o", uid, payload, at, ttl_ms)

    async def enqueue(self, lane, event_id, payload, ttl_ms=None):
        return await self._one(lane, "t", event_id, payload, None, ttl_ms)

    async def enqueue_batch(self, lane, ids, payloads, ttl_ms=None):
        return sum(await self._put(lane, "t", ids, payloads, None, ttl_ms))

    async def enqueue_buffered(self, lane, ids, payloads, ttl_ms=None):
        return sum(await self._put(lane, "u", ids, payloads, None, ttl_ms))

    async def enqueue_block(self, lane, uid, payloads, ttl_ms=None):
        return bool((await self._put(lane, "b", [uid], payloads, None, ttl_ms))[0])

    async def send_at(self, lane, uid, payload, at, ttl_ms=None):
        return await self._one(lane, "u", uid, payload, milliseconds(at), ttl_ms)

    async def send_at_batch(self, lane, ids, payloads, at, ttl_ms=None):
        if at is None:
            raise ValueError("Expected delivery time")
        return sum(await self._put(lane, "u", ids, payloads, at, ttl_ms))

    async def send_at_block(self, lane, uid, payloads, at, ttl_ms=None):
        return bool((await self._put(lane, "b", [uid], payloads, milliseconds(at), ttl_ms))[0])

    def _decode_job(self, job, wire):
        if job["m"] == "t":
            return (self._codec.decode_text(wire) if job.get("enc") else wire).decode()
        return self._codec.decode(wire, job.get("enc"))

    async def _get(self, lane, mode, limit, timeout, shard=None, previous=None, timed=False):
        await self.start()
        p = dict(lane=lane_id(lane), m=mode, scheduled=mode.isupper(), decode=True, leaseClock=timed,
                 limit=number(limit, 1, 10000 if mode == "t" else 1000), timeout=number(timeout, 1, _MAX_TIME))
        if shard is not None:
            p["shard"] = number(shard, 0, 15)
        candidates = self._cycle()
        if previous is not None:
            if mode.lower() in ("t", "o"):
                try:
                    p["prev"] = _ticket(mode.lower(), previous["eventId"], previous["receipt"])
                except (KeyError, TypeError) as exc:
                    raise ValueError("Expected a previous event ID and receipt") from exc
            else:
                if not isinstance(previous, Handle):
                    raise ValueError("Expected a queue handle")
                p["prev"] = previous.ticket(self._handle_owner, "block")
            owner = self._receipt(p["prev"]["r"])
            if owner not in candidates:
                p["limit"] = 0
                candidates = (owner,)
            else:
                candidates = (owner, *(i for i in candidates if i != owner))
        ok = False
        for i in candidates:
            p["tokens"] = _seeds(i, limit if mode == "t" else 1)
            started = asyncio.get_running_loop().time()
            ack, rows, *clock = await self._local(i, "l:get", p)
            if p.pop("prev", None):
                if not ack:
                    return False, [], None
                ok = True
                if isinstance(previous, Handle):
                    previous.drop()
            if rows:
                return ok, [(orjson.loads(m), data) for m, data in rows], started - clock[0] / 1000 if clock else None
        return ok, [], None

    def _message(self, job, wire):
        out = dict(receipt=job["r"], expiresAt=job.get("exp"), ackDueAt=job["due"],
                   eventId=job["id"], payload=self._decode_job(job, wire))
        if job["m"] != "t":
            out["scheduledAt"] = job.get("at")
        return out

    def _block(self, rows):
        if not rows:
            return None
        job = rows[0][0]
        ticket = dict(b=job["b"], i=job["i"], r=job["r"])
        return Handle(self._handle_owner, "block", ticket, blockId=job["b"], first=job["i"], receipt=job["r"],
                      shard=job["s"], scheduledAt=job.get("at"), expiresAt=job.get("exp"), ackDueAt=job["due"],
                      count=len(rows), eventIds=[j.get("id") for j, _ in rows],
                      payloads=[self._decode_job(j, wire) for j, wire in rows])

    async def turn_one(self, lane, shard, scheduled, previous=None, timeout_ms=_TIMEOUT):
        ack, rows, _ = await self._get(lane, "O" if flag(scheduled) else "o", 1, timeout_ms, shard, previous)
        return dict(acknowledged=ack, message=self._message(*rows[0]) if rows else None)

    async def turn(self, lane, previous=None, timeout_ms=_TIMEOUT):
        return await self._turn_text(lane, previous, timeout_ms, None)

    async def turn_shard(self, lane, shard, previous=None, timeout_ms=_TIMEOUT):
        return await self._turn_text(lane, previous, timeout_ms, number(shard, 0, 15))

    async def _turn_text(self, lane, previous, timeout, shard):
        ack, rows, _ = await self._get(lane, "t", 1, timeout, shard, previous)
        return dict(acknowledged=ack, message=self._message(*rows[0]) if rows else None)

    async def consume(self, lane, timeout_ms=_TIMEOUT):
        return (await self.turn(lane, None, timeout_ms))["message"]

    async def consume_batch(self, lane, limit, timeout_ms=_TIMEOUT):
        _, rows, _ = await self._get(lane, "t", limit, timeout_ms)
        return [self._message(*r) for r in rows]

    async def turn_block_shard(self, lane, shard, previous=None, options=None, **kwargs):
        opts = dict(options or {}, **kwargs)
        mode = "u" if flag(opts.get("buffered", True)) else "b"
        if flag(opts.get("scheduled", False)):
            mode = mode.upper()
        timeout = opts.get("timeoutMs", opts.get("timeout_ms", _TIMEOUT))
        ack, rows, _ = await self._get(lane, mode, opts.get("limit", 1), timeout, number(shard, 0, 15), previous)
        return dict(acknowledged=ack, group=self._block(rows))

    async def consume_block(self, lane, limit=1000, timeout_ms=_TIMEOUT):
        return self._block((await self._get(lane, "b", limit, timeout_ms))[1])

    async def turn_scheduled(self, lane, previous=None, limit=None, timeout_ms=_TIMEOUT, buffered=True, shard=None):
        if limit is None:
            limit = 1 if self._fast else 1000
        ack, rows, _ = await self._get(lane, "U" if flag(buffered) else "B", limit, timeout_ms, shard, previous)
        return dict(acknowledged=ack, group=self._block(rows))

    async def consume_scheduled(self, lane, limit=None, timeout_ms=_TIMEOUT, buffered=True, shard=None):
        return (await self.turn_scheduled(lane, None, limit, timeout_ms, buffered, shard))["group"]

    async def schedule_wait_ms(self, lane, buffered=True, shard=None, max_poll_ms=200):
        await self.start()
        p = dict(lane=lane_id(lane), m="U" if flag(buffered) else "B", scheduled=True,
                 limit=number(max_poll_ms, 1, 1000))
        if shard is not None:
            p["shard"] = number(shard, 0, 15)
        return min(await scatter(self._local(i, "l:wait", p) for i in self._active()), default=max_poll_ms)

    async def wait_scheduled(self, lane, *, max_poll_ms=200, buffered=True, shard=None, **options):
        number(max_poll_ms, 1, 1000)
        while not self._stop.is_set():
            block = await self.consume_scheduled(lane, buffered=buffered, shard=shard, **options)
            if block:
                return block
            delay = await self.schedule_wait_ms(lane, buffered, shard, max_poll_ms)
            try:
                await asyncio.wait_for(self._stop.wait(), max(1, delay) / 1000)
            except asyncio.TimeoutError:
                pass
        return None

    async def _settle_legacy(self, rows, error=None):
        await self.start()
        p = dict(rows=rows)
        if error is not None:
            p["reason"] = _reason(error)
        return await self._settle("l:settle", p, lambda item: self._receipt(item["r"]), "rows")

    async def ack(self, uid, receipt):
        return bool(await self._settle_legacy([_ticket("t", uid, receipt)]))

    async def ack_one(self, uid, receipt):
        return bool(await self._settle_legacy([_ticket("o", uid, receipt)]))

    async def fail(self, uid, receipt, error):
        return bool(await self._settle_legacy([_ticket("t", uid, receipt)], error))

    async def fail_one(self, uid, receipt, error):
        return bool(await self._settle_legacy([_ticket("o", uid, receipt)], error))

    async def ack_batch(self, ids, receipts):
        number(len(ids), 1, 10000)
        unique = {}
        for uid, token in zip(ids, receipts, strict=True):
            row = _ticket("t", uid, token)
            if unique.setdefault(row["d"], row) != row:
                raise ValueError("Conflicting receipts")
        return await self._settle_legacy(list(unique.values()))

    async def _settle_block(self, block, index=None, error=None, failures=None):
        if not isinstance(block, Handle):
            raise ValueError("Expected a queue handle")
        await self.start()
        token = block.ticket(self._handle_owner, "block")
        p = dict(block=token)
        if index is not None:
            p["block"] = dict(token, index=number(index, 0, block["count"] - 1))
        if error is not None:
            p["reason"] = _reason(error)
        if failures:
            p["failed"] = failures
        ok = await self._local(self._receipt(token["r"]), "l:settle", p)
        if index is None:
            block.drop()
        return bool(ok)

    async def ack_block(self, block):
        return await self._settle_block(block)

    async def ack_item(self, block, index):
        return await self._settle_block(block, index)

    async def fail_item(self, block, index, error):
        return await self._settle_block(block, index, error)

    async def maintain_legacy(self, limit=1000):
        return await self._run("l:tick", dict(limit=number(limit, 1, 5000)))

    async def legacy_dead_letters(self, lane, limit=100):
        await self.start()
        p = dict(lane=lane_id(lane), limit=number(limit, 1, 1000))
        rows = []
        # Keep only the earliest requested keys as each shard is merged.
        for i in self._all:
            page = await self._local(i, "l:dead", p)
            rows.extend((key, i, raw, wire) for key, raw, wire in page)
            rows.sort()
            del rows[limit:]
        output = []
        for key, i, raw, wire in rows[:limit]:
            job = orjson.loads(raw)
            output.append(dict(id=(f"{i}:" if self._sharded else "") + key.decode(),
                eventId=job.get("id"), blockId=job.get("b"), index=job.get("i"), reason=job["reason"],
                error=job.get("err"), payload=None if job["reason"] == "expired" else self._decode_job(job, wire),
                scheduledAt=job.get("at"), expiresAt=job.get("exp"), ackDueAt=job.get("due"), failedAt=job["failed"]))
        return output

    async def discard_legacy(self, lane, uid):
        await self.start()
        i = 0
        if self._sharded:
            first, _, uid = uid.partition(":")
            if not uid or not first.isdigit() or int(first) >= self._width:
                return False
            i = int(first)
        return bool(await self._local(i, "l:discard", dict(lane=lane_id(lane), key=uid)))

    async def buffered(self, lane, **options):
        return BufferedLane(self, lane, None, **options)

    async def buffered_at(self, lane, at, **options):
        return BufferedLane(self, lane, milliseconds(at), **options)


class BufferedLane:
    def __init__(self, queue, lane, at, *, ttl_ms=None, max_items=256, max_wait_ms=2, max_pending=None,
                 max_pending_bytes=64 << 20, timeout_ms=_TIMEOUT, mode="u", automatic=False):
        lane_id(lane)
        self.q, self.lane, self.at, self.mode = queue, lane, at, mode
        self.ttl = None if ttl_ms is None else number(ttl_ms, 1, _MAX_TIME)
        self.timeout = number(timeout_ms, 1, _MAX_TIME)
        self.limit = number(max_items, 1, 1000)
        self.wait = number(int(max_wait_ms), 0 if automatic else 1, 2147483647) / 1000
        self.max_count = number(max_pending if max_pending is not None else max_items * 4, max_items, 2**53 - 1)
        self.max_bytes = number(max_pending_bytes, 1, 2**53 - 1)
        self.pending = self.size = 0
        self._tasks, self._batch = set(), []
        self._timer = None
        self._closed = False
        self._lock = asyncio.Lock()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        await self.aclose()

    async def enqueue(self, event_id, payload):
        if self._closed or self.q._closing:
            raise RuntimeError("Channel closed")
        uid = _uuid(event_id)
        if not isinstance(payload, str if self.mode == "t" else bytes):
            raise TypeError("Invalid payload")
        size = len(payload.encode()) if self.mode == "t" else len(payload)
        if (self.pending >= self.max_count or self.size + size > self.max_bytes
                or self.q._count >= self.q._max_pending or self.q._bytes + size > self.q._max_bytes):
            raise BufferError("Buffered channel full")
        self.q._count += 1
        self.q._bytes += size
        self.pending += 1
        self.size += size
        self.q._channels.add(self)
        loop = asyncio.get_running_loop()
        done = loop.create_future()
        self._batch.append((uid, payload, done, size))
        if len(self._batch) >= self.limit:
            self._dispatch()
        elif self._timer is None:
            self._timer = loop.call_later(self.wait, self._dispatch)
        return await done

    def _dispatch(self):
        if self._timer:
            self._timer.cancel()
            self._timer = None
        if self._batch:
            batch, self._batch = self._batch, []
            task = asyncio.create_task(self._send(batch))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _send(self, batch):
        size = sum(item[3] for item in batch)

        async def send(rows):
            ids, bodies = [row[0] for row in rows], [row[1] for row in rows]
            results = await self.q._put(self.lane, self.mode, ids, bodies, self.at, self.ttl)
            if len(results) != len(rows):
                raise RuntimeError("Invalid publish reply length")
            return results

        try:
            _resolve([item[2] for item in batch], await _isolate(send, batch))
        finally:
            self.q._count -= len(batch)
            self.q._bytes -= size
            self.pending -= len(batch)
            self.size -= size
            if not self.pending:
                self.q._channels.discard(self)
                key = self.lane, self.mode, self.at, self.ttl
                if self.q._legacy_writes.get(key) is self:
                    self.q._legacy_writes.pop(key)

    async def flush(self):
        self._dispatch()
        if self._tasks:
            await asyncio.gather(*self._tasks.copy())

    async def process(self, handler):
        if self._closed or self._lock.locked() or not callable(handler):
            raise RuntimeError("Expected an idle buffered lane and handler")
        async with self._lock:
            return await self.q._track(self._process(handler))

    async def _process(self, handler):
        _, rows, clock = await self.q._get(self.lane, "U" if self.at is not None else "u",
                                          self.limit, self.timeout, timed=True)
        if not rows:
            return 0
        block = self.q._block(rows)
        failures, first = [], None
        loop = asyncio.get_running_loop()

        def settle(count):
            reasons = dict(failures)
            return _settled(scatter(self.q._settle_block(block, k, reasons.get(k)) for k in range(count)))

        for index, (uid, body) in enumerate(zip(block["eventIds"], block["payloads"])):
            if loop.time() >= clock + block["ackDueAt"] / 1000:
                await settle(index)
                raise TimeoutError("Buffered delivery lease expired")
            try:
                await _call(handler, uid, body)
            except asyncio.CancelledError:
                await settle(index)
                raise
            except Exception as error:
                first = first or error
                failures.append([index, _error_text(error, "Handler failed")])
        if not await _settled(self.q._settle_block(block, failures=failures)):
            raise RuntimeError("Buffered settlement rejected")
        if first:
            raise RuntimeError("Buffered processing failed") from first
        return block["count"]

    async def aclose(self):
        self._closed = True
        async with self._lock:
            await self.flush()
