"""Compact zero-grace queues with ordinary-claim fallback."""
from __future__ import annotations

import asyncio
from base64 import urlsafe_b64encode
from uuid import uuid4

import orjson

from . import Event, _digest, _ttl, _uuid
from ._codec import Delivery
from ._pages import event_dict
from ._protocol import flag, lane_id, name
from ._router import _eval


class Single:
    async def _compact(self, i, file, route, first, second, body):
        node = self._nodes[i]
        keys = node.events[-2:]
        if self._sharded:
            return await _eval(node.client, file, (*keys, node.control[4]), route, first, second, body, self._layout)
        return await _eval(node.client, file, keys, route, first, second, body)

    async def publish_event(self, lane, event, *, ttl_ms=None):
        if self._auto:
            return await super().publish_event(lane, event, ttl_ms=ttl_ms)
        if self._closing:
            raise RuntimeError("Queue closing")
        if type(event) is not Event:
            raise TypeError("Expected an Event")
        size = len(event.payload)
        if self._count >= self._max_pending or self._bytes + size > self._max_bytes:
            raise BufferError("Await outstanding publishes before adding more")
        done = asyncio.get_running_loop().create_future()
        self._publications.add(done)
        self._count += 1
        self._bytes += size
        try:
            async with self._writers:
                if not self._fast or self._grace:
                    route = lane_id(lane)
                    accepted = bool((await self._publish(route, (event,), _ttl(ttl_ms)))[0])
                else:
                    accepted = await self._offer(lane, event, ttl_ms)
                    route = str(lane)
                if accepted and self._width > 1:
                    self._claim_hint = (route, event.scheduled_at_ms is not None, self._event_shard(event))
                return accepted
        finally:
            self._count -= 1
            self._bytes -= size
            self._publications.discard(done)
            done.set_result(None)

    async def _offer(self, lane, event, ttl_ms):
        await self.start()
        key, ttl = lane_id(lane), _ttl(ttl_ms)
        at, kind, uid = event.scheduled_at_ms, event.type, event.event_id
        scheduled = at is not None
        wire = self._codec.encode(event.payload)
        if (len(wire) <= 4096 and (not scheduled or 10**12 <= at < 9 * 10**12) and ttl < 10**12):
            args = [key, kind, scheduled, ttl]
            if self._fanout:
                args.append(self._fanout)
            route = (b"S" if scheduled else b"I") + orjson.dumps(args)
            signature = urlsafe_b64encode(_digest(f"{key}|{kind}|".encode(), event))[:-1]
            header = str(at).encode() if scheduled else b""
            row = b"".join((header, uid.encode(), b"0" if wire is event.payload else b"1",
                            bytes([len(kind)]), kind.encode(), wire))
            i = self._owner(uid)
            answer = await self._compact(i, "offer.lua", route, uid, signature, row)
            if answer == -1 and await self._local(i, "e:prime", dict(route=route.decode(), at=at or False)) == 1:
                answer = await self._compact(i, "offer.lua", route, uid, signature, row)
            if answer >= 0:
                return bool(answer)
            if answer not in (-1, -2):
                raise RuntimeError("Invalid offer response")
        return bool((await super()._publish(key, (event,), ttl))[0])

    def _decode_single(self, row, seed, scheduled):
        if len(row) < 87 or row[84] not in (48, 49) or not 1 <= row[85] <= 128 or len(row) < 86 + row[85]:
            raise ValueError("Invalid single delivery")
        end = 86 + row[85]
        at, ttl = int(row[35:48]), int(row[13:26])
        return Delivery(row[48:84].decode(), row[86:end].decode(), self._codec.decode(row[end:], row[84] == 49),
                        at if scheduled else None, at + ttl if ttl else None, 1, seed, int(row[:13]) + int(row[26:35]))

    async def _single(self, lane, group, previous, scheduled, worker, joint=False):
        await self.start()
        groups = self._fanout if joint else (name(group),)
        key = lane_id(lane)
        route = ("!" if joint else "") + key + ("|1|" if flag(scheduled) else "|0|") + "\n".join(groups)
        file = "fanout.lua" if joint else "turn.lua"
        who = name(worker) if worker is not None else ""
        token = previous or ""
        preferred = self._hinted_shard(key, scheduled) if not (joint or token) else None
        active = self._cycle(preferred=preferred)
        ack = False
        if token:
            if len(token) != 36 * len(groups):
                raise ValueError("Invalid previous receipt")
            token = "".join(_uuid(token[k:k+36]) for k in range(0, len(token), 36))
            owner = self._receipt(token)
            if owner not in active:
                if not joint:
                    return False, None, True
                row = await self._local(owner, "e:fanout", dict(lane=lane_id(lane), groups=groups,
                                        scheduled=scheduled, who=route, previous=token, force=True))
                return row == 1, None, True
            active = (owner, *(i for i in active if i != owner))
        for i in active:
            if self._worker and i not in self._active():
                break
            receipts = [f"{i:02x}" + str(uuid4())[2:] for _ in groups]
            seed = "".join(receipts)
            row = await self._compact(i, file, route, token, seed, who)
            if row == -3:
                if await self._local(i, "e:renew", {}) == 1 and i in self._active():
                    row = await self._compact(i, file, route, token, seed, who)
                if row == -3:
                    row = -1
            if isinstance(row, bytes):
                return bool(token) or ack, self._decode_single(row, seed, scheduled), False
            if row in (-1, -4):
                if not joint:
                    return ack, None, True
                params = dict(lane=lane_id(lane), groups=groups, who=route, scheduled=scheduled, force=row == -4)
                if token:
                    params["previous"] = token
                row = await self._local(i, "e:fanout", params)
            if row == -2:
                return ack, None, joint
            if row in (1, -4):
                return ack or row == 1, None, True
            if row != 0:
                raise RuntimeError("Unexpected single delivery response")
            ack = ack or bool(token)
            token = ""
        return ack, None, False

    async def turn_event(self, lane, group, previous=None, *, scheduled=False, worker=None):
        ack = False
        if self._fast:
            ack, row, fallback = await self._single(lane, group, previous, scheduled, worker)
            if not fallback:
                return dict(acknowledged=ack, event=event_dict(row) if row else None)
        if previous is not None and not ack:
            ack = await self.ack_event(lane, group, previous)
            if not ack:
                return dict(acknowledged=False, event=None)
        rows = await self.consume_events(lane, group, 1, scheduled=scheduled, worker=worker)
        return dict(acknowledged=ack, event=event_dict(rows[0]) if rows else None)

    async def turn_fanout(self, lane, previous=None, *, scheduled=False, worker=None):
        if not self._fanout:
            raise ValueError("Set fanout_groups first")
        if not previous and self._auto and self._pack or previous and previous[14:15] == "8":
            return await super().turn_fanout(lane, previous, scheduled=scheduled, worker=worker)
        ack, row, fallback = await self._single(lane, None, previous, scheduled, worker, True)
        event = event_dict(row) if row else None
        if row:
            event["receipts"] = [row.receipt[i:i+36] for i in range(0, len(row.receipt), 36)]
        return dict(acknowledged=ack, event=event, fallback=fallback)
