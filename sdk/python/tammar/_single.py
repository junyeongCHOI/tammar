"""Compact zero-grace queues with ordinary-claim fallback."""
from __future__ import annotations

import asyncio
from base64 import urlsafe_b64encode
from time import monotonic

import orjson

from . import Event, _digest, _required_groups, _ttl, _uuid
from ._codec import Delivery
from ._pages import event_dict
from ._probes import rounds
from ._protocol import flag, lane_id, name
from ._router import _eval, _seed, _seeds


class Single:
    _offer_header = None

    async def _compact(self, i, file, route, first, second, body):
        async with self._inflight:
            if self._worker and file != "offer.lua" and i not in self._active():
                # The lease expired in the connection queue. Fall back to settlement only.
                return -1
            node = self._nodes[i]
            if self._sharded:
                return await _eval(node.client, file, node.compact, route, first, second, body, self._layout)
            return await _eval(node.client, file, node.compact, route, first, second, body)

    async def publish_event(self, lane, event, *, ttl_ms=None, required_groups=None):
        if self._auto:
            return await super().publish_event(lane, event, ttl_ms=ttl_ms, required_groups=required_groups)
        if self._closing:
            raise RuntimeError("Queue closing")
        if type(event) is not Event:
            raise TypeError("Expected an Event")
        groups = event.required_groups
        if required_groups is not None:
            groups = _required_groups(required_groups, groups)
        size = len(event.payload)
        if self._count >= self._max_pending or self._bytes + size > self._max_bytes:
            raise BufferError("Await outstanding publishes before adding more")
        done = asyncio.get_running_loop().create_future()
        self._publications.add(done)
        self._count += 1
        self._bytes += size
        try:
            async with self._writers:
                if not self._fast or self._grace or groups or event.fair_key is not None or event.cost != 1:
                    route = lane_id(lane)
                    accepted = await self._publish_one(route, event, _ttl(ttl_ms), groups)
                else:
                    accepted = await self._offer(lane, event, ttl_ms)
                if accepted and self._width > 1 and event.fair_key is None:
                    self._claim_hint = (str(lane), event.scheduled_at_ms is not None, self._event_shard(event))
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
        signature = urlsafe_b64encode(_digest(key, event))[:-1]
        i = self._event_shard(event) if self._width > 1 else 0
        if (len(wire) <= 4096 and (not scheduled or 10**12 <= at < 9 * 10**12) and ttl < 10**12
                and monotonic() >= self._offer_after[i]):
            # Keep just the last route. IDs, timestamps and bodies remain per event.
            args = (key, kind, scheduled, ttl)
            cached = self._offer_header
            if cached and cached[0] == args:
                _, route, kind_header = cached
            else:
                route = (b"S" if scheduled else b"I") + orjson.dumps(args + (self._fanout,) if self._fanout else args)
                kind_header = bytes([len(kind)]) + kind.encode()
                self._offer_header = (args, route, kind_header)
            header = str(at).encode() if scheduled else b""
            row = b"".join((header, uid.encode(), b"0" if wire is event.payload else b"1", kind_header, wire))
            # The row already contains the event ID after the optional timestamp.
            answer = await self._compact(i, "offer.lua", route, b"", signature, row)
            if (answer == -1 and monotonic() >= self._offer_after[i]
                    and await self._local(i, "e:prime", dict(route=route.decode(), at=at or False)) == 1):
                answer = await self._compact(i, "offer.lua", route, b"", signature, row)
            if answer >= 0:
                return bool(answer)
            if answer not in (-1, -2):
                raise RuntimeError("Invalid offer response")
            # A shard has one compact route. Mixed lanes or types would otherwise
            # repeat both refusals before each publication.
            self._offer_after[i] = monotonic() + 0.1
        # A full or incompatible compact queue can reuse the same body and signature.
        return await self._publish_one(key, event, ttl, wire=wire, signature=signature)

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
        if previous is not None:
            if not isinstance(previous, str) or len(token) != 36 * len(groups):
                raise ValueError("Invalid previous receipt")
            token = "".join(_uuid(token[k:k+36]) for k in range(0, len(token), 36)) if joint else _uuid(token)
            owner = self._receipt(token) if self._width > 1 else 0
            if owner not in active:
                if not joint:
                    return False, None, True
                row = await self._local(owner, "e:fanout", dict(lane=lane_id(lane), groups=groups,
                                        scheduled=scheduled, who=route, previous=token, force=True))
                return row == 1, None, True
            if active[0] != owner:
                active = (owner, *(i for i in active if i != owner))
        for part in rounds(active):
            for i in await self._due_shards(part, route):
                if self._worker and i not in self._active():
                    return ack, None, False
                if not joint and self._regular_reads[i]:
                    # Prefer the last successful layout. Only an explicit preflight
                    # refusal can switch a live receipt back to the compact script.
                    tickets = (token,) if token else ()
                    count, rows, _ = await self._turn_claim(lane, group, 1, tickets, len(tickets),
                        scheduled=scheduled, worker=worker, read_shard=i, _probe=True)
                    if rows is not None:
                        if token and not count:
                            return ack, None, False
                        ack = ack or bool(count)
                        if rows:
                            return ack, rows[0], False
                        token = ""
                        continue
                    self._regular_reads[i] = 0
                seed = "".join(_seeds(i, len(groups))) if joint else _seed(i)
                row = await self._compact(i, file, route, token, seed, who)
                if row == -1 and not joint and not token:
                    # A publisher can open a compact queue between these two reads.
                    # Probe just this shard so a new queue survives until the next poll.
                    _, rows, _ = await self._turn_claim(lane, group, 1, scheduled=scheduled,
                                                        worker=worker, read_shard=i, _probe=True)
                    self._regular_reads[i] = int(rows is not None)
                    if rows:
                        return ack, rows[0], False
                    continue
                if row == -3:
                    if await self._local(i, "e:renew", {}) == 1 and i in self._active():
                        row = await self._compact(i, file, route, token, seed, who)
                    if row == -3:
                        row = -1
                if isinstance(row, bytes):
                    return bool(token) or ack, self._decode_single(row, seed, scheduled), False
                if row in (-1, -4):
                    if not joint:
                        if row == -1:
                            self._regular_reads[i] = 1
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
            count, rows, _ = await self._turn_claim(lane, group, 1, (_uuid(previous),), 1,
                                                     scheduled=scheduled, worker=worker)
            ack = count == 1
        else:
            # A compact turn already tried the single queue. Fall back only once.
            rows, _ = await self._claim(lane, group, 1, scheduled=scheduled, worker=worker)
        return dict(acknowledged=ack, event=event_dict(rows[0]) if rows else None)

    async def turn_fanout(self, lane, previous=None, *, scheduled=False, worker=None):
        if not self._fanout:
            raise ValueError("Set fanout_groups first")
        if previous is None and self._auto and self._pack or previous and previous[14:15] == "8":
            return await super().turn_fanout(lane, previous, scheduled=scheduled, worker=worker)
        ack, row, fallback = await self._single(lane, None, previous, scheduled, worker, True)
        event = event_dict(row) if row else None
        if row:
            event["receipts"] = [row.receipt[i:i+36] for i in range(0, len(row.receipt), 36)]
        return dict(acknowledged=ack, event=event, fallback=fallback)
