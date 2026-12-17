"""Direct event pages, fanout and opaque local receipt ranges."""
from __future__ import annotations

from uuid import uuid4

from . import _tokens, _uuid
from ._codec import SUFFIX
from ._protocol import lane_id, name, number, flag, subscriber
from ._router import scatter


class Handle(dict):
    # Claims are owned by callers. Dropping one never pins payloads on the queue.
    __slots__ = ("_owner", "_route", "_ticket")

    def __init__(self, owner, route, ticket, **fields):
        super().__init__(fields)
        self["$handle"] = str(uuid4())
        self._owner, self._route, self._ticket = owner, route, ticket

    def ticket(self, owner, route):
        if self._owner is not owner or self._route != route:
            raise ValueError("Unknown, released or mismatched queue handle")
        return self._ticket

    def drop(self):
        self._owner = self._ticket = None


def _lanes(lanes):
    number(len(lanes), 1, 256)
    if len(set(lanes)) != len(lanes):
        raise ValueError("Repeated lane")
    return list(map(lane_id, lanes))


def event_dict(row):
    return dict(eventId=row.event_id, type=row.type, payload=row.payload, scheduledAt=row.scheduled_at_ms,
                expiresAt=row.expires_at_ms, attempt=row.attempt, receipt=row.receipt, ackDueAt=row.ack_due_at_ms)


def _owner_args(worker):
    return {} if worker is None else {"worker": name(worker)}


def _total(blocks):
    return sum(block["count"] for block in blocks)


class Pages:
    async def release(self, *blocks):
        for block in blocks:
            if not isinstance(block, Handle) or block._owner is not self._handle_owner:
                raise ValueError("Unknown or released queue handle")
            block.drop()

    def _blocks(self, lane, group, rows):
        blocks, offset = [], 0
        while offset < len(rows):
            first = rows[offset]
            end = offset + 1
            if first.receipt[14] == "8" and first.receipt.endswith("00"):
                root = first.receipt[:34]
                while (end < len(rows) and end - offset < 64
                       and rows[end].receipt == root + SUFFIX[end - offset]
                       and rows[end].scheduled_at_ms == first.scheduled_at_ms
                       and rows[end].expires_at_ms == first.expires_at_ms):
                    end += 1
            part = rows[offset:end]
            tokens = tuple(r.receipt for r in part)
            blocks.append(Handle(self._handle_owner, (lane, group), tokens, count=end - offset,
                eventIds=[r.event_id for r in part], payloads=[r.payload for r in part], type=first.type,
                receipts=list(tokens), ackDueAt=first.ack_due_at_ms, scheduledAt=first.scheduled_at_ms,
                expiresAt=first.expires_at_ms, attempt=first.attempt))
            offset = end
        return blocks

    async def consume_event_blocks(self, lane, group, limit=512, **options):
        return self._blocks(lane, group, await self.consume_events(lane, group, limit, **options))

    def _tickets(self, lane, group, blocks):
        tokens = [uid for b in blocks for uid in b.ticket(self._handle_owner, (lane, group))]
        if len(set(tokens)) != len(tokens):
            raise ValueError("Overlapping receipt ranges")
        return _tokens(tokens, True)

    async def ack_event_blocks(self, lane, group, blocks):
        tokens = self._tickets(lane, group, blocks)
        count = await self._run("e:ack", dict(subscriber(lane, group), ids=tokens))
        for b in blocks:
            b.drop()
        return count

    async def turn_event_blocks(self, lane, group, previous, limit=512, **options):
        number(limit, 1, 1000)
        expected = _total(previous)
        if expected:
            n = await self.ack_event_blocks(lane, group, previous)
            if n != expected:
                return n, []
        return expected, await self.consume_event_blocks(lane, group, limit, **options)

    async def ready_event_lanes(self, lanes, group, *, scheduled=None, read_shard=None, eligible_only=False):
        await self.start()
        p = dict(lanes=_lanes(lanes), name=name(group), eligibleOnly=flag(eligible_only))
        if scheduled is not None:
            p["scheduled"] = flag(scheduled)
        shards = self._active(read_shard)
        pages = await scatter(self._local(i, "e:ready", p) for i in shards)
        return [dict(lane=lanes[abs(hit)-1], scheduled=hit < 0, **({"readShard": i} if self._sharded else {}))
                for i, hits in zip(shards, pages) for hit in hits]

    async def consume_event_pages(self, group, routes, limit=None, *, worker=None):
        await self.start()
        p = dict(groups=[name(group)], routes=[], **_owner_args(worker))
        scan = isinstance(routes, dict)
        if scan:
            fixed = routes.get("readShard", routes.get("read_shard"))
            ids = _lanes(routes["lanes"])
            if "scheduled" in routes:
                p["scheduled"] = flag(routes["scheduled"])
            key = (group, fixed, p.get("scheduled"), tuple(ids))
            cap = number(routes.get("maxPages", routes.get("max_pages", 8)), 1, 16)
            wanted = min(len(ids) * (1 if "scheduled" in p else 2), cap)
            p.update(scan=ids, maxPages=wanted, cursor=self._scans.get(key, 0))
            if limit is None:
                limit = 256
        else:
            wanted = number(len(routes), 1, 16)
            fixed = routes[0].get("readShard", routes[0].get("read_shard"))
            for route in routes:
                if route.get("readShard", route.get("read_shard")) != fixed:
                    raise ValueError("Expected routes from one shard")
                p["routes"].append(("1" if flag(route["scheduled"]) else "0") + lane_id(route["lane"]))
            if len(set(p["routes"])) != wanted:
                raise ValueError("Repeated route")
            if limit is None:
                limit = min(64, 1000 // wanted)
        if self._sharded and fixed is None:
            raise ValueError("Specify read_shard for a distributed page scan")
        i = fixed or 0
        if i not in self._active(fixed):
            return []
        demand = wanted * number(limit, 1, 1000)
        p.update(seed=f"{i:02x}" + str(uuid4())[2:], limit=min(demand, 1000) if scan else number(demand, 1, 1000),
                 perRoute=limit)
        pages = await self._local(i, "e:pages", p)
        out = []
        for index, rows in pages:
            lane = int(ids[abs(index)-1]) if scan else routes[index-1]["lane"]
            scheduled = index < 0 if scan else routes[index-1]["scheduled"]
            blocks = [] if rows == -4 else self._blocks(lane, group, self._codec.rows(rows))
            out.append(dict(lane=lane, scheduled=scheduled, fallback=rows == -4, blocks=blocks,
                            **({"readShard": i} if self._sharded else {})))
        if scan and pages:
            if len(self._scans) >= 256 and key not in self._scans:
                self._scans.pop(next(iter(self._scans)))
            last = pages[-1][0]
            self._scans[key] = 2 * abs(last) - int(last > 0 and "scheduled" not in p)
        return out

    async def ack_event_pages(self, group, pages):
        number(len(pages), 0, 16)
        entries, tokens, lanes = [], [], []
        for page in pages:
            if page["blocks"]:
                lane = page["lane"]
                ids = self._tickets(lane, group, page["blocks"])
                entries.append(dict(subscriber(lane, group), ids=ids))
                tokens.extend(ids)
                lanes.extend([lane_id(lane)] * len(ids))
        if not tokens:
            return 0
        i = self._receipt(tokens[0])
        if any(self._receipt(tok) != i for tok in tokens) or len(set(tokens)) != len(tokens):
            raise ValueError("Expected distinct pages on one shard")
        n = -4
        if len(entries) > 1 and len(tokens) <= 96 and all(t[34] == "#" for t in tokens):
            n = await self._local(i, "e:acks", dict(name=group, ids=tokens, lanes=lanes))
        if n == -4:
            n = sum(await scatter(self._local(i, "e:ack", entry) for entry in entries))
        for page in pages:
            for block in page["blocks"]:
                block.drop()
        return n

    async def turn_event_pages(self, group, previous, routes, limit=None, **options):
        n = await self.ack_event_pages(group, previous)
        if n != sum(_total(p["blocks"]) for p in previous):
            return n, []
        return n, await self.consume_event_pages(group, routes, limit, **options)

    def _fanout_page(self, lane, rows, cache=None):
        if rows == -4:
            return dict(fallback=True, blocks=[])
        blocks = []
        for block in self._codec.fanout(rows, self._fanout, cache):
            events = block.events
            size = len(events)
            blocks.append(Handle(self._handle_owner, (lane, self._fanout), block.roots + str(size),
                count=size, payloads=[e.payload for e in events], eventIds=[e.event_id for e in events],
                scheduledAt=[e.scheduled_at_ms for e in events], expiresAt=[e.expires_at_ms for e in events],
                ackDueAt=events[0].ack_due_at_ms, type=events[0].type, attempt=1,
                receipts=[[block.receipt(g, i) for i in range(size)] for g in self._fanout]))
        return dict(fallback=False, blocks=blocks)

    async def consume_fanout_blocks(self, lane, limit=512, *, scheduled=False, worker=None, read_shard=None):
        if not self._fanout:
            raise ValueError("Set fanout_groups first")
        await self.start()
        p = dict(lane=lane_id(lane), scheduled=flag(scheduled), limit=number(limit, 1, 1000),
                 groups=self._fanout, **_owner_args(worker))
        cache = self._codec.snapshot(p["lane"], scheduled, True) if limit < 64 else None
        if cache:
            p["cache"] = list(cache)
        fallback = False
        for i in self._cycle(read_shard):
            p["seed"] = f"{i:02x}" + str(uuid4())[2:]
            rows = await self._local(i, "e:joint", p)
            if rows == -4:
                fallback = True
            elif rows:
                return self._fanout_page(lane, rows, cache)
        return dict(blocks=[], fallback=fallback)

    def _joint_tokens(self, lane, blocks):
        tokens = [b.ticket(self._handle_owner, (lane, self._fanout)) for b in blocks]
        if len(set(tokens)) != len(tokens):
            raise ValueError("Duplicate fanout block")
        return tokens

    async def ack_fanout_blocks(self, lane, blocks):
        number(_total(blocks), 1, 1000)
        p = dict(lane=lane_id(lane), groups=self._fanout, ids=self._joint_tokens(lane, blocks))
        count = await self._run("e:jointAck", p)
        for b in blocks:
            b.drop()
        return count

    async def consume_ready_fanout_pages(self, limit=512, *, worker=None, read_shard=None, max_pages=8):
        if not self._dispatch:
            raise ValueError("Enable ready_fanout")
        await self.start()
        p = dict(groups=self._fanout, limit=number(limit, 1, 1000), maxPages=number(max_pages, 1, 32),
                 **_owner_args(worker))
        for i in self._cycle(read_shard):
            p["seed"] = f"{i:02x}" + str(uuid4())[2:]
            pages = await self._local(i, "e:dispatch", p)
            if not pages:
                continue
            result = []
            for lane, scheduled, rows in pages:
                if rows == -7:
                    rows = await self._local(i, "e:joint", dict(p, lane=str(int(lane)), scheduled=bool(scheduled)))
                result.append(dict(lane=int(lane), scheduled=bool(scheduled), **self._fanout_page(int(lane), rows)))
            return result
        return []

    async def consume_ready_fanout_blocks(self, limit=512, **options):
        pages = await self.consume_ready_fanout_pages(limit, max_pages=1, **options)
        return pages[0] if pages else dict(lane=None, scheduled=False, blocks=[], fallback=False)

    async def ack_ready_fanout_pages(self, pages):
        number(len(pages), 0, 32)
        rows = [[lane_id(p["lane"]), flag(p["scheduled"]), self._joint_tokens(p["lane"], p["blocks"])]
                for p in pages if p["blocks"]]
        if not rows:
            return 0
        i = self._receipt(rows[0][2][0])
        tokens = [token for row in rows for token in row[2]]
        if len(set(tokens)) != len(tokens) or any(self._receipt(t) != i for t in tokens):
            raise ValueError("Expected distinct pages from one shard")
        n = await self._local(i, "e:jointAck", dict(groups=self._fanout, pages=rows))
        for p in pages:
            for block in p["blocks"]:
                block.drop()
        return n

    async def turn_ready_fanout_pages(self, previous, limit=512, **options):
        n = await self.ack_ready_fanout_pages(previous)
        if n != sum(_total(p["blocks"]) for p in previous):
            return n, []
        return n, await self.consume_ready_fanout_pages(limit, **options)

    async def turn_fanout(self, lane, previous=None, **options):
        if previous:
            if len(previous) != len(self._fanout) * 36:
                raise ValueError("Invalid fanout receipt")
            prior = [_uuid(previous[k:k+36]) for k in range(0, len(previous), 36)]
            if any(t[14] != "8" or t[-2:] != "00" for t in prior):
                raise ValueError("Expected complete fanout range")
            token = "".join(t[:34] for t in prior) + "1"
            n = await self._run("e:jointAck", dict(groups=self._fanout, lane=lane_id(lane), ids=[token]))
            if n != 1:
                return dict(acknowledged=False, event=None, fallback=True)
        page = await self.consume_fanout_blocks(lane, 1, **options)
        event = None
        if page["blocks"]:
            b = page["blocks"][0]
            receipts = [tokens[0] for tokens in b["receipts"]]
            event = dict(eventId=b["eventIds"][0], type=b["type"], receipt="".join(receipts), receipts=receipts,
                         payload=b["payloads"][0], scheduledAt=b["scheduledAt"][0], expiresAt=b["expiresAt"][0],
                         attempt=b["attempt"], ackDueAt=b["ackDueAt"])
        return dict(acknowledged=bool(previous), fallback=page["fallback"], event=event)
