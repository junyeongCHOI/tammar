"""Direct event pages, fanout and opaque local receipt ranges."""
from __future__ import annotations

from random import randrange
from uuid import uuid4

from . import _tokens, _uuid
from ._codec import SUFFIX
from ._probes import rounds
from ._protocol import ack_count, lane_id, name, number, flag, subscriber
from ._router import _seed, scatter


class Handle(dict):
    # Claims are owned by callers. Dropping one never pins payloads on the queue.
    __slots__ = ("_owner", "_route", "_ticket", "_count")

    def __init__(self, owner, route, ticket, **fields):
        super().__init__(fields)
        self["$handle"] = str(uuid4())
        self._owner, self._route, self._ticket = owner, route, ticket
        self._count = fields["count"]

    def ticket(self, owner, route):
        if self._owner is not owner or self._route != route:
            raise ValueError("Unknown, released or mismatched queue handle")
        count = self.get("count")
        if type(count) is not int or count != self._count:
            raise ValueError("Mismatched block count")
        return self._ticket

    def drop(self):
        self._owner = self._ticket = None


def _lanes(lanes):
    number(len(lanes), 1, 256)
    if len(set(lanes)) != len(lanes):
        raise ValueError("Repeated lane")
    return list(map(lane_id, lanes))


def event_dict(row):
    event = dict(eventId=row.event_id, type=row.type, payload=row.payload, scheduledAt=row.scheduled_at_ms,
                 expiresAt=row.expires_at_ms, attempt=row.attempt, receipt=row.receipt, ackDueAt=row.ack_due_at_ms)
    if row.fair_key is not None:
        event["fairKey"] = row.fair_key
    if row.cost is not None:
        event["cost"] = row.cost
    return event


def _owner_args(worker):
    return {} if worker is None else {"worker": name(worker)}


def _total(blocks):
    return sum(block._count for block in blocks)


def _tickets_for(blocks, owner, route, *, joint=False):
    tokens = []
    add = tokens.append if joint else tokens.extend
    for block in blocks:
        if not isinstance(block, Handle):
            raise ValueError("Expected a queue handle")
        add(block.ticket(owner, route))
    return tokens


def _results(rows, maximum, *, hints=False):
    # Scans that omit paused lanes can include a version and an eligibility window.
    if hints and isinstance(rows, list) and len(rows) in (5, 6) and isinstance(rows[0], bytes):
        rows = rows[4]
    if not isinstance(rows, list) or len(rows) > maximum:
        raise RuntimeError("Invalid page reply")
    return rows


def _page_blocks(pages):
    # Keep the submitted handles even if callers reuse their lists during I/O.
    return tuple(block for page in pages for block in page["blocks"])


def _drop(blocks):
    for block in blocks:
        block.drop()


class Pages:
    async def release(self, *blocks):
        if len({id(block) for block in blocks}) != len(blocks):
            raise ValueError("Repeated queue handle")
        for block in blocks:
            if not isinstance(block, Handle) or block._owner is not self._handle_owner:
                raise ValueError("Unknown or released queue handle")
        _drop(blocks)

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

    def _tickets(self, lane, group, blocks, seen=None):
        tokens = _tickets_for(blocks, self._handle_owner, (lane, group))
        # Check original receipts across pages before shortening whole ranges to root#count.
        if seen is None:
            seen = set()
        expected = len(seen) + len(tokens)
        seen.update(tokens)
        if len(seen) != expected:
            raise ValueError("Overlapping receipt ranges")
        return _tokens(tokens, True), len(tokens)

    async def ack_event_blocks(self, lane, group, blocks):
        blocks = tuple(blocks)
        tokens, expected = self._tickets(lane, group, blocks)
        reply = await self._run("e:ack", dict(subscriber(lane, group), ids=tokens))
        count = ack_count(reply, expected)
        _drop(blocks)
        return count

    async def turn_event_blocks(self, lane, group, previous, limit=512, **options):
        if options.get("fair"):
            raise ValueError("Blocks cannot hold events of several customers")
        number(limit, 1, 1000)
        previous = tuple(previous)
        tokens, expected = self._tickets(lane, group, previous) if previous else ((), 0)
        n, rows, _ = await self._turn_claim(lane, group, limit, tokens, expected, timed=False, **options)
        _drop(previous)
        return n, self._blocks(lane, group, rows)

    async def ready_event_lanes(self, lanes, group, *, scheduled=None, read_shard=None, eligible_only=False):
        await self.start()
        p = dict(lanes=_lanes(lanes), name=name(group), eligibleOnly=flag(eligible_only))
        if scheduled is not None:
            p["scheduled"] = flag(scheduled)
        shards = self._active(read_shard)
        pages = await scatter(self._local(i, "e:ready", p) for i in shards)
        ids = p["lanes"]
        out = []
        for i, hits in zip(shards, pages):
            for hit in _results(hits, 2 * len(ids), hints=True):
                if type(hit) is not int or not 1 <= abs(hit) <= len(ids):
                    raise RuntimeError("Invalid ready lane index")
                out.append(dict(lane=int(ids[abs(hit)-1]), scheduled=hit < 0,
                                **({"readShard": i} if self._sharded else {})))
        return out

    async def consume_event_pages(self, group, routes, limit=None, *, worker=None):
        return (await self._read_pages(group, (), routes, limit, worker=worker))[1]

    async def _read_pages(self, group, previous, routes, limit, *, worker=None):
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
            start = self._scans.get(key)
            if start is None:
                # Vary the first route when more scans compete than the cache holds.
                start = 0 if len(self._scans) < 256 else randrange(0, 2 * len(ids), 2 if "scheduled" in p else 1)
            p.update(scan=ids, maxPages=wanted, cursor=start)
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
        active = i in self._active(fixed)
        demand = wanted * number(limit, 1, 1000)
        p.update(seed=_seed(i), limit=min(demand, 1000) if scan else number(demand, 1, 1000),
                 perRoute=limit)
        expected = 0
        pages = None
        if previous:
            owner, entries, packed = self._page_receipts(group, previous, turn=True)
            submitted = _page_blocks(previous)
            expected = _total(submitted)
            if packed and active and owner == i:
                pages = await self._local(i, "e:pages", dict(p, expected=expected, **packed))
                if pages == -4:
                    # The script declined the combined operation before settling any receipt.
                    packed, pages = None, None
                elif not isinstance(pages, list):
                    pages = ack_count(pages, expected)
            if pages is None:
                n = ack_count(await self._settle_pages(group, owner, entries, packed), expected)
                if n != expected:
                    pages = n
            _drop(submitted)
            if isinstance(pages, int):
                return pages, []
        if not active:
            return expected, []
        if pages is None:
            pages = await self._local(i, "e:pages", p)
        pages = _results(pages, wanted, hints=scan)
        out = []
        for index, rows in pages:
            if type(index) is not int or not (1 <= abs(index) <= len(ids) if scan else 1 <= index <= wanted):
                raise RuntimeError("Invalid event page index")
            if scan:
                lane, scheduled = int(ids[abs(index)-1]), index < 0
            else:
                route = p["routes"][index-1]
                lane, scheduled = int(route[1:]), route[0] == "1"
            blocks = [] if rows == -4 else self._blocks(lane, group, self._codec.rows(rows, limit=limit))
            out.append(dict(lane=lane, scheduled=scheduled, fallback=rows == -4, blocks=blocks,
                            **({"readShard": i} if self._sharded else {})))
        if scan and pages:
            if len(self._scans) >= 256 and key not in self._scans:
                self._scans.pop(next(iter(self._scans)))
            last = pages[-1][0]
            self._scans[key] = 2 * abs(last) - int(last > 0 and "scheduled" not in p)
        return expected, out

    def _page_receipts(self, group, pages, turn=False):
        number(len(pages), 0, 16)
        entries, tokens, lanes, seen = [], [], [], set()
        for page in pages:
            if page["blocks"]:
                lane = page["lane"]
                ids, _ = self._tickets(lane, group, page["blocks"], seen)
                entries.append(dict(subscriber(lane, group), ids=ids, turn=turn))
                tokens.extend(ids)
                lanes.extend([lane_id(lane)] * len(ids))
        if not tokens:
            return None, [], None
        i = self._receipt(tokens[0])
        if any(self._receipt(tok) != i for tok in tokens):
            raise ValueError("Expected distinct pages on one shard")
        packed = len(tokens) <= 96 and all(t[34] == "#" for t in tokens)
        return i, entries, dict(ids=tokens, lanes=lanes) if packed else None

    async def _settle_pages(self, group, i, entries, packed):
        if not entries:
            return 0
        if len(entries) == 1:
            return await self._local(i, "e:ack", entries[0])
        if packed:
            n = await self._local(i, "e:acks", dict(name=group, **packed))
            if n != -4:
                return n
        return sum(await scatter(self._local(i, "e:ack", entry) for entry in entries))

    async def ack_event_pages(self, group, pages):
        receipts = self._page_receipts(group, pages)
        submitted = _page_blocks(pages)
        n = ack_count(await self._settle_pages(group, *receipts), _total(submitted))
        _drop(submitted)
        return n

    async def turn_event_pages(self, group, previous, routes, limit=None, **options):
        number(len(previous), 0, 16)
        return await self._read_pages(group, previous, routes, limit, **options)

    def _fanout_page(self, lane, rows, cache=None):
        if rows == -4:
            return dict(fallback=True, blocks=[])
        blocks = []
        for block in self._codec.fanout(rows, self._fanout, cache):
            events = block.events
            size = len(events)
            # The wire stores one root per group, in subscription order.
            roots = block.roots
            suffixes = SUFFIX[:size]
            receipts = []
            for start in range(0, len(roots), 34):
                root = roots[start:start + 34]
                receipts.append([root + suffix for suffix in suffixes])
            blocks.append(Handle(self._handle_owner, (lane, self._fanout), block.roots + str(size),
                count=size, payloads=[e.payload for e in events], eventIds=[e.event_id for e in events],
                scheduledAt=[e.scheduled_at_ms for e in events], expiresAt=[e.expires_at_ms for e in events],
                ackDueAt=events[0].ack_due_at_ms, type=events[0].type, attempt=1,
                receipts=receipts))
        return dict(fallback=False, blocks=blocks)

    async def consume_fanout_blocks(self, lane, limit=512, *, scheduled=False, worker=None, read_shard=None):
        if not self._fanout:
            raise ValueError("Set fanout_groups first")
        await self.start()
        p = dict(lane=lane_id(lane), scheduled=flag(scheduled), limit=number(limit, 1, 1000),
                 groups=self._fanout, **_owner_args(worker))
        cache = self._codec.fanout_cache(p)
        fallback = False
        route = f"{p['lane']}|{int(scheduled)}|" + "\n".join(self._fanout)
        for part in rounds(self._cycle(read_shard)):
            for i in await self._due_shards(part, route):
                p["seed"] = _seed(i)
                rows = await self._local(i, "e:joint", p)
                if rows == -4:
                    fallback = True
                elif rows:
                    return self._fanout_page(lane, rows, cache)
        return dict(blocks=[], fallback=fallback)

    def _joint_tokens(self, lane, blocks):
        tokens = _tickets_for(blocks, self._handle_owner, (lane, self._fanout), joint=True)
        if len(set(tokens)) != len(tokens):
            raise ValueError("Duplicate fanout block")
        return tokens

    async def ack_fanout_blocks(self, lane, blocks):
        blocks = tuple(blocks)
        p = dict(lane=lane_id(lane), groups=self._fanout, ids=self._joint_tokens(lane, blocks))
        expected = number(_total(blocks), 1, 1000)
        count = ack_count(await self._run("e:jointAck", p), expected)
        _drop(blocks)
        return count

    async def consume_ready_fanout_pages(self, limit=512, *, worker=None, read_shard=None, max_pages=8):
        return (await self._dispatch_pages((), limit, worker=worker, read_shard=read_shard, max_pages=max_pages))[1]

    async def _dispatch_pages(self, previous, limit, *, worker=None, read_shard=None, max_pages=8):
        if not self._dispatch:
            raise ValueError("Enable ready_fanout")
        await self.start()
        p = dict(groups=self._fanout, limit=number(limit, 1, 1000), maxPages=number(max_pages, 1, 32),
                 **_owner_args(worker))
        cache = self._codec.fanout_cache(p)
        active = self._cycle(read_shard)
        expected = 0
        if previous:
            owner, prior = self._ready_receipts(previous)
            submitted = _page_blocks(previous)
            expected = _total(submitted)
            if prior and active and active[0] == owner:
                p.update(pages=prior, expected=expected)
            elif prior:
                reply = await self._local(owner, "e:jointAck", dict(groups=self._fanout, pages=prior))
                n = ack_count(reply, expected)
                _drop(submitted)
                if n != expected:
                    return n, []
        for part in rounds(active):
            for i in await self._due_shards(part, ""):
                p["seed"] = _seed(i)
                pages = await self._local(i, "e:dispatch", p)
                if "pages" in p:
                    if not isinstance(pages, list):
                        n = ack_count(pages, expected)
                        _drop(submitted)
                        return n, []
                    _drop(submitted)
                    del p["pages"], p["expected"]
                pages = _results(pages, max_pages)
                if not pages:
                    continue
                result = []
                for lane, scheduled, rows in pages:
                    if rows == -7:
                        rows = await self._local(i, "e:joint", dict(p, lane=str(int(lane)), scheduled=bool(scheduled)))
                    result.append(dict(lane=int(lane), scheduled=bool(scheduled),
                                       **self._fanout_page(int(lane), rows, cache)))
                return expected, result
        await self._declared.check_idle()
        return expected, []

    async def consume_ready_fanout_blocks(self, limit=512, **options):
        pages = await self.consume_ready_fanout_pages(limit, max_pages=1, **options)
        return pages[0] if pages else dict(lane=None, scheduled=False, blocks=[], fallback=False)

    def _ready_receipts(self, pages):
        number(len(pages), 0, 32)
        rows = [[lane_id(p["lane"]), flag(p["scheduled"]), self._joint_tokens(p["lane"], p["blocks"])]
                for p in pages if p["blocks"]]
        if not rows:
            return None, []
        i = self._receipt(rows[0][2][0])
        tokens = [token for row in rows for token in row[2]]
        if len(set(tokens)) != len(tokens) or any(self._receipt(t) != i for t in tokens):
            raise ValueError("Expected distinct pages from one shard")
        return i, rows

    async def ack_ready_fanout_pages(self, pages):
        i, rows = self._ready_receipts(pages)
        if not rows:
            return 0
        submitted = _page_blocks(pages)
        reply = await self._local(i, "e:jointAck", dict(groups=self._fanout, pages=rows))
        n = ack_count(reply, _total(submitted))
        _drop(submitted)
        return n

    async def turn_ready_fanout_pages(self, previous, limit=512, **options):
        number(len(previous), 0, 32)
        return await self._dispatch_pages(previous, limit, **options)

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
