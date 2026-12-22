"""Give shards that lost their keys the configuration of a surviving shard."""
from __future__ import annotations

import asyncio
import re
from hashlib import sha1
from typing import NamedTuple
from uuid import uuid4

import orjson

from ._protocol import source
from ._router import RuntimeFailure, scatter

# Every script refuses a shard without a gate, so a copy stays invisible until its last call opens the gate.
# A lapsed copy starts again from an empty configuration. Every SDK that repairs shards runs this same script.
_REPAIR = source("""
local call=redis.call
local G=KEYS[1]
local op,token=ARGV[1],ARGV[2]
local clock=call('TIME')
local now=clock[1]*1000+math.floor(clock[2]/1000)
if op=='read' then
    return {now,call('HGETALL',G),call('HGETALL',KEYS[2]),call('ZRANGE',KEYS[3],0,-1,'WITHSCORES'),
        call('ZRANGE',KEYS[4],0,-1,'WITHSCORES')}
end
if call('HEXISTS',G,'#gate')==1 then return 1 end
local holder,expiry=string.match(call('HGET',G,'#repair') or '','^(.*)|(%d+)$')
if holder~=token then
    if (holder and tonumber(expiry)>now) or op=='put' or op=='open' then return 0 end
    if holder or op=='lock' then call('DEL',unpack(KEYS)) end
end
-- A no-op delete lets a full server take the copy back, as every edit does.
call('HDEL',G,'')
if op=='open' or op=='create' then
    call('HSET',G,unpack(ARGV,3))
    call('HDEL',G,'#repair')
    return 1
end
call('HSET',G,'#repair',token..'|'..now+5000)
if op=='put' then call(ARGV[4],KEYS[tonumber(ARGV[3])],unpack(ARGV,5)) end
return 2
""")

# These fields let the copy continue the donor's unfinished revision.
_REVISION = b"#gate", b"#done", b"#applied", b"#reply", b"#snapshot"
_SHARED = re.compile(rb"[^#]|#(?:publishEpoch|policy|fair|retention:)|$")


class _Revision(NamedTuple):
    active: bool
    pending: bool
    done: int
    seq: int
    latest: int
    applied: int
    ticket: int


def _share(capacity, count, index, start):
    return capacity // count + ((index - start) % count < capacity % count)


def _pairs(rows):
    return zip(rows[::2], rows[1::2])


class Repair:
    async def _revisions(self):
        """Read each shard's configuration state. A shard without any is None."""
        layout = self._layout.encode()

        async def read(node):
            gate, request, *values = await self._command(node.client.hmget, node.control[4], "#gate", "#request", "#done",
                                                      "#seq", "#applied", "#ticket")
            if not gate:
                return None
            if gate != layout and not gate.isdigit():
                raise RuntimeError("Inconsistent shard gate")
            done, seq, applied, ticket = (int(value or 0) for value in values)
            return _Revision(gate == layout, bool(request), done, seq,
                             done if gate == layout else max(done, int(gate)), applied, ticket)

        return await scatter(map(read, self._nodes), self._connections)

    async def _configure(self):
        """Data loss can take some shards and leave others. Only a namespace without any configuration starts empty."""
        key, layout = f"{{tammar:{self._namespace}}}:layout", self._layout.encode()

        async def manifest(client, value):
            if value:
                await self._command(lambda: client.set(key, value, nx=True))
            found = await self._command(client.get, key)
            if found not in (None, layout, b"+" + layout):
                raise RuntimeError("Shard topology mismatch")
            if value == layout != found:
                await self._command(client.set, key, layout)
            return found

        def manifests(value=None):
            return scatter(manifest(client, value) for client in self._pools.values())

        layouts = await manifests()
        rows = await self._revisions()
        if None in rows:
            # Older clients create missing shards while the layout is marked as unfinished.
            if not any(rows):
                await manifests(b"+" + layout)
            await self._restore_shards(rows)
            rows = await self._revisions()
        if any(value != layout for value in layouts):
            await manifests(layout)
        while None in rows or any(row.pending or not row.active or row.done != rows[0].seq for row in rows):
            if None in rows:
                raise RuntimeError("Missing shard configuration")
            if rows[0].pending:
                await self._plan()
            elif (await self._revisions())[0] == rows[0]:
                raise RuntimeError("Divergent shard revisions")
            rows = await self._revisions()

    async def _repair(self):
        """Restore the lost shards once for every caller. A refused call can then go out again."""
        if self._repairing is None or self._repairing.done():
            self._repairing = self._spawn(self._configure())
        try:
            await asyncio.shield(self._repairing)
        except Exception as error:
            raise RuntimeFailure("ResponseError", "Missing shard configuration") from error

    async def _restore_shards(self, rows):
        """Give every lost shard the configuration of a surviving shard. A namespace without any starts empty."""
        donor = next((i for i, row in enumerate(rows) if row), None)
        primary = []
        if donor:
            # The primary's request went with it. Its peers can close the edit if all or none of them applied it.
            alive = [row for row in rows if row]
            rev = max(row.latest for row in alive)
            if len({row.applied == rev for row in alive}) > 1:
                raise RuntimeError("Shard revisions diverged. Restore a consistent snapshot.")

            async def close(node, row):
                if row and not (row.active and row.done == rev):
                    for op in ("m:hold", "m:release"):
                        await self._command(node.execute, op, {"rev": str(rev)})

            await scatter(map(close, self._nodes, rows), self._connections)
            # Skip tickets that a transfer interrupted by the loss may still use.
            primary = ["#seq", rev, "#transferSeq", max(row.ticket for row in alive) + 1000]

        async def restore(i):
            token = str(uuid4())
            while True:
                if donor is None:
                    reply = await self._configuration(i, "create", token, "#gate", self._layout)
                else:
                    reply = await self._copy_shard(donor, i, token, () if i else primary)
                if reply == 1:
                    return
                await asyncio.sleep(.05)

        await scatter((restore(i) for i, row in enumerate(rows) if not row), self._connections)

    def _configuration(self, i, *args):
        node = self._nodes[i]
        return self._script(i, _REPAIR, [node.control[k] for k in (4, 5, 13, 8)], *args)

    async def _copy_shard(self, donor, to, token, extra):
        locked = await self._configuration(to, "lock", token)
        if locked != 2:
            return locked
        now, groups, subscriptions, members, timers = await self._configuration(donor, "read", token)
        width, layout = self._width, self._layout.encode()
        names = {value: key for key, value in _pairs(subscriptions) if key.startswith(b"n:")}

        def policy(raw, key):
            q = orjson.loads(raw)
            # The lost shard may have spent its share of this window. Leave it nothing until it borrows
            # or a new window starts.
            for field in ("exhausted", "growth", "jointMax"):
                q.pop(field, None)
            if "used" in q:
                q["used"] = "0"
            if q.get("capacity"):
                q.update(start=now - now % (q["seconds"] * 1000), credit="0")
            if "fairBase" in q:
                q["fairShard"] = (q["fairShard"] + to - donor) % width
            elif q.get("capacity"):
                digest = sha1(key, usedforsecurity=False).digest() if self._rotate and key else bytes(4)
                start = int.from_bytes(digest[:4], "big") % width
                q["slice"] = str(_share(int(q["capacity"]), width, to, start))
            return orjson.dumps(q)

        state, rows, subs = {}, [], []
        for field, value in _pairs(groups):
            if field in _REVISION:
                state[field] = value
            elif _SHARED.match(field):
                rows += field, policy(value, field) if field.startswith(b"q") else value
        for field, value in _pairs(subscriptions):
            subs += field, policy(value, names.get(field[2:])) if field.startswith(b"g:") else value
        # The server returns a member before its score. ZADD takes the score first.
        scored = [[value for member, score in _pairs(row) for value in (score, member)] for row in (members, timers)]
        for key, command, values in ((1, "HSET", rows), (2, "HSET", subs), (3, "ZADD", scored[0]), (4, "ZADD", scored[1])):
            for start in range(0, len(values), 1000):
                reply = await self._configuration(to, "put", token, key, command, *values[start:start + 1000])
                if reply != 2:
                    return reply
        # Peers can finish a revision that they all applied without another release here, so open the copy at once.
        # Gate zero only fences a payment, and the copy starts without credit.
        gate, done = state[b"#gate"], int(state.get(b"#done", 0))
        if gate == b"0":
            state[b"#gate"] = layout
        elif gate != layout and gate == state.get(b"#applied"):
            state.update({b"#gate": layout, b"#done": gate})
        # Start again if the donor moved on during the copy.
        current = (await self._revisions())[donor]
        if not current or current.done != done or current.active != (gate == layout):
            return 0
        return await self._configuration(to, "open", token, *extra, *(x for pair in state.items() for x in pair))
