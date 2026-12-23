from __future__ import annotations

from struct import Struct
from functools import lru_cache
from base64 import b64decode, b64encode
from binascii import hexlify
from typing import NamedTuple
from zlib import crc32

import orjson
import zstandard as zstd

MAX_BYTES = 16 << 20
_MAGIC = b"\x89PGQ\r\n\x1a\n"
_HEADER = Struct(">8sBBI")
_ARRAY = Struct(">5I")
_U32 = Struct(">I")
_UUID_FIELDS = Struct("8s4s4s4s12s")
_PARTIAL_BYTES = 2 << 20
_SCHEDULE = Struct(">BH")
SUFFIX = tuple(f"{i:02x}" for i in range(64))


class Delivery(NamedTuple):
    event_id: str
    type: str
    payload: bytes
    scheduled_at_ms: int | None
    expires_at_ms: int | None
    attempt: int
    receipt: str
    ack_due_at_ms: int
    fair_key: str | None = None
    cost: int | None = None


class FanoutEvent(NamedTuple):
    event_id: str
    type: str
    payload: bytes
    scheduled_at_ms: int | None
    expires_at_ms: int | None
    ack_due_at_ms: int


class FanoutBlock(NamedTuple):
    groups: tuple[str, ...]
    events: tuple[FanoutEvent, ...]
    roots: str

    def receipt(self, group: str, index: int) -> str:
        if not 0 <= index < len(self.events):
            raise IndexError(index)
        start = self.groups.index(group) * 34
        return self.roots[start:start + 34] + SUFFIX[index]


class DeadLetter(NamedTuple):
    event_id: str
    type: str
    payload: bytes
    scheduled_at_ms: int | None
    expires_at_ms: int | None
    attempt: int
    reason: str
    failed_at_ms: int
    worker: str | None
    fair_key: str | None = None
    cost: int | None = None


def _time(value):
    return None if value is False else value


def _fair(kind):
    kind, cost, key = kind.split("#", 2)
    return kind, (key or None, int(cost))


def _uuid(raw):
    h = raw.hex()
    return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:]}"


def _uuids(vector):
    # Hex-encode once, then split the five fields of each UUID in C.
    return [b"-".join(parts).decode() for parts in _UUID_FIELDS.iter_unpack(hexlify(vector))]


@lru_cache(32)
def _fixed_items(n, size):
    return Struct(">" + f"I{size}s" * n)


class Codec:
    def __init__(self, compress):
        self.encoder = zstd.ZstdCompressor(level=1, write_checksum=True) if compress else None
        self.decoder = zstd.ZstdDecompressor()
        self.partial = {}
        self.threshold, self.savings, self.limit = 512, 32, MAX_BYTES

    def configure(self, options):
        from ._protocol import number, flag
        self.threshold = number(options.get("thresholdBytes", 512), 0, 2**30 - 19)
        self.savings = number(options.get("minSavingsBytes", 32), 0, 2**30 - 19)
        self.limit = number(options.get("maxBytes", MAX_BYTES), 1, MAX_BYTES)
        level = number(options.get("level", 1), 1, 9)
        if flag(options.get("favorSpeed", False)):
            if level != 1:
                raise ValueError("favor_speed requires level 1")
            params = zstd.ZstdCompressionParameters.from_level(1, target_length=4, write_checksum=1)
            self.encoder = zstd.ZstdCompressor(compression_params=params)
        else:
            self.encoder = zstd.ZstdCompressor(level=level, write_checksum=True)

    def snapshot(self, lane, scheduled):
        # Hold references across the await even if another claim evicts a frame.
        prefix = lane + ("|1|r" if scheduled else "|0|r")
        return {k: v for k, v in self.partial.items() if k.startswith(prefix)}

    def fanout_cache(self, params):
        if params["limit"] >= 64 and not self.partial:
            return None
        # Dispatch chooses a lane on the server. Joint keys identify the shard
        # with a decimal number after the second '|', independent reads use 'r'.
        prefix = ""
        if "lane" in params:
            prefix = params["lane"] + ("|1|" if params["scheduled"] else "|0|")
        cache = {k: v for k, v in self.partial.items() if k.startswith(prefix) and "|r" not in k}
        # An empty list asks the server to identify the first partial frame.
        params["cache"] = list(cache)
        return cache

    def encode(self, raw, frame=False):
        size = len(raw)
        if not frame and size > self.limit:
            raise ValueError("Oversized payload")
        body, kind = raw, 2 if frame else 0
        if self.encoder and size >= self.threshold:
            compressed = self.encoder.compress(raw)
            if len(compressed) + 18 + self.savings <= size:
                body, kind = compressed, 1
        if not kind and not raw.startswith(_MAGIC):
            return raw
        header = _HEADER.pack(_MAGIC, 1, kind, size)
        return b"".join((header, body, _U32.pack(crc32(body, crc32(header)))))

    def pack(self, events):
        payloads = [event.payload for event in events]
        n = len(payloads)
        sizes = list(map(len, payloads))
        if 20 + 4 * n + sum(sizes) > MAX_BYTES:
            return None
        header = _ARRAY.pack(1, 0, 17, n, 1)
        if n and sizes.count(sizes[0]) == n:
            # The same size word separates the header and every payload.
            payloads.insert(0, header)
            return self.encode(_U32.pack(sizes[0]).join(payloads), True)
        parts = [header] * (2 * n + 1)
        parts[1::2] = map(_U32.pack, sizes)
        parts[2::2] = payloads
        return self.encode(b"".join(parts), True)

    def encode_text(self, raw):
        if b"\0" in raw:
            raise ValueError("Invalid NUL in text")
        wire = self.encode(raw)
        if wire is not raw and len(wire) * 4 / 3 + 40 <= len(raw):
            return b"~pqz1:z" + b64encode(wire)
        return b"~pqz1:r" + raw if raw.startswith(b"~pqz1:") else raw

    def decode_text(self, raw):
        if raw.startswith(b"~pqz1:z"):
            wire = b64decode(raw[7:], validate=True)
            if not wire.startswith(_MAGIC) or wire[9] != 1:
                raise ValueError("Invalid compressed text")
            raw = self.decode(wire, True)
        elif raw.startswith(b"~pqz1:"):
            if not raw.startswith(b"~pqz1:r~pqz1:"):
                raise ValueError("Invalid escaped text")
            raw = raw[7:]
        if b"\0" in raw or len(raw) > MAX_BYTES:
            raise ValueError("Invalid text payload")
        return raw

    def decode(self, wire, encoded, frame=False):
        if not isinstance(wire, bytes):
            raise ValueError("Missing payload")
        if not encoded or (not frame and not wire.startswith(_MAGIC)):
            if len(wire) > self.limit:
                raise ValueError("Oversized payload")
            return wire
        if not 18 <= len(wire) <= MAX_BYTES + 18:
            raise ValueError("Invalid envelope length")
        magic, version, kind, size = _HEADER.unpack_from(wire)
        data = memoryview(wire)
        if (magic != _MAGIC or version != 1 or size > (MAX_BYTES if frame else self.limit)
                or kind not in (1, 2 if frame else 0)
                or crc32(data[:-4]) != _U32.unpack_from(data, -4)[0]):
            raise ValueError("Invalid envelope")
        body = data[14:-4]
        if kind != 1:
            if len(body) != size or (not frame and body[:8] != _MAGIC):
                raise ValueError("Invalid raw payload")
            return body if frame else bytes(body)
        params = zstd.get_frame_parameters(body)
        if (size < len(wire) or params.content_size != size or params.dict_id
                or params.window_size > MAX_BYTES or not params.has_checksum):
            raise ValueError("Invalid Zstd frame")
        plain = self.decoder.decompress(body, max_output_size=size, allow_extra_data=False)
        if len(plain) != size:
            raise ValueError("Invalid decoded size")
        return plain

    def unpack(self, wire):
        raw = self.decode(wire, True, True)
        if len(raw) < 20:
            raise ValueError("Truncated frame")
        dims, nulls, oid, n, lower = _ARRAY.unpack_from(raw)
        if (dims, nulls, oid, lower) != (1, 0, 17, 1) or not 1 <= n <= 64:
            raise ValueError("Invalid frame")
        # Decode uniform frames in C, with a strict length check for every item.
        stride, rest = divmod(len(raw) - 20, n)
        if not rest and n >= 8 and 4 <= stride <= 65540 and stride - 4 <= self.limit:
            size = stride - 4
            if _U32.unpack_from(raw, 20)[0] == size:
                items = _fixed_items(n, size).unpack_from(raw, 20)
                if items[::2] == (size,) * n:
                    return items[1::2]
        bodies, pos = [], 20
        for _ in range(n):
            if pos + 4 > len(raw):
                raise ValueError("Truncated item size")
            size, = _U32.unpack_from(raw, pos)
            pos += 4
            if size > self.limit or pos + size > len(raw):
                raise ValueError("Truncated frame")
            bodies.append(bytes(raw[pos:pos + size]))
            pos += size
        if pos != len(raw):
            raise ValueError("Trailing frame bytes")
        return bodies

    def _packet(self, row, m, dead, cache=None, joint=False):
        key = m.get("frame")
        cached = cache[key] if len(row) == 1 else None
        if cached:
            vector, schedule, bodies, _ = cached
        else:
            if dead or joint:
                vector, schedule = row[2:4]
            else:
                vector = row[3] if len(row) > 3 else m["ids"]
                schedule = row[4] if len(row) > 4 else None
            bodies = row[1] if m.get("separate") else self.unpack(row[1])
        width = 16 if m.get("bin") else 36
        n, rest = divmod(len(vector), width)
        start, count = m.get("first", 1) - 1, m.get("count", n)
        if rest or not 1 <= n <= 64 or start < 0 or not 1 <= count <= n - start:
            raise ValueError("Invalid packet range")
        if width == 36 and isinstance(vector, bytes):
            vector = vector.decode("ascii")
        if schedule and len(schedule) != n * 3:
            raise ValueError("Invalid schedule")
        separate = m.get("separate")
        if len(bodies) != (count if separate else n):
            raise ValueError("Invalid body count")
        if key and not separate and count < n:
            if start + count == n:
                self.partial.pop(key, None)
            elif not cached and (size := sum(map(len, bodies))) <= _PARTIAL_BYTES:
                # Share the old 16 × 128 KiB budget across frames. A single
                # large partial read no longer forces a download on every poll.
                self.partial.pop(key, None)
                total = size + sum(entry[3] for entry in self.partial.values())
                while len(self.partial) >= 16 or total > _PARTIAL_BYTES:
                    total -= self.partial.pop(next(iter(self.partial)))[3]
                self.partial[key] = (vector, schedule, bodies, size)
        times, order, ttl = m.get("times"), m.get("map"), m.get("ttl")
        fair = m.get("fair")
        if fair:
            costs = fair["c"] if isinstance(fair["c"], list) else [fair["c"]] * n
            if len(costs) != n:
                raise ValueError("Invalid customer frame")
        if not (dead or separate or order or times or fair) and width == 16:
            kind, due = m["kind"], m["due"]
            root = None if joint else m["root"]
            if schedule:
                base, ex = m["at"], _time(m.get("ex"))
                ids = _uuids(vector) if count == n else None
                # A 24-bit schedule word is an 18-bit delta and a 6-bit slot.
                words = schedule[3 * start:3 * (start + count)]
                for i, (high, low) in enumerate(_SCHEDULE.iter_unpack(words)):
                    slot, at = low & 63, base + ((high << 10) | (low >> 6))
                    if slot >= n:
                        raise ValueError("Invalid frame slot")
                    uid = ids[slot] if ids is not None else _uuid(vector[slot * 16:slot * 16 + 16])
                    expires = at + ttl if ttl else ex
                    if joint:
                        yield FanoutEvent(uid, kind, bodies[slot], at, expires, due)
                    else:
                        yield Delivery(uid, kind, bodies[slot], at, expires, 1, root + SUFFIX[i], due)
            else:
                at = _time(m["at"])
                ex = at + ttl if ttl else _time(m.get("ex"))
                ids = _uuids(vector[16 * start:16 * (start + count)])
                for i, uid in enumerate(ids):
                    if joint:
                        yield FanoutEvent(uid, kind, bodies[start + i], at, ex, due)
                    else:
                        yield Delivery(uid, kind, bodies[start + i], at, ex, 1, root + SUFFIX[i], due)
            return
        for i, code in enumerate(row[4] if dead else range(start, start + count)):
            rank = code & 63
            if schedule:
                word = int.from_bytes(schedule[3 * rank:3 * rank + 3], "big")
                slot, at = word & 63, m["at"] + (word >> 6)
            else:
                slot = order[rank] - 1 if order else rank
                at = times[slot] if times else _time(m["at"])
            if not 0 <= slot < n:
                raise ValueError("Invalid frame slot")
            expires = at + ttl if ttl else _time(m.get("ex"))
            token = vector[slot * width:(slot + 1) * width]
            event_id = _uuid(token) if width == 16 else token
            body = self.decode(bodies[i], m.get("enc")) if separate else bodies[slot]
            extra = (fair["k"], costs[slot]) if fair else ()
            if dead:
                t = m.get("timeout")
                yield code >> 6, DeadLetter(event_id, m["kind"], body, at, expires,
                    1 if t else 0, "ack_timeout" if t else "expired",
                    t["due"] if t else expires, t.get("worker") if t else None, *extra)
            elif joint:
                yield FanoutEvent(event_id, m["kind"], body, at, expires, m["due"])
            else:
                yield Delivery(event_id, m["kind"], body, at, expires, 1,
                               m["root"] + SUFFIX[i], m["due"], *extra)

    def fanout(self, rows, groups, cache):
        for row in rows:
            meta = orjson.loads(row[0])
            if len(meta["roots"]) != 34 * len(groups):
                raise ValueError("Invalid fanout delivery")
            events = tuple(self._packet(row, meta, False, cache, True))
            yield FanoutBlock(groups, events, meta["roots"])

    def rows(self, rows, dead=False, cache=None, limit=None):
        if not isinstance(rows, list):
            raise RuntimeError("Invalid event rows")
        output, frames, ranked = [], None, None
        for row in rows:
            m = orjson.loads(row[0])
            if dead and len(row) == 5:
                if ranked is None:
                    ranked = {}
                ranked.update(self._packet(row, m, True))
            elif len(row) > 2 and row[2]:
                kind, extra = _fair(m[1]) if "#" in m[1] else (m[1], ())
                output.append(Delivery(row[2].decode(), kind, self.decode(row[1], m[4]),
                                       _time(m[2]), _time(m[3]), 1, m[6], m[7], *extra))
            elif len(row) > 3 or len(row) == 1 or m.get("ids"):
                output.extend(self._packet(row, m, False, cache))
            else:
                if m["pos"] is False:
                    body = self.decode(row[1], m.get("enc"))
                else:
                    key = m["body"]
                    if frames is None:
                        frames = {}
                    if row[1] is not None:
                        frames[key] = self.unpack(row[1])
                    body = frames[key][m["pos"]]
                kind, extra = _fair(m["kind"]) if "#" in m["kind"] else (m["kind"], ())
                args = (m["id"], kind, body, _time(m["at"]), _time(m["ex"]), int(m["attempt"]))
                if dead:
                    output.append(DeadLetter(*args, m["reason"], m["failed"], m.get("worker") or None, *extra))
                else:
                    output.append(Delivery(*args, m["receipt"], m["due"], *extra))
        if ranked:
            plain = iter(output)
            return [ranked[i] if i in ranked else next(plain) for i in range(len(output) + len(ranked))]
        if limit is not None and len(output) > limit:
            raise RuntimeError("Claim exceeds the requested limit")
        return output
