from __future__ import annotations

from struct import Struct
from functools import lru_cache
from base64 import b64decode, b64encode
from typing import NamedTuple
from zlib import crc32

import orjson
import zstandard as zstd

MAX_BYTES = 16 << 20
_MAGIC = b"\x89PGQ\r\n\x1a\n"
_HEADER = Struct(">8sBBI")
_ARRAY = Struct(">5I")
_U32 = Struct(">I")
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


def _time(value):
    return None if value is False else value


def _uuid(raw):
    h = raw.hex()
    return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:]}"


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

    def snapshot(self, lane, scheduled, joint=False):
        # Hold references across the await even if another claim evicts a frame.
        if not self.partial:
            return {}
        prefix = lane + ("|1|" if scheduled else "|0|") + ("0" if joint else "r")
        return {k: v for k, v in self.partial.items() if k.startswith(prefix)}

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
        parts = [_ARRAY.pack(1, 0, 17, len(events), 1)]
        size = 20 + 4 * len(events)
        last_length, header = -1, b""
        for event in events:
            payload = event.payload
            length = len(payload)
            size += length
            if size > MAX_BYTES:
                return None
            if length != last_length:
                last_length, header = length, _U32.pack(length)
            parts.append(header)
            parts.append(payload)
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
            vector, schedule, bodies = cached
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
            elif not cached and sum(map(len, bodies)) <= 131072:
                if len(self.partial) >= 16:
                    self.partial.pop(next(iter(self.partial)))
                self.partial[key] = (vector, schedule, bodies)
        times, order, ttl = m.get("times"), m.get("map"), m.get("ttl")
        if not (dead or joint or separate or order or times) and width == 16:
            root, kind, due = m["root"], m["kind"], m["due"]
            if schedule:
                base, ex = m["at"], _time(m.get("ex"))
                for i, pos in enumerate(range(start * 3, (start + count) * 3, 3)):
                    word = int.from_bytes(schedule[pos:pos + 3], "big")
                    slot, at = word & 63, base + (word >> 6)
                    if slot >= n:
                        raise ValueError("Invalid frame slot")
                    offset = slot * 16
                    yield Delivery(_uuid(vector[offset:offset + 16]), kind, bodies[slot],
                                   at, at + ttl if ttl else ex, 1, root + SUFFIX[i], due)
            else:
                at = _time(m["at"])
                ex = at + ttl if ttl else _time(m.get("ex"))
                for i, pos in enumerate(range(start, start + count)):
                    offset = pos * 16
                    yield Delivery(_uuid(vector[offset:offset + 16]), kind, bodies[pos],
                                   at, ex, 1, root + SUFFIX[i], due)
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
            if dead:
                t = m.get("timeout")
                yield code >> 6, DeadLetter(event_id, m["kind"], body, at, expires,
                    1 if t else 0, "ack_timeout" if t else "expired",
                    t["due"] if t else expires, t.get("worker") if t else None)
            elif joint:
                yield FanoutEvent(event_id, m["kind"], body, at, expires, m["due"])
            else:
                yield Delivery(event_id, m["kind"], body, at, expires, 1,
                               m["root"] + SUFFIX[i], m["due"])

    def fanout(self, rows, groups, cache):
        for row in rows:
            meta = orjson.loads(row[0])
            if len(meta["roots"]) != 34 * len(groups):
                raise ValueError("Invalid fanout delivery")
            events = tuple(self._packet(row, meta, False, cache, True))
            yield FanoutBlock(groups, events, meta["roots"])

    def rows(self, rows, dead=False, cache=None):
        output, frames, ranked = [], None, None
        for row in rows:
            m = orjson.loads(row[0])
            if dead and len(row) == 5:
                if ranked is None:
                    ranked = {}
                ranked.update(self._packet(row, m, True))
            elif len(row) > 2 and row[2]:
                output.append(Delivery(row[2].decode(), m[1], self.decode(row[1], m[4]),
                                       _time(m[2]), _time(m[3]), 1, m[6], m[7]))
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
                args = (m["id"], m["kind"], body, _time(m["at"]), _time(m["ex"]), int(m["attempt"]))
                if dead:
                    output.append(DeadLetter(*args, m["reason"], m["failed"], m.get("worker") or None))
                else:
                    output.append(Delivery(*args, m["receipt"], m["due"]))
        if ranked:
            plain = iter(output)
            return [ranked[i] if i in ranked else next(plain) for i in range(len(output) + len(ranked))]
        return output
