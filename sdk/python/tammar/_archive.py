"""Streaming Tammar pages and conditional S3 commits."""
from __future__ import annotations

import asyncio
import gzip
import inspect
import io
import re
import tempfile
import time
from base64 import b64encode
from hashlib import sha1, sha256
from struct import Struct
from uuid import uuid4

import orjson

from ._protocol import _key, lane_id, name, number
from ._workers import _call

_MIB = 1 << 20
_LIMIT = 64 * _MIB + 131104
_HOUR = 3600000
_MAGIC = b"TAMMAR-ARCHIVE/1\n", b"TAMMAR-ARCHIVE/2\n"
_PATH = re.compile(r"(group|dlq|bundle)/[a-f0-9]{64}/[a-f0-9]{64}\.tma\.gz")
_SHA = re.compile(r"[A-Za-z0-9+/]{43}=")
_METADATA = "tammar-data-sha256"
_SIZE, _ROW = Struct(">I"), Struct(">II")


async def _bounded(fn, *args, timeout=60):
    """Call a user store or sink hook with a deadline, so close cannot hang. Sync hooks run in a thread."""
    if inspect.iscoroutinefunction(fn):
        return await asyncio.wait_for(fn(*args), timeout)
    result = await asyncio.wait_for(asyncio.to_thread(fn, *args), timeout)
    return await asyncio.wait_for(result, timeout) if inspect.isawaitable(result) else result


def _target(t):
    kind = t["kind"]
    if kind == "group":
        key = _key(t["key"])
        return dict(id="g:" + key, key=key, kind=kind)
    lane = lane_id(t["lane"])
    if kind == "dlq" and "group" not in t:
        return dict(id="l:" + lane, lane=lane, kind=kind)
    if kind not in ("dlq", "consumer"):
        raise ValueError("Invalid retention target")
    group = name(t["group"])
    prefix = "p:" if kind == "consumer" else "d:"
    return dict(id=prefix + lane + ":" + group, lane=lane, name=group, kind="group" if kind == "consumer" else "dlq")


def _canonical(value):
    data = orjson.dumps(value, option=orjson.OPT_SORT_KEYS)
    if len(data) > 65536:
        raise ValueError("Archive header too large")
    return data


def _header(raw):
    if len(raw) > 65536:
        raise ValueError("Archive header too large")
    row = orjson.loads(raw)
    if not isinstance(row, dict) or not isinstance(row.get("id"), str) or not row["id"]:
        raise ValueError("Invalid archive header")
    return row


def _source(row):
    src = row.get("source")
    if (not isinstance(src, dict) or src.get("kind") not in ("dlq", "group")
            or not all(isinstance(src.get(k), str) for k in ("queue", "namespace"))
            or ("group" in src and not isinstance(src["group"], str))):
        raise ValueError("Invalid archive source")
    if "shard" in src:
        number(src["shard"], 0, 2**53 - 1)
    return src


def _decode(data, limit):
    number(limit, 1, 1024 * _MIB)
    if len(data) > 2 * limit + 64:
        raise ValueError("Compressed archive exceeds page limit")
    with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
        def take(n):
            if n > limit - stream.tell():
                raise ValueError("Archive exceeds page limit")
            b = stream.read(n)
            if len(b) != n:
                raise ValueError("Truncated archive")
            return b
        version = _MAGIC.index(take(len(_MAGIC[0]))) + 1
        page = _header(take(number(_SIZE.unpack(take(4))[0], 1, 65536)))
        source = _source(page)
        rows = []
        recent = {}
        while stream.peek(1):
            n, length = _ROW.unpack(take(8))
            row = _header(take(number(n, 1, 65536)))
            idx = len(rows)
            payload = take(length)
            if version == 2:
                src = _source(row)
                if (not idx and src != source or
                        any(src.get(key) != source.get(key) for key in ("namespace", "kind", "shard"))):
                    raise ValueError("Wrong bundle source")
                if "payloadRef" in row:
                    ref = number(row.pop("payloadRef"), max(0, idx - 8191), idx - 1)
                    if ref not in recent or length:
                        raise ValueError("Invalid payload reference")
                    prev = rows[ref]
                    if (prev["id"] != row["id"] or prev["source"]["queue"] != src["queue"]
                            or prev["source"].get("group") == src.get("group")):
                        raise ValueError("Invalid reference identity")
                    payload = prev["payload"]
                elif length:
                    recent[idx] = True
                recent.pop(idx - 8192, None)
            row["payload"] = payload
            rows.append(row)
    return dict(id=page["id"], version=version, source=source, records=rows)


def _checksum(digest):
    return b64encode(digest.digest()).decode()


def _status(error):
    return getattr(error, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode")


class _S3:
    def __init__(self, settings):
        self._options = settings
        self.bucket = settings["bucket"]
        self.prefix = settings.get("prefix", "tammar/archive/v1/")
        if self.prefix and not self.prefix.endswith("/"):
            self.prefix += "/"
        if not self.bucket or len(self.prefix.encode()) > 882:
            raise ValueError("Invalid S3 location")
        self.client = settings.get("client")
        self.max_bytes = number(settings.get("maxPageBytes", _LIMIT), 1, 1024 * _MIB)
        self.bundle = min(self.max_bytes, number(settings.get("bundleBytes", 8 * _MIB), 0, 1024 * _MIB))
        self.wait = number(settings.get("bundleWaitMs", 25), 0, 30000) / 1000
        self.temp = settings.get("temporaryDirectory")

    def _connect(self):
        if self.client is None:
            import boto3
            from botocore.config import Config
            s3 = {"addressing_style": "path"} if self._options.get("forcePathStyle") else {}
            cfg = Config(connect_timeout=5, read_timeout=20, retries={"total_max_attempts": 2}, s3=s3)
            self.client = boto3.session.Session().client("s3", region_name=self._options.get("region"),
                endpoint_url=self._options.get("endpoint"), config=cfg)
        return self.client

    def close(self):
        if self.client is not None and self._options.get("client") is None:
            self.client.close()

    def _target(self, record):
        key = record["key"]
        if (record["bucket"] != self.bucket or not key.startswith(self.prefix)
                or not _PATH.fullmatch(key[len(self.prefix):]) or not _SHA.fullmatch(record["checksumSHA256"])):
            raise ValueError("Invalid archive target or checksum")
        target = dict(Key=key, Bucket=self.bucket)
        if record.get("versionId"):
            target["VersionId"] = record["versionId"]
        return target

    def _head(self, target):
        try:
            return self._connect().head_object(**target, ChecksumMode="ENABLED")
        except Exception as error:
            if _status(error) != 404 and not ("VersionId" in target and _status(error) == 405):
                raise
            return None

    def recover(self, checkpoint, duration=None):
        target = self._target(checkpoint)
        limit = number(checkpoint["sourceLength"], 1, 1024 * _MIB)
        number(checkpoint["length"], 1, 2 * limit + 64)
        source = checkpoint["sourceChecksumSHA256"]
        if not _SHA.fullmatch(source):
            raise ValueError("Invalid source digest")
        head = self._head(target)
        if not head:
            return None
        etag, checksum, length = head["ETag"], head.get("ChecksumSHA256", ""), head["ContentLength"]
        if not _SHA.fullmatch(checksum) or not re.fullmatch(r'"[^"\r\n]+"', etag) or not 1 <= length <= 2 * limit + 64:
            raise ValueError("Unverifiable S3 object")
        receipt = dict(bucket=self.bucket, key=target["Key"], length=length, etag=etag, checksumSHA256=checksum,
                       lastModified=int(head["LastModified"].timestamp() * 1000))
        if "VersionId" in head:
            receipt["versionId"] = target["VersionId"] = head["VersionId"]
        if checksum != checkpoint["checksumSHA256"] or length != checkpoint["length"]:
            if head.get("Metadata", {}).get(_METADATA) != source:
                raise ValueError("Conflicting archive page")
            # Different gzip implementations may produce identical source bytes.
            wire, plain = sha256(), sha256()
            with tempfile.TemporaryFile(dir=self.temp) as file:
                body = self.client.get_object(**target, IfMatch=etag, ChecksumMode="ENABLED")["Body"]
                try:
                    for part in body.iter_chunks(65536):
                        if file.tell() + len(part) > length:
                            raise ValueError("S3 object exceeds declared size")
                        wire.update(part)
                        file.write(part)
                finally:
                    body.close()
                if file.tell() != length or _checksum(wire) != checksum:
                    raise ValueError("S3 object changed")
                file.seek(0)
                with gzip.GzipFile(fileobj=file) as decoded:
                    while chunk := decoded.read(65536):
                        if decoded.tell() > limit:
                            raise ValueError("Oversized archive")
                        plain.update(chunk)
                if _checksum(plain) != source:
                    raise ValueError("Conflicting archive page")
        if duration:
            receipt["expiresAt"] = max(receipt["lastModified"], time.time_ns() // 1000000) + duration
        return receipt

    def upload(self, file, checkpoint, duration):
        target = self._target(checkpoint)
        for attempt in range(3):
            file.seek(0)
            try:
                self._connect().put_object(**target, Body=file, IfNoneMatch="*",
                    ContentType="application/vnd.tammar.archive", ContentEncoding="gzip",
                    ContentLength=checkpoint["length"], ChecksumAlgorithm="SHA256",
                    ChecksumSHA256=checkpoint["checksumSHA256"],
                    Metadata={_METADATA: checkpoint["sourceChecksumSHA256"]})
            except Exception as error:
                code = _status(error)
                if code and code < 500 and code not in (404, 408, 409, 412, 425, 429):
                    raise
            receipt = self.recover(checkpoint, duration)
            if receipt:
                return receipt
            time.sleep(.03 * 2**attempt)
        raise RuntimeError("Could not confirm S3 write")

    def read_page(self, receipt):
        target = self._target(receipt)
        if "VersionId" not in target and receipt.get("etag"):
            target["IfMatch"] = receipt["etag"]
        try:
            body = self._connect().get_object(**target, ChecksumMode="ENABLED")["Body"]
        except Exception as error:
            if _status(error) in (404, 412):
                return None
            raise
        try:
            return body.read()
        finally:
            body.close()

    def delete(self, receipt):
        if "uncommitted" in receipt:
            receipt = self.recover(receipt["uncommitted"])
            if not receipt:
                return
        elif not receipt["lastModified"] < receipt["expiresAt"] <= time.time_ns() // 1000000:
            raise RuntimeError("Invalid archive expiry")
        target = self._target(receipt)
        head = self._head(target)
        if (not head or head.get("VersionId") != receipt.get("versionId") or head["ETag"] != receipt["etag"]
                or head.get("ChecksumSHA256") != receipt["checksumSHA256"] or head["ContentLength"] != receipt["length"]
                or int(head["LastModified"].timestamp() * 1000) != receipt["lastModified"]):
            return
        if not target.get("VersionId") or target["VersionId"] == "null":
            target["IfMatch"] = head["ETag"]
        try:
            self.client.delete_object(**target)
        except Exception as error:
            if _status(error) not in (404, 405, 412):
                raise


class _Page:
    def __init__(self, file, sink, identity, source, bundle):
        header = _canonical(dict(id=identity, source=source))
        scope = _canonical([source["namespace"], source["shard"]] if bundle else source)
        kind = "bundle" if bundle else source["kind"]
        self.key = f"{sink.prefix}{kind}/{sha256(scope).hexdigest()}/{sha256(header).hexdigest()}.tma.gz"
        self.limit = sink.max_bytes
        self.size, self.file = 0, file
        self.stream = gzip.GzipFile(fileobj=file, mode="wb", compresslevel=3, mtime=0)
        self.raw = sha256()
        self.refs = {} if bundle else None
        self.write(_MAGIC[int(bundle)] + _SIZE.pack(len(header)) + header)

    def write(self, data):
        self.size += len(data)
        if self.size > self.limit:
            raise ValueError("Archive exceeds maxPageBytes")
        self.raw.update(data)
        self.stream.write(data)

    def append(self, index, row, payload):
        header = _canonical(row)
        if self.refs is not None and payload:
            src = row["source"]
            key = src["queue"], row["id"], sha256(payload).digest()
            prior, group = self.refs.setdefault(key, (index, src.get("group")))
            if (group != src.get("group") and index - prior < 8192
                    and len(header) + len(str(prior)) + 14 <= 65536):
                header = _canonical(dict(row, payloadRef=prior))
                payload = b""
        self.write(_ROW.pack(len(header), len(payload)) + header)
        self.write(payload)

    def finish(self, bucket):
        self.stream.close()
        length = self.file.tell()
        self.file.seek(0)
        wire = sha256()
        while part := self.file.read(65536):
            wire.update(part)
        return dict(bucket=bucket, key=self.key, length=length, sourceLength=self.size,
                    checksumSHA256=_checksum(wire), sourceChecksumSHA256=_checksum(self.raw))


class Archive:
    def _setup_archive(self):
        config = self._config.get("retention", {})
        s3 = self._config.get("s3")
        self._sink = config.get("sink")
        if s3 is not None and self._sink is not None:
            raise ValueError("Configure only one archive sink")
        self._s3 = _S3(s3) if s3 is not None else None
        self._bundle = bool(self._s3 and self._s3.bundle)
        self._limit = number(config.get("pageSize", 512 if self._bundle else 128), 1, 512)
        self._memory = number(config.get("memoryBudgetBytes", 64 * _MIB), 24 * _MIB, 1024 * _MIB)
        cap = self._s3.bundle or self._s3.max_bytes if self._s3 else self._memory
        self._budget = min(self._memory // 4, cap, number(config.get("pageBytes", 4 * _MIB), 1, 32 * _MIB))
        self._pages = number(config.get("pagesPerTick", 8), 1, 1024)
        self._retaining = asyncio.Lock()
        self._next = 0

    async def set_retention(self, target, policy):
        action = policy["action"]
        if action not in ("keep", "discard", "archive"):
            raise ValueError("Unknown retention action")
        after = number(policy.get("after_ms", policy.get("afterMs", _HOUR)), 0, 87600 * _HOUR)
        payload = dict(_target(target), action=action, afterMs=after, revision=str(uuid4()))
        hours = policy.get("retention_hours", policy.get("retentionHours"))
        if hours is not None:
            if action != "archive" or type(hours) not in (int, float) or round(hours * _HOUR) / _HOUR != hours:
                raise ValueError("Expected archive retention in whole milliseconds")
            payload["duration"] = number(round(hours * _HOUR), 1, 49_999_999_999_999)
        await self._run("g:retention", {"policy": payload})
        self._retention = True
        self._retention_idle.reset()

    async def get_retention(self, target):
        await self.start()
        raw = await self._local(0, "r:policy", dict(id=_target(target)["id"], shard=0))
        if raw is None:
            return dict(action="keep", afterMs=_HOUR)
        row = orjson.loads(raw)
        policy = dict(action=row["action"], afterMs=row["afterMs"])
        if "duration" in row:
            policy["retentionHours"] = row["duration"] / _HOUR
        return policy

    async def read_archive_page(self, data, max_page_bytes=None):
        return await asyncio.to_thread(_decode, data, _LIMIT if max_page_bytes is None else max_page_bytes)

    def _readable(self):
        return bool(self._s3) or callable(getattr(self._sink, "read_page", None))

    async def _read_page(self, receipt):
        if self._s3:
            return await asyncio.wait_for(asyncio.to_thread(self._s3.read_page, receipt), 60)
        return await _bounded(self._sink.read_page, receipt)

    async def _maintenance_tick(self):
        """Run one timer sweep. Return whether it found anything to do."""
        if self._retaining.locked():
            return True
        stats = await self._sweep_pages(self._active(), self._pages, True)
        return stats["scanned"] + stats["expiredObjects"] > 0

    async def maintain_retention(self, max_pages=None):
        shards = await self.refresh_assignment()
        pages = self._pages if max_pages is None else number(max_pages, 1, 1024)
        return await self._track(self._sweep_pages(shards, pages, False))

    async def _until_closed(self, job):
        """Drop a wait or upload once the queue starts to close. An interrupted page stays queued for the next worker."""
        task, stop = asyncio.ensure_future(job), asyncio.ensure_future(self._stop.wait())
        try:
            await asyncio.wait((task, stop), return_when=asyncio.FIRST_COMPLETED)
            if not task.done():
                task.cancel()
                await asyncio.wait((task,))
                if task.cancelled():
                    raise RuntimeError("Queue closed")
            return task.result()
        finally:
            task.cancel()
            stop.cancel()

    async def _sweep_pages(self, shards, pages, automatic):
        stats = dict(scanned=0, archived=0, discarded=0, expiredObjects=0)
        async with self._retaining:
            try:
                await self._visit_pages(shards, pages, automatic, stats)
            except Exception:
                if not self._stop.is_set():
                    raise
        return stats

    async def _visit_pages(self, shards, pages, automatic, stats):
        delete = getattr(self._sink, "delete_expired", None)
        # Leave a shard after one full turn of its policies finds nothing.
        left, checked, starts, visits, turns = list(shards), set(), {}, 0, 0
        while visits < pages and left and not self._stop.is_set():
            at = self._next % len(left)
            i = left[at]
            self._next += 1
            if i not in checked and (self._s3 or delete):
                due = await self._local(i, "r:due", dict(shard=i, limit=4))
                if len(due) < 4:
                    checked.add(i)
                for raw in due:
                    key = dict(shard=i, receipt=raw.decode())
                    try:
                        if self._s3:
                            await self._until_closed(asyncio.to_thread(self._s3.delete, orjson.loads(raw)))
                        else:
                            await self._until_closed(_call(delete, orjson.loads(raw)))
                    except Exception:
                        await self._local(i, "r:defer", key)
                        raise
                    stats["expiredObjects"] += await self._local(i, "r:deleted", key)
            lease = dict(shard=i, token=str(uuid4()))
            raw = await self._local(i, "r:next", {**lease, "archive": bool(self._s3 or self._sink),
                "bundle": self._bundle, "limit": self._limit, "budget": self._budget, "leaseMs": 120000,
                "from": starts.get(i, "")})
            job = orjson.loads(raw) if raw else {}
            if "id" not in job:
                if "from" in job and turns < 1024:
                    turns += 1
                    starts[i] = job["from"]
                elif i in checked or not (self._s3 or delete):
                    del left[at]
                continue
            lease["id"] = job["id"]
            stats["scanned"] += 1
            # Discarding uploads nothing, so it does not use up a timer sweep.
            visits += not automatic or job["action"] == "archive"
            try:
                op = "e:retire" if job.get("gid") else "l:retire"
                if job["action"] == "discard":
                    count = await self._local(i, op, lease)
                    stats["discarded"] += count
                else:
                    count = await self._archive(i, lease, job, op, automatic)
                    stats["archived"] += count
                # Past the page limit, finish the current turn of the policies without starting another.
                if count and stats["scanned"] <= pages:
                    starts.pop(i, None)
                else:
                    starts.setdefault(i, "\0" + job["id"])
            finally:
                await self._local(i, "r:release", lease)

    async def _archive(self, i, lease, job, op, automatic):
        duration = job.get("duration")
        previous = job.get("checkpoint")

        async def cancel():
            await self._local(i, "r:cancel", lease)
            return 0

        async def commit(receipt, stamp, count):
            if not receipt.get("key") or not receipt.get("checksumSHA256"):
                raise ValueError("Invalid archive receipt")
            p = dict(lease, stamp=stamp, count=count)
            if duration:
                p.update(expires=number(receipt["expiresAt"], 1, 2**53 - 1), receipt=orjson.dumps(receipt).decode())
            indexes = ()
            # A paused subscription's pages stay listed so that resuming can restore them.
            if job["id"].startswith("p:") and self._readable():
                p["archived"] = orjson.dumps(receipt).decode()
                indexes = ("legacy:ready", "legacy:dead", "retention:expiry", "archived:" + job["id"])
            result = await self._local(i, op, p, indexes=indexes)
            return result or await cancel()

        if previous:
            if not self._s3:
                raise RuntimeError("Archive retry requires the original S3 sink")
            receipt = await self._until_closed(asyncio.to_thread(self._s3.recover, previous, duration))
            if receipt:
                return await commit(receipt, job["digest"], job["limit"])
        wait = automatic and self._bundle and not job.get("digest") and self._s3.wait
        args = dict(lease, stream=True, memory=self._memory)
        data = await self._local(i, op, dict(args, collect=bool(wait)))
        if wait and data == -1:
            await self._until_closed(asyncio.sleep(wait))
            data = await self._local(i, op, args)
        if isinstance(data, int):
            return await cancel() if job.get("digest") else 0
        digest, entries = data[0].decode(), data[1]
        if job.get("digest", digest) != digest:
            return await cancel()
        identity = sha256(orjson.dumps([job["id"], job["revision"], job.get("generation"), job["page"], digest])).hexdigest()

        def source(route):
            row = dict(kind=job["kind"], namespace=self._namespace, queue=route["lane"], shard=i)
            if "name" in route:
                row["group"] = route["name"]
            return row

        stage = dict(lease, digest=digest, count=len(entries))
        sources = [source(row) for row in job.get("sources", ())]
        if sources:
            stage["counts"] = [0] * len(sources)
            for _, _, index in entries:
                stage["counts"][index - 1] += 1
        first = sources[entries[0][2] - 1] if sources else source(job)
        records = self._records(i, lease, data, job, sources)
        if self._s3:
            with tempfile.TemporaryFile(dir=self._s3.temp) as file:
                page = _Page(file, self._s3, identity, first, bool(sources))
                batch, size, index = [], 0, 0

                def flush():
                    for item in batch:
                        page.append(*item)
                    batch.clear()

                async for row, payload in records:
                    batch.append((index, row, payload))
                    size += len(payload)
                    index += 1
                    if size >= _MIB:
                        await asyncio.to_thread(flush)
                        size = 0
                await asyncio.to_thread(flush)
                cp = await asyncio.to_thread(page.finish, self._s3.bucket)
                if previous and any(previous[k] != cp[k] for k in ("key", "bucket", "sourceChecksumSHA256")):
                    raise RuntimeError("Archive retry changed target or contents")
                if not await self._local(i, "r:stage", dict(stage, checkpoint=cp)):
                    raise RuntimeError("Archive source changed")
                receipt = await self._until_closed(asyncio.to_thread(self._s3.upload, file, cp, duration))
        else:
            if not self._sink or (duration and not hasattr(self._sink, "delete_expired")):
                raise RuntimeError("Archive requires a compatible sink")
            if not await self._local(i, "r:stage", stage):
                raise RuntimeError("Archive source changed")
            delivered = 0
            async def stream():
                nonlocal delivered
                async for row, payload in records:
                    delivered += 1
                    yield dict(row, payload=payload)
            receipt = await self._until_closed(_call(self._sink.write_page, dict(id=identity, source=first,
                retentionHours=duration / _HOUR if duration else None, records=stream())))
            if delivered != len(entries):
                raise RuntimeError("Archive sink did not consume the complete page")
        return await commit(receipt, digest, len(entries))

    async def _records(self, i, lease, data, job, sources):
        stamp, entries, bodies, _, descriptors = data
        last, parts = 0, None
        for entry in entries:
            header, index = entry[:2]
            src = sources[entry[2] - 1] if sources else None
            values = orjson.loads(header)
            uid, kind, at, ex, attempt, failed, reason, worker, encoded, pos, block, slot, err, missing = (values + [None] * 14)[:14]
            meta = dict(groupKey=job.get("key"), type=kind, scheduledAt=at, expiresAt=ex, attempt=attempt,
                        failedAt=failed, reason=reason or None, worker=worker or None, block=block or None,
                        slot=slot, error=err or None, payloadExpired=missing or None)
            row = dict(id=uid, metadata={k:v for k,v in meta.items() if v is not False and v is not None})
            if src:
                row["source"] = src
            if pos is not False and last == index:
                yield row, parts[pos]
                continue
            if bodies:
                raw = bodies[index - 1]
            else:
                size, digest, *_ = descriptors[index - 1]
                number(size, 0, self._memory)
                buffer = bytearray()
                check = sha1(usedforsecurity=False)
                step = 2 * _MIB
                for offset in range(0, size, step):
                    length = min(size - offset, step)
                    chunk = await self._local(i, "r:chunk", dict(lease, stamp=stamp.decode(), index=index,
                                                              offset=offset, length=length))
                    if not isinstance(chunk, bytes) or len(chunk) != length:
                        raise RuntimeError("Archive source changed")
                    check.update(chunk)
                    buffer.extend(chunk)
                if check.hexdigest().encode() != digest:
                    raise ValueError("Archive digest mismatch")
                raw = bytes(buffer)
                del buffer
            if pos is not False:
                parts = self._codec.unpack(raw)
                last = index
                raw = parts[pos]
            elif encoded and not missing:
                event = src.get("group") if src else job.get("gid")
                raw = self._codec.decode_text(raw) if not event and kind in ("t", "T") else self._codec.decode(raw, True)
            yield row, raw
