"""Container tests for persistence and restore on resume. Mirrors test/persistence.mjs.

TAMMAR_TEST_CONTAINER=1 python -m unittest discover -s sdk/python/tests
Set TAMMAR_TEST_S3=http://host:port to run the S3 cases against a path-style mock.
"""
import asyncio
import io
import os
import time
import unittest
from types import SimpleNamespace
from uuid import uuid4

import orjson
from redis.asyncio import Redis

from tammar import DistributedQueue, Event, MemoryPersistenceStore, S3PersistenceStore
from tammar._archive import _Page
from tammar._persistence import Persistence, persistence_options

URL = os.environ.get("VALKEY_URL", "redis://127.0.0.1:6379")
S3 = os.environ.get("TAMMAR_TEST_S3")
AGE_MS = 20


def namespace():
    return "pypersist" + os.urandom(8).hex()


def job(at=None):
    return Event(str(uuid4()), "job", os.urandom(48), at)


def ids(rows):
    return sorted(row.event_id for row in rows)


def now():
    return time.time_ns() // 1000000


async def wait_until(deadline):
    while (left := deadline - now()) > 0:
        await asyncio.sleep(left / 1000)


class MemorySink:
    prefix, max_bytes = "mem/", 1 << 26

    def __init__(self):
        self.pages = {}

    async def write_page(self, page):
        file = io.BytesIO()
        out = _Page(file, self, page["id"], page["source"], False)
        index = 0
        async for record in page["records"]:
            payload = record.pop("payload")
            out.append(index, record, payload)
            index += 1
        out.finish("mem")
        key = f"page{len(self.pages)}"
        self.pages[key] = file.getvalue()
        return dict(key=key, checksumSHA256="x" * 43 + "=")

    async def read_page(self, receipt):
        return self.pages.get(receipt["key"])


class FlakyStore(MemoryPersistenceStore):
    failures = 0

    async def delete(self, key):
        if self.failures:
            self.failures -= 1
            raise ConnectionError("S3 is unavailable")
        await super().delete(key)


def s3_client():
    import boto3
    from botocore.config import Config
    # Fake credentials for the local mock only.
    return boto3.session.Session(aws_access_key_id="test", aws_secret_access_key="test").client(
        "s3", region_name="us-east-1", endpoint_url=S3, config=Config(s3={"addressing_style": "path"}))


@unittest.skipUnless(os.environ.get("TAMMAR_TEST_CONTAINER") == "1", "needs a Valkey container")
class PersistenceTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis = Redis.from_url(URL)
        self.queues = []

    async def asyncTearDown(self):
        for q in self.queues:
            await q.aclose()
        await self.redis.aclose()

    def open(self, name, store=None, *, age_ms=AGE_MS, **options):
        if store:
            options["persistence"] = dict(store=store, age_ms=age_ms, interval_ms=3_600_000, sweep_ms=3_600_000)
        q = DistributedQueue([URL] * options.pop("width", 1), namespace=name, maintenance_interval_ms=0, **options)
        self.queues.append(q)
        return q

    async def open_fresh(self, name, store, **options):
        # Complete the first scan before publishing any members of a batch.
        q = self.open(name, store, **options)
        await q.maintain_persistence()
        return q

    async def wipe(self, name):
        """Lose every key of the namespace, as a failed cache node would."""
        keys = [k async for k in self.redis.scan_iter(match=f"*{name}*", count=1000)]
        if keys:
            await self.redis.delete(*keys)

    async def usage(self, name):
        return await self.redis.eval("""local n=0
            for _,k in ipairs(redis.call('KEYS',ARGV[1])) do n=n+redis.call('MEMORY','USAGE',k,'SAMPLES',0) end
            return n""", 0, f"*{name}*")

    async def drain(self, q, lane, group, *, limit=1):
        seen = []
        for scheduled in (False, True):
            while rows := await q.consume_events(lane, group, limit, scheduled=scheduled):
                self.assertEqual(await q.ack_events(lane, group, [row.receipt for row in rows]), len(rows))
                seen.extend(rows)
        return seen

    async def read_prefix(self, q, group):
        rows = await q.consume_events(1, group, 10)
        self.assertEqual(len(rows), 10)
        seen = {row.event_id for row in rows}
        self.assertEqual(len(seen), 10)
        self.assertEqual(await q.ack_events(1, group, [row.receipt for row in rows]), 10)
        return seen

    async def test_off_by_default(self):
        name = namespace()
        q = self.open(name)
        await q.create_consumer_group(1, "a")
        await q.publish_event(1, job())
        self.assertIsNone(await self.redis.hget(q._nodes[0].control[4], "#persist"))
        with self.assertRaisesRegex(RuntimeError, "not configured"):
            await q.maintain_persistence()

    async def test_young_jobs_stay_unsaved(self):
        store = MemoryPersistenceStore()
        q = self.open(namespace(), store, age_ms=60_000)
        await q.create_consumer_group(1, "a")
        await q.publish_event(1, job())
        for sweep in (False, True):
            await q.maintain_persistence(sweep=sweep)
            self.assertEqual(await store.list(""), [])

    async def survive(self, store, width=1):
        name = namespace()
        q = await self.open_fresh(name, store, width=width)
        await q.create_consumer_group(1, "a", max_retries=3, ack_timeout_ms=60_000)
        await q.create_consumer_group(1, "b")
        await q.create_consumer_group(2, "solo")
        shared = [job() for _ in range(3)]
        solo = [job(), job(now() - 60_000)]
        for e in shared:
            await q.publish_event(1, e)
        await q.publish_event(2, solo[0])
        await q.publish_event(2, solo[1])
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        saved = len(await store.list(""))
        self.assertGreaterEqual(saved, 1)
        # A job finished before the loss can return, but none of the waiting ones may be lost.
        self.assertEqual(ids(await self.drain(q, 1, "b")), ids(shared))
        await q.maintain_persistence()
        self.assertEqual(len(await store.list("")), saved, "a scan saves only new members")

        await self.wipe(name)
        peer = self.open(name, store, width=width)
        await peer.maintain_persistence()
        a = await self.drain(peer, 1, "a")
        self.assertEqual(ids(a), ids(shared))
        payloads = {e.event_id: e.payload for e in shared}
        for row in a:
            self.assertEqual(row.payload, payloads[row.event_id])
        self.assertEqual(ids(await self.drain(peer, 1, "b")), ids(shared))
        self.assertEqual(ids(await self.drain(peer, 2, "solo")), ids(solo))
        return peer

    async def test_old_jobs_survive(self):
        peer = await self.survive(MemoryPersistenceStore())
        self.assertIsNotNone(await self.redis.hget(peer._nodes[0].control[4], "#persist"))

    async def test_old_jobs_survive_on_logical_shards(self):
        await self.survive(MemoryPersistenceStore(), width=4)

    async def test_sweep_saves_stragglers_and_deletes_finished_objects(self):
        name = namespace()
        store = MemoryPersistenceStore()
        q = await self.open_fresh(name, store)
        await q.create_consumer_group(1, "a", ack_timeout_ms=10, max_retries=5, retry_delay_ms=0)
        early = job()
        await q.publish_event(1, early)
        claimed = await q.consume_event(1, "a")
        self.assertEqual(claimed.event_id, early.event_id)
        await asyncio.sleep(.02)
        late = job()
        await q.publish_event(1, late)
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        self.assertEqual(len(store.objects), 1)
        # The expired lease requeues the early job at its old deadline, behind the scan cursor.
        await q.maintain_consumer_events()
        await q.maintain_persistence()
        self.assertEqual(len(store.objects), 1, "a scan never looks behind its cursor")
        await q.invoke("maintainPersistence", {"sweep": True})
        self.assertEqual(len(store.objects), 2)

        await self.wipe(name)
        peer = self.open(name, store)
        await peer.maintain_persistence()
        self.assertEqual(ids(await self.drain(peer, 1, "a")), sorted([early.event_id, late.event_id]))
        await wait_until(now() + AGE_MS)
        await peer.maintain_persistence(sweep=True)
        self.assertEqual(len(store.objects), 0, "finished objects and the old epoch are deleted")

    async def test_packed_batches_and_future_schedules(self):
        name = namespace()
        store = MemoryPersistenceStore()
        q = await self.open_fresh(name, store)
        await q.create_consumer_group(3, "a")
        await q.create_consumer_group(3, "b")
        batch = [job() for _ in range(50)]
        await q.publish_events(3, batch)
        # Items scheduled apart are saved one by one.
        spread = [job(now() - 1000 * (i + 1)) for i in range(5)]
        await q.publish_events(3, spread)
        await q.publish_event(3, job(now() + 3_600_000))
        await q.flush()
        # Part of a frame is already claimed. Only the rest is saved.
        claimed, = await q.consume_events(3, "b", 1)
        self.assertTrue(await q.ack_event(3, "b", claimed.receipt))
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        await self.wipe(name)
        peer = self.open(name, store)
        await peer.maintain_persistence()
        both = batch + spread
        self.assertEqual(ids(await self.drain(peer, 3, "a")), ids(both))
        self.assertEqual(ids(await self.drain(peer, 3, "b")),
                         ids([e for e in both if e.event_id != claimed.event_id]))

    async def test_one_holder_per_shard(self):
        name = namespace()
        store = MemoryPersistenceStore()
        a = await self.open_fresh(name, store)
        b = self.open(name, store)
        await a.create_consumer_group(1, "a")
        for _ in range(3):
            await a.publish_event(1, job())
        await wait_until(now() + AGE_MS)
        await a.maintain_persistence()
        await b.maintain_persistence()
        self.assertEqual(len(store.objects), 1)
        old, = store.objects
        await a.aclose()
        await b.maintain_persistence()
        self.assertEqual(len(store.objects), 2)
        await wait_until(now() + AGE_MS)
        await b.maintain_persistence(sweep=True)
        self.assertEqual(len(store.objects), 1)
        self.assertNotIn(old, store.objects)

    async def test_lapsed_lease_keeps_its_epoch(self):
        name = namespace()
        store = MemoryPersistenceStore()
        q = await self.open_fresh(name, store)
        await q.create_consumer_group(1, "a")
        await q.publish_event(1, job())
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        groups = q._nodes[0].control[4]
        marker, lease = await self.redis.hmget(groups, "#persist", "#persist:lease")
        # Expire the lease as a long pause between ticks would.
        await self.redis.hset(groups, "#persist:lease", lease.rsplit(b"|", 1)[0] + b"|1")
        await q.publish_event(1, job())
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        self.assertEqual(await self.redis.hget(groups, "#persist"), marker)
        self.assertEqual(len(store.objects), 2, "only the new job is written")
        self.assertTrue(all(f"/{marker.decode()}/" in key for key in store.objects))

    async def test_interrupted_recovery_restores_each_job_once(self):
        name = namespace()
        store = MemoryPersistenceStore()
        q = await self.open_fresh(name, store)
        await q.create_consumer_group(1, "a")
        jobs = [job() for _ in range(600)]
        for e in jobs:
            await q.publish_event(1, e)
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        await self.wipe(name)
        errors = []
        peer = self.open(name, store, on_idle_error=errors.append)
        # Fail every batch after the first 256 items until the connection returns.
        local, calls, failing = peer._local, 0, True

        async def flaky(index, op, *args, **kwargs):
            nonlocal calls
            if op == "e:restore" and failing:
                calls += 1
                if calls > 1:
                    raise ConnectionError("lost connection")
            return await local(index, op, *args, **kwargs)
        peer._local = flaky
        # The background pass or this call meets the failure. Either way the next pass continues.
        try:
            await peer.maintain_persistence()
        except ConnectionError as error:
            errors.append(error)
        self.assertRegex(" ".join(map(str, errors)), "lost connection")
        # Jobs finished in between must not return when the recovery continues.
        first = await self.drain(peer, 1, "a", limit=512)
        self.assertEqual(len(first), 256)
        failing = False
        await peer.maintain_persistence()
        first.extend(await self.drain(peer, 1, "a", limit=512))
        self.assertEqual(ids(first), ids(jobs))

    async def test_large_payloads_end_a_page_before_the_object_limit(self):
        store = MemoryPersistenceStore()
        q = await self.open_fresh(namespace(), store)
        await q.create_consumer_group(1, "a")
        for _ in range(20):
            await q.publish_event(1, Event(str(uuid4()), "job", os.urandom(1 << 20)))
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        sizes = [len(body) for body in store.objects.values()]
        self.assertEqual(len(sizes), 3)
        self.assertTrue(all(n <= 9 << 20 for n in sizes), sizes)

    async def test_failed_delete_is_retried(self):
        store = FlakyStore()
        q = await self.open_fresh(namespace(), store)
        await q.create_consumer_group(1, "a")
        await q.publish_event(1, job())
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        await self.drain(q, 1, "a")
        store.failures = 1
        with self.assertRaises(ConnectionError):
            await q.maintain_persistence(sweep=True)
        self.assertEqual(len(store.objects), 1)
        await q.maintain_persistence(sweep=True)
        self.assertEqual(store.objects, {}, "the next sweep deletes it")

    async def test_job_saved_by_two_epochs_runs_once(self):
        name = namespace()
        store = MemoryPersistenceStore()
        a = await self.open_fresh(name, store)
        await a.create_consumer_group(1, "a")
        x = job()
        await a.publish_event(1, x)
        await wait_until(now() + AGE_MS)
        await a.maintain_persistence()
        await a.aclose()
        b = self.open(name, store)
        await b.maintain_persistence()
        self.assertEqual(len(store.objects), 2)
        await b.aclose()
        await self.wipe(name)
        peer = self.open(name, store)
        local, seen, first = peer._local, [], True

        # The job finishes between the two objects.
        async def run(index, op, *args, **kwargs):
            nonlocal first
            reply = await local(index, op, *args, **kwargs)
            if op == "e:restore" and first:
                first = False
                seen.extend(await self.drain(peer, 1, "a"))
            return reply
        peer._local = run
        await peer.maintain_persistence()
        seen.extend(await self.drain(peer, 1, "a"))
        self.assertEqual(ids(seen), [x.event_id])

    async def test_failed_write_after_recovery_keeps_recovered_objects(self):
        name = namespace()
        store = MemoryPersistenceStore()
        q = await self.open_fresh(name, store)
        await q.create_consumer_group(1, "a")
        await q.publish_event(1, job())
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        saved = list(store.objects)
        await q.aclose()
        await self.wipe(name)
        # Restored jobs stay young for a minute, so only the recovered object holds them.
        peer = self.open(name, persistence=dict(store=store, age_ms=60_000, interval_ms=3_600_000,
                                                sweep_ms=3_600_000))
        await peer.maintain_persistence()
        await peer.publish_event(1, job(now() - 120_000))
        put = store.put

        async def fail(key, body):
            store.put = put
            raise ConnectionError("put failed")
        store.put = fail
        with self.assertRaisesRegex(ConnectionError, "put failed"):
            await peer.maintain_persistence(sweep=True)
        await peer.maintain_persistence(sweep=True)
        self.assertTrue(all(key in store.objects for key in saved))

    async def test_sweep_strays_share_objects(self):
        store = MemoryPersistenceStore()
        q = await self.open_fresh(namespace(), store)
        await q.create_consumer_group(1, "a")
        for _ in range(3000):
            self.assertTrue(await q.publish_event(1, job()))
        await wait_until(now() + AGE_MS)
        self.assertEqual(len(store.objects), 0)
        await q.maintain_persistence(sweep=True)
        self.assertEqual(len(store.objects), 1)

    async def archived_restore(self, **options):
        name = namespace()
        q = self.open(name, **options)
        await q.create_consumer_group(1, "a")
        await q.create_consumer_group(1, "b")
        await q.set_retention({"kind": "consumer", "lane": 1, "group": "a"}, {"action": "archive", "after_ms": 0})
        archived = [job() for _ in range(3)]
        for e in archived:
            await q.publish_event(1, e)
        packed = [job() for _ in range(4)]
        await q.publish_events(1, packed)
        await q.flush()
        await q.pause_consumer_group(1, "a")
        self.assertEqual((await q.maintain_retention(8))["archived"], 7)
        newer = job()
        await q.publish_event(1, newer)
        await q.resume_consumer_group(1, "a", restore=True)
        # Packed events stay live for b, so they wait until b finishes them.
        first = []
        while row := await q.consume_event(1, "a"):
            first.append(row.event_id)
            await q.ack_event(1, "a", row.receipt)
        self.assertEqual(first[:3], [e.event_id for e in archived])
        self.assertEqual(first[-1], newer.event_id)
        self.assertEqual(len(first), 4)
        self.assertEqual(len(set(ids(await self.drain(q, 1, "b")))), 8)
        self.assertEqual(await q.restore_consumer_group(1, "a"), dict(restored=4, pending=0))
        self.assertEqual(ids(await self.drain(q, 1, "a")), ids(packed))
        # Every page finished, so a later call restores nothing twice.
        self.assertEqual(await q.restore_consumer_group(1, "a"), dict(restored=0, pending=0))

    async def test_resume_restores_archived_jobs_first(self):
        await self.archived_restore(retention={"sink": MemorySink()})

    async def test_maintenance_finishes_pending_restores(self):
        name = namespace()
        q = self.open(name, retention={"sink": MemorySink()})
        await q.create_consumer_group(1, "a")
        await q.create_consumer_group(1, "b")
        await q.set_retention({"kind": "consumer", "lane": 1, "group": "a"}, {"action": "archive", "after_ms": 0})
        packed = [job() for _ in range(4)]
        await q.publish_events(1, packed)
        await q.pause_consumer_group(1, "a")
        self.assertEqual((await q.maintain_retention(8))["archived"], 4)
        await q.invoke("resumeConsumerGroup", 1, "a", {"restore": True})
        self.assertIsNone(await q.consume_event(1, "a"))
        self.assertEqual(len(await self.drain(q, 1, "b")), 4)
        # A pending restore waits 30 s before the next try.
        await q._maintenance_tick()
        self.assertIsNone(await q.consume_event(1, "a"))
        await self.redis.zadd(q._nodes[0].prefix + "restores", {"p:1:a": 0}, xx=True)
        await q._maintenance_tick()
        self.assertEqual(ids(await self.drain(q, 1, "a")), ids(packed))

    async def test_damaged_archive_page_is_skipped(self):
        errors = []
        sink = MemorySink()
        q = self.open(namespace(), retention={"sink": sink}, on_idle_error=errors.append)
        await q.create_consumer_group(1, "a")
        await q.set_retention({"kind": "consumer", "lane": 1, "group": "a"}, {"action": "archive", "after_ms": 0})
        await q.publish_event(1, job())
        await q.pause_consumer_group(1, "a")
        self.assertEqual((await q.maintain_retention(8))["archived"], 1)
        sink.pages["page0"] = b"not a page"
        await q.resume_consumer_group(1, "a", restore=True)
        self.assertRegex(str(errors[0]), "damaged archive page")
        self.assertIsNone(await q.consume_event(1, "a"))
        self.assertEqual(await q.restore_consumer_group(1, "a"), dict(restored=0, pending=0))
        self.assertEqual(len(errors), 1, "a skipped page is not read again")

    async def test_second_pause_before_restore_finishes(self):
        name = namespace()
        q = self.open(name, retention={"sink": MemorySink()})
        await q.create_consumer_group(1, "a")
        await q.create_consumer_group(1, "b")
        await q.set_retention({"kind": "consumer", "lane": 1, "group": "a"}, {"action": "archive", "after_ms": 0})
        packed = [job() for _ in range(4)]
        await q.publish_events(1, packed)
        await q.pause_consumer_group(1, "a")
        await q.maintain_retention(8)
        # b still holds the packed events, so the restore waits.
        await q.resume_consumer_group(1, "a", restore=True)
        await q.pause_consumer_group(1, "a")
        second = [job() for _ in range(3)]
        for e in second:
            await q.publish_event(1, e)
        await q.maintain_retention(8)
        await q.resume_consumer_group(1, "a", restore=True)
        seen = await self.drain(q, 1, "a")
        self.assertEqual(ids(seen), ids(second))
        await self.drain(q, 1, "b")
        await q.restore_consumer_group(1, "a")
        seen += await self.drain(q, 1, "a")
        self.assertEqual(ids(seen), ids(packed + second))
        prefix = q._nodes[0].prefix
        self.assertEqual(await self.redis.exists(prefix + "archived:p:1:a", prefix + "restores"), 0)

    async def test_restore_onto_live_event_keeps_finished_receipts(self):
        name = namespace()
        q = self.open(name, retention={"sink": MemorySink()}, completion_grace_ms=0)
        for g in "abc":
            await q.create_consumer_group(1, g)
        # A waiting job on another lane keeps the state hash.
        await q.create_consumer_group(2, "z")
        await q.publish_event(2, job())
        await q.set_retention({"kind": "consumer", "lane": 1, "group": "a"}, {"action": "archive", "after_ms": 0})
        await q.publish_event(1, job())
        await q.pause_consumer_group(1, "a")
        await q.maintain_retention(8)
        b = await q.consume_event(1, "b")
        await q.ack_event(1, "b", b.receipt)
        await q.resume_consumer_group(1, "a", restore=True)
        await self.drain(q, 1, "a")
        await self.drain(q, 1, "c")
        fields = await self.redis.hkeys(q._nodes[0].control[0])
        self.assertEqual([f for f in fields if f.startswith(b"t:")], [])

    async def test_page_is_restored_once(self):
        name = namespace()
        q = self.open(name, retention={"sink": MemorySink()})
        await q.create_consumer_group(1, "a")
        await q.set_retention({"kind": "consumer", "lane": 1, "group": "a"}, {"action": "archive", "after_ms": 0})
        e = job()
        await q.publish_event(1, e)
        await q.pause_consumer_group(1, "a")
        self.assertEqual((await q.maintain_retention(8))["archived"], 1)
        await q.resume_consumer_group(1, "a", restore=True)
        self.assertEqual(ids(await self.drain(q, 1, "a")), [e.event_id])
        self.assertEqual(await q.restore_consumer_group(1, "a"), dict(restored=0, pending=0))
        self.assertIsNone(await q.consume_event(1, "a"))
        # A second pause archives into a new list that only the next resume restores.
        await q.pause_consumer_group(1, "a")
        nxt = job()
        await q.publish_event(1, nxt)
        self.assertEqual((await q.maintain_retention(8))["archived"], 1)
        await q.resume_consumer_group(1, "a", restore=True)
        self.assertEqual(ids(await self.drain(q, 1, "a")), [nxt.event_id])

    async def test_damaged_object_is_skipped(self):
        await self.damaged(lambda raw: b"not an object")

    async def test_damaged_payload_is_skipped(self):
        def damage(raw):
            # Mark the first payload as a packed frame, so that only its decoding fails.
            end = 21 + int.from_bytes(raw[17:21], "big")
            header = orjson.loads(raw[21:end])
            header["entries"][0][0][9] = 0
            body = orjson.dumps(header)
            return raw[:17] + len(body).to_bytes(4, "big") + body + raw[end:]
        await self.damaged(damage)

    async def test_invalid_job_id_is_skipped(self):
        def damage(raw):
            end = 21 + int.from_bytes(raw[17:21], "big")
            header = orjson.loads(raw[21:end])
            header["entries"][0][0][0] = "not-a-job-id"
            body = orjson.dumps(header)
            return raw[:17] + len(body).to_bytes(4, "big") + body + raw[end:]
        await self.damaged(damage)

    async def damaged(self, damage):
        name = namespace()
        store = MemoryPersistenceStore()
        q = await self.open_fresh(name, store)
        await q.create_consumer_group(1, "a")
        first = job()
        await q.publish_event(1, first)
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        second = job()
        await q.publish_event(1, second)
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        self.assertEqual(len(store.objects), 2)
        damaged = min(store.objects)
        store.objects[damaged] = damage(store.objects[damaged])
        await self.wipe(name)
        errors = []
        peer = self.open(name, store, on_idle_error=errors.append)
        await peer.maintain_persistence()
        self.assertEqual(ids(await self.drain(peer, 1, "a")), [second.event_id])
        self.assertRegex(str(errors[0]), "damaged")

    async def test_only_objects_signed_for_their_key_are_restored(self):
        name, store = namespace(), MemoryPersistenceStore()

        def signed(**options):
            settings = dict(store=store, age_ms=AGE_MS, interval_ms=3600000, sweep_ms=3600000, secret="s" * 32)
            q = DistributedQueue([URL], namespace=name, maintenance_interval_ms=0, persistence=settings, **options)
            self.addAsyncCleanup(q.aclose)
            return q
        q = signed()
        await q.maintain_persistence()
        await q.create_consumer_group(1, "a")
        jobs = [job() for _ in range(4)]
        for event in jobs:
            await q.publish_event(1, event)
            await wait_until(now() + AGE_MS)
            await q.maintain_persistence()
        objects = store.objects
        keys = sorted(objects)
        self.assertEqual(len(keys), 4)
        objects[keys[0]] = objects[keys[0]][:-1] + bytes([objects[keys[0]][-1] ^ 1])
        objects[keys[1]] = objects[keys[1]][17 + 32:]
        objects[keys[2]] = objects[keys[3]]
        await self.wipe(name)
        errors = []
        await signed(on_idle_error=errors.append).maintain_persistence()
        self.assertEqual(ids(await self.drain(q, 1, "a")), [jobs[3].event_id])
        self.assertEqual(["no valid signature" in str(e.__cause__) for e in errors], [True] * 3)
        with self.assertRaises(ValueError):
            persistence_options(dict(store=store, secret="short"))

    async def test_s3_store_refuses_an_oversized_object(self):
        client = SimpleNamespace(get_object=lambda **_: dict(Body=io.BytesIO(), ContentLength=(1 << 30) + 1))
        with self.assertRaisesRegex(ValueError, "exceeds 1 GiB"):
            await S3PersistenceStore("bucket", client=client).get("key")

    async def test_restore_waits_for_resume_and_plain_resume_drops_receipts(self):
        name = namespace()
        sink = MemorySink()
        q = self.open(name, retention={"sink": sink})
        await q.create_consumer_group(1, "a")
        await q.set_retention({"kind": "consumer", "lane": 1, "group": "a"}, {"action": "archive", "after_ms": 0})
        await q.publish_event(1, job())
        await q.pause_consumer_group(1, "a")
        self.assertEqual((await q.maintain_retention(8))["archived"], 1)
        with self.assertRaisesRegex(RuntimeError, "resume the subscription"):
            await q.restore_consumer_group(1, "a")
        await q.resume_consumer_group(1, "a")
        self.assertEqual(await q.restore_consumer_group(1, "a"), dict(restored=0, pending=0))
        self.assertIsNone(await q.consume_event(1, "a"))
        self.assertEqual(len(sink.pages), 1, "the archive keeps the page")

    async def test_delete_drops_page_receipts(self):
        name = namespace()
        q = self.open(name, retention={"sink": MemorySink()})
        await q.create_consumer_group(1, "a")
        await q.set_retention({"kind": "consumer", "lane": 1, "group": "a"}, {"action": "archive", "after_ms": 0})
        await q.publish_event(1, job())
        await q.pause_consumer_group(1, "a")
        self.assertEqual((await q.maintain_retention(8))["archived"], 1)

        async def receipts():
            return [k async for k in self.redis.scan_iter(match=f"*{name}*archived:*", count=1000)]
        self.assertEqual(len(await receipts()), 1)
        await q.delete_consumer_group(1, "a")
        self.assertEqual(await receipts(), [])

    async def test_scan_moves_past_a_drained_window(self):
        store = MemoryPersistenceStore()
        q = await self.open_fresh(namespace(), store)
        bases = [(f"{await q.create_consumer_group(1, g)}|", g) for g in (f"g{i}" for i in range(600))]
        pair = [job(), job()]
        expected = ids(pair)
        await q.publish_event(1, pair[0])
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        self.assertEqual(len(store.objects), 1)
        # Only the subscription whose base sorts last keeps a waiting job.
        await q.publish_event(1, pair[1])
        expires = now() + AGE_MS
        _, last = max(bases)
        for _, g in bases:
            if g != last:
                rows = await q.consume_events(1, g, 3)
                self.assertEqual(ids(rows), expected)
                self.assertEqual(await q.ack_events(1, g, [row.receipt for row in rows]), len(rows))
        await wait_until(expires)
        await asyncio.wait_for(q.maintain_persistence(), 30)
        self.assertEqual(len(store.objects), 2)

    async def test_close_releases_the_lease(self):
        name = namespace()
        store = MemoryPersistenceStore()
        q = await self.open_fresh(name, store)
        groups = q._nodes[0].control[4]
        self.assertIsNotNone(await self.redis.hget(groups, "#persist:lease"))
        await q.aclose()
        self.assertIsNone(await self.redis.hget(groups, "#persist:lease"))
        self.assertIsNotNone(await self.redis.hget(groups, "#persist"))

    async def test_recovery_restores_frames_as_packets(self):
        for grace in (0, 60_000):
            with self.subTest(grace=grace):
                name = namespace()
                store = MemoryPersistenceStore()
                q = await self.open_fresh(name, store, completion_grace_ms=grace)
                await q.create_consumer_group(1, "a")
                await q.create_consumer_group(1, "b")
                batch = [job() for _ in range(200)]
                await q.publish_events(1, batch)
                # b read part of the first frame, so the packets split at its offset.
                await self.read_prefix(q, "b")
                await wait_until(now() + AGE_MS)
                await q.maintain_persistence()
                before = await self.usage(name)
                await self.wipe(name)
                peer = self.open(name, store, completion_grace_ms=grace)
                await peer.maintain_persistence()
                self.assertLess(await self.usage(name), before * 1.5, "frames stay packed")
                payloads = {e.event_id: e.payload for e in batch}
                a = await self.drain(peer, 1, "a", limit=512)
                b = await self.drain(peer, 1, "b", limit=512)
                self.assertEqual(len(a), 200)
                self.assertEqual(len(b), 190)
                for row in a + b:
                    self.assertEqual(row.payload, payloads[row.event_id])

    async def test_interrupted_packed_recovery_restores_each_job_once(self):
        name = namespace()
        store = MemoryPersistenceStore()
        # Without completion history, only the progress map stops a second restore.
        q = await self.open_fresh(name, store, completion_grace_ms=0)
        await q.create_consumer_group(1, "a")
        batch = [job() for _ in range(3000)]
        for i in range(0, len(batch), 1000):
            await q.publish_events(1, batch[i:i + 1000])
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        await self.wipe(name)
        errors = []
        peer = self.open(name, store, completion_grace_ms=0, on_idle_error=errors.append)
        local, packs, failing = peer._local, 0, True

        async def flaky(index, op, *args, **kwargs):
            nonlocal packs
            if op == "e:pack" and failing:
                packs += 1
                if packs > 1:
                    raise ConnectionError("lost connection")
            return await local(index, op, *args, **kwargs)
        peer._local = flaky
        try:
            await peer.maintain_persistence()
        except ConnectionError as error:
            errors.append(error)
        self.assertRegex(" ".join(map(str, errors)), "lost connection")
        seen = await self.drain(peer, 1, "a", limit=512)
        self.assertEqual(len(seen), 1000)
        failing = False
        await peer.maintain_persistence()
        seen += await self.drain(peer, 1, "a", limit=512)
        self.assertEqual(ids(seen), ids(batch))

    async def test_frame_saved_by_two_epochs_runs_once(self):
        name = namespace()
        store = MemoryPersistenceStore()
        a = await self.open_fresh(name, store)
        await a.create_consumer_group(1, "a")
        batch = [job() for _ in range(100)]
        await a.publish_events(1, batch)
        await wait_until(now() + AGE_MS)
        await a.maintain_persistence()
        await a.aclose()
        b = self.open(name, store)
        await b.maintain_persistence()
        await b.aclose()
        await self.wipe(name)
        peer = self.open(name, store)
        local, seen, first = peer._local, [], True

        async def run(index, op, *args, **kwargs):
            nonlocal first
            reply = await local(index, op, *args, **kwargs)
            if op == "e:pack" and first:
                first = False
                seen.extend(await self.drain(peer, 1, "a"))
            return reply
        peer._local = run
        await peer.maintain_persistence()
        seen.extend(await self.drain(peer, 1, "a"))
        self.assertEqual(ids(seen), ids(batch))

    async def big_batch(self, q):
        # 10 MiB of 64 KiB frames fill more than one object, so a's and b's frames land apart.
        batch = [Event(str(uuid4()), "job", os.urandom(1000)) for _ in range(10000)]
        for i in range(0, len(batch), 1000):
            await q.publish_events(1, batch[i:i + 1000])
        return batch

    async def test_packet_saved_in_different_objects_reaches_every_subscription(self):
        name = namespace()
        store = MemoryPersistenceStore()
        q = await self.open_fresh(name, store)
        await q.create_consumer_group(1, "a")
        await q.create_consumer_group(1, "b")
        batch = await self.big_batch(q)
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        self.assertGreaterEqual(len(store.objects), 2)
        await self.wipe(name)
        peer = self.open(name, store)
        await peer.maintain_persistence()
        expected = ids(batch)
        self.assertEqual(ids(await self.drain(peer, 1, "a", limit=512)), expected)
        self.assertEqual(ids(await self.drain(peer, 1, "b", limit=512)), expected)

    async def test_recovery_interrupted_between_objects_restores_split_packet_once(self):
        # The first object restores b's copies held in later objects, or with a ahead, waits for the object
        # that restores its first packet.
        for ahead in (False, True):
            with self.subTest(ahead=ahead):
                await self.interrupted_between_objects(ahead)

    async def interrupted_between_objects(self, ahead):
        name = namespace()
        store = MemoryPersistenceStore()
        # Without completion history, only the progress marks stop a second restore.
        q = await self.open_fresh(name, store, completion_grace_ms=0)
        await q.create_consumer_group(1, "a")
        await q.create_consumer_group(1, "b")
        batch = await self.big_batch(q)
        read = await self.read_prefix(q, "a") if ahead else set()
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        keys = await store.list("")
        self.assertGreaterEqual(len(keys), 2)
        await self.wipe(name)
        errors = []
        peer = self.open(name, store, completion_grace_ms=0, on_idle_error=errors.append)
        local, failing = peer._local, True

        # Stop when the second object starts. The first restored its packets for both subscriptions.
        async def flaky(index, op, p, *args, **kwargs):
            if failing and op == "e:pack" and p["restore"]["pages"][0][0] == keys[1]:
                raise ConnectionError("lost connection")
            return await local(index, op, p, *args, **kwargs)
        peer._local = flaky
        try:
            await peer.maintain_persistence()
        except ConnectionError as error:
            errors.append(error)
        self.assertRegex(" ".join(map(str, errors)), "lost connection")
        a = await self.drain(peer, 1, "a", limit=512)
        b = await self.drain(peer, 1, "b", limit=512)
        self.assertGreater(len(b), 0)
        failing = False
        await peer.maintain_persistence()
        a += await self.drain(peer, 1, "a", limit=512)
        b += await self.drain(peer, 1, "b", limit=512)
        self.assertEqual(ids(a), ids([e for e in batch if e.event_id not in read]))
        self.assertEqual(ids(b), ids(batch))

    async def test_recovery_restores_retries_and_packets_of_the_same_jobs(self):
        # One subscription's retry is a separate job while another still has the packet that holds it.
        for packed, separate in (("a", "b"), ("b", "a")):
            with self.subTest(packed=packed):
                name, store = namespace(), MemoryPersistenceStore()
                q = await self.open_fresh(name, store)
                for group in ("a", "b"):
                    await q.create_consumer_group(1, group, max_retries=3, retry_delay_ms=1)
                batch = [job() for _ in range(256)]
                await q.publish_events(1, batch)
                rows = await q.consume_events(1, separate, 100)
                failed = rows[::10]
                await q.ack_events(1, separate, [row.receipt for row in rows if row not in failed])
                await wait_until(now() + AGE_MS)
                await q.maintain_persistence()
                await q.fail_events(1, separate, [row.receipt for row in failed], "retry")
                await wait_until(now() + AGE_MS)
                await q.maintain_consumer_events()
                await wait_until(now() + AGE_MS)
                await q.maintain_persistence(sweep=True)
                before = await self.usage(name)
                await self.wipe(name)
                peer = self.open(name, store)
                local, seen = peer._local, dict(a=[], b=[])

                # A worker finishes whatever is back before recovery restores the next part.
                async def consume(index, op, *args, **kwargs):
                    reply = await local(index, op, *args, **kwargs)
                    if op in ("e:pack", "e:restore"):
                        peer._local = local
                        self.assertLess(await self.usage(name), before * 1.5, "frames stay packed")
                        for group in ("a", "b"):
                            seen[group] += await self.drain(peer, 1, group, limit=256)
                    return reply

                peer._local = consume
                await peer.maintain_persistence()
                for group in ("a", "b"):
                    seen[group] += await self.drain(peer, 1, group, limit=256)
                done = {row.event_id for row in rows} - {row.event_id for row in failed}
                self.assertEqual(sorted(set(ids(seen[packed]))), ids(batch))
                self.assertEqual(sorted(set(ids(seen[separate]))), sorted({e.event_id for e in batch} - done))

    async def test_recovery_merges_subscriptions_saved_separately_for_one_job(self):
        name, store = namespace(), MemoryPersistenceStore()
        q = await self.open_fresh(name, store, auto_batch=False)
        for group in ("a", "b"):
            await q.create_consumer_group(1, group, max_retries=3, retry_delay_ms=1)
        only = job()
        await q.publish_event(1, only)
        row = await q.consume_event(1, "b")
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        await q.fail_event(1, "b", row.receipt, "retry")
        await wait_until(now() + AGE_MS)
        await q.maintain_consumer_events()
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        self.assertEqual(len(await store.list("")), 2)
        await self.wipe(name)
        peer = self.open(name, store)
        local, seen = peer._local, []

        async def consume(index, op, *args, **kwargs):
            reply = await local(index, op, *args, **kwargs)
            if op == "e:restore":
                for group in ("a", "b"):
                    seen.extend((group, row.event_id) for row in await self.drain(peer, 1, group))
            return reply

        peer._local = consume
        await peer.maintain_persistence()
        self.assertEqual(seen, [("a", only.event_id), ("b", only.event_id)])

    async def test_recovery_cut_at_any_point_neither_loses_nor_repeats_a_job(self):
        for groups in ("a",), ("a", "b"):
            for grace in 0, 3_600_000:
                with self.subTest(groups=groups, grace=grace):
                    await self.cut_anywhere(groups, grace)

    async def cut_anywhere(self, groups, grace):
        name, store = namespace(), MemoryPersistenceStore()
        options = dict(completion_grace_ms=grace, auto_batch=False)
        q = await self.open_fresh(name, store, **options)
        for group in groups:
            await q.create_consumer_group(1, group, max_retries=3, retry_delay_ms=1)
        batch = [job() for _ in range(46)]
        for e in batch[:2]:
            await q.publish_event(1, e)
        await q.publish_events(1, batch[2:42])
        for e in batch[42:]:
            await q.publish_event(1, e)
        rows = await q.consume_events(1, "a", 9)
        await q.ack_events(1, "a", [row.receipt for row in rows])
        finished = {row.event_id for row in rows}
        # These jobs return on their own, so a later object holds copies that the first one lacks.
        held = await q.consume_events(1, groups[-1], 7)
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        await q.fail_events(1, groups[-1], [row.receipt for row in held], "retry")
        await wait_until(now() + AGE_MS)
        await q.maintain_consumer_events()
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        await q.aclose()
        # A new epoch saves every waiting job again.
        after = await self.open_fresh(name, store, **options)
        await after.aclose()
        self.assertEqual(len(await store.list("")), 3)
        want = sorted((g, e.event_id) for g in groups for e in batch if g != "a" or e.event_id not in finished)

        peer = self.open(name, **options)
        local = peer._local
        settings = persistence_options(dict(store=store, ageMs=AGE_MS, intervalMs=3_600_000, sweepMs=3_600_000))
        for other in False, True:
            for early in range(1, len(groups) + 1):
                for reply in False, True:
                    cut, done = 0, False
                    while not done:
                        cut += 1
                        await self.wipe(name)
                        saved, calls = MemoryPersistenceStore(), 0
                        saved.objects = dict(store.objects)

                        def restart():
                            return Persistence(peer, dict(settings, store=saved, namespace=name))

                        async def lose(index, op, *args, **kwargs):
                            nonlocal calls
                            calls += 1
                            if calls < cut:
                                return await local(index, op, *args, **kwargs)
                            if calls == cut and reply:
                                await local(index, op, *args, **kwargs)
                            raise ConnectionError("lost connection")

                        worker, seen = restart(), []

                        async def read(names):
                            for group in names:
                                try:
                                    while rows := await peer.consume_events(1, group, 64):
                                        await peer.ack_events(1, group, [row.receipt for row in rows])
                                        seen.extend((group, row.event_id) for row in rows)
                                except Exception as error:
                                    self.assertIn("unknown consumer group", str(error))

                        peer._local = lose
                        try:
                            await worker.run_pass()
                        except ConnectionError:
                            pass
                        peer._local = local
                        done = calls < cut
                        await read(groups[:early])
                        if other:
                            # The stopped worker's lease runs out.
                            await self.redis.hdel(peer._nodes[0].control[4], "#persist:lease")
                            worker = restart()
                        await worker.run_pass()
                        await worker.run_pass()
                        await read(groups)
                        self.assertEqual(sorted(seen), want, (other, early, cut, reply))

    async def test_recovery_that_loses_its_shard_again_starts_over(self):
        for width, lost, times in (1, [0], 1), (2, [0], 1), (2, [0, 1], 3):
            with self.subTest(width=width, lost=lost, times=times):
                await self.lose_anywhere(width, lost, times)

    async def lose_anywhere(self, width, lost, times):
        """Empty shards at each call of a recovery, before it is sent or after its reply."""
        name, store = namespace(), MemoryPersistenceStore()
        options = dict(completion_grace_ms=0, auto_batch=False, width=width)
        q = await self.open_fresh(name, store, **options)
        for group in "a", "b":
            await q.create_consumer_group(1, group)
        batch = [job() for _ in range(46)]
        await q.publish_events(1, batch[:40])
        for e in batch[40:]:
            await q.publish_event(1, e)
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        await q.aclose()
        peer = self.open(name, **options)
        local = peer._local
        settings = persistence_options(dict(store=store, ageMs=1, intervalMs=3_600_000, sweepMs=3_600_000))
        for reply in False, True:
            at, done = 0, False
            while not done:
                at += 1
                await self.wipe(name)
                saved, calls, left = MemoryPersistenceStore(), 0, times
                saved.objects = dict(store.objects)

                def restart():
                    return Persistence(peer, dict(settings, store=saved, namespace=name))

                async def lose():
                    for shard in lost:
                        if keys := await self.redis.keys(peer._nodes[shard].prefix + "*"):
                            await self.redis.delete(*keys)

                async def run(*args, **kwargs):
                    nonlocal calls, left
                    calls += 1
                    due = left > 0 and calls >= at and (calls - at) % 5 == 0
                    left -= due
                    if due and not reply:
                        await lose()
                    result = await local(*args, **kwargs)
                    if due and reply:
                        await lose()
                    return result

                worker = restart()
                peer._local = run
                for _ in range(times + 2):
                    await worker.run_pass()
                done, left = calls < at, 0
                # The new epoch replaces the saved objects. A loss after that shows whether it holds every job.
                for _ in range(3):
                    await wait_until(now() + 3)
                    await worker.run_pass(True)
                peer._local = local
                self.assertFalse(saved.objects.keys() & store.objects.keys(), "the old objects are gone")
                await self.wipe(name)
                await restart().run_pass()
                for group in "a", "b":
                    self.assertEqual(ids(await self.drain(peer, 1, group, limit=64)), ids(batch), (group, at, reply))

    async def test_recovery_sends_again_what_a_failover_dropped(self):
        # A replica that takes over can miss the last writes that were confirmed.
        name, store = namespace(), MemoryPersistenceStore()
        options = dict(completion_grace_ms=0, auto_batch=False)
        q = await self.open_fresh(name, store, **options)
        await q.create_consumer_group(1, "a")
        batch = [job() for _ in range(1300)]
        await q.publish_events(1, batch[:1000])
        for e in batch[1000:]:
            await q.publish_event(1, e)
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        await q.aclose()
        for dropped in "e:pack", "e:restore":
            await self.wipe(name)
            peer = self.open(name, store, **options)
            local, first = peer._local, True

            async def run(index, op, *args, **kwargs):
                nonlocal first
                if op != dropped or not first:
                    return await local(index, op, *args, **kwargs)
                first = False
                values = {key: await self.redis.dump(key) for key in await self.redis.keys(f"{{tammar:{name}}}:*")}
                reply = await local(index, op, *args, **kwargs)
                await self.wipe(name)
                for key, value in values.items():
                    await self.redis.restore(key, 0, value)
                return reply
            peer._local = run
            await peer.maintain_persistence()
            await peer.maintain_persistence()
            self.assertEqual(ids(await self.drain(peer, 1, "a", limit=64)), ids(batch), dropped)
            await peer.aclose()

    async def test_late_delete_keeps_what_the_next_recovery_needs(self):
        # Another worker lists the objects right after the loss, and reads them once the old holder is done.
        for reply in False, True:
            at, done = 0, False
            while not done:
                at += 1
                name, store = namespace(), MemoryPersistenceStore()
                q = await self.open_fresh(name, store)
                await q.create_consumer_group(1, "a", max_retries=3, retry_delay_ms=1)
                batch = [job() for _ in range(3)]
                for e in batch:
                    await q.publish_event(1, e)
                await wait_until(now() + AGE_MS)
                await q.maintain_persistence()
                # The retries move to a new object, which leaves the first one without a job.
                rows = await q.consume_events(1, "a", 3)
                await q.fail_events(1, "a", [row.receipt for row in rows], "retry")
                await wait_until(now() + AGE_MS)
                await q.maintain_consumer_events()
                await wait_until(now() + AGE_MS)
                calls, swept, peer, recovery = 0, asyncio.Event(), None, None

                async def lose():
                    nonlocal peer, recovery
                    await self.wipe(name)
                    late, listed = MemoryPersistenceStore(), asyncio.Event()
                    late.objects = store.objects

                    async def get(key):
                        listed.set()
                        await swept.wait()
                        return store.objects.get(key)
                    late.get = get
                    peer = self.open(name, late)
                    recovery = asyncio.create_task(peer.maintain_persistence())
                    waiting = asyncio.create_task(listed.wait())
                    await asyncio.wait((recovery, waiting), return_when=asyncio.FIRST_COMPLETED)
                    waiting.cancel()

                def guard(call):
                    async def run(*args, **kwargs):
                        nonlocal calls
                        calls += 1
                        due = calls == at
                        if due and not reply:
                            await lose()
                        result = await call(*args, **kwargs)
                        if due and reply:
                            await lose()
                        return result
                    return run
                q._local = guard(q._local)
                for op in "put", "delete", "list":
                    setattr(store, op, guard(getattr(store, op)))
                await q.maintain_persistence(sweep=True)
                swept.set()
                done = calls < at
                if not done:
                    await recovery
                    await peer.maintain_persistence()
                    self.assertEqual(ids(await self.drain(peer, 1, "a")), ids(batch), (at, reply))
                    await peer.aclose()
                await q.aclose()

    async def test_recovery_plans_again_without_a_gone_object(self):
        name, store = namespace(), MemoryPersistenceStore()
        q = await self.open_fresh(name, store)
        await q.create_consumer_group(1, "a")
        # Too much to keep between the plan and the restore, so each object is read again.
        batch = [Event(str(uuid4()), "job", os.urandom(512)) for _ in range(18_000)]
        for i in range(0, len(batch), 1000):
            await q.publish_events(1, batch[i:i + 1000])
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        await q.aclose()
        old = list(store.objects)
        after = await self.open_fresh(name, store)
        await after.aclose()
        planned, reads = len(store.objects), 0
        await self.wipe(name)

        async def get(key):
            nonlocal reads
            reads += 1
            if reads > planned:
                for gone in old:
                    store.objects.pop(gone, None)
            return store.objects.get(key)
        store.get = get
        peer = self.open(name, store)
        await peer.maintain_persistence()
        await peer.maintain_persistence()
        self.assertGreater(reads, planned)
        self.assertEqual(ids(await self.drain(peer, 1, "a", limit=512)), ids(batch))

    async def test_recovery_keeps_what_an_earlier_version_finished(self):
        name, store = namespace(), MemoryPersistenceStore()
        options = dict(completion_grace_ms=0, auto_batch=False)
        q = await self.open_fresh(name, store, **options)
        for group in ("a", "b"):
            await q.create_consumer_group(1, group, max_retries=3, retry_delay_ms=1)
        batch = [job() for _ in range(12)]
        await q.publish_event(1, batch[0])
        await q.publish_events(1, batch[1:6])
        held = await q.consume_event(1, "b")
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        await q.fail_event(1, "b", held.receipt, "retry")
        await q.aclose()
        # The next epoch saves these jobs again, with newer ones and the copy that b was holding.
        after = self.open(name, store, **options)
        await after.publish_event(1, batch[6])
        await after.publish_events(1, batch[7:])
        await wait_until(now() + AGE_MS)
        await after.maintain_consumer_events()
        await wait_until(now() + AGE_MS)
        await after.maintain_persistence()
        await after.aclose()
        keys = await store.list("")
        self.assertGreaterEqual(len(keys), 2)
        await self.wipe(name)
        # Earlier versions finished an object once its own jobs were back.
        await self.redis.hset(after._nodes[0].prefix + "persist:restoring", keys[0], "+")
        peer = self.open(name, store, **options)
        await peer.maintain_persistence()
        self.assertEqual(ids(await self.drain(peer, 1, "a")), ids(batch[6:]))
        self.assertEqual(ids(await self.drain(peer, 1, "b")), ids([batch[0], *batch[6:]]))

    async def test_sharded_recovery_restores_each_shards_packets(self):
        name = namespace()
        store = MemoryPersistenceStore()
        q = await self.open_fresh(name, store, width=3)
        await q.create_consumer_group(1, "a")
        await q.create_consumer_group(1, "b")
        batch = [job() for _ in range(2000)]
        for i in range(0, len(batch), 1000):
            await q.publish_events(1, batch[i:i + 1000])
        read = await self.read_prefix(q, "b")
        await wait_until(now() + AGE_MS)
        await q.maintain_persistence()
        before = await self.usage(name)
        await self.wipe(name)
        peer = self.open(name, store, width=3)
        await peer.maintain_persistence()
        self.assertLess(await self.usage(name), before * 1.5, "frames stay packed")
        self.assertEqual(ids(await self.drain(peer, 1, "a", limit=512)), ids(batch))
        self.assertEqual(ids(await self.drain(peer, 1, "b", limit=512)),
                         ids(e for e in batch if e.event_id not in read))

    @unittest.skipUnless(S3, "needs TAMMAR_TEST_S3")
    async def test_s3_store(self):
        store = S3PersistenceStore("pypersist", f"pypersist/{os.urandom(4).hex()}/", client=s3_client())
        self.assertIsNone(await store.get("missing"))
        await store.delete("missing")
        for i in range(5):
            await store.put(f"page/{i}", b"x")
        self.assertEqual(await store.list("page/"), [f"page/{i}" for i in range(5)])
        for i in range(5):
            await store.delete(f"page/{i}")
        await self.survive(store, width=2)
        for key in await store.list(""):
            await store.delete(key)

    @unittest.skipUnless(S3, "needs TAMMAR_TEST_S3")
    async def test_s3_archive_restore(self):
        for bundle in (0, 8 << 20):
            await self.archived_restore(s3={"bucket": "pypersist", "prefix": f"pypersist/{os.urandom(4).hex()}/",
                                             "client": s3_client(), "bundle_bytes": bundle})


if __name__ == "__main__":
    unittest.main()
